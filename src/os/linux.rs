#[cfg(feature = "rust173-polyfill")]
use crate::rust173_compat::IntIsMultipleOf as _;
use std::collections::HashMap;
use std::fs::{self, File};
use std::path::{Path, PathBuf};

use anyhow::{bail, Result};

use crate::device::{DiskDevice, MountedPartition};

/// The POSIX calls this module needs, through `libc` rather than `nix`, which
/// the mrustc manifests cannot carry. See docs/build-ppc-mrustc.md "No nix".
mod sys {
    /// `umount2(2)`; `detach` picks the lazy `MNT_DETACH`. True when it worked.
    pub fn umount(mount_point: &str, detach: bool) -> bool {
        let c_path = match std::ffi::CString::new(mount_point) {
            Ok(p) => p,
            Err(_) => return false,
        };
        let flags = if detach { libc::MNT_DETACH } else { 0 };
        unsafe { libc::umount2(c_path.as_ptr(), flags) == 0 }
    }

    pub fn is_root() -> bool {
        unsafe { libc::geteuid() == 0 }
    }

    pub fn real_uid() -> u32 {
        unsafe { libc::getuid() }
    }

    pub fn real_gid() -> u32 {
        unsafe { libc::getgid() }
    }

    /// `umask(0)`, so an elevated run leaves files the real user can still read.
    pub fn clear_umask() {
        unsafe { libc::umask(0) };
    }
}

/// A parsed entry from `/proc/self/mountinfo`.
struct MountInfoEntry {
    mount_point: String,
    fs_type: String,
    _source: String,
}

/// Read a sysfs attribute file, returning the trimmed contents or an empty
/// string on any failure.
fn read_sysfs_attr(path: &Path) -> String {
    fs::read_to_string(path)
        .map(|s| s.trim().to_string())
        .unwrap_or_default()
}

/// Returns `true` for block device names that represent real physical devices
/// (as opposed to loop, ram, device-mapper, etc.).
fn is_physical_block_device(name: &str) -> bool {
    // fd0 stays in: the floppy driver is a real drive, and imaging floppies is
    // half of what this tool is for; optical (sr) and virtual devices are out.
    !name.starts_with("loop")
        && !name.starts_with("ram")
        && !name.starts_with("dm-")
        && !name.starts_with("zram")
        && !name.starts_with("sr")
        && !name.starts_with("nbd")
}

/// Unescape octal sequences in mountinfo fields (e.g. `\040` -> space).
fn unescape_mountinfo(s: &str) -> String {
    let mut result = String::with_capacity(s.len());
    let mut chars = s.chars();
    while let Some(c) = chars.next() {
        if c == '\\' {
            // Try to read 3 octal digits
            let mut octal = String::with_capacity(3);
            for _ in 0..3 {
                // A peek; collecting the rest for each digit made this quadratic (OSL-013).
                if let Some(next) = chars.as_str().chars().next() {
                    if next.is_ascii_digit() && next < '8' {
                        octal.push(next);
                        chars.next();
                    } else {
                        break;
                    }
                }
            }
            if octal.len() == 3 {
                if let Ok(byte) = u8::from_str_radix(&octal, 8) {
                    result.push(byte as char);
                } else {
                    result.push('\\');
                    result.push_str(&octal);
                }
            } else {
                result.push('\\');
                result.push_str(&octal);
            }
        } else {
            result.push(c);
        }
    }
    result
}

/// Parse the contents of `/proc/self/mountinfo` into a map from device path
/// (e.g. `/dev/sda1`) to mount information.
///
/// Format (space-separated):
///   id parent major:minor root mount_point options ... - fs_type source super_opts
fn parse_mountinfo_from_str(content: &str) -> HashMap<String, MountInfoEntry> {
    let mut map = HashMap::new();

    for line in content.lines() {
        let fields: Vec<&str> = line.split_whitespace().collect();

        // Find the `-` separator
        let dash_pos = match fields.iter().position(|f| *f == "-") {
            Some(p) => p,
            None => continue,
        };

        // Need at least: mount_point at index 4, and fs_type + source after dash
        if fields.len() < 5 || dash_pos + 2 >= fields.len() {
            continue;
        }

        let mount_point = unescape_mountinfo(fields[4]);
        let fs_type = fields[dash_pos + 1].to_string();
        let source = fields[dash_pos + 2].to_string();

        // Only track entries with real block device sources
        if source.starts_with("/dev/") {
            // One source can be mounted many times (btrfs subvolumes); `/` must win (OSL-001).
            let keep_old = map.get(&source).is_some_and(|old: &MountInfoEntry| {
                old.mount_point == "/" || old.mount_point.len() <= mount_point.len()
            });
            if !keep_old {
                map.insert(
                    source.clone(),
                    MountInfoEntry {
                        mount_point,
                        fs_type,
                        _source: source,
                    },
                );
            }
        }
    }

    map
}

/// Every `(source, mount point)` pair, where the map above keeps one per source.
fn all_mounts_from_str(content: &str) -> Vec<(String, String)> {
    content
        .lines()
        .filter_map(|line| {
            let fields: Vec<&str> = line.split_whitespace().collect();
            let dash = fields.iter().position(|f| *f == "-")?;
            let source = fields.get(dash + 2)?;
            (fields.len() >= 5 && source.starts_with("/dev/"))
                .then(|| (source.to_string(), unescape_mountinfo(fields[4])))
        })
        .collect()
}

/// Detect bus protocol by resolving the sysfs device symlink and checking
/// path components for known bus keywords.
fn detect_bus_protocol(sysfs_dev: &Path) -> String {
    let device_path = sysfs_dev.join("device");
    let resolved = match fs::canonicalize(&device_path) {
        Ok(p) => p.to_string_lossy().to_string(),
        Err(_) => return String::new(),
    };

    if resolved.contains("/usb") {
        "USB".to_string()
    } else if resolved.contains("/nvme") {
        "NVMe".to_string()
    } else if resolved.contains("/mmc") {
        "MMC/SD".to_string()
    } else if resolved.contains("/ata") || resolved.contains("/sata") {
        "SATA".to_string()
    } else {
        String::new()
    }
}

/// The kernel names of the block devices under `name`, through device-mapper and md layers.
fn backing_devices(name: &str, depth: usize, out: &mut Vec<String>) {
    let slaves = Path::new("/sys/class/block").join(name).join("slaves");
    let Ok(entries) = fs::read_dir(slaves) else {
        out.push(name.to_string());
        return;
    };
    let mut any = false;
    for e in entries.flatten() {
        any = true;
        if depth < 8 {
            backing_devices(&e.file_name().to_string_lossy(), depth + 1, out);
        }
    }
    if !any {
        out.push(name.to_string());
    }
}

/// Whole disks holding the root filesystem, even through LVM, LUKS or md (OSL-002).
fn root_disks(mountinfo: &str) -> Vec<String> {
    let mut disks = Vec::new();
    for (source, mount_point) in all_mounts_from_str(mountinfo) {
        if mount_point != "/" {
            continue;
        }
        let real = fs::canonicalize(&source).unwrap_or_else(|_| PathBuf::from(&source));
        let name = real
            .to_string_lossy()
            .trim_start_matches("/dev/")
            .to_string();
        let mut leaves = Vec::new();
        backing_devices(&name, 0, &mut leaves);
        disks.extend(leaves.iter().map(|l| parent_device_name(l).to_string()));
    }
    disks
}

/// Mount points whose loss takes the running system down.
const SYSTEM_MOUNTS: [&str; 6] = ["/", "/usr", "/var", "/home", "/boot", "/boot/efi"];

/// Kernel names of every device a system mount sits on: its own, each layer under it, and the disks.
fn system_devices(
    mounts: &[(String, String)],
    kernel_name: impl Fn(&str) -> String,
    slaves: &impl Fn(&str) -> Vec<String>,
) -> std::collections::HashSet<String> {
    let mut seen = std::collections::HashSet::new();
    let mut todo: Vec<String> = mounts
        .iter()
        .filter(|(_, on)| SYSTEM_MOUNTS.contains(&on.as_str()))
        .map(|(source, _)| kernel_name(source))
        .collect();
    while let Some(name) = todo.pop() {
        if seen.insert(name.clone()) {
            todo.extend(slaves(&name));
            todo.push(parent_device_name(&name));
        }
    }
    seen
}

/// `/dev/mapper/x` as `dm-3`.
fn kernel_name(source: &str) -> String {
    let real = fs::canonicalize(source).unwrap_or_else(|_| PathBuf::from(source));
    real.to_string_lossy()
        .trim_start_matches("/dev/")
        .to_string()
}

fn slaves_of(name: &str) -> Vec<String> {
    let dir = Path::new("/sys/class/block").join(name).join("slaves");
    let entries = fs::read_dir(dir).into_iter().flatten().flatten();
    entries
        .map(|e| e.file_name().to_string_lossy().into_owned())
        .collect()
}

fn current_mounts() -> Vec<(String, String)> {
    all_mounts_from_str(&fs::read_to_string("/proc/self/mountinfo").unwrap_or_default())
}

/// Whether unmounting `path`'s disk would take away a mount the running system needs.
pub fn carries_the_system(path: &Path) -> bool {
    let name = kernel_name(&path.to_string_lossy());
    let system = system_devices(&current_mounts(), kernel_name, &slaves_of);
    system.contains(&name) || system.contains(&parent_device_name(&name))
}

/// The mount points [`open_target_for_writing`] would unmount for `path`.
pub fn mounted_on(path: &Path) -> Vec<String> {
    let parent = parent_device_name(&kernel_name(&path.to_string_lossy()));
    current_mounts()
        .into_iter()
        .filter(|(source, _)| parent_device_name(&kernel_name(source)) == parent)
        .map(|(_, on)| on)
        .collect()
}

/// Enumerate devices using sysfs and /proc/self/mountinfo.
pub fn enumerate_devices() -> Vec<DiskDevice> {
    let mountinfo_content = fs::read_to_string("/proc/self/mountinfo").unwrap_or_default();
    let mounts = parse_mountinfo_from_str(&mountinfo_content);
    let system_disks = root_disks(&mountinfo_content);

    let block_dir = Path::new("/sys/block");
    let entries = match fs::read_dir(block_dir) {
        Ok(e) => e,
        Err(_) => return Vec::new(),
    };

    let mut devices = Vec::new();

    for entry in entries.flatten() {
        let dev_name = entry.file_name().to_string_lossy().to_string();

        if !is_physical_block_device(&dev_name) {
            continue;
        }

        let sysfs_dev = block_dir.join(&dev_name);

        // Read device attributes
        let size_sectors: u64 = read_sysfs_attr(&sysfs_dev.join("size"))
            .parse()
            .unwrap_or(0);
        let size_bytes = size_sectors * 512;

        let is_removable = read_sysfs_attr(&sysfs_dev.join("removable")) == "1";
        let is_read_only = read_sysfs_attr(&sysfs_dev.join("ro")) == "1";
        let media_name = read_sysfs_attr(&sysfs_dev.join("device/model"));
        let bus_protocol = detect_bus_protocol(&sysfs_dev);

        // Discover partitions
        let mut partitions = Vec::new();
        let mut is_system = system_disks.iter().any(|d| d == dev_name.as_str());

        if let Ok(sub_entries) = fs::read_dir(&sysfs_dev) {
            for sub in sub_entries.flatten() {
                let part_name = sub.file_name().to_string_lossy().to_string();
                // A subdirectory is a partition if it contains a `partition` file
                if sub.path().join("partition").exists() {
                    let dev_path = format!("/dev/{part_name}");

                    let (mount_point, filesystem, total_space, available_space) =
                        if let Some(mi) = mounts.get(&dev_path) {
                            // Mounted - get space via statvfs
                            let (total, avail) = statvfs_space(&mi.mount_point);
                            (
                                PathBuf::from(&mi.mount_point),
                                mi.fs_type.clone(),
                                total,
                                avail,
                            )
                        } else {
                            // Not mounted - use sysfs partition size
                            let part_sectors: u64 = read_sysfs_attr(&sub.path().join("size"))
                                .parse()
                                .unwrap_or(0);
                            (PathBuf::new(), String::new(), part_sectors * 512, 0)
                        };

                    if mount_point == Path::new("/") {
                        is_system = true;
                    }

                    partitions.push(MountedPartition {
                        name: part_name,
                        mount_point,
                        filesystem,
                        total_space,
                        available_space,
                    });
                }
            }
        }

        partitions.sort_by(|a, b| a.name.cmp(&b.name));

        devices.push(DiskDevice {
            name: dev_name.clone(),
            path: PathBuf::from(format!("/dev/{dev_name}")),
            size_bytes,
            is_removable,
            is_read_only,
            is_system,
            bus_protocol,
            media_name,
            partitions,
        });
    }

    devices.sort_by(|a, b| a.name.cmp(&b.name));
    devices
}

/// Get total and available space for a mount point using `statvfs64`.
fn statvfs_space(mount_point: &str) -> (u64, u64) {
    use std::ffi::CString;

    let c_path = match CString::new(mount_point) {
        Ok(p) => p,
        Err(_) => return (0, 0),
    };

    unsafe {
        let mut stat: libc::statvfs64 = std::mem::zeroed();
        if libc::statvfs64(c_path.as_ptr(), &mut stat) == 0 {
            let total = stat.f_blocks as u64 * stat.f_frsize as u64;
            let avail = stat.f_bavail as u64 * stat.f_frsize as u64;
            (total, avail)
        } else {
            (0, 0)
        }
    }
}

/// Open a target device for writing on Linux.
///
/// Reads `/proc/self/mountinfo` to find mounted partitions on this device,
/// unmounts them with `umount2(MNT_DETACH)`, then opens the device for
/// read+write access.
pub fn open_target_for_writing(path: &Path) -> Result<File> {
    let path_str = path.to_string_lossy();

    if path_str.starts_with("/dev/") {
        if carries_the_system(path) {
            bail!(
                "{} holds the system this computer is running; it cannot be written while in use",
                path.display()
            );
        }
        // Deepest first: a subvolume or nested mount must go before its parent.
        let mut mounts = mounted_on(path);
        mounts.sort_by_key(|on| std::cmp::Reverse(on.len()));

        // Unmount this device's partitions, for real where possible: a lazy
        // detach leaves an open filesystem writing back under the restore.
        for mount_point in &mounts {
            unmount_now_or_lazily(mount_point);
        }
        // Whatever the old filesystems still had dirty lands before our first write.
        unsafe { libc::sync() };

        // O_EXCL on a block device fails with EBUSY while it or any partition
        // of it is mounted or held; that is what keeps a live filesystem out.
        use std::os::unix::fs::OpenOptionsExt;
        return std::fs::OpenOptions::new()
            .read(true)
            .write(true)
            .custom_flags(libc::O_EXCL)
            .open(path)
            .map_err(|e| {
                if e.raw_os_error() == Some(libc::EBUSY) {
                    anyhow::anyhow!(
                        "{} is still in use: a filesystem on it is mounted or held open by \
                         another process. Close what uses it (or unmount it) and try again.",
                        path.display()
                    )
                } else {
                    crate::os::device_open_error(path, e)
                }
            });
    }

    std::fs::OpenOptions::new()
        .read(true)
        .write(true)
        .open(path)
        .map_err(|e| crate::os::device_open_error(path, e))
}

/// Unmount `mount_point` for real; fall back to a lazy detach only when it
/// is busy, so at least new opens stop landing on the old filesystem.
fn unmount_now_or_lazily(mount_point: &str) {
    if !sys::umount(mount_point, false) {
        let _ = sys::umount(mount_point, true);
    }
}

/// Derive the parent device name from a partition name.
///
/// Examples:
/// - `sda1` -> `sda`
/// - `nvme0n1p1` -> `nvme0n1`
/// - `mmcblk0p1` -> `mmcblk0`
pub fn parent_device_name(partition_name: &str) -> String {
    // nvme0n1p1 -> nvme0n1
    if partition_name.starts_with("nvme") {
        if let Some(p_pos) = partition_name.rfind('p') {
            if partition_name[p_pos + 1..]
                .chars()
                .all(|c| c.is_ascii_digit())
                && !partition_name[p_pos + 1..].is_empty()
                && partition_name[..p_pos].contains('n')
            {
                return partition_name[..p_pos].to_string();
            }
        }
        return partition_name.to_string();
    }

    // mmcblk0p1 -> mmcblk0
    if partition_name.starts_with("mmcblk") {
        if let Some(p_pos) = partition_name.rfind('p') {
            if partition_name[p_pos + 1..]
                .chars()
                .all(|c| c.is_ascii_digit())
                && !partition_name[p_pos + 1..].is_empty()
            {
                return partition_name[..p_pos].to_string();
            }
        }
        return partition_name.to_string();
    }

    // md0p1 -> md0, loop0p1 -> loop0, nbd0p1 -> nbd0
    if ["md", "loop", "nbd"]
        .iter()
        .any(|p| partition_name.starts_with(p))
    {
        if let Some((disk, n)) = partition_name.rsplit_once('p') {
            let digits = |s: &str| s.ends_with(|c: char| c.is_ascii_digit());
            if digits(disk) && !n.is_empty() && n.chars().all(|c| c.is_ascii_digit()) {
                return disk.to_string();
            }
        }
        return partition_name.to_string();
    }

    // sda1 -> sda, vda1 -> vda, hda1 -> hda, xvda1 -> xvda
    if partition_name.starts_with("sd")
        || partition_name.starts_with("vd")
        || partition_name.starts_with("hd")
        || partition_name.starts_with("xvd")
    {
        return partition_name
            .trim_end_matches(|c: char| c.is_ascii_digit())
            .to_string();
    }

    partition_name.to_string()
}

#[cfg(test)]
// This module's helper fns intentionally live after the tests in this file.
#[allow(clippy::items_after_test_module)]
mod tests {
    use super::*;

    /// A path with an interior NUL must be refused before it reaches umount2,
    /// not panic: `nix` rejected these too, via its own CString conversion.
    #[test]
    fn umount_refuses_a_path_with_an_interior_nul() {
        assert!(!sys::umount("/mnt/\0evil", false));
        assert!(!sys::umount("/mnt/\0evil", true));
    }

    #[test]
    fn elevation_target_prefers_appimage_over_fuse_mount() {
        let fuse = PathBuf::from("/tmp/.mount_RustyAb12/usr/bin/rusty-backup");
        let appimage = PathBuf::from("/home/user/Rusty-Backup-linux-x64.AppImage");
        assert_eq!(
            elevation_target_from(Some(appimage.clone()), fuse.clone()),
            appimage,
            "pkexec must get the .AppImage path, not the FUSE mount root cannot read"
        );
        assert_eq!(elevation_target_from(None, fuse.clone()), fuse);
    }

    #[test]
    fn test_sd_parent_device() {
        assert_eq!(parent_device_name("sda1"), "sda");
        assert_eq!(parent_device_name("sda2"), "sda");
        assert_eq!(parent_device_name("sdb"), "sdb");
        assert_eq!(parent_device_name("sdz1"), "sdz");
    }

    #[test]
    fn test_nvme_parent_device() {
        assert_eq!(parent_device_name("nvme0n1p1"), "nvme0n1");
        assert_eq!(parent_device_name("nvme0n1p2"), "nvme0n1");
        assert_eq!(parent_device_name("nvme1n1p1"), "nvme1n1");
        assert_eq!(parent_device_name("nvme0n1"), "nvme0n1");
    }

    #[test]
    fn test_mmcblk_parent_device() {
        assert_eq!(parent_device_name("mmcblk0p1"), "mmcblk0");
        assert_eq!(parent_device_name("mmcblk0p2"), "mmcblk0");
        assert_eq!(parent_device_name("mmcblk1p1"), "mmcblk1");
        assert_eq!(parent_device_name("mmcblk0"), "mmcblk0");
    }

    #[test]
    fn test_vd_parent_device() {
        assert_eq!(parent_device_name("vda1"), "vda");
        assert_eq!(parent_device_name("vda"), "vda");
    }

    #[test]
    fn test_xvd_parent_device() {
        assert_eq!(parent_device_name("xvda1"), "xvda");
    }

    #[test]
    fn test_unknown_device() {
        assert_eq!(parent_device_name("something"), "something");
    }

    #[test]
    fn md_loop_and_nbd_partitions_name_their_disk() {
        for (part, disk) in [
            ("md0p1", "md0"),
            ("md127", "md127"),
            ("loop3p2", "loop3"),
            ("loop3", "loop3"),
            ("nbd0p1", "nbd0"),
            ("dm-3", "dm-3"),
        ] {
            assert_eq!(parent_device_name(part), disk);
        }
    }

    /// Root on LVM on LUKS on md: every layer and both disks are off limits, another LV is not.
    #[test]
    fn every_layer_under_the_root_filesystem_is_the_system() {
        let mounts = all_mounts_from_str(
            "22 1 253:1 / / rw - ext4 /dev/dm-1 rw\n23 1 253:2 / /mnt/x rw - ext4 /dev/dm-2 rw\n",
        );
        let slaves = |name: &str| -> Vec<String> {
            let under: &[&str] = match name {
                "dm-1" | "dm-2" => &["dm-0"],
                "dm-0" => &["md0p2"],
                "md0" => &["sda2", "nvme0n1p2"],
                _ => &[],
            };
            under.iter().map(|s| s.to_string()).collect()
        };
        let name = |s: &str| s.trim_start_matches("/dev/").to_string();
        let system = system_devices(&mounts, name, &slaves);
        for on in [
            "dm-1",
            "dm-0",
            "md0p2",
            "md0",
            "sda2",
            "sda",
            "nvme0n1p2",
            "nvme0n1",
        ] {
            assert!(system.contains(on), "{on}");
        }
        for off in ["dm-2", "sdb", "sda1"] {
            assert!(!system.contains(off), "{off}");
        }
    }

    /// OSL-001: btrfs `/` and `/home` on one partition kept only the last, so root was missed.
    #[test]
    fn a_source_mounted_twice_keeps_root_and_unmounts_both() {
        let content = "\
22 1 0:30 /@ / rw - btrfs /dev/nvme0n1p3 rw
23 22 0:30 /@home /home rw - btrfs /dev/nvme0n1p3 rw
";
        assert_eq!(
            parse_mountinfo_from_str(content)["/dev/nvme0n1p3"].mount_point,
            "/"
        );
        let all = all_mounts_from_str(content);
        assert_eq!(all.len(), 2);
    }

    #[test]
    fn test_parse_mountinfo() {
        let content = "\
22 1 8:1 / / rw,relatime shared:1 - ext4 /dev/sda1 rw
23 22 8:2 / /home rw,relatime shared:2 - ext4 /dev/sda2 rw
30 22 0:30 / /run/user/1000 rw,nosuid,nodev - tmpfs tmpfs rw
35 22 8:17 / /mnt/usb\\040drive rw,relatime shared:5 - vfat /dev/sdb1 rw
";
        let map = parse_mountinfo_from_str(content);
        assert_eq!(map.len(), 3); // tmpfs excluded (source not /dev/)

        let sda1 = map.get("/dev/sda1").unwrap();
        assert_eq!(sda1.mount_point, "/");
        assert_eq!(sda1.fs_type, "ext4");

        let sda2 = map.get("/dev/sda2").unwrap();
        assert_eq!(sda2.mount_point, "/home");

        let sdb1 = map.get("/dev/sdb1").unwrap();
        assert_eq!(sdb1.mount_point, "/mnt/usb drive");
        assert_eq!(sdb1.fs_type, "vfat");
    }

    #[test]
    fn test_unescape_mountinfo() {
        assert_eq!(unescape_mountinfo("hello"), "hello");
        assert_eq!(unescape_mountinfo("/mnt/usb\\040drive"), "/mnt/usb drive");
        assert_eq!(unescape_mountinfo("/mnt/a\\040b\\011c"), "/mnt/a b\tc");
        assert_eq!(unescape_mountinfo("no\\escape"), "no\\escape");
    }

    #[test]
    fn test_is_physical_block_device() {
        assert!(is_physical_block_device("sda"));
        assert!(is_physical_block_device("nvme0n1"));
        assert!(is_physical_block_device("mmcblk0"));
        assert!(is_physical_block_device("vda"));
        assert!(!is_physical_block_device("loop0"));
        assert!(!is_physical_block_device("loop1"));
        assert!(!is_physical_block_device("ram0"));
        assert!(!is_physical_block_device("dm-0"));
        assert!(!is_physical_block_device("zram0"));
        assert!(!is_physical_block_device("sr0"));
        // R17: the floppy drive is a physical device the user wants to image.
        assert!(is_physical_block_device("fd0"));
        assert!(is_physical_block_device("fd1"));
        assert!(!is_physical_block_device("nbd0"));
    }
}

// ---------------------------------------------------------------------------
// Privileged disk access implementation
// ---------------------------------------------------------------------------

use std::process::Command;

/// Pick the binary pkexec should elevate: `$APPIMAGE` when set, because inside
/// an AppImage `current_exe()` is a /tmp FUSE mount root cannot read.
fn elevation_target_from(appimage: Option<PathBuf>, current_exe: PathBuf) -> PathBuf {
    appimage.unwrap_or(current_exe)
}

/// [`elevation_target_from`] wired to the real environment.
fn elevation_target_path() -> Result<PathBuf> {
    Ok(elevation_target_from(
        std::env::var_os("APPIMAGE").map(PathBuf::from),
        std::env::current_exe()?,
    ))
}

/// Names the file the elevated copy creates once it is up, so the first copy knows to quit.
pub const ELEVATED_READY_ENV: &str = "RUSTY_BACKUP_ELEVATED_READY";

/// A pkexec relaunch under way: this copy stays open until the root copy is up or pkexec fails.
pub struct ElevatedLaunch {
    child: std::process::Child,
    dir: PathBuf,
}

impl ElevatedLaunch {
    /// Block until the root copy is up (Ok) or pkexec gives up (the reason); run it in a job.
    pub fn wait(mut self, cancelled: impl Fn() -> bool) -> Result<()> {
        loop {
            if self.dir.join("ready").exists() {
                return Ok(());
            }
            if let Some(status) = self.child.try_wait()? {
                let said = fs::read_to_string(self.dir.join("stderr.log")).unwrap_or_default();
                let _ = fs::remove_dir_all(&self.dir);
                bail!("{}", elevation_failure(status.code(), &said));
            }
            if cancelled() {
                return Ok(());
            }
            std::thread::sleep(std::time::Duration::from_millis(200));
        }
    }
}

/// The log line for a relaunch that ended: pkexec's own codes first, then what it printed.
fn elevation_failure(code: Option<i32>, stderr: &str) -> String {
    let why = match code {
        Some(126) => "the password prompt was dismissed or the password was refused".to_string(),
        Some(127) => "pkexec could not authorize it (no polkit agent in this session?)".to_string(),
        Some(c) => format!("the root copy exited with code {c} before its window opened"),
        None => "the root copy was killed before its window opened".to_string(),
    };
    let tail: Vec<&str> = stderr
        .lines()
        .map(str::trim)
        .filter(|l| !l.is_empty() && !l.starts_with("MESA"))
        .collect();
    let tail = tail[tail.len().saturating_sub(3)..].join(" | ");
    if tail.is_empty() {
        format!("Could not restart as root: {why}.")
    } else {
        format!("Could not restart as root: {why}. pkexec said: {tail}")
    }
}

#[cfg(test)]
mod elevation_tests {
    use super::elevation_failure;

    #[test]
    fn a_failed_relaunch_says_why() {
        let dismissed = elevation_failure(
            Some(126),
            "Error executing command as another user: Request dismissed\n",
        );
        assert!(dismissed.contains("dismissed or the password was refused"));
        assert!(dismissed
            .ends_with("pkexec said: Error executing command as another user: Request dismissed"));
        let crashed =
            elevation_failure(Some(1), "MESA: noise\n\nGtk-WARNING cannot open display\n");
        assert!(crashed.contains("exited with code 1"));
        assert!(crashed.ends_with("pkexec said: Gtk-WARNING cannot open display"));
        assert_eq!(
            elevation_failure(None, ""),
            "Could not restart as root: the root copy was killed before its window opened."
        );
    }
}

/// In the root copy: say the window is up, so the copy that asked for it quits.
pub fn announce_elevated_ready() {
    if let Some(file) = std::env::var_os(ELEVATED_READY_ENV) {
        std::env::remove_var(ELEVATED_READY_ENV);
        let _ = File::create(file);
    }
}

/// Start a root copy of this application through pkexec; this copy keeps running until it is up.
pub fn relaunch_with_elevation() -> Result<ElevatedLaunch> {
    super::ensure_physical_enabled()?;
    let target = elevation_target_path()?;
    // `args()` panicked on a non-UTF-8 argument (OSL-005); pkexec starts in /root (OSL-006).
    let args = super::args_for_relaunch();

    // Searched on PATH directly; minimal distros ship no `which` (OSL-011).
    let on_path = std::env::var_os("PATH")
        .is_some_and(|p| std::env::split_paths(&p).any(|d| d.join("pkexec").is_file()));
    if !on_path {
        bail!(
            "pkexec not found. Please install policykit-1 or run manually: sudo {}",
            target.display()
        );
    }

    // pkexec strips the environment: these let the root copy reach this display and the real user's files.
    let passthrough_vars = [
        "DISPLAY",
        "WAYLAND_DISPLAY",
        "WAYLAND_SOCKET",
        "XAUTHORITY",
        "XDG_RUNTIME_DIR",
        "HOME",
        "APPIMAGE",
        "ARGV0",
        // A renderer override has to survive elevation, or the relaunch lands back on a crashing default.
        "RUSTY_BACKUP_RENDERER",
        "WGPU_BACKEND",
        // The GTK shell's display backend, so the elevated copy opens where this one did.
        "GDK_BACKEND",
    ];
    let mut env_args: Vec<String> = Vec::new();
    for var in &passthrough_vars {
        if let Ok(val) = std::env::var(var) {
            env_args.push(format!("{}={}", var, val));
        }
    }
    if let Ok(user) = std::env::var("USER") {
        env_args.push(format!("SUDO_USER={}", user));
    }
    env_args.push(format!("SUDO_UID={}", sys::real_uid()));
    env_args.push(format!("SUDO_GID={}", sys::real_gid()));

    let dir = elevation_handshake_dir()?;
    env_args.push(format!(
        "{ELEVATED_READY_ENV}={}",
        dir.join("ready").display()
    ));
    let stderr = File::create(dir.join("stderr.log"))?;
    let child = Command::new("pkexec")
        .arg("env")
        .args(&env_args)
        .arg(&target)
        .args(&args)
        .stdin(std::process::Stdio::null())
        .stdout(std::process::Stdio::null())
        .stderr(stderr)
        .spawn();
    match child {
        Ok(child) => Ok(ElevatedLaunch { child, dir }),
        Err(e) => {
            let _ = fs::remove_dir_all(&dir);
            Err(anyhow::anyhow!(e).context("Failed to start pkexec"))
        }
    }
}

/// A fresh private folder for the ready file and pkexec's output; `create_dir` refuses one planted early.
fn elevation_handshake_dir() -> Result<PathBuf> {
    use std::os::unix::fs::DirBuilderExt;
    let base = std::env::var_os("XDG_RUNTIME_DIR")
        .map(PathBuf::from)
        .filter(|d| d.is_dir())
        .unwrap_or_else(std::env::temp_dir);
    let nanos = std::time::SystemTime::now()
        .duration_since(std::time::UNIX_EPOCH)
        .map(|d| d.subsec_nanos())
        .unwrap_or(0);
    let dir = base.join(format!(
        "rusty-backup-elevate-{}-{nanos}",
        std::process::id()
    ));
    fs::DirBuilder::new().mode(0o700).create(&dir)?;
    Ok(dir)
}

/// Returns the real (non-root) user's home directory when running elevated.
///
/// When the app is relaunched via pkexec, `HOME` and `SUDO_USER` are passed
/// through so we can resolve the original user's home. Falls back to
/// `dirs::home_dir()` if not elevated or if env vars aren't set.
pub fn real_user_home() -> Option<PathBuf> {
    if !sys::is_root() {
        return dirs::home_dir();
    }
    // HOME was passed through pkexec env wrapper
    if let Ok(home) = std::env::var("HOME") {
        let p = PathBuf::from(&home);
        if p != std::path::Path::new("/root") && p.exists() {
            return Some(p);
        }
    }
    // Fallback: resolve SUDO_USER via /home/<user>
    if let Ok(user) = std::env::var("SUDO_USER") {
        let home = PathBuf::from(format!("/home/{}", user));
        if home.exists() {
            return Some(home);
        }
    }
    dirs::home_dir()
}

/// Set permissive umask when running elevated so created files are accessible
/// to the real user. No-op if not root.
///
/// Sets umask to 000 so files are created with mode 666 and directories with
/// mode 777. The real security boundary is the pkexec prompt itself.
pub fn set_permissive_umask_if_elevated() {
    if sys::is_root() {
        sys::clear_umask();
    }
}

/// When running from an AppImage, write the .desktop file and icon into the
/// user's XDG data dirs so Wayland compositors can resolve the window's
/// app_id back to an icon. Wayland has no `_NET_WM_ICON` equivalent, so
/// without these files installed the compositor falls back to a generic
/// placeholder icon regardless of what `with_icon()` does.
///
/// Best-effort: any failure is logged and swallowed. No-op outside AppImage.
pub fn install_appimage_desktop_integration(icon_png: &[u8]) {
    let template = "[Desktop Entry]\n\
         Type=Application\n\
         Name=Rusty Backup\n\
         Comment=Backup and restore vintage computer hard disk images\n\
         Exec=rusty-backup %F\n\
         Icon=rusty-backup\n\
         Categories=Utility;System;\n\
         Terminal=false\n\
         StartupNotify=true\n\
         StartupWMClass=rusty-backup\n";
    install_appimage_entry("rusty-backup", template, icon_png);
}

/// [`install_appimage_desktop_integration`] for any app: `<stem>.desktop` from `template` with
/// its `Exec=` program swapped for the AppImage, and the PNG under the template's `Icon=` name.
pub fn install_appimage_entry(stem: &str, template: &str, icon_png: &[u8]) {
    let appimage = match std::env::var_os("APPIMAGE") {
        Some(p) => PathBuf::from(p),
        None => return,
    };

    let home = match real_user_home() {
        Some(h) => h,
        None => return,
    };
    let data_home = std::env::var_os("XDG_DATA_HOME")
        .map(PathBuf::from)
        .unwrap_or_else(|| home.join(".local/share"));
    let apps_dir = data_home.join("applications");
    let icon_dir = data_home.join("icons/hicolor/256x256/apps");
    let desktop_path = apps_dir.join(format!("{stem}.desktop"));
    let icon_name = template
        .lines()
        .find_map(|l| l.strip_prefix("Icon="))
        .unwrap_or(stem);
    let icon_path = icon_dir.join(format!("{icon_name}.png"));

    let desktop: String = template
        .lines()
        .map(|l| match l.strip_prefix("Exec=") {
            Some(cmd) => {
                let args = cmd.split_once(' ').map(|(_, a)| a).unwrap_or("");
                format!("Exec={} {args}", appimage.display())
                    .trim_end()
                    .to_string()
                    + "\n"
            }
            None => format!("{l}\n"),
        })
        .collect();

    let needs_install = std::fs::read_to_string(&desktop_path)
        .map(|existing| existing != desktop)
        .unwrap_or(true)
        || !icon_path.exists();

    if !needs_install {
        return;
    }

    if let Err(e) = std::fs::create_dir_all(&apps_dir)
        .and_then(|_| std::fs::create_dir_all(&icon_dir))
        .and_then(|_| std::fs::write(&desktop_path, &desktop))
        .and_then(|_| std::fs::write(&icon_path, icon_png))
    {
        log::warn!("Could not install AppImage desktop integration: {e}");
        return;
    }

    log::info!(
        "Installed desktop integration ({} / {})",
        desktop_path.display(),
        icon_path.display()
    );

    // Best-effort cache refresh; succeed silently if either tool is missing.
    let _ = Command::new("update-desktop-database")
        .arg(&apps_dir)
        .status();
    let _ = Command::new("gtk-update-icon-cache")
        .arg("-t")
        .arg(data_home.join("icons/hicolor"))
        .status();
}
