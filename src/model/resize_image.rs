//! Resize Image: one job that copies an image file (or works on it in place), sets its disk size,
//! resizes its partitions and their filesystems, and checks them again.
//!
//! The steps are the existing pieces in order: [`crate::partition::resize::expand_image_file`]
//! grows the file, [`crate::partition::resize::apply_resize`] moves and resizes the entries and
//! patches each filesystem, and the table is written once more at the final disk size so a GPT's
//! backup lands at the new end. `controller::resize_image` drives it; `rb-cli resize-image` runs
//! it headless. See docs/resize_image_wizard_plan.md.

use crate::rbformats::icon_hd;
use std::io::{Read, Seek, SeekFrom, Write};
use std::path::{Path, PathBuf};
use std::sync::{Arc, Mutex};

use anyhow::{bail, Context, Result};

use crate::model::job::JobCtx;
use crate::partition::resize::{apply_resize, compute_resize_plan, detect_vhd};
use crate::partition::{PartitionInfo, PartitionTable};
use disk_core::display::format_size;

const SECTOR: u64 = 512;
const COPY_CHUNK: usize = 1024 * 1024;

/// Bytes a table keeps after its last partition: GPT's backup entries and header, Sun's alternates.
pub fn table_tail(table: &PartitionTable) -> u64 {
    match table {
        PartitionTable::Gpt { .. } => 33 * SECTOR,
        // A Sun label's alternate cylinders sit at the end of the disk, outside every slice.
        PartitionTable::Sun(l) => u64::from(l.acyl) * l.sectors_per_cylinder * SECTOR,
        // Solaris x86 keeps its alternates past the data cylinders, and its partition ends on one.
        PartitionTable::SolarisX86 { label, .. } => {
            (u64::from(label.acyl) + 1) * label.sectors_per_cylinder * SECTOR
        }
        _ => 0,
    }
}

/// An MBR disk with a PReP boot partition: one the MiSTer RS/6000 7248 core boots.
fn is_prep_disk(table: &PartitionTable, partitions: &[PartitionInfo]) -> bool {
    matches!(table, PartitionTable::Mbr(_))
        && partitions
            .iter()
            .any(|p| p.partition_type_byte == part_tables::mbr::PREP_BOOT_TYPE)
}

/// The last byte partitions may reach on a disk of `disk` bytes. See docs/resize_image_wizard_plan.md § 6.
pub fn usable_end(table: &PartitionTable, partitions: &[PartitionInfo], disk: u64) -> u64 {
    let end = disk.saturating_sub(table_tail(table));
    match is_prep_disk(table, partitions) {
        true => part_tables::mbr::prep_ide_reported_sectors(disk / SECTOR)
            .map_or(end, |s| end.min(s * SECTOR)),
        false => end,
    }
}

/// The smallest disk whose [`usable_end`] reaches `end`.
pub fn disk_needed(table: &PartitionTable, partitions: &[PartitionInfo], end: u64) -> u64 {
    let plain = end + table_tail(table);
    match is_prep_disk(table, partitions) {
        true => part_tables::mbr::prep_ide_disk_sectors(end.div_ceil(SECTOR))
            .map_or(plain, |s| plain.max(s * SECTOR)),
        false => plain,
    }
}

/// A bare volume (a superfloppy, an `.hfv`): no table, the one volume is the whole disk.
pub fn is_bare(table: &PartitionTable) -> bool {
    matches!(table, PartitionTable::None { .. })
}

/// An AIX or HP-UX volume group, or a Domain/OS disk: the whole disk resizes as one.
pub fn is_volume_group(table: &PartitionTable) -> bool {
    matches!(
        table,
        PartitionTable::AixLvm(_) | PartitionTable::HpuxLvm(_) | PartitionTable::Apollo(_)
    )
}

/// One volume fills the disk and takes its size: a bare volume or a volume group.
pub fn is_whole_disk(table: &PartitionTable) -> bool {
    is_bare(table) || is_volume_group(table)
}

/// The type string of the one row a volume group shows in Resize Image.
pub const VOLUME_GROUP_ROW: &str = "LVM-PV";

/// A volume group's one row, `(row, label, kind)`: its LVs move with it and grow in their OS.
pub fn volume_group_row(
    table: &PartitionTable,
    disk_size: u64,
) -> Option<(PartitionInfo, String, &'static str)> {
    let (count, kind) = match table {
        PartitionTable::AixLvm(l) => (l.volumes.len(), "AIX LVM"),
        PartitionTable::HpuxLvm(l) => (l.volumes.len(), "HP-UX LVM"),
        PartitionTable::Apollo(l) => (l.volumes.len(), "Domain/OS"),
        _ => return None,
    };
    let domain = matches!(table, PartitionTable::Apollo(_));
    let row = PartitionInfo {
        index: 0,
        type_name: match domain {
            true => "Domain/OS disk".to_string(),
            false => format!("{kind} volume group"),
        },
        partition_type_byte: 0,
        start_lba: 0,
        start_byte: None,
        size_bytes: disk_size,
        bootable: false,
        is_logical: false,
        is_extended_container: false,
        partition_type_string: Some(VOLUME_GROUP_ROW.to_string()),
        hfs_block_size: None,
        rdb_part_block: None,
        drv_name: None,
    };
    let label = match domain {
        true => "logical volume and reserved area".to_string(),
        false => format!("volume group, {count} logical volumes"),
    };
    Some((row, label, kind))
}

/// What a volume group's LVs need afterwards, said once in the wizard.
pub fn volume_group_hint(table: &PartitionTable) -> Option<&'static str> {
    match table {
        PartitionTable::AixLvm(_) => Some(
            "The disk is one AIX volume group: size its logical volumes below, or keep them and the new partitions stay free for chfs in AIX",
        ),
        PartitionTable::HpuxLvm(_) => Some(
            "The disk is one HP-UX volume group: size its logical volumes below, or keep them and the new extents stay free for lvextend in HP-UX",
        ),
        PartitionTable::Apollo(_) => Some(
            "The disk is one Domain/OS logical volume: it takes the disk's size, in whole cylinders, and a shrink moves its files below the new end",
        ),
        _ => None,
    }
}

/// Paging space kept when an AIX volume group shrinks past its free partitions; it holds no data.
const AIX_PAGING_KEEP: u64 = 64 << 20;

/// One AIX LV a shrink can cut: `(LV number, name, partitions now, partitions after, JFS groups)`.
#[derive(Debug, Clone, PartialEq, Eq)]
pub struct LvTrim {
    pub lv: u32,
    pub name: String,
    pub lps: u32,
    pub new_lps: u32,
    /// The groups an AIX JFS keeps, or the blocks an HP-UX VxFS keeps; `None` for paging space.
    pub jfs_ags: Option<u64>,
}

/// The AIX LVs a shrink can cut: each JFS to its last used allocation group, paging to 64 MiB.
pub fn aix_lv_trims<R: Read + Seek>(table: &PartitionTable, file: &mut R) -> Vec<LvTrim> {
    use part_tables::lvm::aix::lv_kind;
    let PartitionTable::AixLvm(lvm) = table else {
        return Vec::new();
    };
    let pp = lvm.pp_size;
    let mut out = Vec::new();
    for (lv, vol) in lvm.volumes.iter().filter(|(_, v)| v.complete) {
        let lps = (vol.size_bytes / pp) as u32;
        let (new_bytes, ags) = match lv_kind(file, vol).as_deref() {
            Some("jfs") => {
                let mut r = part_tables::lvm::ExtentReader::new(&mut *file, vol.runs.clone());
                match fs_unix::jfs1_trim::trim_info(&mut r, 0) {
                    Ok(t) => (t.min_ags * t.ag_bytes, Some(t.min_ags)),
                    Err(_) => continue,
                }
            }
            Some("paging") => (AIX_PAGING_KEEP, None),
            _ => continue,
        };
        let new_lps = (new_bytes.div_ceil(pp) as u32).max(1);
        if new_lps < lps {
            out.push(LvTrim {
                lv: *lv,
                name: vol.name.clone(),
                lps,
                new_lps,
                jfs_ags: ags,
            });
        }
    }
    out
}

/// Free space an HP-UX VxFS keeps through a shrink: HP-UX 11.11 cannot grow it while mounted.
fn hpux_headroom(used: u64) -> u64 {
    (used / 10).max(16 << 20)
}

/// The HP-UX LVs a shrink can cut: each VxFS to its smallest plus headroom, with its extents moved.
pub fn hpux_lv_trims<R: Read + Seek + Send>(table: &PartitionTable, file: &mut R) -> Vec<LvTrim> {
    let PartitionTable::HpuxLvm(lvm) = table else {
        return Vec::new();
    };
    let pe = lvm.pe_size;
    let mut out = Vec::new();
    for (lv, vol) in lvm.volumes.iter().filter(|(_, v)| v.complete) {
        let mut r = part_tables::lvm::ExtentReader::new(&mut *file, vol.runs.clone());
        if fs_unix::vxfs::detect(&mut r, 0).is_none() {
            continue;
        }
        let Ok(t) = fs_unix::vxfs_edit::trim::trim_info_ro(r, 0) else {
            continue;
        };
        let used = t.min_blocks * t.bsize;
        let new_bytes = (used + hpux_headroom(used)).div_ceil(pe) * pe;
        let (lps, new_lps) = ((vol.size_bytes / pe) as u32, (new_bytes / pe) as u32);
        if new_lps < lps {
            out.push(LvTrim {
                lv: *lv,
                name: vol.name.clone(),
                lps,
                new_lps,
                jfs_ags: Some(new_bytes / t.bsize),
            });
        }
    }
    out
}

/// The smallest and largest disk a volume group's physical volume takes; an AIX group's smallest
/// counts its JFS LVs trimmed and its paging space cut.
pub fn volume_group_bounds<R: Read + Seek + Send>(
    table: &PartitionTable,
    file: &mut R,
    disk_size: u64,
) -> Result<part_tables::lvm::pv_resize::PvBounds> {
    let b = match table {
        PartitionTable::AixLvm(_) => {
            let cut: Vec<(u32, u32)> = aix_lv_trims(table, file)
                .iter()
                .map(|t| (t.lv, t.new_lps))
                .collect();
            part_tables::lvm::aix::pv_bounds_with(file, disk_size, &cut)?
        }
        PartitionTable::HpuxLvm(_) => {
            let cut: Vec<(u32, u32)> = hpux_lv_trims(table, file)
                .iter()
                .map(|t| (t.lv, t.new_lps))
                .collect();
            part_tables::lvm::hpux::pv_bounds_with(file, &cut)?
        }
        PartitionTable::Apollo(_) => {
            let b = fs_apollo::domain::domain_disk_bounds(file)?;
            part_tables::lvm::pv_resize::PvBounds {
                floor: b.floor,
                ceiling: b.ceiling,
            }
        }
        _ => bail!("not a volume group"),
    };
    // Whole MiB, so the smallest and largest sizes can be typed back as they read.
    const MIB: u64 = 1 << 20;
    Ok(part_tables::lvm::pv_resize::PvBounds {
        floor: b.floor.div_ceil(MIB) * MIB,
        ceiling: b.ceiling / MIB * MIB,
    })
}

/// Cut one AIX LV: its JFS loses its empty tail groups first, then the LV its tail partitions.
fn trim_aix_lv(
    table: &PartitionTable,
    file: &mut std::fs::File,
    t: &LvTrim,
    log: &mut dyn FnMut(&str),
) -> Result<()> {
    let PartitionTable::AixLvm(lvm) = table else {
        bail!("not an AIX volume group");
    };
    let vol = &lvm
        .volumes
        .iter()
        .find(|(n, _)| *n == t.lv)
        .ok_or_else(|| anyhow::anyhow!("LV {} is gone", t.name))?
        .1;
    if let Some(ags) = t.jfs_ags {
        let mut w = part_tables::lvm::ExtentReader::new(&mut *file, vol.runs.clone());
        fs_unix::jfs1_trim::trim(&mut w, 0, ags).with_context(|| format!("trim {}", t.name))?;
    }
    part_tables::lvm::aix::shrink_lv(file, t.lv, t.new_lps)?;
    let mib = |n: u32| (n as u64 * lvm.pp_size) >> 20;
    log(&format!(
        "{}: {} MiB -> {} MiB{}",
        t.name,
        mib(t.lps),
        mib(t.new_lps),
        if t.jfs_ags.is_some() {
            " (JFS trimmed)"
        } else {
            " (paging space)"
        }
    ));
    Ok(())
}

/// Resize a volume group's physical volume from `old` to `new` bytes, moving what lies past a
/// new end.
fn resize_volume_group(
    table: &PartitionTable,
    file: &mut std::fs::File,
    old: u64,
    new: u64,
    lv_sizes: &[(u32, u64)],
    log: &mut dyn FnMut(&str),
) -> Result<()> {
    if lvs::any_change(table, lv_sizes) {
        lvs::shrink_lvs(table, file, old, lv_sizes, log)?;
        match table {
            PartitionTable::AixLvm(_) => part_tables::lvm::aix::resize_pv(file, old, new, log)?,
            _ => part_tables::lvm::hpux::resize_pv(file, new, log)?,
        }
        return lvs::grow_lvs(file, new, lv_sizes, log);
    }
    match table {
        PartitionTable::AixLvm(_) => {
            // The LVs are cut only when the free partitions alone cannot reach the new size.
            if new < part_tables::lvm::aix::pv_bounds(file, old)?.floor {
                for t in aix_lv_trims(table, file) {
                    trim_aix_lv(table, file, &t, log)?;
                }
            }
            part_tables::lvm::aix::resize_pv(file, old, new, log)?
        }
        PartitionTable::HpuxLvm(lvm) => {
            if new < part_tables::lvm::hpux::pv_bounds(file)?.floor {
                for t in hpux_lv_trims(table, file) {
                    let vol = &lvm
                        .volumes
                        .iter()
                        .find(|(n, _)| *n == t.lv)
                        .expect("listed")
                        .1;
                    let blocks = t.jfs_ags.expect("a VxFS trim");
                    let w = part_tables::lvm::ExtentReader::new(&mut *file, vol.runs.clone());
                    fs_unix::vxfs_edit::trim::shrink(w, 0, blocks, log)
                        .with_context(|| format!("shrink {}", t.name))?;
                    part_tables::lvm::hpux::shrink_lv(file, t.lv, t.new_lps)?;
                    log(&format!(
                        "{}: {} MiB -> {} MiB (VxFS shrunk)",
                        t.name,
                        (t.lps as u64 * lvm.pe_size) >> 20,
                        (t.new_lps as u64 * lvm.pe_size) >> 20
                    ));
                }
            }
            part_tables::lvm::hpux::resize_pv(file, new, log)?
        }
        PartitionTable::Apollo(_) => {
            let made = fs_apollo::domain::resize_domain_disk(file, new, log)?;
            if made != new {
                bail!("the Domain/OS disk came out at {made} bytes, not {new}");
            }
        }
        _ => bail!("not a volume group"),
    }
    Ok(())
}

/// An ICON disk's sector 0 (drive record and table), when `table` is one.
fn icon_record<R: Read + Seek>(table: &PartitionTable, file: &mut R) -> Result<Option<[u8; 512]>> {
    if !matches!(table, PartitionTable::Mbr(m) if m.icon_qnx2) {
        return Ok(None);
    }
    let mut s0 = [0u8; 512];
    file.seek(SeekFrom::Start(0))?;
    file.read_exact(&mut s0)?;
    Ok(icon_hd::is_icon_header(&s0).then_some(s0))
}

/// The tables whose own records hold the disk size, so a new size means writing them again.
fn records_disk_size(table: &PartitionTable) -> bool {
    matches!(
        table,
        PartitionTable::Gpt { .. }
            | PartitionTable::Apm(_)
            | PartitionTable::Next(_)
            | PartitionTable::Sun(_)
            | PartitionTable::Bsd(_)
            | PartitionTable::Rdb(_)
            | PartitionTable::Ahdi(_)
            | PartitionTable::X68k { .. }
            | PartitionTable::SolarisX86 { .. }
    )
}

/// One partition's filesystem check, as both checks (before and after) report it.
#[derive(Debug, Clone, PartialEq, Eq, serde::Serialize, serde::Deserialize)]
pub enum Verdict {
    Clean,
    /// Errors found; `repairable` when Repair can fix at least one.
    Errors {
        count: usize,
        repairable: bool,
    },
    /// This filesystem has no checker.
    NoChecker,
    /// The check itself could not run.
    Failed(String),
}

impl Verdict {
    pub fn text(&self) -> String {
        match self {
            Verdict::Clean => "Clean".to_string(),
            Verdict::Errors { count, repairable } => match repairable {
                true => format!("{count} error(s), repairable"),
                false => format!("{count} error(s)"),
            },
            Verdict::NoChecker => "No checker for this filesystem".to_string(),
            Verdict::Failed(e) => format!("Check failed: {e}"),
        }
    }

    /// Nothing found that should stop a resize.
    pub fn passes(&self) -> bool {
        matches!(self, Verdict::Clean | Verdict::NoChecker)
    }
}

/// The type byte a check opens a partition with (a FAT entry may carry none).
pub fn check_type(part: &PartitionInfo) -> u8 {
    match part.partition_type_byte {
        0 => crate::model::backup_loader::infer_fat_type_byte(part.type_name.as_str()),
        b => b,
    }
}

/// Check the partition at `offset` of `path`, read-only.
pub fn check_partition(path: &Path, offset: u64, part: &PartitionInfo) -> Verdict {
    let ts = part.partition_type_string.as_deref();
    if ts == Some(VOLUME_GROUP_ROW) {
        return check_volume_group(path);
    }
    // A boot blob or swap has nothing to check, which must not read as a failed check.
    if is_raw_partition(path, offset, part) {
        return Verdict::NoChecker;
    }
    match crate::model::fsck_runner::run_fsck(path, offset, check_type(part), ts) {
        Ok(None) => Verdict::NoChecker,
        Ok(Some(r)) if r.errors.is_empty() => Verdict::Clean,
        Ok(Some(r)) => Verdict::Errors {
            count: r.errors.len(),
            repairable: r.repairable,
        },
        Err(e) => Verdict::Failed(format!("{e:#}")),
    }
}

/// A volume group's map reads back whole: one disk, every LV on it, no extent claimed twice.
fn check_volume_group(path: &Path) -> Verdict {
    let mut file = match open_source(path) {
        Ok(f) => f,
        Err(e) => return Verdict::Failed(format!("{e:#}")),
    };
    let len = file.seek(SeekFrom::End(0)).unwrap_or(0);
    let table = match PartitionTable::detect(&mut file) {
        Ok(t) if is_volume_group(&t) => t,
        Ok(_) => return Verdict::Failed("the volume group is gone".to_string()),
        Err(e) => return Verdict::Failed(format!("{e:#}")),
    };
    let incomplete = match &table {
        PartitionTable::AixLvm(l) => l.volumes.iter().filter(|(_, v)| !v.complete).count(),
        PartitionTable::HpuxLvm(l) => l.volumes.iter().filter(|(_, v)| !v.complete).count(),
        PartitionTable::Apollo(_) => match fs_apollo::domain::check_domain_disk(&mut file) {
            Ok(p) => p.len(),
            Err(e) => return Verdict::Failed(format!("{e:#}")),
        },
        _ => 0,
    };
    match volume_group_bounds(&table, &mut file, len) {
        Err(e) => Verdict::Failed(format!("{e:#}")),
        Ok(_) if incomplete > 0 => Verdict::Errors {
            count: incomplete,
            repairable: false,
        },
        Ok(_) => Verdict::Clean,
    }
}

/// No filesystem a resize could fall out of step with: nothing detected, or a swap area.
fn is_raw_partition(path: &Path, offset: u64, part: &PartitionInfo) -> bool {
    if part.type_name.to_ascii_lowercase().contains("swap") && part.partition_type_byte != 0x82 {
        return true;
    }
    let ts = part.partition_type_string.as_deref();
    match open_source(path) {
        Ok(mut f) => matches!(
            crate::fs::in_place_resize_support(&mut f, offset, ts),
            crate::fs::InPlaceResize::NoFilesystem
        ),
        Err(_) => false,
    }
}

/// Repair the partition at `offset` of `path` in place, then check it again.
pub fn repair_partition(path: &Path, offset: u64, part: &PartitionInfo) -> Verdict {
    let ts = part.partition_type_string.as_deref();
    if let Err(e) = crate::model::fsck_runner::run_repair(path, offset, check_type(part), ts) {
        return Verdict::Failed(format!("repair: {e:#}"));
    }
    check_partition(path, offset, part)
}

/// The image is a CHD: every step works on an unpacked raw copy, packed again at the end.
pub fn is_chd(path: &Path) -> bool {
    crate::model::source_reader::is_chd_path(path)
}

/// A 2MG's header, read off the raw file: its disk data starts at `data_offset`.
pub fn twomg_header(path: &Path) -> Option<dsk_apple::twomg::TwoMgHeader> {
    let mut file = std::fs::File::open(path).ok()?;
    dsk_apple::twomg::parse_twomg_header(&mut file)
}

/// The image's bytes as a disk (a CHD decoded as it is read, a 2MG without its header).
fn open_source(path: &Path) -> Result<Box<dyn crate::rbformats::ReadSeek>> {
    match is_chd(path) || twomg_header(path).is_some() {
        true => crate::model::source_reader::open_read(path),
        false => Ok(Box::new(
            std::fs::File::open(path).with_context(|| format!("open {}", path.display()))?,
        )),
    }
}

/// The disk's size in bytes (a VHD's footer not counted), and whether it is a VHD.
pub fn disk_size_of(path: &Path) -> Result<(u64, bool)> {
    if is_chd(path) {
        let mut r = open_source(path)?;
        return Ok((r.seek(SeekFrom::End(0))?, false));
    }
    if let Some(hdr) = twomg_header(path) {
        return Ok((hdr.data_length, false));
    }
    let mut file = std::fs::File::open(path).with_context(|| format!("open {}", path.display()))?;
    let len = file.seek(SeekFrom::End(0))?;
    Ok(match detect_vhd(&mut file, len) {
        true => (len - SECTOR, true),
        false => (len, false),
    })
}

/// What the wizard learns about a partition before it plans.
#[derive(Debug, Clone, PartialEq, Eq, serde::Serialize, serde::Deserialize)]
pub struct PartProbe {
    pub index: usize,
    /// `Some(name)`: a filesystem with no in-place resizer, so the partition keeps its size.
    pub fixed: Option<String>,
    /// The smallest size its filesystem shrinks to, when known.
    pub minimum: Option<u64>,
    /// A classic HFS volume's allocation block size, which caps how far it grows in place.
    pub hfs_block: Option<u32>,
    /// A filesystem its own OS grows once the partition is bigger: the command to run.
    pub os_grows: Option<String>,
    /// A volume group's logical volumes, each sized on its own.
    #[serde(default)]
    pub lvs: Vec<lvs::LvProbe>,
    /// A volume group's geometry: the extents a disk of a given size holds.
    #[serde(default)]
    pub pv: Option<part_tables::lvm::pv_resize::PvGeometry>,
}

/// Classic HFS (an MDB without an embedded HFS+ volume): its allocation block size.
pub fn classic_hfs_block(file: &mut (impl Read + Seek), offset: u64) -> Option<u32> {
    let mut mdb = [0u8; 512];
    file.seek(SeekFrom::Start(offset + 1024)).ok()?;
    file.read_exact(&mut mdb).ok()?;
    let embedded = &mdb[124..126] == b"H+" || &mdb[124..126] == b"HX";
    (&mdb[0..2] == b"BD" && !embedded)
        .then(|| u32::from_be_bytes([mdb[20], mdb[21], mdb[22], mdb[23]]))
}

/// The largest size classic HFS reaches in place at `block` bytes per allocation block.
pub fn hfs_ceiling(block: u32) -> u64 {
    fs_mac::hfv::max_volume_for_block_size(block)
}

/// Probe each partition of `path`: can its filesystem resize, and how small can it go.
pub fn probe(path: &Path, partitions: &[PartitionInfo], ctx: &JobCtx) -> Result<Vec<PartProbe>> {
    use crate::fs::{InPlaceResize, MinimumResult};
    let mut out = Vec::new();
    for p in partitions.iter().filter(|p| !p.is_extended_container) {
        if ctx.is_cancelled() {
            bail!("cancelled");
        }
        ctx.set_phase(format!("Reading partition {}", p.index + 1));
        let ts = p.partition_type_string.as_deref();
        let mut file = open_source(path)?;
        if ts == Some(VOLUME_GROUP_ROW) {
            let table = PartitionTable::detect(&mut file)?;
            let (fixed, minimum) = match volume_group_bounds(&table, &mut file, p.size_bytes) {
                Ok(b) => (None, Some(b.floor.min(p.size_bytes))),
                Err(e) => (Some(format!("{e:#}")), None),
            };
            out.push(PartProbe {
                index: p.index,
                fixed,
                minimum,
                hfs_block: None,
                os_grows: None,
                lvs: lvs::probe_lvs(&table, &mut file, p.size_bytes),
                pv: lvs::geometry(&table, &mut file, p.size_bytes).ok(),
            });
            continue;
        }
        let hfs_block = classic_hfs_block(&mut file, p.byte_offset());
        let os_grows = crate::fs::grown_by_its_os(&mut file, p.byte_offset()).map(String::from);
        let fixed = match crate::fs::in_place_resize_support(&mut file, p.byte_offset(), ts) {
            InPlaceResize::Unsupported(_) if os_grows.is_some() => None,
            InPlaceResize::Unsupported(name) => Some(
                crate::fs::in_place_resize_reason(&mut file, p.byte_offset())
                    .unwrap_or_else(|| name.to_string()),
            ),
            _ => None,
        };
        let minimum = match fixed {
            // It grows in its OS but never shrinks: its size now is its smallest.
            None if os_grows.is_some() => Some(p.size_bytes),
            Some(_) => None,
            None => match crate::fs::partition_minimum_size(
                open_source(path)?,
                p.byte_offset(),
                check_type(p),
                ts,
                p.size_bytes,
                true,
                None,
                &|_| {},
            ) {
                MinimumResult::Computed { in_place, .. } => in_place.map(|m| m.min(p.size_bytes)),
                _ => None,
            },
        };
        // A filesystem that moves its own data on a shrink goes below its last used block.
        let minimum = match fixed {
            None => crate::fs::shrink_floor_for(&mut file, p.byte_offset())
                .map(|f| f.min(p.size_bytes))
                .or(minimum),
            Some(_) => minimum,
        };
        out.push(PartProbe {
            index: p.index,
            fixed,
            minimum,
            hfs_block,
            os_grows,
            lvs: Vec::new(),
            pv: None,
        });
    }
    Ok(out)
}

/// What one resize writes.
#[derive(Debug, Clone)]
pub struct ResizeImageRequest {
    pub source: PathBuf,
    /// Write a resized copy here; `None` changes `source` itself.
    pub copy_to: Option<PathBuf>,
    pub table: PartitionTable,
    pub partitions: Vec<PartitionInfo>,
    pub alignment_sectors: u64,
    /// The disk's new size in bytes (a VHD's footer is not counted).
    pub disk_size: u64,
    /// `(partition index, new size in bytes)` for each partition that changes.
    pub sizes: Vec<(usize, u64)>,
    /// Check every resized or moved filesystem once the write is done.
    pub check_after: bool,
    /// `(index, errors)` the check before found and the user chose to resize anyway: the check
    /// after passes a volume that has no more than these.
    pub known_errors: Vec<(usize, usize)>,
    /// Classic HFS partitions rebuilt at a new allocation block size: `(index, block size)`.
    pub rebuild: Vec<(usize, u32)>,
    /// A volume group's logical volumes that change: `(LV number, new size in bytes)`.
    pub lv_sizes: Vec<(u32, u64)>,
}

impl ResizeImageRequest {
    /// The file the steps write to.
    pub fn target(&self) -> &Path {
        self.copy_to.as_deref().unwrap_or(self.source.as_path())
    }
}

/// The steps of one resize, in the order they run.
#[derive(Debug, Clone, Copy, PartialEq, Eq, serde::Serialize, serde::Deserialize)]
pub enum Step {
    /// A CHD is decoded into a raw work file.
    Unpack,
    Copy,
    Rebuild,
    Grow,
    Partitions,
    Place,
    Finish,
    Check,
    /// The work file is encoded into the resized CHD.
    Pack,
}

impl Step {
    pub fn label(self) -> &'static str {
        match self {
            Step::Unpack => "Unpack the CHD",
            Step::Copy => "Copy the image",
            Step::Rebuild => "Rebuild the HFS volume with larger blocks",
            Step::Grow => "Grow the file",
            Step::Partitions => "Move and resize the partitions",
            Step::Place => "Write the rebuilt HFS volume",
            Step::Finish => "Set the disk size",
            Step::Check => "Check the volumes again",
            Step::Pack => "Pack the CHD",
        }
    }
}

#[derive(Debug, Clone, PartialEq, Eq, serde::Serialize, serde::Deserialize)]
pub enum StepState {
    Pending,
    Running,
    Done(String),
    Failed(String),
}

/// What a running resize has done so far, shared with the controller.
#[derive(Debug, Default, Clone, serde::Serialize, serde::Deserialize)]
pub struct Progress {
    pub steps: Vec<(Step, StepState)>,
    pub lines: Vec<String>,
    /// The check after the write: `(partition index, verdict)`.
    pub checks: Vec<(usize, Verdict)>,
}

pub type SharedProgress = Arc<Mutex<Progress>>;

/// Where everything stands before the write: the plan the steps carry out.
#[derive(Debug, Clone, serde::Serialize, serde::Deserialize)]
pub struct Layout {
    pub old_disk_size: u64,
    pub is_vhd: bool,
    /// A CHD source: the codecs and hunk size its resized copy is packed with.
    pub chd: Option<([u32; 4], u32)>,
    pub space: Space,
    pub plans: Vec<crate::partition::resize::PartitionResizePlan>,
    /// Where the last partition ends once resized.
    pub data_end: u64,
    /// A 2MG source: where its disk data starts. The volume and the header resize together.
    #[serde(default)]
    pub twomg_offset: Option<u64>,
}

/// The free space a resize needs where it writes, and how much there is.
#[derive(Debug, Clone, PartialEq, Eq, serde::Serialize, serde::Deserialize)]
pub struct Space {
    pub dir: PathBuf,
    pub needed: u64,
    /// `None` when the system does not say.
    pub free: Option<u64>,
}

/// What `req` needs free beside its output: a copy, a growth, or a CHD's raw work file and repack.
fn space_needed(req: &ResizeImageRequest, old: u64, chd: bool) -> Result<Space> {
    let dir = req
        .target()
        .parent()
        .filter(|d| !d.as_os_str().is_empty())
        .unwrap_or(Path::new("."))
        .to_path_buf();
    let needed = match (chd, req.copy_to.is_some()) {
        (true, _) => {
            // The raw work file at full size, then the new CHD (about the old one, scaled).
            let packed = std::fs::metadata(&req.source)?.len();
            let scaled = (packed as u128 * req.disk_size as u128 / old.max(1) as u128) as u64;
            req.disk_size + scaled
        }
        (false, true) => req.disk_size + SECTOR,
        (false, false) => req.disk_size.saturating_sub(old),
    };
    Ok(Space {
        free: crate::os::available_space(&dir),
        dir,
        needed,
    })
}

/// A bare volume's one plan: from its whole old size to the whole new disk.
fn bare_plan(
    req: &ResizeImageRequest,
    old: u64,
) -> Result<Vec<crate::partition::resize::PartitionResizePlan>> {
    let index = req.partitions.first().map_or(0, |p| p.index);
    if req
        .sizes
        .iter()
        .any(|(i, s)| *i != index || *s != req.disk_size)
    {
        bail!("a bare volume is the whole disk: it takes the disk's size");
    }
    Ok(vec![crate::partition::resize::PartitionResizePlan {
        index,
        old_start_lba: 0,
        old_size_bytes: old,
        new_start_lba: 0,
        new_size_bytes: req.disk_size,
        needs_data_move: false,
        move_delta_bytes: 0,
    }])
}

/// A CHD's packing settings (codecs, hunk size), or why it cannot be resized here.
#[cfg(feature = "chd")]
fn chd_settings(path: &Path) -> Result<([u32; 4], u32)> {
    let shape = crate::rbformats::chd::chd_shape(path)?;
    if shape.has_parent {
        bail!(
            "{} is a child CHD that depends on a parent file; merge it into a standalone CHD \
             first (chdman copy)",
            path.display()
        );
    }
    if !shape.is_hd {
        bail!("{} is not a hard-disk CHD", path.display());
    }
    Ok((shape.codecs, shape.hunk_bytes))
}

#[cfg(not(feature = "chd"))]
fn chd_settings(_path: &Path) -> Result<([u32; 4], u32)> {
    bail!("this build has no CHD support; resize a raw image or use the full build")
}

/// Plan `req` against the image as it is now; every refusal is found here, before a write.
pub fn plan(req: &ResizeImageRequest) -> Result<Layout> {
    let chd = match is_chd(&req.source) {
        true => Some(chd_settings(&req.source)?),
        false => None,
    };
    let mut file = open_source(&req.source)?;
    let len = file.seek(SeekFrom::End(0))?;
    let twomg = twomg_header(&req.source);
    let is_vhd = chd.is_none() && twomg.is_none() && detect_vhd(&mut file, len);
    let old_disk_size = match (&twomg, is_vhd) {
        (Some(h), _) => h.data_length,
        (None, true) => len - SECTOR,
        (None, false) => len,
    };
    if twomg.is_some() && !is_bare(&req.table) {
        bail!("a 2MG holds one volume; this one holds a partition table");
    }
    if req.disk_size % SECTOR != 0 {
        bail!("the disk size must be a whole number of 512-byte sectors");
    }
    let room = old_disk_size.max(req.disk_size);
    let plans = match (req.sizes.is_empty(), is_whole_disk(&req.table)) {
        (true, _) => Vec::new(),
        // The volume starts at 0 and is the disk: it takes the disk's new size, in place.
        (false, true) => bare_plan(req, old_disk_size)?,
        (false, false) => compute_resize_plan(
            req.partitions.as_slice(),
            req.sizes.as_slice(),
            req.alignment_sectors,
            room,
        )?,
    };
    let data_end = req
        .partitions
        .iter()
        // A logical counts once it is resized; until then its container covers it.
        .filter(|p| !p.is_logical || plans.iter().any(|r| r.index == p.index))
        .map(|p| match plans.iter().find(|r| r.index == p.index) {
            Some(r) => r.new_start_lba * SECTOR + r.new_size_bytes,
            None => p.byte_offset() + p.size_bytes,
        })
        .max()
        .unwrap_or(0);
    let needed = disk_needed(&req.table, &req.partitions, data_end);
    if req.disk_size < needed {
        bail!(
            "the partitions need {} but the disk would be {}",
            format_size(needed),
            format_size(req.disk_size)
        );
    }
    let lv_change = lvs::any_change(&req.table, &req.lv_sizes);
    if plans.is_empty() && req.disk_size == old_disk_size && !lv_change {
        bail!("nothing to change: the disk and every partition keep their size");
    }
    if let Some(max) = icon_record(&req.table, &mut file)?.and_then(|s0| icon_hd::max_sectors(&s0))
    {
        if req.disk_size / SECTOR > max {
            bail!(
                "an ICON1 / LEXICON disk (WD1002 MFM controller) holds at most {} ({max} sectors: \
                 1,024 cylinders x 8 heads x 17 sectors)",
                format_size(max * SECTOR)
            );
        }
    }
    for &(index, block) in &req.rebuild {
        let size = plans
            .iter()
            .find(|r| r.index == index)
            .map(|r| r.new_size_bytes)
            .ok_or_else(|| anyhow::anyhow!("partition {} is rebuilt but not resized", index + 1))?;
        if size > hfs_ceiling(block) {
            bail!(
                "partition {} at {} is past classic HFS's largest volume ({})",
                index + 1,
                format_size(size),
                format_size(hfs_ceiling(block))
            );
        }
    }
    // FAT keeps its cluster size in place, so its width (and TOS's 32766) caps the grow.
    let tos = matches!(req.table, PartitionTable::Ahdi(_));
    for r in plans.iter().filter(|r| r.new_size_bytes > r.old_size_bytes) {
        let at = r.old_start_lba * SECTOR;
        let limit = crate::fs::grow_limit_for(&mut file, at, tos)?;
        if let Some((limit, why)) = limit.filter(|(l, _)| r.new_size_bytes > *l) {
            bail!(
                "partition {} grows to {} at most: {}",
                r.index + 1,
                format_size(limit),
                why
            );
        }
    }
    if is_volume_group(&req.table) && lv_change {
        lvs::check_sizes(
            &req.table,
            &mut file,
            old_disk_size,
            req.disk_size,
            &req.lv_sizes,
        )?;
    } else if is_volume_group(&req.table) {
        let b = volume_group_bounds(&req.table, &mut file, old_disk_size)?;
        if matches!(req.table, PartitionTable::Apollo(_)) {
            let cyl = fs_apollo::domain::domain_disk_bounds(&mut file)?.cylinder;
            if req.disk_size % cyl != 0 {
                bail!(
                    "a Domain/OS disk is a whole number of cylinders: {} each",
                    format_size(cyl)
                );
            }
        }
        if req.disk_size < b.floor || req.disk_size > b.ceiling {
            bail!(
                "the volume group fits a disk of {} to {}",
                format_size(b.floor),
                format_size(b.ceiling)
            );
        }
    } else {
        let patched: Vec<_> = plans
            .iter()
            .filter(|p| !req.rebuild.iter().any(|(i, _)| *i == p.index))
            .cloned()
            .collect();
        rehearse(&mut file, &patched)?;
    }
    let space = space_needed(req, old_disk_size, chd.is_some())?;
    if let Some(free) = space.free.filter(|f| *f < space.needed) {
        bail!(
            "this needs about {} free in {}, and there is {}",
            format_size(space.needed),
            space.dir.display(),
            format_size(free)
        );
    }
    Ok(Layout {
        old_disk_size,
        is_vhd,
        chd,
        space,
        plans,
        data_end,
        twomg_offset: twomg.map(|h| h.data_offset),
    })
}

/// Resize each filesystem on an overlay first: the engine writes the table before it patches a
/// filesystem, so a refusal found there would leave the disk half-written.
fn rehearse<R: Read + Seek>(
    file: &mut R,
    plans: &[crate::partition::resize::PartitionResizePlan],
) -> Result<()> {
    for p in plans
        .iter()
        .filter(|p| p.new_size_bytes != p.old_size_bytes)
    {
        let mut overlay = crate::partition::overlay::Overlay::new(&mut *file);
        let mut quiet = |_: &str| {};
        let offset = p.old_start_lba * SECTOR;
        let verb = match p.new_size_bytes < p.old_size_bytes {
            true => "shrink",
            false => "grow",
        };
        crate::fs::resize_filesystem_from(
            &mut overlay,
            offset,
            None,
            p.old_size_bytes,
            p.new_size_bytes,
            &mut quiet,
        )
        .with_context(|| {
            format!(
                "partition {} cannot {verb} to {}",
                p.index + 1,
                format_size(p.new_size_bytes)
            )
        })?;
    }
    Ok(())
}

/// The steps `req` runs, in order.
pub fn steps(req: &ResizeImageRequest, layout: &Layout) -> Vec<Step> {
    let mut steps = Vec::new();
    if layout.chd.is_some() {
        steps.push(Step::Unpack);
    } else if req.copy_to.is_some() {
        steps.push(Step::Copy);
    }
    if !req.rebuild.is_empty() {
        steps.push(Step::Rebuild);
    }
    let twomg = layout.twomg_offset.is_some();
    if req.disk_size > layout.old_disk_size && !twomg {
        steps.push(Step::Grow);
    }
    // A 2MG's header and volume take the new size together, in the one step.
    let lv_change = lvs::any_change(&req.table, &req.lv_sizes);
    if !layout.plans.is_empty() || (twomg && req.disk_size != layout.old_disk_size) || lv_change {
        steps.push(Step::Partitions);
    }
    if !req.rebuild.is_empty() {
        steps.push(Step::Place);
    }
    // A VHD resize writes a footer at the last partition's end, which Finish clears.
    if !twomg
        && (req.disk_size != layout.old_disk_size || (layout.is_vhd && !layout.plans.is_empty()))
    {
        steps.push(Step::Finish);
    }
    if req.check_after {
        steps.push(Step::Check);
    }
    if layout.chd.is_some() {
        steps.push(Step::Pack);
    }
    steps
}

fn set_state(shared: &SharedProgress, step: Step, state: StepState) {
    let mut p = crate::model::worker::lock_status(&**shared);
    if let Some(s) = p.steps.iter_mut().find(|(s, _)| *s == step) {
        s.1 = state;
    }
}

fn line(shared: &SharedProgress, text: &str) {
    crate::model::worker::lock_status(&**shared)
        .lines
        .push(text.to_string());
}

/// Run every step of `req`; a failed step stops the rest, and a copy that failed is removed.
pub fn run(req: &ResizeImageRequest, ctx: &JobCtx, shared: &SharedProgress) -> Result<()> {
    let layout = plan(req)?;
    let steps = steps(req, &layout);
    crate::model::worker::lock_status(&**shared).steps =
        steps.iter().map(|s| (*s, StepState::Pending)).collect();
    // A CHD is worked on as a raw file beside its output, removed however the run ends.
    let work = match layout.chd {
        Some(_) => Scratch(Some(scratch_path(req, &layout, "work.img"))),
        None => Scratch(None),
    };
    let work_path = work.0.clone().unwrap_or_else(|| req.target().to_path_buf());
    // A copy that refused to overwrite an existing file must not remove it on the way out (MWR-009).
    let preexisting = req.copy_to.is_some() && req.target().exists();
    let mut rebuilt = Vec::new();
    for step in steps {
        if ctx.is_cancelled() {
            settle_rebuilt(req, shared, &rebuilt);
            bail!("cancelled before \"{}\"", step.label());
        }
        set_state(shared, step, StepState::Running);
        ctx.set_phase(step.label());
        match run_step(step, req, &layout, &work_path, ctx, shared, &mut rebuilt) {
            Ok(note) => set_state(shared, step, StepState::Done(note)),
            Err(e) => {
                let msg = format!("{e:#}");
                set_state(shared, step, StepState::Failed(msg.clone()));
                settle_rebuilt(req, shared, &rebuilt);
                if !preexisting
                    && req.copy_to.is_some()
                    && (layout.chd.is_none() || step == Step::Pack)
                {
                    let _ = std::fs::remove_file(req.target());
                    line(
                        shared,
                        "The unfinished copy was removed; the original is unchanged.",
                    );
                }
                bail!("{}: {msg}", step.label());
            }
        }
    }
    Ok(())
}

/// After a stopped run: a copy's rebuilt volumes go (the original is whole); in place they are
/// the only copy of the volume, so they stay and are named.
fn settle_rebuilt(
    req: &ResizeImageRequest,
    shared: &SharedProgress,
    rebuilt: &[(usize, std::fs::File, PathBuf)],
) {
    for (index, _, path) in rebuilt {
        if req.copy_to.is_some() {
            let _ = std::fs::remove_file(path);
        } else {
            line(
                shared,
                &format!(
                    "The rebuilt volume of partition {} is kept at {}.",
                    index + 1,
                    path.display()
                ),
            );
        }
    }
}

/// A file the run makes for itself, removed when the run ends.
struct Scratch(Option<PathBuf>);

impl Drop for Scratch {
    fn drop(&mut self) {
        if let Some(p) = &self.0 {
            let _ = std::fs::remove_file(p);
        }
    }
}

/// `.NAME.resize-WHAT` beside the output, so a rename onto it stays on one filesystem.
fn scratch_path(req: &ResizeImageRequest, layout: &Layout, what: &str) -> PathBuf {
    let stem = req
        .target()
        .file_stem()
        .map(|s| s.to_string_lossy().into_owned())
        .unwrap_or_else(|| "image".to_string());
    layout.space.dir.join(format!(".{stem}.resize-{what}"))
}

#[allow(clippy::too_many_arguments)]
fn run_step(
    step: Step,
    req: &ResizeImageRequest,
    layout: &Layout,
    target: &Path,
    ctx: &JobCtx,
    shared: &SharedProgress,
    rebuilt: &mut Vec<(usize, std::fs::File, PathBuf)>,
) -> Result<String> {
    let mut log = |m: &str| line(shared, m);
    match step {
        Step::Unpack => {
            unpack(req.source.as_path(), target, ctx)?;
            Ok(format!("{} raw", format_size(layout.old_disk_size)))
        }
        Step::Pack => {
            pack(req, layout, target, ctx, &mut log)?;
            Ok(format!("to {}", req.target().display()))
        }
        Step::Copy => {
            copy_file(req.source.as_path(), target, ctx)?;
            Ok(format!("to {}", target.display()))
        }
        Step::Rebuild => {
            for &(index, block) in &req.rebuild {
                let (volume, path) = rebuild_hfs(req, layout, target, index, block, &mut log)?;
                rebuilt.push((index, volume, path));
            }
            Ok(format!("{} volume(s)", rebuilt.len()))
        }
        Step::Place => {
            for (index, volume, path) in rebuilt.iter_mut() {
                let plan = layout.plans.iter().find(|r| r.index == *index);
                let start = plan.map_or(0, |r| r.new_start_lba * SECTOR);
                place_volume(volume, target, start, ctx)?;
                let _ = std::fs::remove_file(path);
                log(&format!("Partition {}: rebuilt volume written", *index + 1));
            }
            Ok(format!("{} volume(s)", rebuilt.len()))
        }
        Step::Grow => {
            let add = req.disk_size - layout.old_disk_size;
            crate::partition::resize::expand_image_file(target, add, &mut log)?;
            Ok(format!("{} added", format_size(add)))
        }
        Step::Partitions if is_volume_group(&req.table) => {
            let mut file = open_rw(target)?;
            ctx.set_can_cancel(false);
            let old = layout.old_disk_size;
            resize_volume_group(
                &req.table,
                &mut file,
                old,
                req.disk_size,
                &req.lv_sizes,
                &mut log,
            )?;
            ctx.set_can_cancel(true);
            let what = match req.table {
                PartitionTable::Apollo(_) => "the Domain/OS disk",
                _ => "the volume group",
            };
            Ok(format!("{what}, to {}", format_size(req.disk_size)))
        }
        Step::Partitions if is_bare(&req.table) => {
            // No table to edit: the volume itself takes the new size (the file grew first).
            let mut file = open_rw(target)?;
            match layout.twomg_offset {
                Some(base) if req.disk_size > layout.old_disk_size => {
                    dsk_apple::twomg::resize_twomg_container(&mut file, req.disk_size)?;
                    crate::fs::resize_filesystem_for(&mut file, base, req.disk_size, &mut log)?;
                }
                Some(base) => {
                    crate::fs::resize_filesystem_for(&mut file, base, req.disk_size, &mut log)?;
                    dsk_apple::twomg::resize_twomg_container(&mut file, req.disk_size)?;
                }
                None => crate::fs::resize_filesystem_for(&mut file, 0, req.disk_size, &mut log)?,
            }
            file.flush()?;
            Ok(format!("the volume, to {}", format_size(req.disk_size)))
        }
        Step::Partitions => {
            let mut file = open_rw(target)?;
            let len = file.seek(SeekFrom::End(0))?;
            let is_vhd = detect_vhd(&mut file, len);
            ctx.set_can_cancel(false);
            apply_resize(
                &mut file,
                layout.plans.as_slice(),
                &req.table,
                false,
                is_vhd,
                len,
                &mut |done, total| ctx.set_bytes(done, total),
                &mut log,
            )?;
            ctx.set_can_cancel(true);
            let changed = layout
                .plans
                .iter()
                .filter(|p| p.new_size_bytes != p.old_size_bytes || p.needs_data_move)
                .count();
            Ok(format!("{changed} partition(s) changed"))
        }
        Step::Finish => {
            finish(target, req, layout, &mut log)?;
            Ok(format_size(req.disk_size))
        }
        Step::Check => {
            let checks = check_after(target, req, layout);
            let known = |i: usize| {
                req.known_errors
                    .iter()
                    .find(|k| k.0 == i)
                    .map_or(0, |k| k.1)
            };
            let bad = checks
                .iter()
                .filter(|(i, v)| match v {
                    Verdict::Errors { count, .. } => *count > known(*i),
                    v => !v.passes(),
                })
                .count();
            let carried = checks.iter().filter(|(_, v)| !v.passes()).count() - bad;
            crate::model::worker::lock_status(&**shared).checks = checks;
            match (bad, carried) {
                (0, 0) => Ok("all clean".to_string()),
                (0, n) => Ok(format!(
                    "no new problems ({n} volume(s) keep the errors they had before)"
                )),
                (n, _) => bail!("{n} volume(s) report problems"),
            }
        }
    }
}

fn open_rw(path: &Path) -> Result<std::fs::File> {
    std::fs::OpenOptions::new()
        .read(true)
        .write(true)
        .open(path)
        .with_context(|| format!("open {} for writing", path.display()))
}

/// Stream `from` into a new file at `to`, never replacing one that is there.
fn copy_file(from: &Path, to: &Path, ctx: &JobCtx) -> Result<()> {
    let mut src = std::fs::File::open(from)?;
    let total = src.metadata()?.len();
    let mut dst = std::fs::OpenOptions::new()
        .write(true)
        .create_new(true)
        .open(to)
        .with_context(|| format!("create {}", to.display()))?;
    let mut buf = vec![0u8; COPY_CHUNK];
    let mut done = 0u64;
    loop {
        if ctx.is_cancelled() {
            bail!("cancelled");
        }
        let n = src.read(&mut buf)?;
        if n == 0 {
            break;
        }
        dst.write_all(&buf[..n])?;
        done += n as u64;
        ctx.set_bytes(done, total);
    }
    dst.flush()?;
    Ok(())
}

/// Decode the CHD at `from` into a new raw file at `to`; zero runs are skipped, so it stays sparse.
fn unpack(from: &Path, to: &Path, ctx: &JobCtx) -> Result<()> {
    let mut src = open_source(from)?;
    let total = src.seek(SeekFrom::End(0))?;
    src.seek(SeekFrom::Start(0))?;
    let mut dst = std::fs::OpenOptions::new()
        .write(true)
        .create_new(true)
        .open(to)
        .with_context(|| format!("create {}", to.display()))?;
    let mut buf = vec![0u8; COPY_CHUNK];
    let mut done = 0u64;
    while done < total {
        if ctx.is_cancelled() {
            bail!("cancelled");
        }
        let want = (total - done).min(COPY_CHUNK as u64) as usize;
        src.read_exact(&mut buf[..want])?;
        match buf[..want].iter().all(|b| *b == 0) {
            true => {
                dst.seek(SeekFrom::Current(want as i64))?;
            }
            false => dst.write_all(&buf[..want])?,
        }
        done += want as u64;
        ctx.set_bytes(done, total);
    }
    dst.set_len(total)?;
    dst.flush()?;
    Ok(())
}

/// Encode the work file into the resized CHD with the source's codecs and hunk size; in place,
/// the new CHD replaces the source only once it is whole.
#[cfg(feature = "chd")]
fn pack(
    req: &ResizeImageRequest,
    layout: &Layout,
    work: &Path,
    ctx: &JobCtx,
    log: &mut impl FnMut(&str),
) -> Result<()> {
    use crate::rbformats::chd_options::ChdOptions;
    let (codecs, hunk_size) = layout.chd.unwrap_or_default();
    let opts = ChdOptions { hunk_size, codecs };
    let total = req.disk_size;
    let in_place = req.copy_to.is_none();
    // A copy packs to a hidden name beside its target, never a sibling that may be a user's file (MWR-008).
    let base = match in_place {
        true => scratch_path(req, layout, "pack"),
        false => {
            let stem = req
                .target()
                .file_stem()
                .unwrap_or_default()
                .to_string_lossy();
            req.target().with_file_name(format!(".{stem}-resize-pack"))
        }
    };
    let packed = base.with_extension("chd");
    let _gone = Scratch(Some(packed.clone()));
    let mut reader = std::io::BufReader::new(std::fs::File::open(work)?);
    crate::rbformats::chd::compress_chd_expand(
        &mut reader,
        &base,
        total,
        Some(opts),
        &mut |done| ctx.set_bytes(done, total),
        &|| ctx.is_cancelled(),
        log,
    )?;
    match in_place {
        true => crate::os::replace_file(&packed, &req.source)
            .with_context(|| format!("replace {}", req.source.display()))?,
        false => std::fs::rename(&packed, req.target())?,
    }
    Ok(())
}

#[cfg(not(feature = "chd"))]
fn pack(
    _req: &ResizeImageRequest,
    _layout: &Layout,
    _work: &Path,
    _ctx: &JobCtx,
    _log: &mut impl FnMut(&str),
) -> Result<()> {
    bail!("this build has no CHD support")
}

/// Clone partition `index`'s HFS volume, read from the untouched source, into a temp file at its
/// new size and `block`; then clear the old volume's signature so the table resize leaves it be.
fn rebuild_hfs(
    req: &ResizeImageRequest,
    layout: &Layout,
    work: &Path,
    index: usize,
    block: u32,
    log: &mut impl FnMut(&str),
) -> Result<(std::fs::File, PathBuf)> {
    let part = req
        .partitions
        .iter()
        .find(|p| p.index == index)
        .ok_or_else(|| anyhow::anyhow!("no partition {}", index + 1))?;
    let size = layout
        .plans
        .iter()
        .find(|r| r.index == index)
        .map_or(part.size_bytes, |r| r.new_size_bytes);
    let source = open_source(&req.source)?;
    let mut fs = fs_mac::hfs::HfsFilesystem::open(source, part.byte_offset())
        .map_err(|e| anyhow::anyhow!("open the HFS volume: {e}"))?;
    let name = fs.volume_summary().volume_name;
    // Named and kept until placed: the old volume's head is zeroed below, so if a later step
    // fails this file is the only copy of the volume (MWR-002).
    let kept = scratch_path(req, layout, &format!("rebuilt-{}.hfs", index + 1));
    let mut out = std::fs::OpenOptions::new()
        .read(true)
        .write(true)
        .create_new(true)
        .open(&kept)
        .with_context(|| format!("creating {}", kept.display()))?;
    log(&format!(
        "Partition {}: rebuilding \"{name}\" at {} with {} KiB blocks",
        index + 1,
        format_size(size),
        block / 1024
    ));
    let (_, report) =
        match fs_mac::hfs_clone::clone_hfs_at(&mut fs, &mut out, 0, size, block, &name) {
            Ok(r) => r,
            Err(e) => {
                let _ = std::fs::remove_file(&kept);
                bail!("rebuild: {e}");
            }
        };
    for (path, why) in report.errors.iter().chain(report.skipped.iter()) {
        log(&format!("  {path}: {why}"));
    }
    log(&format!(
        "Partition {}: {} file(s), {} folder(s) copied",
        index + 1,
        report.files_copied,
        report.dirs_copied
    ));
    let mut target = open_rw(work)?;
    target.seek(SeekFrom::Start(part.byte_offset()))?;
    target.write_all(&[0u8; 3 * SECTOR as usize])?;
    Ok((out, kept))
}

/// Stream a rebuilt volume into the image at `start`.
fn place_volume(volume: &mut std::fs::File, target: &Path, start: u64, ctx: &JobCtx) -> Result<()> {
    let total = volume.seek(SeekFrom::End(0))?;
    volume.seek(SeekFrom::Start(0))?;
    let mut out = open_rw(target)?;
    out.seek(SeekFrom::Start(start))?;
    let mut buf = vec![0u8; COPY_CHUNK];
    let mut done = 0u64;
    loop {
        let n = volume.read(&mut buf)?;
        if n == 0 {
            break;
        }
        out.write_all(&buf[..n])?;
        done += n as u64;
        ctx.set_bytes(done, total);
    }
    out.flush()?;
    Ok(())
}

/// Bring the file to the new disk size and write the table for it (a GPT's backup at the end).
fn finish(
    path: &Path,
    req: &ResizeImageRequest,
    layout: &Layout,
    log: &mut impl FnMut(&str),
) -> Result<()> {
    let mut file = open_rw(path)?;
    let is_vhd = layout.is_vhd;
    let new = req.disk_size;
    let old_tail = layout.old_disk_size.saturating_sub(table_tail(&req.table));
    // A shrink cuts the file; a VHD's footer goes back at its new end.
    if new < layout.old_disk_size {
        file.set_len(new)?;
    }
    if is_vhd {
        file.set_len(new)?;
        file.seek(SeekFrom::Start(new))?;
        file.write_all(&dsk_vm::vhd::build_vhd_footer(new))?;
    }
    // Old records now in free space (a backup table, a VHD footer at the old end or the last
    // partition's end): clear them so no reader mistakes them for live ones.
    let footer = if is_vhd { SECTOR } else { 0 };
    for (at, bytes) in [
        (old_tail, table_tail(&req.table)),
        (layout.data_end, footer),
        (layout.old_disk_size, footer),
    ] {
        if bytes > 0 && at >= layout.data_end && at + bytes <= new {
            file.seek(SeekFrom::Start(at))?;
            file.write_all(&vec![0u8; bytes as usize])?;
        }
    }
    if records_disk_size(&req.table) {
        file.seek(SeekFrom::Start(0))?;
        let table = PartitionTable::detect(&mut file).context("read the resized table")?;
        crate::partition::editor::apply_edits(&mut file, &table, &[], new, log)?;
    }
    if matches!(req.table, PartitionTable::Sgi(_)) {
        fit_sgi_header(&mut file, new, log)?;
    }
    // An ICON disk's drive record holds the disk's size and geometry: its driver reads both.
    if let Some(mut s0) = icon_record(&req.table, &mut file)? {
        icon_hd::resize_record(&mut s0, new / SECTOR).map_err(|e| anyhow::anyhow!(e))?;
        file.seek(SeekFrom::Start(0))?;
        file.write_all(&s0)?;
        let (cyl, heads, spt) = icon_hd::geometry(&s0);
        log(&format!(
            "ICON drive record: {cyl} cylinders x {heads} heads x {spt} sectors (an emulator such \
             as DREM needs Tracks={cyl}, Sides={heads}, Sectors={spt})"
        ));
        if new > layout.old_disk_size {
            log("Its QNX 2 partitions keep their size: the new space is free for a new partition");
        }
    }
    file.flush()?;
    log(&format!("Disk size set to {}", format_size(new)));
    Ok(())
}

/// Rewrite an SGI volume header for a disk of `new` bytes, and clear any swap slot it moved.
fn fit_sgi_header(file: &mut std::fs::File, new: u64, log: &mut impl FnMut(&str)) -> Result<()> {
    let mut s0 = [0u8; 512];
    file.seek(SeekFrom::Start(0))?;
    file.read_exact(&mut s0)?;
    let mut vh = part_tables::sgi::SgiVolumeHeader::parse(&s0)?;
    let moved = part_tables::sgi::fit_to_disk(&mut vh, new / SECTOR)?;
    file.seek(SeekFrom::Start(0))?;
    file.write_all(&vh.to_bytes())?;
    for m in moved {
        // Swap keeps nothing across a move, and its new blocks held the old volume's data.
        file.seek(SeekFrom::Start(m.first * SECTOR))?;
        let zero = vec![0u8; COPY_CHUNK];
        let mut left = m.blocks * SECTOR;
        while left > 0 {
            let n = left.min(COPY_CHUNK as u64) as usize;
            file.write_all(&zero[..n])?;
            left -= n as u64;
        }
        log(&format!(
            "SGI swap slot {} now at block {} for {} blocks, cleared",
            m.index, m.first, m.blocks
        ));
    }
    log("SGI volume header written for the new disk size");
    Ok(())
}

/// Check every partition the resize touched, where it now starts.
fn check_after(path: &Path, req: &ResizeImageRequest, layout: &Layout) -> Vec<(usize, Verdict)> {
    req.partitions
        .iter()
        .filter(|p| !p.is_extended_container)
        .filter_map(|p| {
            let plan = layout.plans.iter().find(|r| r.index == p.index)?;
            let touched = plan.new_size_bytes != plan.old_size_bytes || plan.needs_data_move;
            let offset = plan.new_start_lba * SECTOR;
            touched.then(|| (p.index, check_partition(path, offset, p)))
        })
        .collect()
}

#[cfg(feature = "remote")]
pub mod daemon;
pub mod lvs;

/// Where a resize runs: on this machine's file, or by the daemon that serves a remote image.
#[derive(Clone)]
pub enum Backend {
    Local,
    /// The daemon runs each step on its copy (`model::resize_image::daemon`); in place only.
    #[cfg(feature = "remote")]
    Remote(crate::model::inspect_runner::RemoteImage),
}

impl Backend {
    pub fn is_remote(&self) -> bool {
        !matches!(self, Backend::Local)
    }

    pub fn disk_size(&self, path: &Path) -> Result<(u64, bool)> {
        match self {
            Backend::Local => disk_size_of(path),
            #[cfg(feature = "remote")]
            Backend::Remote(conn) => match remote_step(conn, WireOp::DiskSize)? {
                Response::ResizeDiskSize { size, vhd } => Ok((size, vhd)),
                other => Err(anyhow::anyhow!("unexpected reply: {other:?}")),
            },
        }
    }

    pub fn probe(
        &self,
        path: &Path,
        partitions: &[PartitionInfo],
        ctx: &JobCtx,
    ) -> Result<Vec<PartProbe>> {
        match self {
            Backend::Local => probe(path, partitions, ctx),
            #[cfg(feature = "remote")]
            Backend::Remote(conn) => {
                let indices = partitions.iter().map(|p| p.index).collect();
                match remote_step(conn, WireOp::Probe { indices })? {
                    Response::ResizeProbes { probes } => Ok(probes),
                    other => Err(anyhow::anyhow!("unexpected reply: {other:?}")),
                }
            }
        }
    }

    /// Check (or with `repair`, repair) one partition's filesystem.
    pub fn check(&self, path: &Path, part: &PartitionInfo, repair: bool) -> Verdict {
        match self {
            Backend::Local if repair => repair_partition(path, part.byte_offset(), part),
            Backend::Local => check_partition(path, part.byte_offset(), part),
            #[cfg(feature = "remote")]
            Backend::Remote(conn) => {
                let index = part.index;
                let op = match repair {
                    true => WireOp::Repair { index },
                    false => WireOp::Check { index },
                };
                match remote_step(conn, op) {
                    Ok(Response::ResizeVerdict { verdict }) => verdict,
                    Ok(other) => Verdict::Failed(format!("unexpected reply: {other:?}")),
                    Err(e) => Verdict::Failed(format!("{e:#}")),
                }
            }
        }
    }

    pub fn plan(&self, req: &ResizeImageRequest) -> Result<Layout> {
        match self {
            Backend::Local => plan(req),
            #[cfg(feature = "remote")]
            Backend::Remote(conn) => match remote_step(conn, WireOp::Plan(wire_job(req)))? {
                Response::ResizeLayout { layout } => Ok(layout),
                other => Err(anyhow::anyhow!("unexpected reply: {other:?}")),
            },
        }
    }

    pub fn run(
        &self,
        req: &ResizeImageRequest,
        ctx: &JobCtx,
        shared: &SharedProgress,
    ) -> Result<()> {
        match self {
            Backend::Local => run(req, ctx, shared),
            #[cfg(feature = "remote")]
            Backend::Remote((conn, path)) => {
                // The daemon cannot be stopped part way, as a local in-place resize cannot.
                ctx.set_can_cancel(false);
                let mut c = crate::model::worker::lock_status(&**conn);
                c.resize_run(path, wire_job(req), &mut |p| {
                    *crate::model::worker::lock_status(&**shared) = p;
                })
            }
        }
    }
}

#[cfg(feature = "remote")]
use crate::remote::protocol::{Response, WireResizeOp as WireOp};

#[cfg(feature = "remote")]
fn remote_step(conn: &crate::model::inspect_runner::RemoteImage, op: WireOp) -> Result<Response> {
    crate::model::worker::lock_status(&*conn.0).resize_step(conn.1.as_str(), op)
}

/// The wizard's choices as the daemon takes them, with the partitions the client saw.
#[cfg(feature = "remote")]
fn wire_job(req: &ResizeImageRequest) -> crate::remote::protocol::WireResizeJob {
    crate::remote::protocol::WireResizeJob {
        disk_size: req.disk_size,
        sizes: req.sizes.clone(),
        check_after: req.check_after,
        rebuild: req.rebuild.clone(),
        expect: daemon::expect_of(&req.partitions),
        known_errors: req.known_errors.clone(),
        lv_sizes: req.lv_sizes.clone(),
    }
}

#[cfg(test)]
mod tests;
