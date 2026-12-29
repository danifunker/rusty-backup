use fs_8bit::andos;
use fs_adfs::adfs;
use fs_amiga::affs;
use fs_apfs::apfs;
use fs_apple2::apple_dos;
pub mod archive_fs;
use fs_8bit::atari_dos;
use fs_unix::bfs;
use fs_unix::btrfs;
pub mod carve;
use fs_8bit::cbm;
pub mod copy;
use fs_8bit::dfs;
use fs_cpm::cpm;
use fs_cpm::cpm_diskdefs;
pub mod dir_import;
pub mod image_import;
use fs_8bit::dragondos;
use fs_unix::efs;
use fs_unix::efs_resize;
use fs_unix::efs_v1;
use fs_unix::efs_v1_resize;
pub mod entry;
use fs_pc::exfat;
/// Moved to fs-pc with the rest of the exFAT code (FSG-024); kept here for its callers.
pub use fs_pc::exfat_clone::grow_exfat_past_its_fat;
pub mod export_selection;
use disk_core::filesystem;
use disk_core::fsck;
use fs_mac::hfs;
use fs_pc::fat;
use fs_unix::ext;
pub mod hfs_boot;
pub mod hfs_clone;
pub mod hfs_rebuild;
pub mod profile_volume;
use fs_8bit::lif;
use fs_apollo::domain;
use fs_dec::ods;
use fs_hpfs::hpfs;
use fs_mac::hfsplus;
use fs_mac::hfsplus_wrapper_clone;
use fs_mac::lisa;
use fs_pc::human68k;
use fs_unix::jfs;
use fs_unix::jfs1;
pub use hfsplus::resolve_apple_hfs;
pub mod mac_archive_import;
pub mod mac_scsi_bless;
pub mod make_bootable;
use fs_mac::mfs;
use fs_pc::ntfs;
use fs_unix::minix;
use fs_unix::ofs;
#[cfg(feature = "optical")]
pub mod optical_fs;
use fs_8bit::oric;
use fs_8bit::os9;
use fs_amiga::pfs3;
use fs_apple2::prodos;
pub mod prodos_types;
use fs_8bit::qdos;
use fs_8bit::qdos_mdv;
pub mod qnx2;
use fs_qnx::qnx4;
use fs_qnx::qnx6;
use fs_unix::reiserfs;
pub mod replace;
use dsk_tape::sun2tape;
use dsk_tape::sun2tape_edit;
use fs_8bit::rsdos;
use fs_8bit::ti99;
use fs_8bit::trdos;
use fs_amiga::sfs;
use fs_squashfs::squashfs;
use fs_squashfs::squashfs_edit;
pub mod tree;
use fs_apple2::ucsd;
use fs_unix::ufs;
use fs_unix::vxfs;
use fs_unix::vxfs_edit;
use fs_xfs::xfs;
pub mod zstd_stream;

use std::io::{Read, Seek, SeekFrom, Write};

pub use btrfs::{resize_btrfs_in_place, validate_btrfs_integrity, CompactBtrfsReader};
pub use exfat::{
    patch_exfat_hidden_sectors, resize_exfat_in_place, validate_exfat_integrity, CompactExfatReader,
};
pub use ext::{resize_ext_in_place, validate_ext_integrity, CompactExtReader, ExtFilesystem};
pub use fat::{
    patch_bpb_hidden_sectors, resize_fat_in_place, set_fat_clean_flags, validate_fat_integrity,
    CompactFatReader,
};
use filesystem::FilesystemError;
pub use filesystem::{
    CreateDirectoryOptions, CreateFileOptions, EditStatus, EditableFilesystem, Filesystem,
    ResourceForkSource,
};
pub use fsck::{FsckIssue, FsckResult, FsckStats, OrphanedEntry, RepairReport};
pub use hfs::{
    hfs_max_growable_size, resize_hfs_in_place, validate_hfs_integrity, CompactHfsReader,
};
pub use hfsplus::{resize_hfsplus_in_place, validate_hfsplus_integrity, CompactHfsPlusReader};
pub use jfs::CompactJfsReader;
pub use ntfs::{
    patch_ntfs_hidden_sectors, resize_ntfs_in_place, validate_ntfs_integrity, CompactNtfsReader,
};
pub use prodos::{resize_prodos_in_place, validate_prodos_integrity, CompactProDosReader};
pub use qdos::resize_qdos_in_place;
pub use reiserfs::CompactReiserFsReader;
pub use ufs::CompactUfsReader;

/// Update the BPB/VBR hidden-sectors / partition-offset field for whichever
/// filesystem is present at `partition_offset`. Each per-FS patcher checks
/// its own magic and is a no-op on mismatch, so this is safe to call
/// unconditionally during restore. HFS / HFS+ have no LBA-dependent VBR
/// field and are intentionally absent from the dispatch list.
pub fn patch_hidden_sectors_for(
    file: &mut (impl Read + Write + Seek),
    partition_offset: u64,
    start_lba: u64,
    log_cb: &mut impl FnMut(&str),
) -> anyhow::Result<()> {
    fat::patch_bpb_hidden_sectors(file, partition_offset, start_lba, log_cb)?;
    ntfs::patch_ntfs_hidden_sectors(file, partition_offset, start_lba, log_cb)?;
    exfat::patch_exfat_hidden_sectors(file, partition_offset, start_lba, log_cb)?;
    Ok(())
}

/// `bytes` as the FAT (saturated to 32 bits), NTFS and exFAT sector counts the resizers take.
pub fn native_sectors(
    file: &mut (impl Read + Seek),
    partition_offset: u64,
    bytes: u64,
) -> anyhow::Result<(u32, u64, u64)> {
    let (bps, exfat_bps) = native_sector_sizes(file, partition_offset)?;
    Ok((
        u32::try_from(bytes / bps).unwrap_or(u32::MAX),
        bytes / bps,
        bytes / exfat_bps,
    ))
}

/// The sector sizes a FAT/NTFS BPB and an exFAT VBR count in; 512 where neither is present.
fn native_sector_sizes(
    file: &mut (impl Read + Seek),
    partition_offset: u64,
) -> anyhow::Result<(u64, u64)> {
    let mut vbr = [0u8; 512];
    file.seek(SeekFrom::Start(partition_offset))?;
    if file.read_exact(&mut vbr).is_err() {
        return Ok((512, 512));
    }
    let bps = u64::from(u16::from_le_bytes([vbr[11], vbr[12]]));
    let bps = if matches!(bps, 512 | 1024 | 2048 | 4096) {
        bps
    } else {
        512
    };
    let exfat = if &vbr[3..11] == b"EXFAT   " && (9..=12).contains(&vbr[0x6C]) {
        1u64 << vbr[0x6C]
    } else {
        512
    };
    Ok((bps, exfat))
}

/// Resize like [`resize_filesystem_for`], but refuse to shrink a filesystem it has no resizer for.
pub fn resize_filesystem_from(
    file: &mut (impl Read + Write + Seek),
    partition_offset: u64,
    partition_type_string: Option<&str>,
    old_size_bytes: u64,
    new_size_bytes: u64,
    log_cb: &mut impl FnMut(&str),
) -> anyhow::Result<()> {
    if new_size_bytes < old_size_bytes {
        if let InPlaceResize::Unsupported(name) =
            in_place_resize_support(file, partition_offset, partition_type_string)
        {
            anyhow::bail!(
                "{name} cannot shrink in place from {} to {}; nothing in it would be kept past the cut",
                disk_core::display::format_size(old_size_bytes),
                disk_core::display::format_size(new_size_bytes)
            );
        }
    }
    resize_filesystem_for(file, partition_offset, new_size_bytes, log_cb)
}

/// True when `partition_offset` holds an HFS wrapper around HFS+, which is then left as it is.
fn wrapped_hfsplus_guard(
    file: &mut (impl Read + Seek),
    partition_offset: u64,
    new_size_bytes: u64,
    log_cb: &mut impl FnMut(&str),
) -> anyhow::Result<bool> {
    let mut mdb = [0u8; 512];
    file.seek(SeekFrom::Start(partition_offset + 1024))?;
    if file.read_exact(&mut mdb).is_err() {
        return Ok(false);
    }
    let sig = u16::from_be_bytes([mdb[0], mdb[1]]);
    let embed = u16::from_be_bytes([mdb[124], mdb[125]]);
    if sig != 0x4244 || (embed != 0x482B && embed != 0x4858) {
        return Ok(false);
    }
    let blocks = u64::from(u16::from_be_bytes([mdb[18], mdb[19]]));
    let block_size = u64::from(u32::from_be_bytes([mdb[20], mdb[21], mdb[22], mdb[23]]));
    let first_alloc = u64::from(u16::from_be_bytes([mdb[28], mdb[29]]));
    let declared = first_alloc * 512 + blocks * block_size + 1024;
    if new_size_bytes < declared {
        anyhow::bail!(
            "a wrapped HFS+ volume cannot shrink in place from {} to {}",
            disk_core::display::format_size(declared),
            disk_core::display::format_size(new_size_bytes)
        );
    }
    log_cb("Wrapped HFS+ volume: left at its size inside the larger partition");
    Ok(true)
}

/// Resize whichever filesystem is present at `partition_offset` to
/// `new_size_bytes`. Each per-FS resize is a no-op when its magic doesn't
/// match, so this is safe to call without first probing the type. Use this
/// for code paths (like VHD export reconstruction) that don't already track
/// the filesystem type — code paths that *do* know the type should call
/// the per-FS resize directly.
pub fn resize_filesystem_for(
    file: &mut (impl Read + Write + Seek),
    partition_offset: u64,
    new_size_bytes: u64,
    log_cb: &mut impl FnMut(&str),
) -> anyhow::Result<()> {
    // Counts go in the volume's own sector size; 512 grew a 2048-bps or 4Kn volume 4-8x (FSG-001).
    let (bps, exfat_bps) = native_sector_sizes(file, partition_offset)?;
    let new_sectors_u32 = u32::try_from(new_size_bytes / bps).unwrap_or(u32::MAX);
    let new_sectors_u64 = new_size_bytes / bps;
    let exfat_sectors = new_size_bytes / exfat_bps;
    // Read before any resizer writes: HFS and ext check only a 2-byte magic at +1024, which a
    // FAT's own table can hold, so they run only on the volume detection names (FSG-002).
    let detected = detect_filesystem_type(file, partition_offset);
    // FAT says it declined only through its bool, so a shrink it refused is caught here.
    let fat_resized = fat::resize_fat_in_place(file, partition_offset, new_sectors_u32, log_cb)?;
    if fat_resized {
        fat::recount_fat32_free(file, partition_offset, log_cb)?;
    }
    if !fat_resized && detected == "fat" {
        let declared = fat::fat_declared_bytes(file, partition_offset)?;
        if declared > new_size_bytes {
            anyhow::bail!(
                "FAT cannot shrink in place from {} to {} (see the log for why)",
                disk_core::display::format_size(declared),
                disk_core::display::format_size(new_size_bytes)
            );
        }
    }
    // Human68k SHARP/KG HDD volumes (0x60 BRA.S jump, big-endian BPB + FAT)
    // are rejected by resize_fat_in_place; route them to the Human68k resizer.
    // It takes a byte size because these disks use 1024-byte logical sectors,
    // not the 512-byte unit the FAT path assumes. No-op for non-SHARP/KG BPBs.
    human68k::resize_human68k_in_place(file, partition_offset, new_size_bytes, log_cb)?;
    ntfs::resize_ntfs_in_place(file, partition_offset, new_sectors_u64, log_cb)?;
    // A packed stream ends before the sector after the volume, where NTFS keeps its spare boot sector.
    ntfs::ensure_backup_boot_sector(file, partition_offset, log_cb)?;
    exfat::resize_exfat_in_place(file, partition_offset, exfat_sectors, log_cb)?;
    grow_exfat_past_its_fat(file, partition_offset, new_size_bytes, log_cb)?;
    // The classic resizer would rewrite a wrapper's MDB and leave the HFS+ inside untouched.
    let mac = matches!(detected, "hfs" | "hfsplus");
    if mac && !wrapped_hfsplus_guard(file, partition_offset, new_size_bytes, log_cb)? {
        hfs::resize_hfs_in_place(file, partition_offset, new_size_bytes, log_cb)?;
        hfsplus::resize_hfsplus_in_place(file, partition_offset, new_size_bytes, log_cb)?;
    }
    if detected == "ext" {
        ext::resize_ext_in_place(file, partition_offset, new_size_bytes, log_cb)?;
    }
    if detected == "ufs" {
        fs_unix::ufs_resize::resize_ufs_in_place(file, partition_offset, new_size_bytes, log_cb)?;
    }
    if detected == "ods" {
        fs_dec::ods::resize::resize_ods_in_place(file, partition_offset, new_size_bytes, log_cb)?;
    }
    btrfs::resize_btrfs_in_place(file, partition_offset, new_size_bytes, log_cb)?;
    sfs::resize_sfs_in_place(file, partition_offset, new_size_bytes, log_cb)?;
    pfs3::resize_pfs3_in_place(file, partition_offset, new_size_bytes, log_cb)?;
    affs::resize_affs_in_place(file, partition_offset, new_size_bytes, log_cb)?;
    efs_resize::resize_efs_in_place(file, partition_offset, new_size_bytes, log_cb)?;
    efs_v1_resize::resize_efs_v1_in_place(file, partition_offset, new_size_bytes, log_cb)?;
    qdos::resize_qdos_in_place(file, partition_offset, new_size_bytes, log_cb)?;
    prodos::resize_prodos_in_place(file, partition_offset, new_size_bytes, log_cb)?;
    if detected == "os9" {
        os9::resize_os9_in_place(file, partition_offset, new_size_bytes, log_cb)?;
    }
    if detected == "hpfs" {
        fs_hpfs::resize::resize_hpfs_in_place(file, partition_offset, new_size_bytes, log_cb)?;
    }
    if detected == "fep" {
        fs_fep::fep::resize_fep_in_place(file, partition_offset, new_size_bytes, log_cb)?;
    }
    if detected == "bfs" {
        if let Some(size) = bfs_resize_target(file, partition_offset, new_size_bytes, log_cb) {
            fs_unix::bfs_resize::resize_bfs_in_place(file, partition_offset, size, log_cb)?;
        }
    }
    Ok(())
}

/// What a BFS resize to `new_size_bytes` does: a grow it cannot make in full stops at its limit,
/// or leaves the volume as it is, since a volume smaller than its partition is still whole.
fn bfs_resize_target(
    file: &mut (impl Read + Seek),
    partition_offset: u64,
    new_size_bytes: u64,
    log_cb: &mut impl FnMut(&str),
) -> Option<u64> {
    use fs_unix::bfs_resize::{bfs_grow_limit, bfs_resize_blocker, bfs_volume_bytes};
    let current = bfs_volume_bytes(file, partition_offset)?;
    if new_size_bytes <= current {
        return Some(new_size_bytes);
    }
    if let Some(why) = bfs_resize_blocker(file, partition_offset) {
        log_cb(&format!(
            "{why}; left at its size inside the larger partition"
        ));
        return None;
    }
    let limit = bfs_grow_limit(file, partition_offset)?;
    if new_size_bytes > limit {
        log_cb(&format!(
            "BFS: grown to {}, the most it reaches with its journal kept; the rest of the \
             partition is unused",
            disk_core::display::format_size(limit)
        ));
        return (limit > current).then_some(limit);
    }
    Some(new_size_bytes)
}

/// The CP/M parameters of the +3DOS partition at `offset`, from its IDEDOS entry's XDPB.
fn idedos_plus3_dpb<R: Read + Seek>(
    reader: &mut R,
    offset: u64,
) -> Result<cpm_diskdefs::Dpb, FilesystemError> {
    use part_tables::idedos::{IdedosTable, Plus3Dpb, TYPE_PLUS3DOS};
    let table = IdedosTable::detect(reader)
        .ok_or_else(|| FilesystemError::InvalidData("no IDEDOS table on this disk".into()))?;
    let entry = table
        .partitions()
        .find(|e| e.kind == TYPE_PLUS3DOS && table.start_lba(e) * 512 == offset)
        .ok_or_else(|| FilesystemError::InvalidData("no +3DOS partition starts here".into()))?;
    let x = Plus3Dpb::parse(&entry.raw);
    Ok(cpm_diskdefs::Dpb {
        name: "idedos_plus3",
        spt: x.spt,
        bsh: x.bsh,
        blm: x.blm,
        exm: x.exm,
        dsm: x.dsm,
        drm: x.drm,
        al0: x.al0,
        al1: x.al1,
        cks: x.cks,
        off: x.off,
        psh: x.psh,
        phm: x.phm,
        sector_size: 128,
        tracks: 0,
    })
}

/// The most bytes the volume at `partition_offset` grows to in place, and why, where it has a
/// ceiling short of its partition: a cluster size it keeps, a field width. `tos` is an AHDI disk.
/// The smallest size a filesystem that moves its own data on a shrink reaches, when it is one.
pub fn shrink_floor_for(file: &mut (impl Read + Seek), partition_offset: u64) -> Option<u64> {
    fs_dec::ods::shrink::ods_shrink_floor(file, partition_offset)
}

pub fn grow_limit_for(
    file: &mut (impl Read + Seek),
    partition_offset: u64,
    tos: bool,
) -> anyhow::Result<Option<(u64, &'static str)>> {
    if let Some(l) = fat::fat_grow_limit(file, partition_offset, tos.then_some(32766))? {
        let why = match tos {
            true => "TOS reads 32766 clusters at its cluster size",
            false => "the most clusters its FAT holds at its cluster size",
        };
        return Ok(Some((l, why)));
    }
    if let Some(l) = human68k::human68k_grow_limit(file, partition_offset)? {
        return Ok(Some((l, "FAT16 at its cluster size")));
    }
    if let Some(l) = os9::os9_grow_limit(file, partition_offset) {
        return Ok(Some((l, "what OS-9's bitmap holds at its cluster size")));
    }
    if let Ok(dpb) = idedos_plus3_dpb(file, partition_offset) {
        let max = if dpb.dsm < 256 { 255 } else { u16::MAX };
        let bytes = u64::from(dpb.off) * u64::from(dpb.spt) * 128
            + (u64::from(max) + 1) * dpb.block_size() as u64;
        return Ok(Some((
            bytes,
            "the most blocks its directory entries address",
        )));
    }
    if fs_hpfs::hpfs::looks_like_hpfs(file, partition_offset) {
        let max = u64::from(fs_hpfs::resize::HPFS_MAX_SECTORS) * 512;
        return Ok(Some((max, "the most OS/2 mounts")));
    }
    if let Some(l) = fs_unix::bfs_resize::bfs_grow_limit(file, partition_offset) {
        return Ok(Some((
            l,
            "what its bitmap reaches with 1,536 journal blocks (or its own, if fewer) left",
        )));
    }
    Ok(None)
}

/// A grow of this filesystem reads the new space, so it must be zeroed first. FAT, exFAT, ODS-2
/// and UFS (which zeroes its own inode tables) never trust what is there, so need no zero-fill.
pub(crate) fn grow_reads_new_space<R: Read + Seek>(reader: &mut R, partition_offset: u64) -> bool {
    !matches!(
        detect_filesystem_type(reader, partition_offset),
        "fat" | "exfat" | "ufs" | "ods" | "os9" | "hpfs" | "fep" | "bfs"
    )
}

/// Whether [`resize_filesystem_for`] can actually patch what lives at
/// `partition_offset`.
///
/// Every per-FS resizer silently no-ops when its magic doesn't match, which is
/// what makes that function safe to call blind — but it also means a caller
/// cannot tell "patched" from "did nothing". A partition resize that moves the
/// table entry while leaving the filesystem's own idea of its size behind
/// produces a volume whose two halves disagree, so a destructive caller has to
/// ask *first*.
pub enum InPlaceResize {
    /// A filesystem [`resize_filesystem_for`] will patch.
    Supported(&'static str),
    /// A filesystem we recognise but have no in-place resizer for. Resizing
    /// the partition around it would leave it inconsistent.
    Unsupported(&'static str),
    /// Nothing recognisable — a raw / swap / boot-blob partition (the MiSTer's
    /// 0xA2 SPL region, say). There is no filesystem metadata to fall out of
    /// step, so resizing the table entry alone is safe.
    NoFilesystem,
}

/// Filesystems `resize_filesystem_for` knows how to patch, by the name
/// [`detect_filesystem_type`] reports. Amiga SFS / PFS3 are not detected by
/// magic at the partition offset — they arrive with an RDB type string, which
/// [`in_place_resize_support`] checks separately.
const IN_PLACE_RESIZABLE: &[&str] = &[
    "fat", "ntfs", "exfat", "hfs", "hfsplus", "ext", "btrfs", "efs", "efs_v1", "qdos", "affs",
    "prodos", "human68k", "ufs", "ods", "os9", "hpfs", "fep", "bfs",
];

/// Classify the filesystem at `partition_offset` for in-place resizing.
///
/// `partition_type_string` is the RDB / APM type when the caller has one; the
/// Amiga filesystems are identified that way rather than by a superblock magic
/// at the partition's first sector.
pub fn in_place_resize_support<R: Read + Seek>(
    reader: &mut R,
    partition_offset: u64,
    partition_type_string: Option<&str>,
) -> InPlaceResize {
    if let Some(s) = partition_type_string {
        if is_amiga_dos_type(s) {
            return InPlaceResize::Supported("AFFS");
        }
        if is_amiga_pfs3_type(s) {
            return InPlaceResize::Supported("PFS3");
        }
        if is_amiga_sfs_type(s) {
            return InPlaceResize::Supported("SFS");
        }
        if s == "human68k" {
            return InPlaceResize::Supported("Human68k");
        }
        // CP/M keeps no free map: the IDEDOS edit sets the XDPB's block count.
        if s == "IDEDOS:03" {
            return InPlaceResize::Supported("+3DOS");
        }
    }
    let detected = detect_filesystem_type(reader, partition_offset);
    if detected == "unknown" {
        // Only the type string names these (no magic at the partition start), so one is no "nothing" (FSG-003).
        const TYPE_ONLY: &[&str] = &[
            "CP/M",
            "LIF",
            "Apple Lisa File System",
            "Alto BFS",
            "Acorn DFS",
            "QDOS",
            "ANDOS",
        ];
        let named = partition_type_string
            .map(|s| fs_name_for(0, Some(s)))
            .filter(|n| TYPE_ONLY.contains(n));
        return match named {
            Some(name) => InPlaceResize::Unsupported(name),
            None => InPlaceResize::NoFilesystem,
        };
    }
    if detected == "fat" && fat::lacks_bpb(reader, partition_offset) {
        return InPlaceResize::Unsupported("FAT without a BPB (DOS 1.x)");
    }
    if detected == "ext" {
        if let Some(why) = ext::resize_blocker(reader, partition_offset) {
            return InPlaceResize::Unsupported(why);
        }
    }
    if detected == "ods"
        && fs_dec::ods::resize::ods_grow_blocker(reader, partition_offset).is_some()
    {
        return InPlaceResize::Unsupported(
            "Files-11 ODS (this volume cannot grow; see the reason given)",
        );
    }
    if detected == "ufs" && fs_unix::ufs_resize::ufs_superblock_is_stale(reader, partition_offset) {
        return InPlaceResize::NoFilesystem;
    }
    if detected == "ufs"
        && fs_unix::ufs_resize::ufs_grow_blocker(reader, partition_offset).is_some()
    {
        return InPlaceResize::Unsupported("UFS (this volume cannot grow; see the reason given)");
    }
    if detected == "bfs"
        && fs_unix::bfs_resize::bfs_resize_blocker(reader, partition_offset).is_some()
    {
        return InPlaceResize::Unsupported(
            "BFS (this volume cannot be resized; see the reason given)",
        );
    }
    if IN_PLACE_RESIZABLE.contains(&detected) {
        // The pretty name if we have one, else the detector's own token.
        return InPlaceResize::Supported(fs_display_name(detected));
    }
    InPlaceResize::Unsupported(fs_display_name(detected))
}

/// A filesystem we cannot grow ourselves but whose own OS grows it once its partition is
/// bigger, and how. Only grows: a shrink stays refused.
pub fn grown_by_its_os<R: Read + Seek>(
    reader: &mut R,
    partition_offset: u64,
) -> Option<&'static str> {
    match detect_filesystem_type(reader, partition_offset) {
        "xfs" => Some("xfs_growfs on its mount point (IRIX 5.3 and later, Linux)"),
        "advfs" => Some("mount -u -o extend on its mount point (Tru64 5.1B)"),
        _ => None,
    }
}

/// The detailed reason behind an [`InPlaceResize::Unsupported`], where the filesystem gives one.
pub fn in_place_resize_reason<R: Read + Seek>(
    reader: &mut R,
    partition_offset: u64,
) -> Option<String> {
    match detect_filesystem_type(reader, partition_offset) {
        "ufs" => fs_unix::ufs_resize::ufs_grow_blocker(reader, partition_offset)
            .map(|why| format!("UFS: {why}")),
        "ods" => fs_dec::ods::resize::ods_grow_blocker(reader, partition_offset)
            .map(|why| format!("Files-11: {why}")),
        "bfs" => fs_unix::bfs_resize::bfs_resize_blocker(reader, partition_offset),
        _ => None,
    }
}

/// ext2/3/4 superblock: the 0xEF53 magic plus the fields no real volume has at
/// zero, so a stray magic inside another filesystem's block is not enough.
pub(crate) fn ext_superblock_plausible(sb: &[u8; 512]) -> bool {
    let inodes = u32::from_le_bytes([sb[0], sb[1], sb[2], sb[3]]);
    let blocks = u32::from_le_bytes([sb[4], sb[5], sb[6], sb[7]]);
    let log_block_size = u32::from_le_bytes([sb[0x18], sb[0x19], sb[0x1A], sb[0x1B]]);
    sb[0x38] == 0x53 && sb[0x39] == 0xEF && inodes != 0 && blocks != 0 && log_block_size <= 6
}

/// Classic HFS MDB: a non-zero block count and a 512-multiple block size.
pub(crate) fn hfs_mdb_plausible(sb: &[u8; 512]) -> bool {
    let nm_al_blks = u16::from_be_bytes([sb[18], sb[19]]);
    let al_blk_siz = u32::from_be_bytes([sb[20], sb[21], sb[22], sb[23]]);
    nm_al_blks != 0 && al_blk_siz != 0 && al_blk_siz & 511 == 0
}

/// HFS+/HFSX volume header: version 4 or 5 and a power-of-two block size >= 512.
pub(crate) fn hfsplus_header_plausible(sb: &[u8; 512]) -> bool {
    let version = u16::from_be_bytes([sb[2], sb[3]]);
    let block_size = u32::from_be_bytes([sb[40], sb[41], sb[42], sb[43]]);
    (4..=5).contains(&version) && block_size >= 512 && block_size.is_power_of_two()
}

/// A human-facing name for a `detect_filesystem_type` token, for messages.
fn fs_display_name(detected: &str) -> &'static str {
    match detected {
        "fat" => "FAT",
        "ntfs" => "NTFS",
        "exfat" => "exFAT",
        "hfs" => "HFS",
        "hfsplus" => "HFS+",
        "ext" => "ext2/3/4",
        "btrfs" => "btrfs",
        "efs" => "SGI EFS",
        "efs_v1" => "SGI EFS v1",
        "qdos" => "QDOS",
        "affs" => "AFFS",
        "prodos" => "ProDOS",
        "human68k" => "Human68k",
        "xfs" => "XFS",
        "jfs" => "JFS",
        "reiserfs" => "ReiserFS",
        "ufs" => "UFS",
        "vxfs" => "VxFS",
        "jfs1" => "AIX JFS",
        "sun2tape" => "Sun QIC tape",
        "hpfs" => "HPFS",
        "fep" => "Symbolics FEP",
        "ods" => "Files-11 ODS",
        "sysv" => "System V / Xenix",
        "advfs" => "AdvFS",
        "profile" => "Lisa ProFile",
        "apfs" => "APFS",
        "squashfs" => "SquashFS",
        "cramfs" => "cramfs",
        "SIMH tape" => "SIMH tape",
        "ISIS-II" => "ISIS-II",
        "VZ-DOS" => "VZ-DOS",
        "Sharp MZ" => "Sharp MZ",
        "BK MicroDOS" => "BK MicroDOS",
        "Thomson DOS" => "Thomson DOS",
        "Opus Discovery" => "Opus Discovery",
        "TR-DOS SCL" => "TR-DOS SCL",
        "ZX Microdrive" => "ZX Microdrive",
        "Adam EOS" => "Adam EOS",
        "ZFS" => "ZFS",
        "omfs" => "OMFS",
        "ocfs2" => "OCFS2",
        "TRSDOS" => "TRSDOS",
        "SAMDOS" => "SAMDOS",
        "Sedoric" => "Sedoric",
        "N88-BASIC" => "N88-BASIC",
        "SpartaDOS" => "SpartaDOS",
        "MyDOS" => "MyDOS",
        "uwbfs" => "UnixWare BFS",
        "dump" => "dump(8) tape",
        "f2fs" => "F2FS",
        "nilfs2" => "NILFS2",
        "gfs2" => "GFS2",
        "ubifs" => "UBI / UBIFS",
        "xiafs" => "Xia (1993 Linux)",
        "extfs" => "extfs (1992 Linux)",
        "rt11" => "RT-11",
        "fatx" => "FATX",
        "erofs" => "EROFS",
        "jffs2" => "JFFS2",
        "romfs" => "romfs",
        "mfs" => "MFS",
        "minix" => "Minix",
        "adfs" => "ADFS",
        "acorndfs" => "Acorn DFS",
        "andos" => "ANDOS",
        "applesdos33" => "Apple DOS 3.3",
        "ataridos" => "Atari DOS",
        "bfs" => "BFS (BeOS)",
        "cbmdos" => "CBM DOS",
        "dragondos" => "DragonDOS",
        "ofs" => "BeOS OFS",
        "oric_jasmin" => "Oric Jasmin",
        "os9" => "OS-9 RBF",
        "qdos_mdv" => "QDOS microdrive",
        "qnx2" => "QNX 2",
        "qnx4" => "QNX 4",
        "qnx6" => "QNX 6",
        "rsdos" => "RS-DOS",
        "ti99" => "TI-99/4A",
        "trdos" => "TR-DOS",
        "ucsd" => "UCSD p-System",
        _ => "an unsupported filesystem",
    }
}

// Moved to `disk-core` (filesystem crates return it); re-exported so `crate::fs::CompactResult` keeps working.
pub use disk_core::filesystem::CompactResult;

/// Auto-detect the filesystem type at a given offset by probing magic bytes.
/// Returns a string hint: "fat", "ntfs", "exfat", "hfs", "hfsplus", "ext", or "unknown".
///
/// All reads are done at 512-byte-aligned offsets with 512-byte buffers so this
/// function works on both regular files and raw character devices (e.g. /dev/rdiskN
/// on macOS, which requires sector-aligned I/O).
pub(crate) fn detect_filesystem_type<R: Read + Seek>(
    reader: &mut R,
    partition_offset: u64,
) -> &'static str {
    // Sector 0: FAT/NTFS/exFAT detection (boot sector, OEM ID at bytes 3-10).
    // Read a full 512-byte sector so the underlying raw-device read is aligned.
    if reader.seek(SeekFrom::Start(partition_offset)).is_err() {
        return "unknown";
    }
    let mut sector0 = [0u8; 512];
    if reader.read_exact(&mut sector0).is_err() {
        return "unknown";
    }
    if sun2tape::looks_like_tape(&sector0) {
        return "sun2tape";
    }
    if &sector0[3..11] == b"NTFS    " {
        return "ntfs";
    }
    if &sector0[3..11] == b"EXFAT   " {
        return "exfat";
    }
    // SquashFS: "hsqs" at offset 0. Probed early because the magic is
    // distinctive and sits where a boot sector's JMP would be, so leaving it
    // until after the FAT heuristics risks a misclassification.
    if &sector0[0..4] == b"hsqs" {
        return "squashfs";
    }
    // cramfs: magic 0x28CD3D45 + "Compressed ROMFS" at byte 0, or at 512 behind a boot pad.
    if fs_squashfs::cramfs::looks_like_cramfs(reader, partition_offset) {
        return "cramfs";
    }
    // SIMH tape image: records with their length before and after.
    if dsk_tape::simh::looks_like_simh(reader, partition_offset) {
        return "SIMH tape";
    }
    // Intel ISIS-II: a directory whose first entry is itself.
    if fs_8bit::isis::looks_like_isis(reader, partition_offset) {
        return "ISIS-II";
    }
    // VTech Laser / VZ: raw tracks with their own sector marks.
    if fs_8bit::vzdos::looks_like_vzdos(reader, partition_offset) {
        return "VZ-DOS";
    }
    // Sharp MZ Disk BASIC: volume information in block 15, inverted or not.
    if fs_8bit::sharpmz::looks_like_sharpmz(reader, partition_offset) {
        return "Sharp MZ";
    }
    // Elektronika BK MicroDOS family: the mark at byte 100h.
    if fs_8bit::bkdos::looks_like_bkdos(reader, partition_offset) {
        return "BK MicroDOS";
    }
    // Thomson TO / MO: an allocation table on track 20 that reserves its own blocks.
    if fs_8bit::thomson::looks_like_thomson(reader, partition_offset) {
        return "Thomson DOS";
    }
    // Opus Discovery: a boot sector and catalogue that agree on the disk size.
    if fs_8bit::opus::looks_like_opus(reader, partition_offset) {
        return "Opus Discovery";
    }
    // TR-DOS .scl archives: a signature and headers that add up to the size.
    if fs_8bit::scl::looks_like_scl(reader, partition_offset) {
        return "TR-DOS SCL";
    }
    // ZX Microdrive cartridges: 543-byte records with sound checksums.
    if fs_8bit::microdrive::looks_like_microdrive(reader, partition_offset) {
        return "ZX Microdrive";
    }
    // Coleco Adam: a directory that starts with its volume, BOOT and itself.
    if fs_8bit::adam::looks_like_adam(reader, partition_offset) {
        return "Adam EOS";
    }
    // OMFS (Rio Karma, ReplayTV): a superblock at byte 256.
    if fs_unix::omfs::looks_like_omfs(reader, partition_offset) {
        return "omfs";
    }
    // OCFS2: an inode-shaped superblock in block 2, whatever the block size.
    if fs_unix::ocfs2::looks_like_ocfs2(reader, partition_offset) {
        return "ocfs2";
    }
    // TRS-80 DOSes: a directory whose names all match its hash table.
    if fs_8bit::trsdos::looks_like_trsdos(reader, partition_offset) {
        return "TRSDOS";
    }
    // SAM Coupe / +D: an 800 KiB disk whose files' sector chains can be followed.
    if fs_8bit::samdos::looks_like_samdos(reader, partition_offset) {
        return "SAMDOS";
    }
    // Oric Sedoric: a bitmap on track 20 that matches the image size.
    if fs_8bit::sedoric::looks_like_sedoric(reader, partition_offset) {
        return "Sedoric";
    }
    // NEC N88-BASIC: three equal allocation tables on the directory track.
    if fs_8bit::n88::looks_like_n88(reader, partition_offset) {
        return "N88-BASIC";
    }
    // Atari SpartaDOS: a boot sector that leads to a root directory.
    if fs_8bit::sparta::looks_like_sparta(reader, partition_offset) {
        return "SpartaDOS";
    }
    // MyDOS and double-density DOS 2: a VTOC, and file chains that hold together.
    if fs_8bit::sparta::looks_like_mydos(reader, partition_offset) {
        return "MyDOS";
    }
    // UnixWare / SCO boot filesystem: magic 1BADFACEh at byte 0.
    if fs_unix::uwbfs::looks_like_uwbfs(reader, partition_offset) {
        return "uwbfs";
    }
    // dump(8) tape of a Unix filesystem: a checksummed 1 KiB header.
    if dsk_tape::dump::looks_like_dump(reader, partition_offset) {
        return "dump";
    }
    // F2FS: magic 0xF2F52010 at 1 KiB (Android phones, SD cards).
    if fs_unix::f2fs::looks_like_f2fs(reader, partition_offset) {
        return "f2fs";
    }
    // NILFS2: magic 0x3434 at byte 1030, with a checksum.
    if fs_unix::nilfs2::looks_like_nilfs2(reader, partition_offset) {
        return "nilfs2";
    }
    // GFS2 cluster filesystem: metadata magic 0x01161970 at 64 KiB.
    if fs_unix::gfs2::looks_like_gfs2(reader, partition_offset) {
        return "gfs2";
    }
    // UBI flash image ("UBI#") or a bare UBIFS volume (node magic 0x06101831).
    if fs_squashfs::ubifs::looks_like_ubi_or_ubifs(reader, partition_offset) {
        return "ubifs";
    }
    // Linux xiafs (1993): magic 0x012FD16D at byte 572.
    if fs_unix::early_linux::looks_like_xiafs(reader, partition_offset) {
        return "xiafs";
    }
    // Original Linux extfs (1992): 0x137D where ext2 later put 0xEF53.
    if fs_unix::early_linux::looks_like_extfs(reader, partition_offset) {
        return "extfs";
    }
    // Xbox / Xbox 360 FATX partition dump: "FATX" or "XTAF" at byte 0.
    if fs_pc::fatx::looks_like_fatx(reader, partition_offset) {
        return "fatx";
    }
    // EROFS (Android system images, container layers): magic 0xE0F5E1E2 at byte 1024.
    if fs_squashfs::erofs::looks_like_erofs(reader, partition_offset) {
        return "erofs";
    }
    // JFFS2 flash dump: a node with magic 0x1985 and a good header CRC at byte 0.
    if fs_squashfs::jffs2::looks_like_jffs2(reader, partition_offset) {
        return "jffs2";
    }
    // Linux romfs: "-rom1fs-" at byte 0 (boot ROMs, tiny initrds).
    if fs_unix::romfs::looks_like_romfs(reader, partition_offset) {
        return "romfs";
    }
    // OS/2 HPFS: its boot block also begins with a JMP and a plausible 512/1
    // BPB, so it would be misclassified by the FAT heuristic below. Detect it
    // first via the super block (sector 16) + spare block (sector 17) magics.
    if hpfs::looks_like_hpfs(reader, partition_offset) {
        return "hpfs";
    }
    // Symbolics FEP: a `LABL` label in block 0 and its copy one block on.
    if fs_fep::fep::looks_like_fep(reader, partition_offset) {
        return "fep";
    }
    // Tru64 AdvFS: magic 0x11081953 in the fake superblock at block 16, metadata page at block 32.
    if fs_dec::advfs::looks_like_advfs(reader, partition_offset) {
        return "advfs";
    }
    // OpenVMS Files-11: a checksummed home block at LBN 1 (`DECFILE11B`).
    if ods::looks_like_ods(reader, partition_offset) {
        return "ods";
    }
    // System V / Xenix: a superblock at byte 512 whose magic sits at 504 or 496.
    if fs_unix::sysv::looks_like_sysv(reader, partition_offset) {
        return "sysv";
    }
    // Oric Jasmin: exact 178432/356864-byte flat 256-byte-sector image with the
    // free-map format markers at block 340. Very specific, so probe early.
    if oric::looks_like_oric_jasmin(reader, partition_offset) {
        return "oric_jasmin";
    }
    // X68000 Human68k HDD: BRA.S at byte 0 and a big-endian BPB, which the FAT
    // heuristic below cannot read; the resizer and min-size paths key off it.
    if human68k::looks_like_human68k_hdd(&sector0) {
        return "human68k";
    }
    // FAT boot sectors begin with a JMP (0xEB short or 0xE9 near). But a JMP
    // opcode alone is a weak signal: syslinux/extlinux install their boot code
    // into the reserved first 1024 bytes of an ext2/3/4 volume, and that code
    // also begins `EB 58 90`. Only treat this as FAT when the BPB is plausible
    // — a nonzero bytes-per-sector within range and a nonzero
    // sectors-per-cluster — so an ext partition with a boot loader falls
    // through to the ext2 superblock-magic check below. The gate mirrors
    // `fat::FatFilesystem::open`, which rejects bytes_per_sector 0 / >4096 and
    // sectors_per_cluster 0.
    // QNX 4's boot block carries an x86 jump and a FAT-like BPB; its root entry at block 1 decides.
    if qnx4::looks_like_qnx4(reader, partition_offset) {
        return "qnx4";
    }
    if sector0[0] == 0xEB || sector0[0] == 0xE9 {
        let bytes_per_sector = u16::from_le_bytes([sector0[11], sector0[12]]);
        let sectors_per_cluster = sector0[13];
        if bytes_per_sector != 0 && bytes_per_sector <= 4096 && sectors_per_cluster != 0 {
            return "fat";
        }
        // Otherwise the JMP is a boot loader, not a FAT BPB — fall through.
    } else if fat::has_fat_boot_start(&sector0) {
        // Atari TOS: no x86 JMP, but a BPB strict enough to rule out stray bytes.
        return "fat";
    }
    // XFS superblock magic ("XFSB") at byte 0 of the partition. Both v4
    // (IRIX-compatible) and v5/CRC superblocks share this magic and are
    // fully supported for read + edit + fsck (§2.1 hole (E)).
    if &sector0[0..4] == b"XFSB" {
        return "xfs";
    }
    // APFS container superblock (NXSB) magic at offset 32 of block 0. The full
    // checksum-validated checkpoint scan happens in ApfsFilesystem::open; here
    // we only sniff the magic + a plausible block size on the single probe read.
    if apfs::detect_apfs(&sector0) {
        return "apfs";
    }

    // Sectors 2-3 (offset 1024): HFS/HFS+ volume header / MDB and ext superblock.
    //   HFS/HFS+ signature is at byte 0 of this block.
    //   ext superblock magic (0xEF53 LE) is at byte 0x38 = 56 of this block.
    //   All in one sector-aligned, sector-sized read.
    if reader
        .seek(SeekFrom::Start(partition_offset + 1024))
        .is_ok()
    {
        let mut sb_buf = [0u8; 512];
        if reader.read_exact(&mut sb_buf).is_ok() {
            // ext goes first: its magic sits at +0x38 where an MDB keeps the
            // volume name, while an ext inode count can forge an HFS signature.
            if ext_superblock_plausible(&sb_buf) {
                return "ext";
            }
            let sig = u16::from_be_bytes([sb_buf[0], sb_buf[1]]);
            match sig {
                // HFS MDB; drEmbedSigWord at 124 marks a wrapped HFS+ volume.
                0x4244 if hfs_mdb_plausible(&sb_buf) => {
                    let embed_sig = u16::from_be_bytes([sb_buf[124], sb_buf[125]]);
                    // HFSX can be embedded as well, which the resize guard already knew (FSG-019).
                    if embed_sig == 0x482B || embed_sig == 0x4858 {
                        return "hfsplus";
                    }
                    return "hfs";
                }
                0x482B | 0x4858 if hfsplus_header_plausible(&sb_buf) => return "hfsplus",
                // MFS: pre-HFS, used by Mac 128K/512K and Mac Plus on 400 KB
                // single-sided floppies. Same byte-1024 MDB convention as HFS.
                0xD2D7 => return "mfs",
                _ => {}
            }
            // ProDOS volume directory key block: prev_block==0, storage_type nibble==0xF,
            // entry_length==39, entries_per_block==13.
            // The directory header entry starts at offset 4 (after the 4-byte
            // prev/next block pointers), so entry_length and entries_per_block
            // (offsets 31 and 32 within the 39-byte header entry) land at
            // block bytes 35 and 36.
            if sb_buf[0] == 0
                && sb_buf[1] == 0
                && (sb_buf[4] >> 4) == 0xF
                && (sb_buf[4] & 0xF) >= 1
                && sb_buf[35] == 39
                && sb_buf[36] == 13
            {
                return "prodos";
            }
            // Minix superblock: block 1 (this offset-1024 sector). Magic at
            // +16 (V1/V2: 0x137F/0x138F/0x2468/0x2478) or +24 (V3: 0x4D5A).
            if let Some(name) = minix::detect_magic(&sb_buf) {
                return name;
            }
            // UCSD p-System volume label at block 2 (this offset-1024 read).
            // No magic — a structural signature — so it is checked last here.
            if ucsd::looks_like_ucsd(&sb_buf) {
                return "ucsd";
            }
        }
    }
    // QNX 2: a root directory entry at byte 68 of block 1 whose extent checks out.
    if qnx2::looks_like_qnx2(reader, partition_offset) {
        return "qnx2";
    }
    // QNX 4 was probed ahead of FAT (FSG-021); QNX 6: its superblock magic after the 8 KiB boot area.
    if qnx6::looks_like_qnx6(reader, partition_offset) {
        return "qnx6";
    }

    // Sector 1 (offset 512): EFS superblock. EFS magic is at offset 28
    // of the sector (0x00072959 / 0x0007295A, big-endian). BeOS BFS puts its
    // superblock in the same sector with `BFS1` at offset 32, in either order.
    if reader.seek(SeekFrom::Start(partition_offset + 512)).is_ok() {
        let mut efs_buf = [0u8; 512];
        if reader.read_exact(&mut efs_buf).is_ok() {
            let magic = u32::from_be_bytes([efs_buf[28], efs_buf[29], efs_buf[30], efs_buf[31]]);
            if magic == 0x0007_2959 || magic == 0x0007_295A {
                return "efs";
            }
            if bfs::BfsSuperBlock::parse(&efs_buf).is_ok() {
                return "bfs";
            }
            // BeOS/PPC has no boot block, so its superblock starts at byte 0.
            if reader.seek(SeekFrom::Start(partition_offset)).is_ok() {
                let mut head = [0u8; 512];
                if reader.read_exact(&mut head).is_ok() && bfs::BfsSuperBlock::parse(&head).is_ok()
                {
                    return "bfs";
                }
            }
        }
    }

    // Same sector, different filesystem: the original SGI EFS (IRIS 2000 /
    // 3000) puts `fs_magic` 0x041755 at offset 0x26 instead, and the image
    // may be byte-swapped, so the probe tries both orders.
    if efs_v1::detect(reader, partition_offset).is_some() {
        return "efs_v1";
    }

    // Sector 0 again: AmigaDOS "DOS\x" boot block (variants 0..7).
    if &sector0[0..3] == b"DOS" && sector0[3] <= 7 {
        return "affs";
    }

    // BeOS OFS (pre-BFS, DR1..DR8): a table of contents at sector 0 whose
    // bitmap geometry has to cover the volume it claims. No magic number, so
    // this runs after every format that has one.
    if ofs::OfsToc::parse(&sector0).is_ok() {
        return "ofs";
    }

    // Sector 128 (offset 65536 = 0x10000): btrfs superblock AND ReiserFS
    // superblock share this offset. btrfs magic "_BHRfS_M" sits at offset
    // 0x40 within the superblock; ReiserFS magic sits at offset 52
    // (0x34) of the same superblock. One sector-aligned 512-byte read
    // disambiguates both. UFS2's modern superblock lives at the same
    // offset; its magic lands at +1372 (= byte 66908 absolute) so the
    // sector-aligned 512-byte read at 66560 covers it too.
    if reader
        .seek(SeekFrom::Start(partition_offset + 0x10000))
        .is_ok()
    {
        let mut sb64k = [0u8; 512];
        if reader.read_exact(&mut sb64k).is_ok() {
            if &sb64k[0x40..0x48] == b"_BHRfS_M" {
                return "btrfs";
            }
            // ReiserFS magics live at offset 52. v3.5 = "ReIsErFs",
            // v3.6 = "ReIsEr2Fs", reiser4 = "ReIsEr4" (rejected at open).
            let rmagic = &sb64k[52..62];
            if rmagic.starts_with(b"ReIsErFs")
                || rmagic.starts_with(b"ReIsEr2Fs")
                || rmagic.starts_with(b"ReIsEr4")
            {
                return "reiserfs";
            }
        }
    }

    // UFS magic probes. UFS1 lives at byte 8192 (SBLOCK_UFS1) with magic
    // 0x00011954 at +1372 → absolute byte 9564; UFS2 may live at byte
    // 8192 (NetBSD makefs default for small images) OR byte 65536
    // (FreeBSD newfs default) with magic 0x19540119 at the same offset.
    // We probe both candidate locations with one 4-byte read each.
    let mut ufs_magic = [0u8; 4];
    for &cand in &[8192u64, 65536u64] {
        if reader
            .seek(SeekFrom::Start(partition_offset + cand + 1372))
            .is_err()
        {
            continue;
        }
        if reader.read_exact(&mut ufs_magic).is_err() {
            continue;
        }
        if ufs::is_ufs_magic(ufs_magic, cand == 8192) {
            return "ufs";
        }
    }
    // Veritas VxFS: magic 0xA501FCF5 at 8192 big-endian (HP-UX) or 1024 little-endian.
    if vxfs::detect(reader, partition_offset).is_some() {
        return "vxfs";
    }
    // AIX JFS (JFS1): magic 0x43218765 / 0x65872143 at byte 4096, after the LV control block.
    if jfs1::detect(reader, partition_offset) {
        return "jfs1";
    }

    // JFS2 magic probe. The primary aggregate superblock lives at byte
    // 32768 (`SUPER1_OFF`) and starts with the 4-byte ASCII magic
    // "JFS1" (Linux JFS2; AIX JFS1 is a different on-disk format with
    // different magic — rejected implicitly).
    if reader
        .seek(SeekFrom::Start(partition_offset + 0x8000))
        .is_ok()
    {
        let mut jfs_magic = [0u8; 4];
        if reader.read_exact(&mut jfs_magic).is_ok() && &jfs_magic == b"JFS1" {
            return "jfs";
        }
    }

    // ZFS blanks everything above, so any of those is newer than a pool label that is still there.
    if fs_squashfs::zfs::looks_like_zfs(reader, partition_offset) {
        return "ZFS";
    }

    // Apple DOS 3.3 VTOC at byte 0x11000 (track 17, sector 0). Same gate
    // as `partition::detect_superfloppy`: only fire on the exact 140 KB
    // Apple-II floppy geometry, since the VTOC offset would otherwise be
    // mid-stream on a different filesystem.
    let partition_size = reader
        .seek(SeekFrom::End(0))
        .ok()
        .and_then(|end| end.checked_sub(partition_offset))
        .unwrap_or(0);
    if partition_size == 143_360
        && reader
            .seek(SeekFrom::Start(partition_offset + 0x11000))
            .is_ok()
    {
        let mut vtoc = [0u8; 256];
        if reader.read_exact(&mut vtoc).is_ok()
            && vtoc[0x01] == 17
            && vtoc[0x02] == 15
            && (1..=4).contains(&vtoc[0x03])
            && vtoc[0x27] == 122
            && vtoc[0x34] == 35
            && vtoc[0x35] == 16
            && vtoc[0x36] == 0x00
            && vtoc[0x37] == 0x01
        {
            return "applesdos33";
        }
    }

    // Commodore CBM DOS (1541/1571/1581 .d64/.d71/.d81). Flat sector
    // dumps with no partition table; `looks_like_cbm` gates on the exact
    // geometry length AND the header-sector signature so we don't
    // false-positive on a same-sized blob.
    if cbm::looks_like_cbm(reader, partition_offset).is_some() {
        return "cbmdos";
    }

    // Atari DOS 2 (.atr stripped to its body, or headerless .xfd). Gated on
    // the exact disk geometry + a plausible VTOC at sector 360.
    if atari_dos::looks_like_atari_dos(reader, partition_offset).is_some() {
        return "ataridos";
    }

    // DragonDOS (flat .dsk, 40-track single- or double-sided). Same byte size
    // as a 40-track RS-DOS disk, but its directory track carries a
    // one's-complement geometry signature, so probe it first among the CoCo
    // family — the signature is a confident discriminator.
    if dragondos::looks_like_dragondos(reader, partition_offset).is_some() {
        return "dragondos";
    }

    // Acorn DFS (flat single-sided .ssd, 40- or 80-track). No magic; gated on
    // exact single-sided geometry AND a catalogue whose declared sector count
    // matches the disk size, which separates a real .ssd from a flat .dsd.
    if dfs::looks_like_dfs(reader, partition_offset).is_some() {
        return "acorndfs";
    }

    // OS-9 / NitrOS-9 RBF (flat .dsk/.vdk). Same byte size as a 35-track
    // RS-DOS disk, so it must be probed first: `looks_like_os9` validates the
    // LSN-0 identification sector against the image length and confirms the
    // root FD is a directory, which RS-DOS disks never satisfy.
    if os9::looks_like_os9(reader, partition_offset).is_some() {
        return "os9";
    }

    // RS-DOS / CoCo Disk BASIC (flat .dsk/.jvc, 35- or 40-track). No magic
    // number; `looks_like_rsdos` gates on exact geometry AND a structurally
    // consistent granule table + directory so OS-9 (same byte size) and
    // random blobs are rejected.
    if rsdos::looks_like_rsdos(reader, partition_offset).is_some() {
        return "rsdos";
    }

    // TR-DOS (ZX Spectrum Beta Disk, flat .trd). No partition table; gated on
    // the disk-info sector's id byte (0x10) + a valid disk-type byte at fixed
    // offsets, plus a size/geometry sanity check — a confident signature that
    // random same-sized blobs won't satisfy.
    if trdos::looks_like_trdos(reader, partition_offset).is_some() {
        return "trdos";
    }

    // TI-99/4A disk (flat V9T9 `.dsk`). The ASCII "DSK" marker at VIB offset
    // 0x0D plus a self-consistent geometry is a confident signature; distinct
    // from the CoCo/Dragon `.dsk` families even at a shared byte size.
    if ti99::looks_like_ti99(reader, partition_offset).is_some() {
        return "ti99";
    }

    // Sinclair QL QXL.WIN container: signature "QLWA" at byte 0.
    // Re-read sector 0 (sector0 is already on hand from the top of
    // this function but we re-seek for clarity / safety).
    if &sector0[0..4] == b"QLWA" {
        return "qdos";
    }

    // Acorn ADFS — Disc Record at byte 0xC00 + 0x1C0 = 0xDC0 (HD /
    // legacy floppy bblk path) or byte 0x04 (single-zone E-format
    // floppy dr0 path). Probe just enough to discriminate from random
    // data: log2(sec_size) in 8..=11, heads >= 1 (HD discs report up
    // to 9+; the field is u8), nzones >= 1. Density is a data-rate code
    // (F-format is 4, G-format 8) and is not a validity test. Matches the
    // superfloppy probe in `partition::detect_superfloppy` — every disc
    // that surfaces as "ADFS" there must also route here.
    for cand in [0xDC0u64, 0x004u64] {
        if reader
            .seek(SeekFrom::Start(partition_offset + cand))
            .is_ok()
        {
            let mut dr = [0u8; 60];
            if reader.read_exact(&mut dr).is_ok() {
                let log2_sz = dr[0];
                let secs_per_track = dr[1];
                let heads = dr[2];
                let idlen = dr[4];
                let nzones = dr[9];
                // Bytes 52..60 (`unused52` in the kernel struct) must
                // be zero per `adfs_checkdiscrecord`.
                let reserved_zero = dr[52..60].iter().all(|&b| b == 0);
                if (8..=11).contains(&log2_sz)
                    && secs_per_track >= 1
                    && heads >= 1
                    && nzones >= 1
                    && idlen >= log2_sz + 3
                    && reserved_zero
                {
                    return "adfs";
                }
            }
        }
    }

    // Old-map ADFS (D-format, and S/M/L): no Disc Record, so the probe above
    // can't find it. Detect via the checksum-valid old free-space map + a Hugo
    // root directory at byte 1024.
    if adfs::detect_old_map_dformat(reader, partition_offset) {
        return "adfs";
    }

    // BK0011M ANDOS: signature "ANDOS" at one of several boot-block
    // offsets per src/fs/andos.rs. Restrict to sector 0 to keep this
    // cheap.
    if andos::detect_andos_signature(&sector0).is_some() {
        return "andos";
    }

    // QDOS Microdrive cartridge: exact file size 174,930 bytes
    // (255 × 686) AND a recognisable sector-0 cartridge header. The
    // exact-size constraint keeps this from false-positiving on other
    // formats — every real MiSTer-distributed `.mdv` we've seen lands
    // exactly there.
    if let Ok(end) = reader.seek(SeekFrom::End(0)) {
        if end == qdos_mdv::MDV_CART_BYTES as u64 && qdos_mdv::looks_like_mdv_sector_zero(&sector0)
        {
            return "qdos_mdv";
        }
    }

    // Last resort: a FAT floppy with no BPB (DOS 1.x, Victor 9000, Acorn DOS), gated on exact size + FAT heads.
    if fs_pc::fat_nobpb::infer_bpb(reader, partition_offset).is_some() {
        return "fat";
    }
    // RT-11 has no magic: a sane directory segment chain at the home block's directory start.
    if fs_dec::rt11::looks_like_rt11(reader, partition_offset) {
        return "rt11";
    }

    "unknown"
}

/// Probe the filesystem inside an MBR type-0x83 partition.
///
/// 0x83 is officially "Linux native" but some MSX HDD formatters (Nextor
/// and similar) reuse it for FAT12/16 partitions. Callers that show the
/// type-name column use this to replace the generic "Linux" label with the
/// actual filesystem family.
///
/// Returns one of: `"FAT"`, `"ext"`, `"btrfs"`, `"XFS"`, `"ReiserFS"`,
/// `"UFS"`, or `None` when the content isn't a filesystem this function
/// recognizes.
pub fn probe_0x83_fs_type<R: Read + Seek>(
    reader: &mut R,
    partition_offset: u64,
) -> Option<&'static str> {
    match detect_filesystem_type(reader, partition_offset) {
        "fat" => Some("FAT"),
        "ext" => Some("ext"),
        "btrfs" => Some("btrfs"),
        "xfs" => Some("XFS"),
        "reiserfs" => Some("ReiserFS"),
        "ufs" => Some("UFS"),
        "jfs" => Some("JFS2"),
        // Appliance images (Buildroot and friends) ship a SquashFS root in a
        // plain 0x83 partition.
        "squashfs" => Some("SquashFS"),
        "cramfs" => Some("cramfs"),
        "ZFS" => Some("ZFS"),
        "omfs" => Some("omfs"),
        "ocfs2" => Some("ocfs2"),
        "f2fs" => Some("f2fs"),
        "nilfs2" => Some("nilfs2"),
        "gfs2" => Some("gfs2"),
        "ubifs" => Some("ubifs"),
        "xiafs" => Some("xiafs"),
        "extfs" => Some("extfs"),
        "erofs" => Some("erofs"),
        "jffs2" => Some("jffs2"),
        "romfs" => Some("romfs"),
        _ => None,
    }
}

/// Detect whether a type-0x07 partition is NTFS or exFAT by reading the OEM ID.
/// Returns `"ntfs"`, `"exfat"`, or `"unknown"`.
///
/// Reads a full 512-byte sector for compatibility with raw character devices.
pub(crate) fn detect_0x07_type<R: Read + Seek>(
    reader: &mut R,
    partition_offset: u64,
) -> &'static str {
    if reader.seek(SeekFrom::Start(partition_offset)).is_err() {
        return "unknown";
    }
    let mut sector0 = [0u8; 512];
    if reader.read_exact(&mut sector0).is_err() {
        return "unknown";
    }
    if &sector0[3..11] == b"NTFS    " {
        "ntfs"
    } else if &sector0[3..11] == b"EXFAT   " {
        "exfat"
    } else if hpfs::looks_like_hpfs(reader, partition_offset) {
        // OS/2 HPFS: type 0x07 shares NTFS/exFAT; confirmed by the super block
        // (sector 16) + spare block (sector 17) magics.
        "hpfs"
    } else {
        "unknown"
    }
}

/// Like `compact_partition_reader` but returns a `Result` with a diagnostic
/// error string so callers can log why compaction was unavailable.
///
/// Distinguishes between:
/// - `Ok((reader, result))` — compaction succeeded
/// - `Err(msg)` — the type is supported but the reader constructor failed (e.g.
///   bad superblock); the message explains the failure
/// - `Err("unsupported: ...")` — the filesystem type has no compact reader
pub fn try_compact_partition_reader<R: Read + Seek + Send + 'static>(
    reader: R,
    partition_offset: u64,
    partition_type: u8,
    partition_type_string: Option<&str>,
) -> Result<(Box<dyn Read + Send>, CompactResult), String> {
    try_compact_partition_reader_sized(
        reader,
        partition_offset,
        partition_type,
        partition_type_string,
        None,
    )
}

/// [`try_compact_partition_reader`] with the partition's length (see
/// [`compact_partition_reader_sized`]).
pub fn try_compact_partition_reader_sized<R: Read + Seek + Send + 'static>(
    reader: R,
    partition_offset: u64,
    partition_type: u8,
    partition_type_string: Option<&str>,
    partition_size: Option<u64>,
) -> Result<(Box<dyn Read + Send>, CompactResult), String> {
    if let Some(type_str) = partition_type_string {
        return compact_partition_reader_by_string(
            reader,
            partition_offset,
            type_str,
            true,
            partition_size,
        )
        .and_then(|opt| {
            opt.ok_or_else(|| format!("unsupported: APM type '{type_str}' has no compact reader"))
        });
    }
    // Used for size estimation; swap content doesn't affect the packed size, so
    // keep_swap=true (no need to walk for swap files here).
    compact_partition_reader(reader, partition_offset, partition_type, None, true).ok_or_else(
        || {
            format!(
                "unsupported: no compact reader for MBR type 0x{partition_type:02X} \
             at offset {partition_offset}"
            )
        },
    )
}

/// Build the **layout-preserving** compact reader for an NTFS partition:
/// allocated clusters stream verbatim at their true byte offsets; free clusters
/// emit zeros (which compress away in zstd/CHD).
///
/// We deliberately do NOT use the dense-packed `CompactNtfsReader` stream
/// directly: it prepends the boot region (LCN 0) and *also* lists LCN 0 in its
/// allocated-cluster set, so the boot cluster is emitted twice and every
/// subsequent cluster lands one slot off its real LCN. Since the packer never
/// rewrites the MFT's data runs (which reference absolute LCNs) and restore
/// writes the stream verbatim, that misalignment corrupts non-resident files.
/// The layout-preserving variant keeps every cluster at its LCN, so the MFT's
/// runs stay valid. See the `ntfs-exfat-packer-audit` memory note.
fn ntfs_compact_reader<R: Read + Seek + Send + 'static>(
    reader: R,
    partition_offset: u64,
) -> Option<(Box<dyn Read + Send>, CompactResult)> {
    let (packed, _) = CompactNtfsReader::new(reader, partition_offset).ok()?;
    let (lp, info) = packed.into_layout_preserving();
    Some((Box::new(lp), info))
}

/// Build the **layout-preserving** compact reader for an exFAT partition — the
/// exFAT sibling of [`ntfs_compact_reader`], for the same reason (the dense
/// packer would move clusters off the offsets the directory/FAT entries point
/// at). Allocated clusters stay at their true offsets; free clusters emit zeros.
fn exfat_compact_reader<R: Read + Seek + Send + 'static>(
    reader: R,
    partition_offset: u64,
) -> Option<(Box<dyn Read + Send>, CompactResult)> {
    let (packed, _) = CompactExfatReader::new(reader, partition_offset).ok()?;
    let (lp, info) = packed.into_layout_preserving();
    Some((Box::new(lp), info))
}

/// Build the **defrag** compact reader for a FAT partition: like the FAT path of
/// [`compact_partition_reader`] but each file's clusters are relocated into a
/// contiguous run (boot files first), so the restored disk is defragmented. The
/// output is the same *size* as plain compaction — only the cluster order
/// changes. Returns `None` if the partition isn't a FAT volume, so the backup
/// path falls back to ordinary compaction for non-FAT filesystems.
pub fn defrag_fat_partition_reader<R: Read + Seek + Send + 'static>(
    reader: R,
    partition_offset: u64,
    keep_swap: bool,
) -> Option<(Box<dyn Read + Send>, CompactResult)> {
    let (reader, info) = if keep_swap {
        CompactFatReader::new_defrag(reader, partition_offset).ok()?
    } else {
        CompactFatReader::new_excluding_swap(reader, partition_offset, true).ok()?
    };
    Some((Box::new(reader), info))
}

/// Build the plain FAT compact reader, honoring the `keep_swap` opt-out: when
/// `false`, allowlisted swap/page files are Level-1 excluded (allocation kept,
/// content zeroed; §6). The single place the FAT-compaction `keep_swap` choice
/// is made for the non-defrag path.
fn fat_compact_reader<R: Read + Seek + Send + 'static>(
    reader: R,
    partition_offset: u64,
    keep_swap: bool,
) -> Option<(Box<dyn Read + Send>, CompactResult)> {
    let (reader, info) = if keep_swap {
        CompactFatReader::new(reader, partition_offset).ok()?
    } else {
        CompactFatReader::new_excluding_swap(reader, partition_offset, false).ok()?
    };
    Some((Box::new(reader), info))
}

/// Try to create a compacted reader for a partition.
///
/// Returns `None` for unsupported filesystem types. On success, returns a
/// boxed `Read` implementation and a `CompactResult` with sizing information.
pub fn compact_partition_reader<R: Read + Seek + Send + 'static>(
    reader: R,
    partition_offset: u64,
    partition_type: u8,
    partition_type_string: Option<&str>,
    keep_swap: bool,
) -> Option<(Box<dyn Read + Send>, CompactResult)> {
    compact_partition_reader_sized(
        reader,
        partition_offset,
        partition_type,
        partition_type_string,
        keep_swap,
        None,
    )
}

/// [`compact_partition_reader`] that knows the partition's length; AFFS needs it, since its root
/// block sits at the volume's midpoint and a partition not last on its disk ends early.
pub fn compact_partition_reader_sized<R: Read + Seek + Send + 'static>(
    reader: R,
    partition_offset: u64,
    partition_type: u8,
    partition_type_string: Option<&str>,
    keep_swap: bool,
    partition_size: Option<u64>,
) -> Option<(Box<dyn Read + Send>, CompactResult)> {
    // Check string-based type first (APM partitions)
    if let Some(type_str) = partition_type_string {
        return compact_partition_reader_by_string(
            reader,
            partition_offset,
            type_str,
            keep_swap,
            partition_size,
        )
        .unwrap_or(None);
    }
    match partition_type {
        0x01 | 0x04 | 0x06 | 0x0E | 0x11 | 0x14 | 0x16 | 0x1E | 0x0B | 0x0C | 0x1B | 0x1C => {
            fat_compact_reader(reader, partition_offset, keep_swap)
        }
        0xAF => apple_hfs_compact_reader(reader, partition_offset),
        0xA8 => {
            let (compact, info) = CompactProDosReader::new(reader, partition_offset).ok()?;
            Some((Box::new(compact), info))
        }
        // Type byte 0 (superfloppy), 0x07 and 0x83 each name several
        // filesystems, and any other byte is a wrong label: the content decides.
        _ => compact_reader_for_detected(reader, partition_offset, keep_swap),
    }
}

/// Compact reader for whatever `detect_filesystem_type` finds at the offset;
/// the type byte or GUID was only a label, and the bytes on disk get packed.
fn compact_reader_for_detected<R: Read + Seek + Send + 'static>(
    mut reader: R,
    partition_offset: u64,
    keep_swap: bool,
) -> Option<(Box<dyn Read + Send>, CompactResult)> {
    match detect_filesystem_type(&mut reader, partition_offset) {
        "fat" => fat_compact_reader(reader, partition_offset, keep_swap),
        "ntfs" => ntfs_compact_reader(reader, partition_offset),
        "exfat" => exfat_compact_reader(reader, partition_offset),
        "ext" => {
            let (reader, info) = CompactExtReader::new(reader, partition_offset).ok()?;
            Some((Box::new(reader), info))
        }
        "btrfs" => {
            let (reader, info) = CompactBtrfsReader::new(reader, partition_offset).ok()?;
            Some((Box::new(reader), info))
        }
        "reiserfs" => {
            let (reader, info) = CompactReiserFsReader::new(reader, partition_offset).ok()?;
            Some((Box::new(reader), info))
        }
        "ufs" => {
            let (reader, info) = CompactUfsReader::new(reader, partition_offset).ok()?;
            Some((Box::new(reader), info))
        }
        "jfs" => {
            let (reader, info) = CompactJfsReader::new(reader, partition_offset).ok()?;
            Some((Box::new(reader), info))
        }
        "prodos" => {
            let (reader, info) = CompactProDosReader::new(reader, partition_offset).ok()?;
            Some((Box::new(reader), info))
        }
        "hfs" | "hfsplus" => apple_hfs_compact_reader(reader, partition_offset),
        _ => None,
    }
}

/// Longest NeXT front porch we will carry verbatim in a compact stream. Real
/// labels reserve 160-256 sectors; anything larger means the label is wrong.
const MAX_NEXT_HEAD_BYTES: u64 = 1 << 20;

/// A Rhapsody slice compacts as the NeXT label's head region verbatim followed
/// by the layout-preserving UFS stream; every byte keeps its original offset.
fn next_label_compact_reader<R: Read + Seek + Send + 'static>(
    mut reader: R,
    partition_offset: u64,
) -> Option<(Box<dyn Read + Send>, CompactResult)> {
    let fs_offset = resolve_next_label(&mut reader, partition_offset);
    let head_len = fs_offset.checked_sub(partition_offset)?;
    if head_len > MAX_NEXT_HEAD_BYTES {
        return None;
    }
    let mut head = vec![0u8; head_len as usize];
    if head_len > 0 {
        reader.seek(SeekFrom::Start(partition_offset)).ok()?;
        reader.read_exact(&mut head).ok()?;
    }
    let (compact, info) = CompactUfsReader::new(reader, fs_offset).ok()?;
    Some((
        Box::new(std::io::Cursor::new(head).chain(compact)),
        CompactResult {
            original_size: info.original_size + head_len,
            compacted_size: info.compacted_size + head_len,
            data_size: info.data_size + head_len,
            clusters_used: info.clusters_used,
        },
    ))
}

/// HFS or HFS+ at the offset, as MBR type 0xAF and the Apple HFS GUID carry it.
/// A wrapped HFS+ volume is left to the wrapper-aware clone path (`None`).
fn apple_hfs_compact_reader<R: Read + Seek + Send + 'static>(
    mut reader: R,
    partition_offset: u64,
) -> Option<(Box<dyn Read + Send>, CompactResult)> {
    let (fs_type, hfsplus_offset) = resolve_apple_hfs(&mut reader, partition_offset);
    match fs_type {
        "hfsplus" if hfsplus_offset != partition_offset => None,
        "hfsplus" => {
            let (compact, info) = CompactHfsPlusReader::new(reader, hfsplus_offset).ok()?;
            Some((Box::new(compact), info))
        }
        _ => {
            let (compact, info) = CompactHfsReader::new(reader, partition_offset).ok()?;
            Some((Box::new(compact), info))
        }
    }
}

/// `Read` adapter that emits an inner reader's bytes followed by zero-fill
/// up to a fixed total length. Used by `packed_partition_reader_padded` to
/// place a packed FS volume at the start of a partition extent and zero-fill
/// the trailing slack so the partition table's extent size still matches.
struct ZeroPaddedReader<R> {
    inner: R,
    inner_remaining: u64,
    pad_remaining: u64,
}

impl<R: Read> Read for ZeroPaddedReader<R> {
    fn read(&mut self, buf: &mut [u8]) -> std::io::Result<usize> {
        if self.inner_remaining > 0 {
            let want = self.inner_remaining.min(buf.len() as u64) as usize;
            let n = self.inner.read(&mut buf[..want])?;
            if n == 0 {
                // Inner exhausted early — convert the rest of inner_remaining
                // into pad_remaining so the caller still sees a stream of the
                // declared total length. This mirrors LayoutPreservingReader's
                // short-source handling.
                self.pad_remaining = self.pad_remaining.saturating_add(self.inner_remaining);
                self.inner_remaining = 0;
                return self.read(buf);
            }
            self.inner_remaining -= n as u64;
            Ok(n)
        } else if self.pad_remaining > 0 {
            let n = self.pad_remaining.min(buf.len() as u64) as usize;
            buf[..n].fill(0);
            self.pad_remaining -= n as u64;
            Ok(n)
        } else {
            Ok(0)
        }
    }
}

/// The partition's compact reader, zero-padded to `original_size` whenever it
/// packs (FAT/NTFS/exFAT/Human68k); layout-preserving readers pass through.
pub fn packed_partition_reader_padded<R: Read + Seek + Send + 'static>(
    mut reader: R,
    partition_offset: u64,
    partition_type: u8,
    partition_type_string: Option<&str>,
    keep_swap: bool,
) -> Option<(Box<dyn Read + Send>, CompactResult)> {
    // Padding keys on what the reader reports, not on how it was dispatched: a
    // FAT behind type 0x83 (MSX) or a "human68k" type string packs too.
    let (compact_reader, info): (Box<dyn Read + Send>, CompactResult) =
        match (partition_type_string, partition_type) {
            (Some(_), _) | (None, 0x83) | (None, 0xAF) | (None, 0xA8) => compact_partition_reader(
                reader,
                partition_offset,
                partition_type,
                partition_type_string,
                keep_swap,
            )?,
            (None, 0x00) => {
                let fs_type = detect_filesystem_type(&mut reader, partition_offset);
                match fs_type {
                    "fat" => fat_compact_reader(reader, partition_offset, keep_swap)?,
                    "ntfs" => ntfs_compact_reader(reader, partition_offset)?,
                    "exfat" => exfat_compact_reader(reader, partition_offset)?,
                    _ => compact_partition_reader(
                        reader,
                        partition_offset,
                        partition_type,
                        partition_type_string,
                        keep_swap,
                    )?,
                }
            }
            // Hidden FAT12 (0x11) and the EFI partition (0xEF) are FAT too (FSG-012).
            (
                None,
                0x01 | 0x04 | 0x06 | 0x0E | 0x11 | 0x14 | 0x16 | 0x1E | 0x0B | 0x0C | 0x1B | 0x1C
                | 0xEF,
            ) => fat_compact_reader(reader, partition_offset, keep_swap)?,
            (None, 0x07) => {
                let fs_type = detect_0x07_type(&mut reader, partition_offset);
                match fs_type {
                    "ntfs" => ntfs_compact_reader(reader, partition_offset)?,
                    "exfat" => exfat_compact_reader(reader, partition_offset)?,
                    _ => return None,
                }
            }
            _ => return None,
        };
    if info.compacted_size >= info.original_size {
        return Some((compact_reader, info));
    }

    let original_size = info.original_size;
    let compacted_size = info.compacted_size;
    let pad = original_size.saturating_sub(compacted_size);
    let padded: Box<dyn Read + Send> = Box::new(ZeroPaddedReader {
        inner: compact_reader,
        inner_remaining: compacted_size,
        pad_remaining: pad,
    });
    let padded_info = CompactResult {
        original_size,
        // Stream length now equals original_size; downstream guards in
        // single_file_chd assert this for layout-preserving correctness.
        compacted_size: original_size,
        data_size: info.data_size,
        clusters_used: info.clusters_used,
    };
    Some((padded, padded_info))
}

/// Calculate the effective data size for a partition — the number of bytes
/// from the partition start that actually contain filesystem data.
///
/// Returns `None` if the filesystem type is unsupported or cannot be parsed,
/// in which case the caller should fall back to the full partition size.
/// Bytes a partition-embedded disk label stands ahead of the filesystem. Every
/// partition-level size has to carry them; zero for every other partition type.
fn embedded_label_bytes<R: Read + Seek>(
    reader: &mut R,
    partition_offset: u64,
    partition_type_string: Option<&str>,
) -> u64 {
    if partition_type_string != Some("Apple_Rhapsody_UFS") {
        return 0;
    }
    resolve_next_label(reader, partition_offset).saturating_sub(partition_offset)
}

pub fn effective_partition_size<R: Read + Seek + Send + 'static>(
    reader: R,
    partition_offset: u64,
    partition_type: u8,
    partition_type_string: Option<&str>,
) -> Option<u64> {
    effective_partition_size_reported(
        reader,
        partition_offset,
        partition_type,
        partition_type_string,
    )
    .ok()
}

/// [`effective_partition_size`] keeping the reason it failed.
///
/// The `Option`-returning form discards both the open error and the
/// `last_data_byte` error, and a caller that treats `None` as "no trim
/// possible" then silently images the whole partition. That is how a
/// PowerPC ext backup came out at 32 MiB where the desktop produced 4.5 MiB:
/// identical compact analysis, identical `used_size`, but `minimum_size_bytes`
/// missing from the metadata entirely, with nothing anywhere saying why. Give
/// callers that can log a way to say what went wrong.
pub fn effective_partition_size_reported<R: Read + Seek + Send + 'static>(
    mut reader: R,
    partition_offset: u64,
    partition_type: u8,
    partition_type_string: Option<&str>,
) -> Result<u64, String> {
    let head = embedded_label_bytes(&mut reader, partition_offset, partition_type_string);
    let mut fs = open_filesystem(
        reader,
        partition_offset,
        partition_type,
        partition_type_string,
    )
    .map_err(|e| format!("cannot open filesystem: {e}"))?;
    fs.last_data_byte()
        .map(|m| m + head)
        .map_err(|e| format!("last_data_byte failed: {e}"))
}

/// Calculate the defragmented minimum size for a partition — the smallest
/// size the partition could shrink to **after a clone-into-blank**.
///
/// For most filesystems this matches `effective_partition_size` (no clone
/// path); for HFS+ on fragmented volumes it can be substantially smaller.
/// Returns `None` if the filesystem can't be opened or doesn't override
/// the trait default. See `Filesystem::defragmented_minimum_size`.
pub fn defragmented_partition_size<R: Read + Seek + Send + 'static>(
    mut reader: R,
    partition_offset: u64,
    partition_type: u8,
    partition_type_string: Option<&str>,
) -> Option<u64> {
    // Wrapped HFS+ detection happens before the generic FS open so we can
    // account for the outer wrapper overhead when reporting the partition-
    // level minimum. `open_filesystem` for Apple_HFS already resolves the
    // wrapper and returns an inner HfsPlusFilesystem, but loses the
    // wrapper-shell sizing — which we need for callers (sizes.rs, the
    // shrink-to-minimum picker) to target the right partition extent.
    //
    // Use a 1 MiB source-extent ceiling for the source partition size
    // probe: detect_wrapped_hfsplus only needs `partition_size` to bound
    // its sanity check (inner extent must fit inside the partition). The
    // real source partition size isn't known here — callers pass it in
    // at the slot level. Use u64::MAX so the check always passes; the
    // real bound is enforced by the eventual resize plan.
    let wrapper_info =
        hfsplus_wrapper_clone::detect_wrapped_hfsplus(&mut reader, partition_offset, u64::MAX);
    let head = embedded_label_bytes(&mut reader, partition_offset, partition_type_string);
    let mut fs = open_filesystem(
        reader,
        partition_offset,
        partition_type,
        partition_type_string,
    )
    .ok()?;
    let inner_min = fs.defragmented_minimum_size().ok()?;
    if let Some(info) = wrapper_info {
        let plan = hfsplus_wrapper_clone::plan_wrapped_clone(&info, inner_min).ok()?;
        Some(plan.new_partition_size)
    } else {
        Some(inner_min + head)
    }
}

/// Outcome of a `partition_minimum_size` call.
pub enum MinimumResult {
    /// The minimum was computed (or determined to be unavailable for this FS type).
    ///
    /// `in_place` is the smallest size achievable without moving any data
    /// (trim only). `defragmented` is the smallest size achievable if the
    /// volume were cloned into a fresh, packed target — for HFS+ this can
    /// be substantially smaller on aged/fragmented volumes; for every other
    /// filesystem it equals `in_place`.
    Computed {
        in_place: Option<u64>,
        defragmented: Option<u64>,
        /// Percent of files with data forks whose data spans more than one
        /// extent. Drives the per-partition Defrag checkbox in the GUI:
        /// auto-checked when this is >= 90.0. `None` when the filesystem
        /// doesn't compute fragmentation (FAT/NTFS/exFAT — their packing
        /// CompactReader makes the toggle irrelevant) or when no files
        /// have data forks (empty volume).
        fragmentation_percent: Option<f32>,
    },
    /// This filesystem requires an expensive volume walk and the caller did not
    /// opt in via `allow_expensive`. The caller should surface a UI affordance
    /// (e.g. a "Calculate minimum size" button) and re-invoke with `true`.
    Deferred {
        /// Human-readable filesystem name (e.g. "HFS", "ext", "btrfs"), suitable
        /// for log messages like "Need to calculate minimum size due to filesystem X".
        fs_name: &'static str,
    },
}

/// Human-readable name of the filesystem associated with a partition type.
pub fn fs_name_for(partition_type: u8, partition_type_string: Option<&str>) -> &'static str {
    if let Some(s) = partition_type_string {
        if is_amiga_dos_type(s) {
            return "AmigaDOS";
        }
        if is_amiga_pfs3_type(s) {
            return "PFS3";
        }
        if is_amiga_sfs_type(s) {
            return "SFS";
        }
        return match s {
            "LIF" => "LIF",
            "IDEDOS:03" => "+3DOS",
            s if s.starts_with(crate::partition::LVM_UNAVAILABLE) => "unavailable",
            s if s.starts_with(part_tables::lvm::LVM_RUNS) => "LVM volume",
            s if s.starts_with(part_tables::lvm::MD_RUNS) => "RAID volume",
            "Apple_HFS" => "HFS",
            "Apple_HFSX" => "HFSX",
            "Apple_HFS+" => "HFS+",
            "Apple_PRODOS" | "Apple_ProDOS" => "ProDOS",
            // Apple HFS/HFS+ GPT partition GUID (UDIF DMG / hdiutil disks).
            "48465300-0000-11AA-AA11-00306543ECAC" => "HFS/HFS+",
            // Apple APFS GPT partition GUID.
            "7C3457EF-0000-11AA-AA11-00306543ECAC" => "APFS",
            "Apple_UNIX_SVR2" | "Apple_UNIX_SRVR2" => "ext/btrfs/xfs/reiserfs/UFS/JFS",
            // Mac OS X Server 1.x / Rhapsody, behind a NeXT disk label.
            "Apple_Rhapsody_UFS" => "UFS",
            "Linux" => "ext/btrfs/xfs/reiserfs/UFS/JFS",
            // GPT Linux Filesystem / Linux Home GUIDs.
            "0FC63DAF-8483-4772-8E79-3D69D8477DE4" | "933AC7E1-2EB4-4F13-B844-0E14E2AEF915" => {
                "ext/btrfs/xfs/reiserfs/UFS/JFS"
            }
            // GPT EFI System Partition: FAT by specification.
            "C12A7328-F81F-11D2-BA4B-00A0C93EC93B" => "FAT",
            // GPT Microsoft Basic Data and Windows Recovery.
            "EBD0A0A2-B9E5-4433-87C0-68B6B72699C7" => "NTFS/exFAT/FAT",
            "DE94BBA4-06D1-4D40-A16A-BFD50179D6AC" => "NTFS",
            // Amiga boot block present, no AmigaDOS filesystem (custom
            // bootblock / diagnostic disk). Browsable via the carve view.
            "Amiga-NDOS" => "Amiga NDOS (no filesystem)",
            // Container-identified, so content probing cannot name them and
            // the write path called both "unknown" (R-034).
            "lisafs" => "Apple Lisa File System",
            crate::partition::APOLLO_LV_TYPE => "Domain/OS",
            "Alto BFS" => "Alto BFS",
            "Be_BFS" => "BFS (BeOS)",
            "human68k" => "Human68k",
            s if s.starts_with("cpm:") => "CP/M",
            "adfs" => "ADFS",
            "acorndfs" => "Acorn DFS",
            "qdos" | "qxlwin" | "QDOS" => "QDOS",
            "andos" | "ANDOS" => "ANDOS",
            _ => "unknown",
        };
    }
    match partition_type {
        0xAF => "HFS/HFS+",
        0x83 => "ext/btrfs/xfs/reiserfs/UFS/JFS",
        0xA8 => "ProDOS",
        0x07 => "NTFS/exFAT/HPFS",
        // 0x11 is hidden FAT12; 0xEF is an EFI System Partition on an MBR disk.
        0x01 | 0x04 | 0x06 | 0x0E | 0x11 | 0x14 | 0x16 | 0x1E | 0x0B | 0x0C | 0x1B | 0x1C
        | 0xEF => "FAT",
        // Windows Recovery Environment.
        0x27 => "NTFS",
        // SGI synthetic type bytes (PartitionTable::Sgi).
        0xA0 => "XFS",
        0xA1 => "SGI EFS",
        0xA2 => "SGI EFS v1",
        // Minix (0x81) and old Minix (0x80).
        0x80 | 0x81 => "Minix",
        0xEB => "BFS (BeOS)",
        0xEC => "BeOS OFS",
        _ => "unknown",
    }
}

/// True if this filesystem's `CompactReader` returns a layout-preserving
/// stream (allocated blocks at their original byte offsets, free blocks
/// zeroed) rather than a packed stream (allocated blocks repacked at the
/// start with the FS metadata shrunk to match).
///
/// Used by the resize-to-minimum picker: layout-preserving filesystems
/// cannot be shrunk below their `last_data_byte` without an actual data
/// move (which the backup pipeline doesn't perform), so the defragmented
/// minimum is **not** achievable for them — only the in-place trim is.
/// Packing filesystems can be safely shrunk to their defragmented minimum
/// because the reader does the packing during the backup write.
pub fn is_layout_preserving_fs(partition_type: u8, partition_type_string: Option<&str>) -> bool {
    if let Some(s) = partition_type_string {
        if is_amiga_dos_type(s) {
            return true;
        }
        if is_amiga_pfs3_type(s) {
            return true;
        }
        if is_amiga_sfs_type(s) {
            return true;
        }
        return matches!(
            s,
            "Apple_HFS"
                | "Apple_HFSX"
                | "Apple_HFS+"
                | "Apple_UNIX_SVR2"
                | "Apple_UNIX_SRVR2"
                | "Apple_Rhapsody_UFS"
                | "Apple_PRODOS"
                | "Apple_ProDOS"
                | "Linux"
                // GPT Apple HFS/HFS+, Linux Filesystem and Linux Home GUIDs.
                | "48465300-0000-11AA-AA11-00306543ECAC"
                | "0FC63DAF-8483-4772-8E79-3D69D8477DE4"
                | "933AC7E1-2EB4-4F13-B844-0E14E2AEF915",
        );
    }
    // 0xA1 is our synthetic byte for SGI EFS (PartitionTable::Sgi).
    matches!(partition_type, 0xAF | 0x83 | 0xA8 | 0xA1)
}

/// True if this filesystem has a true defragmenting writer (clone pipeline)
/// that the shrink-to-minimum backup path can use to relocate data blocks.
/// When `true`, the defragmented minimum is genuinely achievable — the
/// clone re-emits the volume packed at the smaller size — so picking it as
/// the shrink target is safe.
///
/// Currently: HFS+/HFSX (via `stream_defragmented_hfsplus`) and PFS3
/// (via `clone_pfs3_volume`). HFS (classic), ext, btrfs, ProDOS, AFFS,
/// and SFS still rely on the layout-preserving reader and must use the
/// in-place trim instead.
pub fn has_defragmenting_writer(partition_type: u8, partition_type_string: Option<&str>) -> bool {
    if let Some(s) = partition_type_string {
        if is_amiga_pfs3_type(s) {
            return true;
        }
        return matches!(
            s,
            "Apple_HFS" | "Apple_HFSX" | "Apple_HFS+" | "48465300-0000-11AA-AA11-00306543ECAC"
        );
    }
    matches!(partition_type, 0xAF)
}

/// Pick the achievable shrink-to-minimum target for a partition given both
/// the in-place trim point and the defragmented (used-only) minimum.
///
/// - **Packing filesystems** (FAT, NTFS, exFAT): the CompactReader repacks
///   allocated clusters at the partition start, so the defragmented value
///   is what the backup actually emits — use it.
/// - **HFS+/HFSX**: the defrag-clone pipeline
///   ([`fs_mac::hfsplus_defrag::stream_defragmented_hfsplus`]) packs the volume at
///   the smaller size during the backup write — use the defragmented value.
/// - **Other layout-preserving filesystems** (HFS, ext, btrfs, ProDOS):
///   the backup pipeline does not yet relocate blocks, so anything below
///   `in_place` would silently drop allocated blocks. Use the in-place
///   value; the defragmented value is informational only until a true
///   defragmenting writer lands.
pub fn pick_shrink_target(
    partition_type: u8,
    partition_type_string: Option<&str>,
    in_place: Option<u64>,
    defragmented: Option<u64>,
) -> Option<u64> {
    if has_defragmenting_writer(partition_type, partition_type_string) {
        defragmented.or(in_place)
    } else if is_layout_preserving_fs(partition_type, partition_type_string) {
        in_place.or(defragmented)
    } else {
        defragmented.or(in_place)
    }
}

/// True if computing the minimum size for this partition type requires an
/// expensive filesystem walk (catalog/extent tree traversal).
///
/// Cheap path (allocation-bitmap reads): FAT, NTFS, exFAT.
/// Expensive path (full volume walk): HFS, HFS+, ext, btrfs, ProDOS.
pub fn is_expensive_minimum(partition_type: u8, partition_type_string: Option<&str>) -> bool {
    if let Some(s) = partition_type_string {
        if is_amiga_dos_type(s) {
            // AFFS minimum is a cheap bitmap scan — last allocated block.
            return false;
        }
        if is_amiga_pfs3_type(s) {
            // PFS3 last_data_byte is a bitmap-index walk — cheap.
            return false;
        }
        if is_amiga_sfs_type(s) {
            // SFS last_data_byte is a bitmap walk — cheap.
            return false;
        }
        return EXPENSIVE_MINIMUM_STRINGS.contains(&s);
    }
    EXPENSIVE_MINIMUM_BYTES.contains(&partition_type)
}

/// Type strings whose minimum needs a volume walk (Rhapsody is a UFS bitmap walk, like SVR2).
const EXPENSIVE_MINIMUM_STRINGS: &[&str] = &[
    "Apple_HFS",
    "Apple_HFSX",
    "Apple_HFS+",
    "Apple_UNIX_SVR2",
    "Apple_UNIX_SRVR2",
    "Apple_Rhapsody_UFS",
    "Apple_PRODOS",
    "Apple_ProDOS",
    "Linux",
    "48465300-0000-11AA-AA11-00306543ECAC",
    "0FC63DAF-8483-4772-8E79-3D69D8477DE4",
    "933AC7E1-2EB4-4F13-B844-0E14E2AEF915",
];

/// Type bytes whose minimum needs a volume walk; SGI EFS (0xA1, 0xA2) walks its inode table.
const EXPENSIVE_MINIMUM_BYTES: &[u8] = &[0xAF, 0x83, 0xA8, 0xA1, 0xA2];

/// The filesystems [`is_expensive_minimum`] names, for help text.
pub fn expensive_minimum_names() -> Vec<&'static str> {
    let mut names: Vec<&'static str> = EXPENSIVE_MINIMUM_BYTES
        .iter()
        .map(|&b| fs_name_for(b, None))
        .chain(
            EXPENSIVE_MINIMUM_STRINGS
                .iter()
                .map(|&s| fs_name_for(0, Some(s))),
        )
        .flat_map(|n| n.split('/'))
        .collect();
    names.sort_unstable();
    names.dedup();
    names
}

/// Compute the minimum size for a partition, optionally gated behind an
/// expensive-walk opt-in.
///
/// When `allow_expensive` is `false` and the filesystem requires a volume
/// walk, returns `Deferred { fs_name }`. The caller is expected to log a
/// message such as "Need to calculate minimum size due to filesystem {fs_name}"
/// and surface a UI affordance to re-invoke with `allow_expensive=true`.
///
/// `progress` receives short phase strings ("Opening filesystem...",
/// "Computing last data byte...") so a worker thread can update its status.
#[allow(clippy::too_many_arguments)] // unified dispatcher takes reader, fs identification, sizing modes, callbacks
pub fn partition_minimum_size<R: Read + Seek + Send + 'static>(
    reader: R,
    partition_offset: u64,
    partition_type: u8,
    partition_type_string: Option<&str>,
    partition_size: u64,
    allow_expensive: bool,
    wrapper_hint: Option<hfsplus_wrapper_clone::WrappedHfsPlusInfo>,
    progress: &dyn Fn(&str),
) -> MinimumResult {
    partition_minimum_size_cancellable(
        reader,
        partition_offset,
        partition_type,
        partition_type_string,
        partition_size,
        allow_expensive,
        wrapper_hint,
        progress,
        &|| false,
    )
}

/// [`partition_minimum_size`] that asks `cancel` between phases and stops with
/// an empty result, so a closed source does not keep a worker reading it.
#[allow(clippy::too_many_arguments)] // same dispatcher, plus the cancel probe
pub fn partition_minimum_size_cancellable<R: Read + Seek + Send + 'static>(
    reader: R,
    partition_offset: u64,
    partition_type: u8,
    partition_type_string: Option<&str>,
    partition_size: u64,
    allow_expensive: bool,
    wrapper_hint: Option<hfsplus_wrapper_clone::WrappedHfsPlusInfo>,
    progress: &dyn Fn(&str),
    cancel: &dyn Fn() -> bool,
) -> MinimumResult {
    let cancelled = || MinimumResult::Computed {
        in_place: None,
        defragmented: None,
        fragmentation_percent: None,
    };
    if !allow_expensive && is_expensive_minimum(partition_type, partition_type_string) {
        return MinimumResult::Deferred {
            fs_name: fs_name_for(partition_type, partition_type_string),
        };
    }
    // Detect wrapper layout BEFORE consuming the reader into open_filesystem.
    // For wrapped HFS+ we keep the parsed `WrappedHfsPlusInfo` so that the
    // reported defragmented value can be routed through
    // `plan_wrapped_clone`, matching exactly what the clone-time pipeline
    // will produce. Inflating with a raw "inner + overhead" sum would round
    // the inner up to the outer wrapper's allocation-block boundary at
    // clone time and disagree with the precomputed value (the engine then
    // bails with "planned size disagrees with resize plan size").
    //
    // When `wrapper_hint` is supplied, the caller has already probed the
    // MDB via a race-safe path (positioned read on a non-shared handle)
    // and we skip our own seek+read probe. This matters when the reader
    // is a `try_clone`'d fd that shares its seek offset with other workers:
    // a concurrent seek can clobber the probe and leak another partition's
    // wrapper params. See min_size_runner.
    let mut reader = reader;
    let (wrapper_info, wrapper_source) = if let Some(hint) = wrapper_hint {
        (Some(hint), "hint")
    } else {
        if cancel() {
            progress("Cancelled");
            return cancelled();
        }
        progress("Probing for HFS wrapper...");
        let info =
            hfsplus_wrapper_clone::detect_wrapped_hfsplus(&mut reader, partition_offset, u64::MAX);
        (info, "probe")
    };
    match wrapper_info.as_ref() {
        Some(info) => progress(&format!(
            "Wrapper detected ({wrapper_source}): al_block_size={} drAlBlSt={} drNmAlBlks={} \
             embed_start_block={} embed_block_count={} inner_offset={} inner_size={}",
            info.al_block_size,
            info.al_block_start_sector,
            info.source_total_blocks,
            info.embed_start_block,
            info.embed_block_count,
            info.inner_offset,
            info.inner_size,
        )),
        None => progress("No HFS wrapper detected (flat HFS+ or non-HFS)"),
    }
    if cancel() {
        progress("Cancelled");
        return cancelled();
    }
    let label_head = embedded_label_bytes(&mut reader, partition_offset, partition_type_string);
    progress("Opening filesystem...");
    let mut fs = match open_filesystem_sized(
        reader,
        partition_offset,
        Some(partition_size),
        partition_type,
        partition_type_string,
    ) {
        Ok(fs) => fs,
        Err(e) => {
            // Pipe the actual error through the progress callback so the
            // caller (min_size_runner -> backup_tab/inspect_tab) can log
            // why the volume couldn't be opened. Surfaces issues like
            // sector-aligned read failures, embedded HFS+ resolution
            // mismatches, or VH parse errors that would otherwise be
            // silently turned into "filesystem could not be opened".
            progress(&format!("open_filesystem failed: {e}"));
            return MinimumResult::Computed {
                in_place: None,
                defragmented: None,
                fragmentation_percent: None,
            };
        }
    };
    if cancel() {
        progress("Cancelled");
        return cancelled();
    }
    progress("Computing last data byte...");
    let in_place = fs
        .last_data_byte()
        .ok()
        .map(|m| (m + label_head).min(partition_size));
    if cancel() {
        progress("Cancelled");
        return cancelled();
    }
    progress("Computing fragmentation...");
    let fragmentation_percent = match fs.fragmentation_stats() {
        Some(Ok(stats)) => {
            let p = stats.percent();
            if let Some(pv) = p {
                progress(&format!(
                    "fragmentation: {}/{} files with multiple extents ({:.1}%)",
                    stats.fragmented_files, stats.files_with_data, pv,
                ));
            } else {
                progress("fragmentation: no files with data forks");
            }
            p
        }
        Some(Err(e)) => {
            progress(&format!("fragmentation stats failed: {e}"));
            None
        }
        None => None,
    };
    if cancel() {
        progress("Cancelled");
        return cancelled();
    }
    progress("Computing defragmented minimum...");
    let inner_defrag = fs.defragmented_minimum_size().ok();
    let defragmented = inner_defrag.and_then(|m| {
        progress(&format!("inner_defragmented_minimum_size={m}"));
        let partition_level = match wrapper_info.as_ref() {
            // For wrapped HFS+, the partition extent must be:
            //   wrapper_overhead + ceil(inner_min / outer_al_block_size) * outer_al_block_size
            // Routing through plan_wrapped_clone guarantees the cached
            // minimum equals what the clone pipeline will emit — matching
            // both `new_partition_size` and the resize plan exactly.
            Some(info) => match hfsplus_wrapper_clone::plan_wrapped_clone(info, m) {
                Ok(plan) => {
                    progress(&format!(
                        "plan_wrapped_clone OK: new_partition_size={} new_inner_size={} \
                         new_embed_block_count={} new_total_blocks={}",
                        plan.new_partition_size,
                        plan.new_inner_size,
                        plan.new_embed_block_count,
                        plan.new_total_blocks,
                    ));
                    plan.new_partition_size
                }
                Err(e) => {
                    progress(&format!("plan_wrapped_clone failed: {e}"));
                    return None;
                }
            },
            None => m + label_head,
        };
        let clamped = partition_level.min(partition_size);
        progress(&format!(
            "partition-level defragmented={} (clamped from {} by partition_size={})",
            clamped, partition_level, partition_size,
        ));
        Some(clamped)
    });
    MinimumResult::Computed {
        in_place,
        defragmented,
        fragmentation_percent,
    }
}

/// Open a filesystem for browsing within a partition.
///
/// `reader` must be seekable and positioned at the partition start.
/// `partition_type` is the MBR partition type byte.
/// `partition_type_string` is the APM partition type string (e.g. "Apple_HFS").
pub fn open_filesystem<R: Read + Seek + Send + 'static>(
    reader: R,
    partition_offset: u64,
    partition_type: u8,
    partition_type_string: Option<&str>,
) -> Result<Box<dyn Filesystem>, FilesystemError> {
    open_filesystem_with_passphrase(
        reader,
        partition_offset,
        partition_type,
        partition_type_string,
        None,
    )
}

/// Like [`open_filesystem`], but tells the driver how long the partition is.
///
/// Most filesystems record their own size and ignore this. AFFS does not — its
/// root block sits at the volume's midpoint, so a driver handed a whole-disk
/// reader infers the midpoint of the *disk* and fails on any partition that is
/// not last (R-042). Callers that have a partition table should prefer this;
/// `None` is the honest answer for a bare image, where the reader's end really
/// is the volume's end.
pub fn open_filesystem_sized<R: Read + Seek + Send + 'static>(
    reader: R,
    partition_offset: u64,
    partition_size: Option<u64>,
    partition_type: u8,
    partition_type_string: Option<&str>,
) -> Result<Box<dyn Filesystem>, FilesystemError> {
    open_filesystem_full(
        reader,
        partition_offset,
        partition_size,
        partition_type,
        partition_type_string,
        None,
    )
}

/// Like [`open_filesystem`], but carries an optional filesystem-level
/// `passphrase` for volumes that encrypt their own contents (APFS FileVault).
/// The passphrase is ignored by every filesystem that isn't encrypted; on an
/// encrypted APFS volume, `None` opens it locked (browse then reports
/// "passphrase required") and a wrong passphrase is an error.
pub fn open_filesystem_with_passphrase<R: Read + Seek + Send + 'static>(
    reader: R,
    partition_offset: u64,
    partition_type: u8,
    partition_type_string: Option<&str>,
    passphrase: Option<&str>,
) -> Result<Box<dyn Filesystem>, FilesystemError> {
    open_filesystem_full(
        reader,
        partition_offset,
        None,
        partition_type,
        partition_type_string,
        passphrase,
    )
}

/// The dispatch every other opener delegates to. `partition_size` is threaded
/// to the drivers that cannot derive it themselves; see [`open_filesystem_sized`].
pub fn open_filesystem_full<R: Read + Seek + Send + 'static>(
    mut reader: R,
    partition_offset: u64,
    partition_size: Option<u64>,
    partition_type: u8,
    partition_type_string: Option<&str>,
    passphrase: Option<&str>,
) -> Result<Box<dyn Filesystem>, FilesystemError> {
    // An ICON drive's unused partition is all zero: say so instead of "type not supported".
    if partition_type_string.is_none() && matches!(partition_type, 0x07..=0x09) {
        let mut head = [0u8; 1024];
        let blank = reader
            .seek(SeekFrom::Start(partition_offset))
            .and_then(|_| reader.read_exact(&mut head))
            .is_ok_and(|_| crate::rbformats::icon_hd::looks_unformatted(&head));
        if blank {
            return Err(FilesystemError::Unsupported(
                "this partition is blank: it has never been formatted".into(),
            ));
        }
    }
    // Check string-based type first (APM partitions)
    if let Some(type_str) = partition_type_string {
        return open_filesystem_by_string(
            reader,
            partition_offset,
            partition_size,
            type_str,
            passphrase,
        );
    }
    match partition_type {
        // Auto-detect (superfloppy / type byte 0)
        0x00 => {
            let fs_type = detect_filesystem_type(&mut reader, partition_offset);
            match fs_type {
                "fat" => Ok(Box::new(fat::FatFilesystem::open(
                    reader,
                    partition_offset,
                )?)),
                "ntfs" => Ok(Box::new(ntfs::NtfsFilesystem::open(
                    reader,
                    partition_offset,
                )?)),
                "exfat" => Ok(Box::new(exfat::ExfatFilesystem::open(
                    reader,
                    partition_offset,
                )?)),
                "ods" => Ok(Box::new(ods::OdsFilesystem::open(
                    reader,
                    partition_offset,
                )?)),
                "sysv" => Ok(Box::new(fs_unix::sysv::SysvFilesystem::open(
                    reader,
                    partition_offset,
                )?)),
                "advfs" => Ok(Box::new(fs_dec::advfs::AdvfsFilesystem::open(
                    reader,
                    partition_offset,
                )?)),
                "hpfs" => Ok(Box::new(hpfs::HpfsFilesystem::open(
                    reader,
                    partition_offset,
                )?)),
                "fep" => Ok(Box::new(fs_fep::fep::FepFilesystem::open(
                    reader,
                    partition_offset,
                )?)),
                "oric_jasmin" => Ok(Box::new(oric::OricFilesystem::open(
                    reader,
                    partition_offset,
                )?)),
                "hfs" => Ok(Box::new(hfs::HfsFilesystem::open_sized(
                    reader,
                    partition_offset,
                    partition_size,
                )?)),
                // A bare HFS-wrapped HFS+ image (an OS 9 "Extended" volume) keeps
                // its real volume behind the wrapper; opening at byte 0 saw an MDB.
                "hfsplus" => {
                    let (_, hfsplus_offset) = resolve_apple_hfs(&mut reader, partition_offset);
                    Ok(Box::new(hfsplus::HfsPlusFilesystem::open(
                        reader,
                        hfsplus_offset,
                    )?))
                }
                "mfs" => Ok(Box::new(mfs::MfsFilesystem::open(
                    reader,
                    partition_offset,
                )?)),
                "ext" => Ok(Box::new(ext::ExtFilesystem::open(
                    reader,
                    partition_offset,
                )?)),
                "squashfs" => Ok(Box::new(squashfs::SquashfsFilesystem::open(
                    reader,
                    partition_offset,
                )?)),
                "cramfs" => Ok(Box::new(fs_squashfs::cramfs::CramfsFilesystem::open(
                    reader,
                    partition_offset,
                )?)),
                "SIMH tape" => Ok(Box::new(dsk_tape::simh::SimhTape::open(
                    reader,
                    partition_offset,
                )?)),
                "ISIS-II" => Ok(Box::new(fs_8bit::isis::open(reader, partition_offset)?)),
                "VZ-DOS" => Ok(Box::new(fs_8bit::vzdos::open(reader, partition_offset)?)),
                "Sharp MZ" => Ok(Box::new(fs_8bit::sharpmz::open(reader, partition_offset)?)),
                "BK MicroDOS" => Ok(Box::new(fs_8bit::bkdos::open(reader, partition_offset)?)),
                "Thomson DOS" => Ok(Box::new(fs_8bit::thomson::open(reader, partition_offset)?)),
                "Opus Discovery" => Ok(Box::new(fs_8bit::opus::open(reader, partition_offset)?)),
                "TR-DOS SCL" => Ok(Box::new(fs_8bit::scl::open(reader, partition_offset)?)),
                "ZX Microdrive" => Ok(Box::new(fs_8bit::microdrive::open(
                    reader,
                    partition_offset,
                )?)),
                "Adam EOS" => Ok(Box::new(fs_8bit::adam::open(reader, partition_offset)?)),
                "ZFS" => Ok(Box::new(fs_squashfs::zfs::ZfsFilesystem::open(
                    reader,
                    partition_offset,
                )?)),
                "omfs" => Ok(Box::new(fs_unix::omfs::OmfsFilesystem::open(
                    reader,
                    partition_offset,
                )?)),
                "ocfs2" => Ok(Box::new(fs_unix::ocfs2::Ocfs2Filesystem::open(
                    reader,
                    partition_offset,
                )?)),
                "TRSDOS" => Ok(Box::new(fs_8bit::trsdos::open(reader, partition_offset)?)),
                "SAMDOS" => Ok(Box::new(fs_8bit::samdos::open(reader, partition_offset)?)),
                "Sedoric" => Ok(Box::new(fs_8bit::sedoric::open(reader, partition_offset)?)),
                "N88-BASIC" => Ok(Box::new(fs_8bit::n88::open(reader, partition_offset)?)),
                "SpartaDOS" => Ok(Box::new(fs_8bit::sparta::open_sparta(
                    reader,
                    partition_offset,
                )?)),
                "MyDOS" => Ok(Box::new(fs_8bit::sparta::open_mydos(
                    reader,
                    partition_offset,
                )?)),
                "uwbfs" => Ok(Box::new(fs_unix::uwbfs::UwbfsFilesystem::open(
                    reader,
                    partition_offset,
                )?)),
                "dump" => Ok(Box::new(dsk_tape::dump::DumpFilesystem::open(
                    reader,
                    partition_offset,
                )?)),
                "f2fs" => Ok(Box::new(fs_unix::f2fs::F2fsFilesystem::open(
                    reader,
                    partition_offset,
                )?)),
                "nilfs2" => Ok(Box::new(fs_unix::nilfs2::Nilfs2Filesystem::open(
                    reader,
                    partition_offset,
                )?)),
                "gfs2" => Ok(Box::new(fs_unix::gfs2::Gfs2Filesystem::open(
                    reader,
                    partition_offset,
                )?)),
                "ubifs" => Ok(Box::new(fs_squashfs::ubifs::UbifsFilesystem::open(
                    reader,
                    partition_offset,
                )?)),
                "xiafs" => Ok(Box::new(fs_unix::early_linux::EarlyLinuxFilesystem::open(
                    reader,
                    partition_offset,
                )?)),
                "extfs" => Ok(Box::new(fs_unix::early_linux::EarlyLinuxFilesystem::open(
                    reader,
                    partition_offset,
                )?)),
                "rt11" => Ok(Box::new(fs_dec::rt11::Rt11Filesystem::open(
                    reader,
                    partition_offset,
                )?)),
                // FATX keeps no size of its own: the cluster count comes from the partition's.
                "fatx" => Ok(Box::new(match partition_size.filter(|&s| s > 0) {
                    Some(size) => {
                        fs_pc::fatx::FatxFilesystem::open_sized(reader, partition_offset, size)?
                    }
                    None => fs_pc::fatx::FatxFilesystem::open(reader, partition_offset)?,
                })),
                "erofs" => Ok(Box::new(fs_squashfs::erofs::ErofsFilesystem::open(
                    reader,
                    partition_offset,
                )?)),
                "jffs2" => Ok(Box::new(fs_squashfs::jffs2::Jffs2Filesystem::open(
                    reader,
                    partition_offset,
                )?)),
                "romfs" => Ok(Box::new(fs_unix::romfs::RomfsFilesystem::open(
                    reader,
                    partition_offset,
                )?)),
                "btrfs" => Ok(Box::new(btrfs::BtrfsFilesystem::open(
                    reader,
                    partition_offset,
                )?)),
                "prodos" => Ok(Box::new(prodos::ProDosFilesystem::open(
                    reader,
                    partition_offset,
                )?)),
                "applesdos33" => Ok(Box::new(apple_dos::AppleDosFilesystem::open(
                    reader,
                    partition_offset,
                )?)),
                "cbmdos" => Ok(Box::new(cbm::CbmFilesystem::open(
                    reader,
                    partition_offset,
                )?)),
                "ataridos" => Ok(Box::new(atari_dos::AtariDosFilesystem::open(
                    reader,
                    partition_offset,
                )?)),
                "rsdos" => Ok(Box::new(rsdos::RsdosFilesystem::open(
                    reader,
                    partition_offset,
                )?)),
                "dragondos" => Ok(Box::new(dragondos::DragonDosFilesystem::open(
                    reader,
                    partition_offset,
                )?)),
                "acorndfs" => Ok(Box::new(dfs::DfsFilesystem::open(
                    reader,
                    partition_offset,
                )?)),
                "os9" => Ok(Box::new(os9::Os9Filesystem::open(
                    reader,
                    partition_offset,
                )?)),
                "adfs" => Ok(Box::new(adfs::AdfsFilesystem::open(
                    reader,
                    partition_offset,
                )?)),
                "qdos" => Ok(Box::new(qdos::QdosFilesystem::open(
                    reader,
                    partition_offset,
                )?)),
                "qdos_mdv" => Ok(Box::new(qdos_mdv::QdosMdvFilesystem::open(
                    reader,
                    partition_offset,
                )?)),
                "andos" => Ok(Box::new(andos::AndosFilesystem::open(
                    reader,
                    partition_offset,
                )?)),
                "xfs" => Ok(Box::new(xfs::XfsFilesystem::open(
                    reader,
                    partition_offset,
                )?)),
                "reiserfs" => Ok(Box::new(reiserfs::ReiserFsFilesystem::open(
                    reader,
                    partition_offset,
                )?)),
                "ufs" => Ok(Box::new(ufs::UfsFilesystem::open(
                    reader,
                    partition_offset,
                )?)),
                "vxfs" => Ok(Box::new(vxfs::VxfsFilesystem::open(
                    reader,
                    partition_offset,
                )?)),
                "jfs1" => Ok(Box::new(jfs1::Jfs1Filesystem::open(
                    reader,
                    partition_offset,
                )?)),
                "sun2tape" => Ok(Box::new(sun2tape::TapeFilesystem::open(
                    reader,
                    partition_offset,
                )?)),
                "jfs" => Ok(Box::new(jfs::JfsFilesystem::open(
                    reader,
                    partition_offset,
                )?)),
                "bfs" => Ok(Box::new(bfs::BfsFilesystem::open(
                    reader,
                    partition_offset,
                )?)),
                "ofs" => Ok(Box::new(ofs::OfsFilesystem::open(
                    reader,
                    partition_offset,
                )?)),
                "efs" => Ok(Box::new(efs::EfsFilesystem::open(
                    reader,
                    partition_offset,
                )?)),
                "efs_v1" => Ok(Box::new(efs_v1::EfsV1Filesystem::open(
                    reader,
                    partition_offset,
                )?)),
                "minix" => Ok(Box::new(minix::MinixFilesystem::open(
                    reader,
                    partition_offset,
                )?)),
                "ucsd" => Ok(Box::new(ucsd::UcsdFilesystem::open(
                    reader,
                    partition_offset,
                )?)),
                "qnx2" => Ok(Box::new(qnx2::Qnx2Filesystem::open_sized(
                    reader,
                    partition_offset,
                    partition_size,
                )?)),
                "qnx4" => Ok(Box::new(qnx4::Qnx4Filesystem::open(
                    reader,
                    partition_offset,
                )?)),
                "qnx6" => Ok(Box::new(qnx6::Qnx6Filesystem::open(
                    reader,
                    partition_offset,
                )?)),
                "trdos" => Ok(Box::new(trdos::TrdosFilesystem::open(
                    reader,
                    partition_offset,
                )?)),
                "ti99" => Ok(Box::new(ti99::Ti99Filesystem::open(
                    reader,
                    partition_offset,
                )?)),
                "human68k" => Ok(Box::new(human68k::Human68kFilesystem::open(
                    reader,
                    partition_offset,
                )?)),
                "affs" => Ok(Box::new(affs::AffsFilesystem::open_sized(
                    reader,
                    partition_offset,
                    partition_size,
                )?)),
                "apfs" => Ok(Box::new(apfs::ApfsFilesystem::open_with_passphrase(
                    reader,
                    partition_offset,
                    passphrase,
                )?)),
                // No filesystem recognized. Rather than erroring, fall back to
                // the synthetic carve view so the user can still pull a raw
                // copy and any recoverable text/JSON content off the image.
                _ => Ok(Box::new(carve::CarveFilesystem::open_sized(
                    reader,
                    partition_offset,
                    partition_size,
                )?)),
            }
        }
        // FAT12
        0x01 => Ok(Box::new(fat::FatFilesystem::open(
            reader,
            partition_offset,
        )?)),
        // FAT16
        0x04 | 0x06 | 0x0E | 0x14 | 0x16 | 0x1E => Ok(Box::new(fat::FatFilesystem::open(
            reader,
            partition_offset,
        )?)),
        // FAT32
        0x0B | 0x0C | 0x1B | 0x1C => Ok(Box::new(fat::FatFilesystem::open(
            reader,
            partition_offset,
        )?)),
        // NTFS/exFAT — distinguish by superblock magic
        0x07 => {
            let fs_type = detect_0x07_type(&mut reader, partition_offset);
            match fs_type {
                "ntfs" => Ok(Box::new(ntfs::NtfsFilesystem::open(
                    reader,
                    partition_offset,
                )?)),
                "exfat" => Ok(Box::new(exfat::ExfatFilesystem::open(
                    reader,
                    partition_offset,
                )?)),
                "hpfs" => Ok(Box::new(hpfs::HpfsFilesystem::open(
                    reader,
                    partition_offset,
                )?)),
                "fep" => Ok(Box::new(fs_fep::fep::FepFilesystem::open(
                    reader,
                    partition_offset,
                )?)),
                // `detect_0x07_type` only ever answers ntfs / exfat / hpfs, so
                // anything else means the type byte is simply wrong about its
                // own contents - FAT under 0x07 is the common case. Hand it to
                // full detection rather than refusing on the strength of a
                // label the disk has already contradicted.
                _ => open_filesystem_full(
                    reader,
                    partition_offset,
                    partition_size,
                    0x00,
                    None,
                    passphrase,
                ),
            }
        }
        // Linux — detect ext / btrfs / xfs by magic bytes.
        // Also accept FAT: some MSX HDD formatters (Nextor and friends) write
        // type 0x83 for FAT12/16 partitions instead of the standard 0x01/0x06.
        0x83 => {
            let fs_type = detect_filesystem_type(&mut reader, partition_offset);
            match fs_type {
                "ext" => Ok(Box::new(ext::ExtFilesystem::open(
                    reader,
                    partition_offset,
                )?)),
                "squashfs" => Ok(Box::new(squashfs::SquashfsFilesystem::open(
                    reader,
                    partition_offset,
                )?)),
                "cramfs" => Ok(Box::new(fs_squashfs::cramfs::CramfsFilesystem::open(
                    reader,
                    partition_offset,
                )?)),
                "ZFS" => Ok(Box::new(fs_squashfs::zfs::ZfsFilesystem::open(
                    reader,
                    partition_offset,
                )?)),
                "omfs" => Ok(Box::new(fs_unix::omfs::OmfsFilesystem::open(
                    reader,
                    partition_offset,
                )?)),
                "ocfs2" => Ok(Box::new(fs_unix::ocfs2::Ocfs2Filesystem::open(
                    reader,
                    partition_offset,
                )?)),
                "f2fs" => Ok(Box::new(fs_unix::f2fs::F2fsFilesystem::open(
                    reader,
                    partition_offset,
                )?)),
                "nilfs2" => Ok(Box::new(fs_unix::nilfs2::Nilfs2Filesystem::open(
                    reader,
                    partition_offset,
                )?)),
                "gfs2" => Ok(Box::new(fs_unix::gfs2::Gfs2Filesystem::open(
                    reader,
                    partition_offset,
                )?)),
                "ubifs" => Ok(Box::new(fs_squashfs::ubifs::UbifsFilesystem::open(
                    reader,
                    partition_offset,
                )?)),
                "xiafs" => Ok(Box::new(fs_unix::early_linux::EarlyLinuxFilesystem::open(
                    reader,
                    partition_offset,
                )?)),
                "extfs" => Ok(Box::new(fs_unix::early_linux::EarlyLinuxFilesystem::open(
                    reader,
                    partition_offset,
                )?)),
                "erofs" => Ok(Box::new(fs_squashfs::erofs::ErofsFilesystem::open(
                    reader,
                    partition_offset,
                )?)),
                "jffs2" => Ok(Box::new(fs_squashfs::jffs2::Jffs2Filesystem::open(
                    reader,
                    partition_offset,
                )?)),
                "romfs" => Ok(Box::new(fs_unix::romfs::RomfsFilesystem::open(
                    reader,
                    partition_offset,
                )?)),
                "btrfs" => Ok(Box::new(btrfs::BtrfsFilesystem::open(
                    reader,
                    partition_offset,
                )?)),
                "xfs" => Ok(Box::new(xfs::XfsFilesystem::open(
                    reader,
                    partition_offset,
                )?)),
                "reiserfs" => Ok(Box::new(reiserfs::ReiserFsFilesystem::open(
                    reader,
                    partition_offset,
                )?)),
                "ufs" => Ok(Box::new(ufs::UfsFilesystem::open(
                    reader,
                    partition_offset,
                )?)),
                "vxfs" => Ok(Box::new(vxfs::VxfsFilesystem::open(
                    reader,
                    partition_offset,
                )?)),
                "jfs1" => Ok(Box::new(jfs1::Jfs1Filesystem::open(
                    reader,
                    partition_offset,
                )?)),
                "sun2tape" => Ok(Box::new(sun2tape::TapeFilesystem::open(
                    reader,
                    partition_offset,
                )?)),
                "jfs" => Ok(Box::new(jfs::JfsFilesystem::open(
                    reader,
                    partition_offset,
                )?)),
                "fat" => Ok(Box::new(fat::FatFilesystem::open(
                    reader,
                    partition_offset,
                )?)),
                // fdisk's default byte hosts Minix, HFS+ and more; the wrong
                // label is not proof there is nothing here (see the `_` arm).
                _ => open_filesystem_full(
                    reader,
                    partition_offset,
                    partition_size,
                    0x00,
                    None,
                    passphrase,
                ),
            }
        }
        // Apple HFS/HFS+ on MBR disks
        0xAF => {
            let (fs_type, hfsplus_offset) = resolve_apple_hfs(&mut reader, partition_offset);
            match fs_type {
                "hfsplus" => Ok(Box::new(hfsplus::HfsPlusFilesystem::open(
                    reader,
                    hfsplus_offset,
                )?)),
                _ => Ok(Box::new(hfs::HfsFilesystem::open_sized(
                    reader,
                    partition_offset,
                    partition_size,
                )?)),
            }
        }
        // ProDOS on MBR disks (type byte 0xA8)
        0xA8 => Ok(Box::new(prodos::ProDosFilesystem::open(
            reader,
            partition_offset,
        )?)),
        // BeOS BFS (type byte 0xEB). The BeOS installer also writes 0xEB for
        // its swap partition, so `open` validates the superblock magic.
        0xEB => Ok(Box::new(bfs::BfsFilesystem::open(
            reader,
            partition_offset,
        )?)),
        // SGI EFS — synthetic type byte emitted by PartitionTable::Sgi.
        0xA1 => Ok(Box::new(efs::EfsFilesystem::open(
            reader,
            partition_offset,
        )?)),
        // SGI EFS v1 — synthetic byte from PartitionTable::SgiDkLabel.
        0xA2 => Ok(Box::new(efs_v1::EfsV1Filesystem::open(
            reader,
            partition_offset,
        )?)),
        // SGI XFS — synthetic type byte emitted by PartitionTable::Sgi.
        0xA0 => Ok(Box::new(xfs::XfsFilesystem::open(
            reader,
            partition_offset,
        )?)),
        // Minix (MBR type 0x81) and old Minix (0x80). The superblock magic is
        // validated in open(), so a mislabeled partition fails cleanly.
        0x80 | 0x81 => {
            // 1992-93 Linux kept its Minix partition type when it moved to extfs or xiafs.
            let mut reader = reader;
            if fs_unix::early_linux::detect(&mut reader, partition_offset).is_some() {
                return Ok(Box::new(fs_unix::early_linux::EarlyLinuxFilesystem::open(
                    reader,
                    partition_offset,
                )?));
            }
            Ok(Box::new(minix::MinixFilesystem::open(
                reader,
                partition_offset,
            )?))
        }
        // An unhandled type byte is not proof there is nothing here. MBR type
        // codes are a sprawl - the "hidden" FAT variants (0x11/0x14/0x1B/0x1C),
        // 0x27 for Windows RE, 0xEF for an ESP on an MBR disk - and no table
        // will ever have all of them. If the superblock names a filesystem we
        // support, open it; the type byte was simply wrong.
        //
        // The original error is kept for the case that matters: content we
        // genuinely do not recognize. Naming the type byte there is more use
        // than silently handing back the carve view auto-detect would end at.
        _ => {
            if detect_filesystem_type(&mut reader, partition_offset) == "unknown" {
                return Err(FilesystemError::Unsupported(format!(
                    "filesystem type 0x{:02X} not supported for browsing",
                    partition_type
                )));
            }
            open_filesystem_full(
                reader,
                partition_offset,
                partition_size,
                0x00,
                None,
                passphrase,
            )
        }
    }
}

/// What a caller knows about *where* a filesystem lives, beyond its offset.
///
/// Almost every driver writes surgically inside structures it read from the
/// partition, and needs none of this. The ones that rewrite their whole image
/// do: SquashFS has no in-place write at all, so committing an edit means
/// replacing every byte, and that raises two questions an offset cannot answer
/// — how far it may grow, and whether there is a file it could be swapped in
/// for atomically instead of overwritten in place.
///
/// Every field defaults to "unknown", which is always the safe reading.
#[derive(Default, Clone, Copy)]
pub struct EditContext<'a> {
    /// Bytes the filesystem may occupy where it sits. `None` when the caller
    /// doesn't know, which a driver must treat as "assume it may not grow".
    pub partition_len: Option<u64>,
    /// Path of the backing file, set **only** when the handle is a plain file
    /// on disk *and* the filesystem occupies all of it — so replacing the file
    /// replaces exactly the filesystem and nothing else.
    ///
    /// Leave it `None` for a partition inside a larger image, a decoded
    /// container temp, a CHD/QCOW2 session, or a remote handle: renaming over
    /// any of those would destroy the surrounding image.
    pub whole_file_path: Option<&'a std::path::Path>,
    /// A ceiling the *user* asked for, on top of whatever the container
    /// imposes. `None` means "no request" — the container still binds.
    ///
    /// Unlike the other two fields this is a preference rather than a fact
    /// about placement, and it exists for the same reason they do: only a
    /// driver that rewrites its whole image can meaningfully be given one.
    pub rebuild_budget: Option<squashfs_edit::SizeBudget>,
}

/// Open a filesystem for editing (read + write access).
///
/// Same dispatch logic as `open_filesystem` but requires a writable reader and
/// returns a `Box<dyn EditableFilesystem>`.
///
/// Nothing is known about the surrounding container, so a driver that needs
/// that falls back to its safest assumption. Prefer
/// [`open_editable_filesystem_with`] when the caller can fill in an
/// [`EditContext`].
pub fn open_editable_filesystem<R: Read + Write + Seek + Send + 'static>(
    reader: R,
    partition_offset: u64,
    partition_type: u8,
    partition_type_string: Option<&str>,
) -> Result<Box<dyn EditableFilesystem>, FilesystemError> {
    open_editable_filesystem_with(
        reader,
        partition_offset,
        EditContext::default(),
        partition_type,
        partition_type_string,
    )
}

/// Refuse to edit one disk's share of a Linux RAID array whose data starts where the partition (or disk) does.
fn refuse_raid_member<R: Read + Seek>(
    reader: &mut R,
    offset: u64,
    len: Option<u64>,
) -> Result<(), FilesystemError> {
    let disk = reader.seek(SeekFrom::End(0))?;
    let rows = |reader: &mut R| {
        crate::partition::PartitionTable::detect(reader)
            .map(|table| table.partitions())
            .unwrap_or_default()
    };
    let len = len.or_else(|| {
        let row = rows(reader).into_iter().find(|p| p.byte_offset() == offset);
        row.map(|p| p.size_bytes)
    });
    let len = len.unwrap_or(disk.saturating_sub(offset));
    let member = |reader: &mut R, start: u64, len: u64| {
        part_tables::md::detect(reader, start, len).is_some_and(|m| m.data_offset == 0)
    };
    // The last partition's superblock can sit where the whole disk's would; then it is the partition's.
    let found = member(reader, offset, len)
        || member(reader, 0, disk)
            && !rows(reader)
                .iter()
                .any(|p| p.byte_offset() > 0 && member(reader, p.byte_offset(), p.size_bytes));
    if found {
        return Err(FilesystemError::Unsupported(
            "this is one disk of a Linux RAID array; changing it alone would damage the array \
             or leave its copies different. If the array is gone, clear its superblock first \
             (mdadm --zero-superblock)"
                .into(),
        ));
    }
    reader.seek(SeekFrom::Start(offset))?;
    Ok(())
}

/// [`open_editable_filesystem`], told what the caller knows about the
/// filesystem's surroundings. See [`EditContext`].
pub fn open_editable_filesystem_with<R: Read + Write + Seek + Send + 'static>(
    mut reader: R,
    partition_offset: u64,
    edit_ctx: EditContext<'_>,
    partition_type: u8,
    partition_type_string: Option<&str>,
) -> Result<Box<dyn EditableFilesystem>, FilesystemError> {
    let partition_len = edit_ctx.partition_len;
    if !partition_type_string.is_some_and(crate::partition::is_lvm_type) {
        refuse_raid_member(&mut reader, partition_offset, partition_len)?;
    }
    // Set when the type string is one we have no arm for, so the type-byte
    // match below is entered in auto-detect mode instead of erroring out.
    let mut auto_detect = false;
    // Check string-based type first (APM partitions)
    if let Some(type_str) = partition_type_string {
        match type_str {
            // An LV in several runs edits through them, like its read arm.
            s if s.starts_with(part_tables::lvm::LVM_RUNS) => {
                let runs = part_tables::lvm::decode_runs(s)
                    .ok_or_else(|| FilesystemError::Parse(format!("bad LV run list '{s}'")))?;
                let lv = part_tables::lvm::ExtentReader::new(reader, runs);
                let ctx = EditContext {
                    partition_len: Some(lv.len()),
                    whole_file_path: None,
                    ..edit_ctx
                };
                let lv: Box<dyn crate::rbformats::ReadWriteSeek> = Box::new(lv);
                return open_editable_filesystem_with(lv, 0, ctx, 0x00, None);
            }
            s if s.starts_with(part_tables::lvm::MD_RUNS) => {
                return Err(FilesystemError::Unsupported(
                    "this is one disk of a Linux RAID mirror; changing it alone would leave the \
                     copies different without the array noticing"
                        .into(),
                ));
            }
            s if s.starts_with(crate::partition::LVM_UNAVAILABLE) => {
                return Err(FilesystemError::Unsupported(
                    s[crate::partition::LVM_UNAVAILABLE.len()..].to_string(),
                ));
            }
            // "Apple_HFS" (APM) and "48465300-..." (GPT "Apple HFS/HFS+" type
            // GUID, from `hdiutil create` / UDIF DMGs) both resolve through the
            // same HFS-vs-HFS+ probe.
            "Apple_HFS" | "48465300-0000-11AA-AA11-00306543ECAC" => {
                let (fs_type, hfsplus_offset) = resolve_apple_hfs(&mut reader, partition_offset);
                return match fs_type {
                    "hfsplus" => {
                        let mut fs = hfsplus::HfsPlusFilesystem::open_sized(
                            reader,
                            hfsplus_offset,
                            hfsplus_partition_len(partition_offset, hfsplus_offset, partition_len),
                        )?;
                        fs.prepare_for_edit()?;
                        Ok(Box::new(fs))
                    }
                    "hfs" => Ok(Box::new(hfs::HfsFilesystem::open_for_edit(
                        reader,
                        partition_offset,
                        partition_len,
                    )?)),
                    _ => Err(FilesystemError::Unsupported(
                        "unrecognized Apple_HFS variant".into(),
                    )),
                };
            }
            // BeOS/PPC APM volumes.
            "Be_BFS" => {
                return Ok(Box::new(bfs::BfsFilesystem::open(
                    reader,
                    partition_offset,
                )?));
            }
            "Apple_HFSX" => {
                let mut fs = hfsplus::HfsPlusFilesystem::open_sized(
                    reader,
                    partition_offset,
                    partition_len,
                )?;
                fs.prepare_for_edit()?;
                return Ok(Box::new(fs));
            }
            "Apple_UNIX_SVR2" | "Apple_UNIX_SRVR2" => {
                let fs_type = detect_filesystem_type(&mut reader, partition_offset);
                return match fs_type {
                    "ext" => Ok(Box::new(ext::ExtFilesystem::open(
                        reader,
                        partition_offset,
                    )?)),
                    "xfs" => Ok(Box::new(open_xfs_editable(
                        reader,
                        partition_offset,
                        partition_len,
                    )?)),
                    "jfs" => Ok(Box::new(jfs::JfsFilesystem::open(
                        reader,
                        partition_offset,
                    )?)),
                    // A/UX and NetBSD/mac68k slices: the read arm already opened them.
                    "ufs" => Ok(Box::new(open_ufs_editable(reader, partition_offset)?)),
                    _ => Err(FilesystemError::Unsupported(format!(
                        "editing not yet supported for APM Unix filesystem type '{fs_type}'"
                    ))),
                };
            }
            // Rhapsody's NeXT label fronts the UFS; see the read path's arm.
            "Apple_Rhapsody_UFS" => {
                let fs_offset = resolve_next_label(&mut reader, partition_offset);
                return Ok(Box::new(open_ufs_editable(reader, fs_offset)?));
            }
            // The HP LIF boot volume; the row's size caps how far it may grow.
            "LIF" => {
                return Ok(Box::new(lif::LifFilesystem::open_editable(
                    reader,
                    partition_offset,
                    partition_len,
                )?));
            }
            "Apple_PRODOS" | "Apple_ProDOS" => {
                return Ok(Box::new(prodos::ProDosFilesystem::open(
                    reader,
                    partition_offset,
                )?));
            }
            s if is_amiga_dos_type(s) => {
                return Ok(Box::new(affs::AffsFilesystem::open_sized(
                    reader,
                    partition_offset,
                    partition_len,
                )?));
            }
            s if is_amiga_pfs3_type(s) => {
                return Ok(Box::new(match partition_len {
                    Some(len) => pfs3::Pfs3Filesystem::open_within(reader, partition_offset, len)?,
                    None => pfs3::Pfs3Filesystem::open(reader, partition_offset)?,
                }));
            }
            s if is_amiga_sfs_type(s) => {
                return Ok(Box::new(match partition_len {
                    Some(len) => sfs::SfsFilesystem::open_within(reader, partition_offset, len)?,
                    None => sfs::SfsFilesystem::open(reader, partition_offset)?,
                }));
            }
            "IDEDOS:03" => {
                let dpb = idedos_plus3_dpb(&mut reader, partition_offset)?;
                return Ok(Box::new(cpm::CpmFilesystem::open_with_dpb(
                    reader,
                    partition_offset,
                    dpb,
                )?));
            }
            s if s.starts_with("cpm:") => {
                let preset_name = &s[4..];
                let dpb = cpm_diskdefs::preset_by_name(preset_name).ok_or_else(|| {
                    FilesystemError::Unsupported(format!("unknown CP/M DPB preset '{preset_name}'"))
                })?;
                if let Some(why) = dpb.read_only_reason() {
                    return Err(FilesystemError::Unsupported(why.into()));
                }
                return Ok(Box::new(cpm::CpmFilesystem::open_with_dpb(
                    reader,
                    partition_offset,
                    *dpb,
                )?));
            }
            // A Lisa File System container, opened whole (the driver writes data and tags).
            "lisafs" => return Ok(Box::new(lisa::LisaFilesystem::open_editable(reader)?)),
            // Xenix, UniPlus, MacWorks or GEMDOS inside a raw ProFile; see `profile_volume`.
            "profile" => return profile_volume::open_editable(reader),
            // Apollo Domain/OS logical volume, from the PV label's LV list.
            crate::partition::APOLLO_LV_TYPE => {
                return Ok(Box::new(domain::DomainFilesystem::open_editable(
                    reader,
                    partition_offset,
                )?));
            }
            "human68k" => {
                return Ok(Box::new(human68k::Human68kFilesystem::open(
                    reader,
                    partition_offset,
                )?));
            }
            "qdos" | "qxlwin" | "QDOS" => {
                return Ok(Box::new(qdos::QdosFilesystem::open(
                    reader,
                    partition_offset,
                )?));
            }
            "adfs" | "ADFS" => {
                return Ok(Box::new(adfs::AdfsFilesystem::open(
                    reader,
                    partition_offset,
                )?));
            }
            "acorndfs" => {
                // A side of a double-sided `.dsd`: length comes from this
                // side's own catalogue, not the (two-side) stream length.
                let geom =
                    dfs::dfs_side_geometry(&mut reader, partition_offset).ok_or_else(|| {
                        FilesystemError::InvalidData(
                            "no Acorn DFS catalogue at this offset (expected a .dsd side)".into(),
                        )
                    })?;
                return Ok(Box::new(dfs::DfsFilesystem::open_within(
                    reader,
                    partition_offset,
                    geom.body_len(),
                )?));
            }
            // Unrecognized type string: fall through to content detection
            // below, exactly as the read path does. A GPT type GUID describes
            // what a partition is *for*, not what is in it - an EFI System
            // Partition is plain FAT32 - so refusing here made the ESP
            // read-only for no reason, while an identical FAT32 in an MBR
            // partition edited fine.
            _ => {
                auto_detect = true;
            }
        }
    }
    // Only forced when a type string was present and unrecognized; a partition
    // with no type string keeps whatever type byte it came with.
    let partition_type = if auto_detect { 0x00 } else { partition_type };
    match partition_type {
        // Auto-detect (superfloppy / type byte 0)
        0x00 => {
            let fs_type = detect_filesystem_type(&mut reader, partition_offset);
            match fs_type {
                "fat" => Ok(Box::new(fat::FatFilesystem::open_editable(
                    reader,
                    partition_offset,
                )?)),
                "exfat" => Ok(Box::new(exfat::ExfatFilesystem::open(
                    reader,
                    partition_offset,
                )?)),
                "ntfs" => Ok(Box::new(ntfs::NtfsFilesystem::open(
                    reader,
                    partition_offset,
                )?)),
                "hpfs" => Ok(Box::new(hpfs::HpfsFilesystem::open(
                    reader,
                    partition_offset,
                )?)),
                "fep" => Ok(Box::new(fs_fep::fep::FepFilesystem::open(
                    reader,
                    partition_offset,
                )?)),
                "sysv" => Ok(Box::new(fs_unix::sysv::SysvFilesystem::open(
                    reader,
                    partition_offset,
                )?)),
                "ods" => Ok(Box::new(ods::OdsFilesystem::open(
                    reader,
                    partition_offset,
                )?)),
                "advfs" => Ok(Box::new(fs_dec::advfs::AdvfsFilesystem::open(
                    reader,
                    partition_offset,
                )?)),
                "oric_jasmin" => Ok(Box::new(oric::OricFilesystem::open(
                    reader,
                    partition_offset,
                )?)),
                "ext" => Ok(Box::new(ext::ExtFilesystem::open(
                    reader,
                    partition_offset,
                )?)),
                // SquashFS is read-only on disk, so "editing" is a whole-image
                // rebuild: the editor reads the tree into memory, mutates it,
                // and rebuilds on sync. See `squashfs_edit`.
                //
                // A bare `.squashfs` at offset 0 is the file itself and may
                // grow, so it gets no capacity; reaching this arm at a non-zero
                // offset means the image is hosted in something, and then the
                // declared length is a hard boundary.
                "squashfs" => Ok(Box::new(squashfs_edit::SquashfsEditor::open_within(
                    reader,
                    partition_offset,
                    if partition_offset == 0 {
                        None
                    } else {
                        partition_len
                    },
                    edit_ctx
                        .rebuild_budget
                        .unwrap_or(squashfs_edit::SizeBudget::Fit),
                    edit_ctx.whole_file_path,
                )?)),
                "hfs" => Ok(Box::new(hfs::HfsFilesystem::open_for_edit(
                    reader,
                    partition_offset,
                    partition_len,
                )?)),
                "hfsplus" => {
                    let (_, hfsplus_offset) = resolve_apple_hfs(&mut reader, partition_offset);
                    let mut fs = hfsplus::HfsPlusFilesystem::open_sized(
                        reader,
                        hfsplus_offset,
                        hfsplus_partition_len(partition_offset, hfsplus_offset, partition_len),
                    )?;
                    fs.prepare_for_edit()?;
                    Ok(Box::new(fs))
                }
                "mfs" => Ok(Box::new(mfs::MfsFilesystem::open(
                    reader,
                    partition_offset,
                )?)),
                "prodos" => Ok(Box::new(prodos::ProDosFilesystem::open(
                    reader,
                    partition_offset,
                )?)),
                "applesdos33" => Ok(Box::new(apple_dos::AppleDosFilesystem::open(
                    reader,
                    partition_offset,
                )?)),
                "cbmdos" => Ok(Box::new(cbm::CbmFilesystem::open(
                    reader,
                    partition_offset,
                )?)),
                "ataridos" => Ok(Box::new(atari_dos::AtariDosFilesystem::open(
                    reader,
                    partition_offset,
                )?)),
                "rsdos" => Ok(Box::new(rsdos::RsdosFilesystem::open(
                    reader,
                    partition_offset,
                )?)),
                "dragondos" => Ok(Box::new(dragondos::DragonDosFilesystem::open(
                    reader,
                    partition_offset,
                )?)),
                "acorndfs" => Ok(Box::new(dfs::DfsFilesystem::open(
                    reader,
                    partition_offset,
                )?)),
                "os9" => Ok(Box::new(os9::Os9Filesystem::open(
                    reader,
                    partition_offset,
                )?)),
                "efs" => Ok(Box::new(efs::EfsFilesystem::open(
                    reader,
                    partition_offset,
                )?)),
                "efs_v1" => Ok(Box::new(efs_v1::EfsV1Filesystem::open(
                    reader,
                    partition_offset,
                )?)),
                "minix" => Ok(Box::new(minix::MinixFilesystem::open(
                    reader,
                    partition_offset,
                )?)),
                "ucsd" => Ok(Box::new(ucsd::UcsdFilesystem::open(
                    reader,
                    partition_offset,
                )?)),
                "trdos" => Ok(Box::new(trdos::TrdosFilesystem::open(
                    reader,
                    partition_offset,
                )?)),
                "ti99" => Ok(Box::new(ti99::Ti99Filesystem::open(
                    reader,
                    partition_offset,
                )?)),
                "human68k" => Ok(Box::new(human68k::Human68kFilesystem::open(
                    reader,
                    partition_offset,
                )?)),
                "qnx2" => Ok(Box::new(qnx2::Qnx2Filesystem::open_sized(
                    reader,
                    partition_offset,
                    partition_len,
                )?)),
                // A tape is rebuilt whole on sync and replaces its own file (see sun2tape_edit).
                "sun2tape" => Ok(Box::new(sun2tape_edit::TapeEditor::open(
                    reader,
                    partition_offset,
                    edit_ctx.whole_file_path,
                )?)),
                "affs" => Ok(Box::new(affs::AffsFilesystem::open_sized(
                    reader,
                    partition_offset,
                    partition_len,
                )?)),
                "xfs" => Ok(Box::new(open_xfs_editable(
                    reader,
                    partition_offset,
                    partition_len,
                )?)),
                "qdos" => Ok(Box::new(qdos::QdosFilesystem::open(
                    reader,
                    partition_offset,
                )?)),
                "adfs" => Ok(Box::new(adfs::AdfsFilesystem::open(
                    reader,
                    partition_offset,
                )?)),
                // UFS/FFS edit mirrors the read dispatch above (0x00 arm of
                // open_filesystem). The EditableFilesystem impl is fixture-
                // tested (create/rename/delete + fsck-clean); this arm is what
                // makes it reachable.
                "ufs" => Ok(Box::new(open_ufs_editable(reader, partition_offset)?)),
                // JFS is already editable through the 0x83 arm below; a bare
                // JFS image is the same filesystem, so it opens here too.
                // Its edit surface is metadata-only (`set_permissions` /
                // `set_owner` / `repair`) — create/delete still report
                // Unsupported, which is the caller's cue.
                "jfs" => Ok(Box::new(jfs::JfsFilesystem::open(
                    reader,
                    partition_offset,
                )?)),
                "vxfs" => Ok(Box::new(vxfs_edit::VxfsEditor::open(
                    reader,
                    partition_offset,
                )?)),
                "ofs" => Ok(Box::new(ofs::OfsFilesystem::open(
                    reader,
                    partition_offset,
                )?)),
                "bfs" => Ok(Box::new(bfs::BfsFilesystem::open(
                    reader,
                    partition_offset,
                )?)),
                _ => {
                    // Name it the way the read path does. Detection returns
                    // "unknown" for filesystems identified by their container
                    // rather than a superblock, so reporting that told the user
                    // the disk was unreadable moments after `ls` read it (R-034).
                    let named = match fs_name_for(partition_type, partition_type_string) {
                        "unknown" => partition_type_string.unwrap_or(fs_type),
                        n => n,
                    };
                    Err(FilesystemError::Unsupported(format!(
                        "editing not yet supported for filesystem type '{named}'"
                    )))
                }
            }
        }
        // FAT12
        0x01 => Ok(Box::new(fat::FatFilesystem::open_editable(
            reader,
            partition_offset,
        )?)),
        // FAT16
        0x04 | 0x06 | 0x0E | 0x14 | 0x16 | 0x1E => Ok(Box::new(fat::FatFilesystem::open_editable(
            reader,
            partition_offset,
        )?)),
        // FAT32
        0x0B | 0x0C | 0x1B | 0x1C => Ok(Box::new(fat::FatFilesystem::open_editable(
            reader,
            partition_offset,
        )?)),
        // NTFS/exFAT — distinguish by superblock magic
        0x07 => {
            let fs_type = detect_0x07_type(&mut reader, partition_offset);
            match fs_type {
                "exfat" => Ok(Box::new(exfat::ExfatFilesystem::open(
                    reader,
                    partition_offset,
                )?)),
                "ntfs" => Ok(Box::new(ntfs::NtfsFilesystem::open(
                    reader,
                    partition_offset,
                )?)),
                "hpfs" => Ok(Box::new(hpfs::HpfsFilesystem::open(
                    reader,
                    partition_offset,
                )?)),
                "fep" => Ok(Box::new(fs_fep::fep::FepFilesystem::open(
                    reader,
                    partition_offset,
                )?)),
                // As on the read path: the type byte has already been
                // contradicted by the contents, so let the contents decide.
                // Refusing here made FAT under 0x07 browsable but not editable.
                _ => open_editable_filesystem_with(reader, partition_offset, edit_ctx, 0x00, None),
            }
        }
        // Linux — detect ext2/3/4. Also FAT for MSX HDDs that mis-stamp the
        // type byte (Nextor / similar write 0x83 for FAT partitions).
        0x83 => {
            let fs_type = detect_filesystem_type(&mut reader, partition_offset);
            match fs_type {
                "ext" => Ok(Box::new(ext::ExtFilesystem::open(
                    reader,
                    partition_offset,
                )?)),
                "fat" => Ok(Box::new(fat::FatFilesystem::open_editable(
                    reader,
                    partition_offset,
                )?)),
                // Appliance images ship their SquashFS root in a plain 0x83
                // partition. Editing rebuilds the whole image, so the partition
                // length is a real boundary here, not a formality — see
                // `squashfs_edit::SquashfsEditor::open_within`.
                // A partition is never the whole file, so no atomic-rename path
                // is offered here even if the caller named one.
                "squashfs" => Ok(Box::new(squashfs_edit::SquashfsEditor::open_within(
                    reader,
                    partition_offset,
                    partition_len,
                    edit_ctx
                        .rebuild_budget
                        .unwrap_or(squashfs_edit::SizeBudget::Fit),
                    None,
                )?)),
                "xfs" => Ok(Box::new(open_xfs_editable(
                    reader,
                    partition_offset,
                    partition_len,
                )?)),
                "ufs" => Ok(Box::new(open_ufs_editable(reader, partition_offset)?)),
                "jfs" => Ok(Box::new(jfs::JfsFilesystem::open(
                    reader,
                    partition_offset,
                )?)),
                "vxfs" => Ok(Box::new(vxfs_edit::VxfsEditor::open(
                    reader,
                    partition_offset,
                )?)),
                _ => open_editable_filesystem_with(reader, partition_offset, edit_ctx, 0x00, None),
            }
        }
        // ProDOS
        0xA8 => Ok(Box::new(prodos::ProDosFilesystem::open(
            reader,
            partition_offset,
        )?)),
        // BeOS BFS
        0xEB => Ok(Box::new(bfs::BfsFilesystem::open(
            reader,
            partition_offset,
        )?)),
        // SGI EFS — synthetic type byte emitted by PartitionTable::Sgi.
        0xA1 => Ok(Box::new(efs::EfsFilesystem::open(
            reader,
            partition_offset,
        )?)),
        // SGI EFS v1 — synthetic type byte emitted by PartitionTable::SgiDkLabel.
        0xA2 => Ok(Box::new(efs_v1::EfsV1Filesystem::open(
            reader,
            partition_offset,
        )?)),
        // SGI XFS — synthetic type byte emitted by PartitionTable::Sgi.
        0xA0 => Ok(Box::new(open_xfs_editable(
            reader,
            partition_offset,
            partition_len,
        )?)),
        // Minix (MBR type 0x81) and old Minix (0x80).
        0x80 | 0x81 => Ok(Box::new(minix::MinixFilesystem::open(
            reader,
            partition_offset,
        )?)),
        // HFS+ (MBR type 0xAF)
        0xAF => {
            let (fs_type, hfsplus_offset) = resolve_apple_hfs(&mut reader, partition_offset);
            match fs_type {
                "hfsplus" => {
                    let mut fs = hfsplus::HfsPlusFilesystem::open_sized(
                        reader,
                        hfsplus_offset,
                        hfsplus_partition_len(partition_offset, hfsplus_offset, partition_len),
                    )?;
                    fs.prepare_for_edit()?;
                    Ok(Box::new(fs))
                }
                "hfs" => Ok(Box::new(hfs::HfsFilesystem::open_for_edit(
                    reader,
                    partition_offset,
                    partition_len,
                )?)),
                _ => Err(FilesystemError::Unsupported(
                    "unrecognized HFS variant at type 0xAF".into(),
                )),
            }
        }
        // Same reasoning as the read path: an unhandled type byte is a wrong
        // label, not an absent filesystem. Without this, a FAT partition
        // stamped 0x27 (Windows RE) or 0x11 (hidden FAT12) browsed fine and
        // then refused every write - the partition type quietly deciding that
        // a volume is read-only.
        _ => {
            if detect_filesystem_type(&mut reader, partition_offset) == "unknown" {
                return Err(FilesystemError::Unsupported(format!(
                    "editing not yet supported for filesystem type 0x{partition_type:02X}"
                )));
            }
            open_editable_filesystem_with(reader, partition_offset, edit_ctx, 0x00, None)
        }
    }
}

/// Open a filesystem by APM partition type string.
/// Open XFS for editing, refused when it declares more than its partition (XFS-008).
fn open_xfs_editable<R: Read + Write + Seek + Send>(
    reader: R,
    offset: u64,
    partition_len: Option<u64>,
) -> Result<xfs::XfsFilesystem<R>, FilesystemError> {
    match partition_len {
        Some(len) => xfs::XfsFilesystem::open_within(reader, offset, len),
        None => xfs::XfsFilesystem::open(reader, offset),
    }
}

/// Open UFS for editing; HP-UX HFS stays read-only until its write path is verified.
fn open_ufs_editable<R: Read + Write + Seek + Send>(
    reader: R,
    offset: u64,
) -> Result<ufs::UfsFilesystem<R>, FilesystemError> {
    ufs::UfsFilesystem::open(reader, offset)
}

fn open_filesystem_by_string<R: Read + Seek + Send + 'static>(
    mut reader: R,
    partition_offset: u64,
    partition_size: Option<u64>,
    type_str: &str,
    passphrase: Option<&str>,
) -> Result<Box<dyn Filesystem>, FilesystemError> {
    match type_str {
        // An LV split into several runs: stitch them into one volume and detect by content.
        s if s.starts_with(part_tables::lvm::LVM_RUNS)
            || s.starts_with(part_tables::lvm::MD_RUNS) =>
        {
            let runs = part_tables::lvm::decode_runs(s)
                .ok_or_else(|| FilesystemError::Parse(format!("bad LV run list '{s}'")))?;
            let lv = part_tables::lvm::ExtentReader::new(reader, runs);
            let len = lv.len();
            // Boxed so the recursive open stays one type instead of nesting readers.
            let lv: Box<dyn crate::rbformats::ReadSeek> = Box::new(lv);
            open_filesystem_full(lv, 0, Some(len), 0x00, None, passphrase)
        }
        // An LV row that can't be opened carries its reason after the prefix.
        s if s.starts_with(crate::partition::LVM_UNAVAILABLE) => Err(FilesystemError::Unsupported(
            s[crate::partition::LVM_UNAVAILABLE.len()..].to_string(),
        )),
        // The HP LIF boot volume ahead of a BSD label or an HP-UX LVM area.
        "LIF" => Ok(Box::new(lif::LifFilesystem::open(
            reader,
            partition_offset,
        )?)),
        // "Apple_HFS" is the APM type string; "48465300-..." is the GPT
        // "Apple HFS/HFS+" type GUID (an HFS or HFS+ volume in a GPT-wrapped
        // disk, as produced by `hdiutil create` / UDIF DMGs). Both resolve
        // through the same HFS-vs-HFS+ probe.
        "Apple_HFS" | "48465300-0000-11AA-AA11-00306543ECAC" => {
            let (fs_type, hfsplus_offset) = resolve_apple_hfs(&mut reader, partition_offset);
            match fs_type {
                "hfsplus" => Ok(Box::new(hfsplus::HfsPlusFilesystem::open_sized(
                    reader,
                    hfsplus_offset,
                    hfsplus_partition_len(partition_offset, hfsplus_offset, partition_size),
                )?)),
                _ => Ok(Box::new(hfs::HfsFilesystem::open_sized(
                    reader,
                    partition_offset,
                    partition_size,
                )?)),
            }
        }
        "Apple_HFSX" | "Apple_HFS+" => Ok(Box::new(hfsplus::HfsPlusFilesystem::open_sized(
            reader,
            partition_offset,
            partition_size,
        )?)),
        // BeOS/PPC writes an APM whose BFS partitions carry "Be_BFS".
        "Be_BFS" => Ok(Box::new(bfs::BfsFilesystem::open(
            reader,
            partition_offset,
        )?)),
        // "Apple_UNIX_SVR2" is the standard APM type for Unix partitions (System V R2).
        // Some tools also write "Apple_UNIX_SRVR2"; handle both.
        "Apple_UNIX_SVR2" | "Apple_UNIX_SRVR2" => {
            let fs_type = detect_filesystem_type(&mut reader, partition_offset);
            match fs_type {
                "ext" => Ok(Box::new(ext::ExtFilesystem::open(
                    reader,
                    partition_offset,
                )?)),
                "btrfs" => Ok(Box::new(btrfs::BtrfsFilesystem::open(
                    reader,
                    partition_offset,
                )?)),
                "xfs" => Ok(Box::new(xfs::XfsFilesystem::open(
                    reader,
                    partition_offset,
                )?)),
                // Same as the Linux Filesystem GUID: detection already named
                // it, so open it rather than reporting what we just identified
                // as "unrecognized". A UFS or JFS A/UX partition lands here.
                _ if fs_type != "unknown" => open_filesystem_full(
                    reader,
                    partition_offset,
                    partition_size,
                    0x00,
                    None,
                    passphrase,
                ),
                _ => Err(FilesystemError::Unsupported(format!(
                    "{type_str} partition: unrecognized filesystem (detected: {fs_type})"
                ))),
            }
        }
        // Mac OS X Server 1.x / Rhapsody: a NeXT disk label fronts the UFS, so
        // the filesystem starts past the label's front porch, not at LBA 0.
        "Apple_Rhapsody_UFS" => {
            let fs_offset = resolve_next_label(&mut reader, partition_offset);
            open_filesystem_with_passphrase(reader, fs_offset, 0x00, None, passphrase)
        }
        "Apple_PRODOS" | "Apple_ProDOS" => Ok(Box::new(prodos::ProDosFilesystem::open(
            reader,
            partition_offset,
        )?)),
        // AmigaDOS Fast/Original File System — DosType DOS\0..DOS\7. PFS and
        // SFS share the same string convention via RDB but route to other
        // modules (Phase 5/7); we only claim the DOS\ prefix here.
        s if is_amiga_dos_type(s) => Ok(Box::new(affs::AffsFilesystem::open_sized(
            reader,
            partition_offset,
            partition_size,
        )?)),
        // PFS3 family — `PFS\3`, `PDS\3`, `muFS`. Read-only browse +
        // backup (Phase 5); editing arrives in Phase 6.
        s if is_amiga_pfs3_type(s) => Ok(Box::new(pfs3::Pfs3Filesystem::open(
            reader,
            partition_offset,
        )?)),
        // SFS family — `SFS\0`, `SFS\2`. Read-only browse + backup
        // (Phase 7); editing arrives in Phase 8.
        s if is_amiga_sfs_type(s) => Ok(Box::new(sfs::SfsFilesystem::open(
            reader,
            partition_offset,
        )?)),
        "IDEDOS:03" => {
            let dpb = idedos_plus3_dpb(&mut reader, partition_offset)?;
            Ok(Box::new(cpm::CpmFilesystem::open_with_dpb(
                reader,
                partition_offset,
                dpb,
            )?))
        }
        // CP/M with explicit DPB preset. CP/M floppies have no on-disk
        // signature, so callers must declare which DPB applies via the
        // `cpm:<preset_name>` partition_type_string convention. The
        // preset list lives in src/fs/cpm_diskdefs.rs.
        s if s.starts_with("cpm:") => {
            let preset_name = &s[4..];
            let dpb = cpm_diskdefs::preset_by_name(preset_name).ok_or_else(|| {
                FilesystemError::Unsupported(format!(
                    "unknown CP/M DPB preset '{preset_name}' - \
                     valid names: {}",
                    cpm_diskdefs::ALL_PRESETS
                        .iter()
                        .map(|d| d.name)
                        .collect::<Vec<_>>()
                        .join(", ")
                ))
            })?;
            Ok(Box::new(cpm::CpmFilesystem::open_with_dpb(
                reader,
                partition_offset,
                *dpb,
            )?))
        }
        // X68000 Human68k — FAT-derived BPB. Same dispatch shape as
        // CP/M (caller declares the FS via partition_type_string)
        // because the BPB alone can't reliably distinguish Human68k
        // from a regular FAT12/16 volume without an X68000-specific
        // OEM ID heuristic.
        "human68k" => Ok(Box::new(human68k::Human68kFilesystem::open(
            reader,
            partition_offset,
        )?)),
        // Acorn ADFS / FileCore (Archimedes core). Auto-detected via
        // the Disc Record probe in detect_filesystem_type, but the
        // dispatch arm is also reachable via an explicit string.
        "adfs" => Ok(Box::new(adfs::AdfsFilesystem::open(
            reader,
            partition_offset,
        )?)),
        // Acorn DFS side of a double-sided `.dsd` (PartitionTable::Dsd).
        // The two sides live in one `side0 ‖ side1` buffer, so side 0's
        // distance-to-end spans both sides; derive this side's length from
        // its own catalogue and open it bounded to that.
        "acorndfs" => {
            let geom = dfs::dfs_side_geometry(&mut reader, partition_offset).ok_or_else(|| {
                FilesystemError::InvalidData(
                    "no Acorn DFS catalogue at this offset (expected a .dsd side)".into(),
                )
            })?;
            Ok(Box::new(dfs::DfsFilesystem::open_within(
                reader,
                partition_offset,
                geom.body_len(),
            )?))
        }
        // Sinclair QL QXL.WIN container. Auto-detect / superfloppy hint
        // returns "QDOS" uppercase; explicit CLI flag uses lowercase.
        "qdos" | "qxlwin" | "QDOS" => Ok(Box::new(qdos::QdosFilesystem::open(
            reader,
            partition_offset,
        )?)),
        // Soviet BK0011M ANDOS scaffold (detect-only). "andos" =
        // explicit CLI/code call; "ANDOS" = auto-detect superfloppy hint.
        "andos" | "ANDOS" => Ok(Box::new(andos::AndosFilesystem::open(
            reader,
            partition_offset,
        )?)),
        // GPT Linux Filesystem GUID — host any of ext, btrfs, or xfs.
        "0FC63DAF-8483-4772-8E79-3D69D8477DE4" => {
            let fs_type = detect_filesystem_type(&mut reader, partition_offset);
            match fs_type {
                "ext" => Ok(Box::new(ext::ExtFilesystem::open(
                    reader,
                    partition_offset,
                )?)),
                "btrfs" => Ok(Box::new(btrfs::BtrfsFilesystem::open(
                    reader,
                    partition_offset,
                )?)),
                "xfs" => Ok(Box::new(xfs::XfsFilesystem::open(
                    reader,
                    partition_offset,
                )?)),
                // This arm knew the answer and threw it away: it reported
                // "unrecognized filesystem (detected: fat)" for a FAT volume in
                // a Linux Filesystem partition. Anything detection can name,
                // the auto-detect path can open.
                _ if fs_type != "unknown" => open_filesystem_full(
                    reader,
                    partition_offset,
                    partition_size,
                    0x00,
                    None,
                    passphrase,
                ),
                _ => Err(FilesystemError::Unsupported(format!(
                    "Linux Filesystem GPT partition: unrecognized filesystem (detected: {fs_type})"
                ))),
            }
        }
        // NDOS Amiga disk: a valid boot block (so the ROM runs its code) with
        // no AmigaDOS root block — a custom bootblock disk (demo / diagnostic)
        // that writes raw sectors instead of using a filesystem. There's
        // nothing to mount, so fall back to the synthetic carve view, which
        // surfaces the whole disk plus any recoverable text/JSON payloads.
        "Amiga-NDOS" => Ok(Box::new(carve::CarveFilesystem::open(
            reader,
            partition_offset,
        )?)),
        // Apple APFS GPT partition GUID. The partition holds an APFS
        // *container* (which may host several volumes); the driver opens the
        // container and browses its first non-empty volume. Read-only.
        "7C3457EF-0000-11AA-AA11-00306543ECAC" => Ok(Box::new(
            apfs::ApfsFilesystem::open_with_passphrase(reader, partition_offset, passphrase)?,
        )),
        // Lisa File System: the DiskCopy 4.2 / DART / raw ProFile container opens whole (the
        // driver reads the tags itself), so `partition_offset` is ignored. Read-only.
        "lisafs" => Ok(Box::new(lisa::LisaFilesystem::open(reader)?)),
        // A raw ProFile image holding Xenix, UniPlus or MacWorks: opened whole, volume found inside.
        "profile" => profile_volume::open(reader),
        // Apollo Domain/OS logical volume, from the PV label's LV list.
        crate::partition::APOLLO_LV_TYPE => Ok(Box::new(domain::DomainFilesystem::open(
            reader,
            partition_offset,
        )?)),
        // An unrecognized partition *type* is not a reason to refuse. On GPT the
        // type GUID says what a partition is **for**, not what is inside it: the
        // EFI System Partition is plain FAT32, "Microsoft Basic Data" is
        // NTFS / exFAT / FAT, "Windows Recovery" is NTFS. Only three GUIDs ever
        // had arms here, so browsing the ESP on any ordinary PC failed with
        // "APM partition type 'C12A7328-...' not supported" - naming the wrong
        // partition scheme, about a filesystem we have supported all along.
        //
        // So fall through to the superblock, which is the real authority on
        // what a partition holds. Auto-detect ends at the carve view rather
        // than an error, so an genuinely unknown payload still opens as
        // something inspectable instead of a dead end.
        _ => open_filesystem_full(
            reader,
            partition_offset,
            partition_size,
            0x00,
            None,
            passphrase,
        ),
    }
}

#[allow(clippy::type_complexity)] // the same shape as compact_partition_reader_by_string
/// HFS+ inside an HFS wrapper: the wrapper's head and tail (its MDB, B-trees and alternate MDB)
/// verbatim around the compacted inner volume, so the backup keeps the wrapper (MAC-016).
fn wrapped_hfsplus_compact_reader<R: Read + Seek + Send + 'static>(
    mut reader: R,
    partition_offset: u64,
    inner_offset: u64,
    partition_size: Option<u64>,
) -> Result<Option<(Box<dyn Read + Send>, CompactResult)>, String> {
    let Some(partition_size) = partition_size else {
        return Ok(None);
    };
    // Both ends are held in RAM; their sizes come from the MDB, so they are capped (FSG-006, FSG-007).
    const WRAPPER_END_MAX: u64 = 256 << 20;
    let head_len = inner_offset.saturating_sub(partition_offset);
    if head_len > WRAPPER_END_MAX {
        return Err(format!(
            "the HFS wrapper claims a {head_len}-byte head ahead of its HFS+ volume"
        ));
    }
    let mut head = vec![0u8; head_len as usize];
    reader
        .seek(SeekFrom::Start(partition_offset))
        .and_then(|_| reader.read_exact(&mut head))
        .map_err(|e| format!("reading the HFS wrapper ahead of its HFS+ volume: {e}"))?;
    let info = hfsplus_wrapper_clone::detect_wrapped_hfsplus(
        &mut reader,
        partition_offset,
        partition_size,
    )
    .ok_or_else(|| "the HFS wrapper's embedded extent does not fit its partition".to_string())?;
    let inner_end = info.inner_offset + info.inner_size;
    let partition_end = partition_offset + partition_size;
    if inner_end > partition_end {
        return Err(format!(
            "wrapped HFS+ volume ends at {inner_end}, past its partition's end {partition_end}"
        ));
    }
    if partition_end - inner_end > WRAPPER_END_MAX {
        return Err(
            "the HFS wrapper is far larger than its HFS+ volume; back it up sector by sector"
                .to_string(),
        );
    }
    let mut tail = vec![0u8; (partition_end - inner_end) as usize];
    reader
        .seek(SeekFrom::Start(inner_end))
        .and_then(|_| reader.read_exact(&mut tail))
        .map_err(|e| format!("reading the HFS wrapper after its HFS+ volume: {e}"))?;
    let extent = info.inner_size;
    let (compact, info) = CompactHfsPlusReader::new(reader, inner_offset)
        .map_err(|e| format!("CompactHfsPlusReader::new failed at offset {inner_offset}: {e}"))?;
    if info.original_size > extent {
        return Err(format!(
            "wrapped HFS+ volume ({} bytes) is larger than its embedded extent ({extent})",
            info.original_size
        ));
    }
    // A volume shorter than its extent is padded, so the tail lands where the wrapper puts it.
    let pad = extent - info.original_size;
    let shell = (head.len() + tail.len()) as u64 + pad;
    Ok(Some((
        Box::new(
            std::io::Cursor::new(head)
                .chain(compact)
                .chain(std::io::repeat(0).take(pad))
                .chain(std::io::Cursor::new(tail)),
        ),
        CompactResult {
            original_size: info.original_size + shell,
            compacted_size: info.compacted_size + shell,
            data_size: info.data_size + shell,
            clusters_used: info.clusters_used,
        },
    )))
}

/// Try to create a compacted reader by APM partition type string.
/// Returns `Ok(None)` when the type is unsupported, `Ok(Some(...))` on success,
/// and `Err(msg)` when the type is recognised but the reader constructor fails.
#[allow(clippy::type_complexity)] // returns Result<Option<(reader, info)>, msg> — the nested optionality is load-bearing
fn compact_partition_reader_by_string<R: Read + Seek + Send + 'static>(
    mut reader: R,
    partition_offset: u64,
    type_str: &str,
    keep_swap: bool,
    partition_size: Option<u64>,
) -> Result<Option<(Box<dyn Read + Send>, CompactResult)>, String> {
    match type_str {
        "Apple_HFS" | "48465300-0000-11AA-AA11-00306543ECAC" => {
            let (fs_type, hfsplus_offset) = resolve_apple_hfs(&mut reader, partition_offset);
            match fs_type {
                "hfsplus" if hfsplus_offset != partition_offset => wrapped_hfsplus_compact_reader(
                    reader,
                    partition_offset,
                    hfsplus_offset,
                    partition_size,
                ),
                "hfsplus" => {
                    let (compact, info) = CompactHfsPlusReader::new(reader, hfsplus_offset)
                        .map_err(|e| {
                            format!(
                                "CompactHfsPlusReader::new failed at offset {hfsplus_offset}: {e}"
                            )
                        })?;
                    Ok(Some((Box::new(compact), info)))
                }
                _ => {
                    let (compact, info) =
                        CompactHfsReader::new(reader, partition_offset).map_err(|e| {
                            format!(
                                "CompactHfsReader::new failed at offset {partition_offset}: {e}"
                            )
                        })?;
                    Ok(Some((Box::new(compact), info)))
                }
            }
        }
        "Apple_HFSX" | "Apple_HFS+" => {
            let (compact, info) =
                CompactHfsPlusReader::new(reader, partition_offset).map_err(|e| {
                    format!("CompactHfsPlusReader::new failed at offset {partition_offset}: {e}")
                })?;
            Ok(Some((Box::new(compact), info)))
        }
        // A/UX and Linux-on-Mac put any Unix filesystem here (ext, btrfs, XFS, UFS, JFS): the content decides (FSG-013).
        "Apple_UNIX_SVR2" | "Apple_UNIX_SRVR2" => Ok(compact_reader_for_detected(
            reader,
            partition_offset,
            keep_swap,
        )),
        // Rhapsody's NeXT label rides in front of the UFS; see the read path's arm.
        "Apple_Rhapsody_UFS" => Ok(next_label_compact_reader(reader, partition_offset)),
        "Apple_PRODOS" | "Apple_ProDOS" => {
            let (compact, info) =
                CompactProDosReader::new(reader, partition_offset).map_err(|e| {
                    format!("CompactProDosReader::new failed at offset {partition_offset}: {e}")
                })?;
            Ok(Some((Box::new(compact), info)))
        }
        s if is_amiga_dos_type(s) => {
            let (compact, info) =
                affs::CompactAffsReader::new_sized(reader, partition_offset, partition_size)
                    .map_err(|e| {
                        format!("CompactAffsReader::new failed at offset {partition_offset}: {e}")
                    })?;
            Ok(Some((Box::new(compact), info)))
        }
        s if is_amiga_pfs3_type(s) => {
            let (compact, info) =
                pfs3::CompactPfs3Reader::new(reader, partition_offset).map_err(|e| {
                    format!("CompactPfs3Reader::new failed at offset {partition_offset}: {e}")
                })?;
            Ok(Some((Box::new(compact), info)))
        }
        s if is_amiga_sfs_type(s) => {
            let (compact, info) =
                sfs::CompactSfsReader::new(reader, partition_offset).map_err(|e| {
                    format!("CompactSfsReader::new failed at offset {partition_offset}: {e}")
                })?;
            Ok(Some((Box::new(compact), info)))
        }
        // A GPT GUID says what a partition is for, not what is in it (the ESP
        // is FAT, Basic Data is NTFS/exFAT/FAT): ask the superblock, as reads do.
        _ => Ok(compact_reader_for_detected(
            reader,
            partition_offset,
            keep_swap,
        )),
    }
}

/// True for AmigaDOS Fast/Original File System DosType tags (`DOS\0`..`DOS\7`).
/// PFS / SFS share the DosType-string convention but route to different
/// modules and are intentionally excluded here.
pub fn is_amiga_dos_type(s: &str) -> bool {
    let bytes = s.as_bytes();
    bytes.len() == 5 && &bytes[0..4] == b"DOS\\" && matches!(bytes[4], b'0'..=b'7')
}

/// True for Professional File System 3 (PFS3) DosType tags. The on-disk
/// format is identical for all three: `PFS\3` (classic), `PDS\3` (modern
/// pfs3-aio), and `muFS` (multi-user PFS3, RDB type `muAF` / `muPF`).
pub fn is_amiga_pfs3_type(s: &str) -> bool {
    matches!(s, "PFS\\3" | "PDS\\3" | "muFS")
}

/// True for Smart File System (SFS) DosType tags: `SFS\0` (original) and
/// `SFS\2` (newer journal format). Both share the same on-disk
/// structures for read.
pub fn is_amiga_sfs_type(s: &str) -> bool {
    matches!(s, "SFS\\0" | "SFS\\2")
}

// --- partition-capability gates --------------------------------------------
// Pure `(type byte / type string / hint name) -> bool` predicates that every
// presentation layer (the Inspect tab, Commander Mode panes, the CLI, a future
// TUI) uses to decide which actions a partition row supports. They live here in
// the engine — not in any one view — so all UIs share one source of truth.
// `partition_is_browsable` is the combined gate the partition grids actually
// call; the others gate the more specific Check / Expand actions.

/// The MBR type byte whose gates match a superfloppy's detected filesystem, so
/// a bare volume is graded like the same filesystem inside a partition table.
pub fn gate_type_byte_for_hint(fs_hint: &str) -> u8 {
    match fs_hint {
        "HFS" | "HFS+" | "HFSX" => 0xAF,
        "ext" | "btrfs" | "XFS" | "ReiserFS" | "UFS" | "JFS" | "squashfs" | "cramfs" | "ZFS"
        | "omfs" | "ocfs2" | "f2fs" | "nilfs2" | "gfs2" | "ubifs" | "xiafs" | "extfs" | "erofs"
        | "jffs2" | "romfs" => 0x83,
        "ProDOS" => 0xA8,
        "FAT" => 0x0C,
        "NTFS" | "exFAT" | "HPFS" => 0x07,
        "minix" => 0x81,
        "BFS" => 0xEB,
        "BeOS OFS" => 0xEC,
        "EFS" => 0xA1,
        "SGI EFS v1" => 0xA2,
        _ => 0,
    }
}

/// True for an MBR partition type byte whose filesystem the browser can open.
pub fn is_browsable_type(ptype: u8) -> bool {
    matches!(
        ptype,
        0x01 | 0x04
            | 0x06
            | 0x07
            | 0x0B
            | 0x0C
            | 0x0E
            | 0x11
            | 0x14
            | 0x16
            | 0x1B
            | 0x1C
            | 0x1E
            | 0x83
            | 0xA0
            | 0xA1
            | 0xA2
            // BSD / Solaris UFS slices; 0xA8 (Apple UFS) used to be the only one.
            | 0xA5
            | 0xA6
            | 0xA8
            | 0xA9
            | 0xAF
            | 0xBF
            // BeOS BFS.
            | 0xEB
            // Minix; `open_filesystem` has handled both bytes since the driver landed.
            | 0x80
            | 0x81
            // Windows RE (NTFS) and an EFI System Partition (FAT) on an MBR disk.
            | 0x27
            | 0xEF
            // QNX 4 and QNX 6 Power-Safe: `open_filesystem` finds them by superblock.
            | 0x4D..=0x4F
            | 0xB1..=0xB4
    )
}

/// True for an APM/GPT partition type *string* whose filesystem the browser can
/// open (AmigaDOS/PFS3/SFS DosType tags, the Apple_* APM types, the GPT Linux
/// GUID, and the synthetic `Amiga-NDOS` carve view). Notably excludes APM
/// driver/partition-map entries like `Apple_Driver_IOKit`, which carry no
/// filesystem.
pub fn is_browsable_type_string(type_str: Option<&str>) -> bool {
    let Some(s) = type_str else {
        return false;
    };
    if is_amiga_dos_type(s) || is_amiga_pfs3_type(s) || is_amiga_sfs_type(s) {
        return true;
    }
    matches!(
        s,
        "Apple_HFS"
            | "Apple_HFSX"
            | "Apple_HFS+"
            // BeOS/PPC writes an APM whose BFS partitions carry "Be_BFS".
            | "Be_BFS"
            | "Apple_UNIX_SVR2"
            | "Apple_UNIX_SRVR2"
            // Mac OS X Server 1.x / Rhapsody UFS, behind a NeXT disk label.
            | "Apple_Rhapsody_UFS"
            | "Apple_PRODOS"
            | "Apple_ProDOS"
            // Mac OS X boot helpers (HFS+), yaboot's bootstrap (HFS), and UFS / MFS volumes.
            | "Apple_Boot"
            | "Apple_Bootstrap"
            | "Apple_UFS"
            | "Apple_MFS"
            // GPT Basic Data (FAT / exFAT / NTFS), EFI System (FAT) and Windows Recovery (NTFS).
            | "EBD0A0A2-B9E5-4433-87C0-68B6B72699C7"
            | "C12A7328-F81F-11D2-BA4B-00A0C93EC93B"
            | "DE94BBA4-06D1-4D40-A16A-BFD50179D6AC"
            // GPT Linux Home, Apple UFS, FreeBSD Data (UFS) and Apple Boot ("Recovery HD", HFS+).
            | "933AC7E1-2EB4-4F13-B844-0E14E2AEF915"
            | "55465300-0000-11AA-AA11-00306543ECAC"
            | "516E7CB4-6ECF-11D6-8FF8-00022D09712B"
            | "426F6F74-0000-11AA-AA11-00306543ECAC"
            // GPT "Linux Filesystem" GUID — ext, btrfs, or xfs at runtime.
            | "0FC63DAF-8483-4772-8E79-3D69D8477DE4"
            // GPT "Apple HFS/HFS+" GUID — HFS or HFS+ volume in a GPT-wrapped
            // disk (UDIF DMG / hdiutil create).
            | "48465300-0000-11AA-AA11-00306543ECAC"
            // GPT "Apple APFS" container GUID — read-only browse of the
            // container's first unencrypted volume.
            | "7C3457EF-0000-11AA-AA11-00306543ECAC"
            // Custom bootblock Amiga disk with no filesystem — browsable via
            // the synthetic carve view (whole-disk + recoverable text/JSON).
            | "Amiga-NDOS"
            // Apple Lisa File System (tag-bearing DiskCopy 4.2 / DART container).
            | "lisafs"
            // Apollo Domain/OS logical volume.
            | crate::partition::APOLLO_LV_TYPE
            // Raw Lisa ProFile image with Xenix, UniPlus or MacWorks inside.
            | "profile"
    )
}

/// True for a partition-less (superfloppy, type byte 0) image whose detected
/// filesystem hint name is browsable.
///
/// This MUST cover every `fs_hint` that `partition::detect_superfloppy` can
/// emit: a superfloppy opens with type byte 0, which makes `open_filesystem`
/// auto-detect the filesystem from the superblock — so *any* hint
/// `detect_superfloppy` produces is one the browser can open. Keep this in sync
/// with that function; an omission silently makes the GUI refuse a filesystem
/// the engine handles (e.g. EFS / MFS / QDOS / human68k / ADFS CD-ROms and
/// floppies). `"Unknown"` covers the partition-table-present-but-unrecognized
/// case.
pub fn is_browsable_superfloppy(ptype: u8, type_name: &str) -> bool {
    if ptype != 0 {
        return false;
    }
    matches!(
        type_name,
        "FAT"
            | "HFS"
            | "HFS+"
            | "NTFS"
            | "exFAT"
            // Raw APFS container image (dd of an Apple_APFS partition, or a
            // partition-less container); auto-detected at byte 0 by the NXSB
            // magic and opened read-only.
            | "APFS"
            | "ProDOS"
            // Apple DOS 3.3 (the `detect_superfloppy` hint for a 140 KB Apple II
            // floppy / WOZ); open_filesystem auto-detects it as `applesdos33`.
            | "DOS 3.3"
            | "XFS"
            | "ext"
            | "btrfs"
            // Bare JFS / UFS / ReiserFS dumps. `detect_filesystem_type` has
            // always known these; only `detect_superfloppy` was missing the
            // probes, so a raw partition dump could not be opened at all.
            | "JFS"
            | "UFS"
            | "ReiserFS"
            // Appliance / live-CD SquashFS root, shipped with no partition
            // table.
            | "squashfs"
            | "cramfs"
            | "SIMH tape"
            | "ISIS-II"
            | "VZ-DOS"
            | "Sharp MZ"
            | "BK MicroDOS"
            | "Thomson DOS"
            | "Opus Discovery"
            | "TR-DOS SCL"
            | "ZX Microdrive"
            | "Adam EOS"
            | "ZFS"
            | "omfs"
            | "ocfs2"
            | "TRSDOS"
            | "SAMDOS"
            | "Sedoric"
            | "N88-BASIC"
            | "SpartaDOS"
            | "MyDOS"
            | "uwbfs"
            | "dump"
            | "f2fs"
            | "nilfs2"
            | "gfs2"
            | "ubifs"
            | "xiafs"
            | "extfs"
            | "rt11"
            | "fatx"
            | "erofs"
            | "jffs2"
            | "romfs"
            | "EFS"
            // A bare EFS v1 volume names itself in full; "EFS" above is IRIX 5.3+.
            | "SGI EFS v1"
            | "MFS"
            // Bare BeOS and HPFS volumes; all three drivers read, edit and fsck.
            | "BFS"
            | "BeOS OFS"
            | "HPFS"
            // OpenVMS Files-11 ODS-2 / ODS-5, a whole disk with no partition table.
            | "ODS"
            // A bare System V / Xenix volume.
            | "SysV"
            // Minix (raw floppy / hard-disk superfloppy); auto-detected at
            // byte 1024 by both detect_superfloppy and detect_filesystem_type.
            | "minix"
            // UCSD p-System (Apple II/III Pascal floppies); block-2 volume label.
            | "ucsd"
            // QNX 2 (Unisys ICON floppies); root entry at byte 68 of block 1.
            | "QNX2"
            | "QNX4"
            | "QNX6"
            | "ADFS"
            | "ANDOS"
            | "QDOS"
            | "human68k"
            | "Amiga-NDOS"
            | "Alto BFS"
            | "Pilot/Cedar"
            | "lisafs"
            | "profile"
            // 8-bit / retro floppy filesystems the engine auto-detects at
            // byte 0. These were previously omitted, so the inspect grid and
            // Commander silently refused to browse them.
            | "Acorn DFS"
            | "Atari DOS"
            | "CBM DOS"
            | "DragonDOS"
            | "OS-9"
            | "RS-DOS"
            // TR-DOS (ZX Spectrum Beta Disk, flat .trd); auto-detected at the
            // disk-info sector (offset 0x800) as `trdos`.
            | "TR-DOS"
            // TI-99/4A (flat V9T9 .dsk); auto-detected via the VIB "DSK" marker.
            | "TI-99"
            // Oric Jasmin (flat 256-byte-sector .dsk); free-map markers at
            // block 340.
            | "Oric Jasmin"
            | "Unknown"
    )
}

/// Fallback: detect FAT from the human-readable type name (older backups that
/// didn't store a `partition_type_byte`).
fn is_fat_name(name: &str) -> bool {
    name.to_ascii_lowercase().contains("fat")
}

/// Roles that never hold a filesystem: swap, boot, alternate-sector and
/// replacement areas, and unassigned slots. Shared by all four disk labels.
fn is_reserved_slice_role(role: &str) -> bool {
    matches!(
        role.trim().to_ascii_lowercase().as_str(),
        "swap"
            | "boot"
            | "altsctr"
            | "unassigned"
            | "reserved"
            | "backup"
            | "volhdr"
            | "trkrepl"
            | "secrepl"
            | "volume"
            | "xfslog"
            | "raw"
    )
}

/// True for a slice of a Unix disk label (NeXT, Sun VTOC, Solaris x86 VTOC,
/// SGI volume header) whose entries carry no type byte and no type string.
pub fn is_browsable_scheme_slice(type_name: &str) -> bool {
    // The role sits in the parentheses for NeXT and Solaris.
    let paren_role = type_name.rfind('(').and_then(|i| {
        type_name[i + 1..]
            .find(')')
            .map(|j| &type_name[i + 1..i + 1 + j])
    });

    if let Some(rest) = type_name.strip_prefix("Sun ") {
        // "Sun <tag> (UFS?)" — the tag is before the parenthesis here.
        let tag = rest.split(" (").next().unwrap_or("");
        return !is_reserved_slice_role(tag);
    }
    if type_name.starts_with("Solaris s") || type_name.starts_with("NeXT ") {
        return match paren_role {
            Some(r) => !is_reserved_slice_role(r),
            None => false,
        };
    }
    // A BSD disklabel row, "BSD a (4.2BSD)": its fstype is the role, and swap or RAID holds no files.
    if type_name.starts_with("BSD ") {
        return match paren_role {
            Some(r) => !matches!(r, "swap" | "unused" | "unknown" | "RAID" | "boot"),
            None => false,
        };
    }
    if let Some(rest) = type_name.strip_prefix("SGI ") {
        // "SGI BSD" (volume header) and "SGI swap" (disk label) both lead
        // with the deciding word.
        let head = rest.split(" (").next().unwrap_or("");
        return !is_reserved_slice_role(head);
    }
    false
}

/// The combined "can this partition be opened in the browser?" gate — the OR of
/// the type-byte, type-string, FAT-name fallback, superfloppy-hint and
/// disk-label-slice checks.
/// This is the single predicate the Inspect grid and the Commander pane both
/// call to decide whether to offer Browse (and, for Commander, whether to
/// auto-open a partition at all).
pub fn partition_is_browsable(ptype: u8, type_string: Option<&str>, type_name: &str) -> bool {
    // An ICON / LEXICON disk types its QNX 2 partitions 07, 08 and 09; the table names them.
    let unavailable = type_string.is_some_and(|s| s.starts_with(crate::partition::LVM_UNAVAILABLE));
    type_name == "QNX 2"
        || ((type_name.starts_with(crate::partition::LVM2_ROW)
            || type_name.starts_with(crate::partition::MD_ROW))
            && !unavailable)
        || is_browsable_type(ptype)
        || is_fat_name(type_name)
        || is_browsable_type_string(type_string)
        || is_browsable_superfloppy(ptype, type_name)
        || is_browsable_scheme_slice(type_name)
}

/// True when a partition row is a classic-HFS **superfloppy** — a flat,
/// partition-less HFS volume at LBA 0 (a BasiliskII `.hfv`), carrying
/// `partition_type_byte == 0` with `type_name == "HFS"` because no partition
/// table assigned a type byte. The classic-HFS fsck / edit / expand paths are
/// offset-driven and work at offset 0, but the `0xAF` / APM `Apple_HFS` gates
/// skip these rows — this lets callers OR them back in.
pub fn is_superfloppy_hfs(ptype: u8, type_name: &str) -> bool {
    ptype == 0 && type_name == "HFS"
}

/// Heuristic: is this partition classic HFS (not HFS+/HFSX)? Gates the
/// "Expand HFS Volume…" action, which only handles classic HFS. APM rows that
/// `probe_apple_hfs_type` flagged HFS+/HFSX carry a `type_name` tag like
/// `Apple_HFS (HFS+)`; those are excluded.
pub fn is_classic_hfs(ptype: u8, type_string: Option<&str>, type_name: &str) -> bool {
    let apm_hfs = type_string
        .map(|s| s.eq_ignore_ascii_case("Apple_HFS"))
        .unwrap_or(false);
    let mbr_hfs = ptype == 0xAF;
    // A partition-less HFS superfloppy (a BasiliskII .hfv) is classic HFS too.
    let superfloppy = is_superfloppy_hfs(ptype, type_name);
    if !(apm_hfs || mbr_hfs || superfloppy) {
        return false;
    }
    !(type_name.contains("HFS+") || type_name.contains("HFSX"))
}

/// True for a partition type that supports filesystem checking (fsck): classic
/// HFS (`0xAF` or APM `Apple_HFS`), the FAT12/16/32 type bytes, and the
/// AmigaDOS OFS/FFS variants.
///
/// This only covers the cases identifiable from the partition-type byte / APM
/// string alone. The Unix filesystems whose family is only known after a
/// content probe (SGI EFS, UFS/FFS, XFS, JFS, and HFS+) are matched by
/// [`is_checkable_fs_name`] against the resolved `type_name` instead.
///
/// Note `0x07` (exFAT / NTFS / HPFS) is deliberately excluded — neither exFAT
/// nor NTFS has an fsck driver yet, and their shared type byte can't tell them
/// apart anyway.
pub fn is_checkable_type(ptype: u8, type_str: Option<&str>) -> bool {
    if ptype == 0xAF || matches!(type_str, Some("Apple_HFS")) {
        return true;
    }
    // Minix (0x80/0x81), the BSD / Solaris UFS bytes, BeOS BFS, and the APM
    // Unix slices all have fsck drivers the byte-only gate never reached.
    if matches!(ptype, 0x80 | 0x81 | 0xA5 | 0xA6 | 0xA9 | 0xBF | 0xEB)
        || matches!(
            type_str,
            Some("Apple_UNIX_SVR2")
                | Some("Apple_UNIX_SRVR2")
                | Some("Be_BFS")
                | Some("Apple_Rhapsody_UFS")
        )
    {
        return true;
    }
    // ProDOS (`prodos::fsck`): MBR type byte 0xA8, or the APM DosType strings.
    if ptype == 0xA8 || matches!(type_str, Some("Apple_PRODOS") | Some("Apple_ProDOS")) {
        return true;
    }
    // FAT12/16/32 partition types (same set as `fs_name_for`'s FAT arm).
    if matches!(
        ptype,
        0x01 | 0x04 | 0x06 | 0x0B | 0x0C | 0x0E | 0x11 | 0x14 | 0x16 | 0x1B | 0x1C | 0x1E | 0xEF
    ) {
        return true;
    }
    // Amiga RDB filesystems identified by their 4-byte DosType string: AFFS
    // (`affs_fsck`), PFS3 (`pfs3_fsck`), and SFS (`sfs_fsck`) implement `fsck()`.
    type_str
        .map(|s| is_amiga_dos_type(s) || is_amiga_pfs3_type(s) || is_amiga_sfs_type(s))
        .unwrap_or(false)
}

/// True when a *resolved* filesystem-family name (the `type_name` the inspect
/// grid shows after content-probing — e.g. `"SGI EFS"`, `"XFS"`, `"UFS"`,
/// `"JFS2"`, `"HFS+"`) names a filesystem whose driver implements `fsck()`.
///
/// These all reach the "Check" button through the browsable path but are not
/// identifiable by partition-type byte alone (0x83 "Linux" and the SGI dvh
/// bytes are shared across ext / btrfs / xfs / ufs / jfs), so the button gate
/// consults this in addition to [`is_checkable_type`]. Every driver named here
/// returns `Some` from `Filesystem::fsck()`: EFS (`efs_fsck`), UFS (`ufs_fsck`),
/// XFS (R1–R8), JFS (check-only), HFS/HFS+, FAT12/16/32, and exFAT.
///
/// The FAT family and exFAT reach the button through the *name* path: FAT has
/// several partition-type bytes but exFAT shares `0x07` with NTFS/HPFS, so the
/// byte alone can't distinguish them — the resolved `type_name` (`"FAT16"`,
/// `"exFAT"`, …) does. Both `"FAT"` and `"EXFAT"` contain "FAT", so a single
/// token covers them. NTFS also shares `0x07` and needs its own token here
/// (its resolved name is `"NTFS"` / `"NTFS 3.1"`).
pub fn is_checkable_fs_name(type_name: &str) -> bool {
    let n = type_name.to_ascii_uppercase();
    // "SOLARIS S0 (ROOT)" rows are UFS; the GPT ESP / basic-data rows hold
    // FAT, NTFS or exFAT; the rest name drivers that implement `fsck()`.
    [
        "HFS",
        "EFS",
        "UFS",
        "XFS",
        "JFS",
        "FAT",
        "EXT",
        "NTFS",
        "HPFS",
        "MINIX",
        "UCSD",
        "QNX",
        "BFS",
        "OFS",
        "SOLARIS",
        "EFI SYSTEM",
        "MICROSOFT BASIC DATA",
    ]
    .iter()
    .any(|tok| n.contains(tok))
}

/// True for the retro superfloppy / X68k filesystems whose driver implements
/// `fsck()` but which are identified only by their resolved `type_name` /
/// dispatch string (not a partition-type byte or APM string): CBM DOS,
/// DragonDOS, RS-DOS, Acorn DFS, Human68k, ProDOS, Atari DOS, Apple
/// DOS 3.3, OS-9, and CP/M (matched by its `cpm:<preset>` dispatch string).
///
/// Kept separate from [`is_checkable_fs_name`] because those tokens
/// substring-match (e.g. `"DFS"` would also match `"ADFS"`, which has no fsck),
/// so these use exact names. Human68k (floppy `"Human68k (FAT)"` and X68k HDD
/// `"X68k Human68k (…)"`) is matched by its `"human68k"` dispatch string, which
/// both shapes carry. ProDOS reaches this path as a bare `.po`/`.hdv`/`.2mg`
/// superfloppy (`ptype == 0`, `type_name == "ProDOS"`); partition-hosted ProDOS
/// is covered by [`is_checkable_type`]. Every filesystem named here is
/// factory-reachable, so the generic `fsck_runner` opens and checks/repairs it.
pub fn is_checkable_retro_fs(ptype: u8, type_string: Option<&str>, type_name: &str) -> bool {
    if type_string == Some("human68k") {
        return true;
    }
    // CP/M has no on-disk signature, so it is dispatched by a `cpm:<preset>`
    // type string (via `--fs-type`); its `fsck()` is directory-based.
    if type_string.is_some_and(|s| s.starts_with("cpm:")) {
        return true;
    }
    ptype == 0
        && matches!(
            type_name,
            "CBM DOS"
                | "DragonDOS"
                | "RS-DOS"
                | "Acorn DFS"
                | "ProDOS"
                | "Atari DOS"
                | "DOS 3.3"
                | "OS-9"
                | "TR-DOS"
                | "TI-99"
                | "MFS"
                | "ADFS"
                | "Oric Jasmin"
        )
}

/// After an image is poured into a partition, make an Apple volume fit it:
/// an HFS+ header is mirrored at the partition end (R-057), a classic HFS
/// volume is grown to it (R-058). Anything else is left as poured.
pub fn fit_apple_volume_to_partition(
    device: &mut (impl Read + Write + Seek),
    partition_offset: u64,
    partition_len: u64,
    log: &mut impl FnMut(&str),
) -> anyhow::Result<()> {
    if partition_len < 2048 {
        return Ok(());
    }
    // A whole sector: a 2-byte read at +1024 fails on a raw device (FSG-009).
    device.seek(SeekFrom::Start(partition_offset + 1024))?;
    let mut sector = [0u8; 512];
    device.read_exact(&mut sector)?;
    match u16::from_be_bytes([sector[0], sector[1]]) {
        0x482B | 0x4858 => {
            hfsplus::mirror_alternate_volume_header(device, partition_offset, partition_len, log)?;
        }
        0x4244 => {
            hfs::fit_hfs_volume_to_partition(device, partition_offset, partition_len, log)?;
        }
        _ => {}
    }
    Ok(())
}

/// The partition length an HFS+ volume may use for its alternate header: the
/// partition's own when the volume starts it, none when wrapped (H7).
fn hfsplus_partition_len(
    partition_offset: u64,
    hfsplus_offset: u64,
    partition_len: Option<u64>,
) -> Option<u64> {
    if hfsplus_offset == partition_offset {
        partition_len
    } else {
        None
    }
}

/// Where a partition that opens with a NeXT disk label keeps its filesystem;
/// `partition_offset` unchanged when there is none. See `src/partition/next.rs`.
pub fn resolve_next_label(reader: &mut (impl Read + Seek), partition_offset: u64) -> u64 {
    part_tables::next::detect_at(reader, partition_offset)
        .and_then(|l| part_tables::next::embedded_fs_offset(&l, partition_offset))
        .unwrap_or(partition_offset)
}

/// Probe an HFS or HFS+ partition for its allocation block size in bytes.
///
/// Returns the volume's `drAlBlkSiz` (HFS) or `blockSize` (HFS+/HFSX) field —
/// the unit used by every catalog/extents record on the volume. For an
/// HFS-wrapped HFS+ volume, the inner HFS+ block size is returned (that's
/// what the catalog records use).
///
/// Returns `None` if no recognizable HFS volume header is found at
/// `partition_offset + 1024`.
pub fn hfs_block_size_at_offset<R: Read + Seek>(
    reader: &mut R,
    partition_offset: u64,
) -> Option<u32> {
    let (fs_type, hfsplus_offset) = resolve_apple_hfs(reader, partition_offset);
    match fs_type {
        "hfs" => {
            // Classic HFS: drAlBlkSiz at MDB offset 20 (u32 BE).
            reader.seek(SeekFrom::Start(partition_offset + 1024)).ok()?;
            let mut buf = [0u8; 512];
            reader.read_exact(&mut buf).ok()?;
            Some(u32::from_be_bytes([buf[20], buf[21], buf[22], buf[23]]))
        }
        "hfsplus" => {
            // HFS+/HFSX: blockSize at VH offset 40 (u32 BE).
            reader.seek(SeekFrom::Start(hfsplus_offset + 1024)).ok()?;
            let mut buf = [0u8; 512];
            reader.read_exact(&mut buf).ok()?;
            Some(u32::from_be_bytes([buf[40], buf[41], buf[42], buf[43]]))
        }
        _ => None,
    }
}

/// Probe an "Apple_HFS" APM partition to detect the actual filesystem type.
///
/// Read the HFS+/HFSX volume header signature at `partition_offset`. Returns
/// `Some(0x482B)` for HFS+, `Some(0x4858)` for HFSX, or `None` when the
/// partition isn't an HFS+/HFSX volume (including pure classic HFS — those
/// carry an MDB rather than a VH at offset+1024). Handles the embedded /
/// wrapped HFS+ case via `resolve_apple_hfs`.
pub fn probe_hfsplus_signature<R: Read + Seek>(
    reader: &mut R,
    partition_offset: u64,
) -> Option<u16> {
    let (fs_type, hfsplus_offset) = resolve_apple_hfs(reader, partition_offset);
    if fs_type != "hfsplus" {
        return None;
    }
    reader.seek(SeekFrom::Start(hfsplus_offset + 1024)).ok()?;
    let mut sig = [0u8; 2];
    reader.read_exact(&mut sig).ok()?;
    Some(u16::from_be_bytes(sig))
}

/// True when the partition's VBR carries the exFAT filesystem signature.
/// Used by the backup defrag-clone preflight to gate the packed-clone path
/// (the MBR type byte 0x07 is shared with NTFS, so signature-probe).
pub fn probe_exfat_signature<R: Read + Seek>(reader: &mut R, partition_offset: u64) -> bool {
    if reader.seek(SeekFrom::Start(partition_offset)).is_err() {
        return false;
    }
    let mut vbr = [0u8; 512];
    reader.read_exact(&mut vbr).is_ok() && &vbr[3..11] == b"EXFAT   "
}

/// True when the partition's VBR carries the NTFS OEM signature. Gates the
/// backup defrag-clone preflight (MBR type 0x07 is shared with exFAT).
pub fn probe_ntfs_signature<R: Read + Seek>(reader: &mut R, partition_offset: u64) -> bool {
    if reader.seek(SeekFrom::Start(partition_offset)).is_err() {
        return false;
    }
    let mut vbr = [0u8; 512];
    reader.read_exact(&mut vbr).is_ok() && &vbr[3..11] == b"NTFS    "
}

/// Shape of HFS+ defrag-clone the backup pipeline should use for a
/// partition. Returned by [`defrag_clone_shape`].
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub enum DefragCloneShape {
    /// Native (flat) HFS+/HFSX volume at the partition root. Use
    /// [`fs_mac::hfsplus_defrag::stream_defragmented_hfsplus`].
    Flat,
    /// HFS wrapper with an embedded HFS+/HFSX inside (Mac OS 8/9 style).
    /// Use [`hfsplus_wrapper_clone::stream_wrapped_defragmented_hfsplus`].
    Wrapped,
    /// PFS3 volume (DosType `PFS\3`, `PDS\3`, `muFS`). Use
    /// [`fs_amiga::pfs3_clone::stream_defragmented_pfs3`]. Two-pass walk via the
    /// EditableFilesystem trait; tempfile-backed to bound RAM.
    Pfs3,
    /// exFAT volume. Use [`fs_pc::exfat_clone::stream_defragmented_exfat`]. Tree-walk
    /// replay via the EditableFilesystem trait into a freshly-formatted blank;
    /// tempfile-backed to bound RAM.
    Exfat,
    /// NTFS volume. Use [`fs_pc::ntfs_clone::stream_defragmented_ntfs`]. Tree-walk
    /// replay into a freshly-formatted blank (`fs_pc::ntfs_format::create_blank_ntfs`);
    /// tempfile-backed.
    Ntfs,
}

impl DefragCloneShape {
    /// The volume kind, for the backup log.
    pub fn label(self) -> &'static str {
        match self {
            DefragCloneShape::Flat => "flat HFS+",
            DefragCloneShape::Wrapped => "wrapped HFS+",
            DefragCloneShape::Pfs3 => "PFS3 (Amiga)",
            DefragCloneShape::Exfat => "exFAT",
            DefragCloneShape::Ntfs => "NTFS",
        }
    }
}

/// Pre-flight check for the streamed defrag-clone backup path. Returns
/// `Ok(shape)` describing how the partition should be cloned, or
/// `Err(reason)` with a human-readable explanation when it cannot.
///
/// Refused cases:
/// - **Dirty journaled volume** — `kHFSVolumeJournaledBit` set with
///   `kHFSVolumeUnmountedBit` clear. The journal carries pending metadata
///   changes the catalog hasn't yet absorbed; cloning the catalog as-is
///   would lose them.
///
/// A cleanly-unmounted journaled volume is *accepted* — the journal is
/// empty / replayed, so the catalog is authoritative and the cloned
/// target (built without the journaled bit) effectively nullifies the
/// journal.
///
/// Embedded HFS+ inside an HFS wrapper is now supported — it returns
/// [`DefragCloneShape::Wrapped`] and the wrapper-aware streamer rebuilds
/// the outer HFS shell around the shrunken inner volume.
///
/// Volumes that aren't HFS+/HFSX at all return `Err` with a generic
/// "not an HFS+ volume" reason — callers should typically branch on
/// fs-type before reaching this helper.
pub fn defrag_clone_shape<R: Read + Seek>(
    reader: &mut R,
    partition_offset: u64,
) -> Result<DefragCloneShape, String> {
    let (fs_type, hfsplus_offset) = resolve_apple_hfs(reader, partition_offset);
    if fs_type != "hfsplus" {
        return Err("not an HFS+/HFSX volume".into());
    }
    let shape = if hfsplus_offset == partition_offset {
        DefragCloneShape::Flat
    } else {
        DefragCloneShape::Wrapped
    };
    // Read the VH attributes word (offset 4, 4 bytes). Raw block devices
    // (macOS /dev/diskN, Linux /dev/sdX) reject sub-sector reads and reads
    // at non-sector-aligned offsets, so do a 512-byte sector-aligned read
    // and slice out the four bytes we need.
    if reader.seek(SeekFrom::Start(hfsplus_offset + 1024)).is_err() {
        return Err("failed to seek to VH sector".into());
    }
    let mut sector = [0u8; 512];
    if reader.read_exact(&mut sector).is_err() {
        return Err("failed to read VH sector".into());
    }
    let attributes = u32::from_be_bytes([sector[4], sector[5], sector[6], sector[7]]);
    let journaled = attributes & 0x2000 != 0;
    let unmounted_clean = attributes & 0x100 != 0;
    if journaled && !unmounted_clean {
        return Err(
            "journaled HFS+ volume is dirty (kHFSVolumeUnmountedBit clear) - the \
             on-disk journal carries pending metadata changes that haven't been \
             applied to the catalog. Mount + cleanly unmount the volume first \
             (or run `fsck_hfs -f` against it), then re-run the backup."
                .into(),
        );
    }
    Ok(shape)
}

/// Back-compat wrapper around [`defrag_clone_shape`] that flattens the
/// shape into a unit result. Used by callers that don't care which
/// variant of the clone pipeline runs, only whether *some* clone is
/// possible.
pub fn can_defrag_clone_hfsplus<R: Read + Seek>(
    reader: &mut R,
    partition_offset: u64,
) -> Result<(), String> {
    defrag_clone_shape(reader, partition_offset).map(|_| ())
}

/// Unified defrag-clone preflight that dispatches by partition type
/// string. Returns the shape (`Flat` / `Wrapped` for HFS+/HFSX, `Pfs3`
/// for PFS3) or `Err(reason)` when no clone path is available. The
/// backup pipeline calls this once per partition that opted in to
/// shrink-to-defragmented-minimum.
pub fn detect_defrag_clone_shape<R: Read + Seek>(
    reader: &mut R,
    partition_offset: u64,
    partition_type_string: Option<&str>,
) -> Result<DefragCloneShape, String> {
    if let Some(s) = partition_type_string {
        if is_amiga_pfs3_type(s) {
            // PFS3 sanity check: rootblock id at block 2.
            if reader
                .seek(SeekFrom::Start(partition_offset + 2 * 512))
                .is_err()
            {
                return Err("failed to seek to PFS3 rootblock".into());
            }
            let mut id = [0u8; 4];
            if reader.read_exact(&mut id).is_err() {
                return Err("failed to read PFS3 rootblock id".into());
            }
            if &id == b"PFS\x01"
                || &id == b"PFS\x02"
                || &id == b"AFS\x01"
                || &id == b"muPF"
                || &id == b"muAF"
            {
                return Ok(DefragCloneShape::Pfs3);
            }
            return Err(format!(
                "partition tagged {s} but rootblock id {:?} is not PFS3",
                id
            ));
        }
    }
    // exFAT / NTFS (MBR type 0x07, no type string): probe the VBR signature so
    // the backup streams a packed clone instead of the unshrinkable
    // layout-preserving image.
    if reader.seek(SeekFrom::Start(partition_offset)).is_ok() {
        let mut vbr = [0u8; 512];
        if reader.read_exact(&mut vbr).is_ok() {
            if &vbr[3..11] == b"EXFAT   " {
                return Ok(DefragCloneShape::Exfat);
            }
            if &vbr[3..11] == b"NTFS    " {
                return Ok(DefragCloneShape::Ntfs);
            }
        }
    }
    defrag_clone_shape(reader, partition_offset)
}

/// Returns `"HFS+"`, `"HFSX"`, `"HFS"`, or `"unknown"`. Useful for updating
/// display names after partition table detection.
pub fn probe_apple_hfs_type<R: Read + Seek>(reader: &mut R, partition_offset: u64) -> &'static str {
    let (fs_type, hfsplus_offset) = resolve_apple_hfs(reader, partition_offset);
    match fs_type {
        "hfsplus" => {
            // Distinguish HFS+ from HFSX by reading the volume header signature
            // (signature at bytes 0-1 of a sector-aligned read at hfsplus_offset + 1024).
            if reader.seek(SeekFrom::Start(hfsplus_offset + 1024)).is_ok() {
                let mut sig_buf = [0u8; 512];
                if reader.read_exact(&mut sig_buf).is_ok()
                    && u16::from_be_bytes([sig_buf[0], sig_buf[1]]) == 0x4858
                {
                    return "HFSX";
                }
            }
            "HFS+"
        }
        "hfs" => "HFS",
        _ => "unknown",
    }
}

#[cfg(test)]
mod tests {
    use super::*;
    use std::io::Cursor;

    /// The EFI System Partition on every UEFI PC is plain FAT32, but its GPT
    /// type GUID had no arm in the dispatch, so browsing it failed with
    /// "APM partition type 'C12A7328-...' not supported for browsing" - the
    /// wrong partition scheme, about a filesystem supported all along. A GPT
    /// type GUID says what a partition is *for*; the superblock says what is in
    /// it, and that is what has to decide.
    #[test]
    fn an_efi_system_partition_opens_as_the_fat_it_holds() {
        const ESP: &str = "C12A7328-F81F-11D2-BA4B-00A0C93EC93B";
        let img = fs_pc::fat::create_blank_fat(64 * 1024 * 1024, Some("ESP")).unwrap();
        let fs = open_filesystem_with_passphrase(Cursor::new(img), 0, 0, Some(ESP), None)
            .expect("an ESP must open as the FAT volume it is");
        assert!(
            fs.fs_type().starts_with("FAT"),
            "expected a FAT variant, got {}",
            fs.fs_type()
        );
    }

    /// And it must be writable: refusing the write path made the ESP read-only
    /// while an identical FAT32 in an MBR partition edited fine.
    #[test]
    fn an_efi_system_partition_is_editable() {
        const ESP: &str = "C12A7328-F81F-11D2-BA4B-00A0C93EC93B";
        let img = fs_pc::fat::create_blank_fat(64 * 1024 * 1024, Some("ESP")).unwrap();
        let mut fs = open_editable_filesystem_with(
            Cursor::new(img),
            0,
            EditContext::default(),
            0,
            Some(ESP),
        )
        .expect("an ESP must open for write");
        let root = fs.as_filesystem_mut().root().unwrap();
        fs.create_directory(&root, "EFI", &Default::default())
            .expect("mkdir on an ESP must work");
    }

    /// The same reasoning covers every other GPT GUID we have no arm for -
    /// "Microsoft Basic Data" is the one on every Windows data partition.
    #[test]
    fn an_unknown_gpt_type_guid_falls_back_to_the_superblock() {
        const MS_BASIC_DATA: &str = "EBD0A0A2-B9E5-4433-87C0-68B6B72699C7";
        let img = fs_pc::fat::create_blank_fat(64 * 1024 * 1024, Some("DATA")).unwrap();
        let fs = open_filesystem_with_passphrase(Cursor::new(img), 0, 0, Some(MS_BASIC_DATA), None)
            .expect("an unknown GPT GUID must fall back to content detection");
        assert!(fs.fs_type().starts_with("FAT"));
    }

    /// A FAT32 volume must open no matter what the partition table calls it.
    ///
    /// The partition type is a *label*, and in the wild it is wrong constantly:
    /// an ESP is FAT32 under an EFI GUID, Windows RE is FAT32 under 0x27, MSX
    /// formatters write FAT under 0x83, and "hidden" variants (0x11/0x1B/0x1C)
    /// are the ordinary types with a bit flipped. The bytes on disk are the only
    /// thing that actually knows, so every route into the dispatch has to end at
    /// the superblock rather than at a table of blessed type codes.
    ///
    /// This is the regression net for that: each entry is a real shape someone
    /// has a disk of, and any of them failing means a user cannot read a
    /// perfectly ordinary FAT32 partition.
    ///
    /// The fixture is a real FAT32 at 64 MiB - an ESP's shape, not a 2 GiB one.
    /// `FatFilesystem::open` takes the type from the BPB (`sectors_per_fat_16`
    /// and `root_entry_count` both zero) *before* falling back to cluster
    /// counts, precisely so an under-clustered FAT32 like this reads back as
    /// FAT32 rather than being misread as FAT16.
    #[test]
    fn fat32_opens_behind_every_partition_type_that_carries_it() {
        let img = fs_pc::fat::create_blank_fat32(64 * 1024 * 1024, Some("DATA")).unwrap();
        let probe = open_filesystem_with_passphrase(Cursor::new(img.clone()), 0, 0, None, None)
            .expect("the fixture itself must open");
        assert_eq!(probe.fs_type(), "FAT32", "fixture is not FAT32");

        // MBR type bytes, with why each one turns up holding FAT32.
        for (ty, why) in [
            (0x00u8, "auto-detect / superfloppy"),
            (0x01, "FAT12"),
            (0x04, "FAT16 <32M"),
            (0x06, "FAT16"),
            (0x07, "usually NTFS/exFAT, but tools do write FAT here"),
            (0x0B, "FAT32 CHS"),
            (0x0C, "FAT32 LBA"),
            (0x0E, "FAT16 LBA"),
            (0x11, "hidden FAT12"),
            (0x14, "hidden FAT16 <32M"),
            (0x16, "hidden FAT16"),
            (0x1B, "hidden FAT32"),
            (0x1C, "hidden FAT32 LBA"),
            (0x1E, "hidden FAT16 LBA"),
            (0x27, "Windows Recovery"),
            (0x83, "Linux, but MSX Nextor writes FAT here"),
            (0xEF, "EFI System Partition on an MBR disk"),
        ] {
            let fs = open_filesystem_with_passphrase(Cursor::new(img.clone()), 0, ty, None, None)
                .unwrap_or_else(|e| panic!("MBR type 0x{ty:02X} ({why}) must open FAT32: {e}"));
            assert_eq!(
                fs.fs_type(),
                "FAT32",
                "MBR type 0x{ty:02X} ({why}) opened as the wrong filesystem"
            );
        }

        // GPT type GUIDs. The GUID says what the partition is *for*; all of
        // these are found holding FAT32.
        for (guid, why) in [
            ("C12A7328-F81F-11D2-BA4B-00A0C93EC93B", "EFI System"),
            (
                "EBD0A0A2-B9E5-4433-87C0-68B6B72699C7",
                "Microsoft Basic Data",
            ),
            ("DE94BBA4-06D1-4D40-A16A-BFD50179D6AC", "Windows Recovery"),
            ("0FC63DAF-8483-4772-8E79-3D69D8477DE4", "Linux Filesystem"),
            ("933AC7E1-2EB4-4F13-B844-0E14E2AEF915", "Linux Home"),
            ("21686148-6449-6E6F-7468-656564454649", "BIOS Boot"),
        ] {
            let fs =
                open_filesystem_with_passphrase(Cursor::new(img.clone()), 0, 0, Some(guid), None)
                    .unwrap_or_else(|e| panic!("GPT {why} must open FAT32: {e}"));
            assert_eq!(
                fs.fs_type(),
                "FAT32",
                "GPT {why} opened as the wrong filesystem"
            );
        }
    }

    /// And the same set has to be *writable*, or the partition type quietly
    /// decides whether a volume is read-only - which is how the ESP ended up
    /// browsable but not editable.
    #[test]
    fn fat32_is_editable_behind_the_same_partition_types() {
        let img = fs_pc::fat::create_blank_fat32(64 * 1024 * 1024, Some("DATA")).unwrap();
        for ty in [0x00u8, 0x07, 0x0C, 0x1B, 0x27, 0x83, 0xEF] {
            let mut fs = open_editable_filesystem_with(
                Cursor::new(img.clone()),
                0,
                EditContext::default(),
                ty,
                None,
            )
            .unwrap_or_else(|e| panic!("MBR type 0x{ty:02X} must open FAT32 for write: {e}"));
            let root = fs.as_filesystem_mut().root().unwrap();
            fs.create_directory(&root, "T", &Default::default())
                .unwrap_or_else(|e| panic!("MBR type 0x{ty:02X}: mkdir failed: {e}"));
        }
        for guid in [
            "C12A7328-F81F-11D2-BA4B-00A0C93EC93B",
            "EBD0A0A2-B9E5-4433-87C0-68B6B72699C7",
            "0FC63DAF-8483-4772-8E79-3D69D8477DE4",
        ] {
            let mut fs = open_editable_filesystem_with(
                Cursor::new(img.clone()),
                0,
                EditContext::default(),
                0,
                Some(guid),
            )
            .unwrap_or_else(|e| panic!("GPT {guid} must open FAT32 for write: {e}"));
            let root = fs.as_filesystem_mut().root().unwrap();
            fs.create_directory(&root, "T", &Default::default())
                .unwrap_or_else(|e| panic!("GPT {guid}: mkdir failed: {e}"));
        }
    }

    /// The formatter has to be able to *make* an ESP, not just read one.
    /// Size-based selection tops out at FAT16 below 2 GiB, so before `--fat32`
    /// there was no way to produce the 100-512 MiB FAT32 that firmware expects.
    #[test]
    fn a_small_fat32_volume_can_be_formatted_and_reopened() {
        for mb in [33u64, 64, 100, 512] {
            let img = fs_pc::fat::create_blank_fat32(mb * 1024 * 1024, Some("ESP")).unwrap();
            let fs = open_filesystem_with_passphrase(Cursor::new(img), 0, 0, None, None)
                .unwrap_or_else(|e| panic!("{mb} MiB forced FAT32 must reopen: {e}"));
            assert_eq!(
                fs.fs_type(),
                "FAT32",
                "{mb} MiB came back as the wrong type"
            );
        }
        // Size-based selection is unchanged: the same capacity without the flag
        // still resolves by cluster count.
        let img = fs_pc::fat::create_blank_fat(100 * 1024 * 1024, Some("DATA")).unwrap();
        let fs = open_filesystem_with_passphrase(Cursor::new(img), 0, 0, None, None).unwrap();
        assert_eq!(fs.fs_type(), "FAT16");
    }

    #[test]
    fn browsable_gate_excludes_apm_driver_partitions() {
        // The bug Commander hit: an APM driver / partition-map entry carries no
        // filesystem and must NOT be browsable.
        assert!(!partition_is_browsable(0, Some("Apple_Driver_IOKit"), ""));
        assert!(!partition_is_browsable(0, Some("Apple_Driver_ATA"), ""));
        assert!(!partition_is_browsable(0, Some("Apple_partition_map"), ""));
        assert!(!is_browsable_type_string(Some("Apple_Driver_IOKit")));
    }

    #[test]
    fn browsable_gate_accepts_real_filesystems() {
        assert!(partition_is_browsable(0x0B, None, "FAT32")); // FAT32 type byte
        assert!(partition_is_browsable(0xAF, None, "HFS")); // MBR HFS
        assert!(partition_is_browsable(0, Some("Apple_HFS"), "Apple_HFS")); // APM HFS
        assert!(partition_is_browsable(0, Some("DOS\\1"), "")); // AmigaDOS FFS
        assert!(partition_is_browsable(0, None, "HFS")); // HFS superfloppy
        assert!(partition_is_browsable(0, None, "exFAT")); // superfloppy hint
                                                           // FAT-name fallback for older backups with no type byte.
        assert!(partition_is_browsable(0x00, None, "FAT16 (no type byte)"));
        // A BSD disklabel's FFS partition opens; its swap does not (a NetBSD/alpha system disk).
        assert!(partition_is_browsable(0, None, "BSD a (4.2BSD)"));
        // ICON / LEXICON QNX 2 partitions past the first are typed 08 and 09.
        assert!(partition_is_browsable(0x08, None, "QNX 2"));
        assert!(partition_is_browsable(0x09, None, "QNX 2"));
        assert!(!partition_is_browsable(0x08, None, "QNX 2 (not formatted)"));
        assert!(!partition_is_browsable(0x08, None, "AIX"));
        // GPT and APM types that hold a filesystem; LDM Data (dynamic volumes may span) stays out.
        for ts in [
            "EBD0A0A2-B9E5-4433-87C0-68B6B72699C7",
            "C12A7328-F81F-11D2-BA4B-00A0C93EC93B",
            "426F6F74-0000-11AA-AA11-00306543ECAC",
            "Apple_Boot",
            "Apple_Bootstrap",
        ] {
            assert!(partition_is_browsable(0, Some(ts), ""), "{ts}");
        }
        assert!(!partition_is_browsable(
            0,
            Some("AF9B60A0-1431-4F62-BC68-3311714A69AD"),
            ""
        ));
        assert!(!partition_is_browsable(0, Some("Apple_Free"), ""));
        // Typed partitions whose filesystem `open_filesystem` finds by superblock.
        for (byte, name) in [
            (0x27, "Windows RE"),
            (0xEF, "EFI System"),
            (0x4D, "QNX 4"),
            (0xB1, "QNX 6 Power-Safe"),
        ] {
            assert!(partition_is_browsable(byte, None, name), "{name}");
        }
        assert!(!partition_is_browsable(0, None, "BSD b (swap)"));
    }

    #[test]
    fn browsable_superfloppy_covers_every_detect_hint() {
        // Regression guard: every fs_hint `partition::detect_superfloppy` emits
        // must be browsable (a type-byte-0 superfloppy auto-detects + opens).
        // These were silently refused by Commander after the gate moved to fs/
        // — notably the SGI EFS CD-ROM case the user reported.
        for hint in [
            "FAT",
            "HFS",
            "HFS+",
            "NTFS",
            "exFAT",
            "ext",
            "btrfs",
            "XFS",
            "ProDOS",
            "DOS 3.3",
            "EFS",
            "MFS",
            "ADFS",
            "ANDOS",
            "QDOS",
            "human68k",
            "Amiga-NDOS",
            "Alto BFS",
            "ODS",
            "Pilot/Cedar",
            "lisafs",
            "profile",
            "SysV",
            "Acorn DFS",
            "Atari DOS",
            "CBM DOS",
            "DragonDOS",
            "OS-9",
            "RS-DOS",
            "minix",
            "ucsd",
            "TR-DOS",
            "TI-99",
            "Oric Jasmin",
            "squashfs",
            "cramfs",
            "SIMH tape",
            "ISIS-II",
            "VZ-DOS",
            "Sharp MZ",
            "BK MicroDOS",
            "Thomson DOS",
            "Opus Discovery",
            "TR-DOS SCL",
            "ZX Microdrive",
            "Adam EOS",
            "ZFS",
            "omfs",
            "ocfs2",
            "TRSDOS",
            "SAMDOS",
            "Sedoric",
            "N88-BASIC",
            "SpartaDOS",
            "MyDOS",
            "uwbfs",
            "dump",
            "f2fs",
            "nilfs2",
            "gfs2",
            "ubifs",
            "xiafs",
            "extfs",
            "rt11",
            "fatx",
            "erofs",
            "jffs2",
            "romfs",
            // R-009 / R-017: `detect_superfloppy` had no probe for these, so a
            // bare dump failed partition-table detection outright.
            "JFS",
            "UFS",
            "ReiserFS",
        ] {
            assert!(
                is_browsable_superfloppy(0, hint),
                "superfloppy hint {hint:?} must be browsable"
            );
            assert!(partition_is_browsable(0, None, hint), "hint {hint:?}");
        }
        // SFS reports its DosType and routes through `partition_type_string`,
        // exactly as an AmigaDOS superfloppy does.
        assert!(partition_is_browsable(0, Some("SFS\\0"), "SFS (Amiga)"));
    }

    /// Every shape the corpus produces for a filesystem we can open; see
    /// OUTSTANDINGWORK.md section 8 for how the list was surveyed.
    #[test]
    fn every_openable_filesystem_offers_browse() {
        // Bare volumes: no partition table, identified by name alone.
        for name in [
            "HPFS",
            "ODS",
            "BFS",
            "BeOS OFS",
            "SGI EFS v1",
            "UFS",
            "EFS",
            "XFS",
            "JFS",
            "minix",
            "ext",
            "btrfs",
            "NTFS",
            "HFS",
            "HFS+",
            "APFS",
            "FAT",
            "ProDOS",
            "exFAT",
            "ReiserFS",
            "squashfs",
            "MFS",
            "ucsd",
        ] {
            assert!(
                partition_is_browsable(0, None, name),
                "bare volume {name:?} must offer Browse"
            );
        }

        // Partition-hosted, identified by type byte.
        assert!(partition_is_browsable(0xEB, None, "BeOS BFS"));
        assert!(partition_is_browsable(0xA5, None, "FreeBSD"));
        assert!(partition_is_browsable(0xA9, None, "NetBSD"));
        assert!(partition_is_browsable(0xBF, None, "Solaris"));

        // Partition-hosted, identified by APM type string.
        assert!(partition_is_browsable(
            0,
            Some("Be_BFS"),
            "Be_BFS (untitled 2)"
        ));

        // Unix disk labels: no type byte, no type string, role in the name.
        for name in [
            "NeXT a (4.3BSD)",
            "Sun root (UFS?)",
            "Sun usr (UFS?)",
            "Sun home (UFS?)",
            "Solaris s0 (root)",
            "SGI BSD",
            "SGI root (EFS v1)",
        ] {
            assert!(
                partition_is_browsable(0, None, name),
                "label slice {name:?} must offer Browse"
            );
        }
    }

    /// The other half: rows that must NOT offer Browse. Swap is load-bearing —
    /// it yields a carve view or a stale tree, never the volume asked for.
    #[test]
    fn reserved_and_container_rows_do_not_offer_browse() {
        for name in [
            "Sun swap (UFS?)",
            "Solaris s1 (swap)",
            "Solaris s8 (boot)",
            "Solaris s9 (altsctr)",
            "SGI swap",
            "SGI SECREPL",
            "SGI VOLHDR",
            "SGI TRKREPL",
        ] {
            assert!(
                !partition_is_browsable(0, None, name),
                "reserved slice {name:?} must NOT offer Browse"
            );
        }
        // Extended containers hold no filesystem of their own.
        assert!(!partition_is_browsable(0x0F, None, "Extended (LBA)"));
        assert!(!partition_is_browsable(0x05, None, "Extended"));
        // QDOS microdrive has no directory walk yet, so Browse would error.
        assert!(!partition_is_browsable(0, None, "qdos_mdv"));
    }

    #[test]
    fn checkable_retro_fs_gate() {
        // Factory-reachable retro filesystems that implement fsck().
        assert!(is_checkable_retro_fs(0, None, "CBM DOS"));
        assert!(is_checkable_retro_fs(0, None, "DragonDOS"));
        assert!(is_checkable_retro_fs(0, None, "RS-DOS"));
        assert!(is_checkable_retro_fs(0, None, "Acorn DFS"));
        // Human68k (floppy + X68k HDD) via its dispatch string.
        assert!(is_checkable_retro_fs(0, Some("human68k"), "Human68k (FAT)"));
        assert!(is_checkable_retro_fs(
            0x01,
            Some("human68k"),
            "X68k Human68k (MYVOL)"
        ));
        // ProDOS as a bare superfloppy (partition-hosted ProDOS goes through
        // is_checkable_type via 0xA8 / Apple_PRODOS).
        assert!(is_checkable_retro_fs(0, None, "ProDOS"));
        // Atari DOS 2 (single-density floppy) now fscks.
        assert!(is_checkable_retro_fs(0, None, "Atari DOS"));
        // Apple DOS 3.3 (140 KB floppy) now fscks.
        assert!(is_checkable_retro_fs(0, None, "DOS 3.3"));
        // OS-9 / NitrOS-9 RBF now fscks.
        assert!(is_checkable_retro_fs(0, None, "OS-9"));
        // MFS (Macintosh File System, 400/800 KB floppy) now fscks.
        assert!(is_checkable_retro_fs(0, None, "MFS"));
        // ADFS new-map (E/F/HD) now fscks (zone-checksum + FSM reconciliation).
        assert!(is_checkable_retro_fs(0, None, "ADFS"));
    }

    #[test]
    fn classic_hfs_excludes_hfs_plus() {
        assert!(is_classic_hfs(0xAF, None, "HFS"));
        assert!(is_classic_hfs(0, Some("Apple_HFS"), "Apple_HFS"));
        assert!(is_classic_hfs(0, None, "HFS")); // .hfv superfloppy
                                                 // HFS+/HFSX (incl. APM rows tagged by probe_apple_hfs_type) are excluded.
        assert!(!is_classic_hfs(0, Some("Apple_HFS"), "Apple_HFS (HFS+)"));
        assert!(!is_classic_hfs(0xAF, None, "HFSX"));
        assert!(!is_classic_hfs(0x0B, None, "FAT32"));
    }

    #[test]
    fn checkable_covers_classic_hfs_and_amiga_dos() {
        assert!(is_checkable_type(0xAF, None));
        assert!(is_checkable_type(0, Some("Apple_HFS")));
        assert!(is_checkable_type(0, Some("DOS\\3")));
        assert!(is_checkable_type(0, Some("PFS\\3"))); // PFS3 fsck driver
        assert!(is_checkable_type(0, Some("PDS\\3")));
        assert!(is_checkable_type(0, Some("SFS\\0"))); // SFS fsck driver
        assert!(is_checkable_type(0, Some("SFS\\2")));
        assert!(is_checkable_type(0x0B, None)); // FAT32 now checkable
        assert!(is_checkable_type(0x06, None)); // FAT16 now checkable
        assert!(is_checkable_type(0xA8, None)); // ProDOS (MBR) now checkable
        assert!(is_checkable_type(0, Some("Apple_PRODOS"))); // ProDOS (APM)
        assert!(is_checkable_type(0, Some("Apple_ProDOS")));
        assert!(!is_checkable_type(0x07, None)); // exFAT/NTFS: no fsck driver
        assert!(!is_checkable_type(0, Some("Apple_Driver_IOKit")));
    }

    #[test]
    fn checkable_fs_name_covers_probed_unix_families() {
        // The resolved family names the inspect grid shows for content-probed
        // Linux (0x83) and SGI (dvh) partitions, plus HFS+ and NTFS.
        for name in [
            "SGI EFS", "EFS", "SGI XFS", "XFS", "UFS", "JFS2", "HFS+", "HFS/HFS+", "FAT12",
            "FAT16", "FAT32", "exFAT", "ext2", "ext3", "ext4", "NTFS", "NTFS 3.1",
        ] {
            assert!(is_checkable_fs_name(name), "{name} should be checkable");
        }
        // Filesystems without an fsck() driver stay off the button.
        for name in ["btrfs", "ReiserFS", "ProDOS"] {
            assert!(
                !is_checkable_fs_name(name),
                "{name} has no fsck; must not enable the button"
            );
        }
    }

    /// Build a 4 KiB buffer whose first 4 bytes are the XFS superblock magic.
    /// Enough to exercise `detect_filesystem_type` without needing a valid
    /// XFS sb past byte 4.
    fn xfsb_sector() -> Vec<u8> {
        let mut buf = vec![0u8; 4096];
        buf[0..4].copy_from_slice(b"XFSB");
        buf
    }

    #[test]
    fn detect_filesystem_type_recognises_xfsb_magic() {
        let buf = xfsb_sector();
        let mut cursor = Cursor::new(buf);
        assert_eq!(detect_filesystem_type(&mut cursor, 0), "xfs");
    }

    /// FSG-001: resizers count in the volume's sectors, so 512-byte counts grew a 2048-bps FAT 4x.
    #[test]
    fn resize_counts_are_in_the_volumes_own_sectors() {
        let mut vbr = vec![0u8; 4096];
        vbr[11..13].copy_from_slice(&2048u16.to_le_bytes());
        let (fat, ntfs, exfat) = native_sectors(&mut Cursor::new(vbr), 0, 8 << 20).unwrap();
        assert_eq!((fat, ntfs, exfat), (4096, 4096, 16384));
        let mut ex = vec![0u8; 4096];
        ex[3..11].copy_from_slice(b"EXFAT   ");
        ex[0x6C] = 12;
        assert_eq!(
            native_sectors(&mut Cursor::new(ex), 0, 8 << 20).unwrap().2,
            2048
        );
        let huge = native_sectors(&mut Cursor::new(vec![0u8; 512]), 0, 3 << 40).unwrap();
        assert_eq!(huge.0, u32::MAX, "saturates, never wraps (FSG-004)");
    }

    #[test]
    fn shrinking_a_filesystem_without_a_resizer_is_refused() {
        let mut buf = xfsb_sector();
        buf.resize(1 << 20, 0);
        let mut cursor = Cursor::new(buf);
        let err = resize_filesystem_from(&mut cursor, 0, None, 1 << 20, 1 << 19, &mut |_| {})
            .expect_err("an XFS shrink must not pass silently");
        assert!(err.to_string().contains("cannot shrink"), "{err}");
        // Growing leaves the old volume intact inside the bigger partition.
        resize_filesystem_from(&mut cursor, 0, None, 1 << 19, 1 << 20, &mut |_| {}).unwrap();
    }

    /// Only the pool's labels in the first 512 KiB are left when a new filesystem misses them.
    #[test]
    fn a_stale_pool_label_does_not_hide_a_newer_filesystem() {
        let packed = std::fs::read("tests/fixtures/zfs/legacy.img.zst").unwrap();
        let pool = zstd::decode_all(&packed[..]).unwrap();
        let detect =
            |img: Vec<u8>| crate::fs::detect_filesystem_type(&mut Cursor::new(img), 0).to_string();
        assert_eq!(detect(pool.clone()), "ZFS");
        let mut xfs = Cursor::new(vec![0u8; 64 << 20]);
        fs_xfs::xfs::format::write_blank_xfs(&mut xfs, 0, 64 << 20, "new").unwrap();
        for (mut img, want) in [
            (xfs.into_inner(), "xfs"),
            (
                fs_unix::ext_format::create_blank_ext4(64 << 20, "new").unwrap(),
                "ext",
            ),
        ] {
            // Where the new filesystem wrote nothing, the pool's label shows through.
            let stale = &pool[..512 << 10];
            for (new, old) in img.iter_mut().zip(stale).skip(8192) {
                if *new == 0 {
                    *new = *old;
                }
            }
            assert_eq!(detect(img), want);
        }
    }

    /// Their side order is in doubt, so a write could land on the real directory.
    #[test]
    fn disputed_cpm86_formats_open_but_do_not_edit() {
        for (name, len) in [
            ("cpm86_320k", 327_680),
            ("cpm86_720k", 737_280),
            ("cpm86_1440k", 1_474_560),
        ] {
            let ty = format!("cpm:{name}");
            let img = Cursor::new(vec![0xE5u8; len]);
            assert!(
                open_filesystem(img.clone(), 0, 0, Some(&ty)).is_ok(),
                "{ty}"
            );
            assert!(
                open_editable_filesystem(img, 0, 0, Some(&ty)).is_err(),
                "{ty}"
            );
        }
        let img = Cursor::new(vec![0xE5u8; 163_840]);
        assert!(open_editable_filesystem(img, 0, 0, Some("cpm:cpm86_160k")).is_ok());
    }

    /// A type naming a filesystem detection cannot see is one with no resizer, not "nothing" (FSG-003).
    #[test]
    fn a_typed_partition_detection_cannot_see_is_not_empty() {
        let blank = || Cursor::new(vec![0u8; 1 << 20]);
        for (ty, name) in [
            ("lisafs", "Apple Lisa File System"),
            ("LIF", "LIF"),
            ("cpm:amstrad_data", "CP/M"),
        ] {
            assert!(
                matches!(in_place_resize_support(&mut blank(), 0, Some(ty)), InPlaceResize::Unsupported(n) if n == name),
                "{ty}"
            );
            let err =
                resize_filesystem_from(&mut blank(), 0, Some(ty), 1 << 20, 1 << 19, &mut |_| {})
                    .expect_err("a shrink of an unseen filesystem must not pass");
            assert!(err.to_string().contains("cannot shrink"), "{err}");
        }
        // Nothing recognisable and no type that names a filesystem: a raw region, safe to cut.
        assert!(matches!(
            in_place_resize_support(&mut blank(), 0, None),
            InPlaceResize::NoFilesystem
        ));
        assert!(matches!(
            in_place_resize_support(&mut blank(), 0, Some("Apple_Free")),
            InPlaceResize::NoFilesystem
        ));
        // A generic type (Basic Data, Linux) over nothing detectable stays empty, so a grow still goes.
        for ty in [
            "EBD0A0A2-B9E5-4433-87C0-68B6B72699C7",
            "Linux",
            "Amiga-NDOS",
        ] {
            assert!(
                matches!(
                    in_place_resize_support(&mut blank(), 0, Some(ty)),
                    InPlaceResize::NoFilesystem
                ),
                "{ty}"
            );
        }
    }

    #[test]
    fn a_wrapped_hfsplus_volume_is_never_rewritten_as_classic_hfs() {
        let mut buf = vec![0u8; 4 << 20];
        let mdb = &mut buf[1024..1536];
        mdb[0..2].copy_from_slice(&0x4244u16.to_be_bytes());
        mdb[18..20].copy_from_slice(&1000u16.to_be_bytes());
        mdb[20..24].copy_from_slice(&4096u32.to_be_bytes());
        mdb[28..30].copy_from_slice(&16u16.to_be_bytes());
        mdb[124..126].copy_from_slice(&0x482Bu16.to_be_bytes());
        let before = buf.clone();
        let mut cursor = Cursor::new(buf);
        resize_filesystem_for(&mut cursor, 0, 8 << 20, &mut |_| {}).unwrap();
        assert_eq!(
            cursor.get_ref(),
            &before,
            "a grow must leave the wrapper alone"
        );
        assert!(resize_filesystem_for(&mut cursor, 0, 1 << 20, &mut |_| {}).is_err());
    }

    #[test]
    fn open_filesystem_routes_mbr_0x83_xfs_to_xfs_module() {
        // Step A routing wiring: MBR type 0x83 with XFSB magic at sector 0
        // must route to XfsFilesystem (not "unrecognized Linux filesystem").
        // The parse will fail later — we only have 4 bytes of valid sb —
        // but the error message must mention XFS, proving we reached
        // XfsFilesystem::open.
        let buf = xfsb_sector();
        match open_filesystem(Cursor::new(buf), 0, 0x83, None) {
            Err(FilesystemError::Parse(msg)) => assert!(
                msg.to_lowercase().contains("xfs"),
                "expected XFS-flavored parse error, got {msg}"
            ),
            Err(e) => panic!("expected XFS Parse error, got {e}"),
            Ok(_) => panic!("expected error from stub sb"),
        }
    }

    /// Build a 4 KiB buffer that looks like a FAT VBR (EB jump + minimal BPB).
    /// Enough for `detect_filesystem_type` to return "fat"; the FAT parser
    /// will then take it from there and either succeed or surface a Parse
    /// error mentioning FAT-specific fields. Either outcome proves we routed
    /// through the FAT module rather than the previous ext/btrfs/xfs-only
    /// dispatch which silently returned `Unsupported`.
    fn fat_vbr_sector() -> Vec<u8> {
        let mut buf = vec![0u8; 4096];
        buf[0] = 0xEB;
        buf[1] = 0x3C;
        buf[2] = 0x90;
        buf[3..11].copy_from_slice(b"MTOO4032"); // mimic MSX OEM ID
        buf[11..13].copy_from_slice(&512u16.to_le_bytes()); // bytes/sector
        buf[13] = 32; // sectors/cluster
        buf[14..16].copy_from_slice(&1u16.to_le_bytes()); // reserved
        buf[16] = 2; // num FATs
        buf[17..19].copy_from_slice(&512u16.to_le_bytes()); // root entries
        buf[21] = 0xF8; // media ID
        buf[22..24].copy_from_slice(&250u16.to_le_bytes()); // sectors/FAT
        buf[32..36].copy_from_slice(&2_047_999u32.to_le_bytes()); // total_sec_32
        buf[510] = 0x55;
        buf[511] = 0xAA;
        buf
    }

    #[test]
    fn open_filesystem_routes_mbr_0x83_fat_to_fat_module() {
        // MSX HDDs (Nextor / similar) write MBR type 0x83 for FAT partitions.
        // The 0x83 dispatch must fall through to the FAT module rather than
        // erroring out as "unrecognized Linux filesystem".
        let buf = fat_vbr_sector();
        let fs = open_filesystem(Cursor::new(buf), 0, 0x83, None)
            .expect("0x83 with FAT VBR should open via FAT module");
        // Spot-check: the resulting filesystem must be browsable as FAT.
        // We deliberately don't poke at the trait — just opening successfully
        // is the regression signal.
        drop(fs);
    }

    /// Build a 4 KiB buffer that looks like an ext2/3/4 partition with a
    /// boot loader (syslinux/extlinux) installed in the reserved first 1024
    /// bytes. The boot code begins `EB 58 90 "SYSLINUX"` — the same JMP a FAT
    /// VBR starts with — but the BPB is degenerate (sectors_per_cluster == 0).
    /// The ext2 superblock magic (0xEF53 LE) sits at byte 1080 (1024 + 0x38).
    /// Mirrors the real `shork-486` disk.
    fn extlinux_ext2_sector() -> Vec<u8> {
        let mut buf = vec![0u8; 4096];
        buf[0] = 0xEB;
        buf[1] = 0x58;
        buf[2] = 0x90;
        buf[3..11].copy_from_slice(b"SYSLINUX");
        buf[11..13].copy_from_slice(&512u16.to_le_bytes()); // bytes/sector (valid)
        buf[13] = 0; // sectors/cluster == 0 -> not a real FAT BPB
                     // ext2 superblock at offset 1024: inode and block counts a
                     // real volume never has at zero, then the 0xEF53 magic at +0x38.
        buf[1024..1028].copy_from_slice(&128u32.to_le_bytes());
        buf[1028..1032].copy_from_slice(&1024u32.to_le_bytes());
        buf[1024 + 0x38] = 0x53;
        buf[1024 + 0x39] = 0xEF;
        buf
    }

    #[test]
    fn detect_filesystem_type_extlinux_boot_block_is_ext_not_fat() {
        // Regression: an ext2 partition with extlinux in the reserved boot
        // block leads with an `EB 58 90` JMP. The old code short-circuited to
        // "fat" on the jump byte alone and the FAT parser then died with
        // "invalid sectors per cluster: 0". The BPB sanity gate must let it
        // fall through to the ext2 magic check.
        let buf = extlinux_ext2_sector();
        let mut cursor = Cursor::new(buf);
        assert_eq!(detect_filesystem_type(&mut cursor, 0), "ext");
    }

    #[test]
    fn open_filesystem_routes_gpt_linux_filesystem_guid_xfs() {
        // Step A routing wiring: GPT "Linux Filesystem" GUID with XFSB
        // magic must also reach XfsFilesystem.
        let buf = xfsb_sector();
        match open_filesystem(
            Cursor::new(buf),
            0,
            0,
            Some("0FC63DAF-8483-4772-8E79-3D69D8477DE4"),
        ) {
            Err(FilesystemError::Parse(msg)) => assert!(
                msg.to_lowercase().contains("xfs"),
                "expected XFS-flavored parse error, got {msg}"
            ),
            Err(e) => panic!("expected XFS Parse error, got {e}"),
            Ok(_) => panic!("expected error from stub sb"),
        }
    }
}

/// Whether `type_name` names an actual filesystem, or is the engine admitting
/// it did not recognise one.
///
/// `inspect` opens anything — a disk with no recognisable filesystem still
/// yields a carve view, which is the point of a universal tool. That made
/// "`inspect` opened it" useless as a verification: an Apple DOS fixture that
/// was really a bare bootloader passed it and sat in the corpus for weeks
/// (R-031). The distinction has to be legible, so it lives here rather than in
/// any one caller.
pub fn is_identified_fs(type_name: &str) -> bool {
    !matches!(
        type_name.trim(),
        "" | "Unknown" | "unknown" | "Unformatted" | "Free space" | "Empty"
    )
}

/// Compare a filesystem name to a caller's expectation.
///
/// Normalises case, spacing and punctuation, then compares **exactly** — a
/// substring rule would let `FAT` satisfy `exFAT`, which would make the flag
/// worse than no flag.
///
/// Two wrinkles the type names force:
///
/// - `+` becomes `plus`, so `HFS+` and `hfsplus` are the same answer and
///   neither is `HFS`. Stripping `+` as punctuation instead would collapse
///   `HFS+` onto `HFS` and quietly accept the wrong volume.
/// - A type byte shared by several filesystems is named for all of them
///   (`NTFS/HPFS/exFAT`, `HFS/HFS+`). Each alternative is matched separately,
///   so `--expect-fs HPFS` is satisfied by an `NTFS/HPFS/exFAT` partition.
///   Numeric shorthands like `ext2/3/4` only match their first alternative;
///   that misses rather than over-matches, which is the safe direction.
pub fn fs_name_matches(type_name: &str, expected: &str) -> bool {
    fn norm(s: &str) -> String {
        let mut out = String::new();
        for c in s.chars() {
            if c == '+' {
                out.push_str("plus");
            } else if c.is_ascii_alphanumeric() {
                out.push(c.to_ascii_lowercase());
            }
        }
        out
    }
    let want = norm(expected);
    if want.is_empty() {
        return false;
    }
    // Whole name first: a caller who asks for exactly what `inspect` printed
    // must always be satisfied. Splitting alone broke that — an ambiguous
    // type-byte name like `NTFS/HPFS/exFAT` stopped matching itself, which the
    // corpus identity check found the first time it ran.
    if norm(type_name) == want {
        return true;
    }
    // Then each alternative, so `HPFS` satisfies `NTFS/HPFS/exFAT`: type byte
    // 0x07 names three filesystems and the table cannot say which.
    type_name.split('/').any(|alt| norm(alt) == want)
}

#[cfg(test)]
mod identification_tests {
    use super::*;

    #[test]
    fn unknown_is_not_an_identification() {
        assert!(!is_identified_fs("Unknown"));
        assert!(!is_identified_fs(""));
        assert!(!is_identified_fs("  "));
        assert!(is_identified_fs("DOS 3.3"));
        assert!(is_identified_fs("HPFS"));
    }

    #[test]
    fn expectations_ignore_case_and_punctuation() {
        assert!(fs_name_matches("DOS 3.3", "dos3.3"));
        assert!(fs_name_matches("DOS 3.3", "DOS 3.3"));
        assert!(fs_name_matches("Apple DOS 3.3", "appledos33"));
    }

    #[test]
    fn a_name_always_matches_itself() {
        // Regression: `NTFS/HPFS/exFAT` did not match itself, because only the
        // `/`-alternatives were compared.
        for n in [
            "NTFS/HPFS/exFAT",
            "DOS 3.3",
            "HPFS",
            "Amiga NDOS (no filesystem)",
        ] {
            assert!(fs_name_matches(n, n), "{n} must match itself");
        }
    }

    #[test]
    fn an_alternative_satisfies_an_ambiguous_type_byte() {
        // Type byte 0x07 names three filesystems; the table cannot say which.
        assert!(fs_name_matches("NTFS/HPFS/exFAT", "HPFS"));
        assert!(fs_name_matches("NTFS/HPFS/exFAT", "ntfs"));
        assert!(!fs_name_matches("NTFS/HPFS/exFAT", "ext4"));
    }

    #[test]
    fn a_substring_is_not_a_match() {
        // The reason this is an exact compare: FAT must not satisfy exFAT.
        assert!(!fs_name_matches("exFAT", "FAT"));
        assert!(!fs_name_matches("FAT", "exFAT"));
        assert!(!fs_name_matches("DOS 3.3", ""));
    }

    #[test]
    fn plus_is_a_letter_not_punctuation() {
        // The first version stripped `+` as punctuation, which collapsed HFS+
        // onto HFS — so `--expect-fs HFS` accepted an HFS+ volume, the exact
        // false positive the exact-match rule exists to prevent.
        assert!(fs_name_matches("HFS+", "hfsplus"));
        assert!(fs_name_matches("HFS+", "HFS+"));
        assert!(!fs_name_matches("HFS+", "HFS"));
        assert!(!fs_name_matches("HFS", "HFS+"));
    }

    #[test]
    fn a_shared_type_byte_matches_any_of_its_names() {
        // MBR 0x07 is named for everything it can be; asking for one of them
        // is a fair question. This is what the OS/2 HPFS fixture reports.
        assert!(fs_name_matches("NTFS/HPFS/exFAT", "HPFS"));
        assert!(fs_name_matches("NTFS/HPFS/exFAT", "ntfs"));
        assert!(fs_name_matches("HFS/HFS+", "HFS"));
        assert!(fs_name_matches("HFS/HFS+", "hfsplus"));
        assert!(!fs_name_matches("NTFS/HPFS/exFAT", "FAT"));
    }
}

#[cfg(test)]
mod gpt_guid_dispatch_tests {
    use super::*;
    use std::io::Cursor;

    const HFS_GUID: &str = "48465300-0000-11AA-AA11-00306543ECAC";
    const LINUX_FS_GUID: &str = "0FC63DAF-8483-4772-8E79-3D69D8477DE4";
    const LINUX_HOME_GUID: &str = "933AC7E1-2EB4-4F13-B844-0E14E2AEF915";
    const ESP_GUID: &str = "C12A7328-F81F-11D2-BA4B-00A0C93EC93B";
    const MS_BASIC_DATA_GUID: &str = "EBD0A0A2-B9E5-4433-87C0-68B6B72699C7";
    const WIN_RE_GUID: &str = "DE94BBA4-06D1-4D40-A16A-BFD50179D6AC";

    /// F7: the four gates graded a GPT disk's partitions as "unknown" and
    /// therefore packing, so an ext or HFS+ partition got the wrong minimum.
    #[test]
    fn gpt_guids_are_named_and_graded_like_their_mbr_bytes() {
        for guid in [LINUX_FS_GUID, LINUX_HOME_GUID] {
            assert_eq!(fs_name_for(0, Some(guid)), fs_name_for(0x83, None));
            assert!(is_layout_preserving_fs(0, Some(guid)));
            assert!(is_expensive_minimum(0, Some(guid)));
            assert!(!has_defragmenting_writer(0, Some(guid)));
            assert_eq!(
                pick_shrink_target(0, Some(guid), Some(500), Some(100)),
                Some(500),
                "a layout-preserving GPT partition must keep the in-place trim"
            );
        }
        assert_eq!(fs_name_for(0, Some(HFS_GUID)), "HFS/HFS+");
        assert!(is_layout_preserving_fs(0, Some(HFS_GUID)));
        assert!(is_expensive_minimum(0, Some(HFS_GUID)));
        assert!(has_defragmenting_writer(0, Some(HFS_GUID)));
        assert_eq!(fs_name_for(0, Some(ESP_GUID)), "FAT");
        assert_eq!(fs_name_for(0, Some(MS_BASIC_DATA_GUID)), "NTFS/exFAT/FAT");
        assert_eq!(fs_name_for(0, Some(WIN_RE_GUID)), "NTFS");
        for guid in [ESP_GUID, MS_BASIC_DATA_GUID, WIN_RE_GUID] {
            assert!(!is_layout_preserving_fs(0, Some(guid)));
            assert!(!is_expensive_minimum(0, Some(guid)));
        }
    }

    #[test]
    fn hidden_and_esp_type_bytes_are_named() {
        assert_eq!(fs_name_for(0x11, None), "FAT");
        assert_eq!(fs_name_for(0xEF, None), "FAT");
        assert_eq!(fs_name_for(0x27, None), "NTFS");
        for ty in [0x11u8, 0x27, 0xEF] {
            assert!(!is_layout_preserving_fs(ty, None));
            assert!(!is_expensive_minimum(ty, None));
        }
    }

    /// The compact path used to hand back "unsupported" for every one of these,
    /// so a backup of an ESP or a Basic Data partition was stored unpacked.
    #[test]
    fn fat32_compacts_behind_every_label_that_carries_it() {
        let img = fs_pc::fat::create_blank_fat32(64 * 1024 * 1024, Some("DATA")).unwrap();
        for ty in [0x07u8, 0x11, 0x27, 0xEF] {
            try_compact_partition_reader(Cursor::new(img.clone()), 0, ty, None)
                .unwrap_or_else(|e| panic!("MBR type 0x{ty:02X} must compact FAT32: {e}"));
        }
        for guid in [ESP_GUID, MS_BASIC_DATA_GUID, WIN_RE_GUID, LINUX_FS_GUID] {
            try_compact_partition_reader(Cursor::new(img.clone()), 0, 0, Some(guid))
                .unwrap_or_else(|e| panic!("GPT {guid} must compact FAT32: {e}"));
        }
        // An APM driver slot has no filesystem, and the probe must say so.
        let err = try_compact_partition_reader(
            Cursor::new(vec![0u8; 1024 * 1024]),
            0,
            0,
            Some("Apple_Driver43"),
        )
        .err()
        .expect("random zeros must not compact");
        assert!(err.starts_with("unsupported"), "{err}");
    }

    #[test]
    fn ext2_and_hfsplus_compact_behind_their_gpt_guids() {
        let ext = fs_unix::ext_format::create_blank_ext2(32 * 1024 * 1024, "T").unwrap();
        for guid in [LINUX_FS_GUID, LINUX_HOME_GUID] {
            try_compact_partition_reader(Cursor::new(ext.clone()), 0, 0, Some(guid))
                .unwrap_or_else(|e| panic!("GPT {guid} must compact ext2: {e}"));
        }
        let hfsp = fs_mac::hfsplus::create_blank_hfsplus(32 * 1024 * 1024, 4096, "T", false);
        try_compact_partition_reader(Cursor::new(hfsp.clone()), 0, 0, Some(HFS_GUID))
            .unwrap_or_else(|e| panic!("GPT Apple HFS must compact HFS+: {e}"));
        // A bare (superfloppy) HFS+ volume is the same bytes under type byte 0.
        try_compact_partition_reader(Cursor::new(hfsp), 0, 0, None)
            .unwrap_or_else(|e| panic!("type byte 0 must compact HFS+: {e}"));
    }
}

#[cfg(test)]
mod adfs_density_tests {
    use super::*;
    use std::io::Cursor;

    /// F11: the detector required density <= 3, but the disc record's density
    /// is a data-rate code: F-format (1.6 MB) is 4 and G-format is 8. The
    /// superfloppy probe never checked it, so those discs surfaced as ADFS in
    /// the partition list and then failed to open.
    #[test]
    fn quad_and_octal_density_disc_records_still_detect_as_adfs() {
        let blank = fs_adfs::adfs::create_blank_adfs("F");
        assert_eq!(
            detect_filesystem_type(&mut Cursor::new(blank.clone()), 0),
            "adfs"
        );
        for density in [4u8, 8] {
            let mut disk = blank.clone();
            disk[0x04 + 0x03] = density;
            assert_eq!(
                detect_filesystem_type(&mut Cursor::new(disk.clone()), 0),
                "adfs",
                "density {density}"
            );
            let table = crate::partition::PartitionTable::detect(&mut Cursor::new(disk)).unwrap();
            assert!(
                matches!(&table, crate::partition::PartitionTable::None { fs_hint, .. } if fs_hint == "ADFS"),
                "density {density}: {table:?}"
            );
        }
    }
}

#[cfg(test)]
mod superfloppy_gate_tests {
    use super::*;
    use crate::partition::{PartitionInfo, PartitionTable};
    use std::io::Cursor;

    fn superfloppy(img: Vec<u8>) -> PartitionInfo {
        let table = PartitionTable::detect(&mut Cursor::new(img)).unwrap();
        assert!(matches!(table, PartitionTable::None { .. }), "{table:?}");
        let mut parts = table.partitions();
        assert_eq!(parts.len(), 1);
        parts.remove(0)
    }

    /// F12: a bare volume has type byte 0 and no type string, so the gates
    /// called it packing and pick_shrink_target chose the defragmented size
    /// for a layout-preserving HFS or ext volume, which drops blocks.
    #[test]
    fn a_bare_volume_is_graded_like_the_same_filesystem_in_a_table() {
        let hfs = fs_mac::hfs::create_blank_hfs(8 * 1024 * 1024, 4096, "Bare").unwrap();
        let part = superfloppy(hfs);
        assert_eq!(part.partition_type_byte, 0);
        assert_eq!(part.gate_type_byte(), 0xAF, "{}", part.type_name);
        assert!(is_layout_preserving_fs(part.gate_type_byte(), None));

        let ext = fs_unix::ext_format::create_blank_ext2(16 * 1024 * 1024, "bare").unwrap();
        let part = superfloppy(ext);
        assert_eq!(part.gate_type_byte(), 0x83, "{}", part.type_name);
        assert_eq!(
            pick_shrink_target(part.gate_type_byte(), None, Some(500), Some(100)),
            Some(500),
            "a bare ext volume must keep the in-place trim"
        );

        let fat = fs_pc::fat::create_blank_fat32(64 * 1024 * 1024, Some("BARE")).unwrap();
        let part = superfloppy(fat);
        assert_eq!(part.gate_type_byte(), 0x0C, "{}", part.type_name);
        assert!(!is_layout_preserving_fs(part.gate_type_byte(), None));
    }

    /// A superfloppy that already routes through its type string (AmigaDOS,
    /// Human68k) and any real table entry keep their own byte.
    #[test]
    fn gate_type_byte_leaves_string_routed_and_table_entries_alone() {
        let mut amiga =
            superfloppy(fs_pc::fat::create_blank_fat32(64 * 1024 * 1024, None).unwrap());
        amiga.partition_type_string = Some("DOS\\1".to_string());
        amiga.type_name = "HFS".to_string();
        assert_eq!(amiga.gate_type_byte(), 0);
        let mut mbr = amiga.clone();
        mbr.partition_type_string = None;
        mbr.partition_type_byte = 0x83;
        assert_eq!(mbr.gate_type_byte(), 0x83);
    }
}

#[cfg(test)]
mod probe_order_tests {
    use super::*;
    use std::io::Cursor;

    /// F13: the HFS signature at +1024 was matched before the ext magic, so an
    /// ext volume whose inode count happened to end in 0x4442 ("BD") opened
    /// as HFS. ext now goes first, and the HFS arms check the MDB is real.
    #[test]
    fn an_ext_superblock_wins_over_a_forged_hfs_signature() {
        let mut img = vec![0u8; 8192];
        let sb = &mut img[1024..1536];
        sb[0..4].copy_from_slice(&0x0001_4442u32.to_le_bytes()); // "BD" in big-endian
        sb[4..8].copy_from_slice(&4096u32.to_le_bytes());
        sb[0x18..0x1C].copy_from_slice(&0u32.to_le_bytes());
        sb[0x38] = 0x53;
        sb[0x39] = 0xEF;
        // Fields an HFS MDB would need, so ordering alone decides.
        sb[18..20].copy_from_slice(&16u16.to_be_bytes());
        sb[20..24].copy_from_slice(&512u32.to_be_bytes());
        assert_eq!(
            detect_filesystem_type(&mut Cursor::new(img.clone()), 0),
            "ext"
        );
        let table = crate::partition::PartitionTable::detect(&mut Cursor::new(img)).unwrap();
        assert!(
            matches!(&table, crate::partition::PartitionTable::None { fs_hint, .. } if fs_hint == "ext"),
            "{table:?}"
        );
    }

    /// The other direction: an HFS volume whose name carries the two ext magic
    /// bytes at +0x38 is still HFS, because the rest of the superblock is not.
    #[test]
    fn a_real_hfs_volume_is_not_mistaken_for_ext() {
        let mut img = fs_mac::hfs::create_blank_hfs(8 * 1024 * 1024, 4096, "Vol").unwrap();
        img[1024 + 36] = 27;
        img[1024 + 0x38] = 0x53;
        img[1024 + 0x39] = 0xEF;
        assert_eq!(detect_filesystem_type(&mut Cursor::new(img), 0), "hfs");
    }

    #[test]
    fn genuine_volumes_still_detect_after_the_reorder() {
        let hfsp = fs_mac::hfsplus::create_blank_hfsplus(8 * 1024 * 1024, 4096, "P", false);
        assert_eq!(detect_filesystem_type(&mut Cursor::new(hfsp), 0), "hfsplus");
        let hfsx = fs_mac::hfsplus::create_blank_hfsplus(8 * 1024 * 1024, 4096, "X", true);
        assert_eq!(detect_filesystem_type(&mut Cursor::new(hfsx), 0), "hfsplus");
        let ext = fs_unix::ext_format::create_blank_ext2(16 * 1024 * 1024, "e").unwrap();
        assert_eq!(detect_filesystem_type(&mut Cursor::new(ext), 0), "ext");
        // A Minix superblock forging the HFS signature falls through to Minix
        // now that an MDB needs a real block size.
        let mut minix =
            fs_unix::minix::create_blank_minix(4 * 1024 * 1024, fs_unix::minix::MinixVersion::V1)
                .unwrap();
        assert_eq!(
            detect_filesystem_type(&mut Cursor::new(minix.clone()), 0),
            "minix"
        );
        minix[1024] = 0x42;
        minix[1025] = 0x44;
        assert_eq!(detect_filesystem_type(&mut Cursor::new(minix), 0), "minix");
    }
}

#[cfg(test)]
mod min_size_cancel_tests {
    use super::*;
    use std::cell::RefCell;
    use std::io::Cursor;

    /// C11: a closed source used to leave the min-size worker reading it until
    /// the walk finished; the cancel probe stops it at the next phase.
    #[test]
    fn cancel_stops_the_minimum_size_walk_before_it_opens() {
        let img = fs_pc::fat::create_blank_fat(8 * 1024 * 1024, Some("X")).unwrap();
        let phases = RefCell::new(Vec::new());
        let result = partition_minimum_size_cancellable(
            Cursor::new(img.clone()),
            0,
            0x0C,
            None,
            img.len() as u64,
            true,
            None,
            &|p| phases.borrow_mut().push(p.to_string()),
            &|| true,
        );
        assert!(matches!(
            result,
            MinimumResult::Computed {
                in_place: None,
                defragmented: None,
                ..
            }
        ));
        let phases = phases.into_inner();
        assert_eq!(
            phases.last().map(String::as_str),
            Some("Cancelled"),
            "{phases:?}"
        );
        assert!(
            !phases.iter().any(|p| p.starts_with("Opening")),
            "{phases:?}"
        );

        // Without a cancel the same walk completes.
        let result = partition_minimum_size(
            Cursor::new(img.clone()),
            0,
            0x0C,
            None,
            img.len() as u64,
            true,
            None,
            &|_| {},
        );
        assert!(matches!(
            result,
            MinimumResult::Computed {
                in_place: Some(_),
                ..
            }
        ));
    }
}

#[cfg(test)]
mod rhapsody_dispatch_tests {
    use super::*;
    use fs_unix::ufs::UfsEndian;
    use fs_unix::ufs_format::{create_blank_ufs1, Ufs1FormatParams};
    use part_tables::next::{build_label, NextLabelSpec, NextPartitionSpec, LABEL_BLOCKS};
    use std::io::Cursor;

    const SECTOR: u64 = 1024;
    const FRONT: u64 = 160;
    const UFS_BYTES: u64 = 8 * 1024 * 1024;

    /// A Rhapsody slice: a NeXT label in its first sectors, then the UFS.
    /// `p_base` is recorded from the disk origin, as Rhapsody writes it.
    fn rhapsody_slice(slice_offset: u64) -> Vec<u8> {
        let mut spec = NextLabelSpec {
            front_porch: FRONT as u16,
            ..Default::default()
        };
        spec.partitions = vec![
            Some(NextPartitionSpec {
                base: (slice_offset / SECTOR) as i32,
                size: (UFS_BYTES / SECTOR) as i32,
                block_size: 4096,
                fs_type: "4.4BSD".to_string(),
                ..Default::default()
            }),
            None,
            None,
            None,
            None,
            None,
            None,
            None,
        ];
        let label = build_label(&spec);
        let mut disk = vec![0u8; (slice_offset + FRONT * SECTOR + UFS_BYTES) as usize];
        for &block in LABEL_BLOCKS.iter() {
            let at = (slice_offset + block * 512) as usize;
            disk[at..at + label.len()].copy_from_slice(&label);
        }
        let ufs = create_blank_ufs1(&Ufs1FormatParams {
            size_bytes: UFS_BYTES,
            block_size: 4096,
            endian: UfsEndian::Big,
            ..Default::default()
        })
        .expect("format a blank UFS1");
        let at = (slice_offset + FRONT * SECTOR) as usize;
        disk[at..at + ufs.len()].copy_from_slice(&ufs);
        disk
    }

    #[test]
    fn rhapsody_slice_opens_past_the_nested_label() {
        let slice_offset = 18952 * 512;
        let disk = rhapsody_slice(slice_offset);
        let fs = open_filesystem(
            Cursor::new(disk),
            slice_offset,
            0,
            Some("Apple_Rhapsody_UFS"),
        )
        .expect("open the UFS behind the label");
        assert_eq!(fs.fs_type(), "UFS1");
    }

    /// Compaction has to start at the slice, not at the filesystem: the head
    /// region is what the NeXT label lives in, and dropping it loses the label.
    #[test]
    fn rhapsody_compaction_keeps_the_label_and_spans_the_whole_slice() {
        let slice_offset = 18952 * 512;
        let disk = rhapsody_slice(slice_offset);
        let head: Vec<u8> =
            disk[slice_offset as usize..(slice_offset + FRONT * SECTOR) as usize].to_vec();
        let (mut reader, info) = compact_partition_reader(
            Cursor::new(disk),
            slice_offset,
            0,
            Some("Apple_Rhapsody_UFS"),
            true,
        )
        .expect("a compact reader for the slice");
        assert_eq!(
            info.compacted_size,
            FRONT * SECTOR + UFS_BYTES,
            "layout-preserving: the stream is the whole slice"
        );
        assert!(
            info.data_size < info.compacted_size,
            "free blocks are zeros"
        );
        let mut got = vec![0u8; head.len()];
        reader.read_exact(&mut got).unwrap();
        assert_eq!(got, head, "the label rides at the front of the stream");
    }

    #[test]
    fn rhapsody_is_layout_preserving() {
        assert!(is_layout_preserving_fs(0, Some("Apple_Rhapsody_UFS")));
        assert_eq!(fs_name_for(0, Some("Apple_Rhapsody_UFS")), "UFS");
        assert!(is_checkable_type(0, Some("Apple_Rhapsody_UFS")));
    }

    /// The minimum is a partition-level size, so it has to include the label
    /// the filesystem sits behind — shrink to the filesystem's own answer and
    /// the last 160 KiB of it falls off the end of the slice.
    #[test]
    fn rhapsody_minimum_counts_the_label_head() {
        let slice_offset = 18952 * 512;
        let disk = rhapsody_slice(slice_offset);
        let slice_len = FRONT * SECTOR + UFS_BYTES;
        let result = partition_minimum_size(
            Cursor::new(disk),
            slice_offset,
            0,
            Some("Apple_Rhapsody_UFS"),
            slice_len,
            true,
            None,
            &|_| {},
        );
        let MinimumResult::Computed { in_place, .. } = result else {
            panic!("expected a computed minimum");
        };
        let min = in_place.expect("UFS reports a last data byte");
        assert!(
            min > FRONT * SECTOR,
            "minimum {min} must clear the {} byte label head",
            FRONT * SECTOR
        );
    }
}

#[cfg(test)]
mod human68k_dispatch_tests {
    use super::*;
    use std::io::Cursor;

    fn human68k_sector() -> Vec<u8> {
        let mut disk = vec![0u8; 64 * 1024];
        disk[0] = 0x60; // BRA.S
        disk[11..13].copy_from_slice(&1024u16.to_be_bytes());
        disk[13] = 1;
        disk
    }

    /// F10: the dispatch helpers called a Human68k volume "unknown" and
    /// the detector never saw its BRA.S boot sector.
    #[test]
    fn human68k_is_named_detected_and_resizable() {
        assert_eq!(fs_name_for(0, Some("human68k")), "Human68k");
        assert_eq!(
            detect_filesystem_type(&mut Cursor::new(human68k_sector()), 0),
            "human68k"
        );
        assert!(matches!(
            in_place_resize_support(&mut Cursor::new(vec![0u8; 4096]), 0, Some("human68k")),
            InPlaceResize::Supported("Human68k")
        ));
        assert!(matches!(
            in_place_resize_support(&mut Cursor::new(human68k_sector()), 0, None),
            InPlaceResize::Supported("Human68k")
        ));
        // A PC boot sector is still not mistaken for one.
        let mut pc = human68k_sector();
        pc[0] = 0xEB;
        assert_ne!(detect_filesystem_type(&mut Cursor::new(pc), 0), "human68k");
    }
}

#[cfg(test)]
mod moved_tests;
