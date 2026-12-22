//! Tell a hard disk from a floppy from a disc: by its contents first, its extension second.

use std::io::{Read, Seek, SeekFrom};
use std::path::{Path, PathBuf};

use super::ImageKind;

/// The largest image taken for a floppy: a 2.88 MB disk.
pub const FLOPPY_MAX: u64 = 2_949_120;

/// How much of the file classification reads.
const HEAD: usize = 0x9400;

/// The container a disc image is in.
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub enum DiscSource {
    Iso,
    /// A cue sheet and its .bin files.
    Cue,
    CdChd,
    DvdChd,
}

impl DiscSource {
    pub const fn label(self) -> &'static str {
        match self {
            DiscSource::Iso => "ISO",
            DiscSource::Cue => "BIN/CUE",
            DiscSource::CdChd => "CD CHD",
            DiscSource::DvdChd => "DVD CHD",
        }
    }
}

/// What a file was found to be.
#[derive(Debug, Clone, PartialEq, Eq)]
pub struct Classified {
    pub path: PathBuf,
    pub kind: ImageKind,
    /// The kind its extension suggests, when the extension says.
    pub by_extension: Option<ImageKind>,
    /// The disk's size once any container is peeled; a disc's file size.
    pub size: u64,
    pub disc: Option<DiscSource>,
    /// What was read, for Review: "ISO 9660", "WOZ", "raw 1.44 MB".
    pub detail: String,
}

impl Classified {
    /// The contents and the extension disagree.
    pub fn mismatch(&self) -> bool {
        self.by_extension.is_some_and(|k| k != self.kind)
    }

    /// Review's note when they disagree.
    pub fn mismatch_note(&self) -> Option<String> {
        let ext_kind = self.by_extension.filter(|_| self.mismatch())?;
        Some(format!(
            "Looks like a {}; its extension says {}.",
            self.kind.label().to_ascii_lowercase(),
            ext_kind.label().to_ascii_lowercase()
        ))
    }
}

/// The kind a file's extension suggests; `None` for ones used for more than one kind.
pub fn kind_of_extension(path: &Path) -> Option<ImageKind> {
    let ext = path.extension()?.to_str()?.to_ascii_lowercase();
    Some(match ext.as_str() {
        // Only extensions something here opens; a test keeps this inside the picker lists.
        "iso" | "cue" | "toast" | "nrg" | "gdi" | "ccd" | "mds" | "cso" => ImageKind::Disc,
        "adf" | "adz" | "st" | "msa" | "d64" | "d71" | "d81" | "g64" | "woz" | "moof" | "dc42"
        | "xdf" | "hdm" | "dim" | "d88" | "atr" | "dsd" | "ima" | "do" | "po" | "trd" | "ssd"
        | "dsk" | "imd" | "td0" | "cqm" | "nib" | "nb2" | "jv1" | "jv3" | "dmk" | "mgt" | "sad"
        | "mdr" | "scl" | "opd" | "opu" | "ddp" | "fd" | "dvz" | "bkd" | "fdi" | "a2r" => {
            ImageKind::Floppy
        }
        "vhd" | "vmdk" | "vdi" | "vhdx" | "hdd" | "qed" | "qcow2" | "qcow" | "hdf" | "hdz"
        | "hfv" | "hda" | "hds" | "hdi" | "nhd" | "e01" | "aff" | "gho" | "dmg" => {
            ImageKind::HardDisk
        }
        _ => return None,
    })
}

/// Read `path` and say what it is.
pub fn classify(path: &Path) -> std::io::Result<Classified> {
    let file_size = std::fs::metadata(path)?.len();
    let gz = crate::model::source_reader::is_gzip_wrapped_path(path);
    let head = if gz {
        crate::model::source_reader::gunzip_prefix(path, HEAD)?
    } else {
        crate::compat::read_head(path, HEAD)?
    };
    let by_extension = kind_of_extension(path);
    let mut found = Classified {
        path: path.to_path_buf(),
        kind: ImageKind::HardDisk,
        by_extension,
        size: file_size,
        disc: None,
        detail: String::new(),
    };
    if let Some((disc, detail)) = disc_of(path, head.as_slice()) {
        found.kind = ImageKind::Disc;
        found.disc = Some(disc);
        found.detail = detail.to_string();
        return Ok(found);
    }
    if let Some(detail) = other_disc(path, gz, file_size) {
        found.kind = ImageKind::Disc;
        found.disc = Some(DiscSource::Iso);
        found.detail = detail.to_string();
        return Ok(found);
    }
    let (size, container) = if gz {
        (gzip_size(path, file_size).unwrap_or(file_size), "gzip")
    } else {
        decoded_size(path, file_size)
    };
    found.size = size;
    // Size alone made a small MBR or RDB disk a floppy, refusing every hard-disk format (MJB-006).
    let floppy = (64 * 1024..=FLOPPY_MAX).contains(&size) && !has_partition_table(path);
    found.kind = if floppy {
        ImageKind::Floppy
    } else {
        ImageKind::HardDisk
    };
    found.detail = if container.is_empty() {
        format!("raw, {}", size_text(size))
    } else {
        format!("{container}, {}", size_text(size))
    };
    Ok(found)
}

/// A disc's container and what showed it, from the file's first bytes.
fn disc_of(path: &Path, head: &[u8]) -> Option<(DiscSource, &'static str)> {
    if head.starts_with(b"MComprHD") {
        return match chd_kind(path) {
            ChdKind::Cd => Some((DiscSource::CdChd, "CD CHD")),
            ChdKind::Dvd => Some((DiscSource::DvdChd, "DVD CHD")),
            ChdKind::Other => None,
        };
    }
    if is_cue_sheet(path, head) {
        return Some((DiscSource::Cue, "cue sheet"));
    }
    let at = |off: usize, magic: &[u8]| head.get(off..off + magic.len()) == Some(magic);
    if at(0x8001, b"CD001") || at(0x8001, b"BEA01") {
        return Some((DiscSource::Iso, "ISO 9660"));
    }
    if at(0x8009, b"CDROM") {
        return Some((DiscSource::Iso, "High Sierra"));
    }
    None
}

/// A disc with no ISO filesystem (SGI EFS, Mac HFS, Sun UFS): the name says disc, the length is
/// whole CD sectors, and nothing in it is a PC or Amiga hard disk.
fn other_disc(path: &Path, gz: bool, len: u64) -> Option<&'static str> {
    use crate::partition::PartitionTable as T;
    let ext = path.extension()?.to_str()?.to_ascii_lowercase();
    let named = matches!(ext.as_str(), "iso" | "toast");
    if !named || gz || len <= FLOPPY_MAX || len % 2048 != 0 || !container_name(path).is_empty() {
        return None;
    }
    let (mut r, _) = super::open_disk(path).ok()?;
    let hard_disk = matches!(
        T::detect(&mut r),
        Ok(T::Mbr(_) | T::Overlay(_) | T::Pc98(_) | T::Gpt { .. } | T::Rdb(_))
    );
    (!hard_disk).then_some("data disc, not ISO 9660")
}

fn is_cue_sheet(path: &Path, head: &[u8]) -> bool {
    let ext_cue = path
        .extension()
        .and_then(|e| e.to_str())
        .is_some_and(|e| e.eq_ignore_ascii_case("cue"));
    // A cue sheet is a few KB; the size comes from the file, as `head` is capped below it (MJB-022).
    let small = std::fs::metadata(path).is_ok_and(|m| m.len() < 64 * 1024);
    let text = small
        && head
            .iter()
            .all(|&b| b == b'\t' || b == b'\r' || b == b'\n' || (0x20..0x7f).contains(&b));
    let upper = String::from_utf8_lossy(head).to_ascii_uppercase();
    text && (ext_cue || (upper.contains("FILE ") && upper.contains("TRACK ")))
}

#[cfg_attr(not(feature = "chd"), allow(dead_code))]
enum ChdKind {
    Cd,
    Dvd,
    Other,
}

fn chd_kind(path: &Path) -> ChdKind {
    #[cfg(feature = "chd")]
    {
        match crate::rbformats::chd::chd_media(path) {
            Ok(crate::rbformats::chd::ChdMedia::Cd) => ChdKind::Cd,
            Ok(crate::rbformats::chd::ChdMedia::Dvd) => ChdKind::Dvd,
            _ => ChdKind::Other,
        }
    }
    #[cfg(not(feature = "chd"))]
    {
        let _ = path;
        ChdKind::Other
    }
}

/// The disk's size once its container is peeled, and the container's name ("" for a raw image).
fn decoded_size(path: &Path, file_size: u64) -> (u64, &'static str) {
    let container = container_name(path);
    if container.is_empty() {
        return (file_size, "");
    }
    let size = super::open_disk(path).map(|(_, n)| n).unwrap_or(file_size);
    (size, container)
}

fn container_name(path: &Path) -> &'static str {
    use crate::model::source_reader as sr;
    let ext = path
        .extension()
        .and_then(|e| e.to_str())
        .unwrap_or("")
        .to_ascii_lowercase();
    if sr::is_woz_path(path) {
        "WOZ"
    } else if sr::is_moof_path(path) {
        "MOOF"
    } else if sr::is_chd_path(path) {
        "CHD"
    } else if sr::is_flat_floppy_container_path(path) {
        "floppy container"
    } else if dsk_flux::flux::is_flux_file_path(path)
        || dsk_flux::flux::kryoflux::is_stream_path(path)
    {
        "flux capture"
    } else if let Some(name) = mapped_vm_disk(path) {
        // By content: PC-98 and Parallels disks share `.hdd`, and Parallels has `.hds` too.
        name
    } else {
        match ext.as_str() {
            "vhd" => "VHD",
            "vmdk" => "VMDK",
            "qcow2" | "qcow" => "QCOW2",
            "2mg" => "2MG",
            "dc42" | "image" => "DiskCopy 4.2",
            "dsk" if is_dc42(path) => "DiskCopy 4.2",
            "gho" | "ghs" => "Ghost",
            "imz" => "IMZ",
            "zip" => "zip",
            "dmg" => "DMG",
            _ => "",
        }
    }
}

fn mapped_vm_disk(path: &Path) -> Option<&'static str> {
    let head = crate::compat::read_head(path, 512).ok()?;
    if dsk_vm::ewf::looks_like_ewf(&head) {
        return Some("EnCase E01");
    }
    if dsk_vm::aff::looks_like_aff(&head) {
        return Some("AFF");
    }
    let len = std::fs::metadata(path).ok()?.len();
    let mapped = dsk_vm::mapped::MappedKind::detect(&head).map(|k| k.name());
    mapped.or_else(|| dsk_vm::pc98::payload(&head, len).map(|p| p.name))
}

/// DiskCopy 4.2: a Pascal name of at most 63 bytes and the 0x0100 magic at 0x52.
fn is_dc42(path: &Path) -> bool {
    let Ok(head) = crate::compat::read_head(path, 0x54) else {
        return false;
    };
    head.len() >= 0x54 && head[0] <= 63 && head[0x52] == 0x01 && head[0x53] == 0x00
}

/// Whether the decoded image carries a hard-disk table; Sun, NeXT and BSD labels sit on floppies too.
fn has_partition_table(path: &Path) -> bool {
    use crate::partition::PartitionTable as T;
    let Ok((mut r, _)) = super::open_disk(path) else {
        return false;
    };
    matches!(
        T::detect(&mut r),
        Ok(T::Mbr(_) | T::Overlay(_) | T::Pc98(_) | T::Gpt { .. } | T::Rdb(_) | T::Apm(_))
    )
}

/// A gzip stream's size: the trailer when the file is too small to hold 4 GiB, else counted (MJB-007).
fn gzip_size(path: &Path, file_size: u64) -> Option<u64> {
    // Deflate packs at most ~1032:1, so under 4 MiB the modulo-4-GiB ISIZE is exact.
    if file_size > 4 << 20 {
        let f = std::fs::File::open(path).ok()?;
        let mut gz = crate::model::source_reader::gz_members(f);
        return std::io::copy(&mut gz, &mut std::io::sink()).ok();
    }
    let mut f = std::fs::File::open(path).ok()?;
    f.seek(SeekFrom::End(-4)).ok()?;
    let mut b = [0u8; 4];
    f.read_exact(&mut b).ok()?;
    Some(u32::from_le_bytes(b) as u64)
}

/// "720 KB", "1.44 MB", "2.0 GB".
pub fn size_text(bytes: u64) -> String {
    const KB: u64 = 1024;
    if let Some(s) = super::refit::SIZES.iter().find(|s| s.bytes == bytes) {
        return s.label.to_string();
    }
    if bytes >= KB * KB * KB {
        format!("{:.1} GB", bytes as f64 / (KB * KB * KB) as f64)
    } else if bytes >= KB * KB {
        format!("{:.1} MB", bytes as f64 / (KB * KB) as f64)
    } else {
        format!("{} KB", bytes / KB)
    }
}

#[cfg(test)]
mod extension_drift {
    /// Every extension classified here is one the engine opens, so the lists can't drift (MJB-017).
    #[cfg(feature = "optical")]
    #[test]
    fn every_kind_extension_is_a_picker_extension() {
        use crate::model::file_types::{DISK_IMAGE_EXTS, OPTICAL_EXTS};
        let src = include_str!("classify.rs");
        let body = src.split("Some(match ext.as_str() {").nth(1).unwrap();
        let body = body.split("_ => return None").next().unwrap();
        for ext in body.split('"').skip(1).step_by(2) {
            let disc_crate = opticaldiscs::formats::supported_extensions();
            let known = DISK_IMAGE_EXTS
                .iter()
                .chain(OPTICAL_EXTS)
                .chain(disc_crate)
                .any(|e| e.eq_ignore_ascii_case(ext));
            assert!(known, ".{ext} is classified but not in the picker lists");
        }
    }
}
