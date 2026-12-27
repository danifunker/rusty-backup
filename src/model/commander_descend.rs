//! Descending into a wrapper file from a Commander pane — the model-layer
//! logic behind "view the contents of a `.hqx` / `.sit` / nested disk image
//! without extracting it first."
//!
//! A pane row is *descendable* when it's a Mac archive or a disk-image
//! container. Activating it opens the wrapper's contents as a
//! [`Filesystem`](disk_core::filesystem::Filesystem) and pushes a layer onto
//! the pane's [`DirListing`](crate::model::dir_listing::DirListing); copying out
//! then works through the existing generic copy path.
//!
//! This module is GUI-free: classification (cheap, by name), byte
//! materialization (so path-based openers work on bytes pulled from a parent
//! layer), and opening an archive or a chosen image partition. The pane
//! orchestrates and owns the temp-file lifetimes.

use std::path::{Path, PathBuf};

use anyhow::{Context, Result};

use crate::fs::archive_fs::ArchiveFilesystem;
use crate::model::commander_source;
use crate::model::file_types::{DISK_IMAGE_EXTS, MAC_ARCHIVE_EXTS};
use crate::partition::PartitionInfo;
use disk_core::entry::FileEntry;
use disk_core::filesystem::Filesystem;

/// What kind of wrapper a descendable row is.
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub enum DescendKind {
    /// A classic-Mac archive (StuffIt / Compact Pro / MacBinary / BinHex) or a
    /// host archive (ZIP / tar).
    Archive,
    /// A disk-image container (DiskCopy 4.2, 2MG, raw, CHD, …).
    DiskImage,
    /// An optical disc image (ISO 9660, bin/cue, MDF/MDS, NRG, CCD).
    Optical,
}

/// Extensions that name an optical disc image we can browse via `opticaldiscs`.
/// `.mds` / `.cue` are the descriptors of two-file formats whose data file sits
/// alongside; the rest are self-contained.
const OPTICAL_EXTS: &[&str] = &[
    "iso", "cue", "mdf", "mds", "nrg", "ccd", "cdr", "toast", // Video-game console
    // discs opticaldiscs 0.8 browses: Dreamcast GD-ROM + GameCube/Wii containers.
    "gdi", "gcm", "rvz", "wbfs", "ciso", "gcz", "wia", "tgc", "nfs",
];

/// Classify a filename as descendable, by extension only (no I/O). The actual
/// open confirms by content; this just decides whether to offer the affordance.
/// Mac-archive extensions win over disk-image ones (a `.sit.hqx` is an archive).
/// A ZIP or tar-family name: it browses its files rather than being taken for a zip-wrapped disk image.
pub fn is_host_archive_name(name: &str) -> bool {
    let lower = name.to_ascii_lowercase();
    [".zip", ".tar", ".tgz", ".tar.gz", ".tar.zst"]
        .iter()
        .any(|e| lower.ends_with(e))
}

pub fn classify(name: &str) -> Option<DescendKind> {
    let lower = name.to_ascii_lowercase();
    // Checked before the disk-image extensions.
    if is_host_archive_name(name) {
        return Some(DescendKind::Archive);
    }
    let ext = name.rsplit_once('.').map(|(_, e)| e)?;
    if MAC_ARCHIVE_EXTS.iter().any(|a| a.eq_ignore_ascii_case(ext)) || lower.ends_with(".bin") {
        return Some(DescendKind::Archive);
    }
    // Optical before disk-image: `.iso` lives in both sets, but an ISO is an
    // optical filesystem, not a partitioned disk.
    if OPTICAL_EXTS.iter().any(|a| a.eq_ignore_ascii_case(ext)) {
        return Some(DescendKind::Optical);
    }
    if DISK_IMAGE_EXTS.iter().any(|a| a.eq_ignore_ascii_case(ext)) {
        return Some(DescendKind::DiskImage);
    }
    // QDOS (Unisys ICON) DOS disks stored inside QNX 2; kept out of DISK_IMAGE_EXTS so the OS never associates them.
    if ["ph", "pf"].iter().any(|a| a.eq_ignore_ascii_case(ext)) {
        return Some(DescendKind::DiskImage);
    }
    None
}

/// Classify a `FileEntry` as descendable. Tries the filename first, then falls
/// back to the Mac Finder type code — so a disk image with an unusual name
/// (e.g. `MacBottom MFS.image`, type `dImg`) is still recognized. Entries from a
/// Mac archive / HFS volume carry a type code; host files generally don't, so
/// they rely on the extension.
pub fn classify_entry(entry: &FileEntry) -> Option<DescendKind> {
    if let Some(kind) = classify(&entry.name) {
        return Some(kind);
    }
    if entry.type_code.is_some_and(|tc| is_disk_image_ostype(&tc)) {
        return Some(DescendKind::DiskImage);
    }
    None
}

/// True for a Mac OSType that denotes a disk image: `dImg`/`dimg` (Disk Copy),
/// and the NDIF read-only/read-write types.
fn is_disk_image_ostype(tc: &[u8; 4]) -> bool {
    matches!(
        tc,
        b"dImg" | b"dimg" | b"rohd" | b"rdxw" | b"rwhd" | b"rkhd" | b"DDim"
    )
}

/// Write `bytes` to a fresh temp file named `file_name`, returning the guard
/// (which must outlive any `Filesystem` opened on the path) and the path. Used
/// when the descendable file lives *inside* a parent layer (archive / image),
/// so its bytes must hit disk before a path-based opener can read it. Files on
/// the host filesystem skip this and open in place.
pub fn materialize(bytes: &[u8], file_name: &str) -> Result<(tempfile::TempDir, PathBuf)> {
    let dir = tempfile::Builder::new()
        .prefix("rb-descend-")
        .tempdir()
        .context("create descend temp dir")?;
    // Keep the original name so extension-based detection still works.
    let safe = sanitize_temp_name(file_name);
    let path = dir.path().join(safe);
    std::fs::write(&path, bytes).with_context(|| format!("write {}", path.display()))?;
    Ok((dir, path))
}

/// Like [`materialize`], but `fill` streams the content into the temp file so it never sits in RAM.
pub fn materialize_streamed(
    file_name: &str,
    fill: impl FnOnce(&mut std::fs::File) -> Result<()>,
) -> Result<(tempfile::TempDir, PathBuf)> {
    let dir = tempfile::Builder::new()
        .prefix("rb-descend-")
        .tempdir()
        .context("create descend temp dir")?;
    let path = dir.path().join(sanitize_temp_name(file_name));
    let mut file =
        std::fs::File::create(&path).with_context(|| format!("create {}", path.display()))?;
    fill(&mut file)?;
    Ok((dir, path))
}

/// Reduce a name to something safe as a single temp-file component while
/// preserving the extension (which drives content routing).
fn sanitize_temp_name(name: &str) -> String {
    super::host_component(name, "descend.bin")
}

/// Open an archive file (by path) as a read-only filesystem. `label` is the
/// wrapper's display name for the breadcrumb / volume label.
pub fn open_archive(path: &Path, label: Option<String>) -> Result<Box<dyn Filesystem>> {
    let name = path
        .file_name()
        .and_then(|n| n.to_str())
        .unwrap_or_default();
    // ZIP and tar open by path so a large one is indexed rather than read into memory.
    let mut head = [0u8; 512];
    let n = std::fs::File::open(path)
        .and_then(|mut f| std::io::Read::read(&mut f, &mut head))
        .with_context(|| format!("read {}", path.display()))?;
    if is_zip_or_tar(&head[..n], name) {
        let fs = fs_tar::mem_archive::open_path(path, label)
            .map_err(|e| anyhow::anyhow!("open archive '{name}': {e}"))?;
        return Ok(Box::new(fs));
    }
    // A Mac archive is read in place too: headers where they sit, forks when opened (ARC-010).
    let fs = ArchiveFilesystem::open_path_labeled(path, label)
        .map_err(|e| anyhow::anyhow!("open archive '{name}': {e}"))?;
    Ok(Box::new(fs))
}

/// Whether `head` / `file_name` name a ZIP or tar (plain, gzip or zstd) rather than a Mac archive.
fn is_zip_or_tar(head: &[u8], file_name: &str) -> bool {
    let lower = file_name.to_ascii_lowercase();
    head.starts_with(b"PK\x03\x04")
        || head.starts_with(b"PK\x05\x06")
        || lower.ends_with(".zip")
        || lower.ends_with(".tar")
        || lower.ends_with(".tgz")
        || lower.ends_with(".tar.gz")
        || lower.ends_with(".tar.zst")
        || looks_like_tar(head)
}

/// Open archive bytes as a read-only filesystem, routing by content + name to
/// the right reader: ZIP and tar (plain / `.tgz` / `.tar.gz` / `.tar.zst`) via
/// [`fs_tar::mem_archive`], otherwise a classic-Mac archive (StuffIt /
/// Compact Pro / MacBinary / BinHex) via [`ArchiveFilesystem`].
pub fn open_archive_bytes(
    bytes: Vec<u8>,
    file_name: &str,
    label: Option<String>,
) -> Result<Box<dyn Filesystem>> {
    use fs_tar::mem_archive;
    let lower = file_name.to_ascii_lowercase();

    if bytes.starts_with(b"PK\x03\x04")
        || bytes.starts_with(b"PK\x05\x06")
        || lower.ends_with(".zip")
    {
        let fs = mem_archive::open_zip(&bytes, label)
            .map_err(|e| anyhow::anyhow!("open zip '{file_name}': {e}"))?;
        return Ok(Box::new(fs));
    }
    if lower.ends_with(".tar")
        || lower.ends_with(".tgz")
        || lower.ends_with(".tar.gz")
        || lower.ends_with(".tar.zst")
        || looks_like_tar(&bytes)
    {
        let fs = mem_archive::open_tar(bytes, label)
            .map_err(|e| anyhow::anyhow!("open tar '{file_name}': {e}"))?;
        return Ok(Box::new(fs));
    }
    let fs = ArchiveFilesystem::open_bytes(bytes, label)
        .map_err(|e| anyhow::anyhow!("open archive '{file_name}': {e}"))?;
    Ok(Box::new(fs))
}

/// A plain (uncompressed) tar has the `ustar` magic at byte 257.
fn looks_like_tar(bytes: &[u8]) -> bool {
    bytes.len() >= 262 && &bytes[257..262] == b"ustar"
}

/// The browsable partitions of a nested disk image at `path`, paired with their
/// index in the raw partition table (so the picker can label and re-resolve
/// them). Non-filesystem entries (driver / map / EFI partitions, extended
/// containers) are filtered out.
pub fn browsable_partitions(path: &Path) -> Result<Vec<(usize, PartitionInfo)>> {
    let parts = commander_source::probe_partitions(path)?;
    Ok(parts
        .into_iter()
        .enumerate()
        .filter(|(_, p)| {
            !p.is_extended_container
                && crate::fs::partition_is_browsable(
                    p.partition_type_byte,
                    p.partition_type_string.as_deref(),
                    &p.type_name,
                )
        })
        .collect())
}

/// Open one partition of a nested disk image as a read-only filesystem
/// (synchronous — nested images pulled out of an archive are small).
pub fn open_image_partition(path: &Path, part: &PartitionInfo) -> Result<Box<dyn Filesystem>> {
    commander_source::session_for(path, part)
        .open()
        .map_err(|e| anyhow::anyhow!("open partition {}: {e}", part.type_name))
}

/// Open an optical disc image (ISO 9660 / bin-cue / MDF-MDS / NRG / CCD) as a
/// read-only filesystem. For two-file formats (bin/cue, mdf/mds) the sibling
/// data file must sit next to `path`.
#[cfg(feature = "optical")]
pub fn open_optical(path: &Path, label: Option<String>) -> Result<Box<dyn Filesystem>> {
    // A disc whose first track is a BeOS volume reads through rusty-backup's own BFS.
    if let Ok(info) = opticaldiscs::detect::DiscImageInfo::open(path) {
        if info.filesystem == opticaldiscs::formats::FilesystemType::Bfs {
            use crate::model::optical_tracks::{
                choice_track, open_bfs_track, track_bytes, OpticalChoice,
            };
            if let Some(track) = choice_track(&info, OpticalChoice::Primary) {
                return open_bfs_track(&info, track, track_bytes(&info, track));
            }
        }
    }
    let fs = crate::fs::optical_fs::OpticalFilesystem::open(path, label).map_err(|e| {
        // NKit-scrubbed GC/Wii images identify as a normal disc but can't be
        // reconstructed by `nod`; give the user an actionable message.
        crate::model::optical_hint::with_nkit_hint(
            anyhow::anyhow!("open optical image {}: {e}", path.display()),
            path,
        )
    })?;
    Ok(Box::new(fs))
}

/// Stub for builds without the `optical` feature.
#[cfg(not(feature = "optical"))]
pub fn open_optical(_path: &Path, _label: Option<String>) -> Result<Box<dyn Filesystem>> {
    anyhow::bail!("this build was compiled without optical-disc support")
}

/// One selectable filesystem on an optical disc image: the primary volume
/// (usually ISO 9660) or a co-resident hybrid Mac (HFS/HFS+) side.
#[derive(Clone, Debug, PartialEq, Eq)]
pub struct OpticalFsChoice {
    /// Display label for the pane's filesystem picker (e.g. `RETRO (ISO 9660)`).
    pub label: String,
    /// `None` = the primary; `Some(i)` = `hybrid_filesystems[i]`, then boot areas past them.
    pub hybrid_index: Option<usize>,
}

/// A disc image file, or the disc in a drive (`physical`, read through the device-backed reader).
#[derive(Debug, Clone, PartialEq, Eq)]
pub struct DiscSource {
    pub path: PathBuf,
    pub physical: bool,
}

/// The picker names of opticaldiscs `FilesystemType` debug tokens.
pub const OPTICAL_FS_NAMES: &[(&str, &str)] = &[
    ("Iso9660", "ISO 9660"),
    ("HighSierra", "High Sierra"),
    ("Hfs", "HFS (Mac)"),
    ("HfsPlus", "HFS+ (Mac)"),
    ("Efs", "IRIX EFS"),
    ("Bfs", "BFS (BeOS)"),
];

/// Turn an opticaldiscs `FilesystemType` debug token + optional volume label
/// into a friendly picker label. Only the optical build enumerates filesystems.
#[cfg(feature = "optical")]
fn optical_fs_label(ty: &str, label: Option<&str>) -> String {
    let nice = OPTICAL_FS_NAMES
        .iter()
        .find(|(t, _)| *t == ty)
        .map(|(_, n)| *n)
        .unwrap_or(ty);
    match label {
        Some(l) if !l.trim().is_empty() => format!("{l} ({nice})"),
        _ => nice.to_string(),
    }
}

/// Enumerate the browsable filesystems of the optical disc image at `path`: the
/// primary volume plus any hybrid Mac side. Returns an empty vec when `path`
/// isn't an optical disc image we can open (so the caller falls back to the
/// partition-table path). This is what lets the Commander pane's picker offer
/// **both** the ISO 9660 and the HFS side of a hybrid Mac/PC disc.
#[cfg(feature = "optical")]
pub fn optical_filesystems(path: &Path) -> Vec<OpticalFsChoice> {
    use opticaldiscs::detect::DiscImageInfo;
    let Ok(info) = DiscImageInfo::open(path) else {
        return Vec::new();
    };
    let areas = crate::optical::boot_area::detect(path);
    let labels = optical_choice_labels(&info, areas.as_slice());
    let hybrid = |i: usize| if i == 0 { None } else { Some(i - 1) };
    labels
        .into_iter()
        .enumerate()
        .map(|(i, label)| OpticalFsChoice {
            label,
            hybrid_index: hybrid(i),
        })
        .collect()
}

/// The picker labels of a disc: its primary filesystem, the hybrid sides, the later data tracks,
/// then the boot areas.
#[cfg(feature = "optical")]
pub fn optical_choice_labels(
    info: &opticaldiscs::detect::DiscImageInfo,
    areas: &[crate::optical::boot_area::BootArea],
) -> Vec<String> {
    let primary = format!("{:?}", info.filesystem);
    let mut labels = vec![optical_fs_label(
        primary.as_str(),
        info.volume_label.as_deref(),
    )];
    for h in &info.hybrid_filesystems {
        let ty = format!("{:?}", h.filesystem);
        labels.push(optical_fs_label(ty.as_str(), h.volume_label.as_deref()));
    }
    for t in &info.track_filesystems {
        let ty = format!("{:?}", t.filesystem);
        let name = optical_fs_label(ty.as_str(), t.volume_label.as_deref());
        labels.push(format!("Track {}: {name}", t.track));
    }
    labels.extend(areas.iter().map(|a| a.label.clone()));
    labels
}

/// Stub for builds without the `optical` feature.
#[cfg(not(feature = "optical"))]
pub fn optical_filesystems(_path: &Path) -> Vec<OpticalFsChoice> {
    Vec::new()
}

/// Open the hybrid Mac side (HFS / HFS+) at `hybrid_filesystems[index]` of a
/// hybrid Mac/PC optical disc image as a read-only filesystem. The primary
/// (usually ISO 9660) is reached via [`open_optical`]; this reaches the
/// co-resident Apple volume that the primary hides.
#[cfg(feature = "optical")]
pub fn open_optical_hybrid(
    path: &Path,
    index: usize,
    label: Option<String>,
) -> Result<Box<dyn Filesystem>> {
    use opticaldiscs::browse::open_hybrid_filesystem;
    use opticaldiscs::detect::DiscImageInfo;
    let info = DiscImageInfo::open(path)
        .map_err(|e| anyhow::anyhow!("open disc image {}: {e:#}", path.display()))?;
    // Past the hybrid sides come the later data tracks, then the boot areas.
    let past = index.checked_sub(info.hybrid_filesystems.len());
    if let Some(t) = past.and_then(|i| info.track_filesystems.get(i)) {
        let bytes = crate::model::optical_tracks::track_bytes(&info, t.track);
        if t.filesystem == opticaldiscs::formats::FilesystemType::Bfs {
            return crate::model::optical_tracks::open_bfs_track(&info, t.track, bytes);
        }
        let reader = info
            .open_track_reader(t.track)
            .map_err(|e| anyhow::anyhow!("open track {}: {e}", t.track))?;
        let inner = opticaldiscs::browse::open_filesystem_from_reader(reader, t.filesystem)
            .map_err(|e| anyhow::anyhow!("open track {}: {e}", t.track))?;
        let fs = crate::fs::optical_fs::OpticalFilesystem::from_inner(
            inner,
            format!("{:?}", t.filesystem),
            label,
        )
        .map_err(|e| anyhow::anyhow!("wrap track {}: {e}", t.track))?;
        return Ok(Box::new(fs));
    }
    if let Some(area) = past
        .and_then(|i| i.checked_sub(info.track_filesystems.len()))
        .and_then(|i| crate::optical::boot_area::detect(path).into_iter().nth(i))
    {
        let inner = crate::optical::boot_area::open(path, &area)
            .map_err(|e| anyhow::anyhow!("open boot area: {e}"))?;
        let fs = crate::fs::optical_fs::OpticalFilesystem::from_inner(
            inner,
            area.label.clone(),
            label.or(Some(area.label)),
        )
        .map_err(|e| anyhow::anyhow!("wrap boot area: {e}"))?;
        return Ok(Box::new(fs));
    }
    let ty = info
        .hybrid_filesystems
        .get(index)
        .map(|h| h.filesystem)
        .ok_or_else(|| anyhow::anyhow!("no hybrid filesystem #{index} on this disc"))?;
    let inner = open_hybrid_filesystem(&info, index)
        .map_err(|e| anyhow::anyhow!("open hybrid filesystem: {e}"))?;
    let fs = crate::fs::optical_fs::OpticalFilesystem::from_inner(inner, format!("{ty:?}"), label)
        .map_err(|e| anyhow::anyhow!("wrap hybrid filesystem: {e}"))?;
    Ok(Box::new(fs))
}

/// Stub for builds without the `optical` feature.
#[cfg(not(feature = "optical"))]
pub fn open_optical_hybrid(
    _path: &Path,
    _index: usize,
    _label: Option<String>,
) -> Result<Box<dyn Filesystem>> {
    anyhow::bail!("this build was compiled without optical-disc support")
}

/// Open an optical disc image as a Commander in-pane mount, plus the recipe to
/// reopen it fresh on a worker thread. A disc with a single filesystem opens
/// that one directly (a plain [`OpticalFilesystem`](crate::fs::optical_fs)); a
/// hybrid Mac/PC disc with more than one opens as a
/// [`MultiVolumeFilesystem`](crate::model::multi_volume_fs) whose root lists
/// each filesystem as a node to descend into. For two-file formats (bin/cue,
/// mdf/mds) the sibling data file must sit next to `path`.
#[cfg(feature = "optical")]
pub fn open_optical_mount(
    path: PathBuf,
    label: Option<String>,
) -> Result<(Box<dyn Filesystem>, ReopenRecipe)> {
    use crate::model::multi_volume_fs::MultiVolumeFilesystem;
    let choices = optical_filesystems(&path);
    if choices.len() > 1 {
        let fs = MultiVolumeFilesystem::optical_from_choices(&path, choices, label.clone());
        Ok((Box::new(fs), ReopenRecipe::OpticalMulti { path, label }))
    } else {
        let fs = open_optical(&path, label.clone())?;
        Ok((fs, ReopenRecipe::Optical { path, label }))
    }
}

/// Stub for builds without the `optical` feature.
#[cfg(not(feature = "optical"))]
pub fn open_optical_mount(
    _path: PathBuf,
    _label: Option<String>,
) -> Result<(Box<dyn Filesystem>, ReopenRecipe)> {
    anyhow::bail!("this build was compiled without optical-disc support")
}

/// Open a partitioned disk image as a Commander in-pane mount, plus the recipe
/// to reopen it fresh on a worker thread. An image with a single browsable
/// partition opens that one directly; one with several opens as a
/// [`MultiVolumeFilesystem`](crate::model::multi_volume_fs) whose root lists
/// each partition as a node to descend into.
pub fn open_diskimage_mount(path: PathBuf) -> Result<(Box<dyn Filesystem>, ReopenRecipe)> {
    use crate::model::multi_volume_fs::MultiVolumeFilesystem;
    let parts = browsable_partitions(&path)?;
    match parts.len() {
        0 => anyhow::bail!("'{}' has no browsable volumes", path.display()),
        1 => {
            let fs = open_image_partition(&path, &parts[0].1)?;
            Ok((fs, ReopenRecipe::DiskImage { path }))
        }
        _ => {
            let fs = MultiVolumeFilesystem::disk_image_from_parts(&path, parts);
            Ok((Box::new(fs), ReopenRecipe::DiskImageMulti { path }))
        }
    }
}

/// A recipe to reopen a browsable source *fresh* on a worker thread — for
/// sources that have no reusable [`BrowseSession`](crate::model::browse_session::BrowseSession)
/// (a Mac archive opened in-pane, or an inline-expanded disk-image / optical
/// wrapper mount). Cloning is cheap (paths + a label); each `open()` builds an
/// independent filesystem, so a copy / checksum worker never touches the pane's
/// live handle.
///
/// The referenced path must outlive the recipe: for a wrapper mount that is the
/// materialized temp file the mount keeps alive; for a top-level archive it is
/// the real source file on disk.
#[derive(Clone)]
pub enum ReopenRecipe {
    /// Reopen a Mac / host archive by file path.
    Archive {
        path: PathBuf,
        label: Option<String>,
    },
    /// Reopen an archive held in memory (an archive expanded from inside another source).
    ArchiveBytes {
        bytes: std::sync::Arc<Vec<u8>>,
        file_name: String,
        label: Option<String>,
    },
    /// Reopen a disk-image container's first browsable volume by path.
    DiskImage { path: PathBuf },
    /// Reopen a multi-partition disk image as a [`MultiVolumeFilesystem`]
    /// (`crate::model::multi_volume_fs`) presenting each browsable partition as a
    /// root node.
    DiskImageMulti { path: PathBuf },
    /// Reopen an optical disc image by path.
    Optical {
        path: PathBuf,
        label: Option<String>,
    },
    /// Reopen the hybrid Mac (HFS/HFS+) side of a hybrid optical disc image.
    OpticalHybrid {
        path: PathBuf,
        index: usize,
        label: Option<String>,
    },
    /// Reopen a hybrid optical disc as a [`MultiVolumeFilesystem`]
    /// (`crate::model::multi_volume_fs`) presenting each filesystem as a root
    /// node.
    OpticalMulti {
        path: PathBuf,
        label: Option<String>,
    },
    /// Reopen the chosen filesystem of a browser pane's disc source (an image file or a drive).
    #[cfg(feature = "optical")]
    Disc(Box<crate::model::optical_browse::DiscChoice>),
}

impl ReopenRecipe {
    /// Open a fresh owned filesystem from this recipe (called on the worker).
    pub fn open(&self) -> Result<Box<dyn Filesystem>> {
        match self {
            ReopenRecipe::Archive { path, label } => open_archive(path, label.clone()),
            ReopenRecipe::ArchiveBytes {
                bytes,
                file_name,
                label,
            } => open_archive_bytes(bytes.as_ref().clone(), file_name, label.clone()),
            ReopenRecipe::DiskImage { path } => {
                let parts = browsable_partitions(path)?;
                let (_, first) = parts.first().ok_or_else(|| {
                    anyhow::anyhow!("'{}' has no browsable volumes", path.display())
                })?;
                open_image_partition(path, first)
            }
            ReopenRecipe::DiskImageMulti { path } => Ok(Box::new(
                crate::model::multi_volume_fs::MultiVolumeFilesystem::disk_image(path)?,
            )),
            ReopenRecipe::Optical { path, label } => open_optical(path, label.clone()),
            ReopenRecipe::OpticalHybrid { path, index, label } => {
                open_optical_hybrid(path, *index, label.clone())
            }
            #[cfg(feature = "optical")]
            ReopenRecipe::Disc(disc) => disc.filesystem().map_err(|e| anyhow::anyhow!(e)),
            ReopenRecipe::OpticalMulti { path, label } => {
                #[cfg(feature = "optical")]
                {
                    Ok(Box::new(
                        crate::model::multi_volume_fs::MultiVolumeFilesystem::optical(
                            path,
                            label.clone(),
                        ),
                    ))
                }
                #[cfg(not(feature = "optical"))]
                {
                    let _ = (path, label);
                    anyhow::bail!("this build was compiled without optical-disc support")
                }
            }
        }
    }
}

/// Test-only: build a raw disk image with an MBR at sector 0 pointing at two
/// FAT12 partitions, each holding one file (`ONE.TXT` / `TWO.TXT`). This is the
/// minimal multi-partition image the "partitions as root nodes" path is built
/// for; shared by the `commander_descend` and `wrapper_tree` tests.
#[cfg(test)]
pub(crate) fn build_two_partition_fat_image() -> (tempfile::TempDir, PathBuf) {
    use crate::fs::open_editable_filesystem;
    use disk_core::filesystem::CreateFileOptions;
    use fs_pc::fat;
    use std::fs::OpenOptions;

    fn set_entry(img: &mut [u8], i: usize, start: usize, p_size: usize) {
        let o = 446 + i * 16;
        img[o + 4] = 0x01; // FAT12
        img[o + 8..o + 12].copy_from_slice(&((start / 512) as u32).to_le_bytes());
        img[o + 12..o + 16].copy_from_slice(&((p_size / 512) as u32).to_le_bytes());
    }

    let p1_off: usize = 1024 * 1024;
    let p_size: usize = 2 * 1024 * 1024;
    let p2_off: usize = p1_off + p_size;
    let total = p2_off + p_size;

    let mut img = vec![0u8; total];
    img[510] = 0x55;
    img[511] = 0xAA;
    set_entry(&mut img, 0, p1_off, p_size);
    set_entry(&mut img, 1, p2_off, p_size);

    let fat1 = fat::create_blank_fat(p_size as u64, Some("ONE")).unwrap();
    img[p1_off..p1_off + fat1.len()].copy_from_slice(&fat1);
    let fat2 = fat::create_blank_fat(p_size as u64, Some("TWO")).unwrap();
    img[p2_off..p2_off + fat2.len()].copy_from_slice(&fat2);

    let dir = tempfile::tempdir().unwrap();
    let path = dir.path().join("twopart.img");
    std::fs::write(&path, &img).unwrap();

    for (off, name, data) in [
        (p1_off, "ONE.TXT", &b"one"[..]),
        (p2_off, "TWO.TXT", &b"two"[..]),
    ] {
        let f = OpenOptions::new()
            .read(true)
            .write(true)
            .open(&path)
            .unwrap();
        let mut efs = open_editable_filesystem(f, off as u64, 0x01, None).unwrap();
        let root = efs.root().unwrap();
        let mut d = data;
        efs.create_file(
            &root,
            name,
            &mut d,
            data.len() as u64,
            &CreateFileOptions::default(),
        )
        .unwrap();
        efs.sync_metadata().unwrap();
    }

    (dir, path)
}

#[cfg(test)]
mod tests {
    use super::*;

    #[test]
    fn classify_routes_by_extension() {
        assert_eq!(classify("Game.sit"), Some(DescendKind::Archive));
        assert_eq!(classify("Game.sit.hqx"), Some(DescendKind::Archive));
        assert_eq!(classify("Tool.bin"), Some(DescendKind::Archive));
        assert_eq!(classify("Disk.dc42"), Some(DescendKind::DiskImage));
        assert_eq!(classify("Disk.2mg"), Some(DescendKind::DiskImage));
        assert_eq!(classify("work.ph"), Some(DescendKind::DiskImage));
        assert_eq!(classify("notes.txt"), None);
        assert_eq!(classify("noext"), None);
        // Host archives (browse files), including `.zip` which must win over the
        // disk-image-extension routing.
        assert_eq!(classify("Stuff.zip"), Some(DescendKind::Archive));
        assert_eq!(classify("src.tar"), Some(DescendKind::Archive));
        assert_eq!(classify("backup.tgz"), Some(DescendKind::Archive));
        assert_eq!(classify("backup.tar.gz"), Some(DescendKind::Archive));
        assert_eq!(classify("backup.tar.zst"), Some(DescendKind::Archive));
    }

    /// A hybrid Mac/PC disc must expose BOTH filesystems (ISO 9660 primary +
    /// the HFS/HFS+ Mac side), each openable via the helper the Commander pane's
    /// picker uses. This is the fix for "opening a hybrid CD only shows one side
    /// in the pulldown": before, only the APM Apple_HFS partition surfaced.
    #[cfg(feature = "optical")]
    #[test]
    fn hybrid_disc_lists_and_opens_both_filesystems() {
        use std::io::{Cursor, Read};

        // Decompress the committed hybrid fixture (ISO 9660 + HFS+ sides).
        let compressed = std::fs::read("tests/fixtures/optical/hybrid_rsrc.iso.zst")
            .expect("read hybrid fixture");
        let mut dec = zstd::stream::read::Decoder::new(Cursor::new(compressed)).unwrap();
        let mut iso = Vec::new();
        dec.read_to_end(&mut iso).unwrap();
        let dir = tempfile::tempdir().unwrap();
        let path = dir.path().join("disc.iso");
        std::fs::write(&path, &iso).unwrap();

        let choices = optical_filesystems(&path);
        assert_eq!(choices.len(), 2, "hybrid disc should list two filesystems");
        // The primary is the ISO 9660 side; the second is the hybrid Mac side.
        assert_eq!(choices[0].hybrid_index, None);
        assert!(
            choices[0].label.contains("ISO 9660"),
            "got {:?}",
            choices[0].label
        );
        assert_eq!(choices[1].hybrid_index, Some(0));
        assert!(
            choices[1].label.contains("HFS"),
            "got {:?}",
            choices[1].label
        );

        // Both sides open and list a non-empty root through the pane's helpers.
        for c in &choices {
            let mut fs = match c.hybrid_index {
                None => open_optical(&path, None),
                Some(h) => open_optical_hybrid(&path, h, None),
            }
            .unwrap_or_else(|e| panic!("open {}: {e}", c.label));
            let root = fs.root().unwrap();
            let kids = fs.list_directory(&root).unwrap();
            assert!(!kids.is_empty(), "{} root should list entries", c.label);
        }
    }

    #[test]
    fn classify_entry_uses_type_code_for_odd_names() {
        // A Disk Copy image with a non-image extension is recognized by its
        // Finder type code ('dImg'), not its name.
        let mut e = FileEntry::new_file("MacBottom MFS.image".into(), "/x".into(), 0, 0);
        assert_eq!(classify(&e.name), None);
        e.type_code = Some(*b"dImg");
        assert_eq!(classify_entry(&e), Some(DescendKind::DiskImage));
        // NDIF type code too.
        e.type_code = Some(*b"rohd");
        assert_eq!(classify_entry(&e), Some(DescendKind::DiskImage));
        // A plain text file stays non-descendable.
        e.type_code = Some(*b"TEXT");
        assert_eq!(classify_entry(&e), None);
    }

    #[test]
    fn materialize_then_open_archive_round_trips() {
        use arc_mac::stuffit::{build_archive_tree, StuffItInput, StuffItInputNode, WriteMethod};
        let tree = vec![StuffItInputNode::File(StuffItInput {
            name: "hi.txt".into(),
            type_code: *b"TEXT",
            creator_code: *b"ttxt",
            finder_flags: 0,
            create_date: 0,
            mod_date: 0,
            data_fork: b"payload".to_vec(),
            resource_fork: Vec::new(),
        })];
        let bytes = build_archive_tree(&tree, WriteMethod::Store).unwrap();

        let (_guard, path) = materialize(&bytes, "inner.sit").unwrap();
        assert_eq!(path.extension().unwrap(), "sit");
        let mut fs = open_archive(&path, Some("inner.sit".into())).unwrap();
        let root = fs.root().unwrap();
        let kids = fs.list_directory(&root).unwrap();
        assert_eq!(kids.len(), 1);
        assert_eq!(kids[0].name, "hi.txt");
    }

    /// A `ReopenRecipe::Archive` reopens the same archive fresh each call — the
    /// property a copy / checksum worker relies on (independent handle, no touch
    /// of the pane's live fs).
    #[test]
    fn reopen_recipe_reopens_archive_by_path_repeatedly() {
        use arc_mac::stuffit::{build_archive_tree, StuffItInput, StuffItInputNode, WriteMethod};
        let tree = vec![StuffItInputNode::File(StuffItInput {
            name: "hi.txt".into(),
            type_code: *b"TEXT",
            creator_code: *b"ttxt",
            finder_flags: 0,
            create_date: 0,
            mod_date: 0,
            data_fork: b"payload".to_vec(),
            resource_fork: Vec::new(),
        })];
        let bytes = build_archive_tree(&tree, WriteMethod::Store).unwrap();
        let dir = tempfile::tempdir().unwrap();
        let path = dir.path().join("a.sit");
        std::fs::write(&path, &bytes).unwrap();

        let recipe = ReopenRecipe::Archive {
            path: path.clone(),
            label: Some("a.sit".into()),
        };
        for _ in 0..2 {
            let mut fs = recipe.open().unwrap();
            let root = fs.root().unwrap();
            let kids = fs.list_directory(&root).unwrap();
            assert_eq!(kids.len(), 1);
            assert_eq!(kids[0].name, "hi.txt");
        }
    }

    /// A `ReopenRecipe::DiskImage` reopens a nested disk image's first volume by
    /// path — the inline-`+`-expanded CD-ROM / hard-disk-image copy path.
    #[test]
    fn reopen_recipe_reopens_disk_image_by_path() {
        use crate::fs::open_editable_filesystem;
        use disk_core::filesystem::CreateFileOptions;
        use fs_pc::fat;

        let dir = tempfile::tempdir().unwrap();
        let img = dir.path().join("disk.img");
        std::fs::write(
            &img,
            fat::create_blank_fat(2 * 1024 * 1024, Some("VOL")).unwrap(),
        )
        .unwrap();
        {
            let f = std::fs::OpenOptions::new()
                .read(true)
                .write(true)
                .open(&img)
                .unwrap();
            let mut efs = open_editable_filesystem(f, 0, 0x01, None).unwrap();
            let root = efs.root().unwrap();
            let mut d = &b"hello"[..];
            efs.create_file(&root, "HELLO.TXT", &mut d, 5, &CreateFileOptions::default())
                .unwrap();
            efs.sync_metadata().unwrap();
        }

        let recipe = ReopenRecipe::DiskImage { path: img.clone() };
        let mut fs = recipe.open().expect("reopen nested disk image");
        let root = fs.root().unwrap();
        let kids = fs.list_directory(&root).unwrap();
        assert!(
            kids.iter()
                .any(|e| e.name.eq_ignore_ascii_case("HELLO.TXT")),
            "reopened volume lists its file: {:?}",
            kids.iter().map(|e| &e.name).collect::<Vec<_>>()
        );
    }

    /// A multi-partition image mounts as a `MultiVolumeFilesystem`: its root
    /// lists one node per browsable partition, and each descends into the right
    /// partition's files. This is the disk-image half of "volumes as root
    /// nodes".
    #[test]
    fn diskimage_mount_multi_lists_partitions_as_root_nodes() {
        let (_guard, path) = build_two_partition_fat_image();
        let (mut fs, recipe) = open_diskimage_mount(path.clone()).unwrap();
        assert!(
            matches!(recipe, ReopenRecipe::DiskImageMulti { .. }),
            "a multi-partition image should reopen as DiskImageMulti"
        );

        let root = fs.root().unwrap();
        let vols = fs.list_directory(&root).unwrap();
        assert_eq!(vols.len(), 2, "two browsable partitions => two root nodes");
        assert!(vols.iter().all(|v| v.is_directory()));

        let k0 = fs.list_directory(&vols[0]).unwrap();
        let one = k0
            .iter()
            .find(|e| e.name.eq_ignore_ascii_case("ONE.TXT"))
            .expect("partition 1 lists ONE.TXT");
        assert!(one.path.starts_with("/0/"));
        assert_eq!(fs.read_file(one, usize::MAX).unwrap(), b"one");

        let k1 = fs.list_directory(&vols[1]).unwrap();
        let two = k1
            .iter()
            .find(|e| e.name.eq_ignore_ascii_case("TWO.TXT"))
            .expect("partition 2 lists TWO.TXT");
        assert_eq!(fs.read_file(two, usize::MAX).unwrap(), b"two");

        // A worker rebuilds it from the recipe and reads a captured deep entry.
        let mut fresh = recipe.open().unwrap();
        assert_eq!(fresh.read_file(two, usize::MAX).unwrap(), b"two");
    }

    /// A single-partition (superfloppy) image opens straight into its one volume
    /// — no root-node layer — so ordinary single-volume browsing is unchanged.
    #[test]
    fn diskimage_mount_single_opens_the_volume_directly() {
        use crate::fs::open_editable_filesystem;
        use disk_core::filesystem::CreateFileOptions;
        use fs_pc::fat;

        let dir = tempfile::tempdir().unwrap();
        let img = dir.path().join("one.img");
        std::fs::write(
            &img,
            fat::create_blank_fat(2 * 1024 * 1024, Some("SOLO")).unwrap(),
        )
        .unwrap();
        {
            let f = std::fs::OpenOptions::new()
                .read(true)
                .write(true)
                .open(&img)
                .unwrap();
            let mut efs = open_editable_filesystem(f, 0, 0x01, None).unwrap();
            let root = efs.root().unwrap();
            let mut d = &b"solo"[..];
            efs.create_file(&root, "SOLO.TXT", &mut d, 4, &CreateFileOptions::default())
                .unwrap();
            efs.sync_metadata().unwrap();
        }

        let (mut fs, recipe) = open_diskimage_mount(img).unwrap();
        assert!(
            matches!(recipe, ReopenRecipe::DiskImage { .. }),
            "a single-volume image should reopen as plain DiskImage"
        );
        let root = fs.root().unwrap();
        let kids = fs.list_directory(&root).unwrap();
        // The file is at the volume root directly — not behind a "/0" node.
        assert!(kids.iter().any(|e| e.name.eq_ignore_ascii_case("SOLO.TXT")));
        assert!(!kids.iter().any(|e| e.path.starts_with("/0")));
    }
}
