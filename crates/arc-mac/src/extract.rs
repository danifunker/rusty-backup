// SPDX-License-Identifier: MIT
//! Shared archive open + extraction logic used by both the CLI (`sit` verb)
//! and the GUI archive-browse tab.
//!
//! An archive is read from disk as it goes (ARC-010): headers where they sit, each fork only
//! when it is extracted, a MacBinary's payload as a window of the same file, and BinHex decoded
//! into a temp file. Detection is magic-driven, not extension-driven.

use anyhow::{bail, Context, Result};
use std::collections::HashSet;
use std::path::{Path, PathBuf};

use fs_mac::binhex;
use fs_mac::resource_fork::{self, sanitize_filename};

use super::stuffit::{self, StuffItArchive, StuffItEntry};
use super::stuffit5;
use crate::data::ArchiveData;

/// Container format for an extracted file's forks.
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub enum ForkFormat {
    /// One `.hqx` per file (both forks + Finder info).
    BinHex,
    /// One `.bin` MacBinary III per file.
    MacBinary,
    /// Data fork + `._name` AppleDouble sidecar.
    AppleDouble,
    /// Data fork + `name.rsrc` sidecar (resource fork only).
    Raw,
}

impl ForkFormat {
    pub const ALL: [ForkFormat; 4] = [
        ForkFormat::BinHex,
        ForkFormat::MacBinary,
        ForkFormat::AppleDouble,
        ForkFormat::Raw,
    ];

    pub fn label(&self) -> &'static str {
        match self {
            ForkFormat::BinHex => "BinHex (.hqx)",
            ForkFormat::MacBinary => "MacBinary (.bin)",
            ForkFormat::AppleDouble => "AppleDouble (._name)",
            ForkFormat::Raw => "Raw + .rsrc",
        }
    }
}

/// Result of an extraction run.
#[derive(Debug, Default, Clone, Copy)]
pub struct ExtractStats {
    pub files: usize,
    pub skipped: usize,
    /// Number of entry names that contained a character illegal in a host path
    /// component (most often `/`, which is legal in a Mac filename) and were
    /// rewritten by [`sanitize_filename`] during extraction.
    pub names_sanitized: usize,
}

/// How much of an archive's start detection reads first; a BinHex banner later on is searched for last.
const HEAD_PEEK: u64 = 64 * 1024;

/// Open and parse an archive file, reading it from disk as it goes (ARC-010); see the module docs.
pub fn open(path: &Path) -> Result<(ArchiveData, StuffItArchive)> {
    let file = std::fs::File::open(path).with_context(|| format!("reading {}", path.display()))?;
    open_data(ArchiveData::file(file)?)
}

/// Like [`open`] but from in-memory bytes (a file pulled out of a disk image or another archive).
pub fn open_bytes(raw: Vec<u8>) -> Result<(ArchiveData, StuffItArchive)> {
    open_data(ArchiveData::Mem(raw))
}

/// Detect and parse the archive in `data`, in [`super::detect::detect_mac_archive`]'s order; a
/// loose `.hqx` or `.bin` carrying one Mac file becomes a single-entry archive.
pub fn open_data(data: ArchiveData) -> Result<(ArchiveData, StuffItArchive)> {
    let head = data
        .bytes_at(0, data.len().min(HEAD_PEEK) as usize)?
        .into_owned();
    if super::mar::is_mar(&head) {
        let archive = super::mar::parse(&data)?;
        return Ok((data, archive));
    }
    if super::maczip::is_maczip_in(&data) {
        let archive = super::maczip::parse(&data)?;
        return Ok((data, archive));
    }
    if super::binhex_file::has_banner(&head) {
        // A banner over something that does not decode is left to the other formats, as before.
        if let Ok(bh) = super::binhex_file::decode(data.reader()) {
            return open_binhex(bh);
        }
    }
    if is_stuffitx(&head) {
        bail!(
            "StuffIt X (.sitx) recognized, but native extraction is not yet \
             implemented (its catalog + data streams use the Brimstone / \
             PPMd-variant-G codec). Use `unar` for now."
        );
    }
    let data = match open_plain(data, &head)? {
        Ok(opened) => return Ok(opened),
        Err(data) => data,
    };
    // Last, a BinHex whose banner sits past the head (a saved mail or Usenet post).
    if banner_later(&data) {
        if let Ok(bh) = super::binhex_file::decode(data.reader()) {
            return open_binhex(bh);
        }
    }
    bail!("not a recognized Mac archive (BinHex / StuffIt / SEA / Installer Tome)");
}

/// What kind of Mac archive `data` is, in [`open_data`]'s order, reading only what detection needs.
pub fn detect_data(data: &ArchiveData) -> Option<super::detect::MacArchiveKind> {
    use super::detect::MacArchiveKind as K;
    let head = data
        .bytes_at(0, data.len().min(HEAD_PEEK) as usize)
        .ok()?
        .into_owned();
    if super::mar::is_mar(&head) {
        return Some(K::Mar);
    }
    if super::maczip::is_maczip_in(data) {
        return Some(K::MacZip);
    }
    if super::binhex_file::has_banner(&head) {
        if let Ok(bh) = super::binhex_file::decode(data.reader()) {
            let (at, len) = bh.data_fork;
            let inner = bh.data.sub(at, len).ok()?;
            let ihead = inner.bytes_at(0, len.min(HEAD_PEEK) as usize).ok()?;
            return Some(
                if stuffit::is_stuffit(&ihead) || super::stuffit5::is_stuffit5(&ihead) {
                    K::BinHexOverSit
                } else if super::compactpro::is_compactpro_in(&inner) {
                    K::BinHexOverCompactPro
                } else if stuffit::find_sea_archive_in(&inner).ok()?.is_some() {
                    K::BinHexOverSea
                } else {
                    K::BinHexSingleFile
                },
            );
        }
    }
    if stuffit::is_stuffit(&head) {
        return Some(K::Sit);
    }
    if super::stuffit5::is_stuffit5(&head) {
        return Some(K::Sit5);
    }
    if is_stuffitx(&head) {
        return None;
    }
    if super::compactpro::is_compactpro_in(data) {
        return Some(K::CompactPro);
    }
    if super::tome::is_tome_in(data) {
        return Some(K::InstallerTome);
    }
    if super::macbinary::layout(&head, data.len()).is_some() {
        return Some(K::MacBinary);
    }
    if stuffit::find_sea_archive_in(data).ok()?.is_some() {
        return Some(K::Sea);
    }
    if banner_later(data) && super::binhex_file::decode(data.reader()).is_ok() {
        return Some(K::BinHexSingleFile);
    }
    None
}

/// [`detect_data`] for the file at `path`.
pub fn detect_path(path: &Path) -> Option<super::detect::MacArchiveKind> {
    let file = std::fs::File::open(path).ok()?;
    detect_data(&ArchiveData::file(file).ok()?)
}

/// Whether a BinHex banner lies anywhere past the head of `data`, searched a chunk at a time.
fn banner_later(data: &ArchiveData) -> bool {
    let prefix = super::binhex_file::BANNER_PREFIX;
    let from = HEAD_PEEK.saturating_sub(prefix.len() as u64);
    data.len() > HEAD_PEEK
        && crate::data::find_window(data, from, data.len(), prefix.len(), |w| w == prefix)
            .is_ok_and(|hit| hit.is_some())
}

/// The formats without a text wrapper, in detection order; `data` back when it is none of them.
#[allow(clippy::type_complexity)]
fn open_plain(
    data: ArchiveData,
    head: &[u8],
) -> Result<Result<(ArchiveData, StuffItArchive), ArchiveData>> {
    use super::stuffit5::is_stuffit5;
    if stuffit::is_stuffit(head) || is_stuffit5(head) {
        return parse_sit_family(data).map(Ok);
    }
    if is_stuffitx(head) {
        return Ok(Err(data));
    }
    if super::compactpro::is_compactpro_in(&data) {
        let archive = super::compactpro::parse(&data)?;
        return Ok(Ok((data, archive)));
    }
    if super::tome::is_tome_in(&data) {
        return parse_tome(data).map(Ok);
    }
    if let Some(mb) = super::macbinary::layout(head, data.len()) {
        return open_macbinary(data, mb).map(Ok);
    }
    if stuffit::find_sea_archive_in(&data)?.is_some() {
        return parse_sit_family(data).map(Ok);
    }
    Ok(Err(data))
}

/// A decoded BinHex: the archive its data fork holds (SIT, SIT5, Compact Pro, SEA, Tome), else
/// the one file it carries.
fn open_binhex(bh: super::binhex_file::DecodedBinHex) -> Result<(ArchiveData, StuffItArchive)> {
    let (at, len) = bh.data_fork;
    let inner = bh.data.sub(at, len)?;
    let ihead = inner.bytes_at(0, len.min(HEAD_PEEK) as usize)?.into_owned();
    if stuffit::is_stuffit(&ihead) || super::stuffit5::is_stuffit5(&ihead) {
        return parse_sit_family(inner);
    }
    if super::compactpro::is_compactpro_in(&inner) {
        let archive = super::compactpro::parse(&inner)?;
        return Ok((inner, archive));
    }
    if stuffit::find_sea_archive_in(&inner)?.is_some() {
        return parse_sit_family(inner);
    }
    if super::tome::is_tome_in(&inner) {
        return parse_tome(inner);
    }
    let entry = synth_entry(
        &bh.data,
        SingleFile {
            name: bh.name,
            type_code: bh.type_code,
            creator_code: bh.creator_code,
            finder_flags: bh.flags,
            create_date: 0,
            mod_date: 0,
            data_fork: bh.data_fork,
            rsrc_fork: bh.rsrc_fork,
        },
    )?;
    Ok((bh.data, single(entry)))
}

/// A MacBinary file: the archive its data fork holds, else the one file it carries.
fn open_macbinary(
    data: ArchiveData,
    mb: super::macbinary::MacBinaryLayout,
) -> Result<(ArchiveData, StuffItArchive)> {
    let (at, len) = mb.data_fork;
    let inner = data.sub(at, len)?;
    let ihead = inner.bytes_at(0, len.min(HEAD_PEEK) as usize)?.into_owned();
    // Inner archives in the order detection classified them; anything else is the file itself.
    let wrapped = !(super::mar::is_mar(&ihead)
        || super::maczip::is_maczip_in(&inner)
        || super::binhex_file::has_banner(&ihead));
    if wrapped {
        if stuffit::is_stuffit(&ihead) || super::stuffit5::is_stuffit5(&ihead) {
            return parse_sit_family(inner);
        }
        if !is_stuffitx(&ihead) {
            if super::compactpro::is_compactpro_in(&inner) {
                let archive = super::compactpro::parse(&inner)?;
                return Ok((inner, archive));
            }
            if super::tome::is_tome_in(&inner) {
                return parse_tome(inner);
            }
            let nested_macbinary = super::macbinary::is_macbinary_sized(&ihead, len).is_some();
            if !nested_macbinary && stuffit::find_sea_archive_in(&inner)?.is_some() {
                return parse_sit_family(inner);
            }
        }
    }
    drop(inner);
    let entry = synth_entry(
        &data,
        SingleFile {
            name: mb.filename,
            type_code: mb.type_code,
            creator_code: mb.creator_code,
            finder_flags: mb.finder_flags,
            create_date: mb.create_date,
            mod_date: mb.modify_date,
            data_fork: mb.data_fork,
            rsrc_fork: mb.rsrc_fork,
        },
    )?;
    Ok((data, single(entry)))
}

/// Pick the right SIT/SIT5/SEA parser for an unwrapped archive.
fn parse_sit_family(data: ArchiveData) -> Result<(ArchiveData, StuffItArchive)> {
    let head = data
        .bytes_at(0, data.len().min(HEAD_PEEK) as usize)?
        .into_owned();
    let archive = if stuffit5::is_stuffit5(&head) {
        stuffit5::parse(&data)?
    } else if stuffit::find_sea_archive_in(&data)?.is_some() {
        stuffit::parse(&data)?
    } else {
        bail!("not a recognized StuffIt archive (classic SIT! / StuffIt 5)");
    };
    Ok((data, archive))
}

/// An Installer Tome's records as a flat archive whose forks decode through [`stuffit::ForkCodec::Tome`].
fn parse_tome(data: ArchiveData) -> Result<(ArchiveData, StuffItArchive)> {
    let fork = |f: &super::tome::TomeFork| {
        (!f.is_empty()).then(|| stuffit::ForkInfo {
            method: 0,
            codec: stuffit::ForkCodec::Tome,
            encrypted: false,
            uncompressed_len: f.len,
            compressed_len: f.compressed_len,
            crc: 0,
            crc32: 0,
            offset: u64::from(f.offset),
        })
    };
    let entries = super::tome::parse(&data)?
        .iter()
        .map(|e| StuffItEntry {
            path: vec![e.name.clone()],
            name: e.name.clone(),
            is_dir: false,
            type_code: e.type_code,
            creator_code: e.creator_code,
            finder_flags: e.finder_flags,
            create_date: e.create_date,
            mod_date: e.mod_date,
            data: fork(&e.data),
            rsrc: fork(&e.rsrc),
        })
        .collect();
    let archive = StuffItArchive {
        entries,
        truncated: None,
        damage: Vec::new(),
    };
    Ok((data, archive))
}

/// One Mac file a wrapper (BinHex, MacBinary) carries, with its forks' places in the wrapper's data.
struct SingleFile {
    name: String,
    type_code: [u8; 4],
    creator_code: [u8; 4],
    finder_flags: u16,
    create_date: u32,
    mod_date: u32,
    data_fork: (u64, u64),
    rsrc_fork: (u64, u64),
}

/// The entry for a [`SingleFile`]: stored forks pointing into `data`, each CRC taken a chunk at a time.
fn synth_entry(data: &ArchiveData, f: SingleFile) -> Result<StuffItEntry> {
    let stored = |(at, len): (u64, u64)| -> Result<stuffit::ForkInfo> {
        let mut crc = 0u16;
        let mut pos = at;
        while pos < at + len {
            let take = ((at + len - pos) as usize).min(1 << 20);
            crc = stuffit::crc16_arc_update(crc, &data.bytes_at(pos, take)?);
            pos += take as u64;
        }
        Ok(stuffit::ForkInfo {
            method: 0,
            codec: stuffit::ForkCodec::StuffIt,
            encrypted: false,
            uncompressed_len: len as u32,
            compressed_len: len as u32,
            crc,
            crc32: 0,
            offset: at,
        })
    };
    Ok(StuffItEntry {
        path: vec![f.name.clone()],
        name: f.name,
        is_dir: false,
        type_code: f.type_code,
        creator_code: f.creator_code,
        finder_flags: f.finder_flags,
        create_date: f.create_date,
        mod_date: f.mod_date,
        data: Some(stored(f.data_fork)?),
        rsrc: match f.rsrc_fork.1 {
            0 => None,
            _ => Some(stored(f.rsrc_fork)?),
        },
    })
}

/// A one-entry archive.
fn single(entry: StuffItEntry) -> StuffItArchive {
    StuffItArchive {
        entries: vec![entry],
        truncated: None,
        damage: Vec::new(),
    }
}

/// Detect the StuffIt X container ("StuffIt!" / "StuffIt?"). Distinct from
/// StuffIt 5, whose 8th byte is a space ("StuffIt (c)1997…").
pub fn is_stuffitx(data: &[u8]) -> bool {
    data.len() >= 8 && &data[..7] == b"StuffIt" && (data[7] == b'!' || data[7] == b'?')
}

/// Extract every file in `archive` to `dest`, rebuilding the directory tree.
/// `progress(done, total, name)` is called before each file entry.
pub fn extract_all(
    bytes: &ArchiveData,
    archive: &StuffItArchive,
    dest: &Path,
    format: ForkFormat,
    progress: impl FnMut(usize, usize, &str),
    log: impl FnMut(String),
) -> Result<ExtractStats> {
    extract_filtered(bytes, archive, dest, format, |_| true, progress, log)
}

/// Like [`extract_all`] but only writes entries for which `keep(idx)`
/// returns true (where `idx` indexes into `archive.entries`). Folder
/// markers are always written so the rebuilt tree is rooted correctly;
/// file entries the predicate rejects increment neither `files` nor
/// `skipped` and don't show up in the progress callback. Used by the
/// GUI Archives tab's "Extract Selected..." button (Workflow D.3).
pub fn extract_filtered(
    bytes: &ArchiveData,
    archive: &StuffItArchive,
    dest: &Path,
    format: ForkFormat,
    mut keep: impl FnMut(usize) -> bool,
    mut progress: impl FnMut(usize, usize, &str),
    mut log: impl FnMut(String),
) -> Result<ExtractStats> {
    // Say this once, before the per-entry skips: a truncated archive makes every
    // entry past the cut fail, and the per-fork error alone reads like a decoder
    // bug rather than a missing-disk problem.
    if let Some(t) = archive.truncated {
        log(t.describe());
    }
    for d in &archive.damage {
        log(d.describe());
    }

    std::fs::create_dir_all(dest).with_context(|| format!("creating {}", dest.display()))?;

    let total = archive
        .entries
        .iter()
        .enumerate()
        .filter(|(i, e)| !e.is_dir && keep(*i))
        .count();

    // Raw format only: an entry's resource fork is written to a `name.rsrc`
    // sidecar, which collides when a *sibling* entry is literally named
    // `name.rsrc` (e.g. classic THINK projects ship `Foo.pi` alongside a
    // `Foo.pi.rsrc` resource file). Reserve every data-fork destination up
    // front so sidecars dodge them — data-fork names always keep their
    // natural path, sidecars yield to a non-colliding `.rsrc.N` variant.
    let reserved_data_paths: HashSet<PathBuf> = if format == ForkFormat::Raw {
        archive
            .entries
            .iter()
            .enumerate()
            .filter(|(i, e)| !e.is_dir && keep(*i))
            .map(|(_, e)| entry_target(dest, e))
            .collect()
    } else {
        HashSet::new()
    };
    let mut used_sidecars: HashSet<PathBuf> = HashSet::new();
    // Output files already written by this extraction: a second entry (or a name the
    // sanitizer folded onto another) must not overwrite one.
    let mut written: HashSet<PathBuf> = HashSet::new();

    let mut stats = ExtractStats::default();
    let mut done = 0usize;

    for (idx, e) in archive.entries.iter().enumerate() {
        let target = entry_target(dest, e);

        if e.is_dir {
            // Always create directory markers — a subsequent kept file
            // might land underneath them.
            if let Some(s) = sanitized_if_changed(&e.name) {
                log(format!(
                    "Warning: \"{}\" -> \"{}\" (character invalid on this filesystem)",
                    e.name, s
                ));
                stats.names_sanitized += 1;
            }
            std::fs::create_dir_all(&target)?;
            continue;
        }
        if !keep(idx) {
            continue;
        }
        if let Some(s) = sanitized_if_changed(&e.name) {
            log(format!(
                "Warning: \"{}\" -> \"{}\" (character invalid on this filesystem)",
                e.name, s
            ));
            stats.names_sanitized += 1;
        }
        progress(done, total, &e.name);
        done += 1;
        if let Some(parent) = target.parent() {
            std::fs::create_dir_all(parent)?;
        }
        let target = {
            let free = free_target(&target, format, &written);
            if free != target {
                log(format!(
                    "Note: '{}' written as '{}' so it doesn't overwrite another file",
                    e.display_path(),
                    free.file_name().unwrap_or_default().to_string_lossy()
                ));
            }
            written.insert(output_path(&free, format));
            free
        };

        let data = match decompress_named(bytes, e.data.as_ref(), e, &mut log) {
            Ok(d) => d,
            Err(()) => {
                stats.skipped += 1;
                continue;
            }
        };
        let rsrc = match decompress_named(bytes, e.rsrc.as_ref(), e, &mut log) {
            Ok(d) => d,
            Err(()) => {
                stats.skipped += 1;
                continue;
            }
        };

        // Compact Pro stores one CRC-32 per file over (resource fork ++ data
        // fork); verify it now that both forks are decompressed. This is the
        // format's only integrity check, so it covers single-fork, dual-fork,
        // and empty entries alike.
        if let Some(expected) = compactpro_entry_crc(e) {
            if let Err(err) = super::compactpro::verify_entry_crc(&rsrc, &data, expected) {
                log(format!("Skipped {}: {err}", e.display_path()));
                stats.skipped += 1;
                continue;
            }
        }

        // Resolve the raw resource-fork sidecar path, dodging any sibling
        // data fork that already owns `name.rsrc`. Other formats prefix the
        // sidecar (`._name`) or change its extension (`.hqx` / `.bin`), so
        // they never collide and pass `None`.
        let raw_rsrc_path = if format == ForkFormat::Raw && !rsrc.is_empty() {
            let natural = with_added_extension(&target, "rsrc");
            let chosen = raw_rsrc_sidecar_path(&target, &reserved_data_paths, &mut used_sidecars);
            if chosen != natural {
                log(format!(
                    "Note: resource fork of '{}' written as '{}' to avoid overwriting a sibling file named '{}'",
                    e.display_path(),
                    chosen.file_name().unwrap_or_default().to_string_lossy(),
                    natural.file_name().unwrap_or_default().to_string_lossy(),
                ));
            }
            Some(chosen)
        } else {
            None
        };

        write_entry(&target, e, &data, &rsrc, format, raw_rsrc_path.as_deref())?;
        stats.files += 1;
    }

    if stats.names_sanitized > 0 {
        log(format!(
            "{} name(s) contain characters this filesystem can't store and were changed. \
             To keep the original names, leave the archive compressed, or extract into an \
             HFS/HFS+ disk image where these characters are legal.",
            stats.names_sanitized
        ));
    }

    Ok(stats)
}

/// The per-file CRC-32 for a Compact Pro entry (carried identically on both
/// forks), or `None` for StuffIt entries which checksum each fork on decode.
fn compactpro_entry_crc(e: &StuffItEntry) -> Option<u32> {
    [e.rsrc.as_ref(), e.data.as_ref()]
        .into_iter()
        .flatten()
        .find(|f| matches!(f.codec, stuffit::ForkCodec::CompactPro { .. }))
        .map(|f| f.crc32)
}

fn decompress_named(
    bytes: &ArchiveData,
    fork: Option<&stuffit::ForkInfo>,
    e: &StuffItEntry,
    log: &mut impl FnMut(String),
) -> Result<Vec<u8>, ()> {
    match fork {
        Some(f) if f.uncompressed_len > 0 => match bytes.decompress(f) {
            Ok(d) => Ok(d),
            Err(err) => {
                log(format!("Skipped {}: {err}", e.display_path()));
                Err(())
            }
        },
        _ => Ok(Vec::new()),
    }
}

/// Write one extracted file's forks to the host in the chosen container format.
///
/// `raw_rsrc_path` overrides where a [`ForkFormat::Raw`] resource sidecar is
/// written; the orchestrator passes a collision-free path here (see
/// [`raw_rsrc_sidecar_path`]). It is ignored for every other format, and a
/// `None` falls back to the natural `name.rsrc` next to `target`.
pub fn write_entry(
    target: &Path,
    entry: &StuffItEntry,
    data: &[u8],
    rsrc: &[u8],
    format: ForkFormat,
    raw_rsrc_path: Option<&Path>,
) -> Result<()> {
    match format {
        ForkFormat::BinHex => {
            let bh = binhex::BinHexFile {
                name: entry.name.clone(),
                type_code: entry.type_code,
                creator_code: entry.creator_code,
                flags: entry.finder_flags,
                data_fork: data.to_vec(),
                resource_fork: rsrc.to_vec(),
            };
            std::fs::write(
                with_added_extension(target, "hqx"),
                binhex::build_binhex(&bh).as_bytes(),
            )?;
        }
        ForkFormat::MacBinary => {
            let mb = resource_fork::build_macbinary_with_flags(
                &entry.name,
                &entry.type_code,
                &entry.creator_code,
                entry.finder_flags,
                entry_dates(entry),
                data,
                rsrc,
            );
            std::fs::write(with_added_extension(target, "bin"), mb)?;
        }
        ForkFormat::AppleDouble => {
            std::fs::write(target, data)?;
            if !rsrc.is_empty() || entry.type_code != [0; 4] || entry.creator_code != [0; 4] {
                let ad = resource_fork::build_appledouble_with_flags(
                    &entry.type_code,
                    &entry.creator_code,
                    entry.finder_flags,
                    entry_dates(entry),
                    rsrc,
                );
                std::fs::write(sidecar_path(target, "._"), ad)?;
            }
        }
        ForkFormat::Raw => {
            std::fs::write(target, data)?;
            if !rsrc.is_empty() {
                let rsrc_dst = raw_rsrc_path
                    .map(Path::to_path_buf)
                    .unwrap_or_else(|| with_added_extension(target, "rsrc"));
                std::fs::write(rsrc_dst, rsrc)?;
            }
        }
    }
    Ok(())
}

/// The file a format writes for `target` (BinHex and MacBinary add their extension).
fn output_path(target: &Path, format: ForkFormat) -> PathBuf {
    match format {
        ForkFormat::BinHex => with_added_extension(target, "hqx"),
        ForkFormat::MacBinary => with_added_extension(target, "bin"),
        ForkFormat::AppleDouble | ForkFormat::Raw => target.to_path_buf(),
    }
}

/// `target`, or `name 2`, `name 3`, ... when its output was already written by this
/// extraction or already exists on the host.
fn free_target(target: &Path, format: ForkFormat, written: &HashSet<PathBuf>) -> PathBuf {
    let taken = |t: &Path| {
        let out = output_path(t, format);
        written.contains(&out) || out.exists()
    };
    if !taken(target) {
        return target.to_path_buf();
    }
    let stem = target
        .file_stem()
        .unwrap_or_default()
        .to_string_lossy()
        .into_owned();
    let ext = target.extension().map(|e| e.to_string_lossy().into_owned());
    (2u32..)
        .map(|n| {
            let name = match &ext {
                Some(x) => format!("{stem} {n}.{x}"),
                None => format!("{stem} {n}"),
            };
            target.with_file_name(name)
        })
        .find(|c| !taken(c))
        .expect("some suffix is free")
}

/// The archive's Mac dates for an entry, carried into MacBinary / AppleDouble.
fn entry_dates(entry: &StuffItEntry) -> resource_fork::MacFileDates {
    resource_fork::MacFileDates {
        created: entry.create_date,
        modified: entry.mod_date,
    }
}

/// Destination path for an entry's data fork: `dest` joined with the entry's
/// path components, each [`sanitize_filename`]d. Shared by the extraction loop
/// and the up-front data-path reservation so both agree on every name.
/// If `name` contains a character illegal in a host path component, returns its
/// sanitized form; otherwise `None`. Lets the extractor warn the user that the
/// on-disk name differs from the Mac original (e.g. a Mac filename with a `/`).
fn sanitized_if_changed(name: &str) -> Option<String> {
    let s = sanitize_filename(name);
    (s != name).then_some(s)
}

fn entry_target(dest: &Path, entry: &StuffItEntry) -> PathBuf {
    let mut rel = PathBuf::new();
    for comp in &entry.path {
        rel.push(sanitize_filename(comp));
    }
    dest.join(rel)
}

/// Pick a raw resource-fork sidecar path that won't clobber any data fork.
/// The natural name is `<target>.rsrc`; if a different entry's data fork
/// already owns that path (it's in `reserved`) or a previous sidecar took it
/// (`used`), fall back to `<target>.rsrc.1`, `.2`, ... until free. Records the
/// chosen path in `used` so two sidecars can't collide either.
fn raw_rsrc_sidecar_path(
    target: &Path,
    reserved: &HashSet<PathBuf>,
    used: &mut HashSet<PathBuf>,
) -> PathBuf {
    let base = with_added_extension(target, "rsrc");
    let mut candidate = base.clone();
    let mut n = 1u32;
    while reserved.contains(&candidate) || used.contains(&candidate) {
        candidate = with_added_extension(&base, &n.to_string());
        n += 1;
    }
    used.insert(candidate.clone());
    candidate
}

/// Append `.ext` to a path (keeping any existing extension).
fn with_added_extension(path: &Path, ext: &str) -> PathBuf {
    let mut name = path.file_name().unwrap_or_default().to_os_string();
    name.push(".");
    name.push(ext);
    path.with_file_name(name)
}

/// Build a `._name`-style sidecar path next to `target`.
fn sidecar_path(target: &Path, prefix: &str) -> PathBuf {
    let name = target.file_name().unwrap_or_default().to_string_lossy();
    target.with_file_name(format!("{prefix}{name}"))
}

#[cfg(test)]
mod tests {
    use super::*;

    /// `open_bytes` on a loose `.hqx` (BinHex around plain Mac file
    /// bytes, no SIT inside) synthesizes a one-entry archive that
    /// decompresses to the original forks. Proves the Workflow D.1
    /// "accept loose .hqx" path.
    #[test]
    fn open_bytes_synthesizes_single_entry_archive_for_loose_binhex() {
        let bh = binhex::BinHexFile {
            name: "Document.txt".into(),
            type_code: *b"TEXT",
            creator_code: *b"ttxt",
            flags: 0x0042,
            data_fork: b"hello mac world".to_vec(),
            resource_fork: b"RSRC".to_vec(),
        };
        let hqx = binhex::build_binhex(&bh).into_bytes();

        let (buf, archive) = open_bytes(hqx).expect("loose hqx should open");
        assert_eq!(archive.entries.len(), 1, "synthesized archive is one entry");
        let entry = &archive.entries[0];
        assert_eq!(entry.name, "Document.txt");
        assert_eq!(entry.type_code, *b"TEXT");
        assert_eq!(entry.creator_code, *b"ttxt");
        assert_eq!(entry.finder_flags, 0x0042);
        assert!(!entry.is_dir);

        let data = buf
            .decompress(entry.data.as_ref().unwrap())
            .expect("data fork round-trips through method=0");
        assert_eq!(data, b"hello mac world");

        let rsrc = buf
            .decompress(entry.rsrc.as_ref().unwrap())
            .expect("rsrc fork round-trips through method=0");
        assert_eq!(rsrc, b"RSRC");
    }

    /// A loose `.hqx` with an empty resource fork should synthesize an
    /// entry with `rsrc = None` (matching how real Mac files without
    /// resource forks present in StuffIt archives).
    #[test]
    fn open_bytes_empty_rsrc_omits_fork() {
        let bh = binhex::BinHexFile {
            name: "data.bin".into(),
            type_code: [0; 4],
            creator_code: [0; 4],
            flags: 0,
            data_fork: vec![1, 2, 3, 4],
            resource_fork: Vec::new(),
        };
        let hqx = binhex::build_binhex(&bh).into_bytes();
        let (_buf, archive) = open_bytes(hqx).expect("open");
        assert!(
            archive.entries[0].rsrc.is_none(),
            "empty rsrc folds to None"
        );
        assert!(archive.entries[0].data.is_some(), "data fork still present");
    }

    /// `extract_filtered` writes only the entries the predicate keeps;
    /// folder markers always materialize so subsequent kept files have
    /// somewhere to land. Proves the Workflow D.3 "Extract Selected"
    /// data path.
    #[test]
    fn extract_filtered_writes_only_kept_entries() {
        use crate::stuffit::{build_archive_tree, StuffItInput, StuffItInputNode, WriteMethod};
        // Build a 3-file archive: file1 + file2 at root, file3 under
        // subdir/. Then extract only file1 and file3.
        let mk = |name: &str, body: &[u8]| StuffItInput {
            name: name.into(),
            type_code: [0; 4],
            creator_code: [0; 4],
            finder_flags: 0,
            create_date: 0,
            mod_date: 0,
            data_fork: body.to_vec(),
            resource_fork: Vec::new(),
        };
        let tree = vec![
            StuffItInputNode::File(mk("file1.txt", b"AAA")),
            StuffItInputNode::File(mk("file2.txt", b"BBB")),
            StuffItInputNode::Folder {
                name: "subdir".into(),
                finder_flags: 0,
                create_date: 0,
                mod_date: 0,
                children: vec![StuffItInputNode::File(mk("file3.txt", b"CCC"))],
            },
        ];
        let arc_bytes = build_archive_tree(&tree, WriteMethod::Store).expect("build");
        let (bytes, archive) = open_bytes(arc_bytes).expect("open");

        // Find the indices of file1.txt and file3.txt in the parsed
        // archive (folder markers + entry ordering can vary).
        let keep_names: std::collections::HashSet<&str> =
            ["file1.txt", "file3.txt"].into_iter().collect();
        let keep_idx: std::collections::HashSet<usize> = archive
            .entries
            .iter()
            .enumerate()
            .filter(|(_, e)| keep_names.contains(e.name.as_str()))
            .map(|(i, _)| i)
            .collect();

        let dir = tempfile::tempdir().expect("tempdir");
        let stats = extract_filtered(
            &bytes,
            &archive,
            dir.path(),
            ForkFormat::Raw,
            |i| keep_idx.contains(&i),
            |_, _, _| {},
            |_| {},
        )
        .expect("extract");
        assert_eq!(stats.files, 2);
        assert_eq!(stats.skipped, 0);

        assert!(dir.path().join("file1.txt").exists());
        assert!(
            !dir.path().join("file2.txt").exists(),
            "file2 should be skipped"
        );
        assert!(dir.path().join("subdir/file3.txt").exists());
    }

    /// A Mac filename containing `/` (legal on HFS, illegal as a host path
    /// component) is sanitized to `_`, counted in `names_sanitized`, and a
    /// per-file warning plus a closing recommendation are logged.
    #[test]
    fn extract_warns_and_counts_host_illegal_names() {
        use crate::stuffit::{build_archive_tree, StuffItInput, StuffItInputNode, WriteMethod};
        let tree = vec![StuffItInputNode::File(StuffItInput {
            name: "Read/Write Me".into(),
            type_code: *b"TEXT",
            creator_code: *b"ttxt",
            finder_flags: 0,
            create_date: 0,
            mod_date: 0,
            data_fork: b"hi".to_vec(),
            resource_fork: Vec::new(),
        })];
        let arc_bytes = build_archive_tree(&tree, WriteMethod::Store).expect("build");
        let (bytes, archive) = open_bytes(arc_bytes).expect("open");

        let dir = tempfile::tempdir().expect("tempdir");
        let mut logs: Vec<String> = Vec::new();
        let stats = extract_all(
            &bytes,
            &archive,
            dir.path(),
            ForkFormat::Raw,
            |_, _, _| {},
            |m| logs.push(m),
        )
        .expect("extract");

        assert_eq!(stats.files, 1);
        assert_eq!(stats.names_sanitized, 1);
        assert!(dir.path().join("Read_Write Me").exists());
        assert!(
            logs.iter()
                .any(|l| l.contains("Read/Write Me") && l.contains("Read_Write Me")),
            "per-file warning logged"
        );
        assert!(
            logs.iter().any(|l| l.contains("HFS/HFS+ disk image")),
            "closing recommendation logged"
        );
    }

    /// Raw extraction must not lose a resource fork when a sibling entry is
    /// literally named `<name>.rsrc` and would otherwise overwrite the
    /// sidecar. The data fork of the `.rsrc`-named file keeps its natural
    /// path; the colliding resource fork is parked at `<name>.rsrc.1`.
    /// (Reproduces the macppp `ppp.pi` / `ppp.pi.rsrc` data loss from the
    /// real archive.)
    #[test]
    fn raw_extract_preserves_forks_on_dot_rsrc_name_collision() {
        use crate::stuffit::{build_archive_tree, StuffItInputNode, WriteMethod};
        let mk = |name: &str, data: &[u8], rsrc: &[u8]| crate::stuffit::StuffItInput {
            name: name.into(),
            type_code: [0; 4],
            creator_code: [0; 4],
            finder_flags: 0,
            create_date: 0,
            mod_date: 0,
            data_fork: data.to_vec(),
            resource_fork: rsrc.to_vec(),
        };
        // `Doc` carries a resource fork; `Doc.rsrc` is a *separate* file
        // whose data fork would land on `Doc`'s sidecar path.
        let tree = vec![
            StuffItInputNode::File(mk("Doc", b"DOC-DATA", b"DOC-RSRC")),
            StuffItInputNode::File(mk("Doc.rsrc", b"SIBLING-DATA", b"")),
        ];
        let arc_bytes = build_archive_tree(&tree, WriteMethod::Store).expect("build");
        let (bytes, archive) = open_bytes(arc_bytes).expect("open");

        let dir = tempfile::tempdir().expect("tempdir");
        let stats = extract_all(
            &bytes,
            &archive,
            dir.path(),
            ForkFormat::Raw,
            |_, _, _| {},
            |_| {},
        )
        .expect("extract");
        assert_eq!(stats.files, 2);
        assert_eq!(stats.skipped, 0);

        // The sibling file's data fork keeps `Doc.rsrc` intact.
        assert_eq!(
            std::fs::read(dir.path().join("Doc.rsrc")).unwrap(),
            b"SIBLING-DATA",
            "sibling data fork must not be clobbered"
        );
        // `Doc`'s data fork is untouched.
        assert_eq!(std::fs::read(dir.path().join("Doc")).unwrap(), b"DOC-DATA");
        // `Doc`'s resource fork survives at the de-conflicted sidecar.
        assert_eq!(
            std::fs::read(dir.path().join("Doc.rsrc.1")).unwrap(),
            b"DOC-RSRC",
            "Doc resource fork must be preserved at a non-colliding path"
        );
    }

    /// A BinHex whose banner follows more than the 64 KiB head (a saved mail) still opens, from a file.
    #[test]
    fn binhex_with_a_long_preamble_opens_from_disk() {
        let bh = binhex::BinHexFile {
            name: "Note".into(),
            type_code: *b"TEXT",
            creator_code: *b"ttxt",
            flags: 0,
            data_fork: b"from far down".to_vec(),
            resource_fork: Vec::new(),
        };
        let mut text = "Received: by a mail host\n".repeat(4000).into_bytes();
        assert!(text.len() as u64 > HEAD_PEEK);
        text.extend_from_slice(binhex::build_binhex(&bh).as_bytes());
        let dir = tempfile::tempdir().unwrap();
        let path = dir.path().join("note.hqx");
        std::fs::write(&path, &text).unwrap();
        let (data, archive) = open(&path).expect("opens");
        assert!(matches!(data, ArchiveData::File { .. }));
        let e = &archive.entries[0];
        assert_eq!(
            data.decompress(e.data.as_ref().unwrap()).unwrap(),
            b"from far down"
        );
        assert!(detect_path(&path).is_some());
    }

    /// A MacBinary whose last section is an unpadded data fork, with no resource fork, opens.
    #[test]
    fn macbinary_with_an_unpadded_final_data_fork_opens() {
        let mut mb = build_macbinary_ii(b"Short", 0, &[7u8; 100], b"");
        mb.truncate(128 + 100);
        let (data, archive) = open_bytes(mb).expect("opens");
        let e = &archive.entries[0];
        assert_eq!(
            data.decompress(e.data.as_ref().unwrap()).unwrap(),
            vec![7u8; 100]
        );
        assert!(e.rsrc.is_none());
    }

    /// Build a MacBinary II archive (valid CRC) for the open_bytes tests.
    fn build_macbinary_ii(name: &[u8], flags: u16, data: &[u8], rsrc: &[u8]) -> Vec<u8> {
        use byteorder::{BigEndian, ByteOrder};
        let mut hdr = [0u8; 128];
        hdr[1] = name.len() as u8;
        hdr[2..2 + name.len()].copy_from_slice(name);
        hdr[65..69].copy_from_slice(b"APPL");
        hdr[69..73].copy_from_slice(b"Po.P");
        hdr[73] = (flags >> 8) as u8;
        hdr[101] = (flags & 0xFF) as u8;
        BigEndian::write_u32(&mut hdr[83..87], data.len() as u32);
        BigEndian::write_u32(&mut hdr[87..91], rsrc.len() as u32);
        BigEndian::write_u32(&mut hdr[91..95], 0x1111_1111); // create
        BigEndian::write_u32(&mut hdr[95..99], 0x2222_2222); // modify
        hdr[122] = 129;
        hdr[123] = 129;
        let crc = fs_mac::resource_fork::macbinary_crc16(&hdr[0..124]);
        BigEndian::write_u16(&mut hdr[124..126], crc);
        let mut out = hdr.to_vec();
        out.extend_from_slice(data);
        while out.len() % 128 != 0 {
            out.push(0);
        }
        out.extend_from_slice(rsrc);
        while out.len() % 128 != 0 {
            out.push(0);
        }
        out
    }

    /// A plain MacBinary file (no inner archive) synthesizes a one-entry
    /// archive whose forks decompress verbatim and whose Finder flags + dates
    /// are preserved. Proves Phase 2 of docs/native_mac_archives.md.
    #[test]
    fn open_bytes_synthesizes_single_entry_from_macbinary() {
        let mb = build_macbinary_ii(b"Prince", 0x2000, b"data-fork-bytes", b"RSRCDATA");
        let (buf, archive) = open_bytes(mb).expect("MacBinary should open");
        assert_eq!(archive.entries.len(), 1);
        let e = &archive.entries[0];
        assert_eq!(e.name, "Prince");
        assert_eq!(&e.type_code, b"APPL");
        assert_eq!(&e.creator_code, b"Po.P");
        assert_eq!(e.finder_flags, 0x2000, "hasBundle preserved");
        assert_eq!(e.create_date, 0x1111_1111);
        assert_eq!(e.mod_date, 0x2222_2222);
        let data = buf.decompress(e.data.as_ref().unwrap()).unwrap();
        assert_eq!(data, b"data-fork-bytes");
        let rsrc = buf.decompress(e.rsrc.as_ref().unwrap()).unwrap();
        assert_eq!(rsrc, b"RSRCDATA");
    }

    /// A MacBinary whose data fork is itself a StuffIt archive peels through to
    /// the inner archive's entries (Phase 3 peel), rather than surfacing one
    /// opaque blob.
    #[test]
    fn open_bytes_peels_macbinary_over_sit() {
        use crate::stuffit::{build_archive_tree, StuffItInput, StuffItInputNode, WriteMethod};
        let mk = |name: &str, body: &[u8]| StuffItInput {
            name: name.into(),
            type_code: [0; 4],
            creator_code: [0; 4],
            finder_flags: 0,
            create_date: 0,
            mod_date: 0,
            data_fork: body.to_vec(),
            resource_fork: Vec::new(),
        };
        let inner = build_archive_tree(
            &[
                StuffItInputNode::File(mk("inner1.txt", b"AAA")),
                StuffItInputNode::File(mk("inner2.txt", b"BBB")),
            ],
            WriteMethod::Store,
        )
        .expect("build inner SIT");
        let mb = build_macbinary_ii(b"Bundle.sit.bin", 0, &inner, b"");
        let (_buf, archive) = open_bytes(mb).expect("MacBinary-over-SIT should open");
        let names: std::collections::HashSet<&str> =
            archive.entries.iter().map(|e| e.name.as_str()).collect();
        assert!(
            names.contains("inner1.txt") && names.contains("inner2.txt"),
            "should expand to inner SIT entries, got {names:?}"
        );
    }

    /// `open_bytes` on truly opaque bytes returns the new
    /// magic-driven error message rather than the legacy SIT-specific one.
    #[test]
    fn open_bytes_rejects_non_archive_bytes_with_clear_message() {
        let junk = b"this is not a Mac archive of any kind".to_vec();
        let err = open_bytes(junk).expect_err("should reject");
        let msg = format!("{err}");
        assert!(
            msg.contains("not a recognized Mac archive"),
            "expected magic-driven error, got: {msg}"
        );
    }

    #[test]
    fn an_installer_tome_opens_bare_and_inside_macbinary() {
        let tome = crate::tome::build_stored_tome(&[
            ("Read Me", *b"ttro", *b"ttxt", b"SimpleText", b""),
            ("Beep", *b"sfil", *b"movr", b"", b"snd resource"),
        ]);
        let wrapped = resource_fork::build_macbinary(
            "Installation Tome",
            b"idcp",
            b"kakc",
            resource_fork::MacFileDates::default(),
            &tome,
            b"",
        );
        for raw in [tome.clone(), wrapped] {
            let (bytes, archive) = open_bytes(raw).unwrap();
            let names: Vec<_> = archive.entries.iter().map(|e| e.name.as_str()).collect();
            assert_eq!(names, ["Read Me", "Beep"]);
            let readme = &archive.entries[0];
            assert!(readme.rsrc.is_none());
            let data = bytes.decompress(readme.data.as_ref().unwrap()).unwrap();
            assert_eq!(data, b"SimpleText");
            let beep = &archive.entries[1];
            assert_eq!(&beep.type_code, b"sfil");
            let rsrc = bytes.decompress(beep.rsrc.as_ref().unwrap()).unwrap();
            assert_eq!(rsrc, b"snd resource");
        }
    }
}
