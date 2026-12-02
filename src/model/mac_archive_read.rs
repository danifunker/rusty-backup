//! Read a Mac archive (StuffIt, BinHex, SEA and their wrappings) off a volume: sniff, then decode.

use arc_mac::detect::{detect_mac_archive, MacArchiveKind};
use arc_mac::extract as mac_extract;
use arc_mac::stuffit::StuffItArchive;
use disk_core::entry::FileEntry;
use disk_core::filesystem::Filesystem;

/// How much of a file the sniff reads: every magic sits at or near the start.
pub const SNIFF_LIMIT: usize = 16 * 1024 * 1024;

/// The largest picked host file checked for being a Mac archive; past it the scan is not worth its time.
pub const DECODE_MAX: u64 = 512 * 1024 * 1024;

/// What a decoded archive is for, which decides what is kept and how a failure reads.
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub enum ArchiveUse {
    /// The read-only archive viewer.
    Browse,
    /// Save the archive as it is stored, or decode and save it.
    Extract,
}

/// A Mac archive read off the volume and decoded.
pub struct ArchiveRead {
    pub kind: MacArchiveKind,
    /// The file as stored, copied to a temp file (kept for `Extract` only).
    pub raw: Option<arc_mac::data::ArchiveData>,
    pub bytes: arc_mac::data::ArchiveData,
    pub archive: StuffItArchive,
}

/// Largest file a content sniff hands to the Archives tab, which reads the whole file.
pub const OPEN_AS_ARCHIVE_LIMIT: u64 = 1 << 30;

/// Whether the host file at `path` *is* a Mac archive (MacBinary, StuffIt, BinHex, ...),
/// judged by content whatever its extension. Only kinds anchored at its start count, so a
/// disk image merely holding an archive somewhere is not taken for one (issue #127).
pub fn is_archive_file(path: &std::path::Path) -> bool {
    use std::io::Read;
    let Ok(file) = std::fs::File::open(path) else {
        return false;
    };
    match file.metadata() {
        Ok(m) if m.is_file() && m.len() <= OPEN_AS_ARCHIVE_LIMIT => {}
        _ => return false,
    }
    let mut head = Vec::new();
    if file
        .take(SNIFF_LIMIT as u64)
        .read_to_end(&mut head)
        .is_err()
    {
        return false;
    }
    match detect_mac_archive(&head) {
        // The BinHex banner and a SEA's signature are found by scanning, so they must lead.
        Some(
            MacArchiveKind::BinHexSingleFile
            | MacArchiveKind::BinHexOverSit
            | MacArchiveKind::BinHexOverSea
            | MacArchiveKind::BinHexOverCompactPro,
        ) => {
            let banner = b"(This file must be converted with BinHex";
            head[..head.len().min(4096)]
                .windows(banner.len())
                .any(|w| w == banner)
        }
        Some(MacArchiveKind::Sea) | None => false,
        Some(_) => true,
    }
}

/// Whether the start of `entry` is a Mac archive; a failed read counts as "not one".
pub fn sniff(fs: &mut dyn Filesystem, entry: &FileEntry) -> Option<MacArchiveKind> {
    let bytes = fs.read_file(entry, SNIFF_LIMIT).ok()?;
    detect_mac_archive(&bytes)
}

/// Copy `entry` to a temp file, check it is a Mac archive, and open it from there; the error is a
/// status line. Nothing is held in memory but one fork at a time (ARC-010).
pub fn read(
    fs: &mut dyn Filesystem,
    entry: &FileEntry,
    purpose: ArchiveUse,
) -> Result<ArchiveRead, String> {
    let raw = spool(fs, entry).map_err(|e| format!("Read failed: {e}"))?;
    let kind = mac_extract::detect_data(&raw).ok_or_else(|| match purpose {
        ArchiveUse::Browse => format!("{} is not a recognized Mac archive.", entry.name),
        ArchiveUse::Extract => format!(
            "{} is not a recognized Mac archive (use Extract File to save raw bytes).",
            entry.name
        ),
    })?;
    let keep_raw = match purpose {
        ArchiveUse::Browse => None,
        ArchiveUse::Extract => Some(raw.sub(0, raw.len()).map_err(|e| e.to_string())?),
    };
    let (bytes, archive) =
        mac_extract::open_data(raw).map_err(|e| format!("{} decode failed: {e}", entry.name))?;
    Ok(ArchiveRead {
        kind,
        raw: keep_raw,
        bytes,
        archive,
    })
}

/// `entry` streamed into a temp file that the returned data reads from and deletes when dropped.
fn spool(fs: &mut dyn Filesystem, entry: &FileEntry) -> anyhow::Result<arc_mac::data::ArchiveData> {
    let mut tmp = tempfile::Builder::new()
        .prefix("rusty-archive-")
        .tempfile()?;
    {
        let mut out = std::io::BufWriter::new(tmp.as_file_mut());
        fs.write_file_to(entry, &mut out)?;
        std::io::Write::flush(&mut out)?;
    }
    let file = tmp.reopen()?;
    arc_mac::data::ArchiveData::temp_file(file, tmp.into_temp_path())
}
