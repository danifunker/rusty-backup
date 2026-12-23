//! CP/M 2.2 / 3.0 filesystem — the FAT-less floppy filesystem shipped
//! on every CP/M-era 8-bit machine the MiSTer project supports
//! (Altair8800, Amstrad CPC / PCW, Tatung Einstein, SVI-328, MultiComp,
//! ZX-Spectrum +3DOS).
//!
//! One engine handles all of them via a per-machine **Disk Parameter
//! Block (DPB)** registry; see [`super::cpm_diskdefs`] for the shipped
//! presets. The DPB tells the FS where the directory lives, what an
//! allocation block is, and how many blocks the disk has. Without one,
//! every CP/M-format disk is unparseable noise.
//!
//! ## On-disk layout
//!
//! ```text
//! reserved tracks (DPB.off) — boot blocks / CCP image / BDOS image
//! data tracks                — allocation blocks of (128 << bsh) bytes:
//!     block 0..N (per DPB.al0/al1 bitmap)  — directory: 32-B entries
//!     remaining blocks                      — file data
//! ```
//!
//! ## Directory entry (32 B)
//!
//! ```text
//! 0       user number (0..15) or 0xE5 = deleted/empty
//! 1..9    filename, 8 chars ASCII, space-padded; high bit reserved
//! 9..12   extension, 3 chars; high bits = read-only / system / archive
//! 12      Xl — extent number low byte
//! 13      Bc — byte count in last record (CP/M 3 only; CP/M 2.2 = 0)
//! 14      Xh — extent number high byte
//! 15      Rc — record count in this extent (records of 128 B)
//! 16..32  allocation map — 16 byte block ptrs OR 8 word block ptrs
//!         (word ptrs when DPB.dsm >= 256)
//! ```
//!
//! A file may span many extents (same name + same user, different
//! `Xl|Xh<<5`). To read a file we sort its extents by extent number
//! and concatenate their data blocks.
//!
//! All multi-byte fields are **little-endian**. Filenames are ASCII
//! upper-case by convention (CP/M's CCP uppercases input).

use std::collections::HashSet;
use std::io::{Read, Seek, SeekFrom, Write};

use super::cpm_diskdefs::Dpb;
use disk_core::entry::{EntryType, FileEntry};
use disk_core::filesystem::{
    CreateDirectoryOptions, CreateFileOptions, EditableFilesystem, Filesystem, FilesystemError,
};
use disk_core::fsck::{FsckIssue, FsckResult, FsckStats, RepairReport};

/// One CP/M directory entry, decoded.
#[derive(Debug, Clone)]
pub struct CpmDirEntry {
    /// 0..15 = active user, 0xE5 = deleted, other = invalid (skipped).
    pub user: u8,
    /// 8-char filename (ASCII, spaces padded). Hi-bits stripped.
    pub name: String,
    /// 3-char extension (ASCII). Hi-bits stripped.
    pub ext: String,
    /// File attribute bits derived from the high bits of the
    /// extension chars: 0x80 = read-only, 0x40 = system, 0x20 = archive.
    pub attrs: u8,
    /// Combined extent number = Xl | (Xh << 5).
    pub extent: u16,
    /// Record count (128-B records) in this extent.
    pub record_count: u8,
    /// Byte count in last record (CP/M 3 only). 0 means "use Rc * 128".
    pub byte_count: u8,
    /// Allocation block pointers. 8 or 16 entries depending on
    /// DPB.uses_word_pointers().
    pub block_ptrs: Vec<u16>,
}

impl CpmDirEntry {
    /// True if this entry's user byte marks it as active (not deleted
    /// or uninitialized).
    pub fn is_active(&self) -> bool {
        self.user < 16
    }

    /// An unused slot: only 0xE5 marks one. Labels (0x20), timestamps (0x21), CP/M 3 passwords
    /// and ZSDOS user areas 16..31 are in use (CPM-001).
    pub fn is_free_slot(&self) -> bool {
        self.user == 0xE5
    }

    /// Entries whose block pointers are allocation: files in user areas 0..31.
    pub fn owns_blocks(&self) -> bool {
        self.user < 32
    }

    /// "<name>.<ext>" trimmed (CP/M-style), with attribute high-bits
    /// stripped.
    pub fn formatted_name(&self) -> String {
        let n = self.name.trim_end();
        let e = self.ext.trim_end();
        if e.is_empty() {
            n.to_string()
        } else {
            format!("{n}.{e}")
        }
    }
}

/// Parse a 32-byte directory entry. Caller picks the byte vs word
/// pointer layout via the DPB.
pub fn parse_dir_entry(buf: &[u8; 32], dpb: &Dpb) -> CpmDirEntry {
    let user = buf[0];
    let mut name_chars = [0u8; 8];
    let mut ext_chars = [0u8; 3];
    let mut attrs = 0u8;
    for (i, b) in buf[1..9].iter().enumerate() {
        // CP/M itself doesn't use high bits on the filename, but some
        // implementations stash markers. Strip for display.
        name_chars[i] = b & 0x7F;
    }
    for (i, b) in buf[9..12].iter().enumerate() {
        let bare = b & 0x7F;
        ext_chars[i] = bare;
        if b & 0x80 != 0 {
            attrs |= match i {
                0 => 0x80, // R/O
                1 => 0x40, // SYS
                2 => 0x20, // ARC
                _ => 0,
            };
        }
    }
    let xl = buf[12];
    let bc = buf[13];
    let xh = buf[14];
    let rc = buf[15];
    let extent = (xl as u16) | ((xh as u16) << 5);

    let block_ptrs: Vec<u16> = if dpb.uses_word_pointers() {
        (0..8)
            .map(|i| u16::from_le_bytes([buf[16 + i * 2], buf[17 + i * 2]]))
            .collect()
    } else {
        (0..16).map(|i| buf[16 + i] as u16).collect()
    };

    CpmDirEntry {
        user,
        name: String::from_utf8_lossy(&name_chars).to_string(),
        ext: String::from_utf8_lossy(&ext_chars).to_string(),
        attrs,
        extent,
        record_count: rc,
        byte_count: bc,
        block_ptrs,
    }
}

/// Write `de` back over the bytes it was read from: an unchanged entry keeps them exactly (SFCB
/// dates, label mode bits), and a changed one keeps the f1'-f8' attribute bits of its name.
fn encode_dir_entry_onto(base: &[u8; 32], de: &CpmDirEntry, dpb: &Dpb) -> [u8; 32] {
    let old = parse_dir_entry(base, dpb);
    let unchanged = old.user == de.user
        && old.name == de.name
        && old.ext == de.ext
        && old.attrs == de.attrs
        && old.extent == de.extent
        && old.record_count == de.record_count
        && old.byte_count == de.byte_count
        && old.block_ptrs == de.block_ptrs;
    if unchanged {
        return *base;
    }
    let mut out = encode_dir_entry(de, dpb);
    // Live entries keep the name's interface attributes; a deleted one keeps its old bytes.
    if de.user != 0xE5 && old.user != 0xE5 && old.name == de.name {
        for i in 1..9 {
            out[i] |= base[i] & 0x80;
        }
    }
    out
}

/// Serialize a directory entry to 32 bytes for write-back.
fn encode_dir_entry(de: &CpmDirEntry, dpb: &Dpb) -> [u8; 32] {
    let mut buf = [0u8; 32];
    buf[0] = de.user;
    // Pad-or-truncate filename and extension.
    let name_bytes = de.name.as_bytes();
    for i in 0..8 {
        buf[1 + i] = if i < name_bytes.len() {
            name_bytes[i]
        } else {
            b' '
        };
    }
    let ext_bytes = de.ext.as_bytes();
    for i in 0..3 {
        let bare = if i < ext_bytes.len() {
            ext_bytes[i]
        } else {
            b' '
        };
        let attr_bit = match i {
            0 if de.attrs & 0x80 != 0 => 0x80,
            1 if de.attrs & 0x40 != 0 => 0x80,
            2 if de.attrs & 0x20 != 0 => 0x80,
            _ => 0,
        };
        buf[9 + i] = bare | attr_bit;
    }
    buf[12] = (de.extent & 0x1F) as u8;
    buf[13] = de.byte_count;
    buf[14] = ((de.extent >> 5) & 0x3F) as u8;
    buf[15] = de.record_count;
    if dpb.uses_word_pointers() {
        for i in 0..8 {
            let v = if i < de.block_ptrs.len() {
                de.block_ptrs[i]
            } else {
                0
            };
            buf[16 + i * 2..18 + i * 2].copy_from_slice(&v.to_le_bytes());
        }
    } else {
        for i in 0..16 {
            buf[16 + i] = if i < de.block_ptrs.len() {
                de.block_ptrs[i] as u8
            } else {
                0
            };
        }
    }
    buf
}

/// Live CP/M reader. Holds the DPB, the in-memory directory, and the
/// reader. Edits go through the in-memory state and flush via
/// `sync_metadata`.
pub struct CpmFilesystem<R: Read + Seek + Send> {
    reader: R,
    partition_offset: u64,
    pub(crate) dpb: Dpb,
    /// All decoded directory entries (active + deleted) in original
    /// on-disk order. Edits push to / mutate this Vec.
    entries: Vec<CpmDirEntry>,
    /// Allocation blocks the image really holds: a preset's data area can run past the
    /// disk, and blocks past its end are never handed out (CPM-006).
    usable_blocks: u32,
    /// Cached directory bytes from disk; needed because the directory
    /// occupies `(al0/al1 bitmap)` block(s) which we re-pack on write.
    dir_bytes_cache: Vec<u8>,
}

impl<R: Read + Seek + Send> CpmFilesystem<R> {
    /// Open the volume against the given DPB preset.
    pub fn open_with_dpb(
        mut reader: R,
        partition_offset: u64,
        dpb: Dpb,
    ) -> Result<Self, FilesystemError> {
        let dir_bytes = read_directory(&mut reader, partition_offset, &dpb)?;
        let mut entries = Vec::with_capacity(dir_bytes.len() / 32);
        // CP/M reads drm+1 entries; anything past them in the directory blocks isn't one.
        for chunk in dir_bytes
            .chunks_exact(32)
            .take(dpb.max_dir_entries() as usize)
        {
            let arr: &[u8; 32] = chunk.try_into().unwrap();
            entries.push(parse_dir_entry(arr, &dpb));
        }
        let image_len = reader
            .seek(SeekFrom::End(0))?
            .saturating_sub(partition_offset);
        let usable_blocks = blocks_that_fit(&dpb, image_len);
        Ok(CpmFilesystem {
            reader,
            partition_offset,
            dpb,
            entries,
            usable_blocks,
            dir_bytes_cache: dir_bytes,
        })
    }

    /// Read allocation block `b` (its first `buf.len()` bytes).
    fn read_block(&mut self, b: u16, buf: &mut [u8]) -> Result<(), FilesystemError> {
        read_block_at(&mut self.reader, self.partition_offset, &self.dpb, b, buf)
    }

    /// Read all 32-byte records that make up the directory and group
    /// them by (user, name, ext). Returns a Vec of (name, total_size,
    /// sorted_extents). Skips deleted/inactive entries.
    fn collect_files(&self) -> Vec<CpmFileGroup> {
        use std::collections::HashMap;
        let mut map: HashMap<(u8, String, String), Vec<&CpmDirEntry>> = HashMap::new();
        for e in &self.entries {
            if !e.is_active() {
                continue;
            }
            let key = (e.user, e.name.clone(), e.ext.clone());
            map.entry(key).or_default().push(e);
        }
        let mut out = Vec::with_capacity(map.len());
        for ((user, name, ext), mut exts) in map {
            exts.sort_by_key(|e| e.extent);
            // Total file size from extents:
            //   for every non-last extent: Rc * 128
            //   for last extent: if Bc != 0 then (Rc - 1) * 128 + Bc
            //                    else Rc * 128
            let mut total: u64 = 0;
            let last_idx = exts.len() - 1;
            for (i, e) in exts.iter().enumerate() {
                let records = entry_records(e, self.dpb.exm);
                if i == last_idx && e.byte_count != 0 {
                    total += records.saturating_sub(1) * 128 + e.byte_count as u64;
                } else {
                    total += records * 128;
                }
            }
            out.push(CpmFileGroup {
                user,
                name,
                ext,
                attrs: exts[0].attrs,
                total_size: total,
                extents: exts.into_iter().cloned().collect(),
            });
        }
        out.sort_by_key(|g| g.formatted_name());
        out
    }

    /// Find a group by formatted name (case-insensitive).
    /// The file named `name` in the user area `entry_location` carries (its top byte, as
    /// `list_directory` sets it): same-named files in two user areas are different files (CPM-008).
    fn find_group(&self, name: &str, entry_location: u64) -> Option<CpmFileGroup> {
        let user = (entry_location >> 56) as u8;
        self.collect_files()
            .into_iter()
            .find(|g| g.user == user && g.formatted_name().eq_ignore_ascii_case(name))
    }

    /// Stream up to `limit` bytes of a file given its grouped extents, one block at a time.
    fn copy_group(
        &mut self,
        group: &CpmFileGroup,
        limit: u64,
        out: &mut dyn std::io::Write,
    ) -> Result<u64, FilesystemError> {
        let mut copied = 0u64;
        let bs = self.dpb.block_size();
        let mut buf = vec![0u8; bs];
        let last_extent_num = group.extents.last().map(|e| e.extent);
        for ext in &group.extents {
            // Bytes covered = sum of non-zero pointers, but trimmed
            // to extent.record_count * 128. The very last extent uses
            // byte_count (CP/M-3) for the trailing trim when non-zero.
            let is_last = Some(ext.extent) == last_extent_num;
            let records = entry_records(ext, self.dpb.exm);
            let bytes_in_ext = if is_last && ext.byte_count != 0 {
                records.saturating_sub(1) * 128 + ext.byte_count as u64
            } else {
                records * 128
            };
            let mut remaining = bytes_in_ext;
            for &ptr in &ext.block_ptrs {
                if ptr == 0 || remaining == 0 {
                    break;
                }
                if ptr as u32 >= self.dpb.total_blocks() {
                    return Err(FilesystemError::InvalidData(format!(
                        "CP/M block pointer {ptr} >= total blocks {}",
                        self.dpb.total_blocks()
                    )));
                }
                if copied >= limit {
                    return Ok(copied);
                }
                let want = (bs as u64).min(remaining).min(limit - copied) as usize;
                self.read_block(ptr, &mut buf[..want])?;
                out.write_all(&buf[..want])?;
                copied += want as u64;
                remaining -= want as u64;
            }
        }
        Ok(copied)
    }
}

/// One CP/M file: collected extents under one (user, name, ext).
#[derive(Debug, Clone)]
struct CpmFileGroup {
    user: u8,
    name: String,
    ext: String,
    attrs: u8,
    total_size: u64,
    extents: Vec<CpmDirEntry>,
}

impl CpmFileGroup {
    fn formatted_name(&self) -> String {
        let n = self.name.trim_end();
        let e = self.ext.trim_end();
        if e.is_empty() {
            n.to_string()
        } else {
            format!("{n}.{e}")
        }
    }
}

/// Records one directory entry covers. With an extent mask (EXM) an entry spans several
/// 16 KiB logical extents: the low EXM bits of its extent number count the full ones before
/// the last, which holds `rc` records.
fn entry_records(e: &CpmDirEntry, exm: u8) -> u64 {
    (e.extent as u64 & exm as u64) * 128 + e.record_count as u64
}

/// Read the directory bytes from disk based on the DPB's al0/al1 bitmap.
fn read_directory<R: Read + Seek>(
    reader: &mut R,
    partition_offset: u64,
    dpb: &Dpb,
) -> Result<Vec<u8>, FilesystemError> {
    // `spt` is records-per-track (128-B records), so reserved-bytes is
    // `off × spt × 128`. The old formula's extra `(sector_size / 128)`
    // factor double-counted for sector_size > 128 (e.g. PCW 512-B sectors
    // landed the directory at 4× the correct byte offset).
    let bs = dpb.block_size();
    let mut out = Vec::new();
    let bitmap = ((dpb.al0 as u16) << 8) | dpb.al1 as u16;
    for b in 0..16 {
        if bitmap & (0x8000 >> b) != 0 {
            let mut buf = vec![0u8; bs];
            read_block_at(reader, partition_offset, dpb, b, &mut buf)?;
            out.extend_from_slice(&buf);
        }
    }
    Ok(out)
}

/// How many allocation blocks lie wholly inside an image of `image_len` bytes.
fn blocks_that_fit(dpb: &Dpb, image_len: u64) -> u32 {
    if super::cpm_diskdefs::skew_table(dpb).is_none() {
        let reserved = dpb.off as u64 * dpb.spt as u64 * 128;
        let fit = image_len.saturating_sub(reserved) / (dpb.block_size() as u64).max(1);
        return dpb.total_blocks().min(fit.min(u64::from(u32::MAX)) as u32);
    }
    // Skewed records are scattered over the track, so a block fits only if every one does.
    let bs = dpb.block_size();
    (0..dpb.total_blocks())
        .take_while(|&b| {
            block_spans(dpb, b as u16, bs)
                .iter()
                .all(|(at, r)| at + r.len() as u64 <= image_len)
        })
        .count() as u32
}

/// Where the first `len` bytes of allocation block `b` lie, as (offset within the volume,
/// range of the block's bytes): one span, or one per sector on a skewed preset.
fn block_spans(dpb: &Dpb, b: u16, len: usize) -> Vec<(u64, std::ops::Range<usize>)> {
    let spt = dpb.spt as u64;
    let reserved = dpb.off as u64 * spt * 128;
    let Some(skew) = super::cpm_diskdefs::skew_table(dpb) else {
        return vec![(reserved + b as u64 * dpb.block_size() as u64, 0..len)];
    };
    // Some blocks start inside a sector, so this goes by records and joins neighbours.
    let per = u64::from(dpb.sector_size / 128).max(1);
    let first = b as u64 * dpb.records_per_block() as u64;
    let mut spans: Vec<(u64, std::ops::Range<usize>)> = Vec::new();
    for i in 0..len.div_ceil(128) {
        // Record `rec` of the data area: its track, then the sector the skew puts it in.
        let rec = first + i as u64;
        let in_track = rec % spt;
        let sector = u64::from(skew[(in_track / per) as usize] - 1);
        let at = reserved + (rec / spt * spt + sector * per + in_track % per) * 128;
        let range = i * 128..len.min((i + 1) * 128);
        // No guard on a `&mut` binding: mrustc (Solaris 9, PowerPC) can't compile one that is then written.
        let joins = spans.last().is_some_and(|(s, r)| *s + r.len() as u64 == at);
        match spans.last_mut() {
            Some((_, last)) if joins => last.end = range.end,
            _ => spans.push((at, range)),
        }
    }
    spans
}

/// Read the first `buf.len()` bytes of allocation block `b`, through the preset's skew.
fn read_block_at<R: Read + Seek>(
    reader: &mut R,
    partition_offset: u64,
    dpb: &Dpb,
    b: u16,
    buf: &mut [u8],
) -> Result<(), FilesystemError> {
    for (at, range) in block_spans(dpb, b, buf.len()) {
        reader.seek(SeekFrom::Start(partition_offset + at))?;
        reader.read_exact(&mut buf[range])?;
    }
    Ok(())
}

// ─────────────────────────── fsck (check + repair) ───────────────────────────

/// Result of walking the directory for consistency. CP/M keeps no on-disk free
/// bitmap — allocation is derived from the directory — so the check is a
/// directory self-consistency pass rather than a bitmap reconciliation.
struct CpmAnalysis {
    /// Directory-entry indices whose status byte is neither a user area (0-15)
    /// nor the empty marker (0xE5) — garbage that can be safely reclaimed.
    invalid: Vec<usize>,
    /// Allocation blocks claimed by more than one entry (or a directory block).
    cross_links: u32,
    /// Block pointers past the last addressable block.
    out_of_range: u32,
    /// Distinct active files (grouped by user + name + extension).
    files: usize,
    used_blocks: usize,
    total_blocks: usize,
}

impl<R: Read + Seek + Send> CpmFilesystem<R> {
    /// Recompute allocation from the directory (mirrors `free_blocks`, but
    /// flags conflicts instead of silently absorbing them).
    fn analyze(&self) -> CpmAnalysis {
        let total = self.dpb.total_blocks() as usize;
        let bitmap = ((self.dpb.al0 as u16) << 8) | self.dpb.al1 as u16;
        // owner[b] = Some(index) once claimed; usize::MAX marks a directory block.
        let mut owner: Vec<Option<usize>> = vec![None; total];
        for b in 0..16u16 {
            if bitmap & (0x8000 >> b) != 0 && (b as usize) < total {
                owner[b as usize] = Some(usize::MAX);
            }
        }
        let mut invalid = Vec::new();
        let mut cross_links = 0u32;
        let mut out_of_range = 0u32;
        let mut files: HashSet<(u8, String, String)> = HashSet::new();
        for (i, e) in self.entries.iter().enumerate() {
            if e.user == 0xE5 {
                continue; // empty slot
            }
            // CP/M 3 special directory entries carry no allocation blocks:
            // 0x20 = disk label, 0x21 = SFCB (date/time stamp). They are valid,
            // so they are neither files nor invalid.
            if e.user == 0x20 || e.user == 0x21 {
                continue;
            }
            // 16..31 are CP/M 3 password entries or ZSDOS / P2DOS user areas: in use, so never
            // "repaired" away. Only bytes past 0x21 (other than 0xE5) are garbage.
            if e.user > 0x21 {
                invalid.push(i);
                continue;
            }
            if e.user >= 16 && !e.owns_blocks() {
                continue;
            }
            files.insert((e.user, e.name.clone(), e.ext.clone()));
            for &ptr in &e.block_ptrs {
                if ptr == 0 {
                    continue;
                }
                if (ptr as usize) >= total {
                    out_of_range += 1;
                    continue;
                }
                match owner[ptr as usize] {
                    None => owner[ptr as usize] = Some(i),
                    Some(_) => cross_links += 1,
                }
            }
        }
        let used_blocks = owner.iter().filter(|o| o.is_some()).count();
        CpmAnalysis {
            invalid,
            cross_links,
            out_of_range,
            files: files.len(),
            used_blocks,
            total_blocks: total,
        }
    }

    /// CP/M integrity check: reconcile the directory against itself — invalid
    /// entries, cross-linked blocks, and out-of-range pointers.
    fn run_fsck(&mut self) -> Result<FsckResult, FilesystemError> {
        let a = self.analyze();
        let mut errors = Vec::new();
        if !a.invalid.is_empty() {
            errors.push(FsckIssue {
                code: "CpmInvalidEntry".into(),
                message: format!(
                    "{} directory entr{} an invalid user/status byte (not 0-15 or 0xE5)",
                    a.invalid.len(),
                    if a.invalid.len() == 1 {
                        "y has"
                    } else {
                        "ies have"
                    }
                ),
                repairable: true,
                debug: false,
            });
        }
        if a.cross_links > 0 {
            errors.push(FsckIssue {
                code: "CpmCrossLink".into(),
                message: format!(
                    "{} allocation block(s) are cross-linked (claimed by more than one file, \
                     or by a directory block)",
                    a.cross_links
                ),
                // No redundant metadata tells us which file truly owns the
                // block, so a cross-link can't be auto-repaired.
                repairable: false,
                debug: false,
            });
        }
        if a.out_of_range > 0 {
            errors.push(FsckIssue {
                code: "CpmBlockOutOfRange".into(),
                message: format!(
                    "{} block pointer(s) point past the last block ({})",
                    a.out_of_range, a.total_blocks
                ),
                repairable: false,
                debug: false,
            });
        }

        let free = a.total_blocks.saturating_sub(a.used_blocks);
        let repairable = errors.iter().any(|e| e.repairable);
        Ok(FsckResult {
            errors,
            warnings: Vec::new(),
            stats: FsckStats {
                files_checked: a.files as u32,
                directories_checked: 1,
                extra: vec![
                    ("free blocks".into(), format!("{free} / {}", a.total_blocks)),
                    (
                        "directory".into(),
                        if a.invalid.is_empty() && a.cross_links == 0 && a.out_of_range == 0 {
                            "consistent".into()
                        } else {
                            "inconsistent".into()
                        },
                    ),
                ],
            },
            repairable,
            orphaned_entries: Vec::new(),
        })
    }
}

impl<R: Read + Seek + Send> Filesystem for CpmFilesystem<R> {
    fn root(&mut self) -> Result<FileEntry, FilesystemError> {
        Ok(FileEntry::new_directory("/".into(), "/".into(), 0))
    }

    fn list_directory(&mut self, entry: &FileEntry) -> Result<Vec<FileEntry>, FilesystemError> {
        if entry.path != "/" {
            return Ok(Vec::new()); // CP/M is flat.
        }
        let mut out = Vec::new();
        for g in self.collect_files() {
            let name = g.formatted_name();
            let mut fe = FileEntry::new_file(
                name.clone(),
                format!("/{name}"),
                g.total_size,
                u64::from_be_bytes([g.user, 0, 0, 0, 0, 0, 0, 0]),
            );
            if g.attrs & 0x80 != 0 {
                fe.special_type = Some("R/O".to_string());
            }
            out.push(fe);
        }
        Ok(out)
    }

    fn read_file(
        &mut self,
        entry: &FileEntry,
        max_bytes: usize,
    ) -> Result<Vec<u8>, FilesystemError> {
        let group = self
            .find_group(&entry.name, entry.location)
            .ok_or_else(|| {
                FilesystemError::NotFound(format!("CP/M file {} not found", entry.name))
            })?;
        let mut data = Vec::with_capacity((group.total_size as usize).min(max_bytes));
        self.copy_group(&group, max_bytes as u64, &mut data)?;
        Ok(data)
    }

    fn write_file_to(
        &mut self,
        entry: &FileEntry,
        writer: &mut dyn std::io::Write,
    ) -> Result<u64, FilesystemError> {
        let group = self
            .find_group(&entry.name, entry.location)
            .ok_or_else(|| {
                FilesystemError::NotFound(format!("CP/M file {} not found", entry.name))
            })?;
        self.copy_group(&group, u64::MAX, writer)
    }

    fn validate_name(&self, name: &str) -> Result<(), FilesystemError> {
        validate_cpm_name(name).map(|_| ())
    }
    fn fs_type(&self) -> &str {
        "CP/M"
    }

    fn volume_label(&self) -> Option<&str> {
        Some(self.dpb.name)
    }

    fn total_size(&self) -> u64 {
        self.dpb.data_bytes()
    }

    fn used_size(&self) -> u64 {
        let mut bytes: u64 = 0;
        for g in self.collect_files() {
            bytes += g.total_size;
        }
        bytes
    }

    fn fsck(&mut self) -> Option<Result<FsckResult, FilesystemError>> {
        Some(self.run_fsck())
    }
}

// ============================================================================
// EditableFilesystem (Add/Delete)
// ============================================================================

/// Validate a candidate "NAME.EXT" filename for `create_file`. Returns
/// (name_8, ext_3) padded with spaces and upper-cased. No `:` (drive-
/// separator), no path components.
fn validate_cpm_name(name: &str) -> Result<(String, String), FilesystemError> {
    if name.is_empty() {
        return Err(FilesystemError::InvalidData("empty filename".into()));
    }
    if name.contains('/') || name.contains('\\') || name.contains(':') {
        return Err(FilesystemError::InvalidData(format!(
            "filename '{name}' may not contain '/', '\\\\', or ':'"
        )));
    }
    let (n, e) = match name.rsplit_once('.') {
        Some((n, e)) => (n.to_string(), e.to_string()),
        None => (name.to_string(), String::new()),
    };
    if n.is_empty() || n.len() > 8 {
        return Err(FilesystemError::InvalidData(format!(
            "name part '{n}' must be 1..8 chars"
        )));
    }
    if e.len() > 3 {
        return Err(FilesystemError::InvalidData(format!(
            "ext part '{e}' must be <= 3 chars"
        )));
    }
    for c in n.chars().chain(e.chars()) {
        // The CCP parses these as wildcards or separators, so a file named with one is unreachable.
        if !c.is_ascii()
            || !(0x20..=0x7E).contains(&(c as u8))
            || c.is_ascii_whitespace()
            || "<>.,;:=?*[]|\"".contains(c)
        {
            return Err(FilesystemError::InvalidData(format!(
                "filename '{name}' contains invalid char '{c}'"
            )));
        }
    }
    let upper_n = n.to_ascii_uppercase();
    let upper_e = e.to_ascii_uppercase();
    let padded_n = format!("{:<8}", upper_n);
    let padded_e = format!("{:<3}", upper_e);
    Ok((padded_n, padded_e))
}

impl<R: Read + Write + Seek + Send> CpmFilesystem<R> {
    /// Free blocks: the set of allocation-block indices not pointed at
    /// by any active directory entry (and excluding the directory
    /// blocks themselves).
    fn free_blocks(&self) -> Vec<u16> {
        let total = self.usable_blocks as u16;
        let bitmap = ((self.dpb.al0 as u16) << 8) | self.dpb.al1 as u16;
        let mut used = vec![false; total as usize];
        for b in 0..16u16 {
            if bitmap & (0x8000 >> b) != 0 && (b as u32) < total as u32 {
                used[b as usize] = true;
            }
        }
        for e in &self.entries {
            if !e.owns_blocks() {
                continue;
            }
            for &ptr in &e.block_ptrs {
                if ptr != 0 && (ptr as u32) < total as u32 {
                    used[ptr as usize] = true;
                }
            }
        }
        (0..total).filter(|&i| !used[i as usize]).collect()
    }

    /// Write `buf` as the start of allocation block `b`.
    fn write_block(&mut self, b: u16, buf: &[u8]) -> Result<(), FilesystemError> {
        let (part, dpb) = (self.partition_offset, self.dpb);
        for (at, range) in block_spans(&dpb, b, buf.len()) {
            self.reader.seek(SeekFrom::Start(part + at))?;
            self.reader.write_all(&buf[range])?;
        }
        Ok(())
    }

    /// Write data into the named extent's block pointers.
    /// Copy `len` bytes of `data` into the blocks `ptrs`, one block at a time, zero-padding the last.
    fn write_blocks_from(
        &mut self,
        ptrs: &[u16],
        data: &mut dyn std::io::Read,
        len: u64,
    ) -> Result<(), FilesystemError> {
        let bs = self.dpb.block_size();
        let mut left = len;
        let mut chunk = vec![0u8; bs];
        for &ptr in ptrs {
            if ptr == 0 || left == 0 {
                continue;
            }
            let want = (bs as u64).min(left) as usize;
            chunk.fill(0);
            data.read_exact(&mut chunk[..want])?;
            self.write_block(ptr, &chunk)?;
            left -= want as u64;
        }
        Ok(())
    }

    /// Re-pack the entries Vec back into directory bytes and write to disk.
    fn dir_write_back(&mut self) -> Result<(), FilesystemError> {
        // Recompute the directory byte buffer from the entries Vec.
        let mut new_bytes = self.dir_bytes_cache.clone();
        for (i, e) in self.entries.iter().enumerate() {
            let off = i * 32;
            if off + 32 > new_bytes.len() {
                return Err(FilesystemError::InvalidData(
                    "directory full: more entries than DPB.drm".into(),
                ));
            }
            let base: [u8; 32] = new_bytes[off..off + 32].try_into().expect("32 bytes");
            let bytes = encode_dir_entry_onto(&base, e, &self.dpb);
            new_bytes[off..off + 32].copy_from_slice(&bytes);
        }
        self.dir_bytes_cache = new_bytes.clone();
        // Write back to the blocks indicated by al0/al1.
        let bs = self.dpb.block_size();
        let bitmap = ((self.dpb.al0 as u16) << 8) | self.dpb.al1 as u16;
        let mut written = 0usize;
        for b in 0..16 {
            if bitmap & (0x8000 >> b) != 0 {
                let want = bs.min(new_bytes.len() - written);
                if want == 0 {
                    break;
                }
                // Pad the rest of the block with 0xE5, CP/M's "deleted" marker.
                let mut block = vec![0xE5u8; bs];
                block[..want].copy_from_slice(&new_bytes[written..written + want]);
                self.write_block(b, &block)?;
                written += want;
            }
        }
        Ok(())
    }

    /// Repair what CP/M safely can: reclaim directory entries whose status byte
    /// is neither a user area nor `0xE5` (garbage) by marking them deleted.
    /// Cross-links and out-of-range pointers have no redundant metadata to
    /// recover from, so they are surfaced as unrepairable rather than guessed.
    fn run_repair(&mut self) -> Result<RepairReport, FilesystemError> {
        let a = self.analyze();
        let unrepairable = (a.cross_links + a.out_of_range) as usize;
        let mut reclaimed = 0u32;
        for &idx in &a.invalid {
            self.entries[idx].user = 0xE5;
            reclaimed += 1;
        }
        let mut fixes = Vec::new();
        if reclaimed > 0 {
            self.dir_write_back()?;
            self.reader.flush()?;
            fixes.push(format!(
                "reclaimed {reclaimed} invalid directory entr{} (marked deleted)",
                if reclaimed == 1 { "y" } else { "ies" }
            ));
        }
        Ok(RepairReport {
            fixes_applied: fixes,
            fixes_failed: Vec::new(),
            unrepairable_count: unrepairable,
        })
    }
}

impl<R: Read + Write + Seek + Send> EditableFilesystem for CpmFilesystem<R> {
    fn as_filesystem(&self) -> &dyn disk_core::filesystem::Filesystem {
        self
    }
    fn as_filesystem_mut(&mut self) -> &mut dyn disk_core::filesystem::Filesystem {
        self
    }
    fn create_file(
        &mut self,
        parent: &FileEntry,
        name: &str,
        data: &mut dyn std::io::Read,
        data_len: u64,
        _options: &CreateFileOptions,
    ) -> Result<FileEntry, FilesystemError> {
        if parent.path != "/" {
            return Err(FilesystemError::Unsupported(
                "CP/M is flat; only the root accepts new files".into(),
            ));
        }
        let (n8, e3) = validate_cpm_name(name)?;
        if self
            .collect_files()
            .iter()
            .any(|g| g.name.eq_ignore_ascii_case(&n8) && g.ext.eq_ignore_ascii_case(&e3))
        {
            return Err(FilesystemError::InvalidData(format!(
                "CP/M file '{name}' already exists"
            )));
        }
        // The data streams into its blocks below rather than being held in memory (CPM-013).
        let len = usize::try_from(data_len)
            .map_err(|_| FilesystemError::DiskFull(format!("{name} is too large for CP/M")))?;

        // Round up to record (128 B) boundary for record-count accounting.
        let total_records = len.div_ceil(128) as u32;
        let bytes_in_last_record = (len % 128) as u8;

        // Allocate blocks (none for an empty file, which still gets its one entry).
        let bs = self.dpb.block_size();
        let blocks_needed = len.div_ceil(bs);
        let free = self.free_blocks();
        if free.len() < blocks_needed {
            return Err(FilesystemError::InvalidData(format!(
                "out of space: need {blocks_needed} blocks, have {} free",
                free.len()
            )));
        }
        let picked: Vec<u16> = free.into_iter().take(blocks_needed).collect();

        // One entry holds 16 or 8 block pointers and covers EXM + 1 logical 16 KiB extents of
        // 128 records each; whichever is smaller bounds it (EXM 0: one extent per entry).
        let records_per_block = self.dpb.records_per_block();
        let ptrs_per_ext = if self.dpb.uses_word_pointers() { 8 } else { 16 };
        let logical_per_entry = u32::from(self.dpb.exm) + 1;
        let records_per_extent =
            (ptrs_per_ext as u32 * records_per_block).min(logical_per_entry * 128);

        // The directory is what its al0/al1 blocks hold, even if drm claims more (CPM-007).
        let max_entries =
            (self.dpb.max_dir_entries() as usize).min(self.dir_bytes_cache.len() / 32);
        if self.entries.len() < max_entries {
            self.entries.resize(
                max_entries,
                CpmDirEntry {
                    user: 0xE5,
                    name: " ".repeat(8),
                    ext: " ".repeat(3),
                    attrs: 0,
                    extent: 0,
                    record_count: 0,
                    byte_count: 0,
                    block_ptrs: if self.dpb.uses_word_pointers() {
                        vec![0u16; 8]
                    } else {
                        vec![0u16; 16]
                    },
                },
            );
        }

        // Every extent needs a slot: check them all before any data is written (CPM-009).
        let extents_needed = (total_records.div_ceil(records_per_extent) as usize).max(1);
        let free_slots = self.entries.iter().filter(|e| e.is_free_slot()).count();
        if free_slots < extents_needed {
            return Err(FilesystemError::DiskFull(format!(
                "CP/M directory full: {name} needs {extents_needed} entries, {free_slots} free"
            )));
        }
        if len > 0 {
            // Directory entries are written only after this, so a short source leaves no file.
            self.write_blocks_from(&picked, data, data_len)?;
        }
        // A source longer than `data_len` is refused, as before streaming, not cut short.
        if data.read(&mut [0u8; 1])? > 0 {
            return Err(FilesystemError::InvalidData(format!(
                "{name}: the source holds more than the {data_len} bytes declared"
            )));
        }

        let mut records_left = total_records;
        let mut block_cursor = 0usize;
        let mut ext_idx: u16 = 0;
        // An empty file is one entry with no records.
        let mut first = true;
        while records_left > 0 || first {
            first = false;
            let slot = self.entries.iter().position(|e| e.is_free_slot());
            let Some(idx) = slot else {
                return Err(FilesystemError::InvalidData(
                    "directory full: no free entry slot for new extent".into(),
                ));
            };
            // Records covered by this extent.
            let rc = records_left.min(records_per_extent);
            // Pointer slice for this extent.
            let blocks_for_ext = rc.div_ceil(records_per_block) as usize;
            let take = blocks_for_ext.min(picked.len() - block_cursor);
            let mut ptrs = vec![0u16; ptrs_per_ext];
            ptrs[..take].copy_from_slice(&picked[block_cursor..block_cursor + take]);
            block_cursor += take;
            let is_last = records_left <= records_per_extent;
            let bc = if is_last { bytes_in_last_record } else { 0 };
            // The entry's extent number is the last logical extent it reaches, and its record
            // count covers only that one: the inverse of `entry_records`.
            let entry_records = rc;
            let used = entry_records.div_ceil(128).max(1);
            self.entries[idx] = CpmDirEntry {
                user: 0,
                name: n8.clone(),
                ext: e3.clone(),
                attrs: 0,
                extent: ext_idx * logical_per_entry as u16 + (used - 1) as u16,
                record_count: (entry_records - (used - 1) * 128) as u8,
                byte_count: bc,
                block_ptrs: ptrs,
            };
            records_left = records_left.saturating_sub(entry_records);
            ext_idx += 1;
        }

        let formatted = format!("{}.{}", n8.trim_end(), e3.trim_end())
            .trim_end_matches('.')
            .to_string();
        let fe = FileEntry::new_file(formatted.clone(), format!("/{formatted}"), data_len, 0);
        Ok(fe)
    }

    fn create_directory(
        &mut self,
        _parent: &FileEntry,
        _name: &str,
        _options: &CreateDirectoryOptions,
    ) -> Result<FileEntry, FilesystemError> {
        Err(FilesystemError::Unsupported(
            "CP/M has no directory hierarchy - files are addressed by (user, name)".into(),
        ))
    }

    fn delete_entry(
        &mut self,
        parent: &FileEntry,
        entry: &FileEntry,
    ) -> Result<(), FilesystemError> {
        let entry_user = (entry.location >> 56) as u8;
        if parent.path != "/" {
            return Err(FilesystemError::Unsupported(
                "CP/M is flat; only files in the root are deletable".into(),
            ));
        }
        if entry.entry_type != EntryType::File {
            return Err(FilesystemError::InvalidData(
                "CP/M only stores files".into(),
            ));
        }
        let name = &entry.name;
        let (n8, e3) = name
            .rsplit_once('.')
            .map(|(n, e)| {
                (
                    format!("{:<8}", n.to_ascii_uppercase()),
                    format!("{:<3}", e.to_ascii_uppercase()),
                )
            })
            .unwrap_or((
                format!("{:<8}", name.to_ascii_uppercase()),
                "   ".to_string(),
            ));
        let mut hit = false;
        for e in self.entries.iter_mut() {
            if !e.is_active() {
                continue;
            }
            if e.user == entry_user
                && e.name.eq_ignore_ascii_case(&n8)
                && e.ext.eq_ignore_ascii_case(&e3)
            {
                e.user = 0xE5;
                hit = true;
            }
        }
        if !hit {
            return Err(FilesystemError::NotFound(format!(
                "CP/M file '{name}' not in directory"
            )));
        }
        Ok(())
    }

    fn rename(
        &mut self,
        parent: &FileEntry,
        entry: &FileEntry,
        new_name: &str,
    ) -> Result<(), FilesystemError> {
        let entry_user = (entry.location >> 56) as u8;
        if parent.path != "/" {
            return Err(FilesystemError::Unsupported(
                "CP/M is flat; only files in the root are renameable".into(),
            ));
        }
        if entry.entry_type != EntryType::File {
            return Err(FilesystemError::InvalidData(
                "CP/M only stores files".into(),
            ));
        }
        if new_name == entry.name {
            return Ok(());
        }
        let (new_n8, new_e3) = validate_cpm_name(new_name)?;

        // Resolve the entry's current padded (name, ext) the same way
        // delete_entry does, so we can match its directory extents.
        let old = &entry.name;
        let (old_n8, old_e3) = old
            .rsplit_once('.')
            .map(|(n, e)| {
                (
                    format!("{:<8}", n.to_ascii_uppercase()),
                    format!("{:<3}", e.to_ascii_uppercase()),
                )
            })
            .unwrap_or((
                format!("{:<8}", old.to_ascii_uppercase()),
                "   ".to_string(),
            ));

        // Reject a collision with a *different* file group. CP/M folds
        // case (names are stored uppercase), so a case-only rename can
        // never collide with another entry — it resolves to the same
        // (name, ext) we're already on, so it's a no-op skip.
        if (new_n8 != old_n8 || new_e3 != old_e3)
            && self.collect_files().iter().any(|g| {
                g.name.eq_ignore_ascii_case(&new_n8) && g.ext.eq_ignore_ascii_case(&new_e3)
            })
        {
            return Err(FilesystemError::AlreadyExists(new_name.to_string()));
        }

        // A file occupies multiple directory entries (one per extent),
        // all sharing (user, name, ext). Rewrite the name/ext on EVERY
        // matching active extent, preserving the per-entry attribute bits
        // (R/O, SYS, ARC) and all identity fields (extent #, block ptrs).
        let mut hit = false;
        for e in self.entries.iter_mut() {
            if !e.is_active() {
                continue;
            }
            if e.user == entry_user
                && e.name.eq_ignore_ascii_case(&old_n8)
                && e.ext.eq_ignore_ascii_case(&old_e3)
            {
                e.name = new_n8.clone();
                e.ext = new_e3.clone();
                hit = true;
            }
        }
        if !hit {
            return Err(FilesystemError::NotFound(format!(
                "CP/M file '{old}' not in directory"
            )));
        }
        self.dir_write_back()?;
        Ok(())
    }

    fn sync_metadata(&mut self) -> Result<(), FilesystemError> {
        self.dir_write_back()?;
        self.reader.flush()?;
        Ok(())
    }

    fn free_space(&mut self) -> Result<u64, FilesystemError> {
        Ok(self.free_blocks().len() as u64 * self.dpb.block_size() as u64)
    }

    fn repair(&mut self) -> Result<RepairReport, FilesystemError> {
        self.run_repair()
    }
}

/// Build a blank, freshly formatted CP/M volume for the given DPB preset. A
/// blank CP/M disk is simply the reserved (system) tracks plus the data area
/// filled with `0xE5` — the directory lives in the first data block(s), and
/// `0xE5` in the status byte marks every directory slot empty. The result
/// round-trips through [`CpmFilesystem::open_with_dpb`] with an empty catalog.
pub fn create_blank(dpb: Dpb) -> Vec<u8> {
    vec![0xE5u8; blank_size(&dpb) as usize]
}

/// The length of a blank disk: its reserved tracks and data area.
fn blank_size(dpb: &Dpb) -> u64 {
    dpb.off as u64 * dpb.spt as u64 * 128 + data_area_bytes(dpb)
}

/// Bytes the data area takes on disk: whole tracks, as drives and emulators expect, even where
/// the last one has room left over that no block uses.
fn data_area_bytes(dpb: &Dpb) -> u64 {
    let track = dpb.spt as u64 * 128;
    dpb.data_bytes().div_ceil(track) * track
}

/// The streaming form of [`create_blank`]: fills the disk with 0xE5 at `at_offset`, 64 KiB at a
/// time, and returns its length.
pub fn write_blank_into<W: Write + Seek>(
    w: &mut W,
    at_offset: u64,
    dpb: Dpb,
) -> std::io::Result<u64> {
    let size = blank_size(&dpb);
    let chunk = [0xE5u8; 64 * 1024];
    w.seek(SeekFrom::Start(at_offset))?;
    let mut left = size;
    while left > 0 {
        let n = left.min(chunk.len() as u64) as usize;
        w.write_all(&chunk[..n])?;
        left -= n as u64;
    }
    Ok(size)
}

#[cfg(test)]
mod tests {

    #[test]
    fn streaming_a_blank_disk_matches_the_in_memory_one() {
        for dpb in crate::cpm_diskdefs::ALL_PRESETS {
            let mut cur = std::io::Cursor::new(Vec::new());
            let len = write_blank_into(&mut cur, 0, *dpb).unwrap();
            assert_eq!(len as usize, cur.get_ref().len(), "{}", dpb.name);
            assert!(*cur.get_ref() == create_blank(*dpb), "{}", dpb.name);
        }
    }
    use super::super::cpm_diskdefs::AMSTRAD_DATA;
    use super::*;
    use std::io::Cursor;

    /// Build a fresh Amstrad-data-format CP/M disk in memory with one
    /// pre-seeded file "HELLO.TXT" containing 64 bytes of test data.
    /// Uses block 2 for the file data (blocks 0/1 hold the directory
    /// per al0=0xC0).
    fn build_amstrad_disk_with_one_file() -> Vec<u8> {
        let dpb = AMSTRAD_DATA;
        // Disk size: data_bytes + reserved_tracks * spt * 128. `spt` is
        // already in 128-B records, so the reserved bytes are exactly
        // `off × spt × 128` — no further sector-size scaling needed.
        let reserved = dpb.off as usize * dpb.spt as usize * 128;
        let total = reserved + dpb.data_bytes() as usize;
        let mut disk = vec![0xE5u8; total];

        // Zero the data area + reserved area; we used 0xE5 for the
        // entire buffer so directory blocks start as "all empty".
        // Now stamp one active directory entry at offset 0 of block 0.
        let dir_off = reserved; // block 0 starts here
        let mut entry = [0u8; 32];
        entry[0] = 0; // user 0
        entry[1..9].copy_from_slice(b"HELLO   ");
        entry[9..12].copy_from_slice(b"TXT");
        // Xl, Bc, Xh, Rc
        entry[12] = 0; // ext 0
        entry[13] = 0;
        entry[14] = 0;
        // File data at block 2. Define payload first so we can stamp
        // the byte-count (Bc) accurately in the directory entry.
        let payload = b"Hello, CP/M! This is the seed content for our CP/M unit test.\n";
        entry[15] = 1; // 1 record (128 B)
        entry[13] = payload.len() as u8; // CP/M-3 byte count in last record
                                         // Block pointer: byte ptr (AMSTRAD_DATA has dsm = 179 < 256).
        entry[16] = 2; // block 2
        disk[dir_off..dir_off + 32].copy_from_slice(&entry);

        let bs = dpb.block_size();
        let block_off = reserved + 2 * bs;
        disk[block_off..block_off + payload.len()].copy_from_slice(payload);
        disk
    }

    #[test]
    fn opens_seed_disk_and_lists_one_file() {
        let disk = build_amstrad_disk_with_one_file();
        let cur = Cursor::new(disk);
        let mut fs = CpmFilesystem::open_with_dpb(cur, 0, AMSTRAD_DATA).unwrap();
        assert_eq!(fs.fs_type(), "CP/M");
        let root = fs.root().unwrap();
        let entries = fs.list_directory(&root).unwrap();
        assert_eq!(entries.len(), 1);
        assert_eq!(entries[0].name, "HELLO.TXT");
        // 62-byte payload; CP/M-3 Bc = 62 in the directory entry.
        assert_eq!(entries[0].size, 62);
    }

    #[test]
    fn reads_seed_file_byte_exact() {
        let disk = build_amstrad_disk_with_one_file();
        let cur = Cursor::new(disk);
        let mut fs = CpmFilesystem::open_with_dpb(cur, 0, AMSTRAD_DATA).unwrap();
        let root = fs.root().unwrap();
        let entries = fs.list_directory(&root).unwrap();
        let data = fs.read_file(&entries[0], 4096).unwrap();
        assert_eq!(
            &data,
            b"Hello, CP/M! This is the seed content for our CP/M unit test.\n"
        );
    }

    #[test]
    fn parse_dir_entry_extracts_extent_number_correctly() {
        let mut buf = [0u8; 32];
        buf[0] = 0;
        buf[1..9].copy_from_slice(b"FOO     ");
        buf[9..12].copy_from_slice(b"BAR");
        buf[12] = 3; // Xl
        buf[14] = 1; // Xh
        let parsed = parse_dir_entry(&buf, &AMSTRAD_DATA);
        // extent = Xl | Xh << 5 = 3 | 32 = 35.
        assert_eq!(parsed.extent, 35);
        assert_eq!(parsed.user, 0);
        assert!(parsed.is_active());
    }

    #[test]
    fn validate_cpm_name_accepts_8_3_and_rejects_garbage() {
        assert!(validate_cpm_name("FOO.BAR").is_ok());
        assert!(validate_cpm_name("HELLO.TXT").is_ok());
        // No ext.
        assert!(validate_cpm_name("READ").is_ok());
        // Path separator.
        assert!(validate_cpm_name("FOO/BAR").is_err());
        // Too long.
        assert!(validate_cpm_name("ABCDEFGHI.TXT").is_err());
        assert!(validate_cpm_name("FOO.BARS").is_err());
        // Empty.
        assert!(validate_cpm_name("").is_err());
        // Wildcards and CCP separators.
        for bad in ["A*.TXT", "A?.TXT", "A.B.C", "A,B", "A=B", "A[1]"] {
            assert!(validate_cpm_name(bad).is_err(), "{bad}");
        }
    }

    #[test]
    fn create_then_read_round_trips_through_sync() {
        let disk = build_amstrad_disk_with_one_file();
        let mut fs = CpmFilesystem::open_with_dpb(Cursor::new(disk), 0, AMSTRAD_DATA).unwrap();
        let root = fs.root().unwrap();
        let payload = b"created via EditableFilesystem on CP/M".to_vec();
        let mut src = Cursor::new(payload.clone());
        let _fe = fs
            .create_file(
                &root,
                "NEW.TXT",
                &mut src,
                payload.len() as u64,
                &CreateFileOptions::default(),
            )
            .unwrap();
        fs.sync_metadata().unwrap();

        // Reopen the same backing store and prove the new file is there.
        let inner = fs.reader.clone();
        let mut fs2 = CpmFilesystem::open_with_dpb(inner, 0, AMSTRAD_DATA).unwrap();
        let root2 = fs2.root().unwrap();
        let entries = fs2.list_directory(&root2).unwrap();
        let new = entries.iter().find(|e| e.name == "NEW.TXT").unwrap();
        assert_eq!(new.size, payload.len() as u64);
        let got = fs2.read_file(new, 4096).unwrap();
        assert_eq!(got, payload);
    }

    #[test]
    fn delete_marks_user_e5_and_frees_blocks() {
        let disk = build_amstrad_disk_with_one_file();
        let mut fs = CpmFilesystem::open_with_dpb(Cursor::new(disk), 0, AMSTRAD_DATA).unwrap();
        let root = fs.root().unwrap();
        let entries = fs.list_directory(&root).unwrap();
        let target = entries
            .iter()
            .find(|e| e.name == "HELLO.TXT")
            .unwrap()
            .clone();
        let before_free = EditableFilesystem::free_space(&mut fs).unwrap();
        fs.delete_entry(&root, &target).unwrap();
        fs.sync_metadata().unwrap();

        let inner = fs.reader.clone();
        let mut fs2 = CpmFilesystem::open_with_dpb(inner, 0, AMSTRAD_DATA).unwrap();
        let root2 = fs2.root().unwrap();
        let entries = fs2.list_directory(&root2).unwrap();
        assert!(entries.iter().all(|e| e.name != "HELLO.TXT"));
        let after_free = EditableFilesystem::free_space(&mut fs2).unwrap();
        assert!(after_free > before_free, "block 2 should be freed");
    }

    #[test]
    fn create_directory_is_unsupported() {
        let disk = build_amstrad_disk_with_one_file();
        let mut fs = CpmFilesystem::open_with_dpb(Cursor::new(disk), 0, AMSTRAD_DATA).unwrap();
        let root = fs.root().unwrap();
        let err = fs
            .create_directory(&root, "SUB", &CreateDirectoryOptions::default())
            .unwrap_err();
        assert!(matches!(err, FilesystemError::Unsupported(_)));
    }

    #[test]
    fn create_file_rejects_duplicates() {
        let disk = build_amstrad_disk_with_one_file();
        let mut fs = CpmFilesystem::open_with_dpb(Cursor::new(disk), 0, AMSTRAD_DATA).unwrap();
        let root = fs.root().unwrap();
        let mut src = Cursor::new(b"x".to_vec());
        let err = fs
            .create_file(
                &root,
                "HELLO.TXT",
                &mut src,
                1,
                &CreateFileOptions::default(),
            )
            .unwrap_err();
        assert!(matches!(err, FilesystemError::InvalidData(_)));
    }

    #[test]
    fn rename_changes_name_preserves_content() {
        let disk = build_amstrad_disk_with_one_file();
        let mut fs = CpmFilesystem::open_with_dpb(Cursor::new(disk), 0, AMSTRAD_DATA).unwrap();
        let root = fs.root().unwrap();
        let entries = fs.list_directory(&root).unwrap();
        let target = entries
            .iter()
            .find(|e| e.name == "HELLO.TXT")
            .unwrap()
            .clone();
        let original = fs.read_file(&target, 4096).unwrap();
        fs.rename(&root, &target, "GREET.TXT").unwrap();
        fs.sync_metadata().unwrap();

        // Reopen the backing store; old name gone, new name present,
        // contents byte-identical (same blocks).
        let inner = fs.reader.clone();
        let mut fs2 = CpmFilesystem::open_with_dpb(inner, 0, AMSTRAD_DATA).unwrap();
        let root2 = fs2.root().unwrap();
        let entries = fs2.list_directory(&root2).unwrap();
        assert!(entries.iter().all(|e| e.name != "HELLO.TXT"));
        let renamed = entries.iter().find(|e| e.name == "GREET.TXT").unwrap();
        assert_eq!(renamed.size, target.size);
        let got = fs2.read_file(renamed, 4096).unwrap();
        assert_eq!(got, original);
    }

    // ── Create-blank + fsck tests ────────────────────────────────────────

    fn blank_cpm() -> CpmFilesystem<Cursor<Vec<u8>>> {
        CpmFilesystem::open_with_dpb(Cursor::new(create_blank(AMSTRAD_DATA)), 0, AMSTRAD_DATA)
            .unwrap()
    }

    fn active_index(fs: &CpmFilesystem<Cursor<Vec<u8>>>, name: &str) -> usize {
        fs.entries
            .iter()
            .position(|e| e.is_active() && e.name.trim_end() == name)
            .unwrap()
    }

    #[test]
    fn create_blank_cpm_round_trips_through_open() {
        let img = create_blank(AMSTRAD_DATA);
        // amstrad_data: off=0, spt=36, data_bytes = 180 * 1024.
        assert_eq!(img.len(), 184320);
        let mut fs = CpmFilesystem::open_with_dpb(Cursor::new(img), 0, AMSTRAD_DATA).unwrap();
        assert_eq!(fs.fs_type(), "CP/M");
        let root = fs.root().unwrap();
        assert!(fs.list_directory(&root).unwrap().is_empty());
        // 180 blocks - 2 directory blocks (al0 = 0xC0) = 178 free.
        assert_eq!(fs.free_blocks().len(), 178);
    }

    #[test]
    fn a_source_longer_than_declared_is_refused() {
        use crate::cpm_diskdefs::EINSTEIN;
        let mut fs =
            CpmFilesystem::open_with_dpb(Cursor::new(create_blank(EINSTEIN)), 0, EINSTEIN).unwrap();
        let root = fs.root().unwrap();
        let data = vec![7u8; 300];
        for declared in [0u64, 200] {
            let err = fs
                .create_file(
                    &root,
                    "LONG.DAT",
                    &mut &data[..],
                    declared,
                    &Default::default(),
                )
                .unwrap_err();
            assert!(err.to_string().contains("more than"), "{err}");
        }
        assert!(fs.list_directory(&root).unwrap().is_empty());
    }

    /// CPM-010: on IBM 3740 a block's records sit where the skew-6 table puts them, and what is
    /// written there reads back; `altair_8in`, the same geometry unskewed, stays sequential.
    #[test]
    fn ibm_3740_writes_and_reads_through_its_sector_skew() {
        use crate::cpm_diskdefs::IBM_3740;
        let dpb = IBM_3740;
        let mut fs = CpmFilesystem::open_with_dpb(Cursor::new(create_blank(dpb)), 0, dpb).unwrap();
        let root = fs.root().unwrap();
        let data: Vec<u8> = (0..1024u32).map(|i| (i / 128) as u8 + 0x40).collect();
        fs.create_file(&root, "SKEW.DAT", &mut &data[..], 1024, &Default::default())
            .unwrap();
        fs.sync_metadata().unwrap();
        let img = fs.reader.into_inner();
        // Block 2 starts at data record 16: track 2 + 0, logical record 16 -> sector 20.
        let track = 26 * 128;
        let at = 2 * track + (20 - 1) * 128;
        assert!(
            img[at..at + 128].iter().all(|&b| b == 0x40),
            "record 16 not in sector 20"
        );
        let mut fs = CpmFilesystem::open_with_dpb(Cursor::new(img), 0, dpb).unwrap();
        let root = fs.root().unwrap();
        let entry = fs.list_directory(&root).unwrap().remove(0);
        assert_eq!(fs.read_file(&entry, 4096).unwrap(), data);
        assert!(crate::cpm_diskdefs::skew_table(&crate::cpm_diskdefs::ALTAIR_8IN).is_none());
    }

    /// A blank IBM 3740 disk is the full 77 x 26 x 128 bytes, and its last block, scattered by the
    /// skew over the final track, reads and writes without growing the image.
    #[test]
    fn a_blank_ibm_3740_disk_holds_its_last_block() {
        use crate::cpm_diskdefs::IBM_3740;
        let img = create_blank(IBM_3740);
        assert_eq!(img.len(), 256_256);
        let mut fs = CpmFilesystem::open_with_dpb(Cursor::new(img), 0, IBM_3740).unwrap();
        assert_eq!(fs.usable_blocks, IBM_3740.total_blocks());
        let last = IBM_3740.dsm;
        fs.write_block(last, &[0x5A; 1024]).unwrap();
        let mut back = [0u8; 1024];
        fs.read_block(last, &mut back).unwrap();
        assert_eq!(back, [0x5A; 1024]);
        assert_eq!(fs.reader.get_ref().len(), 256_256);
    }

    /// One disk per preset, written by cpmtools 2.23; see `tests/fixtures/cpm/README.md`.
    #[test]
    fn disks_cpmtools_wrote_read_back_and_take_a_file() {
        let text = |tag: &str, len: usize| {
            let mut out: Vec<u8> = Vec::new();
            let mut i = 0;
            while out.len() < len {
                out.extend(format!("{tag} line {i}\r\n").bytes());
                i += 1;
            }
            out.truncate(len);
            out
        };
        let dir = concat!(env!("CARGO_MANIFEST_DIR"), "/../../tests/fixtures/cpm");
        let mut seen = 0;
        for &dpb in crate::cpm_diskdefs::ALL_PRESETS {
            let Ok(raw) = std::fs::read(format!("{dir}/{}.img.zst", dpb.name)) else {
                continue;
            };
            seen += 1;
            let img = zstd::decode_all(&raw[..]).unwrap();
            let size = img.len();
            assert_eq!(blank_size(&dpb), size as u64, "{}", dpb.name);
            let mut fs = CpmFilesystem::open_with_dpb(Cursor::new(img), 0, dpb).unwrap();
            let root = fs.root().unwrap();
            let added = text("ours", 20_000);
            fs.create_file(
                &root,
                "OURS.TXT",
                &mut &added[..],
                20_000,
                &Default::default(),
            )
            .unwrap();
            fs.sync_metadata().unwrap();
            let img = fs.reader.into_inner();
            assert_eq!(img.len(), size, "{}", dpb.name);
            let mut fs = CpmFilesystem::open_with_dpb(Cursor::new(img), 0, dpb).unwrap();
            let list = fs.list_directory(&root).unwrap();
            for (name, want) in [
                ("HELLO.TXT", text("hello", 1280)),
                ("BIG.DAT", text("big", 40_960)),
                ("TINY.COM", text("tiny", 128)),
                ("OURS.TXT", added),
            ] {
                let e = list.iter().find(|e| e.name == name);
                let e = e.unwrap_or_else(|| panic!("{}: no {name}", dpb.name));
                let data = fs.read_file(e, usize::MAX).unwrap();
                // CP/M counts records, not bytes.
                assert!(data[..want.len()] == want, "{}: {name}", dpb.name);
            }
            assert_eq!(list.len(), 4, "{}", dpb.name);
        }
        assert_eq!(seen, 33);
    }

    /// EXM 1 (Einstein): an entry covers two logical extents, its extent byte names the last one
    /// and its record count only that one, so real CP/M reads back what was written (CPM-005).
    #[test]
    fn writes_on_an_extent_mask_preset_read_back() {
        use crate::cpm_diskdefs::EINSTEIN;
        assert_eq!(EINSTEIN.exm, 1);
        let mut fs =
            CpmFilesystem::open_with_dpb(Cursor::new(create_blank(EINSTEIN)), 0, EINSTEIN).unwrap();
        let root = fs.root().unwrap();
        let data: Vec<u8> = (0..40_000u32).map(|i| (i % 251) as u8).collect();
        fs.create_file(
            &root,
            "BIG.DAT",
            &mut &data[..],
            data.len() as u64,
            &Default::default(),
        )
        .unwrap();
        // 313 records: one entry of 256 (extents 0-1) and one of 57 (extent 2).
        let mine: Vec<(u16, u8)> = fs
            .entries
            .iter()
            .filter(|e| !e.is_free_slot())
            .map(|e| (e.extent, e.record_count))
            .collect();
        assert_eq!(mine, vec![(1, 128), (2, 57)]);
        fs.sync_metadata().unwrap();
        let img = fs.reader.into_inner();
        let mut fs = CpmFilesystem::open_with_dpb(Cursor::new(img), 0, EINSTEIN).unwrap();
        let root = fs.root().unwrap();
        let e = fs.list_directory(&root).unwrap().remove(0);
        assert_eq!(e.size, data.len() as u64);
        assert_eq!(fs.read_file(&e, usize::MAX).unwrap(), data);
        assert!(fs.fsck().unwrap().unwrap().is_clean());
    }

    #[test]
    fn cpm_fsck_clean_blank() {
        let mut fs = blank_cpm();
        let res = fs.fsck().unwrap().unwrap();
        assert!(res.is_clean(), "blank should fsck clean: {:?}", res.errors);
        assert_eq!(res.stats.files_checked, 0);
    }

    #[test]
    fn cpm_fsck_clean_after_writes() {
        let mut fs = blank_cpm();
        let root = fs.root().unwrap();
        let opts = CreateFileOptions::default();
        fs.create_file(
            &root,
            "HELLO.TXT",
            &mut Cursor::new(b"hi there".to_vec()),
            8,
            &opts,
        )
        .unwrap();
        let big = vec![0x42u8; 3000];
        fs.create_file(
            &root,
            "DATA.BIN",
            &mut Cursor::new(big.clone()),
            big.len() as u64,
            &opts,
        )
        .unwrap();
        fs.sync_metadata().unwrap();
        let res = fs.fsck().unwrap().unwrap();
        assert!(res.is_clean(), "post-write errors: {:?}", res.errors);
        assert_eq!(res.stats.files_checked, 2);
    }

    #[test]
    fn cpm_fsck_detects_and_reclaims_invalid_entry() {
        let mut fs = blank_cpm();
        let root = fs.root().unwrap();
        fs.create_file(
            &root,
            "GOOD.TXT",
            &mut Cursor::new(b"data".to_vec()),
            4,
            &CreateFileOptions::default(),
        )
        .unwrap();
        fs.sync_metadata().unwrap();
        // Corrupt the entry's status byte to garbage (not 0-15 and not 0xE5).
        let idx = active_index(&fs, "GOOD");
        fs.entries[idx].user = 0x40;

        let before = fs.fsck().unwrap().unwrap();
        assert!(!before.is_clean());
        assert!(before
            .errors
            .iter()
            .any(|e| e.code == "CpmInvalidEntry" && e.repairable));

        let report = fs.repair().unwrap();
        assert!(!report.fixes_applied.is_empty());
        assert_eq!(report.unrepairable_count, 0);

        // Re-open from disk to confirm the reclaim persisted clean.
        let bytes = fs.reader.clone().into_inner();
        let mut fs2 = CpmFilesystem::open_with_dpb(Cursor::new(bytes), 0, AMSTRAD_DATA).unwrap();
        let after = fs2.fsck().unwrap().unwrap();
        assert!(after.is_clean(), "post-repair errors: {:?}", after.errors);
    }

    #[test]
    fn cpm_fsck_detects_crosslink_and_withholds_repair() {
        let mut fs = blank_cpm();
        let root = fs.root().unwrap();
        let opts = CreateFileOptions::default();
        fs.create_file(&root, "A.TXT", &mut Cursor::new(vec![1u8; 500]), 500, &opts)
            .unwrap();
        fs.create_file(&root, "B.TXT", &mut Cursor::new(vec![2u8; 500]), 500, &opts)
            .unwrap();
        fs.sync_metadata().unwrap();

        // Point one of B's block pointers at a block A already owns.
        let a_idx = active_index(&fs, "A");
        let b_idx = active_index(&fs, "B");
        let a_block = *fs.entries[a_idx]
            .block_ptrs
            .iter()
            .find(|&&p| p != 0)
            .unwrap();
        let b_pos = fs.entries[b_idx]
            .block_ptrs
            .iter()
            .position(|&p| p != 0)
            .unwrap();
        fs.entries[b_idx].block_ptrs[b_pos] = a_block;

        let res = fs.fsck().unwrap().unwrap();
        assert!(!res.is_clean());
        assert!(res.errors.iter().any(|e| e.code == "CpmCrossLink"));

        let report = fs.repair().unwrap();
        assert!(report.unrepairable_count > 0);
    }

    #[test]
    fn cpm_fsck_detects_out_of_range_block() {
        let mut fs = blank_cpm();
        let root = fs.root().unwrap();
        fs.create_file(
            &root,
            "F.TXT",
            &mut Cursor::new(vec![9u8; 200]),
            200,
            &CreateFileOptions::default(),
        )
        .unwrap();
        let idx = active_index(&fs, "F");
        let pos = fs.entries[idx]
            .block_ptrs
            .iter()
            .position(|&p| p != 0)
            .unwrap();
        fs.entries[idx].block_ptrs[pos] = 9999; // far past the 180-block ceiling

        let res = fs.fsck().unwrap().unwrap();
        assert!(!res.is_clean());
        assert!(res.errors.iter().any(|e| e.code == "CpmBlockOutOfRange"));
    }
}
