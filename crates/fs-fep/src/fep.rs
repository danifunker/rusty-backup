//! The Symbolics FEP file system (FEPFS), the one Ivory Lisp Machines (the XL1200, MacIvory)
//! keep on their disks for the FEP's own files, world loads, paging files and LMFS partitions.
//!
//! ## Layout
//!
//! A disk is 1280-byte blocks numbered by DPN from 0. An image is a SCSI2SD dump: block n at
//! byte `n * 1536`, the last 256 bytes of each slot padding (a plain dump at 1280 is read too).
//! File-system blocks are 320 little-endian 32-bit words, each starting with a header: id
//! (four characters), header version, page count, timestamp, sequence number.
//!
//! - **Label** (`LABL`, blocks 0, 1 and 2, all the same): cylinders (word 5), heads (6),
//!   blocks per track (7), creation date (8), author (9-15), pack name (16-23), comment
//!   (24-47), root directory header (48), FEP kernel header (53). Size = the product of the
//!   geometry.
//! - **File header** (`FEPF`): owning directory's sequence number (5), version (6), type (7,
//!   four characters), creation date (8), author (9-15), name (16-23, 32 characters), comment
//!   (24-47), length in bytes (48; 0 for a partition, whose blocks are all data), flags (49:
//!   1 directory, 2 don't delete, 4 fixed, 8 deleted), map entries (50), then two words an
//!   entry from 51: block count in bits 23:0 (bit 24 marks an indirect `FEPP` block of more
//!   entries), then the first DPN.
//! - **Directory page** (`FEPD`): page number (5), entry count (13), then 11-word entries
//!   from 14: name (8 words), type, version, header DPN. 27 to a page.
//! - **Free map**: the root's `FREE-PAGES.FEP`, one bit a block (1 = in use), 10240 a block.
//! - **Sequence numbers**: `SEQUENCE-NUMBER.FEP`, word 0 of its first block, the last handed out.
//!
//! Strings are four characters a word, low byte first, NUL-padded; times are universal time
//! (seconds since 1900). Source: the MiSTer XL1200 core's `docs/NOTES.md`, which reads them off
//! Genera 8.3's `l-sys/fep-stream.lisp`; its `tools/fepfs.py` is the check these files pass.

use std::collections::HashSet;
use std::io::{Read, Seek, SeekFrom, Write};

use disk_core::entry::FileEntry;
use disk_core::filesystem::{
    CreateDirectoryOptions, CreateFileOptions, EditableFilesystem, Filesystem, FilesystemError,
};
use disk_core::fsck::{FsckIssue, FsckResult, FsckStats, RepairReport};

pub const BLOCK: u64 = 1280;
pub const STRIDE: u64 = 1536;
const WORDS: usize = 320;
const UT_EPOCH: u64 = 2_208_988_800;
const DPN_MASK: u32 = 0x07FF_FFFF;
const INDIRECT: u32 = 1 << 24;
const BITS_PER_MAP_BLOCK: u64 = 32 * WORDS as u64;

const ID: usize = 0;
const HVERSION: usize = 1;
const NPAGES: usize = 2;
const TIMESTAMP: usize = 3;
const SEQUENCE: usize = 4;
const L_NCYL: usize = 5;
const L_NHEADS: usize = 6;
const L_NPPT: usize = 7;
const L_CDATE: usize = 8;
const L_AUTHOR: (usize, usize) = (9, 16);
const L_PACK: (usize, usize) = (16, 24);
const L_COMMENT: (usize, usize) = (24, 48);
const L_ROOT: usize = 48;
const F_OWNER: usize = 5;
const F_VERSION: usize = 6;
const F_TYPE: usize = 7;
const F_CDATE: usize = 8;
const F_AUTHOR: (usize, usize) = (9, 16);
const F_NAME: (usize, usize) = (16, 24);
const F_LENGTH: usize = 48;
const F_FLAGS: usize = 49;
const F_NENTRIES: usize = 50;
const F_MAP: usize = 51;
const MAP_MAX: usize = (WORDS - F_MAP) / 2;
const FL_DIRECTORY: u32 = 1;
const FL_DONT_DELETE: u32 = 2;
const D_PAGE: usize = 5;
const D_NENTRIES: usize = 13;
const D_ENTRY: usize = 14;
const D_ESIZE: usize = 11;
const D_MAX: usize = (WORDS - D_ENTRY) / D_ESIZE;

type Words = Vec<u32>;

fn err(msg: impl Into<String>) -> FilesystemError {
    FilesystemError::InvalidData(format!("FEP: {}", msg.into()))
}

fn get_string(ws: &[u32], (a, b): (usize, usize)) -> String {
    let bytes: Vec<u8> = ws[a..b].iter().flat_map(|w| w.to_le_bytes()).collect();
    let end = bytes.iter().position(|&c| c == 0).unwrap_or(bytes.len());
    bytes[..end].iter().map(|&c| c as char).collect()
}

fn set_string(ws: &mut [u32], (a, b): (usize, usize), s: &str) -> Result<(), FilesystemError> {
    let raw: Vec<u8> = s.chars().map(|c| c as u32 as u8).collect();
    if raw.len() > 4 * (b - a) || s.chars().any(|c| c as u32 > 0xFF) {
        return Err(err(format!(
            "{s:?} is longer than {} characters",
            4 * (b - a)
        )));
    }
    for (k, w) in ws[a..b].iter_mut().enumerate() {
        let mut four = [0u8; 4];
        for (j, slot) in four.iter_mut().enumerate() {
            *slot = raw.get(4 * k + j).copied().unwrap_or(0);
        }
        *w = u32::from_le_bytes(four);
    }
    Ok(())
}

fn now_ut() -> u32 {
    (disk_core::times::now() + UT_EPOCH) as u32
}

fn id_of(ws: &[u32]) -> [u8; 4] {
    ws[ID].to_le_bytes()
}

/// The slot length of each block in this image, from where the label's copies are; `None`
/// when there is no FEP label at `offset`.
pub fn detect_stride<R: Read + Seek>(r: &mut R, offset: u64) -> Option<u64> {
    let mut id = [0u8; 4];
    let mut at = |pos: u64, id: &mut [u8; 4]| {
        r.seek(SeekFrom::Start(pos)).is_ok() && r.read_exact(id).is_ok() && id == b"LABL"
    };
    if !at(offset, &mut id) {
        return None;
    }
    for stride in [STRIDE, BLOCK] {
        if at(offset + stride, &mut id) {
            return Some(stride);
        }
    }
    Some(STRIDE)
}

/// Whether a FEP label starts at `offset`.
pub fn looks_like_fep<R: Read + Seek>(r: &mut R, offset: u64) -> bool {
    detect_stride(r, offset).is_some()
}

/// One directory entry: where it is and what it names.
#[derive(Debug, Clone)]
struct DirEntry {
    page: u64,
    slot: usize,
    name: String,
    kind: String,
    version: u32,
    header: u64,
}

pub struct FepFilesystem<R: Read + Seek> {
    reader: R,
    offset: u64,
    stride: u64,
    label: Words,
    capacity: u64,
    pack: String,
    map_blocks: Vec<u64>,
    map_words: Vec<Words>,
    map_dirty: HashSet<usize>,
}

impl<R: Read + Seek> FepFilesystem<R> {
    pub fn open(mut reader: R, offset: u64) -> Result<Self, FilesystemError> {
        let stride = detect_stride(&mut reader, offset).ok_or_else(|| err("no LABL label"))?;
        let mut fs = FepFilesystem {
            reader,
            offset,
            stride,
            label: Vec::new(),
            capacity: 0,
            pack: String::new(),
            map_blocks: Vec::new(),
            map_words: Vec::new(),
            map_dirty: HashSet::new(),
        };
        fs.label = fs.read_block(0)?;
        let l = &fs.label;
        fs.capacity = u64::from(l[L_NCYL]) * u64::from(l[L_NHEADS]) * u64::from(l[L_NPPT]);
        if fs.capacity == 0 {
            return Err(err("the label gives no geometry"));
        }
        fs.pack = get_string(&fs.label, L_PACK);
        fs.load_free_map()?;
        Ok(fs)
    }

    pub fn into_inner(self) -> R {
        self.reader
    }

    /// Blocks the label says the disk has.
    pub fn capacity(&self) -> u64 {
        self.capacity
    }

    pub fn stride(&self) -> u64 {
        self.stride
    }

    fn read_raw(&mut self, dpn: u64) -> Result<Vec<u8>, FilesystemError> {
        let mut b = vec![0u8; BLOCK as usize];
        self.reader
            .seek(SeekFrom::Start(self.offset + dpn * self.stride))?;
        self.reader.read_exact(&mut b)?;
        Ok(b)
    }

    fn read_block(&mut self, dpn: u64) -> Result<Words, FilesystemError> {
        let raw = self.read_raw(dpn)?;
        Ok(raw
            .chunks_exact(4)
            .map(|c| u32::from_le_bytes([c[0], c[1], c[2], c[3]]))
            .collect())
    }

    fn header(&mut self, dpn: u64) -> Result<Words, FilesystemError> {
        let ws = self.read_block(dpn)?;
        if &id_of(&ws) != b"FEPF" {
            return Err(err(format!("block {dpn} is not a file header")));
        }
        Ok(ws)
    }

    /// `(blocks, first DPN)` runs of a header, through any indirect tables, which go in `tables`.
    fn data_map(
        &mut self,
        hdr: &[u32],
        tables: &mut Vec<u64>,
        depth: usize,
    ) -> Result<Vec<(u64, u64)>, FilesystemError> {
        if depth > 4 {
            return Err(err("indirect map tables nest too deep"));
        }
        let mut runs = Vec::new();
        let n = (hdr[F_NENTRIES] as usize).min(MAP_MAX);
        for k in 0..n {
            let (e, dpn) = (
                hdr[F_MAP + 2 * k],
                u64::from(hdr[F_MAP + 2 * k + 1] & DPN_MASK),
            );
            if e & INDIRECT != 0 {
                tables.push(dpn);
                let t = self.read_block(dpn)?;
                runs.extend(self.data_map(&t, tables, depth + 1)?);
            } else {
                runs.push((u64::from(e & 0x00FF_FFFF), dpn));
            }
        }
        Ok(runs)
    }

    fn blocks_of(&mut self, hdr: &[u32]) -> Result<Vec<u64>, FilesystemError> {
        let runs = self.data_map(hdr, &mut Vec::new(), 0)?;
        Ok(runs.iter().flat_map(|&(n, d)| d..d + n).collect())
    }

    fn entries(&mut self, dir_dpn: u64) -> Result<Vec<DirEntry>, FilesystemError> {
        let hdr = self.header(dir_dpn)?;
        let mut out = Vec::new();
        for page in self.blocks_of(&hdr)? {
            let ws = self.read_block(page)?;
            if &id_of(&ws) != b"FEPD" {
                return Err(err(format!("block {page} is not a directory page")));
            }
            for slot in 0..(ws[D_NENTRIES] as usize).min(D_MAX) {
                let i = D_ENTRY + D_ESIZE * slot;
                out.push(DirEntry {
                    page,
                    slot,
                    name: get_string(&ws, (i, i + 8)),
                    kind: get_string(&ws, (i + 8, i + 9)),
                    version: ws[i + 9],
                    header: u64::from(ws[i + 10] & DPN_MASK),
                });
            }
        }
        Ok(out)
    }

    fn dir_dpn(&self, entry: &FileEntry) -> u64 {
        match entry.path.as_str() {
            "/" => u64::from(self.label[L_ROOT]),
            _ => entry.location,
        }
    }

    fn system_file(&mut self, name: &str) -> Result<u64, FilesystemError> {
        let root = u64::from(self.label[L_ROOT]);
        self.entries(root)?
            .into_iter()
            .filter(|e| e.name.eq_ignore_ascii_case(name) && e.kind.eq_ignore_ascii_case("FEP"))
            .max_by_key(|e| e.version)
            .map(|e| e.header)
            .ok_or_else(|| err(format!("no {name}.FEP in the root directory")))
    }

    fn load_free_map(&mut self) -> Result<(), FilesystemError> {
        let hdr_dpn = self.system_file("FREE-PAGES")?;
        let hdr = self.header(hdr_dpn)?;
        self.map_blocks = self.blocks_of(&hdr)?;
        self.map_words = Vec::with_capacity(self.map_blocks.len());
        for i in 0..self.map_blocks.len() {
            let b = self.read_block(self.map_blocks[i])?;
            self.map_words.push(b);
        }
        self.map_dirty.clear();
        if (self.map_blocks.len() as u64) * BITS_PER_MAP_BLOCK < self.capacity {
            return Err(err("the free map is shorter than the disk"));
        }
        Ok(())
    }

    fn in_use(&self, dpn: u64) -> bool {
        let (b, i) = (
            (dpn / BITS_PER_MAP_BLOCK) as usize,
            (dpn % BITS_PER_MAP_BLOCK) as usize,
        );
        self.map_words
            .get(b)
            .map_or(true, |w| w[i / 32] >> (i % 32) & 1 == 1)
    }

    fn set_in_use(&mut self, dpn: u64, used: bool) {
        let (b, i) = (
            (dpn / BITS_PER_MAP_BLOCK) as usize,
            (dpn % BITS_PER_MAP_BLOCK) as usize,
        );
        if let Some(w) = self.map_words.get_mut(b) {
            match used {
                true => w[i / 32] |= 1 << (i % 32),
                false => w[i / 32] &= !(1 << (i % 32)),
            }
            self.map_dirty.insert(b);
        }
    }

    /// Blocks the image really has (it may be shorter than the label).
    fn image_blocks(&mut self) -> Result<u64, FilesystemError> {
        let len = self
            .reader
            .seek(SeekFrom::End(0))?
            .saturating_sub(self.offset);
        Ok(match len >= BLOCK {
            true => (len - BLOCK) / self.stride + 1,
            false => 0,
        })
    }

    fn free_count(&self) -> u64 {
        (0..self.capacity).filter(|&d| !self.in_use(d)).count() as u64
    }

    fn entry_for(&mut self, d: &DirEntry, parent: &str) -> Result<FileEntry, FilesystemError> {
        let hdr = self.header(d.header)?;
        let full = format!("{}.{}.{}", d.name, d.kind, d.version);
        let path = match parent {
            "/" => format!("/{full}"),
            p => format!("{p}/{full}"),
        };
        let mut e = if hdr[F_FLAGS] & FL_DIRECTORY != 0 {
            let path = match parent {
                "/" => format!("/{}", d.name),
                p => format!("{p}/{}", d.name),
            };
            FileEntry::new_directory(d.name.clone(), path, d.header)
        } else {
            let size = match hdr[F_LENGTH] {
                0 => self.blocks_of(&hdr)?.len() as u64 * BLOCK,
                n => u64::from(n),
            };
            FileEntry::new_file(full, path, size, d.header)
        };
        let ut = u64::from(hdr[F_CDATE]);
        if ut > UT_EPOCH {
            e.modified_unix = Some(ut - UT_EPOCH);
        }
        Ok(e)
    }

    fn copy_out(
        &mut self,
        entry: &FileEntry,
        max: u64,
        w: &mut dyn Write,
    ) -> Result<u64, FilesystemError> {
        let hdr = self.header(entry.location)?;
        let blocks = self.blocks_of(&hdr)?;
        let total = match hdr[F_LENGTH] {
            0 => blocks.len() as u64 * BLOCK,
            n => u64::from(n),
        }
        .min(max);
        let mut done = 0;
        for dpn in blocks {
            if done >= total {
                break;
            }
            let raw = self.read_raw(dpn)?;
            let n = (total - done).min(BLOCK) as usize;
            w.write_all(&raw[..n])?;
            done += n as u64;
        }
        Ok(done)
    }

    /// Every block a file reaches, by walking the tree from the root: `(claimed, files, dirs,
    /// problems)`.
    fn walk(&mut self) -> Result<(HashSet<u64>, u32, u32, Vec<String>), FilesystemError> {
        let mut claimed = HashSet::new();
        let mut problems = Vec::new();
        let (mut files, mut dirs) = (0u32, 0u32);
        let root = u64::from(self.label[L_ROOT]);
        let mut stack = vec![root];
        let mut seen = HashSet::new();
        while let Some(dir) = stack.pop() {
            if !seen.insert(dir) {
                continue;
            }
            dirs += 1;
            let entries = match self.entries(dir) {
                Ok(e) => e,
                Err(e) => {
                    problems.push(format!("directory at {dir}: {e}"));
                    continue;
                }
            };
            for e in entries {
                if e.header >= self.capacity {
                    problems.push(format!("{}.{} points past the disk", e.name, e.kind));
                    continue;
                }
                let hdr = match self.header(e.header) {
                    Ok(h) => h,
                    Err(x) => {
                        problems.push(format!("{}.{}: {x}", e.name, e.kind));
                        continue;
                    }
                };
                claimed.insert(e.header);
                let mut tables = Vec::new();
                let runs = self.data_map(&hdr, &mut tables, 0)?;
                claimed.extend(tables);
                for (n, d0) in runs {
                    for d in d0..d0 + n {
                        if d >= self.capacity {
                            problems
                                .push(format!("{}.{}: block {d} is past the disk", e.name, e.kind));
                        } else if !claimed.insert(d) && e.header != dir {
                            problems
                                .push(format!("{}.{}: block {d} is claimed twice", e.name, e.kind));
                        }
                    }
                }
                if hdr[F_FLAGS] & FL_DIRECTORY != 0 {
                    stack.push(e.header);
                } else {
                    files += 1;
                }
            }
        }
        Ok((claimed, files, dirs, problems))
    }

    fn run_fsck(&mut self) -> Result<FsckResult, FilesystemError> {
        let mut errors = Vec::new();
        let mut warnings = Vec::new();
        let issue = |code: &str, message: String, repairable: bool| FsckIssue {
            code: code.into(),
            message,
            repairable,
            debug: false,
        };
        for copy in 1..3 {
            if self.read_block(copy)? != self.label {
                warnings.push(issue(
                    "LabelCopyDiffers",
                    format!("the label copy in block {copy} differs from block 0"),
                    false,
                ));
            }
        }
        let (claimed, files, dirs, problems) = self.walk()?;
        for p in &problems {
            errors.push(issue("Structure", p.clone(), false));
        }
        let missing = claimed.iter().filter(|&&d| !self.in_use(d)).count();
        let leaked = (0..self.capacity)
            .filter(|d| self.in_use(*d) && !claimed.contains(d))
            .count();
        if missing > 0 {
            errors.push(issue(
                "InUseButFree",
                format!("{missing} block(s) of files are marked free in the free map"),
                problems.is_empty(),
            ));
        }
        if leaked > 0 {
            warnings.push(issue(
                "Leaked",
                format!("{leaked} block(s) marked in use belong to no file"),
                false,
            ));
        }
        let repairable = errors.iter().any(|e| e.repairable);
        Ok(FsckResult {
            errors,
            warnings,
            stats: FsckStats {
                files_checked: files,
                directories_checked: dirs,
                extra: vec![
                    ("Blocks".into(), self.capacity.to_string()),
                    ("Free".into(), self.free_count().to_string()),
                ],
            },
            repairable,
            orphaned_entries: Vec::new(),
        })
    }
}

impl<R: Read + Write + Seek> FepFilesystem<R> {
    fn write_raw(&mut self, dpn: u64, data: &[u8]) -> Result<(), FilesystemError> {
        let mut slot = vec![b'D'; self.stride as usize];
        let n = data.len().min(BLOCK as usize);
        slot[..n].copy_from_slice(&data[..n]);
        slot[n..BLOCK as usize].fill(0);
        self.reader
            .seek(SeekFrom::Start(self.offset + dpn * self.stride))?;
        self.reader.write_all(&slot)?;
        Ok(())
    }

    fn write_block(&mut self, dpn: u64, ws: &[u32]) -> Result<(), FilesystemError> {
        let raw: Vec<u8> = ws.iter().flat_map(|w| w.to_le_bytes()).collect();
        self.write_raw(dpn, &raw)
    }

    fn flush_free_map(&mut self) -> Result<(), FilesystemError> {
        let mut dirty: Vec<usize> = self.map_dirty.drain().collect();
        dirty.sort_unstable();
        for b in dirty {
            let (dpn, ws) = (self.map_blocks[b], self.map_words[b].clone());
            self.write_block(dpn, &ws)?;
        }
        Ok(())
    }

    /// First fit from DPN 0, as Genera allocates; `(blocks, first DPN)` runs.
    fn allocate(&mut self, mut n: u64) -> Result<Vec<(u64, u64)>, FilesystemError> {
        let limit = self.capacity.min(self.image_blocks()?);
        let mut runs: Vec<(u64, u64)> = Vec::new();
        let mut d = 0;
        while n > 0 {
            while d < limit && self.in_use(d) {
                d += 1;
            }
            if d >= limit {
                for &(k, s) in &runs {
                    for x in s..s + k {
                        self.set_in_use(x, false);
                    }
                }
                return Err(FilesystemError::DiskFull(format!(
                    "FEP: {n} more block(s) wanted"
                )));
            }
            self.set_in_use(d, true);
            match runs.last_mut() {
                Some(r) if r.1 + r.0 == d && r.0 < 0x00FF_FFFF => r.0 += 1,
                _ => runs.push((1, d)),
            }
            n -= 1;
            d += 1;
        }
        Ok(runs)
    }

    fn next_sequence(&mut self) -> Result<u32, FilesystemError> {
        let hdr_dpn = self.system_file("SEQUENCE-NUMBER")?;
        let hdr = self.header(hdr_dpn)?;
        let dpn = *self
            .blocks_of(&hdr)?
            .first()
            .ok_or_else(|| err("SEQUENCE-NUMBER.FEP has no block"))?;
        let mut ws = self.read_block(dpn)?;
        ws[0] = ws[0].wrapping_add(1);
        self.write_block(dpn, &ws)?;
        Ok(ws[0])
    }

    /// A page of the directory with a free slot, adding one when every page is full.
    fn page_with_room(&mut self, dir: u64) -> Result<(u64, Words), FilesystemError> {
        let mut hdr = self.header(dir)?;
        let pages = self.blocks_of(&hdr)?;
        for &p in &pages {
            let ws = self.read_block(p)?;
            if (ws[D_NENTRIES] as usize) < D_MAX {
                return Ok((p, ws));
            }
        }
        let n = hdr[F_NENTRIES] as usize;
        if n >= MAP_MAX || (0..n).any(|k| hdr[F_MAP + 2 * k] & INDIRECT != 0) {
            return Err(FilesystemError::DiskFull(
                "FEP: the directory is full".into(),
            ));
        }
        let page = self.allocate(1)?[0].1;
        let mut ws = vec![0u32; WORDS];
        set_string(&mut ws, (ID, ID + 1), "FEPD")?;
        ws[HVERSION] = 1;
        ws[NPAGES] = 1;
        ws[SEQUENCE] = hdr[SEQUENCE];
        ws[D_PAGE] = pages.len() as u32;
        self.write_block(page, &ws)?;
        hdr[F_MAP + 2 * n] = 1;
        hdr[F_MAP + 2 * n + 1] = page as u32;
        hdr[F_NENTRIES] = (n + 1) as u32;
        hdr[F_LENGTH] = ((pages.len() + 1) as u64 * BLOCK) as u32;
        hdr[TIMESTAMP] = now_ut();
        self.write_block(dir, &hdr)?;
        Ok((page, ws))
    }

    /// Split `NAME.TYPE` or `NAME.TYPE.N` into its parts.
    fn split_name(name: &str) -> Result<(String, String, Option<u32>), FilesystemError> {
        let mut parts: Vec<&str> = name.split('.').collect();
        let version = match parts.len() > 2 {
            true => parts.last().and_then(|v| v.parse().ok()),
            false => None,
        };
        if version.is_some() {
            parts.pop();
        }
        if parts.len() < 2 {
            return Err(FilesystemError::InvalidData(format!(
                "FEP file names are NAME.TYPE: {name:?}"
            )));
        }
        let kind = parts.pop().unwrap_or_default().to_string();
        let base = parts.join(".");
        if base.is_empty() || base.len() > 32 || kind.is_empty() || kind.len() > 4 {
            return Err(FilesystemError::InvalidData(format!(
                "a FEP name has at most 32 characters and its type at most 4: {name:?}"
            )));
        }
        Ok((base, kind, version))
    }

    /// Write a header and its directory entry: a new file or directory in `dir`.
    #[allow(clippy::too_many_arguments)]
    fn add_entry(
        &mut self,
        dir: u64,
        base: &str,
        kind: &str,
        version: Option<u32>,
        flags: u32,
        length: u64,
        runs: &[(u64, u64)],
        hdr_dpn: u64,
        cdate: u32,
    ) -> Result<u32, FilesystemError> {
        let version = match version {
            Some(v) => v,
            None => {
                1 + self
                    .entries(dir)?
                    .iter()
                    .filter(|e| {
                        e.name.eq_ignore_ascii_case(base) && e.kind.eq_ignore_ascii_case(kind)
                    })
                    .map(|e| e.version)
                    .max()
                    .unwrap_or(0)
            }
        };
        if self.entries(dir)?.iter().any(|e| {
            e.name.eq_ignore_ascii_case(base)
                && e.kind.eq_ignore_ascii_case(kind)
                && e.version == version
        }) {
            return Err(FilesystemError::AlreadyExists(format!(
                "{base}.{kind}.{version}"
            )));
        }
        let (page, mut dws) = self.page_with_room(dir)?;
        let mut hdr = vec![0u32; WORDS];
        set_string(&mut hdr, (ID, ID + 1), "FEPF")?;
        hdr[HVERSION] = 1;
        hdr[NPAGES] = 1;
        hdr[TIMESTAMP] = now_ut();
        hdr[SEQUENCE] = self.next_sequence()?;
        hdr[F_OWNER] = dws[SEQUENCE];
        hdr[F_VERSION] = version;
        hdr[F_CDATE] = cdate;
        set_string(&mut hdr, (F_TYPE, F_TYPE + 1), kind)?;
        set_string(&mut hdr, F_AUTHOR, "RUSTY")?;
        set_string(&mut hdr, F_NAME, base)?;
        hdr[F_LENGTH] = u32::try_from(length).map_err(|_| err("a file over 4 GiB"))?;
        hdr[F_FLAGS] = flags;
        hdr[F_NENTRIES] = runs.len() as u32;
        for (k, &(n, d)) in runs.iter().enumerate() {
            hdr[F_MAP + 2 * k] = n as u32;
            hdr[F_MAP + 2 * k + 1] = d as u32;
        }
        self.write_block(hdr_dpn, &hdr)?;
        let i = D_ENTRY + D_ESIZE * dws[D_NENTRIES] as usize;
        set_string(&mut dws, (i, i + 8), base)?;
        set_string(&mut dws, (i + 8, i + 9), kind)?;
        dws[i + 9] = version;
        dws[i + 10] = hdr_dpn as u32;
        dws[D_NENTRIES] += 1;
        dws[TIMESTAMP] = now_ut();
        self.write_block(page, &dws)?;
        Ok(version)
    }

    fn find(&mut self, dir: u64, header: u64) -> Result<DirEntry, FilesystemError> {
        self.entries(dir)?
            .into_iter()
            .find(|e| e.header == header)
            .ok_or_else(|| FilesystemError::NotFound(format!("no entry for header {header}")))
    }

    fn remove_entry(&mut self, e: &DirEntry) -> Result<(), FilesystemError> {
        let mut ws = self.read_block(e.page)?;
        let n = ws[D_NENTRIES] as usize;
        let from = D_ENTRY + D_ESIZE * (e.slot + 1);
        let to = D_ENTRY + D_ESIZE * n;
        ws.copy_within(from..to, from - D_ESIZE);
        for w in &mut ws[to - D_ESIZE..to] {
            *w = 0;
        }
        ws[D_NENTRIES] = (n - 1) as u32;
        ws[TIMESTAMP] = now_ut();
        self.write_block(e.page, &ws)
    }

    fn run_repair(&mut self) -> Result<RepairReport, FilesystemError> {
        let (claimed, _, _, problems) = self.walk()?;
        if !problems.is_empty() {
            return Ok(RepairReport {
                fixes_applied: Vec::new(),
                fixes_failed: Vec::new(),
                unrepairable_count: problems.len(),
            });
        }
        let fix: Vec<u64> = claimed.into_iter().filter(|&d| !self.in_use(d)).collect();
        for &d in &fix {
            self.set_in_use(d, true);
        }
        self.flush_free_map()?;
        self.reader.flush()?;
        Ok(RepairReport {
            fixes_applied: match fix.is_empty() {
                true => Vec::new(),
                false => vec![format!("marked {} block(s) of files in use", fix.len())],
            },
            fixes_failed: Vec::new(),
            unrepairable_count: 0,
        })
    }
}

impl<R: Read + Seek + Send> Filesystem for FepFilesystem<R> {
    fn root(&mut self) -> Result<FileEntry, FilesystemError> {
        Ok(FileEntry::root())
    }

    fn list_directory(&mut self, entry: &FileEntry) -> Result<Vec<FileEntry>, FilesystemError> {
        let dir = self.dir_dpn(entry);
        let mut out = Vec::new();
        for d in self.entries(dir)? {
            // The root lists itself as ROOT-DIRECTORY.DIR.
            if d.header == dir {
                continue;
            }
            out.push(self.entry_for(&d, &entry.path)?);
        }
        Ok(out)
    }

    fn read_file(
        &mut self,
        entry: &FileEntry,
        max_bytes: usize,
    ) -> Result<Vec<u8>, FilesystemError> {
        let mut out = Vec::new();
        self.copy_out(entry, max_bytes as u64, &mut out)?;
        Ok(out)
    }

    fn write_file_to(
        &mut self,
        entry: &FileEntry,
        writer: &mut dyn Write,
    ) -> Result<u64, FilesystemError> {
        self.copy_out(entry, u64::MAX, writer)
    }

    fn volume_label(&self) -> Option<&str> {
        Some(self.pack.as_str()).filter(|s| !s.is_empty())
    }

    fn fs_type(&self) -> &str {
        "FEP"
    }

    fn total_size(&self) -> u64 {
        self.capacity * BLOCK
    }

    fn used_size(&self) -> u64 {
        (self.capacity - self.free_count()) * BLOCK
    }

    fn allocation_unit(&self) -> Option<u64> {
        Some(BLOCK)
    }

    fn fsck(&mut self) -> Option<Result<FsckResult, FilesystemError>> {
        Some(self.run_fsck())
    }

    fn validate_name(&self, name: &str) -> Result<(), FilesystemError> {
        if name.contains('/') || name.contains('>') {
            return Err(FilesystemError::InvalidData(format!(
                "a FEP name cannot hold '/' or '>': {name:?}"
            )));
        }
        Ok(())
    }

    fn case_insensitive_lookup(&self) -> bool {
        true
    }
}

impl<R: Read + Write + Seek + Send> EditableFilesystem for FepFilesystem<R> {
    fn as_filesystem(&self) -> &dyn Filesystem {
        self
    }

    fn as_filesystem_mut(&mut self) -> &mut dyn Filesystem {
        self
    }

    fn create_file(
        &mut self,
        parent: &FileEntry,
        name: &str,
        data: &mut dyn Read,
        data_len: u64,
        options: &CreateFileOptions,
    ) -> Result<FileEntry, FilesystemError> {
        let (base, kind, version) = Self::split_name(name)?;
        let dir = self.dir_dpn(parent);
        let hdr_dpn = self.allocate(1)?[0].1;
        let runs = self.allocate(data_len.div_ceil(BLOCK))?;
        if runs.len() > MAP_MAX {
            return Err(FilesystemError::DiskFull(format!(
                "FEP: the free space is in {} pieces, more than one header maps",
                runs.len()
            )));
        }
        let mut buf = vec![0u8; BLOCK as usize];
        let mut left = data_len;
        for &(n, d0) in &runs {
            for d in d0..d0 + n {
                let k = left.min(BLOCK) as usize;
                buf.fill(0);
                data.read_exact(&mut buf[..k])?;
                self.write_raw(d, &buf)?;
                left -= k as u64;
            }
        }
        let cdate = options
            .unix_times
            .map(|t| (t.mtime_or_now() + UT_EPOCH) as u32)
            .unwrap_or_else(now_ut);
        let v = self.add_entry(
            dir, &base, &kind, version, 0, data_len, &runs, hdr_dpn, cdate,
        )?;
        self.flush_free_map()?;
        self.reader.flush()?;
        let d = self.find(dir, hdr_dpn)?;
        let _ = v;
        self.entry_for(&d, &parent.path)
    }

    fn create_directory(
        &mut self,
        parent: &FileEntry,
        name: &str,
        _options: &CreateDirectoryOptions,
    ) -> Result<FileEntry, FilesystemError> {
        if name.is_empty() || name.len() > 32 || name.contains('.') {
            return Err(FilesystemError::InvalidData(format!(
                "a FEP directory name has 1 to 32 characters and no '.': {name:?}"
            )));
        }
        let dir = self.dir_dpn(parent);
        let hdr_dpn = self.allocate(1)?[0].1;
        let page = self.allocate(1)?[0].1;
        let runs = [(1, page)];
        self.add_entry(
            dir,
            name,
            "DIR",
            None,
            FL_DIRECTORY,
            BLOCK,
            &runs,
            hdr_dpn,
            now_ut(),
        )?;
        let seq = self.header(hdr_dpn)?[SEQUENCE];
        let mut ws = vec![0u32; WORDS];
        set_string(&mut ws, (ID, ID + 1), "FEPD")?;
        ws[HVERSION] = 1;
        ws[NPAGES] = 1;
        ws[SEQUENCE] = seq;
        self.write_block(page, &ws)?;
        self.flush_free_map()?;
        self.reader.flush()?;
        let d = self.find(dir, hdr_dpn)?;
        self.entry_for(&d, &parent.path)
    }

    fn delete_entry(
        &mut self,
        parent: &FileEntry,
        entry: &FileEntry,
    ) -> Result<(), FilesystemError> {
        let dir = self.dir_dpn(parent);
        let d = self.find(dir, entry.location)?;
        let hdr = self.header(d.header)?;
        if hdr[F_FLAGS] & FL_DONT_DELETE != 0 {
            return Err(FilesystemError::Unsupported(format!(
                "{} is marked don't-delete",
                entry.name
            )));
        }
        if dir == u64::from(self.label[L_ROOT]) && d.kind.eq_ignore_ascii_case("FEP") {
            return Err(FilesystemError::Unsupported(format!(
                "{} is one of the FEP's own files",
                entry.name
            )));
        }
        if hdr[F_FLAGS] & FL_DIRECTORY != 0 && !self.entries(d.header)?.is_empty() {
            return Err(FilesystemError::Unsupported(format!(
                "directory {} is not empty",
                entry.name
            )));
        }
        let mut tables = Vec::new();
        let runs = self.data_map(&hdr, &mut tables, 0)?;
        self.remove_entry(&d)?;
        for (n, d0) in runs {
            for b in d0..d0 + n {
                self.set_in_use(b, false);
            }
        }
        for t in tables.into_iter().chain([d.header]) {
            self.set_in_use(t, false);
        }
        self.flush_free_map()?;
        self.reader.flush()?;
        Ok(())
    }

    fn sync_metadata(&mut self) -> Result<(), FilesystemError> {
        self.flush_free_map()?;
        self.reader.flush()?;
        Ok(())
    }

    fn free_space(&mut self) -> Result<u64, FilesystemError> {
        Ok(self.free_count() * BLOCK)
    }

    fn repair(&mut self) -> Result<RepairReport, FilesystemError> {
        self.run_repair()
    }
}

/// Grow or shrink the FEP disk at `offset` to `new_size_bytes`, in whole cylinders. A grow
/// frees the new blocks, and a free map too short for them is written afresh in one run, the
/// old one's blocks freed; a shrink is refused while a block past the new end is in use. The
/// label and its two copies take the new cylinder count. Not a FEP disk: `Ok(false)`.
pub fn resize_fep_in_place<F: Read + Write + Seek>(
    file: &mut F,
    offset: u64,
    new_size_bytes: u64,
    log: &mut dyn FnMut(&str),
) -> Result<bool, FilesystemError> {
    if !looks_like_fep(file, offset) {
        return Ok(false);
    }
    let mut fs = FepFilesystem::open(&mut *file, offset)?;
    let per_cyl = u64::from(fs.label[L_NHEADS]) * u64::from(fs.label[L_NPPT]);
    let slots = match new_size_bytes >= BLOCK {
        true => (new_size_bytes - BLOCK) / fs.stride + 1,
        false => 0,
    };
    let new_cap = slots / per_cyl * per_cyl;
    let old_cap = fs.capacity;
    if new_cap == old_cap {
        return Ok(true);
    }
    if new_cap == 0 {
        return Err(err("the disk would hold no whole cylinder"));
    }
    if new_cap < old_cap {
        if let Some(d) = (new_cap..old_cap).find(|&d| fs.in_use(d)) {
            return Err(FilesystemError::InvalidData(format!(
                "FEP: cannot shrink to {new_cap} blocks, block {d} is in use"
            )));
        }
    } else {
        // New blocks are free (bits past the old end may carry anything).
        let map_bits = fs.map_words.len() as u64 * BITS_PER_MAP_BLOCK;
        for d in old_cap..new_cap.min(map_bits) {
            fs.set_in_use(d, false);
        }
        let need = new_cap.div_ceil(BITS_PER_MAP_BLOCK) as usize;
        if need > fs.map_words.len() {
            fs.map_words.resize(need, vec![0u32; WORDS]);
            fs.capacity = new_cap;
            let old: Vec<u64> = fs.map_blocks.clone();
            let runs = fs.allocate(need as u64)?;
            if runs.len() != 1 {
                return Err(err(format!(
                    "no run of {need} free blocks for the free map"
                )));
            }
            let start = runs[0].1;
            for d in old {
                fs.set_in_use(d, false);
            }
            fs.map_blocks = (start..start + need as u64).collect();
            fs.map_dirty = (0..need).collect();
            let hdr_dpn = fs.system_file("FREE-PAGES")?;
            let mut hdr = fs.header(hdr_dpn)?;
            hdr[F_NENTRIES] = 1;
            hdr[F_MAP] = need as u32;
            hdr[F_MAP + 1] = start as u32;
            hdr[F_LENGTH] = (need as u64 * BLOCK) as u32;
            hdr[TIMESTAMP] = now_ut();
            fs.write_block(hdr_dpn, &hdr)?;
            log(&format!(
                "FEP: free map rewritten, {need} block(s) at {start}"
            ));
        }
    }
    fs.capacity = new_cap;
    fs.flush_free_map()?;
    let mut label = fs.label.clone();
    label[L_NCYL] = (new_cap / per_cyl) as u32;
    for copy in 0..3 {
        if &id_of(&fs.read_block(copy)?) == b"LABL" {
            fs.write_block(copy, &label)?;
        }
    }
    file.flush()?;
    log(&format!(
        "FEP: {old_cap} -> {new_cap} blocks ({} cylinders)",
        new_cap / per_cyl
    ));
    Ok(true)
}

/// Write a blank FEP disk of `size_bytes` (in 1536-byte slots, whole 256-block cylinders) at
/// `offset`: the label and its copies, an empty root directory, and the FEP's own files
/// (DISK-LABEL, BAD-BLOCKS, FREE-PAGES, SEQUENCE-NUMBER). Returns the disk's length.
pub fn write_blank_fep_into<W: Write + Seek>(
    w: &mut W,
    offset: u64,
    size_bytes: u64,
    pack: &str,
) -> Result<u64, FilesystemError> {
    const HEADS: u64 = 8;
    const NPPT: u64 = 32;
    let cylinders = (size_bytes / STRIDE) / (HEADS * NPPT);
    if cylinders < 1 {
        return Err(err("a FEP disk is at least one cylinder (256 blocks)"));
    }
    let capacity = cylinders * HEADS * NPPT;
    let nmap = capacity.div_ceil(BITS_PER_MAP_BLOCK);
    let now = now_ut();
    let put = |w: &mut W, dpn: u64, ws: &[u32]| -> Result<(), FilesystemError> {
        let mut slot = vec![b'D'; STRIDE as usize];
        for (k, x) in ws.iter().enumerate() {
            slot[4 * k..4 * k + 4].copy_from_slice(&x.to_le_bytes());
        }
        w.seek(SeekFrom::Start(offset + dpn * STRIDE))?;
        w.write_all(&slot)?;
        Ok(())
    };
    let block = |id: &str, seq: u32| -> Result<Words, FilesystemError> {
        let mut ws = vec![0u32; WORDS];
        set_string(&mut ws, (ID, ID + 1), id)?;
        ws[HVERSION] = 1;
        ws[NPAGES] = 1;
        ws[TIMESTAMP] = now;
        ws[SEQUENCE] = seq;
        Ok(ws)
    };
    // Blocks: label 0-63, root page 64, root 65, then each file's header and data.
    let (root_page, root_hdr) = (64u64, 65u64);
    let files: [(&str, u64, u64, u64); 4] = [
        // (name, header, first data block, data blocks)
        ("DISK-LABEL", 66, 0, 64),
        ("BAD-BLOCKS", 67, 0, 0),
        ("FREE-PAGES", 68, 69, nmap),
        ("SEQUENCE-NUMBER", 69 + nmap, 70 + nmap, 1),
    ];
    let used = 71 + nmap;
    if used > capacity {
        return Err(err("the disk is too small for the FEP's own files"));
    }
    let mut label = block("LABL", 1)?;
    label[L_NCYL] = cylinders as u32;
    label[L_NHEADS] = HEADS as u32;
    label[L_NPPT] = NPPT as u32;
    label[L_CDATE] = now;
    set_string(&mut label, L_AUTHOR, "RUSTY")?;
    set_string(
        &mut label,
        L_PACK,
        &pack.chars().take(32).collect::<String>(),
    )?;
    set_string(&mut label, L_COMMENT, "made by rusty-backup")?;
    label[L_ROOT] = root_hdr as u32;
    for d in 0..3 {
        put(w, d, &label)?;
    }
    let header = |name: &str, kind: &str, seq: u32, flags: u32, len: u64, runs: &[(u64, u64)]| {
        let mut h = block("FEPF", seq)?;
        h[F_OWNER] = 2;
        h[F_VERSION] = 1;
        h[F_CDATE] = now;
        set_string(&mut h, (F_TYPE, F_TYPE + 1), kind)?;
        set_string(&mut h, F_AUTHOR, "RUSTY")?;
        set_string(&mut h, F_NAME, name)?;
        h[F_LENGTH] = len as u32;
        h[F_FLAGS] = flags;
        h[F_NENTRIES] = runs.len() as u32;
        for (k, &(n, d)) in runs.iter().enumerate() {
            h[F_MAP + 2 * k] = n as u32;
            h[F_MAP + 2 * k + 1] = d as u32;
        }
        Ok::<Words, FilesystemError>(h)
    };
    let mut page = block("FEPD", 2)?;
    let add = |page: &mut Words, name: &str, kind: &str, hdr: u64| -> Result<(), FilesystemError> {
        let i = D_ENTRY + D_ESIZE * page[D_NENTRIES] as usize;
        set_string(page, (i, i + 8), name)?;
        set_string(page, (i + 8, i + 9), kind)?;
        page[i + 9] = 1;
        page[i + 10] = hdr as u32;
        page[D_NENTRIES] += 1;
        Ok(())
    };
    add(&mut page, "ROOT-DIRECTORY", "DIR", root_hdr)?;
    let root = header(
        "ROOT-DIRECTORY",
        "DIR",
        2,
        FL_DIRECTORY,
        BLOCK,
        &[(1, root_page)],
    )?;
    put(w, root_hdr, &root)?;
    for (k, &(name, hdr, first, n)) in files.iter().enumerate() {
        add(&mut page, name, "FEP", hdr)?;
        let runs: Vec<(u64, u64)> = match n {
            0 => Vec::new(),
            n => vec![(n, first)],
        };
        let h = header(name, "FEP", 3 + k as u32, FL_DONT_DELETE, n * BLOCK, &runs)?;
        put(w, hdr, &h)?;
    }
    put(w, root_page, &page)?;
    // The free map: every block below `used` in use.
    for b in 0..nmap {
        let mut ws = vec![0u32; WORDS];
        for d in b * BITS_PER_MAP_BLOCK..((b + 1) * BITS_PER_MAP_BLOCK).min(used) {
            let i = (d % BITS_PER_MAP_BLOCK) as usize;
            ws[i / 32] |= 1 << (i % 32);
        }
        put(w, 69 + b, &ws)?;
    }
    let mut seq = vec![0u32; WORDS];
    seq[0] = 64;
    put(w, 70 + nmap, &seq)?;
    let len = capacity * STRIDE;
    w.seek(SeekFrom::Start(offset + len - 1))?;
    w.write_all(b"D")?;
    Ok(len)
}

#[cfg(test)]
mod tests {
    use super::*;
    use disk_core::filesystem::{CreateDirectoryOptions, CreateFileOptions};
    use std::io::Cursor;

    fn blank(blocks: u64) -> Cursor<Vec<u8>> {
        let mut c = Cursor::new(Vec::new());
        write_blank_fep_into(&mut c, 0, blocks * STRIDE, "TEST").unwrap();
        c
    }

    fn clean(fs: &mut FepFilesystem<Cursor<Vec<u8>>>) {
        let r = fs.fsck().unwrap().unwrap();
        assert!(
            r.errors.is_empty() && r.warnings.is_empty(),
            "{:?} {:?}",
            r.errors,
            r.warnings
        );
    }

    fn data(n: usize, seed: u8) -> Vec<u8> {
        (0..n)
            .map(|i| (i as u8).wrapping_mul(31).wrapping_add(seed))
            .collect()
    }

    #[test]
    fn a_blank_disk_opens_and_checks_clean() {
        let mut fs = FepFilesystem::open(blank(2048), 0).unwrap();
        assert_eq!(fs.capacity(), 2048);
        clean(&mut fs);
        let root = fs.root().unwrap();
        let names: Vec<String> = fs
            .list_directory(&root)
            .unwrap()
            .into_iter()
            .map(|e| e.name)
            .collect();
        assert!(names.contains(&"FREE-PAGES.FEP.1".to_string()), "{names:?}");
    }

    #[test]
    fn files_and_directories_round_trip_with_versions() {
        let mut fs = FepFilesystem::open(blank(2048), 0).unwrap();
        let root = fs.root().unwrap();
        let a = data(5000, 1);
        let e = fs
            .create_file(
                &root,
                "HELLO.LISP",
                &mut Cursor::new(a.clone()),
                5000,
                &CreateFileOptions::default(),
            )
            .unwrap();
        assert_eq!(e.name, "HELLO.LISP.1");
        let b = data(300, 9);
        let e2 = fs
            .create_file(
                &root,
                "HELLO.LISP",
                &mut Cursor::new(b.clone()),
                300,
                &CreateFileOptions::default(),
            )
            .unwrap();
        assert_eq!(e2.name, "HELLO.LISP.2");
        let sub = fs
            .create_directory(&root, "SYS", &CreateDirectoryOptions::default())
            .unwrap();
        let big = data(40 * 27 * 10, 3);
        for k in 0..30 {
            fs.create_file(
                &sub,
                &format!("F{k}.TEXT"),
                &mut Cursor::new(big.clone()),
                big.len() as u64,
                &CreateFileOptions::default(),
            )
            .unwrap();
        }
        clean(&mut fs);
        assert_eq!(fs.read_file(&e, usize::MAX).unwrap(), a);
        assert_eq!(fs.read_file(&e2, usize::MAX).unwrap(), b);
        assert_eq!(
            fs.list_directory(&sub).unwrap().len(),
            30,
            "a second directory page"
        );
        let free = fs.free_space().unwrap();
        fs.delete_entry(&root, &e).unwrap();
        assert!(fs.free_space().unwrap() > free);
        assert!(fs.delete_entry(&root, &sub).is_err(), "not empty");
        clean(&mut fs);
    }

    #[test]
    fn a_grow_past_the_free_map_moves_it_and_a_shrink_back_works() {
        let mut fs = FepFilesystem::open(blank(2048), 0).unwrap();
        let root = fs.root().unwrap();
        let a = data(20_000, 5);
        fs.create_file(
            &root,
            "KEEP.DATA",
            &mut Cursor::new(a.clone()),
            20_000,
            &CreateFileOptions::default(),
        )
        .unwrap();
        let mut img = fs.into_inner().into_inner();
        let new = 30_720 * STRIDE;
        img.resize(new as usize, 0);
        let mut cur = Cursor::new(img);
        let mut log = String::new();
        assert!(resize_fep_in_place(&mut cur, 0, new, &mut |m| log.push_str(m)).unwrap());
        assert!(log.contains("free map rewritten"), "{log}");
        let mut fs = FepFilesystem::open(cur, 0).unwrap();
        assert_eq!(fs.capacity(), 30_720);
        clean(&mut fs);
        let root = fs.root().unwrap();
        let e = fs
            .list_directory(&root)
            .unwrap()
            .into_iter()
            .find(|e| e.name == "KEEP.DATA.1")
            .unwrap();
        assert_eq!(fs.read_file(&e, usize::MAX).unwrap(), a);
        let big = data(25_000 * BLOCK as usize, 7);
        fs.create_file(
            &root,
            "BIG.DATA",
            &mut Cursor::new(big.clone()),
            big.len() as u64,
            &CreateFileOptions::default(),
        )
        .unwrap();
        clean(&mut fs);
        let mut cur = fs.into_inner();
        assert!(
            resize_fep_in_place(&mut cur, 0, 4096 * STRIDE, &mut |_| {}).is_err(),
            "BIG is in the way"
        );
    }

    #[test]
    fn a_shrink_of_free_space_and_another_filesystem() {
        let mut cur = blank(4096);
        assert!(resize_fep_in_place(&mut cur, 0, 1024 * STRIDE, &mut |_| {}).unwrap());
        let mut fs = FepFilesystem::open(cur, 0).unwrap();
        assert_eq!(fs.capacity(), 1024);
        clean(&mut fs);
        let mut other = Cursor::new(vec![0u8; 8192]);
        assert!(!resize_fep_in_place(&mut other, 0, 16384, &mut |_| {}).unwrap());
    }
}

#[cfg(test)]
mod oracle {
    //! Writes disks for the MiSTer core's `tools/fepfs.py` to check (`RB_FEP_OUT=dir`).
    use super::*;
    use disk_core::filesystem::{CreateDirectoryOptions, CreateFileOptions};
    use std::io::Cursor;

    #[test]
    #[ignore]
    fn write_oracle_disks() {
        let dir = std::env::var("RB_FEP_OUT").unwrap();
        let mut c = Cursor::new(Vec::new());
        write_blank_fep_into(&mut c, 0, 4096 * STRIDE, "ORACLE").unwrap();
        let mut fs = FepFilesystem::open(c, 0).unwrap();
        let root = fs.root().unwrap();
        for k in 0..40u32 {
            let d: Vec<u8> = (0..(k * 997 + 10)).map(|i| (i * 7 + k) as u8).collect();
            fs.create_file(
                &root,
                &format!("FILE{k}.TEXT"),
                &mut Cursor::new(d.clone()),
                d.len() as u64,
                &CreateFileOptions::default(),
            )
            .unwrap();
            std::fs::write(format!("{dir}/FILE{k}.TEXT"), &d).unwrap();
        }
        let sub = fs
            .create_directory(&root, "SYS", &CreateDirectoryOptions::default())
            .unwrap();
        fs.create_file(
            &sub,
            "INNER.LISP",
            &mut Cursor::new(b"(print 'hi)".to_vec()),
            11,
            &CreateFileOptions::default(),
        )
        .unwrap();
        let e = fs
            .list_directory(&root)
            .unwrap()
            .into_iter()
            .find(|e| e.name == "FILE3.TEXT.1")
            .unwrap();
        fs.delete_entry(&root, &e).unwrap();
        let mut img = fs.into_inner().into_inner();
        std::fs::write(format!("{dir}/small.vhd"), &img).unwrap();
        let new = 40_960 * STRIDE;
        img.resize(new as usize, 0);
        let mut cur = Cursor::new(img);
        resize_fep_in_place(&mut cur, 0, new, &mut |_| {}).unwrap();
        std::fs::write(format!("{dir}/grown.vhd"), cur.into_inner()).unwrap();
    }
}
