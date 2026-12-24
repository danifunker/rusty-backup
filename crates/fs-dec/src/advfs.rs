//! Tru64 UNIX / Digital UNIX AdvFS: read-only browse + extract of a single-volume domain.
//!
//! Written from the documented on-disk layout (HP's AdvFS internals guide and the published
//! structure definitions); no code is taken from the GPL sources. All fields are little-endian.
//! A volume is addressed in 512-byte blocks; metadata lives in 8 KB pages of 28 **mcells**
//! (292 bytes each, after a 16-byte page header). An mcell names its file (tag) and fileset, links
//! to the next mcell of the same file, and holds typed records.
//!
//! - **Recognition:** `0x11081953` at byte 9564 (the fake superblock at block 16). The page at
//!   block 32 is the RBMT (on-disk version 4, Tru64 5.x) or the BMT (version 3, Digital UNIX 4.x);
//!   its header's top five bits give the version.
//! - **Reserved files** sit at fixed cells of that page: the BMT (V4 cell 4, V3 cell 0), the root
//!   tag directory (cell 2), and the domain attributes (V4 cell 6, V3 cell 4).
//! - **Tag directories** map a tag number to its primary mcell: 8 KB pages, a 16-byte header, then
//!   1022 entries of `seq` (bit 15 = in use), volume index and mcell ID (`page << 5 | cell`). The
//!   root tag directory lists the domain's **filesets**; each fileset's own tag directory lists its
//!   files, and its `BSR_BFS_ATTR` record names it and its root directory's tag.
//! - **Files:** `BMTR_FS_STAT` gives mode, owner, size, times, and the **frag** (a 1-7 KB tail kept
//!   in the fileset's frag file, tag 1) at page `fragPageOffset`; extent maps give the other pages.
//!   A V4 file's first extents are in its primary mcell, then a chain of extra-extent mcells; a V3
//!   file's start at a shadow-extent mcell. A short symlink target sits in a `BMTR_FS_DATA` record.
//! - **Directories:** 512-byte blocks of entries: tag (u32), entry size (u16), name length (u16),
//!   the name NUL-padded to 4 bytes, then the full tag.
//!
//! The root lists one folder per fileset. **Limits:** one volume (multi-volume domains and striped
//! files are refused); clone filesets are listed but holes they inherit from the original read as
//! zeros; the transaction log is not replayed.
//!
//! **Editing** (`write.rs`) is offline and only on a cleanly dismounted domain: the volume state is
//! DISMOUNTED, the deferred-delete list is empty, and the log's last record (the dismount
//! checkpoint) names itself as the crash-redo start with nothing to redo, so recovery at the next
//! mount replays nothing over the edit. Allocation follows the kernel's own rules: mcells from the
//! BMT's page free list (headed by `BSR_MCELL_FREE_LIST` in BMT page 0 cell 0 on V4, page 1 on V3),
//! tags from the fileset tag directory's slot and page free lists (1-based links, sequence numbers
//! with the in-use bit), and whole 8 KB pages from the storage bitmap (set = allocated, one bit per
//! `stgCluster` blocks, each page's XOR word kept equal to the XOR of its map words). New files have
//! no frag; a V4 file keeps its first extent in the primary mcell and the rest in extra-extent
//! mcells, a V3 file all of them behind a shadow-extent mcell. Directories are sequential pages of
//! 512-byte blocks; entries are inserted first-fit and deleted by merging with free neighbours.
//! Quota usage (64-byte records on V4, 32-byte on V3, indexed by id) follows each change when the
//! record's page exists. Deleting a file with a frag (its 1-7 KB tail in the frag file) pushes the
//! frag's slot onto its group's free list and puts a group that was full back on the tail of its
//! type's group list in `BSR_BFS_ATTR`. Refused: indexed directories, version-0 frag groups, clone filesets,
//! and growing the BMT or a tag directory past their allocation.

use std::collections::{BTreeMap, BTreeSet};
use std::io::{Read, Seek, SeekFrom, Write};

use disk_core::entry::FileEntry;
use disk_core::filesystem::{Filesystem, FilesystemError};

const BLK: u64 = 512;
const PAGE: usize = 8192;
const PAGE64: u64 = PAGE as u64;
const BLKS_PER_PAGE: u64 = 16;
const MAGIC: u32 = 0x1108_1953;
const MAGIC_OFF: u64 = 16 * BLK + 1372;
const FIRST_PAGE_BLK: u64 = 32;
const MCELL: usize = 292;
const MCELLS_PER_PAGE: usize = 28;
const MCELL_RECORDS: usize = 24;
const TAG_ENTRIES: usize = 1022;
const XTNT_TERM: u32 = 0xFFFF_FFFF;
const PERM_HOLE: u32 = 0xFFFF_FFFE;
const MAX_CHAIN: usize = 100_000;
const DIR_BLOCK: usize = 512;
/// No real directory comes near this; a larger size is corruption.
const MAX_DIR: u64 = 64 << 20;

const BSR_XTNTS: u8 = 1;
const BSR_VD_ATTR: u8 = 3;
const BSR_XTRA_XTNTS: u8 = 5;
const BSR_SHADOW_XTNTS: u8 = 6;
const BSR_BFS_ATTR: u8 = 8;
const BSR_DMN_MATTR: u8 = 15;
const BMTR_FS_DATA: u8 = 254;
const BMTR_FS_STAT: u8 = 255;

const S_IFMT: u32 = 0o170000;
const S_IFDIR: u32 = 0o040000;
const S_IFREG: u32 = 0o100000;
const S_IFLNK: u32 = 0o120000;

/// Location of the root listing (filesets) among `FileEntry::location`s.
const ROOT_LOCATION: u64 = u64::MAX;

fn u16le(b: &[u8], o: usize) -> u16 {
    u16::from_le_bytes([b[o], b[o + 1]])
}

fn u32le(b: &[u8], o: usize) -> u32 {
    u32::from_le_bytes([b[o], b[o + 1], b[o + 2], b[o + 3]])
}

fn i64le(b: &[u8], o: usize) -> i64 {
    (u32le(b, o) as u64 | (u32le(b, o + 4) as u64) << 32) as i64
}

/// A mcell address: page and cell within the BMT (or RBMT for V4 reserved files).
#[derive(Debug, Clone, Copy, PartialEq, Eq, PartialOrd, Ord)]
struct McellId {
    page: u32,
    cell: u32,
}

impl McellId {
    fn from_raw(v: u32) -> Self {
        McellId {
            page: v >> 5,
            cell: v & 0x1F,
        }
    }
}

/// Which table an mcell ID indexes.
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
enum Table {
    Rbmt,
    Bmt,
}

/// `(bsPage, vdBlk)` boundaries, in page order.
type ExtentMap = Vec<(u32, u32)>;

/// Block of page `p` in an extent map; `None` for a hole or past the end.
fn map_page(map: &ExtentMap, p: u64) -> Option<u64> {
    for w in map.windows(2) {
        let (start, blk) = w[0];
        let end = w[1].0;
        if p >= start as u64 && p < end as u64 {
            if blk == XTNT_TERM || blk == PERM_HOLE {
                return None;
            }
            return Some(blk as u64 + (p - start as u64) * BLKS_PER_PAGE);
        }
    }
    None
}

/// Append one mcell's descriptor array to a map, joining at the shared boundary.
fn append_descriptors(map: &mut ExtentMap, rec: &[u8], at: usize, count: usize) {
    for i in 0..count {
        let o = at + i * 8;
        if o + 8 > rec.len() {
            break;
        }
        let e = (u32le(rec, o), u32le(rec, o + 4));
        // A sub-map's first boundary repeats the previous sub-map's terminator page.
        if let Some(last) = map.last_mut() {
            if last.0 == e.0 && last.1 == XTNT_TERM {
                *last = e;
                continue;
            }
        }
        map.push(e);
    }
}

/// Records of one mcell as `(type, data)`.
fn records(cell: &[u8]) -> Vec<(u8, Vec<u8>)> {
    let mut out = Vec::new();
    let mut o = MCELL_RECORDS;
    while o + 4 <= MCELL {
        let h = u32le(cell, o);
        let count = (h & 0xFFFF) as usize;
        let ty = (h >> 16) as u8;
        if ty == 0 || count < 4 || o + count > MCELL {
            break;
        }
        out.push((ty, cell[o + 4..o + count].to_vec()));
        o += (count + 3) & !3;
    }
    out
}

/// A file as the reader sees it.
#[derive(Debug, Clone)]
struct Inode {
    mode: u32,
    uid: u32,
    gid: u32,
    size: u64,
    mtime: i64,
    frag_slot: u32,
    frag_kb: u32,
    frag_page: u32,
    nlink: u32,
    map: ExtentMap,
    inline: Option<Vec<u8>>,
}

/// One fileset of the domain.
#[derive(Debug, Clone)]
struct Fileset {
    name: String,
    tag: u32,
    /// The fileset's tag sequence (in-use bit set), stamped into every mcell it owns.
    seq: u32,
    clone_id: u32,
    clone_cnt: u32,
    num_clones: u32,
    /// Primary mcell of the fileset's tag directory, whose chain holds `BSR_BFS_ATTR`.
    attr_mcell: McellId,
    /// Pages of its tag directory.
    tagdir: ExtentMap,
    root_tag: u32,
    frag_tag: u32,
}

/// `FileEntry::location` of a file: fileset index in the high bits, tag below.
fn location(set: usize, tag: u32) -> u64 {
    (set as u64) << 32 | tag as u64
}

/// Whether the volume at `offset` carries the AdvFS magic and a version 3 or 4 metadata page.
pub fn looks_like_advfs<R: Read + Seek>(reader: &mut R, offset: u64) -> bool {
    let mut m = [0u8; 4];
    let mut h = [0u8; 16];
    reader.seek(SeekFrom::Start(offset + MAGIC_OFF)).is_ok()
        && reader.read_exact(&mut m).is_ok()
        && u32::from_le_bytes(m) == MAGIC
        && reader
            .seek(SeekFrom::Start(offset + FIRST_PAGE_BLK * BLK))
            .is_ok()
        && reader.read_exact(&mut h).is_ok()
        && matches!(u32le(&h, 12) >> 27, 2..=4)
        && u32le(&h, 12) & 0x07FF_FFFF == 0
}

/// A read-only AdvFS domain on one volume.
pub struct AdvfsFilesystem<R> {
    reader: R,
    offset: u64,
    version: u32,
    vd_index: u16,
    /// Block of each RBMT page (V4); unused on V3.
    rbmt_pages: Vec<u64>,
    bmt: ExtentMap,
    sets: Vec<Fileset>,
    total_bytes: u64,
    cache: BTreeMap<u64, Vec<u8>>,
    edit: Option<write::EditState>,
}

impl<R: Read + Seek> AdvfsFilesystem<R> {
    /// Open the domain volume whose first block is at byte `offset`.
    pub fn open(mut reader: R, offset: u64) -> Result<Self, FilesystemError> {
        if !looks_like_advfs(&mut reader, offset) {
            return Err(FilesystemError::Parse(
                "no AdvFS magic and metadata page".into(),
            ));
        }
        let end = reader.seek(SeekFrom::End(0)).map_err(FilesystemError::Io)?;
        let mut fs = AdvfsFilesystem {
            reader,
            offset,
            version: 0,
            vd_index: 1,
            rbmt_pages: vec![FIRST_PAGE_BLK],
            bmt: Vec::new(),
            sets: Vec::new(),
            total_bytes: end.saturating_sub(offset),
            cache: BTreeMap::new(),
            edit: None,
        };
        let first = fs.page_at(FIRST_PAGE_BLK)?;
        fs.version = (u32le(&first, 12) >> 27).max(3);
        let (bmt_cell, attr_cell) = if fs.version >= 4 { (4, 6) } else { (0, 4) };
        if fs.version >= 4 {
            fs.load_rbmt_pages()?;
        } else {
            // V3: the BMT maps itself; bootstrap with its first two pages at block 32.
            fs.bmt = vec![(0, FIRST_PAGE_BLK as u32), (2, XTNT_TERM)];
        }
        let reserved = if fs.version >= 4 {
            Table::Rbmt
        } else {
            Table::Bmt
        };
        fs.bmt = fs.reserved_map(
            reserved,
            McellId {
                page: 0,
                cell: bmt_cell,
            },
        )?;

        // Volume and domain attributes: the domain's highest-numbered root tag directory.
        let attrs = fs.chain_records(
            reserved,
            0,
            McellId {
                page: 0,
                cell: attr_cell,
            },
        )?;
        if let Some((_, vd)) = attrs.iter().find(|(t, _)| *t == BSR_VD_ATTR) {
            if vd.len() >= 20 {
                fs.vd_index = u16le(vd, 12);
                let blocks = u32le(vd, 16) as u64;
                if blocks > 0 {
                    fs.total_bytes = blocks * BLK;
                }
            }
        }
        if let Some((_, m)) = attrs.iter().find(|(t, _)| *t == BSR_DMN_MATTR) {
            if m.len() >= 26 && u16le(m, 24) > 1 {
                return Err(FilesystemError::Unsupported(format!(
                    "AdvFS domain spans {} volumes; only single-volume domains are read",
                    u16le(m, 24)
                )));
            }
        }
        let root_tagdir = fs.reserved_map(reserved, McellId { page: 0, cell: 2 })?;
        fs.load_filesets(&root_tagdir)?;
        Ok(fs)
    }

    /// On-disk version: 3 (Digital UNIX 4.x layout) or 4 (Tru64 5.x).
    pub fn on_disk_version(&self) -> u32 {
        self.version
    }

    /// Names of the domain's filesets.
    pub fn fileset_names(&self) -> Vec<String> {
        self.sets.iter().map(|s| s.name.clone()).collect()
    }

    fn page_at(&mut self, blk: u64) -> Result<Vec<u8>, FilesystemError> {
        if let Some(p) = self.cache.get(&blk) {
            return Ok(p.clone());
        }
        let mut p = vec![0u8; PAGE];
        self.reader
            .seek(SeekFrom::Start(self.offset + blk * BLK))
            .map_err(FilesystemError::Io)?;
        self.reader
            .read_exact(&mut p)
            .map_err(FilesystemError::Io)?;
        if self.cache.len() > 256 {
            self.cache.clear();
        }
        self.cache.insert(blk, p.clone());
        Ok(p)
    }

    /// RBMT page N+1 is described by cell 27 of page N.
    fn load_rbmt_pages(&mut self) -> Result<(), FilesystemError> {
        let mut seen = BTreeSet::new();
        loop {
            let last = *self.rbmt_pages.last().expect("page 0");
            if !seen.insert(last) || self.rbmt_pages.len() > 4096 {
                break;
            }
            let page = self.page_at(last)?;
            let cell = &page[16 + 27 * MCELL..16 + 28 * MCELL];
            let next = records(cell)
                .into_iter()
                .find(|(t, d)| *t == BSR_XTRA_XTNTS && d.len() >= 12 && u16le(d, 2) > 0)
                .map(|(_, d)| u32le(&d, 8));
            match next {
                Some(b) if b != XTNT_TERM && b != 0 && b as u64 != last => {
                    self.rbmt_pages.push(b as u64)
                }
                _ => break,
            }
        }
        Ok(())
    }

    fn mcell(&mut self, table: Table, id: McellId) -> Result<Vec<u8>, FilesystemError> {
        if id.cell as usize >= MCELLS_PER_PAGE {
            return Err(FilesystemError::InvalidData(format!(
                "mcell {id:?}: cell out of range"
            )));
        }
        let blk = match table {
            Table::Rbmt => *self.rbmt_pages.get(id.page as usize).ok_or_else(|| {
                FilesystemError::InvalidData(format!("RBMT page {} not mapped", id.page))
            })?,
            Table::Bmt => map_page(&self.bmt, id.page as u64).ok_or_else(|| {
                FilesystemError::InvalidData(format!("BMT page {} not mapped", id.page))
            })?,
        };
        let page = self.page_at(blk)?;
        let o = 16 + id.cell as usize * MCELL;
        Ok(page[o..o + MCELL].to_vec())
    }

    /// Follow an mcell's "next" chain from `start`, collecting every record.
    fn chain_records(
        &mut self,
        table: Table,
        _vd: u16,
        start: McellId,
    ) -> Result<Vec<(u8, Vec<u8>)>, FilesystemError> {
        let mut out = Vec::new();
        let mut id = start;
        let mut seen = BTreeSet::new();
        loop {
            if !seen.insert(id) || seen.len() > MAX_CHAIN {
                break;
            }
            let cell = self.mcell(table, id)?;
            out.extend(records(&cell));
            let next_vd = u16le(&cell, 4);
            if next_vd == 0 {
                break;
            }
            if next_vd != self.vd_index {
                return Err(FilesystemError::Unsupported(
                    "mcell chain continues on another volume".into(),
                ));
            }
            id = McellId::from_raw(u32le(&cell, 0));
        }
        Ok(out)
    }

    /// The extents of a reserved file: the primary record, then its extra-extent mcells.
    fn reserved_map(
        &mut self,
        table: Table,
        primary: McellId,
    ) -> Result<ExtentMap, FilesystemError> {
        let cell = self.mcell(table, primary)?;
        let x = records(&cell)
            .into_iter()
            .find(|(t, _)| *t == BSR_XTNTS)
            .map(|(_, d)| d)
            .ok_or_else(|| {
                FilesystemError::InvalidData(format!(
                    "reserved mcell {primary:?} has no extent record"
                ))
            })?;
        if x.len() < 60 {
            return Err(FilesystemError::InvalidData("short extent record".into()));
        }
        let mut map = ExtentMap::new();
        let mcells = u16le(&x, 56) as usize;
        let count = u16le(&x, 58) as usize;
        append_descriptors(&mut map, &x, 60, count);
        let chain_vd = u32le(&x, 4) as u16;
        let mut id = McellId::from_raw(u32le(&x, 8));
        let mut left = mcells.saturating_sub(1);
        let mut guard = 0;
        while chain_vd != 0 && left > 0 && guard < MAX_CHAIN {
            guard += 1;
            let c = self.mcell(table, id)?;
            for (t, d) in records(&c) {
                if t == BSR_XTRA_XTNTS && d.len() >= 4 {
                    append_descriptors(&mut map, &d, 4, u16le(&d, 2) as usize);
                }
            }
            left -= 1;
            if u16le(&c, 4) == 0 {
                break;
            }
            id = McellId::from_raw(u32le(&c, 0));
        }
        Ok(map)
    }

    /// The extents of an ordinary file, given its primary mcell's records.
    fn file_map(&mut self, primary: &[(u8, Vec<u8>)]) -> Result<ExtentMap, FilesystemError> {
        let x = match primary.iter().find(|(t, _)| *t == BSR_XTNTS) {
            Some((_, d)) if d.len() >= 60 => d.clone(),
            _ => return Ok(ExtentMap::new()),
        };
        if u32le(&x, 0) != 0 {
            return Err(FilesystemError::Unsupported(
                "striped AdvFS files are not read".into(),
            ));
        }
        let mut map = ExtentMap::new();
        if self.version >= 4 {
            append_descriptors(&mut map, &x, 60, u16le(&x, 58).min(2) as usize);
        }
        let chain_vd = u32le(&x, 4) as u16;
        let mut id = McellId::from_raw(u32le(&x, 8));
        if chain_vd == 0 {
            return Ok(map);
        }
        if chain_vd != self.vd_index {
            return Err(FilesystemError::Unsupported(
                "extents on another volume".into(),
            ));
        }
        let mut seen = BTreeSet::new();
        loop {
            if !seen.insert(id) || seen.len() > MAX_CHAIN {
                break;
            }
            let c = self.mcell(Table::Bmt, id)?;
            for (t, d) in records(&c) {
                match t {
                    BSR_SHADOW_XTNTS if d.len() >= 8 => {
                        append_descriptors(&mut map, &d, 8, u16le(&d, 6) as usize)
                    }
                    BSR_XTRA_XTNTS if d.len() >= 4 => {
                        append_descriptors(&mut map, &d, 4, u16le(&d, 2) as usize)
                    }
                    _ => {}
                }
            }
            if u16le(&c, 4) == 0 {
                break;
            }
            id = McellId::from_raw(u32le(&c, 0));
        }
        Ok(map)
    }

    /// Read bytes `[pos, pos + len)` of a file with this extent map (holes read as zeros).
    fn read_mapped(
        &mut self,
        map: &ExtentMap,
        pos: u64,
        len: usize,
        out: &mut Vec<u8>,
    ) -> Result<(), FilesystemError> {
        let mut p = pos;
        let end = pos + len as u64;
        while p < end {
            let page = p / PAGE64;
            let within = (p % PAGE64) as usize;
            let take = (PAGE - within).min((end - p) as usize);
            match map_page(map, page) {
                Some(b) => {
                    let pg = self.page_at(b)?;
                    out.extend_from_slice(&pg[within..within + take]);
                }
                None => out.resize(out.len() + take, 0),
            }
            p += take as u64;
        }
        Ok(())
    }

    fn load_filesets(&mut self, root_tagdir: &ExtentMap) -> Result<(), FilesystemError> {
        // A corrupt map can claim 2^32 pages; no tag directory outgrows the volume.
        let pages = root_tagdir
            .last()
            .map_or(0, |e| e.0)
            .min((self.total_bytes / PAGE64) as u32);
        for pg in 0..pages {
            let Some(b) = map_page(root_tagdir, pg as u64) else {
                continue;
            };
            let page = self.page_at(b)?;
            for slot in 0..TAG_ENTRIES {
                let Some(tag) = pg
                    .checked_mul(TAG_ENTRIES as u32)
                    .and_then(|t| t.checked_add(slot as u32))
                else {
                    continue;
                };
                if tag == 0 {
                    continue;
                }
                let o = 16 + slot * 8;
                let seq = u16le(&page, o);
                if seq & 0x8000 == 0 {
                    continue;
                }
                let vd = u16le(&page, o + 2);
                if vd != self.vd_index {
                    continue;
                }
                let id = McellId::from_raw(u32le(&page, o + 4));
                let recs = self.chain_records(Table::Bmt, vd, id)?;
                let attr = match recs
                    .iter()
                    .find(|(t, d)| *t == BSR_BFS_ATTR && d.len() >= 128)
                {
                    Some((_, d)) => d.clone(),
                    None => continue,
                };
                let name: String = attr[88..120]
                    .iter()
                    .take_while(|&&c| c != 0)
                    .map(|&c| c as char)
                    .collect();
                let tagdir = self.file_map(&recs)?;
                self.sets.push(Fileset {
                    name: if name.is_empty() {
                        format!("fileset-{tag}")
                    } else {
                        name
                    },
                    tag,
                    seq: seq as u32,
                    clone_id: u32le(&attr, 52),
                    attr_mcell: id,
                    clone_cnt: u32le(&attr, 56),
                    num_clones: u32le(&attr, 60),
                    tagdir,
                    root_tag: u32le(&attr, 120),
                    frag_tag: u32le(&attr, 16),
                });
            }
        }
        Ok(())
    }

    /// Primary mcell of tag `tag` in fileset `set`.
    fn lookup(&mut self, set: usize, tag: u32) -> Result<McellId, FilesystemError> {
        let fs = self
            .sets
            .get(set)
            .ok_or_else(|| FilesystemError::NotFound(format!("fileset {set}")))?
            .clone();
        let page = tag / TAG_ENTRIES as u32;
        let slot = (tag % TAG_ENTRIES as u32) as usize;
        let b = map_page(&fs.tagdir, page as u64).ok_or_else(|| {
            FilesystemError::NotFound(format!("tag {tag} past the tag directory"))
        })?;
        let pg = self.page_at(b)?;
        let o = 16 + slot * 8;
        if u16le(&pg, o) & 0x8000 == 0 {
            return Err(FilesystemError::NotFound(format!("tag {tag} not in use")));
        }
        if u16le(&pg, o + 2) != self.vd_index {
            return Err(FilesystemError::Unsupported(
                "file lives on another volume".into(),
            ));
        }
        Ok(McellId::from_raw(u32le(&pg, o + 4)))
    }

    /// Extent map of a file that may have no stat record (the frag file).
    fn map_of(&mut self, set: usize, tag: u32) -> Result<ExtentMap, FilesystemError> {
        let id = self.lookup(set, tag)?;
        let recs = self.chain_records(Table::Bmt, self.vd_index, id)?;
        self.file_map(&recs)
    }

    fn inode(&mut self, set: usize, tag: u32) -> Result<Inode, FilesystemError> {
        let id = self.lookup(set, tag)?;
        let recs = self.chain_records(Table::Bmt, self.vd_index, id)?;
        let st = recs
            .iter()
            .find(|(t, d)| *t == BMTR_FS_STAT && d.len() >= 84)
            .map(|(_, d)| d.clone())
            .ok_or_else(|| FilesystemError::InvalidData(format!("tag {tag}: no stat record")))?;
        let map = self.file_map(&recs)?;
        let inline = recs
            .iter()
            .find(|(t, _)| *t == BMTR_FS_DATA)
            .map(|(_, d)| d.clone());
        Ok(Inode {
            mode: u32le(&st, 8),
            uid: u32le(&st, 12),
            gid: u32le(&st, 16),
            size: i64le(&st, 24).max(0) as u64,
            mtime: u32le(&st, 40) as i32 as i64,
            frag_slot: u32le(&st, 68),
            frag_kb: u32le(&st, 72),
            frag_page: u32le(&st, 80),
            nlink: u32le(&st, 76),
            map,
            inline,
        })
    }

    /// Stream a file: mapped pages, then its frag at `frag_page`.
    fn copy(
        &mut self,
        set: usize,
        ino: &Inode,
        max: u64,
        out: &mut dyn Write,
    ) -> Result<u64, FilesystemError> {
        let size = ino.size.min(max);
        if ino.mode & S_IFMT == S_IFLNK {
            if let Some(d) = &ino.inline {
                let n = (size as usize).min(d.len());
                out.write_all(&d[..n]).map_err(FilesystemError::Io)?;
                return Ok(n as u64);
            }
        }
        let has_frag = ino.frag_kb > 0;
        let frag_start = if has_frag {
            ino.frag_page as u64 * PAGE64
        } else {
            u64::MAX
        };
        let mut pos = 0u64;
        let mut buf = Vec::with_capacity(PAGE);
        while pos < size {
            buf.clear();
            if pos >= frag_start {
                let frag_tag = self.sets[set].frag_tag;
                let frag_map = self.map_of(set, frag_tag)?;
                let want = ((ino.frag_kb as u64 * 1024).min(size - pos)) as usize;
                self.read_mapped(&frag_map, ino.frag_slot as u64 * 1024, want, &mut buf)?;
                out.write_all(&buf).map_err(FilesystemError::Io)?;
                pos += want as u64;
                break;
            }
            let take = (PAGE64.min(size - pos).min(frag_start - pos)) as usize;
            self.read_mapped(&ino.map, pos, take, &mut buf)?;
            out.write_all(&buf).map_err(FilesystemError::Io)?;
            pos += take as u64;
        }
        Ok(pos)
    }

    fn read_all(&mut self, set: usize, ino: &Inode, max: u64) -> Result<Vec<u8>, FilesystemError> {
        let mut v = Vec::new();
        self.copy(set, ino, max, &mut v)?;
        Ok(v)
    }
}

/// Parse directory entries from one 512-byte block: `(tag, name)`.
fn parse_dir_block(b: &[u8], out: &mut Vec<(u32, String)>) {
    let mut o = 0usize;
    while o + 12 <= b.len() {
        let tag = u32le(b, o);
        let size = u16le(b, o + 4) as usize;
        let len = u16le(b, o + 6) as usize;
        if size < 12 || size % 4 != 0 || o + size > b.len() {
            break;
        }
        if tag != 0 && 8 + len <= size {
            out.push((
                tag,
                String::from_utf8_lossy(&b[o + 8..o + 8 + len]).into_owned(),
            ));
        }
        o += size;
    }
}

impl<R: Read + Seek + Send> Filesystem for AdvfsFilesystem<R> {
    fn root(&mut self) -> Result<FileEntry, FilesystemError> {
        Ok(FileEntry::new_directory(
            "/".into(),
            "/".into(),
            ROOT_LOCATION,
        ))
    }

    fn list_directory(&mut self, entry: &FileEntry) -> Result<Vec<FileEntry>, FilesystemError> {
        if entry.location == ROOT_LOCATION {
            let sets = self.sets.clone();
            return Ok(sets
                .iter()
                .enumerate()
                .map(|(i, s)| {
                    let mut fe = FileEntry::new_directory(
                        s.name.clone(),
                        format!("/{}", s.name),
                        location(i, s.root_tag),
                    );
                    fe.native_attrs = Some(format!("fileset tag {}", s.tag));
                    fe
                })
                .collect());
        }
        let set = (entry.location >> 32) as usize;
        let tag = entry.location as u32;
        let dir = self.inode(set, tag)?;
        if dir.mode & S_IFMT != S_IFDIR {
            return Err(FilesystemError::InvalidData(format!(
                "{} is not a directory",
                entry.path
            )));
        }
        if dir.size > MAX_DIR {
            return Err(FilesystemError::InvalidData(format!(
                "{}: directory claims {} bytes",
                entry.path, dir.size
            )));
        }
        let data = self.read_all(set, &dir, MAX_DIR)?;
        let mut names = Vec::new();
        // The page trailer shares its last block with a free entry, whose tag 0 skips it.
        for page in data.chunks(PAGE) {
            for blk in page.chunks(DIR_BLOCK) {
                parse_dir_block(blk, &mut names);
            }
        }
        let base = entry.path.trim_end_matches('/').to_string();
        let mut out = Vec::new();
        for (child, name) in names {
            if name == "." || name == ".." || child == tag {
                continue;
            }
            let path = format!("{base}/{name}");
            let fe = match self.inode(set, child) {
                Ok(i) => {
                    let loc = location(set, child);
                    let mut fe = match i.mode & S_IFMT {
                        S_IFDIR => FileEntry::new_directory(name, path, loc),
                        S_IFREG => FileEntry::new_file(name, path, i.size, loc),
                        S_IFLNK => {
                            let target = String::from_utf8_lossy(&self.read_all(set, &i, 4096)?)
                                .into_owned();
                            FileEntry::new_symlink(name, path, i.size, loc, target)
                        }
                        0o020000 => {
                            FileEntry::new_special(name, path, loc, "character device".into())
                        }
                        0o060000 => FileEntry::new_special(name, path, loc, "block device".into()),
                        0o010000 => FileEntry::new_special(name, path, loc, "fifo".into()),
                        _ => FileEntry::new_special(name, path, loc, "special file".into()),
                    };
                    fe.mode = Some(i.mode);
                    fe.uid = Some(i.uid);
                    fe.gid = Some(i.gid);
                    if i.mtime > 0 {
                        fe.modified_unix = Some(i.mtime as u64);
                        fe.modified = Some(disk_core::unix_common::inode::format_unix_timestamp(
                            i.mtime,
                        ));
                    }
                    if i.nlink > 1 && i.mode & S_IFMT == S_IFREG {
                        fe.native_attrs = Some(format!("{} links", i.nlink));
                    }
                    fe
                }
                Err(_) => FileEntry::new_special(
                    name,
                    path,
                    location(set, child),
                    "unreadable mcell".into(),
                ),
            };
            out.push(fe);
        }
        Ok(out)
    }

    fn read_file(
        &mut self,
        entry: &FileEntry,
        max_bytes: usize,
    ) -> Result<Vec<u8>, FilesystemError> {
        let set = (entry.location >> 32) as usize;
        let ino = self.inode(set, entry.location as u32)?;
        self.read_all(set, &ino, max_bytes as u64)
    }

    fn write_file_to(
        &mut self,
        entry: &FileEntry,
        writer: &mut dyn Write,
    ) -> Result<u64, FilesystemError> {
        let set = (entry.location >> 32) as usize;
        let ino = self.inode(set, entry.location as u32)?;
        self.copy(set, &ino, u64::MAX, writer)
    }

    fn volume_label(&self) -> Option<&str> {
        None
    }

    fn fs_type(&self) -> &str {
        if self.version >= 4 {
            "AdvFS (v4)"
        } else {
            "AdvFS (v3)"
        }
    }

    fn total_size(&self) -> u64 {
        self.total_bytes
    }

    fn used_size(&self) -> u64 {
        self.total_bytes
    }
}

mod write;

#[cfg(test)]
mod tests {
    use super::*;

    #[test]
    fn extent_boundaries_map_pages_and_holes() {
        // Pages 0-1 at block 100, 2-3 a hole, 4-5 at block 500, end at 6.
        let map: ExtentMap = vec![(0, 100), (2, XTNT_TERM), (4, 500), (6, XTNT_TERM)];
        assert_eq!(map_page(&map, 0), Some(100));
        assert_eq!(map_page(&map, 1), Some(116));
        assert_eq!(map_page(&map, 3), None);
        assert_eq!(map_page(&map, 5), Some(516));
        assert_eq!(map_page(&map, 6), None);
    }

    #[test]
    fn sub_maps_join_at_the_terminator() {
        let mut map = ExtentMap::new();
        let mut a = vec![0u8; 16];
        a[0..8].copy_from_slice(&[0, 0, 0, 0, 100, 0, 0, 0]);
        a[8..16].copy_from_slice(&[2, 0, 0, 0, 0xFF, 0xFF, 0xFF, 0xFF]);
        append_descriptors(&mut map, &a, 0, 2);
        let mut b = vec![0u8; 16];
        b[0..8].copy_from_slice(&[2, 0, 0, 0, 200, 0, 0, 0]);
        b[8..16].copy_from_slice(&[3, 0, 0, 0, 0xFF, 0xFF, 0xFF, 0xFF]);
        append_descriptors(&mut map, &b, 0, 2);
        assert_eq!(map, vec![(0, 100), (2, 200), (3, XTNT_TERM)]);
        assert_eq!(map_page(&map, 2), Some(200));
    }

    #[test]
    fn mcell_records_walk_until_nil() {
        let mut cell = vec![0u8; MCELL];
        let mut o = MCELL_RECORDS;
        for (ty, len) in [(BMTR_FS_STAT, 92u32), (BSR_XTNTS, 81)] {
            cell[o..o + 4].copy_from_slice(&((ty as u32) << 16 | len).to_le_bytes());
            o += ((len as usize) + 3) & !3;
        }
        let r = records(&cell);
        assert_eq!(r.len(), 2);
        assert_eq!((r[0].0, r[0].1.len()), (BMTR_FS_STAT, 88));
        assert_eq!((r[1].0, r[1].1.len()), (BSR_XTNTS, 77));
    }

    #[test]
    fn directory_entries_pad_names_to_four() {
        let mut b = vec![0u8; DIR_BLOCK];
        let mut put = |o: usize, tag: u32, name: &str| -> usize {
            let pad = 4 - name.len() % 4;
            let size = 8 + name.len() + pad + 8;
            b[o..o + 4].copy_from_slice(&tag.to_le_bytes());
            b[o + 4..o + 6].copy_from_slice(&(size as u16).to_le_bytes());
            b[o + 6..o + 8].copy_from_slice(&(name.len() as u16).to_le_bytes());
            b[o + 8..o + 8 + name.len()].copy_from_slice(name.as_bytes());
            o + size
        };
        let o = put(0, 2, ".");
        let o = put(o, 2, "..");
        let o = put(o, 0, "deleted");
        let o = put(o, 7, "hello.c");
        let rest = (DIR_BLOCK - o) as u16;
        b[o + 4..o + 6].copy_from_slice(&rest.to_le_bytes());
        let mut out = Vec::new();
        parse_dir_block(&b, &mut out);
        let names: Vec<(u32, &str)> = out.iter().map(|(t, n)| (*t, n.as_str())).collect();
        assert_eq!(names, vec![(2, "."), (2, ".."), (7, "hello.c")]);
    }
}
