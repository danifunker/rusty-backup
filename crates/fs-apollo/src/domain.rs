//! Apollo Domain/OS (SR10) logical volume: browse, extract and edit (`write.rs`).
//!
//! Every multi-byte field is big-endian. A volume is addressed in **blocks** of 1024 bytes (SCSI
//! disks) or 4096 bytes (the HP 9000/400 layout); every address below is relative to the logical
//! volume's first block, which holds the **LV label** (`bat_$label_t`).
//!
//! - The LV label's VTOC header (at 0x4C) names, as **VTOCX**es (`block << 4 | index`), the
//!   network root `//` (0x54), this volume's root `/` (0x58), the paging file and `sysboot`.
//! - A **VTOCE block** holds VTOC entries (0x150 bytes, three a block, on 1 KB volumes; 0x1D0
//!   bytes, eight a block, on 4 KB ones) from byte 8, and ends with `FEDCA984` plus its own block
//!   number. An entry carries the object's UID, type UID, length, dates, parent UID and its
//!   **file map**: direct block pointers from 0xD0 to the end of the entry, then single and double
//!   indirect map blocks named at 0xC4 / 0xC8. Bit 31 of a pointer is a flag; 0 is a hole.
//! - A **directory** is a B-tree of one-block pages. A page has an 0x12-byte header (kind in bits
//!   15-14 of the flags word, the end of its index table at 0x0E); page 0 adds a root area whose
//!   length is at 0x14. The index table lists entry offsets: interior entries (type 1) name a child
//!   page; object (2) and hard-link (3) entries carry the object UID at +4 and a VTOCX hint at
//!   +0x0C; soft links (4) carry their text inline after the name.
//! - `uasc` objects (Unix text) start with a 32-byte stream header that the stream manager hides;
//!   it is stripped on extraction.
//!
//! **Limits.** Objects on other nodes (VTOCX bit 31) and directory entries whose VTOCX
//! hint doesn't match the object's UID are listed as unreadable, rather than looked up through the
//! UID hash. Disks whose controller keeps a 32-byte header in front of every 1024-byte sector
//! (ESDI / ANSI Winchesters, MAME's `.awd`) are read with the headers skipped.

use std::collections::BTreeSet;
use std::io::{Read, Seek, SeekFrom, Write};

use disk_core::entry::FileEntry;
use disk_core::filesystem::{Filesystem, FilesystemError};

/// Last eight bytes of a VTOCE block: this magic, then the block's own address.
const VTOCE_BLOCK_MAGIC: u32 = 0xFEDC_A984;
/// Header in front of each 1024-byte sector on disks behind a header-keeping controller.
pub const BLOCK_HEADER: u64 = 32;
/// Sector of data a header covers.
const SECTOR: u64 = 1024;

/// Byte position of logical byte `x` of block `n`, for a volume at `base` whose blocks of
/// `block` bytes hold `hdr` header bytes in front of every 1024-byte sector.
pub fn block_pos(base: u64, n: u64, block: u64, hdr: u64, x: u64) -> u64 {
    if hdr == 0 {
        return base + n * block + x;
    }
    let stride = SECTOR + hdr;
    base + n * (block / SECTOR) * stride + (x / SECTOR) * stride + hdr + x % SECTOR
}
const LV_VTOC_ROOT: usize = 0x58;
const LV_NAME: usize = 0x04;
/// VTOCE fields.
const E_SYSTYPE: usize = 0x01;
const E_FLAGS: usize = 0x02;
const E_UID: usize = 0x04;
const E_TYPE: usize = 0x0C;
const E_LENGTH: usize = 0x14;
const E_DTM: usize = 0x1C;
const E_FILEMAP1: usize = 0xC4;
const E_FILEMAP2: usize = 0xC8;
const E_DIRECT: usize = 0xD0;
const FLAG_IN_USE: u16 = 0x8000;
/// Type UID high words.
const TYPE_UASC: u32 = 0x311;
/// The `uasc` stream header the stream manager hides.
const UASC_HEADER: u64 = 32;
/// 4 us clock ticks in one `clockh` unit (the high 32 of 48 bits), as microseconds.
const CLOCKH_MICROS: u64 = 65_536 * 4;
/// Unix time of the Apollo epoch, 1980-01-01.
const APOLLO_EPOCH_UNIX: u64 = 315_532_800;
/// Directory depth guard (the kernel's own limit is 8).
const MAX_DIR_DEPTH: usize = 16;

fn be16(b: &[u8], o: usize) -> u16 {
    u16::from_be_bytes([b[o], b[o + 1]])
}

fn be32(b: &[u8], o: usize) -> u32 {
    u32::from_be_bytes([b[o], b[o + 1], b[o + 2], b[o + 3]])
}

/// Name of a well-known type UID, for File Info.
pub fn type_name(hi: u32) -> Option<&'static str> {
    Some(match hi {
        0x300 => "rec",
        0x301 => "hdru",
        0x302 => "obj",
        0x304 => "undef",
        0x305 => "pad",
        0x310 => "pipe",
        0x311 => "uasc",
        0x312 => "directory",
        0x313 => "unix directory",
        0x314 => "mt",
        0x315 => "sysboot",
        0x317 => "bitmap",
        0x318 => "objlib",
        0x31e => "slink",
        0x321 => "unstruct",
        0x322 => "coff",
        0x323 => "paging file",
        0x325 => "cmpexe",
        _ => return None,
    })
}

/// VTOC entry geometry for a block size: `(entry bytes, entries per block)`.
fn vtoce_geometry(block: u64) -> Option<(usize, usize)> {
    match block {
        1024 => Some((0x150, 3)),
        4096 => Some((0x1D0, 8)),
        _ => None,
    }
}

/// One parsed VTOC entry.
#[derive(Debug, Clone)]
struct Vtoce {
    systype: u8,
    uid: [u8; 8],
    type_hi: u32,
    length: u64,
    modified_unix: Option<u64>,
    filemap1: u32,
    filemap2: u32,
    direct: Vec<u32>,
}

impl Vtoce {
    fn is_dir(&self) -> bool {
        matches!(self.systype, 1 | 2) || matches!(self.type_hi, 0x312 | 0x313)
    }
}

/// One directory entry.
#[derive(Debug, Clone, PartialEq, Eq)]
enum DirEntry {
    Object {
        name: String,
        uid: [u8; 8],
        vtocx: u32,
    },
    Link {
        name: String,
        target: String,
    },
}

/// Walk one directory page, pushing leaf entries and child page numbers.
fn parse_dir_page(p: &[u8], page_no: u32, out: &mut Vec<DirEntry>, children: &mut Vec<u32>) {
    if p.len() < 0x16 {
        return;
    }
    let index_base = if page_no == 0 {
        0x12 + be16(p, 0x14) as usize
    } else {
        0x12
    };
    let index_end = (be16(p, 0x0E) as usize).min(p.len());
    let mut i = index_base;
    while i + 2 <= index_end {
        let off = be16(p, i) as usize;
        i += 2;
        if off + 4 > p.len() || p[off] & 0x80 != 0 {
            continue;
        }
        let kind = p[off] & 7;
        let len = p[off + 1] as usize;
        let name_at = match kind {
            1 => 4,
            2 => 0x10,
            3 => 0x14,
            4 => 0x0C,
            _ => continue,
        };
        if off + name_at + len > p.len() {
            continue;
        }
        let raw = &p[off + name_at..off + name_at + len];
        if kind == 1 {
            children.push(be16(p, off + 2) as u32);
            continue;
        }
        // The sentinel entry "\0" anchors the leftmost key.
        if raw == [0] || raw.is_empty() {
            continue;
        }
        let name = String::from_utf8_lossy(raw).into_owned();
        if kind == 4 {
            let text_len = be16(p, off + 2) as usize;
            let start = off + name_at + len;
            let target = if be16(p, off + 4) == 0xFFFF && start + text_len <= p.len() {
                String::from_utf8_lossy(&p[start..start + text_len]).into_owned()
            } else {
                String::new()
            };
            out.push(DirEntry::Link { name, target });
        } else {
            let mut uid = [0u8; 8];
            uid.copy_from_slice(&p[off + 4..off + 12]);
            out.push(DirEntry::Object {
                name,
                uid,
                vtocx: be32(p, off + 0x0C),
            });
        }
    }
}

/// Whether the logical volume at `offset` has a Domain/OS LV label and a readable root VTOCE,
/// and if so its block size.
pub fn probe<R: Read + Seek>(reader: &mut R, offset: u64) -> Option<u64> {
    probe_layout(reader, offset).map(|(block, _)| block)
}

/// Block size and per-sector header bytes (32 on disks behind an OMTI-style controller, MAME's
/// `.awd`) of the logical volume at `offset`.
pub fn probe_layout<R: Read + Seek>(reader: &mut R, offset: u64) -> Option<(u64, u64)> {
    let layouts = [
        (4096u64, 0u64),
        (1024, 0),
        (4096, BLOCK_HEADER),
        (1024, BLOCK_HEADER),
    ];
    for (block, hdr) in layouts {
        let mut label = [0u8; 0x100];
        if reader.seek(SeekFrom::Start(offset + hdr)).is_err()
            || reader.read_exact(&mut label).is_err()
        {
            continue;
        }
        if be16(&label, 0) > 1 || be16(&label, 2) != 0 {
            continue;
        }
        let root = be32(&label, LV_VTOC_ROOT);
        if root == 0 || root & 0x8000_0000 != 0 {
            continue;
        }
        let block_no = (root >> 4) as u64;
        let mut tail = [0u8; 8];
        let at = block_pos(offset, block_no, block, hdr, block - 8);
        if reader.seek(SeekFrom::Start(at)).is_ok()
            && reader.read_exact(&mut tail).is_ok()
            && be32(&tail, 0) == VTOCE_BLOCK_MAGIC
            && be32(&tail, 4) as u64 == block_no
        {
            return Some((block, hdr));
        }
    }
    None
}

/// Whether `offset` starts a Domain/OS logical volume.
pub fn looks_like_domain<R: Read + Seek>(reader: &mut R, offset: u64) -> bool {
    probe(reader, offset).is_some()
}

/// A read-only Domain/OS logical volume.
pub struct DomainFilesystem<R> {
    reader: R,
    offset: u64,
    block: u64,
    /// Header bytes in front of each 1024-byte sector's data: 0, or 32.
    hdr: u64,
    root: u32,
    volume_name: String,
    total_bytes: u64,
    free_bytes: Option<u64>,
    /// Label and BAT of an edit, loaded by the first change.
    edit: Option<write::EditState>,
}

impl<R: Read + Seek> DomainFilesystem<R> {
    /// Open the logical volume whose label block is at byte `offset`.
    pub fn open(mut reader: R, offset: u64) -> Result<Self, FilesystemError> {
        let (block, hdr) = probe_layout(&mut reader, offset).ok_or_else(|| {
            FilesystemError::Parse("no Domain/OS logical volume label with a readable root".into())
        })?;
        let mut label = vec![0u8; block as usize];
        reader
            .seek(SeekFrom::Start(offset + hdr))
            .map_err(FilesystemError::Io)?;
        reader.read_exact(&mut label).map_err(FilesystemError::Io)?;
        let volume_name = String::from_utf8_lossy(&label[LV_NAME..LV_NAME + 32])
            .trim()
            .to_string();
        // BAT: blocks represented at 0x2C, free at 0x30; the LV label and boot area sit before them.
        let represented = be32(&label, 0x2C) as u64;
        let free = be32(&label, 0x30) as u64;
        let end = reader.seek(SeekFrom::End(0)).map_err(FilesystemError::Io)?;
        let total_bytes = if represented > 0 {
            represented * block
        } else {
            end.saturating_sub(offset)
        };
        Ok(DomainFilesystem {
            reader,
            offset,
            block,
            hdr,
            root: be32(&label, LV_VTOC_ROOT),
            volume_name,
            total_bytes,
            free_bytes: (free <= represented && represented > 0).then_some(free * block),
            edit: None,
        })
    }

    /// Block size of the volume: 1024 or 4096.
    pub fn block_size(&self) -> u64 {
        self.block
    }

    fn read_block(&mut self, n: u64, buf: &mut [u8]) -> Result<(), FilesystemError> {
        let run = if self.hdr == 0 {
            buf.len()
        } else {
            SECTOR as usize
        };
        for (i, piece) in buf.chunks_mut(run).enumerate() {
            let at = block_pos(self.offset, n, self.block, self.hdr, (i * run) as u64);
            self.reader
                .seek(SeekFrom::Start(at))
                .map_err(FilesystemError::Io)?;
            self.reader.read_exact(piece).map_err(FilesystemError::Io)?;
        }
        Ok(())
    }

    fn vtoce(&mut self, vtocx: u32) -> Result<Vtoce, FilesystemError> {
        if vtocx & 0x8000_0000 != 0 {
            return Err(FilesystemError::Unsupported(
                "object lives on another node".into(),
            ));
        }
        let (size, per_block) = vtoce_geometry(self.block).expect("probed block size");
        let index = (vtocx & 0xF) as usize;
        let blk = (vtocx >> 4) as u64;
        if index >= per_block {
            return Err(FilesystemError::InvalidData(format!(
                "VTOCX {vtocx:#x}: index past the block"
            )));
        }
        let mut b = vec![0u8; self.block as usize];
        self.read_block(blk, &mut b)?;
        let tail = b.len() - 8;
        if be32(&b, tail) != VTOCE_BLOCK_MAGIC || be32(&b, tail + 4) as u64 != blk {
            return Err(FilesystemError::InvalidData(format!(
                "VTOCX {vtocx:#x}: block {blk} is not a VTOCE block"
            )));
        }
        let e = &b[8 + index * size..8 + (index + 1) * size];
        if be16(e, E_FLAGS) & FLAG_IN_USE == 0 {
            return Err(FilesystemError::NotFound(format!(
                "VTOCX {vtocx:#x}: entry not in use"
            )));
        }
        let mut uid = [0u8; 8];
        uid.copy_from_slice(&e[E_UID..E_UID + 8]);
        let clockh = be32(e, E_DTM) as u64;
        Ok(Vtoce {
            systype: e[E_SYSTYPE],
            uid,
            type_hi: be32(e, E_TYPE),
            length: be32(e, E_LENGTH) as u64,
            modified_unix: (clockh != 0)
                .then(|| APOLLO_EPOCH_UNIX + clockh * CLOCKH_MICROS / 1_000_000),
            filemap1: be32(e, E_FILEMAP1),
            filemap2: be32(e, E_FILEMAP2),
            direct: (E_DIRECT..size).step_by(4).map(|o| be32(e, o)).collect(),
        })
    }

    /// Block of page `n` of an object; `None` for a hole.
    fn page_block(&mut self, v: &Vtoce, n: u64) -> Result<Option<u64>, FilesystemError> {
        let ptr = |p: u32| {
            let p = p & 0x7FFF_FFFF;
            (p != 0).then_some(p as u64)
        };
        let direct = v.direct.len() as u64;
        if n < direct {
            return Ok(ptr(v.direct[n as usize]));
        }
        let per = self.block / 4;
        let mut map = vec![0u8; self.block as usize];
        let n = n - direct;
        if n < per {
            let Some(m) = ptr(v.filemap1) else {
                return Ok(None);
            };
            self.read_block(m, &mut map)?;
            return Ok(ptr(be32(&map, n as usize * 4)));
        }
        let n = n - per;
        if n < per * per {
            let Some(m2) = ptr(v.filemap2) else {
                return Ok(None);
            };
            self.read_block(m2, &mut map)?;
            let Some(m1) = ptr(be32(&map, (n / per) as usize * 4)) else {
                return Ok(None);
            };
            self.read_block(m1, &mut map)?;
            return Ok(ptr(be32(&map, (n % per) as usize * 4)));
        }
        Err(FilesystemError::Unsupported(
            "object larger than a double-indirect file map".into(),
        ))
    }

    /// Byte range of an object that holds its user data (skips a `uasc` header).
    fn data_range(&mut self, v: &Vtoce) -> Result<(u64, u64), FilesystemError> {
        if v.type_hi == TYPE_UASC && v.length >= UASC_HEADER {
            let mut first = vec![0u8; self.block as usize];
            if let Some(b) = self.page_block(v, 0)? {
                self.read_block(b, &mut first)?;
                let hdr = be16(&first, 0) as u64;
                if hdr == UASC_HEADER {
                    return Ok((UASC_HEADER, v.length));
                }
            }
        }
        Ok((0, v.length))
    }

    /// Stream object bytes `[start, end)` (clamped to `max`) to `out`.
    fn copy_range(
        &mut self,
        v: &Vtoce,
        start: u64,
        end: u64,
        max: u64,
        out: &mut dyn Write,
    ) -> Result<u64, FilesystemError> {
        let end = end.min(start.saturating_add(max));
        let mut pos = start;
        let mut buf = vec![0u8; self.block as usize];
        while pos < end {
            let page = pos / self.block;
            let within = (pos % self.block) as usize;
            match self.page_block(v, page)? {
                Some(b) => self.read_block(b, &mut buf)?,
                None => buf.iter_mut().for_each(|c| *c = 0),
            }
            let take = ((self.block as usize - within) as u64).min(end - pos) as usize;
            out.write_all(&buf[within..within + take])
                .map_err(FilesystemError::Io)?;
            pos += take as u64;
        }
        Ok(pos - start)
    }

    fn read_directory(&mut self, vtocx: u32) -> Result<Vec<DirEntry>, FilesystemError> {
        let v = self.vtoce(vtocx)?;
        if !v.is_dir() {
            return Err(FilesystemError::InvalidData(format!(
                "VTOCX {vtocx:#x} is not a directory"
            )));
        }
        let pages = v.length.div_ceil(self.block);
        let mut out = Vec::new();
        let mut seen = BTreeSet::new();
        let mut stack = vec![(0u32, 0usize)];
        let mut buf = vec![0u8; self.block as usize];
        while let Some((page, depth)) = stack.pop() {
            if page as u64 >= pages || depth > MAX_DIR_DEPTH || !seen.insert(page) {
                continue;
            }
            let Some(b) = self.page_block(&v, page as u64)? else {
                continue;
            };
            self.read_block(b, &mut buf)?;
            let mut children = Vec::new();
            parse_dir_page(&buf, page, &mut out, &mut children);
            // Children pushed in reverse keep the listing in key order.
            for c in children.into_iter().rev() {
                stack.push((c, depth + 1));
            }
        }
        Ok(out)
    }

    fn object_entry(&mut self, path: String, name: String, uid: [u8; 8], vtocx: u32) -> FileEntry {
        let unreadable = |name: String, path: String, why: &str| {
            FileEntry::new_special(name, path, vtocx as u64, why.to_string())
        };
        let v = match self.vtoce(vtocx) {
            Ok(v) => v,
            Err(_) => return unreadable(name, path, "unreadable VTOC entry"),
        };
        if v.uid != uid {
            return unreadable(name, path, "VTOC hint names another object");
        }
        let mut fe = if v.is_dir() {
            FileEntry::new_directory(name, path, vtocx as u64)
        } else {
            let size = match self.data_range(&v) {
                Ok((s, e)) => e.saturating_sub(s),
                Err(_) => v.length,
            };
            if matches!(v.systype, 4 | 5) {
                FileEntry::new_special(name, path, vtocx as u64, "device".into())
            } else {
                FileEntry::new_file(name, path, size, vtocx as u64)
            }
        };
        if let Some(t) = v.modified_unix {
            fe.modified_unix = Some(t);
            fe.modified = Some(disk_core::unix_common::inode::format_unix_timestamp(
                t as i64,
            ));
        }
        fe.native_attrs = Some(match type_name(v.type_hi) {
            Some(t) => format!("type {t}"),
            None => format!("type {:#x}", v.type_hi),
        });
        fe
    }
}

impl<R: Read + Seek + Send> Filesystem for DomainFilesystem<R> {
    fn root(&mut self) -> Result<FileEntry, FilesystemError> {
        Ok(FileEntry::new_directory(
            "/".into(),
            "/".into(),
            self.root as u64,
        ))
    }

    fn list_directory(&mut self, entry: &FileEntry) -> Result<Vec<FileEntry>, FilesystemError> {
        let dir = entry.location as u32;
        let base = entry.path.trim_end_matches('/').to_string();
        let mut out = Vec::new();
        for e in self.read_directory(dir)? {
            match e {
                DirEntry::Object { name, uid, vtocx } => {
                    if vtocx == dir {
                        continue;
                    }
                    let path = format!("{base}/{name}");
                    out.push(self.object_entry(path, name, uid, vtocx));
                }
                DirEntry::Link { name, target } => {
                    let path = format!("{base}/{name}");
                    let len = target.len() as u64;
                    out.push(FileEntry::new_symlink(name, path, len, 0, target));
                }
            }
        }
        Ok(out)
    }

    fn read_file(
        &mut self,
        entry: &FileEntry,
        max_bytes: usize,
    ) -> Result<Vec<u8>, FilesystemError> {
        let mut out = Vec::new();
        let v = self.vtoce(entry.location as u32)?;
        let (s, e) = self.data_range(&v)?;
        self.copy_range(&v, s, e, max_bytes as u64, &mut out)?;
        Ok(out)
    }

    fn write_file_to(
        &mut self,
        entry: &FileEntry,
        writer: &mut dyn Write,
    ) -> Result<u64, FilesystemError> {
        let v = self.vtoce(entry.location as u32)?;
        let (s, e) = self.data_range(&v)?;
        self.copy_range(&v, s, e, u64::MAX, writer)
    }

    fn volume_label(&self) -> Option<&str> {
        if self.volume_name.is_empty() {
            None
        } else {
            Some(&self.volume_name)
        }
    }

    fn fs_type(&self) -> &str {
        "Domain/OS"
    }

    fn total_size(&self) -> u64 {
        self.total_bytes
    }

    fn used_size(&self) -> u64 {
        match self.free_bytes {
            Some(f) => self.total_bytes.saturating_sub(f),
            None => self.total_bytes,
        }
    }

    fn allocation_unit(&self) -> Option<u64> {
        Some(self.block)
    }
}

mod write;
pub use write::{
    check_domain_disk, domain_disk_bounds, resize_domain_disk, DomainDiskBounds,
    DOMAIN_MAX_DISK_BYTES,
};

#[cfg(test)]
mod tests;
