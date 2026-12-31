//! Domain/OS editing: create, delete and rename files, directories and soft links.
//!
//! The layout rules are in `docs/domain_os_editing.md`. In short: the BAT (set bit = free) and
//! the LV label's counts are kept in memory and written at the end of every operation; a new
//! object gets a VTOCE slot from its BAT partition's chain and a slot in its UID's hash bucket;
//! a changed directory is re-encoded whole as a fresh B-tree. On disks that keep block headers
//! every 1024-byte sector of a written block gets the header the kernel checks (owner UID, page
//! within the object, system-type word, physical address).

use super::*;
use disk_core::filesystem::{CreateDirectoryOptions, CreateFileOptions, EditableFilesystem};

const MAGIC_BUCKET: u32 = 0xFEDC_A985;
const BUCKET_BYTES: usize = 0xF8;
const BUCKET_SLOTS: usize = 20;
const UID_LV_LABEL: u32 = 0x201;
const UID_VTOC: u32 = 0x202;
const UID_BAT: u32 = 0x203;
const UID_BUCKET: u32 = 0x204;
const TYPE_UNSTRUCT: u32 = 0x321;

// LV label fields.
const L_REPRESENTED: usize = 0x2C;
const L_FREE: usize = 0x30;
const L_BAT_FIRST: usize = 0x34;
const L_FIRST_BIT: usize = 0x38;
const L_HASH_TYPE: usize = 0x4C;
const L_HASH_SIZE: usize = 0x4E;
const L_BKT_ADDED: usize = 0x50;
const L_PAGING: usize = 0x5C;
const L_SYSBOOT: usize = 0x60;
const L_VTOC_MAP: usize = 0x64;
const L_CUR_BKT: usize = 0xA0;
const L_CUR_BKT_IDX: usize = 0xA4;
const L_NODE: usize = 0xB4;
const L_SALVAGE: usize = 0xCE;
const L_NPART: usize = 0xFC;
const L_PART_START: usize = 0xFE;
const L_PART_SIZE: usize = 0x100;
const L_PARTS: usize = 0x108;

// VTOCE fields not in the reader.
const E_BLOCKS: usize = 0x18;
const E_DTU: usize = 0x24;
const E_DTC: usize = 0x2C;
const E_DTA: usize = 0x34;
const E_PARENT: usize = 0x3C;
const E_PROT: usize = 0x48;
const E_REFCOUNT: usize = 0x74;
const E_FILEMAP3: usize = 0xCC;
/// user.none.none, rights 1F 1F 1F 0F: what apollofs gives new objects and SR10 tapes carry.
const DEFAULT_PROT: [u8; 44] = [
    0x00, 0x80, 0x00, 0x00, 0, 0, 0, 0, 0x00, 0x80, 0x00, 0x40, 0, 0, 0, 0, 0x00, 0x80, 0x00, 0x80,
    0, 0, 0, 0, 0x1F, 0x1F, 0x1F, 0x0F, 0, 0, 0, 0, 0, 0, 0, 0x0C, 0, 0, 0, 0x0C, 0, 0, 0, 0x0C,
];

// Directory pages.
const D_ROOT_AREA: usize = 0x12;
const D_INDEX_ROOT: usize = 0x82;
const PAGE_LEAF: u16 = 0x0005;
const PAGE_INTERIOR: u16 = 0x4005;

fn put16(b: &mut [u8], o: usize, v: u16) {
    b[o..o + 2].copy_from_slice(&v.to_be_bytes());
}

fn put32(b: &mut [u8], o: usize, v: u32) {
    b[o..o + 4].copy_from_slice(&v.to_be_bytes());
}

fn canned(hi: u32) -> [u8; 8] {
    let mut u = [0u8; 8];
    u[..4].copy_from_slice(&hi.to_be_bytes());
    u
}

fn edit_err(msg: impl Into<String>) -> FilesystemError {
    FilesystemError::InvalidData(msg.into())
}

/// What a block header says about its block.
#[derive(Clone, Copy)]
struct Owner {
    uid: [u8; 8],
    page: u32,
    systype: u32,
}

impl Owner {
    fn system(uid: u32, page: u64) -> Self {
        Owner {
            uid: canned(uid),
            page: page as u32,
            systype: 0,
        }
    }
}

/// One live directory entry, kept as its encoded bytes (unpadded).
#[derive(Clone)]
struct RawEntry {
    name: Vec<u8>,
    body: Vec<u8>,
}

impl RawEntry {
    fn kind(&self) -> u8 {
        self.body[0] & 7
    }

    fn uid(&self) -> Option<[u8; 8]> {
        matches!(self.kind(), 2 | 3).then(|| {
            let mut u = [0u8; 8];
            u.copy_from_slice(&self.body[4..12]);
            u
        })
    }

    fn object(name: &[u8], uid: [u8; 8], vtocx: u32) -> Self {
        let mut body = vec![0u8; 0x10 + name.len()];
        body[0] = 2;
        body[1] = name.len() as u8;
        body[4..12].copy_from_slice(&uid);
        put32(&mut body, 0x0C, vtocx);
        body[0x10..].copy_from_slice(name);
        RawEntry {
            name: name.to_vec(),
            body,
        }
    }

    fn link(name: &[u8], target: &[u8]) -> Self {
        let mut body = vec![0u8; 0x0C + name.len() + target.len()];
        body[0] = 4;
        body[1] = name.len() as u8;
        put16(&mut body, 2, target.len() as u16);
        put16(&mut body, 4, 0xFFFF);
        body[0x0C..0x0C + name.len()].copy_from_slice(name);
        body[0x0C + name.len()..].copy_from_slice(target);
        RawEntry {
            name: name.to_vec(),
            body,
        }
    }

    fn interior(name: &[u8], child: u16) -> Self {
        let mut body = vec![0u8; 4 + name.len()];
        body[0] = 1;
        body[1] = name.len() as u8;
        put16(&mut body, 2, child);
        body[4..].copy_from_slice(name);
        RawEntry {
            name: name.to_vec(),
            body,
        }
    }

    /// The same entry under another name.
    fn renamed(&self, name: &[u8]) -> Self {
        let at = match self.kind() {
            2 => 0x10,
            3 => 0x14,
            _ => 0x0C,
        };
        let mut body = self.body[..at].to_vec();
        body[1] = name.len() as u8;
        body.extend_from_slice(name);
        body.extend_from_slice(&self.body[at + self.name.len()..]);
        RawEntry {
            name: name.to_vec(),
            body,
        }
    }

    fn padded(&self) -> usize {
        self.body.len().div_ceil(4) * 4
    }
}

/// Encoded size of an entry, or `None` for a malformed one.
fn entry_len(p: &[u8], off: usize) -> Option<(usize, usize)> {
    let kind = p[off] & 7;
    let n = p[off + 1] as usize;
    let (name_at, extra) = match kind {
        1 => (4, 0),
        2 => (0x10, 0),
        3 => (0x14, 0),
        4 => (0x0C, be16(p, off + 2) as usize),
        _ => return None,
    };
    (off + name_at + n + extra <= p.len()).then_some((name_at, name_at + n + extra))
}

/// The pieces of a directory a re-encode needs.
struct DirContent {
    root_area: Vec<u8>,
    entries: Vec<RawEntry>,
}

/// Memory-resident state of an edit: the LV label and the BAT.
#[derive(Clone)]
pub(super) struct EditState {
    label: Vec<u8>,
    bat: Vec<u8>,
    /// Physical block of LV block 0, for block headers.
    lv_phys: u64,
    /// 48-bit clock every new object and header is stamped with.
    clock: u64,
    /// Next UID time (36 bits) to hand out.
    next_uid: u64,
    node: u32,
}

impl EditState {
    fn first_bit(&self) -> u64 {
        be32(&self.label, L_FIRST_BIT) as u64
    }

    fn represented(&self) -> u64 {
        be32(&self.label, L_REPRESENTED) as u64
    }

    fn is_free(&self, b: u64) -> bool {
        let rel = b - self.first_bit();
        let w = be32(&self.bat, (rel as usize >> 5) * 4);
        (w >> (rel & 31)) & 1 == 1
    }

    fn in_bat(&self, b: u64) -> bool {
        b >= self.first_bit() && b < self.first_bit() + self.represented()
    }

    fn partition(&self, b: u64) -> Option<usize> {
        let n = be16(&self.label, L_NPART) as u64;
        let start = be16(&self.label, L_PART_START) as u64;
        let size = be32(&self.label, L_PART_SIZE) as u64;
        let i = if b < start || size == 0 {
            0
        } else {
            (b - start) / size
        };
        (i < n).then_some(i as usize)
    }

    fn set(&mut self, b: u64, free: bool) -> Result<(), FilesystemError> {
        if !self.in_bat(b) || self.is_free(b) == free {
            return Err(edit_err(format!(
                "BAT: block {b} is already {}",
                if free { "free" } else { "allocated" }
            )));
        }
        let rel = b - self.first_bit();
        let at = (rel as usize >> 5) * 4;
        let w = be32(&self.bat, at) ^ (1 << (rel & 31));
        put32(&mut self.bat, at, w);
        let delta = |v: u32| if free { v + 1 } else { v - 1 };
        let f = delta(be32(&self.label, L_FREE));
        put32(&mut self.label, L_FREE, f);
        if let Some(i) = self.partition(b) {
            let f = delta(be32(&self.label, L_PARTS + 8 * i));
            put32(&mut self.label, L_PARTS + 8 * i, f);
        }
        Ok(())
    }

    /// `n` blocks, one contiguous run at or after `hint` if there is one, else first fit.
    fn allocate(&mut self, n: u64, hint: u64) -> Result<Vec<u64>, FilesystemError> {
        if n == 0 {
            return Ok(Vec::new());
        }
        if n > be32(&self.label, L_FREE) as u64 {
            return Err(FilesystemError::DiskFull(format!(
                "Domain/OS volume: {n} blocks wanted"
            )));
        }
        let (lo, hi) = (self.first_bit(), self.first_bit() + self.represented());
        let hint = hint.clamp(lo, hi - 1);
        let mut found = None;
        for (from, to) in [(hint, hi), (lo, hint)] {
            let mut run = 0;
            for b in from..to {
                run = if self.is_free(b) { run + 1 } else { 0 };
                if run == n {
                    found = Some(b + 1 - n);
                    break;
                }
            }
            if found.is_some() {
                break;
            }
        }
        let blocks: Vec<u64> = match found {
            Some(s) => (s..s + n).collect(),
            None => (hint..hi)
                .chain(lo..hint)
                .filter(|&b| self.is_free(b))
                .take(n as usize)
                .collect(),
        };
        if (blocks.len() as u64) < n {
            return Err(FilesystemError::DiskFull(format!(
                "Domain/OS volume: {n} blocks wanted, the BAT has {} free",
                blocks.len()
            )));
        }
        for &b in &blocks {
            self.set(b, false)?;
        }
        Ok(blocks)
    }

    fn uid(&mut self) -> [u8; 8] {
        let t = self.next_uid;
        self.next_uid += 1;
        let mut u = [0u8; 8];
        u[..4].copy_from_slice(&((t >> 4) as u32).to_be_bytes());
        u[4..].copy_from_slice(&((((t & 0xF) as u32) << 28) | self.node).to_be_bytes());
        u
    }

    /// The 8-byte VTOCE form of the stamp clock.
    fn time(&self) -> [u8; 8] {
        let mut t = [0u8; 8];
        t[..6].copy_from_slice(&self.clock.to_be_bytes()[2..]);
        t
    }
}

/// Map blocks an object of `pages` pages needs: `(L1, L2 root, L2 children)`.
fn map_blocks(pages: u64, direct: u64, per: u64) -> Result<(u64, u64, u64), FilesystemError> {
    if pages <= direct {
        return Ok((0, 0, 0));
    }
    if pages <= direct + per {
        return Ok((1, 0, 0));
    }
    let rest = pages - direct - per;
    if rest > per * per {
        return Err(FilesystemError::Unsupported(
            "object needs a third file-map level".into(),
        ));
    }
    Ok((1, 1, rest.div_ceil(per)))
}

impl<R: Read + Write + Seek + Send> DomainFilesystem<R> {
    /// Open the logical volume at `offset` for editing.
    pub fn open_editable(reader: R, offset: u64) -> Result<Self, FilesystemError> {
        let mut fs = Self::open(reader, offset)?;
        fs.edit_state()?;
        Ok(fs)
    }

    fn st(&mut self) -> &mut EditState {
        self.edit.as_mut().expect("edit state loaded")
    }

    fn write_block(&mut self, n: u64, data: &[u8], owner: Owner) -> Result<(), FilesystemError> {
        let (lv_phys, clockh) = match &self.edit {
            Some(st) => (st.lv_phys, (st.clock >> 16) as u32),
            None => (0, 0),
        };
        if self.hdr == 0 {
            let at = block_pos(self.offset, n, self.block, 0, 0);
            self.reader
                .seek(SeekFrom::Start(at))
                .map_err(FilesystemError::Io)?;
            return self.reader.write_all(data).map_err(FilesystemError::Io);
        }
        let mut h = [0u8; BLOCK_HEADER as usize];
        h[..8].copy_from_slice(&owner.uid);
        put32(&mut h, 0x08, owner.page);
        put32(&mut h, 0x0C, clockh);
        put32(&mut h, 0x10, owner.systype);
        put32(&mut h, 0x1C, (lv_phys + n) as u32);
        for (i, piece) in data.chunks(SECTOR as usize).enumerate() {
            let at = block_pos(self.offset, n, self.block, self.hdr, i as u64 * SECTOR);
            self.reader
                .seek(SeekFrom::Start(at - self.hdr))
                .map_err(FilesystemError::Io)?;
            self.reader.write_all(&h).map_err(FilesystemError::Io)?;
            self.reader.write_all(piece).map_err(FilesystemError::Io)?;
        }
        Ok(())
    }

    fn block_vec(&mut self, n: u64) -> Result<Vec<u8>, FilesystemError> {
        let mut b = vec![0u8; self.block as usize];
        self.read_block(n, &mut b)?;
        Ok(b)
    }

    /// Load the label and BAT, refusing a volume the kernel would want to salvage first.
    fn edit_state(&mut self) -> Result<(), FilesystemError> {
        if self.edit.is_some() {
            return Ok(());
        }
        let label = self.block_vec(0)?;
        if be16(&label, 0) != 1 {
            return Err(FilesystemError::Unsupported(
                "Domain/OS: only SR10 (version 1) volumes are edited".into(),
            ));
        }
        if be16(&label, L_HASH_TYPE) != 2 {
            return Err(FilesystemError::Unsupported(
                "Domain/OS: VTOC hash type other than 2".into(),
            ));
        }
        if be16(&label, L_SALVAGE) != 0 {
            return Err(edit_err(
                "Domain/OS volume was not dismounted cleanly; run salvol on it first",
            ));
        }
        let lv_phys = if self.hdr == 0 {
            0
        } else {
            let mut h = [0u8; 4];
            self.reader
                .seek(SeekFrom::Start(self.offset + 0x1C))
                .map_err(FilesystemError::Io)?;
            self.reader
                .read_exact(&mut h)
                .map_err(FilesystemError::Io)?;
            be32(&h, 0) as u64
        };
        let first = be32(&label, L_BAT_FIRST) as u64;
        let bits = self.block * 8;
        let rep = be32(&label, L_REPRESENTED) as u64;
        let end = self
            .reader
            .seek(SeekFrom::End(0))
            .map_err(FilesystemError::Io)?;
        let stride =
            block_pos(0, 1, self.block, self.hdr, 0) - block_pos(0, 0, self.block, self.hdr, 0);
        let lv_blocks = end.saturating_sub(self.offset) / stride;
        let first_bit = be32(&label, L_FIRST_BIT) as u64;
        let nparts = be16(&label, L_NPART) as usize;
        if rep == 0 || first_bit + rep > lv_blocks + 1 || nparts > 64 || first >= lv_blocks {
            return Err(edit_err(format!(
                "Domain/OS label: BAT of {rep} blocks from {first_bit}, {nparts} zones, \
                 doesn't fit a volume of {lv_blocks} blocks"
            )));
        }
        let nbat = rep.div_ceil(bits);
        let mut bat = Vec::with_capacity((nbat * self.block) as usize);
        for i in 0..nbat {
            bat.extend_from_slice(&self.block_vec(first + i)?);
        }
        let node = be32(&label, L_NODE) & 0xF_FFFF;
        let node = if node == 0 { 0x12345 } else { node };
        let clockh = [0xB0, 0xB8, 0xBC, 0xC0]
            .iter()
            .map(|&o| be32(&label, o))
            .max()
            .unwrap_or(0) as u64;
        let mut st = EditState {
            label,
            bat,
            lv_phys,
            clock: clockh << 16,
            next_uid: 0,
            node,
        };
        let newest = self.newest_uid_time(&st)?;
        st.next_uid = newest.max(st.clock >> 12) + 1;
        self.edit = Some(st);
        Ok(())
    }

    /// Bucket blocks of the VTOC hash table, in order.
    fn bucket_blocks(&self, label: &[u8]) -> Vec<u64> {
        (0..10)
            .flat_map(|i| {
                let n = be16(label, L_VTOC_MAP + 6 * i) as u64;
                let first = be32(label, L_VTOC_MAP + 6 * i + 2) as u64;
                first..first + n
            })
            .collect()
    }

    /// Newest UID time this node has stamped on the volume, so new UIDs never repeat one.
    fn newest_uid_time(&mut self, st: &EditState) -> Result<u64, FilesystemError> {
        let mut newest = 0;
        let per = self.block as usize / 256;
        let mut todo = self.bucket_blocks(&st.label);
        let mut seen = BTreeSet::new();
        while let Some(blk) = todo.pop() {
            if !seen.insert(blk) {
                continue;
            }
            let b = self.block_vec(blk)?;
            for k in 0..per {
                let o = k * BUCKET_BYTES;
                let next = be32(&b, o) as u64;
                if next != 0 {
                    todo.push(next);
                }
                for s in 0..BUCKET_SLOTS {
                    let at = o + 8 + 12 * s;
                    let (hi, lo) = (be32(&b, at) as u64, be32(&b, at + 4));
                    if be32(&b, at + 8) != 0 && lo & 0xF_FFFF == st.node {
                        newest = newest.max(hi << 4 | (lo >> 28) as u64);
                    }
                }
            }
        }
        Ok(newest)
    }

    /// Write the BAT and both copies of the LV label.
    fn flush(&mut self) -> Result<(), FilesystemError> {
        let (label, bat) = {
            let st = self.st();
            (st.label.clone(), st.bat.clone())
        };
        let first = be32(&label, L_BAT_FIRST) as u64;
        for (i, chunk) in bat.chunks(self.block as usize).enumerate() {
            let n = first + i as u64;
            self.write_block(n, chunk, Owner::system(UID_BAT, n))?;
        }
        self.write_block(0, &label, Owner::system(UID_LV_LABEL, 0))?;
        let alt = be32(&label, L_FIRST_BIT) as u64 + be32(&label, L_REPRESENTED) as u64 - 1;
        let old = self.block_vec(alt)?;
        if old[..0x2C] == label[..0x2C] {
            self.write_block(alt, &label, Owner::system(UID_LV_LABEL, alt))?;
        }
        self.reader.flush().map_err(FilesystemError::Io)
    }

    // ---- VTOC hash ----

    /// Block and byte offset of the hash bucket a UID belongs to.
    fn bucket_of(&self, uid: &[u8; 8], label: &[u8]) -> Result<(u64, usize), FilesystemError> {
        let (hi, lo) = (be32(uid, 0), be32(uid, 4));
        let size = be16(label, L_HASH_SIZE) as u32;
        if size == 0 {
            return Err(edit_err("VTOC hash size 0"));
        }
        let x = hi.wrapping_shl(1) | (lo >> 31);
        let h = (((x >> 16) ^ (x & 0xFFFF)) % size) as u64;
        let per = self.block / 256;
        let mut idx = h / per;
        for i in 0..10 {
            let n = be16(label, L_VTOC_MAP + 6 * i) as u64;
            if idx < n {
                let first = be32(label, L_VTOC_MAP + 6 * i + 2) as u64;
                return Ok((first + idx, (h % per) as usize * BUCKET_BYTES));
            }
            idx -= n;
        }
        Err(edit_err("VTOC hash bucket past the VTOC map"))
    }

    /// Bucket slot holding `uid`: `(block, slot offset, vtocx)`.
    fn find_slot(&mut self, uid: &[u8; 8]) -> Result<Option<(u64, usize, u32)>, FilesystemError> {
        let label = self.st().label.clone();
        let (mut blk, mut off) = self.bucket_of(uid, &label)?;
        for _ in 0..10_000 {
            let b = self.block_vec(blk)?;
            for s in 0..BUCKET_SLOTS {
                let at = off + 8 + 12 * s;
                let vx = be32(&b, at + 8);
                if vx != 0 && b[at..at + 8] == uid[..] {
                    return Ok(Some((blk, at, vx)));
                }
            }
            let next = be32(&b, off) as u64;
            if next == 0 {
                return Ok(None);
            }
            off = be16(&b, off + 4) as usize * BUCKET_BYTES;
            blk = next;
        }
        Err(edit_err("VTOC bucket chain loops"))
    }

    fn insert_slot(&mut self, uid: &[u8; 8], vtocx: u32) -> Result<(), FilesystemError> {
        let label = self.st().label.clone();
        let (mut blk, mut off) = self.bucket_of(uid, &label)?;
        let per = self.block / 256;
        for _ in 0..10_000 {
            let mut b = self.block_vec(blk)?;
            if let Some(s) = (0..BUCKET_SLOTS).find(|s| be32(&b, off + 8 + 12 * s + 8) == 0) {
                let at = off + 8 + 12 * s;
                b[at..at + 8].copy_from_slice(uid);
                put32(&mut b, at + 8, vtocx);
                return self.write_block(blk, &b, Owner::system(UID_BUCKET, blk));
            }
            let next = be32(&b, off) as u64;
            if next != 0 {
                off = be16(&b, off + 4) as usize * BUCKET_BYTES;
                blk = next;
                continue;
            }
            // The chain is full: link an overflow bucket, from the current overflow block.
            let mut cur = be32(&self.st().label, L_CUR_BKT) as u64;
            if cur == 0 {
                cur = self.st().allocate(1, blk)?[0];
                let mut nb = vec![0u8; self.block as usize];
                let tail = nb.len() - 8;
                put32(&mut nb, tail, MAGIC_BUCKET);
                put32(&mut nb, tail + 4, cur as u32);
                self.write_block(cur, &nb, Owner::system(UID_BUCKET, cur))?;
                let st = self.st();
                put32(&mut st.label, L_CUR_BKT, cur as u32);
                put16(&mut st.label, L_CUR_BKT_IDX, 0);
                let added = be32(&st.label, L_BKT_ADDED) + 1;
                put32(&mut st.label, L_BKT_ADDED, added);
            }
            let idx = be16(&self.st().label, L_CUR_BKT_IDX);
            put32(&mut b, off, cur as u32);
            put16(&mut b, off + 4, idx);
            self.write_block(blk, &b, Owner::system(UID_BUCKET, blk))?;
            let st = self.st();
            if idx as u64 + 1 >= per {
                put32(&mut st.label, L_CUR_BKT, 0);
                put16(&mut st.label, L_CUR_BKT_IDX, 0);
            } else {
                put16(&mut st.label, L_CUR_BKT_IDX, idx + 1);
            }
            blk = cur;
            off = idx as usize * BUCKET_BYTES;
        }
        Err(edit_err("VTOC bucket chain loops"))
    }

    // ---- VTOCEs ----

    fn vtoce_raw(&mut self, vtocx: u32) -> Result<(Vec<u8>, usize), FilesystemError> {
        let (size, _) = vtoce_geometry(self.block).expect("probed block size");
        let b = self.block_vec((vtocx >> 4) as u64)?;
        let at = 8 + (vtocx & 0xF) as usize * size;
        Ok((b, at))
    }

    fn vtoce_bytes(&mut self, vtocx: u32) -> Result<Vec<u8>, FilesystemError> {
        let (size, _) = vtoce_geometry(self.block).expect("probed block size");
        let (b, at) = self.vtoce_raw(vtocx)?;
        Ok(b[at..at + size].to_vec())
    }

    fn put_vtoce(&mut self, vtocx: u32, e: &[u8]) -> Result<(), FilesystemError> {
        let (mut b, at) = self.vtoce_raw(vtocx)?;
        b[at..at + e.len()].copy_from_slice(e);
        let blk = (vtocx >> 4) as u64;
        self.write_block(blk, &b, Owner::system(UID_VTOC, blk))
    }

    /// A free VTOCE slot, from the partition of `hint` or the emptiest one (`BAT_$ALLOC_VTOCE`).
    fn alloc_vtoce(&mut self, hint: u64) -> Result<u32, FilesystemError> {
        let (_, per_block) = vtoce_geometry(self.block).expect("probed block size");
        let st = self.st();
        let n = be16(&st.label, L_NPART) as usize;
        let size = be32(&st.label, L_PART_SIZE) as u64;
        let start = be16(&st.label, L_PART_START) as u64;
        let free = |st: &EditState, p: usize| be32(&st.label, L_PARTS + 8 * p) as u64;
        let status = |st: &EditState, p: usize| st.label[L_PARTS + 8 * p + 4];
        let t = size >> 3;
        let mut part = st
            .partition(hint)
            .filter(|&p| hint != 0 && free(st, p) >= t);
        if part.is_none() && n > 0 {
            let mut idx = (n >> 1) as i64;
            let mut best: Option<usize> = None;
            for d in 1..=(2 * n as i64 + 1) {
                if idx >= 0 && (idx as usize) < n {
                    let p = idx as usize;
                    if status(st, p) == 2 && free(st, p) > t {
                        part = Some(p);
                        break;
                    }
                    if best.map_or(true, |b| free(st, p) > free(st, b)) {
                        best = Some(p);
                    }
                }
                idx += if d % 2 == 1 { -d } else { d };
            }
            part = part.or(best);
        }
        let p = part.ok_or_else(|| edit_err("no BAT partition for a VTOCE"))?;
        let at = L_PARTS + 8 * p + 4;
        let mut blk = (be32(&st.label, at) & 0xFF_FFFF) as u64;
        if blk == 0 {
            let near = if p == 0 { 0 } else { p as u64 * size + start };
            blk = st.allocate(1, near)?[0];
            let mut nb = vec![0u8; self.block as usize];
            let tail = nb.len() - 8;
            put32(&mut nb, tail, VTOCE_BLOCK_MAGIC);
            put32(&mut nb, tail + 4, blk as u32);
            self.write_block(blk, &nb, Owner::system(UID_VTOC, blk))?;
            let st = self.st();
            let w = be32(&st.label, at) & 0xFF00_0000 | blk as u32;
            put32(&mut st.label, at, w);
        }
        let (esize, _) = vtoce_geometry(self.block).expect("probed block size");
        let mut b = self.block_vec(blk)?;
        let i = (0..per_block)
            .find(|i| be16(&b, 8 + i * esize + E_FLAGS) & FLAG_IN_USE == 0)
            .ok_or_else(|| edit_err(format!("VTOCE block {blk} on the free chain is full")))?;
        let count = be16(&b, 4) + 1;
        put16(&mut b, 4, count);
        // Claim the slot now, so a second allocation before the entry is written can't reuse it.
        put16(&mut b, 8 + i * esize + E_FLAGS, FLAG_IN_USE);
        self.write_block(blk, &b, Owner::system(UID_VTOC, blk))?;
        if count as usize >= per_block {
            let next = be32(&b, 0);
            let st = self.st();
            let w = be32(&st.label, at) & 0xFF00_0000 | (next & 0xFF_FFFF);
            put32(&mut st.label, at, w);
        }
        Ok((blk as u32) << 4 | i as u32)
    }

    fn free_vtoce(&mut self, vtocx: u32, uid: &[u8; 8]) -> Result<(), FilesystemError> {
        let (esize, per_block) = vtoce_geometry(self.block).expect("probed block size");
        if let Some((blk, at, _)) = self.find_slot(uid)? {
            let mut b = self.block_vec(blk)?;
            b[at..at + 12].iter_mut().for_each(|c| *c = 0);
            self.write_block(blk, &b, Owner::system(UID_BUCKET, blk))?;
        }
        let blk = (vtocx >> 4) as u64;
        let mut b = self.block_vec(blk)?;
        let at = 8 + (vtocx & 0xF) as usize * esize;
        b[at..at + esize].iter_mut().for_each(|c| *c = 0);
        let count = be16(&b, 4).saturating_sub(1);
        put16(&mut b, 4, count);
        if count as usize + 1 == per_block {
            let st = self.st();
            let p = st.partition(blk).unwrap_or(0);
            let w_at = L_PARTS + 8 * p + 4;
            let w = be32(&st.label, w_at);
            put32(&mut b, 0, w & 0xFF_FFFF);
            put32(&mut st.label, w_at, w & 0xFF00_0000 | blk as u32);
        }
        self.write_block(blk, &b, Owner::system(UID_VTOC, blk))
    }

    // ---- object data ----

    /// Every data page and map block an object holds.
    fn object_blocks(&mut self, e: &[u8]) -> Result<Vec<u64>, FilesystemError> {
        let ptr = |p: u32| (p & 0x7FFF_FFFF) as u64;
        let mut out: Vec<u64> = (E_DIRECT..e.len())
            .step_by(4)
            .map(|o| ptr(be32(e, o)))
            .filter(|&p| p != 0)
            .collect();
        if be32(e, E_FILEMAP3) != 0 {
            return Err(FilesystemError::Unsupported(
                "object with a third file-map level".into(),
            ));
        }
        let mut maps = Vec::new();
        let l1 = ptr(be32(e, E_FILEMAP1));
        if l1 != 0 {
            maps.push(l1);
        }
        let l2 = ptr(be32(e, E_FILEMAP2));
        if l2 != 0 {
            out.push(l2);
            let m = self.block_vec(l2)?;
            maps.extend(
                (0..m.len() / 4)
                    .map(|i| ptr(be32(&m, i * 4)))
                    .filter(|&p| p != 0),
            );
        }
        for m in maps {
            out.push(m);
            let b = self.block_vec(m)?;
            out.extend(
                (0..b.len() / 4)
                    .map(|i| ptr(be32(&b, i * 4)))
                    .filter(|&p| p != 0),
            );
        }
        Ok(out)
    }

    fn free_object_blocks(&mut self, e: &mut [u8]) -> Result<(), FilesystemError> {
        let blocks = self.object_blocks(e)?;
        // Check them all first: stopping halfway would leave freed blocks still owned.
        let mut seen = BTreeSet::new();
        for &b in &blocks {
            let st = self.st();
            if !st.in_bat(b) || st.is_free(b) || !seen.insert(b) {
                return Err(edit_err(format!(
                    "object block {b} is free, outside the BAT or mapped twice; run salvol"
                )));
            }
        }
        for b in blocks {
            self.st().set(b, true)?;
        }
        e[E_FILEMAP1..].iter_mut().for_each(|c| *c = 0);
        put32(e, E_LENGTH, 0);
        put32(e, E_BLOCKS, 0);
        Ok(())
    }

    /// Write `len` bytes from `data` as the object's pages; fills the VTOCE's map and counts.
    fn write_object(
        &mut self,
        e: &mut [u8],
        data: &mut dyn Read,
        len: u64,
        systype: u32,
        hint: u64,
    ) -> Result<(), FilesystemError> {
        let mut uid = [0u8; 8];
        uid.copy_from_slice(&e[E_UID..E_UID + 8]);
        let bs = self.block;
        let direct = ((e.len() - E_DIRECT) / 4) as u64;
        let per = bs / 4;
        let pages = len.div_ceil(bs);
        let (l1, l2, kids) = map_blocks(pages, direct, per)?;
        let blocks = self.st().allocate(pages + l1 + l2 + kids, hint)?;
        let mut buf = vec![0u8; bs as usize];
        let mut left = len;
        for (p, &b) in blocks[..pages as usize].iter().enumerate() {
            let take = left.min(bs) as usize;
            buf.iter_mut().for_each(|c| *c = 0);
            data.read_exact(&mut buf[..take])
                .map_err(FilesystemError::Io)?;
            left -= take as u64;
            let owner = Owner {
                uid,
                page: p as u32,
                systype,
            };
            self.write_block(b, &buf, owner)?;
        }
        let data_blocks = &blocks[..pages as usize];
        for (p, &b) in data_blocks.iter().enumerate().take(direct as usize) {
            put32(e, E_DIRECT + 4 * p, b as u32);
        }
        let map_owner = |page: u64, level: u32| Owner {
            uid,
            page: page as u32,
            systype: level << 24,
        };
        let mut next_map = pages as usize;
        if l1 == 1 {
            let m = blocks[next_map];
            next_map += 1;
            let mut map = vec![0u8; bs as usize];
            for (i, &b) in data_blocks
                .iter()
                .skip(direct as usize)
                .take(per as usize)
                .enumerate()
            {
                put32(&mut map, 4 * i, b as u32);
            }
            self.write_block(m, &map, map_owner(direct, 1))?;
            put32(e, E_FILEMAP1, m as u32);
        }
        if l2 == 1 {
            let root = blocks[next_map];
            next_map += 1;
            let mut rmap = vec![0u8; bs as usize];
            let rest = &data_blocks[(direct + per) as usize..];
            for (k, chunk) in rest.chunks(per as usize).enumerate() {
                let m = blocks[next_map];
                next_map += 1;
                let mut map = vec![0u8; bs as usize];
                for (i, &b) in chunk.iter().enumerate() {
                    put32(&mut map, 4 * i, b as u32);
                }
                self.write_block(m, &map, map_owner(direct + per + per * k as u64, 1))?;
                put32(&mut rmap, 4 * k, m as u32);
            }
            self.write_block(root, &rmap, map_owner(direct + per, 2))?;
            put32(e, E_FILEMAP2, root as u32);
        }
        put32(e, E_LENGTH, len as u32);
        put32(e, E_BLOCKS, blocks.len() as u32);
        Ok(())
    }

    // ---- directories ----

    fn dir_content(&mut self, vtocx: u32) -> Result<DirContent, FilesystemError> {
        let v = self.vtoce(vtocx)?;
        if !v.is_dir() {
            return Err(edit_err(format!("VTOCX {vtocx:#x} is not a directory")));
        }
        let pages = v.length.div_ceil(self.block);
        let mut entries = Vec::new();
        let mut root_area = Vec::new();
        let mut seen = BTreeSet::new();
        let mut stack = vec![(0u64, 0usize)];
        while let Some((page, depth)) = stack.pop() {
            // Rewriting drops whatever isn't read here, so anything unreadable stops the edit.
            if page >= pages || depth > MAX_DIR_DEPTH || !seen.insert(page) {
                return Err(edit_err(format!(
                    "directory {vtocx:#x}: B-tree page {page} is out of range or reached twice"
                )));
            }
            let b = self
                .page_block(&v, page)?
                .ok_or_else(|| edit_err(format!("directory page {page} is a hole")))?;
            let p = self.block_vec(b)?;
            if page == 0 {
                root_area = p[D_ROOT_AREA..D_INDEX_ROOT].to_vec();
            }
            let base = if page == 0 {
                D_ROOT_AREA + be16(&p, 0x14) as usize
            } else {
                D_ROOT_AREA
            };
            let end = be16(&p, 0x0E) as usize;
            if end > p.len() || end < base {
                return Err(edit_err(format!("directory page {page}: bad index table")));
            }
            let mut kids = Vec::new();
            for i in (base..end.saturating_sub(1)).step_by(2) {
                let off = be16(&p, i) as usize;
                if off + 4 > p.len() {
                    return Err(edit_err(format!(
                        "directory page {page}: entry past the page"
                    )));
                }
                if p[off] & 0x80 != 0 {
                    continue;
                }
                let (name_at, len) =
                    entry_len(&p, off).ok_or_else(|| edit_err("malformed directory entry"))?;
                let name = p[off + name_at..off + name_at + p[off + 1] as usize].to_vec();
                if p[off] & 7 == 1 {
                    kids.push(be16(&p, off + 2) as u64);
                } else if name != [0] {
                    entries.push(RawEntry {
                        name,
                        body: p[off..off + len].to_vec(),
                    });
                }
            }
            for c in kids.into_iter().rev() {
                stack.push((c, depth + 1));
            }
        }
        if root_area.len() != D_INDEX_ROOT - D_ROOT_AREA {
            return Err(edit_err("directory without a root page"));
        }
        entries.sort_by(|a, b| a.name.cmp(&b.name));
        Ok(DirContent { root_area, entries })
    }

    /// Lay a sorted entry list out as B-tree pages (page 0 first).
    fn encode_dir(&mut self, c: &DirContent) -> Result<Vec<Vec<u8>>, FilesystemError> {
        let bs = self.block as usize;
        let sentinel = RawEntry::link(&[0], &[]);
        let new_page = |kind: u16, no: usize, root: bool| {
            let mut p = vec![0u8; bs];
            put16(&mut p, 0, kind);
            put16(&mut p, 0x0A, no as u16);
            put16(&mut p, 0x0C, 0xFFFF);
            put16(
                &mut p,
                0x0E,
                if root { D_INDEX_ROOT } else { D_ROOT_AREA } as u16,
            );
            put16(&mut p, 0x10, bs as u16);
            if root {
                p[D_ROOT_AREA..D_INDEX_ROOT].copy_from_slice(&c.root_area);
            }
            p
        };
        let fits = |p: &[u8], e: &RawEntry, budget: usize| {
            let (end, heap) = (be16(p, 0x0E) as usize, be16(p, 0x10) as usize);
            let heap = if heap == 0 { bs } else { heap };
            heap.checked_sub(e.padded())
                .is_some_and(|h| end + 2 <= h && (bs - heap) + end + e.padded() + 2 <= budget)
        };
        let push = |p: &mut Vec<u8>, e: &RawEntry| {
            let end = be16(p, 0x0E) as usize;
            let heap = match be16(p, 0x10) as usize {
                0 => bs,
                h => h,
            };
            let at = heap - e.padded();
            p[at..at + e.body.len()].copy_from_slice(&e.body);
            put16(p, end, at as u16);
            put16(p, 0x0E, (end + 2) as u16);
            put16(p, 0x10, at as u16);
        };
        // One page if everything fits beside the sentinel.
        let mut root = new_page(PAGE_LEAF, 0, true);
        push(&mut root, &sentinel);
        if c.entries.iter().all(|e| {
            let ok = fits(&root, e, bs);
            if ok {
                push(&mut root, e);
            }
            ok
        }) {
            return Ok(vec![root]);
        }
        let stamp = self.st().uid();
        let budget = bs * 7 / 8;
        let mut pages: Vec<Vec<u8>> = vec![Vec::new()];
        // Page ranges of each level, for the next-page chains.
        let mut ranges = Vec::new();
        // (page number, first name) of the current level.
        let mut level: Vec<(usize, Vec<u8>)> = Vec::new();
        let mut cur: Option<Vec<u8>> = None;
        for e in &c.entries {
            if cur.as_ref().map_or(true, |p| !fits(p, e, budget)) {
                if let Some(p) = cur.take() {
                    pages.push(p);
                }
                let no = pages.len();
                cur = Some(new_page(PAGE_LEAF, no, false));
                level.push((no, e.name.clone()));
            }
            let p = cur.as_mut().expect("page open");
            if !fits(p, e, bs) {
                return Err(edit_err("directory entry larger than a page"));
            }
            push(p, e);
        }
        pages.extend(cur.take());
        ranges.push(1..pages.len());
        let mut depth = 1;
        loop {
            let mut root = new_page(PAGE_INTERIOR, 0, true);
            let first = RawEntry::interior(&[0], level[0].0 as u16);
            push(&mut root, &first);
            let all = level[1..].iter().all(|(no, name)| {
                let e = RawEntry::interior(name, *no as u16);
                let ok = fits(&root, &e, bs);
                if ok {
                    push(&mut root, &e);
                }
                ok
            });
            if all {
                pages[0] = root;
                break;
            }
            depth += 1;
            if depth > 8 || pages.len() >= 0xFFFF {
                return Err(edit_err("directory too large for an 8-level B-tree"));
            }
            let mut upper = Vec::new();
            let mut cur: Option<Vec<u8>> = None;
            for (no, name) in &level {
                let e = RawEntry::interior(name, *no as u16);
                if cur.as_ref().map_or(true, |p| !fits(p, &e, budget)) {
                    if let Some(p) = cur.take() {
                        pages.push(p);
                    }
                    let n = pages.len();
                    cur = Some(new_page(PAGE_INTERIOR, n, false));
                    upper.push((n, name.clone()));
                }
                push(cur.as_mut().expect("page open"), &e);
            }
            let first = ranges.last().map_or(1, |r: &std::ops::Range<usize>| r.end);
            pages.extend(cur.take());
            ranges.push(first..pages.len());
            level = upper;
        }
        // Chain each level's pages and stamp the split UID.
        for r in ranges {
            let last = r.end.saturating_sub(1);
            for (i, p) in pages.iter_mut().enumerate().take(last).skip(r.start) {
                put16(p, 0x0C, (i + 1) as u16);
            }
        }
        for p in pages.iter_mut() {
            p[2..10].copy_from_slice(&stamp);
        }
        Ok(pages)
    }

    /// Replace a directory's pages with a fresh encoding of `c`.
    fn store_dir(&mut self, vtocx: u32, c: &DirContent) -> Result<(), FilesystemError> {
        let pages = self.encode_dir(c)?;
        let mut e = self.vtoce_bytes(vtocx)?;
        self.free_object_blocks(&mut e)?;
        let systype = (e[E_SYSTYPE] as u32) << 16;
        let bytes: Vec<u8> = pages.concat();
        let len = bytes.len() as u64;
        self.write_object(&mut e, &mut &bytes[..], len, systype, (vtocx >> 4) as u64)?;
        let t = self.st().time();
        e[E_DTM..E_DTM + 8].copy_from_slice(&t);
        e[E_DTA..E_DTA + 8].copy_from_slice(&t);
        self.put_vtoce(vtocx, &e)
    }

    fn adjust_refcount(&mut self, vtocx: u32, delta: i32) -> Result<(), FilesystemError> {
        let mut e = self.vtoce_bytes(vtocx)?;
        let n = (be16(&e, E_REFCOUNT) as i32 + delta).max(0) as u16;
        put16(&mut e, E_REFCOUNT, n);
        self.put_vtoce(vtocx, &e)
    }

    fn check_name(&self, name: &str) -> Result<Vec<u8>, FilesystemError> {
        let b = name.as_bytes();
        if b.is_empty()
            || b.len() > 255
            || b.contains(&b'/')
            || b.contains(&0)
            || b == b"."
            || b == b".."
        {
            return Err(FilesystemError::InvalidData(format!(
                "Domain/OS name {name:?}: 1 to 255 bytes, no '/' or NUL"
            )));
        }
        Ok(b.to_vec())
    }

    /// A new object's VTOCE, catalogued under `parent`.
    fn new_vtoce(&mut self, systype: u8, type_hi: u32, parent: &[u8; 8]) -> (Vec<u8>, [u8; 8]) {
        let (size, _) = vtoce_geometry(self.block).expect("probed block size");
        let st = self.st();
        let uid = st.uid();
        let t = st.time();
        let mut e = vec![0u8; size];
        e[0] = 1;
        e[E_SYSTYPE] = systype;
        put16(&mut e, E_FLAGS, 0x9000);
        e[E_UID..E_UID + 8].copy_from_slice(&uid);
        put32(&mut e, E_TYPE, type_hi);
        for o in [E_DTM, E_DTU, E_DTC, E_DTA] {
            e[o..o + 8].copy_from_slice(&t);
        }
        e[E_PARENT..E_PARENT + 8].copy_from_slice(parent);
        e[E_PROT..E_PROT + DEFAULT_PROT.len()].copy_from_slice(&DEFAULT_PROT);
        put16(&mut e, E_REFCOUNT, 1);
        (e, uid)
    }

    /// Blocks an object of `len` bytes takes: its pages and file-map blocks.
    fn blocks_for(&self, len: u64) -> Result<u64, FilesystemError> {
        let (esize, _) = vtoce_geometry(self.block).expect("probed block size");
        let pages = len.div_ceil(self.block);
        let (a, b, c) = map_blocks(pages, ((esize - E_DIRECT) / 4) as u64, self.block / 4)?;
        Ok(pages + a + b + c)
    }

    /// Refuse an edit that can't find `need` more blocks than it gives back, before it writes.
    fn ensure_room(&mut self, need: u64, freed: u64) -> Result<(), FilesystemError> {
        let free = be32(&self.st().label, L_FREE) as u64 + freed;
        if need > free {
            return Err(FilesystemError::DiskFull(format!(
                "Domain/OS volume: {need} blocks needed, {free} free"
            )));
        }
        Ok(())
    }

    /// Put back the label and BAT an edit started from (the UID counter stays where it got to).
    fn restore(&mut self, snap: EditState) {
        let next = self.st().next_uid;
        let mut s = snap;
        s.next_uid = next;
        self.edit = Some(s);
    }

    /// Rewrite a directory as `c`, or leave the volume as it was if that fails.
    fn store_dir_or_restore(&mut self, vtocx: u32, c: &DirContent) -> Result<(), FilesystemError> {
        let snap = self.st().clone();
        let old = self.vtoce_bytes(vtocx)?;
        let freed = be32(&old, E_BLOCKS) as u64;
        let pages = self.encode_dir(c)?.len() as u64;
        let need = self.blocks_for(pages * self.block)?;
        let r = self
            .ensure_room(need, freed)
            .and_then(|_| self.store_dir(vtocx, c));
        if r.is_err() {
            self.restore(snap);
        }
        r
    }

    fn uid_of(&mut self, vtocx: u32) -> Result<[u8; 8], FilesystemError> {
        Ok(self.vtoce(vtocx)?.uid)
    }

    /// Make an object (file or directory) and catalogue it in `parent`.
    fn create_object(
        &mut self,
        parent: &FileEntry,
        name: &str,
        dir: bool,
        data: &mut dyn Read,
        len: u64,
    ) -> Result<FileEntry, FilesystemError> {
        self.edit_state()?;
        let name_b = self.check_name(name)?;
        let pv = parent.location as u32;
        let mut content = self.dir_content(pv)?;
        if content.entries.iter().any(|e| e.name == name_b) {
            return Err(FilesystemError::AlreadyExists(name.to_string()));
        }
        let parent_uid = self.uid_of(pv)?;
        let (systype, type_hi) = if dir { (1, 0) } else { (0, TYPE_UNSTRUCT) };
        let (mut e, uid) = self.new_vtoce(systype, type_hi, &parent_uid);
        let body = if dir { self.block } else { len };
        // The object, a VTOCE block and an overflow bucket, before the parent is rewritten.
        let need = self.blocks_for(body)? + 2;
        self.ensure_room(need, 0)?;
        let snap = self.st().clone();
        let mut vtocx = None;
        let made = (|| {
            let vx = self.alloc_vtoce((pv >> 4) as u64)?;
            vtocx = Some(vx);
            if dir {
                let child = DirContent {
                    root_area: content.root_area.clone(),
                    entries: Vec::new(),
                };
                let page = self.encode_dir(&child)?.concat();
                let plen = page.len() as u64;
                self.write_object(&mut e, &mut &page[..], plen, 1 << 16, (vx >> 4) as u64)?;
            } else {
                self.write_object(&mut e, data, len, 0, (vx >> 4) as u64)?;
            }
            self.put_vtoce(vx, &e)?;
            self.insert_slot(&uid, vx)?;
            content.entries.push(RawEntry::object(&name_b, uid, vx));
            content.entries.sort_by(|a, b| a.name.cmp(&b.name));
            self.store_dir_or_restore(pv, &content)?;
            Ok(vx)
        })();
        let vtocx = match made {
            Ok(vx) => vx,
            Err(err) => {
                // Nothing names the object yet: give its VTOCE slot back and forget the rest.
                if let Some(vx) = vtocx {
                    let _ = self.free_vtoce(vx, &uid);
                }
                self.restore(snap);
                return Err(err);
            }
        };
        if dir {
            self.adjust_refcount(pv, 1)?;
        }
        self.flush()?;
        let path = format!("{}/{name}", parent.path.trim_end_matches('/'));
        Ok(self.object_entry(path, name.to_string(), uid, vtocx))
    }

    /// The live entry `entry` names in `parent`'s directory.
    fn find_entry(
        &mut self,
        parent: &FileEntry,
        entry: &FileEntry,
    ) -> Result<(DirContent, usize), FilesystemError> {
        self.edit_state()?;
        let content = self.dir_content(parent.location as u32)?;
        let i = content
            .entries
            .iter()
            .position(|e| e.name == entry.name.as_bytes())
            .ok_or_else(|| FilesystemError::NotFound(entry.path.clone()))?;
        Ok((content, i))
    }
}

impl<R: Read + Write + Seek + Send> EditableFilesystem for DomainFilesystem<R> {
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
        _options: &CreateFileOptions,
    ) -> Result<FileEntry, FilesystemError> {
        if data_len > u32::MAX as u64 {
            return Err(FilesystemError::Unsupported(
                "Domain/OS objects are limited to 4 GiB".into(),
            ));
        }
        self.create_object(parent, name, false, data, data_len)
    }

    fn create_directory(
        &mut self,
        parent: &FileEntry,
        name: &str,
        _options: &CreateDirectoryOptions,
    ) -> Result<FileEntry, FilesystemError> {
        self.create_object(parent, name, true, &mut std::io::empty(), 0)
    }

    fn delete_entry(
        &mut self,
        parent: &FileEntry,
        entry: &FileEntry,
    ) -> Result<(), FilesystemError> {
        let (mut content, i) = self.find_entry(parent, entry)?;
        let raw = content.entries[i].clone();
        match raw.kind() {
            4 => {}
            2 => {
                let vtocx = be32(&raw.body, 0x0C);
                let uid = raw.uid().expect("object entry");
                let label = self.st().label.clone();
                if [LV_VTOC_ROOT, L_PAGING, L_SYSBOOT]
                    .iter()
                    .any(|&o| be32(&label, o) == vtocx)
                {
                    return Err(FilesystemError::Unsupported(format!(
                        "{} is a system object of the volume",
                        entry.path
                    )));
                }
                let v = self.vtoce(vtocx)?;
                if v.uid != uid {
                    return Err(edit_err(format!(
                        "{}: directory entry and VTOC disagree",
                        entry.path
                    )));
                }
                let mut e = self.vtoce_bytes(vtocx)?;
                if v.is_dir() {
                    if !self.dir_content(vtocx)?.entries.is_empty() {
                        return Err(FilesystemError::InvalidData(format!(
                            "{} is not empty",
                            entry.path
                        )));
                    }
                } else if be16(&e, E_REFCOUNT) > 1 {
                    return Err(FilesystemError::Unsupported(format!(
                        "{} has other names (hard links)",
                        entry.path
                    )));
                }
                // Check the blocks before the name goes, so freeing can't stop halfway after it.
                let mut probe = e.clone();
                let snap = self.st().clone();
                let ok = self.free_object_blocks(&mut probe);
                self.restore(snap);
                ok?;
                // The name goes first: a failure after it leaks the object, never names freed blocks.
                content.entries.remove(i);
                self.store_dir_or_restore(parent.location as u32, &content)?;
                if v.is_dir() {
                    self.adjust_refcount(parent.location as u32, -1)?;
                }
                let freed = self
                    .free_object_blocks(&mut e)
                    .and_then(|_| self.free_vtoce(vtocx, &uid));
                self.flush()?;
                return freed;
            }
            _ => {
                return Err(FilesystemError::Unsupported(format!(
                    "{}: removing a hard-link entry is not supported",
                    entry.path
                )))
            }
        }
        content.entries.remove(i);
        self.store_dir_or_restore(parent.location as u32, &content)?;
        self.flush()
    }

    fn rename(
        &mut self,
        parent: &FileEntry,
        entry: &FileEntry,
        new_name: &str,
    ) -> Result<(), FilesystemError> {
        let name_b = self.check_name(new_name)?;
        let (mut content, i) = self.find_entry(parent, entry)?;
        if content.entries.iter().any(|e| e.name == name_b) {
            return Err(FilesystemError::AlreadyExists(new_name.to_string()));
        }
        content.entries[i] = content.entries[i].renamed(&name_b);
        content.entries.sort_by(|a, b| a.name.cmp(&b.name));
        self.store_dir_or_restore(parent.location as u32, &content)?;
        self.flush()
    }

    fn supports_symlinks(&self) -> bool {
        true
    }

    fn create_symlink(
        &mut self,
        parent: &FileEntry,
        name: &str,
        target: &str,
        _options: &CreateFileOptions,
    ) -> Result<FileEntry, FilesystemError> {
        self.edit_state()?;
        let name_b = self.check_name(name)?;
        // The entry must fit a non-root page with room to spare.
        let max = (self.block as usize - D_INDEX_ROOT - 0x20 - name_b.len()).min(1023);
        if target.is_empty() || target.len() > max {
            return Err(FilesystemError::InvalidData(format!(
                "Domain/OS link text is 1 to {max} bytes here"
            )));
        }
        let pv = parent.location as u32;
        let mut content = self.dir_content(pv)?;
        if content.entries.iter().any(|e| e.name == name_b) {
            return Err(FilesystemError::AlreadyExists(name.to_string()));
        }
        content
            .entries
            .push(RawEntry::link(&name_b, target.as_bytes()));
        content.entries.sort_by(|a, b| a.name.cmp(&b.name));
        self.store_dir_or_restore(pv, &content)?;
        self.flush()?;
        let path = format!("{}/{name}", parent.path.trim_end_matches('/'));
        Ok(FileEntry::new_symlink(
            name.to_string(),
            path,
            target.len() as u64,
            0,
            target.to_string(),
        ))
    }

    /// Every change is written as it is made.
    fn sync_metadata(&mut self) -> Result<(), FilesystemError> {
        self.reader.flush().map_err(FilesystemError::Io)
    }

    fn free_space(&mut self) -> Result<u64, FilesystemError> {
        self.edit_state()?;
        let free = be32(&self.st().label, L_FREE) as u64;
        Ok(free * self.block)
    }
}

#[path = "resize.rs"]
mod resize;
pub use resize::{
    check_domain_disk, domain_disk_bounds, resize_domain_disk, DomainDiskBounds,
    DOMAIN_MAX_DISK_BYTES,
};

#[cfg(test)]
#[path = "tests_write.rs"]
mod tests_write;
