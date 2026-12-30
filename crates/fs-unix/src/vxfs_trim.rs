//! Shrinking a VxFS layout-3 or -4 volume: extents past the new end move into free space below it.
//!
//! Every inode record, structural and primary, is walked for the runs it owns and where each
//! run's start is written (`refs_of`). Runs reaching past the cut are copied into free runs below
//! it, once each (a structural inode and its replica share runs), then every pointer is rewritten
//! where its record or indirect block now sits. Old copies stay intact until the end, so the map
//! can still be followed through the old pointers while new ones are written.
//!
//! A wholly free allocation unit keeps no extent map: structural inode type `IFEAU` (inode 32)
//! holds 2 bits per AU, MSB first, and 3 marks a free one, so the free count is the live maps'
//! level-0 bits plus every free AU's blocks. A run of free AUs counts in `efree[]` (32 entries) as
//! its aligned power-of-two pieces, buddy-style, each at the order of its length. The
//! superblock checksum (+0xbc) is the 32-bit sum of its first 47 words, the size among them, and
//! the device record (`IFDEV`) carries the size too, at +12, with the sum of its other words at
//! +4. So do the backup superblocks the label inode (`IFLAB`, 33) points at with its non-negative
//! extents; its first extent is a negative block number and never moves. Blocks past the end of a partial last AU are
//! clear (in use) in its map.

use std::io::{Read, Seek, Write};

use super::{regen_au, VxfsEditor, AU_MAP_BYTES, INODE_SIZE, ORG_EXT4, PIECE_BYTES};
use crate::vxfs::ORG_TYPED;
use disk_core::filesystem::FilesystemError;

/// What a trim can do: blocks now, the fewest it can keep, and the block size.
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub struct VxfsTrim {
    pub blocks: u64,
    pub min_blocks: u64,
    pub bsize: u64,
    /// The most a grow reaches: what the free-AU map (`IFEAU`) has room to describe.
    pub max_blocks: u64,
}

/// Where an extent pointer lives: in an inode record's organisation area, or in an indirect block.
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub(crate) enum Slot {
    /// `(list is structural, inode number, byte offset of the u32 block field in the record)`.
    Inode(bool, u32, usize),
    /// `(physical block of the indirect block, byte offset of the u32 block field)`.
    Block(u64, usize),
}

/// One run of blocks some inode owns, and where its starting block is recorded.
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub(crate) struct Ref {
    pub(crate) block: u64,
    pub(crate) len: u64,
    pub(crate) slot: Slot,
    /// An indirect block (its contents hold further pointers) rather than file data.
    pub(crate) meta: bool,
}

impl<R: Read + Write + Seek + Send> VxfsEditor<R> {
    /// Every run of blocks inode record `raw` owns, with where each start is written.
    pub(crate) fn refs_of(
        &mut self,
        structural: bool,
        ino: u32,
        raw: &[u8],
        out: &mut Vec<Ref>,
    ) -> Result<(), FilesystemError> {
        const AREA: usize = 80;
        let org = raw[49];
        let fs = &self.fs;
        let mode = fs.u32_at(raw, 0);
        // The label inode's extents point at negative blocks, before the volume; it never moves.
        if mode == 0 || (structural && mode & IFTYPE == IFLAB) {
            return Ok(());
        }
        match org {
            ORG_EXT4 => {
                // Only the extents the file's size reaches are live; the rest can hold old data.
                let mut left = fs.u64_at(raw, 16).div_ceil(fs.bsize);
                for i in 0..10 {
                    let at = AREA + 16 + i * 8;
                    let (b, n) = (fs.u32_at(raw, at) as u64, fs.u32_at(raw, at + 4) as u64);
                    if left == 0 {
                        break;
                    }
                    if b != 0 && n != 0 {
                        out.push(Ref {
                            block: b,
                            len: n,
                            slot: Slot::Inode(structural, ino, at),
                            meta: false,
                        });
                    }
                    left = left.saturating_sub(n);
                }
                let indsize = fs.u32_at(raw, AREA + 4) as u64;
                let (ind0, ind1) = (
                    fs.u32_at(raw, AREA + 8) as u64,
                    fs.u32_at(raw, AREA + 12) as u64,
                );
                if ind1 != 0 {
                    return Err(FilesystemError::Unsupported(format!(
                        "vxfs: inode {ino} has a double indirect block"
                    )));
                }
                if ind0 != 0 && left > 0 && indsize > 0 {
                    out.push(Ref {
                        block: ind0,
                        len: 1,
                        slot: Slot::Inode(structural, ino, AREA + 8),
                        meta: true,
                    });
                    let table = self.fs.read_blocks(ind0, 1)?;
                    let slots = (left.div_ceil(indsize) as usize).min((self.fs.bsize / 4) as usize);
                    for s in 0..slots {
                        let b = self.fs.u32_at(&table, s * 4) as u64;
                        if b != 0 {
                            out.push(Ref {
                                block: b,
                                len: indsize,
                                slot: Slot::Block(ind0, s * 4),
                                meta: false,
                            });
                        }
                    }
                }
            }
            ORG_TYPED => {
                let area = raw[AREA..AREA + 96].to_vec();
                self.typed_refs(&area, Slot::Inode(structural, ino, AREA), out, 0)?;
            }
            _ => {}
        }
        Ok(())
    }

    fn typed_refs(
        &mut self,
        entries: &[u8],
        base: Slot,
        out: &mut Vec<Ref>,
        depth: u32,
    ) -> Result<(), FilesystemError> {
        if depth > 8 {
            return Err(FilesystemError::InvalidData(
                "vxfs: typed extents nest too deep".into(),
            ));
        }
        for (i, e) in entries.chunks_exact(16).enumerate() {
            let hdr = self.fs.u64_at(e, 0);
            let (b, n) = (self.fs.u32_at(e, 8) as u64, self.fs.u32_at(e, 12) as u64);
            let slot = match base {
                Slot::Inode(s, ino, at) => Slot::Inode(s, ino, at + i * 16 + 8),
                Slot::Block(blk, at) => Slot::Block(blk, at + i * 16 + 8),
            };
            match hdr >> 56 {
                2 if b != 0 && n != 0 => out.push(Ref {
                    block: b,
                    len: n,
                    slot,
                    meta: false,
                }),
                1 if b != 0 && n != 0 => {
                    out.push(Ref {
                        block: b,
                        len: n,
                        slot,
                        meta: true,
                    });
                    let raw = self.fs.read_blocks(b, n)?;
                    self.typed_refs(&raw, Slot::Block(b, 0), out, depth + 1)?;
                }
                0 => {}
                k if b != 0 => {
                    return Err(FilesystemError::Unsupported(format!(
                        "vxfs: typed extent kind {k}"
                    )));
                }
                _ => {}
            }
        }
        Ok(())
    }

    /// Every extent of every inode, structural and primary.
    pub(crate) fn all_refs(&mut self) -> Result<Vec<Ref>, FilesystemError> {
        let mut out = Vec::new();
        let st = self.fs.st_ilist.clone();
        for ino in 0..(st.size / INODE_SIZE) as u32 {
            let raw = self.fs.raw_inode(&st, ino)?;
            self.refs_of(true, ino, &raw, &mut out)?;
        }
        let list = self.fs.ilist.clone();
        for ino in 0..(list.size / INODE_SIZE) as u32 {
            let raw = self.fs.raw_inode(&list, ino)?;
            self.refs_of(false, ino, &raw, &mut out)?;
        }
        Ok(out)
    }
}

const IFEAU: u32 = 0o2500000000;
const IFLAB: u32 = 0o2100000000;
const IFDEV: u32 = 0o2700000000;
/// Device record magic; its size in blocks is at +12.
const DEV_MAGIC: u32 = 0xa514_fcf5;
const IFTYPE: u32 = !0o7777;
const SB_SIZE: usize = 36;
const SB_DSIZE: usize = 40;
const SB_CHECKSUM: usize = 0xbc;
const SB_FREE: usize = 0xc0;
const SB_EFREE: usize = 0xc8;
const SB_OLT: usize = 368;
const EAU_FREE: u8 = 3;
const OLT_ILIST: u32 = 4;

/// What a shrink did: the blocks before and after, and the extents it moved.
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub struct VxfsShrink {
    pub old_blocks: u64,
    pub new_blocks: u64,
    pub moved_runs: u64,
    pub moved_blocks: u64,
}

struct Eau {
    inodes: Vec<super::Inode>,
    bits: Vec<u8>,
}

impl Eau {
    fn state(&self, au: u64) -> u8 {
        let (byte, shift) = ((au / 4) as usize, 6 - 2 * (au % 4) as u32);
        self.bits.get(byte).map_or(0, |b| (b >> shift) & 3)
    }
    fn set(&mut self, au: u64, v: u8) {
        let (byte, shift) = ((au / 4) as usize, 6 - 2 * (au % 4) as u32);
        if let Some(b) = self.bits.get_mut(byte) {
            *b = (*b & !(3 << shift)) | (v << shift);
        }
    }
}

impl<R: Read + Write + Seek + Send> VxfsEditor<R> {
    fn structural_of_type(&mut self, kind: u32) -> Result<Vec<super::Inode>, FilesystemError> {
        Ok(self
            .structural_inos(kind)?
            .into_iter()
            .map(|i| i.1)
            .collect())
    }

    /// Every structural inode of type `kind`, with its number.
    fn structural_inos(&mut self, kind: u32) -> Result<Vec<(u32, super::Inode)>, FilesystemError> {
        let st = self.fs.st_ilist.clone();
        let mut out = Vec::new();
        for ino in 0..(st.size / INODE_SIZE) as u32 {
            let r = self.fs.raw_inode(&st, ino)?;
            let i = self.fs.decode_inode(&r);
            if i.mode & IFTYPE == kind {
                out.push((ino, i));
            }
        }
        Ok(out)
    }

    fn read_eau(&mut self) -> Result<Eau, FilesystemError> {
        let inodes = self.structural_of_type(IFEAU)?;
        let mut bits = vec![0u8; self.nau.div_ceil(4) as usize];
        if let Some(i) = inodes.first() {
            let i = i.clone();
            self.fs.read_inode_range(&i, 0, &mut bits)?;
        }
        Ok(Eau { inodes, bits })
    }

    /// A free AU gets a live map: every block of it free, so blocks can be taken one by one.
    fn expand_au(&mut self, eau: &mut Eau, au: u64) {
        if eau.state(au) != EAU_FREE {
            return;
        }
        let base = au as usize * AU_MAP_BYTES;
        self.maps[base..base + AU_MAP_BYTES].fill(0);
        let end = ((au + 1) * self.aulen).min(self.fs.total_blocks);
        self.mark(au * self.aulen, end - au * self.aulen, true);
        eau.set(au, 0);
    }

    fn free_in(&self, eau: &Eau, b: u64) -> bool {
        eau.state(b / self.aulen) == EAU_FREE || self.is_free(b)
    }
}

impl<R: Read + Write + Seek + Send> VxfsEditor<R> {
    /// The first block past every run that cannot move: the initial inode-list extents the object
    /// location table names by block (both copies).
    fn pinned_end(&mut self, refs: &[Ref]) -> Result<u64, FilesystemError> {
        let (at, len) = (
            self.fs.u32_at(&self.sb, SB_OLT) as u64,
            self.fs.u32_at(&self.sb, SB_OLT + 8) as u64,
        );
        let olt = self.fs.read_blocks(at, len.max(1))?;
        let mut named = Vec::new();
        let mut p = self.fs.u32_at(&olt, 4) as usize;
        while p + 16 <= olt.len() {
            let (kind, size) = (
                self.fs.u32_at(&olt, p),
                self.fs.u32_at(&olt, p + 4) as usize,
            );
            if size == 0 {
                break;
            }
            if kind == OLT_ILIST {
                named.extend([
                    self.fs.u32_at(&olt, p + 8) as u64,
                    self.fs.u32_at(&olt, p + 12) as u64,
                ]);
            }
            p += size;
        }
        let mut end = 0;
        for b in named.into_iter().filter(|&b| b != 0) {
            let run = refs.iter().find(|r| r.block <= b && b < r.block + r.len);
            end = end.max(run.map_or(b + 1, |r| r.block + r.len));
        }
        Ok(end)
    }
}

impl<R: Read + Write + Seek + Send> VxfsEditor<R> {
    /// Write the volume at its new size: free counts, maps, AU summaries, the device record and
    /// every superblock copy, with `remap` giving where a moved block went.
    fn commit_size(
        &mut self,
        eau: &mut Eau,
        total: u64,
        new_blocks: u64,
        remap: &dyn Fn(u64) -> u64,
    ) -> Result<(), FilesystemError> {
        let bs = self.fs.bsize;
        let old_nau = total.div_ceil(self.aulen);
        let new_nau = new_blocks.div_ceil(self.aulen);
        let mut free = 0u64;
        let mut efree = [0u64; 32];
        // A run of wholly free AUs counts as its aligned power-of-two pieces, buddy-style.
        let aulen = self.aulen;
        let mut run: Option<(u64, u64)> = None;
        let close = |run: &mut Option<(u64, u64)>, efree: &mut [u64; 32]| {
            if let Some((mut at, end)) = run.take() {
                while at < end {
                    let mut n = 1u64;
                    while at % (n * 2) == 0 && at + n * 2 <= end {
                        n *= 2;
                    }
                    efree[(63 - (n * aulen).leading_zeros()).min(31) as usize] += 1;
                    at += n;
                }
            }
        };
        for au in 0..new_nau {
            if eau.state(au) == EAU_FREE {
                free += self.aulen;
                run = Some((run.map_or(au, |r| r.0), au + 1));
                continue;
            }
            close(&mut run, &mut efree);
            let range = au as usize * AU_MAP_BYTES..(au as usize + 1) * AU_MAP_BYTES;
            let (map, cnt) = regen_au(&self.maps[range.clone()]);
            free += (0..16)
                .map(|p| {
                    map[p * PIECE_BYTES..p * PIECE_BYTES + 256]
                        .iter()
                        .map(|b| b.count_ones() as u64)
                        .sum::<u64>()
                })
                .sum::<u64>();
            for (k, c) in cnt.iter().enumerate() {
                efree[k] += *c as u64;
            }
            if self.dirty[au as usize] {
                self.maps[range].copy_from_slice(&map);
                let emap = self.emap.clone();
                self.write_file(&emap, au * AU_MAP_BYTES as u64, &map)?;
                let mut sum = [0u8; 32];
                for (k, c) in cnt.iter().enumerate() {
                    self.put16(&mut sum, k * 2, *c);
                }
                let aus = self.aus.clone();
                self.write_file(&aus, au * 32, &sum)?;
            }
        }
        close(&mut run, &mut efree);
        let aus = self.aus.clone();
        for au in new_nau..old_nau {
            self.write_file(&aus, au * 32, &[0u8; 32])?;
        }
        for i in eau.inodes.clone() {
            let bits = eau.bits.clone();
            self.write_file(&i, 0, &bits)?;
        }
        // The device record holds the size too, and its second word is the sum of all the others.
        for dev in self.structural_of_type(IFDEV)? {
            let mut rec = vec![0u8; dev.size.min(bs) as usize];
            self.fs.read_inode_range(&dev, 0, &mut rec)?;
            if rec.len() < 16
                || self.fs.u32_at(&rec, 0) != DEV_MAGIC
                || self.fs.u32_at(&rec, 12) as u64 != total
            {
                return Err(FilesystemError::Unsupported(
                    "vxfs: the device record is not the single-device kind this knows".into(),
                ));
            }
            self.put32(&mut rec, 12, new_blocks as u32);
            let sum = (0..rec.len() / 4)
                .filter(|&w| w != 1)
                .fold(0u32, |s, w| s.wrapping_add(self.fs.u32_at(&rec, w * 4)));
            self.put32(&mut rec, 4, sum);
            self.write_file(&dev, 0, &rec)?;
        }
        let mut sb = self.sb.clone();
        let olt = [
            remap(self.fs.u32_at(&sb, SB_OLT) as u64),
            remap(self.fs.u32_at(&sb, SB_OLT + 4) as u64),
        ];
        self.put32(&mut sb, SB_OLT, olt[0] as u32);
        self.put32(&mut sb, SB_OLT + 4, olt[1] as u32);
        self.put32(&mut sb, SB_SIZE, new_blocks as u32);
        self.put32(&mut sb, SB_DSIZE, new_blocks as u32);
        self.put32(&mut sb, SB_FREE, free as u32);
        for (k, n) in efree.iter().enumerate() {
            self.put32(&mut sb, SB_EFREE + k * 4, *n as u32);
        }
        let sum = (0..47).fold(0u32, |s, w| {
            if w * 4 == SB_CHECKSUM {
                s
            } else {
                s.wrapping_add(self.fs.u32_at(&sb, w * 4))
            }
        });
        self.put32(&mut sb, SB_CHECKSUM, sum);
        self.write_phys(0, self.fs.sb_off, &sb)?;
        // The label inode's non-negative extents hold backup superblocks: their geometry follows.
        let mut copies = Vec::new();
        for lab in self.structural_of_type(IFLAB)? {
            for i in 0..10 {
                let (b, n) = (
                    self.fs.u32_at(&lab.org_area, 16 + i * 8),
                    self.fs.u32_at(&lab.org_area, 20 + i * 8),
                );
                if lab.org == ORG_EXT4 && n != 0 && b < 0x8000_0000 && (b as u64) < new_blocks {
                    copies.extend(b as u64..b as u64 + n as u64);
                }
            }
        }
        copies.sort_unstable();
        copies.dedup();
        for blk in copies {
            let mut copy = self.fs.read_blocks(blk, 1)?;
            if copy.len() < 1024 || self.fs.u32_at(&copy, 0) != self.fs.u32_at(&sb, 0) {
                continue;
            }
            self.put32(&mut copy, SB_SIZE, new_blocks as u32);
            self.put32(&mut copy, SB_DSIZE, new_blocks as u32);
            for at in [SB_OLT, SB_OLT + 4] {
                let moved = remap(self.fs.u32_at(&copy, at) as u64);
                self.put32(&mut copy, at, moved as u32);
            }
            let sum = (0..47).fold(0u32, |s, w| {
                if w * 4 == SB_CHECKSUM {
                    s
                } else {
                    s.wrapping_add(self.fs.u32_at(&copy, w * 4))
                }
            });
            self.put32(&mut copy, SB_CHECKSUM, sum);
            self.write_phys(blk, 0, &copy[..1024])?;
        }
        Ok(())
    }
}

/// A destination below `cut` for each run, largest first into the first hole that holds it.
fn fit<R: Read + Write + Seek + Send>(
    ed: &VxfsEditor<R>,
    eau: &Eau,
    runs: &[(u64, u64)],
    cut: u64,
) -> Option<Vec<u64>> {
    let mut holes: Vec<(u64, u64)> = Vec::new();
    let mut b = 0;
    while b < cut {
        if ed.free_in(eau, b) {
            let s = b;
            while b < cut && ed.free_in(eau, b) {
                b += 1;
            }
            holes.push((s, b - s));
        } else {
            b += 1;
        }
    }
    let mut order: Vec<usize> = (0..runs.len()).collect();
    order.sort_by_key(|&i| std::cmp::Reverse(runs[i].1));
    let mut dest = vec![0u64; runs.len()];
    for i in order {
        let len = runs[i].1;
        let h = holes.iter().position(|h| h.1 >= len)?;
        dest[i] = holes[h].0;
        holes[h] = (holes[h].0 + len, holes[h].1 - len);
    }
    Some(dest)
}

/// The runs that reach past `cut`, each once, in block order.
fn runs_past(refs: &[Ref], cut: u64) -> Vec<(u64, u64)> {
    let mut runs: Vec<(u64, u64)> = refs
        .iter()
        .filter(|r| r.block + r.len > cut)
        .map(|r| (r.block, r.len))
        .collect();
    runs.sort_unstable();
    runs.dedup();
    runs
}

/// How far the VxFS volume at `offset` can shrink: every block in use, plus room to move into.
pub fn trim_info<R: Read + Write + Seek + Send>(
    reader: R,
    offset: u64,
) -> Result<VxfsTrim, FilesystemError> {
    let mut ed = VxfsEditor::open_for_resize(reader, offset)?;
    let total = ed.fs.total_blocks;
    let free = ed.fs.u32_at(&ed.sb, SB_FREE) as u64;
    let eau = ed.read_eau()?;
    let counted = (0..total).filter(|&b| ed.free_in(&eau, b)).count() as u64;
    if counted != free {
        return Err(FilesystemError::InvalidData(format!(
            "vxfs: the maps count {counted} free blocks and the superblock {free}; run fsck first"
        )));
    }
    // The smallest cut whose runs past it all fit whole into free runs below it.
    let refs = ed.all_refs()?;
    if let Some(r) = refs.iter().find(|r| r.block + r.len > total) {
        return Err(FilesystemError::InvalidData(format!(
            "vxfs: an extent at block {} runs past the volume",
            r.block
        )));
    }
    let (mut lo, mut hi) = ((total - free).max(ed.pinned_end(&refs)?), total);
    while hi - lo > 64 {
        let mid = lo + (hi - lo) / 2;
        match fit(&ed, &eau, &runs_past(&refs, mid), mid) {
            Some(_) => hi = mid,
            None => lo = mid,
        }
    }
    Ok(VxfsTrim {
        blocks: total,
        min_blocks: hi,
        bsize: ed.fs.bsize,
        max_blocks: grow_limit(&eau, ed.aulen).max(total),
    })
}

/// A reader that refuses writes, so a read-only source can be planned against.
struct ReadOnly<R>(R);

impl<R: Read> Read for ReadOnly<R> {
    fn read(&mut self, buf: &mut [u8]) -> std::io::Result<usize> {
        self.0.read(buf)
    }
}

impl<R: Seek> Seek for ReadOnly<R> {
    fn seek(&mut self, to: std::io::SeekFrom) -> std::io::Result<u64> {
        self.0.seek(to)
    }
}

impl<R> Write for ReadOnly<R> {
    fn write(&mut self, _: &[u8]) -> std::io::Result<usize> {
        Err(std::io::Error::new(
            std::io::ErrorKind::PermissionDenied,
            "read-only",
        ))
    }
    fn flush(&mut self) -> std::io::Result<()> {
        Ok(())
    }
}

/// [`trim_info`] on a reader that cannot write.
pub fn trim_info_ro<R: Read + Seek + Send>(
    reader: R,
    offset: u64,
) -> Result<VxfsTrim, FilesystemError> {
    trim_info(ReadOnly(reader), offset)
}

/// Shrink the VxFS volume at `offset` to `new_blocks`, moving every extent past it first.
pub fn shrink<R: Read + Write + Seek + Send>(
    reader: R,
    offset: u64,
    new_blocks: u64,
    log: &mut dyn FnMut(&str),
) -> Result<VxfsShrink, FilesystemError> {
    let mut ed = VxfsEditor::open_for_resize(reader, offset)?;
    let total = ed.fs.total_blocks;
    let bs = ed.fs.bsize;
    if new_blocks >= total || new_blocks == 0 {
        return Err(FilesystemError::Unsupported(format!(
            "vxfs: a shrink goes below {total} blocks"
        )));
    }
    let mut eau = ed.read_eau()?;
    let sb_free = ed.fs.u32_at(&ed.sb, SB_FREE) as u64;
    let counted = (0..total).filter(|&b| ed.free_in(&eau, b)).count() as u64;
    if counted != sb_free {
        return Err(FilesystemError::InvalidData(format!(
            "vxfs: the maps count {counted} free blocks and the superblock {sb_free}; run fsck first"
        )));
    }
    let refs = ed.all_refs()?;
    if let Some(r) = refs.iter().find(|r| r.block + r.len > total) {
        return Err(FilesystemError::InvalidData(format!(
            "vxfs: an extent at block {} runs past the volume ({r:?})",
            r.block
        )));
    }
    let pinned = ed.pinned_end(&refs)?;
    if new_blocks < pinned {
        return Err(FilesystemError::Unsupported(format!(
            "vxfs: the initial inode list ends at block {pinned}, past the new end"
        )));
    }
    // Every block in use past the cut must belong to a run some inode owns.
    let mut owned: Vec<(u64, u64)> = refs.iter().map(|r| (r.block, r.block + r.len)).collect();
    owned.sort_unstable();
    let mut covered = new_blocks;
    for &(a, b) in &owned {
        if b <= covered {
            continue;
        }
        if a > covered {
            if let Some(x) = (covered..a.min(total)).find(|&x| !ed.free_in(&eau, x)) {
                return Err(FilesystemError::Unsupported(format!(
                    "vxfs: block {x} is in use but no inode owns it"
                )));
            }
        }
        covered = covered.max(b);
    }
    if let Some(x) = (covered..total).find(|&x| !ed.free_in(&eau, x)) {
        return Err(FilesystemError::Unsupported(format!(
            "vxfs: block {x} is in use but no inode owns it"
        )));
    }

    // The runs to move, each once, largest first, each into one free run below the cut.
    let runs = runs_past(&refs, new_blocks);
    for w in runs.windows(2) {
        if w[0].0 + w[0].1 > w[1].0 {
            return Err(FilesystemError::InvalidData(format!(
                "vxfs: runs at {} and {} overlap",
                w[0].0, w[1].0
            )));
        }
    }
    let dest = fit(&ed, &eau, &runs, new_blocks).ok_or_else(|| {
        FilesystemError::Unsupported(
            "vxfs: the extents past the new end do not fit the free runs below it; leave more room"
                .into(),
        )
    })?;
    for (i, &(_, len)) in runs.iter().enumerate() {
        let (from, to) = (dest[i] / ed.aulen, (dest[i] + len - 1) / ed.aulen);
        for au in from..=to {
            ed.expand_au(&mut eau, au);
        }
        ed.mark(dest[i], len, false);
    }
    let moved_blocks: u64 = runs.iter().map(|r| r.1).sum();

    // Copy each run, a megabyte at a time.
    let chunk = (1u64 << 20) / bs;
    for (i, &(old, len)) in runs.iter().enumerate() {
        let mut done = 0;
        while done < len {
            let n = (len - done).min(chunk.max(1));
            let data = ed.fs.read_blocks(old + done, n)?;
            ed.write_phys(dest[i] + done, 0, &data)?;
            done += n;
        }
    }
    let remap = |b: u64| -> u64 {
        match runs.binary_search_by(|r| {
            if r.0 + r.1 <= b {
                std::cmp::Ordering::Less
            } else if r.0 > b {
                std::cmp::Ordering::Greater
            } else {
                std::cmp::Ordering::Equal
            }
        }) {
            Ok(i) => dest[i] + (b - runs[i].0),
            Err(_) => b,
        }
    };

    // Rewrite each moved run's pointer where its record or indirect block now sits.
    let (st, list) = (ed.fs.st_ilist.clone(), ed.fs.ilist.clone());
    for r in refs.iter().filter(|r| r.block + r.len > new_blocks) {
        let to = remap(r.block) as u32;
        let mut word = [0u8; 4];
        ed.put32(&mut word, 0, to);
        match r.slot {
            Slot::Inode(structural, ino, off) => {
                let pos = ino as u64 * INODE_SIZE + off as u64;
                let l = if structural { &st } else { &list };
                let pb = ed.fs.bmap(l, pos / bs)?.ok_or_else(|| {
                    FilesystemError::InvalidData(format!("vxfs: inode {ino} is in a hole"))
                })?;
                ed.write_phys(remap(pb), pos % bs, &word)?;
            }
            Slot::Block(blk, off) => ed.write_phys(remap(blk), off as u64, &word)?,
        }
    }
    // The old copies below the cut are free now.
    for &(old, len) in &runs {
        let end = (old + len).min(new_blocks);
        if old < end {
            ed.mark(old, end - old, true);
        }
    }

    // The volume ends at the cut: the last AU's tail is in use, later AUs are gone.
    let new_nau = new_blocks.div_ceil(ed.aulen);
    let last = new_nau - 1;
    if new_blocks % ed.aulen != 0 {
        if eau.state(last) == EAU_FREE {
            ed.expand_au(&mut eau, last);
        }
        let end = ((last + 1) * ed.aulen).min(total);
        ed.mark(new_blocks, end - new_blocks, false);
    }
    for au in new_nau..ed.nau {
        eau.set(au, 0);
    }
    ed.commit_size(&mut eau, total, new_blocks, &remap)?;
    ed.fs.reader.flush()?;
    log(&format!(
        "VxFS: {total} -> {new_blocks} blocks, {} run(s) ({moved_blocks} blocks) moved below the new end",
        runs.len()
    ));
    Ok(VxfsShrink {
        old_blocks: total,
        new_blocks,
        moved_runs: runs.len() as u64,
        moved_blocks,
    })
}

/// Grow the VxFS volume at `offset` to `new_blocks`: the new allocation units are free, and the
/// extent map and AU summary grow to cover them.
pub fn grow<R: Read + Write + Seek + Send>(
    reader: R,
    offset: u64,
    new_blocks: u64,
    log: &mut dyn FnMut(&str),
) -> Result<(), FilesystemError> {
    let mut ed = VxfsEditor::open_for_resize(reader, offset)?;
    let total = ed.fs.total_blocks;
    let (bs, aulen) = (ed.fs.bsize, ed.aulen);
    if new_blocks <= total || new_blocks > u32::MAX as u64 {
        return Err(FilesystemError::Unsupported(format!(
            "vxfs: a grow goes past {total} blocks"
        )));
    }
    let mut eau = ed.read_eau()?;
    let sb_free = ed.fs.u32_at(&ed.sb, SB_FREE) as u64;
    let counted = (0..total).filter(|&b| ed.free_in(&eau, b)).count() as u64;
    if counted != sb_free {
        return Err(FilesystemError::InvalidData(format!(
            "vxfs: the maps count {counted} free blocks and the superblock {sb_free}; run fsck first"
        )));
    }
    let (old_nau, new_nau) = (ed.nau, new_blocks.div_ceil(aulen));
    if new_blocks > grow_limit(&eau, aulen) {
        return Err(FilesystemError::Unsupported(format!(
            "vxfs: the free-AU map holds {} blocks",
            grow_limit(&eau, aulen)
        )));
    }
    ed.maps.resize(new_nau as usize * AU_MAP_BYTES, 0);
    ed.dirty.resize(new_nau as usize, false);
    ed.free_aus.resize(new_nau as usize, false);
    eau.bits.resize(new_nau.div_ceil(4) as usize, 0);
    ed.fs.total_blocks = new_blocks;
    ed.nau = new_nau;
    // The old last AU's tail past the old end was held in use; it is free up to the new end.
    if total % aulen != 0 && eau.state(old_nau - 1) != EAU_FREE {
        let end = (old_nau * aulen).min(new_blocks);
        ed.mark(total, end - total, true);
    }
    // New AUs are wholly free; a partial last one gets a live map with its tail in use.
    for au in old_nau..new_nau {
        eau.set(au, EAU_FREE);
        if (au + 1) * aulen > new_blocks {
            ed.expand_au(&mut eau, au);
        }
    }
    let emaps = ed.structural_inos(IFEMP)?;
    let need = new_nau * AU_MAP_BYTES as u64;
    if need > ed.emap.size {
        let add = (need - ed.emap.size).div_ceil(bs);
        let at = ed.take_run(&mut eau, add, old_nau)?;
        ed.write_zeros(at, add)?;
        for (ino, _) in &emaps {
            ed.append_extent(*ino, at, add, need)?;
        }
        log(&format!("VxFS: extent map grew by {add} blocks"));
    }
    let auss = ed.structural_inos(IFAUS)?;
    let need = new_nau * 32;
    let held = ed.aus.size.div_ceil(bs) * bs;
    if need > held {
        let add = (need - held).div_ceil(bs);
        let at = ed.take_run(&mut eau, add, old_nau)?;
        ed.write_zeros(at, add)?;
        for (ino, _) in &auss {
            ed.append_extent(*ino, at, add, held + add * bs)?;
        }
    } else if need > ed.aus.size {
        // The new summaries fit the last block: the size reaches its end, as an append leaves it.
        for (ino, _) in &auss {
            ed.set_structural_size(*ino, held)?;
        }
    }
    ed.emap = ed.structural_of_type(IFEMP)?.remove(0);
    ed.aus = ed.structural_of_type(IFAUS)?.remove(0);
    let aus = ed.aus.clone();
    for au in old_nau..new_nau {
        if eau.state(au) == EAU_FREE {
            ed.write_file(&aus, au * 32, &[0u8; 32])?;
        }
    }
    ed.commit_size(&mut eau, total, new_blocks, &|b| b)?;
    ed.fs.reader.flush()?;
    log(&format!(
        "VxFS: {total} -> {new_blocks} blocks, {} new allocation units",
        new_nau - old_nau
    ));
    Ok(())
}

/// The most blocks a grow reaches: four AUs per byte of `IFEAU`, and 32-bit block numbers.
fn grow_limit(eau: &Eau, aulen: u64) -> u64 {
    let room = eau.inodes.first().map_or(0, |i| i.size);
    (room * 4 * aulen).min(u32::MAX as u64)
}

const IFEMP: u32 = 0o2400000000;
const IFAUS: u32 = 0o2600000000;

impl<R: Read + Write + Seek + Send> VxfsEditor<R> {
    /// `len` free blocks in one run, from the old space when it has one, else the first new AU.
    fn take_run(
        &mut self,
        eau: &mut Eau,
        len: u64,
        first_new: u64,
    ) -> Result<u64, FilesystemError> {
        let saved = self.fs.total_blocks;
        self.fs.total_blocks = first_new.min(self.nau) * self.aulen;
        let old = self.alloc(len, 1);
        self.fs.total_blocks = saved;
        if let Ok(runs) = old {
            return Ok(runs[0].0);
        }
        if first_new >= self.nau || len > self.aulen {
            return Err(FilesystemError::DiskFull(format!(
                "vxfs: no run of {len} free blocks for the growing maps"
            )));
        }
        // A second call finds what the first took already marked, so the runs never overlap.
        self.expand_au(eau, first_new);
        self.fs.total_blocks = ((first_new + 1) * self.aulen).min(saved);
        let new = self.alloc(len, 1);
        self.fs.total_blocks = saved;
        Ok(new?[0].0)
    }

    fn write_zeros(&mut self, at: u64, len: u64) -> Result<(), FilesystemError> {
        let zero = vec![0u8; self.fs.bsize as usize];
        for b in at..at + len {
            self.write_phys(b, 0, &zero)?;
        }
        Ok(())
    }

    /// Set structural inode `ino`'s size, its blocks unchanged.
    fn set_structural_size(&mut self, ino: u32, size: u64) -> Result<(), FilesystemError> {
        let st = self.fs.st_ilist.clone();
        let mut raw = self.fs.raw_inode(&st, ino)?;
        self.put64(&mut raw, 16, size);
        self.write_file(&st, ino as u64 * INODE_SIZE, &raw)?;
        self.fs.indirect_cache = None;
        Ok(())
    }

    /// Add the run `at`/`len` to the end of structural inode `inode`, which becomes `size` bytes.
    fn append_extent(
        &mut self,
        ino: u32,
        at: u64,
        len: u64,
        size: u64,
    ) -> Result<(), FilesystemError> {
        const AREA: usize = 80;
        let st = self.fs.st_ilist.clone();
        let mut raw = self.fs.raw_inode(&st, ino)?;
        let bs = self.fs.bsize;
        let have = self.fs.u64_at(&raw, 16).div_ceil(bs);
        let slot = match raw[49] {
            ORG_TYPED => (0..6)
                .map(|k| AREA + k * 16)
                .find(|&o| self.fs.u64_at(&raw, o) == 0),
            ORG_EXT4 => (0..10)
                .map(|k| AREA + 16 + k * 8)
                .find(|&o| self.fs.u32_at(&raw, o + 4) == 0),
            _ => None,
        };
        let Some(o) = slot else {
            return Err(FilesystemError::Unsupported(format!(
                "vxfs: structural inode {ino} has no free extent slot to grow into"
            )));
        };
        if raw[49] == ORG_TYPED {
            let hdr = (2u64 << 56) | have;
            self.put64(&mut raw, o, hdr);
            self.put32(&mut raw, o + 8, at as u32);
            self.put32(&mut raw, o + 12, len as u32);
        } else {
            self.put32(&mut raw, o, at as u32);
            self.put32(&mut raw, o + 4, len as u32);
        }
        self.put64(&mut raw, 16, size);
        let blocks = self.fs.u32_at(&raw, 64) as u64 + len;
        self.put32(&mut raw, 64, blocks as u32);
        self.write_file(&st, ino as u64 * INODE_SIZE, &raw)?;
        self.fs.indirect_cache = None;
        Ok(())
    }
}

#[cfg(test)]
mod tests {
    use super::*;

    /// `VXFS_GROW=image:offset:blocks` grows that volume in place and prints the result.
    #[test]
    fn grow_from_env() {
        let Ok(spec) = std::env::var("VXFS_GROW") else {
            return;
        };
        let mut it = spec.split(':');
        let (path, off, blocks) = (it.next().unwrap(), it.next().unwrap(), it.next().unwrap());
        let f = std::fs::OpenOptions::new()
            .read(true)
            .write(true)
            .open(path)
            .unwrap();
        let off: u64 = off.parse().unwrap();
        let r = grow(
            f.try_clone().unwrap(),
            off,
            blocks.parse().unwrap(),
            &mut |m| println!("{m}"),
        );
        println!("grow: {r:?}");
        println!("after: {:?}", trim_info(f, off));
    }

    /// `VXFS_SHRINK=image:offset:blocks` shrinks that volume in place and prints the result.
    #[test]
    fn shrink_from_env() {
        let Ok(spec) = std::env::var("VXFS_SHRINK") else {
            return;
        };
        let mut it = spec.split(':');
        let (path, off, blocks) = (it.next().unwrap(), it.next().unwrap(), it.next().unwrap());
        let f = std::fs::OpenOptions::new()
            .read(true)
            .write(true)
            .open(path)
            .unwrap();
        let off: u64 = off.parse().unwrap();
        println!("before: {:?}", trim_info(f.try_clone().unwrap(), off));
        let blocks = match blocks {
            "min" => {
                trim_info(f.try_clone().unwrap(), off)
                    .unwrap()
                    .min_blocks
                    .div_ceil(512)
                    * 512
            }
            b => b.parse().unwrap(),
        };
        let r = shrink(f.try_clone().unwrap(), off, blocks, &mut |m| {
            println!("{m}")
        });
        println!("shrink: {r:?}");
        println!("after: {:?}", trim_info(f, off));
    }
}
