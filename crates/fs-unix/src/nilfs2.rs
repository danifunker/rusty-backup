//! NILFS2, NTT's log-structured Linux filesystem: read-only, at the newest checkpoint.
//!
//! Facts come from the kernel's `nilfs2_ondisk.h` and `Documentation/filesystems/nilfs2.rst`:
//!
//! - The volume is a run of segments filled with logs. The superblock names a recent log; the newest
//!   one with a super root, found by following the logs on from there, is the current state.
//! - The super root holds the inodes of three files: the DAT, which maps virtual block numbers to
//!   real ones, the checkpoint file and the segment-usage file. The current checkpoint's entry holds
//!   the inode of the ifile, which is the table of every other inode.
//! - Pointers inside the DAT are real block numbers; every other file's are virtual.
//! - An inode maps blocks with 6 direct pointers or the root of a B-tree.
//!
//! A log counts only when the checksums of both its summary and its data hold, as in the kernel: a power
//! cut can leave the summary written and the rest not. If neither superblock's newest log leads anywhere,
//! the volume doesn't open.
//!
//! Older checkpoints and snapshots aren't shown.

use std::io::{Read, Seek, SeekFrom, Write};

use disk_core::entry::FileEntry;
use disk_core::filesystem::{Filesystem, FilesystemError};

use crate::unix_common::block_reader::{copy_chunks, unreadable, wrong_kind, Blocks, Posix};

const MAGIC: u16 = 0x3434;
const SEGSUM_MAGIC: u32 = 0x1EAF_FA11;
const SS_SUPER_ROOT: u16 = 0x4;
const ROOT_INO: u64 = 2;
const BMAP: usize = 56;
const BMAP_LARGE: u8 = 1;
const MAX_LEVEL: u8 = 14;
/// Far past any real directory; a bigger size is damage.
const MAX_DIR: u64 = 1 << 28;

fn le16(b: &[u8], o: usize) -> u16 {
    u16::from_le_bytes([b[o], b[o + 1]])
}

fn le32(b: &[u8], o: usize) -> u32 {
    u32::from_le_bytes([b[o], b[o + 1], b[o + 2], b[o + 3]])
}

fn le64(b: &[u8], o: usize) -> u64 {
    u64::from(le32(b, o)) | u64::from(le32(b, o + 4)) << 32
}

fn bad(what: impl std::fmt::Display) -> FilesystemError {
    FilesystemError::InvalidData(format!("NILFS2: {what}"))
}

/// The kernel's `crc32_le`: CRC-32 from a given seed, without inversions.
fn crc32_le(mut crc: u32, data: &[u8]) -> u32 {
    for &b in data {
        crc ^= u32::from(b);
        for _ in 0..8 {
            crc = (crc >> 1) ^ (0xEDB8_8320 & (crc & 1).wrapping_neg());
        }
    }
    crc
}

#[derive(Debug, Clone)]
struct Super {
    seed: u32,
    block: u64,
    segments: u64,
    dev_size: u64,
    first_data: u64,
    seg_blocks: u64,
    last_pseg: u64,
    last_seq: u64,
    free_blocks: u64,
    inode_size: usize,
    dat_entry: usize,
    checkpoint: usize,
    label: Option<String>,
}

impl Super {
    fn parse(sb: &[u8]) -> Option<Self> {
        let (bytes, log_block) = (usize::from(le16(sb, 8)), le32(sb, 20));
        if le16(sb, 6) != MAGIC || !(0xF8..=1024).contains(&bytes) || log_block > 6 {
            return None;
        }
        let mut zeroed = sb[..bytes].to_vec();
        zeroed[16..20].fill(0);
        let seed = le32(sb, 12);
        if crc32_le(seed, &zeroed) != le32(sb, 16) {
            return None;
        }
        let name = &sb[168..248];
        let name = &name[..name.iter().position(|&b| b == 0).unwrap_or(name.len())];
        let s = Super {
            seed,
            block: 1024 << log_block,
            segments: le64(sb, 24),
            dev_size: le64(sb, 32),
            first_data: le64(sb, 40),
            seg_blocks: u64::from(le32(sb, 48)),
            last_pseg: le64(sb, 64),
            last_seq: le64(sb, 72),
            free_blocks: le64(sb, 80),
            inode_size: usize::from(le16(sb, 144)),
            dat_entry: usize::from(le16(sb, 146)),
            checkpoint: usize::from(le16(sb, 148)),
            label: (!name.is_empty()).then(|| String::from_utf8_lossy(name).into_owned()),
        };
        let max = s.block as usize;
        let sizes = (128..=max / 4).contains(&s.inode_size)
            && (32..=max).contains(&s.dat_entry)
            && (64 + s.inode_size..=max).contains(&s.checkpoint);
        (sizes && s.seg_blocks >= 16 && s.segments > 0).then_some(s)
    }

    /// The first superblock and the copy in the last whole 4 KiB of the volume, the newer one first.
    fn read<R: Read + Seek>(reader: &mut R, offset: u64) -> Option<(Self, Option<Self>)> {
        let mut at_offset = |at: u64| {
            let mut sb = vec![0u8; 1024];
            reader.seek(SeekFrom::Start(offset + at)).ok()?;
            reader.read_exact(&mut sb).ok()?;
            Self::parse(&sb)
        };
        let first = at_offset(1024)?;
        let second = (first.dev_size >> 12)
            .checked_sub(1)
            .and_then(|n| at_offset(n << 12));
        Some(match second {
            Some(copy) if copy.last_seq > first.last_seq => (copy, Some(first)),
            second => (first, second),
        })
    }
}

/// Whether a NILFS2 superblock with a good checksum sits at `offset`.
pub fn looks_like_nilfs2<R: Read + Seek>(reader: &mut R, offset: u64) -> bool {
    let ok = Super::read(reader, offset).is_some();
    let _ = reader.seek(SeekFrom::Start(offset));
    ok
}

pub struct Nilfs2Filesystem<R> {
    blocks: Blocks<R>,
    sb: Super,
    /// Raw inodes of the two files every lookup goes through.
    dat: Vec<u8>,
    ifile: Vec<u8>,
}

impl<R: Read + Seek> Nilfs2Filesystem<R> {
    pub fn open(mut reader: R, partition_offset: u64) -> Result<Self, FilesystemError> {
        let (sb, older) = Super::read(&mut reader, partition_offset)
            .ok_or_else(|| FilesystemError::Parse("no NILFS2 superblock".into()))?;
        let count = sb.dev_size / sb.block;
        let mut fs = Self {
            blocks: Blocks::new(reader, partition_offset, sb.block, count),
            sb,
            dat: Vec::new(),
            ifile: Vec::new(),
        };
        let newest = match (fs.newest_super_root(), older) {
            (Err(_), Some(older)) => {
                (fs.sb.last_pseg, fs.sb.last_seq) = (older.last_pseg, older.last_seq);
                fs.newest_super_root()
            }
            (found, _) => found,
        };
        let (root_block, cno) = newest?;
        let root = fs.blocks.meta(root_block)?;
        let size = fs.sb.inode_size;
        fs.dat = root[16..16 + size].to_vec();
        let cpfile = root[16 + size..16 + 2 * size].to_vec();

        // Checkpoint 1 is entry 1: entry 0's place holds the file's own header.
        let per_block = fs.sb.block / fs.sb.checkpoint as u64;
        let block = fs
            .file_block(&cpfile, cno / per_block)?
            .ok_or_else(|| bad(format!("checkpoint {cno} is missing")))?;
        let block = fs.blocks.meta(block)?;
        let at = (cno % per_block) as usize * fs.sb.checkpoint;
        if le64(&block, at + 24) != cno {
            return Err(bad(format!("checkpoint {cno} has the wrong number")));
        }
        fs.ifile = block[at + 64..at + 64 + size].to_vec();
        let root = fs.inode(ROOT_INO)?;
        if !fs.posix(ROOT_INO, &root).is_dir() {
            return Err(bad("the root inode is not a directory"));
        }
        Ok(fs)
    }

    /// Follow the logs on from the superblock's; returns the last super root and its checkpoint.
    fn newest_super_root(&mut self) -> Result<(u64, u64), FilesystemError> {
        let (mut at, mut seq) = (self.sb.last_pseg, self.sb.last_seq);
        let mut found = None;
        let mut next_segment = None;
        // Each log holds at least two blocks, so this ends even if the chain is circular.
        for _ in 0..self.blocks.count / 2 {
            match self.log(at, seq)? {
                Some((blocks, flags, next, cno)) => {
                    if flags & SS_SUPER_ROOT != 0 {
                        found = Some((at + blocks - 1, cno));
                    }
                    next_segment = Some(next);
                    at += blocks;
                    // A log needs two blocks; with less left the next is in another segment.
                    let segment_end = (at / self.sb.seg_blocks + 1) * self.sb.seg_blocks;
                    let boundary = at % self.sb.seg_blocks == 0 || at + 2 > segment_end;
                    if !boundary {
                        continue;
                    }
                }
                None if next_segment.is_none() => break,
                None => {}
            }
            // Out of logs in this segment: try the one the last log named, once.
            match next_segment.take() {
                Some(next) => (at, seq) = (next, seq.wrapping_add(1)),
                None => break,
            }
        }
        found.ok_or_else(|| bad("no super root in the newest logs"))
    }

    /// Length, flags, next segment and checkpoint of the log at `at`, if a valid one is there.
    #[allow(clippy::type_complexity)]
    fn log(&mut self, at: u64, seq: u64) -> Result<Option<(u64, u16, u64, u64)>, FilesystemError> {
        if at < self.sb.first_data || at >= self.blocks.count {
            return Ok(None);
        }
        let head = self.blocks.meta(at)?;
        let blocks = u64::from(le32(&head, 40));
        let sum_bytes = le32(&head, 48) as usize;
        let fits = (2..=self.sb.seg_blocks).contains(&blocks) && at + blocks <= self.blocks.count;
        if le32(&head, 8) != SEGSUM_MAGIC || le64(&head, 16) != seq || !fits {
            return Ok(None);
        }
        if sum_bytes < 64 || sum_bytes as u64 > blocks * self.sb.block {
            return Ok(None);
        }
        let mut summary = Vec::with_capacity(sum_bytes);
        for n in 0..(sum_bytes as u64).div_ceil(self.sb.block) {
            summary.extend_from_slice(&self.blocks.meta(at + n)?);
        }
        if crc32_le(self.sb.seed, &summary[8..sum_bytes]) != le32(&head, 4) {
            return Ok(None);
        }
        // The rest of the log has its own checksum, over everything after that checksum itself.
        let mut sum = crc32_le(self.sb.seed, &head[4..]);
        let mut block = vec![0u8; head.len()];
        for n in 1..blocks {
            self.blocks.data(at + n, &mut block)?;
            sum = crc32_le(sum, &block);
        }
        if sum != le32(&head, 0) {
            return Ok(None);
        }
        Ok(Some((
            blocks,
            le16(&head, 14),
            le64(&head, 32),
            le64(&head, 56),
        )))
    }

    /// Look `index` up in an inode's block map. The answer is a pointer of the file's own kind.
    fn bmap(
        &mut self,
        inode: &[u8],
        index: u64,
        is_dat: bool,
    ) -> Result<Option<u64>, FilesystemError> {
        let map = &inode[BMAP..BMAP + 56];
        if map[0] & BMAP_LARGE == 0 {
            let slot = index.min(6) as usize;
            let ptr = if slot < 6 { le64(map, 8 + slot * 8) } else { 0 };
            return Ok((ptr != 0).then_some(ptr));
        }
        let mut level = map[1];
        let mut ptr = tree_find(map, 8, 3, level, index)?;
        while level > 1 {
            let Some(at) = ptr else {
                return Ok(None);
            };
            let at = if is_dat {
                Some(at)
            } else {
                self.translate(at)?
            };
            let at = at.ok_or_else(|| bad("a B-tree node has no block"))?;
            let node = self.blocks.meta(at)?;
            level -= 1;
            if node[1] != level {
                return Err(bad("a B-tree node is at the wrong level"));
            }
            ptr = tree_find(&node, 16, (node.len() - 16) / 16, level, index)?;
        }
        Ok(ptr)
    }

    /// The block number of entry `nr` in a persistent-allocator file, and the entry's offset there.
    fn table_slot(&self, nr: u64, entry_size: usize) -> (u64, usize) {
        let block = self.sb.block;
        let per_block = block / entry_size as u64;
        let per_group = block * 8;
        let group_blocks = per_group.div_ceil(per_block) + 1;
        let groups = block / 4;
        let (group, rest) = (nr / per_group, nr % per_group);
        let at = group / groups * (groups * group_blocks + 1) + 1 + group % groups * group_blocks;
        let slot = (rest % per_block) as usize * entry_size;
        (at + 1 + rest / per_block, slot)
    }

    /// A virtual block number's real block, from the DAT.
    fn translate(&mut self, virt: u64) -> Result<Option<u64>, FilesystemError> {
        let (index, slot) = self.table_slot(virt, self.sb.dat_entry);
        let dat = std::mem::take(&mut self.dat);
        let at = self.bmap(&dat, index, true);
        self.dat = dat;
        let Some(at) = at? else {
            return Ok(None);
        };
        let real = le64(&self.blocks.meta(at)?, slot);
        Ok((real != 0).then_some(real))
    }

    /// The real block of a file's `index`th block; `None` is a hole.
    fn file_block(&mut self, inode: &[u8], index: u64) -> Result<Option<u64>, FilesystemError> {
        match self.bmap(inode, index, false)? {
            Some(virt) => self.translate(virt),
            None => Ok(None),
        }
    }

    fn inode(&mut self, ino: u64) -> Result<Vec<u8>, FilesystemError> {
        let (index, slot) = self.table_slot(ino, self.sb.inode_size);
        let ifile = self.ifile.clone();
        let at = self
            .file_block(&ifile, index)?
            .ok_or_else(|| bad(format!("inode {ino} is missing")))?;
        Ok(self.blocks.meta(at)?[slot..slot + self.sb.inode_size].to_vec())
    }

    fn posix(&self, ino: u64, inode: &[u8]) -> Posix {
        Posix {
            location: ino,
            mode: u32::from(le16(inode, 48)),
            uid: le32(inode, 40),
            gid: le32(inode, 44),
            size: le64(inode, 8),
            mtime: le64(inode, 24),
        }
    }

    /// An inode's attributes and, for a symlink, its text.
    fn child(&mut self, ino: u64) -> Result<(Posix, Option<Vec<u8>>), FilesystemError> {
        let inode = self.inode(ino)?;
        let attrs = self.posix(ino, &inode);
        let mut text = Vec::new();
        if attrs.is_symlink() {
            self.copy_data(&inode, self.sb.block, &mut text)?;
        }
        let target = attrs.is_symlink().then_some(text);
        Ok((attrs, target))
    }

    fn copy_data(
        &mut self,
        inode: &[u8],
        limit: u64,
        out: &mut dyn Write,
    ) -> Result<u64, FilesystemError> {
        let len = le64(inode, 8).min(limit);
        copy_chunks(len, self.sb.block, out, |index, buf| {
            match self.file_block(inode, index)? {
                Some(at) => self.blocks.data(at, buf),
                None => Ok(()),
            }
        })
    }
}

/// The pointer for `key` in one B-tree node: keys at `from`, then as many pointers. A leaf needs an
/// exact match; an inner node takes the last key not above it.
fn tree_find(
    node: &[u8],
    from: usize,
    room: usize,
    level: u8,
    key: u64,
) -> Result<Option<u64>, FilesystemError> {
    let count = usize::from(le16(node, 2));
    if count > room || level == 0 || level >= MAX_LEVEL {
        return Err(bad("a B-tree node is damaged"));
    }
    let after = (0..count)
        .take_while(|i| le64(node, from + i * 8) <= key)
        .count();
    let Some(slot) = after.checked_sub(1) else {
        return Ok(None);
    };
    if level == 1 && le64(node, from + slot * 8) != key {
        return Ok(None);
    }
    Ok(Some(le64(node, from + (room + slot) * 8)))
}

fn parse_dir_block(block: &[u8], out: &mut Vec<(String, u64)>) -> Result<(), FilesystemError> {
    let mut at = 0;
    while at + 12 <= block.len() {
        let rec_len = usize::from(le16(block, at + 8));
        let name_len = usize::from(block[at + 10]);
        // 65535 stands for 65536 in a 64 KiB block.
        let rec_len = if rec_len == 65_535 { 65_536 } else { rec_len };
        if rec_len < 12 + name_len || at + rec_len > block.len() {
            return Err(bad("a directory record is damaged"));
        }
        let name = &block[at + 12..at + 12 + name_len];
        if le64(block, at) != 0 && name != b"." && name != b".." {
            out.push((String::from_utf8_lossy(name).into_owned(), le64(block, at)));
        }
        at += rec_len;
    }
    Ok(())
}

impl<R: Read + Seek + Send> Filesystem for Nilfs2Filesystem<R> {
    fn root(&mut self) -> Result<FileEntry, FilesystemError> {
        Ok(FileEntry::new_directory("/".into(), "/".into(), ROOT_INO))
    }

    fn list_directory(&mut self, entry: &FileEntry) -> Result<Vec<FileEntry>, FilesystemError> {
        let dir = self.inode(entry.location)?;
        let attrs = self.posix(entry.location, &dir);
        if !attrs.is_dir() {
            return Err(wrong_kind(entry, "directory"));
        }
        if attrs.size > MAX_DIR {
            return Err(bad(format!("{} is impossibly big", entry.path)));
        }
        let mut names = Vec::new();
        for index in 0..attrs.size.div_ceil(self.sb.block) {
            if let Some(at) = self.file_block(&dir, index)? {
                let block = self.blocks.meta(at)?;
                parse_dir_block(&block, &mut names)?;
            }
        }
        let mut out = Vec::new();
        for (name, ino) in names {
            let found = self.child(ino);
            out.push(match found {
                Ok((attrs, target)) => attrs.entry(name, &entry.path, target),
                Err(_) => unreadable(name, &entry.path, ino),
            });
        }
        Ok(out)
    }

    fn read_file(
        &mut self,
        entry: &FileEntry,
        max_bytes: usize,
    ) -> Result<Vec<u8>, FilesystemError> {
        let inode = self.inode(entry.location)?;
        let mut out = Vec::new();
        self.copy_data(&inode, max_bytes as u64, &mut out)?;
        Ok(out)
    }

    fn write_file_to(
        &mut self,
        entry: &FileEntry,
        writer: &mut dyn Write,
    ) -> Result<u64, FilesystemError> {
        let inode = self.inode(entry.location)?;
        if self.posix(0, &inode).is_dir() {
            return Err(wrong_kind(entry, "file"));
        }
        self.copy_data(&inode, u64::MAX, writer)
    }

    fn volume_label(&self) -> Option<&str> {
        self.sb.label.as_deref()
    }

    fn fs_type(&self) -> &str {
        "NILFS2"
    }

    fn total_size(&self) -> u64 {
        self.sb.dev_size
    }

    fn used_size(&self) -> u64 {
        self.sb
            .dev_size
            .saturating_sub(self.sb.free_blocks.saturating_mul(self.sb.block))
    }

    fn last_data_byte(&mut self) -> Result<u64, FilesystemError> {
        Ok(self.sb.dev_size)
    }
}

#[cfg(test)]
mod tests {
    use super::*;
    use crate::unix_common::block_reader::testing::{check_vm_tree, find, fixture};
    use std::io::Cursor;

    fn open(img: Vec<u8>) -> Nilfs2Filesystem<Cursor<Vec<u8>>> {
        assert!(looks_like_nilfs2(&mut Cursor::new(&img), 0));
        Nilfs2Filesystem::open(Cursor::new(img), 0).unwrap()
    }

    #[test]
    fn a_volume_the_kernel_wrote_reads_back() {
        let mut fs = open(fixture("nilfs2/nilfs2.img.zst"));
        assert_eq!(fs.volume_label(), Some("NILTEST"));
        check_vm_tree(&mut fs);
    }

    #[test]
    fn the_b_tree_maps_a_sparse_file() {
        let mut fs = open(fixture("nilfs2/nilfs2.img.zst"));
        let ino = find(&mut fs, "sparse.bin").location;
        let inode = fs.inode(ino).unwrap();
        for index in [5u64, 1500, 3000, 1_100_000] {
            let at = fs.file_block(&inode, index).unwrap().unwrap();
            let mut buf = [0u8; 13];
            fs.blocks.data(at, &mut buf).unwrap();
            assert_eq!(buf[..], format!("at {index:09}\n").as_bytes()[..13]);
            assert_eq!(fs.file_block(&inode, index - 1).unwrap(), None);
        }
    }

    #[test]
    fn a_half_written_log_is_passed_over() {
        let good = fixture("nilfs2/nilfs2.img.zst");
        let mut fs = open(good.clone());
        let (root_block, _) = fs.newest_super_root().unwrap();
        // The summary still holds, but the super root's block never reached the disk.
        let at = (root_block * fs.sb.block) as usize;
        let mut img = good;
        img[at + 200] ^= 1;
        match Nilfs2Filesystem::open(Cursor::new(img), 0) {
            Ok(mut fs) => assert!(fs.newest_super_root().unwrap().0 != root_block),
            Err(e) => assert!(e.to_string().contains("no super root"), "{e}"),
        }
    }

    #[test]
    fn a_damaged_inode_does_not_hide_its_neighbours() {
        let mut fs = open(fixture("nilfs2/nilfs2.img.zst"));
        let root = fs.root().unwrap();
        let count = fs.list_directory(&root).unwrap().len();
        // Cut the volume short of the block that holds one symlink's text.
        let link = find(&mut fs, "link-to-text").location;
        let inode = fs.inode(link).unwrap();
        let at = fs.file_block(&inode, 0).unwrap().unwrap();
        let (good, inodes) = (fs.blocks.count, fs.inode(link).is_ok());
        fs.blocks.count = at;
        let still = fs.inode(link).is_ok();
        fs.blocks.count = good;
        assert!(inodes);
        if still {
            fs.blocks.count = at;
            let list = fs.list_directory(&root).unwrap();
            assert_eq!(list.len(), count);
            let link = list.iter().find(|e| e.name == "link-to-text").unwrap();
            assert_eq!(link.special_type.as_deref(), Some("unreadable inode"));
        }
    }

    #[test]
    fn a_bad_checksum_is_not_nilfs2() {
        let mut img = fixture("nilfs2/nilfs2.img.zst");
        img[1024 + 64] ^= 1;
        assert!(!looks_like_nilfs2(&mut Cursor::new(&img), 0));
    }
}
