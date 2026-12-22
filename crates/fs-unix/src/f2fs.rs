//! F2FS, Samsung's flash-friendly filesystem (Android phones, SD cards): read-only.
//!
//! Facts come from the kernel's `include/linux/f2fs_fs.h` and `Documentation/filesystems/f2fs.rst`:
//!
//! - Two superblock copies, 1 KiB into blocks 0 and 1. Then the checkpoint, SIT, NAT, SSA and main
//!   areas. Everything is little-endian.
//! - The checkpoint area holds two packs; the valid one with the higher version is current.
//! - A file is an inode "node" plus direct and indirect nodes. Nodes are named by number, and the
//!   NAT maps the number to a block. Each NAT block has two copies; a bitmap in the checkpoint says
//!   which is current, and the newest changes are in a small journal in the checkpoint pack.
//! - Small files and directories sit inside the inode.
//!
//! Files synced after the last checkpoint need the kernel's roll-forward recovery and show their
//! older state here. Compressed and encrypted files are listed, but refused on read.

use std::collections::HashMap;
use std::io::{Read, Seek, SeekFrom, Write};
use std::sync::Arc;

use disk_core::entry::FileEntry;
use disk_core::filesystem::{Filesystem, FilesystemError};

use crate::unix_common::block_reader::{copy_chunks, unreadable, wrong_kind, Blocks, Posix};

const MAGIC: u32 = 0xF2F5_2010;
const FEATURE_FLEXIBLE_INLINE_XATTR: u32 = 0x40;
const CP_UMOUNT: u32 = 0x1;
const CP_COMPACT_SUM: u32 = 0x4;
const CP_FASTBOOT: u32 = 0x20;
const CP_LARGE_NAT_BITMAP: u32 = 0x400;
const INLINE_XATTR: u8 = 0x01;
const INLINE_DATA: u8 = 0x02;
const INLINE_DENTRY: u8 = 0x04;
const EXTRA_ATTR: u8 = 0x20;
const ADVISE_ENCRYPT: u8 = 0x04;
/// `i_flags`: the file was marked for compression, whether or not any of it is compressed.
const COMPR_FL: u32 = 0x4;
/// Where the extra attributes keep the log2 of a compression cluster, in blocks.
const LOG_CLUSTER: usize = ADDRS + 33;
const COMPRESS_ADDR: u32 = u32::MAX - 1;
const NEW_ADDR: u32 = u32::MAX;
const ADDRS: usize = 360;
const FOOTER: usize = 24;
const NIDS: usize = 5;
const NAT_ENTRY: u64 = 9;
const DIR_ENTRY: usize = 11;
const SLOT: usize = 8;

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
    FilesystemError::InvalidData(format!("F2FS: {what}"))
}

/// F2FS seeds CRC-32 with its own magic and leaves out the final inversion.
fn crc32_f2fs(seed: u32, data: &[u8]) -> u32 {
    let mut crc = seed;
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
    block: u64,
    blocks: u64,
    seg_blocks: u64,
    cp: u64,
    nat: u64,
    nat_segments: u32,
    main: u64,
    root: u32,
    label: Option<String>,
    cp_payload: u32,
    feature: u32,
}

impl Super {
    fn parse(sb: &[u8]) -> Option<Self> {
        let (log_block, log_seg) = (le32(sb, 16), le32(sb, 20));
        if le32(sb, 0) != MAGIC || !(12..=16).contains(&log_block) || log_seg != 9 {
            return None;
        }
        let units: Vec<u16> = sb[124..124 + 1024]
            .chunks(2)
            .map(|c| le16(c, 0))
            .take_while(|&u| u != 0)
            .collect();
        let s = Super {
            block: 1 << log_block,
            blocks: le64(sb, 36),
            seg_blocks: 1 << log_seg,
            cp: u64::from(le32(sb, 76)),
            nat: u64::from(le32(sb, 84)),
            nat_segments: le32(sb, 60),
            main: u64::from(le32(sb, 92)),
            root: le32(sb, 96),
            label: (!units.is_empty()).then(|| String::from_utf16_lossy(&units)),
            cp_payload: le32(sb, 1664),
            feature: le32(sb, 2180),
        };
        (s.cp < s.nat && s.nat < s.main && s.main < s.blocks && s.root != 0).then_some(s)
    }

    fn read<R: Read + Seek>(reader: &mut R, offset: u64) -> Option<Self> {
        [1024, 4096 + 1024].iter().find_map(|at| {
            let mut sb = vec![0u8; 3072];
            reader.seek(SeekFrom::Start(offset + at)).ok()?;
            reader.read_exact(&mut sb).ok()?;
            Self::parse(&sb)
        })
    }
}

/// Whether an F2FS superblock sits at `offset`.
pub fn looks_like_f2fs<R: Read + Seek>(reader: &mut R, offset: u64) -> bool {
    let ok = Super::read(reader, offset).is_some();
    let _ = reader.seek(SeekFrom::Start(offset));
    ok
}

/// Where an inode keeps its block pointers, or its inline payload.
struct Inode {
    node: Arc<Vec<u8>>,
    first_addr: usize,
    addrs: usize,
    /// Block pointers used in the inode and in each direct node.
    mapped: u64,
    per_node: u64,
}

impl Inode {
    fn inline(&self) -> u8 {
        self.node[3]
    }

    fn size(&self) -> u64 {
        le64(&self.node, 16)
    }

    /// Inline data and directories start one pointer in, where the first pointer is reserved.
    fn payload(&self) -> &[u8] {
        let from = self.first_addr + 4;
        &self.node[from..self.first_addr + self.addrs * 4]
    }
}

pub struct F2fsFilesystem<R> {
    blocks: Blocks<R>,
    sb: Super,
    nat_bitmap: Vec<u8>,
    nat_journal: HashMap<u32, u32>,
    used: u64,
}

impl<R: Read + Seek> F2fsFilesystem<R> {
    pub fn open(mut reader: R, partition_offset: u64) -> Result<Self, FilesystemError> {
        let sb = Super::read(&mut reader, partition_offset)
            .ok_or_else(|| FilesystemError::Parse("no F2FS superblock".into()))?;
        let mut blocks = Blocks::new(reader, partition_offset, sb.block, sb.blocks);
        let packs = [sb.cp, sb.cp + sb.seg_blocks];
        let (start, cp) = packs
            .iter()
            .filter_map(|&at| Some((at, Self::checkpoint(&mut blocks, at)?)))
            .max_by_key(|(_, cp)| le64(cp, 0))
            .ok_or_else(|| bad("no valid checkpoint"))?;
        let flags = le32(&cp, 132);
        let (sit_len, nat_len) = (le32(&cp, 156) as usize, le32(&cp, 160) as usize);
        let from = 192
            + if flags & CP_LARGE_NAT_BITMAP != 0 {
                4
            } else if sb.cp_payload > 0 {
                0
            } else {
                sit_len
            };
        let nat_bitmap = cp
            .get(from..from + nat_len)
            .ok_or_else(|| bad("the NAT bitmap doesn't fit its checkpoint"))?
            .to_vec();

        // The journal is in the "hot data" summary, whose place depends on how the pack was written.
        let (at, skip) = if flags & CP_COMPACT_SUM != 0 {
            (start + u64::from(le32(&cp, 140)), 0)
        } else {
            let summaries = if flags & (CP_UMOUNT | CP_FASTBOOT) != 0 {
                7
            } else {
                4
            };
            let end = start + u64::from(le32(&cp, 136));
            (end.saturating_sub(summaries), sb.block as usize / 8 * 7)
        };
        let summary = blocks.meta(at)?;
        let journal = &summary[skip..];
        let count = usize::from(le16(journal, 0)).min((sb.block as usize / 8 - 7) / 13);
        let nat_journal = (0..count)
            .map(|i| (le32(journal, 2 + i * 13), le32(journal, 2 + i * 13 + 9)))
            .collect();

        let mut fs = Self {
            used: (sb.main + le64(&cp, 16)).min(sb.blocks) * sb.block,
            blocks,
            sb,
            nat_bitmap,
            nat_journal,
        };
        let root = fs.inode(fs.sb.root)?;
        if !fs.posix(fs.sb.root, &root).is_dir() {
            return Err(bad("the root inode is not a directory"));
        }
        Ok(fs)
    }

    /// The checkpoint block at `at`, if it and the copy that ends its pack are both good.
    fn checkpoint(blocks: &mut Blocks<R>, at: u64) -> Option<Arc<Vec<u8>>> {
        let mut good = |at: u64| {
            let cp = blocks.meta(at).ok()?;
            let sum_at = le32(&cp, 164) as usize;
            if !(192..=cp.len() - 4).contains(&sum_at) {
                return None;
            }
            // When the sum isn't the block's last word, what follows it is covered too.
            let sum = crc32_f2fs(MAGIC, &cp[..sum_at]);
            let sum = crc32_f2fs(sum, &cp[sum_at + 4..]);
            (sum == le32(&cp, sum_at)).then_some(cp)
        };
        let head = good(at)?;
        let tail = good(at + u64::from(le32(&head, 136)).checked_sub(1)?)?;
        (le64(&head, 0) == le64(&tail, 0)).then_some(head)
    }

    /// The block a node number is stored in.
    fn node(&mut self, nid: u32) -> Result<Arc<Vec<u8>>, FilesystemError> {
        let addr = match self.nat_journal.get(&nid) {
            Some(addr) => *addr,
            None => {
                let per_block = self.sb.block / NAT_ENTRY;
                let index = u64::from(nid) / per_block;
                let seg = index / self.sb.seg_blocks;
                if seg >= u64::from(self.sb.nat_segments / 2) {
                    return Err(bad(format!("node {nid} is out of range")));
                }
                let mut at =
                    self.sb.nat + seg * self.sb.seg_blocks * 2 + index % self.sb.seg_blocks;
                let byte = self.nat_bitmap.get((index / 8) as usize).copied();
                if byte.unwrap_or(0) & (0x80 >> (index % 8)) != 0 {
                    at += self.sb.seg_blocks;
                }
                let entry = (u64::from(nid) % per_block * NAT_ENTRY) as usize;
                le32(&self.blocks.meta(at)?, entry + 5)
            }
        };
        let node = self.blocks.meta(u64::from(addr))?;
        if le32(&node, node.len() - FOOTER) != nid {
            return Err(bad(format!("block {addr} is not node {nid}")));
        }
        Ok(node)
    }

    fn inode(&mut self, ino: u32) -> Result<Inode, FilesystemError> {
        let node = self.node(ino)?;
        let total = (node.len() - ADDRS - FOOTER - NIDS * 4) / 4;
        let inline = node[3];
        let has_extra = inline & EXTRA_ATTR != 0;
        let extra = if has_extra {
            usize::from(le16(&node, ADDRS)) / 4
        } else {
            0
        };
        let xattr = if self.sb.feature & FEATURE_FLEXIBLE_INLINE_XATTR != 0 {
            if has_extra {
                usize::from(le16(&node, ADDRS + 2))
            } else {
                0
            }
        } else if inline & (INLINE_XATTR | INLINE_DENTRY) != 0 {
            50
        } else {
            0
        };
        if extra + xattr + 1 >= total {
            return Err(bad(format!("inode {ino} has no room for its data")));
        }
        let addrs = total - extra - xattr;
        let (mut mapped, mut per_node) = (addrs as u64, (self.sb.block - FOOTER as u64) / 4);
        // Clusters never straddle nodes, so such a file leaves the last pointers of each unused.
        let compressed = le32(&node, 80) & COMPR_FL != 0 && le16(&node, 0) & 0xF000 == 0x8000;
        if compressed && ADDRS + extra * 4 > LOG_CLUSTER && node[LOG_CLUSTER] <= 8 {
            let cluster = 1u64 << node[LOG_CLUSTER];
            mapped -= mapped % cluster;
            per_node -= per_node % cluster;
        }
        Ok(Inode {
            node,
            first_addr: ADDRS + extra * 4,
            addrs,
            mapped,
            per_node,
        })
    }

    fn posix(&self, ino: u32, inode: &Inode) -> Posix {
        let n = &inode.node;
        Posix {
            location: u64::from(ino),
            mode: u32::from(le16(n, 0)),
            uid: le32(n, 4),
            gid: le32(n, 8),
            size: inode.size(),
            mtime: le64(n, 48),
        }
    }

    /// The block holding a file's `index`th block; 0 is a hole.
    fn block_at(&mut self, inode: &Inode, index: u64) -> Result<u32, FilesystemError> {
        if index < inode.mapped {
            return Ok(le32(&inode.node, inode.first_addr + index as usize * 4));
        }
        let children = (self.sb.block - FOOTER as u64) / 4;
        let nids = inode.node.len() - FOOTER - NIDS * 4;
        let mut rest = index - inode.mapped;
        // Two direct nodes, two indirect ones, one double-indirect.
        for (slot, depth) in [(0, 1u32), (1, 1), (2, 2), (3, 2), (4, 3)] {
            let mut span = inode.per_node * children.pow(depth - 1);
            if rest >= span {
                rest -= span;
                continue;
            }
            let mut next = le32(&inode.node, nids + slot * 4);
            for level in (0..depth).rev() {
                if next == 0 {
                    return Ok(0);
                }
                span /= if level == 0 { inode.per_node } else { children };
                let node = self.node(next)?;
                next = le32(&node, (rest / span) as usize * 4);
                rest %= span;
            }
            return Ok(next);
        }
        Err(bad("the file offset is beyond the inode's reach"))
    }

    fn copy_data(
        &mut self,
        inode: &Inode,
        limit: u64,
        out: &mut dyn Write,
    ) -> Result<u64, FilesystemError> {
        if inode.node[2] & ADVISE_ENCRYPT != 0 {
            return Err(FilesystemError::Unsupported(
                "F2FS: this file is encrypted".into(),
            ));
        }
        let len = inode.size().min(limit);
        if inode.inline() & INLINE_DATA != 0 {
            let data = inode.payload();
            let data = data
                .get(..len as usize)
                .ok_or_else(|| bad("inline data is longer than its inode"))?;
            out.write_all(data)?;
            return Ok(len);
        }
        copy_chunks(len, self.sb.block, out, |index, buf| {
            match self.block_at(inode, index)? {
                0 | NEW_ADDR => Ok(()),
                COMPRESS_ADDR => Err(FilesystemError::Unsupported(
                    "F2FS: this file is compressed".into(),
                )),
                at => self.blocks.data(u64::from(at), buf),
            }
        })
    }
}

/// Entries of one directory block, or of the inline area, which has the same shape:
/// a slot bitmap, padding, 11-byte entries, then 8-byte name slots.
fn parse_dentries(area: &[u8], out: &mut Vec<(String, u32)>) {
    let slots = area.len() * 8 / ((DIR_ENTRY + SLOT) * 8 + 1);
    let names = area.len() - slots * SLOT;
    let entries = names - slots * DIR_ENTRY;
    let mut i = 0;
    while i < slots {
        let e = entries + i * DIR_ENTRY;
        let len = usize::from(le16(area, e + 8));
        if area[i / 8] >> (i % 8) & 1 == 0 || len == 0 {
            i += 1;
            continue;
        }
        let Some(name) = area.get(names + i * SLOT..names + i * SLOT + len) else {
            return;
        };
        if name != b"." && name != b".." {
            out.push((
                String::from_utf8_lossy(name).into_owned(),
                le32(area, e + 4),
            ));
        }
        i += len.div_ceil(SLOT);
    }
}

impl<R: Read + Seek + Send> Filesystem for F2fsFilesystem<R> {
    fn root(&mut self) -> Result<FileEntry, FilesystemError> {
        let at = u64::from(self.sb.root);
        Ok(FileEntry::new_directory("/".into(), "/".into(), at))
    }

    fn list_directory(&mut self, entry: &FileEntry) -> Result<Vec<FileEntry>, FilesystemError> {
        let dir = self.inode(entry.location as u32)?;
        if !self.posix(0, &dir).is_dir() {
            return Err(wrong_kind(entry, "directory"));
        }
        let mut names = Vec::new();
        if dir.inline() & INLINE_DENTRY != 0 {
            parse_dentries(dir.payload(), &mut names);
        } else {
            let mut buf = vec![0u8; self.sb.block as usize];
            for index in 0..dir.size().div_ceil(self.sb.block).min(self.sb.blocks) {
                match self.block_at(&dir, index)? {
                    0 | NEW_ADDR => {}
                    at => {
                        self.blocks.data(u64::from(at), &mut buf)?;
                        parse_dentries(&buf, &mut names);
                    }
                }
            }
        }
        let mut out = Vec::new();
        for (name, ino) in names {
            let Ok(inode) = self.inode(ino) else {
                out.push(unreadable(name, &entry.path, ino.into()));
                continue;
            };
            let attrs = self.posix(ino, &inode);
            let mut target = None;
            if attrs.is_symlink() && inode.node[2] & ADVISE_ENCRYPT == 0 {
                let mut text = Vec::new();
                if self.copy_data(&inode, self.sb.block, &mut text).is_ok() {
                    target = Some(text);
                }
            }
            out.push(attrs.entry(name, &entry.path, target));
        }
        Ok(out)
    }

    fn read_file(
        &mut self,
        entry: &FileEntry,
        max_bytes: usize,
    ) -> Result<Vec<u8>, FilesystemError> {
        let inode = self.inode(entry.location as u32)?;
        let mut out = Vec::new();
        self.copy_data(&inode, max_bytes as u64, &mut out)?;
        Ok(out)
    }

    fn write_file_to(
        &mut self,
        entry: &FileEntry,
        writer: &mut dyn Write,
    ) -> Result<u64, FilesystemError> {
        let inode = self.inode(entry.location as u32)?;
        if self.posix(0, &inode).is_dir() {
            return Err(wrong_kind(entry, "file"));
        }
        self.copy_data(&inode, u64::MAX, writer)
    }

    fn volume_label(&self) -> Option<&str> {
        self.sb.label.as_deref()
    }

    fn fs_type(&self) -> &str {
        "F2FS"
    }

    fn total_size(&self) -> u64 {
        self.sb.blocks * self.sb.block
    }

    fn used_size(&self) -> u64 {
        self.used
    }

    fn last_data_byte(&mut self) -> Result<u64, FilesystemError> {
        Ok(self.total_size())
    }
}

#[cfg(test)]
mod tests {
    use super::*;
    use crate::unix_common::block_reader::testing::{check_vm_tree, find, fixture};
    use std::io::Cursor;

    fn open(img: Vec<u8>) -> F2fsFilesystem<Cursor<Vec<u8>>> {
        assert!(looks_like_f2fs(&mut Cursor::new(&img), 0));
        F2fsFilesystem::open(Cursor::new(img), 0).unwrap()
    }

    #[test]
    fn a_volume_the_kernel_wrote_reads_back() {
        let mut fs = open(fixture("f2fs/f2fs.img.zst"));
        assert_eq!(fs.volume_label(), Some("F2TEST"));
        assert!(fs.used_size() < fs.total_size());
        check_vm_tree(&mut fs);
    }

    #[test]
    fn every_indirection_level_maps_a_sparse_file() {
        let mut fs = open(fixture("f2fs/f2fs.img.zst"));
        let ino = find(&mut fs, "sparse.bin").location as u32;
        let inode = fs.inode(ino).unwrap();
        for index in [5u64, 1500, 3000, 1_100_000] {
            let at = fs.block_at(&inode, index).unwrap();
            let mut buf = [0u8; 13];
            fs.blocks.data(u64::from(at), &mut buf).unwrap();
            assert_eq!(buf[..], format!("at {index:09}\n").as_bytes()[..13]);
            assert_eq!(fs.block_at(&inode, index - 1).unwrap(), 0);
        }
    }

    #[test]
    fn a_damaged_superblock_falls_back_and_a_damaged_checkpoint_is_refused() {
        let mut img = fixture("f2fs/f2fs.img.zst");
        img[1024..2048].fill(0);
        check_vm_tree(&mut open(img.clone()));
        img[5120..6144].fill(0);
        assert!(!looks_like_f2fs(&mut Cursor::new(&img), 0));

        let img = fixture("f2fs/f2fs.img.zst");
        let (packs, current) = checkpoints(&img);
        let mut older = img.clone();
        let other = packs[usize::from(current == packs[0])];
        older[other] ^= 1;
        check_vm_tree(&mut open(older));
        let mut both = img;
        for at in packs {
            both[at + 8] ^= 1;
        }
        assert!(F2fsFilesystem::open(Cursor::new(both), 0).is_err());
    }

    /// Byte offsets of the two checkpoint packs, and of the current one.
    fn checkpoints(img: &[u8]) -> ([usize; 2], usize) {
        let sb = Super::parse(&img[1024..4096]).unwrap();
        let packs = [sb.cp, sb.cp + sb.seg_blocks].map(|b| (b * sb.block) as usize);
        let current = packs.iter().copied().max_by_key(|&at| {
            let mut blocks = Blocks::new(Cursor::new(img), 0, sb.block, sb.blocks);
            let cp = F2fsFilesystem::checkpoint(&mut blocks, at as u64 / sb.block);
            cp.map_or(0, |cp| le64(&cp, 0))
        });
        (packs, current.unwrap())
    }

    /// The layout `mkfs.f2fs -i` gives: the sum right after the header, then the NAT bitmap.
    #[test]
    fn a_checkpoint_with_a_large_nat_bitmap_reads() {
        let mut img = fixture("f2fs/f2fs.img.zst");
        let (packs, current) = checkpoints(&img);
        let old = img[current..current + 4096].to_vec();
        let (sit, nat) = (le32(&old, 156) as usize, le32(&old, 160) as usize);
        let mut cp = old[..192].to_vec();
        let flags = le32(&old, 132) | CP_LARGE_NAT_BITMAP;
        cp[132..136].copy_from_slice(&flags.to_le_bytes());
        cp[164..168].copy_from_slice(&192u32.to_le_bytes());
        cp.extend_from_slice(&[0; 4]);
        cp.extend_from_slice(&old[192 + sit..192 + sit + nat]);
        cp.extend_from_slice(&old[192..192 + sit]);
        cp.resize(4096, 0);
        let sum = crc32_f2fs(crc32_f2fs(MAGIC, &cp[..192]), &cp[196..]);
        cp[192..196].copy_from_slice(&sum.to_le_bytes());
        let last = current + (le32(&old, 136) as usize - 1) * 4096;
        for at in [current, last] {
            img[at..at + 4096].copy_from_slice(&cp);
        }
        img[packs[usize::from(current == packs[0])]] ^= 1;
        check_vm_tree(&mut open(img));
    }

    #[test]
    fn a_file_marked_for_compression_rounds_its_pointers_down() {
        let img = fixture("f2fs/f2fs.img.zst");
        let mut fs = open(img);
        let ino = find(&mut fs, "sparse.bin").location as u32;
        let mut inode = fs.inode(ino).unwrap();
        // With 2 fewer pointers in the inode, block 1500 is named by the slot of 1498.
        inode.mapped -= 2;
        assert_ne!(fs.block_at(&inode, 1498).unwrap(), 0);
        assert_eq!(fs.block_at(&inode, 1500).unwrap(), 0);
    }
}
