//! OMFS, the Optimized MPEG File System of the Rio Karma player and ReplayTV recorders: read.
//!
//! All fields are big-endian. Blocks are `blocksize` bytes, but a metadata block only fills its first
//! `sys_blocksize` bytes, and every metadata block starts with a 24-byte header holding its own number.
//!
//! - Byte 256 of the volume: root block number, block count, magic C2993D87h, blocksize, mirrors and
//!   sys_blocksize. The root block adds the root directory, the free-space bitmap and the volume name.
//! - An inode has its parent (byte 24), the next inode of its hash chain (32), a time in milliseconds
//!   (40), its type `F` or `D` (83), a 256-byte name (152) and its size (408).
//! - A directory is a table of hash-chain heads from byte 440 to the end of the system block.
//! - A file's extent table is at byte 464, continued at byte 64 of the blocks it chains to: next block,
//!   entry count, then pairs of first block and length. The last pair only closes the table.
//!
//! Linux restarts its block count in each chained table, so it can't read a file of more than one; here
//! they are one list. ReplayTV units that store every 16-bit word swapped are not recognised.

use std::collections::HashSet;
use std::io::{Read, Seek, SeekFrom, Write};

use disk_core::entry::FileEntry;
use disk_core::filesystem::{Filesystem, FilesystemError};

use crate::unix_common::block_reader::{copy_chunks, unreadable, wrong_kind, Blocks, Posix};

const SUPER: u64 = 256;
const MAGIC: u32 = 0xC299_3D87;
const NONE: u64 = u64::MAX;
const DIR_START: usize = 0x1B8;
const EXTENT_START: usize = 0x1D0;
const EXTENT_CONT: usize = 0x40;
const TABLE_HEAD: usize = 16;

fn be32(b: &[u8], o: usize) -> u32 {
    u32::from_be_bytes([b[o], b[o + 1], b[o + 2], b[o + 3]])
}

fn be64(b: &[u8], o: usize) -> u64 {
    u64::from(be32(b, o)) << 32 | u64::from(be32(b, o + 4))
}

fn bad(text: String) -> FilesystemError {
    FilesystemError::InvalidData(format!("OMFS: {text}"))
}

fn text(b: &[u8]) -> String {
    let end = b.iter().position(|&c| c == 0).unwrap_or(b.len());
    String::from_utf8_lossy(&b[..end]).into_owned()
}

struct Super {
    root: u64,
    blocks: u64,
    block: u64,
    system: u64,
}

fn read_super<R: Read + Seek>(reader: &mut R, offset: u64) -> Option<Super> {
    let mut b = [0u8; 32];
    reader.seek(SeekFrom::Start(offset + SUPER)).ok()?;
    reader.read_exact(&mut b).ok()?;
    let sb = Super {
        root: be64(&b, 0),
        blocks: be64(&b, 8),
        block: be32(&b, 20).into(),
        system: be32(&b, 28).into(),
    };
    let sizes = sb.block.is_power_of_two() && sb.system.is_power_of_two();
    let ok = be32(&b, 16) == MAGIC
        && sizes
        && (512..=65_536).contains(&sb.system)
        && (sb.system..=1 << 20).contains(&sb.block)
        && sb.root < sb.blocks
        && sb.blocks.checked_mul(sb.block).is_some();
    ok.then_some(sb)
}

/// Whether an OMFS superblock sits at `offset`.
pub fn looks_like_omfs<R: Read + Seek>(reader: &mut R, offset: u64) -> bool {
    let ok = read_super(reader, offset).is_some();
    let _ = reader.seek(SeekFrom::Start(offset));
    ok
}

pub struct OmfsFilesystem<R> {
    blocks: Blocks<R>,
    /// Bytes of a metadata block that are in use.
    system: usize,
    root_dir: u64,
    bitmap: u64,
    label: Option<String>,
    used: u64,
}

impl<R: Read + Seek> OmfsFilesystem<R> {
    pub fn open(mut reader: R, partition_offset: u64) -> Result<Self, FilesystemError> {
        let sb = read_super(&mut reader, partition_offset)
            .ok_or_else(|| FilesystemError::Parse("no OMFS superblock".into()))?;
        let mut fs = Self {
            blocks: Blocks::new(reader, partition_offset, sb.block, sb.blocks),
            system: sb.system as usize,
            root_dir: 0,
            bitmap: 0,
            label: None,
            used: 0,
        };
        let root = fs.node(sb.root)?;
        fs.root_dir = be64(&root, 40);
        fs.bitmap = be64(&root, 48);
        let label = text(&root[72..136]);
        fs.label = (!label.is_empty()).then_some(label);
        let mut used = 0;
        // A damaged bitmap only costs the free-space figure.
        if fs.each_used(|_| used += 1).is_err() {
            used = sb.blocks;
        }
        fs.used = used * sb.block;
        Ok(fs)
    }

    /// The system part of metadata block `number`, whose header must agree that it is that block.
    fn node(&mut self, number: u64) -> Result<Vec<u8>, FilesystemError> {
        let mut raw = vec![0u8; self.system];
        self.blocks.data(number, &mut raw)?;
        if be64(&raw, 0) != number {
            return Err(bad(format!("block {number} is not a metadata block")));
        }
        Ok(raw)
    }

    /// Call `each` with every block the bitmap marks as used.
    fn each_used(&mut self, mut each: impl FnMut(u64)) -> Result<(), FilesystemError> {
        if self.bitmap == NONE {
            return Ok(());
        }
        let bits = self.blocks.size * 8;
        let mut raw = vec![0u8; self.blocks.size as usize];
        for i in 0..self.blocks.count.div_ceil(bits) {
            self.blocks.data(self.bitmap.saturating_add(i), &mut raw)?;
            let here = (self.blocks.count - i * bits).min(bits);
            for bit in (0..here).filter(|&b| raw[(b / 8) as usize] >> (b % 8) & 1 != 0) {
                each(i * bits + bit);
            }
        }
        Ok(())
    }

    /// A file's runs of blocks, as (first block, length), up to the ones its size needs.
    fn runs(&mut self, number: u64) -> Result<(u64, Vec<(u64, u64)>), FilesystemError> {
        let mut raw = self.node(number)?;
        if raw[83] != b'F' {
            return Err(bad(format!("block {number} is not a file")));
        }
        let size = be64(&raw, 408);
        let need = size.div_ceil(self.blocks.size);
        if need > self.blocks.count {
            return Err(bad(format!("the file at block {number} is impossibly big")));
        }
        let (mut runs, mut have, mut at) = (Vec::new(), 0u64, EXTENT_START);
        let mut tables = HashSet::new();
        while have < need {
            let next = be64(&raw, at);
            let count = be32(&raw, at + 8) as usize;
            let room = (self.system - at - TABLE_HEAD) / 16;
            if count == 0 || count > room {
                return Err(bad(format!("block {number} has a bad extent table")));
            }
            for i in 0..count - 1 {
                let e = at + TABLE_HEAD + i * 16;
                let (first, len) = (be64(&raw, e), be64(&raw, e + 8));
                let end = first.checked_add(len);
                if len == 0 || end.map_or(true, |end| end > self.blocks.count) {
                    return Err(bad(format!("block {number} has a bad extent")));
                }
                runs.push((first, len));
                have += len;
            }
            if have < need {
                if next == NONE || !tables.insert(next) {
                    return Err(bad(format!("the file at block {number} is cut short")));
                }
                raw = self.node(next)?;
                at = EXTENT_CONT;
            }
        }
        Ok((size, runs))
    }

    fn copy(
        &mut self,
        entry: &FileEntry,
        limit: u64,
        out: &mut dyn Write,
    ) -> Result<u64, FilesystemError> {
        if !entry.is_file() {
            return Err(wrong_kind(entry, "file"));
        }
        let (size, runs) = self.runs(entry.location)?;
        let (mut at, mut base) = (0usize, 0u64);
        let blocks = &mut self.blocks;
        copy_chunks(size.min(limit), blocks.size, out, |i, buf| {
            while i >= base + runs[at].1 {
                base += runs[at].1;
                at += 1;
            }
            blocks.data(runs[at].0 + i - base, buf)
        })
    }
}

impl<R: Read + Seek + Send> Filesystem for OmfsFilesystem<R> {
    fn root(&mut self) -> Result<FileEntry, FilesystemError> {
        let root = FileEntry::new_directory("/".into(), "/".into(), self.root_dir);
        Ok(root)
    }

    fn list_directory(&mut self, entry: &FileEntry) -> Result<Vec<FileEntry>, FilesystemError> {
        let dir = self.node(entry.location)?;
        if dir[83] != b'D' {
            return Err(wrong_kind(entry, "directory"));
        }
        let (mut out, mut seen) = (Vec::new(), HashSet::new());
        for slot in dir[DIR_START..].chunks_exact(8) {
            let mut next = be64(slot, 0);
            while next != NONE {
                if !seen.insert(next) {
                    return Err(bad(format!("{} has a loop in it", entry.path)));
                }
                let node = self.node(next).ok();
                let node = node.filter(|n| matches!(n[83], b'D' | b'F'));
                let Some(node) = node else {
                    // The name and the rest of this chain are in the damaged block.
                    out.push(unreadable(format!("block-{next}"), &entry.path, next));
                    break;
                };
                let (mode, size) = match node[83] {
                    b'D' => (0x41ED, 0),
                    _ => (0x81A4, be64(&node, 408)),
                };
                let attrs = Posix {
                    location: next,
                    mode,
                    uid: 0,
                    gid: 0,
                    size,
                    mtime: be64(&node, 40) / 1000,
                };
                let mut fe = attrs.entry(text(&node[152..408]), &entry.path, None);
                // OMFS has no permissions or owners; the mode above only carries the type.
                (fe.mode, fe.uid, fe.gid) = (None, None, None);
                out.push(fe);
                next = be64(&node, 32);
            }
        }
        out.sort_by(|a, b| a.name.cmp(&b.name));
        Ok(out)
    }

    fn read_file(
        &mut self,
        entry: &FileEntry,
        max_bytes: usize,
    ) -> Result<Vec<u8>, FilesystemError> {
        let mut out = Vec::new();
        self.copy(entry, max_bytes as u64, &mut out)?;
        Ok(out)
    }

    fn write_file_to(
        &mut self,
        entry: &FileEntry,
        writer: &mut dyn Write,
    ) -> Result<u64, FilesystemError> {
        self.copy(entry, u64::MAX, writer)
    }

    fn volume_label(&self) -> Option<&str> {
        self.label.as_deref()
    }

    fn fs_type(&self) -> &str {
        "OMFS"
    }

    fn total_size(&self) -> u64 {
        self.blocks.count * self.blocks.size
    }

    fn used_size(&self) -> u64 {
        self.used
    }

    fn last_data_byte(&mut self) -> Result<u64, FilesystemError> {
        let mut last = 0;
        if self.each_used(|b| last = b + 1).is_err() {
            last = 0;
        }
        // Without a bitmap nothing says which blocks are free.
        let blocks = if last == 0 { self.blocks.count } else { last };
        Ok(blocks * self.blocks.size)
    }
}

#[cfg(test)]
mod tests {
    use super::*;
    use crate::unix_common::block_reader::testing::{find, fixture};
    use std::io::Cursor;

    #[test]
    fn a_volume_linux_accepted_and_added_to_reads() {
        let img = fixture("omfs/omfs.img.zst");
        assert!(looks_like_omfs(&mut Cursor::new(&img), 0));
        let mut fs = OmfsFilesystem::open(Cursor::new(img), 0).unwrap();
        assert_eq!(fs.volume_label(), Some("RBOMFS"));
        assert_eq!(fs.total_size(), 4096 << 10);
        // What `df` said once Linux had added its files.
        assert_eq!(fs.used_size(), 1088 << 10);
        let mut read = |path: &str| {
            let e = find(&mut fs, path);
            fs.read_file(&e, usize::MAX).unwrap()
        };
        let mut lines: Vec<u8> = (0..120_000)
            .flat_map(|i| format!("line {i:07}\n").into_bytes())
            .collect();
        lines.truncate(8192 * 110 + 77);
        assert_eq!(read("hello.txt"), b"hello omfs\n");
        assert!(read("empty").is_empty());
        // 111 runs of one block each, 97 of them in the inode.
        assert!(read("big.txt") == lines);
        assert!(read("sub/exact") == lines[..8192]);
        assert_eq!(read("fromlinux"), b"written by linux\n");
        assert!(read("newdir/copy") == [&lines[..8192], b"hello omfs\n"].concat());
        // "no" and "on" are here to share the directory's short hash range.
        assert!(read("no") == b"c\n" && read("on") == b"d\n");
        assert_eq!(find(&mut fs, "no").modified_unix, Some(1_000_000_000));
    }

    #[test]
    fn damage_is_an_error() {
        let img = fixture("omfs/omfs.img.zst");
        let mut fs = OmfsFilesystem::open(Cursor::new(img.clone()), 0).unwrap();
        let big = find(&mut fs, "big.txt");
        let hello = find(&mut fs, "hello.txt");
        // The chained table points back at itself with nothing in it.
        let inode = big.location as usize * 8192;
        let chained = be64(&img, inode + EXTENT_START);
        let mut broken = img.clone();
        let table = chained as usize * 8192 + EXTENT_CONT;
        broken[table..table + 8].copy_from_slice(&chained.to_be_bytes());
        broken[table + 8..table + 12].copy_from_slice(&1u32.to_be_bytes());
        let mut fs = OmfsFilesystem::open(Cursor::new(broken), 0).unwrap();
        assert!(fs.read_file(&big, usize::MAX).is_err());
        // A damaged inode is listed by its number, and the rest of the directory still shows.
        let mut broken = img.clone();
        broken[hello.location as usize * 8192] ^= 1;
        let mut fs = OmfsFilesystem::open(Cursor::new(broken), 0).unwrap();
        let root = fs.root().unwrap();
        let list = fs.list_directory(&root).unwrap();
        let name = format!("block-{}", hello.location);
        assert!(list.iter().any(|e| e.name == name && !e.is_file()));
        assert!(list.iter().any(|e| e.name == "big.txt"));
        // An inode whose hash chain leads back to itself.
        let mut broken = img;
        let at = hello.location as usize * 8192 + 32;
        broken[at..at + 8].copy_from_slice(&hello.location.to_be_bytes());
        let mut fs = OmfsFilesystem::open(Cursor::new(broken), 0).unwrap();
        let root = fs.root().unwrap();
        assert!(fs.list_directory(&root).is_err());
    }
}
