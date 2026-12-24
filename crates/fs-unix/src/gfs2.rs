//! GFS2, Red Hat's shared-disk cluster filesystem: read-only.
//!
//! Facts come from the kernel's `include/uapi/linux/gfs2_ondisk.h`. Everything is big-endian:
//!
//! - The superblock is 64 KiB in and points at the root and "master" directories. The master
//!   directory holds system files, among them the resource-group index and the block counts.
//! - Metadata blocks start with a 24-byte header (magic, type). An inode's number is its block.
//! - A small file or directory is "stuffed" into the inode's block after its 232 bytes. Otherwise
//!   that space holds pointers, and `height` says how many levels of pointer blocks there are.
//! - A large directory is a hash table of leaf-block pointers, stored as the directory's data; data
//!   blocks of directories and journalled files carry the metadata header too.
//!
//! Journals aren't replayed, so a volume that wasn't unmounted shows what had reached its place.

use std::collections::BTreeSet;
use std::io::{Read, Seek, SeekFrom, Write};
use std::sync::Arc;

use disk_core::entry::FileEntry;
use disk_core::filesystem::{Filesystem, FilesystemError};

use crate::unix_common::block_reader::{copy_chunks, unreadable, wrong_kind, Blocks, Posix};

const MAGIC: u32 = 0x0116_1970;
const SB_AT: u64 = 65_536;
const TYPE_SB: u32 = 1;
const TYPE_DINODE: u32 = 4;
const TYPE_INDIRECT: u32 = 5;
const TYPE_LEAF: u32 = 6;
/// The first GFS2 on-disk format; the original GFS is 1309 and lays its files out differently.
const FORMAT_GFS2: u32 = 1801;
const HEADER: usize = 24;
const DINODE: usize = 232;
const LEAF: usize = 104;
const DIRENT: usize = 40;
const JDATA: u32 = 0x1;
const EXHASH: u32 = 0x2;
const MAX_HEIGHT: u16 = 10;
const RINDEX_ENTRY: usize = 96;

fn be16(b: &[u8], o: usize) -> u16 {
    u16::from_be_bytes([b[o], b[o + 1]])
}

fn be32(b: &[u8], o: usize) -> u32 {
    u32::from_be_bytes([b[o], b[o + 1], b[o + 2], b[o + 3]])
}

fn be64(b: &[u8], o: usize) -> u64 {
    u64::from(be32(b, o)) << 32 | u64::from(be32(b, o + 4))
}

fn bad(what: impl std::fmt::Display) -> FilesystemError {
    FilesystemError::InvalidData(format!("GFS2: {what}"))
}

fn read_super<R: Read + Seek>(reader: &mut R, offset: u64) -> Option<[u8; 256]> {
    let mut sb = [0u8; 256];
    reader.seek(SeekFrom::Start(offset + SB_AT)).ok()?;
    reader.read_exact(&mut sb).ok()?;
    let block = be32(&sb, 36);
    let ok = be32(&sb, 0) == MAGIC
        && be32(&sb, 4) == TYPE_SB
        && be32(&sb, 24) >= FORMAT_GFS2
        && (512..=65_536).contains(&block)
        && block.is_power_of_two();
    ok.then_some(sb)
}

/// Whether a GFS2 superblock sits 64 KiB past `offset`.
pub fn looks_like_gfs2<R: Read + Seek>(reader: &mut R, offset: u64) -> bool {
    let ok = read_super(reader, offset).is_some();
    let _ = reader.seek(SeekFrom::Start(offset));
    ok
}

pub struct Gfs2Filesystem<R> {
    blocks: Blocks<R>,
    root: u64,
    label: Option<String>,
    used: u64,
}

impl<R: Read + Seek> Gfs2Filesystem<R> {
    pub fn open(mut reader: R, partition_offset: u64) -> Result<Self, FilesystemError> {
        let sb = read_super(&mut reader, partition_offset)
            .ok_or_else(|| FilesystemError::Parse("no GFS2 superblock".into()))?;
        let block = u64::from(be32(&sb, 36));
        let end = reader.seek(SeekFrom::End(0))?;
        let count = end.saturating_sub(partition_offset) / block;
        let table = &sb[160..224];
        let table = &table[..table.iter().position(|&b| b == 0).unwrap_or(table.len())];
        let mut fs = Self {
            blocks: Blocks::new(reader, partition_offset, block, count),
            root: be64(&sb, 88),
            label: (!table.is_empty()).then(|| String::from_utf8_lossy(table).into_owned()),
            used: 0,
        };
        let root = fs.dinode(fs.root)?;
        if !posix(fs.root, &root).is_dir() {
            return Err(bad("the root inode is not a directory"));
        }
        // Damaged system files only cost the free-space figure.
        if fs.measure(be64(&sb, 56)).is_err() {
            fs.used = fs.blocks.count * fs.blocks.size;
        }
        Ok(fs)
    }

    /// Volume end and free space, from the master directory's `rindex` and `statfs` files.
    fn measure(&mut self, master: u64) -> Result<(), FilesystemError> {
        let master = self.dinode(master)?;
        let mut free = 0;
        for (name, at) in self.names(&master)? {
            if name != "rindex" && name != "statfs" {
                continue;
            }
            let inode = self.dinode(at)?;
            let mut data = Vec::new();
            self.copy_data(&inode, 1 << 24, &mut data)?;
            if name == "statfs" && data.len() >= 16 {
                free = be64(&data, 8);
            } else {
                let end = data
                    .chunks_exact(RINDEX_ENTRY)
                    .map(|r| be64(r, 16).saturating_add(u64::from(be32(r, 24))))
                    .max()
                    .unwrap_or(0);
                if name == "rindex" && end > 0 {
                    self.blocks.count = end.min(self.blocks.count);
                }
            }
        }
        self.used = self.blocks.count.saturating_sub(free) * self.blocks.size;
        Ok(())
    }

    fn typed(&mut self, at: u64, kind: u32) -> Result<Arc<Vec<u8>>, FilesystemError> {
        let block = self.blocks.meta(at)?;
        if be32(&block, 0) != MAGIC || be32(&block, 4) != kind {
            return Err(bad(format!("block {at} is not metadata of type {kind}")));
        }
        Ok(block)
    }

    fn dinode(&mut self, at: u64) -> Result<Arc<Vec<u8>>, FilesystemError> {
        self.typed(at, TYPE_DINODE)
    }

    /// The block holding a file's `index`th data block; 0 is a hole.
    fn block_at(&mut self, inode: &[u8], index: u64) -> Result<u64, FilesystemError> {
        let height = u32::from(be16(inode, 138));
        if height == 0 || height > u32::from(MAX_HEIGHT) {
            return Err(bad("an inode has an impossible height"));
        }
        let per_block = (self.blocks.size - HEADER as u64) / 8;
        let mut span = per_block
            .checked_pow(height - 1)
            .ok_or_else(|| bad("an inode is too tall"))?;
        if index / span >= (self.blocks.size - DINODE as u64) / 8 {
            return Err(bad("the file offset is beyond the inode's reach"));
        }
        let mut next = be64(inode, DINODE + (index / span) as usize * 8);
        let mut rest = index % span;
        while span > 1 && next != 0 {
            span /= per_block;
            let node = self.typed(next, TYPE_INDIRECT)?;
            next = be64(&node, HEADER + (rest / span) as usize * 8);
            rest %= span;
        }
        Ok(next)
    }

    fn copy_data(
        &mut self,
        inode: &[u8],
        limit: u64,
        out: &mut dyn Write,
    ) -> Result<u64, FilesystemError> {
        let len = be64(inode, 56).min(limit);
        let height = be16(inode, 138);
        if height == 0 {
            let end = usize::try_from(len.saturating_add(DINODE as u64));
            let data = end
                .ok()
                .and_then(|end| inode.get(DINODE..end))
                .ok_or_else(|| bad("stuffed data is longer than its block"))?;
            out.write_all(data)?;
            return Ok(len);
        }
        if height > MAX_HEIGHT {
            return Err(bad("an inode is too tall"));
        }
        let headed = be32(inode, 128) & JDATA != 0 || posix(0, inode).is_dir();
        let skip = if headed { HEADER as u64 } else { 0 };
        copy_chunks(len, self.blocks.size - skip, out, |index, buf| {
            match self.block_at(inode, index)? {
                0 => Ok(()),
                at if headed => {
                    buf.copy_from_slice(&self.blocks.meta(at)?[HEADER..]);
                    Ok(())
                }
                at => self.blocks.data(at, buf),
            }
        })
    }

    /// An inode's attributes and, for a symlink, its text.
    fn child(&mut self, at: u64) -> Result<(Posix, Option<Vec<u8>>), FilesystemError> {
        let inode = self.dinode(at)?;
        let attrs = posix(at, &inode);
        let mut text = Vec::new();
        if attrs.is_symlink() {
            self.copy_data(&inode, self.blocks.size, &mut text)?;
        }
        let target = attrs.is_symlink().then_some(text);
        Ok((attrs, target))
    }

    fn names(&mut self, dir: &[u8]) -> Result<Vec<(String, u64)>, FilesystemError> {
        let mut out = Vec::new();
        if be32(dir, 128) & EXHASH == 0 {
            parse_dirents(&dir[DINODE..], &mut out)?;
            return Ok(out);
        }
        let mut table = Vec::new();
        // The table has at most 2^17 pointers.
        self.copy_data(dir, 8 << 17, &mut table)?;
        let mut seen = BTreeSet::new();
        for slot in table.chunks_exact(8) {
            // Several slots share a leaf, and a full leaf chains to more.
            let mut at = be64(slot, 0);
            while at != 0 && seen.insert(at) {
                let leaf = self.typed(at, TYPE_LEAF)?;
                parse_dirents(&leaf[LEAF..], &mut out)?;
                at = be64(&leaf, 32);
            }
        }
        Ok(out)
    }
}

fn posix(at: u64, inode: &[u8]) -> Posix {
    Posix {
        location: at,
        mode: be32(inode, 40),
        uid: be32(inode, 44),
        gid: be32(inode, 48),
        size: be64(inode, 56),
        mtime: be64(inode, 80),
    }
}

fn parse_dirents(area: &[u8], out: &mut Vec<(String, u64)>) -> Result<(), FilesystemError> {
    let mut at = 0;
    while at + DIRENT <= area.len() {
        let rec_len = usize::from(be16(area, at + 20));
        let name_len = usize::from(be16(area, at + 22));
        if rec_len < DIRENT || at + rec_len > area.len() {
            return Err(bad("a directory record is damaged"));
        }
        let live = be64(area, at) != 0 && be64(area, at + 8) != 0;
        if live && DIRENT + name_len <= rec_len {
            let name = &area[at + DIRENT..at + DIRENT + name_len];
            if name != b"." && name != b".." {
                let name = String::from_utf8_lossy(name).into_owned();
                out.push((name, be64(area, at + 8)));
            }
        }
        at += rec_len;
    }
    Ok(())
}

impl<R: Read + Seek + Send> Filesystem for Gfs2Filesystem<R> {
    fn root(&mut self) -> Result<FileEntry, FilesystemError> {
        Ok(FileEntry::new_directory("/".into(), "/".into(), self.root))
    }

    fn list_directory(&mut self, entry: &FileEntry) -> Result<Vec<FileEntry>, FilesystemError> {
        let dir = self.dinode(entry.location)?;
        if !posix(0, &dir).is_dir() {
            return Err(wrong_kind(entry, "directory"));
        }
        let mut names = self.names(&dir)?;
        names.sort();
        let mut out = Vec::new();
        for (name, at) in names {
            out.push(match self.child(at) {
                Ok((attrs, target)) => attrs.entry(name, &entry.path, target),
                Err(_) => unreadable(name, &entry.path, at),
            });
        }
        Ok(out)
    }

    fn read_file(
        &mut self,
        entry: &FileEntry,
        max_bytes: usize,
    ) -> Result<Vec<u8>, FilesystemError> {
        let inode = self.dinode(entry.location)?;
        let mut out = Vec::new();
        self.copy_data(&inode, max_bytes as u64, &mut out)?;
        Ok(out)
    }

    fn write_file_to(
        &mut self,
        entry: &FileEntry,
        writer: &mut dyn Write,
    ) -> Result<u64, FilesystemError> {
        let inode = self.dinode(entry.location)?;
        if posix(0, &inode).is_dir() {
            return Err(wrong_kind(entry, "file"));
        }
        self.copy_data(&inode, u64::MAX, writer)
    }

    fn volume_label(&self) -> Option<&str> {
        self.label.as_deref()
    }

    fn fs_type(&self) -> &str {
        "GFS2"
    }

    fn total_size(&self) -> u64 {
        self.blocks.count * self.blocks.size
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

    fn open() -> Gfs2Filesystem<Cursor<Vec<u8>>> {
        let img = fixture("gfs2/gfs2.img.zst");
        assert!(looks_like_gfs2(&mut Cursor::new(&img), 0));
        Gfs2Filesystem::open(Cursor::new(img), 0).unwrap()
    }

    #[test]
    fn a_volume_the_kernel_wrote_reads_back() {
        let mut fs = open();
        assert!(fs.used_size() < fs.total_size() && fs.total_size() <= 64 << 20);
        check_vm_tree(&mut fs);
    }

    #[test]
    fn a_damaged_inode_does_not_hide_its_neighbours() {
        let mut img = fixture("gfs2/gfs2.img.zst");
        let mut fs = open();
        let root = fs.root().unwrap();
        let count = fs.list_directory(&root).unwrap().len();
        let at = find(&mut fs, "hello.txt").location;
        img[(at * fs.blocks.size) as usize] ^= 1;
        let mut fs = Gfs2Filesystem::open(Cursor::new(img), 0).unwrap();
        let list = fs.list_directory(&root).unwrap();
        assert_eq!(list.len(), count);
        let hello = list.iter().find(|e| e.name == "hello.txt").unwrap();
        assert_eq!(hello.special_type.as_deref(), Some("unreadable inode"));
        assert_eq!(find(&mut fs, "rand.bin").size, 12_345);
    }

    #[test]
    fn a_tall_tree_maps_a_sparse_file() {
        let mut fs = open();
        let at = find(&mut fs, "sparse.bin").location;
        let inode = fs.dinode(at).unwrap();
        for index in [5u64, 1500, 3000, 1_100_000] {
            let at = fs.block_at(&inode, index).unwrap();
            let mut buf = [0u8; 13];
            fs.blocks.data(at, &mut buf).unwrap();
            assert_eq!(buf[..], format!("at {index:09}\n").as_bytes()[..13]);
            assert_eq!(fs.block_at(&inode, index - 1).unwrap(), 0);
        }
    }
}
