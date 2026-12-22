//! UnixWare / SCO boot filesystem (BFS), the small flat volume `/stand` lives on: read.
//!
//! Not the BeOS filesystem of the same name ([`crate::bfs`]). All fields are little-endian:
//!
//! - Block 0, the superblock: magic 1BADFACEh, the first data byte, the last byte of the volume, four
//!   words used while compacting, then a 6-byte filesystem name and a 6-byte volume name.
//! - From byte 512, 64-byte inodes up to the first data byte, numbered from 2 (the root directory):
//!   number, first block, last block, offset of the last byte, type (1 file, 2 directory), then the
//!   usual mode, owner, group, link count and times. A free inode has number 0.
//! - A file is one contiguous run of 512-byte blocks and an empty one has first block 0. The only
//!   directory is the root: 16-byte entries of an inode number and a 14-byte name.

use std::io::{Read, Seek, SeekFrom, Write};

use disk_core::entry::FileEntry;
use disk_core::filesystem::{Filesystem, FilesystemError};
use disk_core::unix_common::inode::format_unix_timestamp;

use crate::unix_common::block_reader::{copy_exact, unreadable};

const MAGIC: u32 = 0x1BAD_FACE;
const BLOCK: u64 = 512;
const INODE: u64 = 64;
const ROOT: u64 = 2;
const ENTRY: usize = 16;
/// Linux and UnixWare both stop at 512 files.
const MAX_INODES: u64 = 4096;

fn le32(b: &[u8], o: usize) -> u32 {
    u32::from_le_bytes([b[o], b[o + 1], b[o + 2], b[o + 3]])
}

/// The superblock's first data byte and last byte, when they describe a volume.
fn bounds(sb: &[u8]) -> Option<(u64, u64)> {
    let (start, end) = (u64::from(le32(sb, 4)), u64::from(le32(sb, 8)));
    let inodes = start.checked_sub(BLOCK)? / INODE;
    let ok = le32(sb, 0) == MAGIC && (1..=MAX_INODES).contains(&inodes) && end > start;
    ok.then_some((start, end))
}

/// Whether a BFS superblock sits at `offset`.
pub fn looks_like_uwbfs<R: Read + Seek>(reader: &mut R, offset: u64) -> bool {
    let mut sb = [0u8; 12];
    let ok = reader.seek(SeekFrom::Start(offset)).is_ok()
        && reader.read_exact(&mut sb).is_ok()
        && bounds(&sb).is_some();
    let _ = reader.seek(SeekFrom::Start(offset));
    ok
}

struct Inode {
    first: u64,
    size: u64,
    kind: u32,
    mode: u32,
    uid: u32,
    gid: u32,
    mtime: u32,
}

pub struct UwbfsFilesystem<R> {
    reader: R,
    partition_offset: u64,
    data_start: u64,
    size: u64,
    label: Option<String>,
}

impl<R: Read + Seek> UwbfsFilesystem<R> {
    pub fn open(mut reader: R, partition_offset: u64) -> Result<Self, FilesystemError> {
        let mut sb = [0u8; 40];
        reader.seek(SeekFrom::Start(partition_offset))?;
        reader.read_exact(&mut sb)?;
        let (data_start, end) = bounds(&sb)
            .ok_or_else(|| FilesystemError::Parse("no UnixWare BFS superblock".into()))?;
        let text = |b: &[u8]| {
            let end = b.iter().position(|&c| c == 0).unwrap_or(b.len());
            String::from_utf8_lossy(&b[..end]).trim().to_string()
        };
        let (name, volume) = (text(&sb[28..34]), text(&sb[34..40]));
        let label = if volume.is_empty() { name } else { volume };
        Ok(Self {
            reader,
            partition_offset,
            data_start,
            size: end + 1,
            label: (!label.is_empty()).then_some(label),
        })
    }

    fn inode_count(&self) -> u64 {
        (self.data_start - BLOCK) / INODE
    }

    /// The inode numbered `ino`, or `None` for a free one.
    fn inode(&mut self, ino: u64) -> Result<Option<Inode>, FilesystemError> {
        if ino < ROOT || ino - ROOT >= self.inode_count() {
            return Err(FilesystemError::InvalidData(format!(
                "BFS inode {ino} is out of range"
            )));
        }
        let at = self.partition_offset + BLOCK + (ino - ROOT) * INODE;
        let mut raw = [0u8; INODE as usize];
        self.reader.seek(SeekFrom::Start(at))?;
        self.reader.read_exact(&mut raw)?;
        if u64::from(u16::from_le_bytes([raw[0], raw[1]])) != ino {
            return Ok(None);
        }
        let first = u64::from(le32(&raw, 4)) * BLOCK;
        // The size is where the last byte is; an empty file has no blocks.
        let end = u64::from(le32(&raw, 12)) + 1;
        let size = if first == 0 {
            0
        } else if first < self.data_start || end < first || end > self.size {
            return Err(FilesystemError::InvalidData(format!(
                "BFS inode {ino} has bad extents"
            )));
        } else {
            end - first
        };
        Ok(Some(Inode {
            first,
            size,
            kind: le32(&raw, 16),
            mode: le32(&raw, 20),
            uid: le32(&raw, 24),
            gid: le32(&raw, 28),
            mtime: le32(&raw, 40),
        }))
    }

    fn used_inode(&mut self, ino: u64) -> Result<Inode, FilesystemError> {
        self.inode(ino)?
            .ok_or_else(|| FilesystemError::InvalidData(format!("BFS inode {ino} is free")))
    }

    fn copy(
        &mut self,
        node: &Inode,
        limit: u64,
        out: &mut dyn Write,
    ) -> Result<u64, FilesystemError> {
        let at = self.partition_offset + node.first;
        self.reader.seek(SeekFrom::Start(at))?;
        let len = node.size.min(limit);
        copy_exact(&mut self.reader, len, out)
    }
}

impl<R: Read + Seek + Send> Filesystem for UwbfsFilesystem<R> {
    fn root(&mut self) -> Result<FileEntry, FilesystemError> {
        Ok(FileEntry::new_directory("/".into(), "/".into(), ROOT))
    }

    fn list_directory(&mut self, entry: &FileEntry) -> Result<Vec<FileEntry>, FilesystemError> {
        let dir = self.used_inode(entry.location)?;
        if dir.kind != 2 {
            return Err(FilesystemError::InvalidData(format!(
                "{} is not a directory",
                entry.path
            )));
        }
        let mut raw = Vec::new();
        self.copy(&dir, MAX_INODES * ENTRY as u64, &mut raw)?;
        let mut out = Vec::new();
        for e in raw.chunks_exact(ENTRY) {
            let ino = u64::from(u16::from_le_bytes([e[0], e[1]]));
            let len = e[2..].iter().position(|&b| b == 0).unwrap_or(ENTRY - 2);
            let name = String::from_utf8_lossy(&e[2..2 + len]).into_owned();
            if ino == 0 || name.is_empty() || name == "." || name == ".." {
                continue;
            }
            let Ok(node) = self.used_inode(ino) else {
                out.push(unreadable(name, "/", ino));
                continue;
            };
            let path = format!("/{name}");
            let mut fe = FileEntry::new_file(name, path, node.size, ino);
            fe.mode = Some(node.mode);
            fe.uid = Some(node.uid);
            fe.gid = Some(node.gid);
            fe.modified = Some(format_unix_timestamp(node.mtime.into()));
            out.push(fe);
        }
        Ok(out)
    }

    fn read_file(
        &mut self,
        entry: &FileEntry,
        max_bytes: usize,
    ) -> Result<Vec<u8>, FilesystemError> {
        let node = self.used_inode(entry.location)?;
        let mut out = Vec::new();
        self.copy(&node, max_bytes as u64, &mut out)?;
        Ok(out)
    }

    fn write_file_to(
        &mut self,
        entry: &FileEntry,
        writer: &mut dyn Write,
    ) -> Result<u64, FilesystemError> {
        let node = self.used_inode(entry.location)?;
        self.copy(&node, u64::MAX, writer)
    }

    fn volume_label(&self) -> Option<&str> {
        self.label.as_deref()
    }

    fn fs_type(&self) -> &str {
        "UnixWare BFS"
    }

    fn total_size(&self) -> u64 {
        self.size
    }

    fn used_size(&self) -> u64 {
        self.size
    }

    fn last_data_byte(&mut self) -> Result<u64, FilesystemError> {
        let mut last = self.data_start;
        for ino in ROOT..ROOT + self.inode_count() {
            match self.inode(ino) {
                Ok(Some(node)) => last = last.max(node.first + node.size),
                Ok(None) => {}
                // Nothing says how far a damaged file reaches.
                Err(_) => return Ok(self.size),
            }
        }
        Ok(last.div_ceil(BLOCK) * BLOCK)
    }
}

#[cfg(test)]
mod tests {
    use super::*;
    use std::io::Cursor;

    /// Formatted by util-linux and filled by the Linux driver; see its README.
    fn fixture() -> Vec<u8> {
        let path = format!(
            "{}/../../tests/fixtures/uwbfs/uwbfs.img.zst",
            env!("CARGO_MANIFEST_DIR")
        );
        zstd::decode_all(&std::fs::read(path).unwrap()[..]).unwrap()
    }

    #[test]
    fn linux_written_volume_reads_back() {
        let mut img = vec![0u8; 1024];
        img.extend(fixture());
        assert!(looks_like_uwbfs(&mut Cursor::new(&img), 1024));
        assert!(!looks_like_uwbfs(&mut Cursor::new(&img), 0));
        let mut fs = UwbfsFilesystem::open(Cursor::new(img), 1024).unwrap();
        assert_eq!(fs.volume_label(), Some("RBVOL"));
        let root = fs.root().unwrap();
        let list = fs.list_directory(&root).unwrap();
        let mut names: Vec<(&str, u64)> = list.iter().map(|e| (e.name.as_str(), e.size)).collect();
        names.sort_unstable();
        // The deleted file is gone, and its hole in the directory is skipped.
        let want = [
            ("boot", 6),
            ("empty", 0),
            ("two.blocks", 1024),
            ("unix", 133_890),
        ];
        assert_eq!(names, want);
        let text: String = (0..5000)
            .map(|i| format!("line {i} of the text file\n"))
            .collect();
        for e in &list {
            let data = fs.read_file(e, usize::MAX).unwrap();
            match e.name.as_str() {
                "boot" => {
                    assert_eq!(data, b"hello\n");
                    assert_eq!((e.uid, e.gid, e.mode), (Some(5), Some(7), Some(0o100_644)));
                }
                "unix" => assert!(data == text.as_bytes()),
                "two.blocks" => assert!(data == text.as_bytes()[..1024]),
                _ => assert!(data.is_empty()),
            }
        }
    }

    #[test]
    fn a_cut_off_image_or_a_damaged_file_says_so() {
        let img = fixture();
        let mut fs = UwbfsFilesystem::open(Cursor::new(img.clone()), 0).unwrap();
        let root = fs.root().unwrap();
        let list = fs.list_directory(&root).unwrap();
        let unix = list.iter().find(|e| e.name == "unix").unwrap();
        let end = (fs.used_inode(unix.location).unwrap().first + 1000) as usize;
        let mut cut = UwbfsFilesystem::open(Cursor::new(img[..end].to_vec()), 0).unwrap();
        assert!(cut.read_file(unix, usize::MAX).is_err());
        let mut broken = img;
        let at = (BLOCK + (unix.location - ROOT) * INODE) as usize;
        broken[at + 12..at + 16].copy_from_slice(&0x7FFF_FFFFu32.to_le_bytes());
        let mut fs = UwbfsFilesystem::open(Cursor::new(broken), 0).unwrap();
        assert_eq!(fs.list_directory(&root).unwrap().len(), list.len());
    }

    #[test]
    fn damaged_extents_are_an_error() {
        let mut img = fixture();
        // The root directory's last byte, past the end of the volume.
        img[524..528].copy_from_slice(&0x7FFF_FFFFu32.to_le_bytes());
        let mut fs = UwbfsFilesystem::open(Cursor::new(img), 0).unwrap();
        let root = fs.root().unwrap();
        assert!(fs.list_directory(&root).is_err());
    }
}
