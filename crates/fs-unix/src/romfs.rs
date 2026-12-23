//! Linux romfs (`-rom1fs-`), the tiny uncompressed read-only filesystem of boot ROMs and initrds: read.
//!
//! Layout, from the kernel's `Documentation/filesystems/romfs.rst`; every field is big-endian:
//!
//! - Volume header: `-rom1fs-`, the image size, a checksum making the first 512 bytes (or the whole
//!   image if shorter) sum to zero as `u32` words, then the volume name, NUL-terminated and padded to
//!   16 bytes. The root directory's first entry follows.
//! - File header, 16-byte aligned: `next` (the next entry in the same directory; its low 4 bits are
//!   the type and an executable flag), `spec.info`, `size`, a checksum, then the NUL-terminated name
//!   padded to 16 bytes, then the data, also starting on a 16-byte boundary.
//! - `spec.info` is a directory's first entry, a hard link's target header, or a device's numbers.
//!   Builders write `.` and `..` into every directory as entries; this reader leaves them out.

use std::io::{Read, Seek, SeekFrom, Write};

use disk_core::entry::FileEntry;
use disk_core::filesystem::{Filesystem, FilesystemError};

use crate::unix_common::block_reader::{copy_exact, unreadable};

pub const ROMFS_MAGIC: &[u8; 8] = b"-rom1fs-";
const HEADER: u64 = 16;
/// Location of the root, whose entries start right after the volume header.
const ROOT: u64 = u64::MAX;
/// Hard-link chains longer than this are treated as a loop.
const MAX_LINK_HOPS: usize = 16;

const T_HARDLINK: u32 = 0;
const T_DIR: u32 = 1;
const T_FILE: u32 = 2;
const T_SYMLINK: u32 = 3;
const T_BLKDEV: u32 = 4;
const T_CHRDEV: u32 = 5;
const T_SOCKET: u32 = 6;

#[derive(Debug, Clone)]
struct Header {
    at: u64,
    next: u64,
    kind: u32,
    exec: bool,
    info: u32,
    size: u32,
    name: String,
    data: u64,
}

/// Whether a romfs volume header sits at `offset`.
pub fn looks_like_romfs<R: Read + Seek>(reader: &mut R, offset: u64) -> bool {
    let mut head = [0u8; 16];
    let ok = reader.seek(SeekFrom::Start(offset)).is_ok()
        && reader.read_exact(&mut head).is_ok()
        && &head[..8] == ROMFS_MAGIC
        && u32::from_be_bytes([head[8], head[9], head[10], head[11]]) >= 32;
    let _ = reader.seek(SeekFrom::Start(offset));
    ok
}

fn pad16(n: u64) -> u64 {
    n.div_ceil(HEADER) * HEADER
}

pub struct RomfsFilesystem<R> {
    reader: R,
    partition_offset: u64,
    size: u64,
    label: Option<String>,
    first_entry: u64,
}

impl<R: Read + Seek> RomfsFilesystem<R> {
    pub fn open(mut reader: R, partition_offset: u64) -> Result<Self, FilesystemError> {
        reader.seek(SeekFrom::Start(partition_offset))?;
        let mut head = vec![0u8; 512];
        let mut got = 0;
        while got < head.len() {
            match reader.read(&mut head[got..])? {
                0 => break,
                n => got += n,
            }
        }
        head.truncate(got);
        if head.len() < 32 || &head[..8] != ROMFS_MAGIC {
            return Err(FilesystemError::Parse("no romfs volume header".into()));
        }
        let size = u64::from(u32::from_be_bytes([head[8], head[9], head[10], head[11]]));
        let summed = (size.min(512) as usize).min(head.len()) & !3;
        let sum = head[..summed].chunks(4).fold(0u32, |s, w| {
            s.wrapping_add(u32::from_be_bytes([w[0], w[1], w[2], w[3]]))
        });
        if sum != 0 {
            return Err(FilesystemError::InvalidData(
                "romfs volume header checksum is wrong".into(),
            ));
        }
        let name_end = head[16..]
            .iter()
            .position(|&b| b == 0)
            .map(|p| 16 + p)
            .unwrap_or(head.len());
        let label = String::from_utf8_lossy(&head[16..name_end])
            .trim()
            .to_string();
        let first_entry = pad16(name_end as u64 + 1);
        Ok(Self {
            reader,
            partition_offset,
            size,
            label: (!label.is_empty()).then_some(label),
            first_entry,
        })
    }

    fn header(&mut self, at: u64) -> Result<Header, FilesystemError> {
        if at < self.first_entry || at % HEADER != 0 || at + HEADER > self.size {
            return Err(FilesystemError::InvalidData(format!(
                "romfs header offset {at:#x} is out of range"
            )));
        }
        self.reader
            .seek(SeekFrom::Start(self.partition_offset + at))?;
        let mut fixed = [0u8; 16];
        self.reader.read_exact(&mut fixed)?;
        let word =
            |o: usize| u32::from_be_bytes([fixed[o], fixed[o + 1], fixed[o + 2], fixed[o + 3]]);
        let next = word(0);
        let mut name = Vec::new();
        let mut chunk = [0u8; 16];
        loop {
            self.reader.read_exact(&mut chunk)?;
            match chunk.iter().position(|&b| b == 0) {
                Some(p) => {
                    name.extend_from_slice(&chunk[..p]);
                    break;
                }
                None => name.extend_from_slice(&chunk),
            }
            if name.len() > 4096 {
                return Err(FilesystemError::InvalidData(
                    "romfs file name has no end".into(),
                ));
            }
        }
        let data = at + HEADER + pad16(name.len() as u64 + 1);
        Ok(Header {
            at,
            next: u64::from(next & !15),
            kind: next & 7,
            exec: next & 8 != 0,
            info: word(4),
            size: word(8),
            name: String::from_utf8_lossy(&name).into_owned(),
            data,
        })
    }

    /// A hard link's target, followed until it is not a link itself.
    fn resolve(&mut self, mut h: Header) -> Result<Header, FilesystemError> {
        for _ in 0..MAX_LINK_HOPS {
            if h.kind != T_HARDLINK {
                return Ok(h);
            }
            let name = h.name.clone();
            h = self.header(u64::from(h.info))?;
            h.name = name;
        }
        Err(FilesystemError::InvalidData(
            "romfs hard links form a loop".into(),
        ))
    }

    /// A directory's entries, and where its chain breaks if it does.
    fn children(&mut self, first: u64) -> Result<(Vec<Header>, Option<u64>), FilesystemError> {
        let mut out = Vec::new();
        let mut at = first;
        let mut seen = 0usize;
        while at != 0 {
            let h = match self.header(at) {
                Err(_) if at != first => return Ok((out, Some(at))),
                found => found?,
            };
            at = h.next;
            seen += 1;
            if seen > 1_000_000 {
                return Err(FilesystemError::InvalidData(
                    "romfs directory chain loops".into(),
                ));
            }
            if h.name == "." || h.name == ".." {
                continue;
            }
            out.push(h);
        }
        Ok((out, None))
    }

    fn copy_data(
        &mut self,
        h: &Header,
        limit: u64,
        out: &mut dyn Write,
    ) -> Result<u64, FilesystemError> {
        let len = u64::from(h.size).min(limit);
        if h.data + u64::from(h.size) > self.size {
            return Err(FilesystemError::InvalidData(format!(
                "romfs file {} runs past the image",
                h.name
            )));
        }
        self.reader
            .seek(SeekFrom::Start(self.partition_offset + h.data))?;
        copy_exact(&mut self.reader, len, out)
    }

    fn entry_for(&mut self, link: Header, base: &str) -> Result<FileEntry, FilesystemError> {
        let name = link.name.clone();
        let path = format!("{base}/{name}");
        let h = self.resolve(link)?;
        let mut fe = match h.kind {
            T_DIR => FileEntry::new_directory(name, path, h.at),
            T_FILE => FileEntry::new_file(name, path, u64::from(h.size), h.at),
            T_SYMLINK => {
                let mut target = Vec::new();
                self.copy_data(&h, 4096, &mut target)?;
                let target = String::from_utf8_lossy(&target).into_owned();
                FileEntry::new_symlink(name, path, u64::from(h.size), h.at, target)
            }
            kind => {
                let what = match kind {
                    T_BLKDEV => "block device",
                    T_CHRDEV => "char device",
                    T_SOCKET => "socket",
                    _ => "fifo",
                };
                FileEntry::new_special(name, path, h.at, what.into())
            }
        };
        // romfs keeps no owners or permissions beyond the executable flag.
        fe.mode = Some(if h.kind == T_DIR || h.exec {
            0o755
        } else {
            0o644
        });
        Ok(fe)
    }
}

impl<R: Read + Seek + Send> Filesystem for RomfsFilesystem<R> {
    fn root(&mut self) -> Result<FileEntry, FilesystemError> {
        Ok(FileEntry::new_directory("/".into(), "/".into(), ROOT))
    }

    fn list_directory(&mut self, entry: &FileEntry) -> Result<Vec<FileEntry>, FilesystemError> {
        let first = if entry.location == ROOT {
            self.first_entry
        } else {
            let h = self.header(entry.location)?;
            if h.kind != T_DIR {
                return Err(FilesystemError::InvalidData(format!(
                    "{} is not a directory",
                    entry.path
                )));
            }
            u64::from(h.info)
        };
        let base = entry.path.trim_end_matches('/').to_string();
        let mut out = Vec::new();
        let (children, broken) = self.children(first)?;
        for h in children {
            let (name, at) = (h.name.clone(), h.at);
            let found = self.entry_for(h, &base);
            out.push(found.unwrap_or_else(|_| unreadable(name, &base, at)));
        }
        if let Some(at) = broken {
            out.push(unreadable(format!("entry-at-{at}"), &base, at));
        }
        Ok(out)
    }

    fn read_file(
        &mut self,
        entry: &FileEntry,
        max_bytes: usize,
    ) -> Result<Vec<u8>, FilesystemError> {
        let mut out = Vec::new();
        let h = self.header(entry.location)?;
        self.copy_data(&h, max_bytes as u64, &mut out)?;
        Ok(out)
    }

    fn write_file_to(
        &mut self,
        entry: &FileEntry,
        writer: &mut dyn Write,
    ) -> Result<u64, FilesystemError> {
        if entry.is_directory() {
            return Err(FilesystemError::InvalidData(format!(
                "{} is a directory",
                entry.path
            )));
        }
        let h = self.header(entry.location)?;
        self.copy_data(&h, u64::MAX, writer)
    }

    fn volume_label(&self) -> Option<&str> {
        self.label.as_deref()
    }

    fn fs_type(&self) -> &str {
        "romfs"
    }

    fn total_size(&self) -> u64 {
        self.size
    }

    fn used_size(&self) -> u64 {
        self.size
    }

    fn last_data_byte(&mut self) -> Result<u64, FilesystemError> {
        Ok(self.size)
    }
}

#[cfg(test)]
mod tests {
    use super::*;
    use std::io::Cursor;

    /// Made by `genromfs -V RBROMFS` from a tree with a hard link and a symlink.
    fn fixture() -> Vec<u8> {
        let path = format!(
            "{}/../../tests/fixtures/romfs/fs.romfs.zst",
            env!("CARGO_MANIFEST_DIR")
        );
        zstd::decode_all(&std::fs::read(path).unwrap()[..]).unwrap()
    }

    fn crc32(data: &[u8]) -> u32 {
        let mut crc = !0u32;
        for &b in data {
            crc ^= u32::from(b);
            for _ in 0..8 {
                crc = (crc >> 1) ^ (0xEDB8_8320 & (crc & 1).wrapping_neg());
            }
        }
        !crc
    }

    fn find(fs: &mut RomfsFilesystem<Cursor<Vec<u8>>>, path: &str) -> FileEntry {
        let mut dir = fs.root().unwrap();
        for part in path.split('/') {
            dir = fs
                .list_directory(&dir)
                .unwrap()
                .into_iter()
                .find(|e| e.name == part)
                .unwrap_or_else(|| panic!("{path}: no {part}"));
        }
        dir
    }

    #[test]
    fn genromfs_tree_reads_back() {
        let img = fixture();
        assert!(looks_like_romfs(&mut Cursor::new(&img), 0));
        let mut fs = RomfsFilesystem::open(Cursor::new(img), 0).unwrap();
        assert_eq!(fs.volume_label(), Some("RBROMFS"));
        for (path, len, want) in [
            ("hello.txt", 12, 0xffab_ec17),
            ("rand.bin", 12_345, 0x6c83_7d6d),
            ("sub/text.txt", 9000, 0x2c66_a877),
            ("sub/deeper/leaf.txt", 5, 0x279e_b882),
            ("hardlink.txt", 9000, 0x2c66_a877),
            ("empty.bin", 0, 0),
        ] {
            let e = find(&mut fs, path);
            let data = fs.read_file(&e, usize::MAX).unwrap();
            assert_eq!((data.len(), crc32(&data)), (len, want), "{path}");
        }
        assert_eq!(
            find(&mut fs, "link-to-text").symlink_target.as_deref(),
            Some("sub/text.txt")
        );
        assert_eq!(find(&mut fs, "hello.txt").mode, Some(0o755));
        let root = fs.root().unwrap();
        let names: Vec<String> = fs
            .list_directory(&root)
            .unwrap()
            .into_iter()
            .map(|e| e.name)
            .collect();
        assert!(!names.iter().any(|n| n == "." || n == ".."), "{names:?}");
        let empty = find(&mut fs, "emptydir");
        assert!(fs.list_directory(&empty).unwrap().is_empty());
    }

    #[test]
    fn a_cut_off_or_damaged_image_says_so() {
        let img = fixture();
        let mut fs = RomfsFilesystem::open(Cursor::new(img.clone()), 0).unwrap();
        let rand = find(&mut fs, "rand.bin");
        let data = fs.header(rand.location).unwrap().data as usize;
        let mut cut = RomfsFilesystem::open(Cursor::new(img[..data + 1000].to_vec()), 0).unwrap();
        assert!(cut.read_file(&rand, usize::MAX).is_err());
        // A hard link to nowhere is listed, and so is everything else.
        let root = fs.root().unwrap();
        let first = fs.first_entry;
        let (links, _) = fs.children(first).unwrap();
        let link = links
            .iter()
            .find(|h| h.kind == T_HARDLINK && h.name.contains("link"));
        let count = fs.list_directory(&root).unwrap().len();
        let mut broken = img;
        let at = link.unwrap().at as usize;
        broken[at + 4..at + 8].copy_from_slice(&u32::MAX.to_be_bytes());
        // Keep the first 512 bytes' sum at zero.
        broken[12..16].fill(0);
        let sum = broken[..512].chunks(4).fold(0u32, |s, w| {
            s.wrapping_add(u32::from_be_bytes(w.try_into().unwrap()))
        });
        broken[12..16].copy_from_slice(&sum.wrapping_neg().to_be_bytes());
        let mut fs = RomfsFilesystem::open(Cursor::new(broken), 0).unwrap();
        assert_eq!(fs.list_directory(&root).unwrap().len(), count);
    }

    #[test]
    fn a_bad_checksum_is_refused() {
        let mut img = fixture();
        img[20] ^= 1;
        assert!(RomfsFilesystem::open(Cursor::new(img), 0).is_err());
    }
}
