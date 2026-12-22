//! EROFS, the read-only Linux filesystem of Android system images and container layers: read.
//!
//! Layout, from the kernel's `erofs_fs.h`; every field is little-endian:
//!
//! - Superblock at byte 1024: magic `0xE0F5E1E2`, block size as a shift, the root inode's `nid`,
//!   the inode metadata start block, build time, volume name and feature words.
//! - An inode lives at `meta_blkaddr * block_size + nid * 32`. Compact inodes are 32 bytes, extended
//!   ones 64 (bit 0 of `i_format`); bits 1-3 give the data layout. Inline xattrs follow the inode.
//! - Data layouts read here: flat-plain (whole blocks from `raw_blkaddr`) and flat-inline (whole blocks,
//!   then the tail stored right after the inode and its xattrs). Compressed and chunk-based inodes are
//!   refused per file: `mkfs.erofs` writes flat data unless `-z` or `--chunksize` is given.
//! - A directory's data is blocks of 12-byte dirents (`nid`, `nameoff`, type); the first `nameoff`
//!   divided by 12 is the dirent count, and each name runs to the next `nameoff` or a NUL.
//! - With the `mtime` compat feature, a compact inode's mtime is the build time plus its own offset.

use std::io::{Read, Seek, SeekFrom, Write};

use disk_core::entry::FileEntry;
use disk_core::filesystem::{Filesystem, FilesystemError};

pub const EROFS_MAGIC: u32 = 0xE0F5_E1E2;
const SUPER_AT: u64 = 1024;
const COMPAT_MTIME: u32 = 0x2;
/// 48-bit block addresses change the inode layout; refused at open rather than misread.
const INCOMPAT_48BIT: u32 = 0x80;
const LAYOUT_FLAT_PLAIN: u16 = 0;
const LAYOUT_FLAT_INLINE: u16 = 2;
const DIRENT: usize = 12;

const S_IFMT: u16 = 0o170000;
const S_IFDIR: u16 = 0o040000;
const S_IFREG: u16 = 0o100000;
const S_IFLNK: u16 = 0o120000;
const S_IFCHR: u16 = 0o020000;
const S_IFBLK: u16 = 0o060000;
const S_IFIFO: u16 = 0o010000;

#[derive(Debug, Clone, Copy)]
struct Inode {
    /// Where the inode starts in the image.
    at: u64,
    /// Inode plus inline xattrs: where an inline tail starts.
    meta_len: u64,
    layout: u16,
    mode: u16,
    size: u64,
    raw_blkaddr: u32,
    uid: u32,
    gid: u32,
    mtime: u64,
}

/// Whether an EROFS superblock sits at `offset + 1024`.
pub fn looks_like_erofs<R: Read + Seek>(reader: &mut R, offset: u64) -> bool {
    let mut sb = [0u8; 16];
    let ok = reader.seek(SeekFrom::Start(offset + SUPER_AT)).is_ok()
        && reader.read_exact(&mut sb).is_ok()
        && u32::from_le_bytes([sb[0], sb[1], sb[2], sb[3]]) == EROFS_MAGIC
        && (9..=16).contains(&sb[12]);
    let _ = reader.seek(SeekFrom::Start(offset));
    ok
}

pub struct ErofsFilesystem<R> {
    reader: R,
    partition_offset: u64,
    block: u64,
    meta_at: u64,
    root_nid: u64,
    blocks: u64,
    build_time: u64,
    compat: u32,
    label: Option<String>,
}

impl<R: Read + Seek> ErofsFilesystem<R> {
    pub fn open(mut reader: R, partition_offset: u64) -> Result<Self, FilesystemError> {
        let mut sb = [0u8; 128];
        reader.seek(SeekFrom::Start(partition_offset + SUPER_AT))?;
        reader.read_exact(&mut sb)?;
        let u32_at = |o: usize| u32::from_le_bytes([sb[o], sb[o + 1], sb[o + 2], sb[o + 3]]);
        if u32_at(0) != EROFS_MAGIC {
            return Err(FilesystemError::Parse("no EROFS superblock".into()));
        }
        if !(9..=16).contains(&sb[12]) {
            return Err(FilesystemError::Parse(format!(
                "EROFS block size 2^{} is out of range",
                sb[12]
            )));
        }
        let incompat = u32_at(80);
        if incompat & INCOMPAT_48BIT != 0 {
            return Err(FilesystemError::Unsupported(
                "EROFS with 48-bit block addresses".into(),
            ));
        }
        let block = 1u64 << sb[12];
        let name = &sb[64..80];
        let label =
            String::from_utf8_lossy(&name[..name.iter().position(|&b| b == 0).unwrap_or(16)])
                .trim()
                .to_string();
        Ok(Self {
            reader,
            partition_offset,
            block,
            meta_at: u64::from(u32_at(40)) * block,
            root_nid: u64::from(u16::from_le_bytes([sb[14], sb[15]])),
            blocks: u64::from(u32_at(36)),
            build_time: u64::from_le_bytes(sb[24..32].try_into().unwrap()),
            compat: u32_at(8),
            label: (!label.is_empty()).then_some(label),
        })
    }

    fn read_at(&mut self, at: u64, buf: &mut [u8]) -> Result<(), FilesystemError> {
        self.reader
            .seek(SeekFrom::Start(self.partition_offset + at))?;
        self.reader.read_exact(buf)?;
        Ok(())
    }

    fn inode(&mut self, nid: u64) -> Result<Inode, FilesystemError> {
        let at = self.meta_at + nid * 32;
        let mut b = [0u8; 64];
        self.read_at(at, &mut b[..32])?;
        let u16_at = |b: &[u8], o: usize| u16::from_le_bytes([b[o], b[o + 1]]);
        let u32_at = |b: &[u8], o: usize| u32::from_le_bytes([b[o], b[o + 1], b[o + 2], b[o + 3]]);
        let format = u16_at(&b, 0);
        let xattr_icount = u64::from(u16_at(&b, 2));
        let extended = format & 1 != 0;
        let xattr_len = if xattr_icount == 0 {
            0
        } else {
            12 + (xattr_icount - 1) * 4
        };
        let layout = (format >> 1) & 7;
        let mode = u16_at(&b, 4);
        let ino = if extended {
            self.read_at(at + 32, &mut b[32..64])?;
            Inode {
                at,
                meta_len: 64 + xattr_len,
                layout,
                mode,
                size: u64::from_le_bytes(b[8..16].try_into().unwrap()),
                raw_blkaddr: u32_at(&b, 16),
                uid: u32_at(&b, 24),
                gid: u32_at(&b, 28),
                mtime: u64::from_le_bytes(b[32..40].try_into().unwrap()),
            }
        } else {
            let mtime = if self.compat & COMPAT_MTIME != 0 {
                self.build_time + u64::from(u32_at(&b, 12))
            } else {
                self.build_time
            };
            Inode {
                at,
                meta_len: 32 + xattr_len,
                layout,
                mode,
                size: u64::from(u32_at(&b, 8)),
                raw_blkaddr: u32_at(&b, 16),
                uid: u32::from(u16_at(&b, 24)),
                gid: u32::from(u16_at(&b, 26)),
                mtime,
            }
        };
        Ok(ino)
    }

    /// Stream up to `limit` bytes of a flat inode's data: whole blocks, then any inline tail.
    fn copy_data(
        &mut self,
        ino: &Inode,
        limit: u64,
        out: &mut dyn Write,
    ) -> Result<u64, FilesystemError> {
        let size = ino.size.min(limit);
        let (block_bytes, tail_at) = match ino.layout {
            LAYOUT_FLAT_PLAIN => (ino.size, None),
            LAYOUT_FLAT_INLINE => {
                let whole = ino.size / self.block * self.block;
                (whole, (ino.size > whole).then_some(ino.at + ino.meta_len))
            }
            1 | 3 => return Err(FilesystemError::Unsupported("EROFS compressed file".into())),
            4 => {
                return Err(FilesystemError::Unsupported(
                    "EROFS chunk-based file".into(),
                ))
            }
            other => {
                return Err(FilesystemError::InvalidData(format!(
                    "EROFS data layout {other} is unknown"
                )))
            }
        };
        let mut done = 0u64;
        let from_blocks = block_bytes.min(size);
        if from_blocks > 0 {
            self.reader.seek(SeekFrom::Start(
                self.partition_offset + u64::from(ino.raw_blkaddr) * self.block,
            ))?;
            done += std::io::copy(&mut (&mut self.reader).take(from_blocks), out)?;
            if done != from_blocks {
                return Err(FilesystemError::InvalidData(
                    "EROFS file data runs past the image".into(),
                ));
            }
        }
        if let Some(at) = tail_at {
            let tail = size - done;
            if tail > 0 {
                self.reader
                    .seek(SeekFrom::Start(self.partition_offset + at))?;
                done += std::io::copy(&mut (&mut self.reader).take(tail), out)?;
            }
        }
        Ok(done)
    }

    fn entry_for(
        &mut self,
        name: String,
        path: String,
        nid: u64,
    ) -> Result<FileEntry, FilesystemError> {
        let ino = self.inode(nid)?;
        let mut fe = match ino.mode & S_IFMT {
            S_IFDIR => FileEntry::new_directory(name, path, nid),
            S_IFREG => FileEntry::new_file(name, path, ino.size, nid),
            S_IFLNK => {
                let mut target = Vec::new();
                self.copy_data(&ino, 4096, &mut target)?;
                let target = String::from_utf8_lossy(&target).into_owned();
                FileEntry::new_symlink(name, path, ino.size, nid, target)
            }
            kind => {
                let what = match kind {
                    S_IFCHR => "char device",
                    S_IFBLK => "block device",
                    S_IFIFO => "fifo",
                    _ => "socket",
                };
                FileEntry::new_special(name, path, nid, what.into())
            }
        };
        fe.mode = Some(u32::from(ino.mode));
        fe.uid = Some(ino.uid);
        fe.gid = Some(ino.gid);
        fe.modified_unix = Some(ino.mtime);
        Ok(fe)
    }
}

/// The `(name, nid)` pairs in one directory block of `len` valid bytes.
fn parse_dir_block(block: &[u8], out: &mut Vec<(String, u64)>) -> Result<(), FilesystemError> {
    if block.len() < DIRENT {
        return Ok(());
    }
    let first_nameoff = u16::from_le_bytes([block[8], block[9]]) as usize;
    if first_nameoff < DIRENT || first_nameoff % DIRENT != 0 || first_nameoff > block.len() {
        return Err(FilesystemError::InvalidData(
            "EROFS directory block is malformed".into(),
        ));
    }
    let count = first_nameoff / DIRENT;
    for i in 0..count {
        let d = &block[i * DIRENT..(i + 1) * DIRENT];
        let nid = u64::from_le_bytes(d[0..8].try_into().unwrap());
        let start = u16::from_le_bytes([d[8], d[9]]) as usize;
        let end = if i + 1 < count {
            u16::from_le_bytes([block[(i + 1) * DIRENT + 8], block[(i + 1) * DIRENT + 9]]) as usize
        } else {
            block.len()
        };
        if start > end || end > block.len() {
            return Err(FilesystemError::InvalidData(
                "EROFS directory name runs past its block".into(),
            ));
        }
        let raw = &block[start..end];
        let raw = &raw[..raw.iter().position(|&b| b == 0).unwrap_or(raw.len())];
        let name = String::from_utf8_lossy(raw).into_owned();
        if name != "." && name != ".." {
            out.push((name, nid));
        }
    }
    Ok(())
}

impl<R: Read + Seek + Send> Filesystem for ErofsFilesystem<R> {
    fn root(&mut self) -> Result<FileEntry, FilesystemError> {
        Ok(FileEntry::new_directory(
            "/".into(),
            "/".into(),
            self.root_nid,
        ))
    }

    fn list_directory(&mut self, entry: &FileEntry) -> Result<Vec<FileEntry>, FilesystemError> {
        let dir = self.inode(entry.location)?;
        if dir.mode & S_IFMT != S_IFDIR {
            return Err(FilesystemError::InvalidData(format!(
                "{} is not a directory",
                entry.path
            )));
        }
        let mut data = Vec::new();
        self.copy_data(&dir, u64::MAX, &mut data)?;
        let mut kids = Vec::new();
        for block in data.chunks(self.block as usize) {
            parse_dir_block(block, &mut kids)?;
        }
        let base = entry.path.trim_end_matches('/').to_string();
        let mut out = Vec::with_capacity(kids.len());
        for (name, nid) in kids {
            let path = format!("{base}/{name}");
            out.push(self.entry_for(name, path, nid)?);
        }
        Ok(out)
    }

    fn read_file(
        &mut self,
        entry: &FileEntry,
        max_bytes: usize,
    ) -> Result<Vec<u8>, FilesystemError> {
        let ino = self.inode(entry.location)?;
        let mut out = Vec::new();
        self.copy_data(&ino, max_bytes as u64, &mut out)?;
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
        let ino = self.inode(entry.location)?;
        self.copy_data(&ino, u64::MAX, writer)
    }

    fn volume_label(&self) -> Option<&str> {
        self.label.as_deref()
    }

    fn fs_type(&self) -> &str {
        "EROFS"
    }

    fn total_size(&self) -> u64 {
        self.blocks * self.block
    }

    fn used_size(&self) -> u64 {
        self.blocks * self.block
    }

    fn allocation_unit(&self) -> Option<u64> {
        Some(self.block)
    }
}

#[cfg(test)]
mod tests {
    use super::*;
    use std::io::Cursor;

    /// Made by erofs-utils `mkfs.erofs -L RBEROFS` from one tree; see `tests/fixtures/erofs`.
    fn fixture(name: &str) -> Vec<u8> {
        let path = format!(
            "{}/../../tests/fixtures/erofs/{name}.erofs.zst",
            env!("CARGO_MANIFEST_DIR")
        );
        crate::zstd_compat::decode_capped(&std::fs::read(path).unwrap(), 1 << 20).unwrap()
    }

    fn crc(data: &[u8]) -> u32 {
        let mut c = flate2::Crc::new();
        c.update(data);
        c.sum()
    }

    fn find(fs: &mut ErofsFilesystem<Cursor<Vec<u8>>>, path: &str) -> FileEntry {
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
    fn inline_and_block_layouts_read_back_the_tree() {
        for name in ["plain", "blocks"] {
            let img = fixture(name);
            assert!(looks_like_erofs(&mut Cursor::new(&img), 0), "{name}");
            let mut fs = ErofsFilesystem::open(Cursor::new(img), 0).unwrap();
            assert_eq!(fs.volume_label(), Some("RBEROFS"));
            for (path, len, want) in [
                ("hello.txt", 12, 0xd301_458c),
                ("rand.bin", 10_000, 0x553a_1434),
                ("exact.bin", 4096, 0xa291_2082),
                ("sub/text.txt", 30_000, 0x5320_eca6),
                ("sub/deeper/leaf.txt", 5, 0x279e_b882),
                ("empty.bin", 0, 0),
            ] {
                let e = find(&mut fs, path);
                let data = fs.read_file(&e, usize::MAX).unwrap();
                assert_eq!((data.len(), crc(&data)), (len, want), "{name}:{path}");
            }
            assert_eq!(
                find(&mut fs, "link-to-text").symlink_target.as_deref(),
                Some("sub/text.txt")
            );
            assert_eq!(
                find(&mut fs, "long-link").symlink_target.unwrap(),
                "z".repeat(3000)
            );
            let hello = find(&mut fs, "hello.txt");
            assert_eq!(hello.mode, Some(0o100640));
            assert_eq!(hello.modified_unix, Some(981_173_106), "{name}");
            let sub = find(&mut fs, "sub");
            let many = fs.list_directory(&sub).unwrap();
            assert_eq!(
                many.iter()
                    .filter(|e| e.name.starts_with("many_entries_name_"))
                    .count(),
                300
            );
            let empty = find(&mut fs, "emptydir");
            assert!(fs.list_directory(&empty).unwrap().is_empty());
        }
    }

    #[test]
    fn compressed_files_are_refused_but_the_tree_lists() {
        let mut fs = ErofsFilesystem::open(Cursor::new(fixture("lz4")), 0).unwrap();
        let text = find(&mut fs, "sub/text.txt");
        assert!(matches!(
            fs.read_file(&text, usize::MAX),
            Err(FilesystemError::Unsupported(_))
        ));
    }
}
