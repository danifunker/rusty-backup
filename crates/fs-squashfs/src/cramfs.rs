//! cramfs, the compressed read-only Linux filesystem (initrds, embedded and router firmware): read.
//!
//! Layout, from the on-disk format the Linux kernel documents in `cramfs_fs.h`:
//!
//! - A 64-byte superblock (magic `0x28CD3D45`, `"Compressed ROMFS"`) at byte 0, or at byte 512 when
//!   `mkfs.cramfs -p` left room for a boot loader, followed by the root inode. Offsets inside the image
//!   count from the start of the image, padding included.
//! - Every inode is 12 bytes of bit fields: mode:16 uid:16, size:24 gid:8, namelen:6 offset:26. Both
//!   the name length and the offset are in 4-byte units. Little-endian images pack each word from its
//!   low bits, big-endian (`mkfs.cramfs -N big`) images from its high bits.
//! - A directory's data is its entries back to back: an inode, then its NUL-padded name.
//! - A regular file or symlink's data is an array of `u32` block pointers, one per page, each the end
//!   of that page's zlib stream; the first stream starts right after the array. A pointer equal to the
//!   previous end is a hole (`CRAMFS_FLAG_HOLES`): a page of zeros.
//! - The page size is not recorded. `mkfs.cramfs -b` can change it, so it is found per image by trying
//!   4 KiB to 64 KiB until a file's first page inflates to the expected length.
//!
//! Images that use the newer extended block pointers (`CRAMFS_FLAG_EXT_BLOCK_POINTERS`, written by
//! the kernel's own XIP tooling, not by util-linux) are refused rather than misread.

use std::io::{Read, Seek, SeekFrom, Write};

use disk_core::entry::FileEntry;
use disk_core::filesystem::{Filesystem, FilesystemError};
use flate2::read::ZlibDecoder;

pub const CRAMFS_MAGIC: u32 = 0x28CD_3D45;
const SIGNATURE: &[u8; 16] = b"Compressed ROMFS";
const SUPER_BYTES: usize = 64;
const INODE_BYTES: usize = 12;
const FLAG_FSID_V2: u32 = 0x1;
const FLAG_SHIFTED_ROOT: u32 = 0x400;
const FLAG_EXT_BLOCK_POINTERS: u32 = 0x800;
/// Flags this reader understands; any other bit means a layout it would misread.
const KNOWN_FLAGS: u32 = 0x1 | 0x2 | 0x100 | 0x200 | FLAG_SHIFTED_ROOT;
const PAGE_SIZES: [u64; 5] = [4096, 8192, 16384, 32768, 65536];

const S_IFMT: u16 = 0o170000;
const S_IFDIR: u16 = 0o040000;
const S_IFREG: u16 = 0o100000;
const S_IFLNK: u16 = 0o120000;
const S_IFCHR: u16 = 0o020000;
const S_IFBLK: u16 = 0o060000;
const S_IFIFO: u16 = 0o010000;

#[derive(Debug, Clone, Copy)]
struct Inode {
    mode: u16,
    uid: u16,
    size: u32,
    gid: u8,
    /// Byte offset of the inode's data in the image.
    offset: u64,
}

/// Where the superblock sits and which byte order the image uses.
fn probe_super(head: &[u8]) -> Option<(usize, bool)> {
    for base in [0usize, 512] {
        if head.len() < base + SUPER_BYTES + INODE_BYTES {
            continue;
        }
        let m = &head[base..base + 4];
        let big = if m == CRAMFS_MAGIC.to_le_bytes() {
            false
        } else if m == CRAMFS_MAGIC.to_be_bytes() {
            true
        } else {
            continue;
        };
        if &head[base + 16..base + 32] == SIGNATURE {
            return Some((base, big));
        }
    }
    None
}

/// Whether a cramfs superblock sits at `offset` (or 512 bytes past it).
pub fn looks_like_cramfs<R: Read + Seek>(reader: &mut R, offset: u64) -> bool {
    let mut head = vec![0u8; 512 + SUPER_BYTES + INODE_BYTES];
    let ok = reader.seek(SeekFrom::Start(offset)).is_ok() && read_up_to(reader, &mut head) > 0;
    let _ = reader.seek(SeekFrom::Start(offset));
    ok && probe_super(&head).is_some()
}

fn read_up_to<R: Read>(reader: &mut R, buf: &mut [u8]) -> usize {
    let mut n = 0;
    while n < buf.len() {
        match reader.read(&mut buf[n..]) {
            Ok(0) | Err(_) => break,
            Ok(k) => n += k,
        }
    }
    n
}

pub struct CramfsFilesystem<R> {
    reader: R,
    partition_offset: u64,
    big_endian: bool,
    /// Image length from the superblock, padding included.
    size: u64,
    root: Inode,
    label: Option<String>,
    files: u32,
    blocks: u32,
    page_size: Option<u64>,
}

impl<R: Read + Seek> CramfsFilesystem<R> {
    pub fn open(mut reader: R, partition_offset: u64) -> Result<Self, FilesystemError> {
        let mut head = vec![0u8; 512 + SUPER_BYTES + INODE_BYTES];
        reader.seek(SeekFrom::Start(partition_offset))?;
        let got = read_up_to(&mut reader, &mut head);
        head.truncate(got);
        let (base, big_endian) = probe_super(&head)
            .ok_or_else(|| FilesystemError::Parse("no cramfs superblock".into()))?;
        let sb = &head[base..base + SUPER_BYTES + INODE_BYTES];
        let word = |o: usize| {
            let b = [sb[o], sb[o + 1], sb[o + 2], sb[o + 3]];
            if big_endian {
                u32::from_be_bytes(b)
            } else {
                u32::from_le_bytes(b)
            }
        };
        let flags = word(8);
        if flags & FLAG_EXT_BLOCK_POINTERS != 0 {
            return Err(FilesystemError::Unsupported(
                "cramfs with extended (XIP) block pointers".into(),
            ));
        }
        if flags & !KNOWN_FLAGS != 0 {
            return Err(FilesystemError::Unsupported(format!(
                "cramfs flags {flags:#x} include unknown features"
            )));
        }
        let v2 = flags & FLAG_FSID_V2 != 0;
        let (blocks, files) = if v2 { (word(40), word(44)) } else { (0, 0) };
        let name = &sb[48..64];
        let label =
            String::from_utf8_lossy(&name[..name.iter().position(|&b| b == 0).unwrap_or(16)])
                .trim()
                .to_string();
        let root = parse_inode(&sb[SUPER_BYTES..SUPER_BYTES + INODE_BYTES], big_endian);
        if root.mode & S_IFMT != S_IFDIR {
            return Err(FilesystemError::Parse(
                "cramfs root is not a directory".into(),
            ));
        }
        let size = if v2 { u64::from(word(4)) } else { 0 };
        Ok(Self {
            reader,
            partition_offset,
            big_endian,
            size,
            root,
            label: (!label.is_empty()).then_some(label),
            files,
            blocks,
            page_size: None,
        })
    }

    fn read_exact_at(&mut self, at: u64, buf: &mut [u8]) -> Result<(), FilesystemError> {
        self.reader
            .seek(SeekFrom::Start(self.partition_offset + at))?;
        self.reader.read_exact(buf)?;
        Ok(())
    }

    fn u32_at(&mut self, at: u64) -> Result<u32, FilesystemError> {
        let mut b = [0u8; 4];
        self.read_exact_at(at, &mut b)?;
        Ok(if self.big_endian {
            u32::from_be_bytes(b)
        } else {
            u32::from_le_bytes(b)
        })
    }

    fn read_dir(&mut self, dir: &Inode) -> Result<Vec<(String, Inode)>, FilesystemError> {
        let mut data = vec![0u8; dir.size as usize];
        if !data.is_empty() {
            self.read_exact_at(dir.offset, &mut data)?;
        }
        let mut out = Vec::new();
        let mut pos = 0;
        while pos + INODE_BYTES <= data.len() {
            let raw = &data[pos..pos + INODE_BYTES];
            let inode = parse_inode(raw, self.big_endian);
            let namelen = name_len(raw, self.big_endian);
            let start = pos + INODE_BYTES;
            let end = start + namelen;
            if namelen == 0 || end > data.len() {
                return Err(FilesystemError::InvalidData(
                    "cramfs directory entry runs past its directory".into(),
                ));
            }
            let name = &data[start..end];
            let name = &name[..name.iter().position(|&b| b == 0).unwrap_or(name.len())];
            out.push((String::from_utf8_lossy(name).into_owned(), inode));
            pos = end;
        }
        Ok(out)
    }

    /// The image's page size, found from this file's first non-hole page when not yet known.
    fn page_size_for(&mut self, inode: &Inode) -> Result<u64, FilesystemError> {
        if let Some(p) = self.page_size {
            return Ok(p);
        }
        let size = u64::from(inode.size);
        for p in PAGE_SIZES {
            match self.page_fits(inode, p) {
                Some(true) => {
                    // A file of one page fits every larger candidate too, so only a longer one decides.
                    if size > p {
                        self.page_size = Some(p);
                    }
                    return Ok(p);
                }
                // Every page is a hole: the file reads as zeros whatever the page size.
                None => return Ok(PAGE_SIZES[0]),
                Some(false) => {}
            }
        }
        Err(FilesystemError::InvalidData(
            "cramfs file data matches no page size from 4 to 64 KiB".into(),
        ))
    }

    /// Whether page size `p` lays out this file: its first stored page inflates to the right length.
    fn page_fits(&mut self, inode: &Inode, p: u64) -> Option<bool> {
        let size = u64::from(inode.size);
        let pages = size.div_ceil(p);
        let mut start = inode.offset + pages * 4;
        for i in 0..pages {
            let Ok(end) = self.u32_at(inode.offset + i * 4) else {
                return Some(false);
            };
            let end = u64::from(end);
            if end < start || end - start > 2 * p + 64 {
                return Some(false);
            }
            if end > start {
                let want = (size - i * p).min(p);
                let ok = self
                    .inflate(start, end - start, p)
                    .is_ok_and(|page| page.len() as u64 == want);
                return Some(ok);
            }
            start = end;
        }
        None
    }

    fn inflate(&mut self, at: u64, len: u64, page: u64) -> Result<Vec<u8>, FilesystemError> {
        let mut comp = vec![0u8; len as usize];
        self.read_exact_at(at, &mut comp)?;
        let mut out = Vec::with_capacity(page as usize);
        ZlibDecoder::new(&comp[..])
            .take(page + 1)
            .read_to_end(&mut out)
            .map_err(|e| {
                FilesystemError::InvalidData(format!("cramfs page does not inflate: {e}"))
            })?;
        Ok(out)
    }

    /// Stream up to `limit` bytes of a file or symlink's data, one page at a time.
    fn copy_data(
        &mut self,
        inode: &Inode,
        limit: u64,
        out: &mut dyn Write,
    ) -> Result<u64, FilesystemError> {
        let size = u64::from(inode.size);
        if size == 0 || limit == 0 {
            return Ok(0);
        }
        let page = self.page_size_for(inode)?;
        let pages = size.div_ceil(page);
        let mut start = inode.offset + pages * 4;
        let mut written = 0u64;
        for i in 0..pages {
            let end = u64::from(self.u32_at(inode.offset + i * 4)?);
            let want = (size - i * page).min(page);
            let data = if end == start {
                vec![0u8; want as usize]
            } else if end < start {
                return Err(FilesystemError::InvalidData(
                    "cramfs block pointers go backwards".into(),
                ));
            } else {
                self.inflate(start, end - start, page)?
            };
            if data.len() as u64 != want {
                return Err(FilesystemError::InvalidData(format!(
                    "cramfs page {i} inflates to {} bytes, not {want}",
                    data.len()
                )));
            }
            let take = want.min(limit - written) as usize;
            out.write_all(&data[..take])?;
            written += take as u64;
            if written >= limit {
                break;
            }
            start = end;
        }
        Ok(written)
    }

    fn entry_for(
        &mut self,
        name: String,
        path: String,
        inode: Inode,
    ) -> Result<FileEntry, FilesystemError> {
        let loc = location(&inode);
        let mut fe = match inode.mode & S_IFMT {
            S_IFDIR => FileEntry::new_directory(name, path, loc),
            S_IFREG => FileEntry::new_file(name, path, u64::from(inode.size), loc),
            S_IFLNK => {
                let mut target = Vec::new();
                self.copy_data(&inode, 4096, &mut target)?;
                let target = String::from_utf8_lossy(&target).into_owned();
                FileEntry::new_symlink(name, path, u64::from(inode.size), loc, target)
            }
            kind => {
                let what = match kind {
                    S_IFCHR => "char device",
                    S_IFBLK => "block device",
                    S_IFIFO => "fifo",
                    _ => "socket",
                };
                FileEntry::new_special(name, path, loc, what.into())
            }
        };
        fe.mode = Some(u32::from(inode.mode));
        fe.uid = Some(u32::from(inode.uid));
        fe.gid = Some(u32::from(inode.gid));
        Ok(fe)
    }
}

/// A directory entry's location: file type (4 bits), size (24) and offset in 4-byte units (26).
fn location(inode: &Inode) -> u64 {
    (u64::from(inode.mode >> 12) << 60)
        | ((u64::from(inode.size) & 0xFF_FFFF) << 26)
        | ((inode.offset >> 2) & 0x03FF_FFFF)
}

fn from_location(loc: u64) -> Inode {
    Inode {
        mode: ((loc >> 60) as u16) << 12,
        uid: 0,
        size: ((loc >> 26) & 0xFF_FFFF) as u32,
        gid: 0,
        offset: (loc & 0x03FF_FFFF) << 2,
    }
}

fn words(raw: &[u8], big: bool) -> [u32; 3] {
    let w = |o: usize| {
        let b = [raw[o], raw[o + 1], raw[o + 2], raw[o + 3]];
        if big {
            u32::from_be_bytes(b)
        } else {
            u32::from_le_bytes(b)
        }
    };
    [w(0), w(4), w(8)]
}

fn parse_inode(raw: &[u8], big: bool) -> Inode {
    let [a, b, c] = words(raw, big);
    // Big-endian bit fields fill each word from its top bits, little-endian ones from the bottom.
    let (mode, uid, size, gid, offset) = if big {
        (a >> 16, a & 0xFFFF, b >> 8, b & 0xFF, c & 0x03FF_FFFF)
    } else {
        (a & 0xFFFF, a >> 16, b & 0xFF_FFFF, b >> 24, c >> 6)
    };
    Inode {
        mode: mode as u16,
        uid: uid as u16,
        size,
        gid: gid as u8,
        offset: u64::from(offset) << 2,
    }
}

fn name_len(raw: &[u8], big: bool) -> usize {
    let c = words(raw, big)[2];
    let units = if big { c >> 26 } else { c & 0x3F };
    units as usize * 4
}

impl<R: Read + Seek + Send> Filesystem for CramfsFilesystem<R> {
    fn root(&mut self) -> Result<FileEntry, FilesystemError> {
        let mut fe = FileEntry::new_directory("/".into(), "/".into(), location(&self.root));
        fe.mode = Some(u32::from(self.root.mode));
        Ok(fe)
    }

    fn list_directory(&mut self, entry: &FileEntry) -> Result<Vec<FileEntry>, FilesystemError> {
        let dir = from_location(entry.location);
        if dir.mode & S_IFMT != S_IFDIR {
            return Err(FilesystemError::InvalidData(format!(
                "{} is not a directory",
                entry.path
            )));
        }
        let base = entry.path.trim_end_matches('/').to_string();
        let mut out = Vec::new();
        for (name, inode) in self.read_dir(&dir)? {
            let path = format!("{base}/{name}");
            out.push(self.entry_for(name, path, inode)?);
        }
        Ok(out)
    }

    fn read_file(
        &mut self,
        entry: &FileEntry,
        max_bytes: usize,
    ) -> Result<Vec<u8>, FilesystemError> {
        let mut out = Vec::new();
        self.copy_data(&from_location(entry.location), max_bytes as u64, &mut out)?;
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
        self.copy_data(&from_location(entry.location), u64::MAX, writer)
    }

    fn volume_label(&self) -> Option<&str> {
        self.label.as_deref()
    }

    fn fs_type(&self) -> &str {
        if self.big_endian {
            "cramfs (big-endian)"
        } else {
            "cramfs"
        }
    }

    fn total_size(&self) -> u64 {
        self.size
    }

    fn used_size(&self) -> u64 {
        self.size
    }

    fn last_data_byte(&mut self) -> Result<u64, FilesystemError> {
        if self.size != 0 {
            return Ok(self.size);
        }
        let end = self.reader.seek(SeekFrom::End(0))?;
        Ok(end.saturating_sub(self.partition_offset))
    }
}

impl<R> CramfsFilesystem<R> {
    /// File and block counts from a version-2 superblock (both 0 on version 1).
    pub fn counts(&self) -> (u32, u32) {
        (self.files, self.blocks)
    }
}

#[cfg(test)]
mod tests {
    use super::*;
    use std::io::Cursor;

    /// Made by util-linux `mkfs.cramfs` from one source tree; see `tests/fixtures/cramfs`.
    fn fixture(name: &str) -> Vec<u8> {
        let path = format!(
            "{}/../../tests/fixtures/cramfs/{name}.cramfs.zst",
            env!("CARGO_MANIFEST_DIR")
        );
        crate::zstd_compat::decode_capped(&std::fs::read(path).unwrap(), 1 << 20).unwrap()
    }

    fn crc(data: &[u8]) -> u32 {
        let mut c = flate2::Crc::new();
        c.update(data);
        c.sum()
    }

    fn find(fs: &mut CramfsFilesystem<Cursor<Vec<u8>>>, path: &str) -> FileEntry {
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

    const FILES: [(&str, usize, u32); 6] = [
        ("empty.bin", 0, 0),
        ("hello.txt", 13, 0x39fb_67a3),
        ("rand.bin", 20_000, 0x1716_a644),
        ("sparse.bin", 16_388, 0xa5db_5ed4),
        ("sub/text.txt", 50_000, 0x5c92_891a),
        ("sub/deeper/leaf.txt", 5, 0x279e_b882),
    ];

    #[test]
    fn every_variant_reads_back_its_source_tree() {
        for (name, label, fs_type) in [
            ("le", "RBTEST", "cramfs"),
            ("be", "RBBIG", "cramfs (big-endian)"),
            ("blk8k", "RB8K", "cramfs"),
            ("padded", "RBPAD", "cramfs"),
        ] {
            let img = fixture(name);
            assert!(looks_like_cramfs(&mut Cursor::new(&img), 0), "{name}");
            let mut fs = CramfsFilesystem::open(Cursor::new(img), 0).unwrap();
            assert_eq!(fs.volume_label(), Some(label));
            assert_eq!(fs.fs_type(), fs_type);
            for (path, len, want) in FILES {
                let e = find(&mut fs, path);
                assert_eq!(e.size as usize, len, "{name}:{path}");
                let data = fs.read_file(&e, usize::MAX).unwrap();
                assert_eq!((data.len(), crc(&data)), (len, want), "{name}:{path}");
                let mut streamed = Vec::new();
                fs.write_file_to(&e, &mut streamed).unwrap();
                assert_eq!(streamed, data, "{name}:{path}");
            }
            let link = find(&mut fs, "link-to-text");
            assert_eq!(link.symlink_target.as_deref(), Some("sub/text.txt"));
            assert_eq!(
                find(&mut fs, "long-link").symlink_target.unwrap(),
                "x".repeat(300)
            );
            assert_eq!(find(&mut fs, "hello.txt").mode, Some(0o104755), "{name}");
        }
    }

    #[test]
    fn a_file_that_opens_with_a_hole_reads_first() {
        // The page size is unknown until a file is read; a leading hole must not hide it.
        let mut fs = CramfsFilesystem::open(Cursor::new(fixture("le")), 0).unwrap();
        let e = find(&mut fs, "sparse.bin");
        let data = fs.read_file(&e, usize::MAX).unwrap();
        assert_eq!((data.len(), crc(&data)), (16_388, 0xa5db_5ed4));
    }

    #[test]
    fn a_one_page_file_does_not_settle_the_page_size() {
        let mut fs = CramfsFilesystem::open(Cursor::new(fixture("blk8k")), 0).unwrap();
        // One page of 8, 16, 32 or 64 KiB lays out the same.
        let mut img = Vec::new();
        let mut z = flate2::write::ZlibEncoder::new(Vec::new(), flate2::Compression::fast());
        z.write_all(&[7u8; 5000]).unwrap();
        let z = z.finish().unwrap();
        img.extend_from_slice(&(4 + z.len() as u32).to_le_bytes());
        img.extend_from_slice(&z);
        let mut small = CramfsFilesystem {
            reader: Cursor::new(img),
            ..CramfsFilesystem::open(Cursor::new(fixture("blk8k")), 0).unwrap()
        };
        let inode = Inode {
            size: 5000,
            offset: 0,
            ..small.root
        };
        assert_eq!(small.page_size_for(&inode).unwrap(), 8192);
        assert_eq!(small.page_size, None);
        let e = find(&mut fs, "sub/text.txt");
        fs.read_file(&e, usize::MAX).unwrap();
        assert_eq!(fs.page_size, Some(8192));
    }

    #[test]
    fn read_file_stops_at_max_bytes() {
        let mut fs = CramfsFilesystem::open(Cursor::new(fixture("le")), 0).unwrap();
        let e = find(&mut fs, "sub/text.txt");
        assert_eq!(fs.read_file(&e, 5000).unwrap().len(), 5000);
    }

    #[test]
    fn rejects_other_data_and_unknown_flags() {
        assert!(!looks_like_cramfs(&mut Cursor::new(vec![0u8; 4096]), 0));
        let mut img = fixture("le");
        let mut xip = img.clone();
        xip[9] |= 0x08;
        for (img, want) in [(xip, "XIP"), (std::mem::take(&mut img), "unknown features")] {
            let mut img = img;
            if want != "XIP" {
                img[8] |= 0x08;
            }
            match CramfsFilesystem::open(Cursor::new(img), 0) {
                Err(FilesystemError::Unsupported(why)) => assert!(why.contains(want), "{why}"),
                _ => panic!("opened"),
            }
        }
    }
}
