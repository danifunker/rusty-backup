//! `dump(8)` backups of BSD, SunOS and Linux filesystems, browsed as the tree they hold: read-only.
//!
//! The layout is `protocols/dumprestore.h`, unchanged since 4.3BSD, in the byte order of the machine
//! that wrote it:
//!
//! - The tape is 1 KiB records. A header record gives a type, an inode number, a magic and a checksum.
//! - A tape header, two inode bitmaps, every directory in inode order, every other file, then an end
//!   record. A file is its header followed by its data records; `TS_ADDR` headers continue it.
//! - Each header maps up to 512 blocks, one byte each: 1 is a record on the tape, 0 is a hole.
//! - Directories are stored as BSD directory blocks, whatever filesystem they came from.
//!
//! Linux `dump` adds two things, worked out from dumps it wrote (`tests/fixtures/dump`):
//!
//! - A map byte can stand for a run. Bit 0 still tells data from a hole. With bit 7 clear, bits 1-6
//!   are the length less one. With bit 7 set, a second byte counts further groups of 64, less one.
//! - With compression, the first tape block is plain and each later one starts with a word: bit 0 is
//!   "compressed", bits 1-3 the method, the rest the length. Only zlib is read here.
//!
//! A directory names everything it held; what an incremental or damaged dump lacks is listed as such. The oldest format (magic 60011) isn't read.

use std::collections::BTreeMap;
use std::io::{Read, Seek, SeekFrom, Write};
use std::sync::Arc;

use disk_core::entry::{EntryType, FileEntry};
use disk_core::filesystem::{Filesystem, FilesystemError};
use disk_core::unix_common::inode::format_unix_timestamp;

const REC: usize = 1024;
const NFS_MAGIC: u32 = 60_012;
const UFS2_MAGIC: u32 = 0x1954_0119;
const CHECKSUM: u32 = 84_446;
const TS_TAPE: u32 = 1;
const TS_INODE: u32 = 2;
const TS_BITS: u32 = 3;
const TS_ADDR: u32 = 4;
const TS_END: u32 = 5;
const TS_CLRI: u32 = 6;
const LINUX_COMPRESSED: u32 = 0x80;
const MAP: usize = 164;
const ROOT_INO: u32 = 2;
/// Directories are read whole; no real one comes near this.
const MAX_DIR: u64 = 64 << 20;

/// One header record, with the byte order it was written in.
#[derive(Clone)]
struct Header {
    raw: [u8; REC],
    big: bool,
}

impl Header {
    fn parse(raw: [u8; REC]) -> Option<Self> {
        [false, true].into_iter().find_map(|big| {
            let h = Header { raw, big };
            let sum = (0..REC / 4).fold(0u32, |sum, i| sum.wrapping_add(h.u32(i * 4)));
            let magic = matches!(h.u32(24), NFS_MAGIC | UFS2_MAGIC);
            (magic && sum == CHECKSUM && (TS_TAPE..=TS_CLRI).contains(&h.kind())).then_some(h)
        })
    }

    fn u16(&self, at: usize) -> u16 {
        let b = [self.raw[at], self.raw[at + 1]];
        if self.big {
            u16::from_be_bytes(b)
        } else {
            u16::from_le_bytes(b)
        }
    }

    fn u32(&self, at: usize) -> u32 {
        let b = &self.raw[at..at + 4];
        let b = [b[0], b[1], b[2], b[3]];
        if self.big {
            u32::from_be_bytes(b)
        } else {
            u32::from_le_bytes(b)
        }
    }

    fn u64(&self, at: usize) -> u64 {
        let (first, second) = (u64::from(self.u32(at)), u64::from(self.u32(at + 4)));
        if self.big {
            first << 32 | second
        } else {
            second << 32 | first
        }
    }

    fn kind(&self) -> u32 {
        self.u32(0)
    }

    fn inode(&self) -> u32 {
        self.u32(20)
    }

    /// The runs this header maps: whether each is on the tape, and its length in records.
    fn runs(&self) -> Vec<(bool, u64)> {
        let count = (self.u32(160) as usize).min(REC / 2);
        let mut map = self.raw[MAP..MAP + count].iter();
        let mut out = Vec::new();
        while let Some(&b) = map.next() {
            let mut len = u64::from(b >> 1 & 0x3F) + 1;
            if b & 0x80 != 0 {
                len += 64 * (u64::from(map.next().copied().unwrap_or(0)) + 1);
            }
            out.push((b & 1 != 0, len));
        }
        out
    }

    /// Records between this header and the next.
    fn payload(&self) -> u64 {
        match self.kind() {
            TS_BITS | TS_CLRI => u64::from(self.u32(160)),
            TS_INODE | TS_ADDR => self.runs().iter().filter(|r| r.0).map(|r| r.1).sum(),
            _ => 0,
        }
    }

    /// Owner and group. The 32-bit fields moved between systems; the old 16-bit pair didn't.
    fn owner(&self) -> (u32, u32) {
        let new = (self.u32(144), self.u32(148));
        let old = (u32::from(self.u16(36)), u32::from(self.u16(38)));
        let agree = (new.0 & 0xFFFF, new.1 & 0xFFFF) == old;
        if agree || old == (0, 0) || old == (0xFFFF, 0xFFFF) {
            new
        } else {
            old
        }
    }
}

/// Whether a dump tape starts at `offset`.
pub fn looks_like_dump<R: Read + Seek>(reader: &mut R, offset: u64) -> bool {
    let head = first_header(reader, offset);
    let _ = reader.seek(SeekFrom::Start(offset));
    head.is_some()
}

fn first_header<R: Read + Seek>(reader: &mut R, offset: u64) -> Option<Header> {
    let mut raw = [0u8; REC];
    reader.seek(SeekFrom::Start(offset)).ok()?;
    reader.read_exact(&mut raw).ok()?;
    Header::parse(raw).filter(|h| h.kind() == TS_TAPE)
}

/// A tape block of a compressed dump: where its bytes are and how they are packed.
struct Packed {
    at: u64,
    len: u32,
    method: u8,
}

/// The tape as 1 KiB records, whether or not it is compressed.
struct Tape<R> {
    reader: R,
    offset: u64,
    /// Bytes in the image from `offset` on.
    len: u64,
    /// Records in a tape block, and the packed blocks; empty when the dump is plain.
    per_block: u64,
    packed: Vec<Packed>,
    current: Option<(u64, Vec<u8>)>,
}

impl<R: Read + Seek> Tape<R> {
    fn new(mut reader: R, offset: u64, head: &Header) -> Result<Self, FilesystemError> {
        let len = reader.seek(SeekFrom::End(0))?.saturating_sub(offset);
        let mut tape = Tape {
            reader,
            offset,
            len,
            per_block: 0,
            packed: Vec::new(),
            current: None,
        };
        let per_block = u64::from(head.u32(896));
        if head.u32(888) & LINUX_COMPRESSED == 0 || !(1..=1024).contains(&per_block) {
            return Ok(tape);
        }
        tape.per_block = per_block;
        let mut at = per_block * REC as u64;
        while at + 4 <= len {
            let mut word = [0u8; 4];
            tape.reader.seek(SeekFrom::Start(offset + at))?;
            tape.reader.read_exact(&mut word)?;
            let word = if head.big {
                u32::from_be_bytes(word)
            } else {
                u32::from_le_bytes(word)
            };
            let size = word >> 4;
            let whole = size > 0 && u64::from(size) <= per_block * REC as u64;
            if !whole || at + 4 + u64::from(size) > len {
                break;
            }
            tape.packed.push(Packed {
                at: at + 4,
                len: size,
                method: word as u8 & 0xF,
            });
            at += 4 + u64::from(size);
        }
        tape.len = at;
        Ok(tape)
    }

    fn records(&self) -> u64 {
        match self.per_block {
            0 => self.len / REC as u64,
            n => (self.packed.len() as u64 + 1) * n,
        }
    }

    fn read(&mut self, record: u64, buf: &mut [u8; REC]) -> Result<(), FilesystemError> {
        if record >= self.records() {
            return Err(bad("the dump ends early"));
        }
        if self.per_block == 0 || record < self.per_block {
            self.reader
                .seek(SeekFrom::Start(self.offset + record * REC as u64))?;
            self.reader.read_exact(buf)?;
            return Ok(());
        }
        let block = record / self.per_block - 1;
        if self.current.as_ref().map(|c| c.0) != Some(block) {
            self.current = Some((block, self.unpack(block as usize)?));
        }
        let data = &self.current.as_ref().expect("just set").1;
        let at = (record % self.per_block) as usize * REC;
        let data = data.get(at..at + REC);
        buf.copy_from_slice(data.ok_or_else(|| bad("a tape block is short"))?);
        Ok(())
    }

    fn unpack(&mut self, block: usize) -> Result<Vec<u8>, FilesystemError> {
        let p = &self.packed[block];
        let mut raw = vec![0u8; p.len as usize];
        self.reader.seek(SeekFrom::Start(self.offset + p.at))?;
        self.reader.read_exact(&mut raw)?;
        let method = match (p.method & 1, p.method >> 1) {
            (0, _) => return Ok(raw),
            (_, 0) => {
                let mut out = Vec::new();
                flate2::read::ZlibDecoder::new(&raw[..])
                    .take(self.per_block * REC as u64)
                    .read_to_end(&mut out)?;
                return Ok(out);
            }
            (_, 1) => "bzip2",
            (_, 2) => "LZO",
            _ => "an unknown method",
        };
        Err(FilesystemError::Unsupported(format!(
            "dump: this tape is compressed with {method}; only zlib is read"
        )))
    }

    /// The header at `record`, or `None` if something else is there.
    fn header(&mut self, record: u64) -> Result<Option<Header>, FilesystemError> {
        let mut raw = [0u8; REC];
        self.read(record, &mut raw)?;
        Ok(Header::parse(raw))
    }
}

/// What listing a directory needs to know about one file on the tape.
struct Node {
    /// Record number of the file's first header.
    at: u64,
    size: u64,
    mtime: u64,
    uid: u32,
    gid: u32,
    mode: u16,
}

pub struct DumpFilesystem<R> {
    tape: Tape<R>,
    nodes: BTreeMap<u32, Arc<Node>>,
    label: Option<String>,
    end: u64,
}

impl<R: Read + Seek> DumpFilesystem<R> {
    pub fn open(mut reader: R, partition_offset: u64) -> Result<Self, FilesystemError> {
        let head = first_header(&mut reader, partition_offset)
            .ok_or_else(|| FilesystemError::Parse("not a dump(8) tape".into()))?;
        let label = &head.raw[676..692];
        let label = &label[..label.iter().position(|&b| b == 0).unwrap_or(label.len())];
        let label = String::from_utf8_lossy(label).into_owned();
        let mut fs = Self {
            tape: Tape::new(reader, partition_offset, &head)?,
            nodes: BTreeMap::new(),
            // "none" is what dump writes for a filesystem without a label.
            label: (!label.is_empty() && label != "none").then_some(label),
            end: 0,
        };
        let mut at = 0;
        while at < fs.tape.records() {
            // A damaged stretch is stepped over one record at a time, as restore(8) does.
            let Some(h) = fs.tape.header(at)? else {
                at += 1;
                continue;
            };
            if h.kind() == TS_INODE {
                let ufs2 = h.u32(24) == UFS2_MAGIC;
                let mtime = if ufs2 { h.u64(96) } else { h.u32(56).into() };
                let (uid, gid) = h.owner();
                let node = Node {
                    at,
                    size: h.u64(40),
                    mtime,
                    uid,
                    gid,
                    mode: h.u16(32),
                };
                fs.nodes.insert(h.inode(), Arc::new(node));
            }
            at += 1 + h.payload();
            fs.end = at.min(fs.tape.records());
            if h.kind() == TS_END {
                break;
            }
        }
        if !fs.nodes.get(&ROOT_INO).is_some_and(|n| n.is_dir()) {
            return Err(bad("the dump has no root directory"));
        }
        Ok(fs)
    }

    fn node(&self, ino: u32) -> Result<Arc<Node>, FilesystemError> {
        let node = self.nodes.get(&ino).cloned();
        node.ok_or_else(|| bad(format!("inode {ino} is not on this dump")))
    }

    fn copy_data(
        &mut self,
        ino: u32,
        limit: u64,
        out: &mut dyn Write,
    ) -> Result<u64, FilesystemError> {
        let node = self.node(ino)?;
        let len = node.size.min(limit);
        let (mut done, mut at) = (0u64, node.at);
        let mut buf = [0u8; REC];
        while done < len {
            let header = self.tape.header(at)?;
            let h = header.filter(|h| h.inode() == ino && matches!(h.kind(), TS_INODE | TS_ADDR));
            // The first header is this file's own; another file's means the rest is missing.
            let h = h.filter(|h| at == node.at || h.kind() == TS_ADDR);
            let h = h.ok_or_else(|| bad(format!("inode {ino} is cut short")))?;
            at += 1;
            for (on_tape, run) in h.runs() {
                for _ in 0..run {
                    if done >= len {
                        return Ok(done);
                    }
                    if on_tape {
                        self.tape.read(at, &mut buf)?;
                        at += 1;
                    } else {
                        buf.fill(0);
                    }
                    let n = (len - done).min(REC as u64);
                    out.write_all(&buf[..n as usize])?;
                    done += n;
                }
            }
        }
        Ok(done)
    }

    /// Every name in a directory, on the tape or not.
    fn names(&mut self, ino: u32) -> Result<Vec<(String, u32)>, FilesystemError> {
        let node = self.node(ino)?;
        let big = self.tape.header(node.at)?.is_some_and(|h| h.big);
        let mut data = Vec::new();
        self.copy_data(ino, MAX_DIR, &mut data)?;
        let mut out = Vec::new();
        let mut at = 0;
        while at + 8 <= data.len() {
            let d = &data[at..];
            let (ino, rec_len) = if big {
                (
                    u32::from_be_bytes([d[0], d[1], d[2], d[3]]),
                    u16::from_be_bytes([d[4], d[5]]),
                )
            } else {
                (
                    u32::from_le_bytes([d[0], d[1], d[2], d[3]]),
                    u16::from_le_bytes([d[4], d[5]]),
                )
            };
            // Type then length; before 4.4BSD a 16-bit length, so little-endian has it first.
            let name_len = usize::from(if d[7] != 0 { d[7] } else { d[6] });
            if rec_len < 8 {
                // The rest of this 512-byte directory block is unused.
                at = (at / 512 + 1) * 512;
                continue;
            }
            if let Some(name) = d.get(8..8 + name_len) {
                let skip = name.is_empty() || name == b"." || name == b"..";
                if !skip && ino != 0 {
                    out.push((String::from_utf8_lossy(name).into_owned(), ino));
                }
            }
            at += usize::from(rec_len);
        }
        Ok(out)
    }

    fn entry_for(
        &mut self,
        name: String,
        parent: &str,
        ino: u32,
    ) -> Result<FileEntry, FilesystemError> {
        let node = self.node(ino)?;
        let (mut target, mut special) = (None, None);
        let kind = match node.mode & 0xF000 {
            0x4000 => EntryType::Directory,
            0x8000 => EntryType::File,
            0xA000 => {
                let mut text = Vec::new();
                self.copy_data(ino, 4096, &mut text)?;
                target = Some(String::from_utf8_lossy(&text).into_owned());
                EntryType::Symlink
            }
            other => {
                let what = match other {
                    0x2000 => "char device",
                    0x6000 => "block device",
                    0x1000 => "fifo",
                    0xC000 => "socket",
                    _ => "unknown",
                };
                special = Some(what.to_string());
                EntryType::Special
            }
        };
        let mtime = (node.mtime != 0).then_some(node.mtime);
        let path = format!("{}/{name}", parent.trim_end_matches('/'));
        Ok(FileEntry {
            modified: mtime.map(|t| format_unix_timestamp(t as i64)),
            modified_unix: mtime,
            symlink_target: target,
            special_type: special,
            mode: Some(node.mode.into()),
            uid: Some(node.uid),
            gid: Some(node.gid),
            ..FileEntry::bare(name, path, kind, node.size, ino.into())
        })
    }
}

impl Node {
    fn is_dir(&self) -> bool {
        self.mode & 0xF000 == 0x4000
    }
}

fn bad(what: impl std::fmt::Display) -> FilesystemError {
    FilesystemError::InvalidData(format!("dump: {what}"))
}

impl<R: Read + Seek + Send> Filesystem for DumpFilesystem<R> {
    fn root(&mut self) -> Result<FileEntry, FilesystemError> {
        let at = u64::from(ROOT_INO);
        Ok(FileEntry::new_directory("/".into(), "/".into(), at))
    }

    fn list_directory(&mut self, entry: &FileEntry) -> Result<Vec<FileEntry>, FilesystemError> {
        let ino = entry.location as u32;
        if !self.node(ino)?.is_dir() {
            return Err(bad(format!("{} is not a directory", entry.path)));
        }
        let names = self.names(ino)?;
        let mut out = Vec::new();
        for (name, ino) in names {
            let found = self.entry_for(name.clone(), &entry.path, ino);
            out.push(found.unwrap_or_else(|_| {
                let what = if self.nodes.contains_key(&ino) {
                    "damaged on this tape"
                } else {
                    "not on this tape"
                };
                let path = format!("{}/{name}", entry.path.trim_end_matches('/'));
                FileEntry::new_special(name, path, ino.into(), what.into())
            }));
        }
        Ok(out)
    }

    fn read_file(
        &mut self,
        entry: &FileEntry,
        max_bytes: usize,
    ) -> Result<Vec<u8>, FilesystemError> {
        let mut out = Vec::new();
        self.copy_data(entry.location as u32, max_bytes as u64, &mut out)?;
        Ok(out)
    }

    fn write_file_to(
        &mut self,
        entry: &FileEntry,
        writer: &mut dyn Write,
    ) -> Result<u64, FilesystemError> {
        let ino = entry.location as u32;
        if self.node(ino)?.is_dir() {
            return Err(bad(format!("{} is a directory", entry.path)));
        }
        self.copy_data(ino, u64::MAX, writer)
    }

    fn volume_label(&self) -> Option<&str> {
        self.label.as_deref()
    }

    fn fs_type(&self) -> &str {
        "dump(8) tape"
    }

    fn total_size(&self) -> u64 {
        self.tape.len
    }

    fn used_size(&self) -> u64 {
        match self.tape.per_block {
            0 => self.end * REC as u64,
            _ => self.tape.len,
        }
    }

    fn last_data_byte(&mut self) -> Result<u64, FilesystemError> {
        Ok(self.used_size())
    }
}

#[cfg(test)]
mod tests {
    use super::*;
    use std::io::Cursor;

    fn fixture(name: &str) -> DumpFilesystem<Cursor<Vec<u8>>> {
        let path = format!(
            "{}/../../tests/fixtures/dump/{name}",
            env!("CARGO_MANIFEST_DIR")
        );
        let img = zstd::decode_all(&std::fs::read(path).unwrap()[..]).unwrap();
        assert!(looks_like_dump(&mut Cursor::new(&img), 0));
        DumpFilesystem::open(Cursor::new(img), 0).unwrap()
    }

    fn find<R: Read + Seek + Send>(fs: &mut DumpFilesystem<R>, path: &str) -> FileEntry {
        let mut dir = fs.root().unwrap();
        for part in path.split('/') {
            let found = fs.list_directory(&dir).unwrap();
            let hit = found.into_iter().find(|e| e.name == part);
            dir = hit.unwrap_or_else(|| panic!("{path}: no {part}"));
        }
        dir
    }

    fn read<R: Read + Seek + Send>(fs: &mut DumpFilesystem<R>, path: &str) -> Vec<u8> {
        let e = find(fs, path);
        fs.read_file(&e, usize::MAX).unwrap()
    }

    #[test]
    fn linux_dumps_read_back_plain_and_compressed() {
        for name in ["tree.dump.zst", "tree-zlib.dump.zst"] {
            let mut fs = fixture(name);
            assert_eq!(fs.volume_label(), Some("DUMPSRC"));
            assert_eq!(read(&mut fs, "hello.txt"), b"hello ubifs\n");
            let text: String = (0..5000).map(|i| format!("line {i:07}\n")).collect();
            assert!(read(&mut fs, "sub/text.txt") == text.as_bytes());
            assert!(read(&mut fs, "hardlink.txt") == text.as_bytes());
            assert_eq!(read(&mut fs, "sub/renamed8"), b"entry 8\n");
            let link = find(&mut fs, "link-to-text");
            assert_eq!(link.symlink_target.as_deref(), Some("sub/text.txt"));
            let hello = find(&mut fs, "hello.txt");
            assert_eq!((hello.uid, hello.gid), (Some(100), Some(20)));
            assert_eq!(hello.modified_unix, Some(1_000_000_000));
            let null = find(&mut fs, "null");
            assert_eq!(null.special_type.as_deref(), Some("char device"));
        }
    }

    /// 3.9 MB in long runs, and 700 blocks each followed by a hole, over three headers.
    #[test]
    fn long_runs_and_continued_maps_read_back() {
        let mut fs = fixture("runs.dump.zst");
        let big: String = (0..300_000).map(|i| format!("line {i:07}\n")).collect();
        assert!(read(&mut fs, "big.txt") == big.as_bytes());
        let comb = read(&mut fs, "dir/comb.bin");
        assert_eq!(comb.len(), 699 * 8192 + 11);
        for (i, piece) in comb.chunks(8192).enumerate() {
            assert_eq!(&piece[..11], format!("block {i:04}\n").as_bytes());
            assert!(piece[11..].iter().all(|&b| b == 0));
        }
    }

    /// Build a header the way a big-endian 4.3BSD-era `dump` does.
    fn header(kind: u32, ino: u32, mode: u16, size: u32, map: &[u8]) -> Vec<u8> {
        let mut h = vec![0u8; REC];
        h[0..4].copy_from_slice(&kind.to_be_bytes());
        h[20..24].copy_from_slice(&ino.to_be_bytes());
        h[24..28].copy_from_slice(&NFS_MAGIC.to_be_bytes());
        h[32..34].copy_from_slice(&mode.to_be_bytes());
        h[36..40].copy_from_slice(&[0, 9, 0, 10]);
        h[44..48].copy_from_slice(&size.to_be_bytes());
        h[56..60].copy_from_slice(&500_000_000u32.to_be_bytes());
        h[160..164].copy_from_slice(&(map.len() as u32).to_be_bytes());
        h[MAP..MAP + map.len()].copy_from_slice(map);
        let words = h.chunks(4);
        let sum = words.fold(0u32, |s, w| {
            s.wrapping_add(u32::from_be_bytes([w[0], w[1], w[2], w[3]]))
        });
        h[28..32].copy_from_slice(&CHECKSUM.wrapping_sub(sum).to_be_bytes());
        h
    }

    fn sun_tape() -> Vec<u8> {
        let mut dir = vec![0u8; REC];
        dir[..32].copy_from_slice(
            b"\0\0\0\x02\0\x0c\0\x01.\0\0\0\0\0\0\x02\0\x14\0\x02..\0\0\0\0\0\0\0\0\0\0",
        );
        dir[512..532].copy_from_slice(b"\0\0\0\x05\x01\0\0\x08file.txt\0\0\0\0");
        dir[768..784].copy_from_slice(b"\0\0\0\x06\x01\0\0\x04gone\0\0\0\0");
        let mut tape = header(TS_TAPE, 0, 0, 0, &[]);
        tape.extend(header(TS_INODE, 2, 0o40755, 1024, &[1]));
        tape.extend(dir);
        tape.extend(header(TS_INODE, 5, 0o100644, 3 * 1024 + 4, &[1, 0]));
        tape.extend([b'a'; REC]);
        tape.extend(header(TS_ADDR, 5, 0o100644, 3 * 1024 + 4, &[0, 1]));
        tape.extend([b'z'; REC]);
        tape.extend(header(TS_END, 0, 0, 0, &[]));
        tape.extend([0u8; 4 * REC]);
        tape
    }

    #[test]
    fn a_big_endian_tape_with_plain_maps_reads_back() {
        let mut fs = DumpFilesystem::open(Cursor::new(sun_tape()), 0).unwrap();
        let root = fs.root().unwrap();
        // Inode 6 is named but not on the tape, as in an incremental dump.
        let list = fs.list_directory(&root).unwrap();
        assert_eq!(list.len(), 2);
        assert_eq!(list[1].name, "gone");
        assert_eq!(list[1].special_type.as_deref(), Some("not on this tape"));
        assert!(fs.read_file(&list[1], usize::MAX).is_err());
        let file = find(&mut fs, "file.txt");
        assert_eq!((file.uid, file.gid), (Some(9), Some(10)));
        assert_eq!(file.modified_unix, Some(500_000_000));
        let data = read(&mut fs, "file.txt");
        assert_eq!(data.len(), 3076);
        assert!(data[..1024] == [b'a'; 1024] && data[1024..3072] == [0; 2048]);
        assert_eq!(&data[3072..], b"zzzz");
        assert_eq!(fs.used_size(), 8 * REC as u64);
    }

    #[test]
    fn a_cut_tape_reports_the_missing_data() {
        let mut tape = sun_tape();
        tape.truncate(5 * REC);
        let mut fs = DumpFilesystem::open(Cursor::new(tape), 0).unwrap();
        let file = find(&mut fs, "file.txt");
        assert!(fs.read_file(&file, usize::MAX).is_err());
        assert!(!looks_like_dump(&mut Cursor::new(vec![0u8; 2048]), 0));
    }
}
