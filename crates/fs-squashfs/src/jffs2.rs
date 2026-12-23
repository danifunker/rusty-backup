//! JFFS2, the log-structured flash filesystem of routers and embedded boards: read.
//!
//! JFFS2 has no superblock or tree: the image is a log of nodes, and the filesystem is whatever the
//! newest nodes say. Opening scans every 4-byte-aligned word for the node magic `0x1985`, in either
//! byte order, and keeps only nodes whose header CRC checks out. Layout, from the kernel's `jffs2.h`:
//!
//! - Every node starts with magic:16, type:16, total length:32 and a CRC of those 8 bytes. CRCs are the
//!   kernel's `crc32(0, ...)`: reflected polynomial 0xEDB88320, seed 0, no final inversion.
//! - A dirent node (type 0xE001) names inode `ino` in directory `pino`; for each name the highest
//!   `version` wins, and an `ino` of 0 deletes it. The root directory is inode 1.
//! - An inode node (type 0xE002) carries one run of a file's data: `dsize` bytes at `offset`, stored as
//!   `csize` bytes compressed with `compr`. Newer versions overwrite older ones where they overlap, and
//!   the newest node's `isize` is the file's length. Symlink targets are an inode's data.
//! - Compressors read here: none, zero (a hole), rtime, zlib and LZO. LZMA and the rubin pair are
//!   refused per file with a clear error, since `mkfs.jffs2` leaves them off by default.
//!
//! - A node whose data CRC is wrong (a write cut off by a power loss) is ignored, as the kernel does. If
//!   nothing else covers the bytes it held, reading them is an error.
//!
//! A flash dump can hold a second JFFS2 partition. Nothing marks the border, but one directory never has
//! two different entries of the same version, so the scan stops where that happens.
//!
//! The scan keeps node positions and lengths only; file data is read and inflated a stretch at a time.

use std::collections::HashMap;
use std::io::{Read, Seek, SeekFrom, Write};

use disk_core::entry::FileEntry;
use disk_core::filesystem::{Filesystem, FilesystemError};
use flate2::read::ZlibDecoder;

const MAGIC: u16 = 0x1985;
const NODE_DIRENT: u16 = 0xE001;
const NODE_INODE: u16 = 0xE002;
const DIRENT_HEADER: usize = 40;
const INODE_HEADER: usize = 68;
const ROOT_INO: u32 = 1;
/// How much of a file is assembled at a time.
const STRETCH: u64 = 64 << 10;
/// The kernel writes at most a page to a node; only holes are longer.
const MAX_DSIZE: u32 = 1 << 20;
/// The scan reads the image in windows this large.
const WINDOW: usize = 1 << 20;

const COMPR_NONE: u8 = 0;
const COMPR_ZERO: u8 = 1;
const COMPR_RTIME: u8 = 2;
const COMPR_COPY: u8 = 4;
const COMPR_ZLIB: u8 = 6;
const COMPR_LZO: u8 = 7;

const S_IFMT: u32 = 0o170000;
const S_IFDIR: u32 = 0o040000;
const S_IFREG: u32 = 0o100000;
const S_IFLNK: u32 = 0o120000;
const S_IFCHR: u32 = 0o020000;
const S_IFBLK: u32 = 0o060000;
const S_IFIFO: u32 = 0o010000;

/// The kernel's `crc32(0, ...)`: reflected 0xEDB88320, seed 0, no final inversion.
fn crc32_jffs2(data: &[u8]) -> u32 {
    data.iter().fold(0u32, |crc, &b| {
        (crc >> 8) ^ CRC_TABLE[((crc ^ u32::from(b)) & 0xFF) as usize]
    })
}

const CRC_TABLE: [u32; 256] = {
    let mut table = [0u32; 256];
    let mut i = 0;
    while i < 256 {
        let (mut crc, mut bit) = (i as u32, 0);
        while bit < 8 {
            crc = (crc >> 1) ^ (0xEDB8_8320 & (crc & 1).wrapping_neg());
            bit += 1;
        }
        table[i] = crc;
        i += 1;
    }
    table
};

#[derive(Debug, Clone)]
struct Dirent {
    version: u32,
    ino: u32,
    dtype: u8,
}

#[derive(Debug, Clone, Copy)]
struct DataNode {
    /// Where the compressed data starts in the image.
    at: u64,
    version: u32,
    offset: u32,
    csize: u32,
    dsize: u32,
    compr: u8,
    /// Whether the data's CRC was right.
    sound: bool,
}

#[derive(Debug, Clone, Default)]
struct InodeLog {
    meta: Meta,
    /// Whether `meta` came from a node whose data is whole.
    sound: bool,
    nodes: Vec<DataNode>,
}

#[derive(Debug, Clone, Copy, Default)]
struct Meta {
    version: u32,
    mode: u32,
    uid: u16,
    gid: u16,
    isize: u32,
    mtime: u32,
}

/// Whether the first node at `offset` is a JFFS2 node with a good header CRC.
pub fn looks_like_jffs2<R: Read + Seek>(reader: &mut R, offset: u64) -> bool {
    let mut head = [0u8; 12];
    let ok = reader.seek(SeekFrom::Start(offset)).is_ok()
        && reader.read_exact(&mut head).is_ok()
        && node_header(&head).is_some();
    let _ = reader.seek(SeekFrom::Start(offset));
    ok
}

/// `(big_endian, type, total length)` when `h` opens with a node header whose CRC is right.
fn node_header(h: &[u8]) -> Option<(bool, u16, u32)> {
    if h.len() < 12 {
        return None;
    }
    let big = match [h[0], h[1]] {
        [0x85, 0x19] => false,
        [0x19, 0x85] => true,
        _ => return None,
    };
    let u16_at = |o: usize| {
        if big {
            u16::from_be_bytes([h[o], h[o + 1]])
        } else {
            u16::from_le_bytes([h[o], h[o + 1]])
        }
    };
    let crc = word(h, 8, big);
    if crc != crc32_jffs2(&h[..8]) || u16_at(0) != MAGIC {
        return None;
    }
    let total = word(h, 4, big);
    (total >= 12).then_some((big, u16_at(2), total))
}

fn word(b: &[u8], o: usize, big: bool) -> u32 {
    let w = [b[o], b[o + 1], b[o + 2], b[o + 3]];
    if big {
        u32::from_be_bytes(w)
    } else {
        u32::from_le_bytes(w)
    }
}

pub struct Jffs2Filesystem<R> {
    reader: R,
    partition_offset: u64,
    big_endian: bool,
    image_len: u64,
    /// `(parent, name)` to the newest dirent for it.
    dirents: HashMap<(u32, Vec<u8>), Dirent>,
    /// Inode to its newest metadata and every data node.
    inodes: HashMap<u32, InodeLog>,
    nodes: u64,
}

impl<R: Read + Seek> Jffs2Filesystem<R> {
    pub fn open(mut reader: R, partition_offset: u64) -> Result<Self, FilesystemError> {
        let end = reader.seek(SeekFrom::End(0))?;
        let image_len = end.saturating_sub(partition_offset);
        let mut fs = Self {
            reader,
            partition_offset,
            big_endian: false,
            image_len,
            dirents: HashMap::new(),
            inodes: HashMap::new(),
            nodes: 0,
        };
        fs.scan()?;
        if fs.nodes == 0 {
            return Err(FilesystemError::Parse("no JFFS2 nodes found".into()));
        }
        Ok(fs)
    }

    fn read_at(&mut self, at: u64, buf: &mut [u8]) -> Result<usize, FilesystemError> {
        self.reader
            .seek(SeekFrom::Start(self.partition_offset + at))?;
        let mut n = 0;
        while n < buf.len() {
            match self.reader.read(&mut buf[n..])? {
                0 => break,
                k => n += k,
            }
        }
        Ok(n)
    }

    /// One pass over the log, keeping each node's newest version.
    fn scan(&mut self) -> Result<(), FilesystemError> {
        let mut pos = 0u64;
        let mut order: Option<bool> = None;
        let mut window = vec![0u8; WINDOW];
        let mut window_at = u64::MAX;
        let mut window_len = 0usize;
        let mut versions: HashMap<(u32, u32), (u32, Vec<u8>)> = HashMap::new();
        while pos + 12 <= self.image_len {
            if pos < window_at || pos + 12 > window_at + window_len as u64 {
                window_at = pos;
                window_len = self.read_at(pos, &mut window)?;
                if window_len < 12 {
                    break;
                }
            }
            let rel = (pos - window_at) as usize;
            let Some((big, kind, total)) = node_header(&window[rel..rel + 12]) else {
                pos += 4;
                continue;
            };
            if *order.get_or_insert(big) != big || pos + u64::from(total) > self.image_len {
                pos += 4;
                continue;
            }
            self.big_endian = big;
            let mut node = vec![0u8; (total as usize).min(INODE_HEADER.max(DIRENT_HEADER + 255))];
            let got = self.read_at(pos, &mut node)?;
            node.truncate(got);
            match kind {
                NODE_DIRENT => {
                    if !self.add_dirent(&node, &mut versions) {
                        break;
                    }
                }
                NODE_INODE => self.add_inode(pos, total, &node)?,
                _ => {}
            }
            self.nodes += 1;
            pos += u64::from(total).div_ceil(4) * 4;
        }
        Ok(())
    }

    /// Record a directory entry; false when it belongs to another filesystem.
    fn add_dirent(&mut self, n: &[u8], versions: &mut HashMap<(u32, u32), (u32, Vec<u8>)>) -> bool {
        if n.len() < DIRENT_HEADER {
            return true;
        }
        let big = self.big_endian;
        let nsize = n[28] as usize;
        if crc32_jffs2(&n[..32]) != word(n, 32, big) || n.len() < DIRENT_HEADER + nsize {
            return true;
        }
        let name = n[DIRENT_HEADER..DIRENT_HEADER + nsize].to_vec();
        if crc32_jffs2(&name) != word(n, 36, big) {
            return true;
        }
        let d = Dirent {
            version: word(n, 16, big),
            ino: word(n, 20, big),
            dtype: n[29],
        };
        let pino = word(n, 12, big);
        // Garbage collection can leave an exact copy behind, so only a different entry counts.
        let first = versions
            .entry((pino, d.version))
            .or_insert_with(|| (d.ino, name.clone()));
        if *first != (d.ino, name.clone()) {
            return false;
        }
        let key = (pino, name);
        match self.dirents.get(&key) {
            Some(old) if old.version >= d.version => {}
            _ => {
                self.dirents.insert(key, d);
            }
        }
        true
    }

    fn add_inode(&mut self, at: u64, total: u32, n: &[u8]) -> Result<(), FilesystemError> {
        if n.len() < INODE_HEADER || crc32_jffs2(&n[..60]) != word(n, 64, self.big_endian) {
            return Ok(());
        }
        let big = self.big_endian;
        let u16_at = |o: usize| {
            if big {
                u16::from_be_bytes([n[o], n[o + 1]])
            } else {
                u16::from_le_bytes([n[o], n[o + 1]])
            }
        };
        let ino = word(n, 12, big);
        let meta = Meta {
            version: word(n, 16, big),
            mode: word(n, 20, big),
            uid: u16_at(24),
            gid: u16_at(26),
            isize: word(n, 28, big),
            mtime: word(n, 36, big),
        };
        let csize = word(n, 48, big);
        let fits = u64::from(csize) + INODE_HEADER as u64 <= u64::from(total);
        let sound = fits && self.data_crc(at + INODE_HEADER as u64, csize)? == word(n, 60, big);
        let data = DataNode {
            at: at + INODE_HEADER as u64,
            version: meta.version,
            offset: word(n, 44, big),
            csize,
            dsize: word(n, 52, big),
            compr: n[56],
            sound: sound && (n[56] == COMPR_ZERO || word(n, 52, big) <= MAX_DSIZE),
        };
        let log = self.inodes.entry(ino).or_default();
        // Sizes and owners from a node that wasn't finished only stand in for missing ones.
        if (data.sound, meta.version) >= (log.sound, log.meta.version) {
            (log.meta, log.sound) = (meta, data.sound);
        }
        if data.dsize > 0 {
            log.nodes.push(data);
        }
        Ok(())
    }

    fn data_crc(&mut self, at: u64, len: u32) -> Result<u32, FilesystemError> {
        let mut data = vec![0u8; len as usize];
        let got = self.read_at(at, &mut data)?;
        Ok(crc32_jffs2(&data[..got]))
    }

    /// A data node's bytes, decompressed.
    fn node_data(&mut self, d: &DataNode) -> Result<Vec<u8>, FilesystemError> {
        let dsize = d.dsize as usize;
        let mut raw = vec![0u8; d.csize as usize];
        if self.read_at(d.at, &mut raw)? != raw.len() {
            return Err(FilesystemError::InvalidData(
                "JFFS2 data node runs past the image".into(),
            ));
        }
        let out = match d.compr {
            COMPR_NONE | COMPR_COPY => raw,
            COMPR_RTIME => rtime_decompress(&raw, dsize),
            COMPR_ZLIB => {
                let mut out = Vec::with_capacity(dsize);
                ZlibDecoder::new(&raw[..])
                    .take(dsize as u64)
                    .read_to_end(&mut out)
                    .map_err(|e| {
                        FilesystemError::InvalidData(format!(
                            "JFFS2 zlib node does not inflate: {e}"
                        ))
                    })?;
                out
            }
            COMPR_LZO => crate::lzo::decompress(&raw, dsize)?,
            other => {
                let name = match other {
                    3 | 5 => "rubin",
                    8 => "LZMA",
                    _ => "an unknown compressor",
                };
                return Err(FilesystemError::Unsupported(format!(
                    "JFFS2 data compressed with {name}"
                )));
            }
        };
        if out.len() != dsize {
            return Err(FilesystemError::InvalidData(format!(
                "JFFS2 node decompresses to {} bytes, not {dsize}",
                out.len()
            )));
        }
        Ok(out)
    }

    /// Stream up to `limit` bytes of an inode's data, newer nodes over older ones.
    fn copy_data(
        &mut self,
        ino: u32,
        limit: u64,
        out: &mut dyn Write,
    ) -> Result<u64, FilesystemError> {
        let Some(InodeLog { meta, nodes, .. }) = self.inodes.get(&ino).cloned() else {
            return Ok(0);
        };
        let mut waiting = nodes;
        waiting.sort_by_key(|d| std::cmp::Reverse(d.offset));
        let mut active: Vec<DataNode> = Vec::new();
        let end_of = |d: &DataNode| u64::from(d.offset) + u64::from(d.dsize);
        let size = u64::from(meta.isize).min(limit);
        let mut done = 0u64;
        while done < size {
            let len = (size - done).min(STRETCH);
            active.retain(|d| end_of(d) > done);
            while waiting
                .last()
                .is_some_and(|d| u64::from(d.offset) < done + len)
            {
                active.extend(waiting.pop().filter(|d| end_of(d) > done));
            }
            active.sort_by_key(|d| d.version);
            let mut part = vec![0u8; len as usize];
            // Bytes only a damaged node held; a good node, older or newer, clears its own.
            let mut lost = vec![false; len as usize];
            for sound in [false, true] {
                for d in active.iter().filter(|d| d.sound == sound) {
                    let start = u64::from(d.offset);
                    let (from, to) = (done.max(start), (done + len).min(end_of(d)));
                    let here = (from - done) as usize..(to - done) as usize;
                    lost[here.clone()].fill(!sound);
                    if !sound {
                        continue;
                    }
                    if d.compr == COMPR_ZERO {
                        part[here].fill(0);
                    } else {
                        let data = self.node_data(d)?;
                        let there = (from - start) as usize..(to - start) as usize;
                        part[here].copy_from_slice(&data[there]);
                    }
                }
            }
            if lost.contains(&true) {
                return Err(FilesystemError::InvalidData(
                    "JFFS2: part of this file is damaged on the flash".into(),
                ));
            }
            out.write_all(&part)?;
            done += len;
        }
        Ok(done)
    }

    fn entry_for(
        &mut self,
        name: String,
        path: String,
        ino: u32,
        dtype: u8,
    ) -> Result<FileEntry, FilesystemError> {
        let meta = self.inodes.get(&ino).map(|m| m.meta).unwrap_or_default();
        let kind = if meta.mode != 0 {
            meta.mode & S_IFMT
        } else {
            dtype_mode(dtype)
        };
        let loc = u64::from(ino);
        let mut fe = match kind {
            S_IFDIR => FileEntry::new_directory(name, path, loc),
            S_IFREG => FileEntry::new_file(name, path, u64::from(meta.isize), loc),
            S_IFLNK => {
                let mut target = Vec::new();
                match self.copy_data(ino, 4096, &mut target) {
                    Ok(_) => {
                        let target = String::from_utf8_lossy(&target).into_owned();
                        FileEntry::new_symlink(name, path, u64::from(meta.isize), loc, target)
                    }
                    Err(_) => FileEntry::new_special(name, path, loc, "unreadable symlink".into()),
                }
            }
            k => {
                let what = match k {
                    S_IFCHR => "char device",
                    S_IFBLK => "block device",
                    S_IFIFO => "fifo",
                    _ => "socket",
                };
                FileEntry::new_special(name, path, loc, what.into())
            }
        };
        if meta.mode != 0 {
            fe.mode = Some(meta.mode);
            fe.uid = Some(u32::from(meta.uid));
            fe.gid = Some(u32::from(meta.gid));
            fe.modified_unix = Some(u64::from(meta.mtime));
        }
        Ok(fe)
    }
}

fn dtype_mode(dtype: u8) -> u32 {
    match dtype {
        4 => S_IFDIR,
        10 => S_IFLNK,
        2 => S_IFCHR,
        6 => S_IFBLK,
        1 => S_IFIFO,
        12 => 0o140000,
        _ => S_IFREG,
    }
}

/// JFFS2's "rtime": each byte is followed by a repeat count copied from that byte's last position.
fn rtime_decompress(input: &[u8], dsize: usize) -> Vec<u8> {
    let mut out = Vec::with_capacity(dsize);
    let mut positions = [0usize; 256];
    let mut pos = 0;
    while out.len() < dsize && pos + 1 < input.len() {
        let value = input[pos];
        let repeat = input[pos + 1] as usize;
        pos += 2;
        out.push(value);
        let start = positions[value as usize];
        positions[value as usize] = out.len();
        for back in (start..).take(repeat) {
            if out.len() >= dsize || back >= out.len() {
                break;
            }
            out.push(out[back]);
        }
    }
    out
}

impl<R: Read + Seek + Send> Filesystem for Jffs2Filesystem<R> {
    fn root(&mut self) -> Result<FileEntry, FilesystemError> {
        Ok(FileEntry::new_directory(
            "/".into(),
            "/".into(),
            u64::from(ROOT_INO),
        ))
    }

    fn list_directory(&mut self, entry: &FileEntry) -> Result<Vec<FileEntry>, FilesystemError> {
        let pino = entry.location as u32;
        let mut kids: Vec<(String, u32, u8)> = self
            .dirents
            .iter()
            .filter(|((p, _), d)| *p == pino && d.ino != 0)
            .map(|((_, n), d)| (String::from_utf8_lossy(n).into_owned(), d.ino, d.dtype))
            .collect();
        kids.sort();
        let base = entry.path.trim_end_matches('/').to_string();
        let mut out = Vec::new();
        for (name, ino, dtype) in kids {
            let path = format!("{base}/{name}");
            out.push(self.entry_for(name, path, ino, dtype)?);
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
        if entry.is_directory() {
            return Err(FilesystemError::InvalidData(format!(
                "{} is a directory",
                entry.path
            )));
        }
        self.copy_data(entry.location as u32, u64::MAX, writer)
    }

    fn volume_label(&self) -> Option<&str> {
        None
    }

    fn fs_type(&self) -> &str {
        if self.big_endian {
            "JFFS2 (big-endian)"
        } else {
            "JFFS2"
        }
    }

    fn total_size(&self) -> u64 {
        self.image_len
    }

    fn used_size(&self) -> u64 {
        self.image_len
    }
}

#[cfg(test)]
mod tests {
    use super::*;
    use std::io::Cursor;

    /// Made by mtd-utils `mkfs.jffs2` from one tree, in four variants; see `tests/fixtures/jffs2`.
    fn fixture(name: &str) -> Vec<u8> {
        let path = format!(
            "{}/../../tests/fixtures/jffs2/{name}.jffs2.zst",
            env!("CARGO_MANIFEST_DIR")
        );
        crate::zstd_compat::decode_capped(&std::fs::read(path).unwrap(), 1 << 20).unwrap()
    }

    fn crc(data: &[u8]) -> u32 {
        let mut c = flate2::Crc::new();
        c.update(data);
        c.sum()
    }

    fn find(fs: &mut Jffs2Filesystem<Cursor<Vec<u8>>>, path: &str) -> FileEntry {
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
    fn every_variant_reads_back_its_source_tree() {
        for (name, fs_type) in [
            ("le", "JFFS2"),
            ("be", "JFFS2 (big-endian)"),
            ("rtime", "JFFS2"),
            ("none", "JFFS2"),
        ] {
            let img = fixture(name);
            assert!(looks_like_jffs2(&mut Cursor::new(&img), 0), "{name}");
            let mut fs = Jffs2Filesystem::open(Cursor::new(img), 0).unwrap();
            assert_eq!(fs.fs_type(), fs_type);
            for (path, len, want) in [
                ("hello.txt", 12, 0x39b0_964e),
                ("empty.bin", 0, 0),
                ("rand.bin", 9000, 0x9a77_f73a),
                ("sparse.bin", 10_004, 0x943d_add3),
                ("sub/text.txt", 20_000, 0xe478_177e),
                ("runs.bin", 12_480, 0xb032_5879),
                ("sub/deeper/leaf.txt", 5, 0x279e_b882),
            ] {
                let e = find(&mut fs, path);
                let data = fs.read_file(&e, usize::MAX).unwrap();
                assert_eq!((data.len(), crc(&data)), (len, want), "{name}:{path}");
            }
            let link = find(&mut fs, "link-to-text");
            assert_eq!(
                link.symlink_target.as_deref(),
                Some("sub/text.txt"),
                "{name}"
            );
            assert_eq!(find(&mut fs, "hello.txt").mode, Some(0o100640), "{name}");
            let empty = find(&mut fs, "emptydir");
            assert!(fs.list_directory(&empty).unwrap().is_empty());
        }
    }

    #[test]
    fn a_newer_dirent_with_ino_0_deletes_the_name() {
        let mut fs = Jffs2Filesystem::open(Cursor::new(fixture("le")), 0).unwrap();
        let key = (ROOT_INO, b"hello.txt".to_vec());
        let v = fs.dirents[&key].version;
        fs.dirents.insert(
            key,
            Dirent {
                version: v + 1,
                ino: 0,
                dtype: 8,
            },
        );
        let root = fs.root().unwrap();
        assert!(!fs
            .list_directory(&root)
            .unwrap()
            .iter()
            .any(|e| e.name == "hello.txt"));
    }

    /// Where the inode's nodes are, as (header position, length, version).
    fn nodes_of(img: &[u8], ino: u32) -> Vec<(usize, usize, u32)> {
        let (mut out, mut at) = (Vec::new(), 0);
        while at + 12 <= img.len() {
            let Some((big, kind, total)) = node_header(&img[at..at + 12]) else {
                at += 4;
                continue;
            };
            if kind == NODE_INODE && word(img, at + 12, big) == ino {
                out.push((at, total as usize, word(img, at + 16, big)));
            }
            at += (total as usize).div_ceil(4) * 4;
        }
        out
    }

    #[test]
    fn a_damaged_node_is_reported_unless_a_good_one_covers_it() {
        let good = fixture("le");
        let mut fs = Jffs2Filesystem::open(Cursor::new(good.clone()), 0).unwrap();
        let ino = find(&mut fs, "rand.bin").location as u32;
        let (at, len, _) = nodes_of(&good, ino)[1];
        let mut img = good.clone();
        img[at + INODE_HEADER + 9] ^= 1;
        let mut fs = Jffs2Filesystem::open(Cursor::new(img.clone()), 0).unwrap();
        let e = find(&mut fs, "rand.bin");
        assert_eq!(e.size, 9000);
        assert!(fs.read_file(&e, usize::MAX).is_err());
        // The same write done again after the failed one.
        img.extend_from_slice(&good[at..at + len]);
        let mut fs = Jffs2Filesystem::open(Cursor::new(img), 0).unwrap();
        let data = fs.read_file(&e, usize::MAX).unwrap();
        assert_eq!((data.len(), crc(&data)), (9000, 0x9a77_f73a));
    }

    #[test]
    fn a_second_filesystem_after_the_first_is_left_alone() {
        let first = fixture("le");
        // Another tree made by the same tool, so its version numbers start over.
        let mut dirent = vec![0u8; 48];
        dirent[..4].copy_from_slice(&[0x85, 0x19, 0x01, 0xE0]);
        dirent[4..8].copy_from_slice(&48u32.to_le_bytes());
        let fs = Jffs2Filesystem::open(Cursor::new(first.clone()), 0).unwrap();
        let version = fs.dirents[&(ROOT_INO, b"hello.txt".to_vec())].version;
        dirent[12..16].copy_from_slice(&ROOT_INO.to_le_bytes());
        dirent[16..20].copy_from_slice(&version.to_le_bytes());
        dirent[20..24].copy_from_slice(&77u32.to_le_bytes());
        (dirent[28], dirent[29]) = (8, 8);
        dirent[40..48].copy_from_slice(b"intruder");
        for (from, to, at) in [(0, 8, 8), (0, 32, 32), (40, 48, 36)] {
            let sum = crc32_jffs2(&dirent[from..to]);
            dirent[at..at + 4].copy_from_slice(&sum.to_le_bytes());
        }
        let mut fs = Jffs2Filesystem::open(Cursor::new([first, dirent].concat()), 0).unwrap();
        let root = fs.root().unwrap();
        let list = fs.list_directory(&root).unwrap();
        assert!(!list.iter().any(|e| e.name == "intruder"));
    }

    #[test]
    fn lzo_nodes_read_back() {
        let mut fs = Jffs2Filesystem::open(Cursor::new(fixture("lzo")), 0).unwrap();
        let text = find(&mut fs, "sub/text.txt");
        let want: Vec<u8> = (0..5000)
            .flat_map(|i| format!("line {i:07}\n").into_bytes())
            .collect();
        assert!(fs.read_file(&text, usize::MAX).unwrap() == want);
    }

    #[test]
    fn rtime_round_trip_of_a_known_stream() {
        // The second "a" copies from just after the first one, which is the "b".
        assert_eq!(rtime_decompress(&[b'a', 0, b'b', 0, b'a', 1], 4), b"abab");
    }

    #[test]
    fn noise_is_not_jffs2() {
        assert!(!looks_like_jffs2(&mut Cursor::new(vec![0xFFu8; 4096]), 0));
        assert!(Jffs2Filesystem::open(Cursor::new(vec![0u8; 4096]), 0).is_err());
    }
}
