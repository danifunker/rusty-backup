//! UBIFS, the flash filesystem that followed JFFS2 on NAND: read, bare or inside a UBI image.
//!
//! Facts come from the kernel's `fs/ubifs/ubifs-media.h` and the UBIFS white paper:
//!
//! - Everything is a node: a 24-byte header (magic, CRC, sequence number, length, type), then the
//!   body, little-endian, on an 8-byte boundary inside one logical eraseblock (LEB).
//! - LEB 0 is the superblock, LEBs 1 and 2 hold copies of the master node, whose latest version
//!   points at the root of the index: a B+tree from key to node address.
//! - A key is an inode number, then 3 bits of type and 29 bits of name hash or 4 KiB block number.
//! - Writes since the last commit are only in the journal. The log lists its eraseblocks; this
//!   reader replays them in sequence order into an overlay consulted before the index, so a dump
//!   of a device that wasn't unmounted shows its newest files.
//! - Data is LZO, raw deflate, zstd or stored. Encrypted files are listed but refused on read.
//!
//! A UBI image with one volume, a UBIFS one, opens as that filesystem. Otherwise the root lists the
//! volumes: UBIFS ones as directories, the rest (kernels, a SquashFS root) as files.

use std::collections::BTreeMap;
use std::io::{Read, Seek, SeekFrom, Write};

use disk_core::entry::{EntryType, FileEntry};
use disk_core::filesystem::{Filesystem, FilesystemError};
use disk_core::unix_common::inode::format_unix_timestamp;

use crate::ubi::{self, crc32_raw, LebMap};

const NODE_MAGIC: u32 = 0x0610_1831;
const CH: usize = 24;
const BLOCK: u64 = 4096;
const ROOT_INO: u32 = 1;
const FIRST_LOG_LEB: u32 = 3;
/// Blocks looked up per index walk while reading a file.
const WINDOW: u64 = 256;
/// Volume number is kept above the inode in `FileEntry::location`; inode 0 is the volume itself.
const VOLUME_SHIFT: u32 = 32;
/// The list of volumes, when there is more than one thing to show.
const VOLUME_LIST: u64 = u64::MAX;

const INO_NODE: u8 = 0;
const DATA_NODE: u8 = 1;
const DENT_NODE: u8 = 2;
const TRUN_NODE: u8 = 4;
const PAD_NODE: u8 = 5;
const SB_NODE: u8 = 6;
const MST_NODE: u8 = 7;
const REF_NODE: u8 = 8;
const IDX_NODE: u8 = 9;
const CS_NODE: u8 = 10;

const INO_KEY: u32 = 0;
const DATA_KEY: u32 = 1 << 29;
const DENT_KEY: u32 = 2 << 29;
const KEY_LOW: u32 = (1 << 29) - 1;
const FL_CRYPT: u32 = 0x40;

/// Inode number, then type and hash or block: the order the index is sorted in.
type Key = (u32, u32);

#[derive(Debug, Clone, Copy)]
struct NodeRef {
    lnum: u32,
    offs: u32,
    len: u32,
}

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
    FilesystemError::InvalidData(format!("UBIFS: {what}"))
}

/// Whether `node` is one whole node of type `kind` with a good CRC and a body of `body` bytes.
fn node_ok(node: &[u8], kind: u8, body: usize) -> bool {
    node.len() >= CH + body
        && le32(node, 0) == NODE_MAGIC
        && le32(node, 16) as usize == node.len()
        && node[20] == kind
        && crc32_raw(&node[8..]) == le32(node, 4)
}

/// Whether a bare UBIFS image (a superblock node) starts at `offset`.
pub fn looks_like_ubifs<R: Read + Seek>(reader: &mut R, offset: u64) -> bool {
    let mut node = vec![0u8; 4096];
    let ok = reader.seek(SeekFrom::Start(offset)).is_ok()
        && reader.read_exact(&mut node).is_ok()
        && node_ok(&node, SB_NODE, 60);
    let _ = reader.seek(SeekFrom::Start(offset));
    ok
}

/// Whether a UBI image or a bare UBIFS image starts at `offset`.
pub fn looks_like_ubi_or_ubifs<R: Read + Seek>(reader: &mut R, offset: u64) -> bool {
    ubi::looks_like_ubi(reader, offset) || looks_like_ubifs(reader, offset)
}

#[derive(Debug, Clone)]
struct Inode {
    size: u64,
    mtime: u64,
    uid: u32,
    gid: u32,
    mode: u32,
    flags: u32,
    data: Vec<u8>,
}

/// One mounted UBIFS volume. The reader is passed in, since volumes of one image share it.
struct Volume {
    map: LebMap,
    root: NodeRef,
    used: u64,
    /// Journalled inode and data nodes, newest first applied last.
    nodes: BTreeMap<Key, NodeRef>,
    /// Journalled directory entries by key and name; inode 0 is a deletion.
    dents: BTreeMap<Key, BTreeMap<Vec<u8>, u32>>,
    /// Indexed data blocks from this one on were cut off by a journalled truncation.
    truncated: BTreeMap<u32, u32>,
}

impl Volume {
    fn mount<R: Read + Seek>(r: &mut R, mut map: LebMap) -> Result<Self, FilesystemError> {
        let mut sb = vec![0u8; 4096];
        map.read(r, 0, 0, &mut sb)?;
        if !node_ok(&sb, SB_NODE, 60) {
            return Err(bad("no superblock node"));
        }
        let (leb_size, leb_cnt) = (u64::from(le32(&sb, 36)), le32(&sb, 40) as usize);
        if leb_size > map.leb_size || leb_size < 4096 || sb[27] != 0 {
            return Err(bad("superblock geometry or key format is not usable"));
        }
        map.leb_size = leb_size;
        if map.lebs.len() < leb_cnt {
            // Trailing eraseblocks never written are simply unmapped.
            map.lebs.resize(leb_cnt.min(1 << 24), None);
        }
        let log_lebs = le32(&sb, 56);
        let mut vol = Volume {
            map,
            root: NodeRef {
                lnum: 0,
                offs: 0,
                len: 0,
            },
            used: 0,
            nodes: BTreeMap::new(),
            dents: BTreeMap::new(),
            truncated: BTreeMap::new(),
        };
        let mut master: Option<Vec<u8>> = None;
        for lnum in 1..=2 {
            vol.scan(r, lnum, 0, |_, node| {
                let newer = master.as_ref().map_or(true, |m| le64(m, 8) < le64(node, 8));
                if node_ok(node, MST_NODE, 80) && newer {
                    master = Some(node.to_vec());
                }
            })?;
        }
        let master = master.ok_or_else(|| bad("no master node"))?;
        vol.root = NodeRef {
            lnum: le32(&master, 48),
            offs: le32(&master, 52),
            len: le32(&master, 56),
        };
        vol.used = (leb_cnt as u64 * leb_size).saturating_sub(le64(&master, 80));
        vol.replay(r, le32(&master, 44), log_lebs, le64(&master, 32))?;
        Ok(vol)
    }

    /// Call `each` with the offset and bytes of every node in a LEB from `from` on.
    fn scan<R: Read + Seek>(
        &self,
        r: &mut R,
        lnum: u32,
        from: u32,
        mut each: impl FnMut(u32, &[u8]),
    ) -> Result<(), FilesystemError> {
        let mut leb = vec![0u8; self.map.leb_size as usize];
        self.map.read(r, lnum, 0, &mut leb)?;
        let mut at = from as usize;
        while at + CH <= leb.len() {
            if le32(&leb, at) != NODE_MAGIC {
                // Up to 7 padding bytes fill gaps too small for a padding node.
                if leb[at] != 0xCE {
                    break;
                }
                at += 8;
                continue;
            }
            let len = le32(&leb, at + 16) as usize;
            if len < CH || at + len > leb.len() {
                break;
            }
            let node = &leb[at..at + len];
            // A half-written node at the tail of the journal ends what can be trusted.
            if crc32_raw(&node[8..]) != le32(node, 4) {
                break;
            }
            let pad = if node[20] == PAD_NODE && len >= CH + 4 {
                le32(node, CH) as usize
            } else {
                each(at as u32, node);
                0
            };
            at = (at + len + pad + 7) & !7;
        }
        Ok(())
    }

    /// Apply every node written since the commit `cmt_no`, in sequence order.
    fn replay<R: Read + Seek>(
        &mut self,
        r: &mut R,
        log_head: u32,
        log_lebs: u32,
        cmt_no: u64,
    ) -> Result<(), FilesystemError> {
        if log_head < FIRST_LOG_LEB || log_head - FIRST_LOG_LEB >= log_lebs {
            return Err(bad("the master node's log position is out of range"));
        }
        let mut commit = None;
        let mut buds: Vec<(u32, u32)> = Vec::new();
        for i in 0..log_lebs {
            let lnum = FIRST_LOG_LEB + (log_head - FIRST_LOG_LEB + i) % log_lebs;
            let mut live = false;
            self.scan(r, lnum, 0, |_, node| {
                let sqnum = le64(node, 8);
                match node[20] {
                    CS_NODE if node.len() >= 32 && le64(node, 24) == cmt_no => {
                        commit = Some(sqnum);
                        live = true;
                    }
                    REF_NODE if node.len() >= 32 && commit.is_some_and(|c| sqnum > c) => {
                        buds.push((le32(node, 24), le32(node, 28)));
                        live = true;
                    }
                    _ => {}
                }
            })?;
            if !live {
                break;
            }
        }

        // (sequence, eraseblock, offset, header-and-fields); data payloads aren't kept.
        let mut pending: Vec<(u64, NodeRef, Vec<u8>)> = Vec::new();
        for (lnum, from) in buds {
            self.scan(r, lnum, from, |offs, node| {
                let keep = match node[20] {
                    INO_NODE | TRUN_NODE | DATA_NODE => 56.min(node.len()).max(CH),
                    DENT_NODE => node.len(),
                    _ => return,
                };
                let mut head = node[..keep].to_vec();
                if node[20] == INO_NODE && node.len() >= 160 {
                    head = node[..160].to_vec();
                }
                let at = NodeRef {
                    lnum,
                    offs,
                    len: node.len() as u32,
                };
                pending.push((le64(node, 8), at, head));
            })?;
        }
        pending.sort_by_key(|p| p.0);
        for (_, at, node) in pending {
            self.apply(at, &node);
        }
        Ok(())
    }

    fn apply(&mut self, at: NodeRef, node: &[u8]) {
        if node.len() < 48 {
            return;
        }
        let key = (le32(node, 24), le32(node, 28));
        match node[20] {
            // A dropped inode (link count 0) has no names left, so nothing can reach its nodes.
            INO_NODE | DATA_NODE => {
                self.nodes.insert(key, at);
            }
            DENT_NODE => {
                if let Some((name, ino)) = parse_dent(node) {
                    self.dents.entry(key).or_default().insert(name, ino);
                }
            }
            TRUN_NODE if node.len() >= 56 => {
                let ino = key.0;
                let first = le64(node, 48).div_ceil(BLOCK).min(u64::from(KEY_LOW)) as u32;
                let cut: Vec<Key> = self
                    .nodes
                    .range((ino, DATA_KEY | first)..=(ino, DATA_KEY | KEY_LOW))
                    .map(|(k, _)| *k)
                    .collect();
                for k in cut {
                    self.nodes.remove(&k);
                }
                let keep = self.truncated.entry(ino).or_insert(first);
                *keep = first.min(*keep);
            }
            _ => {}
        }
    }

    fn node<R: Read + Seek>(
        &self,
        r: &mut R,
        at: NodeRef,
        kind: u8,
        body: usize,
    ) -> Result<Vec<u8>, FilesystemError> {
        if u64::from(at.len) > self.map.leb_size {
            return Err(bad("a node is longer than an eraseblock"));
        }
        let mut node = vec![0u8; at.len as usize];
        self.map.read(r, at.lnum, u64::from(at.offs), &mut node)?;
        if !node_ok(&node, kind, body) {
            return Err(bad(format!(
                "bad node (type {kind}) at eraseblock {} offset {:#x}",
                at.lnum, at.offs
            )));
        }
        Ok(node)
    }

    /// Every indexed leaf with a key in `lo..=hi`, in key order.
    fn indexed<R: Read + Seek>(
        &self,
        r: &mut R,
        lo: Key,
        hi: Key,
    ) -> Result<Vec<(Key, NodeRef)>, FilesystemError> {
        let mut found = Vec::new();
        let mut stack = vec![(self.root, None::<u16>)];
        while let Some((at, below)) = stack.pop() {
            let node = self.node(r, at, IDX_NODE, 4)?;
            let (count, level) = (usize::from(le16(&node, 24)), le16(&node, 26));
            // Levels must fall on the way down, or a corrupt index could loop for ever.
            if below.is_some_and(|b| level >= b) || count == 0 {
                return Err(bad("the index tree is damaged"));
            }
            // Signed images append a hash to each branch, so take the stride from the node.
            let stride = (node.len() - 28) / count;
            if stride < 20 {
                return Err(bad("an index node is too short"));
            }
            let branch = |i: usize| {
                let b = &node[28 + i * stride..];
                let at = NodeRef {
                    lnum: le32(b, 0),
                    offs: le32(b, 4),
                    len: le32(b, 8),
                };
                ((le32(b, 12), le32(b, 16)), at)
            };
            if level == 0 {
                let leaves = (0..count).map(branch);
                found.extend(leaves.filter(|(k, _)| *k >= lo && *k <= hi));
                continue;
            }
            // Equal keys (hash collisions) can straddle two children, hence `<` and not `<=`.
            for i in (0..count).rev() {
                let (key, at) = branch(i);
                let before = i + 1 < count && branch(i + 1).0 < lo;
                if !before && (i == 0 || key <= hi) {
                    stack.push((at, Some(level)));
                }
            }
        }
        Ok(found)
    }

    fn inode<R: Read + Seek>(&self, r: &mut R, ino: u32) -> Result<Inode, FilesystemError> {
        let key = (ino, INO_KEY);
        let at = match self.nodes.get(&key) {
            Some(at) => *at,
            None => self
                .indexed(r, key, key)?
                .first()
                .map(|(_, at)| *at)
                .ok_or_else(|| bad(format!("inode {ino} is missing")))?,
        };
        let n = self.node(r, at, INO_NODE, 136)?;
        let len = (le32(&n, 112) as usize).min(n.len() - 160);
        Ok(Inode {
            size: le64(&n, 48),
            mtime: le64(&n, 72),
            uid: le32(&n, 96),
            gid: le32(&n, 100),
            mode: le32(&n, 104),
            flags: le32(&n, 108),
            data: n[160..160 + len].to_vec(),
        })
    }

    fn names<R: Read + Seek>(
        &self,
        r: &mut R,
        dir: u32,
    ) -> Result<BTreeMap<Vec<u8>, u32>, FilesystemError> {
        let (lo, hi) = ((dir, DENT_KEY), (dir, DENT_KEY | KEY_LOW));
        let mut names = BTreeMap::new();
        for (_, at) in self.indexed(r, lo, hi)? {
            let node = self.node(r, at, DENT_NODE, 32)?;
            if let Some((name, ino)) = parse_dent(&node) {
                names.insert(name, ino);
            }
        }
        for (_, newer) in self.dents.range(lo..=hi) {
            for (name, ino) in newer {
                names.insert(name.clone(), *ino);
            }
        }
        names.retain(|_, ino| *ino != 0);
        Ok(names)
    }

    fn copy_data<R: Read + Seek>(
        &self,
        r: &mut R,
        ino: u32,
        limit: u64,
        out: &mut dyn Write,
    ) -> Result<u64, FilesystemError> {
        let inode = self.inode(r, ino)?;
        if inode.flags & FL_CRYPT != 0 {
            return Err(FilesystemError::Unsupported(
                "UBIFS: this file is encrypted".into(),
            ));
        }
        let len = inode.size.min(limit);
        if len.div_ceil(BLOCK) > u64::from(KEY_LOW) + 1 {
            return Err(bad("the file size is out of range"));
        }
        let cut = self.truncated.get(&ino).copied().unwrap_or(u32::MAX);
        let mut done = 0u64;
        while done < len {
            let first = (done / BLOCK) as u32;
            let last = (len.div_ceil(BLOCK) - 1).min(u64::from(first) + WINDOW - 1) as u32;
            let (lo, hi) = ((ino, DATA_KEY | first), (ino, DATA_KEY | last));
            let mut blocks: BTreeMap<u32, NodeRef> = self
                .indexed(r, lo, hi)?
                .into_iter()
                .map(|((_, k), at)| (k & KEY_LOW, at))
                .filter(|(block, _)| *block < cut)
                .collect();
            blocks.extend(
                self.nodes
                    .range(lo..=hi)
                    .map(|(k, at)| (k.1 & KEY_LOW, *at)),
            );
            for block in first..=last {
                let mut data = match blocks.get(&block) {
                    Some(at) => decode_block(&self.node(r, *at, DATA_NODE, 24)?)?,
                    None => Vec::new(),
                };
                let want = (len - done).min(BLOCK);
                data.resize(want as usize, 0);
                out.write_all(&data)?;
                done += want;
            }
        }
        Ok(done)
    }
}

/// Name and inode of a directory-entry node.
fn parse_dent(node: &[u8]) -> Option<(Vec<u8>, u32)> {
    if node.len() < 56 {
        return None;
    }
    let name = node.get(56..56 + usize::from(le16(node, 50)))?;
    Some((name.to_vec(), u32::try_from(le64(node, 40)).ok()?))
}

fn decode_block(node: &[u8]) -> Result<Vec<u8>, FilesystemError> {
    let (size, body) = (le32(node, 40) as usize, &node[48..]);
    if size > BLOCK as usize {
        return Err(bad("a data node is larger than a block"));
    }
    let data = match le16(node, 44) {
        0 => body.to_vec(),
        1 => crate::lzo::decompress(body, size)?,
        2 => {
            let mut out = Vec::with_capacity(size);
            let plain = flate2::read::DeflateDecoder::new(body);
            plain.take(size as u64 + 1).read_to_end(&mut out)?;
            out
        }
        3 => crate::zstd_compat::decode_capped(body, size)?,
        other => {
            return Err(FilesystemError::Unsupported(format!(
                "UBIFS: unknown compressor {other}"
            )))
        }
    };
    if data.len() != size {
        return Err(bad("a data node decompressed to the wrong size"));
    }
    Ok(data)
}

enum Content {
    Ubifs(Volume),
    Raw {
        map: LebMap,
        size: u64,
        /// Why a UBIFS volume is only offered as its raw bytes.
        fault: Option<String>,
    },
    /// Named in the volume table, with nothing in the image: never written, or lost.
    Empty,
}

pub struct UbifsFilesystem<R> {
    reader: R,
    volumes: Vec<(String, Content)>,
    total: u64,
    used: u64,
    label: Option<String>,
    kind: &'static str,
}

impl<R: Read + Seek> UbifsFilesystem<R> {
    pub fn open(mut reader: R, partition_offset: u64) -> Result<Self, FilesystemError> {
        if !ubi::looks_like_ubi(&mut reader, partition_offset) {
            return Self::open_bare(reader, partition_offset);
        }
        let dev = ubi::attach(&mut reader, partition_offset)?;
        let mut volumes = Vec::new();
        let alone = dev.volumes.len() == 1;
        for v in dev.volumes {
            let mut head = [0u8; 24];
            let mut fault = v.map.read(&mut reader, 0, 0, &mut head).err();
            let mut mounted = None;
            if fault.is_none() && le32(&head, 0) == NODE_MAGIC {
                match Volume::mount(&mut reader, v.map.clone()) {
                    Ok(vol) => mounted = Some(vol),
                    Err(e) if alone => return Err(e),
                    Err(e) => fault = Some(e),
                }
            }
            let content = match mounted {
                Some(vol) => Content::Ubifs(vol),
                None => Content::Raw {
                    map: v.map,
                    size: v.size,
                    fault: fault.map(|e| e.to_string()),
                },
            };
            volumes.push((v.name, content));
        }
        volumes.extend(dev.empty.into_iter().map(|name| (name, Content::Empty)));
        let single = matches!(volumes[..], [(_, Content::Ubifs(_))]);
        Ok(Self {
            reader,
            total: dev.pebs * dev.peb_size,
            used: dev.mapped * dev.peb_size,
            label: single.then(|| volumes[0].0.clone()),
            kind: if single { "ubifs" } else { "ubi" },
            volumes,
        })
    }

    fn open_bare(mut reader: R, offset: u64) -> Result<Self, FilesystemError> {
        let mut sb = [0u8; 44];
        reader.seek(SeekFrom::Start(offset))?;
        reader.read_exact(&mut sb)?;
        let (leb_size, count) = (u64::from(le32(&sb, 36)), le32(&sb, 40));
        let len = reader.seek(SeekFrom::End(0))?.saturating_sub(offset);
        if le32(&sb, 0) != NODE_MAGIC || leb_size == 0 {
            return Err(FilesystemError::Parse("no UBI or UBIFS image".into()));
        }
        // The last LEB of an image file may be cut short; an offset past the end is unmapped.
        let count = u64::from(count).min(len / leb_size);
        let map = LebMap {
            leb_size,
            lebs: (0..count).map(|n| Some(offset + n * leb_size)).collect(),
            is_static: false,
        };
        let vol = Volume::mount(&mut reader, map)?;
        Ok(Self {
            reader,
            total: count * leb_size,
            used: vol.used.min(count * leb_size),
            label: None,
            kind: "ubifs",
            volumes: vec![("ubifs".into(), Content::Ubifs(vol))],
        })
    }

    fn split(&self, entry: &FileEntry) -> Result<(usize, u32), FilesystemError> {
        let index = (entry.location >> VOLUME_SHIFT) as usize;
        if index >= self.volumes.len() {
            return Err(bad(format!("{} is not in a volume", entry.path)));
        }
        Ok((index, entry.location as u32))
    }

    fn copy(
        &mut self,
        entry: &FileEntry,
        limit: u64,
        out: &mut dyn Write,
    ) -> Result<u64, FilesystemError> {
        let (index, ino) = self.split(entry)?;
        match &self.volumes[index].1 {
            Content::Empty => Err(bad(format!("{} has no data in the image", entry.path))),
            Content::Ubifs(vol) => vol.copy_data(&mut self.reader, ino, limit, out),
            Content::Raw { map, size, .. } => {
                let len = (*size).min(limit);
                let mut buf = vec![0u8; map.leb_size.min(1 << 16) as usize];
                let mut done = 0u64;
                while done < len {
                    let offs = done % map.leb_size;
                    let n = (len - done).min(map.leb_size - offs).min(buf.len() as u64) as usize;
                    let lnum = (done / map.leb_size) as u32;
                    map.read(&mut self.reader, lnum, offs, &mut buf[..n])?;
                    out.write_all(&buf[..n])?;
                    done += n as u64;
                }
                Ok(done)
            }
        }
    }
}

fn entry_for(name: String, path: String, location: u64, inode: Inode) -> FileEntry {
    let mut special = None;
    let mut target = None;
    let kind = match inode.mode & 0xF000 {
        0x4000 => EntryType::Directory,
        0x8000 => EntryType::File,
        0xA000 => {
            target = Some(String::from_utf8_lossy(&inode.data).into_owned());
            EntryType::Symlink
        }
        other => {
            let what = match other {
                0x2000 => "char device",
                0x6000 => "block device",
                0x1000 => "fifo",
                _ => "socket",
            };
            special = Some(what.to_string());
            EntryType::Special
        }
    };
    FileEntry {
        modified: Some(format_unix_timestamp(inode.mtime as i64)),
        modified_unix: Some(inode.mtime),
        symlink_target: target,
        special_type: special,
        mode: Some(inode.mode),
        uid: Some(inode.uid),
        gid: Some(inode.gid),
        ..FileEntry::bare(name, path, kind, inode.size, location)
    }
}

impl<R: Read + Seek + Send> Filesystem for UbifsFilesystem<R> {
    fn root(&mut self) -> Result<FileEntry, FilesystemError> {
        let at = if self.kind == "ubifs" {
            u64::from(ROOT_INO)
        } else {
            VOLUME_LIST
        };
        Ok(FileEntry::new_directory("/".into(), "/".into(), at))
    }

    fn list_directory(&mut self, entry: &FileEntry) -> Result<Vec<FileEntry>, FilesystemError> {
        let base = entry.path.trim_end_matches('/').to_string();
        if entry.location == VOLUME_LIST {
            let list = self.volumes.iter().enumerate();
            return Ok(list
                .map(|(i, (name, content))| {
                    let (path, at) = (format!("{base}/{name}"), (i as u64) << VOLUME_SHIFT);
                    match content {
                        Content::Ubifs(_) => {
                            FileEntry::new_directory(name.clone(), path, at | u64::from(ROOT_INO))
                        }
                        Content::Empty => FileEntry::new_special(
                            name.clone(),
                            path,
                            at,
                            "volume with no data".into(),
                        ),
                        Content::Raw { size, fault, .. } => FileEntry {
                            native_attrs: fault.clone(),
                            ..FileEntry::new_file(name.clone(), path, *size, at)
                        },
                    }
                })
                .collect());
        }
        let (index, dir) = self.split(entry)?;
        let Content::Ubifs(vol) = &self.volumes[index].1 else {
            return Err(bad(format!("{} is not a directory", entry.path)));
        };
        let r = &mut self.reader;
        if vol.inode(r, dir)?.mode & 0xF000 != 0x4000 {
            return Err(bad(format!("{} is not a directory", entry.path)));
        }
        let mut out = Vec::new();
        for (raw, ino) in vol.names(r, dir)? {
            let name = String::from_utf8_lossy(&raw).into_owned();
            let path = format!("{base}/{name}");
            let at = (index as u64) << VOLUME_SHIFT | u64::from(ino);
            out.push(match vol.inode(r, ino) {
                Ok(inode) => entry_for(name, path, at, inode),
                Err(_) => FileEntry::new_special(name, path, at, "unreadable inode".into()),
            });
        }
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
        if entry.is_directory() {
            return Err(bad(format!("{} is a directory", entry.path)));
        }
        self.copy(entry, u64::MAX, writer)
    }

    fn volume_label(&self) -> Option<&str> {
        self.label.as_deref()
    }

    fn fs_type(&self) -> &str {
        self.kind
    }

    fn total_size(&self) -> u64 {
        self.total
    }

    fn used_size(&self) -> u64 {
        self.used
    }

    fn last_data_byte(&mut self) -> Result<u64, FilesystemError> {
        Ok(self.total)
    }
}

#[cfg(test)]
mod tests {
    use super::*;
    use std::io::Cursor;

    /// Made by mtd-utils 2.3.0 (`mkfs.ubifs -x ...`, `ubinize`); see the fixture map.
    fn fixture(name: &str) -> Vec<u8> {
        let path = format!(
            "{}/../../tests/fixtures/ubifs/{name}.zst",
            env!("CARGO_MANIFEST_DIR")
        );
        crate::zstd_compat::decode_capped(&std::fs::read(path).unwrap(), 1 << 20).unwrap()
    }

    type Fs = UbifsFilesystem<Cursor<Vec<u8>>>;

    fn open(img: Vec<u8>) -> Fs {
        assert!(looks_like_ubi_or_ubifs(&mut Cursor::new(&img), 0));
        UbifsFilesystem::open(Cursor::new(img), 0).unwrap()
    }

    fn find(fs: &mut Fs, path: &str) -> FileEntry {
        let mut dir = fs.root().unwrap();
        for part in path.split('/') {
            let found = fs.list_directory(&dir).unwrap();
            dir = found
                .into_iter()
                .find(|e| e.name == part)
                .unwrap_or_else(|| panic!("{path}: no {part}"));
        }
        dir
    }

    fn read(fs: &mut Fs, path: &str) -> Vec<u8> {
        let e = find(fs, path);
        fs.read_file(&e, usize::MAX).unwrap()
    }

    fn text() -> Vec<u8> {
        (0..5000)
            .flat_map(|i| format!("line {i:07}\n").into_bytes())
            .collect()
    }

    fn check_tree(fs: &mut Fs, base: &str) {
        assert_eq!(read(fs, &format!("{base}hello.txt")), b"hello ubifs\n");
        assert!(read(fs, &format!("{base}sub/text.txt")) == text());
        assert!(read(fs, &format!("{base}hardlink.txt")) == text());
        assert_eq!(read(fs, &format!("{base}rand.bin")).len(), 12_345);
        let holes = read(fs, &format!("{base}holes.bin"));
        assert_eq!(holes.len(), 40_004);
        assert!(holes[..40_000].iter().all(|&b| b == 0) && &holes[40_000..] == b"tail");
        assert!(read(fs, &format!("{base}empty.bin")).is_empty());
        let link = find(fs, &format!("{base}link-to-text"));
        assert_eq!(link.symlink_target.as_deref(), Some("sub/text.txt"));
        assert_eq!(link.modified_unix, Some(1_000_000_000));
        // 121 entries need more than one index node.
        let deep = find(fs, &format!("{base}sub/deeper"));
        assert_eq!(fs.list_directory(&deep).unwrap().len(), 121);
        assert_eq!(read(fs, &format!("{base}sub/deeper/f77")), b"file 77\n");
        let empty = find(fs, &format!("{base}emptydir"));
        assert!(fs.list_directory(&empty).unwrap().is_empty());
    }

    #[test]
    fn every_compressor_reads_back() {
        for name in ["lzo.ubifs", "zlib.ubifs", "zstd.ubifs", "none.ubifs"] {
            let mut fs = open(fixture(name));
            assert_eq!(fs.fs_type(), "ubifs");
            check_tree(&mut fs, "");
        }
    }

    #[test]
    fn ubi_image_lists_its_volumes() {
        let mut fs = open(fixture("two-volumes.ubi"));
        assert_eq!(fs.fs_type(), "ubi");
        check_tree(&mut fs, "rootfs/");
        let config = read(&mut fs, "config");
        assert!(config == read(&mut fs, "rootfs/rand.bin"));
    }

    #[test]
    fn a_lone_ubifs_volume_opens_as_itself() {
        let mut fs = open(fixture("one-volume.ubi"));
        assert_eq!((fs.fs_type(), fs.volume_label()), ("ubifs", Some("rootfs")));
        check_tree(&mut fs, "");
    }

    /// The eraseblock size of a UBI image, and where a volume's eraseblock `lnum` keeps its data.
    fn peb_of(img: &[u8], volume: &str, lnum: usize) -> (usize, usize) {
        let dev = ubi::attach(&mut Cursor::new(img), 0).unwrap();
        let found = dev.volumes.iter().find(|v| v.name == volume).unwrap();
        (
            dev.peb_size as usize,
            found.map.lebs[lnum].unwrap() as usize,
        )
    }

    #[test]
    fn a_bad_block_or_a_second_partition_does_not_confuse_the_scan() {
        let good = fixture("one-volume.ubi");
        let peb = peb_of(&good, "rootfs", 0).0;
        // A skipped bad block right after the first one.
        let mut img = good[..peb].to_vec();
        img.resize(2 * peb, 0xFF);
        img.extend_from_slice(&good[peb..]);
        check_tree(&mut open(img), "");
        // Another image, whose volume 0 has newer sequence numbers.
        let mut other = good.clone();
        for block in other.chunks_mut(peb) {
            if !block.starts_with(b"UBI#") {
                continue;
            }
            let vid = u32::from_be_bytes(block[16..20].try_into().unwrap()) as usize;
            let data = u32::from_be_bytes(block[20..24].try_into().unwrap()) as usize;
            block[24] ^= 0x55;
            block[data..].fill(0);
            block[vid + 40] = 1;
            for at in [0, vid] {
                let crc = crc32_raw(&block[at..at + 60]);
                block[at + 60..at + 64].copy_from_slice(&crc.to_be_bytes());
            }
        }
        check_tree(&mut open([good, other].concat()), "");
    }

    #[test]
    fn a_damaged_volume_leaves_the_others_readable() {
        let good = fixture("two-volumes.ubi");
        // Both master nodes gone: the volume is offered as raw bytes, with the reason.
        let mut img = good.clone();
        for lnum in 1..=2 {
            let (peb, data) = peb_of(&good, "rootfs", lnum);
            img[data..data.next_multiple_of(peb)].fill(0xFF);
        }
        let mut fs = open(img);
        let rootfs = find(&mut fs, "rootfs");
        assert!(rootfs.native_attrs.unwrap().contains("master"));
        assert!(!read(&mut fs, "config").is_empty());
        // A static volume that lost an eraseblock must not read as if it were whole.
        let (peb, data) = peb_of(&good, "config", 0);
        let mut img = good;
        img[data / peb * peb..data].fill(0xFF);
        let mut fs = open(img);
        let root = fs.root().unwrap();
        let list = fs.list_directory(&root).unwrap();
        let config = list.iter().find(|e| e.name == "config").unwrap();
        assert!(fs.read_file(config, usize::MAX).is_err());
        check_tree(&mut fs, "rootfs/");
    }

    /// Raw NAND copied while the kernel still had it mounted, so its last changes are journal-only.
    #[test]
    fn a_dump_of_a_mounted_device_shows_its_newest_files() {
        let path = format!(
            "{}/../../tests/fixtures/ubifs/live-nand.ubi.zst",
            env!("CARGO_MANIFEST_DIR")
        );
        let img =
            crate::zstd_compat::decode_capped(&std::fs::read(path).unwrap(), 1 << 24).unwrap();
        let mut fs = open(img);
        let root = fs.root().unwrap();
        let names: Vec<String> = fs
            .list_directory(&root)
            .unwrap()
            .into_iter()
            .map(|e| e.name)
            .collect();
        assert!(!names.contains(&"hello.txt".to_string()), "{names:?}");
        assert_eq!(read(&mut fs, "new.txt"), b"written after the commit\n");
        assert_eq!(read(&mut fs, "moved.txt"), b"leaf\n");
        assert_eq!(read(&mut fs, "newdir/x"), b"x\n");
        assert_eq!(read(&mut fs, "rand.bin").len(), 5000);
        let mut longer = text();
        longer.extend_from_slice(b"appended\n");
        assert!(read(&mut fs, "sub/text.txt") == longer);
    }

    fn node(kind: u8, sqnum: u64, body: &[u8]) -> Vec<u8> {
        let mut n = vec![0u8; CH];
        n[..4].copy_from_slice(&NODE_MAGIC.to_le_bytes());
        n[8..16].copy_from_slice(&sqnum.to_le_bytes());
        n[16..20].copy_from_slice(&((CH + body.len()) as u32).to_le_bytes());
        n[20] = kind;
        n.extend_from_slice(body);
        let crc = crc32_raw(&n[8..]);
        n[4..8].copy_from_slice(&crc.to_le_bytes());
        n
    }

    fn key(ino: u32, low: u32) -> Vec<u8> {
        let mut k = vec![0u8; 16];
        k[..4].copy_from_slice(&ino.to_le_bytes());
        k[4..8].copy_from_slice(&low.to_le_bytes());
        k
    }

    #[test]
    fn journalled_writes_override_the_index() {
        let img = fixture("none.ubifs");
        let mut fs = open(img.clone());
        let hello = find(&mut fs, "hello.txt").location as u32;
        let big = find(&mut fs, "rand.bin").location as u32;
        let Content::Ubifs(vol) = &fs.volumes[0].1 else {
            panic!("not UBIFS")
        };
        // The hash of an existing name comes from its own entry in the index.
        let mut r = Cursor::new(img.clone());
        let leaves = vol
            .indexed(&mut r, (1, DENT_KEY), (1, DENT_KEY | KEY_LOW))
            .unwrap();
        let hello_key = leaves
            .iter()
            .find(|(_, at)| {
                let n = vol
                    .node(&mut Cursor::new(&img), *at, DENT_NODE, 32)
                    .unwrap();
                parse_dent(&n).unwrap().0 == b"hello.txt"
            })
            .unwrap()
            .0;
        let old = vol.nodes.len();
        assert_eq!(old, 0, "a fresh mkfs image has an empty journal");

        let dent = |low: u32, ino: u64, name: &[u8]| {
            let mut b = key(1, low);
            b.extend_from_slice(&ino.to_le_bytes());
            b.extend_from_slice(&[0, 0]);
            b.extend_from_slice(&(name.len() as u16).to_le_bytes());
            b.extend_from_slice(&[0; 4]);
            b.extend_from_slice(name);
            b.push(0);
            b
        };
        let mut trunc = big.to_le_bytes().to_vec();
        trunc.extend_from_slice(&[0; 12]);
        trunc.extend_from_slice(&12_345u64.to_le_bytes());
        trunc.extend_from_slice(&4096u64.to_le_bytes());
        // Written out of order: the sequence number decides, not the position.
        let nodes = [
            node(DENT_NODE, 1 << 40, &dent(hello_key.1, 0, b"hello.txt")),
            node(TRUN_NODE, (1 << 40) + 3, &trunc),
            node(
                DENT_NODE,
                (1 << 40) + 2,
                &dent(DENT_KEY | 5, hello.into(), b"renamed.txt"),
            ),
        ];
        let Content::Ubifs(vol) = &mut fs.volumes[0].1 else {
            panic!("not UBIFS")
        };
        // Add an eraseblock to the volume, put them there as a bud and reference it from the log.
        let leb = vol.map.leb_size as usize;
        let bud = vol.map.lebs.len();
        let mut img = img;
        img.resize((bud + 1) * leb, 0xFF);
        img[40..44].copy_from_slice(&(bud as u32 + 1).to_le_bytes());
        let crc = crc32_raw(&img[8..4096]);
        img[4..8].copy_from_slice(&crc.to_le_bytes());
        let mut at = bud * leb;
        for n in &nodes {
            img[at..at + n.len()].copy_from_slice(n);
            let end = (at + n.len() + 7) & !7;
            img[at + n.len()..end].fill(0);
            at = end;
        }
        let mut cs = None;
        vol.scan(&mut Cursor::new(&img), 3, 0, |offs, n| {
            if n[20] == CS_NODE {
                cs = Some((offs, le64(n, 8), le64(n, 24)));
            }
        })
        .unwrap();
        let (_, cs_sqnum, cmt_no) = cs.expect("mkfs writes a commit-start node");
        let mut reference = Vec::new();
        reference.extend_from_slice(&(bud as u32).to_le_bytes());
        reference.extend_from_slice(&[0; 36]);
        let log = [
            node(CS_NODE, cs_sqnum, &cmt_no.to_le_bytes()),
            node(REF_NODE, cs_sqnum + 1, &reference),
        ]
        .concat();
        img[3 * leb..4 * leb].fill(0xFF);
        img[3 * leb..3 * leb + log.len()].copy_from_slice(&log);

        let mut fs = open(img);
        let root = fs.root().unwrap();
        let names: Vec<String> = fs
            .list_directory(&root)
            .unwrap()
            .into_iter()
            .map(|e| e.name)
            .collect();
        assert!(!names.contains(&"hello.txt".to_string()), "{names:?}");
        assert_eq!(read(&mut fs, "renamed.txt"), b"hello ubifs\n");
        let cut = read(&mut fs, "rand.bin");
        assert!(cut[4096..].iter().all(|&b| b == 0) && cut[..4096].iter().any(|&b| b != 0));
    }
}
