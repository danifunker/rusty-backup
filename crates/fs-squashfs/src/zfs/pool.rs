//! The storage pool layer: vdev labels, uberblocks, block pointers and checksums.

use std::collections::HashMap;
use std::io::{Read, Seek, SeekFrom};
use std::sync::Arc;

use disk_core::filesystem::FilesystemError;

use super::{bad, be32, compress, le32, unsupported};

const LABEL: u64 = 256 << 10;
const NVLIST_AT: u64 = 16 << 10;
const NVLIST_LEN: usize = 112 << 10;
const RING_AT: usize = 128 << 10;
/// Block addresses count from after the two front labels and the boot area.
const DATA_START: u64 = 4 << 20;
/// Both labels at the end of the device.
const BACK_LABELS: u64 = 2 * LABEL;
const UBERBLOCK: u64 = 0x00BA_B10C;
const GANG_MAGIC: u64 = 0x0210_DA7A_B10C_7A11;
pub(super) const BLKPTR: usize = 128;
const MAX_BLOCK: usize = 16 << 20;
/// Decoded metadata blocks kept, at most 128 KiB each.
const CACHED: usize = 256;
const CACHE_LIMIT: usize = 128 << 10;

/// Features a reader has to understand, and this one does.
const READABLE: &[&str] = &[
    "com.datto:encryption",
    "com.delphix:embedded_data",
    "com.delphix:extensible_dataset",
    "com.delphix:head_errlog",
    "com.delphix:hole_birth",
    "com.klarasystems:large_microzap",
    "com.klarasystems:vdev_zaps_v2",
    "com.fudosecurity:block_cloning",
    "org.freebsd:zstd_compress",
    "org.illumos:edonr",
    "org.illumos:lz4_compress",
    "org.illumos:sha512",
    "org.illumos:skein",
    "org.open-zfs:large_blocks",
    "org.openzfs:blake3",
    "org.zfsonlinux:large_dnode",
    "com.datto:bookmark_v2",
    "org.zfsonlinux:longname",
];

/// Bytes that are to be read in the byte order of the machine that wrote them.
#[derive(Clone)]
pub(super) struct Block {
    pub data: Arc<Vec<u8>>,
    pub little: bool,
}

impl Block {
    pub fn u16(&self, at: usize) -> u16 {
        let b = [self.data[at], self.data[at + 1]];
        if self.little {
            u16::from_le_bytes(b)
        } else {
            u16::from_be_bytes(b)
        }
    }

    pub fn u32(&self, at: usize) -> u32 {
        if self.little {
            le32(&self.data, at)
        } else {
            be32(&self.data, at)
        }
    }

    pub fn u64(&self, at: usize) -> u64 {
        word(&self.data, at, self.little)
    }

    /// The part from `at`, `len` bytes long.
    pub fn part(&self, at: usize, len: usize) -> Block {
        Block {
            data: Arc::new(self.data[at..at + len].to_vec()),
            little: self.little,
        }
    }
}

pub(super) fn word(b: &[u8], at: usize, little: bool) -> u64 {
    if little {
        u64::from(le32(b, at)) | u64::from(le32(b, at + 4)) << 32
    } else {
        u64::from(be32(b, at)) << 32 | u64::from(be32(b, at + 4))
    }
}

/// A block pointer, its words already in this machine's order.
#[derive(Clone, Copy)]
pub(super) struct BlockPtr {
    words: [u64; 16],
}

impl BlockPtr {
    pub fn read(from: &Block, at: usize) -> Self {
        let mut words = [0; 16];
        for (i, w) in words.iter_mut().enumerate() {
            *w = from.u64(at + i * 8);
        }
        Self { words }
    }

    fn prop(&self, shift: u32, bits: u32) -> u64 {
        self.words[6] >> shift & ((1 << bits) - 1)
    }

    #[cfg(test)]
    pub fn copies(&self) -> Vec<u64> {
        let all = self.words[..6].chunks(2).filter(|c| c[1] != 0);
        all.map(|c| DATA_START + c[1] * 512).collect()
    }

    fn is_embedded(&self) -> bool {
        self.prop(39, 1) != 0
    }

    pub fn is_hole(&self) -> bool {
        !self.is_embedded() && self.words[0] == 0 && self.words[1] == 0
    }

    /// The block's size once unpacked.
    pub fn size(&self) -> usize {
        if self.is_embedded() {
            self.prop(0, 25) as usize + 1
        } else {
            (self.prop(0, 16) as usize + 1) * 512
        }
    }

    pub fn level(&self) -> u64 {
        self.prop(56, 5)
    }

    fn is_encrypted(&self) -> bool {
        // Indirect blocks and the object set only carry a MAC; their contents are plain.
        !self.is_embedded() && self.prop(61, 1) != 0 && self.level() == 0 && self.prop(48, 8) != 11
    }
}

enum Checksum {
    Good,
    Bad,
    /// A method not checked here, or none at all.
    Unknown,
}

fn verify(method: u64, data: &[u8], little: bool, want: &[u64]) -> Checksum {
    let sum = match method {
        // The embedded kinds (labels, gang headers, ZIL) are handled where they are read.
        6 => {
            let (mut a, mut b) = ([0u64; 2], [0u64; 2]);
            for pair in data.chunks_exact(16) {
                for i in 0..2 {
                    a[i] = a[i].wrapping_add(word(pair, i * 8, little));
                    b[i] = b[i].wrapping_add(a[i]);
                }
            }
            [a[0], a[1], b[0], b[1]]
        }
        7 => {
            let mut s = [0u64; 4];
            for w in data.chunks_exact(4) {
                let w = if little { le32(w, 0) } else { be32(w, 0) };
                s[0] = s[0].wrapping_add(u64::from(w));
                for i in 1..4 {
                    s[i] = s[i].wrapping_add(s[i - 1]);
                }
            }
            s
        }
        _ => return Checksum::Unknown,
    };
    if sum[..] == want[..] {
        Checksum::Good
    } else {
        Checksum::Bad
    }
}

pub(super) struct Pool<R> {
    reader: R,
    base: u64,
    pub name: String,
    pub size: u64,
    /// The block pointer of the pool's own object set.
    pub root: BlockPtr,
    cache: HashMap<(u64, u64), Block>,
}

impl<R: Read + Seek> Pool<R> {
    pub fn open(mut reader: R, base: u64) -> Result<Self, FilesystemError> {
        let (label, mut raw) = read_labels(&mut reader, base)?;
        let tree = label
            .tree
            .ok_or_else(|| bad("the label has no vdev tree"))?;
        if label.children > 1 {
            return Err(unsupported(format!(
                "the pool \"{}\" is spread over {} devices; one of them can't be read alone",
                label.name, label.children
            )));
        }
        if !matches!(&tree.kind[..], "disk" | "file" | "mirror") {
            return Err(unsupported(format!(
                "the pool \"{}\" is a {} set; one disk of it can't be read alone",
                label.name, tree.kind
            )));
        }
        if let Some(f) = label.features.iter().find(|f| !READABLE.contains(&&f[..])) {
            return Err(unsupported(format!(
                "the pool \"{}\" uses the feature {f}, which is not supported",
                label.name
            )));
        }
        let slot = 1usize << tree.ashift.clamp(10, 13);
        let mut found: Vec<(u64, u64, BlockPtr)> = Vec::new();
        for ring in raw.drain(..) {
            for at in (0..RING_AT).step_by(slot) {
                let little = match word(&ring, at, true) {
                    UBERBLOCK => true,
                    n if n.swap_bytes() == UBERBLOCK => false,
                    _ => continue,
                };
                let ub = Block {
                    data: Arc::new(ring[at..at + 1024].to_vec()),
                    little,
                };
                found.push((ub.u64(16), ub.u64(32), BlockPtr::read(&ub, 40)));
            }
        }
        // Newest first. One caught half-written points at a block that fails its checksum.
        found.sort_by_key(|&(txg, time, _)| std::cmp::Reverse((txg, time)));
        let newest = found.first().ok_or_else(|| bad("no uberblock"))?.2;
        let mut pool = Self {
            reader,
            base,
            name: label.name,
            size: tree.asize.saturating_add(DATA_START + BACK_LABELS),
            root: newest,
            cache: HashMap::new(),
        };
        let mut first_error = None;
        for (_, _, ptr) in found {
            match pool.read(&ptr) {
                Ok(_) => {
                    pool.root = ptr;
                    return Ok(pool);
                }
                Err(e) => first_error = first_error.or(Some(e)),
            }
        }
        Err(first_error.unwrap_or_else(|| bad("no usable uberblock")))
    }

    /// Read, check and unpack the block `ptr` names.
    pub fn read(&mut self, ptr: &BlockPtr) -> Result<Block, FilesystemError> {
        let size = ptr.size();
        let little = ptr.prop(63, 1) != 0;
        if size > MAX_BLOCK {
            return Err(bad("a block pointer names an impossible size"));
        }
        if ptr.is_hole() {
            let data = Arc::new(vec![0; size]);
            return Ok(Block { data, little });
        }
        if ptr.is_encrypted() {
            return Err(unsupported("the dataset is encrypted".into()));
        }
        let method = ptr.prop(32, 7) as u8;
        if ptr.is_embedded() {
            if ptr.prop(40, 8) != 0 {
                return Err(bad("a block pointer embeds something other than data"));
            }
            let len = ptr.prop(25, 7) as usize + 1;
            // Every word but the properties and the birth time holds data.
            let payload = (0..16).filter(|i| !matches!(i, 6 | 10));
            let mut raw: Vec<u8> = payload.flat_map(|i| ptr.words[i].to_le_bytes()).collect();
            if len > raw.len() {
                return Err(bad("an embedded block is too long"));
            }
            raw.truncate(len);
            let data = Arc::new(compress::unpack(method, raw, size)?);
            return Ok(Block { data, little });
        }
        let key = (ptr.words[0], ptr.words[1]);
        if let Some(hit) = self.cache.get(&key).filter(|b| b.data.len() == size) {
            return Ok(hit.clone());
        }
        let data = Arc::new(self.any_copy(ptr, method, 0)?);
        let block = Block { data, little };
        // Object type 19 is file contents; everything else is metadata.
        if size <= CACHE_LIMIT && (ptr.level() > 0 || ptr.prop(48, 8) != 19) {
            if self.cache.len() >= CACHED {
                self.cache.clear();
            }
            self.cache.insert(key, block.clone());
        }
        Ok(block)
    }

    /// The first of a pointer's up to three copies that is sound.
    fn any_copy(
        &mut self,
        ptr: &BlockPtr,
        method: u8,
        depth: u32,
    ) -> Result<Vec<u8>, FilesystemError> {
        let mut error = None;
        for copy in 0..3 {
            let at = (ptr.words[copy * 2], ptr.words[copy * 2 + 1]);
            if at == (0, 0) {
                continue;
            }
            match self.read_copy(ptr, at, method, depth) {
                Ok(data) => return Ok(data),
                Err(e) => error = Some(e),
            }
        }
        Err(error.unwrap_or_else(|| bad("a block pointer has no address")))
    }

    fn read_copy(
        &mut self,
        ptr: &BlockPtr,
        (a, b): (u64, u64),
        method: u8,
        depth: u32,
    ) -> Result<Vec<u8>, FilesystemError> {
        let (size, little) = (ptr.size(), ptr.prop(63, 1) != 0);
        let stored = (ptr.prop(16, 16) as usize + 1) * 512;
        let raw = self.gather(a, b, stored, depth)?;
        // Half of an encrypted block's checksum is a MAC, so there is nothing to compare.
        let kind = if ptr.prop(61, 1) == 0 {
            ptr.prop(40, 8)
        } else {
            0
        };
        let check = verify(kind, &raw, little, &ptr.words[12..16]);
        if matches!(check, Checksum::Bad) {
            return Err(bad(format!(
                "a block at sector {:#x} fails its checksum",
                b & (u64::MAX >> 1)
            )));
        }
        compress::unpack(method, raw, size)
    }

    /// The stored bytes at one address, following a gang header to its pieces.
    fn gather(
        &mut self,
        a: u64,
        b: u64,
        len: usize,
        depth: u32,
    ) -> Result<Vec<u8>, FilesystemError> {
        if a >> 32 & 0xFF_FFFF != 0 {
            return Err(unsupported(
                "a block is on another device of the pool".into(),
            ));
        }
        let at = (b & (u64::MAX >> 1)).checked_mul(512);
        let end = |at: u64| at.checked_add(DATA_START + len as u64);
        let at = at.filter(|&at| end(at).is_some_and(|end| end <= self.size));
        let at = at.ok_or_else(|| bad("a block address is past the end of the device"))?;
        self.reader
            .seek(SeekFrom::Start(self.base + DATA_START + at))?;
        if b >> 63 == 0 {
            let mut raw = vec![0; len];
            self.reader.read_exact(&mut raw)?;
            return Ok(raw);
        }
        // Three pointers fill the header, then a tail with a magic number and checksum.
        let mut head = vec![0; 512];
        self.reader.read_exact(&mut head)?;
        let little = match word(&head, 472, true) {
            GANG_MAGIC => true,
            n if n.swap_bytes() == GANG_MAGIC => false,
            _ => return Err(bad("a gang block has no header")),
        };
        if depth > 8 {
            return Err(bad("gang blocks are nested too deep"));
        }
        let head = Block {
            data: Arc::new(head),
            little,
        };
        let mut raw = Vec::with_capacity(len);
        for piece in 0..3 {
            let ptr = BlockPtr::read(&head, piece * BLKPTR);
            if ptr.is_hole() {
                continue;
            }
            if ptr.is_embedded() || raw.len() + ptr.size() > len {
                return Err(bad("the pieces of a gang block don't add up"));
            }
            raw.extend(self.any_copy(&ptr, 0, depth + 1)?);
        }
        if raw.len() != len {
            return Err(bad("the pieces of a gang block don't add up"));
        }
        Ok(raw)
    }
}

#[derive(Default)]
struct Vdev {
    kind: String,
    ashift: u64,
    asize: u64,
}

#[derive(Default)]
struct Label {
    name: String,
    children: u64,
    tree: Option<Vdev>,
    features: Vec<String>,
}

/// Whether a ZFS label with a pool name and a vdev tree starts at `offset`.
pub(super) fn probe<R: Read + Seek>(reader: &mut R, offset: u64) -> bool {
    let read = |reader: &mut R, copy: u64| -> Option<Label> {
        let at = offset + copy * LABEL + NVLIST_AT;
        reader.seek(SeekFrom::Start(at)).ok()?;
        // Read the first bytes alone, so this costs next to nothing on other disks.
        let mut head = [0u8; 12];
        reader.read_exact(&mut head).ok()?;
        if head[0] != 1 || head[2..8] != [0; 6] {
            return None;
        }
        let mut raw = vec![0; NVLIST_LEN];
        raw[..12].copy_from_slice(&head);
        reader.read_exact(&mut raw[12..]).ok()?;
        parse_label(&raw)
    };
    let found = (0..2).any(|copy| read(reader, copy).is_some());
    let _ = reader.seek(SeekFrom::Start(offset));
    found
}

/// The first label that parses, and the uberblock rings of both front labels.
fn read_labels<R: Read + Seek>(
    reader: &mut R,
    base: u64,
) -> Result<(Label, Vec<Vec<u8>>), FilesystemError> {
    let (mut label, mut rings) = (None, Vec::new());
    for copy in 0..2 {
        let mut raw = vec![0; LABEL as usize];
        reader.seek(SeekFrom::Start(base + copy * LABEL))?;
        reader.read_exact(&mut raw)?;
        let list = &raw[NVLIST_AT as usize..NVLIST_AT as usize + NVLIST_LEN];
        label = label.or_else(|| parse_label(list));
        rings.push(raw.split_off(RING_AT));
    }
    let label = label.ok_or_else(|| FilesystemError::Parse("no ZFS label".into()))?;
    Ok((label, rings))
}

/// Name/value pairs in Sun XDR: sizes, a counted name, a type, a count and the value.
struct Pairs<'a> {
    raw: &'a [u8],
}

struct Pair<'a> {
    name: String,
    kind: u32,
    value: &'a [u8],
}

const NV_BOOLEAN: u32 = 1;
const NV_U64: u32 = 8;
const NV_STRING: u32 = 9;
const NV_LIST: u32 = 19;

impl<'a> Iterator for Pairs<'a> {
    type Item = Pair<'a>;

    fn next(&mut self) -> Option<Pair<'a>> {
        let raw = self.raw;
        let len = be32(raw.get(..4)?, 0) as usize;
        let pair = raw.get(..len).filter(|p| p.len() >= 20)?;
        let name_len = be32(pair, 8) as usize;
        let name = pair.get(12..12usize.checked_add(name_len)?)?;
        let rest = pair.get(12 + ((name_len + 3) & !3)..)?;
        self.raw = &raw[len..];
        Some(Pair {
            name: String::from_utf8_lossy(name).into_owned(),
            kind: be32(rest.get(..4)?, 0),
            value: rest.get(8..)?,
        })
    }
}

impl<'a> Pair<'a> {
    fn number(&self) -> Option<u64> {
        let raw = self.value.get(..8).filter(|_| self.kind == NV_U64)?;
        Some(word(raw, 0, false))
    }

    fn text(&self) -> Option<String> {
        let len = be32(self.value.get(..4)?, 0) as usize;
        let raw = self.value.get(4..4usize.checked_add(len)?)?;
        (self.kind == NV_STRING).then(|| String::from_utf8_lossy(raw).into_owned())
    }

    /// An embedded list, which has its own version and flags words.
    fn list(&self) -> Option<Pairs<'a>> {
        let raw = self.value.get(8..).filter(|_| self.kind == NV_LIST)?;
        Some(Pairs { raw })
    }
}

fn parse_label(raw: &[u8]) -> Option<Label> {
    if raw[0] != 1 || be32(raw, 4) != 0 {
        return None;
    }
    let mut label = Label {
        children: 1,
        ..Label::default()
    };
    for pair in (Pairs { raw: &raw[12..] }) {
        match &pair.name[..] {
            "name" => label.name = pair.text()?,
            "vdev_children" => label.children = pair.number()?,
            "vdev_tree" => {
                let mut dev = Vdev::default();
                for p in pair.list()? {
                    match &p.name[..] {
                        "type" => dev.kind = p.text()?,
                        "ashift" => dev.ashift = p.number()?,
                        "asize" => dev.asize = p.number()?,
                        _ => {}
                    }
                }
                label.tree = Some(dev);
            }
            "features_for_read" => {
                let on = pair.list()?.filter(|p| p.kind == NV_BOOLEAN);
                label.features = on.map(|p| p.name).collect();
            }
            _ => {}
        }
    }
    let ok = !label.name.is_empty() && label.tree.as_ref().is_some_and(|t| t.asize > 0);
    ok.then_some(label)
}
