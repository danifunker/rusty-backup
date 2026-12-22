//! ZFS (Solaris, illumos, FreeBSD, OpenZFS): read, from a pool on one disk or one side of a mirror.
//!
//! Facts come from Sun's "ZFS On-Disk Specification" and the OpenZFS headers:
//!
//! - A device has four 256 KiB labels, two at each end: name/value pairs describing the pool, then a
//!   ring of uberblocks. The newest uberblock points at the pool's metadata object set.
//! - A block pointer has up to three addresses, both sizes, the compression, the checksum of what it
//!   points at and the writer's byte order. A small block can sit inside its pointer instead.
//! - An object is a dnode; its attributes are in the dnode's bonus area, and in a spill block if
//!   they don't fit. Older filesystems have a fixed structure there, newer ones a layout number.
//! - Tables of names (directories, properties, the dataset tree) are ZAP objects.
//!
//! The root directory is the pool's own dataset. A child dataset takes the place of the folder of its
//! name, wherever its mount point was, and a volume is a file. Fletcher checksums are verified, and a
//! bad copy falls back to the next one.
//!
//! Not read: snapshots, encrypted datasets, extended attributes, writes that only reached the intent
//! log, RAID-Z, and pools spread over several devices.

mod compress;
mod dmu;
mod pool;
mod zap;

use std::io::{Read, Seek, Write};

use disk_core::entry::{EntryType, FileEntry};
use disk_core::filesystem::{Filesystem, FilesystemError};
use disk_core::unix_common::inode::format_unix_timestamp;

use dmu::{Dnode, ObjectSet};
use pool::{Block, BlockPtr, Pool};

const OBJECT_DIRECTORY: u64 = 1;
const MASTER_NODE: u64 = 1;
/// Dataset number above the object number in `FileEntry::location`.
const SET_SHIFT: u32 = 48;
const OBJECT_MASK: u64 = (1 << SET_SHIFT) - 1;
const FILESYSTEM: u64 = 2;
const VOLUME: u64 = 3;
/// Bonus types: the fixed structure, and attributes by layout.
const OLD_ZNODE: u8 = 17;
const OLD_ZNODE_LEN: usize = 264;
const ATTRIBUTES: u8 = 44;
const ATTRIBUTE_MAGIC: u32 = 0x2F_505A;

fn be16(b: &[u8], o: usize) -> u16 {
    u16::from_be_bytes([b[o], b[o + 1]])
}

fn be32(b: &[u8], o: usize) -> u32 {
    u32::from_be_bytes([b[o], b[o + 1], b[o + 2], b[o + 3]])
}

fn le32(b: &[u8], o: usize) -> u32 {
    u32::from_le_bytes([b[o], b[o + 1], b[o + 2], b[o + 3]])
}

fn bad(text: impl Into<String>) -> FilesystemError {
    FilesystemError::InvalidData(format!("ZFS: {}", text.into()))
}

fn unsupported(text: String) -> FilesystemError {
    FilesystemError::Unsupported(format!("ZFS: {text}"))
}

/// Whether a ZFS label sits at `offset`.
pub fn looks_like_zfs<R: Read + Seek>(reader: &mut R, offset: u64) -> bool {
    pool::probe(reader, offset)
}

/// An attribute's number, its length (0 when it varies) and what it is to us.
struct Attribute {
    number: u16,
    len: usize,
    name: String,
}

/// A dataset, opened the first time its folder is listed.
struct Dataset {
    /// The object with its place in the dataset tree.
    dir: u64,
    set: Option<Opened>,
}

struct Opened {
    objects: ObjectSet,
    root: u64,
    attributes: Vec<Attribute>,
    layouts: Vec<(u64, Vec<u16>)>,
}

#[derive(Default)]
struct Node {
    mode: u32,
    size: u64,
    uid: u64,
    gid: u64,
    mtime: u64,
    target: Option<Vec<u8>>,
}

pub struct ZfsFilesystem<R> {
    pool: Pool<R>,
    /// The pool's metadata objects.
    meta: ObjectSet,
    sets: Vec<Dataset>,
    used: u64,
}

impl<R: Read + Seek> ZfsFilesystem<R> {
    pub fn open(reader: R, partition_offset: u64) -> Result<Self, FilesystemError> {
        let mut pool = Pool::open(reader, partition_offset)?;
        let root = pool.root;
        let meta = ObjectSet::open(&mut pool, &root)?;
        let directory = meta.object(&mut pool, OBJECT_DIRECTORY)?;
        let entries = zap::all(&mut pool, &directory)?;
        let top = entries.iter().find(|e| e.name == "root_dataset");
        let dir = top.ok_or_else(|| bad("the pool has no root dataset"))?;
        let dir = dir.number();
        let mut fs = Self {
            pool,
            meta,
            sets: vec![Dataset { dir, set: None }],
            used: 0,
        };
        fs.used = fs.bonus_of(dir, 48)?.u64(40);
        Ok(fs)
    }

    /// The bonus area of one of the pool's own objects, at least `len` bytes of it.
    fn bonus_of(&mut self, object: u64, len: usize) -> Result<Block, FilesystemError> {
        let bonus = self.meta.object(&mut self.pool, object)?.bonus();
        if bonus.data.len() < len {
            return Err(bad(format!("object {object} is not a dataset")));
        }
        Ok(bonus)
    }

    /// The datasets below dataset `index`, as (name, directory object).
    fn children(&mut self, index: usize) -> Result<Vec<(String, u64)>, FilesystemError> {
        let table = self.bonus_of(self.sets[index].dir, 48)?.u64(32);
        if table == 0 {
            return Ok(Vec::new());
        }
        let table = self.meta.object(&mut self.pool, table)?;
        let all = zap::all(&mut self.pool, &table)?;
        // Names with a $ or % are the pool's own bookkeeping and half-received datasets.
        let shown = all.into_iter().filter(|e| !e.name.starts_with(['$', '%']));
        Ok(shown.map(|e| (e.name.clone(), e.number())).collect())
    }

    fn head(&mut self, dir: u64) -> Result<ObjectSet, FilesystemError> {
        let head = self.bonus_of(dir, 48)?.u64(8);
        let ptr = BlockPtr::read(&self.bonus_of(head, 256)?, 128);
        ObjectSet::open(&mut self.pool, &ptr)
    }

    /// Open dataset `index` if it is not open yet.
    fn dataset(&mut self, index: usize) -> Result<&Opened, FilesystemError> {
        let known = self.sets.get(index).map(|s| (s.dir, s.set.is_some()));
        let (dir, open) = known.ok_or_else(|| bad("no such dataset"))?;
        if !open {
            let objects = self.head(dir)?;
            let pool = &mut self.pool;
            let mut opened = Opened {
                root: MASTER_NODE,
                attributes: Vec::new(),
                layouts: Vec::new(),
                objects,
            };
            if opened.objects.kind == FILESYSTEM {
                let master = opened.objects.object(pool, MASTER_NODE)?;
                let master = zap::all(pool, &master)?;
                let get = |name: &str| master.iter().find(|e| e.name == name).map(|e| e.number());
                opened.root = get("ROOT").ok_or_else(|| bad("a dataset has no root folder"))?;
                if let Some(at) = get("SA_ATTRS") {
                    opened.read_layouts(pool, at)?;
                }
            }
            self.sets[index].set = Some(opened);
        }
        let set = self.sets[index].set.as_ref();
        set.ok_or_else(|| bad("no such dataset"))
    }

    /// The dnode behind an entry's location.
    fn locate(&mut self, location: u64) -> Result<Dnode, FilesystemError> {
        let objects = self
            .dataset((location >> SET_SHIFT) as usize)?
            .objects
            .clone();
        objects.object(&mut self.pool, location & OBJECT_MASK)
    }

    fn node(&mut self, location: u64, dnode: &Dnode) -> Result<Node, FilesystemError> {
        self.dataset((location >> SET_SHIFT) as usize)?;
        let bonus = dnode.bonus();
        let mut node = Node::default();
        match dnode.bonus_kind() {
            OLD_ZNODE if bonus.data.len() >= OLD_ZNODE_LEN => {
                node.mtime = bonus.u64(16);
                node.mode = bonus.u64(72) as u32;
                node.size = bonus.u64(80);
                node.uid = bonus.u64(128);
                node.gid = bonus.u64(136);
                let end = OLD_ZNODE_LEN.saturating_add(node.size as usize);
                let text = bonus.data.get(OLD_ZNODE_LEN..end);
                node.target = text
                    .filter(|_| node.mode & 0xF000 == 0xA000)
                    .map(<[u8]>::to_vec);
            }
            ATTRIBUTES => {
                let spill = dnode.spill(&mut self.pool)?;
                let set = self.dataset((location >> SET_SHIFT) as usize)?;
                set.attributes_from(&bonus, &mut node)?;
                if let Some(spill) = spill {
                    set.attributes_from(&spill, &mut node)?;
                }
            }
            other => return Err(bad(format!("attributes of type {other} are not known"))),
        }
        if node.mode & 0xF000 == 0xA000 && node.target.is_none() {
            let text = dnode.block(&mut self.pool, 0)?;
            let len = (node.size as usize).min(text.data.len());
            node.target = Some(text.data[..len].to_vec());
        }
        Ok(node)
    }

    fn copy(
        &mut self,
        entry: &FileEntry,
        limit: u64,
        out: &mut dyn Write,
    ) -> Result<u64, FilesystemError> {
        if !entry.is_file() {
            return Err(bad(format!("{} is not a file", entry.path)));
        }
        let dnode = self.locate(entry.location)?;
        let len = entry.size.min(limit);
        let size = dnode.block_size;
        let zeros = vec![0; size as usize];
        let mut done = 0;
        while done < len {
            let n = (len - done).min(size) as usize;
            match dnode.block_or_hole(&mut self.pool, done / size)? {
                Some(block) if block.data.len() >= n => out.write_all(&block.data[..n])?,
                Some(_) => return Err(bad(format!("{} has a short block", entry.path))),
                None => out.write_all(&zeros[..n])?,
            }
            done += n as u64;
        }
        Ok(done)
    }

    /// Give a child dataset a number, and make its entry.
    fn child(&mut self, name: String, dir: u64, parent: &str) -> FileEntry {
        let known = self.sets.iter().position(|s| s.dir == dir);
        let index = known.unwrap_or(self.sets.len());
        if index >= 1 << (64 - SET_SHIFT) {
            return unreadable(name, parent, 0);
        }
        if known.is_none() {
            self.sets.push(Dataset { dir, set: None });
        }
        let base = (index as u64) << SET_SHIFT;
        let path = format!("{}/{name}", parent.trim_end_matches('/'));
        // One dataset that can't be opened (an encrypted one) must not hide the others.
        let (kind, root) = match self.dataset(index) {
            Ok(set) => (set.objects.kind, set.root),
            Err(_) => (FILESYSTEM, 0),
        };
        if kind == VOLUME {
            return match self.volume_size(base) {
                Ok(size) => FileEntry::new_file(name, path, size, base | 1),
                Err(_) => unreadable(name, parent, base | 1),
            };
        }
        if root == 0 {
            return FileEntry::new_directory(name, path, base);
        }
        self.entry(name.clone(), parent, base | root)
            .unwrap_or_else(|_| FileEntry::new_directory(name, path, base | root))
    }

    /// Object 1 of a volume is its data; object 2 has its size.
    fn volume_size(&mut self, base: u64) -> Result<u64, FilesystemError> {
        let table = self.locate(base | 2)?;
        let all = zap::all(&mut self.pool, &table)?;
        let size = all.iter().find(|e| e.name == "size");
        size.map(|e| e.number())
            .ok_or_else(|| bad("a volume has no size"))
    }

    fn entry(&mut self, name: String, parent: &str, at: u64) -> Result<FileEntry, FilesystemError> {
        let dnode = self.locate(at)?;
        let node = self.node(at, &dnode)?;
        let mut special = None;
        let kind = match node.mode & 0xF000 {
            0x4000 => EntryType::Directory,
            0x8000 => EntryType::File,
            0xA000 => EntryType::Symlink,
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
        // A folder's size is its number of entries.
        let size = if kind == EntryType::Directory {
            0
        } else {
            node.size
        };
        let path = format!("{}/{name}", parent.trim_end_matches('/'));
        let target = node.target.as_deref();
        Ok(FileEntry {
            modified: Some(format_unix_timestamp(node.mtime as i64)),
            modified_unix: Some(node.mtime),
            symlink_target: target.map(|t| String::from_utf8_lossy(t).into_owned()),
            special_type: special,
            mode: Some(node.mode),
            uid: Some(node.uid as u32),
            gid: Some(node.gid as u32),
            ..FileEntry::bare(name, path, kind, size, at)
        })
    }
}

/// The listing's entry for something that can't be read, so its neighbours still show.
fn unreadable(name: String, parent: &str, at: u64) -> FileEntry {
    let path = format!("{}/{name}", parent.trim_end_matches('/'));
    FileEntry::new_special(name, path, at, "unreadable".into())
}

impl Opened {
    /// Attribute numbers and lengths by name, and which attributes each layout number lists.
    fn read_layouts<R: Read + Seek>(
        &mut self,
        pool: &mut Pool<R>,
        at: u64,
    ) -> Result<(), FilesystemError> {
        let table = self.objects.object(pool, at)?;
        for e in zap::all(pool, &table)? {
            if e.name == "REGISTRY" {
                let registry = self.objects.object(pool, e.number())?;
                for a in zap::all(pool, &registry)? {
                    let packed = a.number();
                    self.attributes.push(Attribute {
                        number: packed as u16,
                        len: (packed >> 24) as u16 as usize,
                        name: a.name,
                    });
                }
            } else if e.name == "LAYOUTS" {
                let layouts = self.objects.object(pool, e.number())?;
                for l in zap::all(pool, &layouts)? {
                    let number = l.name.parse().map_err(|_| bad("a layout has no number"))?;
                    self.layouts.push((number, l.shorts()));
                }
            }
        }
        Ok(())
    }

    /// Take what we show from one block of attributes.
    fn attributes_from(&self, raw: &Block, node: &mut Node) -> Result<(), FilesystemError> {
        if raw.data.len() < 8 || raw.u32(0) != ATTRIBUTE_MAGIC {
            return Err(bad("an attribute block has no header"));
        }
        let info = u64::from(raw.u16(4));
        let (number, mut at) = (info & 0x3FF, (info >> 10) as usize * 8);
        let layout = self.layouts.iter().find(|l| l.0 == number);
        let layout = layout.ok_or_else(|| bad("an attribute layout is missing"))?;
        let mut lengths = 0;
        for wanted in &layout.1 {
            let found = self.attributes.iter().find(|a| a.number == *wanted);
            let attr = found.ok_or_else(|| bad("an attribute is not registered"))?;
            let len = if attr.len > 0 {
                attr.len
            } else {
                // The header lists the lengths of the variable ones, in layout order.
                let slot = 6 + lengths * 2;
                lengths += 1;
                if slot + 2 > raw.data.len() {
                    return Err(bad("an attribute block is cut short"));
                }
                usize::from(raw.u16(slot))
            };
            if at + len > raw.data.len() {
                return Err(bad("an attribute block is cut short"));
            }
            match &attr.name[..] {
                "ZPL_MODE" if len == 8 => node.mode = raw.u64(at) as u32,
                "ZPL_SIZE" if len == 8 => node.size = raw.u64(at),
                "ZPL_UID" if len == 8 => node.uid = raw.u64(at),
                "ZPL_GID" if len == 8 => node.gid = raw.u64(at),
                "ZPL_MTIME" if len == 16 => node.mtime = raw.u64(at),
                "ZPL_SYMLINK" => node.target = Some(raw.data[at..at + len].to_vec()),
                _ => {}
            }
            at += (len + 7) & !7;
        }
        Ok(())
    }
}

impl<R: Read + Seek + Send> Filesystem for ZfsFilesystem<R> {
    fn root(&mut self) -> Result<FileEntry, FilesystemError> {
        let root = self.dataset(0)?.root;
        Ok(FileEntry::new_directory("/".into(), "/".into(), root))
    }

    fn list_directory(&mut self, entry: &FileEntry) -> Result<Vec<FileEntry>, FilesystemError> {
        let index = (entry.location >> SET_SHIFT) as usize;
        let base = (index as u64) << SET_SHIFT;
        let root = self.dataset(index)?.root;
        let at = if entry.location == base {
            base | root
        } else {
            entry.location
        };
        let mut out = Vec::new();
        if at == base | root {
            for (name, dir) in self.children(index)? {
                out.push(self.child(name, dir, &entry.path));
            }
        }
        let datasets = out.len();
        let dnode = self.locate(at)?;
        // 20 is the type of a directory's contents.
        if dnode.kind != 20 {
            return Err(bad(format!("{} is not a folder", entry.path)));
        }
        for e in zap::all(&mut self.pool, &dnode)? {
            // The file type is repeated in the top bits of the object number.
            let object = e.number() & OBJECT_MASK;
            if !out[..datasets].iter().any(|d| d.name == e.name) {
                let found = self.entry(e.name.clone(), &entry.path, base | object);
                out.push(found.unwrap_or_else(|_| unreadable(e.name, &entry.path, base | object)));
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
        Some(&self.pool.name)
    }

    fn fs_type(&self) -> &str {
        "ZFS"
    }

    fn total_size(&self) -> u64 {
        self.pool.size
    }

    fn used_size(&self) -> u64 {
        self.used
    }

    /// Two of the four labels are at the very end, so the whole device counts.
    fn last_data_byte(&mut self) -> Result<u64, FilesystemError> {
        Ok(self.pool.size)
    }
}

#[cfg(test)]
mod tests {
    use super::*;
    use std::io::Cursor;

    fn image(name: &str) -> Vec<u8> {
        let root = env!("CARGO_MANIFEST_DIR");
        let raw = std::fs::read(format!("{root}/../../tests/fixtures/zfs/{name}.img.zst")).unwrap();
        crate::zstd_compat::decode_capped(&raw, 128 << 20).unwrap()
    }

    type Fs = ZfsFilesystem<Cursor<Vec<u8>>>;

    fn open(name: &str) -> Fs {
        ZfsFilesystem::open(Cursor::new(image(name)), 0).unwrap()
    }

    fn find(fs: &mut Fs, path: &str) -> FileEntry {
        let mut at = fs.root().unwrap();
        for part in path.split('/') {
            let list = fs.list_directory(&at).unwrap();
            let found = list.into_iter().find(|e| e.name == part);
            at = found.unwrap_or_else(|| panic!("{path}: no {part}"));
        }
        at
    }

    fn read(fs: &mut Fs, path: &str) -> Vec<u8> {
        let entry = find(fs, path);
        fs.read_file(&entry, usize::MAX).unwrap()
    }

    fn numbers(last: u32) -> Vec<u8> {
        (1..=last)
            .flat_map(|i| format!("{i}\n").into_bytes())
            .collect()
    }

    /// The tree every pool but `gang` holds.
    fn check_tree(fs: &mut Fs) {
        assert_eq!(read(fs, "hello.txt"), b"hello zfs\n");
        assert_eq!(read(fs, "sub/hard"), b"hello zfs\n");
        assert!(read(fs, "empty").is_empty());
        assert!(read(fs, "seq.txt") == numbers(150_000));
        let mut sparse = vec![0; 10_000_000];
        sparse[5_000_000..5_000_006].copy_from_slice(b"middle");
        assert!(read(fs, "sparse") == sparse);
        assert_eq!(read(fs, "sub/deep/leaf.txt"), b"leaf\n");
        let many = find(fs, "many");
        assert_eq!(fs.list_directory(&many).unwrap().len(), 700);
        assert_eq!(read(fs, "many/entry-number-699"), b"699\n");
        let hello = find(fs, "hello.txt");
        assert_eq!((hello.uid, hello.gid), (Some(100), Some(20)));
        assert_eq!(hello.mode, Some(0o100_640));
        assert_eq!(hello.modified_unix, Some(1_000_000_000));
        let target = |fs: &mut Fs, path: &str| find(fs, path).symlink_target.unwrap();
        assert_eq!(target(fs, "short"), "hello.txt");
        assert_eq!(target(fs, "longlink"), "long/".repeat(60) + "end");
        let special = |fs: &mut Fs, path: &str| find(fs, path).special_type.unwrap();
        assert_eq!(special(fs, "pipe"), "fifo");
        assert_eq!(special(fs, "null"), "char device");
    }

    #[test]
    fn every_compression_and_child_datasets_read() {
        let mut fs = open("features");
        assert_eq!(fs.volume_label(), Some("tankA"));
        check_tree(&mut fs);
        for name in ["gzip", "lzjb", "zle", "zstd", "off"] {
            let seq = read(&mut fs, &format!("{name}/seq.txt"));
            assert!(seq == numbers(150_000), "{name}");
        }
        assert_eq!(read(&mut fs, "gzip/child/kid"), b"kid\n");
        // 1 MiB records, and dnodes that take four slots each.
        assert!(read(&mut fs, "big/seq2.txt") == numbers(400_000));
        for i in [0, 31, 59] {
            assert_eq!(
                read(&mut fs, &format!("dn/f{i}")),
                format!("{i}\n").as_bytes()
            );
        }
        // Deleted after a snapshot that still has it.
        let root = fs.root().unwrap();
        assert!(!fs
            .list_directory(&root)
            .unwrap()
            .iter()
            .any(|e| e.name == "tiny"));
    }

    #[test]
    fn pools_from_before_feature_flags_read() {
        let mut fs = open("legacy");
        check_tree(&mut fs);
        assert_eq!(read(&mut fs, "v3/three"), b"three\n");
    }

    #[test]
    fn a_damaged_copy_falls_back_to_the_next() {
        let img = image("copies");
        check_tree(&mut ZfsFilesystem::open(Cursor::new(img.clone()), 0).unwrap());
        // The file's first record is stored twice; spoil whichever comes first on disk.
        let text = b"hello zfs\n";
        let at = img.windows(text.len()).position(|w| w == text);
        let mut broken = img;
        let at = at.expect("the text is stored plainly");
        broken[at] ^= 0xFF;
        let mut fs = ZfsFilesystem::open(Cursor::new(broken), 0).unwrap();
        assert_eq!(read(&mut fs, "hello.txt"), text);
    }

    #[test]
    fn one_side_of_a_mirror_with_gang_blocks_reads() {
        let mut fs = open("gang");
        assert!(read(&mut fs, "seq.txt") == numbers(150_000));
        assert_eq!(read(&mut fs, "x/y"), b"y\n");
        let mut volume = numbers(200_000);
        volume.resize(4 << 20, 0);
        assert!(read(&mut fs, "vol") == volume);
        let secret = find(&mut fs, "secret");
        let error = fs.list_directory(&secret).unwrap_err().to_string();
        assert!(error.contains("encrypted"), "{error}");
    }

    #[test]
    fn damaged_files_do_not_hide_their_neighbours() {
        let mut fs = open("features");
        let at = find(&mut fs, "many/entry-number-699").location;
        let set = fs.dataset((at >> SET_SHIFT) as usize).unwrap();
        let objects = set.objects.clone();
        let mut img = image("features");
        for copy in objects.copies(&mut fs.pool, at & OBJECT_MASK) {
            img[copy as usize + 8] ^= 0xFF;
        }
        let mut fs = ZfsFilesystem::open(Cursor::new(img), 0).unwrap();
        let many = find(&mut fs, "many");
        let list = fs.list_directory(&many).unwrap();
        assert_eq!(list.len(), 700);
        let lost = |e: &&FileEntry| e.special_type.as_deref() == Some("unreadable");
        let count = list.iter().filter(lost).count();
        assert!((1..64).contains(&count), "{count}");
        assert_eq!(read(&mut fs, "hello.txt"), b"hello zfs\n");
    }

    #[test]
    fn one_disk_of_a_raid_z_set_says_so() {
        let img = image("raidz");
        assert!(looks_like_zfs(&mut Cursor::new(&img), 0));
        let error = ZfsFilesystem::open(Cursor::new(img), 0).err().unwrap();
        let error = error.to_string();
        assert!(
            error.contains("raidz") && error.contains("tankR"),
            "{error}"
        );
    }
}
