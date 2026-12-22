//! The two Linux filesystems between Minix and ext2: Rémy Card's original extfs (1992) and Q. Frank
//! Xia's xiafs (1993). Read-only. Layout facts come from the Linux 1.0 headers and block maps.
//!
//! Both are little-endian Minix descendants with 64-byte inodes, 32-bit zone pointers, root inode 1
//! and variable-length directory entries, so one reader serves both:
//!
//! | | extfs | xiafs |
//! |---|---|---|
//! | Superblock | block 1; magic 0x137D (`u16`) at +56 | byte 512; magic 0x012FD16D (`u32`) at +60 |
//! | Block size | 1 KiB | zone, 1 / 2 / 4 KiB |
//! | Inode table | block 2 | after the inode and zone bitmaps, which start at zone 1 |
//! | Zone pointers | 9 direct, then 1x, 2x, 3x indirect | 8 direct, then 1x, 2x indirect |
//! | Free space | linked lists, counted in the superblock | bitmaps, set bit = in use |
//! | Dirent | inode `u32`, reclen `u16`, namelen `u16`, name | inode `u32`, reclen `u16`, namelen `u8`, name |
//!
//! xiafs keeps the inode's block count in the top byte of its first three zone pointers, so inode
//! pointers are masked to 24 bits. Linux 1.0 re-reads a 2 / 4 KiB-zone superblock from byte 1536; this
//! reader uses the copy at 512, where the kernel looks for the magic first. extfs volumes were often left in a Minix (0x81) partition.

use std::io::{Read, Seek, SeekFrom, Write};

use disk_core::entry::{EntryType, FileEntry};
use disk_core::filesystem::{Filesystem, FilesystemError};
use disk_core::unix_common::inode::format_unix_timestamp;

const EXT_MAGIC: u16 = 0x137D;
const XIA_MAGIC: u32 = 0x012F_D16D;
const INODE_SIZE: u64 = 64;
const ROOT_INO: u32 = 1;
const XIA_NAME_MAX: usize = 248;
const S_IFMT: u16 = 0xF000;

#[derive(Debug, Clone, Copy, PartialEq, Eq)]
enum Flavour {
    Ext,
    Xia,
}

#[derive(Debug, Clone)]
struct Geometry {
    flavour: Flavour,
    zone_size: u64,
    zones: u32,
    inodes: u32,
    first_data: u32,
    /// Zone the inode table starts at.
    inode_table: u64,
    /// extfs: free blocks from the superblock. xiafs: the zone bitmap's first zone.
    free_info: u32,
}

fn le16(b: &[u8], o: usize) -> u16 {
    u16::from_le_bytes([b[o], b[o + 1]])
}

fn le32(b: &[u8], o: usize) -> u32 {
    u32::from_le_bytes([b[o], b[o + 1], b[o + 2], b[o + 3]])
}

impl Geometry {
    /// Parse the volume's first 2 KiB; `None` unless a magic and a consistent geometry are there.
    fn parse(head: &[u8; 2048]) -> Option<Self> {
        Self::parse_ext(&head[1024..]).or_else(|| Self::parse_xia(&head[512..]))
    }

    fn parse_ext(sb: &[u8]) -> Option<Self> {
        if le16(sb, 56) != EXT_MAGIC {
            return None;
        }
        let g = Geometry {
            flavour: Flavour::Ext,
            zone_size: 1024,
            inodes: le32(sb, 0),
            zones: le32(sb, 4),
            free_info: le32(sb, 12),
            first_data: le32(sb, 24),
            inode_table: 2,
        };
        (le32(sb, 28) == 0 && g.free_info < g.zones && g.plausible()).then_some(g)
    }

    fn parse_xia(sb: &[u8]) -> Option<Self> {
        if le32(sb, 60) != XIA_MAGIC {
            return None;
        }
        let shift = le32(sb, 28);
        let (imap, zmap) = (le32(sb, 16), le32(sb, 20));
        if shift > 2 || le32(sb, 0) != 1024 << shift || imap == 0 || zmap == 0 {
            return None;
        }
        let g = Geometry {
            flavour: Flavour::Xia,
            zone_size: 1024 << shift,
            zones: le32(sb, 4),
            inodes: le32(sb, 8),
            first_data: le32(sb, 24),
            inode_table: 1 + u64::from(imap) + u64::from(zmap),
            free_info: imap.checked_add(1)?,
        };
        // Zone pointers in an inode are 24 bits, so a larger volume can't exist.
        let bits = g.zone_size * 8;
        (g.zones <= 1 << 24
            && g.plausible()
            && u64::from(zmap) * bits > u64::from(g.zones - g.first_data))
        .then_some(g)
    }

    fn plausible(&self) -> bool {
        let table = (u64::from(self.inodes) * INODE_SIZE).div_ceil(self.zone_size);
        self.inodes > 0
            && self.first_data < self.zones
            && self.inode_table + table <= u64::from(self.first_data)
    }

    fn kind(&self) -> &'static str {
        match self.flavour {
            Flavour::Ext => "extfs",
            Flavour::Xia => "xiafs",
        }
    }

    fn direct(&self) -> usize {
        match self.flavour {
            Flavour::Ext => 9,
            Flavour::Xia => 8,
        }
    }

    /// Levels of indirection the inode has pointers for.
    fn indirect_levels(&self) -> usize {
        match self.flavour {
            Flavour::Ext => 3,
            Flavour::Xia => 2,
        }
    }
}

fn read_geometry<R: Read + Seek>(reader: &mut R, offset: u64) -> Option<Geometry> {
    let mut head = [0u8; 2048];
    reader.seek(SeekFrom::Start(offset)).ok()?;
    reader.read_exact(&mut head).ok()?;
    Geometry::parse(&head)
}

/// Which early-Linux filesystem sits at `offset`: `"extfs"`, `"xiafs"`, or neither.
pub fn detect<R: Read + Seek>(reader: &mut R, offset: u64) -> Option<&'static str> {
    let found = read_geometry(reader, offset);
    let _ = reader.seek(SeekFrom::Start(offset));
    found.map(|g| g.kind())
}

pub fn looks_like_extfs<R: Read + Seek>(reader: &mut R, offset: u64) -> bool {
    detect(reader, offset) == Some("extfs")
}

pub fn looks_like_xiafs<R: Read + Seek>(reader: &mut R, offset: u64) -> bool {
    detect(reader, offset) == Some("xiafs")
}

#[derive(Debug, Clone)]
struct Inode {
    mode: u16,
    uid: u16,
    gid: u16,
    size: u32,
    mtime: u32,
    zones: [u32; 12],
}

impl Inode {
    fn parse(b: &[u8], flavour: Flavour) -> Self {
        let mut zones = [0u32; 12];
        match flavour {
            Flavour::Ext => {
                for (i, z) in zones.iter_mut().enumerate() {
                    *z = le32(b, 16 + i * 4);
                }
                Inode {
                    mode: le16(b, 0),
                    uid: le16(b, 2),
                    size: le32(b, 4),
                    mtime: le32(b, 8),
                    gid: le16(b, 12),
                    zones,
                }
            }
            Flavour::Xia => {
                for (i, z) in zones.iter_mut().take(10).enumerate() {
                    *z = le32(b, 24 + i * 4) & 0x00FF_FFFF;
                }
                Inode {
                    mode: le16(b, 0),
                    uid: le16(b, 4),
                    gid: le16(b, 6),
                    size: le32(b, 8),
                    mtime: le32(b, 20),
                    zones,
                }
            }
        }
    }

    fn is_dir(&self) -> bool {
        self.mode & S_IFMT == 0x4000
    }
}

/// The last pointer zone read at each level, so a sequential read costs one seek per zone.
#[derive(Default)]
struct PointerCache {
    levels: [(u32, Vec<u8>); 3],
}

pub struct EarlyLinuxFilesystem<R> {
    reader: R,
    partition_offset: u64,
    geo: Geometry,
    used_zones: u64,
}

impl<R: Read + Seek> EarlyLinuxFilesystem<R> {
    pub fn open(mut reader: R, partition_offset: u64) -> Result<Self, FilesystemError> {
        let geo = read_geometry(&mut reader, partition_offset)
            .ok_or_else(|| FilesystemError::Parse("no extfs or xiafs superblock".into()))?;
        let mut fs = Self {
            reader,
            partition_offset,
            used_zones: 0,
            geo,
        };
        fs.used_zones = match fs.geo.flavour {
            Flavour::Ext => u64::from(fs.geo.zones - fs.geo.free_info),
            Flavour::Xia => fs.count_xia_used()?,
        };
        if !fs.inode(ROOT_INO)?.is_dir() {
            return Err(FilesystemError::InvalidData(format!(
                "{} root inode is not a directory",
                fs.geo.kind()
            )));
        }
        Ok(fs)
    }

    /// Bit 0 of the zone bitmap is reserved; bit `n` is data zone `first_data + n - 1`.
    fn count_xia_used(&mut self) -> Result<u64, FilesystemError> {
        let mut used = u64::from(self.geo.first_data);
        let mut bits = u64::from(self.geo.zones - self.geo.first_data) + 1;
        let mut buf = vec![0u8; self.geo.zone_size as usize];
        let mut zone = self.geo.free_info;
        let mut first = true;
        while bits > 0 {
            self.read_zone(zone, &mut buf)?;
            if first {
                buf[0] &= !1;
                first = false;
            }
            let here = bits.min(self.geo.zone_size * 8);
            let whole = (here / 8) as usize;
            used += buf[..whole]
                .iter()
                .map(|b| u64::from(b.count_ones()))
                .sum::<u64>();
            if here % 8 != 0 {
                used += u64::from((buf[whole] & ((1 << (here % 8)) - 1)).count_ones());
            }
            bits -= here;
            zone += 1;
        }
        Ok(used)
    }

    fn read_zone(&mut self, zone: u32, buf: &mut [u8]) -> Result<(), FilesystemError> {
        if zone >= self.geo.zones {
            return Err(FilesystemError::InvalidData(format!(
                "zone {zone} is past the end of the volume ({} zones)",
                self.geo.zones
            )));
        }
        let at = self.partition_offset + u64::from(zone) * self.geo.zone_size;
        self.reader.seek(SeekFrom::Start(at))?;
        self.reader.read_exact(buf)?;
        Ok(())
    }

    fn inode(&mut self, ino: u32) -> Result<Inode, FilesystemError> {
        if ino == 0 || ino > self.geo.inodes {
            return Err(FilesystemError::InvalidData(format!(
                "inode {ino} is out of range"
            )));
        }
        let at = self.partition_offset
            + self.geo.inode_table * self.geo.zone_size
            + u64::from(ino - 1) * INODE_SIZE;
        let mut buf = [0u8; INODE_SIZE as usize];
        self.reader.seek(SeekFrom::Start(at))?;
        self.reader.read_exact(&mut buf)?;
        Ok(Inode::parse(&buf, self.geo.flavour))
    }

    /// The zone holding a file's `index`th block; 0 is a hole.
    fn zone_at(
        &mut self,
        inode: &Inode,
        index: u64,
        cache: &mut PointerCache,
    ) -> Result<u32, FilesystemError> {
        let direct = self.geo.direct();
        if index < direct as u64 {
            return Ok(inode.zones[index as usize]);
        }
        let per_zone = self.geo.zone_size / 4;
        let mut rest = index - direct as u64;
        let mut span = per_zone;
        for level in 0..self.geo.indirect_levels() {
            if rest >= span {
                rest -= span;
                span *= per_zone;
                continue;
            }
            let mut zone = inode.zones[direct + level];
            for slot in cache.levels.iter_mut().take(level + 1) {
                if zone == 0 {
                    return Ok(0);
                }
                if slot.0 != zone {
                    slot.0 = 0;
                    slot.1.resize(self.geo.zone_size as usize, 0);
                    self.read_zone(zone, &mut slot.1)?;
                    slot.0 = zone;
                }
                span /= per_zone;
                zone = le32(&slot.1, (rest / span) as usize * 4);
                rest %= span;
            }
            return Ok(zone);
        }
        Err(FilesystemError::InvalidData(
            "file offset is beyond the inode's zone map".into(),
        ))
    }

    fn copy_data(
        &mut self,
        inode: &Inode,
        limit: u64,
        out: &mut dyn Write,
    ) -> Result<u64, FilesystemError> {
        let len = u64::from(inode.size).min(limit);
        let mut buf = vec![0u8; self.geo.zone_size as usize];
        let mut cache = PointerCache::default();
        let mut done = 0u64;
        while done < len {
            match self.zone_at(inode, done / self.geo.zone_size, &mut cache)? {
                0 => buf.fill(0),
                zone => self.read_zone(zone, &mut buf)?,
            }
            let n = (len - done).min(self.geo.zone_size);
            out.write_all(&buf[..n as usize])?;
            done += n;
        }
        Ok(done)
    }

    /// Name and inode of each live entry in one directory block. A bad entry ends the block.
    fn parse_dir_block(&self, block: &[u8], out: &mut Vec<(String, u32)>) {
        let mut at = 0usize;
        while at + 8 <= block.len() {
            let ino = le32(block, at);
            let rec_len = usize::from(le16(block, at + 4));
            let (name_at, name_len, ok) = match self.geo.flavour {
                Flavour::Ext => {
                    let n = usize::from(le16(block, at + 6));
                    (at + 8, n, rec_len % 8 == 0 && rec_len >= 8 + n)
                }
                Flavour::Xia => {
                    let n = usize::from(block[at + 6]);
                    let fits = (1..=XIA_NAME_MAX).contains(&n) && rec_len >= 8 + n;
                    (at + 7, n, rec_len >= 12 && fits)
                }
            };
            if rec_len < 8 || !ok || at + rec_len > block.len() {
                return;
            }
            if ino != 0 && ino <= self.geo.inodes {
                let raw = &block[name_at..name_at + name_len];
                let raw = &raw[..raw.iter().position(|&b| b == 0).unwrap_or(raw.len())];
                if !raw.is_empty() && raw != b"." && raw != b".." {
                    out.push((String::from_utf8_lossy(raw).into_owned(), ino));
                }
            }
            at += rec_len;
        }
    }

    fn entry_for(
        &mut self,
        name: String,
        base: &str,
        ino: u32,
    ) -> Result<FileEntry, FilesystemError> {
        let inode = self.inode(ino)?;
        let mut special = None;
        let mut target = None;
        let kind = match inode.mode & S_IFMT {
            0x4000 => EntryType::Directory,
            0x8000 => EntryType::File,
            0xA000 => {
                let mut bytes = Vec::new();
                self.copy_data(&inode, 1024, &mut bytes)?;
                target = Some(String::from_utf8_lossy(&bytes).into_owned());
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
        let mtime = (inode.mtime != 0).then_some(u64::from(inode.mtime));
        let path = format!("{base}/{name}");
        Ok(FileEntry {
            modified: mtime.map(|t| format_unix_timestamp(t as i64)),
            modified_unix: mtime,
            symlink_target: target,
            special_type: special,
            mode: Some(u32::from(inode.mode)),
            uid: Some(u32::from(inode.uid)),
            gid: Some(u32::from(inode.gid)),
            ..FileEntry::bare(name, path, kind, u64::from(inode.size), u64::from(ino))
        })
    }

    fn inode_of(&mut self, entry: &FileEntry) -> Result<Inode, FilesystemError> {
        let ino = u32::try_from(entry.location)
            .map_err(|_| FilesystemError::InvalidData("inode number out of range".into()))?;
        self.inode(ino)
    }
}

impl<R: Read + Seek + Send> Filesystem for EarlyLinuxFilesystem<R> {
    fn root(&mut self) -> Result<FileEntry, FilesystemError> {
        let at = u64::from(ROOT_INO);
        Ok(FileEntry::new_directory("/".into(), "/".into(), at))
    }

    fn list_directory(&mut self, entry: &FileEntry) -> Result<Vec<FileEntry>, FilesystemError> {
        let dir = self.inode_of(entry)?;
        if !dir.is_dir() {
            return Err(FilesystemError::InvalidData(format!(
                "{} is not a directory",
                entry.path
            )));
        }
        // No directory can outgrow its volume, so a corrupt size can't run away.
        let blocks = u64::from(dir.size)
            .div_ceil(self.geo.zone_size)
            .min(u64::from(self.geo.zones));
        let mut names = Vec::new();
        let mut buf = vec![0u8; self.geo.zone_size as usize];
        let mut cache = PointerCache::default();
        for index in 0..blocks {
            let zone = self.zone_at(&dir, index, &mut cache)?;
            if zone != 0 {
                self.read_zone(zone, &mut buf)?;
                self.parse_dir_block(&buf, &mut names);
            }
        }
        let base = entry.path.trim_end_matches('/').to_string();
        names
            .into_iter()
            .map(|(name, ino)| self.entry_for(name, &base, ino))
            .collect()
    }

    fn read_file(
        &mut self,
        entry: &FileEntry,
        max_bytes: usize,
    ) -> Result<Vec<u8>, FilesystemError> {
        let inode = self.inode_of(entry)?;
        let mut out = Vec::new();
        self.copy_data(&inode, max_bytes as u64, &mut out)?;
        Ok(out)
    }

    fn write_file_to(
        &mut self,
        entry: &FileEntry,
        writer: &mut dyn Write,
    ) -> Result<u64, FilesystemError> {
        let inode = self.inode_of(entry)?;
        if inode.is_dir() {
            return Err(FilesystemError::InvalidData(format!(
                "{} is a directory",
                entry.path
            )));
        }
        self.copy_data(&inode, u64::MAX, writer)
    }

    fn volume_label(&self) -> Option<&str> {
        None
    }

    fn fs_type(&self) -> &str {
        self.geo.kind()
    }

    fn total_size(&self) -> u64 {
        u64::from(self.geo.zones) * self.geo.zone_size
    }

    fn used_size(&self) -> u64 {
        self.used_zones * self.geo.zone_size
    }

    fn last_data_byte(&mut self) -> Result<u64, FilesystemError> {
        Ok(self.total_size())
    }
}

#[cfg(test)]
mod tests {
    use super::*;
    use std::io::Cursor;

    /// Built by `tests/fixtures/early-linux/mkearly.py`.
    fn fixture(name: &str) -> Vec<u8> {
        let path = format!(
            "{}/../../tests/fixtures/early-linux/{name}.img.zst",
            env!("CARGO_MANIFEST_DIR")
        );
        zstd::decode_all(&std::fs::read(path).unwrap()[..]).unwrap()
    }

    fn lines(count: usize) -> Vec<u8> {
        (0..count)
            .flat_map(|i| format!("line {i:07}\n").into_bytes())
            .collect()
    }

    fn find(fs: &mut EarlyLinuxFilesystem<Cursor<Vec<u8>>>, path: &str) -> FileEntry {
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

    fn check(name: &str, kind: &str) {
        let img = fixture(name);
        assert_eq!(detect(&mut Cursor::new(&img), 0), Some(kind), "{name}");
        let mut fs = EarlyLinuxFilesystem::open(Cursor::new(img), 0).unwrap();
        assert_eq!(fs.fs_type(), kind);
        assert!(fs.used_size() < fs.total_size(), "{name}");
        let hello = find(&mut fs, "hello.txt");
        assert_eq!(fs.read_file(&hello, 100).unwrap(), b"hello, 1993\n");
        assert_eq!(hello.modified_unix, Some(725_846_400));
        assert_eq!((hello.uid, hello.gid), (Some(100), Some(20)));
        // Long enough to need the double-indirect zone at every zone size.
        let big = find(&mut fs, "sub/big.txt");
        let mut out = Vec::new();
        fs.write_file_to(&big, &mut out).unwrap();
        assert_eq!(out.len() as u64, big.size);
        assert!(out == lines(out.len() / 13), "{name}: big.txt differs");
        let holes = find(&mut fs, "holes.bin");
        let data = fs.read_file(&holes, usize::MAX).unwrap();
        let tail = data.len() - 4;
        assert!(data[..tail].iter().all(|&b| b == 0) && &data[tail..] == b"tail");
        let link = find(&mut fs, "link");
        assert_eq!(link.symlink_target.as_deref(), Some("sub/big.txt"));
        assert_eq!(
            find(&mut fs, "null").special_type.as_deref(),
            Some("char device")
        );
        let root = fs.root().unwrap();
        let names: Vec<String> = fs
            .list_directory(&root)
            .unwrap()
            .into_iter()
            .map(|e| e.name)
            .collect();
        assert_eq!(names, ["hello.txt", "sub", "holes.bin", "link", "null"]);
    }

    #[test]
    fn extfs_tree_reads_back() {
        check("extfs", "extfs");
    }

    #[test]
    fn xiafs_trees_read_back() {
        check("xiafs-1k", "xiafs");
        check("xiafs-4k", "xiafs");
    }

    #[test]
    fn extfs_triple_indirect_resolves() {
        let mut fs = EarlyLinuxFilesystem::open(Cursor::new(fixture("extfs")), 0).unwrap();
        let mut img = fixture("extfs");
        // Borrow the last three zones as a pointer chain: level n's slot leads to level n + 1.
        let last = fs.geo.zones - 3;
        let index = 9 + 256 + 65_536 + (3 << 16) + (5 << 8) + 7;
        for (zone, slot, next) in [
            (last, 3, last + 1),
            (last + 1, 5, last + 2),
            (last + 2, 7, 77),
        ] {
            let at = zone as usize * 1024 + slot * 4;
            img[at..at + 4].copy_from_slice(&u32::to_le_bytes(next));
        }
        fs.reader = Cursor::new(img);
        let mut inode = fs.inode(ROOT_INO).unwrap();
        inode.zones[11] = last;
        let mut cache = PointerCache::default();
        assert_eq!(fs.zone_at(&inode, index, &mut cache).unwrap(), 77);
        assert_eq!(fs.zone_at(&inode, index + 1, &mut cache).unwrap(), 0);
        let past = 9 + 256 + 65_536 + (1 << 24);
        assert!(fs.zone_at(&inode, past, &mut cache).is_err());
    }

    #[test]
    fn a_bare_magic_is_not_enough() {
        let mut img = vec![0u8; 4096];
        img[1080..1082].copy_from_slice(&EXT_MAGIC.to_le_bytes());
        img[572..576].copy_from_slice(&XIA_MAGIC.to_le_bytes());
        assert_eq!(detect(&mut Cursor::new(img), 0), None);
    }
}
