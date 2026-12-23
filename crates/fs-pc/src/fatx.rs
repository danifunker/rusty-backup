//! FATX, the FAT derivative of the original Xbox (little-endian) and Xbox 360 (big-endian `XTAF`): read.
//!
//! Layout, from the Xbox development wiki and Aaru's notes on the format:
//!
//! - A 4 KiB volume header: magic `FATX` (or `XTAF` when big-endian), a serial number, sectors per
//!   cluster (512-byte sectors) and the root directory's first cluster. The FAT starts at 4 KiB.
//! - FATX keeps no volume size. The cluster count is the partition size over the cluster size; up to
//!   65,525 clusters the FAT holds 16-bit entries, past that 32-bit ones. It covers clusters + 1 entries,
//!   rounded up to 4 KiB, and entry 0 holds the media marker (`FFF8` / `FFFFFFF8`).
//! - Clusters are numbered from 1; cluster 1 starts right after the FAT.
//! - Directory entries are 64 bytes: name length, attributes (as FAT), a 42-byte name, first cluster,
//!   size, then three DOS date/time pairs (modified, accessed, created). A name length of 0x00 or 0xFF
//!   ends the directory and 0xE5 marks a deleted entry.
//! - Timestamps: the original Xbox counts years from 2000, not 1980; the Xbox 360 stores each pair
//!   date-first and counts from 1980.

use std::io::{Read, Seek, SeekFrom, Write};

use disk_core::entry::FileEntry;
use disk_core::filesystem::{Filesystem, FilesystemError};

const MAGIC_LE: &[u8; 4] = b"FATX";
const MAGIC_BE: &[u8; 4] = b"XTAF";
const HEADER: u64 = 4096;
const SECTOR: u64 = 512;
const MAX_FAT16_CLUSTERS: u64 = 65_525;
const ENTRY: usize = 64;
const FAT_PAGE: u64 = 64 * 1024;
const MAX_NAME: usize = 42;
const ATTR_DIRECTORY: u8 = 0x10;
/// Any FAT link at or past this (after masking) ends or poisons a chain.
const FAT16_LAST: u32 = 0xFFF0;
const FAT32_LAST: u32 = 0x0FFF_FFF0;

/// Whether a FATX / XTAF volume header sits at `offset`.
pub fn looks_like_fatx<R: Read + Seek>(reader: &mut R, offset: u64) -> bool {
    let mut head = [0u8; 16];
    let ok = reader.seek(SeekFrom::Start(offset)).is_ok()
        && reader.read_exact(&mut head).is_ok()
        && (&head[..4] == MAGIC_LE || &head[..4] == MAGIC_BE)
        && {
            let big = &head[..4] == MAGIC_BE;
            let spc = word(&head, 8, big);
            spc != 0 && spc.is_power_of_two() && spc <= 1024
        };
    let _ = reader.seek(SeekFrom::Start(offset));
    ok
}

fn word(b: &[u8], o: usize, big: bool) -> u32 {
    let w = [b[o], b[o + 1], b[o + 2], b[o + 3]];
    if big {
        u32::from_be_bytes(w)
    } else {
        u32::from_le_bytes(w)
    }
}

fn half(b: &[u8], o: usize, big: bool) -> u16 {
    if big {
        u16::from_be_bytes([b[o], b[o + 1]])
    } else {
        u16::from_le_bytes([b[o], b[o + 1]])
    }
}

pub struct FatxFilesystem<R> {
    reader: R,
    partition_offset: u64,
    big_endian: bool,
    size: u64,
    cluster_bytes: u64,
    clusters: u64,
    data_at: u64,
    root_cluster: u32,
    serial: u32,
    /// 28-bit links in 4 bytes; else 16-bit in 2.
    wide: bool,
    used: u64,
    /// The piece of the FAT last looked at, and where in the FAT it starts.
    page: (u64, Vec<u8>),
    label: Option<String>,
}

impl<R: Read + Seek> FatxFilesystem<R> {
    /// Open a FATX volume running to the end of the reader.
    pub fn open(mut reader: R, partition_offset: u64) -> Result<Self, FilesystemError> {
        let end = reader.seek(SeekFrom::End(0))?;
        Self::open_sized(
            reader,
            partition_offset,
            end.saturating_sub(partition_offset),
        )
    }

    /// Open a FATX volume of `size` bytes; FATX derives its cluster count from the partition size.
    pub fn open_sized(
        mut reader: R,
        partition_offset: u64,
        size: u64,
    ) -> Result<Self, FilesystemError> {
        let mut head = vec![0u8; HEADER as usize];
        reader.seek(SeekFrom::Start(partition_offset))?;
        reader.read_exact(&mut head)?;
        let big = match &head[..4] {
            m if m == MAGIC_LE => false,
            m if m == MAGIC_BE => true,
            _ => return Err(FilesystemError::Parse("no FATX volume header".into())),
        };
        let spc = u64::from(word(&head, 8, big));
        if spc == 0 || !spc.is_power_of_two() || spc > 1024 {
            return Err(FilesystemError::Parse(format!(
                "FATX sectors per cluster {spc} is invalid"
            )));
        }
        let cluster_bytes = spc * SECTOR;
        let clusters = size / cluster_bytes;
        let wide = clusters > MAX_FAT16_CLUSTERS;
        let fat_bytes = ((clusters + 1) * if wide { 4 } else { 2 }).div_ceil(HEADER) * HEADER;
        if HEADER + fat_bytes > size {
            return Err(FilesystemError::Parse(
                "FATX FAT does not fit the volume".into(),
            ));
        }
        let label = utf16_label(&head[16..48], big);
        let clusters = clusters.min((size - HEADER - fat_bytes) / cluster_bytes);
        let mut fs = Self {
            reader,
            partition_offset,
            big_endian: big,
            size,
            cluster_bytes,
            clusters,
            data_at: HEADER + fat_bytes,
            root_cluster: word(&head, 12, big),
            serial: word(&head, 4, big),
            wide,
            used: 0,
            page: (u64::MAX, Vec::new()),
            label,
        };
        if fs.link(0)? != if wide { 0x0FFF_FFF8 } else { 0xFFF8 } {
            return Err(FilesystemError::Parse(
                "FATX FAT has no media marker in entry 0".into(),
            ));
        }
        for c in 1..=clusters as u32 {
            fs.used += u64::from(fs.link(c)? != 0);
        }
        Ok(fs)
    }

    /// The FAT entry of cluster `c`, through a one-page cache.
    fn link(&mut self, c: u32) -> Result<u32, FilesystemError> {
        let at = u64::from(c) * if self.wide { 4 } else { 2 };
        let page = at / FAT_PAGE * FAT_PAGE;
        if self.page.0 != page {
            self.page.0 = u64::MAX;
            let len = FAT_PAGE.min((self.data_at - HEADER).saturating_sub(page));
            self.page.1.resize(len as usize, 0);
            let from = self.partition_offset + HEADER + page;
            self.reader.seek(SeekFrom::Start(from))?;
            self.reader.read_exact(&mut self.page.1)?;
            self.page.0 = page;
        }
        let at = (at - page) as usize;
        Ok(if self.wide {
            word(&self.page.1, at, self.big_endian) & 0x0FFF_FFFF
        } else {
            u32::from(half(&self.page.1, at, self.big_endian))
        })
    }

    /// The volume's serial number.
    pub fn serial(&self) -> u32 {
        self.serial
    }

    fn last_marker(&self) -> u32 {
        if self.wide {
            FAT32_LAST
        } else {
            FAT16_LAST
        }
    }

    /// The cluster chain from `first`, stopping at the end marker, a bad link or a loop.
    fn chain(&mut self, first: u32) -> Result<Vec<u32>, FilesystemError> {
        let mut out = Vec::new();
        let mut c = first;
        while c != 0 && c < self.last_marker() {
            if u64::from(c) > self.clusters || out.len() as u64 > self.clusters {
                return Err(FilesystemError::InvalidData(format!(
                    "FATX chain from {first} leaves the volume"
                )));
            }
            out.push(c);
            c = self.link(c)?;
        }
        Ok(out)
    }

    fn cluster_at(&self, c: u32) -> u64 {
        self.partition_offset + self.data_at + u64::from(c - 1) * self.cluster_bytes
    }

    fn copy_chain(
        &mut self,
        first: u32,
        len: u64,
        out: &mut dyn Write,
    ) -> Result<u64, FilesystemError> {
        let mut left = len;
        for c in self.chain(first)? {
            if left == 0 {
                break;
            }
            let take = left.min(self.cluster_bytes);
            self.reader.seek(SeekFrom::Start(self.cluster_at(c)))?;
            let got = std::io::copy(&mut (&mut self.reader).take(take), out)?;
            left -= got;
            if got < take {
                break;
            }
        }
        if left > 0 {
            return Err(FilesystemError::InvalidData(
                "FATX file is longer than its cluster chain".into(),
            ));
        }
        Ok(len)
    }

    fn read_dir(&mut self, first: u32) -> Result<Vec<[u8; ENTRY]>, FilesystemError> {
        let mut out = Vec::new();
        let mut buf = vec![0u8; self.cluster_bytes as usize];
        for c in self.chain(first)? {
            self.reader.seek(SeekFrom::Start(self.cluster_at(c)))?;
            self.reader.read_exact(&mut buf)?;
            for e in buf.chunks(ENTRY) {
                match e[0] {
                    0x00 | 0xFF => return Ok(out),
                    0xE5 => continue,
                    n if n as usize > MAX_NAME => continue,
                    _ => out.push(e.try_into().unwrap()),
                }
            }
        }
        Ok(out)
    }

    /// Unix seconds for one of an entry's date/time pairs, starting at byte `at`.
    fn stamp(&self, e: &[u8], at: usize) -> Option<u64> {
        let (date, time, base) = if self.big_endian {
            (half(e, at, true), half(e, at + 2, true), 1980)
        } else {
            (half(e, at + 2, false), half(e, at, false), 2000)
        };
        dos_to_unix(date, time, base)
    }
}

fn utf16_label(raw: &[u8], big: bool) -> Option<String> {
    let units: Vec<u16> = raw
        .chunks(2)
        .map(|c| {
            if big {
                u16::from_be_bytes([c[0], c[1]])
            } else {
                u16::from_le_bytes([c[0], c[1]])
            }
        })
        .take_while(|&u| u != 0 && u != 0xFFFF)
        .collect();
    let s = String::from_utf16_lossy(&units).trim().to_string();
    (!s.is_empty()).then_some(s)
}

/// A DOS date/time pair as Unix seconds, with the year counted from `base`.
fn dos_to_unix(date: u16, time: u16, base: i64) -> Option<u64> {
    let year = base + i64::from(date >> 9);
    let month = i64::from((date >> 5) & 15);
    let day = i64::from(date & 31);
    if !(1..=12).contains(&month) || day == 0 {
        return None;
    }
    // Days from 1970-01-01 to the civil date (Howard Hinnant's algorithm).
    let (y, m) = if month <= 2 {
        (year - 1, month + 9)
    } else {
        (year, month - 3)
    };
    let era = y.div_euclid(400);
    let yoe = y - era * 400;
    let doy = (153 * m + 2) / 5 + day - 1;
    let doe = yoe * 365 + yoe / 4 - yoe / 100 + doy;
    let days = era * 146_097 + doe - 719_468;
    let secs =
        i64::from(time >> 11) * 3600 + i64::from((time >> 5) & 63) * 60 + i64::from(time & 31) * 2;
    u64::try_from(days * 86_400 + secs).ok()
}

/// A directory entry's location: its first cluster in the low 32 bits, its size in the high.
fn location(first: u32, size: u32) -> u64 {
    (u64::from(size) << 32) | u64::from(first)
}

impl<R: Read + Seek + Send> Filesystem for FatxFilesystem<R> {
    fn root(&mut self) -> Result<FileEntry, FilesystemError> {
        Ok(FileEntry::new_directory(
            "/".into(),
            "/".into(),
            location(self.root_cluster, 0),
        ))
    }

    fn list_directory(&mut self, entry: &FileEntry) -> Result<Vec<FileEntry>, FilesystemError> {
        let base = entry.path.trim_end_matches('/').to_string();
        let raw = self.read_dir(entry.location as u32)?;
        let mut out = Vec::with_capacity(raw.len());
        for e in raw {
            let name = String::from_utf8_lossy(&e[2..2 + e[0] as usize]).into_owned();
            let attr = e[1];
            let first = word(&e, 44, self.big_endian);
            let size = word(&e, 48, self.big_endian);
            let path = format!("{base}/{name}");
            let mut fe = if attr & ATTR_DIRECTORY != 0 {
                FileEntry::new_directory(name, path, location(first, 0))
            } else {
                FileEntry::new_file(name, path, u64::from(size), location(first, size))
            };
            fe.dos_attributes = Some(u16::from(attr));
            fe.modified_unix = self.stamp(&e, 52);
            out.push(fe);
        }
        Ok(out)
    }

    fn read_file(
        &mut self,
        entry: &FileEntry,
        max_bytes: usize,
    ) -> Result<Vec<u8>, FilesystemError> {
        let size = (entry.location >> 32).min(max_bytes as u64);
        let mut out = Vec::new();
        self.copy_chain(entry.location as u32, size, &mut out)?;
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
        self.copy_chain(entry.location as u32, entry.location >> 32, writer)
    }

    fn volume_label(&self) -> Option<&str> {
        self.label.as_deref()
    }

    fn fs_type(&self) -> &str {
        if self.big_endian {
            "FATX (Xbox 360)"
        } else {
            "FATX (Xbox)"
        }
    }

    fn total_size(&self) -> u64 {
        self.size
    }

    fn used_size(&self) -> u64 {
        self.data_at + self.used * self.cluster_bytes
    }

    fn allocation_unit(&self) -> Option<u64> {
        Some(self.cluster_bytes)
    }
}

#[cfg(test)]
pub(crate) mod tests {
    use super::*;
    use std::io::Cursor;

    /// A FATX volume of `clusters` 16 KiB clusters holding a file, a two-cluster file and a folder.
    pub(crate) fn build(big: bool, clusters: u64) -> Vec<u8> {
        let cb = 16 * 1024u64;
        let wide = clusters > MAX_FAT16_CLUSTERS;
        let fat_bytes = ((clusters + 1) * if wide { 4 } else { 2 }).div_ceil(HEADER) * HEADER;
        let data_at = HEADER + fat_bytes;
        let mut img = vec![0u8; (HEADER + fat_bytes + clusters * cb) as usize];
        let put32 = |b: &mut [u8], o: usize, v: u32| {
            b[o..o + 4].copy_from_slice(&if big {
                v.to_be_bytes()
            } else {
                v.to_le_bytes()
            })
        };
        let put16 = |b: &mut [u8], o: usize, v: u16| {
            b[o..o + 2].copy_from_slice(&if big {
                v.to_be_bytes()
            } else {
                v.to_le_bytes()
            })
        };
        img[..4].copy_from_slice(if big { MAGIC_BE } else { MAGIC_LE });
        put32(&mut img, 4, 0x1234_5678);
        put32(&mut img, 8, 32);
        put32(&mut img, 12, 1);
        for b in &mut img[16..HEADER as usize] {
            *b = 0xFF;
        }
        // Chains: 1 root, 2 HELLO, 3->4 BIG, 5 folder, 6 inner file.
        let links: [(u32, u32); 7] = [
            (0, 0xFFF8),
            (1, 0xFFFF),
            (2, 0xFFFF),
            (3, 4),
            (4, 0xFFFF),
            (5, 0xFFFF),
            (6, 0xFFFF),
        ];
        for (c, v) in links {
            let at = HEADER as usize + c as usize * if wide { 4 } else { 2 };
            if wide {
                let v = if v >= 0xFFF0 { v | 0x0FFF_0000 } else { v };
                put32(&mut img, at, v);
            } else {
                put16(&mut img, at, v as u16);
            }
        }
        let cl = |c: u64| (data_at + (c - 1) * cb) as usize;
        let entry = |img: &mut Vec<u8>, at: usize, name: &str, attr: u8, first: u32, size: u32| {
            for b in &mut img[at..at + ENTRY] {
                *b = 0xFF;
            }
            img[at] = name.len() as u8;
            img[at + 1] = attr;
            img[at + 2..at + 2 + name.len()].copy_from_slice(name.as_bytes());
            put32(img, at + 44, first);
            put32(img, at + 48, size);
            // June 7, 08:09:10 of 2005 on the Xbox (2000 base) or 1985 on the 360, which stores the date first.
            let (date, time) = ((5u16 << 9) | (6 << 5) | 7, (8u16 << 11) | (9 << 5) | 5);
            for pair in [52usize, 56, 60] {
                let (a, b) = if big { (date, time) } else { (time, date) };
                put16(img, at + pair, a);
                put16(img, at + pair + 2, b);
            }
        };
        let root = cl(1);
        entry(&mut img, root, "HELLO.TXT", 0x20, 2, 12);
        entry(&mut img, root + ENTRY, "BIG.BIN", 0x20, 3, 20_000);
        entry(
            &mut img,
            root + 2 * ENTRY,
            "a much longer folder name",
            ATTR_DIRECTORY,
            5,
            0,
        );
        entry(&mut img, root + 3 * ENTRY, "GONE.TXT", 0x20, 0, 0);
        img[root + 3 * ENTRY] = 0xE5;
        img[root + 4 * ENTRY] = 0xFF;
        img[cl(2)..cl(2) + 12].copy_from_slice(b"hello, xbox\n");
        for (i, b) in img[cl(3)..cl(3) + 20_000].iter_mut().enumerate() {
            *b = (i % 251) as u8;
        }
        entry(&mut img, cl(5), "inner.dat", 0x20, 6, 3);
        img[cl(5) + ENTRY] = 0x00;
        img[cl(6)..cl(6) + 3].copy_from_slice(b"abc");
        img
    }

    fn find(fs: &mut FatxFilesystem<Cursor<Vec<u8>>>, path: &str) -> FileEntry {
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
    fn xbox_and_360_volumes_read_back() {
        for (big, clusters, ty) in [
            (false, 64, "FATX (Xbox)"),
            (true, 64, "FATX (Xbox 360)"),
            (false, 70_000, "FATX (Xbox)"),
        ] {
            let img = build(big, clusters);
            assert!(looks_like_fatx(&mut Cursor::new(&img), 0));
            let mut fs = FatxFilesystem::open(Cursor::new(img), 0).unwrap();
            assert_eq!(fs.fs_type(), ty);
            assert_eq!(fs.serial(), 0x1234_5678);
            let hello = find(&mut fs, "HELLO.TXT");
            assert_eq!(fs.read_file(&hello, usize::MAX).unwrap(), b"hello, xbox\n");
            let base = if big { 1980 } else { 2000 };
            let want =
                dos_to_unix((5 << 9) | (6 << 5) | 7, (8 << 11) | (9 << 5) | 5, base).unwrap();
            assert_eq!(hello.modified_unix, Some(want), "big={big}");
            let bigf = find(&mut fs, "BIG.BIN");
            let data = fs.read_file(&bigf, usize::MAX).unwrap();
            assert_eq!(data.len(), 20_000);
            assert!(data.iter().enumerate().all(|(i, &b)| b == (i % 251) as u8));
            let inner = find(&mut fs, "a much longer folder name/inner.dat");
            assert_eq!(fs.read_file(&inner, usize::MAX).unwrap(), b"abc");
            let root = fs.root().unwrap();
            assert!(!fs
                .list_directory(&root)
                .unwrap()
                .iter()
                .any(|e| e.name == "GONE.TXT"));
        }
    }

    #[test]
    fn dates_convert() {
        // 2005-06-07 08:09:10 UTC.
        assert_eq!(
            dos_to_unix((5 << 9) | (6 << 5) | 7, (8 << 11) | (9 << 5) | 5, 2000),
            Some(1_118_131_750)
        );
    }

    #[test]
    fn other_data_is_not_fatx() {
        assert!(!looks_like_fatx(&mut Cursor::new(vec![0u8; 8192]), 0));
        let mut img = build(false, 64);
        img[HEADER as usize] = 0;
        assert!(FatxFilesystem::open(Cursor::new(img), 0).is_err());
    }
}
