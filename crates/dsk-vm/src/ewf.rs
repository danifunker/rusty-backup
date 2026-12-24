//! Expert Witness / EnCase forensic disk images (`.E01`, SMART `.s01`), read-only.
//!
//! An image is one or more segment files (`.E01` to `.E99`, then `.EAA`...). Each starts with a
//! 13-byte header and is a chain of sections; a section has a 76-byte descriptor with its type and
//! the offset of the next. Four matter here: `volume` (chunk count and geometry), `sectors` (chunk
//! data), `table` (where each chunk starts) and `next` / `done` (end of a segment). `table2` is a
//! copy of `table`. The oldest dialects keep the chunk data inside the `table` section.
//!
//! A chunk is 32 KiB as a rule, either a zlib stream or plain bytes with an Adler-32 after them.
//! Table entries are read as they are needed, so memory grows with the number of tables only.
//!
//! Checksums are checked where the format has them: a plain chunk's and a table's Adler-32 (a zlib
//! stream carries its own). A damaged `table` is replaced by its `table2`.
//!
//! The case notes, hashes and error list are not read. EnCase 7's `.Ex01` is a different format.

use std::fs::File;
use std::io::{self, Read, Seek, SeekFrom};
use std::path::{Path, PathBuf};

use anyhow::{bail, Context, Result};
use disk_core::io_other;

const MAGIC: &[u8; 8] = b"EVF\x09\x0D\x0A\xFF\x00";
const FILE_HEADER: u64 = 13;
const DESCRIPTOR: u64 = 76;
const TABLE_HEADER: u64 = 24;
const MAX_CHUNK: u64 = 32 << 20;
const COMPRESSED: u32 = 0x8000_0000;

fn adler32(seed: u32, data: &[u8]) -> u32 {
    let (mut a, mut b) = (seed & 0xFFFF, seed >> 16);
    // As many bytes as fit before the sums could overflow.
    for part in data.chunks(5552) {
        for &byte in part {
            a += u32::from(byte);
            b += a;
        }
        a %= 65_521;
        b %= 65_521;
    }
    b << 16 | a
}

/// Whether a file starting with `head` is the first segment of an EWF image.
pub fn looks_like_ewf(head: &[u8]) -> bool {
    head.len() >= 13 && head.starts_with(MAGIC) && head[9..11] == [1, 0]
}

/// One table: `count` chunks from `first`, all in the same segment.
struct Table {
    first: u64,
    count: u64,
    segment: usize,
    entries: u64,
    base: u64,
    /// Where the last chunk's data ends.
    data_end: u64,
}

pub struct EwfReader {
    segments: Vec<File>,
    tables: Vec<Table>,
    size: u64,
    chunk_size: u64,
    pos: u64,
    /// The chunk last decoded.
    cached: Option<u64>,
    chunk: Vec<u8>,
}

struct Volume {
    chunks: u64,
    chunk_size: u64,
    size: u64,
}

impl EwfReader {
    /// Open an image by its first segment; the others are found beside it.
    pub fn open(path: &Path) -> Result<Self> {
        let mut segments: Vec<File> = Vec::new();
        let mut tables: Vec<Table> = Vec::new();
        let mut volume: Option<Volume> = None;
        let mut found = 0u64;
        loop {
            let index = segments.len();
            let name = segment_path(path, index).context("EWF: too many segment files")?;
            let mut file = File::open(&name)
                .with_context(|| format!("EWF: opening segment {}", name.display()))?;
            let mut head = [0u8; FILE_HEADER as usize];
            file.read_exact(&mut head)?;
            let number = u16::from_le_bytes([head[9], head[10]]);
            if !head.starts_with(MAGIC) || usize::from(number) != index + 1 {
                bail!("EWF: {} is not segment {}", name.display(), index + 1);
            }
            let last = read_segment(&mut file, index, &mut volume, &mut tables, &mut found)?;
            segments.push(file);
            if last {
                break;
            }
        }
        let volume = volume.context("EWF: no volume section")?;
        if found != volume.chunks {
            bail!("EWF: {found} of {} chunks found", volume.chunks);
        }
        Ok(Self {
            segments,
            tables,
            size: volume.size,
            chunk_size: volume.chunk_size,
            pos: 0,
            cached: None,
            chunk: Vec::new(),
        })
    }

    pub fn len(&self) -> u64 {
        self.size
    }

    pub fn is_empty(&self) -> bool {
        self.size == 0
    }

    fn load(&mut self, number: u64) -> io::Result<()> {
        if self.cached == Some(number) {
            return Ok(());
        }
        self.cached = None;
        let at = self.tables.partition_point(|t| t.first + t.count <= number);
        let table = self
            .tables
            .get(at)
            .ok_or_else(|| io_other("EWF: chunk outside the tables"))?;
        let file = &mut self.segments[table.segment];
        let slot = number - table.first;
        let last = slot + 1 == table.count;
        let mut raw = [0u8; 8];
        file.seek(SeekFrom::Start(table.entries + slot * 4))?;
        file.read_exact(&mut raw[..if last { 4 } else { 8 }])?;
        let entry = u32::from_le_bytes([raw[0], raw[1], raw[2], raw[3]]);
        let next = u32::from_le_bytes([raw[4], raw[5], raw[6], raw[7]]);
        let start = table.base + u64::from(entry & !COMPRESSED);
        let end = if last {
            table.data_end
        } else {
            table.base + u64::from(next & !COMPRESSED)
        };
        let want = (self.size - number * self.chunk_size).min(self.chunk_size) as usize;
        let stored = end
            .checked_sub(start)
            .filter(|&n| n > 0 && n <= MAX_CHUNK * 2);
        let stored = stored.ok_or_else(|| io_other("EWF: bad chunk offset"))?;
        file.seek(SeekFrom::Start(start))?;
        self.chunk.clear();
        if entry & COMPRESSED != 0 {
            flate2::read::ZlibDecoder::new(file.take(stored))
                .take(self.chunk_size)
                .read_to_end(&mut self.chunk)?;
        } else {
            file.take(stored.min(self.chunk_size + 4))
                .read_to_end(&mut self.chunk)?;
            // The disk's last chunk can be short, and what follows it may be padding.
            let sound = [self.chunk_size as usize, want].into_iter().any(|len| {
                let sum = self.chunk.get(len..len + 4);
                sum.is_some_and(|s| *s == adler32(1, &self.chunk[..len]).to_le_bytes())
            });
            if !sound {
                return Err(io_other(format!("EWF: chunk {number} fails its checksum")));
            }
        }
        if self.chunk.len() < want {
            return Err(io_other(format!("EWF: chunk {number} is cut short")));
        }
        self.chunk.truncate(want);
        self.cached = Some(number);
        Ok(())
    }
}

/// Walk one segment's sections. Returns whether it is the last segment.
fn read_segment(
    file: &mut File,
    segment: usize,
    volume: &mut Option<Volume>,
    tables: &mut Vec<Table>,
    found: &mut u64,
) -> Result<bool> {
    let file_len = file.metadata()?.len();
    let mut at = FILE_HEADER;
    let mut sectors_end = None;
    let mut damaged = false;
    loop {
        let mut d = [0u8; DESCRIPTOR as usize];
        file.seek(SeekFrom::Start(at))?;
        file.read_exact(&mut d)
            .context("EWF: the image ends in the middle of a segment")?;
        let word = |o: usize| u64::from(u32::from_le_bytes([d[o], d[o + 1], d[o + 2], d[o + 3]]));
        let next = word(16) | word(20) << 32;
        let kind = d[..16].split(|&b| b == 0).next().unwrap_or_default();
        let body = at + DESCRIPTOR;
        if damaged && kind != b"table2" {
            bail!("EWF: a chunk table is damaged and has no copy");
        }
        match kind {
            b"done" => return Ok(true),
            b"next" => return Ok(false),
            b"volume" | b"disk" if volume.is_none() => {
                *volume = Some(read_volume(file, next.saturating_sub(body))?)
            }
            b"sectors" => sectors_end = Some(next),
            b"table" | b"table2" if kind == b"table" || damaged => {
                let mut h = [0u8; TABLE_HEADER as usize];
                file.read_exact(&mut h)?;
                let count = u64::from(u32::from_le_bytes([h[0], h[1], h[2], h[3]]));
                let mut base = [0u8; 8];
                base.copy_from_slice(&h[8..16]);
                let entries = body + TABLE_HEADER;
                let fits = next <= file_len && entries + count * 4 <= next;
                let sum = u32::from_le_bytes([h[20], h[21], h[22], h[23]]);
                // Without a `sectors` section the chunks follow the entries, which have no checksum.
                let sound = fits
                    && adler32(1, &h[..20]) == sum
                    && (sectors_end.is_none() || entries_sound(file, entries, count, next)?);
                if !sound && kind == b"table2" {
                    bail!("EWF: a chunk table and its copy are both damaged");
                }
                damaged = !sound;
                if count > 0 && sound {
                    tables.push(Table {
                        first: *found,
                        count,
                        segment,
                        entries,
                        base: u64::from_le_bytes(base),
                        data_end: sectors_end.take().unwrap_or(next),
                    });
                    *found += count;
                }
            }
            _ => {}
        }
        if next <= at || next >= file_len {
            bail!("EWF: the section chain is broken; the image may be cut short");
        }
        at = next;
    }
}

/// Whether the Adler-32 after a table's entries is right, reading a page at a time.
fn entries_sound(file: &mut File, at: u64, count: u64, end: u64) -> io::Result<bool> {
    if at + count * 4 + 4 > end {
        return Ok(true);
    }
    file.seek(SeekFrom::Start(at))?;
    let (mut left, mut sum) = (count * 4, 1);
    let mut page = [0u8; 4096];
    while left > 0 {
        let n = left.min(4096) as usize;
        file.read_exact(&mut page[..n])?;
        sum = adler32(sum, &page[..n]);
        left -= n as u64;
    }
    let mut own = [0u8; 4];
    file.read_exact(&mut own)?;
    Ok(own == sum.to_le_bytes())
}

fn read_volume(file: &mut File, len: u64) -> Result<Volume> {
    let mut v = [0u8; 24];
    file.read_exact(&mut v)?;
    let word = |o: usize| u64::from(u32::from_le_bytes([v[o], v[o + 1], v[o + 2], v[o + 3]]));
    let (chunks, per_chunk, sector) = (word(4), word(8), word(12));
    // The 94-byte section of SMART and the first EnCase has a 32-bit sector count.
    let sectors = if len < 1052 {
        word(16)
    } else {
        word(16) | word(20) << 32
    };
    let chunk_size = per_chunk * sector;
    let size = sectors.checked_mul(sector);
    let sane = matches!(sector, 512 | 1024 | 2048 | 4096) && (1..=MAX_CHUNK).contains(&chunk_size);
    match size {
        Some(size) if sane && size > 0 && size.div_ceil(chunk_size) == chunks => Ok(Volume {
            chunks,
            chunk_size,
            size,
        }),
        _ => bail!("EWF: the volume section does not add up"),
    }
}

/// The file name of segment `index` (from 0): `.E01` to `.E99`, `.EAA` to `.EZZ`, `.FAA`...
fn segment_path(first: &Path, index: usize) -> Option<PathBuf> {
    if index == 0 {
        return Some(first.to_path_buf());
    }
    let ext = first.extension()?.to_str()?;
    let letter = ext.chars().next()?;
    let number = index + 1;
    let name = if number < 100 {
        format!("{letter}{number:02}")
    } else {
        let n = number - 100;
        let a = if letter.is_ascii_lowercase() {
            b'a'
        } else {
            b'A'
        };
        let first = (letter as u8).checked_add(u8::try_from(n / 676).ok()?)?;
        if first > a + 25 {
            return None;
        }
        let digits = [first, a + (n / 26 % 26) as u8, a + (n % 26) as u8];
        digits.iter().map(|&b| b as char).collect()
    };
    Some(first.with_extension(name))
}

impl Read for EwfReader {
    fn read(&mut self, buf: &mut [u8]) -> io::Result<usize> {
        if self.pos >= self.size || buf.is_empty() {
            return Ok(0);
        }
        self.load(self.pos / self.chunk_size)?;
        let from = (self.pos % self.chunk_size) as usize;
        let n = buf.len().min(self.chunk.len() - from);
        buf[..n].copy_from_slice(&self.chunk[from..from + n]);
        self.pos += n as u64;
        Ok(n)
    }
}

impl Seek for EwfReader {
    fn seek(&mut self, pos: SeekFrom) -> io::Result<u64> {
        let target = match pos {
            SeekFrom::Start(n) => Some(n),
            SeekFrom::End(d) => self.size.checked_add_signed(d),
            SeekFrom::Current(d) => self.pos.checked_add_signed(d),
        };
        self.pos = target
            .ok_or_else(|| io::Error::new(io::ErrorKind::InvalidInput, "seek before the start"))?;
        Ok(self.pos)
    }
}

#[cfg(test)]
mod tests {
    use super::*;

    /// Unpack fixtures into a folder and return the first one's path.
    fn unpack(dir: &Path, names: &[&str]) -> PathBuf {
        for name in names {
            let from = format!(
                "{}/../../tests/fixtures/ewf/{name}.zst",
                env!("CARGO_MANIFEST_DIR")
            );
            let raw = zstd::decode_all(File::open(from).unwrap()).unwrap();
            std::fs::write(dir.join(name), raw).unwrap();
        }
        dir.join(names[0])
    }

    fn check(mut r: EwfReader) {
        assert_eq!(r.len(), 12291 * 512);
        // Out of order, so chunks are found through the tables and not by running on.
        for sector in [12288u64, 0, 8, 5992, 9000, 64, 12280] {
            let mut b = [0u8; 16];
            r.seek(SeekFrom::Start(sector * 512)).unwrap();
            r.read_exact(&mut b).unwrap();
            assert_eq!(b, *format!("sector {sector:08}\n").as_bytes(), "{sector}");
        }
        r.seek(SeekFrom::Start(0)).unwrap();
        let mut all = Vec::new();
        r.read_to_end(&mut all).unwrap();
        assert_eq!(all.len(), 12291 * 512);
        let zeros = &all[6000 * 512..9000 * 512];
        assert!(zeros.iter().all(|&b| b == 0));
        assert!(all[100 * 512..240 * 512]
            .chunks(512)
            .all(|s| s != [0u8; 512]));
    }

    #[test]
    fn single_files_read_in_both_dialects() {
        let dir = tempfile::tempdir().unwrap();
        for name in ["encase5.E01", "ftk.E01"] {
            let path = unpack(dir.path(), &[name]);
            assert!(looks_like_ewf(&std::fs::read(&path).unwrap()));
            check(EwfReader::open(&path).unwrap());
        }
    }

    #[test]
    fn a_split_image_needs_every_segment() {
        let dir = tempfile::tempdir().unwrap();
        let names = [
            "split.E01",
            "split.E02",
            "split.E03",
            "split.E04",
            "split.E05",
        ];
        let path = unpack(dir.path(), &names);
        check(EwfReader::open(&path).unwrap());
        let err = EwfReader::open(&dir.path().join("split.E02"))
            .err()
            .unwrap();
        assert!(err.to_string().contains("is not segment 1"), "{err}");
        std::fs::remove_file(dir.path().join("split.E03")).unwrap();
        let err = EwfReader::open(&path).err().unwrap();
        assert!(err.to_string().contains("split.E03"), "{err}");
    }

    #[test]
    fn damaged_chunks_and_tables_are_noticed() {
        let dir = tempfile::tempdir().unwrap();
        for name in ["encase5.E01", "ftk.E01"] {
            let path = unpack(dir.path(), &[name]);
            let good = std::fs::read(&path).unwrap();
            let r = EwfReader::open(&path).unwrap();
            let entries = r.tables[0].entries as usize;
            // The first copy of the table has a bad entry; the second one stands in.
            let mut img = good.clone();
            img[entries + 8] ^= 1;
            std::fs::write(&path, &img).unwrap();
            check(EwfReader::open(&path).unwrap());
            // A bit changed in a chunk that is stored as it is.
            let (mut plain, mut at) = (None, 0);
            while plain.is_none() && at < r.tables[0].count as usize {
                let e = &good[entries + at * 4..][..4];
                let e = u32::from_le_bytes([e[0], e[1], e[2], e[3]]);
                plain = (e & COMPRESSED == 0).then_some(r.tables[0].base as usize + e as usize);
                at += 1;
            }
            let Some(plain) = plain else { continue };
            let mut img = good;
            img[plain + 100] ^= 1;
            std::fs::write(&path, &img).unwrap();
            let mut r = EwfReader::open(&path).unwrap();
            let err = r.read_to_end(&mut Vec::new()).unwrap_err();
            assert!(err.to_string().contains("checksum"), "{err}");
        }
    }

    #[test]
    fn a_cut_file_is_refused() {
        let dir = tempfile::tempdir().unwrap();
        let path = unpack(dir.path(), &["ftk.E01"]);
        let raw = std::fs::read(&path).unwrap();
        for len in [13, 400, raw.len() / 2, raw.len() - 200] {
            std::fs::write(&path, &raw[..len]).unwrap();
            assert!(EwfReader::open(&path).is_err(), "{len}");
        }
    }

    #[test]
    fn segment_names_run_past_99() {
        let name = |first: &str, i: usize| {
            let p = segment_path(Path::new(first), i)?;
            p.extension().map(|e| e.to_string_lossy().into_owned())
        };
        assert_eq!(name("a.E01", 98).unwrap(), "E99");
        assert_eq!(name("a.E01", 99).unwrap(), "EAA");
        assert_eq!(name("a.E01", 125).unwrap(), "EBA");
        assert_eq!(name("a.e01", 99 + 676).unwrap(), "faa");
        assert_eq!(name("a.E01", 99 + 21 * 676 - 1).unwrap(), "YZZ");
        assert!(name("a.E01", 99 + 22 * 676).is_none());
    }
}
