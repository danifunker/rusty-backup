//! Advanced Forensic Format images (AFF version 3, `.aff`), read-only.
//!
//! `AFF10\r\n\0`, then segments: `AFF\0`, name length, data length and an argument (all big-endian),
//! the name, the data, and `ATT\0` with the segment's whole length. Known names:
//!
//! - `pagesize` (argument) and `imagesize` (8 bytes, low half first); `segsize` in the first versions.
//! - `page<n>` (once `seg<n>`), the disk's data. Bit 0 of the argument means compressed, and bits 4-7
//!   say how: 0 zlib, 1 bzip2, 2 LZMA, 3 a page of zeros. A missing page reads as zeros.
//!
//! A later segment replaces an earlier one of the same name. Encrypted pages, bzip2 pages, the split
//! `.afd` / `.afm` forms and AFF4 are refused or not recognised.

use std::fs::File;
use std::io::{self, BufReader, Read, Seek, SeekFrom};
use std::path::Path;

use anyhow::{bail, Context, Result};
use disk_core::io_other;

const MAGIC: &[u8; 8] = b"AFF10\r\n\0";
const SEGMENT: &[u8; 4] = b"AFF\0";
const TAIL: &[u8; 4] = b"ATT\0";
const HEADER: u64 = 16;
const TRAILER: u64 = 8;
/// The library's default page is 16 MiB; a page is held in memory whole.
const MAX_PAGE: u64 = 256 << 20;
const COMPRESSED: u32 = 1;

pub fn looks_like_aff(head: &[u8]) -> bool {
    head.starts_with(MAGIC)
}

#[derive(Debug, Clone, Copy)]
struct Page {
    at: u64,
    len: u32,
    arg: u32,
}

pub struct AffReader {
    file: File,
    pages: Vec<Option<Page>>,
    size: u64,
    page_size: u64,
    pos: u64,
    /// The page last decoded.
    cached: Option<u64>,
    page: Vec<u8>,
}

fn be32(b: &[u8], o: usize) -> u32 {
    u32::from_be_bytes([b[o], b[o + 1], b[o + 2], b[o + 3]])
}

fn page_number(name: &str) -> Option<usize> {
    let digits = name
        .strip_prefix("page")
        .or_else(|| name.strip_prefix("seg"))?;
    digits.parse().ok()
}

impl AffReader {
    pub fn open(path: &Path) -> Result<Self> {
        let file = File::open(path).with_context(|| format!("AFF: opening {}", path.display()))?;
        let len = file.metadata()?.len();
        let mut r = BufReader::new(file);
        let mut head = [0u8; 8];
        r.read_exact(&mut head)?;
        if !looks_like_aff(&head) {
            bail!("AFF: no header");
        }
        let (mut pages, mut size, mut page_size) = (Vec::new(), None, None);
        let mut at = 8;
        while at < len {
            let mut h = [0u8; HEADER as usize];
            r.read_exact(&mut h).context("AFF: the file is cut short")?;
            let (name_len, data_len) = (be32(&h, 4), be32(&h, 8));
            let whole = HEADER + u64::from(name_len) + u64::from(data_len) + TRAILER;
            if !h.starts_with(SEGMENT) || name_len > 256 || at + whole > len {
                bail!("AFF: the segment at {at:#x} is damaged or cut short");
            }
            let mut name = vec![0u8; name_len as usize];
            r.read_exact(&mut name)?;
            let name = String::from_utf8_lossy(&name).into_owned();
            let data = at + HEADER + u64::from(name_len);
            if name == "imagesize" && data_len == 8 {
                let mut v = [0u8; 8];
                r.read_exact(&mut v)?;
                size = Some(u64::from(be32(&v, 4)) << 32 | u64::from(be32(&v, 0)));
            } else if name == "pagesize" || name == "segsize" {
                page_size = Some(u64::from(be32(&h, 12)));
            } else if name.starts_with("page") && name.contains("/aes") {
                bail!("AFF: the image is encrypted");
            } else if let Some(n) = page_number(&name) {
                // An index past what the file could describe is damage, not a big disk.
                if n as u64 > (1 << 32) / 512 {
                    bail!("AFF: page {n} is out of range");
                }
                if pages.len() <= n {
                    pages.resize(n + 1, None);
                }
                pages[n] = Some(Page {
                    at: data,
                    len: data_len,
                    arg: be32(&h, 12),
                });
            }
            let mut tail = [0u8; TRAILER as usize];
            r.seek(SeekFrom::Start(data + u64::from(data_len)))?;
            r.read_exact(&mut tail)?;
            if !tail.starts_with(TAIL) || u64::from(be32(&tail, 4)) != whole {
                bail!("AFF: the segment at {at:#x} has no proper end");
            }
            at += whole;
        }
        let size = size.context("AFF: the image size is missing")?;
        let page_size = page_size
            .filter(|n| (512..=MAX_PAGE).contains(n))
            .context("AFF: the page size is missing or absurd")?;
        Ok(Self {
            file: r.into_inner(),
            pages,
            size,
            page_size,
            pos: 0,
            cached: None,
            page: Vec::new(),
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
        let want = (self.size - number * self.page_size).min(self.page_size) as usize;
        self.page.clear();
        let page = self.pages.get(number as usize).copied().flatten();
        if let Some(p) = page.filter(|p| !is_zero(p.arg)) {
            self.file.seek(SeekFrom::Start(p.at))?;
            let raw = (&mut self.file).take(u64::from(p.len));
            let limit = self.page_size;
            match (p.arg & COMPRESSED != 0, p.arg >> 4 & 15) {
                (false, _) => {
                    raw.take(limit).read_to_end(&mut self.page)?;
                }
                (true, 0) => {
                    let z = flate2::read::ZlibDecoder::new(raw);
                    z.take(limit).read_to_end(&mut self.page)?;
                }
                (true, 2) => {
                    let mut raw = BufReader::new(raw);
                    let mut out = Capped {
                        out: &mut self.page,
                        limit: limit as usize,
                    };
                    lzma_rs::lzma_decompress(&mut raw, &mut out)
                        .map_err(|e| io_other(format!("AFF: page {number}: {e:?}")))?;
                }
                (true, how) => {
                    let what = if how == 1 {
                        "bzip2"
                    } else {
                        "an unknown method"
                    };
                    let text = format!("AFF: page {number} is compressed with {what}");
                    return Err(io::Error::new(io::ErrorKind::Unsupported, text));
                }
            }
            if self.page.len() < want {
                return Err(io_other(format!("AFF: page {number} is cut short")));
            }
        }
        self.page.resize(want, 0);
        self.cached = Some(number);
        Ok(())
    }
}

/// Stops a damaged LZMA stream from growing past one page.
struct Capped<'a> {
    out: &'a mut Vec<u8>,
    limit: usize,
}

impl io::Write for Capped<'_> {
    fn write(&mut self, buf: &[u8]) -> io::Result<usize> {
        if self.out.len() + buf.len() > self.limit {
            return Err(io_other("the page is longer than the image says"));
        }
        self.out.extend_from_slice(buf);
        Ok(buf.len())
    }

    fn flush(&mut self) -> io::Result<()> {
        Ok(())
    }
}

fn is_zero(arg: u32) -> bool {
    arg & COMPRESSED != 0 && arg >> 4 & 15 == 3
}

impl Read for AffReader {
    fn read(&mut self, buf: &mut [u8]) -> io::Result<usize> {
        if self.pos >= self.size || buf.is_empty() {
            return Ok(0);
        }
        self.load(self.pos / self.page_size)?;
        let from = (self.pos % self.page_size) as usize;
        let n = buf.len().min(self.page.len() - from);
        buf[..n].copy_from_slice(&self.page[from..from + n]);
        self.pos += n as u64;
        Ok(n)
    }
}

impl Seek for AffReader {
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

    fn unpack(dir: &Path, name: &str) -> std::path::PathBuf {
        let root = env!("CARGO_MANIFEST_DIR");
        let from = format!("{root}/../../tests/fixtures/aff/{name}.zst");
        let raw = zstd::decode_all(File::open(from).unwrap()).unwrap();
        let to = dir.join(name);
        std::fs::write(&to, raw).unwrap();
        to
    }

    /// The disk the fixtures hold, less its random stretch (see the README there).
    fn text() -> Vec<u8> {
        let lines = (0..).flat_map(|i| format!("aff line {i}\n").into_bytes());
        let mut disk: Vec<u8> = lines.take(5 << 20).collect();
        disk[1 << 20..2 << 20].fill(0);
        disk
    }

    #[test]
    fn each_compression_reads() {
        let dir = tempfile::tempdir().unwrap();
        let want = text();
        let random = 3 << 20..(3 << 20) + 200_000;
        let mut disks = Vec::new();
        for name in ["zlib.aff", "lzma.aff", "plain.aff"] {
            let mut r = AffReader::open(&unpack(dir.path(), name)).unwrap();
            assert_eq!(r.len(), 5 << 20);
            // A page out of order first, then everything.
            let mut b = [0u8; 100];
            r.seek(SeekFrom::Start((4 << 20) - 50)).unwrap();
            r.read_exact(&mut b).unwrap();
            assert_eq!(b[..], want[(4 << 20) - 50..(4 << 20) + 50]);
            let mut all = Vec::new();
            r.seek(SeekFrom::Start(0)).unwrap();
            r.read_to_end(&mut all).unwrap();
            assert!(all[..random.start] == want[..random.start], "{name}");
            assert!(all[random.end..] == want[random.end..], "{name}");
            disks.push(all);
        }
        assert!(disks[0] == disks[1] && disks[1] == disks[2]);
    }

    #[test]
    fn a_cut_file_is_refused() {
        let dir = tempfile::tempdir().unwrap();
        let path = unpack(dir.path(), "zlib.aff");
        let len = std::fs::metadata(&path).unwrap().len();
        let file = std::fs::OpenOptions::new().write(true).open(&path).unwrap();
        file.set_len(len - 1).unwrap();
        assert!(AffReader::open(&path).is_err());
    }
}
