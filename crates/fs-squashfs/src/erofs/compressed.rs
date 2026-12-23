//! EROFS compressed files: the cluster index and the codecs.
//!
//! A file is cut into logical clusters (usually one block). Each has an index entry saying whether a compressed
//! extent starts in it, at which offset, and where its physical cluster is; an extent runs to the next start.
//!
//! - After the inode and its xattrs, 8-aligned, is an 8-byte map header: fragment offset or inline size,
//!   advice bits, two algorithms (4 bits each) and the logical cluster size as a shift over the block size.
//! - Layout 1 has one 8-byte entry per cluster, 8 bytes after the header. Layout 3 packs them: up to seven
//!   4-byte entries until 32-byte alignment, runs of 16 in 32 bytes, then pairs in 8 bytes. A pack ends with
//!   the block its first extent follows, so an entry's own block is counted from there.
//! - Entry types: 0 stored, 1 and 3 compressed with the first or second algorithm, 2 no start here. The entry
//!   right after a start may hold the length of a physical cluster of several blocks.
//! - Compressed data ends at the end of its cluster, after leading zeros.
//! - The last extent may be inline after the index, or a piece of the "packed" inode that many files share.

use std::io::{Cursor, Read, Seek, Write};

use disk_core::filesystem::FilesystemError;

use super::{ErofsFilesystem, Inode};
use crate::zstd_compat;

const COMPACT_2B: u16 = 0x01;
const BIG_FIRST: u16 = 0x02;
const BIG_SECOND: u16 = 0x04;
const INLINE_TAIL: u16 = 0x08;
const INTERLACED: u16 = 0x10;
const FRAGMENT_TAIL: u16 = 0x20;
/// Set in a length entry: the rest is the physical cluster's blocks.
const LENGTH_MARK: u16 = 1 << 11;
const STORED: u8 = 0;
const FIRST: u8 = 1;
const NO_START: u8 = 2;
/// The kernel's own limits on one extent.
const MAX_EXTENT: u64 = 12 << 20;
const MAX_CLUSTER: u64 = 1 << 20;

fn bad(what: impl std::fmt::Display) -> FilesystemError {
    FilesystemError::InvalidData(format!("EROFS: {what}"))
}

/// One logical cluster's entry.
#[derive(Clone, Copy)]
struct Entry {
    kind: u8,
    /// Where in the cluster the extent starts.
    start: u64,
    /// The physical cluster's first block.
    block: u64,
    /// The physical cluster's length, when this entry holds one.
    length: Option<u64>,
    /// Just past this entry's pack.
    end: u64,
}

struct Map {
    compact: bool,
    advice: u16,
    algorithms: u8,
    /// Logical cluster size as a shift.
    bits: u32,
    clusters: u64,
    index: u64,
    fragment: u64,
    inline: u64,
}

impl Map {
    fn big(&self, kind: u8) -> bool {
        let flag = if kind == FIRST { BIG_FIRST } else { BIG_SECOND };
        self.advice & flag != 0
    }

    /// The byte position, entry size and entries per pack for a cluster.
    fn place(&self, n: u64) -> (u64, u64, u64) {
        if !self.compact {
            return (self.index + n * 8, 8, 1);
        }
        let head = ((32 - self.index % 32) / 4 % 8).min(self.clusters);
        let dense = if self.advice & COMPACT_2B != 0 {
            (self.clusters - head) / 16 * 16
        } else {
            0
        };
        if n < head {
            (self.index + n * 4, 4, 2)
        } else if n < head + dense {
            (self.index + head * 4 + (n - head) * 2, 2, 16)
        } else {
            let at = self.index + head * 4 + dense * 2 + (n - head - dense) * 4;
            (at, 4, 2)
        }
    }
}

/// A packed entry's type and low bits.
fn packed(pack: &[u8], low: u32, width: usize, i: usize) -> (u8, u16) {
    let bit = width * i;
    let raw = &pack[bit / 8..bit / 8 + 4];
    let v = u32::from_le_bytes([raw[0], raw[1], raw[2], raw[3]]) >> (bit % 8);
    ((v >> low & 3) as u8, (v & ((1 << low) - 1)) as u16)
}

impl<R: Read + Seek> ErofsFilesystem<R> {
    fn map(&mut self, ino: &Inode) -> Result<Map, FilesystemError> {
        let at = (ino.at + ino.meta_len).next_multiple_of(8);
        let mut h = [0u8; 8];
        self.read_at(at, &mut h)?;
        let word = u64::from_le_bytes(h);
        let compact = ino.layout == 3;
        if h[7] & 0x80 != 0 {
            // The whole file is in the packed inode, and there is no index.
            return Ok(Map {
                compact,
                advice: FRAGMENT_TAIL,
                algorithms: 0,
                bits: 0,
                clusters: 0,
                index: 0,
                fragment: word & !(1 << 63),
                inline: 0,
            });
        }
        let bits = self.block.trailing_zeros() + u32::from(h[7] & 7);
        if compact && bits > 14 {
            return Err(bad("a packed index with clusters this large"));
        }
        Ok(Map {
            compact,
            advice: u16::from_le_bytes([h[4], h[5]]),
            algorithms: h[6],
            bits,
            clusters: ino.size.div_ceil(1 << bits),
            index: at + if compact { 8 } else { 16 },
            fragment: u64::from(u32::from_le_bytes([h[0], h[1], h[2], h[3]])),
            inline: u64::from(u16::from_le_bytes([h[2], h[3]])),
        })
    }

    fn cluster(&mut self, map: &Map, n: u64) -> Result<Entry, FilesystemError> {
        let (at, size, count) = map.place(n);
        if !map.compact {
            let mut e = [0u8; 8];
            self.read_at(at, &mut e)?;
            let first = u16::from_le_bytes([e[4], e[5]]);
            return Ok(Entry {
                kind: e[0] & 3,
                start: u64::from(u16::from_le_bytes([e[2], e[3]])),
                block: u64::from(u32::from_le_bytes([e[4], e[5], e[6], e[7]])),
                length: (first & LENGTH_MARK != 0).then(|| u64::from(first & !LENGTH_MARK)),
                end: at + size,
            });
        }
        // Packs are aligned within the block, which is itself aligned in the image.
        let len = size * count;
        let pack_at = at / len * len;
        let mut pack = [0u8; 32];
        let pack = &mut pack[..len as usize];
        self.read_at(pack_at, pack)?;
        let low = map.bits.max(12);
        let width = (len as usize - 4) * 8 / count as usize;
        let i = ((at - pack_at) / size) as usize;
        let (kind, value) = packed(pack, low, width, i);
        let base = pack.len() - 4;
        let base = u32::from_le_bytes([pack[base], pack[base + 1], pack[base + 2], pack[base + 3]]);
        let big = map.advice & BIG_FIRST != 0;
        // Blocks used by the extents that start earlier in this pack.
        let mut before = u64::from(!big);
        let mut left = i;
        while left > 0 {
            left -= 1;
            let (kind, value) = packed(pack, low, width, left);
            if kind != NO_START {
                before += 1;
            } else if big && value & LENGTH_MARK != 0 {
                before += u64::from(value & !LENGTH_MARK);
                // The start it belongs to is already counted by its length.
                left = left.saturating_sub(1);
            }
        }
        Ok(Entry {
            kind,
            start: u64::from(value),
            block: u64::from(base) + before,
            length: (kind == NO_START && big && value & LENGTH_MARK != 0)
                .then(|| u64::from(value & !LENGTH_MARK)),
            end: pack_at + len,
        })
    }

    /// Stream `len` bytes of a compressed file from `skip`.
    pub(super) fn copy_compressed(
        &mut self,
        ino: &Inode,
        skip: u64,
        len: u64,
        out: &mut dyn Write,
    ) -> Result<u64, FilesystemError> {
        let want_end = skip.saturating_add(len).min(ino.size);
        if skip >= want_end {
            return Ok(0);
        }
        let map = self.map(ino)?;
        if map.clusters == 0 {
            let at = map.fragment.saturating_add(skip);
            return self.copy_fragment(ino, at, want_end - skip, out);
        }
        // Step back to the extent that holds `skip`.
        let mut n = skip >> map.bits;
        let mut head = loop {
            let e = self.cluster(&map, n)?;
            if e.kind != NO_START && (n << map.bits) + e.start <= skip {
                break e;
            }
            n = n
                .checked_sub(1)
                .ok_or_else(|| bad("a file starts without an extent"))?;
        };
        let mut done = 0;
        while skip + done < want_end {
            let from = (n << map.bits) + head.start;
            // Find where the next extent starts, noting this one's length on the way.
            let (mut at, mut blocks, mut next) = (n + 1, None, None);
            let mut end = head.end;
            while at < map.clusters {
                let e = self.cluster(&map, at)?;
                end = e.end;
                if e.kind != NO_START {
                    // An entry at the very end of the file only marks it.
                    next = Some(e).filter(|e| (at << map.bits) + e.start < ino.size);
                    break;
                }
                if at == n + 1 {
                    blocks = e.length;
                }
                at += 1;
            }
            let to = next.map_or(ino.size, |e| (at << map.bits) + e.start);
            if to <= from || to > ino.size {
                return Err(bad("the extents are out of order"));
            }
            let first = skip + done - from;
            let take = to.min(want_end) - from - first;
            let last = next.is_none();
            if last && map.advice & FRAGMENT_TAIL != 0 {
                let high = if map.compact { 0 } else { head.block << 32 };
                let at = (map.fragment | high).saturating_add(first);
                done += self.copy_fragment(ino, at, take, out)?;
            } else {
                let inline = last && map.advice & INLINE_TAIL != 0;
                let (place, size) = if inline {
                    (end, map.inline)
                } else {
                    let several = head.kind != STORED && map.big(head.kind);
                    let blocks = blocks.filter(|_| several);
                    let size = blocks.map_or(1 << map.bits, |b| b * self.block);
                    (head.block * self.block, size)
                };
                let data = self.extent(&map, head.kind, (place, size), from, first + take)?;
                out.write_all(&data[first as usize..(first + take) as usize])?;
                done += take;
            }
            let Some(e) = next else { break };
            (n, head) = (at, e);
        }
        Ok(done)
    }

    /// Unpack the first `want` bytes of the extent that starts at `from` in the file.
    fn extent(
        &mut self,
        map: &Map,
        kind: u8,
        (at, size): (u64, u64),
        from: u64,
        want: u64,
    ) -> Result<Vec<u8>, FilesystemError> {
        if size == 0 || size > MAX_CLUSTER || want > MAX_EXTENT {
            return Err(bad("an extent has an impossible size"));
        }
        let mut raw = vec![0u8; size as usize];
        self.read_at(at, &mut raw)?;
        let want = want as usize;
        if kind == STORED {
            if want > raw.len() {
                return Err(bad("a stored extent is longer than its cluster"));
            }
            if map.advice & INTERLACED != 0 {
                // Each byte is where it would be in an uncompressed block.
                let turn = (from % self.block) as usize;
                if turn > raw.len() {
                    return Err(bad("a stored extent is cut short"));
                }
                raw.rotate_left(turn);
            }
            return Ok(raw);
        }
        let zeros = raw.iter().take_while(|&&b| b == 0).count();
        let padded = self.incompat & super::INCOMPAT_PADDED != 0;
        let body = &raw[if padded { zeros } else { 0 }..];
        let algorithm = if kind == FIRST {
            map.algorithms & 15
        } else {
            map.algorithms >> 4
        };
        let data = match algorithm {
            0 => lz4(body, want)?,
            1 => microlzma(body, want)?,
            2 => {
                let mut data = Vec::with_capacity(want);
                flate2::read::DeflateDecoder::new(body)
                    .take(want as u64)
                    .read_to_end(&mut data)?;
                data
            }
            3 => zstd_compat::decode_capped(body, MAX_EXTENT as usize)?,
            other => return Err(bad(format!("compression method {other} is not known"))),
        };
        if data.len() < want {
            return Err(bad("an extent unpacks to less than its size"));
        }
        Ok(data)
    }

    fn copy_fragment(
        &mut self,
        ino: &Inode,
        skip: u64,
        len: u64,
        out: &mut dyn Write,
    ) -> Result<u64, FilesystemError> {
        let packed = self.packed_nid.ok_or_else(|| bad("no packed inode"))?;
        let packed = self.inode(packed)?;
        // Nothing in the packed inode may point back into it.
        if packed.at == ino.at || skip.saturating_add(len) > packed.size {
            return Err(bad("a fragment is outside the packed inode"));
        }
        if matches!(packed.layout, 1 | 3) && self.map(&packed)?.advice & FRAGMENT_TAIL != 0 {
            return Err(bad("the packed inode has a fragment of its own"));
        }
        self.copy_range(&packed, skip, len, out)
    }
}

/// The first `want` bytes of an LZ4 block that may be longer, or be followed by padding.
fn lz4(src: &[u8], want: usize) -> Result<Vec<u8>, FilesystemError> {
    let short = || bad("an LZ4 block is cut short");
    let mut out: Vec<u8> = Vec::with_capacity(want);
    let mut at = 0;
    let more = |at: &mut usize, n: usize| -> Result<usize, FilesystemError> {
        let mut n = n;
        if n == 15 {
            loop {
                let b = *src.get(*at).ok_or_else(short)?;
                *at += 1;
                n += usize::from(b);
                if b != 255 {
                    break;
                }
            }
        }
        Ok(n)
    };
    while out.len() < want {
        let token = *src.get(at).ok_or_else(short)?;
        at += 1;
        let n = more(&mut at, usize::from(token >> 4))?.min(want - out.len());
        out.extend_from_slice(src.get(at..at + n).ok_or_else(short)?);
        at += n;
        if out.len() == want {
            break;
        }
        let back = src.get(at..at + 2).ok_or_else(short)?;
        let back = usize::from(u16::from_le_bytes([back[0], back[1]]));
        at += 2;
        let n = more(&mut at, usize::from(token & 15))? + 4;
        if back == 0 || back > out.len() {
            return Err(bad("an LZ4 block copies from before its start"));
        }
        for _ in 0..n.min(want - out.len()) {
            out.push(out[out.len() - back]);
        }
    }
    Ok(out)
}

/// An LZMA stream with no header, whose first byte is the inverted properties instead of zero.
fn microlzma(src: &[u8], want: usize) -> Result<Vec<u8>, FilesystemError> {
    let (first, rest) = src.split_first().ok_or_else(|| bad("no LZMA data"))?;
    let run = |window: usize, size: u64| {
        let mut stream = vec![!first];
        stream.extend_from_slice(&(window as u32).to_le_bytes());
        stream.extend_from_slice(&size.to_le_bytes());
        stream.push(0);
        stream.extend_from_slice(rest);
        let mut out = Prefix(Vec::with_capacity(want));
        let done = lzma_rs::lzma_decompress(&mut Cursor::new(stream), &mut out);
        (out.0, done)
    };
    if want >= SMALLEST_WINDOW {
        // The decoder writes each time its window fills, so one of `want` bytes stops it right there.
        let (out, done) = run(want, u64::MAX);
        return match done {
            Err(e) if out.len() < want => Err(bad(format!("LZMA: {e:?}"))),
            _ => Ok(out),
        };
    }
    // It refuses a match that runs past the size it was given, by up to 272 bytes.
    let mut error = None;
    for extra in 0..LONGEST_MATCH {
        // A window nothing here can fill, so there is one write at the end.
        match run(2 * SMALLEST_WINDOW, (want + extra) as u64) {
            (out, Ok(())) => return Ok(out),
            (_, Err(e)) => error = Some(e),
        }
    }
    Err(bad(format!("LZMA: {error:?}")))
}

const SMALLEST_WINDOW: usize = 4096;
const LONGEST_MATCH: usize = 273;

/// Takes one write and refuses the next.
struct Prefix(Vec<u8>);

impl Write for Prefix {
    fn write(&mut self, data: &[u8]) -> std::io::Result<usize> {
        if !self.0.is_empty() {
            return Err(std::io::ErrorKind::Other.into());
        }
        self.0.extend_from_slice(data);
        Ok(data.len())
    }

    fn flush(&mut self) -> std::io::Result<()> {
        Ok(())
    }
}
