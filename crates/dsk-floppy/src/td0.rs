//! Sydex TeleDisk `.td0` floppy images, decoded read-only to a flat sector image.
//!
//! A 12-byte header with its own CRC (`TD`, or `td` when everything after it is compressed), an
//! optional dated comment, then tracks: sector count (FFh ends the disk), cylinder, side, CRC. Each
//! sector has a 6-byte header with its ID, flags and the low byte of its data's CRC, then unless the
//! flags say otherwise a data block: a length, a method and the bytes. Method 0 is raw, 1 repeats a
//! two-byte pattern, 2 is a mix of literal runs and repeated patterns.
//!
//! TeleDisk 2's "advanced compression" is LZSS with adaptive Huffman coding, the scheme of
//! Okumura and Yoshizaki's LZHUF: a 4 KiB window that starts as spaces, matches of 3 to 60 bytes.
//! TeleDisk 1's older method (12-bit LZW) isn't read.
//!
//! Sectors are laid out as [`crate::imd`] does it, by physical position and sector number.

use std::collections::BTreeMap;

use anyhow::{bail, Result};

use crate::imd::{lay_out, RawSector};
/// A decoded sector dump: image, geometry, suspect sectors and notes.
pub use crate::imd::{ImdDisk as SectorDump, ImdFault as SectorDumpFault};

const HEADER: usize = 12;
/// What a decompressed file may hold: the largest PC floppy, with room to spare.
const MAX_UNPACKED: usize = 16 * 1024 * 1024;
const DUPLICATED: u8 = 0x01;
const CRC_ERROR: u8 = 0x02;
const DELETED: u8 = 0x04;
/// DOS had not allocated the sector, so TeleDisk skipped it.
const SKIPPED: u8 = 0x10;
const NO_DATA: u8 = 0x20;
const NO_ID: u8 = 0x40;

fn crc16(data: &[u8], seed: u16) -> u16 {
    data.iter().fold(seed, |crc, &b| {
        (0..8).fold(crc ^ u16::from(b) << 8, |c, _| {
            (c << 1) ^ (0xA097 & (c >> 15).wrapping_neg())
        })
    })
}

/// Whether `head` holds a TeleDisk header with a good CRC.
pub fn looks_like_td0(head: &[u8]) -> bool {
    head.len() >= HEADER
        && (head.starts_with(b"TD") || head.starts_with(b"td"))
        && crc16(&head[..10], 0) == u16::from_le_bytes([head[10], head[11]])
}

fn take<'a>(data: &mut &'a [u8], n: usize) -> Result<&'a [u8]> {
    if data.len() < n {
        bail!("TD0: the file ends early");
    }
    let (now, rest) = data.split_at(n);
    *data = rest;
    Ok(now)
}

/// Decode a TeleDisk file into a flat image laid out by cylinder, side and sector number.
pub fn decode_td0_bytes(bytes: &[u8]) -> Result<SectorDump> {
    if !looks_like_td0(bytes) {
        bail!("not a TeleDisk (TD0) file");
    }
    let version = bytes[4];
    let unpacked;
    let mut data = if bytes.starts_with(b"td") {
        if version < 20 {
            bail!(
                "TD0: compressed by TeleDisk {}.{}, whose older method is not supported",
                version / 10,
                version % 10
            );
        }
        unpacked = Lzhuf::unpack(&bytes[HEADER..]);
        &unpacked[..]
    } else {
        &bytes[HEADER..]
    };
    let mut comment = String::new();
    let mut header = format!("TeleDisk {}.{}", version / 10, version % 10);
    if bytes[7] & 0x80 != 0 {
        let h = take(&mut data, 10)?;
        let len = usize::from(u16::from_le_bytes([h[2], h[3]]));
        // Lines end in NUL.
        let raw = take(&mut data, len)?;
        let text = String::from_utf8_lossy(raw).replace('\0', "\n");
        comment = text.trim_end().to_string();
        header = format!(
            "{header}: {:04}-{:02}-{:02} {:02}:{:02}:{:02}",
            1900 + u32::from(h[4]),
            u32::from(h[5]) + 1,
            h[6],
            h[7],
            h[8],
            h[9]
        );
    }

    let mut sectors = Vec::new();
    let (mut deleted, mut skipped, mut no_id) = (0, 0usize, 0usize);
    let mut no_size = 0usize;
    // Some writers stop without the end mark.
    while let Some(&count) = data.first().filter(|&&n| n != 0xFF) {
        let track = take(&mut data, 4)?;
        if crc16(&track[..3], 0) as u8 != track[3] {
            bail!(
                "TD0: the header of the track at cylinder {} is damaged",
                track[1]
            );
        }
        let (cyl, side) = (u32::from(track[1]), u32::from(track[2] & 1));
        for _ in 0..count {
            let s = take(&mut data, 6)?;
            let (number, code, flags) = (s[2], s[3], s[4]);
            // A protected disk can carry an ID with an impossible size; the rest is still good.
            if code > 6 {
                if flags & (SKIPPED | NO_DATA) == 0 {
                    let len = take(&mut data, 2)?;
                    take(&mut data, u16::from_le_bytes([len[0], len[1]]).into())?;
                }
                no_size += 1;
                continue;
            }
            let size = 128usize << code;
            let mut sector = RawSector {
                cyl,
                side,
                record: number.into(),
                size,
                kind: 0,
                data: Vec::new(),
            };
            if flags & SKIPPED != 0 {
                sector.kind = 1;
                sector.data = vec![0; size];
                skipped += 1;
            } else if flags & NO_DATA == 0 {
                let len = take(&mut data, 2)?;
                let block = take(&mut data, u16::from_le_bytes([len[0], len[1]]).into())?;
                let expanded = expand(block, size);
                let mut damaged = flags & CRC_ERROR != 0 || expanded.is_err();
                sector.data = expanded.unwrap_or_else(|_| vec![0; size]);
                damaged |= crc16(&sector.data, 0) as u8 != s[5];
                let mark = if flags & DELETED != 0 { 2 } else { 0 };
                sector.kind = if damaged { 5 } else { 1 } + mark;
                if mark != 0 && flags & DUPLICATED == 0 {
                    deleted += 1;
                }
            }
            // TeleDisk makes up a number for a sector whose ID it could not read.
            if flags & NO_ID == 0 {
                sectors.push(sector);
            } else {
                no_id += 1;
            }
        }
    }
    let mut disk = lay_out("TD0", sectors, header, comment, BTreeMap::new(), deleted)?;
    if skipped > 0 {
        disk.notes.push(format!(
            "{skipped} sectors were unused when the disk was copied and were not stored"
        ));
    }
    if no_id > 0 {
        disk.notes
            .push(format!("{no_id} sectors with no readable ID were left out"));
    }
    if no_size > 0 {
        disk.notes.push(format!(
            "{no_size} sectors with an impossible size were left out"
        ));
    }
    Ok(disk)
}

/// One sector's data block: a method byte, then the packed bytes.
fn expand(block: &[u8], size: usize) -> Result<Vec<u8>> {
    let mut data = block;
    let method = take(&mut data, 1)?[0];
    let mut out = Vec::with_capacity(size);
    match method {
        0 => out.extend_from_slice(data),
        1 => {
            while out.len() < size {
                let r = take(&mut data, 4)?;
                let times = u16::from_le_bytes([r[0], r[1]]);
                for _ in 0..times.min(size as u16) {
                    out.extend_from_slice(&r[2..4]);
                }
                if times == 0 {
                    bail!("TD0: an empty run in a sector");
                }
            }
        }
        2 => {
            while out.len() < size {
                let h = take(&mut data, 2)?;
                let (half, times) = (usize::from(h[0]), usize::from(h[1]));
                if half == 0 {
                    out.extend_from_slice(take(&mut data, times)?);
                } else {
                    let pattern = take(&mut data, half * 2)?;
                    for _ in 0..times {
                        out.extend_from_slice(pattern);
                    }
                }
            }
        }
        other => bail!("TD0: unknown sector method {other}"),
    }
    if out.len() != size {
        bail!("TD0: a sector unpacks to {} bytes, not {size}", out.len());
    }
    Ok(out)
}

const WINDOW: usize = 4096;
const MAX_MATCH: usize = 60;
const THRESHOLD: usize = 2;
/// 256 literals and the match lengths 3 to 60.
const SYMBOLS: usize = 256 - THRESHOLD + MAX_MATCH;
const NODES: usize = SYMBOLS * 2 - 1;
const ROOT: usize = NODES - 1;
const MAX_FREQ: u16 = 0x8000;

/// The adaptive Huffman tree. Node numbers from `NODES` up in `son` are symbols.
struct Lzhuf<'a> {
    freq: [u16; NODES + 1],
    parent: [u16; NODES + SYMBOLS],
    son: [u16; NODES],
    input: &'a [u8],
    bit: usize,
}

impl<'a> Lzhuf<'a> {
    fn new(input: &'a [u8]) -> Self {
        let mut h = Lzhuf {
            freq: [0; NODES + 1],
            parent: [0; NODES + SYMBOLS],
            son: [0; NODES],
            input,
            bit: 0,
        };
        for i in 0..SYMBOLS {
            h.freq[i] = 1;
            h.link(i, i + NODES);
        }
        for (i, j) in (SYMBOLS..NODES).enumerate() {
            h.freq[j] = h.freq[i * 2] + h.freq[i * 2 + 1];
            h.link(j, i * 2);
        }
        h.freq[NODES] = u16::MAX;
        h
    }

    /// Make `child` (a symbol, or the first of a pair of nodes) the child of `node`.
    fn link(&mut self, node: usize, child: usize) {
        self.son[node] = child as u16;
        self.parent[child] = node as u16;
        if child < NODES {
            self.parent[child + 1] = node as u16;
        }
    }

    /// The next `n` bits; past the end they read as zeros, and [`Self::ended`] is then true.
    fn bits(&mut self, n: usize) -> usize {
        (0..n).fold(0, |v, _| {
            let byte = self.input.get(self.bit / 8).copied().unwrap_or(0);
            let bit = byte >> (7 - self.bit % 8) & 1;
            self.bit += 1;
            v << 1 | usize::from(bit)
        })
    }

    fn ended(&self) -> bool {
        self.bit > self.input.len() * 8
    }

    /// Halve every count and rebuild the tree in order of frequency.
    fn rebuild(&mut self) {
        let mut j = 0;
        for i in 0..NODES {
            if usize::from(self.son[i]) >= NODES {
                self.freq[j] = self.freq[i].div_ceil(2);
                self.son[j] = self.son[i];
                j += 1;
            }
        }
        for (i, j) in (SYMBOLS..NODES).enumerate() {
            let f = self.freq[i * 2] + self.freq[i * 2 + 1];
            let k = (0..j)
                .rev()
                .find(|&k| self.freq[k] <= f)
                .map_or(0, |k| k + 1);
            self.freq.copy_within(k..j, k + 1);
            self.son.copy_within(k..j, k + 1);
            self.freq[k] = f;
            self.son[k] = (i * 2) as u16;
        }
        for i in 0..NODES {
            self.link(i, self.son[i].into());
        }
    }

    /// Count one use of `symbol`, swapping nodes so the tree stays in order.
    fn count(&mut self, symbol: usize) {
        if self.freq[ROOT] == MAX_FREQ {
            self.rebuild();
        }
        let mut c = usize::from(self.parent[symbol + NODES]);
        loop {
            self.freq[c] += 1;
            let f = self.freq[c];
            if f > self.freq[c + 1] {
                let mut l = c + 1;
                while f > self.freq[l + 1] {
                    l += 1;
                }
                self.freq.swap(c, l);
                let (a, b) = (self.son[c].into(), self.son[l].into());
                self.link(l, a);
                self.link(c, b);
                c = l;
            }
            if c == ROOT {
                return;
            }
            c = self.parent[c].into();
        }
    }

    fn symbol(&mut self) -> usize {
        let mut at = usize::from(self.son[ROOT]);
        while at < NODES {
            at = usize::from(self.son[at + self.bits(1)]);
        }
        self.count(at - NODES);
        at - NODES
    }

    /// A match distance: a fixed prefix code for the high 6 bits, then the low 6 as they are.
    fn distance(&mut self) -> usize {
        // Code lengths and how many of the 64 values have each, in order.
        const LENGTHS: [(usize, usize); 6] = [(3, 1), (4, 3), (5, 8), (6, 12), (7, 24), (8, 16)];
        let (mut code, mut have, mut first, mut value) = (0, 0, 0, 0);
        for (len, many) in LENGTHS {
            first <<= len - have;
            code = code << (len - have) | self.bits(len - have);
            have = len;
            if code < first + many {
                value += code - first;
                break;
            }
            first += many;
            value += many;
        }
        value << 6 | self.bits(6)
    }

    fn unpack(input: &'a [u8]) -> Vec<u8> {
        let mut h = Self::new(input);
        // The window starts as spaces, which the first matches may reach back into.
        let mut out = vec![b' '; WINDOW];
        while out.len() < MAX_UNPACKED {
            let symbol = h.symbol();
            if h.ended() {
                break;
            }
            if symbol < 256 {
                out.push(symbol as u8);
                continue;
            }
            let from = out.len() - 1 - h.distance();
            if h.ended() {
                break;
            }
            for i in 0..symbol - 255 + THRESHOLD {
                out.push(out[from + i]);
            }
        }
        out.drain(..WINDOW);
        out
    }
}

#[cfg(test)]
pub(crate) mod tests {
    use super::*;

    pub(crate) fn fixture(name: &str) -> Vec<u8> {
        let path = format!(
            "{}/../../tests/fixtures/td0-cqm/{name}.zst",
            env!("CARGO_MANIFEST_DIR")
        );
        zstd::decode_all(&std::fs::read(path).unwrap()[..]).unwrap()
    }

    /// The disk every fixture holds; every fourth sector is random and compared by the callers.
    pub(crate) fn check_disk(img: &[u8]) {
        assert_eq!(img.len(), 1440 * 512);
        for (n, s) in img.chunks(512).enumerate() {
            let text = format!("sector {n:05}\n");
            let want: Vec<u8> = match n % 4 {
                0 => vec![0; 512],
                1 => {
                    let mut v = text.into_bytes();
                    v.resize(512, n as u8);
                    v
                }
                2 => text.bytes().cycle().take(512).collect(),
                _ => continue,
            };
            assert!(s == want, "sector {n}");
        }
    }

    #[test]
    fn plain_and_packed_disks_decode_to_the_same_image() {
        let plain = decode_td0_bytes(&fixture("plain.td0")).unwrap();
        check_disk(&plain.image);
        assert_eq!(
            (plain.cylinders, plain.heads, plain.sectors_per_track),
            (80, 2, 9)
        );
        assert_eq!((plain.sector_size, plain.first_record), (512, 1));
        assert!(plain.faults.is_empty() && plain.notes.is_empty());
        assert_eq!(plain.comment, "Test disk");
        let packed = decode_td0_bytes(&fixture("packed.td0")).unwrap();
        assert!(packed.image == plain.image && packed.comment == plain.comment);
        let cqm = crate::cqm::decode_cqm_bytes(&fixture("disk.cqm")).unwrap();
        assert!(cqm.image == plain.image);
    }

    fn small(sectors: &[(u8, u8, &[u8])]) -> Vec<u8> {
        let mut f = b"TD\0\0\x15\0\x03\0\0\x01".to_vec();
        f.extend_from_slice(&crc16(&f, 0).to_le_bytes());
        let track = [sectors.len() as u8, 0, 0];
        f.extend_from_slice(&track);
        f.push(crc16(&track, 0) as u8);
        for (number, flags, data) in sectors {
            let crc = crc16(data, 0) as u8;
            f.extend_from_slice(&[0, 0, *number, 2, *flags, crc]);
            if flags & (SKIPPED | NO_DATA) == 0 {
                f.extend_from_slice(&[1, 2, 0]);
                f.extend_from_slice(data);
            }
        }
        f.push(0xFF);
        f
    }

    #[test]
    fn sector_flags_become_faults_and_notes() {
        let d = decode_td0_bytes(&small(&[
            (1, 0, &[1; 512]),
            (2, CRC_ERROR, &[2; 512]),
            (3, SKIPPED, &[]),
            (4, NO_DATA, &[]),
            (5, DELETED, &[5; 512]),
            (105, NO_ID, &[9; 512]),
        ]))
        .unwrap();
        assert_eq!((d.cylinders, d.sectors_per_track), (1, 5));
        assert_eq!(
            d.faults,
            vec![
                (0, 0, 2, SectorDumpFault::DataError),
                (0, 0, 4, SectorDumpFault::Missing)
            ]
        );
        assert!(d.image[512] == 2 && d.image[1024] == 0 && d.image[2048] == 5);
        assert_eq!(d.notes.len(), 3, "{:?}", d.notes);
    }

    #[test]
    fn one_odd_sector_does_not_refuse_the_disk() {
        let mut f = small(&[(1, 0, &[1; 512]), (2, 0, &[2; 512]), (3, 0, &[3; 512])]);
        // The second sector's size code, then the third's packing method.
        let second = 12 + 4 + 6 + 2 + 513;
        f[second + 3] = 9;
        let d = decode_td0_bytes(&f).unwrap();
        assert!(d.image[0] == 1 && d.image[1024] == 3);
        assert_eq!(d.notes.len(), 1, "{:?}", d.notes);
        let third = second + 6 + 2 + 513;
        f[third + 8] = 7;
        let d = decode_td0_bytes(&f).unwrap();
        let bad = (0, 0, 3, SectorDumpFault::DataError);
        assert!(d.image[0] == 1 && d.faults.contains(&bad), "{:?}", d.faults);
    }

    #[test]
    fn damage_and_the_old_method_are_refused() {
        let mut f = fixture("packed.td0");
        assert!(!looks_like_td0(b"TD but not a disk"));
        let whole = f.len();
        f.truncate(whole / 2);
        assert!(decode_td0_bytes(&f).is_err());
        f[4] = 15;
        let crc = crc16(&f[..10], 0).to_le_bytes();
        f[10..12].copy_from_slice(&crc);
        let err = decode_td0_bytes(&f).unwrap_err().to_string();
        assert!(err.contains("TeleDisk 1.5"), "{err}");
    }
}
