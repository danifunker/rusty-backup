//! A BinHex 4.0 document decoded into a temp file as it is read (ARC-010).
//!
//! BinHex is a text encoding, so its forks cannot be read in place. Instead of decoding the
//! whole document in memory (`fs_mac::binhex::parse_binhex`), the 6-bit text and its RLE are
//! decoded byte by byte straight into a temp file, and the header and fork CRCs are then
//! checked a chunk at a time. The result is an [`ArchiveData`] over that temp file with the
//! two forks' places in it, so an archive inside is read from disk like any other.

use std::io::{BufReader, BufWriter, Read, Write};

use anyhow::{bail, Context, Result};
use byteorder::{BigEndian, ByteOrder};

use crate::data::{ArchiveBytes, ArchiveData};

/// The stable prefix of the BinHex 4.0 banner line.
const BANNER_PREFIX: &[u8] = b"(This file must be converted with BinHex";

/// The 64-character BinHex alphabet.
const ALPHABET: &[u8; 64] = b"!\"#$%&'()*+,-012345689@ABCDEFGHIJKLMNPQRSTUVXYZ[`abcdefhijklmpqr";

/// A decoded BinHex document: its forks, by place in [`DecodedBinHex::data`].
pub struct DecodedBinHex {
    /// The decoded stream (header, data fork, CRC, resource fork, CRC) in a temp file.
    pub data: ArchiveData,
    pub name: String,
    pub type_code: [u8; 4],
    pub creator_code: [u8; 4],
    pub flags: u16,
    /// Offset and length of the data fork in `data`.
    pub data_fork: (u64, u64),
    /// Offset and length of the resource fork in `data`.
    pub rsrc_fork: (u64, u64),
}

/// True when `head` (the start of a file) holds the BinHex banner.
pub fn has_banner(head: &[u8]) -> bool {
    head.windows(BANNER_PREFIX.len())
        .any(|w| w == BANNER_PREFIX)
}

/// The BinHex CRC (CCITT, augmented with two zero bytes), fed a byte at a time.
struct Crc(u16);

impl Crc {
    fn feed(&mut self, byte: u8) {
        for i in (0..8).rev() {
            let bit = ((byte >> i) & 1) as u16;
            let msb = (self.0 >> 15) & 1;
            self.0 = (self.0 << 1) | bit;
            if msb == 1 {
                self.0 ^= 0x1021;
            }
        }
    }
    fn value(mut self) -> u16 {
        self.feed(0);
        self.feed(0);
        self.0
    }
}

/// Undoes BinHex's RLE (0x90 marker) as bytes arrive.
struct Rle<W: Write> {
    out: W,
    last: u8,
    marker: bool,
    written: u64,
}

impl<W: Write> Rle<W> {
    fn push(&mut self, b: u8) -> std::io::Result<()> {
        if self.marker {
            self.marker = false;
            if b == 0 {
                return self.emit(0x90);
            }
            for _ in 0..b.saturating_sub(1) {
                self.emit(self.last)?;
            }
            return Ok(());
        }
        if b == 0x90 {
            self.marker = true;
            return Ok(());
        }
        self.emit(b)
    }
    fn emit(&mut self, b: u8) -> std::io::Result<()> {
        self.last = b;
        self.written += 1;
        self.out.write_all(&[b])
    }
}

/// Decode the BinHex document read from `input` into a temp file and check its CRCs.
pub fn decode(input: impl Read) -> Result<DecodedBinHex> {
    let mut inv = [-1i8; 256];
    for (i, &c) in ALPHABET.iter().enumerate() {
        inv[c as usize] = i as i8;
    }
    let mut tmp = tempfile::Builder::new()
        .prefix(".rb-binhex-")
        .tempfile()
        .context("creating a temp file for the decoded BinHex")?;
    let mut bytes = BufReader::new(input).bytes();
    let mut next = || {
        bytes
            .next()
            .transpose()
            .context("reading the BinHex document")
    };

    // The banner, the rest of its line, then the opening ':'.
    let mut window: Vec<u8> = Vec::with_capacity(BANNER_PREFIX.len());
    loop {
        let Some(b) = next()? else {
            bail!("BinHex: banner not found");
        };
        if window.len() == BANNER_PREFIX.len() {
            window.remove(0);
        }
        window.push(b);
        if window == BANNER_PREFIX {
            break;
        }
    }
    loop {
        match next()? {
            Some(b'\n') | Some(b'\r') => break,
            Some(_) => {}
            None => bail!("BinHex: opening ':' not found"),
        }
    }
    loop {
        match next()? {
            Some(b':') => break,
            Some(_) => {}
            None => bail!("BinHex: opening ':' not found"),
        }
    }

    // 6-bit decode until the closing ':', each byte through the RLE into the temp file.
    let mut rle = Rle {
        out: BufWriter::new(tmp.as_file_mut()),
        last: 0,
        marker: false,
        written: 0,
    };
    let (mut acc, mut bits) = (0u32, 0u32);
    while let Some(c) = next()? {
        if c == b':' {
            break;
        }
        let v = inv[c as usize];
        if v < 0 {
            continue; // whitespace / line breaks
        }
        acc = (acc << 6) | v as u32;
        bits += 6;
        if bits >= 8 {
            bits -= 8;
            rle.push((acc >> bits) as u8)?;
        }
    }
    rle.out.flush()?;
    drop(rle);

    let file = tmp.reopen().context("reopening the decoded BinHex")?;
    let data = ArchiveData::temp_file(file, tmp.into_temp_path())?;
    read_header(data)
}

/// The header of a decoded stream, with both forks' CRCs checked.
fn read_header(data: ArchiveData) -> Result<DecodedBinHex> {
    if data.is_empty() {
        bail!("BinHex: empty payload");
    }
    let name_len = data.bytes_at(0, 1)?[0] as usize;
    if name_len == 0 || name_len > 63 {
        bail!("BinHex: bad name length {name_len}");
    }
    // nameLen(1) name version(1) type(4) creator(4) flags(2) dataLen(4) rsrcLen(4) crc(2)
    let header_len = 1 + name_len + 1 + 4 + 4 + 2 + 4 + 4;
    if data.len() < header_len as u64 + 2 {
        bail!("BinHex: truncated header");
    }
    let raw = data.bytes_at(0, header_len + 2)?.into_owned();
    let name = fs_mac::mac_roman::decode_mac_filename(&raw[1..1 + name_len]);
    let mut p = 1 + name_len + 1; // skip version byte
    let type_code: [u8; 4] = raw[p..p + 4].try_into().unwrap();
    p += 4;
    let creator_code: [u8; 4] = raw[p..p + 4].try_into().unwrap();
    p += 4;
    let flags = BigEndian::read_u16(&raw[p..p + 2]);
    p += 2;
    let data_len = BigEndian::read_u32(&raw[p..p + 4]) as u64;
    p += 4;
    let rsrc_len = BigEndian::read_u32(&raw[p..p + 4]) as u64;
    p += 4;
    let header_crc = BigEndian::read_u16(&raw[p..p + 2]);
    let mut crc = Crc(0);
    raw[..header_len].iter().for_each(|&b| crc.feed(b));
    let computed = crc.value();
    if computed != header_crc {
        bail!("BinHex: header CRC mismatch (got {computed:#06x}, expected {header_crc:#06x})");
    }

    let data_start = header_len as u64 + 2;
    check_fork(&data, data_start, data_len, "data")?;
    let rsrc_start = data_start + data_len + 2;
    check_fork(&data, rsrc_start, rsrc_len, "resource")?;
    Ok(DecodedBinHex {
        data,
        name,
        type_code,
        creator_code,
        flags,
        data_fork: (data_start, data_len),
        rsrc_fork: (rsrc_start, rsrc_len),
    })
}

/// Check the `len`-byte fork at `start` against the CRC stored after it, a chunk at a time.
fn check_fork(data: &ArchiveData, start: u64, len: u64, what: &str) -> Result<()> {
    if start.saturating_add(len).saturating_add(2) > data.total() {
        bail!("BinHex: truncated {what} fork");
    }
    let mut crc = Crc(0);
    let mut pos = start;
    while pos < start + len {
        let take = ((start + len - pos) as usize).min(1 << 20);
        data.bytes_at(pos, take)?.iter().for_each(|&b| crc.feed(b));
        pos += take as u64;
    }
    let stored = BigEndian::read_u16(&data.bytes_at(start + len, 2)?);
    let computed = crc.value();
    if computed != stored {
        bail!("BinHex: {what} fork CRC mismatch (got {computed:#06x}, expected {stored:#06x})");
    }
    Ok(())
}

#[cfg(test)]
mod tests {
    use super::*;

    /// The streaming decode reads back what the in-memory decoder does, forks and metadata alike.
    #[test]
    fn matches_the_in_memory_decoder() {
        let file = fs_mac::binhex::BinHexFile {
            name: "Read Me".into(),
            type_code: *b"TEXT",
            creator_code: *b"ttxt",
            flags: 0x0100,
            // Runs long enough for the RLE, a literal 0x90 and every byte value.
            data_fork: (0..20_000u32)
                .map(|i| if i % 97 < 40 { 0x90 } else { (i % 251) as u8 })
                .collect(),
            resource_fork: b"RSRC\x90\x90\x90 fork".to_vec(),
        };
        let text = fs_mac::binhex::build_binhex(&file);
        let d = decode(text.as_bytes()).expect("decode");
        assert_eq!(d.name, file.name);
        assert_eq!(d.type_code, file.type_code);
        assert_eq!(d.creator_code, file.creator_code);
        assert_eq!(d.flags, file.flags);
        let fork = |(at, len): (u64, u64)| d.data.bytes_at(at, len as usize).unwrap().into_owned();
        assert_eq!(fork(d.data_fork), file.data_fork);
        assert_eq!(fork(d.rsrc_fork), file.resource_fork);
        assert!(decode(&b"no banner here"[..]).is_err());
    }
}
