//! The block compressors ZFS has had: LZJB, gzip, ZLE, LZ4 and zstd.

use std::io::Read;

use disk_core::filesystem::FilesystemError;

use super::{bad, be32};
use crate::zstd_compat;

const LZJB: u8 = 3;
const GZIP_1: u8 = 5;
const GZIP_9: u8 = 13;
const ZLE: u8 = 14;
const LZ4: u8 = 15;
const ZSTD: u8 = 16;

/// Unpack `data` to exactly `size` bytes with the method a block pointer names.
pub(super) fn unpack(method: u8, data: Vec<u8>, size: usize) -> Result<Vec<u8>, FilesystemError> {
    let mut out = match method {
        // "off", and the two names that only ever appear as a property.
        0..=2 => data,
        LZJB => lzjb(&data, size)?,
        GZIP_1..=GZIP_9 => {
            let mut out = Vec::with_capacity(size);
            flate2::read::ZlibDecoder::new(&data[..])
                .take(size as u64)
                .read_to_end(&mut out)?;
            out
        }
        ZLE => zle(&data, size),
        LZ4 => {
            // A big-endian length, then one LZ4 block.
            let len = data.get(..4).map(|h| be32(h, 0) as usize);
            let body = len.and_then(|n| data.get(4..4 + n));
            let body = body.ok_or_else(|| bad("an LZ4 block is cut short"))?;
            lz4_flex::block::decompress(body, size).map_err(|e| bad(format!("LZ4: {e}")))?
        }
        ZSTD => {
            // A length, a version and level word, then a frame without its magic number.
            let len = data.get(..8).map(|h| be32(h, 0) as usize);
            let body = len.and_then(|n| data.get(8..8 + n));
            let body = body.ok_or_else(|| bad("a zstd block is cut short"))?;
            let frame = [&[0x28, 0xB5, 0x2F, 0xFD][..], body].concat();
            zstd_compat::decode_capped(&frame, size)?
        }
        other => return Err(bad(format!("compression method {other} is not known"))),
    };
    if out.len() < size {
        return Err(bad("a block unpacks to less than its size"));
    }
    out.truncate(size);
    Ok(out)
}

/// ZFS's own LZ variant: a bit map says which of the next 8 items are copies of 3 to 66 bytes.
fn lzjb(src: &[u8], size: usize) -> Result<Vec<u8>, FilesystemError> {
    let short = || bad("an LZJB block is cut short");
    let mut out = Vec::with_capacity(size);
    let mut src = src.iter().copied();
    let (mut map, mut bit) = (0u8, 8);
    while out.len() < size {
        if bit == 8 {
            map = src.next().ok_or_else(short)?;
            bit = 0;
        }
        let a = src.next().ok_or_else(short)?;
        if map >> bit & 1 == 0 {
            out.push(a);
        } else {
            let b = src.next().ok_or_else(short)?;
            let len = usize::from(a >> 2) + 3;
            let back = usize::from(a & 3) << 8 | usize::from(b);
            if back == 0 || back > out.len() {
                return Err(bad("an LZJB block copies from before its start"));
            }
            for _ in 0..len.min(size - out.len()) {
                out.push(out[out.len() - back]);
            }
        }
        bit += 1;
    }
    Ok(out)
}

/// Zero-length encoding: a count below 64 is followed by that many bytes and one, the rest are zeros.
fn zle(src: &[u8], size: usize) -> Vec<u8> {
    let mut out = Vec::with_capacity(size);
    let mut at = 0;
    while out.len() < size && at < src.len() {
        let n = usize::from(src[at]);
        at += 1;
        if n < 64 {
            let end = (at + n + 1).min(src.len());
            out.extend_from_slice(&src[at..end]);
            at = end;
        } else {
            out.resize(out.len() + n - 63, 0);
        }
    }
    out.truncate(size);
    out
}
