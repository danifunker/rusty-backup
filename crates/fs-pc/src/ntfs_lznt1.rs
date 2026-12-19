//! LZNT1, the compression NTFS stores files with.
//!
//! A compressed file is cut into units (16 clusters as Windows writes them). A unit's LZNT1
//! data fills its first clusters and a hole covers those saved; a unit without a hole is
//! stored raw. The data is a list of chunks, each a 2-byte header and up to 4096 bytes of
//! output: literals and back references into the same chunk, eight per flag byte. The split
//! between a reference's distance and length moves with the position in the chunk.

use disk_core::filesystem::FilesystemError;

const CHUNK: usize = 4096;

fn bad(what: &str) -> FilesystemError {
    FilesystemError::Parse(format!("damaged NTFS compressed data: {what}"))
}

/// Decompress one unit's LZNT1 data into `out`, whose remainder is zeroed.
pub(crate) fn decompress(src: &[u8], out: &mut [u8]) -> Result<(), FilesystemError> {
    let mut at = 0;
    let mut chunks = out.chunks_mut(CHUNK);
    while at + 2 <= src.len() {
        let header = u16::from_le_bytes([src[at], src[at + 1]]);
        if header == 0 {
            break;
        }
        at += 2;
        let body = src
            .get(at..at + (header & 0x0FFF) as usize + 1)
            .ok_or_else(|| bad("a chunk runs past its clusters"))?;
        at += body.len();
        let chunk = chunks
            .next()
            .ok_or_else(|| bad("more chunks than the unit holds"))?;
        let filled = if header & 0x8000 == 0 {
            let room = chunk
                .get_mut(..body.len())
                .ok_or_else(|| bad("an oversized stored chunk"))?;
            room.copy_from_slice(body);
            body.len()
        } else {
            decompress_chunk(body, chunk)?
        };
        chunk[filled..].fill(0);
    }
    for rest in chunks {
        rest.fill(0);
    }
    Ok(())
}

/// One chunk's tokens; returns the bytes written.
fn decompress_chunk(src: &[u8], out: &mut [u8]) -> Result<usize, FilesystemError> {
    let mut len = 0;
    let mut at = 0;
    while at < src.len() {
        let flags = src[at];
        at += 1;
        for bit in 0..8 {
            if at >= src.len() {
                break;
            }
            if flags & (1 << bit) == 0 {
                *out.get_mut(len).ok_or_else(|| bad("a chunk too long"))? = src[at];
                len += 1;
                at += 1;
                continue;
            }
            let pair = src
                .get(at..at + 2)
                .ok_or_else(|| bad("a cut-off reference"))?;
            at += 2;
            let token = u16::from_le_bytes([pair[0], pair[1]]) as usize;
            if len == 0 {
                return Err(bad("a reference before any data"));
            }
            // The distance takes as many bits as the position needs, from 4 up to 12.
            let mut length_bits = 12;
            let mut reach = len - 1;
            while reach >= 0x10 {
                reach >>= 1;
                length_bits -= 1;
            }
            let distance = (token >> length_bits) + 1;
            let count = (token & ((1 << length_bits) - 1)) + 3;
            if distance > len || len + count > out.len() {
                return Err(bad("a reference outside its chunk"));
            }
            // A reference may overlap its own output, so this copies byte by byte.
            for _ in 0..count {
                out[len] = out[len - distance];
                len += 1;
            }
        }
    }
    Ok(len)
}

#[cfg(test)]
mod tests {
    use super::*;

    /// The example in [MS-XCA] 3.2: "F# F# G A A G F# E D D E F# F# E E " and so on.
    const SAMPLE: &[u8] = &[
        0x38, 0xb0, 0x88, 0x46, 0x23, 0x20, 0x00, 0x20, 0x47, 0x20, 0x41, 0x00, 0x10, 0xa2, 0x47,
        0x01, 0xa0, 0x45, 0x20, 0x44, 0x00, 0x08, 0x45, 0x01, 0x50, 0x79, 0x00, 0xc0, 0x45, 0x20,
        0x05, 0x24, 0x13, 0x88, 0x05, 0xb4, 0x02, 0x4a, 0x44, 0xef, 0x03, 0x58, 0x02, 0x8c, 0x09,
        0x16, 0x01, 0x48, 0x45, 0x00, 0xbe, 0x00, 0x9e, 0x00, 0x04, 0x01, 0x18, 0x90, 0x00,
    ];

    #[test]
    fn published_sample() {
        let want = b"F# F# G A A G F# E D D E F# F# E E F# F# G A A G F# E D D E F# E D D E E \
F# D E F# G F# D E F# G F# E D E A F# F# G A A G F# E D D E F# E D D\0";
        let mut out = vec![0xAAu8; 8192];
        decompress(SAMPLE, &mut out).unwrap();
        assert_eq!(&out[..want.len()], &want[..]);
        assert!(out[want.len()..].iter().all(|&b| b == 0));
    }

    #[test]
    fn stored_chunks_and_runs() {
        let body: Vec<u8> = (0..CHUNK).map(|i| (i * 7) as u8).collect();
        let mut src = 0x3FFFu16.to_le_bytes().to_vec();
        src.extend_from_slice(&body);
        // A run: one literal, then a reference at distance 1 for the other 4095 bytes.
        src.extend_from_slice(&[0x03, 0xB0, 0x02, b'x', 0xFC, 0x0F]);
        let mut out = vec![0u8; 4 * CHUNK];
        decompress(&src, &mut out).unwrap();
        assert_eq!(&out[..CHUNK], &body[..]);
        assert!(out[CHUNK..2 * CHUNK].iter().all(|&b| b == b'x'));
        assert!(out[2 * CHUNK..].iter().all(|&b| b == 0));
    }

    #[test]
    fn damage_is_an_error_not_a_panic() {
        let mut out = vec![0u8; CHUNK];
        for src in [
            &[0x02, 0xB0, 0x01, 0x00, 0x00][..],       // a reference first
            &[0x03, 0xB0, 0x02, b'x', 0x00, 0x10][..], // beyond the start
            &[0xFF, 0xBF, 0x00][..],                   // a header past the data
            &[
                0x01, 0xB0, 0x02, b'x', 0x00, 0x00, 0x00, b'y', 0x01, 0xB0, 0, 0,
            ][..],
        ] {
            let _ = decompress(src, &mut out);
        }
        assert!(decompress(&[0x02, 0xB0, 0x01, 0, 0], &mut out).is_err());
        assert!(decompress(&[0x03, 0xB0, 0x02, b'x', 0x00, 0x10], &mut out).is_err());
        assert!(decompress(&[0xFF, 0xBF, 0x00], &mut out).is_err());
        // Every one-byte change of the sample decodes or fails; none panics or hangs.
        for i in 0..SAMPLE.len() {
            for v in [0x00, 0x7F, 0x80, 0xFF] {
                let mut s = SAMPLE.to_vec();
                s[i] = v;
                let _ = decompress(&s, &mut out);
            }
        }
    }
}
