//! Apple II `.nib` floppy images, decoded read-only to a flat ProDOS-order sector image.
//!
//! The file is what a 5.25-inch drive's data latch read, track by track with no header: 6656 bytes a
//! track (`.nib`) or 6384 (`.nb2`), for 35 tracks, or 40 on some third-party drives. Every byte has
//! its top bit set, so the WOZ sector decoder reads a track as a bit stream of whole bytes.
//!
//! Only 16-sector (DOS 3.3, ProDOS, Pascal) disks are decoded; a DOS 3.2 disk is refused.

use anyhow::{bail, Result};

use crate::woz::sectors_from_525_tracks;

/// Bytes per track and tracks, for each size a `.nib` file comes in.
const SHAPES: [(usize, usize); 4] = [(6656, 35), (6656, 40), (6384, 35), (6384, 40)];

fn shape(len: usize) -> Option<(usize, usize)> {
    SHAPES
        .into_iter()
        .find(|(track, count)| track * count == len)
}

/// Whether a file of `len` bytes starting with `head` can be a nibble dump.
pub fn looks_like_nib(len: u64, head: &[u8]) -> bool {
    shape(len as usize).is_some() && !head.is_empty() && head.iter().all(|&b| b >= 0x80)
}

/// Decode a `.nib` / `.nb2` file into 16 sectors of 256 bytes a track, in ProDOS order.
pub fn decode_nib_bytes(bytes: &[u8]) -> Result<Vec<u8>> {
    let Some((track_len, tracks)) = shape(bytes.len()) else {
        bail!("NIB: {} bytes is not a nibble image size", bytes.len());
    };
    let bits = (track_len * 8) as u32;
    let each = bytes.chunks(track_len).map(|t| Some((t, bits)));
    let (image, decoded) = sectors_from_525_tracks("NIB", tracks, each);
    if decoded == 0 {
        // DOS 3.2 marks its sector addresses D5 AA B5.
        if bytes.windows(3).any(|w| w == [0xD5, 0xAA, 0xB5]) {
            bail!("NIB: this is a 13-sector (DOS 3.2) disk, which is not supported");
        }
        bail!("NIB: no 16-sector tracks found");
    }
    Ok(image)
}

#[cfg(test)]
mod tests {
    use super::*;
    use crate::woz::tests::nibbles;
    use crate::woz_write::generate_track_525;

    /// Sectors of a disk whose every byte depends on its place.
    fn track(t: usize) -> [[u8; 256]; 16] {
        let mut out = [[0u8; 256]; 16];
        for (s, sector) in out.iter_mut().enumerate() {
            for (i, b) in sector.iter_mut().enumerate() {
                *b = (t * 31 + s * 7 + i * (s + 1)) as u8;
            }
        }
        out
    }

    fn image(track_len: usize, tracks: usize) -> Vec<u8> {
        let mut nib = Vec::new();
        for t in 0..tracks {
            let (bits, count) = generate_track_525(254, t as u8, &track(t));
            // A drive starts reading anywhere, so rotate each track.
            let mut bytes: Vec<u8> = nibbles(&bits, count).collect();
            bytes.resize(track_len, 0xFF);
            bytes.rotate_left(t * 97);
            nib.extend(bytes);
        }
        nib
    }

    #[test]
    fn both_track_lengths_decode() {
        for (len, tracks) in SHAPES {
            let nib = image(len, tracks);
            assert!(looks_like_nib(nib.len() as u64, &nib[..512]));
            let flat = decode_nib_bytes(&nib).unwrap();
            assert_eq!(flat.len(), tracks * 4096);
            // Physical sectors 0, 2, 4... come first in ProDOS order.
            for t in 0..tracks {
                let want = track(t);
                for (at, got) in flat[t * 4096..][..4096].chunks(256).enumerate() {
                    let phys = if at < 8 { at * 2 } else { at * 2 - 15 };
                    assert!(got == want[phys], "track {t} position {at}");
                }
            }
        }
    }

    #[test]
    fn other_files_are_refused() {
        assert!(!looks_like_nib(143_360, &[0xFF; 16]));
        assert!(!looks_like_nib(232_960, &[0x7F; 16]));
        assert!(decode_nib_bytes(&[0xFF; 232_960]).is_err());
        let mut old = vec![0xFF; 232_960];
        old[100..103].copy_from_slice(&[0xD5, 0xAA, 0xB5]);
        let err = decode_nib_bytes(&old).unwrap_err().to_string();
        assert!(err.contains("DOS 3.2"), "{err}");
    }
}
