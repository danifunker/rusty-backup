//! Sydex CopyQM `.cqm` floppy images, decoded read-only to a flat sector image.
//!
//! A 133-byte header (`CQ`, 14h) whose bytes sum to zero, an optional comment, then the sectors in
//! logical order as runs: a signed 16-bit count, then that many literal bytes, or for a negative
//! count one byte to repeat. Cylinders that were never formatted or used are left out at the end.
//!
//! The header's CRC-32 covers the decoded data. CopyQM looks only 6 bits of each byte up in its
//! table, so it is not the usual CRC-32 of the same bytes.

use anyhow::{bail, Result};

const HEADER: usize = 133;
/// Largest decoded image accepted; the biggest PC floppy is 2.88 MB.
const MAX_IMAGE: usize = 16 * 1024 * 1024;

#[derive(Debug, Clone)]
pub struct CqmDisk {
    pub image: Vec<u8>,
    pub cylinders: u32,
    pub heads: u32,
    pub sectors_per_track: u32,
    pub sector_size: usize,
    pub label: String,
    pub comment: String,
    /// False when the data doesn't match the CRC the header carries.
    pub crc_ok: bool,
}

fn le16(b: &[u8], o: usize) -> usize {
    usize::from(u16::from_le_bytes([b[o], b[o + 1]]))
}

/// Whether `head` holds a CopyQM header with a good checksum.
pub fn looks_like_cqm(head: &[u8]) -> bool {
    head.len() >= HEADER
        && head.starts_with(b"CQ\x14")
        && head[..HEADER].iter().fold(0u8, |s, &b| s.wrapping_add(b)) == 0
}

fn crc32_copyqm(data: &[u8]) -> u32 {
    let mut table = [0u32; 64];
    for (i, slot) in table.iter_mut().enumerate() {
        *slot = (0..8).fold(i as u32, |c, _| {
            (c >> 1) ^ (0xEDB8_8320 & (c & 1).wrapping_neg())
        });
    }
    data.iter().fold(0u32, |crc, &b| {
        table[((crc ^ u32::from(b)) & 0x3F) as usize] ^ (crc >> 8)
    })
}

fn text(bytes: &[u8]) -> String {
    let end = bytes.iter().position(|&b| b == 0).unwrap_or(bytes.len());
    String::from_utf8_lossy(&bytes[..end]).trim().to_string()
}

/// Decode a CopyQM file into a flat image in cylinder, side, sector order.
pub fn decode_cqm_bytes(bytes: &[u8]) -> Result<CqmDisk> {
    if !looks_like_cqm(bytes) {
        bail!("not a CopyQM (CQM) file");
    }
    let (sector_size, spt, heads) = (le16(bytes, 3), le16(bytes, 0x10), le16(bytes, 0x12));
    let (used, all) = (usize::from(bytes[0x5A]), usize::from(bytes[0x5B]));
    let cylinder = sector_size * spt * heads;
    let (stored, total) = (cylinder * used, cylinder * all.max(used));
    if stored == 0 || total > MAX_IMAGE || !(1..=2).contains(&heads) {
        bail!("CQM: {all}x{heads}x{spt} sectors of {sector_size} bytes is no floppy");
    }
    let data_at = HEADER + le16(bytes, 0x6F);
    let Some(mut data) = bytes.get(data_at..) else {
        bail!("CQM: the comment runs past the end of the file");
    };
    let mut image = Vec::with_capacity(total);
    while image.len() < stored {
        let Some((count, rest)) = data.split_first_chunk_compat() else {
            bail!(
                "CQM: the file ends early, at byte {} of the disk",
                image.len()
            );
        };
        let count = i16::from_le_bytes(count);
        let len = usize::from(count.unsigned_abs());
        let need = if count < 0 { 1 } else { len };
        if rest.len() < need {
            bail!(
                "CQM: the file ends early, at byte {} of the disk",
                image.len()
            );
        }
        if count < 0 {
            image.resize(image.len() + len, rest[0]);
        } else {
            image.extend_from_slice(&rest[..len]);
        }
        data = &rest[need..];
        if image.len() > stored {
            bail!("CQM: a run goes past the end of the disk");
        }
    }
    let crc = u32::from_le_bytes([bytes[0x5C], bytes[0x5D], bytes[0x5E], bytes[0x5F]]);
    let crc_ok = crc32_copyqm(&image) == crc;
    image.resize(total, 0);
    Ok(CqmDisk {
        image,
        cylinders: all.max(used) as u32,
        heads: heads as u32,
        sectors_per_track: spt as u32,
        sector_size,
        label: text(&bytes[0x60..0x6B]),
        comment: text(&bytes[HEADER..data_at]),
        crc_ok,
    })
}

/// `split_first_chunk::<2>`, which is newer than Rust 1.73.
trait SplitPair {
    fn split_first_chunk_compat(&self) -> Option<([u8; 2], &[u8])>;
}

impl SplitPair for [u8] {
    fn split_first_chunk_compat(&self) -> Option<([u8; 2], &[u8])> {
        (self.len() >= 2).then(|| ([self[0], self[1]], &self[2..]))
    }
}

#[cfg(test)]
mod tests {
    use super::*;
    use crate::td0::tests::{check_disk, fixture};

    #[test]
    fn a_libdsk_written_disk_decodes() {
        let d = decode_cqm_bytes(&fixture("disk.cqm")).unwrap();
        assert_eq!((d.cylinders, d.heads, d.sectors_per_track), (80, 2, 9));
        assert_eq!(d.comment, "Test disk\nsecond line");
        assert!(d.crc_ok);
        check_disk(&d.image);
    }

    #[test]
    fn unused_cylinders_are_padded_and_damage_is_seen() {
        let mut img = fixture("disk.cqm");
        let last = img.len() - 1;
        img[last] ^= 1;
        assert!(!decode_cqm_bytes(&img).unwrap().crc_ok);
        // Claim 81 cylinders, 80 of them stored; keep the header sum at zero.
        img[0x5B] += 1;
        assert!(!looks_like_cqm(&img));
        img[0x84] = img[0x84].wrapping_sub(1);
        assert_eq!(decode_cqm_bytes(&img).unwrap().image.len(), 81 * 9216);
        img.truncate(5000);
        assert!(decode_cqm_bytes(&img).is_err());
    }
}
