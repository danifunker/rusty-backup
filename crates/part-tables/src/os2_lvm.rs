//! OS/2 LVM's Drive Letter Assignment Table (DLAT), which LVM keeps in the last sector of the
//! track after each MBR and EBR. It repeats each partition's start and size, the disk's
//! geometry and a CRC, and LVM refuses the disk ("OS/2 is unable to operate your hard disk")
//! when the table and its DLAT disagree. Every edit that moves or resizes an MBR or EBR entry
//! brings the DLAT along. Layout: signatures at 0 and 4, CRC at 8 (reflected CRC-32, initial
//! value 0xFFFFFFFF, no final XOR, over the sector with the CRC zeroed), cylinders at 0x18,
//! heads at 0x1C, sectors per track at 0x20, then four 60-byte entries from 0x3C, each with
//! the partition's size at +8 and start at +12.

use std::io::{Read, Seek, SeekFrom};

use crate::PartitionError;

pub const DLAT_SIG1: u32 = 0x424D_5202;
pub const DLAT_SIG2: u32 = 0x4446_4D50;
const ENTRIES: usize = 0x3C;
const ENTRY_LEN: usize = 60;

fn get(s: &[u8], o: usize) -> u32 {
    u32::from_le_bytes([s[o], s[o + 1], s[o + 2], s[o + 3]])
}

fn put(s: &mut [u8], o: usize, v: u32) {
    s[o..o + 4].copy_from_slice(&v.to_le_bytes());
}

/// Whether `s` is a DLAT sector.
pub fn is_dlat(s: &[u8]) -> bool {
    s.len() >= 512 && get(s, 0) == DLAT_SIG1 && get(s, 4) == DLAT_SIG2
}

/// The CRC LVM stores at offset 8.
pub fn dlat_crc(s: &[u8; 512]) -> u32 {
    let mut crc = 0xFFFF_FFFFu32;
    for (i, &b) in s.iter().enumerate() {
        let b = if (8..12).contains(&i) { 0 } else { b };
        crc ^= u32::from(b);
        for _ in 0..8 {
            crc = match crc & 1 {
                1 => (crc >> 1) ^ 0xEDB8_8320,
                _ => crc >> 1,
            };
        }
    }
    crc
}

/// A partition's move or resize: it started at `old_start` (absolute LBA).
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub struct DlatChange {
    pub old_start: u64,
    pub new_start: u64,
    pub new_sectors: u64,
}

/// Apply `changes` to a DLAT sector whose table moves from `tables.0` to `tables.1` (the
/// same LBA when it stays); the geometry's cylinders grow to cover `disk_sectors`. Entries may
/// count from the disk or from their table. True when anything changed (the CRC is restamped).
pub fn patch_dlat(
    s: &mut [u8; 512],
    tables: (u64, u64),
    changes: &[DlatChange],
    disk_sectors: u64,
) -> bool {
    if !is_dlat(s) {
        return false;
    }
    let before = *s;
    for k in 0..4 {
        let o = ENTRIES + k * ENTRY_LEN;
        let (size, start) = (get(s, o + 8), u64::from(get(s, o + 12)));
        if size == 0 {
            continue;
        }
        let relative = changes.iter().all(|c| c.old_start != start);
        let abs = if relative { start + tables.0 } else { start };
        if let Some(c) = changes.iter().find(|c| c.old_start == abs) {
            let new_start = if relative {
                c.new_start - tables.1
            } else {
                c.new_start
            };
            put(s, o + 8, c.new_sectors as u32);
            put(s, o + 12, new_start as u32);
        }
    }
    let (heads, spt) = (u64::from(get(s, 0x1C)), u64::from(get(s, 0x20)));
    if heads > 0 && spt > 0 {
        let cyls = u32::try_from(disk_sectors / (heads * spt)).unwrap_or(u32::MAX);
        if cyls > get(s, 0x18) {
            put(s, 0x18, cyls);
        }
    }
    if *s == before {
        return false;
    }
    let crc = dlat_crc(s);
    put(s, 8, crc);
    true
}

/// The DLAT in the track after the table sector at `table_lba`, before sector `limit`
/// (the first partition), as `(lba, sector)`; `None` when the disk has no LVM.
pub fn find_dlat<R: Read + Seek>(
    r: &mut R,
    table_lba: u64,
    limit: u64,
) -> Result<Option<(u64, [u8; 512])>, PartitionError> {
    let end = limit.min(table_lba + 255);
    if end <= table_lba + 1 {
        return Ok(None);
    }
    let n = (end - table_lba - 1) as usize;
    let mut buf = vec![0u8; n * 512];
    r.seek(SeekFrom::Start((table_lba + 1) * 512))?;
    if r.read_exact(&mut buf).is_err() {
        return Ok(None);
    }
    // LVM writes it in the track's last sector, so look from the end.
    for i in (0..n).rev() {
        let s = &buf[i * 512..(i + 1) * 512];
        if is_dlat(s) {
            let mut out = [0u8; 512];
            out.copy_from_slice(s);
            return Ok(Some((table_lba + 1 + i as u64, out)));
        }
    }
    Ok(None)
}

/// [`find_dlat`] then [`patch_dlat`]: the sector to write, if there is a DLAT and it changes.
pub fn plan_dlat<R: Read + Seek>(
    r: &mut R,
    table_lba: u64,
    limit: u64,
    changes: &[DlatChange],
    disk_sectors: u64,
) -> Result<Option<(u64, [u8; 512])>, PartitionError> {
    let Some((lba, mut s)) = find_dlat(r, table_lba, limit)? else {
        return Ok(None);
    };
    Ok(patch_dlat(&mut s, (table_lba, table_lba), changes, disk_sectors).then_some((lba, s)))
}

#[cfg(test)]
mod tests {
    use super::*;

    /// The DLAT sector of an OS/2 Warp 4.5 disk, as OS/2 wrote it: one 8,385,867-sector
    /// partition at 63, on 522 cylinders of 255 x 63.
    const WARP: [u8; 103] = [
        0x02, 0x52, 0x4D, 0x42, 0x50, 0x4D, 0x46, 0x44, 0x53, 0x19, 0xE9, 0x27, 0x9B, 0x28, 0xF8,
        0xE9, 0x00, 0x00, 0x00, 0x00, 0x00, 0x00, 0x00, 0x00, 0x0A, 0x02, 0x00, 0x00, 0xFF, 0x00,
        0x00, 0x00, 0x3F, 0x00, 0x00, 0x00, 0x5B, 0x20, 0x44, 0x31, 0x20, 0x5D, 0x00, 0x00, 0x00,
        0x00, 0x00, 0x00, 0x00, 0x00, 0x00, 0x00, 0x00, 0x00, 0x00, 0x00, 0x00, 0x00, 0x00, 0x00,
        0xFF, 0x58, 0x32, 0x04, 0x9A, 0x3F, 0x8E, 0xBC, 0x4B, 0xF5, 0x7F, 0x00, 0x3F, 0x00, 0x00,
        0x00, 0x01, 0x01, 0x43, 0x00, 0x4F, 0x53, 0x32, 0x00, 0x00, 0x00, 0x00, 0x00, 0x00, 0x00,
        0x00, 0x00, 0x00, 0x00, 0x00, 0x00, 0x00, 0x00, 0x00, 0x00, 0x4F, 0x53, 0x32,
    ];

    fn warp_dlat() -> [u8; 512] {
        let mut s = [0u8; 512];
        s[..WARP.len()].copy_from_slice(&WARP);
        s
    }

    #[test]
    fn the_crc_matches_what_os2_wrote() {
        let s = warp_dlat();
        assert!(is_dlat(&s));
        assert_eq!(dlat_crc(&s), 0x27E9_1953);
    }

    #[test]
    fn a_grow_takes_the_entry_and_the_cylinders_and_restamps_the_crc() {
        let mut s = warp_dlat();
        let change = DlatChange {
            old_start: 63,
            new_start: 63,
            new_sectors: 12_578_832,
        };
        assert!(patch_dlat(&mut s, (0, 0), &[change], 12_582_912));
        assert_eq!(get(&s, 0x3C + 8), 12_578_832);
        assert_eq!(get(&s, 0x18), 783);
        assert_eq!(get(&s, 8), dlat_crc(&s));
        assert!(
            !patch_dlat(&mut s, (0, 0), &[change], 12_582_912),
            "again changes nothing"
        );
    }

    #[test]
    fn an_unrelated_change_leaves_the_entry() {
        let mut s = warp_dlat();
        let before = s;
        let other = DlatChange {
            old_start: 2048,
            new_start: 4096,
            new_sectors: 10,
        };
        assert!(!patch_dlat(&mut s, (0, 0), &[other], 8_385_930));
        assert_eq!(s, before);
    }
}
