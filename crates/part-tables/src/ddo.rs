//! Drive-overlay disks: OnTrack Disk Manager and EZ-Drive, which let an old BIOS use a large drive.
//!
//! The overlay's own boot code sits in sector 0 with a decoy partition table holding one entry, and
//! once it runs it shows the operating system a different disk:
//!
//! - **OnTrack Disk Manager** (decoy type 54h): the disk starts 63 sectors in, so its MBR is sector
//!   63 and every address in it, and in its extended partitions, counts from there.
//! - **EZ-Drive** (decoy type 55h): only sector 0 is replaced, by sector 1. Addresses are unchanged.
//!
//! Both rules are the ones Linux 2.x applied; see "Large Disk HOWTO", chapter 8. [`DriveOverlay`]
//! holds the hidden table with every address already counted from the start of the drive.

use std::io::{self, Read, Seek, SeekFrom};

use serde::Serialize;

use crate::mbr::{ebr_chain_sectors, parse_ebr_chain, Mbr, MbrPartitionEntry};
use crate::PartitionError;

const ONTRACK_TYPE: u8 = 0x54;
const EZ_DRIVE_TYPE: u8 = 0x55;
const ONTRACK_SHIFT: u32 = 63;

#[derive(Debug, Clone, Copy, PartialEq, Eq, Serialize)]
pub enum OverlayKind {
    OnTrack,
    EzDrive,
}

impl OverlayKind {
    pub fn name(self) -> &'static str {
        match self {
            Self::OnTrack => "OnTrack Disk Manager",
            Self::EzDrive => "EZ-Drive",
        }
    }

    /// Sectors between the drive's real start and the one the operating system sees.
    pub fn shift(self) -> u32 {
        match self {
            Self::OnTrack => ONTRACK_SHIFT,
            Self::EzDrive => 0,
        }
    }
}

#[derive(Debug, Clone, Serialize)]
pub struct DriveOverlay {
    pub kind: OverlayKind,
    /// Sector the hidden table is in.
    pub table_lba: u32,
    /// The table the operating system sees, with addresses counted from the start of the drive.
    pub mbr: Mbr,
}

impl DriveOverlay {
    /// Recognise an overlay by its decoy entry and the second table behind it.
    pub fn detect(reader: &mut (impl Read + Seek)) -> Option<Self> {
        let decoy = Mbr::parse(&sector(reader, 0)?).ok()?;
        let kind = match decoy.entries[0].partition_type {
            ONTRACK_TYPE => OverlayKind::OnTrack,
            EZ_DRIVE_TYPE => OverlayKind::EzDrive,
            _ => return None,
        };
        let shift = kind.shift();
        let table_lba = shift.max(1);
        let mut mbr = Mbr::parse(&sector(reader, table_lba.into())?).ok()?;
        let end = reader.seek(SeekFrom::End(0)).ok()? / 512;
        let mut used = mbr.entries.iter().filter(|e| !e.is_empty()).peekable();
        used.peek()?;
        let sane = |e: &MbrPartitionEntry| {
            let start = u64::from(shift) + u64::from(e.start_lba);
            e.start_lba > 0 && start < end && !matches!(e.partition_type, 0x54 | 0x55)
        };
        if !used.all(sane) {
            return None;
        }

        let extended = mbr.entries.iter().find(|e| e.is_extended());
        if let Some(at) = extended.map(|e| e.start_lba) {
            let mut view = Shifted {
                inner: &mut *reader,
                base: u64::from(shift) * 512,
            };
            // A damaged chain leaves the primary partitions readable.
            mbr.logical_partitions = parse_ebr_chain(&mut view, at).unwrap_or_default();
        }
        for e in mbr.entries.iter_mut().chain(&mut mbr.logical_partitions) {
            if !e.is_empty() {
                e.start_lba = e.start_lba.saturating_add(shift);
            }
        }
        Some(Self {
            kind,
            table_lba,
            mbr,
        })
    }

    /// The sectors that chain the logical partitions, with their real addresses, in chain order.
    pub fn ebr_sectors(
        &self,
        reader: &mut (impl Read + Seek),
    ) -> Result<Vec<(u32, [u8; 512])>, PartitionError> {
        let extended = self.mbr.entries.iter().find(|e| e.is_extended());
        let Some(extended) = extended else {
            return Ok(Vec::new());
        };
        let shift = self.kind.shift();
        let mut view = Shifted {
            inner: reader,
            base: u64::from(shift) * 512,
        };
        let mut sectors = ebr_chain_sectors(&mut view, extended.start_lba.saturating_sub(shift))?;
        for (lba, _) in &mut sectors {
            *lba += shift;
        }
        Ok(sectors)
    }
}

fn sector(reader: &mut (impl Read + Seek), lba: u64) -> Option<[u8; 512]> {
    let mut buf = [0u8; 512];
    reader.seek(SeekFrom::Start(lba * 512)).ok()?;
    reader.read_exact(&mut buf).ok()?;
    Some(buf)
}

/// The drive with its first `base` bytes hidden.
struct Shifted<'a, R> {
    inner: &'a mut R,
    base: u64,
}

impl<R: Read + Seek> Read for Shifted<'_, R> {
    fn read(&mut self, buf: &mut [u8]) -> io::Result<usize> {
        self.inner.read(buf)
    }
}

impl<R: Read + Seek> Seek for Shifted<'_, R> {
    fn seek(&mut self, pos: SeekFrom) -> io::Result<u64> {
        let pos = match pos {
            SeekFrom::Start(n) => SeekFrom::Start(self.base.saturating_add(n)),
            other => other,
        };
        let at = self.inner.seek(pos)?;
        at.checked_sub(self.base)
            .ok_or_else(|| io::Error::new(io::ErrorKind::InvalidInput, "seek before the start"))
    }
}

#[cfg(test)]
mod tests {
    use super::*;
    use std::io::Cursor;

    fn entry(kind: u8, start: u32, len: u32) -> [u8; 16] {
        let mut e = [0u8; 16];
        e[4] = kind;
        e[8..12].copy_from_slice(&start.to_le_bytes());
        e[12..16].copy_from_slice(&len.to_le_bytes());
        e
    }

    fn table(disk: &mut [u8], lba: usize, entries: &[[u8; 16]]) {
        let s = &mut disk[lba * 512..][..512];
        for (i, e) in entries.iter().enumerate() {
            s[446 + i * 16..][..16].copy_from_slice(e);
        }
        s[510..].copy_from_slice(&[0x55, 0xAA]);
    }

    /// A primary and one logical partition, as the operating system numbers them.
    fn disk(kind: u8, table_at: usize, shift: usize) -> Vec<u8> {
        let mut d = vec![0u8; 4096 * 512];
        table(&mut d, 0, &[entry(kind, 1, 4095)]);
        let seen = [entry(0x06, 63, 1000), entry(0x05, 1063, 2000)];
        table(&mut d, table_at, &seen);
        table(&mut d, shift + 1063, &[entry(0x06, 63, 1900)]);
        d
    }

    #[test]
    fn ontrack_partitions_count_from_sector_63() {
        let o = DriveOverlay::detect(&mut Cursor::new(disk(0x54, 63, 63))).unwrap();
        assert_eq!((o.kind, o.table_lba), (OverlayKind::OnTrack, 63));
        assert_eq!(o.mbr.entries[0].start_lba, 126);
        assert_eq!(o.mbr.entries[1].start_lba, 63 + 1063);
        assert_eq!(o.mbr.entries[2].start_lba, 0);
        assert_eq!(o.mbr.logical_partitions[0].start_lba, 63 + 1063 + 63);
        assert_eq!(o.mbr.logical_partitions[0].total_sectors, 1900);
        let links = o.ebr_sectors(&mut Cursor::new(disk(0x54, 63, 63))).unwrap();
        assert_eq!(links.len(), 1);
        assert_eq!(links[0].0, 63 + 1063);
    }

    #[test]
    fn ez_drive_keeps_its_addresses() {
        let o = DriveOverlay::detect(&mut Cursor::new(disk(0x55, 1, 0))).unwrap();
        assert_eq!((o.kind, o.table_lba), (OverlayKind::EzDrive, 1));
        assert_eq!(o.mbr.entries[0].start_lba, 63);
        assert_eq!(o.mbr.logical_partitions[0].start_lba, 1126);
    }

    #[test]
    fn a_lone_decoy_or_a_plain_disk_is_not_an_overlay() {
        assert!(DriveOverlay::detect(&mut Cursor::new(disk(0x06, 63, 63))).is_none());
        let mut d = disk(0x54, 63, 63);
        d[63 * 512..64 * 512].fill(0);
        assert!(DriveOverlay::detect(&mut Cursor::new(d.clone())).is_none());
        // A boot signature alone, with an empty table, says nothing either.
        d[63 * 512 + 510..64 * 512].copy_from_slice(&[0x55, 0xAA]);
        assert!(DriveOverlay::detect(&mut Cursor::new(d)).is_none());
    }
}
