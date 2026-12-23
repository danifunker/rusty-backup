//! NEC PC-98 hard-disk partition table (the "IPL" table NEC's MS-DOS and Windows FORMAT writes).
//!
//! The boot loader is in sector 0 and up to 16 entries of 32 bytes follow in sector 1. An entry has
//! a bootable / type pair, cylinder, head and sector of the loader, the start and the end, and a
//! 16-byte name in Shift-JIS. The last cylinder belongs to the partition whatever its end head says.
//!
//! The table does not record the drive's geometry, which came from the BIOS. Partitions start on a
//! cylinder, so only the cylinder size matters, and [`Pc98Table::detect`] finds the one that puts a
//! FAT boot sector at the start of every FAT partition. A disk where none does is not claimed: a
//! guessed size would point every partition at the wrong place.

use std::io::{Read, Seek, SeekFrom};

use serde::Serialize;

const SECTOR: u64 = 512;
const ENTRY: usize = 32;

/// Sectors per cylinder of common drives: 8 x 17 (NEC SASI, SCSI, IDE), 8 x 32, 8 x 25, 16 x 63...
const COMMON: [u32; 12] = [
    136, 256, 200, 128, 264, 1008, 504, 68, 272, 512, 2048, 16065,
];
/// The largest a geometry can give: 255 heads of 255 sectors.
const MAX_CYLINDER: u32 = 255 * 255;

#[derive(Debug, Clone, PartialEq, Eq, Serialize)]
pub struct Pc98Partition {
    /// Slot in the table, 0 to 15.
    pub index: u32,
    /// The entry's first byte: 0x80 is the bootable flag.
    pub main_type: u8,
    /// The entry's second byte: 0x80 is the active flag, the rest the filesystem.
    pub sub_type: u8,
    /// Name as recorded, with bytes outside ASCII shown as `?`.
    pub name: String,
    pub start_cylinder: u16,
    pub end_cylinder: u16,
    pub start_lba: u64,
    pub sectors: u64,
}

impl Pc98Partition {
    pub fn bootable(&self) -> bool {
        self.main_type & 0x80 != 0
    }

    pub fn active(&self) -> bool {
        self.sub_type & 0x80 != 0
    }

    pub fn type_name(&self) -> &'static str {
        match self.sub_type & 0x7F {
            0x01 => "FAT12",
            0x11 | 0x21 => "FAT16",
            0x31 => "NTFS",
            0x61 => "FAT32",
            0x44 if self.main_type & 0x7F == 0x14 => "FreeBSD",
            _ => "Unknown",
        }
    }

    fn is_fat(&self) -> bool {
        self.type_name().starts_with("FAT")
    }
}

#[derive(Debug, Clone, PartialEq, Eq, Serialize)]
pub struct Pc98Table {
    /// Sectors in a cylinder, worked out from the partitions.
    pub cylinder_sectors: u32,
    pub partitions: Vec<Pc98Partition>,
}

struct Raw {
    part: Pc98Partition,
    /// Start head and sector; zero on every disk whose partitions sit on a cylinder.
    offset: (u8, u8),
}

impl Pc98Table {
    pub fn detect(reader: &mut (impl Read + Seek)) -> Option<Self> {
        let disk = reader.seek(SeekFrom::End(0)).ok()? / SECTOR;
        let mut head = [0u8; 1024];
        reader.seek(SeekFrom::Start(0)).ok()?;
        reader.read_exact(&mut head).ok()?;
        if head[510..512] != [0x55, 0xAA] {
            return None;
        }
        let entries = parse(&head[512..])?;
        let fits = |cyl: u32| {
            let last = entries.iter().map(|e| e.part.end_cylinder).max();
            last.is_some_and(|c| u64::from(c) * u64::from(cyl) < disk)
        };
        let fat: Vec<u16> = entries
            .iter()
            .filter(|e| e.part.is_fat())
            .map(|e| e.part.start_cylinder)
            .collect();
        if fat.is_empty() {
            return None;
        }
        let size = COMMON
            .into_iter()
            .filter(|&cyl| fits(cyl))
            .chain((8..=MAX_CYLINDER).take_while(|&cyl| fits(cyl)))
            .find(|&cyl| {
                fat.iter()
                    .all(|&c| fat_boot_at(reader, u64::from(c) * u64::from(cyl)))
            })?;
        let partitions = entries
            .into_iter()
            .map(|e| {
                let mut p = e.part;
                let size = u64::from(size);
                p.start_lba = u64::from(p.start_cylinder) * size;
                let end = (u64::from(p.end_cylinder) + 1) * size;
                p.sectors = end.min(disk) - p.start_lba;
                p
            })
            .collect();
        Some(Self {
            cylinder_sectors: size,
            partitions,
        })
    }
}

/// The used entries, or `None` when the sector holds anything a partition table wouldn't.
fn parse(table: &[u8]) -> Option<Vec<Raw>> {
    let mut out: Vec<Raw> = Vec::new();
    for (index, e) in table.chunks_exact(ENTRY).enumerate() {
        // An empty type pair is an unused slot; a deleted partition keeps the rest of its entry.
        if e[0] == 0 && e[1] == 0 {
            continue;
        }
        let le16 = |o: usize| u16::from_le_bytes([e[o], e[o + 1]]);
        let raw = Raw {
            part: Pc98Partition {
                index: index as u32,
                main_type: e[0],
                sub_type: e[1],
                name: name_of(&e[16..]),
                start_cylinder: le16(10),
                end_cylinder: le16(14),
                start_lba: 0,
                sectors: 0,
            },
            offset: (e[8], e[9]),
        };
        let p = &raw.part;
        let sane = p.start_cylinder > 0
            && p.end_cylinder >= p.start_cylinder
            && raw.offset == (0, 0)
            && !out.iter().any(|o| {
                p.start_cylinder <= o.part.end_cylinder && o.part.start_cylinder <= p.end_cylinder
            });
        if !sane {
            return None;
        }
        out.push(raw);
    }
    (!out.is_empty()).then_some(out)
}

fn name_of(raw: &[u8]) -> String {
    let text: String = raw
        .iter()
        .take_while(|&&b| b != 0)
        .map(|&b| match b {
            0x20..=0x7E => b as char,
            _ => '?',
        })
        .collect();
    text.trim_end().to_string()
}

/// Whether a FAT volume starts at `lba`. PC-98 volumes use sectors of up to 2048 bytes.
fn fat_boot_at(reader: &mut (impl Read + Seek), lba: u64) -> bool {
    let mut b = [0u8; 32];
    if reader.seek(SeekFrom::Start(lba * SECTOR)).is_err() || reader.read_exact(&mut b).is_err() {
        return false;
    }
    let le16 = |o: usize| u16::from_le_bytes([b[o], b[o + 1]]);
    matches!(b[0], 0xEB | 0xE9)
        && matches!(le16(11), 256 | 512 | 1024 | 2048 | 4096)
        && b[13].is_power_of_two()
        && le16(14) > 0
        && matches!(b[16], 1 | 2)
        && b[21] >= 0xF0
}

#[cfg(test)]
mod tests {
    use super::*;
    use std::io::Cursor;

    fn entry(main: u8, sub: u8, start: u16, end: u16, name: &str) -> [u8; 32] {
        let mut e = [0u8; 32];
        e[..2].copy_from_slice(&[main, sub]);
        e[6..8].copy_from_slice(&start.to_le_bytes());
        e[10..12].copy_from_slice(&start.to_le_bytes());
        e[14..16].copy_from_slice(&end.to_le_bytes());
        e[16..32].fill(b' ');
        e[16..16 + name.len()].copy_from_slice(name.as_bytes());
        e
    }

    fn disk(cyl: u32, entries: &[[u8; 32]], sectors: usize) -> Vec<u8> {
        let mut d = vec![0u8; sectors * 512];
        d[4..8].copy_from_slice(b"IPL1");
        d[510..512].copy_from_slice(&[0x55, 0xAA]);
        for (i, e) in entries.iter().enumerate() {
            d[512 + i * 32..][..32].copy_from_slice(e);
            let start = u16::from_le_bytes([e[10], e[11]]) as usize * cyl as usize * 512;
            let mut boot = [0u8; 32];
            boot[0] = 0xEB;
            boot[11..13].copy_from_slice(&1024u16.to_le_bytes());
            boot[13..17].copy_from_slice(&[4, 1, 0, 2]);
            boot[21] = 0xF8;
            d[start..start + 32].copy_from_slice(&boot);
        }
        d
    }

    #[test]
    fn cylinder_size_comes_from_the_boot_sectors() {
        let e = [
            entry(0xA0, 0xA1, 1, 9, "MS-DOS 6.20"),
            entry(0x20, 0x11, 10, 19, "DATA"),
        ];
        // One of the common sizes, and one that only the search finds.
        for cyl in [136, 153] {
            let t = Pc98Table::detect(&mut Cursor::new(disk(cyl, &e, 20 * 153))).unwrap();
            assert_eq!(t.cylinder_sectors, cyl);
            let (a, b) = (&t.partitions[0], &t.partitions[1]);
            assert_eq!((a.start_lba, a.sectors), (cyl.into(), 9 * u64::from(cyl)));
            assert_eq!((a.name.as_str(), a.type_name()), ("MS-DOS 6.20", "FAT16"));
            assert!(a.bootable() && a.active() && !b.bootable() && !b.active());
            assert_eq!(b.start_lba, 10 * u64::from(cyl));
        }
    }

    #[test]
    fn a_pc_disk_or_unprovable_geometry_is_not_claimed() {
        let e = [entry(0xA0, 0xA1, 1, 9, "DOS")];
        let good = disk(136, &e, 4096);
        assert!(Pc98Table::detect(&mut Cursor::new(&good)).is_some());
        let mut blank = good.clone();
        blank[136 * 512] = 0;
        assert!(Pc98Table::detect(&mut Cursor::new(blank)).is_none());
        // GRUB's core image fills sector 1 of a PC disk with code.
        let mut grub = good.clone();
        for (i, b) in grub[512..1024].iter_mut().enumerate() {
            *b = (i * 37 + 11) as u8;
        }
        assert!(Pc98Table::detect(&mut Cursor::new(grub)).is_none());
        let mut empty = good;
        empty[512..1024].fill(0);
        assert!(Pc98Table::detect(&mut Cursor::new(empty)).is_none());
    }
}
