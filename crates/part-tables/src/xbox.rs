//! Xbox hard disks and Xbox 360 memory units: fixed partition layouts with no table on disk.
//!
//! Nothing on an Xbox drive lists its partitions; the console knows the offsets. A layout is
//! recognised by finding FATX volume headers (`FATX` on the original Xbox, big-endian `XTAF` on the
//! Xbox 360) where it expects them, and the region before the first partition is carried as the
//! head. Offsets come from the Xbox development wiki and the free60 project; Aaru lists the same.
//!
//! - **Original Xbox**: X, Y and Z game caches, C (system) and E (data) at fixed offsets, plus F from
//!   the end of E to the end of the disk when a FATX header is there (larger, modded drives).
//! - **Xbox 360 retail drive**: system cache, game cache, Xbox 1 compatibility and the data volume.
//!   The later "system extended" regions sit inside the game cache and are not listed separately.
//! - **Xbox 360 memory unit**: a system cache, then the data volume from 0x7FF000.

use std::io::{Read, Seek, SeekFrom};

use serde::{Deserialize, Serialize};

/// Which console laid the disk out.
#[derive(Debug, Clone, Copy, PartialEq, Eq, Serialize, Deserialize)]
pub enum XboxKind {
    Original,
    Xbox360,
    Xbox360MemoryUnit,
}

/// One fixed partition.
#[derive(Debug, Clone, PartialEq, Eq, Serialize, Deserialize)]
pub struct XboxPartition {
    pub index: u32,
    /// The console's name for it, e.g. `"E (data)"`.
    pub name: String,
    pub start: u64,
    pub size: u64,
    /// Whether a FATX / XTAF header was found at its start.
    pub formatted: bool,
}

#[derive(Debug, Clone, PartialEq, Eq, Serialize, Deserialize)]
pub struct XboxDiskLayout {
    pub kind: XboxKind,
    pub disk_size: u64,
    pub partitions: Vec<XboxPartition>,
}

const OG_X: u64 = 0x8_0000;
const OG_CACHE_LEN: u64 = 0x2EE0_0000;
const OG_C: u64 = 0x8CA8_0000;
const OG_C_LEN: u64 = 0x1F40_0000;
const OG_E: u64 = 0xABE8_0000;
const OG_E_LEN: u64 = 0x1_312D_6000;
const OG_F: u64 = OG_E + OG_E_LEN;

const X360_SYSTEM_CACHE: u64 = 0x8_0000;
const X360_SYSTEM_CACHE_LEN: u64 = 0x8000_0000;
const X360_GAME_CACHE: u64 = 0x8008_0000;
const X360_GAME_CACHE_LEN: u64 = 0xA0E3_0000;
const X360_COMPAT: u64 = 0x1_20EB_0000;
const X360_COMPAT_LEN: u64 = 0x1000_0000;
const X360_DATA: u64 = 0x1_30EB_0000;
const MU_DATA: u64 = 0x7F_F000;

fn magic_at<R: Read + Seek>(reader: &mut R, at: u64) -> Option<[u8; 4]> {
    let mut m = [0u8; 4];
    reader.seek(SeekFrom::Start(at)).ok()?;
    reader.read_exact(&mut m).ok()?;
    Some(m)
}

impl XboxDiskLayout {
    /// Recognise an Xbox / Xbox 360 drive or memory unit from where its FATX headers sit.
    pub fn detect<R: Read + Seek>(reader: &mut R) -> Option<Self> {
        let disk_size = reader.seek(SeekFrom::End(0)).ok()?;
        let found = Self::detect_sized(reader, disk_size);
        let _ = reader.seek(SeekFrom::Start(0));
        found
    }

    fn detect_sized<R: Read + Seek>(reader: &mut R, disk_size: u64) -> Option<Self> {
        let mut is =
            |at: u64, m: &[u8; 4]| at + 4 <= disk_size && magic_at(reader, at).as_ref() == Some(m);
        if disk_size >= OG_F && is(OG_E, b"FATX") && is(OG_C, b"FATX") {
            let mut parts = vec![
                ("X (game cache)", OG_X, OG_CACHE_LEN),
                ("Y (game cache)", OG_X + OG_CACHE_LEN, OG_CACHE_LEN),
                ("Z (game cache)", OG_X + 2 * OG_CACHE_LEN, OG_CACHE_LEN),
                ("C (system)", OG_C, OG_C_LEN),
                ("E (data)", OG_E, OG_E_LEN),
            ];
            if disk_size > OG_F && is(OG_F, b"FATX") {
                parts.push(("F (extended)", OG_F, disk_size - OG_F));
            }
            return Some(Self::build(
                reader,
                XboxKind::Original,
                disk_size,
                &parts,
                b"FATX",
            ));
        }
        if disk_size > X360_DATA && is(X360_DATA, b"XTAF") {
            let parts = [
                ("System cache", X360_SYSTEM_CACHE, X360_SYSTEM_CACHE_LEN),
                ("Game cache", X360_GAME_CACHE, X360_GAME_CACHE_LEN),
                ("Xbox 1 compatibility", X360_COMPAT, X360_COMPAT_LEN),
                ("Data", X360_DATA, disk_size - X360_DATA),
            ];
            return Some(Self::build(
                reader,
                XboxKind::Xbox360,
                disk_size,
                &parts,
                b"XTAF",
            ));
        }
        if disk_size > MU_DATA && is(MU_DATA, b"XTAF") {
            let parts = [
                ("System cache", 0, MU_DATA),
                ("Data", MU_DATA, disk_size - MU_DATA),
            ];
            return Some(Self::build(
                reader,
                XboxKind::Xbox360MemoryUnit,
                disk_size,
                &parts,
                b"XTAF",
            ));
        }
        None
    }

    fn build<R: Read + Seek>(
        reader: &mut R,
        kind: XboxKind,
        disk_size: u64,
        parts: &[(&str, u64, u64)],
        magic: &[u8; 4],
    ) -> Self {
        let partitions = parts
            .iter()
            .enumerate()
            .map(|(i, &(name, start, size))| XboxPartition {
                index: i as u32,
                name: name.to_string(),
                start,
                size: size.min(disk_size.saturating_sub(start)),
                formatted: magic_at(reader, start).as_ref() == Some(magic),
            })
            .collect();
        Self {
            kind,
            disk_size,
            partitions,
        }
    }

    /// Bytes before the first partition (the Xbox config and refurb sectors, the 360 security sector).
    pub fn head_len(&self) -> u64 {
        self.partitions.iter().map(|p| p.start).min().unwrap_or(0)
    }

    pub fn kind_name(&self) -> &'static str {
        match self.kind {
            XboxKind::Original => "Xbox",
            XboxKind::Xbox360 => "Xbox 360",
            XboxKind::Xbox360MemoryUnit => "Xbox 360 memory unit",
        }
    }
}

#[cfg(test)]
mod tests {
    use super::*;
    use std::collections::BTreeMap;
    use std::io;

    /// A sparse disk: zeros everywhere except the planted byte runs.
    struct Sparse {
        len: u64,
        pos: u64,
        runs: BTreeMap<u64, Vec<u8>>,
    }

    impl Sparse {
        fn new(len: u64, magics: &[(u64, &[u8; 4])]) -> Self {
            let runs = magics.iter().map(|&(at, m)| (at, m.to_vec())).collect();
            Self { len, pos: 0, runs }
        }
    }

    impl Read for Sparse {
        fn read(&mut self, buf: &mut [u8]) -> io::Result<usize> {
            let n = buf.len().min(self.len.saturating_sub(self.pos) as usize);
            for (i, b) in buf[..n].iter_mut().enumerate() {
                let at = self.pos + i as u64;
                *b = self
                    .runs
                    .range(..=at)
                    .next_back()
                    .and_then(|(s, r)| r.get((at - s) as usize).copied())
                    .unwrap_or(0);
            }
            self.pos += n as u64;
            Ok(n)
        }
    }

    impl Seek for Sparse {
        fn seek(&mut self, to: SeekFrom) -> io::Result<u64> {
            self.pos = match to {
                SeekFrom::Start(p) => p,
                SeekFrom::End(d) => (self.len as i64 + d) as u64,
                SeekFrom::Current(d) => (self.pos as i64 + d) as u64,
            };
            Ok(self.pos)
        }
    }

    #[test]
    fn original_xbox_8gb_drive() {
        let mut d = Sparse::new(OG_F, &[(OG_X, b"FATX"), (OG_C, b"FATX"), (OG_E, b"FATX")]);
        let l = XboxDiskLayout::detect(&mut d).unwrap();
        assert_eq!(l.kind, XboxKind::Original);
        assert_eq!(l.partitions.len(), 5);
        assert_eq!(l.partitions[4].name, "E (data)");
        assert_eq!(l.partitions[4].start + l.partitions[4].size, OG_F);
        assert!(l.partitions[0].formatted && !l.partitions[1].formatted);
        assert_eq!(l.head_len(), OG_X);
    }

    #[test]
    fn modded_drive_gains_f() {
        let len = 80_000_000_000;
        let mut d = Sparse::new(len, &[(OG_C, b"FATX"), (OG_E, b"FATX"), (OG_F, b"FATX")]);
        let l = XboxDiskLayout::detect(&mut d).unwrap();
        assert_eq!(l.partitions.last().unwrap().name, "F (extended)");
        assert_eq!(l.partitions.last().unwrap().size, len - OG_F);
    }

    #[test]
    fn xbox_360_drive_and_memory_unit() {
        let len = 20_000_000_000;
        let mut d = Sparse::new(len, &[(X360_SYSTEM_CACHE, b"XTAF"), (X360_DATA, b"XTAF")]);
        let l = XboxDiskLayout::detect(&mut d).unwrap();
        assert_eq!((l.kind, l.partitions.len()), (XboxKind::Xbox360, 4));
        assert_eq!(l.partitions[3].size, len - X360_DATA);
        let mut mu = Sparse::new(512 * 1024 * 1024, &[(MU_DATA, b"XTAF")]);
        let l = XboxDiskLayout::detect(&mut mu).unwrap();
        assert_eq!(l.kind, XboxKind::Xbox360MemoryUnit);
        assert_eq!(l.partitions[1].start, MU_DATA);
    }

    #[test]
    fn other_disks_are_not_xbox() {
        assert!(XboxDiskLayout::detect(&mut Sparse::new(OG_F, &[(OG_E, b"FATX")])).is_none());
        assert!(XboxDiskLayout::detect(&mut io::Cursor::new(vec![0u8; 4096])).is_none());
    }
}
