//! Dave Dunfield's ImageDisk `.imd` floppy images, decoded read-only to a flat sector image.
//!
//! Layout: an ASCII header `IMD x.xx: dd/mm/yyyy hh:mm:ss`, a free-text comment
//! ended by `1A`, then one record per track: mode (0-5, FM / MFM at 500 / 300 /
//! 250 kbps), cylinder, head, sector count and size code (`128 << n`, or `FF` for
//! a per-sector u16 size table after the maps). Head bit 0 is the physical side;
//! bit 7 adds a cylinder map and bit 6 a head map after the sector-number map.
//! Each sector is then one record: 0 unavailable, 1 data, 2 compressed (one fill
//! byte), 3 / 4 deleted, 5 / 6 data error, 7 / 8 deleted with data error (odd
//! types carry the data, even types a fill byte).
//!
//! Sectors are placed by the track's cylinder, its physical side and the number
//! the sector map gives, never by the head map: ICON (QNX 2) disks keep F0h / F2h
//! there. Unavailable and data-error sectors are reported as faults so a damaged
//! disk shows which sectors are suspect; data-error sectors keep the data read.

use anyhow::{bail, Result};
use std::collections::{BTreeMap, BTreeSet};

/// Largest decoded image accepted; the biggest real floppy (8" DSDD) is about 1.2 MB.
const MAX_IMAGE: usize = 16 * 1024 * 1024;

/// Why a sector of the image is not trustworthy.
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub enum ImdFault {
    /// Recorded as unavailable, or not in the file; zero-filled.
    Missing,
    /// Recorded with a data error (types 5-8); the data read is kept.
    DataError,
}

/// A decoded IMD image and what it could not vouch for.
#[derive(Debug, Clone)]
pub struct ImdDisk {
    pub image: Vec<u8>,
    pub cylinders: u32,
    pub heads: u32,
    pub sectors_per_track: u32,
    pub sector_size: usize,
    /// The lowest sector number on a track (1 for IBM PC).
    pub first_record: u32,
    /// `(cylinder, side, sector number, fault)` for each suspect sector.
    pub faults: Vec<(u32, u32, u32, ImdFault)>,
    /// The header line and comment, as the imaging program wrote them.
    pub header: String,
    pub comment: String,
    /// Oddities worth showing: deleted-data sectors, head-map values that differ from the side.
    pub notes: Vec<String>,
}

/// Whether `head` starts like an ImageDisk file.
pub fn looks_like_imd(head: &[u8]) -> bool {
    head.len() >= 4 && &head[..4] == b"IMD "
}

/// One sector as the file records it.
pub(crate) struct RawSector {
    pub cyl: u32,
    pub side: u32,
    pub record: u32,
    pub size: usize,
    /// An IMD record type: 0 missing, 1 data, 3 deleted, 5 and 7 the same with a data error.
    pub kind: u8,
    pub data: Vec<u8>,
}

fn take<'a>(bytes: &'a [u8], at: &mut usize, n: usize, what: &str) -> Result<&'a [u8]> {
    let Some(s) = bytes.get(*at..*at + n) else {
        bail!("IMD: {what} at {:#x} runs past the end of the file", *at);
    };
    *at += n;
    Ok(s)
}

/// Decode an ImageDisk file into a flat image laid out by cylinder, side and sector number.
pub fn decode_imd_bytes(bytes: &[u8]) -> Result<ImdDisk> {
    if !looks_like_imd(bytes) {
        bail!("not an ImageDisk (IMD) file");
    }
    let Some(eof) = bytes.iter().position(|&b| b == 0x1A) else {
        bail!("IMD: no 1Ah end of the comment");
    };
    let text = String::from_utf8_lossy(&bytes[..eof]).replace('\r', "");
    let (header, comment) = match text.split_once('\n') {
        Some((h, c)) => (h.to_string(), c.trim_end().to_string()),
        None => (text.trim_end().to_string(), String::new()),
    };
    let mut at = eof + 1;
    let mut sectors: Vec<RawSector> = Vec::new();
    let mut id_heads: BTreeMap<u32, BTreeSet<u8>> = BTreeMap::new();
    let mut deleted = 0usize;
    while at < bytes.len() {
        let t = take(bytes, &mut at, 5, "track header")?;
        let (mode, cyl, head, count, code) = (t[0], t[1] as u32, t[2], t[3] as usize, t[4]);
        if mode > 5 {
            bail!("IMD: track at cylinder {cyl} has unknown mode {mode}");
        }
        if code > 6 && code != 0xFF {
            bail!("IMD: track at cylinder {cyl} has sector size code {code}");
        }
        let side = (head & 1) as u32;
        let numbers = take(bytes, &mut at, count, "sector map")?.to_vec();
        if head & 0x80 != 0 {
            take(bytes, &mut at, count, "cylinder map")?;
        }
        if head & 0x40 != 0 {
            for &h in take(bytes, &mut at, count, "head map")? {
                if h as u32 != side {
                    id_heads.entry(side).or_default().insert(h);
                }
            }
        }
        let sizes: Vec<usize> = if code == 0xFF {
            take(bytes, &mut at, count * 2, "sector size table")?
                .chunks(2)
                .map(|p| u16::from_le_bytes([p[0], p[1]]) as usize)
                .collect()
        } else {
            vec![128usize << code; count]
        };
        for (i, &number) in numbers.iter().enumerate() {
            let size = sizes[i];
            let kind = take(bytes, &mut at, 1, "sector record")?[0];
            let data = match kind {
                0 => Vec::new(),
                1 | 3 | 5 | 7 => take(bytes, &mut at, size, "sector data")?.to_vec(),
                2 | 4 | 6 | 8 => vec![take(bytes, &mut at, 1, "fill byte")?[0]; size],
                other => bail!("IMD: sector {cyl}/{side}/{number} has record type {other}"),
            };
            if matches!(kind, 3 | 4 | 7 | 8) {
                deleted += 1;
            }
            sectors.push(RawSector {
                cyl,
                side,
                record: number as u32,
                size,
                kind,
                data,
            });
        }
    }
    lay_out("IMD", sectors, header, comment, id_heads, deleted)
}

/// The keys counted at least a quarter as often as the most common one, ascending.
fn usual(counts: &BTreeMap<u32, usize>) -> Vec<u32> {
    let top = counts.values().copied().max().unwrap_or(0);
    counts
        .iter()
        .filter(|(_, &n)| n * 4 >= top)
        .map(|(&k, _)| k)
        .collect()
}

/// Place sectors by cylinder, side and number; `what` names the format in errors.
pub(crate) fn lay_out(
    what: &str,
    sectors: Vec<RawSector>,
    header: String,
    comment: String,
    id_heads: BTreeMap<u32, BTreeSet<u8>>,
    deleted: usize,
) -> Result<ImdDisk> {
    let mut sizes: BTreeMap<usize, usize> = BTreeMap::new();
    for s in &sectors {
        *sizes.entry(s.size).or_default() += 1;
    }
    let Some(sector_size) = sizes.iter().max_by_key(|(_, n)| **n).map(|(&k, _)| k) else {
        bail!("{what}: the file holds no sectors");
    };
    // Geometry from the dominant size, so an odd track (a boot track in FM) cannot stretch it.
    let mut records: BTreeMap<u32, usize> = BTreeMap::new();
    for s in sectors.iter().filter(|s| s.size == sector_size) {
        *records.entry(s.record).or_default() += 1;
    }
    let usual_records = usual(&records);
    let first = usual_records[0];
    let spt = usual_records[usual_records.len() - 1] - first + 1;
    let cylinders = sectors.iter().map(|s| s.cyl).max().unwrap_or(0) + 1;
    let heads = sectors.iter().map(|s| s.side).max().unwrap_or(0) + 1;
    let total = (cylinders * heads * spt) as usize * sector_size;
    if total > MAX_IMAGE {
        bail!("{what}: {cylinders}x{heads}x{spt} sectors of {sector_size} bytes is no floppy");
    }
    let mut image = vec![0u8; total];
    let mut state: BTreeMap<(u32, u32, u32), u8> = BTreeMap::new();
    let mut dropped = 0usize;
    for s in &sectors {
        if s.size != sector_size || s.record < first || s.record >= first + spt {
            dropped += 1;
            continue;
        }
        let key = (s.cyl, s.side, s.record);
        // A readable copy beats an unavailable or damaged one recorded for the same slot.
        let better = |old: u8| old == 0 || (old >= 5 && (1..=4).contains(&s.kind));
        if state.get(&key).is_some_and(|&old| !better(old)) {
            continue;
        }
        state.insert(key, s.kind);
        if s.kind != 0 {
            let lba = ((s.cyl * heads + s.side) * spt + s.record - first) as usize;
            image[lba * sector_size..(lba + 1) * sector_size].copy_from_slice(&s.data);
        }
    }
    let mut faults = Vec::new();
    for c in 0..cylinders {
        for h in 0..heads {
            for r in first..first + spt {
                match state.get(&(c, h, r)) {
                    None | Some(0) => faults.push((c, h, r, ImdFault::Missing)),
                    Some(5..=8) => faults.push((c, h, r, ImdFault::DataError)),
                    _ => {}
                }
            }
        }
    }
    let mut notes = Vec::new();
    if !id_heads.is_empty() {
        let named: Vec<String> = id_heads
            .values()
            .flatten()
            .map(|h| format!("{h:02X}h"))
            .collect();
        notes.push(format!(
            "sector headers give sides {}; sectors placed by the physical side",
            named.join("/")
        ));
    }
    if deleted > 0 {
        notes.push(format!("{deleted} sectors carry a deleted-data mark"));
    }
    if dropped > 0 {
        notes.push(format!(
            "{dropped} sectors outside the {spt}-sector, {sector_size}-byte layout were left out"
        ));
    }
    Ok(ImdDisk {
        image,
        cylinders,
        heads,
        sectors_per_track: spt,
        sector_size,
        first_record: first,
        faults,
        header,
        comment,
        notes,
    })
}

#[cfg(test)]
mod tests {
    use super::*;

    /// A track record: `(type, byte)` per sector, numbered by `map`, with an optional head map.
    fn track(cyl: u8, head: u8, map: &[u8], head_map: Option<&[u8]>, recs: &[(u8, u8)]) -> Vec<u8> {
        let flags = if head_map.is_some() { 0x40 } else { 0 };
        let mut v = vec![5, cyl, head | flags, map.len() as u8, 2];
        v.extend_from_slice(map);
        if let Some(h) = head_map {
            v.extend_from_slice(h);
        }
        for &(kind, b) in recs {
            v.push(kind);
            match kind {
                0 => {}
                1 | 3 | 5 | 7 => v.extend_from_slice(&[b; 512]),
                _ => v.push(b),
            }
        }
        v
    }

    fn file(tracks: &[Vec<u8>]) -> Vec<u8> {
        let mut v = b"IMD 1.18: 01/04/1987 12:00:00\r\nICON test disk\r\n\x1A".to_vec();
        for t in tracks {
            v.extend_from_slice(t);
        }
        v
    }

    #[test]
    fn interleaved_icon_tracks_lay_out_by_side_and_number() {
        let map = [1u8, 3, 2];
        let mut tracks = Vec::new();
        for c in 0..2u8 {
            for side in 0..2u8 {
                let heads = [0xF0 + side * 2; 3];
                let recs: Vec<(u8, u8)> = map.iter().map(|&r| (2, c * 16 + side * 4 + r)).collect();
                tracks.push(track(c, side, &map, Some(&heads), &recs));
            }
        }
        let d = decode_imd_bytes(&file(&tracks)).unwrap();
        assert_eq!((d.cylinders, d.heads, d.sectors_per_track), (2, 2, 3));
        assert_eq!((d.sector_size, d.first_record), (512, 1));
        assert!(d.faults.is_empty(), "{:?}", d.faults);
        for (lba, chunk) in d.image.chunks(512).enumerate() {
            let (c, side, r) = (lba / 6, lba / 3 % 2, lba % 3 + 1);
            assert_eq!(chunk[511] as usize, c * 16 + side * 4 + r, "LBA {lba}");
        }
        assert_eq!(d.comment, "ICON test disk");
        assert!(d.header.starts_with("IMD 1.18"));
        assert!(d.notes[0].contains("F0h/F2h"), "{:?}", d.notes);
    }

    #[test]
    fn unavailable_and_data_error_sectors_are_faults() {
        let t0 = track(0, 0, &[1, 2, 3, 4], None, &[(1, 7), (0, 0), (5, 9), (8, 3)]);
        let d = decode_imd_bytes(&file(&[t0])).unwrap();
        assert_eq!(
            d.faults,
            vec![
                (0, 0, 2, ImdFault::Missing),
                (0, 0, 3, ImdFault::DataError),
                (0, 0, 4, ImdFault::DataError),
            ]
        );
        assert_eq!(
            d.image[2 * 512],
            9,
            "a data-error sector keeps what was read"
        );
        assert!(d.image[512..1024].iter().all(|&b| b == 0));
        assert!(d
            .notes
            .iter()
            .any(|n| n.contains("1 sectors carry a deleted")));
    }

    #[test]
    fn a_missing_track_is_zero_filled_and_reported() {
        let t0 = track(0, 0, &[1, 2], None, &[(1, 1), (1, 2)]);
        let t2 = track(2, 0, &[1, 2], None, &[(1, 5), (1, 6)]);
        let d = decode_imd_bytes(&file(&[t0, t2])).unwrap();
        assert_eq!(d.cylinders, 3);
        assert_eq!(d.image.len(), 3 * 2 * 512);
        assert_eq!(d.faults.len(), 2);
        assert_eq!(d.image[4 * 512], 5);
    }

    #[test]
    fn truncated_and_foreign_files_are_refused() {
        let mut f = file(&[track(0, 0, &[1], None, &[(1, 1)])]);
        f.truncate(f.len() - 10);
        assert!(decode_imd_bytes(&f).is_err());
        assert!(decode_imd_bytes(b"MSA something").is_err());
        assert!(!looks_like_imd(b"IMG "));
    }
}
