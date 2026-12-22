//! VTech Laser 200 / 310 (VZ-200 / VZ-300) disks: read.
//!
//! 40 tracks of 16 sectors, one side. Images (`.dsk`, `.dvz`) are raw track bytes, so sectors are found by their
//! marks: `FE E7 18 C3`, track, sector, their sum; then `C3 18 E7 FE`, 128 bytes and a little-endian sum.
//!
//! - Track 0 sectors 0-14 hold 16-byte entries: type (0 end, 1 deleted, `T` BASIC, `B` binary, `D` data), a
//!   colon, 8-byte name, first track and sector, start and end addresses. Sector 15 is the allocation map.
//! - A data sector is 126 bytes, then the next track and sector (0, 0 at the end).

use std::io::{Read, Seek};

use disk_core::filesystem::FilesystemError;

use crate::catalog::{bad, dotted, probe, push_run, Catalog, CatalogFilesystem, Disk, Node, Run};

const TRACKS: usize = 40;
const PER_TRACK: usize = 16;
const SECTOR: usize = 128;
const DATA: u64 = 126;
const ENTRY: usize = 16;
const ADDRESS_MARK: [u8; 4] = [0xFE, 0xE7, 0x18, 0xC3];
const DATA_MARK: [u8; 4] = [0xC3, 0x18, 0xE7, 0xFE];
/// A track is 2464 to 2480 bytes; leave room for tools that pad.
const MAX_IMAGE: u64 = 128 << 10;

/// Where each sector's data is in the image, by track * 16 + sector.
type Map = Vec<Option<usize>>;

/// Find every sector with a sound address and data field.
fn scan(raw: &[u8]) -> Map {
    let mut map = vec![None; TRACKS * PER_TRACK];
    let mut at = 0;
    while at + 7 <= raw.len() {
        if raw[at..at + 4] != ADDRESS_MARK {
            at += 1;
            continue;
        }
        let (track, sector, sum) = (raw[at + 4], raw[at + 5], raw[at + 6]);
        at += 7;
        let slot = usize::from(track) * PER_TRACK + usize::from(sector);
        if usize::from(track) >= TRACKS
            || usize::from(sector) >= PER_TRACK
            || track.wrapping_add(sector) != sum
        {
            continue;
        }
        let gap = &raw[at..raw.len().min(at + 24)];
        let Some(mark) = gap.windows(4).position(|w| w == DATA_MARK) else {
            continue;
        };
        let data = at + mark + 4;
        let Some(body) = raw.get(data..data + SECTOR + 2) else {
            continue;
        };
        let want = u16::from_le_bytes([body[SECTOR], body[SECTOR + 1]]);
        let sum = body[..SECTOR]
            .iter()
            .fold(0u16, |s, &b| s.wrapping_add(b.into()));
        if sum == want {
            map[slot] = Some(data);
            at = data + SECTOR;
        }
    }
    map
}

fn find(map: &Map, track: u8, sector: u8) -> Result<usize, FilesystemError> {
    let slot = usize::from(track) * PER_TRACK + usize::from(sector);
    let found = map.get(slot).copied().flatten();
    found
        .filter(|_| usize::from(sector) < PER_TRACK)
        .ok_or_else(|| bad(format!("track {track} sector {sector} is missing")))
}

fn chain(raw: &[u8], map: &Map, e: &[u8]) -> Result<(Vec<Run>, u64), FilesystemError> {
    let (start, end) = (
        u16::from_le_bytes([e[12], e[13]]),
        u16::from_le_bytes([e[14], e[15]]),
    );
    // An end address of 0 is one past FFFFh.
    let size = u64::from(end.wrapping_sub(start));
    let (mut track, mut sector) = (e[10], e[11]);
    let (mut runs, mut have) = (Vec::new(), 0);
    while have < size {
        if track == 0 {
            return Err(bad("the sector chain ends early"));
        }
        let at = find(map, track, sector)?;
        push_run(&mut runs, Some(at as u64), DATA);
        have += DATA;
        (track, sector) = (raw[at + 126], raw[at + 127]);
    }
    Ok((runs, size))
}

fn parse<R: Read + Seek>(d: &mut Disk<'_, R>) -> Result<Catalog, FilesystemError> {
    if !(90 << 10..=MAX_IMAGE).contains(&d.len) {
        return Err(bad("not a VZ disk size"));
    }
    // Look at the first sector before scanning it all.
    let head = d.read(0, 64)?;
    if !head.windows(4).any(|w| w == ADDRESS_MARK) {
        return Err(bad("no VZ sector marks"));
    }
    let raw = d.read(0, d.len as usize)?;
    let map = scan(&raw);
    let found = map.iter().flatten().count();
    if found < TRACKS * PER_TRACK / 2 {
        return Err(bad("too few VZ sectors"));
    }
    let bits = find(&map, 0, 15).map(|at| &raw[at..at + (TRACKS - 1) * 2])?;
    let used: u64 = bits.iter().map(|b| u64::from(b.count_ones())).sum();
    let mut catalog = Catalog {
        total: (TRACKS * PER_TRACK * SECTOR) as u64,
        used: (used + PER_TRACK as u64) * SECTOR as u64,
        // Track bytes hold the sectors in any order, so nothing can be cut off.
        meta_end: d.len,
        ..Catalog::default()
    };
    for sector in 0..15 {
        let at = find(&map, 0, sector)?;
        for e in raw[at..at + SECTOR].chunks_exact(ENTRY) {
            let ext = match e[0] {
                0 => return Ok(catalog),
                1 => continue,
                b'T' => "BAS",
                b'B' => "BIN",
                b'D' => "DAT",
                _ if e[0].is_ascii_uppercase() => "",
                _ => return Err(bad("a VZ directory entry has no type")),
            };
            if e[1] != b':' {
                return Err(bad("a VZ directory entry has no name"));
            }
            let name = dotted(&e[2..10], ext.as_bytes());
            catalog.nodes.push(Node::file(name, chain(&raw, &map, e)));
        }
    }
    Ok(catalog)
}

pub fn looks_like_vzdos<R: Read + Seek>(reader: &mut R, offset: u64) -> bool {
    probe(reader, offset, parse)
}

pub fn open<R: Read + Seek>(
    reader: R,
    offset: u64,
) -> Result<CatalogFilesystem<R>, FilesystemError> {
    CatalogFilesystem::open_with(reader, offset, "VZ-DOS", parse)
}

#[cfg(test)]
mod tests {
    use super::*;
    use crate::catalog::testing::{expect, fixture, text};
    use std::io::Cursor;

    #[test]
    fn disks_from_both_mame_tools_read() {
        let img = fixture("vtech/imgtool.dsk.zst");
        assert!(looks_like_vzdos(&mut Cursor::new(&img), 0));
        let mut fs = open(Cursor::new(img), 0).unwrap();
        let want = [
            ("/SMALL.BAS", text("small", 900)),
            ("/BIG.BAS", text("big", 30_000)),
            ("/EXACT.BAS", text("exact", 2048)),
            ("/ONE.BAS", text("one", 1)),
        ];
        expect(&mut fs, &want);
        let mut fs = open(Cursor::new(fixture("vtech/floptool.dsk.zst")), 0).unwrap();
        expect(&mut fs, &want);
    }
}
