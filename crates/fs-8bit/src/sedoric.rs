//! Oric Sedoric disks: read. Jasmin disks are [`crate::oric`].
//!
//! The image is flat 256-byte sectors, side after side (`MFM_DISK` containers are unwrapped that way).
//! Sectors count from 1 and a track number has bit 7 set for side 1. From "Sedoric 3.0 a nu":
//!
//! - Track 20 sector 1 holds the disk name at 9. Sector 2 is the bitmap: `FF 00`, free sectors, file
//!   count, tracks per side at 6, sectors per track at 7, and tracks again at 9 with bit 7 for two sides.
//! - The directory starts at track 20 sector 4: a link, then 16-byte entries from 10h (name 9 + 3, the
//!   descriptor's address, a sector count whose high byte always has bit 6 set).
//! - A descriptor: a link, FFh, type flags, start and end address (inclusive), run address, data sector
//!   count at 0Ah, then sector addresses from 0Ch. When they do not fit, linked sectors carry on from
//!   byte 2. A link left over after the last sector starts another part of a merged file.

use std::collections::HashSet;
use std::io::{Read, Seek};

use disk_core::filesystem::FilesystemError;

use crate::catalog::{
    bad, dotted, plain_label, probe, push_run, Catalog, CatalogFilesystem, Disk, Node, Run,
};

const SEC: u64 = 256;
/// Type flags of files made of records, whose size is only known in sectors.
const RECORDS: u8 = 0x18;

struct Volume<'a, 'b, R> {
    disk: &'a mut Disk<'b, R>,
    tracks: u64,
    per_track: u64,
}

impl<R: Read + Seek> Volume<'_, '_, R> {
    fn offset(&self, track: u8, sector: u8) -> Result<u64, FilesystemError> {
        let (t, side) = (u64::from(track & 0x7F), u64::from(track >> 7));
        if t >= self.tracks || sector == 0 || u64::from(sector) > self.per_track {
            return Err(bad(format!("track {track} sector {sector} does not exist")));
        }
        Ok(((side * self.tracks + t) * self.per_track + u64::from(sector) - 1) * SEC)
    }

    fn sector(&mut self, at: (u8, u8)) -> Result<Vec<u8>, FilesystemError> {
        let at = self.offset(at.0, at.1)?;
        self.disk.read(at, SEC as usize)
    }

    fn file(&mut self, first: (u8, u8)) -> Result<(Vec<Run>, u64), FilesystemError> {
        let (mut runs, mut total) = (Vec::new(), 0);
        let mut seen = HashSet::new();
        let mut next = first;
        while next != (0, 0) {
            let mut desc = self.sector(next)?;
            if !seen.insert(next) {
                return Err(bad("the descriptors form a loop"));
            }
            if desc[2] != 0xFF {
                return Err(bad("a file descriptor is damaged"));
            }
            let word = |o: usize| u64::from(u16::from_le_bytes([desc[o], desc[o + 1]]));
            let mut sectors = word(10);
            let mut left = if desc[3] & RECORDS != 0 {
                sectors * SEC
            } else {
                (word(6) + 1).saturating_sub(word(4))
            };
            if left > sectors * SEC {
                return Err(bad("a file is longer than its sectors"));
            }
            total += left;
            let mut from = 12;
            loop {
                for pair in desc[from..].chunks_exact(2) {
                    if sectors == 0 {
                        break;
                    }
                    let at = self.offset(pair[0], pair[1])?;
                    let n = left.min(SEC);
                    if n > 0 {
                        push_run(&mut runs, Some(at), n);
                    }
                    left -= n;
                    sectors -= 1;
                }
                next = (desc[0], desc[1]);
                if sectors == 0 {
                    break;
                }
                if next == (0, 0) || !seen.insert(next) {
                    return Err(bad("the descriptor chain ends early"));
                }
                desc = self.sector(next)?;
                from = 2;
            }
        }
        Ok((runs, total))
    }
}

/// The bitmap sector, when the disk has `per_track` sectors to a track.
fn bitmap<R: Read + Seek>(d: &mut Disk<'_, R>, per_track: u64) -> Option<Vec<u8>> {
    let map = d.read((20 * per_track + 1) * SEC, SEC as usize).ok()?;
    let (tracks, sides) = (u64::from(map[6]), 1 + u64::from(map[9] >> 7));
    let ok = map[0] == 0xFF
        && map[1] == 0
        && map[9] & 0x7F == map[6]
        && u64::from(map[7]) == per_track
        && (21..=0x7F).contains(&tracks)
        && tracks * sides * per_track * SEC == d.len;
    ok.then_some(map)
}

fn parse<R: Read + Seek>(d: &mut Disk<'_, R>) -> Result<Catalog, FilesystemError> {
    let map = (16..=19)
        .find_map(|n| bitmap(d, n))
        .ok_or_else(|| bad("no Sedoric bitmap on track 20"))?;
    let total = d.len;
    let mut v = Volume {
        tracks: u64::from(map[6]),
        per_track: u64::from(map[7]),
        disk: d,
    };
    let system = v.sector((20, 1))?;
    let mut nodes = Vec::new();
    let mut seen = HashSet::new();
    let mut next = (20, 4);
    while next != (0, 0) {
        if !seen.insert(next) {
            return Err(bad("the Sedoric directory loops"));
        }
        let dir = v.sector(next)?;
        for e in dir[16..].chunks_exact(16).filter(|e| e[0] != 0) {
            if e[15] & 0x40 == 0 {
                return Err(bad("a Sedoric directory entry is damaged"));
            }
            let data = v.file((e[12], e[13]));
            nodes.push(Node::file(dotted(&e[..9], &e[9..12]), data));
        }
        next = (dir[0], dir[1]);
    }
    let free = u64::from(u16::from_le_bytes([map[2], map[3]])) * SEC;
    Ok(Catalog {
        label: plain_label(&system[9..30]),
        total,
        used: total.saturating_sub(free),
        meta_end: (20 * v.per_track + 17).min(21 * v.per_track) * SEC,
        nodes,
        ..Catalog::default()
    })
}

/// Whether track 20 holds a Sedoric bitmap that matches the image's size.
pub fn looks_like_sedoric<R: Read + Seek>(reader: &mut R, offset: u64) -> bool {
    probe(reader, offset, parse)
}

pub fn open<R: Read + Seek>(
    reader: R,
    offset: u64,
) -> Result<CatalogFilesystem<R>, FilesystemError> {
    CatalogFilesystem::open_with(reader, offset, "Sedoric", parse)
}

#[cfg(test)]
mod tests {
    use super::*;
    use crate::catalog::testing::{expect, files, fixture, text};
    use disk_core::filesystem::Filesystem as _;
    use std::io::Cursor;

    #[test]
    fn long_merged_and_record_files_read() {
        let img = fixture("oric/sedoric.img.zst");
        assert!(looks_like_sedoric(&mut Cursor::new(&img), 0));
        let mut fs = open(Cursor::new(img), 0).unwrap();
        assert_eq!(fs.volume_label(), Some("RBSEDORIC"));
        let merged = [text("part1", 300), text("part2", 700)].concat();
        let want = [
            ("/LONG.TXT", text("long", 130 * 256 + 5)),
            ("/MERGED.COM", merged),
            ("/RECORDS.SEQ", text("seq", 512)),
        ];
        expect(&mut fs, &want);
    }

    #[test]
    fn a_descriptor_loop_is_an_error() {
        let mut img = fixture("oric/sedoric.img.zst");
        // LONG/TXT: point its first descriptor's link back at itself.
        let dir = (20 * 17 + 3) * 256 + 32;
        let (t, s) = (img[dir + 12], img[dir + 13]);
        let at =
            ((usize::from(t >> 7) * 42 + usize::from(t & 0x7F)) * 17 + usize::from(s) - 1) * 256;
        img[at] = t;
        img[at + 1] = s;
        let mut fs = open(Cursor::new(img), 0).unwrap();
        assert!(files(&mut fs)[0].1.is_err());
    }
}
