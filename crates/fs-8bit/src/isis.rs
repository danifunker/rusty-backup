//! Intel ISIS-II disks from the MDS / Intellec development systems: read.
//!
//! 77 tracks of 26 (single density) or 52 (double density) sectors of 128 bytes, numbered from 1. An address is
//! a sector and a track byte.
//!
//! - A file starts at a link block: the previous and next link blocks, then 62 addresses of data sectors.
//!   An address of 0, 0 is a sector never written.
//! - `ISIS.DIR` has its link block at track 1 sector 1. An entry is 16 bytes: status (0 in use, 7Fh never used,
//!   FFh deleted), 6-byte name, 3-byte extension, attributes, bytes in the last sector, sectors, link block.
//! - The disk's name is at the start of `ISIS.LAB`.

use std::io::{Read, Seek};

use disk_core::filesystem::FilesystemError;

use crate::catalog::{
    bad, dotted, plain_label, probe, push_run, Catalog, CatalogFilesystem, Disk, Node, Run,
};

const TRACKS: u64 = 77;
const SECTOR: u64 = 128;
const ENTRY: usize = 16;
const LINKS: usize = 62;
const DIR_LINK: (u8, u8) = (1, 1);
const NEVER_USED: u8 = 0x7F;

struct Isis<'d, 'a, R> {
    d: &'d mut Disk<'a, R>,
    per_track: u64,
}

impl<R: Read + Seek> Isis<'_, '_, R> {
    fn place(&self, (sector, track): (u8, u8)) -> Result<u64, FilesystemError> {
        let (sector, track) = (u64::from(sector), u64::from(track));
        if sector == 0 || sector > self.per_track || track >= TRACKS {
            return Err(bad(format!("track {track} sector {sector} does not exist")));
        }
        Ok((track * self.per_track + sector - 1) * SECTOR)
    }

    /// The data sectors reached from a link block, exactly `count` of them, and how many link blocks.
    fn runs(&mut self, link: (u8, u8), count: u64) -> Result<(Vec<Run>, u64), FilesystemError> {
        let (mut runs, mut have, mut links, mut next) = (Vec::new(), 0, 0, link);
        while have < count {
            let raw = self.d.read(self.place(next)?, SECTOR as usize)?;
            links += 1;
            for i in (0..LINKS).take((count - have) as usize) {
                let at = (raw[4 + i * 2], raw[5 + i * 2]);
                let at = if at == (0, 0) {
                    None
                } else {
                    Some(self.place(at)?)
                };
                push_run(&mut runs, at, SECTOR);
                have += 1;
            }
            next = (raw[2], raw[3]);
        }
        Ok((runs, links))
    }

    fn data(&mut self, e: &[u8]) -> Result<(Vec<Run>, u64, u64), FilesystemError> {
        let count = u64::from(u16::from_le_bytes([e[12], e[13]]));
        let last = u64::from(e[11]);
        if count > TRACKS * self.per_track || last > SECTOR {
            return Err(bad("the size is impossible"));
        }
        let (runs, links) = self.runs((e[14], e[15]), count)?;
        let size = if count == 0 {
            0
        } else {
            (count - 1) * SECTOR + last
        };
        Ok((runs, size, count + links))
    }
}

fn parse<R: Read + Seek>(d: &mut Disk<'_, R>) -> Result<Catalog, FilesystemError> {
    let per_track = match d.len {
        256_256 => 26,
        512_512 => 52,
        _ => return Err(bad("not an ISIS-II disk size")),
    };
    let total = d.len;
    let mut disk = Isis { d, per_track };
    let first = disk.place(DIR_LINK)? + SECTOR;
    let own = disk.d.read(first, ENTRY)?;
    if own[..10] != *b"\0ISIS\0\0DIR" || (own[14], own[15]) != DIR_LINK {
        return Err(bad("no ISIS-II directory"));
    }
    let (dir, _, _) = disk.data(&own)?;
    let mut catalog = Catalog {
        total,
        meta_end: (per_track * 2) * SECTOR,
        ..Catalog::default()
    };
    'all: for run in dir {
        let Some(at) = run.at else { continue };
        let raw = disk.d.read(at, run.len as usize)?;
        for e in raw.chunks_exact(ENTRY) {
            match e[0] {
                NEVER_USED => break 'all,
                0 => {}
                _ => continue,
            }
            let end = |b: &[u8]| b.iter().position(|&c| c == 0).unwrap_or(b.len());
            let (stem, ext) = (&e[1..7], &e[7..10]);
            let name = dotted(&stem[..end(stem)], &ext[..end(ext)]);
            let found = disk.data(e).map(|(runs, size, blocks)| {
                catalog.used += blocks * SECTOR;
                (runs, size)
            });
            if name == "ISIS.LAB" {
                let at = found
                    .as_ref()
                    .ok()
                    .and_then(|f| f.0.first().and_then(|r| r.at));
                if let Some(at) = at {
                    catalog.label = plain_label(&disk.d.read(at, 9)?);
                }
            }
            catalog.nodes.push(Node::file(name, found));
        }
    }
    Ok(catalog)
}

pub fn looks_like_isis<R: Read + Seek>(reader: &mut R, offset: u64) -> bool {
    probe(reader, offset, parse)
}

pub fn open<R: Read + Seek>(
    reader: R,
    offset: u64,
) -> Result<CatalogFilesystem<R>, FilesystemError> {
    CatalogFilesystem::open_with(reader, offset, "ISIS-II", parse)
}

#[cfg(test)]
mod tests {
    use super::*;
    use crate::catalog::testing::{files, fixture, text};
    use std::io::Cursor;

    #[test]
    fn both_densities_read() {
        for name in ["isis/sd.img.zst", "isis/dd.img.zst"] {
            let img = fixture(name);
            assert!(looks_like_isis(&mut Cursor::new(&img), 0), "{name}");
            let got = files(&mut open(Cursor::new(img), 0).unwrap());
            for (path, want) in [
                ("/SMALL.BIN", text("small", 900)),
                ("/BIG.BIN", text("big", 30_000)),
                // One byte into a sector of its own.
                ("/E1.BIN", text("big", 25_601)),
            ] {
                let found = got.iter().find(|f| f.0 == path).unwrap();
                assert!(found.1.as_ref().unwrap() == &want, "{name}{path}");
            }
            assert_eq!(got.len(), 7);
        }
    }
}
