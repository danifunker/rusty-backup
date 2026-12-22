//! Opus Discovery disks for the ZX Spectrum (`.opd`, `.opu`): read.
//!
//! From the disassembled Shadow ROM. 18 sectors of 256 bytes; integers are little-endian:
//!
//! - Sector 0 starts with `JR +5`, then tracks, sectors a track, and flags (bits 6-7 sector size, bit 4 two
//!   sides). Logical blocks count from the sector after it.
//! - The catalogue is a file from logical block 0. Its 16-byte records are: bytes in the last block less one
//!   (low 12 bits), first block, last block, 10-byte name. The first describes the catalogue, with the disk's
//!   title for a name; one whose last block is FFFFh ends it and has the number of blocks.
//!
//! The ROM numbers all of side 0 before side 1, while images alternate the sides. Files keep the 7-byte
//! header SAVE puts first.

use std::io::{Read, Seek};

use disk_core::filesystem::FilesystemError;

use crate::catalog::{
    bad, dotted, plain_label, probe, push_run, Catalog, CatalogFilesystem, Disk, Node, Run,
};

const SECTOR: u64 = 256;
const RECORD: usize = 16;
const END: u64 = 0xFFFF;

fn le16(b: &[u8], o: usize) -> u64 {
    u64::from(u16::from_le_bytes([b[o], b[o + 1]]))
}

fn parse<R: Read + Seek>(d: &mut Disk<'_, R>) -> Result<Catalog, FilesystemError> {
    let boot = d.read(0, 5)?;
    let (tracks, sectors) = (u64::from(boot[2]), u64::from(boot[3]));
    let sides = if boot[4] & 0x10 == 0 { 1 } else { 2 };
    let total = tracks * sectors * sides;
    if boot[..2] != [0x18, 5] || boot[4] >> 6 != 1 || total < 2 || total * SECTOR != d.len {
        return Err(bad("no Opus Discovery boot sector"));
    }
    // Logical block to image offset: side 1's tracks are between side 0's.
    let place = |block: u64| {
        let sector = block + 1;
        let (track, in_track) = (sector / sectors, sector % sectors);
        let (side, track) = (track / tracks, track % tracks);
        ((track * sides + side) * sectors + in_track) * SECTOR
    };
    let first = d.read(place(0), SECTOR as usize)?;
    let dir_blocks = le16(&first, 4) + 1;
    if le16(&first, 2) != 0 || dir_blocks >= sectors {
        return Err(bad("the Opus catalogue has no entry for itself"));
    }
    let mut catalog = Catalog {
        label: plain_label(&first[6..16]),
        total: d.len,
        used: (1 + dir_blocks) * SECTOR,
        meta_end: (1 + dir_blocks) * SECTOR,
        nodes: Vec::new(),
        ..Catalog::default()
    };
    let raw = d.read(place(0), (dir_blocks * SECTOR) as usize)?;
    let mut next = dir_blocks;
    for r in raw.chunks_exact(RECORD).skip(1) {
        let (tail, start, end) = (le16(r, 0) & 0xFFF, le16(r, 2), le16(r, 4));
        if end == END {
            if start != total - 1 {
                return Err(bad("the Opus catalogue ends with the wrong disk size"));
            }
            return Ok(catalog);
        }
        // Records are kept in disk order and files are contiguous.
        if start < next || end < start || end >= total - 1 || tail >= SECTOR {
            return Err(bad("the Opus catalogue is out of order"));
        }
        next = end + 1;
        let mut runs: Vec<Run> = Vec::new();
        for block in start..=end {
            push_run(&mut runs, Some(place(block)), SECTOR);
        }
        let size = (end - start) * SECTOR + tail + 1;
        catalog.used += (end + 1 - start) * SECTOR;
        let name = dotted(&r[6..16], b"");
        catalog.nodes.push(Node::file(name, Ok((runs, size))));
    }
    Err(bad("the Opus catalogue has no end"))
}

pub fn looks_like_opus<R: Read + Seek>(reader: &mut R, offset: u64) -> bool {
    probe(reader, offset, parse)
}

pub fn open<R: Read + Seek>(
    reader: R,
    offset: u64,
) -> Result<CatalogFilesystem<R>, FilesystemError> {
    CatalogFilesystem::open_with(reader, offset, "Opus Discovery", parse)
}

#[cfg(test)]
mod tests {
    use super::*;
    use crate::catalog::testing::{expect, fixture, text};
    use disk_core::filesystem::Filesystem;
    use std::io::Cursor;

    #[test]
    fn one_and_two_sided_disks_read() {
        for name in ["spectrum/opus-ss.opd.zst", "spectrum/opus-ds.opd.zst"] {
            let img = fixture(name);
            assert!(looks_like_opus(&mut Cursor::new(&img), 0), "{name}");
            let mut fs = open(Cursor::new(img), 0).unwrap();
            assert_eq!(fs.volume_label(), Some("RBOPUS"));
            let want = [
                ("/first", text("first", 1000)),
                ("/huge", text("huge", 150_000)),
                ("/last", text("last", 256)),
            ];
            expect(&mut fs, &want);
        }
    }
}
