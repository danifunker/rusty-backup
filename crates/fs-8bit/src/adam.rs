//! Coleco Adam EOS disks and data packs: read.
//!
//! From the Coleco ADAM Technical Reference Manual, chapter 3. Blocks are 1 KiB, integers little-endian:
//!
//! - Block 0 boots. The directory starts at block 1, 39 entries of 26 bytes a block.
//! - Entry: 12-byte name (the last letter is a type, then 03h), attribute, first block (4 bytes), blocks
//!   allocated, blocks used, bytes in the last block, date. Files are contiguous.
//! - Entry 0 is the volume: directory length in the attribute's low 7 bits, a 55 AA 00 FF mark where a file
//!   has its first block, and the volume size. `BLOCKS LEFT` (attribute bit 0) ends the list.
//!
//! A data pack image (`.ddp`) is in block order. A disk image (`.dsk`) keeps the drive's 5:1 sector skew, so
//! the second half of each block is elsewhere. The directory's own entries tell which of the two it is.

use std::io::{Read, Seek};

use disk_core::filesystem::FilesystemError;

use crate::catalog::{
    bad, date, plain_label, probe, push_run, Catalog, CatalogFilesystem, Disk, Node, Run,
};

const BLOCK: u64 = 1024;
const HALF: u64 = 512;
const ENTRY: usize = 26;
const PER_BLOCK: usize = 39;
const MARK: [u8; 4] = [0x55, 0xAA, 0x00, 0xFF];
const NOT_A_FILE: u8 = 0x01;
const DELETED: u8 = 0x04;

/// Where 512-byte half `half` of the volume is in the image.
fn place(half: u64, skewed: bool) -> u64 {
    let sector = if skewed {
        half ^ ((half & 1) << 2)
    } else {
        half
    };
    sector * HALF
}

fn block<R: Read + Seek>(
    d: &mut Disk<'_, R>,
    n: u64,
    skewed: bool,
) -> Result<Vec<u8>, FilesystemError> {
    let mut out = d.read(place(n * 2, skewed), HALF as usize)?;
    out.extend(d.read(place(n * 2 + 1, skewed), HALF as usize)?);
    Ok(out)
}

fn le16(b: &[u8], o: usize) -> u64 {
    u64::from(u16::from_le_bytes([b[o], b[o + 1]]))
}

fn name_of(e: &[u8]) -> Option<String> {
    let end = e[..12].iter().position(|&b| b == 3)?;
    plain_label(&e[..end])
}

/// Read the directory one way; the count is how many entries make sense, for choosing between two.
fn parse_as<R: Read + Seek>(d: &mut Disk<'_, R>, skewed: bool) -> Result<Catalog, FilesystemError> {
    let first = block(d, 1, skewed)?;
    if first[13..17] != MARK || !first[ENTRY..].starts_with(b"BOOT\x03") {
        return Err(bad("no Adam EOS directory"));
    }
    let blocks = u64::from(u32::from_le_bytes([
        first[17], first[18], first[19], first[20],
    ]));
    let dir_blocks = u64::from(first[12] & 0x7F);
    if dir_blocks == 0 || dir_blocks >= blocks || blocks * BLOCK > d.len {
        return Err(bad("the Adam volume entry does not fit the image"));
    }
    let mut catalog = Catalog {
        label: plain_label(first[..12].split(|&b| b == 3).next().unwrap_or(&[])),
        total: blocks * BLOCK,
        used: (1 + dir_blocks) * BLOCK,
        meta_end: ((1 + dir_blocks) * BLOCK).next_multiple_of(4 * BLOCK),
        nodes: Vec::new(),
        ..Catalog::default()
    };
    for b in 0..dir_blocks {
        let raw = block(d, 1 + b, skewed)?;
        let skip = if b == 0 { 1 } else { 0 };
        for e in raw.chunks_exact(ENTRY).take(PER_BLOCK).skip(skip) {
            let attr = e[12];
            if attr & NOT_A_FILE != 0 {
                return Ok(catalog);
            }
            let start = u64::from(u32::from_le_bytes([e[13], e[14], e[15], e[16]]));
            let (alloc, used, last) = (le16(e, 17), le16(e, 19), le16(e, 21));
            let name = name_of(e).ok_or_else(|| bad("an Adam entry has no name"))?;
            if start + alloc > blocks || used > alloc || last > BLOCK {
                return Err(bad(format!("{name} is outside the volume")));
            }
            // BOOT and DIRECTORY describe the areas already counted.
            if attr & DELETED != 0 || start <= dir_blocks {
                continue;
            }
            let mut runs: Vec<Run> = Vec::new();
            for half in start * 2..(start + used) * 2 {
                push_run(&mut runs, Some(place(half, skewed)), HALF);
            }
            let size = if used == 0 {
                0
            } else {
                (used - 1) * BLOCK + last
            };
            catalog.used += alloc * BLOCK;
            let mut node = Node::file(name, Ok((runs, size)));
            node.modified = date(1900 + u32::from(e[23]), e[24].into(), e[25].into(), 0, 0, 0);
            catalog.nodes.push(node);
        }
    }
    Err(bad("the Adam directory has no end"))
}

fn parse<R: Read + Seek>(d: &mut Disk<'_, R>) -> Result<Catalog, FilesystemError> {
    // CP/M disks can carry a decoy directory; their boot block starts with this jump.
    if d.read(0, 8)? == [0x18, 0x01, 0xE5, 0x3E, 0xC9, 0x32, 0x66, 0x00] {
        return Err(bad("an Adam CP/M disk"));
    }
    // A directory short enough to end in its first half reads both ways: a data pack is 256 KiB.
    let pack = d.len == 256 * BLOCK;
    parse_as(d, !pack).or_else(|_| parse_as(d, pack))
}

pub fn looks_like_adam<R: Read + Seek>(reader: &mut R, offset: u64) -> bool {
    probe(reader, offset, parse)
}

pub fn open<R: Read + Seek>(
    reader: R,
    offset: u64,
) -> Result<CatalogFilesystem<R>, FilesystemError> {
    CatalogFilesystem::open_with(reader, offset, "Adam EOS", parse)
}

#[cfg(test)]
mod tests {
    use super::*;
    use crate::catalog::testing::{expect, fixture, text};
    use disk_core::filesystem::Filesystem;
    use std::io::Cursor;

    #[test]
    fn both_image_orders_read() {
        for name in ["adam/eos.dsk.zst", "adam/eos.ddp.zst"] {
            let img = fixture(name);
            assert!(looks_like_adam(&mut Cursor::new(&img), 0), "{name}");
            let mut fs = open(Cursor::new(img), 0).unwrap();
            assert_eq!(fs.volume_label(), Some("RBADAM"));
            let mut want: Vec<(String, Vec<u8>)> = (0..24)
                .map(|i| (format!("/FILE{i}A"), text("f", 100 + i * 200)))
                .collect();
            want.push(("/BIGH".into(), text("big", 20_480)));
            want.push(("/NILA".into(), Vec::new()));
            let want: Vec<_> = want.iter().map(|(p, d)| (&p[..], d.clone())).collect();
            expect(&mut fs, &want);
        }
    }
}
