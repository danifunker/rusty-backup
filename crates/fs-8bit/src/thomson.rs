//! Thomson TO / MO disks (`.fd`): read.
//!
//! From the layout MAME's imgtool documents. 16 sectors a track of 256 bytes (double density, 255 of them used)
//! or 128, and each side is a volume of its own; the image has all of side 0 first. Track 20 holds:
//!
//! - Sector 1: the disk's name. Sector 2: the allocation table, whose entry `i + 1` is for block `i`:
//!   FFh free, FEh reserved, C1h-C8h the last block with that many sectors used, else the next block.
//! - Sectors 3-16: 32-byte entries of name (8), extension (3), type, format, first block, bytes in the last
//!   sector (big-endian), comment (8) and date.
//!
//! A block is 8 sectors, two to a track.

use std::io::{Read, Seek};

use disk_core::filesystem::FilesystemError;

use crate::catalog::{
    bad, date, dotted, plain_label, probe, push_run, Catalog, CatalogFilesystem, Disk, Node, Run,
};

const PER_TRACK: u64 = 16;
const DIR_TRACK: u64 = 20;
const PER_BLOCK: u64 = 8;

struct Side {
    base: u64,
    sector: u64,
    /// Bytes of each sector that hold data.
    used: u64,
    blocks: usize,
}

fn chain(side: &Side, fat: &[u8], e: &[u8]) -> Result<(Vec<Run>, u64), FilesystemError> {
    let (mut runs, mut size) = (Vec::new(), 0);
    let mut block = e[13];
    let last = u64::from(u16::from_be_bytes([e[14], e[15]]));
    for _ in 0..side.blocks {
        let next = *fat[1..=side.blocks]
            .get(usize::from(block))
            .ok_or_else(|| bad("a block number is off the disk"))?;
        let sectors = match next {
            0xC1..=0xC8 => u64::from(next - 0xC0),
            0xC9..=0xFF | 0xC0 => return Err(bad("the block chain leads to a free block")),
            _ => PER_BLOCK,
        };
        let first = side.base + u64::from(block) * PER_BLOCK * side.sector;
        for s in 0..sectors {
            push_run(&mut runs, Some(first + s * side.sector), side.used);
        }
        size += sectors * side.used;
        if next > 0xC0 {
            if last > side.used {
                return Err(bad("the last sector's length is impossible"));
            }
            return Ok((runs, size - side.used + last));
        }
        block = next;
    }
    Err(bad("the block chain is a loop"))
}

/// One side's files, or an error when the side is not a Thomson volume.
fn parse_side<R: Read + Seek>(
    d: &mut Disk<'_, R>,
    side: &Side,
) -> Result<(Option<String>, Vec<Node>, u64), FilesystemError> {
    let dir = side.base + DIR_TRACK * PER_TRACK * side.sector;
    let raw = d.read(dir, (PER_TRACK * side.sector) as usize)?;
    let sector = |n: usize| &raw[(n - 1) * side.sector as usize..n * side.sector as usize];
    let fat = sector(2);
    let entries = &fat[1..=side.blocks.min(fat.len() - 1)];
    let own = DIR_TRACK as usize * 2;
    let known = |&v: &u8| usize::from(v) < side.blocks || (0xC1..=0xC8).contains(&v) || v >= 0xFB;
    let reserved = |v: u8| (0xFB..=0xFE).contains(&v);
    if fat[0] != 0
        || entries.len() < side.blocks
        || !entries.iter().all(known)
        || !reserved(entries[own])
        || !reserved(entries[own + 1])
    {
        return Err(bad("no Thomson allocation table"));
    }
    let used = entries.iter().filter(|&&v| v != 0xFF).count() as u64;
    let mut nodes = Vec::new();
    'all: for n in 3..=PER_TRACK as usize {
        for e in sector(n)[..].chunks_exact(32) {
            match e[0] {
                0xFF => break 'all,
                0 => continue,
                _ => {}
            }
            if !e[..11].iter().all(|b| (0x20..0x7F).contains(b)) || e[11] > 3 {
                return Err(bad("a Thomson directory entry has no name"));
            }
            let mut node = Node::file(dotted(&e[..8], &e[8..11]), chain(side, fat, e));
            let year = u32::from(e[26]);
            let year = if year < 70 { 2000 + year } else { 1900 + year };
            node.modified = date(year, e[25].into(), e[24].into(), 0, 0, 0);
            nodes.push(node);
        }
    }
    let label = plain_label(&sector(1)[..8]);
    Ok((label, nodes, used * PER_BLOCK * side.sector))
}

/// Whether a side's directory track is one repeated byte, as formatting or a missing side leaves it.
fn is_blank<R: Read + Seek>(d: &mut Disk<'_, R>, side: &Side) -> bool {
    let at = side.base + DIR_TRACK * PER_TRACK * side.sector;
    d.read(at, (PER_TRACK * side.sector) as usize)
        .is_ok_and(|raw| raw.iter().all(|&b| b == raw[0]))
}

fn parse<R: Read + Seek>(d: &mut Disk<'_, R>) -> Result<Catalog, FilesystemError> {
    // (sector size, tracks, sides); 327680 bytes is either of two disks.
    let shapes: &[(u64, u64, u64)] = match d.len {
        81_920 => &[(128, 40, 1)],
        163_840 => &[(256, 40, 1), (128, 40, 2)],
        327_680 => &[(256, 40, 2), (256, 80, 1)],
        655_360 => &[(256, 80, 2)],
        _ => return Err(bad("not a Thomson disk size")),
    };
    let mut best: Option<(usize, Catalog)> = None;
    for &(sector, tracks, sides) in shapes {
        let side = |n: u64| Side {
            base: n * tracks * PER_TRACK * sector,
            sector,
            used: if sector == 256 { 255 } else { sector },
            // The table has one byte for each block and one for itself.
            blocks: (tracks * 2).min(sector - 1) as usize,
        };
        let Ok((label, mut nodes, used)) = parse_side(d, &side(0)) else {
            continue;
        };
        let mut catalog = Catalog {
            label,
            total: d.len,
            used,
            nodes: Vec::new(),
            ..Catalog::default()
        };
        let mut faults = nodes.iter().filter(|n| n.fault.is_some()).count();
        let second = (sides == 2).then(|| parse_side(d, &side(1)));
        if let Some(Ok((_, back, used))) = second {
            faults += back.iter().filter(|n| n.fault.is_some()).count();
            // Two volumes in one image: the back one gets a folder.
            let folder = nodes.len();
            nodes.push(Node {
                name: "SIDE 1".into(),
                is_dir: true,
                ..Node::default()
            });
            nodes.extend(back.into_iter().map(|n| Node {
                parent: Some(folder),
                ..n
            }));
            catalog.used += used;
        } else if let Some(Err(why)) = second {
            if !is_blank(d, &side(1)) {
                nodes.push(Node::file("SIDE 1".into(), Err(why)));
            }
        }
        catalog.nodes = nodes;
        if best.as_ref().map_or(true, |(b, _)| faults < *b) {
            best = Some((faults, catalog));
        }
    }
    let best = best.map(|b| b.1);
    best.ok_or_else(|| bad("no Thomson volume"))
}

pub fn looks_like_thomson<R: Read + Seek>(reader: &mut R, offset: u64) -> bool {
    probe(reader, offset, parse)
}

pub fn open<R: Read + Seek>(
    reader: R,
    offset: u64,
) -> Result<CatalogFilesystem<R>, FilesystemError> {
    CatalogFilesystem::open_with(reader, offset, "Thomson DOS", parse)
}

#[cfg(test)]
mod tests {
    use super::*;
    use crate::catalog::testing::{expect, files, fixture, text};
    use disk_core::filesystem::Filesystem;
    use std::io::Cursor;

    #[test]
    fn both_sides_and_densities_read() {
        let img = fixture("thomson/dd.fd.zst");
        assert!(looks_like_thomson(&mut Cursor::new(&img), 0));
        let mut fs = open(Cursor::new(img), 0).unwrap();
        assert_eq!(fs.volume_label(), Some("RBTHOM"));
        let want = [
            ("/AUTO.BAT", text("auto", 90)),
            ("/BIG.BIN", text("big", 40_000)),
            ("/SIDE 1/BACK.DAT", text("back", 5000)),
        ];
        expect(&mut fs, &want);
        let mut fs = open(Cursor::new(fixture("thomson/sd.fd.zst")), 0).unwrap();
        expect(&mut fs, &[("/SMALL.BAS", text("small", 3000))]);
        // Written by MAME's imgtool, not by our generator.
        let mut fs = open(Cursor::new(fixture("thomson/imgtool.fd.zst")), 0).unwrap();
        let want = [
            ("/SMALL.BIN", text("small", 900)),
            ("/BIG.BIN", text("big", 30_000)),
            ("/EXACT.BIN", text("exact", 2048)),
            ("/ONE.BIN", text("one", 1)),
        ];
        expect(&mut fs, &want);
    }

    #[test]
    fn a_damaged_second_side_is_shown_and_a_blank_one_is_not() {
        let mut img = fixture("thomson/dd.fd.zst");
        let half = img.len() / 2;
        let table = half + (20 * 16 + 1) * 256;
        img[table] = 0x55;
        let mut fs = open(Cursor::new(img.clone()), 0).unwrap();
        let got = files(&mut fs);
        assert!(got.iter().any(|(p, data)| p == "/SIDE 1" && data.is_err()));
        assert_eq!(got.len(), 3);
        img[half..].fill(0xE5);
        assert_eq!(files(&mut open(Cursor::new(img), 0).unwrap()).len(), 2);
    }
}
