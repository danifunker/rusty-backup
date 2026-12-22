//! Sharp MZ-80B / MZ-700 / MZ-800 / MZ-2000 Disk BASIC floppies: read.
//!
//! 16 sectors of 256 bytes a track; a block is a sector and integers are little-endian. The controller's data
//! lines are inverted and even tracks are on the second head, so most dumps hold complemented bytes with each
//! pair of tracks swapped. All four combinations are tried.
//!
//! - Block 15: volume number, first block of the file area, blocks used, blocks in all, a bitmap.
//! - Blocks 16-23: 32-byte entries of type, 17-byte name ended by 0Dh, lock, size (14h), load and start
//!   addresses, first block (1Eh). Entry 0 is a header of type 80h.
//! - Types 1 OBJ, 2 and 5 BTX are contiguous. 3 BSD is a chain of blocks of 254 bytes and the next block.
//!   4 BRD starts at a list of 128 pointers to runs of 16 blocks, and its size counts 32-byte records.
//!
//! The MZ-80K's own format is a different one.

use std::io::{Read, Seek};

use disk_core::filesystem::FilesystemError;

use crate::catalog::{bad, dotted, probe, push_run, Catalog, CatalogFilesystem, Disk, Node, Run};

const BLOCK: u64 = 256;
const PER_TRACK: u64 = 16;
const INFO: u64 = 15;
const DIR: u64 = 16;
const DIR_BLOCKS: u64 = 8;
const ENTRY: usize = 32;

#[derive(Clone, Copy)]
struct Layout {
    inverted: bool,
    swapped: bool,
    blocks: u64,
}

impl Layout {
    fn place(self, block: u64) -> u64 {
        let track = block / PER_TRACK;
        let track = if self.swapped { track ^ 1 } else { track };
        (track * PER_TRACK + block % PER_TRACK) * BLOCK
    }

    fn read<R: Read + Seek>(
        self,
        d: &mut Disk<'_, R>,
        block: u64,
    ) -> Result<Vec<u8>, FilesystemError> {
        if block >= self.blocks {
            return Err(bad(format!("block {block} is off the disk")));
        }
        let mut raw = d.read(self.place(block), BLOCK as usize)?;
        if self.inverted {
            raw.iter_mut().for_each(|b| *b = !*b);
        }
        Ok(raw)
    }

    fn add(
        self,
        runs: &mut Vec<Run>,
        first: u64,
        count: u64,
        bytes: u64,
    ) -> Result<(), FilesystemError> {
        if first == 0 || first + count > self.blocks {
            return Err(bad(format!("block {first} is off the disk")));
        }
        for block in first..first + count {
            push_run(runs, Some(self.place(block)), bytes);
        }
        Ok(())
    }
}

fn le16(b: &[u8], o: usize) -> u64 {
    u64::from(u16::from_le_bytes([b[o], b[o + 1]]))
}

fn data<R: Read + Seek>(
    d: &mut Disk<'_, R>,
    layout: Layout,
    e: &[u8],
) -> Result<(Vec<Run>, u64), FilesystemError> {
    let (size, start) = (le16(e, 0x14), le16(e, 0x1E));
    let mut runs = Vec::new();
    match e[0] {
        3 => {
            let (mut next, mut have) = (start, 0);
            while have < size {
                if next == 0 {
                    return Err(bad("the block chain ends early"));
                }
                layout.add(&mut runs, next, 1, BLOCK - 2)?;
                next = le16(&layout.read(d, next)?, 254);
                have += BLOCK - 2;
            }
            Ok((runs, size))
        }
        4 => {
            let size = size * 32;
            let index = layout.read(d, start)?;
            let groups = size.div_ceil(16 * BLOCK) as usize;
            for p in index.chunks_exact(2).take(groups) {
                layout.add(&mut runs, le16(p, 0), 16, BLOCK)?;
            }
            Ok((runs, size))
        }
        _ => {
            layout.add(&mut runs, start, size.div_ceil(BLOCK), BLOCK)?;
            Ok((runs, size))
        }
    }
}

fn parse_as<R: Read + Seek>(
    d: &mut Disk<'_, R>,
    layout: Layout,
) -> Result<Catalog, FilesystemError> {
    let info = layout.read(d, INFO)?;
    let (area, used, total) = (u64::from(info[1]), le16(&info, 2), le16(&info, 4));
    // Tools disagree on whether the total counts block 0.
    let sized = total == layout.blocks || total + 1 == layout.blocks;
    if !(DIR + DIR_BLOCKS..=0x40).contains(&area) || !sized || used > total {
        return Err(bad("no Sharp MZ volume information"));
    }
    let mut nodes = Vec::new();
    for b in 0..DIR_BLOCKS {
        let raw = layout.read(d, DIR + b)?;
        if b == 0 && raw[0] != 0x80 {
            return Err(bad("no Sharp MZ directory"));
        }
        for e in raw.chunks_exact(ENTRY).skip(usize::from(b == 0)) {
            let kind = match e[0] {
                0 => continue,
                1 => "OBJ",
                2 | 5 => "BTX",
                3 => "BSD",
                4 => "BRD",
                other => return Err(bad(format!("file type {other} is not known"))),
            };
            let end = e[1..18].iter().position(|&b| b == 0x0D);
            let end = end.ok_or_else(|| bad("a Sharp MZ name has no end"))?;
            let name = dotted(&e[1..1 + end], kind.as_bytes());
            nodes.push(Node::file(name, data(d, layout, e)));
        }
    }
    Ok(Catalog {
        label: None,
        total: d.len,
        used: used * BLOCK,
        // Swapped tracks put the directory's end one track later.
        meta_end: (area.div_ceil(PER_TRACK) + 1) * PER_TRACK * BLOCK,
        nodes,
        invert: layout.inverted,
    })
}

fn parse<R: Read + Seek>(d: &mut Disk<'_, R>) -> Result<Catalog, FilesystemError> {
    if !matches!(d.len, 286_720 | 327_680 | 655_360) {
        return Err(bad("not a Sharp MZ disk size"));
    }
    for (inverted, swapped) in [(true, true), (false, false), (true, false), (false, true)] {
        let layout = Layout {
            inverted,
            swapped,
            blocks: d.len / BLOCK,
        };
        if let Ok(catalog) = parse_as(d, layout) {
            return Ok(catalog);
        }
    }
    Err(bad("no Sharp MZ volume"))
}

pub fn looks_like_sharpmz<R: Read + Seek>(reader: &mut R, offset: u64) -> bool {
    probe(reader, offset, parse)
}

pub fn open<R: Read + Seek>(
    reader: R,
    offset: u64,
) -> Result<CatalogFilesystem<R>, FilesystemError> {
    CatalogFilesystem::open_with(reader, offset, "Sharp MZ", parse)
}

#[cfg(test)]
mod tests {
    use super::*;
    use crate::catalog::testing::{expect, fixture, text};
    use std::io::Cursor;

    #[test]
    fn raw_and_corrected_dumps_read() {
        let raw = fixture("sharp/mz.img.zst");
        // The same disk as a tool that undoes the inversion and the head order would write it.
        let mut fixed = Vec::new();
        for pair in raw.chunks_exact(8192) {
            fixed.extend(pair[4096..].iter().chain(&pair[..4096]).map(|b| !b));
        }
        for img in [raw, fixed] {
            assert!(looks_like_sharpmz(&mut Cursor::new(&img), 0));
            let mut fs = open(Cursor::new(img), 0).unwrap();
            let want = [
                ("/MONITOR.OBJ", text("mon", 5000)),
                ("/GAME ONE.BTX", text("game", 4097)),
                ("/NOTES.BSD", text("notes", 1000)),
                ("/RECORDS.BRD", text("rec", 6400)),
            ];
            expect(&mut fs, &want);
        }
    }
}
