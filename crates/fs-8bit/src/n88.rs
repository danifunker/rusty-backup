//! NEC N88-BASIC disks (PC-8801, PC-9801): read.
//!
//! Flat 256-byte sectors in cylinder, side, sector order, as a `.d88` unpacks. One directory track:
//!
//! | Disk | Tracks x sectors | Directory track | Sectors a cluster | Directory, then 3 tables |
//! |---|---|---|---|---|
//! | 2D | 80 x 16 | 37 | 8 | 1-12, 14-16 |
//! | 2DD | 160 x 16 | 80 | 16 | 1-12, 14-16 |
//! | 2HD | 154 x 26 | 70 | 26 | 1-22, 24-26 |
//!
//! - Clusters run along the tracks from 0. A table byte is the next cluster, `C0h + n` for a last
//!   cluster with `n` sectors used, FEh reserved or FFh free. The three tables are copies.
//! - A 16-byte entry: name 6 + 3, attributes, first cluster. A first byte of 00h is a deleted file and
//!   FFh ends the directory.
//! - No length in bytes is stored, so files come out in whole sectors.
//!
//! A 2HD disk's first track is single density with 128-byte sectors, so its image is 3328 bytes shorter
//! than the table says and every later track moves down by that.
//!
//! The 2D row has two independent descriptions behind it; the other two have one.

use std::io::{Read, Seek};

use disk_core::filesystem::FilesystemError;

use crate::catalog::{bad, dotted, probe, push_run, Catalog, CatalogFilesystem, Disk, Node, Run};

const SEC: u64 = 256;
const LAST: u8 = 0xC0;
const RESERVED: u8 = 0xFE;
const FREE: u8 = 0xFF;
/// What a 2HD disk's first track lacks when it has 128-byte sectors.
const FM_SHORT: u64 = 26 * 128;

struct Shape {
    tracks: u64,
    per_track: u64,
    dir_track: u64,
    cluster: u64,
    dir_sectors: u64,
}

const SHAPES: [Shape; 3] = [
    Shape {
        tracks: 80,
        per_track: 16,
        dir_track: 37,
        cluster: 8,
        dir_sectors: 12,
    },
    Shape {
        tracks: 160,
        per_track: 16,
        dir_track: 80,
        cluster: 16,
        dir_sectors: 12,
    },
    Shape {
        tracks: 154,
        per_track: 26,
        dir_track: 70,
        cluster: 26,
        dir_sectors: 22,
    },
];

fn chain(
    table: &[u8],
    first: u8,
    cluster: u64,
    skew: u64,
) -> Result<(Vec<Run>, u64), FilesystemError> {
    let (mut runs, mut size, mut at) = (Vec::new(), 0, first);
    for _ in 0..=table.len() {
        let next = *table
            .get(usize::from(at))
            .ok_or_else(|| bad(format!("cluster {at} does not exist")))?;
        let last = usize::from(next) >= table.len();
        if next >= RESERVED {
            return Err(bad("the cluster chain runs into a free cluster"));
        }
        let sectors = if last {
            u64::from(next.wrapping_sub(LAST))
        } else {
            cluster
        };
        let start = (u64::from(at) * cluster * SEC)
            .checked_sub(skew)
            .ok_or_else(|| bad("a file starts on the boot track"))?;
        push_run(&mut runs, Some(start), sectors * SEC);
        size += sectors * SEC;
        if last {
            return Ok((runs, size));
        }
        at = next;
    }
    Err(bad("the cluster chain loops"))
}

fn parse<R: Read + Seek>(d: &mut Disk<'_, R>) -> Result<Catalog, FilesystemError> {
    let full = |s: &Shape| s.tracks * s.per_track * SEC;
    let (s, skew) = SHAPES
        .iter()
        .find_map(|s| match full(s).checked_sub(d.len)? {
            0 => Some((s, 0)),
            FM_SHORT if s.per_track == 26 => Some((s, FM_SHORT)),
            _ => None,
        })
        .ok_or_else(|| bad("not the size of an N88-BASIC disk"))?;
    let start = s.dir_track * s.per_track * SEC - skew;
    let raw = d.read(start, (s.per_track * SEC) as usize)?;
    let clusters = (s.tracks * s.per_track / s.cluster) as usize;
    let tables = &raw[(s.per_track as usize - 3) * 256..];
    let table = &tables[..clusters];
    let copies = tables.chunks_exact(256).all(|t| &t[..clusters] == table);
    let sane = |&b: &u8| {
        usize::from(b) < clusters || b >= RESERVED || (b > LAST && u64::from(b - LAST) <= s.cluster)
    };
    let own = (s.dir_track * s.per_track / s.cluster) as usize;
    let kept = (0..(s.per_track / s.cluster) as usize).all(|i| table[own + i] == RESERVED);
    if !copies || !kept || !table.iter().all(sane) {
        return Err(bad("no N88-BASIC allocation table"));
    }
    let mut nodes = Vec::new();
    for e in raw[..s.dir_sectors as usize * 256].chunks_exact(16) {
        match e[0] {
            0 => continue,
            FREE => break,
            c if c < 0x20 => return Err(bad("no N88-BASIC directory")),
            _ => {}
        }
        nodes.push(Node::file(
            dotted(&e[..6], &e[6..9]),
            chain(table, e[10], s.cluster, skew),
        ));
    }
    let free = table.iter().filter(|&&b| b == FREE).count() as u64;
    Ok(Catalog {
        label: None,
        total: d.len,
        used: (clusters as u64 - free) * s.cluster * SEC,
        meta_end: start + s.per_track * SEC,
        nodes,
        ..Catalog::default()
    })
}

/// Whether the directory track holds three equal, sane allocation tables.
pub fn looks_like_n88<R: Read + Seek>(reader: &mut R, offset: u64) -> bool {
    probe(reader, offset, parse)
}

pub fn open<R: Read + Seek>(
    reader: R,
    offset: u64,
) -> Result<CatalogFilesystem<R>, FilesystemError> {
    CatalogFilesystem::open_with(reader, offset, "N88-BASIC", parse)
}

#[cfg(test)]
mod tests {
    use super::*;
    use crate::catalog::testing::{expect, fixture, text};
    use std::io::Cursor;

    /// The sector data of a `.d88` whose tracks are all present and in order.
    fn unpack(d88: &[u8]) -> Vec<u8> {
        let (mut at, mut out) = (0x2B0, Vec::new());
        while at < d88.len() {
            let len = usize::from(u16::from_le_bytes([d88[at + 14], d88[at + 15]]));
            out.extend_from_slice(&d88[at + 16..at + 16 + len]);
            at += 16 + len;
        }
        out
    }

    #[test]
    fn a_2d_and_a_2hd_disk_read() {
        for (name, spc) in [("basic-2d", 8), ("basic-2hd", 26)] {
            let img = unpack(&fixture(&format!("n88/{name}.d88.zst")));
            assert!(looks_like_n88(&mut Cursor::new(&img), 0), "{name}");
            let mut fs = open(Cursor::new(img), 0).unwrap();
            // Lengths are whole sectors, the rest of the last one being zero.
            let mut hello = text("n88", 300);
            hello.resize(512, 0);
            let big = text("big", spc * 256 * 3 + 256 * 5);
            expect(&mut fs, &[("/HELLO.bas", hello), ("/BIG.dat", big)]);
        }
    }

    #[test]
    fn tables_that_differ_are_not_claimed() {
        let mut img = unpack(&fixture("n88/basic-2d.d88.zst"));
        img[(37 * 16 + 14) * 256 + 3] ^= 1;
        assert!(!looks_like_n88(&mut Cursor::new(&img), 0));
    }
}
