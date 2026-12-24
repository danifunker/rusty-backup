//! SAM Coupe SAMDOS / MasterDOS disks, and the +D / DISCiPLE disks they grew from: read.
//!
//! 80 tracks, 2 sides, 10 sectors of 512 bytes. A track number has bit 7 set for side 1. Images come
//! in two orders: sides alternating (`.mgt`) or side after side (`.img`, `.sad`); the sector chains
//! tell which, and when both can be followed, the file headers that repeat what the entry says do. From the SAM Coupe Technical Manual and the MasterDOS notes:
//!
//! - The directory is tracks 0-3 of side 0, two 256-byte entries a sector. MasterDOS can add tracks
//!   (count at 255 of entry 0), skipping the boot sector at track 4 sector 1.
//! - An entry: type (0 erased, bit 7 hidden, bit 6 protected), 10-byte name, sector count
//!   (big-endian), first track and sector, a 195-byte map of its sectors, then details by type.
//! - A data sector is 510 bytes and the next track and sector; `0, 0` ends the chain.
//! - SAM files start with a 9-byte header, repeated in the entry, which the reader takes off:
//!   length = pages of 16 KiB (239) plus a remainder (240). ZX types 1-4 keep the length at 212.
//! - A MasterDOS directory is an entry of type 21 with a code at 250; its files repeat it at 254.

use std::io::{Read, Seek};

use disk_core::filesystem::FilesystemError;

use crate::catalog::{
    bad, dotted, plain_label, probe, push_run, Catalog, CatalogFilesystem, Disk, Node, Run,
};

const SEC: u64 = 512;
const DISK: u64 = 80 * 2 * 10 * SEC;
const HEADER: u64 = 9;
const DIR: u8 = 21;

#[derive(Clone, Copy)]
enum Order {
    Alternating,
    SideAfterSide,
}

fn offset(order: Order, track: u8, sector: u8) -> Result<u64, FilesystemError> {
    let (cyl, side) = (u64::from(track & 0x7F), u64::from(track >> 7));
    if cyl >= 80 || !(1..=10).contains(&sector) {
        return Err(bad(format!("track {track} sector {sector} does not exist")));
    }
    let t = match order {
        Order::Alternating => cyl * 2 + side,
        Order::SideAfterSide => side * 80 + cyl,
    };
    Ok((t * 10 + u64::from(sector) - 1) * SEC)
}

/// The data runs of a chain, checked to be exactly `count` sectors long.
fn chain<R: Read + Seek>(
    d: &mut Disk<'_, R>,
    order: Order,
    e: &[u8],
) -> Result<Vec<Run>, FilesystemError> {
    let count = u16::from_be_bytes([e[11], e[12]]);
    let (mut track, mut sector) = (e[13], e[14]);
    let mut runs = Vec::new();
    for left in (0..count).rev() {
        let at = offset(order, track, sector)?;
        push_run(&mut runs, Some(at), SEC - 2);
        let link = d.read(at + SEC - 2, 2)?;
        (track, sector) = (link[0], link[1]);
        if (track, sector) == (0, 0) && left > 0 {
            return Err(bad("the sector chain ends early"));
        }
    }
    Ok(runs)
}

/// Take the file header off the front and give the length the entry states.
fn body(e: &[u8], mut runs: Vec<Run>) -> (Vec<Run>, u64) {
    let have: u64 = runs.iter().map(|r| r.len).sum();
    let size = match e[0] & 31 {
        1..=4 => u64::from(u16::from_le_bytes([e[212], e[213]])),
        16..=20 => {
            u64::from(e[239]) * 16384 + u64::from(u16::from_le_bytes([e[240], e[241]]) & 0x3FFF)
        }
        _ => return (runs, have),
    };
    // An entry that promises more than it holds is given whole, header and all.
    if size + HEADER > have {
        return (runs, have);
    }
    if let Some(Run { at: Some(at), len }) = runs.first_mut() {
        *at += HEADER;
        *len -= HEADER;
    }
    (runs, size)
}

/// Whether a file's first sector opens with the header its entry promises.
fn header_agrees<R: Read + Seek>(d: &mut Disk<'_, R>, e: &[u8], runs: &[Run]) -> bool {
    let Some(at) = runs.first().and_then(|r| r.at) else {
        return false;
    };
    let kind = e[0] & 31;
    d.read(at, 3).is_ok_and(|head| match kind {
        1..=4 => head[1..3] == e[212..214],
        16..=20 => head[0] == kind,
        _ => false,
    })
}

fn valid(e: &[u8]) -> bool {
    let kind = e[0] & 31;
    let known = (1..=11).contains(&kind) || (16..=22).contains(&kind);
    let count = u32::from(u16::from_be_bytes([e[11], e[12]]));
    let map: u32 = e[15..210].iter().map(|b| b.count_ones()).sum();
    let placed = e[13] & 0x7F >= 4 && e[13] & 0x7F < 80 && (1..=10).contains(&e[14]);
    // A directory entry owns no sectors.
    known && count <= 1560 && ((kind == DIR && count == 0) || (placed && map == count && count > 0))
}

fn directory<R: Read + Seek>(
    d: &mut Disk<'_, R>,
    order: Order,
) -> Result<Vec<Vec<u8>>, FilesystemError> {
    let mut out: Vec<Vec<u8>> = Vec::new();
    let mut tracks = 4u8;
    let mut track = 0;
    while track < tracks {
        for sector in 1..=10 {
            if (track, sector) == (4, 1) {
                continue;
            }
            let raw = d.read(offset(order, track, sector)?, SEC as usize)?;
            for e in raw.chunks_exact(256) {
                if (track, sector) == (0, 1) && out.is_empty() {
                    // SAMDOS leaves this byte 00 or FF, so only a small count means MasterDOS.
                    tracks = if e[255] <= 35 { 4 + e[255] } else { 4 };
                }
                if e[0] == 0 && e[1] == 0 {
                    return Ok(out);
                }
                out.push(e.to_vec());
            }
        }
        track += 1;
    }
    Ok(out)
}

fn parse_order<R: Read + Seek>(
    d: &mut Disk<'_, R>,
    order: Order,
) -> Result<(Catalog, (usize, usize)), FilesystemError> {
    let entries = directory(d, order)?;
    let label = entries
        .first()
        .filter(|e| e[210] & 0x7F != b'*')
        .and_then(|e| {
            let mut raw = e[210..220].to_vec();
            raw[0] &= 0x7F;
            plain_label(&raw)
        });
    let live: Vec<&Vec<u8>> = entries.iter().filter(|e| e[0] & 31 != 0).collect();
    if live.is_empty() || !live.iter().all(|e| valid(e)) {
        return Err(bad("no SAM Coupe directory"));
    }
    let is_dir = |e: &[u8]| e[0] & 31 == DIR;
    let (mut nodes, mut used, mut whole) = (Vec::new(), 40u64, (0, 0));
    for e in &live {
        let name = dotted(&e[1..11], b"");
        let mut node = if is_dir(e) {
            Node {
                name,
                is_dir: true,
                ..Node::default()
            }
        } else {
            used += u64::from(u16::from_be_bytes([e[11], e[12]]));
            let runs = chain(d, order, e);
            if let Ok(runs) = &runs {
                whole.0 += 1;
                whole.1 += usize::from(header_agrees(d, e, runs));
            }
            Node::file(name, runs.map(|r| body(e, r)))
        };
        // Only MasterDOS writes directory codes; without a match the file is in the root.
        node.parent = live
            .iter()
            .position(|p| is_dir(p) && p[250] == e[254] && e[254] != 0)
            .filter(|&p| !std::ptr::eq(live[p], *e));
        nodes.push(node);
    }
    break_loops(&mut nodes);
    let catalog = Catalog {
        label,
        total: DISK,
        used: used * SEC,
        nodes,
        ..Catalog::default()
    };
    Ok((catalog, whole))
}

/// Move any node whose parents never reach the root back to it.
fn break_loops(nodes: &mut [Node]) {
    for i in 0..nodes.len() {
        let (mut at, mut hops) = (nodes[i].parent, 0);
        while let Some(p) = at {
            at = nodes[p].parent;
            hops += 1;
            if hops > nodes.len() {
                nodes[i].parent = None;
                break;
            }
        }
    }
}

fn parse<R: Read + Seek>(d: &mut Disk<'_, R>) -> Result<Catalog, FilesystemError> {
    if d.len != DISK {
        return Err(bad("not an 800 KiB SAM Coupe disk"));
    }
    let a = parse_order(d, Order::Alternating);
    let b = parse_order(d, Order::SideAfterSide);
    let (catalog, whole) = match (a, b) {
        (Ok(a), Ok(b)) if b.1 > a.1 => b,
        (Ok(a), _) => a,
        (Err(_), b) => b?,
    };
    if whole.0 == 0 {
        return Err(bad("no file's sector chain can be followed"));
    }
    Ok(catalog)
}

/// Whether an 800 KiB image holds a SAM Coupe or +D directory with a readable file.
pub fn looks_like_samdos<R: Read + Seek>(reader: &mut R, offset: u64) -> bool {
    probe(reader, offset, parse)
}

pub fn open<R: Read + Seek>(
    reader: R,
    offset: u64,
) -> Result<CatalogFilesystem<R>, FilesystemError> {
    CatalogFilesystem::open_with(reader, offset, "SAMDOS", parse)
}

#[cfg(test)]
mod tests {
    use super::*;
    use crate::catalog::testing::{expect, fixture, text};
    use disk_core::filesystem::Filesystem as _;
    use std::io::Cursor;

    fn check(img: Vec<u8>) {
        assert!(looks_like_samdos(&mut Cursor::new(&img), 0));
        let mut fs = open(Cursor::new(img), 0).unwrap();
        assert_eq!(fs.volume_label(), Some("RBSAM"));
        let want = [
            ("/code.bin", text("code", 20_000)),
            ("/games/inside", text("inner", 700)),
            ("/zxcode", text("zx", 1500)),
            ("/snapshot", text("snap", 1530)),
        ];
        expect(&mut fs, &want);
    }

    #[test]
    fn both_side_orders_read() {
        let mgt = fixture("sam/files.mgt.zst");
        let mut img = vec![0u8; mgt.len()];
        for (i, track) in mgt.chunks_exact(5120).enumerate() {
            let at = (i % 2 * 80 + i / 2) * 5120;
            img[at..at + 5120].copy_from_slice(track);
        }
        check(mgt);
        check(img);
    }

    #[test]
    fn a_header_settles_the_side_order_when_every_chain_fits() {
        let mut img = vec![0u8; DISK as usize];
        img[0] = 19;
        img[1..11].copy_from_slice(b"one       ");
        img[12] = 1;
        img[13..15].copy_from_slice(&[4, 2]);
        img[15] = 1;
        img[240..242].copy_from_slice(&100u16.to_le_bytes());
        let want = text("one", 100);
        for order in [Order::SideAfterSide, Order::Alternating] {
            let mut img = img.clone();
            let at = offset(order, 4, 2).unwrap() as usize;
            img[at] = 19;
            img[at + 9..at + 109].copy_from_slice(&want);
            let mut fs = open(Cursor::new(img), 0).unwrap();
            expect(&mut fs, &[("/one", want.clone())]);
        }
    }

    #[test]
    fn an_empty_or_random_disk_is_not_claimed() {
        assert!(!looks_like_samdos(
            &mut Cursor::new(vec![0u8; DISK as usize]),
            0
        ));
        assert!(!looks_like_samdos(
            &mut Cursor::new(vec![0xE5u8; DISK as usize]),
            0
        ));
    }
}
