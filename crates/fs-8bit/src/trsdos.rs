//! TRS-80 disks: TRSDOS 2.x, LDOS 5, TRSDOS 6 / LS-DOS 6 and NEWDOS/80: read.
//!
//! The image is flat 256-byte sectors in cylinder, side, sector order (JV1 as it is; JV3 and DMK are
//! unwrapped first). Layout, from the LDOS and NEWDOS/80 manuals:
//!
//! - Boot sector byte 2 is the directory's cylinder (byte 1 when byte 0 is FEh). A cylinder holds up
//!   to 8 granules; NEWDOS/80 numbers "lumps" of 2-8 five-sector granules along the disk instead.
//! - The directory's sectors: the GAT (allocation, version at CBh, layout flags at CDh, name at D0h),
//!   the HIT (one name hash per entry), then 32-byte entries, 8 to a sector.
//! - An entry: attributes (10h in use, 80h continuation), date, last-sector byte count, name 8 + 3,
//!   sector count at 20, then up to four extents (cylinder; first granule and count). A fifth slot
//!   of `FE nn` continues in entry `nn`. Entry `nn` is row `nn / 32` of directory sector `nn % 32 + 2`.
//!
//! Nothing states the geometry on every version, so each layout is tried until the entry for the
//! directory itself points back at the directory and all name hashes match the HIT. Where several fit,
//! the one with the fewest unreadable files wins, then the one whose files fill their granules best.
//! Model III TRSDOS 1.3 has 48-byte entries and is a different format; it is not read.

use std::io::{Read, Seek};

use disk_core::filesystem::FilesystemError;

use crate::catalog::{
    bad, date, dotted, plain_label, probe, push_run, Catalog, CatalogFilesystem, Disk, Node, Run,
};

const SEC: u64 = 256;
const DIR_FILE: usize = 1;
/// Well past the largest TRS-80 volume, so a big disk is turned away without a search.
const MAX_DISK: u64 = 32 << 20;

/// How cylinder (or lump) and granule numbers become sectors.
#[derive(Debug, Clone, Copy)]
struct Layout {
    /// Sectors before cylinder 0, on NEWDOS/80 disks that keep track 0 apart.
    skip: u64,
    /// Sectors per cylinder or lump.
    cylinder: u64,
    granule: u64,
}

fn layouts() -> Vec<Layout> {
    let mut out = Vec::new();
    for (spt, granule) in [(10, 5), (18, 6), (16, 8), (30, 10)] {
        for sides in [1, 2] {
            out.push(Layout {
                skip: 0,
                cylinder: spt * sides,
                granule,
            });
        }
    }
    for skip in [0, 10, 18, 20, 36] {
        for gpl in 2..=8 {
            out.push(Layout {
                skip,
                cylinder: 5 * gpl,
                granule: 5,
            });
        }
    }
    out
}

fn name_hash(name: &[u8]) -> u8 {
    match name.iter().fold(0u8, |a, &c| (a ^ c).rotate_left(1)) {
        0 => 1,
        a => a,
    }
}

struct Directory {
    layout: Layout,
    gat: Vec<u8>,
    entries: Vec<u8>,
}

impl Directory {
    /// Entry `dec`, when its sector is part of the directory.
    fn entry(&self, dec: usize) -> Option<&[u8]> {
        let at = (dec & 31) * SEC as usize + (dec >> 5) * 32;
        self.entries.get(at..at + 32)
    }

    fn extent(&self, pair: &[u8]) -> (u64, u64) {
        let l = self.layout;
        let first = u64::from(pair[0]) * l.cylinder + u64::from(pair[1] >> 5) * l.granule;
        (l.skip + first, (u64::from(pair[1] & 31) + 1) * l.granule)
    }
}

/// The directory under `layout`, when it is consistent with itself.
fn try_layout<R: Read + Seek>(
    d: &mut Disk<'_, R>,
    cylinder: u64,
    layout: Layout,
) -> Result<Directory, FilesystemError> {
    let first = layout.skip + cylinder * layout.cylinder;
    let head = d.read(first * SEC, 3 * SEC as usize)?;
    let (gat, hit, sector) = (&head[..256], &head[256..512], &head[512..]);
    // Sector 2 holds entry 0; the directory's own entry is the first of the next one.
    let own = d.read((first + 3) * SEC, 32)?;
    if sector[0] & 0x10 == 0 || own[0] & 0x50 != 0x50 || hit[0] == 0 {
        return Err(bad("no TRS-80 directory here"));
    }
    let mut dir = Directory {
        layout,
        gat: gat.to_vec(),
        entries: Vec::new(),
    };
    let (start, sectors) = dir.extent(&own[22..24]);
    if start != first || !(4..=40).contains(&sectors) {
        return Err(bad("the directory's own entry points elsewhere"));
    }
    let count = (sectors - 2).min(32);
    dir.entries = d.read((first + 2) * SEC, (count * SEC) as usize)?;
    for (dec, &hash) in hit.iter().enumerate() {
        let Some(e) = dir.entry(dec) else { continue };
        if e[0] & 0x90 != 0x10 {
            continue;
        }
        let named = e[5..16].iter().all(|b| (0x20..0x7F).contains(b)) && e[5] != b' ';
        // Early Model I disks carry 2Ch for the directory's own entry.
        let hashed = hash == name_hash(&e[5..16]) || (dec == DIR_FILE && hash == 0x2C);
        if !named || !hashed {
            return Err(bad("a directory entry does not match the hash table"));
        }
    }
    Ok(dir)
}

fn file_data(
    dir: &Directory,
    dec: usize,
    disk_len: u64,
    spare: &mut u64,
) -> Result<(Vec<Run>, u64), FilesystemError> {
    let mut e = dir.entry(dec).ok_or_else(|| bad("no such entry"))?;
    let sectors = u64::from(u16::from_le_bytes([e[20], e[21]]));
    let size = match (sectors, u64::from(e[3])) {
        (0, _) => 0,
        (n, 0) => n * SEC,
        (n, last) => (n - 1) * SEC + last,
    };
    let (mut runs, mut have) = (Vec::new(), 0);
    for _ in 0..256 {
        let mut next = None;
        for pair in e[22..32].chunks_exact(2) {
            match pair[0] {
                0xFF => break,
                0xFE => {
                    next = Some(usize::from(pair[1]));
                    break;
                }
                _ if have >= size => *spare += dir.extent(pair).1,
                _ => {
                    let (at, n) = dir.extent(pair);
                    if u64::from(pair[1] >> 5) * dir.layout.granule >= dir.layout.cylinder {
                        return Err(bad("an extent starts past the end of its cylinder"));
                    }
                    if (at + n) * SEC > disk_len.next_multiple_of(dir.layout.granule * SEC) {
                        return Err(bad("an extent runs past the end of the disk"));
                    }
                    push_run(&mut runs, Some(at * SEC), n * SEC);
                    have += n * SEC;
                }
            }
        }
        match next {
            Some(dec) if have < size => {
                let more = dir.entry(dec).filter(|e| e[0] & 0x90 == 0x90);
                e = more.ok_or_else(|| bad("a continuation entry is missing"))?;
            }
            _ => break,
        }
    }
    if have < size {
        return Err(bad("the extents are shorter than the file"));
    }
    *spare += (have - size) / SEC;
    Ok((runs, size))
}

fn modified(gat: &[u8], e: &[u8]) -> Option<String> {
    // Only LDOS and its successors date their files.
    if !(0x50..0x70).contains(&gat[0xCB]) {
        return None;
    }
    let (month, day) = (u32::from(e[1] & 15), u32::from(e[2] >> 3));
    if gat[0xCD] & 8 != 0 {
        let (h, l) = (u32::from(e[18]), u32::from(e[19]));
        let minute = (h & 7) << 3 | l >> 5;
        return date(1980 + (l & 31), month, day, h >> 3, minute, 0);
    }
    date(1980 + u32::from(e[2] & 7), month, day, 0, 0, 0)
}

/// The files, with how many are unreadable and how many sectors they hold but don't use.
fn list(dir: &Directory, disk_len: u64) -> (Vec<Node>, (usize, u64)) {
    let (mut nodes, mut spare) = (Vec::new(), 0);
    for dec in 0..256 {
        let Some(e) = dir.entry(dec).filter(|e| e[0] & 0x90 == 0x10) else {
            continue;
        };
        let data = file_data(dir, dec, disk_len, &mut spare);
        let mut node = Node::file(dotted(&e[5..13], &e[13..16]), data);
        node.modified = modified(&dir.gat, e);
        nodes.push(node);
    }
    let faults = nodes.iter().filter(|n| n.fault.is_some()).count();
    (nodes, (faults, spare))
}

fn parse<R: Read + Seek>(d: &mut Disk<'_, R>) -> Result<Catalog, FilesystemError> {
    if !(40 * SEC..=MAX_DISK).contains(&d.len) || d.len % SEC != 0 {
        return Err(bad("not a TRS-80 disk"));
    }
    let boot = d.read(0, 3)?;
    let at = if boot[0] == 0xFE { boot[1] } else { boot[2] };
    let mut best = None;
    for cylinder in [at, at & 0x7F] {
        for layout in layouts() {
            if cylinder == 0 {
                continue;
            }
            if let Ok(dir) = try_layout(d, u64::from(cylinder), layout) {
                let (nodes, score) = list(&dir, d.len);
                if best.as_ref().map_or(true, |(_, _, s)| score < *s) {
                    best = Some((dir, nodes, score));
                }
            }
        }
    }
    let (dir, nodes, _) = best.ok_or_else(|| bad("no TRS-80 directory"))?;
    let l = dir.layout;
    let cylinders = ((d.len / SEC).saturating_sub(l.skip) / l.cylinder).min(0xC0);
    let per = l.cylinder / l.granule;
    let wide = dir.gat[0x60] == 0xFF || cylinders <= 0x60;
    let used: u64 = (0..if wide { cylinders.min(0x60) } else { cylinders })
        .map(|c| u64::from((dir.gat[c as usize] & ((1u16 << per) - 1) as u8).count_ones()))
        .sum();
    Ok(Catalog {
        label: plain_label(&dir.gat[0xD0..0xD8]),
        total: d.len,
        used: (used * l.granule * SEC).min(d.len),
        nodes,
        ..Catalog::default()
    })
}

/// Whether a TRS-80 DOS directory is where the boot sector says.
pub fn looks_like_trsdos<R: Read + Seek>(reader: &mut R, offset: u64) -> bool {
    probe(reader, offset, parse)
}

pub fn open<R: Read + Seek>(
    reader: R,
    offset: u64,
) -> Result<CatalogFilesystem<R>, FilesystemError> {
    CatalogFilesystem::open_with(reader, offset, "TRSDOS", parse)
}

#[cfg(test)]
mod tests {
    use super::*;
    use crate::catalog::testing::{files, fixture, text};
    use disk_core::filesystem::Filesystem as _;
    use std::io::Cursor;

    #[test]
    fn each_dos_family_reads() {
        let frag = text("fragment", 5 * 256 * 6 - 100);
        for name in ["ldos-sd.jv1", "lsdos-ds.img", "newdos-dd.img"] {
            let img = fixture(&format!("trs80/{name}.zst"));
            assert!(looks_like_trsdos(&mut Cursor::new(&img), 0), "{name}");
            let mut fs = open(Cursor::new(img), 0).unwrap();
            assert_eq!(fs.volume_label(), Some("RBTRS80"));
            let root = fs.root().unwrap();
            let list = fs.list_directory(&root).unwrap();
            let date = list
                .iter()
                .find(|e| e.name == "HELLO.TXT")
                .unwrap()
                .modified
                .clone();
            let got = files(&mut fs);
            let read = |n: &str| got.iter().find(|(p, _)| p == n).unwrap().1.clone().unwrap();
            // A full last sector is stored as a zero byte count, a partial one is counted in the sectors.
            assert!(read("/HELLO.TXT") == text("hello", 512 + 62), "{name}");
            assert!(read("/FRAG.DAT") == frag, "{name}");
            assert!(!got.iter().any(|(p, _)| p.contains("GONE")));
            let want = match name {
                "ldos-sd.jv1" => {
                    assert!(read("/FULL.BIN") == text("full", 512));
                    Some("1986-07-14 00:00:00")
                }
                "lsdos-ds.img" => Some("1994-07-14 15:42:00"),
                _ => None,
            };
            assert_eq!(date.as_deref(), want, "{name}");
        }
    }

    #[test]
    fn known_hashes_and_a_broken_table() {
        // C4h is what the NEWDOS/80 manual gives for DIR/SYS.
        assert_eq!(name_hash(b"DIR     SYS"), 0xC4);
        let mut img = fixture("trs80/ldos-sd.jv1.zst");
        img[20 * 10 * 256 + 256 + 2] ^= 1;
        assert!(!looks_like_trsdos(&mut Cursor::new(&img), 0));
    }

    #[test]
    fn five_sector_granules_on_a_30_sector_cylinder() {
        let mut img = vec![0u8; 300 * 256];
        img[2] = 2;
        let mut put = |dec: usize, name: &[u8; 11], sectors: u8, extent: [u8; 2]| {
            let at = (62 + dec) * 256;
            img[at] = 0x50;
            img[at + 5..at + 16].copy_from_slice(name);
            img[at + 20] = sectors;
            img[at + 22..at + 32].fill(0xFF);
            img[at + 22..at + 24].copy_from_slice(&extent);
            img[61 * 256 + dec] = name_hash(name);
        };
        put(0, b"BOOT    SYS", 5, [0, 0]);
        put(1, b"DIR     SYS", 10, [2, 1]);
        put(2, b"HELLO   TXT", 5, [3, 2 << 5]);
        let want = text("hello", 5 * 256);
        img[100 * 256..105 * 256].copy_from_slice(&want);
        let mut fs = open(Cursor::new(img), 0).unwrap();
        let got = files(&mut fs);
        let hello = got.iter().find(|(p, _)| p == "/HELLO.TXT").unwrap();
        assert!(hello.1.as_ref().unwrap() == &want);
    }

    #[test]
    fn a_file_past_the_end_is_listed_but_unreadable() {
        let mut img = fixture("trs80/ldos-sd.jv1.zst");
        // HELLO/TXT is entry 2: the first slot of the directory's fifth sector.
        img[(20 * 10 + 4) * 256 + 22] = 90;
        let mut fs = open(Cursor::new(img), 0).unwrap();
        let got = files(&mut fs);
        let hello = got.iter().find(|(p, _)| p == "/HELLO.TXT").unwrap();
        assert!(hello.1.is_err());
    }
}
