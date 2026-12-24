//! Atari 8-bit disks beyond DOS 2.0S / 2.5 ([`crate::atari_dos`]): SpartaDOS, and MyDOS with the
//! double-density DOS 2 disks it grew from: read.
//!
//! Sectors count from 1. On 256-byte disks the first three are 128 bytes, unless the image pads them.
//!
//! **SpartaDOS**, from the SpartaDOS X manual; all little-endian. Sector 1 has 80h at 7, the root
//! directory's sector map at 9, the sector counts at 11 and 13, the name at 22, the sector size at 31 and
//! the version at 32. A sector map is links to the next and previous map, then data sectors, 0 being a
//! hole. A directory is a file of 23-byte entries; its first entry gives its own length.
//!
//! **MyDOS / DOS 2**: VTOC at 360, directory at 361-368 (16-byte entries, the first 128 bytes of each
//! sector), and data sectors ending in a link and a byte count. The link is a 6-bit file number and a
//! 10-bit sector, or a 16-bit sector when flag 04h is set. Flag 10h marks a subdirectory: 8 sectors of
//! the same layout.

use std::collections::HashSet;
use std::io::{Read, Seek};

use disk_core::filesystem::FilesystemError;

use crate::catalog::{
    bad, date, dotted, plain_label, probe, push_run, Catalog, CatalogFilesystem, Disk, Node, Run,
};

const MAX_DEPTH: usize = 32;

fn le16(b: &[u8], o: usize) -> u64 {
    u64::from(u16::from_le_bytes([b[o], b[o + 1]]))
}

fn le24(b: &[u8], o: usize) -> u64 {
    le16(b, o) | u64::from(b[o + 2]) << 16
}

/// Where sectors sit: the size of a sector and of each of the first three.
#[derive(Clone, Copy)]
struct Sectors {
    size: u64,
    boot: u64,
}

impl Sectors {
    fn new(size: u64, disk: u64) -> Self {
        let short = size == 256 && disk % 256 == 128;
        Sectors {
            size,
            boot: if short { 128 } else { size },
        }
    }

    fn count(self, disk: u64) -> u64 {
        3 + disk.saturating_sub(3 * self.boot) / self.size
    }

    fn at(self, n: u64) -> Result<u64, FilesystemError> {
        match n {
            0 => Err(bad("sector 0 does not exist")),
            1..=3 => Ok((n - 1) * self.boot),
            _ => Ok(3 * self.boot + (n - 4) * self.size),
        }
    }

    fn read<R: Read + Seek>(self, d: &mut Disk<'_, R>, n: u64) -> Result<Vec<u8>, FilesystemError> {
        let len = if n <= 3 { self.boot } else { self.size };
        d.read(self.at(n)?, len as usize)
    }
}

/// The runs of `len` bytes listed by the sector maps from `map`.
fn mapped<R: Read + Seek>(
    d: &mut Disk<'_, R>,
    s: Sectors,
    mut map: u64,
    len: u64,
) -> Result<Vec<Run>, FilesystemError> {
    let (mut runs, mut left) = (Vec::new(), len);
    let mut seen = HashSet::new();
    while left > 0 {
        if map == 0 || !seen.insert(map) {
            return Err(bad("the sector maps end before the file does"));
        }
        let raw = s.read(d, map)?;
        for pair in raw[4..].chunks_exact(2) {
            if left == 0 {
                break;
            }
            let n = left.min(s.size);
            let at = match le16(pair, 0) {
                0 => None,
                sector => Some(s.at(sector)?),
            };
            if at.is_some_and(|at| at + n > d.len) {
                return Err(bad("a sector map points past the end of the disk"));
            }
            push_run(&mut runs, at, n);
            left -= n;
        }
        map = le16(&raw, 0);
    }
    Ok(runs)
}

fn sparta_dir<R: Read + Seek>(
    d: &mut Disk<'_, R>,
    s: Sectors,
    map: u64,
    parent: Option<usize>,
    nodes: &mut Vec<Node>,
    seen: &mut HashSet<u64>,
    depth: usize,
) -> Result<u64, FilesystemError> {
    if depth > MAX_DEPTH || !seen.insert(map) {
        return Err(bad("the SpartaDOS directories loop"));
    }
    let head = mapped(d, s, map, 23)?;
    let first = head[0].at.ok_or_else(|| bad("a directory has no data"))?;
    let head = d.read(first, 23)?;
    let len = le24(&head, 3);
    // 1423 entries is far past what SpartaDOS allows in one directory.
    if len < 23 || len % 23 != 0 || len > 32_729 {
        return Err(bad("a SpartaDOS directory header is damaged"));
    }
    let mut raw = Vec::new();
    for run in mapped(d, s, map, len)? {
        match run.at {
            Some(at) => raw.extend(d.read(at, run.len as usize)?),
            None => raw.resize(raw.len() + run.len as usize, 0),
        }
    }
    for e in raw.chunks_exact(23).skip(1) {
        if e[0] == 0 {
            break;
        }
        if e[0] & 0x18 != 0x08 {
            continue;
        }
        let name = dotted(&e[6..14], &e[14..17]);
        let map = le16(e, 1);
        let year = u32::from(e[19]);
        let year = if year < 80 { 2000 + year } else { 1900 + year };
        let [day, month] = [e[17], e[18]].map(u32::from);
        let [h, m, sec] = [e[20], e[21], e[22]].map(u32::from);
        let mut node = if e[0] & 0x20 != 0 {
            Node {
                name,
                is_dir: true,
                ..Node::default()
            }
        } else {
            let len = le24(e, 3);
            Node::file(name, mapped(d, s, map, len).map(|r| (r, len)))
        };
        node.parent = parent;
        node.modified = date(year, month, day, h, m, sec);
        nodes.push(node);
        if e[0] & 0x20 != 0 {
            let me = nodes.len() - 1;
            // A damaged folder must not hide the rest of the disk.
            let done = sparta_dir(d, s, map, Some(me), nodes, seen, depth + 1);
            nodes[me].fault = done.err().map(|e| e.to_string());
        }
    }
    Ok(le16(&head, 1))
}

fn parse_sparta<R: Read + Seek>(d: &mut Disk<'_, R>) -> Result<Catalog, FilesystemError> {
    let b = d.read(0, 48)?;
    let size = match b[31] {
        0x80 => 128,
        0 => 256,
        1 => 512,
        _ => return Err(bad("no SpartaDOS sector size")),
    };
    let s = Sectors::new(size, d.len);
    let (root, total, free) = (le16(&b, 9), le16(&b, 11), le16(&b, 13));
    let ok = b[7] == 0x80
        && matches!(b[32], 0x11 | 0x20 | 0x21)
        && (1..=s.count(d.len)).contains(&total)
        && free < total
        && (2..=total).contains(&root);
    if !ok {
        return Err(bad("no SpartaDOS boot sector"));
    }
    let mut nodes = Vec::new();
    let above = sparta_dir(d, s, root, None, &mut nodes, &mut HashSet::new(), 0)?;
    if above != 0 {
        return Err(bad("the SpartaDOS root directory has a parent"));
    }
    Ok(Catalog {
        label: plain_label(&b[22..30]),
        total: d.len,
        used: d.len.saturating_sub(free * size),
        // Maps and directories can be anywhere, so nothing past them is known to be unused.
        nodes,
        ..Catalog::default()
    })
}

fn linked<R: Read + Seek>(
    d: &mut Disk<'_, R>,
    s: Sectors,
    e: &[u8],
    slot: u8,
) -> Result<(Vec<Run>, u64), FilesystemError> {
    let (mut runs, mut size, mut at) = (Vec::new(), 0, le16(e, 3));
    let end = s.size as usize - 3;
    for _ in 0..le16(e, 1) {
        if at < 4 {
            return Err(bad("the sector chain ends early"));
        }
        let link = d.read(s.at(at)? + end as u64, 3)?;
        // A 128-byte sector's count has a flag in its top bit.
        let n = usize::from(link[2]) & if s.size == 128 { 0x7F } else { 0xFF };
        let wide = e[0] & 4 != 0;
        if n > end || (!wide && link[0] >> 2 != slot) {
            return Err(bad(format!("sector {at} belongs to another file")));
        }
        push_run(&mut runs, Some(s.at(at)?), n as u64);
        size += n as u64;
        let high = if wide { link[0] } else { link[0] & 3 };
        at = u64::from(high) << 8 | u64::from(link[1]);
    }
    Ok((runs, size))
}

struct MyDos {
    nodes: Vec<Node>,
    seen: HashSet<u64>,
    /// Whether anything only MyDOS writes was met.
    extended: bool,
}

fn mydos_dir<R: Read + Seek>(
    d: &mut Disk<'_, R>,
    s: Sectors,
    first: u64,
    parent: Option<usize>,
    out: &mut MyDos,
    depth: usize,
) -> Result<(), FilesystemError> {
    if depth > MAX_DEPTH || !out.seen.insert(first) {
        return Err(bad("the MyDOS directories loop"));
    }
    for slot in 0..64u8 {
        let at = s.at(first + u64::from(slot / 8))? + u64::from(slot % 8) * 16;
        let e = d.read(at, 16)?;
        if e[0] == 0 {
            break;
        }
        // Deleted, or still open for writing.
        if e[0] & 0x80 != 0 || e[0] & 1 != 0 {
            continue;
        }
        let printable = e[5..16].iter().all(|b| (0x20..0x7F).contains(b));
        if !printable || e[5] == b' ' || e[0] & 0x50 == 0 {
            return Err(bad("no DOS 2 directory"));
        }
        out.extended |= e[0] & 0x14 != 0;
        let name = dotted(&e[5..13], &e[13..16]);
        if e[0] & 0x10 != 0 {
            out.nodes.push(Node {
                parent,
                name,
                is_dir: true,
                ..Node::default()
            });
            let me = out.nodes.len() - 1;
            let done = mydos_dir(d, s, le16(&e, 3), Some(me), out, depth + 1);
            out.nodes[me].fault = done.err().map(|e| e.to_string());
        } else {
            let mut node = Node::file(name, linked(d, s, &e, slot));
            node.parent = parent;
            out.nodes.push(node);
        }
    }
    Ok(())
}

fn parse_mydos<R: Read + Seek>(d: &mut Disk<'_, R>) -> Result<Catalog, FilesystemError> {
    for size in [128, 256] {
        let s = Sectors::new(size, d.len);
        let count = s.count(d.len);
        if d.len % 128 != 0 || !(720..=65_535).contains(&count) {
            continue;
        }
        let v = s.read(d, 360)?;
        let (total, free) = (le16(&v, 1), le16(&v, 3));
        // The boot, VTOC and directory sectors are the only ones a VTOC leaves out.
        let gap = count.saturating_sub(total);
        if v[0] < 2 || v[0] > 0x43 || free > total || total == 0 || !(9..=80).contains(&gap) {
            continue;
        }
        let mut out = MyDos {
            nodes: Vec::new(),
            seen: HashSet::new(),
            extended: v[0] >= 3 || total == 708,
        };
        if mydos_dir(d, s, 361, None, &mut out, 0).is_err() {
            continue;
        }
        // The two plain 128-byte shapes are the editable Atari DOS driver's.
        let plain = size == 128 && matches!(count, 720 | 1040) && !out.extended;
        let files = out.nodes.iter().filter(|n| !n.is_dir);
        let (good, faulty): (Vec<_>, Vec<_>) = files.partition(|n| n.fault.is_none());
        if plain || (good.is_empty() && !faulty.is_empty()) {
            continue;
        }
        return Ok(Catalog {
            label: None,
            total: d.len,
            used: d.len.saturating_sub(free * size),
            nodes: out.nodes,
            ..Catalog::default()
        });
    }
    Err(bad("no MyDOS or double-density DOS 2 directory"))
}

/// Whether sector 1 is a SpartaDOS boot sector that leads to a root directory.
pub fn looks_like_sparta<R: Read + Seek>(reader: &mut R, offset: u64) -> bool {
    probe(reader, offset, parse_sparta)
}

pub fn open_sparta<R: Read + Seek>(
    reader: R,
    offset: u64,
) -> Result<CatalogFilesystem<R>, FilesystemError> {
    CatalogFilesystem::open_with(reader, offset, "SpartaDOS", parse_sparta)
}

/// Whether this is a DOS 2 family disk that [`crate::atari_dos`] does not read.
pub fn looks_like_mydos<R: Read + Seek>(reader: &mut R, offset: u64) -> bool {
    probe(reader, offset, parse_mydos)
}

pub fn open_mydos<R: Read + Seek>(
    reader: R,
    offset: u64,
) -> Result<CatalogFilesystem<R>, FilesystemError> {
    CatalogFilesystem::open_with(reader, offset, "MyDOS", parse_mydos)
}

#[cfg(test)]
mod tests {
    use super::*;
    use crate::catalog::testing::{expect, fixture, text};
    use disk_core::filesystem::Filesystem as _;
    use std::io::Cursor;

    fn body(name: &str) -> Vec<u8> {
        fixture(&format!("atari/{name}.atr.zst"))[16..].to_vec()
    }

    #[test]
    fn spartados_maps_holes_and_directories_read() {
        let img = body("sparta-dd");
        assert!(looks_like_sparta(&mut Cursor::new(&img), 0));
        assert!(!looks_like_mydos(&mut Cursor::new(&img), 0));
        let mut fs = open_sparta(Cursor::new(img), 0).unwrap();
        assert_eq!(fs.volume_label(), Some("RBSPARTA"));
        let holey = [text("holey", 256), vec![0; 256], text("after", 100)].concat();
        let want = [
            ("/BIG.DAT", text("big", 126 * 256 + 300)),
            ("/HOLEY.DAT", holey),
            ("/SUB/INNER.TXT", text("inner", 400)),
        ];
        expect(&mut fs, &want);
        let root = fs.root().unwrap();
        let big = fs.list_directory(&root).unwrap().remove(0);
        assert_eq!(big.modified.as_deref(), Some("1994-07-14 15:42:07"));
    }

    #[test]
    fn mydos_and_double_density_dos2_read() {
        let plain = [
            ("/HELLO.TXT", text("hello", 1000)),
            ("/LOCKED.BIN", text("locked", 253)),
        ];
        let more = [
            ("/WIDE.DAT", text("wide", 5000)),
            ("/FOLDER/INNER.TXT", text("inner", 600)),
        ];
        let both = [&plain[..], &more[..]].concat();
        for (name, want) in [
            ("dos2-dd", &plain[..]),
            ("mydos-dd", &both),
            ("mydos-big", &both),
        ] {
            let mut img = body(name);
            assert!(!looks_like_sparta(&mut Cursor::new(&img), 0), "{name}");
            for padded in [false, true] {
                if padded {
                    // Some images store the 128-byte boot sectors as 256.
                    let boot: Vec<u8> = img[..384]
                        .chunks(128)
                        .flat_map(|s| [s, &[0; 128]].concat())
                        .collect();
                    img.splice(..384, boot);
                }
                assert!(looks_like_mydos(&mut Cursor::new(&img), 0), "{name}");
                expect(&mut open_mydos(Cursor::new(img.clone()), 0).unwrap(), want);
            }
        }
    }

    #[test]
    fn a_damaged_folder_does_not_hide_the_disk() {
        for (name, folder) in [("sparta-dd", "SUB"), ("mydos-dd", "FOLDER")] {
            let img = body(name);
            let open = |img: Vec<u8>| match name {
                "sparta-dd" => open_sparta(Cursor::new(img), 0),
                _ => open_mydos(Cursor::new(img), 0),
            };
            // The folder's own entry points past the end of the disk.
            let mut padded = [b' '; 11];
            padded[..folder.len()].copy_from_slice(folder.as_bytes());
            let at = img.windows(11).position(|w| w == padded).unwrap();
            let mut broken = img;
            let map = if name == "sparta-dd" { at - 5 } else { at - 2 };
            broken[map..map + 2].copy_from_slice(&[0xF0, 0xFF]);
            let mut fs = open(broken).unwrap();
            let root = fs.root().unwrap();
            let list = fs.list_directory(&root).unwrap();
            assert!(list.len() > 1, "{name}");
            let folder = list.iter().find(|e| e.name == folder).unwrap();
            assert!(fs.list_directory(folder).is_err(), "{name}");
        }
    }

    #[test]
    fn the_editable_driver_keeps_its_disks() {
        let img = fixture("test_atari_dos2.atr.zst")[16..].to_vec();
        assert!(crate::atari_dos::looks_like_atari_dos(&mut Cursor::new(&img), 0).is_some());
        assert!(!looks_like_mydos(&mut Cursor::new(&img), 0));
    }
}
