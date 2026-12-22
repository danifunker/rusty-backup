//! Elektronika BK-0010 / BK-0011 MicroDOS, MKDOS and NORD disks: read.
//!
//! 80 tracks, 2 sides alternating, 10 sectors of 512 bytes; integers are little-endian. The first 10 blocks
//! are the catalogue: file count (18h), first free block (1Ah), a mark A72Eh (100h), and from 140h up to 200
//! entries of 24 bytes:
//!
//! - Status (0 normal, 1 protected, 2 a disk image, 80h bad area, FFh deleted), the folder it is in, a 14-byte
//!   KOI-8 name, first block, blocks, load address, and the length modulo 65536.
//! - A folder is an entry whose name starts with 7Fh; its status is its own number.
//!
//! Files are contiguous. AO-DOS shares the catalogue but marks folders differently, and is left alone.

use std::io::{Read, Seek};

use disk_core::filesystem::FilesystemError;

use crate::catalog::{bad, probe, Catalog, CatalogFilesystem, Disk, Node, Run};

const BLOCK: u64 = 512;
const CATALOGUE: u64 = 10;
const ENTRIES: usize = 0x140;
const ENTRY: usize = 24;
const FOLDER: u8 = 0x7F;
const DELETED: u8 = 0xFF;
const BAD_AREA: u8 = 0x80;

const KOI8: &str = "юабцдефгхийклмнопярстужвьызшэщчъЮАБЦДЕФГХИЙКЛМНОПЯРСТУЖВЬЫЗШЭЩЧЪ";

fn name(raw: &[u8]) -> String {
    let end = raw.iter().position(|&b| b == 0).unwrap_or(raw.len());
    let show = |&b: &u8| match b {
        0x20..=0x7E => b as char,
        0xC0..=0xFF => KOI8.chars().nth(usize::from(b - 0xC0)).unwrap_or('_'),
        _ => '_',
    };
    raw[..end]
        .iter()
        .map(show)
        .collect::<String>()
        .trim_end()
        .to_string()
}

fn le16(b: &[u8], o: usize) -> u64 {
    u64::from(u16::from_le_bytes([b[o], b[o + 1]]))
}

/// The longest length that fits `room` bytes and has these low 16 bits.
fn length(low: u64, room: u64) -> u64 {
    match room.checked_sub(low) {
        Some(over) => low + (over >> 16 << 16),
        None => room,
    }
}

fn parse<R: Read + Seek>(d: &mut Disk<'_, R>) -> Result<Catalog, FilesystemError> {
    let blocks = d.len / BLOCK;
    if d.len % BLOCK != 0 || !(80..=65_535).contains(&blocks) {
        return Err(bad("not a BK disk size"));
    }
    let raw = d.read(0, (CATALOGUE * BLOCK) as usize)?;
    if le16(&raw, 0x100) != 0xA72E || &raw[4..12] == b" AO-DOS " {
        return Err(bad("no MicroDOS catalogue"));
    }
    let mut catalog = Catalog {
        total: d.len,
        used: CATALOGUE * BLOCK,
        meta_end: CATALOGUE * BLOCK,
        ..Catalog::default()
    };
    // Folder number of each folder, beside its place in the list, and each entry's parent number.
    let (mut folders, mut parents) = (Vec::new(), Vec::new());
    for e in raw[ENTRIES..].chunks_exact(ENTRY) {
        if e[2] == 0 {
            break;
        }
        if e[0] == DELETED || e[0] == BAD_AREA {
            continue;
        }
        let (start, count) = (le16(e, 16), le16(e, 18));
        let node = if e[2] == FOLDER {
            folders.push((e[0], catalog.nodes.len()));
            Node {
                is_dir: true,
                ..Node::file(name(&e[3..16]), Ok((Vec::new(), 0)))
            }
        } else {
            if start < CATALOGUE || start + count > blocks {
                return Err(bad(format!("{} is outside the disk", name(&e[2..16]))));
            }
            let room = count * BLOCK;
            catalog.used += room;
            let run = Run {
                at: Some(start * BLOCK),
                len: room,
            };
            Node::file(name(&e[2..16]), Ok((vec![run], length(le16(e, 22), room))))
        };
        parents.push(e[1]);
        catalog.nodes.push(node);
    }
    catalog.place(&folders, &parents);
    Ok(catalog)
}

pub fn looks_like_bkdos<R: Read + Seek>(reader: &mut R, offset: u64) -> bool {
    probe(reader, offset, parse)
}

pub fn open<R: Read + Seek>(
    reader: R,
    offset: u64,
) -> Result<CatalogFilesystem<R>, FilesystemError> {
    CatalogFilesystem::open_with(reader, offset, "BK MicroDOS", parse)
}

#[cfg(test)]
mod tests {
    use super::*;
    use crate::catalog::testing::{expect, fixture, text};
    use std::io::Cursor;

    #[test]
    fn folders_and_long_files_read() {
        let img = fixture("bk/mkdos.img.zst");
        assert!(looks_like_bkdos(&mut Cursor::new(&img), 0));
        let mut fs = open(Cursor::new(img), 0).unwrap();
        let want = [
            ("/START.BIN", text("start", 700)),
            // Past 64 KiB, so the length field has wrapped.
            ("/LONG", text("long", 70_000)),
            ("/ИГРЫ/ТЕТРИС", text("game", 1024)),
            ("/ИГРЫ/OLD/DEEP", text("deep", 5)),
        ];
        expect(&mut fs, &want);
    }

    #[test]
    fn lengths_wrap_at_64_kib() {
        assert_eq!(length(4464, 70_144), 70_000);
        assert_eq!(length(700, 1024), 700);
        assert_eq!(length(0, 65_536), 65_536);
        assert_eq!(length(5000, 512), 512);
    }
}
