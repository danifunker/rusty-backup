//! TR-DOS file archives (`.scl`): read.
//!
//! `SINCLAIR`, a file count, a 14-byte header per file (a TR-DOS directory entry without its first sector),
//! the files in the same order rounded up to 256-byte sectors, and a 32-bit sum of every byte before it.

use std::io::{Read, Seek};

use disk_core::filesystem::FilesystemError;

use crate::catalog::{bad, dotted, probe, Catalog, CatalogFilesystem, Disk, Node, Run};

const SECTOR: u64 = 256;
const HEADER: usize = 14;

fn parse<R: Read + Seek>(d: &mut Disk<'_, R>) -> Result<Catalog, FilesystemError> {
    let head = d.read(0, 9)?;
    if &head[..8] != b"SINCLAIR" {
        return Err(bad("no SCL signature"));
    }
    let count = usize::from(head[8]);
    let headers = d.read(9, count * HEADER)?;
    let first = 9 + headers.len() as u64;
    let mut catalog = Catalog {
        total: d.len,
        used: d.len,
        meta_end: d.len,
        ..Catalog::default()
    };
    let mut at = first;
    for h in headers.chunks_exact(HEADER) {
        let room = u64::from(h[13]) * SECTOR;
        let (start, length) = (
            u64::from(u16::from_le_bytes([h[9], h[10]])),
            u64::from(u16::from_le_bytes([h[11], h[12]])),
        );
        // BASIC counts its variables in the first word; the other types keep a load address there.
        let size = if h[8] == b'B' { start } else { length };
        let size = if size <= room { size } else { room };
        let runs = vec![Run {
            at: Some(at),
            len: room,
        }];
        let name = dotted(&h[..8], &h[8..9]);
        catalog.nodes.push(Node::file(name, Ok((runs, size))));
        at += room;
    }
    // The four bytes of sum are missing from some archives.
    if at > d.len || d.len - at > 4 {
        return Err(bad("the SCL headers do not add up to the file's size"));
    }
    Ok(catalog)
}

pub fn looks_like_scl<R: Read + Seek>(reader: &mut R, offset: u64) -> bool {
    probe(reader, offset, parse)
}

pub fn open<R: Read + Seek>(
    reader: R,
    offset: u64,
) -> Result<CatalogFilesystem<R>, FilesystemError> {
    CatalogFilesystem::open_with(reader, offset, "TR-DOS SCL", parse)
}

#[cfg(test)]
mod tests {
    use super::*;
    use crate::catalog::testing::{expect, fixture, text};
    use std::io::Cursor;

    #[test]
    fn files_follow_their_headers() {
        let img = fixture("spectrum/files.scl.zst");
        let mut fs = open(Cursor::new(img.clone()), 0).unwrap();
        let want = [
            ("/boot.B", text("boot", 300)),
            ("/screen.C", text("scr", 6912)),
            ("/empty.D", Vec::new()),
        ];
        expect(&mut fs, &want);
        // With no sum it still reads; cut into the data it does not.
        assert!(looks_like_scl(&mut Cursor::new(&img[..img.len() - 4]), 0));
        assert!(!looks_like_scl(&mut Cursor::new(&img[..img.len() - 5]), 0));
    }
}
