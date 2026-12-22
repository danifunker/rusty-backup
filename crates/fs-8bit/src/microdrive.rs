//! ZX Microdrive cartridges (`.mdr`): read.
//!
//! From the Interface 1 ROM disassembly. An image is up to 254 records of 543 bytes, then an optional
//! write-protect byte. A record is a 15-byte sector header, a 15-byte record header, 512 bytes and a sum:
//!
//! - Sector header: flag (bit 0 set), sector number, 2 unused, 10-byte cartridge name, sum.
//! - Record header: flag (bit 0 clear, bit 1 last record, bit 2 set for a SAVEd file), record number,
//!   length, 10-byte file name, sum. A sum is the bytes added modulo 255.
//!
//! Records lie on the tape in any order, and a file saved twice has each record more than once. A SAVEd
//! file's data starts with 9 bytes of type, length and addresses, which are kept: they are its only copy.

use std::collections::BTreeMap;
use std::io::{Read, Seek};

use disk_core::filesystem::FilesystemError;

use crate::catalog::CatalogFilesystem;
use crate::catalog::{bad, dotted, plain_label, probe, push_run, Catalog, Disk, Node, Run};

const RECORD: u64 = 543;
const DATA: u64 = 30;
const MAX_RECORDS: u64 = 254;

fn sum_ok(raw: &[u8], sum: u8) -> bool {
    raw.iter().map(|&b| u32::from(b)).sum::<u32>() % 255 == u32::from(sum) % 255
}

/// A file's records by number: where the data is, how long, and whether it is the last.
type Records = BTreeMap<u8, (u64, u64, bool)>;

fn join(records: &Records) -> Result<(Vec<Run>, u64), FilesystemError> {
    let (mut runs, mut size) = (Vec::new(), 0);
    for (want, (number, &(at, len, last))) in records.iter().enumerate() {
        if usize::from(*number) != want {
            return Err(bad(format!("record {want} is missing")));
        }
        push_run(&mut runs, Some(at), len);
        size += len;
        if last {
            return Ok((runs, size));
        }
    }
    Err(bad("the last record is missing"))
}

fn parse<R: Read + Seek>(d: &mut Disk<'_, R>) -> Result<Catalog, FilesystemError> {
    let count = d.len / RECORD;
    if !(1..=MAX_RECORDS).contains(&count) || d.len % RECORD > 1 {
        return Err(bad("not a Microdrive image size"));
    }
    let mut files: Vec<(Vec<u8>, Records)> = Vec::new();
    let (mut sound, mut used) = (0, 0);
    let (mut seen, mut label) = ([false; 256], None);
    for i in 0..count {
        let r = d.read(i * RECORD, DATA as usize)?;
        if r[0] & 1 == 0 || r[15] & 1 != 0 || !sum_ok(&r[..14], r[14]) {
            continue;
        }
        if std::mem::replace(&mut seen[usize::from(r[1])], true) || r[1] == 0 {
            return Err(bad("two Microdrive sectors have the same number"));
        }
        sound += 1;
        label = label.or_else(|| plain_label(&r[4..14]));
        let len = u64::from(u16::from_le_bytes([r[17], r[18]]));
        // The ROM's own test for a sector in use; one marked last but empty is a bad spot.
        if (r[15] | r[18]) & 2 == 0 || len == 0 || len > 512 || !sum_ok(&r[15..29], r[29]) {
            continue;
        }
        used += RECORD;
        let at = files.iter().position(|f| f.0 == r[19..29]);
        let at = at.unwrap_or_else(|| {
            files.push((r[19..29].to_vec(), Records::new()));
            files.len() - 1
        });
        let entry = (i * RECORD + DATA, len, r[15] & 2 != 0);
        files[at].1.entry(r[16]).or_insert(entry);
    }
    // Every formatted sector has a sound header, so a file that only resembles one fails here.
    if sound * 2 < count {
        return Err(bad("most Microdrive sector headers are damaged"));
    }
    Ok(Catalog {
        label,
        total: d.len,
        used,
        meta_end: d.len,
        nodes: files
            .iter()
            .map(|(name, records)| Node::file(dotted(name, b""), join(records)))
            .collect(),
        ..Catalog::default()
    })
}

pub fn looks_like_microdrive<R: Read + Seek>(reader: &mut R, offset: u64) -> bool {
    probe(reader, offset, parse)
}

pub fn open<R: Read + Seek>(
    reader: R,
    offset: u64,
) -> Result<CatalogFilesystem<R>, FilesystemError> {
    CatalogFilesystem::open_with(reader, offset, "ZX Microdrive", parse)
}

#[cfg(test)]
mod tests {
    use super::*;
    use crate::catalog::testing::{expect, files, fixture, text};
    use disk_core::filesystem::Filesystem;
    use std::io::Cursor;

    #[test]
    fn records_are_put_in_order() {
        let img = fixture("spectrum/cart.mdr.zst");
        assert!(looks_like_microdrive(&mut Cursor::new(&img), 0));
        let mut fs = open(Cursor::new(img.clone()), 0).unwrap();
        assert_eq!(fs.volume_label(), Some("RBCART"));
        let want = [
            ("/run", text("run", 700)),
            ("/long", text("long", 9_000)),
            ("/notes", text("notes", 512)),
        ];
        expect(&mut fs, &want);
        // Without one of its records a file is listed but not read.
        let mut img = img;
        let hit =
            (0..254).find(|i| img[i * 543 + 16] == 3 && img[i * 543 + 19..].starts_with(b"long"));
        img[hit.unwrap() * 543 + 15] = 0;
        let mut fs = open(Cursor::new(img), 0).unwrap();
        let broken = files(&mut fs).into_iter().find(|f| f.0 == "/long").unwrap();
        assert!(broken.1.unwrap_err().contains("record 3 is missing"));
    }
}
