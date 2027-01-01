//! ISO 9660 inside an MBR partition (an isohybrid USB stick), opened by content.
//!
//! The disk is built by hand in the shape xorriso gives a stick like Clonezilla Live:
//! the partition starts at LBA 64, and its first sectors carry the whole-disk view's
//! descriptor set, so the partition-relative set at partition byte 0x8000 is the one to read.

use std::io::Cursor;

use super::*;
use crate::partition::PartitionTable;
use disk_core::entry::FileEntry;

const S: usize = 2048;
const START_LBA: u32 = 64;
const VOLUME_SECTORS: u32 = 23;
const HELLO: &[u8] = b"hello from an isohybrid stick\n";
const README: &[u8] = b"nested file\n";

fn dir_record(name: &[u8], lba: u32, size: u32, is_dir: bool) -> Vec<u8> {
    let len = 33 + name.len() + (1 - name.len() % 2);
    let mut r = vec![0u8; len];
    r[0] = len as u8;
    r[2..6].copy_from_slice(&lba.to_le_bytes());
    r[6..10].copy_from_slice(&lba.to_be_bytes());
    r[10..14].copy_from_slice(&size.to_le_bytes());
    r[14..18].copy_from_slice(&size.to_be_bytes());
    r[25] = if is_dir { 0x02 } else { 0x00 };
    r[28..30].copy_from_slice(&1u16.to_le_bytes());
    r[30..32].copy_from_slice(&1u16.to_be_bytes());
    r[32] = name.len() as u8;
    r[33..33 + name.len()].copy_from_slice(name);
    r
}

fn pvd(volume_id: &str, root_lba: u32, space: u32) -> Vec<u8> {
    let mut s = vec![0u8; S];
    s[0] = 1;
    s[1..6].copy_from_slice(b"CD001");
    s[6] = 1;
    let mut id = [b' '; 32];
    id[..volume_id.len()].copy_from_slice(volume_id.as_bytes());
    s[40..72].copy_from_slice(&id);
    s[80..84].copy_from_slice(&space.to_le_bytes());
    s[84..88].copy_from_slice(&space.to_be_bytes());
    for (off, v) in [(120usize, 1u16), (124, 1), (128, S as u16)] {
        s[off..off + 2].copy_from_slice(&v.to_le_bytes());
        s[off + 2..off + 4].copy_from_slice(&v.to_be_bytes());
    }
    s[156..156 + 34].copy_from_slice(&dir_record(&[0], root_lba, S as u32, true));
    s
}

fn put(img: &mut [u8], at: usize, bytes: &[u8]) {
    img[at..at + bytes.len()].copy_from_slice(bytes);
}

/// The partition's bytes: a decoy descriptor set at sector 0, the real one at sector 16.
fn iso_volume() -> Vec<u8> {
    let mut v = vec![0u8; VOLUME_SECTORS as usize * S];
    put(&mut v, 0, &pvd("WHOLEDISK", 99, 9999));
    let mut term = vec![0xFFu8];
    term.extend_from_slice(b"CD001\x01");
    put(&mut v, S, &term);
    put(&mut v, 16 * S, &pvd("ISOPART", 18, VOLUME_SECTORS));
    put(&mut v, 17 * S, &term);
    let root: Vec<u8> = [
        dir_record(&[0], 18, S as u32, true),
        dir_record(&[1], 18, S as u32, true),
        dir_record(b"DOCS", 20, S as u32, true),
        dir_record(b"HELLO.TXT;1", 19, HELLO.len() as u32, false),
    ]
    .concat();
    put(&mut v, 18 * S, &root);
    put(&mut v, 19 * S, HELLO);
    let docs: Vec<u8> = [
        dir_record(&[0], 20, S as u32, true),
        dir_record(&[1], 18, S as u32, true),
        dir_record(b"README.TXT;1", 21, README.len() as u32, false),
    ]
    .concat();
    put(&mut v, 20 * S, &docs);
    put(&mut v, 21 * S, README);
    v
}

/// An MBR disk with the volume in its one partition, typed `ptype`.
fn isohybrid_disk(ptype: u8) -> Vec<u8> {
    let vol = iso_volume();
    let base = START_LBA as usize * 512;
    let mut disk = vec![0u8; base + vol.len()];
    put(&mut disk, base, &vol);
    let e = 0x1BE;
    disk[e] = 0x80;
    disk[e + 4] = ptype;
    put(&mut disk, e + 8, &START_LBA.to_le_bytes());
    put(&mut disk, e + 12, &((vol.len() / 512) as u32).to_le_bytes());
    disk[510] = 0x55;
    disk[511] = 0xAA;
    disk
}

fn offset() -> u64 {
    u64::from(START_LBA) * 512
}

#[test]
fn the_probe_finds_the_partition_relative_descriptor() {
    let mut disk = Cursor::new(isohybrid_disk(0x17));
    assert!(looks_like_iso9660_at(&mut disk, offset()));
    assert!(is_iso9660_partition(&mut disk, offset()));
    // Disk byte 0x8000 is partition byte 0: the whole-disk view, as on the real stick.
    assert!(looks_like_iso9660_at(&mut disk, 0));
    assert!(!looks_like_iso9660_at(&mut disk, offset() + 512));
}

#[test]
fn a_blank_partition_typed_0x17_is_still_refused_by_name() {
    let mut bytes = isohybrid_disk(0x17);
    bytes.truncate(offset() as usize);
    bytes.resize(offset() as usize + VOLUME_SECTORS as usize * S, 0);
    let err = open_filesystem(Cursor::new(bytes), offset(), 0x17, None)
        .err()
        .expect("nothing to open");
    assert!(err.to_string().contains("0x17"), "{err}");
}

#[cfg(feature = "optical")]
mod optical {
    use super::*;

    fn names(fs: &mut Box<dyn Filesystem>, entry: &FileEntry) -> Vec<String> {
        let mut n: Vec<String> = fs
            .list_directory(entry)
            .unwrap()
            .into_iter()
            .map(|e| e.name)
            .collect();
        n.sort();
        n
    }

    #[test]
    fn an_iso9660_partition_opens_whatever_the_type_byte() {
        for ptype in [0x17u8, 0x96, 0x83, 0x00] {
            let disk = Cursor::new(isohybrid_disk(ptype));
            let mut fs = open_filesystem(disk, offset(), ptype, None)
                .unwrap_or_else(|e| panic!("type 0x{ptype:02X}: {e}"));
            assert_eq!(fs.fs_type(), ISO9660_NAME);
            assert_eq!(fs.volume_label(), Some("ISOPART"), "type 0x{ptype:02X}");
            let root = fs.root().unwrap();
            let listed = names(&mut fs, &root);
            assert_eq!(listed, ["DOCS", "HELLO.TXT"], "type 0x{ptype:02X}");
        }
    }

    #[test]
    fn files_read_back_at_any_depth() {
        let disk = Cursor::new(isohybrid_disk(0x17));
        let mut fs = open_filesystem(disk, offset(), 0x17, None).unwrap();
        let root = fs.root().unwrap();
        let kids = fs.list_directory(&root).unwrap();
        let hello = kids.iter().find(|e| e.name == "HELLO.TXT").unwrap();
        assert_eq!(fs.read_file(hello, usize::MAX).unwrap(), HELLO);
        let docs = kids.iter().find(|e| e.name == "DOCS").unwrap();
        let readme = fs.list_directory(docs).unwrap().remove(0);
        let mut out = Vec::new();
        fs.write_file_to(&readme, &mut out).unwrap();
        assert_eq!(out, README);
    }

    #[test]
    fn the_volume_reports_its_whole_extent_so_backup_never_trims_it() {
        let disk = Cursor::new(isohybrid_disk(0x17));
        let mut fs = open_filesystem(disk, offset(), 0x17, None).unwrap();
        let whole = u64::from(VOLUME_SECTORS) * S as u64;
        assert_eq!(fs.last_data_byte().unwrap(), whole);
        assert_eq!(fs.total_size(), whole);
        let disk = Cursor::new(isohybrid_disk(0x17));
        assert_eq!(
            effective_partition_size(disk, offset(), 0x17, None),
            Some(whole)
        );
    }

    #[test]
    fn an_edit_is_refused_as_read_only() {
        for ptype in [0x17u8, 0x00] {
            let disk = Cursor::new(isohybrid_disk(ptype));
            let err = open_editable_filesystem(disk, offset(), ptype, None)
                .err()
                .expect("read-only");
            let msg = err.to_string();
            assert!(
                msg.contains("ISO 9660") && msg.contains("read-only"),
                "{msg}"
            );
        }
    }
}

#[cfg(not(feature = "optical"))]
#[test]
fn a_build_without_optical_names_iso9660_in_its_refusal() {
    let err = open_filesystem(Cursor::new(isohybrid_disk(0x17)), offset(), 0x17, None)
        .err()
        .expect("no optical support");
    let msg = err.to_string();
    assert!(msg.contains("ISO 9660") && msg.contains("optical"), "{msg}");
}

#[test]
fn rows_are_named_by_content_and_offered_for_browsing() {
    let mut disk = Cursor::new(isohybrid_disk(0x17));
    let table = PartitionTable::detect(&mut disk).unwrap();
    let rows = crate::partition::partitions_with_volumes(&mut disk, &table);
    assert_eq!(rows.len(), 1);
    assert_eq!(rows[0].type_name, ISO9660_NAME);
    assert!(partition_is_browsable(
        rows[0].partition_type_byte,
        None,
        &rows[0].type_name
    ));
    // Without the volume, 0x17 keeps the table's own name.
    let mut blank = isohybrid_disk(0x17);
    blank.truncate(offset() as usize + 512);
    let mut blank = Cursor::new(blank);
    let table = PartitionTable::detect(&mut blank).unwrap();
    let rows = crate::partition::partitions_with_volumes(&mut blank, &table);
    assert_eq!(rows[0].type_name, "Hidden NTFS / ISO 9660");
}
