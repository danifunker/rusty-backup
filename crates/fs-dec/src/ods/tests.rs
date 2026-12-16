use super::*;
use std::io::Cursor;

const VOL_BLOCKS: usize = 64;
const IBMAP_LBN: u64 = 2;
/// Headers for files 1.. start here (one bitmap block before).
const HDR_LBN: u64 = 3;

fn put16(b: &mut [u8], o: usize, v: u16) {
    b[o..o + 2].copy_from_slice(&v.to_le_bytes());
}

fn put32(b: &mut [u8], o: usize, v: u32) {
    b[o..o + 4].copy_from_slice(&v.to_le_bytes());
}

fn seal(b: &mut [u8]) {
    let sum = word_sum(b, 255);
    put16(b, 0x1FE, sum);
}

fn home_block(level: u8) -> Vec<u8> {
    let mut b = vec![0u8; BLOCK];
    b[0x0C] = 1;
    b[0x0D] = level;
    put16(&mut b, 0x0E, 1); // cluster
    put16(&mut b, 0x16, 3); // ibmapvbn
    put32(&mut b, 0x18, IBMAP_LBN as u32);
    put32(&mut b, 0x1C, 100); // maxfiles
    put16(&mut b, 0x20, 1); // ibmapsize
    b[VOLNAME_OFF..VOLNAME_OFF + 12].copy_from_slice(b"TESTVOL     ");
    b[FORMAT_OFF..FORMAT_OFF + 12].copy_from_slice(b"DECFILE11B  ");
    seal(&mut b);
    b
}

/// A file header: `extents` as format-2 retrieval pointers, size from `bytes`.
pub(crate) fn header(
    fid: u16,
    ext_fid: u16,
    extents: &[(u32, u16)],
    bytes: u64,
    dir: bool,
) -> Vec<u8> {
    let mut b = vec![0u8; BLOCK];
    b[0] = 0x28; // ident area at 0x50
    b[1] = 0x64; // map area at 0xC8
    b[7] = 2;
    put16(&mut b, 8, fid);
    put16(&mut b, 10, 1);
    put16(&mut b, 14, ext_fid);
    if bytes > 0 {
        let efblk = (bytes / 512 + 1) as u32;
        put16(&mut b, 0x1C, (efblk >> 16) as u16);
        put16(&mut b, 0x1E, efblk as u16);
        put16(&mut b, 0x20, (bytes % 512) as u16);
    }
    if dir {
        put32(&mut b, 0x34, FCH_DIRECTORY);
    }
    put16(&mut b, 0x3C, 0o4); // member
    put16(&mut b, 0x3E, 0o1); // group
    put16(&mut b, 0x40, 0xFF00); // S:RWED O:RWED G: W:
                                 // 1990-01-01 as a VMS time: (631152000 + epoch offset) seconds in 100 ns ticks.
    let t = (631_152_000u64 + VMS_EPOCH_TO_UNIX_SECS) * 10_000_000;
    b[0x50 + 30..0x50 + 38].copy_from_slice(&t.to_le_bytes());
    let mut o = 0xC8;
    for &(lbn, count) in extents {
        put16(&mut b, o, 0x8000 | (count - 1));
        put32(&mut b, o + 2, lbn);
        o += 6;
    }
    b[0x3A] = ((o - 0xC8) / 2) as u8;
    seal(&mut b);
    b
}

/// One directory record: name, then (version, fid) pairs.
fn dir_record(name: &str, versions: &[(u16, u16)]) -> Vec<u8> {
    let mut r = vec![0u8; 6];
    put16(&mut r, 2, 0); // version limit
    r[4] = 0;
    r[5] = name.len() as u8;
    r.extend_from_slice(name.as_bytes());
    if name.len() % 2 == 1 {
        r.push(0);
    }
    for &(v, fid) in versions {
        let mut e = [0u8; 8];
        put16(&mut e, 0, v);
        put16(&mut e, 2, fid);
        put16(&mut e, 4, 1);
        r.extend_from_slice(&e);
    }
    let reclen = (r.len() - 2) as u16;
    put16(&mut r, 0, reclen);
    r
}

fn dir_block(records: &[Vec<u8>]) -> Vec<u8> {
    let mut b = Vec::new();
    for r in records {
        b.extend_from_slice(r);
    }
    b.extend_from_slice(&DIR_END.to_le_bytes());
    b.resize(BLOCK, 0);
    b
}

/// Files: 1 INDEXF, 2 BITMAP, 4 [000000], 7 [USER] dir, 8 HELLO.TXT;2, 9 HELLO.TXT;1,
/// 10 BIG.DAT (two extents across an extension header, 11).
pub(crate) fn sample_volume() -> Vec<u8> {
    let mut img = vec![0u8; VOL_BLOCKS * BLOCK];
    let mut put_block = |lbn: u64, data: &[u8]| {
        let o = lbn as usize * BLOCK;
        img[o..o + data.len()].copy_from_slice(data);
    };
    put_block(HOME_LBN, &home_block(2));
    // INDEXF: VBN 1..2 = boot + home, 3 = bitmap, 4.. = headers 1..12.
    put_block(
        HDR_LBN,
        &header(1, 0, &[(0, 2), (IBMAP_LBN as u32, 13)], 15 * 512, false),
    );
    // BITMAP.SYS: control block at 20, bitmap at 21. 64 clusters, the last 24 free.
    put_block(HDR_LBN + 1, &header(2, 0, &[(20, 2)], 1024, false));
    let mut scb = vec![0u8; BLOCK];
    put32(&mut scb, 4, VOL_BLOCKS as u32);
    put_block(20, &scb);
    let mut bm = vec![0u8; BLOCK];
    bm[5] = 0xFF;
    bm[6] = 0xFF;
    bm[7] = 0xFF;
    put_block(21, &bm);
    // [000000] at 22, [USER] at 23.
    put_block(HDR_LBN + 3, &header(4, 0, &[(22, 1)], 512, true));
    put_block(
        22,
        &dir_block(&[
            dir_record("000000.DIR", &[(1, 4)]),
            dir_record("BITMAP.SYS", &[(1, 2)]),
            dir_record("INDEXF.SYS", &[(1, 1)]),
            dir_record("USER.DIR", &[(1, 7)]),
        ]),
    );
    put_block(HDR_LBN + 6, &header(7, 0, &[(23, 1)], 512, true));
    put_block(
        23,
        &dir_block(&[
            dir_record("BIG.DAT", &[(1, 10)]),
            dir_record("HELLO.TXT", &[(2, 8), (1, 9)]),
            dir_record("README.", &[(1, 9)]),
            dir_record("TAIL.SYS", &[(1, 12)]),
        ]),
    );
    put_block(HDR_LBN + 7, &header(8, 0, &[(24, 1)], 13, false));
    put_block(24, b"Hello, VMS!\r\n");
    put_block(HDR_LBN + 8, &header(9, 0, &[(25, 1)], 3, false));
    put_block(25, b"old");
    // BIG.DAT: 3 blocks, 1 in the primary header, 2 in the extension (file 11).
    put_block(
        HDR_LBN + 9,
        &header(10, 11, &[(30, 1)], 3 * 512 - 100, false),
    );
    put_block(HDR_LBN + 10, &header(11, 0, &[(40, 2)], 0, false));
    // BADBLK.SYS-style: the last cluster runs one block past the media.
    put_block(
        HDR_LBN + 11,
        &header(12, 0, &[(VOL_BLOCKS as u32 - 1, 2)], 1024, false),
    );
    put_block(30, &[b'A'; BLOCK]);
    put_block(40, &[b'B'; BLOCK]);
    put_block(41, &[b'C'; BLOCK]);
    img
}

fn open() -> OdsFilesystem<Cursor<Vec<u8>>> {
    OdsFilesystem::open(Cursor::new(sample_volume()), 0).expect("open")
}

#[test]
fn detects_and_reads_home_block() {
    assert!(looks_like_ods(&mut Cursor::new(sample_volume()), 0));
    let mut bad = sample_volume();
    bad[BLOCK + 0x40] ^= 1; // checksum no longer matches
    assert!(!looks_like_ods(&mut Cursor::new(bad), 0));
    let fs = open();
    assert_eq!(fs.volume_label(), Some("TESTVOL"));
    assert_eq!(fs.fs_type(), "Files-11 ODS-2");
    assert_eq!(fs.total_size(), (VOL_BLOCKS * BLOCK) as u64);
    assert_eq!(fs.used_size(), ((VOL_BLOCKS - 24) * BLOCK) as u64);
}

#[test]
fn lists_root_with_directories_and_without_itself() {
    let mut fs = open();
    let root = fs.root().unwrap();
    let names: Vec<String> = fs
        .list_directory(&root)
        .unwrap()
        .into_iter()
        .map(|e| e.name)
        .collect();
    assert_eq!(names, vec!["BITMAP.SYS", "INDEXF.SYS", "USER"]);
}

#[test]
fn versions_names_and_metadata() {
    let mut fs = open();
    let root = fs.root().unwrap();
    let user = fs
        .list_directory(&root)
        .unwrap()
        .into_iter()
        .find(|e| e.name == "USER")
        .unwrap();
    assert!(user.is_directory());
    assert_eq!(user.path, "/USER");
    let list = fs.list_directory(&user).unwrap();
    let names: Vec<&str> = list.iter().map(|e| e.name.as_str()).collect();
    assert_eq!(
        names,
        vec!["BIG.DAT", "HELLO.TXT", "HELLO.TXT;1", "README", "TAIL.SYS"]
    );
    let hello = &list[1];
    assert_eq!(hello.path, "/USER/HELLO.TXT");
    assert_eq!(hello.size, 13);
    // 1990-01-01 00:00 on this host's clock.
    let local = 631_152_000u64;
    let want = (local as i64 - disk_core::times::utc_offset_at(local)) as u64;
    assert_eq!(hello.modified_unix, Some(want));
    assert_eq!(hello.uid, Some(4));
    assert_eq!(hello.gid, Some(1));
    assert_eq!(
        hello.native_attrs.as_deref(),
        Some("[1,4] (S:RWED,O:RWED,G:,W:)")
    );
    assert_eq!(fs.read_file(hello, usize::MAX).unwrap(), b"Hello, VMS!\r\n");
    assert_eq!(fs.read_file(&list[2], usize::MAX).unwrap(), b"old");
}

#[test]
fn extension_headers_extend_the_map() {
    let mut fs = open();
    let root = fs.root().unwrap();
    let user = fs
        .list_directory(&root)
        .unwrap()
        .into_iter()
        .find(|e| e.name == "USER")
        .unwrap();
    let big = fs
        .list_directory(&user)
        .unwrap()
        .into_iter()
        .find(|e| e.name == "BIG.DAT")
        .unwrap();
    assert_eq!(big.size, 3 * 512 - 100);
    let mut out = Vec::new();
    assert_eq!(fs.write_file_to(&big, &mut out).unwrap(), big.size);
    assert!(out[..512].iter().all(|&c| c == b'A'));
    assert!(out[512..1024].iter().all(|&c| c == b'B'));
    assert!(out[1024..].iter().all(|&c| c == b'C'));
    assert_eq!(fs.read_file(&big, 600).unwrap().len(), 600);
}

#[test]
fn retrieval_pointer_formats() {
    // Format 1: count 3 (stored 2), LBN 0x01_2345. Format 3: count 0x10000, LBN 7. A placement word between.
    let map = [
        0x02, 0x41, 0x45, 0x23, 0x00, 0x00, 0x00, 0xC0, 0xFF, 0xFF, 0x07, 0x00, 0x00, 0x00,
    ];
    assert_eq!(
        parse_map(&map),
        vec![
            Extent {
                lbn: 0x01_2345,
                count: 3
            },
            Extent {
                lbn: 7,
                count: 0x1_0000
            }
        ]
    );
}

#[test]
fn ucs2_names_decode() {
    assert_eq!(decode_dir_name(3 << 3, &[b'A', 0, 0xE9, 0]), "A\u{e9}");
    assert_eq!(decode_dir_name(1 << 3, &[0xE9]), "\u{e9}");
}

#[test]
fn protection_bits_deny() {
    assert_eq!(protection_string(0x0000), "(S:RWED,O:RWED,G:RWED,W:RWED)");
    assert_eq!(protection_string(0xF0F5), "(S:WD,O:,G:RWED,W:)");
}

#[test]
fn extent_past_the_media_reads_as_zeros() {
    let mut fs = open();
    let tail = FileEntry::new_file("TAIL.SYS".into(), "/USER/TAIL.SYS".into(), 1024, 12);
    let data = fs.read_file(&tail, usize::MAX).unwrap();
    assert_eq!(data.len(), 1024);
    assert!(data.iter().all(|&c| c == 0));
}

#[test]
fn indexf_extension_header_past_the_first_sixteen_is_reachable() {
    // INDEXF.SYS's primary maps VBN 16-30 at LBN 42 too; its extension header 20 (VBN 23) sits there.
    let mut img = sample_volume();
    let put = |img: &mut Vec<u8>, lbn: u64, data: &[u8]| {
        let o = lbn as usize * BLOCK;
        img[o..o + BLOCK].fill(0);
        img[o..o + data.len()].copy_from_slice(data);
    };
    put(
        &mut img,
        HDR_LBN,
        &header(
            1,
            20,
            &[(0, 2), (IBMAP_LBN as u32, 13), (42, 15)],
            30 * 512,
            false,
        ),
    );
    put(&mut img, 49, &header(20, 0, &[(57, 1)], 0, false));
    let mut fs =
        OdsFilesystem::open(Cursor::new(img), 0).expect("open with a far extension header");
    let root = fs.root().unwrap();
    assert!(fs
        .list_directory(&root)
        .unwrap()
        .iter()
        .any(|e| e.name == "USER"));
}
