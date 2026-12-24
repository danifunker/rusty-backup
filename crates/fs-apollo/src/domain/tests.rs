use super::*;
use std::io::Cursor;

const B: usize = 4096;
const VTOC_BLOCK: u32 = 10;

fn put16(b: &mut [u8], o: usize, v: u16) {
    b[o..o + 2].copy_from_slice(&v.to_be_bytes());
}

fn put32(b: &mut [u8], o: usize, v: u32) {
    b[o..o + 4].copy_from_slice(&v.to_be_bytes());
}

fn uid(n: u8) -> [u8; 8] {
    [0x50, 0xA1, 0, n, 0, 0x02, 0xE5, 0x7B]
}

/// A VTOC entry: system type, UID, type UID, length, direct pointers, single-indirect map.
fn vtoce(systype: u8, id: u8, type_hi: u32, len: u32, direct: &[u32], fm1: u32) -> Vec<u8> {
    let mut e = vec![0u8; 0x1D0];
    e[0] = 1;
    e[E_SYSTYPE] = systype;
    put16(&mut e, E_FLAGS, FLAG_IN_USE);
    e[E_UID..E_UID + 8].copy_from_slice(&uid(id));
    put32(&mut e, E_TYPE, type_hi);
    put32(&mut e, E_LENGTH, len);
    // 2000-01-01 is 630720000 s after 1980; clockh counts 0.262144 s.
    put32(
        &mut e,
        E_DTM,
        (630_720_000u64 * 1_000_000 / CLOCKH_MICROS) as u32,
    );
    put32(&mut e, E_FILEMAP1, fm1);
    for (i, &d) in direct.iter().enumerate() {
        put32(&mut e, E_DIRECT + i * 4, d);
    }
    e
}

fn dir_entry_object(name: &str, id: u8, vtocx: u32) -> Vec<u8> {
    let mut e = vec![0u8; 0x10 + name.len()];
    e[0] = 2;
    e[1] = name.len() as u8;
    e[4..12].copy_from_slice(&uid(id));
    put32(&mut e, 0x0C, vtocx);
    e[0x10..].copy_from_slice(name.as_bytes());
    e
}

fn dir_entry_link(name: &str, target: &str) -> Vec<u8> {
    let mut e = vec![0u8; 0x0C + name.len() + target.len()];
    e[0] = 4;
    e[1] = name.len() as u8;
    put16(&mut e, 2, target.len() as u16);
    put16(&mut e, 4, 0xFFFF);
    e[0x0C..0x0C + name.len()].copy_from_slice(name.as_bytes());
    e[0x0C + name.len()..].copy_from_slice(target.as_bytes());
    e
}

/// One directory page with the given entries (page 0 carries a root area).
fn dir_page(page_no: u16, entries: &[Vec<u8>]) -> Vec<u8> {
    let mut p = vec![0u8; B];
    put16(&mut p, 0, 0x0005);
    put16(&mut p, 0x0A, page_no);
    put16(&mut p, 0x0C, 0xFFFF);
    let index_base = if page_no == 0 {
        put16(&mut p, 0x14, 0x70);
        0x12 + 0x70
    } else {
        0x12
    };
    let mut heap = B;
    let mut idx = index_base;
    for e in entries {
        heap = (heap - e.len()) & !3;
        p[heap..heap + e.len()].copy_from_slice(e);
        put16(&mut p, idx, heap as u16);
        idx += 2;
    }
    put16(&mut p, 0x0E, idx as u16);
    put16(&mut p, 0x10, heap as u16);
    p
}

fn vtocx(index: u32) -> u32 {
    VTOC_BLOCK << 4 | index
}

/// LV: label at 0, VTOCE block 10 (root, a uasc file, a big file, subdir), data from block 20.
fn sample_lv() -> Vec<u8> {
    let blocks = 200 + 64 + 2;
    let mut img = vec![0u8; blocks * B];
    let mut put =
        |blk: usize, data: &[u8]| img[blk * B..blk * B + data.len()].copy_from_slice(data);
    let mut label = vec![0u8; B];
    put16(&mut label, 0, 1);
    label[LV_NAME..LV_NAME + 32].copy_from_slice(b"TESTLV                          ");
    put32(&mut label, 0x2C, blocks as u32);
    put32(&mut label, 0x30, 100);
    put32(&mut label, LV_VTOC_ROOT, vtocx(0));
    put(0, &label);

    let mut vb = vec![0u8; B];
    put16(&mut vb, 4, 4);
    let entries = [
        vtoce(2, 1, 0, B as u32, &[20], 0),
        vtoce(0, 2, TYPE_UASC, 32 + 12, &[21], 0),
        // 66 pages: 64 direct (blocks 100..163) and two through the single-indirect map at 30.
        vtoce(
            0,
            3,
            0x321,
            66 * B as u32 - 7,
            &(100..164).collect::<Vec<u32>>(),
            30,
        ),
        vtoce(1, 4, 0x312, 2 * B as u32, &[22, 23], 0),
    ];
    for (i, e) in entries.iter().enumerate() {
        vb[8 + i * 0x1D0..8 + (i + 1) * 0x1D0].copy_from_slice(e);
    }
    put32(&mut vb, B - 8, VTOCE_BLOCK_MAGIC);
    put32(&mut vb, B - 4, VTOC_BLOCK);
    put(VTOC_BLOCK as usize, &vb);

    put(
        20,
        &dir_page(
            0,
            &[
                dir_entry_link("\0", ""),
                dir_entry_link("bin", "$(SYSTYPE)/bin"),
                dir_entry_object("big", 3, vtocx(2)),
                dir_entry_object("hello.txt", 2, vtocx(1)),
                dir_entry_object("sub", 4, vtocx(3)),
            ],
        ),
    );
    let mut uasc = vec![0u8; B];
    put16(&mut uasc, 0, 32);
    uasc[32..44].copy_from_slice(b"hello apollo");
    put(21, &uasc);
    // "sub": an interior root page 0 whose children are leaf pages 1 (in block 23).
    let mut interior = dir_entry_object("\0", 0, 0);
    interior.truncate(5);
    interior[0] = 1;
    interior[1] = 1;
    put16(&mut interior, 2, 1);
    interior[4] = 0;
    put(22, &dir_page(0, &[interior]));
    put(
        23,
        &dir_page(
            1,
            &[
                dir_entry_object("deep", 2, vtocx(1)),
                dir_entry_object("stale", 9, vtocx(1)),
            ],
        ),
    );

    let mut map = vec![0u8; B];
    put32(&mut map, 0, 0x8000_0000 | 200);
    put32(&mut map, 4, 201);
    put(30, &map);
    for p in 0..66u8 {
        let blk = if p < 64 {
            100 + p as usize
        } else {
            200 + (p as usize - 64)
        };
        put(blk, &vec![p; B]);
    }
    img
}

fn open() -> DomainFilesystem<Cursor<Vec<u8>>> {
    DomainFilesystem::open(Cursor::new(sample_lv()), 0).expect("open")
}

#[test]
fn probes_block_size_and_label() {
    assert_eq!(probe(&mut Cursor::new(sample_lv()), 0), Some(4096));
    let mut bad = sample_lv();
    bad[VTOC_BLOCK as usize * B + B - 1] ^= 1;
    assert_eq!(probe(&mut Cursor::new(bad), 0), None);
    let fs = open();
    assert_eq!(fs.volume_label(), Some("TESTLV"));
    assert_eq!(fs.block_size(), 4096);
    assert_eq!(fs.used_size(), fs.total_size() - 100 * B as u64);
}

#[test]
fn lists_objects_and_links() {
    let mut fs = open();
    let root = fs.root().unwrap();
    let list = fs.list_directory(&root).unwrap();
    let names: Vec<&str> = list.iter().map(|e| e.name.as_str()).collect();
    assert_eq!(names, vec!["bin", "big", "hello.txt", "sub"]);
    assert_eq!(list[0].symlink_target.as_deref(), Some("$(SYSTYPE)/bin"));
    assert!(list[3].is_directory());
    let hello = &list[2];
    assert_eq!(hello.path, "/hello.txt");
    assert_eq!(hello.size, 12, "uasc header hidden");
    assert_eq!(hello.native_attrs.as_deref(), Some("type uasc"));
    let clockh = 630_720_000u64 * 1_000_000 / CLOCKH_MICROS;
    assert_eq!(
        hello.modified_unix,
        Some(APOLLO_EPOCH_UNIX + clockh * CLOCKH_MICROS / 1_000_000)
    );
    assert_eq!(fs.read_file(hello, usize::MAX).unwrap(), b"hello apollo");
}

#[test]
fn indirect_map_pages_and_flag_bit() {
    let mut fs = open();
    let root = fs.root().unwrap();
    let big = fs
        .list_directory(&root)
        .unwrap()
        .into_iter()
        .find(|e| e.name == "big")
        .unwrap();
    assert_eq!(big.size, 66 * B as u64 - 7);
    let mut out = Vec::new();
    assert_eq!(fs.write_file_to(&big, &mut out).unwrap(), big.size);
    for p in 0..66usize {
        let end = ((p + 1) * B).min(out.len());
        assert!(out[p * B..end].iter().all(|&c| c == p as u8), "page {p}");
    }
}

#[test]
fn interior_pages_and_stale_hints() {
    let mut fs = open();
    let root = fs.root().unwrap();
    let sub = fs
        .list_directory(&root)
        .unwrap()
        .into_iter()
        .find(|e| e.name == "sub")
        .unwrap();
    let list = fs.list_directory(&sub).unwrap();
    assert_eq!(list.len(), 2);
    assert_eq!(list[0].path, "/sub/deep");
    assert_eq!(list[0].size, 12);
    assert_eq!(
        list[1].special_type.as_deref(),
        Some("VTOC hint names another object")
    );
}

/// The same volume as a header-keeping controller stores it: a 32-byte header per 1024 bytes.
fn with_headers(flat: &[u8]) -> Vec<u8> {
    let mut out = Vec::new();
    for (i, sector) in flat.chunks(1024).enumerate() {
        let mut hdr = [0u8; 32];
        put32(&mut hdr, 28, (i / 4) as u32);
        out.extend_from_slice(&hdr);
        out.extend_from_slice(sector);
    }
    out
}

#[test]
fn reads_through_sector_headers() {
    let img = with_headers(&sample_lv());
    assert_eq!(
        probe_layout(&mut Cursor::new(img.clone()), 0),
        Some((4096, 32))
    );
    let mut fs = DomainFilesystem::open(Cursor::new(img), 0).expect("open");
    let mut flat = open();
    let root = fs.root().unwrap();
    let list = fs.list_directory(&root).unwrap();
    let flat_root = flat.root().unwrap();
    let flat_list = flat.list_directory(&flat_root).unwrap();
    let names = |l: &[FileEntry]| {
        l.iter()
            .map(|e| (e.name.clone(), e.size))
            .collect::<Vec<_>>()
    };
    assert_eq!(names(&list), names(&flat_list));
    for e in list.iter().filter(|e| e.is_file()) {
        assert_eq!(
            fs.read_file(e, usize::MAX).unwrap(),
            flat.read_file(e, usize::MAX).unwrap()
        );
    }
    assert_eq!(
        block_pos(100, 2, 4096, 32, 1025),
        100 + 8 * 1056 + 1056 + 32 + 1
    );
}
