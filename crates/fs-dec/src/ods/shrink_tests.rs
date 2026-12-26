use super::super::resize::resize_ods_in_place;
use super::super::resize::tests::{clean_image, files};
use super::*;
use disk_core::filesystem::{CreateFileOptions, EditableFilesystem};
use std::io::Cursor;

fn check(img: &[u8]) -> disk_core::fsck::FsckResult {
    let mut fs = OdsFilesystem::open(Cursor::new(img.to_vec()), 0).unwrap();
    fs.check().unwrap()
}

fn pattern(n: usize, seed: u8) -> Vec<u8> {
    (0..n).map(|i| (i as u8).wrapping_mul(31) ^ seed).collect()
}

/// The clean volume grown to `size` blocks, with a file left near its end: two files written
/// before it are deleted again, so the low space it skipped is free.
fn with_a_file_at_the_end(size: u64) -> (Vec<u8>, u64) {
    let mut img = clean_image();
    img.resize(size as usize * BLOCK, 0);
    resize_ods_in_place(&mut Cursor::new(&mut img), 0, size * BLOCK64, &mut |_| {}).unwrap();
    let mut fs = OdsFilesystem::open(Cursor::new(img), 0).unwrap();
    let root = fs.root().unwrap();
    let opts = CreateFileOptions::default();
    let mut made = Vec::new();
    for (name, blocks, seed) in [("A.DAT", 60, 1u8), ("B.DAT", 200, 2), ("C.DAT", 100, 3)] {
        let data = pattern(blocks * BLOCK, seed);
        let e = fs
            .create_file(&root, name, &mut data.as_slice(), data.len() as u64, &opts)
            .unwrap();
        made.push(e);
    }
    fs.sync_metadata().unwrap();
    let c_lbn = fs.file_info(made[2].location as u32).unwrap().extents[0].lbn;
    for e in &made[..2] {
        fs.delete_entry(&root, e).unwrap();
    }
    fs.sync_metadata().unwrap();
    (fs.reader.into_inner(), c_lbn)
}

/// An Alpha boot block naming `count` blocks at `lbn`, checksum and all.
fn boot_block(img: &mut [u8], lbn: u64, count: u64) {
    let b = &mut img[..BLOCK];
    b[BOOT_COUNT..BOOT_COUNT + 8].copy_from_slice(&count.to_le_bytes());
    b[BOOT_LBN..BOOT_LBN + 8].copy_from_slice(&lbn.to_le_bytes());
    let sum = boot_sum(b);
    b[BOOT_CHECKSUM..BOOT_CHECKSUM + 8].copy_from_slice(&sum.to_le_bytes());
}

#[test]
fn a_shrink_moves_the_files_past_the_end_and_checks_clean() {
    let (mut img, c_lbn) = with_a_file_at_the_end(1000);
    assert!(c_lbn > 300, "C.DAT starts at {c_lbn}");
    boot_block(&mut img, c_lbn + 4, 10);
    let before = files(&img);
    assert!(before.iter().any(|(p, _)| p == "/C.DAT"));
    let floor = ods_shrink_floor(&mut Cursor::new(&img), 0).unwrap();
    assert!(floor < 300 * BLOCK64, "floor {floor}");
    let plan = resize_ods_in_place(&mut Cursor::new(&mut img), 0, 250 * BLOCK64, &mut |_| {})
        .unwrap()
        .unwrap();
    assert_eq!((plan.old_blocks, plan.new_blocks), (1000, 250));
    img.truncate(250 * BLOCK);
    let r = check(&img);
    assert!(r.errors.is_empty(), "{:?}", r.errors);
    assert_eq!(files(&img), before);
    let mut fs = OdsFilesystem::open(Cursor::new(img.clone()), 0).unwrap();
    assert_eq!(fs.total_size(), 250 * BLOCK64);
    let root = fs.root().unwrap();
    let c = fs.list_directory(&root).unwrap();
    let c = c.iter().find(|e| e.name == "C.DAT").unwrap();
    let new_lbn = fs.file_info(c.location as u32).unwrap().extents[0].lbn;
    assert!(new_lbn < 250);
    // The boot block follows the bootstrap it names, and its checksum still sums.
    assert_eq!(u64le(&img, BOOT_LBN), new_lbn + 4);
    assert_eq!(boot_sum(&img), u64le(&img, BOOT_CHECKSUM));
}

#[test]
fn a_shrink_to_the_floor_fits_and_one_below_it_is_refused_before_a_write() {
    let (mut img, _) = with_a_file_at_the_end(1000);
    let floor = ods_shrink_floor(&mut Cursor::new(&img), 0).unwrap();
    let before = img.clone();
    let e = resize_ods_in_place(&mut Cursor::new(&mut img), 0, floor - BLOCK64, &mut |_| {})
        .unwrap_err();
    assert!(e.to_string().contains("at the least"), "{e}");
    assert!(img == before);
    let want = files(&img);
    resize_ods_in_place(&mut Cursor::new(&mut img), 0, floor, &mut |_| {}).unwrap();
    img.truncate(floor as usize);
    assert!(check(&img).errors.is_empty());
    assert_eq!(files(&img), want);
    // And it grows back afterwards.
    img.resize(2000 * BLOCK, 0);
    resize_ods_in_place(&mut Cursor::new(&mut img), 0, 2000 * BLOCK64, &mut |_| {}).unwrap();
    assert!(check(&img).errors.is_empty());
    assert_eq!(files(&img), want);
}

#[test]
fn a_shrink_with_nothing_to_move_only_cuts_the_bitmap() {
    let mut img = clean_image();
    let before = files(&img);
    let plan = resize_ods_in_place(&mut Cursor::new(&mut img), 0, 66 * BLOCK64, &mut |_| {})
        .unwrap()
        .unwrap();
    assert_eq!(plan.new_blocks, 66);
    img.truncate(66 * BLOCK);
    assert!(check(&img).errors.is_empty());
    assert_eq!(files(&img), before);
}

#[test]
fn a_shrink_cuts_bitmap_sys_back_to_the_size_init_gives_it() {
    let mut img = clean_image();
    let before = files(&img);
    img.resize(9000 * BLOCK, 0);
    resize_ods_in_place(&mut Cursor::new(&mut img), 0, 9000 * BLOCK64, &mut |_| {}).unwrap();
    let bitmap = |img: &[u8]| {
        let mut fs = OdsFilesystem::open(Cursor::new(img.to_vec()), 0).unwrap();
        fs.file_info(FID_BITMAP).unwrap().extents
    };
    assert_eq!(bitmap(&img)[0].count, 4);
    resize_ods_in_place(&mut Cursor::new(&mut img), 0, 300 * BLOCK64, &mut |_| {}).unwrap();
    img.truncate(300 * BLOCK);
    // One control block and one bitmap block cover 300 one-block clusters.
    assert_eq!(bitmap(&img).iter().map(|x| x.count).sum::<u64>(), 2);
    let raw = {
        let mut fs = OdsFilesystem::open(Cursor::new(img.clone()), 0).unwrap();
        let vbn = fs.home.ibmapvbn as u64 + fs.home.ibmapsize as u64 + FID_BITMAP as u64 - 1;
        let lbn = OdsFilesystem::<Cursor<Vec<u8>>>::vbn_to_lbn(&fs.indexf, vbn).unwrap();
        let mut b = [0u8; BLOCK];
        fs.read_lbn(lbn, &mut b).unwrap();
        b
    };
    assert_eq!(get_swapped(&raw, FH2_HIBLK), 2);
    assert_eq!(get_swapped(&raw, FH2_EFBLK), 3);
    let r = check(&img);
    assert!(r.errors.is_empty(), "{:?}", r.errors);
    assert_eq!(files(&img), before);
}
