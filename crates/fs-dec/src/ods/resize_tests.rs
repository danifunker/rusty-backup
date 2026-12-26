use super::super::tests::{header, sample_volume};
use super::*;
use disk_core::filesystem::EditableFilesystem;
use std::io::Cursor;

const VOL: usize = 128;

/// The read tests' volume at 128 blocks, made whole enough to check clean: a real storage
/// control block, the home block's first checksum, headers 1-12 that exist marked in use, and
/// every cluster a file holds marked taken.
pub(crate) fn clean_image() -> Vec<u8> {
    let mut img = sample_volume();
    img.resize(VOL * BLOCK, 0);
    let put = |img: &mut Vec<u8>, lbn: usize, data: &[u8]| {
        img[lbn * BLOCK..(lbn + 1) * BLOCK].fill(0);
        img[lbn * BLOCK..lbn * BLOCK + data.len()].copy_from_slice(data);
    };
    put(
        &mut img,
        3,
        &header(1, 0, &[(0, 2), (2, 13), (42, 10)], 25 * 512, false),
    );
    let mut ibmap = [0u8; BLOCK];
    for fid in [1u32, 2, 4, 7, 8, 9, 10, 11, 12] {
        ibmap[((fid - 1) / 8) as usize] |= 1 << ((fid - 1) % 8);
    }
    put(&mut img, 2, &ibmap);
    let mut scb = [0u8; BLOCK];
    scb[0..2].copy_from_slice(&0x0201u16.to_le_bytes());
    scb[2..4].copy_from_slice(&1u16.to_le_bytes());
    scb[4..8].copy_from_slice(&(VOL as u32).to_le_bytes());
    scb[8..12].copy_from_slice(&1u32.to_le_bytes());
    scb[12..16].copy_from_slice(&8u32.to_le_bytes());
    scb[16..20].copy_from_slice(&4u32.to_le_bytes());
    scb[20..24].copy_from_slice(&((VOL / 32) as u32).to_le_bytes());
    seal(&mut scb);
    put(&mut img, 20, &scb);
    let mut bm = [0u8; BLOCK];
    for c in 52..VOL {
        if c != 63 && c != 64 {
            bm[c / 8] |= 1 << (c % 8);
        }
    }
    put(&mut img, 21, &bm);
    let home = &mut img[BLOCK..2 * BLOCK];
    put32(home, 4, 1);
    let s1 = word_sum(home, 29);
    put16(home, 0x3A, s1);
    seal(home);
    img
}

fn check(img: &[u8]) -> disk_core::fsck::FsckResult {
    let mut fs = OdsFilesystem::open(Cursor::new(img.to_vec()), 0).unwrap();
    fs.check().unwrap()
}

/// Every file's path and contents, but the two the grow itself rewrites.
pub(crate) fn files(img: &[u8]) -> Vec<(String, Vec<u8>)> {
    let mut fs = OdsFilesystem::open(Cursor::new(img.to_vec()), 0).unwrap();
    let mut out = Vec::new();
    let mut todo = vec![fs.root().unwrap()];
    while let Some(d) = todo.pop() {
        for e in fs.list_directory(&d).unwrap() {
            match e.is_directory() {
                true => todo.push(e),
                // A grow rewrites the storage bitmap and, in INDEXF.SYS, BITMAP.SYS's header.
                false if e.name == "BITMAP.SYS" || e.name == "INDEXF.SYS" => {}
                false => {
                    let data = fs.read_file(&e, usize::MAX).unwrap();
                    out.push((e.path.clone(), data));
                }
            }
        }
    }
    out.sort();
    out
}

#[test]
fn the_test_volume_checks_clean() {
    let r = check(&clean_image());
    assert!(r.errors.is_empty(), "{:?}", r.errors);
}

#[test]
fn a_grow_the_bitmap_holds_raises_volsize_and_frees_the_new_clusters() {
    let mut img = clean_image();
    let before = files(&img);
    img.resize(1000 * BLOCK, 0);
    let plan = resize_ods_in_place(&mut Cursor::new(&mut img), 0, 1000 * BLOCK64, &mut |_| {})
        .unwrap()
        .unwrap();
    assert!(!plan.bitmap_moved);
    assert_eq!(plan.new_blocks, 1000);
    let r = check(&img);
    assert!(r.errors.is_empty(), "{:?}", r.errors);
    assert_eq!(files(&img), before);
    let mut fs = OdsFilesystem::open(Cursor::new(img.clone()), 0).unwrap();
    assert_eq!(fs.total_size(), 1000 * BLOCK64);
    assert_eq!(
        fs.free_space().ok(),
        Some((VOL as u64 - 52 - 2 + 1000 - VOL as u64) * BLOCK64)
    );
}

#[test]
fn a_grow_past_the_bitmap_moves_it_into_the_new_space() {
    let mut img = clean_image();
    let before = files(&img);
    let size = 9000u64;
    img.resize(size as usize * BLOCK, 0);
    let plan = resize_ods_in_place(&mut Cursor::new(&mut img), 0, size * BLOCK64, &mut |_| {})
        .unwrap()
        .unwrap();
    assert!(plan.bitmap_moved);
    let r = check(&img);
    assert!(r.errors.is_empty(), "{:?}", r.errors);
    assert_eq!(files(&img), before);
    let mut fs = OdsFilesystem::open(Cursor::new(img.clone()), 0).unwrap();
    let info = fs.file_info(FID_BITMAP).unwrap();
    assert_eq!(
        info.extents,
        vec![Extent {
            lbn: VOL as u64,
            count: 4
        }]
    );
    // The new bitmap's 4 blocks are taken, the old bitmap's 2 are free again.
    assert_eq!(
        fs.free_space().ok(),
        Some((VOL as u64 - 52 - 2 + 2 + size - VOL as u64 - 4) * BLOCK64)
    );
    // Still grows again with the moved bitmap.
    drop(fs);
    img.resize(12_000 * BLOCK, 0);
    resize_ods_in_place(&mut Cursor::new(&mut img), 0, 12_000 * BLOCK64, &mut |_| {}).unwrap();
    assert!(check(&img).errors.is_empty());
}

#[test]
fn a_shrink_below_the_floor_or_a_volume_that_does_not_check_clean_is_refused_before_a_write() {
    let mut img = clean_image();
    let e =
        resize_ods_in_place(&mut Cursor::new(&mut img), 0, 40 * BLOCK64, &mut |_| {}).unwrap_err();
    assert!(e.to_string().contains("at the least"), "{e}");
    // Mark a file's cluster free: the check finds it, and the grower writes nothing.
    img[21 * BLOCK + 30 / 8] |= 1 << (30 % 8);
    img.resize(1000 * BLOCK, 0);
    let before = img.clone();
    let e = resize_ods_in_place(&mut Cursor::new(&mut img), 0, 1000 * BLOCK64, &mut |_| {})
        .unwrap_err();
    assert!(e.to_string().contains("check clean"), "{e}");
    assert!(img == before);
    assert!(ods_grow_blocker(&mut Cursor::new(&img), 0).is_some());
}

#[test]
fn not_ods_is_left_alone() {
    let mut img = vec![0u8; 64 * BLOCK];
    assert!(
        resize_ods_in_place(&mut Cursor::new(&mut img), 0, 128 * BLOCK64, &mut |_| {})
            .unwrap()
            .is_none()
    );
}
