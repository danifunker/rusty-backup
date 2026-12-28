use super::*;
use std::io::Cursor;

const AGF: u64 = 64;

fn put(d: &mut [u8], o: usize, v: u32) {
    d[o..o + 4].copy_from_slice(&v.to_be_bytes());
}

fn set_bit(d: &mut [u8], at: usize, bit: u64) {
    d[at + (bit / 8) as usize] |= 0x80 >> (bit % 8);
}

/// A 4-group fsv3p volume (64 4 KiB fragments and 64 inodes a group). The disk map is version 0,
/// one group a page; the inode map version 1, two groups a page. Data and an inode sit in group 1.
fn volume() -> Vec<u8> {
    let mut d = vec![0u8; (4 * AGF * 4096) as usize];
    let sb = 4096;
    put(&mut d, sb, crate::jfs1::JFS1_MAGIC_V3P);
    put(&mut d, sb + 8, AGF as u32);
    put(&mut d, sb + 16, (4 * AGF * 8) as u32);
    put(&mut d, sb + 52, 4096);
    put(&mut d, sb + 56, 64);
    let copy = d[sb..sb + 64].to_vec();
    d[31 * 4096..31 * 4096 + 64].copy_from_slice(&copy);
    let ino = |d: &mut Vec<u8>, n: usize, size: u32, frags: &[u32]| {
        let o = 32 * 4096 + n * 128;
        put(d, o + 20, size);
        for (i, f) in frags.iter().enumerate() {
            put(d, o + 80 + i * 4, *f);
        }
    };
    ino(&mut d, 1, 8192, &[1, 31]);
    ino(&mut d, 4, 4096, &[7]);
    ino(&mut d, 5, 3 * 4096, &[10, 11, 12]);
    ino(&mut d, 6, 4 * 4096, &[14, 15, 16, 17]);
    // Disk map, version 0: a 512-byte header on every page, then the working bitmap.
    for (p, f) in (14..18).enumerate() {
        let at = f * 4096;
        put(&mut d, at + 8, AGF as u32);
        put(&mut d, at + 12, 1);
        let mut used = Vec::new();
        let start = p as u64 * AGF;
        if p == 0 {
            used.extend(0..34u64);
        } else {
            used.extend([start, start + 1]);
        }
        if p == 1 {
            used.extend([start + 6, start + 7, start + 8]);
        }
        for u in used {
            set_bit(&mut d, at + 512, u - start);
        }
    }
    let used = 34 + 3 * 2 + 3;
    let h = 14 * 4096;
    put(&mut d, h, (4 * AGF) as u32);
    put(&mut d, h + 4, (4 * AGF - used) as u32);
    put(&mut d, h + 16, 4);
    put(&mut d, h + 24, 1);
    // Inode map, version 1: a control page, then bitmap pages of two groups each.
    let h = 10 * 4096;
    put(&mut d, h, (4 * 64) as u32);
    put(&mut d, h + 4, (4 * 64 - 10) as u32);
    put(&mut d, h + 8, 64);
    put(&mut d, h + 12, 2);
    put(&mut d, h + 16, 4);
    put(&mut d, h + 36, 1);
    for i in (0..9).chain([64 + 3]) {
        set_bit(&mut d, 11 * 4096, i);
    }
    d
}

#[test]
fn finds_the_last_group_in_use_and_trims_to_it() {
    let mut img = volume();
    let t = trim_info(&mut Cursor::new(&img), 0).unwrap();
    assert_eq!(
        t,
        Jfs1Trim {
            ags: 4,
            min_ags: 2,
            step: 2,
            ag_bytes: AGF * 4096
        }
    );
    trim(&mut Cursor::new(&mut img), 0, 2).unwrap();
    assert_eq!(
        be32(&img, 4096 + 16),
        (2 * AGF * 8) as u32,
        "superblock size"
    );
    assert_eq!(be32(&img, 31 * 4096 + 16), (2 * AGF * 8) as u32, "its copy");
    let h = 14 * 4096;
    assert_eq!((be32(&img, h), be32(&img, h + 16)), ((2 * AGF) as u32, 2));
    assert_eq!(
        be32(&img, h + 4),
        (2 * AGF - 34 - 2 - 3) as u32,
        "groups 2 and 3 leave with their free fragments"
    );
    let h = 10 * 4096;
    assert_eq!((be32(&img, h), be32(&img, h + 4)), (128, 118));
    let again = trim_info(&mut Cursor::new(&img), 0).unwrap();
    assert_eq!((again.ags, again.min_ags), (2, 2));
}

#[test]
fn refuses_a_cut_past_data_or_off_a_page_boundary() {
    let mut img = volume();
    assert!(
        trim(&mut Cursor::new(&mut img), 0, 1).is_err(),
        "group 1 holds data"
    );
    let before = img.clone();
    assert!(
        trim(&mut Cursor::new(&mut img), 0, 3).is_err(),
        "the inode map pages hold two groups"
    );
    assert_eq!(img, before, "a refused trim writes nothing");
}

/// `JFS_GROW=image:offset:groups` grows that volume in place and prints what it did.
#[test]
fn grow_from_env() {
    let Ok(spec) = std::env::var("JFS_GROW") else {
        return;
    };
    let mut it = spec.split(':');
    let (path, off, ags) = (it.next().unwrap(), it.next().unwrap(), it.next().unwrap());
    let mut f = std::fs::OpenOptions::new()
        .read(true)
        .write(true)
        .open(path)
        .unwrap();
    let off: u64 = off.parse().unwrap();
    println!("before: {:?}", grow_info(&mut f, off));
    println!("grow: {:?}", grow(&mut f, off, ags.parse().unwrap()));
    println!(
        "after: {:?} {:?}",
        grow_info(&mut f, off),
        trim_info(&mut f, off)
    );
}
