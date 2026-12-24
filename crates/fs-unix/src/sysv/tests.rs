use super::*;
use std::io::Cursor;

/// A 64-block big-endian volume: inodes in blocks 2-3, root dir in 10, a file in 11 + 12,
/// a big file through the single-indirect block 20 (data 21 + 22).
pub(crate) fn volume(flavor: SysvFlavor, be: bool) -> Vec<u8> {
    let mut d = vec![0u8; 64 * 512];
    let p16 = |d: &mut Vec<u8>, o: usize, v: u16| {
        d[o..o + 2].copy_from_slice(&if be { v.to_be_bytes() } else { v.to_le_bytes() })
    };
    let p32 = |d: &mut Vec<u8>, o: usize, v: u32| {
        d[o..o + 4].copy_from_slice(&if be { v.to_be_bytes() } else { v.to_le_bytes() })
    };
    let sb = 512;
    p16(&mut d, sb, 4);
    // x86 aligns s_fsize to 4 bytes; 68k packs it at 2.
    let x86 = !be && flavor == SysvFlavor::SystemV;
    p32(&mut d, sb + if x86 { 4 } else { 2 }, 64);
    let (magic_at, magic, tfree) = match flavor {
        SysvFlavor::SystemV if !be => (504, SYSV_MAGIC, 432),
        SysvFlavor::SystemV => (504, SYSV_MAGIC, 426),
        SysvFlavor::Xenix => (496, XENIX_MAGIC, 418),
    };
    p32(&mut d, sb + magic_at, magic);
    p32(&mut d, sb + magic_at + 4, 1);
    p32(&mut d, sb + tfree, 30);
    let addr = |d: &mut Vec<u8>, ino: usize, k: usize, a: u32| {
        let o = 1024 + (ino - 1) * 64 + 12 + 3 * k;
        let b = a.to_be_bytes();
        let three = if be {
            [b[1], b[2], b[3]]
        } else {
            [b[3], b[2], b[1]]
        };
        d[o..o + 3].copy_from_slice(&three);
    };
    let inode = |d: &mut Vec<u8>, ino: usize, mode: u16, size: u32| {
        let o = 1024 + (ino - 1) * 64;
        p16(d, o, mode);
        p16(d, o + 2, 1);
        p16(d, o + 4, 3);
        p32(d, o + 8, size);
        p32(d, o + 56, 500_000_000);
    };
    inode(&mut d, 2, 0o040755, 5 * 16);
    addr(&mut d, 2, 0, 10);
    inode(&mut d, 3, 0o100644, 600);
    addr(&mut d, 3, 0, 11);
    addr(&mut d, 3, 1, 12);
    inode(&mut d, 4, 0o020666, 0);
    inode(&mut d, 5, 0o100644, 12 * 512);
    for k in 0..10 {
        addr(&mut d, 5, k, 30 + k as u32);
    }
    addr(&mut d, 5, 10, 20);
    p32(&mut d, 20 * 512, 21);
    p32(&mut d, 20 * 512 + 4, 22);
    for (i, (ino, name)) in [(2u16, "."), (2, ".."), (3, "hello"), (4, "tty"), (5, "big")]
        .iter()
        .enumerate()
    {
        let o = 10 * 512 + i * 16;
        p16(&mut d, o, *ino);
        d[o + 2..o + 2 + name.len()].copy_from_slice(name.as_bytes());
    }
    d[11 * 512..12 * 512].fill(b'A');
    d[12 * 512..13 * 512].fill(b'B');
    for k in 0..10 {
        d[(30 + k) * 512..(31 + k) * 512].fill(b'0' + k as u8);
    }
    d[21 * 512..22 * 512].fill(b'x');
    d[22 * 512..23 * 512].fill(b'y');
    d
}

#[test]
fn both_flavours_both_byte_orders() {
    for (flavor, be) in [
        (SysvFlavor::SystemV, true),
        (SysvFlavor::SystemV, false),
        (SysvFlavor::Xenix, true),
    ] {
        {
            let img = volume(flavor, be);
            assert!(looks_like_sysv(&mut Cursor::new(&img), 0));
            let mut fs = SysvFilesystem::open(Cursor::new(img), 0).expect("open");
            assert_eq!(fs.superblock().flavor, flavor);
            assert_eq!(fs.superblock().big_endian, be);
            assert_eq!(fs.used_size(), (64 - 30) * 512);
            let root = fs.root().unwrap();
            let list = fs.list_directory(&root).unwrap();
            let names: Vec<&str> = list.iter().map(|e| e.name.as_str()).collect();
            assert_eq!(names, vec!["hello", "tty", "big"]);
            assert_eq!(list[0].modified_unix, Some(500_000_000));
            assert_eq!(list[0].mode, Some(0o100644));
            let data = fs.read_file(&list[0], usize::MAX).unwrap();
            assert_eq!(data.len(), 600);
            assert!(
                data[..512].iter().all(|&c| c == b'A') && data[512..].iter().all(|&c| c == b'B')
            );
            assert_eq!(list[1].special_type.as_deref(), Some("character device"));
            let mut big = Vec::new();
            fs.write_file_to(&list[2], &mut big).unwrap();
            assert_eq!(big.len(), 12 * 512);
            assert_eq!(big[9 * 512], b'9');
            assert_eq!(big[10 * 512], b'x', "single-indirect block");
            assert_eq!(big[11 * 512], b'y');
        }
    }
}

#[test]
fn rejects_without_magic() {
    let mut img = volume(SysvFlavor::SystemV, true);
    img[512 + 504] = 0;
    assert!(!looks_like_sysv(&mut Cursor::new(img), 0));
}

#[test]
fn little_endian_xenix_is_not_claimed() {
    // Only the 68k Xenix layout is known; an x86 one must not be misread.
    let img = volume(SysvFlavor::Xenix, false);
    assert!(!looks_like_sysv(&mut Cursor::new(img), 0));
}

#[test]
fn a_size_past_the_triple_indirect_range_is_an_error_not_a_panic() {
    let mut img = volume(SysvFlavor::SystemV, true);
    // Inode 3: size 4 GiB - 1 and a triple-indirect pointer to block 20.
    let o = 1024 + 2 * 64;
    img[o + 8..o + 12].copy_from_slice(&u32::MAX.to_be_bytes());
    img[o + 12 + 3 * 12..o + 12 + 3 * 13].copy_from_slice(&[0, 0, 20]);
    let mut fs = SysvFilesystem::open(Cursor::new(img), 0).unwrap();
    let root = fs.root().unwrap();
    let hello = fs
        .list_directory(&root)
        .unwrap()
        .into_iter()
        .find(|e| e.name == "hello")
        .unwrap();
    let mut sink = std::io::sink();
    assert!(fs.write_file_to(&hello, &mut sink).is_err());
}
