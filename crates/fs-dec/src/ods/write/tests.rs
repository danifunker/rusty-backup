use super::super::tests::{header, sample_volume};
use super::*;
use std::io::Cursor;

const VOL: usize = 128;

/// The read tests' volume grown to 128 blocks: INDEXF.SYS gains header slots 13-22 at LBN 42-51,
/// every header up to 12 is marked in use, and clusters 52-127 are free.
fn editable_image() -> Vec<u8> {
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
    ibmap[0] = 0xFF;
    ibmap[1] = 0x0F;
    put(&mut img, 2, &ibmap);
    let mut scb = [0u8; BLOCK];
    scb[4..8].copy_from_slice(&(VOL as u32).to_le_bytes());
    put(&mut img, 20, &scb);
    let mut bm = [0u8; BLOCK];
    for c in 52..VOL {
        bm[c / 8] |= 1 << (c % 8);
    }
    put(&mut img, 21, &bm);
    img
}

fn editable() -> OdsFilesystem<Cursor<Vec<u8>>> {
    OdsFilesystem::open(Cursor::new(editable_image()), 0).expect("open")
}

fn reopen(fs: OdsFilesystem<Cursor<Vec<u8>>>) -> OdsFilesystem<Cursor<Vec<u8>>> {
    OdsFilesystem::open(Cursor::new(fs.reader.into_inner()), 0).expect("reopen")
}

fn find(fs: &mut OdsFilesystem<Cursor<Vec<u8>>>, dir: &FileEntry, name: &str) -> FileEntry {
    fs.list_directory(dir)
        .unwrap()
        .into_iter()
        .find(|e| e.name == name)
        .unwrap_or_else(|| panic!("{name} not in {}", dir.path))
}

fn names(fs: &mut OdsFilesystem<Cursor<Vec<u8>>>, dir: &FileEntry) -> Vec<String> {
    fs.list_directory(dir)
        .unwrap()
        .into_iter()
        .map(|e| e.name)
        .collect()
}

#[test]
fn create_read_back_and_delete() {
    let mut fs = editable();
    let free0 = fs.free_space().unwrap();
    let root = fs.root().unwrap();
    let user = find(&mut fs, &root, "USER");
    let data: Vec<u8> = (0..3000u32).map(|i| (i % 253) as u8).collect();
    fs.create_file(
        &user,
        "notes.txt",
        &mut &data[..],
        data.len() as u64,
        &Default::default(),
    )
    .unwrap();
    let sub = fs
        .create_directory(&root, "rbtest", &Default::default())
        .unwrap();
    assert_eq!(sub.name, "RBTEST");
    fs.create_file(&sub, "readme", &mut &b"inside"[..], 6, &Default::default())
        .unwrap();
    fs.sync_metadata().unwrap();
    assert_eq!(fs.free_space().unwrap(), free0 - (6 + 1 + 1) * BLOCK64);

    let mut fs = reopen(fs);
    let root = fs.root().unwrap();
    assert_eq!(
        names(&mut fs, &root),
        vec!["BITMAP.SYS", "INDEXF.SYS", "RBTEST", "USER"]
    );
    let user = find(&mut fs, &root, "USER");
    assert_eq!(
        names(&mut fs, &user),
        vec![
            "BIG.DAT",
            "HELLO.TXT",
            "HELLO.TXT;1",
            "NOTES.TXT",
            "README",
            "TAIL.SYS"
        ]
    );
    let notes = find(&mut fs, &user, "NOTES.TXT");
    assert_eq!(fs.read_file(&notes, usize::MAX).unwrap(), data);
    assert_eq!(
        (notes.uid, notes.gid),
        (Some(4), Some(1)),
        "owner from the parent"
    );
    let sub = find(&mut fs, &root, "RBTEST");
    assert!(sub.is_directory());
    let readme = find(&mut fs, &sub, "README");
    assert_eq!(fs.read_file(&readme, usize::MAX).unwrap(), b"inside");

    // The headers are real: backlink, name, and the index bit.
    let h = fs.raw_header(notes.location as u32).unwrap();
    assert_eq!(fid_number(&h, 0x42), 7);
    assert_eq!(&h[IDENT_OFF..IDENT_OFF + 20], b"NOTES.TXT;1         ");
    assert_eq!(u32le(&h, 0x4C), 7, "highwater = hiblk + 1");

    assert!(fs.delete_entry(&root, &sub).is_err(), "not empty");
    fs.delete_entry(&sub, &readme).unwrap();
    fs.delete_entry(&root, &sub).unwrap();
    fs.delete_entry(&user, &notes).unwrap();
    assert_eq!(fs.free_space().unwrap(), free0);
    let mut fs = reopen(fs);
    let root = fs.root().unwrap();
    assert_eq!(
        names(&mut fs, &root),
        vec!["BITMAP.SYS", "INDEXF.SYS", "USER"]
    );
    // The freed slot is reused with the next sequence number.
    let again = fs
        .create_file(&root, "again.dat", &mut &b"x"[..], 1, &Default::default())
        .unwrap();
    let h = fs.raw_header(again.location as u32).unwrap();
    assert_eq!(fid_number(&h, 8), 13);
    assert_eq!(u16le(&h, 10), 2);
}

#[test]
fn a_directory_outgrows_its_block_and_moves() {
    let mut fs = editable();
    let root = fs.root().unwrap();
    let d = fs
        .create_directory(&root, "many", &Default::default())
        .unwrap();
    // 80-character names: six of them fill more than one 512-byte block.
    let made: Vec<String> = (0..7)
        .map(|i| format!("{}{i}.{}", "N".repeat(38), "T".repeat(39)))
        .collect();
    for n in &made {
        fs.create_file(&d, n, &mut &b""[..], 0, &Default::default())
            .unwrap();
    }
    let info = fs.file_info(d.location as u32).unwrap();
    assert!(info.size > BLOCK64, "spans blocks: {}", info.size);
    let mut fs = reopen(fs);
    let root = fs.root().unwrap();
    let d = find(&mut fs, &root, "MANY");
    let mut want = made.clone();
    want.sort();
    assert_eq!(names(&mut fs, &d), want);
    let free_before = fs.free_space().unwrap();
    for e in fs.list_directory(&d).unwrap() {
        fs.delete_entry(&d, &e).unwrap();
    }
    assert!(names(&mut fs, &d).is_empty());
    assert_eq!(
        fs.free_space().unwrap(),
        free_before,
        "empty files hold no blocks"
    );
}

#[test]
fn fragmented_free_space_gives_several_extents() {
    let mut img = editable_image();
    // Leave only every other cluster free from 52.
    for c in (53..VOL).step_by(2) {
        img[21 * BLOCK + c / 8] &= !(1 << (c % 8));
    }
    let mut fs = OdsFilesystem::open(Cursor::new(img), 0).unwrap();
    let root = fs.root().unwrap();
    let data = vec![0x5Au8; 5 * BLOCK];
    let f = fs
        .create_file(
            &root,
            "frag.bin",
            &mut &data[..],
            data.len() as u64,
            &Default::default(),
        )
        .unwrap();
    assert_eq!(fs.file_info(f.location as u32).unwrap().extents.len(), 5);
    let mut fs = reopen(fs);
    let root = fs.root().unwrap();
    let f = find(&mut fs, &root, "FRAG.BIN");
    assert_eq!(fs.read_file(&f, usize::MAX).unwrap(), data);
}

#[test]
fn rename_permissions_owner() {
    let mut fs = editable();
    let root = fs.root().unwrap();
    let user = find(&mut fs, &root, "USER");
    let big = find(&mut fs, &user, "BIG.DAT");
    fs.rename(&user, &big, "zebra.txt").unwrap();
    assert_eq!(
        names(&mut fs, &user),
        vec![
            "HELLO.TXT",
            "HELLO.TXT;1",
            "README",
            "TAIL.SYS",
            "ZEBRA.TXT"
        ]
    );
    let z = find(&mut fs, &user, "ZEBRA.TXT");
    assert_eq!(z.size, 3 * 512 - 100);
    let h = fs.raw_header(z.location as u32).unwrap();
    assert_eq!(&h[IDENT_OFF..IDENT_OFF + 11], b"ZEBRA.TXT;1");
    fs.set_permissions(&z, 0o640).unwrap();
    fs.set_owner(&z, 0o20, 0o200).unwrap();
    let z = find(&mut fs, &user, "ZEBRA.TXT");
    assert_eq!(
        z.native_attrs.as_deref(),
        Some("[200,20] (S:RWD,O:RWD,G:R,W:)")
    );
    assert!(fs.rename(&user, &z, "tail.sys").is_err(), "taken");
    let idx = find(&mut fs, &root, "INDEXF.SYS");
    assert!(
        fs.delete_entry(&root, &idx).is_err(),
        "structure files stay"
    );
}

#[test]
fn names_follow_ods2() {
    assert_eq!(ods2_name("login.com").unwrap(), "LOGIN.COM");
    assert_eq!(ods2_name("README").unwrap(), "README.");
    assert_eq!(ods2_name("A$B_C-D.E").unwrap(), "A$B_C-D.E");
    assert!(ods2_name("two.dots.txt").is_err());
    assert!(ods2_name("with space").is_err());
    assert!(ods2_name(&"X".repeat(40)).is_err());
    assert!(ods2_name(".hidden").is_err());
}

#[test]
fn retrieval_pointers_round_trip() {
    let ext = [
        Extent {
            lbn: 0x3F_FFFF,
            count: 256,
        },
        Extent {
            lbn: 0x40_0000,
            count: 2,
        },
        Extent {
            lbn: 9,
            count: 16384,
        },
        Extent {
            lbn: 0x1234_5678,
            count: 0x10_0000,
        },
    ];
    assert_eq!(parse_map(&encode_map(&ext)), ext);
}

#[test]
fn ods5_volumes_stay_read_only() {
    let mut img = editable_image();
    img[BLOCK + 0x0D] = 5;
    let sum = word_sum(&img[BLOCK..2 * BLOCK], 255);
    img[BLOCK + 0x1FE..BLOCK + 0x200].copy_from_slice(&sum.to_le_bytes());
    let mut fs = OdsFilesystem::open(Cursor::new(img), 0).unwrap();
    let root = fs.root().unwrap();
    assert!(matches!(
        fs.create_file(&root, "x.y", &mut &b""[..], 0, &Default::default()),
        Err(FilesystemError::Unsupported(_))
    ));
}

#[test]
fn times_round_trip_through_local_time() {
    let t = 1_797_000_000u64;
    assert_eq!(vms_time_to_unix(vms_time(t)), Some(t));
}

#[test]
fn a_directory_acl_survives_edits_inside_it() {
    let mut fs = editable();
    let root = fs.root().unwrap();
    let user = find(&mut fs, &root, "USER");
    let num = user.location as u32;
    // Give USER.DIR an ACL: the map area ends at 0x180, the ACL follows it.
    let mut h = fs.raw_header(num).unwrap();
    let (start, _) = super::map_area(&h).unwrap();
    assert!(h[start..0x180].iter().rev().take(16).all(|&b| b == 0));
    h[2] = (0x180 / 2) as u8;
    h[3] = (0x1C0 / 2) as u8;
    let acl: Vec<u8> = (0..0x40).map(|i| 0xA0 ^ i as u8).collect();
    h[0x180..0x1C0].copy_from_slice(&acl);
    fs.put_header(num, &mut h).unwrap();
    fs.create_file(&user, "acl.txt", &mut &b"x"[..], 1, &Default::default())
        .unwrap();
    let f = find(&mut fs, &user, "ACL.TXT");
    fs.rename(&user, &f, "acl2.txt").unwrap();
    let h = fs.raw_header(num).unwrap();
    assert_eq!(h[2] as usize * 2, 0x180);
    assert_eq!(&h[0x180..0x1C0], &acl[..], "ACL untouched");
}

#[test]
fn indexf_eof_stays_inside_its_allocation() {
    let mut fs = editable();
    let root = fs.root().unwrap();
    for i in 0..40 {
        if fs
            .create_file(
                &root,
                &format!("f{i}.dat"),
                &mut &b"x"[..],
                1,
                &Default::default(),
            )
            .is_err()
        {
            break;
        }
        let h = fs.raw_header(super::FID_INDEXF).unwrap();
        let efblk = (u16le(&h, 0x1C) as u64) << 16 | u16le(&h, 0x1E) as u64;
        let alloc: u64 = fs.indexf.iter().map(|e| e.count).sum();
        assert!(
            efblk - 1 <= alloc,
            "EOF block {efblk} past {alloc} allocated"
        );
    }
}
