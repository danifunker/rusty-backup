use super::super::tests::volume;
use super::*;
use std::io::Cursor;

/// A fresh volume from the read tests, with a real free list: blocks 41..63 free (one chain).
fn editable(flavor: SysvFlavor, be: bool) -> SysvFilesystem<Cursor<Vec<u8>>> {
    let mut img = volume(flavor, be);
    let l = match (flavor, be) {
        (SysvFlavor::Xenix, _) => super::super::XENIX_68K,
        (_, true) => super::super::SYSV_68K,
        (_, false) => super::super::SYSV_X86,
    };
    let w16 = |img: &mut Vec<u8>, o: usize, v: u16| {
        img[o..o + 2].copy_from_slice(&if be { v.to_be_bytes() } else { v.to_le_bytes() })
    };
    let w32 = |img: &mut Vec<u8>, o: usize, v: u32| {
        img[o..o + 4].copy_from_slice(&if be { v.to_be_bytes() } else { v.to_le_bytes() })
    };
    // Cache: free[0] = 0 (end of chain), then 41..=63.
    let sb = 512;
    let free: Vec<u32> = std::iter::once(0).chain(41..=63).collect();
    w16(&mut img, sb + l.nfree, free.len() as u16);
    for (i, b) in free.iter().enumerate() {
        w32(&mut img, sb + l.free + 4 * i, *b);
    }
    w32(&mut img, sb + l.tfree, 23);
    w16(&mut img, sb + l.ninode, 0);
    w16(&mut img, sb + l.tinode, 11);
    // The read fixture leaves root's link count at 1; a real root has 2 (its name and its '.').
    w16(&mut img, 1024 + 64 + 2, 2);
    SysvFilesystem::open(Cursor::new(img), 0).expect("open")
}

fn names(fs: &mut SysvFilesystem<Cursor<Vec<u8>>>, path: &str) -> Vec<String> {
    let root = fs.root().unwrap();
    let dir = if path == "/" {
        root
    } else {
        fs.list_directory(&root)
            .unwrap()
            .into_iter()
            .find(|e| e.path == path)
            .unwrap()
    };
    fs.list_directory(&dir)
        .unwrap()
        .into_iter()
        .map(|e| e.name)
        .collect()
}

#[test]
fn create_read_back_delete_in_every_flavour() {
    for (flavor, be) in [
        (SysvFlavor::SystemV, true),
        (SysvFlavor::SystemV, false),
        (SysvFlavor::Xenix, true),
    ] {
        let mut fs = editable(flavor, be);
        let root = fs.root().unwrap();
        let free0 = fs.free_space().unwrap();
        // 12 blocks: ten direct plus two through a new single-indirect block.
        let data: Vec<u8> = (0..12 * 512).map(|i| (i % 251) as u8).collect();
        let f = fs
            .create_file(
                &root,
                "new.dat",
                &mut &data[..],
                data.len() as u64,
                &Default::default(),
            )
            .unwrap();
        let d = fs
            .create_directory(&root, "sub", &Default::default())
            .unwrap();
        fs.create_file(&d, "inner.txt", &mut &b"inside"[..], 6, &Default::default())
            .unwrap();
        fs.sync_metadata().unwrap();
        assert_eq!(
            fs.free_space().unwrap(),
            free0 - 15 * 512,
            "12 data + 1 indirect + 1 dir + 1 inner"
        );

        // Reopen from the bytes on disk.
        let img = fs.reader.into_inner();
        let mut fs = SysvFilesystem::open(Cursor::new(img), 0).unwrap();
        assert_eq!(fs.read_file(&f, usize::MAX).unwrap(), data);
        assert_eq!(names(&mut fs, "/sub"), vec!["inner.txt"]);
        let root = fs.root().unwrap();
        let sub = fs
            .list_directory(&root)
            .unwrap()
            .into_iter()
            .find(|e| e.name == "sub")
            .unwrap();
        assert_eq!(
            fs.inode(2).unwrap().nlink,
            3,
            "root gained the subdirectory's .."
        );
        assert!(fs.delete_entry(&root, &sub).is_err(), "not empty");
        let inner = fs.list_directory(&sub).unwrap().remove(0);
        fs.delete_entry(&sub, &inner).unwrap();
        fs.delete_entry(&root, &sub).unwrap();
        let newf = fs
            .list_directory(&root)
            .unwrap()
            .into_iter()
            .find(|e| e.name == "new.dat")
            .unwrap();
        fs.delete_entry(&root, &newf).unwrap();
        fs.sync_metadata().unwrap();
        assert_eq!(fs.free_space().unwrap(), free0, "every block came back");
        assert_eq!(fs.inode(2).unwrap().nlink, 2);
        assert!(!names(&mut fs, "/")
            .iter()
            .any(|n| n == "new.dat" || n == "sub"));
    }
}

#[test]
fn free_cache_spills_into_a_chain_block_and_refills() {
    let mut fs = editable(SysvFlavor::SystemV, true);
    let root = fs.root().unwrap();
    // Take everything, then give it back: 23 blocks round-trips through the cache.
    let data = vec![7u8; 23 * 512];
    assert!(
        fs.create_file(
            &root,
            "fill",
            &mut &data[..],
            data.len() as u64,
            &Default::default()
        )
        .is_err(),
        "23 data + 1 indirect doesn't fit"
    );
    let mut fs = editable(SysvFlavor::SystemV, true);
    let root = fs.root().unwrap();
    let mut made = Vec::new();
    for k in 0..11 {
        let n = format!("f{k}");
        made.push(
            fs.create_file(&root, &n, &mut &b"x"[..], 1, &Default::default())
                .unwrap(),
        );
    }
    for e in &made {
        fs.delete_entry(&root, e).unwrap();
    }
    assert_eq!(fs.state().unwrap().tfree, 23);

    // A 200-block volume with an empty free list: freeing 41..199 by hand spills three chain blocks.
    for (flavor, be) in [
        (SysvFlavor::SystemV, true),
        (SysvFlavor::Xenix, true),
        (SysvFlavor::SystemV, false),
    ] {
        let mut img = volume(flavor, be);
        img.resize(200 * 512, 0);
        let mut fs = SysvFilesystem::open(Cursor::new(img), 0).unwrap();
        fs.sb.fsize = 200;
        {
            let st = fs.state().unwrap();
            st.nfree = 0;
            st.tfree = 0;
        }
        for b in 41..200 {
            fs.bfree(b).unwrap();
        }
        assert_eq!(fs.state().unwrap().tfree, 159);
        let mut got: Vec<u32> = (0..159).map(|_| fs.balloc().unwrap()).collect();
        assert!(fs.balloc().is_err(), "volume full");
        got.sort_unstable();
        assert_eq!(
            got,
            (41..200).collect::<Vec<u32>>(),
            "every block once, chain blocks included"
        );
    }
}

#[test]
fn names_follow_the_14_byte_rule() {
    assert!(check_name("README.md").is_ok());
    assert!(check_name("fourteen_bytes").is_ok());
    assert!(check_name("fifteen_bytes!!").is_err());
    assert!(check_name("a/b").is_err());
    assert!(check_name("..").is_err());
    assert!(check_name("with space").is_err());
}

#[test]
fn rename_and_permissions() {
    let mut fs = editable(SysvFlavor::Xenix, true);
    let root = fs.root().unwrap();
    let hello = fs
        .list_directory(&root)
        .unwrap()
        .into_iter()
        .find(|e| e.name == "hello")
        .unwrap();
    fs.rename(&root, &hello, "renamed").unwrap();
    assert!(names(&mut fs, "/").contains(&"renamed".to_string()));
    let r = fs
        .list_directory(&root)
        .unwrap()
        .into_iter()
        .find(|e| e.name == "renamed")
        .unwrap();
    fs.set_permissions(&r, 0o600).unwrap();
    fs.set_owner(&r, 7, 9).unwrap();
    let r = fs
        .list_directory(&root)
        .unwrap()
        .into_iter()
        .find(|e| e.name == "renamed")
        .unwrap();
    assert_eq!((r.mode, r.uid, r.gid), (Some(0o100600), Some(7), Some(9)));
    assert_eq!(
        fs.read_file(&r, usize::MAX).unwrap().len(),
        600,
        "contents untouched"
    );
}

#[test]
fn x86_layout_matches_svr4_filsys() {
    // SVR4 `struct filsys`: s_pad2 after s_ninode puts s_inode at 216, s_fmod at 418, s_fname 440.
    let l = super::super::SYSV_X86;
    assert_eq!((l.ninode, l.inode, l.fmod, l.time), (212, 216, 418, 420));
    assert_eq!(
        (l.tfree, l.tinode, l.fname, l.state),
        (432, 436, 440, Some(500))
    );
    let mut fs = editable(SysvFlavor::SystemV, false);
    let root = fs.root().unwrap();
    fs.create_file(&root, "a", &mut &b"x"[..], 1, &Default::default())
        .unwrap();
    fs.sync_metadata().unwrap();
    let img = fs.reader.get_ref();
    let sb = &img[512..1024];
    let ninode = u16::from_le_bytes([sb[212], sb[213]]);
    assert_eq!(&sb[214..216], &[0, 0], "pad stays zero");
    for i in 0..ninode as usize {
        let ino = u16::from_le_bytes([sb[216 + 2 * i], sb[217 + 2 * i]]);
        assert!(ino > 2, "cached inode {ino} at s_inode[{i}]");
    }
}

#[test]
fn a_clean_svr4_volume_stays_clean() {
    for be in [false, true] {
        let mut fs = editable(SysvFlavor::SystemV, be);
        let l = fs.sb.layout;
        let rd = |b: &[u8], o: usize| {
            let w = [b[o], b[o + 1], b[o + 2], b[o + 3]];
            if be {
                u32::from_be_bytes(w)
            } else {
                u32::from_le_bytes(w)
            }
        };
        let t0 = rd(fs.reader.get_ref(), 512 + l.time);
        let mark = super::super::FS_OKAY.wrapping_sub(t0);
        let bytes = if be {
            mark.to_be_bytes()
        } else {
            mark.to_le_bytes()
        };
        fs.reader.get_mut()[512 + 500..512 + 504].copy_from_slice(&bytes);
        let root = fs.root().unwrap();
        fs.create_file(&root, "a", &mut &b"x"[..], 1, &Default::default())
            .unwrap();
        fs.sync_metadata().unwrap();
        let img = fs.reader.get_ref();
        let t1 = rd(img, 512 + l.time);
        assert_eq!(rd(img, 512 + 500), super::super::FS_OKAY.wrapping_sub(t1));
    }
}

#[test]
fn a_failed_mkdir_leaves_nothing_behind() {
    let mut fs = editable(SysvFlavor::SystemV, true);
    let root = fs.root().unwrap();
    // One file takes every free block (its indirect block included), so "." has nowhere to go.
    let mut size = fs.state().unwrap().tfree as u64 * 512;
    while size > 0 {
        let data = vec![7u8; size as usize];
        if fs
            .create_file(&root, "fill", &mut &data[..], size, &Default::default())
            .is_ok()
        {
            break;
        }
        size -= 512;
    }
    assert_eq!(fs.state().unwrap().tfree, 0);
    let inodes = fs.state().unwrap().tinode;
    assert!(fs
        .create_directory(&root, "d", &Default::default())
        .is_err());
    assert_eq!(fs.state().unwrap().tinode, inodes, "inode given back");
    assert!(!names(&mut fs, "/").contains(&"d".to_string()));
}
