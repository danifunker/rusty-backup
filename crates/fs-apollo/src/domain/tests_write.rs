use super::*;
use std::collections::{BTreeMap, BTreeSet};
use std::io::Cursor;

pub(super) const ROOT_UID: [u8; 8] = [0xAA, 0xE0, 0x00, 0x00, 0x00, 0x01, 0x23, 0x45];
const BAT_BLOCK: u64 = 11;
const BUCKET_BLOCK: u64 = 12;
const VTOCE_BLOCK: u64 = 13;
const ROOT_PAGE: u64 = 14;

/// A small empty SR10 volume: label, BAT at 11, one bucket block, the root's VTOCE and page.
pub(super) fn blank(bs: usize, blocks: usize, hash_size: u16) -> Vec<u8> {
    let (esize, _) = vtoce_geometry(bs as u64).unwrap();
    let mut d = vec![0u8; bs * blocks];
    let rep = (blocks - 11) as u32;
    let used = [
        BAT_BLOCK,
        BUCKET_BLOCK,
        VTOCE_BLOCK,
        ROOT_PAGE,
        blocks as u64 - 1,
    ];
    let size = rep.div_ceil(2);
    let mut label = vec![0u8; bs];
    put16(&mut label, 0, 1);
    label[4..10].copy_from_slice(b"RBTEST");
    put32(&mut label, L_REPRESENTED, rep);
    put32(&mut label, L_BAT_FIRST, BAT_BLOCK as u32);
    put32(&mut label, L_FIRST_BIT, 11);
    put16(&mut label, L_HASH_TYPE, 2);
    put16(&mut label, L_HASH_SIZE, hash_size);
    put32(&mut label, LV_VTOC_ROOT, (VTOCE_BLOCK as u32) << 4);
    put16(&mut label, L_VTOC_MAP, 1);
    put32(&mut label, L_VTOC_MAP + 2, BUCKET_BLOCK as u32);
    put32(&mut label, L_NODE, 0x12345);
    put32(&mut label, 0xC0, 0xAAE0_0000);
    put16(&mut label, L_NPART, 2);
    put16(&mut label, L_PART_START, 11);
    put32(&mut label, L_PART_SIZE, size);
    put32(&mut label, L_PARTS + 4, 0x0100_0000 | VTOCE_BLOCK as u32);
    put32(&mut label, L_PARTS + 12, 0x0200_0000);
    let mut bat = vec![0u8; bs];
    let mut free = [0u32; 2];
    for b in 11..blocks as u64 {
        if !used.contains(&b) {
            let rel = (b - 11) as usize;
            let w = be32(&bat, (rel >> 5) * 4) | 1 << (rel & 31);
            put32(&mut bat, (rel >> 5) * 4, w);
            free[((b - 11) / size as u64) as usize] += 1;
        }
    }
    put32(&mut label, L_FREE, free[0] + free[1]);
    put32(&mut label, L_PARTS, free[0]);
    put32(&mut label, L_PARTS + 8, free[1]);
    let at = |n: u64| n as usize * bs;
    d[..bs].copy_from_slice(&label);
    d[at(blocks as u64 - 1)..].copy_from_slice(&label);
    d[at(BAT_BLOCK)..at(BAT_BLOCK) + bs].copy_from_slice(&bat);
    let tail = |d: &mut Vec<u8>, n: u64, magic: u32| {
        put32(d, at(n) + bs - 8, magic);
        put32(d, at(n) + bs - 4, n as u32);
    };
    tail(&mut d, BUCKET_BLOCK, MAGIC_BUCKET);
    tail(&mut d, VTOCE_BLOCK, VTOCE_BLOCK_MAGIC);
    // The root's VTOCE.
    let v = at(VTOCE_BLOCK);
    put16(&mut d, v + 4, 1);
    let e = v + 8;
    d[e] = 1;
    d[e + E_SYSTYPE] = 2;
    put16(&mut d, e + E_FLAGS, 0x9000);
    d[e + E_UID..e + E_UID + 8].copy_from_slice(&ROOT_UID);
    put32(&mut d, e + E_LENGTH, bs as u32);
    put32(&mut d, e + E_BLOCKS, 1);
    put32(&mut d, e + E_PARENT, 0x308);
    put16(&mut d, e + E_REFCOUNT, 1);
    put32(&mut d, e + E_DIRECT, ROOT_PAGE as u32);
    assert!(esize > E_DIRECT);
    // The root's one page: an empty leaf with the sentinel.
    let p = at(ROOT_PAGE);
    put16(&mut d, p, PAGE_LEAF);
    put16(&mut d, p + 0x0C, 0xFFFF);
    put16(&mut d, p + 0x0E, 0x84);
    put16(&mut d, p + 0x10, (bs - 16) as u16);
    d[p + 0x12..p + 0x1A].copy_from_slice(&[1, 0, 0, 0x70, 0, 0x68, 0, 0]);
    d[p + 0x1A..p + 0x1A + 44].copy_from_slice(&DEFAULT_PROT);
    d[p + 0x4E..p + 0x4E + 44].copy_from_slice(&DEFAULT_PROT);
    put16(&mut d, p + 0x82, (bs - 16) as u16);
    d[p + bs - 16..p + bs - 10].copy_from_slice(&[4, 1, 0, 0, 0xFF, 0xFF]);
    d
}

/// Index the root UID in its bucket.
pub(super) fn with_root_slot(mut d: Vec<u8>, bs: usize) -> Vec<u8> {
    let mut fs = DomainFilesystem::open(Cursor::new(d.clone()), 0).unwrap();
    fs.edit_state().unwrap();
    fs.insert_slot(&ROOT_UID, (VTOCE_BLOCK as u32) << 4)
        .unwrap();
    let out = fs.reader.into_inner();
    let n = d.len();
    d.copy_from_slice(&out[..n]);
    assert_eq!(n % bs, 0);
    d
}

/// The volume with a 32-byte header before every 1024-byte sector (block = sector group).
fn headered(flat: &[u8], bs: usize) -> Vec<u8> {
    let spb = bs / 1024;
    let mut out = Vec::new();
    for (i, sector) in flat.chunks(1024).enumerate() {
        let blk = (i / spb) as u32;
        let mut h = [0u8; 32];
        if blk as u64 == ROOT_PAGE {
            h[..8].copy_from_slice(&ROOT_UID);
            put32(&mut h, 0x10, 2 << 16);
        }
        put32(&mut h, 0x1C, blk);
        out.extend_from_slice(&h);
        out.extend_from_slice(sector);
    }
    out
}

pub(super) fn volume(
    bs: usize,
    blocks: usize,
    hdr: bool,
    hash: u16,
) -> DomainFilesystem<Cursor<Vec<u8>>> {
    let flat = with_root_slot(blank(bs, blocks, hash), bs);
    let img = if hdr { headered(&flat, bs) } else { flat };
    DomainFilesystem::open_editable(Cursor::new(img), 0).expect("open_editable")
}

/// Sector header of LV block `n`: `(uid, page, systype, daddr)`.
fn header(fs: &mut DomainFilesystem<Cursor<Vec<u8>>>, n: u64) -> ([u8; 8], u32, u32, u32) {
    let at = block_pos(0, n, fs.block, fs.hdr, 0) - fs.hdr;
    let b = &fs.reader.get_ref()[at as usize..at as usize + 32];
    let mut uid = [0u8; 8];
    uid.copy_from_slice(&b[..8]);
    (uid, be32(b, 8), be32(b, 0x10), be32(b, 0x1C))
}

/// What SALVOL checks: every block owned once and the BAT agreeing, counts, hash slots, refcounts.
pub(super) fn check(fs: &mut DomainFilesystem<Cursor<Vec<u8>>>) {
    assert_eq!(check_with(fs, false), 0);
}

/// [`check`], counting (with `unowned_ok`) blocks the BAT marks in use that nothing owns.
pub(super) fn check_with(fs: &mut DomainFilesystem<Cursor<Vec<u8>>>, unowned_ok: bool) -> usize {
    fs.edit = None;
    fs.edit_state().unwrap();
    let st = fs.edit.take().unwrap();
    let (esize, per_block) = vtoce_geometry(fs.block).unwrap();
    let mut owned: BTreeMap<u64, String> = BTreeMap::new();
    let mut own = |b: u64, what: String| {
        if let Some(prev) = owned.insert(b, what.clone()) {
            panic!("block {b} owned by {prev} and {what}");
        }
    };
    let rep = st.represented();
    own(st.first_bit() + rep - 1, "alt label".into());
    let nbat = rep.div_ceil(fs.block * 8);
    for i in 0..nbat {
        own(be32(&st.label, L_BAT_FIRST) as u64 + i, "BAT".into());
    }
    let mut buckets: BTreeSet<u64> = fs.bucket_blocks(&st.label).into_iter().collect();
    let mut todo: Vec<u64> = buckets.iter().copied().collect();
    let mut slots = BTreeMap::new();
    while let Some(b) = todo.pop() {
        let d = fs.block_vec(b).unwrap();
        assert_eq!(be32(&d, d.len() - 8), MAGIC_BUCKET, "bucket block {b}");
        for k in 0..fs.block as usize / 256 {
            let o = k * BUCKET_BYTES;
            let next = be32(&d, o) as u64;
            if next != 0 && buckets.insert(next) {
                todo.push(next);
            }
            for s in 0..BUCKET_SLOTS {
                let at = o + 8 + 12 * s;
                let vx = be32(&d, at + 8);
                if vx != 0 {
                    let mut uid = [0u8; 8];
                    uid.copy_from_slice(&d[at..at + 8]);
                    assert!(slots.insert(uid, vx).is_none(), "UID indexed twice");
                }
            }
        }
    }
    for &b in &buckets {
        own(b, "bucket".into());
    }
    let mut vblocks: BTreeSet<u64> = slots.values().map(|v| (v >> 4) as u64).collect();
    for p in 0..be16(&st.label, L_NPART) as usize {
        let mut b = (be32(&st.label, L_PARTS + 8 * p + 4) & 0xFF_FFFF) as u64;
        while b != 0 {
            vblocks.insert(b);
            let d = fs.block_vec(b).unwrap();
            assert!(
                (be16(&d, 4) as usize) < per_block,
                "full block {b} on a chain"
            );
            b = be32(&d, 0) as u64;
        }
    }
    let mut in_use = 0;
    for &b in &vblocks {
        own(b, "VTOCE block".into());
        let d = fs.block_vec(b).unwrap();
        assert_eq!(be32(&d, d.len() - 8), VTOCE_BLOCK_MAGIC);
        let n = (0..per_block)
            .filter(|i| be16(&d, 8 + i * esize + E_FLAGS) & FLAG_IN_USE != 0)
            .count();
        assert_eq!(be16(&d, 4) as usize, n, "VTOCE block {b} count");
        in_use += n;
    }
    // Walk the tree from the root.
    let mut seen = 0;
    let root_vx = be32(&st.label, LV_VTOC_ROOT);
    let mut root_uid = [0u8; 8];
    root_uid.copy_from_slice(&fs.vtoce_bytes(root_vx).unwrap()[E_UID..E_UID + 8]);
    let mut stack = vec![(root_vx, root_uid)];
    let mut visited = BTreeSet::new();
    while let Some((vx, uid)) = stack.pop() {
        if unowned_ok && (vx & 0x8000_0000 != 0 || !visited.insert(vx)) {
            continue;
        }
        seen += 1;
        assert_eq!(slots.get(&uid), Some(&vx), "hash slot of {vx:#x}");
        let e = fs.vtoce_bytes(vx).unwrap();
        assert_eq!(e[E_UID..E_UID + 8], uid);
        let blocks = fs.object_blocks(&e).unwrap();
        assert_eq!(
            be32(&e, E_BLOCKS) as usize,
            blocks.len(),
            "blocks used of {vx:#x}"
        );
        for &b in &blocks {
            own(b, format!("object {vx:#x}"));
        }
        let v = fs.vtoce(vx).unwrap();
        let pages = v.length.div_ceil(fs.block);
        for p in 0..pages {
            let Some(b) = fs.page_block(&v, p).unwrap() else {
                assert!(unowned_ok, "a hole in {vx:#x}");
                continue;
            };
            if fs.hdr != 0 {
                let (huid, page, _, daddr) = header(fs, b);
                assert_eq!((huid, page as u64, daddr as u64), (uid, p, b));
            }
        }
        if v.is_dir() {
            let c = fs.dir_content(vx).unwrap();
            let names: Vec<_> = c.entries.iter().map(|e| e.name.clone()).collect();
            let mut sorted = names.clone();
            sorted.sort();
            sorted.dedup();
            assert_eq!(names, sorted, "directory names sorted and unique");
            let mut subdirs = 0;
            for ent in c.entries.iter().filter(|e| e.kind() == 2) {
                let cuid = ent.uid().unwrap();
                let cvx = match be32(&ent.body, 0x0C) {
                    0 if unowned_ok => match slots.get(&cuid) {
                        Some(&v) => v,
                        None => continue,
                    },
                    v => v,
                };
                let ce = fs.vtoce_bytes(cvx).unwrap();
                if !unowned_ok {
                    assert_eq!(ce[E_PARENT..E_PARENT + 8], uid, "parent of {cvx:#x}");
                }
                if fs.vtoce(cvx).unwrap().is_dir() {
                    subdirs += 1;
                }
                stack.push((cvx, cuid));
            }
            if !unowned_ok {
                assert_eq!(be16(&e, E_REFCOUNT), 1 + subdirs, "refcount of dir {vx:#x}");
            }
        } else if !unowned_ok {
            assert_eq!(be16(&e, E_REFCOUNT), 1);
        }
    }
    if !unowned_ok {
        assert_eq!(seen, slots.len(), "orphans in the VTOC");
        assert_eq!(seen, in_use, "VTOCEs in use");
    }
    let mut free = 0u64;
    let mut unowned = 0;
    let mut part = vec![0u64; be16(&st.label, L_NPART) as usize];
    for b in st.first_bit()..st.first_bit() + rep {
        let is_free = st.is_free(b);
        if unowned_ok && !is_free && !owned.contains_key(&b) {
            unowned += 1;
            continue;
        }
        assert_eq!(is_free, !owned.contains_key(&b), "BAT bit of block {b}");
        if is_free {
            free += 1;
            if let Some(p) = st.partition(b) {
                part[p] += 1;
            }
        }
    }
    assert_eq!(be32(&st.label, L_FREE) as u64, free, "label free count");
    for (p, n) in part.iter().enumerate() {
        assert_eq!(
            be32(&st.label, L_PARTS + 8 * p) as u64,
            *n,
            "partition {p} free"
        );
    }
    fs.edit = Some(st);
    unowned
}

pub(super) fn put(
    fs: &mut DomainFilesystem<Cursor<Vec<u8>>>,
    dir: &FileEntry,
    name: &str,
    data: &[u8],
) {
    fs.create_file(
        dir,
        name,
        &mut &data[..],
        data.len() as u64,
        &Default::default(),
    )
    .unwrap();
}

pub(super) fn child(
    fs: &mut DomainFilesystem<Cursor<Vec<u8>>>,
    dir: &FileEntry,
    name: &str,
) -> FileEntry {
    fs.list_directory(dir)
        .unwrap()
        .into_iter()
        .find(|e| e.name == name)
        .unwrap_or_else(|| panic!("{name} missing"))
}

pub(super) fn noise(n: usize, seed: u32) -> Vec<u8> {
    let mut x = seed.wrapping_mul(2_654_435_761) | 1;
    (0..n)
        .map(|_| {
            x ^= x << 13;
            x ^= x >> 17;
            x ^= x << 5;
            x as u8
        })
        .collect()
}

#[test]
fn layouts_create_read_delete_rename() {
    for (bs, hdr) in [(1024, false), (1024, true), (4096, false), (4096, true)] {
        let mut fs = volume(bs, 600, hdr, (bs / 256) as u16 - 1);
        check(&mut fs);
        let free0 = fs.free_space().unwrap();
        let root = fs.root().unwrap();
        let sizes = [0usize, 1, bs, bs + 1, 40 * bs + 7];
        for (i, &n) in sizes.iter().enumerate() {
            put(&mut fs, &root, &format!("f{i}"), &noise(n, i as u32));
            check(&mut fs);
        }
        fs.create_directory(&root, "dir", &Default::default())
            .unwrap();
        let dir = child(&mut fs, &root, "dir");
        put(&mut fs, &dir, "inner", b"inside");
        fs.create_symlink(&root, "link", "`node_data/tmp", &Default::default())
            .unwrap();
        check(&mut fs);
        for (i, &n) in sizes.iter().enumerate() {
            let e = child(&mut fs, &root, &format!("f{i}"));
            assert_eq!(fs.read_file(&e, usize::MAX).unwrap(), noise(n, i as u32));
        }
        let link = child(&mut fs, &root, "link");
        assert_eq!(link.symlink_target.as_deref(), Some("`node_data/tmp"));
        let f4 = child(&mut fs, &root, "f4");
        fs.rename(&root, &f4, "a_renamed").unwrap();
        let f1 = child(&mut fs, &root, "f1");
        assert!(fs.rename(&root, &f1, "dir").is_err());
        check(&mut fs);
        let e = child(&mut fs, &root, "a_renamed");
        assert_eq!(fs.read_file(&e, usize::MAX).unwrap(), noise(40 * bs + 7, 4));
        assert!(fs.delete_entry(&root, &dir).is_err(), "non-empty directory");
        let inner = child(&mut fs, &dir, "inner");
        fs.delete_entry(&dir, &inner).unwrap();
        fs.delete_entry(&root, &dir).unwrap();
        fs.delete_entry(&root, &link).unwrap();
        for name in ["f0", "f1", "f2", "f3", "a_renamed"] {
            let e = child(&mut fs, &root, name);
            fs.delete_entry(&root, &e).unwrap();
            check(&mut fs);
        }
        assert!(fs.list_directory(&root).unwrap().is_empty());
        // Everything comes back but the VTOCE blocks, which stay with the VTOC.
        let back = fs.free_space().unwrap();
        assert!(
            back <= free0 && back + 4 * bs as u64 >= free0,
            "{bs} {hdr}: {back}"
        );
        let dup = fs.create_directory(&root, "x", &Default::default());
        assert!(dup.is_ok());
        assert!(fs
            .create_directory(&root, "x", &Default::default())
            .is_err());
        assert!(fs
            .create_directory(&root, "a/b", &Default::default())
            .is_err());
    }
}

#[test]
fn double_indirect_file_maps() {
    // 1 KB: 32 direct pages, 256 behind L1, the rest behind L2.
    let mut fs = volume(1024, 900, true, 3);
    let root = fs.root().unwrap();
    let data = noise(700 * 1024 - 5, 9);
    put(&mut fs, &root, "big", &data);
    check(&mut fs);
    let e = child(&mut fs, &root, "big");
    assert_eq!(fs.read_file(&e, usize::MAX).unwrap(), data);
    let (l1, l2, kids) = map_blocks(700, 32, 256).unwrap();
    let ve = fs.vtoce_bytes(e.location as u32).unwrap();
    assert_eq!(be32(&ve, E_BLOCKS) as u64, 700 + l1 + l2 + kids);
    let l2_root = be32(&ve, E_FILEMAP2) as u64;
    assert_eq!(header(&mut fs, l2_root).1, 32 + 256);
    assert_eq!(header(&mut fs, l2_root).2, 2 << 24);
    fs.delete_entry(&root, &e).unwrap();
    check(&mut fs);
}

#[test]
fn many_entries_split_the_directory_and_overflow_buckets() {
    for bs in [1024usize, 4096] {
        // One hash bucket: every UID lands there, so the chain must overflow.
        let mut fs = volume(bs, 1500, true, 1);
        let root = fs.root().unwrap();
        fs.create_directory(&root, "many", &Default::default())
            .unwrap();
        let many = child(&mut fs, &root, "many");
        let n = if bs == 1024 { 120 } else { 300 };
        for i in 0..n {
            put(
                &mut fs,
                &many,
                &format!("file_number_{i:03}.txt"),
                format!("{i}").as_bytes(),
            );
        }
        check(&mut fs);
        let v = fs.vtoce(many.location as u32).unwrap();
        assert!(v.length > bs as u64, "{bs}: the directory split");
        let list = fs.list_directory(&many).unwrap();
        assert_eq!(list.len(), n);
        assert!(list.windows(2).all(|w| w[0].name < w[1].name));
        assert!(
            be32(&fs.st().label, L_BKT_ADDED) > 0,
            "overflow bucket blocks"
        );
        for i in (0..n).step_by(7) {
            let e = child(&mut fs, &many, &format!("file_number_{i:03}.txt"));
            assert_eq!(fs.read_file(&e, 100).unwrap(), format!("{i}").as_bytes());
            fs.delete_entry(&many, &e).unwrap();
        }
        check(&mut fs);
        for e in fs.list_directory(&many).unwrap() {
            fs.delete_entry(&many, &e).unwrap();
        }
        assert_eq!(fs.vtoce(many.location as u32).unwrap().length, bs as u64);
        check(&mut fs);
    }
}

#[test]
fn refuses_unclean_volumes_and_system_objects() {
    let mut img = with_root_slot(blank(1024, 600, 3), 1024);
    put16(&mut img, L_SALVAGE, 1);
    assert!(DomainFilesystem::open_editable(Cursor::new(img), 0).is_err());
    let mut fs = volume(1024, 600, false, 3);
    let root = fs.root().unwrap();
    let mut sys = FileEntry::new_file("sysboot".into(), "/sysboot".into(), 0, 0);
    sys.location = 0;
    assert!(
        fs.delete_entry(&root, &sys).is_err(),
        "not in the directory"
    );
    // UIDs are fresh and stamped with this node.
    put(&mut fs, &root, "a", b"1");
    put(&mut fs, &root, "b", b"2");
    let (ea, eb) = (child(&mut fs, &root, "a"), child(&mut fs, &root, "b"));
    let a = fs.vtoce(ea.location as u32).unwrap().uid;
    let b = fs.vtoce(eb.location as u32).unwrap().uid;
    assert_ne!(a, b);
    assert_eq!(be32(&a, 4) & 0xF_FFFF, 0x12345);
    assert!(be32(&a, 0) >= 0xAAE0_0000);
}

#[test]
fn failed_edits_leave_the_volume_as_it_was() {
    for (bs, hdr) in [(1024usize, false), (4096, true)] {
        let mut fs = volume(bs, 300, hdr, 3);
        let root = fs.root().unwrap();
        put(&mut fs, &root, "keep", b"kept");
        check(&mut fs);
        let free = fs.free_space().unwrap();
        let img = fs.reader.get_ref().clone();
        // Too big: refused before anything is written.
        let big = vec![1u8; free as usize + bs];
        let r = fs.create_file(
            &root,
            "big",
            &mut &big[..],
            big.len() as u64,
            &Default::default(),
        );
        assert!(matches!(r, Err(FilesystemError::DiskFull(_))), "{r:?}");
        assert_eq!(fs.free_space().unwrap(), free);
        assert!(fs.reader.get_ref() == &img, "{bs}: nothing written");
        // A source that ends early: the VTOCE slot and blocks come back.
        let r = fs.create_file(
            &root,
            "short",
            &mut &b"abc"[..],
            3 * bs as u64,
            &Default::default(),
        );
        assert!(r.is_err());
        assert_eq!(fs.free_space().unwrap(), free);
        check(&mut fs);
        // Names the kernel reserves, and a link text no page can hold.
        for bad in [".", ".."] {
            assert!(fs
                .create_directory(&root, bad, &Default::default())
                .is_err());
        }
        let long = "x".repeat(bs);
        assert!(fs
            .create_symlink(&root, "l", &long, &Default::default())
            .is_err());
        let ok = "y".repeat((bs / 2).min(1000));
        fs.create_symlink(&root, "l", &ok, &Default::default())
            .unwrap();
        check(&mut fs);
        // A file whose block the BAT already calls free: delete refuses and changes nothing.
        let keep = child(&mut fs, &root, "keep");
        let e = fs.vtoce_bytes(keep.location as u32).unwrap();
        let blk = be32(&e, E_DIRECT) as u64;
        fs.st().set(blk, true).unwrap();
        fs.flush().unwrap();
        let before = fs.reader.get_ref().clone();
        assert!(fs.delete_entry(&root, &keep).is_err());
        assert!(
            fs.reader.get_ref() == &before,
            "{bs}: refused before any write"
        );
        assert!(fs
            .list_directory(&root)
            .unwrap()
            .iter()
            .any(|e| e.name == "keep"));
    }
}

#[test]
fn an_unreadable_directory_is_not_rewritten() {
    let mut fs = volume(1024, 300, false, 3);
    let root = fs.root().unwrap();
    // Point the root page's index past its end: browsing skips it, editing must refuse.
    let at = ROOT_PAGE as usize * 1024;
    put16(&mut fs.reader.get_mut()[..], at + 0x0E, 0x500);
    assert!(fs
        .create_file(&root, "a", &mut &b"1"[..], 1, &Default::default())
        .is_err());
}
