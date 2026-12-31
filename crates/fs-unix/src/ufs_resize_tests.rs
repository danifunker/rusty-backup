use super::*;
use crate::ufs::{CgLayout, UfsFilesystem};
use crate::ufs_format::{create_blank_ufs1, write_blank_ufs1, Ufs1FormatParams};
use disk_core::filesystem::{CreateDirectoryOptions, EditableFilesystem, Filesystem};
use std::io::Cursor;

const MIB: u64 = 1024 * 1024;

fn params(layout: CgLayout, sun: bool, endian: UfsEndian, size: u64) -> Ufs1FormatParams {
    Ufs1FormatParams {
        size_bytes: size,
        endian,
        cg_layout: layout,
        sun,
        ..Default::default()
    }
}

/// Every flavour the grower handles, in both byte orders.
fn flavours() -> Vec<(&'static str, CgLayout, bool, UfsEndian)> {
    let mut out = Vec::new();
    for e in [UfsEndian::Big, UfsEndian::Little] {
        out.push(("4.4BSD", CgLayout::Modern, false, e));
        out.push(("Sun", CgLayout::Modern, true, e));
        out.push(("4.3BSD", CgLayout::Bsd43, false, e));
    }
    out
}

/// A few files, a nested directory and a symlink, so the grow has something to keep.
fn populate<F: Read + Write + Seek + Send>(f: F) {
    let mut fs = UfsFilesystem::open(f, 0).unwrap();
    let root = fs.root().unwrap();
    let dir = fs
        .create_directory(&root, "etc", &CreateDirectoryOptions::default())
        .unwrap();
    for (i, len) in [0usize, 100, 5000, 70_000].iter().enumerate() {
        let data: Vec<u8> = (0..*len).map(|b| (b * 7 + i) as u8).collect();
        fs.create_file(
            &dir,
            &format!("f{i}"),
            &mut &data[..],
            *len as u64,
            &Default::default(),
        )
        .unwrap();
    }
    fs.create_symlink(&root, "link", "etc/f2", &Default::default())
        .unwrap();
    fs.sync_metadata().unwrap();
}

/// `(path, size, contents)` of everything in the volume.
fn tree<R: Read + Seek + Send>(r: R) -> Vec<(String, u64, Vec<u8>)> {
    let mut fs = UfsFilesystem::open(r, 0).unwrap();
    let mut out = Vec::new();
    let mut todo = vec![fs.root().unwrap()];
    while let Some(d) = todo.pop() {
        for e in fs.list_directory(&d).unwrap() {
            if e.is_directory() {
                todo.push(e.clone());
                out.push((e.path.clone(), 0, Vec::new()));
            } else {
                let data = fs.read_file(&e, usize::MAX).unwrap_or_default();
                out.push((e.path.clone(), e.size, data));
            }
        }
    }
    out.sort();
    out
}

fn assert_clean<R: Read + Seek + Send>(r: R, what: &str) {
    let mut fs = UfsFilesystem::open(r, 0).unwrap();
    let res = crate::ufs_fsck::fsck_ufs(&mut fs).unwrap();
    assert!(res.errors.is_empty(), "{what}: {:?}", res.errors);
}

/// Every group's derived tables are what its free map gives.
fn assert_tables<R: Read + Seek>(r: &mut R, what: &str) {
    let v = open_vol(r, 0).unwrap().unwrap();
    for c in 0..v.ncg {
        let cg = read_cg(r, 0, &v, c).unwrap();
        assert!(
            cg.mismatches(&v).is_empty(),
            "{what}: group {c}: {:?}",
            cg.mismatches(&v)
        );
    }
}

#[test]
fn every_flavour_grows_by_whole_groups_and_stays_clean() {
    for (name, layout, sun, e) in flavours() {
        let what = format!("{name} {e:?}");
        let mut img = create_blank_ufs1(&params(layout, sun, e, 12 * MIB)).unwrap();
        populate(Cursor::new(&mut img));
        let before = tree(Cursor::new(&img));
        let old = open_vol(&mut Cursor::new(&img), 0).unwrap().unwrap();
        img.resize((60 * MIB) as usize, 0);
        let plan = resize_ufs_in_place(&mut Cursor::new(&mut img), 0, 60 * MIB, &mut |_| {})
            .unwrap()
            .unwrap();
        assert!(plan.new_groups > old.ncg, "{what}: {plan:?}");
        assert!(plan.new_frags * plan.fsize > 50 * MIB, "{what}: {plan:?}");
        assert_eq!(tree(Cursor::new(&img)), before, "{what}");
        assert_clean(Cursor::new(&img), &what);
        assert_tables(&mut Cursor::new(&img), &what);
        // The new space takes data.
        let mut fs = UfsFilesystem::open(Cursor::new(&mut img), 0).unwrap();
        let total = fs.total_size();
        assert!(total > 50 * MIB, "{what}: {total}");
        let root = fs.root().unwrap();
        let big = vec![0xA5u8; (30 * MIB) as usize];
        fs.create_file(
            &root,
            "big",
            &mut &big[..],
            big.len() as u64,
            &Default::default(),
        )
        .unwrap_or_else(|e| panic!("{what}: {e}"));
        fs.sync_metadata().unwrap();
        drop(fs);
        assert_clean(Cursor::new(&img), &format!("{what}, filled"));
    }
}

#[test]
fn a_grow_inside_the_last_group_only_extends_it() {
    for (name, layout, sun, e) in flavours() {
        let what = format!("{name} {e:?}");
        let mut img = create_blank_ufs1(&params(layout, sun, e, 10 * MIB)).unwrap();
        populate(Cursor::new(&mut img));
        let v = open_vol(&mut Cursor::new(&img), 0).unwrap().unwrap();
        let last_nd = read_cg(&mut Cursor::new(&img), 0, &v, v.ncg - 1)
            .unwrap()
            .ndblk(&v);
        if last_nd + 64 > v.fpg {
            continue;
        }
        let grow = (v.size + 64) * v.fsize;
        img.resize(grow as usize, 0);
        let plan = resize_ufs_in_place(&mut Cursor::new(&mut img), 0, grow, &mut |_| {}).unwrap();
        if let Some(p) = plan {
            assert_eq!(p.new_groups, v.ncg, "{what}");
        }
        assert_clean(Cursor::new(&img), &what);
        assert_tables(&mut Cursor::new(&img), &what);
    }
}

#[test]
fn the_summary_moves_when_its_next_fragments_are_taken() {
    // Over 64 groups the 16-byte entries need a second fragment, and the root directory sits there.
    for (name, layout, sun, e) in flavours() {
        let what = format!("{name} {e:?}");
        let dir = tempfile::tempdir().unwrap();
        let path = dir.path().join("ufs.img");
        let mut f = std::fs::OpenOptions::new()
            .read(true)
            .write(true)
            .create(true)
            .truncate(true)
            .open(&path)
            .unwrap();
        let p = params(layout, sun, e, 16 * MIB);
        f.set_len(p.size_bytes).unwrap();
        write_blank_ufs1(&mut f, &p).unwrap();
        populate(&mut f);
        let before = tree(&mut f);
        let v = open_vol(&mut f, 0).unwrap().unwrap();
        // Enough groups for a second summary fragment.
        let size = v.fpg * v.fsize * 80;
        f.set_len(size).unwrap();
        let plan = resize_ufs_in_place(&mut f, 0, size, &mut |_| {})
            .unwrap()
            .unwrap();
        assert!(plan.new_groups > 64, "{what}: {plan:?}");
        // 4.4BSD moves the summary; the others keep it at group 0 and move the root directory.
        match layout == CgLayout::Modern && !sun {
            true => assert!(
                plan.summary_moved && plan.files_moved == 0,
                "{what}: {plan:?}"
            ),
            false => assert!(
                !plan.summary_moved && plan.files_moved > 0,
                "{what}: {plan:?}"
            ),
        }
        assert_eq!(tree(&mut f), before, "{what}");
        assert_clean(&mut f, &what);
        assert_tables(&mut f, &what);
        // Nothing past the metadata was written: the file stays sparse (macOS runners don't report holes).
        #[cfg(target_os = "linux")]
        {
            use std::os::unix::fs::MetadataExt;
            let used = std::fs::metadata(&path).unwrap().blocks() * 512;
            assert!(used < size / 4, "{what}: {used} of {size} bytes allocated");
        }
    }
}

#[test]
fn a_shrink_below_its_metadata_and_a_damaged_group_are_refused_before_a_write() {
    let mut img =
        create_blank_ufs1(&params(CgLayout::Modern, true, UfsEndian::Big, 12 * MIB)).unwrap();
    let before = img.clone();
    let e = resize_ufs_in_place(&mut Cursor::new(&mut img), 0, 64 * 1024, &mut |_| {}).unwrap_err();
    assert!(e.to_string().contains("metadata"), "{e}");
    assert!(img == before);
    // Break group 0's free count: the grower must not trust tables it cannot reproduce.
    let v = open_vol(&mut Cursor::new(&img), 0).unwrap().unwrap();
    let at = (v.cgtod(0) * v.fsize) as usize + CG_CS + 4;
    let n = read_i32(&img, at, v.endian);
    write_i32(&mut img, at, n + 1, v.endian);
    let broken = img.clone();
    img.resize((40 * MIB) as usize, 0);
    let e = resize_ufs_in_place(&mut Cursor::new(&mut img), 0, 40 * MIB, &mut |_| {}).unwrap_err();
    assert!(e.to_string().contains("cs_nbfree"), "{e}");
    assert!(img[..broken.len()] == broken[..]);
    assert!(ufs_grow_blocker(&mut Cursor::new(&img), 0).is_some());
}

#[test]
fn not_ufs_is_left_alone() {
    let mut img = vec![0u8; MIB as usize];
    assert!(
        resize_ufs_in_place(&mut Cursor::new(&mut img), 0, 2 * MIB, &mut |_| {})
            .unwrap()
            .is_none()
    );
    assert!(img.iter().all(|b| *b == 0));
}

fn fixture(name: &str) -> Vec<u8> {
    let path = std::path::Path::new(env!("CARGO_MANIFEST_DIR"))
        .join("../../tests/fixtures")
        .join(name);
    zstd::stream::decode_all(std::fs::File::open(&path).unwrap()).unwrap()
}

#[test]
fn a_ufs2_volume_grows_with_lazily_initialised_groups() {
    let mut img = fixture("test_ufs2.img.zst");
    let before = tree(Cursor::new(&img));
    let old = open_vol(&mut Cursor::new(&img), 0).unwrap().unwrap();
    assert_eq!(old.flavour, UfsFlavour::Ufs2);
    let size = (img.len() as u64 * 6).next_multiple_of(old.fpg * old.fsize);
    img.resize(size as usize, 0);
    let plan = resize_ufs_in_place(&mut Cursor::new(&mut img), 0, size, &mut |_| {})
        .unwrap()
        .unwrap();
    assert!(plan.new_groups > old.ncg, "{plan:?}");
    assert_eq!(tree(Cursor::new(&img)), before);
    assert_clean(Cursor::new(&img), "UFS2");
    assert_tables(&mut Cursor::new(&img), "UFS2");
    let v = open_vol(&mut Cursor::new(&img), 0).unwrap().unwrap();
    let cg = read_cg(&mut Cursor::new(&img), 0, &v, v.ncg - 1).unwrap();
    assert_eq!(
        read_i32(&cg.hdr, CG_INITEDIBLK, v.endian) as u64,
        v.initedi()
    );
    let mut fs = UfsFilesystem::open(Cursor::new(&mut img), 0).unwrap();
    let root = fs.root().unwrap();
    let big = vec![0x5Au8; (size / 2) as usize];
    fs.create_file(
        &root,
        "big",
        &mut &big[..],
        big.len() as u64,
        &Default::default(),
    )
    .unwrap();
    fs.sync_metadata().unwrap();
    drop(fs);
    assert_clean(Cursor::new(&img), "UFS2, filled");
}

/// `UFS_GROW=image:offset:bytes` grows that volume in place and prints what it did.
#[test]
fn grow_from_env() {
    let Ok(spec) = std::env::var("UFS_GROW") else {
        return;
    };
    let mut it = spec.split(':');
    let (path, off, bytes) = (it.next().unwrap(), it.next().unwrap(), it.next().unwrap());
    let mut f = std::fs::OpenOptions::new()
        .read(true)
        .write(true)
        .open(path)
        .unwrap();
    let r = resize_ufs_in_place(
        &mut f,
        off.parse().unwrap(),
        bytes.parse().unwrap(),
        &mut |m| println!("{m}"),
    );
    println!("grow: {r:?}");
}

/// Files and directories pushed into the last groups: a big file fills the front, the rest
/// goes in after it, and the big file goes, so a shrink has blocks and inodes to move.
fn populate_late<F: Read + Write + Seek + Send>(f: F, fill: u64) {
    let mut fs = UfsFilesystem::open(f, 0).unwrap();
    let root = fs.root().unwrap();
    let big = vec![0x11u8; fill as usize];
    let filler = fs
        .create_file(&root, "filler", &mut &big[..], fill, &Default::default())
        .unwrap();
    for d in 0..6 {
        let dir = fs
            .create_directory(&root, &format!("d{d}"), &CreateDirectoryOptions::default())
            .unwrap();
        for (i, len) in [0usize, 700, 9000, 150_000].iter().enumerate() {
            let data: Vec<u8> = (0..*len).map(|b| (b * 13 + i + d) as u8).collect();
            fs.create_file(
                &dir,
                &format!("f{i}"),
                &mut &data[..],
                *len as u64,
                &Default::default(),
            )
            .unwrap();
        }
        let sub = fs
            .create_directory(&dir, "sub", &CreateDirectoryOptions::default())
            .unwrap();
        let data = vec![d as u8; 3000];
        fs.create_file(&sub, "leaf", &mut &data[..], 3000, &Default::default())
            .unwrap();
        fs.create_symlink(&dir, "up", "../d0/f2", &Default::default())
            .unwrap();
    }
    fs.delete_entry(&root, &filler).unwrap();
    fs.sync_metadata().unwrap();
}

#[test]
fn every_flavour_shrinks_moving_blocks_and_inodes_and_stays_clean() {
    for (name, layout, sun, e) in flavours() {
        let what = format!("{name} {e:?}");
        let mut img = create_blank_ufs1(&params(layout, sun, e, 48 * MIB)).unwrap();
        populate_late(Cursor::new(&mut img), 36 * MIB);
        let before = tree(Cursor::new(&img));
        let old = open_vol(&mut Cursor::new(&img), 0).unwrap().unwrap();
        let floor = ufs_shrink_floor(&mut Cursor::new(&img), 0).unwrap();
        assert!(floor < 20 * MIB, "{what}: floor {floor}");
        let plan = resize_ufs_in_place(&mut Cursor::new(&mut img), 0, 16 * MIB, &mut |_| {})
            .unwrap_or_else(|e| panic!("{what}: {e}"))
            .unwrap();
        assert!(plan.new_groups < old.ncg, "{what}: {plan:?}");
        assert!(plan.files_moved > 0, "{what}: nothing moved: {plan:?}");
        assert!(plan.new_frags * plan.fsize <= 16 * MIB, "{what}: {plan:?}");
        img.truncate((plan.new_frags * plan.fsize) as usize);
        assert_eq!(tree(Cursor::new(&img)), before, "{what}");
        assert_clean(Cursor::new(&img), &what);
        assert_tables(&mut Cursor::new(&img), &what);
        // The shrunk volume still takes data, and grows back.
        img.resize((40 * MIB) as usize, 0);
        resize_ufs_in_place(&mut Cursor::new(&mut img), 0, 40 * MIB, &mut |_| {}).unwrap();
        assert_eq!(tree(Cursor::new(&img)), before, "{what}, regrown");
        assert_clean(Cursor::new(&img), &format!("{what}, regrown"));
    }
}

#[test]
fn a_shrink_to_the_floor_fits_and_below_what_the_data_needs_is_refused() {
    for (name, layout, sun, e) in flavours() {
        let what = format!("{name} {e:?}");
        let mut img = create_blank_ufs1(&params(layout, sun, e, 48 * MIB)).unwrap();
        populate_late(Cursor::new(&mut img), 36 * MIB);
        let before = tree(Cursor::new(&img));
        let pristine = img.clone();
        let e = resize_ufs_in_place(&mut Cursor::new(&mut img), 0, MIB, &mut |_| {}).unwrap_err();
        assert!(img == pristine, "{what}: refused shrink wrote: {e}");
        let floor = ufs_shrink_floor(&mut Cursor::new(&img), 0).unwrap();
        let plan = resize_ufs_in_place(&mut Cursor::new(&mut img), 0, floor, &mut |_| {})
            .unwrap_or_else(|e| panic!("{what}: to the floor {floor}: {e}"))
            .unwrap();
        img.truncate((plan.new_frags * plan.fsize) as usize);
        assert_eq!(tree(Cursor::new(&img)), before, "{what}");
        assert_clean(Cursor::new(&img), &what);
        assert_tables(&mut Cursor::new(&img), &what);
    }
}

#[test]
fn a_wapbl_journal_is_recognised_only_where_netbsd_keeps_one() {
    use crate::ufs::{wapbl_journal, WAPBL_OFF};
    let mut sb = vec![0u8; 2048];
    // netbsd11's: version 1, in the file system, 3520 blocks of 512 at sector 1841568, inode 7919.
    sb[WAPBL_OFF] = 1;
    sb[WAPBL_OFF + 1] = 2;
    for (i, v) in [1_841_568u64, 3520, 512, 7919].iter().enumerate() {
        sb[WAPBL_OFF + 8 + i * 8..WAPBL_OFF + 16 + i * 8].copy_from_slice(&v.to_be_bytes());
    }
    let j = wapbl_journal(&sb, UfsEndian::Big, true, 226_560).unwrap();
    assert_eq!(j.inode, 7919);
    // A pre-4.4BSD superblock keeps rotational tables there, whatever the bytes look like.
    assert!(wapbl_journal(&sb, UfsEndian::Big, false, 226_560).is_none());
    // An inode past the volume, or a block size no journal has, is not one.
    assert!(wapbl_journal(&sb, UfsEndian::Big, true, 5000).is_none());
    sb[WAPBL_OFF + 8 + 16 + 6] = 0x03;
    assert!(wapbl_journal(&sb, UfsEndian::Big, true, 226_560).is_none());
}

#[test]
fn a_solaris_shrink_never_ends_on_a_full_last_group() {
    // Solaris's fsck reads a last group of exactly fs_cpg cylinders as zero: avoid the shape.
    for e in [UfsEndian::Big, UfsEndian::Little] {
        let mut img = create_blank_ufs1(&params(CgLayout::Modern, true, e, 48 * MIB)).unwrap();
        populate_late(Cursor::new(&mut img), 30 * MIB);
        let v = open_vol(&mut Cursor::new(&img), 0).unwrap().unwrap();
        assert_eq!(v.flavour, UfsFlavour::Tahoe);
        let whole = v.cgbase(3) * v.fsize;
        let plan = resize_ufs_in_place(&mut Cursor::new(&mut img), 0, whole, &mut |_| {})
            .unwrap()
            .unwrap();
        img.truncate((plan.new_frags * plan.fsize) as usize);
        let v = open_vol(&mut Cursor::new(&img), 0).unwrap().unwrap();
        assert_ne!(v.ncyl % v.cpg, 0, "{e:?}: {plan:?}");
        assert_clean(Cursor::new(&img), &format!("{e:?}"));
        assert_tables(&mut Cursor::new(&img), &format!("{e:?}"));
    }
}
