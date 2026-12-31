use super::super::tests_write::{blank, check, check_with, child, noise, put, with_root_slot};
use super::*;
use disk_core::filesystem::{CreateDirectoryOptions, EditableFilesystem, Filesystem};
use std::collections::BTreeSet;
use std::io::Cursor;

/// Blocks a test disk's cylinder holds (4 x 2).
const BPC: u64 = 8;
/// Reserved tail: two diagnostic blocks, then a badspot header, list and PV copy.
const TAIL: u64 = 5;

/// A whole disk: PV label in block 0, the LV from block 1, then the reserved tail.
fn disk(bs: usize, lv_blocks: usize) -> Vec<u8> {
    let lv = with_root_slot(blank(bs, lv_blocks, 4), bs);
    let total = 1 + lv_blocks as u64;
    let end = total + TAIL;
    assert_eq!(end % BPC, 0, "whole cylinders");
    let mut pv = vec![0u8; bs];
    put16(&mut pv, 0, 1);
    pv[2..8].copy_from_slice(b"APOLLO");
    pv[8..16].copy_from_slice(b"RBTEST  ");
    put32(&mut pv, PV_TOTAL, total as u32);
    put16(&mut pv, PV_BPT, 4);
    put16(&mut pv, PV_TPC, 2);
    put32(&mut pv, PV_LV_LIST, 1);
    put32(&mut pv, PV_ALT_LIST, (total - 1) as u32);
    put32(&mut pv, PV_DIAG, total as u32);
    put32(&mut pv, PV_BADSPOT, (total + 2) as u32);
    put32(&mut pv, PV_ADDR_END, (end - 1) as u32);
    let mut d = pv.clone();
    d.extend_from_slice(&lv);
    d.resize((end as usize) * bs, 0);
    let at = |b: u64| b as usize * bs;
    let h = at(total + 2);
    put32(&mut d, h, BADSPOT_MAGIC);
    put32(&mut d, h + 4, 1);
    put32(&mut d, h + 12, (total + 3) as u32);
    d[at(total + 3)] = 1;
    d[at(total + 4)..at(total + 5)].copy_from_slice(&pv);
    d
}

fn lv(d: Vec<u8>, bs: usize) -> DomainFilesystem<Cursor<Vec<u8>>> {
    DomainFilesystem::open_editable(Cursor::new(d), bs as u64).expect("open the LV")
}

/// Fill a volume so its files sit high: a filler first, the files after it, then the filler goes.
fn populated(bs: usize, lv_blocks: usize) -> (Vec<u8>, Vec<(String, Vec<u8>)>) {
    let mut fs = lv(disk(bs, lv_blocks), bs);
    let root = fs.root().unwrap();
    put(&mut fs, &root, "filler", &noise(bs * lv_blocks * 6 / 10, 1));
    let sub = fs
        .create_directory(&root, "sub", &CreateDirectoryOptions::default())
        .unwrap();
    let mut files = Vec::new();
    for i in 0..60 {
        let data = noise(bs / 3 + i * 97, 10 + i as u32);
        put(&mut fs, &sub, &format!("f{i:02}"), &data);
        files.push((format!("sub/f{i:02}"), data));
    }
    let big = noise(bs * 300 + 17, 99);
    put(&mut fs, &root, "big", &big);
    files.push(("big".into(), big));
    let filler = child(&mut fs, &root, "filler");
    fs.delete_entry(&root, &filler).unwrap();
    fs.sync_metadata().unwrap();
    check(&mut fs);
    (fs.reader.into_inner(), files)
}

fn read_back(fs: &mut DomainFilesystem<Cursor<Vec<u8>>>, files: &[(String, Vec<u8>)]) {
    let root = fs.root().unwrap();
    for (path, data) in files {
        let mut e = root.clone();
        for part in path.split('/') {
            e = child(fs, &e, part);
        }
        assert_eq!(&fs.read_file(&e, usize::MAX).unwrap(), data, "{path}");
    }
}

fn resized(d: Vec<u8>, bytes: u64) -> Vec<u8> {
    let mut c = Cursor::new(d);
    let len = resize_domain_disk(&mut c, bytes, &mut |_| {}).expect("resize");
    let mut d = c.into_inner();
    d.resize(len as usize, 0);
    d
}

fn pv_field(d: &[u8], o: usize) -> u64 {
    be32(d, o) as u64
}

/// Each zone chains its VTOCE blocks as salvol expects: empty ones, then those with two free slots, high to low.
fn assert_salvol_chains(d: &[u8], bs: usize) {
    let (_, per_block) = vtoce_geometry(bs as u64).unwrap();
    let block = |n: u64| &d[(n as usize + 1) * bs..(n as usize + 2) * bs];
    let label = block(0);
    let mut chained = BTreeSet::new();
    for p in 0..be16(label, L_NPART) as usize {
        let mut b = (be32(label, L_PARTS + 8 * p + 4) & 0xFF_FFFF) as u64;
        let mut last: Option<(usize, u64)> = None;
        while b != 0 {
            let n = be16(block(b), 4) as usize;
            assert!(n + 2 <= per_block, "block {b} with {n} entries on a chain");
            if let Some((ln, lb)) = last {
                assert!(
                    (ln == 0 && n != 0) || (ln == n.min(1) && lb > b),
                    "chain order at {b}"
                );
            }
            assert!(chained.insert(b), "block {b} chained twice");
            last = Some((n.min(1), b));
            b = be32(block(b), 0) as u64;
        }
    }
    for b in 1..(d.len() / bs - 1) as u64 {
        let v = block(b);
        if be32(v, bs - 8) == VTOCE_BLOCK_MAGIC && be32(v, bs - 4) as u64 == b {
            let n = be16(v, 4) as usize;
            assert_eq!(
                chained.contains(&b),
                n + 2 <= per_block,
                "block {b}, {n} entries"
            );
        }
    }
}

#[test]
fn a_shrink_moves_the_high_files_and_the_tail_and_stays_consistent() {
    let bs = 1024;
    let (d, files) = populated(bs, 4002);
    let b = domain_disk_bounds(&mut Cursor::new(d.clone())).unwrap();
    assert!(b.floor < d.len() as u64 / 2, "{b:?}");
    let small = b.floor.div_ceil(BPC * bs as u64) * BPC * bs as u64;
    let out = resized(d, small);
    assert_eq!(out.len() as u64, small);
    let end = small / bs as u64;
    let total = end - TAIL;
    assert_eq!(pv_field(&out, PV_ADDR_END), end - 1);
    assert_eq!(pv_field(&out, PV_TOTAL), total);
    assert_eq!(pv_field(&out, PV_ALT_LIST), total - 1);
    assert_eq!(pv_field(&out, PV_BADSPOT), total + 2);
    let h = (total + 2) as usize * bs;
    assert_eq!(be32(&out, h), BADSPOT_MAGIC);
    assert_eq!(
        be32(&out, h + 12) as u64,
        total + 3,
        "the run start follows the area"
    );
    let copy = (total + 4) as usize * bs;
    assert_eq!(
        out[copy..copy + bs],
        out[..bs],
        "the PV copy is the new PV label"
    );
    assert_eq!(
        check_domain_disk(&mut Cursor::new(&out)).unwrap(),
        Vec::<String>::new()
    );
    assert_salvol_chains(&out, bs);
    let mut fs = lv(out, bs);
    check(&mut fs);
    read_back(&mut fs, &files);
}

#[test]
fn a_grow_past_64_zones_doubles_the_zone_size_and_the_new_space_is_usable() {
    let bs = 1024;
    let (d, files) = populated(bs, 2002);
    let old_zones = be16(&lv(d.clone(), bs).st().label, L_NPART);
    let big = 2002 * 40 + 1 + TAIL;
    let big = big.div_ceil(BPC) * BPC;
    let out = resized(d, big * bs as u64);
    let mut fs = lv(out, bs);
    check(&mut fs);
    read_back(&mut fs, &files);
    let label = fs.st().label.clone();
    assert!(be16(&label, L_NPART) as u64 <= MAX_ZONES);
    assert!(be32(&label, L_PART_SIZE) > 1000, "zone size doubled");
    assert!(be16(&label, L_NPART) > old_zones);
    let root = fs.root().unwrap();
    let huge = noise(bs * 20_000, 7);
    put(&mut fs, &root, "huge", &huge);
    fs.sync_metadata().unwrap();
    check(&mut fs);
    read_back(&mut fs, &[("huge".to_string(), huge)]);
}

#[test]
fn a_shrink_then_a_grow_round_trips() {
    let bs = 4096;
    let (d, files) = populated(bs, 2042);
    let b = domain_disk_bounds(&mut Cursor::new(d.clone())).unwrap();
    let small = resized(d.clone(), b.floor);
    assert_salvol_chains(&small, bs);
    let back = resized(small, d.len() as u64);
    assert_eq!(back.len(), d.len());
    assert_salvol_chains(&back, bs);
    let mut fs = lv(back, bs);
    check(&mut fs);
    read_back(&mut fs, &files);
}

#[test]
fn below_the_floor_and_recorded_bad_spots_are_refused() {
    let bs = 1024;
    let (d, _) = populated(bs, 2002);
    let b = domain_disk_bounds(&mut Cursor::new(d.clone())).unwrap();
    let mut c = Cursor::new(d.clone());
    assert!(resize_domain_disk(&mut c, b.floor - b.cylinder, &mut |_| {}).is_err());
    assert_eq!(c.into_inner(), d, "a refusal writes nothing");
    let mut bad = d.clone();
    let total = pv_field(&d, PV_TOTAL);
    put32(&mut bad, (total + 2) as usize * bs + 8, 1);
    let mut c = Cursor::new(bad.clone());
    let err = resize_domain_disk(&mut c, b.floor, &mut |_| {}).unwrap_err();
    assert!(err.to_string().contains("bad spots"), "{err}");
    assert_eq!(c.into_inner(), bad);
}

/// Resize a real disk: `DOMAIN_DISK=path DOMAIN_MIB=300 cargo test -p fs-apollo real -- --ignored`.
#[test]
#[ignore]
fn a_real_disk_resizes_and_stays_consistent() {
    let path = std::env::var("DOMAIN_DISK").expect("DOMAIN_DISK");
    let mib: u64 = std::env::var("DOMAIN_MIB").map_or(0, |m| m.parse().unwrap());
    let d = std::fs::read(&path).unwrap();
    let mut c = Cursor::new(d);
    let b = domain_disk_bounds(&mut c).unwrap();
    eprintln!("bounds {b:?}");
    let to = if mib == 0 { b.floor } else { mib << 20 };
    let len = resize_domain_disk(&mut c, to, &mut |m| eprintln!("{m}")).unwrap();
    let mut d = c.into_inner();
    d.resize(len as usize, 0);
    let disk = read_disk(&mut Cursor::new(&d)).unwrap();
    let mut fs =
        DomainFilesystem::open_editable(Cursor::new(d.clone()), disk.lv0 * disk.bs).unwrap();
    eprintln!(
        "blocks in use that nothing owns: {}",
        check_with(&mut fs, true)
    );
    eprintln!(
        "check_domain_disk: {:?}",
        check_domain_disk(&mut Cursor::new(&d)).unwrap()
    );
    if let Ok(out) = std::env::var("DOMAIN_OUT") {
        std::fs::write(out, &d).unwrap();
    }
}
