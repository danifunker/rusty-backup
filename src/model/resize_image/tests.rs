use super::*;
use crate::model::job::{Job, NoNotify};
use crate::partition::type_catalog::TableKind;

const MIB: u64 = 1024 * 1024;

fn disk(dir: &Path, kind: TableKind, disk_mib: u64, parts_mib: &[u64]) -> PathBuf {
    crate::controller::test_fixtures::fat_disk(dir, kind, disk_mib, parts_mib)
}

fn table(path: &Path) -> PartitionTable {
    PartitionTable::detect(&mut open_source(path).unwrap()).unwrap()
}

fn request(path: &Path, disk_mib: u64, sizes: &[(usize, u64)]) -> ResizeImageRequest {
    let t = table(path);
    ResizeImageRequest {
        source: path.to_path_buf(),
        copy_to: None,
        partitions: t.partitions(),
        table: t,
        alignment_sectors: 2048,
        disk_size: disk_mib * MIB,
        sizes: sizes.iter().map(|&(i, m)| (i, m * MIB)).collect(),
        check_after: true,
        known_errors: Vec::new(),
        rebuild: Vec::new(),
        lv_sizes: Vec::new(),
    }
}

fn run_job(req: ResizeImageRequest) -> (Result<(), String>, SharedProgress) {
    let shared = SharedProgress::default();
    let held = Arc::clone(&shared);
    let job = Job::spawn("resize", Arc::new(NoNotify), move |ctx| {
        Ok(run(&req, ctx, &held).map_err(|e| format!("{e:#}")))
    });
    job.wait();
    let result = job.take_result().unwrap_or(Err("no result".into()));
    (result, shared)
}

fn sizes_of(path: &Path) -> Vec<u64> {
    table(path)
        .partitions()
        .iter()
        .map(|p| p.size_bytes)
        .collect()
}

fn all_clean(shared: &SharedProgress) {
    let p = shared.lock().unwrap();
    assert!(!p.checks.is_empty(), "the check after ran");
    for (i, v) in &p.checks {
        assert_eq!(*v, Verdict::Clean, "partition {i}");
    }
}

#[test]
fn a_copy_grows_the_disk_and_a_partition_leaving_free_space() {
    let dir = tempfile::tempdir().unwrap();
    let src = disk(dir.path(), TableKind::Mbr, 64, &[16, 16]);
    let out = dir.path().join("disk-resized.img");
    let mut req = request(&src, 96, &[(1, 40)]);
    req.copy_to = Some(out.clone());
    let (result, shared) = run_job(req);
    result.unwrap();
    assert_eq!(
        std::fs::metadata(&src).unwrap().len(),
        64 * MIB,
        "the source is untouched"
    );
    assert_eq!(sizes_of(&src), [16 * MIB, 16 * MIB]);
    assert_eq!(std::fs::metadata(&out).unwrap().len(), 96 * MIB);
    assert_eq!(sizes_of(&out), [16 * MIB, 40 * MIB]);
    all_clean(&shared);
    let labels: Vec<Step> = shared.lock().unwrap().steps.iter().map(|s| s.0).collect();
    assert_eq!(
        labels,
        [
            Step::Copy,
            Step::Grow,
            Step::Partitions,
            Step::Finish,
            Step::Check
        ]
    );
}

#[test]
fn a_gpt_disk_grows_in_place_with_its_backup_table_at_the_new_end() {
    let dir = tempfile::tempdir().unwrap();
    let path = disk(dir.path(), TableKind::Gpt, 64, &[16, 16]);
    let (result, shared) = run_job(request(&path, 128, &[(0, 32)]));
    result.unwrap();
    assert_eq!(std::fs::metadata(&path).unwrap().len(), 128 * MIB);
    assert_eq!(sizes_of(&path), [32 * MIB, 16 * MIB]);
    let mut f = std::fs::File::open(&path).unwrap();
    let mut header = [0u8; 8];
    f.seek(SeekFrom::Start(128 * MIB - SECTOR)).unwrap();
    f.read_exact(&mut header).unwrap();
    assert_eq!(&header, b"EFI PART", "the backup header is the last sector");
    f.seek(SeekFrom::Start(64 * MIB - SECTOR)).unwrap();
    f.read_exact(&mut header).unwrap();
    assert_eq!(header, [0u8; 8], "the old backup header is cleared");
    all_clean(&shared);
}

#[test]
fn a_disk_and_its_last_partition_shrink() {
    let dir = tempfile::tempdir().unwrap();
    let path = disk(dir.path(), TableKind::Mbr, 64, &[16, 16]);
    let (result, shared) = run_job(request(&path, 32, &[(1, 14)]));
    result.unwrap();
    assert_eq!(std::fs::metadata(&path).unwrap().len(), 32 * MIB);
    assert_eq!(sizes_of(&path), [16 * MIB, 14 * MIB]);
    all_clean(&shared);
}

#[test]
fn a_shrink_the_filesystem_refuses_is_found_before_a_write() {
    let dir = tempfile::tempdir().unwrap();
    let path = disk(dir.path(), TableKind::Mbr, 64, &[16, 16]);
    let before = std::fs::read(&path).unwrap();
    // 8 MiB would turn this FAT16 volume into FAT12, which FAT cannot do in place.
    let err = plan(&request(&path, 64, &[(1, 8)])).unwrap_err();
    assert!(
        format!("{err:#}").contains("partition 2 cannot shrink"),
        "{err:#}"
    );
    assert_eq!(std::fs::read(&path).unwrap(), before, "nothing was written");
}

#[test]
fn a_disk_too_small_for_its_partitions_is_refused_before_a_write() {
    let dir = tempfile::tempdir().unwrap();
    let path = disk(dir.path(), TableKind::Gpt, 64, &[16, 16]);
    let before = std::fs::read(&path).unwrap();
    // The partitions end at 33 MiB and GPT needs 33 sectors after them.
    let err = plan(&request(&path, 33, &[])).unwrap_err();
    assert!(format!("{err}").contains("the partitions need"), "{err}");
    let (result, _) = run_job(request(&path, 33, &[]));
    assert!(result.is_err());
    assert_eq!(std::fs::read(&path).unwrap(), before, "nothing was written");
}

#[test]
fn a_vhd_keeps_one_footer_at_its_new_end() {
    let dir = tempfile::tempdir().unwrap();
    let raw = disk(dir.path(), TableKind::Mbr, 64, &[16, 16]);
    let path = dir.path().join("disk.vhd");
    let mut bytes = std::fs::read(&raw).unwrap();
    bytes.extend_from_slice(&dsk_vm::vhd::build_vhd_footer(64 * MIB));
    std::fs::write(&path, bytes).unwrap();
    let (result, shared) = run_job(request(&path, 96, &[(1, 40)]));
    result.unwrap();
    let bytes = std::fs::read(&path).unwrap();
    assert_eq!(bytes.len() as u64, 96 * MIB + SECTOR);
    assert_eq!(&bytes[bytes.len() - 512..bytes.len() - 504], b"conectix");
    let at: Vec<usize> = (0..bytes.len() / 512)
        .filter(|i| bytes[i * 512..].starts_with(b"conectix"))
        .collect();
    assert_eq!(
        at.len(),
        1,
        "no stray footer is left in the free space: {at:?}"
    );
    assert_eq!(sizes_of(&path), [16 * MIB, 40 * MIB]);
    all_clean(&shared);
}

/// A 64 MiB MBR disk holding a 16 MiB classic HFS volume with 512-byte blocks (32 MiB cap).
fn hfs_disk(dir: &Path) -> PathBuf {
    use crate::partition::provision::{place, write_table, Geometry, PartSpec};
    let path = dir.join("mac.img");
    let spec = PartSpec {
        size: Some(16 * MIB),
        type_text: Some("AF".to_string()),
        name: None,
    };
    let placed = place(&[spec], TableKind::Mbr, 64 * MIB, MIB, Geometry::default()).unwrap();
    let mut file = std::fs::File::create(&path).unwrap();
    file.set_len(64 * MIB).unwrap();
    write_table(
        &mut file,
        TableKind::Mbr,
        &placed,
        64 * MIB,
        Geometry::default(),
    )
    .unwrap();
    let hfs = fs_mac::hfs::create_blank_hfs(16 * MIB, 512, "Mac").unwrap();
    file.seek(SeekFrom::Start(placed[0].start_byte())).unwrap();
    file.write_all(&hfs).unwrap();
    path
}

#[test]
fn a_grow_past_classic_hfs_s_block_limit_is_found_before_a_write() {
    let dir = tempfile::tempdir().unwrap();
    let path = hfs_disk(dir.path());
    let before = std::fs::read(&path).unwrap();
    let err = plan(&request(&path, 64, &[(0, 40)])).unwrap_err();
    let msg = format!("{err:#}");
    assert!(msg.contains("partition 1 cannot grow to 40.0 MiB"), "{msg}");
    assert!(msg.contains("65535"), "{msg}");
    let (result, _) = run_job(request(&path, 64, &[(0, 40)]));
    assert!(result.is_err());
    assert_eq!(std::fs::read(&path).unwrap(), before, "nothing was written");
}

#[test]
fn an_hfs_volume_past_its_block_limit_is_rebuilt_with_larger_blocks() {
    let dir = tempfile::tempdir().unwrap();
    let path = hfs_disk(dir.path());
    let out = dir.path().join("mac-resized.img");
    let mut req = request(&path, 64, &[(0, 40)]);
    req.copy_to = Some(out.clone());
    req.rebuild = vec![(0, 4096)];
    let (result, shared) = run_job(req);
    result.unwrap();
    let steps: Vec<Step> = shared.lock().unwrap().steps.iter().map(|s| s.0).collect();
    assert_eq!(
        steps,
        [
            Step::Copy,
            Step::Rebuild,
            Step::Partitions,
            Step::Place,
            Step::Check
        ]
    );
    assert_eq!(sizes_of(&out), [40 * MIB]);
    let mut f = std::fs::File::open(&out).unwrap();
    assert_eq!(classic_hfs_block(&mut f, MIB), Some(4096));
    let fs = fs_mac::hfs::HfsFilesystem::open(f, MIB).unwrap();
    assert_eq!(fs.volume_summary().volume_name, "Mac");
    all_clean(&shared);
}

/// `raw` packed into `dir/disk.chd` with chdman's hard-disk defaults.
#[cfg(feature = "chd")]
fn chd_of(raw: &Path, dir: &Path) -> PathBuf {
    use crate::rbformats::chd_options::{ChdOptions, ChdProfile};
    let len = std::fs::metadata(raw).unwrap().len();
    let mut r = std::fs::File::open(raw).unwrap();
    crate::rbformats::chd::compress_chd_expand(
        &mut r,
        &dir.join("disk"),
        len,
        Some(ChdOptions::defaults_for(ChdProfile::Hd)),
        &mut |_| {},
        &|| false,
        &mut |_| {},
    )
    .unwrap();
    dir.join("disk.chd")
}

#[cfg(feature = "chd")]
fn chd_sizes(path: &Path) -> Vec<u64> {
    let mut r = crate::model::source_reader::open_read(path).unwrap();
    let t = PartitionTable::detect(&mut r).unwrap();
    t.partitions().iter().map(|p| p.size_bytes).collect()
}

#[cfg(feature = "chd")]
#[test]
fn a_chd_is_unpacked_resized_and_packed_with_its_settings() {
    let dir = tempfile::tempdir().unwrap();
    let raw = disk(dir.path(), TableKind::Mbr, 64, &[16, 16]);
    let src = chd_of(&raw, dir.path());
    let out = dir.path().join("disk-resized.chd");
    let mut req = request(&src, 96, &[(1, 40)]);
    req.copy_to = Some(out.clone());
    let layout = plan(&req).unwrap();
    assert_eq!(layout.old_disk_size, 64 * MIB);
    assert!(
        layout.space.needed >= 96 * MIB,
        "the raw work file is counted"
    );
    let (result, shared) = run_job(req);
    result.unwrap();
    let steps: Vec<Step> = shared.lock().unwrap().steps.iter().map(|s| s.0).collect();
    assert_eq!(
        steps,
        [
            Step::Unpack,
            Step::Grow,
            Step::Partitions,
            Step::Finish,
            Step::Check,
            Step::Pack
        ]
    );
    all_clean(&shared);
    let before = crate::rbformats::chd::chd_shape(&src).unwrap();
    let after = crate::rbformats::chd::chd_shape(&out).unwrap();
    assert_eq!(after.logical_bytes, 96 * MIB);
    assert_eq!(
        (after.codecs, after.hunk_bytes),
        (before.codecs, before.hunk_bytes)
    );
    assert_eq!(chd_sizes(&out), [16 * MIB, 40 * MIB]);
    assert_eq!(
        chd_sizes(&src),
        [16 * MIB, 16 * MIB],
        "the original is untouched"
    );
    let leftovers: Vec<_> = std::fs::read_dir(dir.path())
        .unwrap()
        .filter_map(|e| e.ok())
        .map(|e| e.file_name().to_string_lossy().into_owned())
        .filter(|n| n.starts_with('.'))
        .collect();
    assert!(leftovers.is_empty(), "no work files left: {leftovers:?}");
}

#[cfg(feature = "chd")]
#[test]
fn a_chd_resized_in_place_is_replaced_only_when_whole() {
    let dir = tempfile::tempdir().unwrap();
    let raw = disk(dir.path(), TableKind::Gpt, 64, &[16, 16]);
    let src = chd_of(&raw, dir.path());
    let (result, _) = run_job(request(&src, 80, &[(0, 24)]));
    result.unwrap();
    assert_eq!(
        crate::rbformats::chd::chd_shape(&src)
            .unwrap()
            .logical_bytes,
        80 * MIB
    );
    assert_eq!(chd_sizes(&src), [24 * MIB, 16 * MIB]);
}

#[test]
fn not_enough_free_space_is_refused_before_a_write() {
    let dir = tempfile::tempdir().unwrap();
    let path = disk(dir.path(), TableKind::Mbr, 64, &[16, 16]);
    // Far more than any test machine has free.
    let err = plan(&request(&path, 1 << 30, &[])).unwrap_err();
    assert!(format!("{err:#}").contains("this needs about"), "{err:#}");
}

/// A VxFS volume HP-UX 11.11's mkfs made (layout 4, or 3 for `lab3`), unpacked.
fn hpux_vxfs(name: &str) -> Vec<u8> {
    let root = std::path::Path::new(env!("CARGO_MANIFEST_DIR"));
    let packed = std::fs::read(root.join("tests/fixtures/vxfs").join(name)).unwrap();
    zstd::decode_all(packed.as_slice()).unwrap()
}

fn vxfs_files(img: &[u8]) -> Vec<(String, Vec<u8>)> {
    use disk_core::filesystem::Filesystem;
    let mut fs =
        fs_unix::vxfs::VxfsFilesystem::open(std::io::Cursor::new(img.to_vec()), 0).unwrap();
    let mut out = Vec::new();
    let mut todo = vec![fs.root().unwrap()];
    while let Some(dir) = todo.pop() {
        for e in fs.list_directory(&dir).unwrap() {
            if e.is_directory() {
                todo.push(e);
            } else {
                let data = fs.read_file(&e, usize::MAX).unwrap();
                out.push((e.path.clone(), data));
            }
        }
    }
    out.sort();
    out
}

#[test]
fn a_vxfs_volume_shrinks_with_its_extents_and_counts_in_step() {
    use fs_unix::vxfs_edit::trim::{shrink, trim_info};
    for name in [
        "hpux1111_lab1k.img.zst",
        "hpux1111_lab8k.img.zst",
        "hpux1111_lab3_1k.img.zst",
    ] {
        let mut img = hpux_vxfs(name);
        let before = vxfs_files(&img);
        let t = trim_info(std::io::Cursor::new(&mut img), 0).unwrap();
        assert!(t.min_blocks < t.blocks, "{name}: {t:?}");
        let r = shrink(std::io::Cursor::new(&mut img), 0, t.min_blocks, &mut |_| {}).unwrap();
        assert_eq!(r.new_blocks, t.min_blocks);
        img.truncate((t.min_blocks * t.bsize) as usize);
        // The counts the shrink rewrote agree with the maps again, and every file reads the same.
        let again = trim_info(std::io::Cursor::new(&mut img), 0).unwrap();
        assert_eq!(again.blocks, t.min_blocks, "{name}");
        assert_eq!(vxfs_files(&img), before, "{name}");
    }
}

#[test]
fn a_vxfs_volume_grows_and_its_files_and_counts_hold() {
    use fs_unix::vxfs_edit::trim::{grow, trim_info};
    let fixtures = [
        ("hpux1111_lab1k.img.zst", 4),
        ("hpux1111_lab8k.img.zst", 3),
        ("hpux1111_lab3_1k.img.zst", 3),
    ];
    for (name, add) in fixtures {
        let mut img = hpux_vxfs(name);
        let before = vxfs_files(&img);
        let t = trim_info(std::io::Cursor::new(&mut img), 0).unwrap();
        // Past several new allocation units, so the extent map and AU states must grow too.
        let new = t.blocks + add * 32768 + 1000;
        img.resize((new * t.bsize) as usize, 0);
        grow(std::io::Cursor::new(&mut img), 0, new, &mut |_| {}).unwrap();
        // trim_info refuses a volume whose maps and superblock disagree on the free count.
        let again = trim_info(std::io::Cursor::new(&mut img), 0).unwrap();
        assert_eq!(again.blocks, new, "{name}");
        assert_eq!(vxfs_files(&img), before, "{name}");
        let r = fs_unix::vxfs_edit::trim::shrink(
            std::io::Cursor::new(&mut img),
            0,
            t.blocks,
            &mut |_| {},
        )
        .unwrap();
        assert_eq!(r.new_blocks, t.blocks, "{name}: shrinks back");
    }
}

#[test]
fn a_bare_beos_bfs_volume_grows_with_its_disk_and_shrinks_back() {
    use fs_unix::bfs::BfsEndian;
    let dir = tempfile::tempdir().unwrap();
    let path = dir.path().join("bebox.img");
    let img = fs_unix::bfs_write::create_blank_bfs(72 * MIB, 1024, "BeOS", BfsEndian::Big).unwrap();
    std::fs::write(&path, img).unwrap();
    let idx = table(&path).partitions()[0].index;
    let (r, shared) = run_job(request(&path, 1024, &[(idx, 1024)]));
    r.unwrap();
    all_clean(&shared);
    assert_eq!(std::fs::metadata(&path).unwrap().len(), 1024 * MIB);
    let fs = fs_unix::bfs::BfsFilesystem::open(std::fs::File::open(&path).unwrap(), 0).unwrap();
    assert_eq!(fs.superblock().num_blocks, 1024 * 1024);
    let (r, shared) = run_job(request(&path, 72, &[(idx, 72)]));
    r.unwrap();
    all_clean(&shared);
}

#[test]
fn a_beos_intel_bfs_partition_grows_and_shrinks_inside_its_mbr() {
    use fs_unix::bfs::BfsEndian;
    let dir = tempfile::tempdir().unwrap();
    let path = dir.path().join("beos.img");
    let img =
        fs_unix::bfs_write::create_blank_bfs(72 * MIB, 1024, "BeOS", BfsEndian::Little).unwrap();
    let mut disk = vec![0u8; (80 * MIB) as usize];
    disk[MIB as usize..(MIB + 72 * MIB) as usize].copy_from_slice(&img);
    disk[446 + 4] = 0xEB;
    disk[446 + 8..446 + 12].copy_from_slice(&2048u32.to_le_bytes());
    disk[446 + 12..446 + 16].copy_from_slice(&((72 * MIB / 512) as u32).to_le_bytes());
    disk[510] = 0x55;
    disk[511] = 0xAA;
    std::fs::write(&path, disk).unwrap();
    let idx = table(&path).partitions()[0].index;
    let (r, shared) = run_job(request(&path, 256, &[(idx, 200)]));
    r.unwrap();
    all_clean(&shared);
    assert_eq!(sizes_of(&path), [200 * MIB]);
    let open = || fs_unix::bfs::BfsFilesystem::open(std::fs::File::open(&path).unwrap(), MIB);
    assert_eq!(open().unwrap().superblock().num_blocks, 200 * 1024);
    let (r, shared) = run_job(request(&path, 80, &[(idx, 72)]));
    r.unwrap();
    all_clean(&shared);
    assert_eq!(open().unwrap().superblock().num_blocks, 72 * 1024);
}

#[test]
fn a_layout_3_vxfs_volume_resizes_but_is_not_edited() {
    let img = hpux_vxfs("hpux1111_lab3_1k.img.zst");
    let err = fs_unix::vxfs_edit::VxfsEditor::open(std::io::Cursor::new(img.clone()), 0)
        .err()
        .expect("layout 3 editing is refused");
    assert!(err.to_string().contains("layout 3"), "{err}");
    let t = fs_unix::vxfs_edit::trim::trim_info(std::io::Cursor::new(img), 0).unwrap();
    assert!(t.min_blocks < t.blocks, "{t:?}");
}

#[test]
fn an_sgi_disk_s_swap_and_volume_slot_follow_it_when_it_shrinks() {
    use crate::partition::sgi_hdd_builder::{write_sgi_efs_hdd, SgiHddOptions};
    use part_tables::sgi::{SgiPartitionEntry, SgiPartitionType, SgiVolumeHeader};
    let dir = tempfile::tempdir().unwrap();
    let path = dir.path().join("indy.img");
    write_sgi_efs_hdd(
        &mut std::fs::File::create(&path).unwrap(),
        &SgiHddOptions::new(64 * MIB, "indy"),
    )
    .unwrap();
    let root = table(&path).partitions()[0].index;
    run_job(request(&path, 64, &[(root, 48)])).0.unwrap();
    // The IRIX 5.3 Indy layout: swap after the root, at the end of the disk, holding old pages.
    let header = |p: &Path| SgiVolumeHeader::parse(&std::fs::read(p).unwrap()[..512]).unwrap();
    let mut vh = header(&path);
    let (old_at, old_len) = (56 * MIB, 8 * MIB);
    vh.partitions[1] = SgiPartitionEntry {
        first: (old_at / 512) as u32,
        blocks: (old_len / 512) as u32,
        partition_type_raw: SgiPartitionType::Raw.as_u32(),
    };
    let mut f = open_rw(&path).unwrap();
    f.write_all(&vh.to_bytes()).unwrap();
    f.seek(SeekFrom::Start(old_at)).unwrap();
    f.write_all(&vec![0xA5u8; old_len as usize]).unwrap();
    drop(f);

    let (result, shared) = run_job(request(&path, 40, &[(root, 24)]));
    result.unwrap();
    all_clean(&shared);

    let vh = header(&path);
    let swap = &vh.partitions[1];
    let (at, len) = (swap.first as u64 * 512, swap.blocks as u64 * 512);
    assert_eq!(swap.partition_type(), SgiPartitionType::Raw);
    assert_eq!(len, old_len);
    let volume = vh.partitions[10].blocks as u64 * 512;
    let cyl = vh.device_parameters.trks0 as u64 * vh.device_parameters.secs as u64 * 512;
    assert_eq!(volume, (40 * MIB / cyl) * cyl);
    assert_eq!(at + len, volume, "swap ends the volume");
    let bytes = std::fs::read(&path).unwrap();
    assert!(bytes[at as usize..(at + len) as usize]
        .iter()
        .all(|&b| b == 0));
}

#[test]
fn a_prep_disk_keeps_its_partitions_inside_the_rs6k_cores_ide_size() {
    let dir = tempfile::tempdir().unwrap();
    let path = disk(dir.path(), TableKind::Mbr, 64, &[4, 40]);
    let mut img = std::fs::read(&path).unwrap();
    let plain = table(&path);
    img[446 + 4] = 0x41;
    std::fs::write(&path, img).unwrap();
    let t = table(&path);
    let parts = t.partitions();
    let end = parts
        .iter()
        .map(|p| p.byte_offset() + p.size_bytes)
        .max()
        .unwrap();
    // The core reports (sectors >> 10) x 1008 sectors: 64 MiB is 128 cylinders, 129,024 sectors.
    assert_eq!(usable_end(&t, &parts, 64 * MIB), 128 * 1008 * 512);
    assert_eq!(usable_end(&plain, &plain.partitions(), 64 * MIB), 64 * MIB);
    let needed = disk_needed(&t, &parts, end);
    assert!(needed > end && usable_end(&t, &parts, needed) >= end);
    assert_eq!(disk_needed(&plain, &plain.partitions(), end), end);
    // A disk that ends with the last partition is refused with the size that works.
    let mut req = request(&path, 64, &[]);
    req.disk_size = end;
    let err = plan(&req).unwrap_err().to_string();
    assert!(err.contains(&format_size(needed)), "{err}");
    req.disk_size = needed;
    plan(&req).unwrap();
}
