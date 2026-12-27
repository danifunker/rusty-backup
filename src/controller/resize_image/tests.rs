use super::*;
use crate::controller::inspect::{
    InspectAction, InspectController, InspectServices, InspectSource, JobRegistry,
};
use crate::model::job::NoNotify;
use crate::partition::type_catalog::TableKind;

use ResizeImageAction as A;

/// Inspect on `path`, as the shells open it, then the wizard on what Inspect hands over.
fn wizard(path: &Path) -> ResizeImageController {
    let mut inspect = InspectController::new(InspectServices {
        jobs: JobRegistry::new(),
        notify: Arc::new(NoNotify),
    });
    inspect.apply(InspectAction::Open(InspectSource::Image {
        path: path.to_path_buf(),
        temp: None,
    }));
    while inspect.loading().is_some() {
        std::thread::sleep(std::time::Duration::from_millis(2));
        inspect.tick();
    }
    let source = inspect
        .resize_image_source()
        .expect("an image file with a table");
    let mut c = ResizeImageController::new(Arc::new(NoNotify));
    c.apply(A::Open(Box::new(source)));
    c.wait_idle();
    c
}

fn sizes(path: &Path) -> Vec<u64> {
    let t = crate::partition::PartitionTable::detect(&mut std::fs::File::open(path).unwrap());
    t.unwrap()
        .partitions()
        .iter()
        .map(|p| p.size_bytes)
        .collect()
}

#[test]
fn the_wizard_grows_a_copy_and_leaves_free_space() {
    let dir = tempfile::tempdir().unwrap();
    let src = crate::controller::test_fixtures::fat_disk(dir.path(), TableKind::Mbr, 64, &[16, 16]);
    let mut c = wizard(&src);
    assert_eq!(c.page(), Page::Size);
    assert_eq!(c.disk_text(), "64M");
    assert_eq!(
        c.rows()[1].title,
        "Partition 2 of 2: Partition 2 (FAT32 (LBA))"
    );
    c.apply(A::SetDiskSize("96M".into()));
    assert_eq!(c.disk_change(), "Grows by 32.0 MiB");
    c.apply(A::Next);
    assert_eq!(c.page(), Page::Check);
    c.wait_idle();
    assert!(c.checks().iter().all(|r| r.verdict == Some(Verdict::Clean)));
    c.apply(A::Next);
    assert_eq!(c.page(), Page::Partitions);
    c.apply(A::SetSizeText {
        index: 1,
        text: "40".into(),
    });
    assert_eq!(c.rows()[1].mode, PartMode::Custom);
    assert_eq!(c.free_at_end(), Some(39 * MIB));
    c.apply(A::Next);
    c.wait_idle();
    assert_eq!(c.page(), Page::Review, "{:?}", c.plan_error());
    let review = c.review().join("\n");
    assert!(review.contains("Copy the image to "), "{review}");
    assert!(review.contains("Disk: 64.0 MiB -> 96.0 MiB"), "{review}");
    assert!(
        review.contains("Free space left at the end: 39.0 MiB"),
        "{review}"
    );
    assert!(
        c.apply(A::Start).is_empty(),
        "a copy starts without a question"
    );
    assert_eq!(c.page(), Page::Work);
    c.wait_idle();
    assert_eq!(c.page(), Page::Done);
    assert_eq!(c.outcome(), Some(&Ok(())));
    assert!(c
        .steps()
        .iter()
        .all(|(_, s)| matches!(s, StepState::Done(_))));
    let out = dir.path().join("disk-resized.img");
    assert_eq!(sizes(&out), [16 * MIB, 40 * MIB]);
    assert_eq!(std::fs::metadata(&out).unwrap().len(), 96 * MIB);
    assert_eq!(
        sizes(&src),
        [16 * MIB, 16 * MIB],
        "the original is untouched"
    );
    assert!(!c.take_disk_changed());
    c.apply(A::OpenResult);
    assert_eq!(c.take_open_request(), Some(out));
}

#[test]
fn fill_gives_one_partition_the_space_the_others_leave() {
    let dir = tempfile::tempdir().unwrap();
    let src = crate::controller::test_fixtures::fat_disk(dir.path(), TableKind::Mbr, 64, &[16, 16]);
    let mut c = wizard(&src);
    c.apply(A::SetDiskSize("96M".into()));
    c.apply(A::SetMode {
        index: 0,
        mode: PartMode::Fill,
    });
    c.apply(A::SetMode {
        index: 1,
        mode: PartMode::Fill,
    });
    assert_eq!(c.rows()[0].mode, PartMode::Keep, "one Fill row at a time");
    // 96 MiB less the 1 MiB head and partition 1's 16 MiB.
    assert_eq!(c.final_sizes().unwrap(), [(0, 16 * MIB), (1, 79 * MIB)]);
    assert_eq!(c.free_at_end(), Some(0));
    let (before, after) = c.bars();
    assert_eq!(before.last().unwrap().kind, SegmentKind::Free);
    assert_eq!(after.len(), 2, "no free space left");
}

#[test]
fn a_layout_that_does_not_fit_or_goes_below_the_minimum_is_named() {
    let dir = tempfile::tempdir().unwrap();
    let src = crate::controller::test_fixtures::fat_disk(dir.path(), TableKind::Gpt, 64, &[16, 16]);
    let mut c = wizard(&src);
    c.apply(A::SetDiskSize("20M".into()));
    let err = c.live_error().unwrap();
    assert!(err.starts_with("The partitions need 33.0 MiB"), "{err}");
    c.apply(A::SetDiskSize("64M".into()));
    assert_eq!(c.live_error(), None);
    let min = c.rows()[1].minimum.expect("the probe read a minimum");
    c.apply(A::SetSizeText {
        index: 1,
        text: stamp_mib(min - MIB),
    });
    let err = c.live_error();
    eprintln!("min={min} err={err:?}");
    assert!(err.unwrap_or_default().contains("can shrink to"));
}

#[test]
fn in_place_asks_first_and_reports_the_disk_changed() {
    let dir = tempfile::tempdir().unwrap();
    let src = crate::controller::test_fixtures::fat_disk(dir.path(), TableKind::Mbr, 64, &[16, 16]);
    let mut c = wizard(&src);
    c.apply(A::SetDiskSize("80M".into()));
    c.apply(A::SetCheck(false));
    c.apply(A::Next);
    assert_eq!(c.page(), Page::Check);
    assert!(c.checks().is_empty(), "no check was started");
    c.apply(A::Next);
    c.apply(A::Next);
    c.wait_idle();
    assert_eq!(c.page(), Page::Review, "{:?}", c.plan_error());
    c.apply(A::SetInPlace(true));
    let fx = c.apply(A::Start);
    assert!(matches!(fx.as_slice(), [Effect::Confirm(_)]));
    assert_eq!(c.page(), Page::Review, "nothing starts before the answer");
    c.apply(A::Confirmed {
        purpose: purpose::IN_PLACE,
        yes: true,
    });
    c.wait_idle();
    assert_eq!(c.outcome(), Some(&Ok(())));
    assert_eq!(std::fs::metadata(&src).unwrap().len(), 80 * MIB);
    assert!(c.take_disk_changed());
}

#[test]
fn the_copy_name_is_numbered_when_taken() {
    let dir = tempfile::tempdir().unwrap();
    let src = dir.path().join("disk.img");
    assert_eq!(default_copy(&src), dir.path().join("disk-resized.img"));
    std::fs::write(dir.path().join("disk-resized.img"), b"x").unwrap();
    assert_eq!(default_copy(&src), dir.path().join("disk-resized-2.img"));
}

#[test]
fn an_hfs_partition_past_its_limit_is_marked_for_a_rebuild() {
    let dir = tempfile::tempdir().unwrap();
    let path = dir.path().join("mac.img");
    let disk = crate::controller::test_fixtures::fat_disk(dir.path(), TableKind::Mbr, 64, &[16]);
    std::fs::rename(&disk, &path).unwrap();
    let hfs = fs_mac::hfs::create_blank_hfs(16 * MIB, 512, "Mac").unwrap();
    let mut f = std::fs::OpenOptions::new().write(true).open(&path).unwrap();
    use std::io::{Seek, SeekFrom, Write};
    f.seek(SeekFrom::Start(MIB)).unwrap();
    f.write_all(&hfs).unwrap();
    drop(f);
    let mut c = wizard(&path);
    assert_eq!(c.rows()[0].hfs_block, Some(512));
    c.apply(A::SetSizeText {
        index: 0,
        text: "30".into(),
    });
    assert_eq!(c.rebuild_block(0), None, "30 MiB fits 512-byte blocks");
    c.apply(A::SetSizeText {
        index: 0,
        text: "40".into(),
    });
    assert_eq!(c.rebuild_block(0), Some(4096));
    assert!(c
        .row_warning(0)
        .unwrap()
        .contains("rebuilt with 4 KiB blocks"));
    c.apply(A::SetCheck(false));
    c.apply(A::Next);
    c.apply(A::Next);
    c.apply(A::Next);
    c.wait_idle();
    assert_eq!(c.page(), Page::Review, "{:?}", c.plan_error());
    assert!(c.review().join("\n").contains("rebuilt with 4 KiB blocks"));
    c.apply(A::Start);
    c.wait_idle();
    assert_eq!(c.outcome(), Some(&Ok(())), "{:?}", c.steps());
}

#[test]
fn a_bare_volume_grows_and_shrinks_with_its_disk() {
    let dir = tempfile::tempdir().unwrap();
    let img = dir.path().join("vol.img");
    std::fs::write(
        &img,
        fs_pc::fat::create_blank_fat(16 * MIB, Some("T")).unwrap(),
    )
    .unwrap();
    let mut c = wizard(&img);
    assert!(c.rows()[0].whole);
    assert_eq!(c.rows()[0].modes(), [PartMode::Fill]);
    c.apply(A::SetDiskSize("24M".into()));
    assert_eq!(c.final_sizes().unwrap(), [(0, 24 * MIB)]);
    assert_eq!(c.free_at_end(), Some(0));
    assert_eq!(c.live_error(), None);
    c.apply(A::SetSizeText {
        index: 0,
        text: "1".into(),
    });
    assert_eq!(
        c.rows()[0].mode,
        PartMode::Fill,
        "a bare volume's size is the disk's"
    );
    c.apply(A::Next);
    c.wait_idle();
    c.apply(A::Next);
    c.apply(A::Next);
    c.wait_idle();
    assert_eq!(c.page(), Page::Review, "{:?}", c.plan_error());
    c.apply(A::SetInPlace(true));
    c.apply(A::Start);
    c.apply(A::Confirmed {
        purpose: purpose::IN_PLACE,
        yes: true,
    });
    c.wait_idle();
    assert_eq!(c.outcome(), Some(&Ok(())), "{:?}", c.steps());
    assert_eq!(std::fs::metadata(&img).unwrap().len(), 24 * MIB);
    assert!(c
        .after_checks()
        .iter()
        .all(|r| r.verdict == Some(Verdict::Clean)));
    // And back down: the volume shrinks first, then the file.
    let mut c = wizard(&img);
    c.apply(A::SetDiskSize("20M".into()));
    c.apply(A::SetCheck(false));
    for _ in 0..3 {
        c.apply(A::Next);
        c.wait_idle();
    }
    assert_eq!(c.page(), Page::Review, "{:?}", c.plan_error());
    c.apply(A::SetInPlace(true));
    c.apply(A::Start);
    c.apply(A::Confirmed {
        purpose: purpose::IN_PLACE,
        yes: true,
    });
    c.wait_idle();
    assert_eq!(c.outcome(), Some(&Ok(())), "{:?}", c.steps());
    assert_eq!(std::fs::metadata(&img).unwrap().len(), 20 * MIB);
}

/// Run the wizard to Review and write in place.
fn write_in_place(c: &mut ResizeImageController) {
    for _ in 0..3 {
        c.apply(A::Next);
        c.wait_idle();
    }
    assert_eq!(c.page(), Page::Review, "{:?}", c.plan_error());
    c.apply(A::SetInPlace(true));
    c.apply(A::Start);
    c.apply(A::Confirmed {
        purpose: purpose::IN_PLACE,
        yes: true,
    });
    c.wait_idle();
    assert_eq!(c.outcome(), Some(&Ok(())), "{:?}", c.steps());
}

#[test]
fn a_volume_group_shrinks_with_its_extents_moved_and_grows_back() {
    let dir = tempfile::tempdir().unwrap();
    let mut map = vec![(0, 0); 64];
    map[..7].copy_from_slice(&[(0, 0), (1, 0), (0, 0), (0, 0), (2, 0), (2, 1), (3, 0)]);
    map[40] = (3, 1);
    let img = crate::controller::test_fixtures::hpux_volume_group(dir.path(), &map);
    let mut c = wizard(&img);
    let row = c.rows()[0].clone();
    assert!(row.whole && row.group.is_some(), "{row:?}");
    let lvs: Vec<_> = c.rows().iter().filter(|r| r.lv.is_some()).collect();
    assert_eq!(lvs.len(), 3, "a row per LV under the group's own");
    assert!(
        lvs.iter()
            .all(|r| r.fixed.is_some() && r.modes() == [PartMode::Keep]),
        "LVs with no filesystem keep their size: {lvs:?}"
    );
    let floor = 2 * MIB;
    assert_eq!(
        row.minimum,
        Some(floor),
        "five extents in use, rounded up to a MiB"
    );
    assert!(row.note().contains("HP-UX volume group"), "{}", row.note());
    c.apply(A::SetDiskSize("1M".into()));
    assert!(c.live_error().unwrap_or_default().contains("volume group"));
    c.apply(A::SetDiskSize("2M".into()));
    write_in_place(&mut c);
    assert_eq!(std::fs::metadata(&img).unwrap().len(), floor);
    let detect = |p: &Path| {
        crate::partition::PartitionTable::detect(&mut std::fs::File::open(p).unwrap()).unwrap()
    };
    let crate::partition::PartitionTable::HpuxLvm(lvm) = detect(&img) else {
        panic!("not HP-UX LVM after the shrink");
    };
    assert_eq!(
        lvm.pe_count, 15,
        "2 MiB holds 15 extents beside the metadata and its pool"
    );
    assert!(lvm.volumes.iter().all(|(_, v)| v.complete));
    let mut c = wizard(&img);
    c.apply(A::SetDiskSize("3M".into()));
    write_in_place(&mut c);
    let crate::partition::PartitionTable::HpuxLvm(lvm) = detect(&img) else {
        panic!("not HP-UX LVM after the grow");
    };
    assert_eq!(lvm.pe_count, 31);
}

#[test]
fn a_fat_volume_is_not_grown_past_what_its_clusters_reach() {
    let dir = tempfile::tempdir().unwrap();
    let img = crate::controller::commander::blank_fat_image(dir.path());
    let mut c = wizard(&img);
    c.apply(A::SetDiskSize("3M".into()));
    for _ in 0..3 {
        c.apply(A::Next);
        c.wait_idle();
    }
    assert_ne!(c.page(), Page::Review);
    let err = c.plan_error().unwrap_or_default();
    assert!(err.contains("the most clusters its FAT holds"), "{err}");
}

/// A Next pressed while the opening reads still run is kept and taken once they end.
#[test]
fn a_next_pressed_while_the_disk_is_read_goes_through_after() {
    let dir = tempfile::tempdir().unwrap();
    let src = crate::controller::test_fixtures::fat_disk(dir.path(), TableKind::Mbr, 64, &[16, 16]);
    let mut inspect = InspectController::new(InspectServices {
        jobs: JobRegistry::new(),
        notify: Arc::new(NoNotify),
    });
    inspect.apply(InspectAction::Open(InspectSource::Image {
        path: src.clone(),
        temp: None,
    }));
    while inspect.loading().is_some() {
        std::thread::sleep(std::time::Duration::from_millis(2));
        inspect.tick();
    }
    let source = inspect.resize_image_source().expect("a table");
    let mut c = ResizeImageController::new(Arc::new(NoNotify));
    c.apply(A::Open(Box::new(source)));
    c.apply(A::Next);
    let start = std::time::Instant::now();
    while c.page() == Page::Size && start.elapsed() < std::time::Duration::from_secs(60) {
        c.tick();
        std::thread::sleep(std::time::Duration::from_millis(2));
    }
    assert_eq!(c.page(), Page::Check);
}

/// A 64 MiB MBR disk: a 16 MiB FAT primary, then an extended partition with one 16 MiB FAT logical.
fn logical_disk(dir: &Path) -> PathBuf {
    use std::io::{Seek, SeekFrom, Write};
    let mut d = vec![0u8; 512];
    let entry = |d: &mut [u8], at: usize, ty: u8, start: u32, len: u32| {
        d[at + 4] = ty;
        d[at + 8..at + 12].copy_from_slice(&start.to_le_bytes());
        d[at + 12..at + 16].copy_from_slice(&len.to_le_bytes());
    };
    entry(&mut d, 446, 0x0C, 2048, 32768);
    entry(&mut d, 462, 0x0F, 34816, 2048 + 32768);
    d[510] = 0x55;
    d[511] = 0xAA;
    let mut ebr = vec![0u8; 512];
    entry(&mut ebr, 446, 0x0C, 2048, 32768);
    ebr[510] = 0x55;
    ebr[511] = 0xAA;
    let path = dir.join("logical.img");
    let mut f = std::fs::File::create(&path).unwrap();
    f.set_len(64 * MIB).unwrap();
    f.write_all(&d).unwrap();
    f.seek(SeekFrom::Start(34816 * 512)).unwrap();
    f.write_all(&ebr).unwrap();
    for at in [2048u64, 36864] {
        f.seek(SeekFrom::Start(at * 512)).unwrap();
        f.write_all(&crate::controller::test_fixtures::blank_fat(16 * MIB, None))
            .unwrap();
    }
    path
}

#[test]
fn the_last_logical_partition_fills_a_grown_disk() {
    let dir = tempfile::tempdir().unwrap();
    let src = logical_disk(dir.path());
    let mut c = wizard(&src);
    assert_eq!(
        c.rows().len(),
        2,
        "the logical is a row; its container is not"
    );
    assert_eq!(c.row_by_idx(3), Ok(1));
    assert!(c.row_by_idx(2).unwrap_err().contains("extended"));
    c.apply(A::SetDiskSize("96M".into()));
    c.apply(A::Next);
    c.wait_idle();
    c.apply(A::Next);
    c.apply(A::SetMode {
        index: 4,
        mode: PartMode::Fill,
    });
    c.apply(A::Next);
    c.wait_idle();
    assert_eq!(c.page(), Page::Review, "{:?}", c.plan_error());
    c.apply(A::Start);
    c.wait_idle();
    assert_eq!(c.outcome(), Some(&Ok(())));
    let out = dir.path().join("logical-resized.img");
    let t =
        crate::partition::PartitionTable::detect(&mut std::fs::File::open(&out).unwrap()).unwrap();
    let logical = t.partitions().into_iter().find(|p| p.is_logical).unwrap();
    assert_eq!(logical.byte_offset() + logical.size_bytes, 96 * MIB);
}

/// Grow the last of two FAT partitions on a `kind` disk from 64 to 96 MiB (80 on AHDI).
fn grow_last_on(kind: TableKind) {
    // TOS reads 32766 clusters: this fixture's last AHDI partition reaches 64 MiB.
    let disk = if kind == TableKind::Atari {
        "80M"
    } else {
        "96M"
    };
    let dir = tempfile::tempdir().unwrap();
    let src = crate::controller::test_fixtures::fat_disk(dir.path(), kind, 64, &[16, 16]);
    let before = sizes(&src);
    let mut c = wizard(&src);
    let last = c.rows().last().unwrap().index;
    c.apply(A::SetDiskSize(disk.into()));
    // The fixture puts FAT in every partition, which an RDB or X68k type checks as something else.
    c.apply(A::SetCheck(false));
    c.apply(A::Next);
    c.wait_idle();
    c.apply(A::Next);
    c.apply(A::SetMode {
        index: last,
        mode: PartMode::Fill,
    });
    c.apply(A::Next);
    c.wait_idle();
    assert_eq!(
        c.page(),
        Page::Review,
        "{kind:?}: {:?} {:?}",
        c.plan_error(),
        c.live_error()
    );
    c.apply(A::Start);
    c.wait_idle();
    assert_eq!(c.outcome(), Some(&Ok(())), "{kind:?}");
    let out = dir.path().join("disk-resized.img");
    let t =
        crate::partition::PartitionTable::detect(&mut std::fs::File::open(&out).unwrap()).unwrap();
    let grown = t
        .partitions()
        .into_iter()
        .find(|p| p.index == last)
        .unwrap();
    assert!(grown.size_bytes > 40 * MIB, "{kind:?}: {grown:?}");
    assert_eq!(sizes(&src), before, "{kind:?}: the source is untouched");
}

#[test]
fn the_last_partition_of_an_rdb_ahdi_or_x68k_disk_grows() {
    for kind in [TableKind::Rdb, TableKind::Atari, TableKind::X68k] {
        grow_last_on(kind);
    }
}

#[test]
fn a_2mg_prodos_volume_grows_with_its_header_and_keeps_its_comment() {
    let dir = tempfile::tempdir().unwrap();
    let src = dir.path().join("gs.2mg");
    let vol = fs_apple2::prodos::create_blank_prodos(800 * 1024, "GS").unwrap();
    let mut head = dsk_apple::twomg::build_twomg_header(vol.len() as u64);
    head[0x20..0x24].copy_from_slice(&(64 + vol.len() as u32).to_le_bytes());
    head[0x24..0x28].copy_from_slice(&4u32.to_le_bytes());
    std::fs::write(&src, [&head[..], &vol, b"note"].concat()).unwrap();
    let mut c = wizard(&src);
    assert_eq!(c.disk_text(), "819200");
    c.apply(A::SetDiskSize("32M".into()));
    c.apply(A::Next);
    c.wait_idle();
    while c.page() != Page::Review {
        assert!(c.can_next(), "{:?} {:?}", c.plan_error(), c.live_error());
        c.apply(A::Next);
        c.wait_idle();
    }
    c.apply(A::Start);
    c.wait_idle();
    assert_eq!(c.outcome(), Some(&Ok(())));
    let out = std::fs::read(dir.path().join("gs-resized.2mg")).unwrap();
    let hdr = dsk_apple::twomg::parse_twomg_header(&mut &out[..]).unwrap();
    assert_eq!(hdr.data_length, 32 * MIB);
    assert_eq!(&out[out.len() - 4..], b"note");
    let key = &out[64 + 1024..64 + 1536];
    assert_eq!(u16::from_le_bytes([key[41], key[42]]), 65535);
}

#[test]
fn an_atari_partition_is_held_to_what_tos_reads() {
    let dir = tempfile::tempdir().unwrap();
    let src =
        crate::controller::test_fixtures::fat_disk(dir.path(), TableKind::Atari, 64, &[16, 16]);
    let mut c = wizard(&src);
    let last = c.rows().last().unwrap().index;
    c.apply(A::SetDiskSize("1G".into()));
    c.apply(A::SetCheck(false));
    c.apply(A::Next);
    c.wait_idle();
    c.apply(A::Next);
    c.apply(A::SetMode {
        index: last,
        mode: PartMode::Fill,
    });
    c.apply(A::Next);
    c.wait_idle();
    assert_ne!(c.page(), Page::Review);
    let err = c.plan_error().unwrap_or_default().to_string() + &c.live_error().unwrap_or_default();
    assert!(err.contains("TOS reads 32766 clusters"), "{err}");
}
