use super::*;
use crate::model::job::NoNotify;

const MIB: u64 = 1024 * 1024;

fn ctl() -> BuildDiskController {
    BuildDiskController::new(Arc::new(NoNotify))
}

fn act(c: &mut BuildDiskController, a: BuildDiskAction) -> Vec<Effect> {
    c.apply(a)
}

fn image_output(c: &mut BuildDiskController, path: &Path) {
    act(c, BuildDiskAction::SetOutputIsDevice(false));
    act(
        c,
        BuildDiskAction::Picked {
            purpose: purpose::OUTPUT_IMAGE,
            path: Some(path.to_path_buf()),
        },
    );
}

fn fake_device(path: &Path, size: u64) -> DiskDevice {
    std::fs::File::create(path).unwrap().set_len(size).unwrap();
    DiskDevice {
        name: "card".to_string(),
        path: path.to_path_buf(),
        size_bytes: size,
        is_removable: true,
        is_read_only: false,
        is_system: false,
        bus_protocol: "USB".to_string(),
        media_name: "Test card".to_string(),
        partitions: Vec::new(),
    }
}

fn walk_to(c: &mut BuildDiskController, step: Step) {
    for _ in 0..10 {
        if c.step() == step {
            return;
        }
        let before = c.step();
        act(c, BuildDiskAction::Next);
        assert_ne!(
            c.step(),
            before,
            "stuck at {:?}: {:?}",
            before,
            c.next_blocked()
        );
    }
    panic!("never reached {step:?}");
}

fn open_fs(path: &Path, offset: u64) {
    let f = std::fs::File::open(path).unwrap();
    crate::fs::open_filesystem(f, offset, 0, None).expect("opens");
}

#[test]
fn a_rows_source_is_picked_then_measured_in_a_job_and_replaces_its_format() {
    let dir = tempfile::tempdir().unwrap();
    let src = dir.path().join("p.img");
    std::fs::write(&src, vec![0u8; MIB as usize]).unwrap();
    let mut c = ctl();
    act(
        &mut c,
        BuildDiskAction::SetRowFs {
            row: 0,
            fs: Some(FsKind::Fat.into()),
        },
    );
    let fx = act(
        &mut c,
        BuildDiskAction::Table(BuildAction::PickRowSource(0)),
    );
    assert!(matches!(fx.as_slice(), [Effect::PickFile(s)] if s.purpose == purpose::ROW_SOURCE));
    act(
        &mut c,
        BuildDiskAction::Picked {
            purpose: purpose::ROW_SOURCE,
            path: Some(src.clone()),
        },
    );
    c.wait();
    let v = c.table_view();
    assert_eq!(v.rows[0].source.as_deref(), Some(src.as_path()));
    assert_eq!(v.rows[0].source_size, MIB);
    assert_eq!(c.row_content(0), RowContent::Image);
    act(
        &mut c,
        BuildDiskAction::Table(BuildAction::ClearRowSource(0)),
    );
    assert_eq!(c.row_content(0), RowContent::Empty);
}

#[test]
fn a_formatted_rows_folder_is_picked_measured_and_cleared_by_a_source() {
    let dir = tempfile::tempdir().unwrap();
    std::fs::write(dir.path().join("kernel.img"), vec![1u8; 10_000]).unwrap();
    let mut c = ctl();
    act(
        &mut c,
        BuildDiskAction::SetRowFs {
            row: 0,
            fs: Some(FsKind::Fat.into()),
        },
    );
    let fx = act(&mut c, BuildDiskAction::PickRowFolder(0));
    assert!(matches!(fx.as_slice(), [Effect::PickFolder(s)] if s.purpose == purpose::ROW_FOLDER));
    act(
        &mut c,
        BuildDiskAction::Picked {
            purpose: purpose::ROW_FOLDER,
            path: Some(dir.path().to_path_buf()),
        },
    );
    c.wait();
    let v = c.table_view();
    assert_eq!(v.rows[0].folder.as_deref(), Some(dir.path()));
    assert_eq!(c.row_content(0), RowContent::Format);
    act(&mut c, BuildDiskAction::ClearRowFolder(0));
    assert_eq!(c.table_view().rows[0].folder, None);

    // A source image replaces the format, so it drops the folder too.
    act(&mut c, BuildDiskAction::PickRowFolder(0));
    act(
        &mut c,
        BuildDiskAction::Picked {
            purpose: purpose::ROW_FOLDER,
            path: Some(dir.path().to_path_buf()),
        },
    );
    c.wait();
    let src = dir.path().join("kernel.img");
    act(
        &mut c,
        BuildDiskAction::Table(BuildAction::PickRowSource(0)),
    );
    act(
        &mut c,
        BuildDiskAction::Picked {
            purpose: purpose::ROW_SOURCE,
            path: Some(src),
        },
    );
    c.wait();
    assert_eq!(c.table_view().rows[0].folder, None);
}

#[test]
fn partitioned_steps_gain_options_only_when_a_row_formats() {
    let mut c = ctl();
    assert!(!c.steps().contains(&Step::Options));
    act(
        &mut c,
        BuildDiskAction::SetRowFs {
            row: 0,
            fs: Some(FsKind::Fat.into()),
        },
    );
    assert!(c.steps().contains(&Step::Options));
    act(&mut c, BuildDiskAction::SetKind(DiskKind::Volume));
    assert_eq!(
        c.steps(),
        vec![
            Step::Kind,
            Step::Output,
            Step::Disk,
            Step::Options,
            Step::Review,
            Step::Build
        ]
    );
}

#[test]
fn next_is_blocked_with_a_reason_and_back_keeps_entries() {
    let mut c = ctl();
    act(&mut c, BuildDiskAction::Next);
    assert_eq!(c.step(), Step::Output);
    assert!(c.next_blocked().unwrap().contains("save"));
    act(&mut c, BuildDiskAction::Next);
    assert_eq!(c.step(), Step::Output, "blocked");
    image_output(&mut c, Path::new("/tmp/x.img"));
    act(&mut c, BuildDiskAction::Next);
    assert_eq!(c.step(), Step::Disk);
    act(&mut c, BuildDiskAction::SetSize("nonsense".into()));
    assert!(c.next_blocked().is_some());
    act(&mut c, BuildDiskAction::SetSize("64M".into()));
    assert!(c.next_blocked().is_none());
    act(&mut c, BuildDiskAction::Back);
    assert_eq!(c.step(), Step::Output);
    assert_eq!(c.image(), Some(Path::new("/tmp/x.img")));
    assert_eq!(c.size_text(), "64M");
}

#[test]
fn a_volume_size_outside_the_filesystem_limits_blocks_with_the_reason() {
    let mut c = ctl();
    act(&mut c, BuildDiskAction::SetKind(DiskKind::Volume));
    act(&mut c, BuildDiskAction::SetVolumeFs(FsKind::Prodos.into()));
    act(&mut c, BuildDiskAction::SetSize("64M".into()));
    image_output(&mut c, Path::new("/tmp/x.img"));
    walk_to(&mut c, Step::Disk);
    let why = c.next_blocked().expect("ProDOS tops out at 32 MiB");
    assert!(why.contains("ProDOS"), "{why}");
    act(&mut c, BuildDiskAction::SetSize("5M".into()));
    assert!(c.next_blocked().is_none());
}

#[test]
fn a_bad_label_blocks_the_options_step() {
    let mut c = ctl();
    act(&mut c, BuildDiskAction::SetKind(DiskKind::Volume));
    act(&mut c, BuildDiskAction::SetVolumeFs(FsKind::Fat.into()));
    let mut o = c.format_targets()[0].opts.clone();
    o.label = "THIS LABEL IS FAR TOO LONG".into();
    act(&mut c, BuildDiskAction::SetVolumeOptions(o));
    assert!(c.format_targets()[0].error.is_some());
}

#[test]
fn a_fat_volume_builds_into_an_image_file() {
    let dir = tempfile::tempdir().unwrap();
    let img = dir.path().join("vol.img");
    let mut c = ctl();
    act(&mut c, BuildDiskAction::SetKind(DiskKind::Volume));
    act(&mut c, BuildDiskAction::SetVolumeFs(FsKind::Fat.into()));
    act(&mut c, BuildDiskAction::SetSize("16M".into()));
    image_output(&mut c, &img);
    walk_to(&mut c, Step::Review);
    act(&mut c, BuildDiskAction::Next);
    assert_eq!(c.step(), Step::Build);
    c.wait();
    let log = c.take_log();
    assert_eq!(c.outcome(), Some(&Ok(())), "{log:?}");
    assert_eq!(c.built_image(), Some(img.as_path()));
    assert_eq!(std::fs::metadata(&img).unwrap().len(), 16 * MIB);
    open_fs(&img, 0);
}

/// PINT's SD card: a FAT boot partition and an NTFS data partition NT 4.0 can mount.
#[test]
fn picking_the_ntfs_1_2_entry_builds_that_version() {
    let dir = tempfile::tempdir().unwrap();
    let img = dir.path().join("pint.img");
    let mut c = ctl();
    act(&mut c, BuildDiskAction::SetSize("64M".into()));
    image_output(&mut c, &img);
    let size = |row, text: &str| BuildAction::SetRowSize {
        row,
        text: text.into(),
    };
    act(&mut c, BuildDiskAction::Table(size(0, "24M")));
    act(&mut c, BuildDiskAction::Table(BuildAction::AddRow));
    let fat = Some(FsKind::Fat.into());
    assert!(act(&mut c, BuildDiskAction::SetRowFs { row: 0, fs: fat }).is_empty());
    let nt4 = FsChoice::all()
        .into_iter()
        .find(|f| f.ntfs == Some(NtfsVersion::V1_2))
        .expect("NTFS 1.2 is its own entry");
    assert_eq!(nt4.label(), "NTFS 1.2 (Windows NT 3.5 to 4.0)");
    let fx = act(
        &mut c,
        BuildDiskAction::SetRowFs {
            row: 1,
            fs: Some(nt4),
        },
    );
    assert!(
        fx.is_empty(),
        "picking the entry is the whole choice: {fx:?}"
    );
    assert_eq!(c.row_fs_choice(1), Some(nt4));
    let t = c
        .format_targets()
        .into_iter()
        .find(|t| t.row == Some(1))
        .unwrap();
    assert_eq!(t.opts.ntfs_version, Some(NtfsVersion::V1_2));
    assert!(
        t.fields().contains(&FsOption::NtfsVersion),
        "the row can still change it"
    );

    walk_to(&mut c, Step::Review);
    act(&mut c, BuildDiskAction::Next);
    c.wait();
    let log = c.take_log();
    assert_eq!(c.outcome(), Some(&Ok(())), "{log:?}");
    let f = std::fs::File::open(&img).unwrap();
    let mut r = std::io::BufReader::new(f);
    let table = crate::partition::PartitionTable::detect(&mut r).expect("table");
    let ntfs_part = &table.partitions()[1];
    let f = std::fs::File::open(&img).unwrap();
    let vol = fs_pc::ntfs::NtfsFilesystem::open(f, ntfs_part.start_lba * 512).unwrap();
    assert_eq!(vol.ntfs_version(), (1, 2));
}

/// Plain NTFS (the CLI's `--fs ntfs`) is the newer version, the list's first NTFS entry.
#[test]
fn plain_ntfs_is_3_1_and_listed_once_per_version() {
    let mut c = ctl();
    act(&mut c, BuildDiskAction::SetKind(DiskKind::Volume));
    assert!(act(&mut c, BuildDiskAction::SetVolumeFs(FsKind::Ntfs.into())).is_empty());
    let t = &c.format_targets()[0];
    assert_eq!(t.opts.ntfs_version.unwrap_or_default(), NtfsVersion::V3_1);
    let all = FsChoice::all();
    let ntfs: Vec<String> = all
        .iter()
        .filter(|f| f.kind == FsKind::Ntfs)
        .map(|f| f.label())
        .collect();
    assert_eq!(
        ntfs,
        [
            "NTFS 3.1 (Windows 7 and later)",
            "NTFS 3.1 (Windows XP and Server 2003)",
            "NTFS 3.0 (Windows 2000)",
            "NTFS 1.2 (Windows NT 3.5 to 4.0)"
        ]
    );
    let at = c.volume_fs_choice().index_in(&all).unwrap();
    assert_eq!(all[at].label(), ntfs[0]);
}

#[test]
fn a_partitioned_disk_formats_each_row() {
    let dir = tempfile::tempdir().unwrap();
    let img = dir.path().join("disk.img");
    let mut c = ctl();
    act(&mut c, BuildDiskAction::SetSize("64M".into()));
    image_output(&mut c, &img);
    act(
        &mut c,
        BuildDiskAction::Table(BuildAction::SetRowSize {
            row: 0,
            text: "24M".into(),
        }),
    );
    act(&mut c, BuildDiskAction::Table(BuildAction::AddRow));
    act(
        &mut c,
        BuildDiskAction::SetRowFs {
            row: 0,
            fs: Some(FsKind::Fat.into()),
        },
    );
    act(
        &mut c,
        BuildDiskAction::SetRowFs {
            row: 1,
            fs: Some(FsKind::Ext.into()),
        },
    );
    assert_eq!(c.table_view().rows[0].type_text, "04", "FAT16 under 32 MiB");
    walk_to(&mut c, Step::Review);
    act(&mut c, BuildDiskAction::Next);
    c.wait();
    let log = c.take_log();
    assert_eq!(c.outcome(), Some(&Ok(())), "{log:?}");
    let f = std::fs::File::open(&img).unwrap();
    let mut r = std::io::BufReader::new(f);
    let table = crate::partition::PartitionTable::detect(&mut r).expect("table");
    let parts = table.partitions();
    assert_eq!(parts.len(), 2);
    for p in parts {
        open_fs(&img, p.start_lba * 512);
    }
}

#[test]
fn a_device_build_needs_its_path_typed_and_writes_every_formatted_byte() {
    let dir = tempfile::tempdir().unwrap();
    let dev = dir.path().join("card.bin");
    let device = fake_device(&dev, 32 * MIB);
    // Old data on the card that a sparse format would leave showing through.
    std::fs::write(&dev, vec![0xA5u8; 32 * MIB as usize]).unwrap();
    let mut c = ctl();
    act(&mut c, BuildDiskAction::SetKind(DiskKind::Volume));
    act(&mut c, BuildDiskAction::SetVolumeFs(FsKind::Fat.into()));
    act(&mut c, BuildDiskAction::SetOutputIsDevice(true));
    act(&mut c, BuildDiskAction::SelectDevice { row: 0, device });
    walk_to(&mut c, Step::Review);
    assert!(c.next_blocked().unwrap().contains("Type the device path"));
    act(&mut c, BuildDiskAction::Next);
    assert_eq!(c.step(), Step::Review, "refused without the typed path");
    act(
        &mut c,
        BuildDiskAction::SetConfirmText(dev.display().to_string()),
    );
    assert!(c.next_blocked().is_none());
    act(&mut c, BuildDiskAction::Next);
    c.wait();
    let log = c.take_log();
    assert_eq!(c.outcome(), Some(&Ok(())), "{log:?}");
    let bytes = std::fs::read(&dev).unwrap();
    assert!(!bytes.contains(&0xA5) || bytes.iter().filter(|&&b| b == 0xA5).count() < 64);
    assert!(
        bytes[bytes.len() - 4096..].iter().all(|&b| b == 0),
        "the tail was zeroed"
    );
    open_fs(&dev, 0);
}

#[test]
fn the_system_disk_is_refused() {
    let dir = tempfile::tempdir().unwrap();
    let mut device = fake_device(&dir.path().join("sys"), 8 * MIB);
    device.is_system = true;
    let mut c = ctl();
    act(&mut c, BuildDiskAction::SetOutputIsDevice(true));
    act(&mut c, BuildDiskAction::SelectDevice { row: 0, device });
    walk_to(&mut c, Step::Output);
    assert!(c.next_blocked().unwrap().contains("system disk"));
}

#[test]
fn only_one_mbr_partition_stays_bootable() {
    let mut c = ctl();
    act(&mut c, BuildDiskAction::Table(BuildAction::AddRow));
    act(
        &mut c,
        BuildDiskAction::Table(BuildAction::SetRowBootable { row: 0, on: true }),
    );
    act(
        &mut c,
        BuildDiskAction::Table(BuildAction::SetRowBootable { row: 1, on: true }),
    );
    let v = c.table_view();
    assert_eq!(v.boot, Some(true));
    assert!(!v.rows[0].bootable && v.rows[1].bootable);
    act(
        &mut c,
        BuildDiskAction::Table(BuildAction::SetKind(TableKind::Gpt)),
    );
    assert_eq!(c.table_view().boot, None, "GPT has no flag here");
}

#[test]
fn a_device_target_follows_its_own_disk() {
    let dir = tempfile::tempdir().unwrap();
    let card = fake_device(dir.path().join("card").as_path(), 32 * MIB);
    let other = fake_device(dir.path().join("other").as_path(), 64 * MIB);
    let mut c = ctl();
    act(&mut c, BuildDiskAction::SetOutputIsDevice(true));
    act(
        &mut c,
        BuildDiskAction::SelectDevice {
            row: 0,
            device: card.clone(),
        },
    );
    c.reconcile_devices(&[other.clone(), card.clone()]);
    assert_eq!(c.device_row(), Some(1));
    assert_eq!(c.device().map(|d| d.path.clone()), Some(card.path.clone()));

    act(&mut c, BuildDiskAction::SetConfirmText("typed".to_string()));
    c.reconcile_devices(std::slice::from_ref(&other));
    assert!(c.device().is_none(), "the other disk must not take its row");
    assert_eq!(c.confirm_text(), "");
    assert!(c.disk_size().is_err());
    assert!(c
        .take_log()
        .iter()
        .any(|l| l.1.contains("no longer listed")));
}

#[test]
fn a_swapped_card_at_the_same_path_is_not_the_target() {
    let dir = tempfile::tempdir().unwrap();
    let path = dir.path().join("card");
    let card = fake_device(path.as_path(), 32 * MIB);
    let mut swapped = card.clone();
    swapped.media_name = "Another card".to_string();
    let mut c = ctl();
    act(&mut c, BuildDiskAction::SetOutputIsDevice(true));
    act(
        &mut c,
        BuildDiskAction::SelectDevice {
            row: 0,
            device: card,
        },
    );
    c.reconcile_devices(&[swapped]);
    assert!(c.device().is_none());
}

#[test]
fn build_another_asks_where_to_save_again() {
    let dir = tempfile::tempdir().unwrap();
    let mut c = ctl();
    image_output(&mut c, dir.path().join("a.img").as_path());
    act(&mut c, BuildDiskAction::BuildAnother);
    assert!(c.image().is_none());
    assert!(c.blocked_at(Step::Output).is_some());
}

#[test]
fn option_edits_keep_the_rules() {
    let mut o = FormatOptions::default();
    OptionEdit::BytesPerInode(Some(4096)).apply(&mut o);
    OptionEdit::Inodes(Some(100)).apply(&mut o);
    assert_eq!((o.inodes, o.bytes_per_inode), (Some(100), None));
    OptionEdit::BytesPerInode(Some(4096)).apply(&mut o);
    assert_eq!((o.inodes, o.bytes_per_inode), (None, Some(4096)));
    OptionEdit::Inodes(None).apply(&mut o);
    assert_eq!(
        o.bytes_per_inode,
        Some(4096),
        "blank leaves the other alone"
    );

    OptionEdit::SectorSize(4096).apply(&mut o);
    assert_eq!(o.sector_size, Some(4096));
    OptionEdit::SectorSize(512).apply(&mut o);
    assert_eq!(o.sector_size, None);
    OptionEdit::ClusterSize(Some(u64::MAX)).apply(&mut o);
    assert_eq!(o.cluster_bytes, Some(u32::MAX));
}

#[test]
fn the_btree_sizes_are_not_offered() {
    let mut c = ctl();
    act(&mut c, BuildDiskAction::SetKind(DiskKind::Volume));
    act(&mut c, BuildDiskAction::SetVolumeFs(FsKind::Hfs.into()));
    let t = c.format_targets().remove(0);
    assert!(t.caps.options.contains(&FsOption::BtreeSizes));
    assert!(!t.fields().contains(&FsOption::BtreeSizes));
    let label = t.edited(OptionEdit::Label("X".to_string())).label;
    assert_eq!(label, "X");
}

#[test]
fn a_proposed_type_follows_but_a_typed_one_stays() {
    let mut c = ctl();
    act(&mut c, BuildDiskAction::SetSize("64M".to_string()));
    let fs = |row, fs: FsKind| BuildDiskAction::SetRowFs {
        row,
        fs: Some(fs.into()),
    };
    act(&mut c, fs(0, FsKind::Fat));
    assert_eq!(c.table_view().rows[0].type_text, "06");
    act(&mut c, fs(0, FsKind::Ntfs));
    assert_eq!(c.table_view().rows[0].type_text, "07", "07 follows the fs");

    act(&mut c, fs(0, FsKind::Hfs));
    let to = |k| BuildDiskAction::Table(BuildAction::SetKind(k));
    act(&mut c, to(TableKind::Apm));
    assert_eq!(c.table_view().rows[0].type_text, "Apple_HFS");

    act(&mut c, to(TableKind::Mbr));
    assert_eq!(c.table_view().rows[0].type_text, "AF");
    let text = "42".to_string();
    act(
        &mut c,
        BuildDiskAction::Table(BuildAction::SetRowType { row: 0, text }),
    );
    act(&mut c, fs(0, FsKind::Fat));
    assert_eq!(c.table_view().rows[0].type_text, "42");
    act(&mut c, to(TableKind::Apm));
    assert_eq!(c.table_view().rows[0].type_text, "42", "typed text stays");
}

#[test]
fn a_donors_boot_flag_comes_with_its_layout() {
    let dir = tempfile::tempdir().unwrap();
    let path = dir.path().join("donor.img");
    let mut disk = vec![0u8; 4 * MIB as usize];
    for (slot, active, lba) in [(0usize, 0u8, 2048u32), (1, 0x80, 4096), (2, 0x80, 6144)] {
        let e = &mut disk[446 + 16 * slot..446 + 16 * (slot + 1)];
        e[0] = active;
        e[4] = 0x06;
        e[8..12].copy_from_slice(&lba.to_le_bytes());
        e[12..16].copy_from_slice(&2048u32.to_le_bytes());
    }
    disk[510] = 0x55;
    disk[511] = 0xAA;
    std::fs::write(path.as_path(), disk).unwrap();

    let mut c = ctl();
    act(
        &mut c,
        BuildDiskAction::Picked {
            purpose: purpose::DONOR,
            path: Some(path),
        },
    );
    c.wait();
    let flags: Vec<bool> = c.table_view().rows.iter().map(|r| r.bootable).collect();
    assert_eq!(flags, [false, true, false], "an MBR has one active flag");
}

/// Every CD option is listed; one that does not apply says why and ignores a toggle.
#[test]
fn cd_options_are_all_listed_and_refuse_with_a_reason() {
    use super::{CdLayout, CdOption, CdSidecars};
    let dir = tempfile::tempdir().unwrap();
    let mut c = ctl();
    act(&mut c, BuildDiskAction::SetKind(DiskKind::Cd));
    let rows = c.cd_options();
    assert_eq!(rows.len(), CdOption::ALL.len());
    assert!(
        rows.iter().all(|r| r.unavailable.is_some()),
        "no folder yet"
    );
    act(
        &mut c,
        BuildDiskAction::Picked {
            purpose: super::purpose::CD_FOLDER,
            path: Some(dir.path().to_path_buf()),
        },
    );
    let why = |c: &BuildDiskController, o: CdOption| {
        c.cd_options()
            .into_iter()
            .find(|r| r.option == o)
            .unwrap()
            .unavailable
    };
    assert!(
        why(&c, CdOption::FlattenFolders).is_some(),
        "HFS cannot flatten"
    );
    assert!(
        why(&c, CdOption::NoPermissions).is_some(),
        "HFS keeps no permissions"
    );
    act(
        &mut c,
        BuildDiskAction::SetCdOption(CdOption::FlattenFolders, true),
    );
    assert!(
        !c.cd().import.flatten_folders,
        "a refused option ignores a toggle"
    );
    let mut cd = c.cd().clone();
    cd.layout = CdLayout::SgiEfs;
    act(&mut c, BuildDiskAction::SetCd(cd));
    act(
        &mut c,
        BuildDiskAction::SetCdOption(CdOption::ExpandArchives, true),
    );
    assert!(why(&c, CdOption::FlattenFolders).is_none());
    assert_eq!(c.cd_sidecars(), CdSidecars::Exclude, "EFS has no forks");
    act(
        &mut c,
        BuildDiskAction::SetCdSidecars(CdSidecars::ResourceFork),
    );
    assert_eq!(c.cd_sidecars(), CdSidecars::Exclude, "not offered on EFS");
    act(&mut c, BuildDiskAction::SetCdSidecars(CdSidecars::Keep));
    assert!(c.cd().import.include_appledouble);
    let mut cd = c.cd().clone();
    cd.layout = CdLayout::MacHfs;
    act(&mut c, BuildDiskAction::SetCd(cd));
    assert_eq!(CdSidecars::choices(CdLayout::MacHfs).len(), 3);
    act(&mut c, BuildDiskAction::SetCdSidecars(CdSidecars::Exclude));
    assert!(c.cd().import.ignore_appledouble && !c.cd().import.include_appledouble);
    act(
        &mut c,
        BuildDiskAction::SetCdSidecars(CdSidecars::ResourceFork),
    );
    assert_eq!(c.cd_sidecars(), CdSidecars::ResourceFork);
}

/// FAT32 at a size that would be FAT16 is its own filesystem entry, and the type byte follows.
#[test]
fn the_fat32_entry_forces_fat32_and_its_type_byte() {
    let mut c = ctl();
    act(&mut c, BuildDiskAction::SetSize("64M".into()));
    let fat32 = FsChoice::all()
        .into_iter()
        .find(|f| f.fat32)
        .expect("FAT32 is its own entry");
    assert_eq!(fat32.label(), "FAT32 (at any size)");
    act(
        &mut c,
        BuildDiskAction::SetRowFs {
            row: 0,
            fs: Some(fat32),
        },
    );
    assert_eq!(c.row_fs_choice(0), Some(fat32));
    assert_eq!(c.table_view().rows[0].type_text, "0C");
    let by_size = Some(FsKind::Fat.into());
    act(
        &mut c,
        BuildDiskAction::SetRowFs {
            row: 0,
            fs: by_size,
        },
    );
    assert!(!c.format_targets()[0].opts.fat32);
    assert_ne!(c.table_view().rows[0].type_text, "0C");
}

/// Easy mode: a system and a size. A classic Mac disk is APM, the bundled driver and one HFS
/// partition across the rest of the disk; only the size is asked for.
#[test]
fn easy_mode_builds_a_classic_mac_disk_from_a_size_alone() {
    let dir = tempfile::tempdir().unwrap();
    let img = dir.path().join("mac.img");
    let mut c = ctl();
    assert_eq!(
        DiskKind::ALL[0],
        DiskKind::Preset,
        "easy mode is listed first"
    );
    act(&mut c, BuildDiskAction::SetKind(DiskKind::Preset));
    assert_eq!(c.preset().kind, PresetKind::MacHfs);
    let steps = [
        Step::Kind,
        Step::Output,
        Step::Disk,
        Step::Review,
        Step::Build,
    ];
    assert_eq!(c.steps(), steps);
    act(&mut c, BuildDiskAction::SetSize("40M".into()));
    image_output(&mut c, &img);
    walk_to(&mut c, Step::Review);
    let review = c.review_lines().join("\n");
    assert!(
        review.contains("One partition across the whole disk: HFS"),
        "{review}"
    );
    act(&mut c, BuildDiskAction::Next);
    c.wait();
    let log = c.take_log();
    assert_eq!(c.outcome(), Some(&Ok(())), "{log:?}");
    let mut f = std::fs::File::open(&img).unwrap();
    let table = crate::partition::PartitionTable::detect(&mut f).unwrap();
    assert_eq!(table.type_name(), "APM");
    let parts = table.partitions();
    let hfs = parts.last().unwrap();
    assert_eq!(hfs.partition_type_string.as_deref(), Some("Apple_HFS"));
    let fs = crate::fs::open_filesystem(f, hfs.byte_offset(), 0, Some("Apple_HFS")).unwrap();
    assert_eq!(fs.volume_label(), Some("Macintosh HD"));
    assert!(hfs.size_bytes > 39 * MIB, "the partition fills the disk");
}

/// Each easy target lays out one formatted row, and a system's own size limit blocks Next.
#[test]
fn every_easy_target_is_one_formatted_partition_within_its_limits() {
    for kind in PresetKind::ALL {
        let Some(e) = kind.easy() else {
            continue;
        };
        let b = e.builder(300 * MIB, None);
        assert_eq!(b.rows.len(), 1, "{kind:?}");
        assert!(
            b.rows[0].is_rest() && b.rows[0].format.is_some(),
            "{kind:?}"
        );
        let mut checked = b.clone();
        assert!(
            checked.validate().is_some(),
            "{kind:?}: {:?}",
            checked.errors
        );
    }
    let mut c = ctl();
    act(&mut c, BuildDiskAction::SetKind(DiskKind::Preset));
    let mut p = c.preset().clone();
    p.kind = PresetKind::Dos;
    act(&mut c, BuildDiskAction::SetPreset(p));
    act(&mut c, BuildDiskAction::SetSize("3G".into()));
    let why = c.blocked_at(Step::Disk).unwrap_or_default();
    assert!(why.contains("2 GiB"), "{why}");
}

#[test]
fn a_chd_output_is_refused_only_when_chd_is_not_built_in() {
    let dir = tempfile::tempdir().unwrap();
    let mut c = ctl();
    image_output(&mut c, &dir.path().join("disk.chd"));
    act(&mut c, BuildDiskAction::Next);
    let blocked = c.next_blocked().unwrap_or_default();
    if cfg!(feature = "chd") {
        assert!(!blocked.contains("CHD"), "{blocked}");
    } else {
        assert!(blocked.contains("no CHD support"), "{blocked}");
    }
}

/// The SGI preset on a device fits inside it: refused up front when too small, rounded down otherwise.
#[test]
fn the_sgi_preset_on_a_device_stays_within_it() {
    let dir = tempfile::tempdir().unwrap();
    let small = fake_device(&dir.path().join("small.bin"), 2 * MIB);
    let mut c = ctl();
    act(&mut c, BuildDiskAction::SetKind(DiskKind::Preset));
    let mut p = c.preset().clone();
    p.kind = PresetKind::SgiEfs;
    act(&mut c, BuildDiskAction::SetPreset(p));
    act(&mut c, BuildDiskAction::SetOutputIsDevice(true));
    act(
        &mut c,
        BuildDiskAction::SelectDevice {
            row: 0,
            device: small,
        },
    );
    let why = c.blocked_at(Step::Disk).unwrap_or_default();
    assert!(why.contains("needs at least"), "{why}");

    let dev = dir.path().join("card.bin");
    let device = fake_device(&dev, 8 * MIB);
    act(&mut c, BuildDiskAction::SelectDevice { row: 0, device });
    assert!(c.blocked_at(Step::Disk).is_none());
    walk_to(&mut c, Step::Review);
    act(
        &mut c,
        BuildDiskAction::SetConfirmText(dev.display().to_string()),
    );
    act(&mut c, BuildDiskAction::Next);
    c.wait();
    let log = c.take_log();
    assert_eq!(c.outcome(), Some(&Ok(())), "{log:?}");
    let bytes = std::fs::read(&dev).unwrap();
    assert_eq!(bytes.len() as u64, 8 * MIB);
    let vh = part_tables::sgi::SgiVolumeHeader::parse(&bytes[..512]).unwrap();
    assert!(
        vh.partitions[10].blocks <= 16384,
        "{}",
        vh.partitions[10].blocks
    );
}
