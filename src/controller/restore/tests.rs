use std::path::{Path, PathBuf};
use std::sync::Arc;

use super::*;
use crate::controller::Controller as _;

fn controller() -> RestoreController {
    RestoreController::new(RestoreServices {
        jobs: JobRegistry::new(),
        notify: Arc::new(NoNotify),
    })
}

/// A 2 MiB FAT superfloppy in `dir`.
fn blank_fat(dir: &Path) -> PathBuf {
    let path = dir.join("vol.img");
    let bytes = fs_pc::fat::create_blank_fat(2 * 1024 * 1024, Some("T")).unwrap();
    std::fs::write(&path, bytes).unwrap();
    path
}

/// A zstd backup of a blank FAT image, made through the Backup controller.
fn backup_of(dir: &Path) -> (PathBuf, PathBuf) {
    use crate::controller::backup::{BackupAction, BackupController, BackupServices};
    let img = blank_fat(dir);
    let out = dir.join("out");
    std::fs::create_dir_all(&out).unwrap();
    let mut b = BackupController::new(BackupServices {
        jobs: JobRegistry::new(),
        notify: Arc::new(NoNotify),
    });
    b.apply(BackupAction::OpenImage {
        path: img.clone(),
        rename: false,
    });
    b.wait_idle();
    b.apply(BackupAction::SetDestination(Some(out.clone())));
    b.apply(BackupAction::SetName("b".into()));
    b.apply(BackupAction::SetResize(false));
    b.apply(BackupAction::Start(None));
    b.wait_finished();
    assert_eq!(b.last_result(), Some(&Ok(())));
    (img, out.join("b"))
}

fn open(ctl: &mut RestoreController, folder: PathBuf) {
    ctl.apply(RestoreAction::OpenBackup(folder));
    ctl.wait_idle();
}

#[test]
fn a_folder_without_a_backup_is_refused() {
    let dir = tempfile::tempdir().unwrap();
    let mut ctl = controller();
    open(&mut ctl, dir.path().to_path_buf());
    assert!(!ctl.has_backup());
    assert_eq!(
        ctl.load_error(),
        Some("No backup found (metadata.json or Clonezilla image)")
    );
    assert_eq!(
        ctl.take_requests(),
        vec![HostRequest::RememberRecent(dir.path().to_path_buf())]
    );
}

#[test]
fn loading_a_backup_fills_the_size_rows() {
    let dir = tempfile::tempdir().unwrap();
    let (_, folder) = backup_of(dir.path());
    let mut ctl = controller();
    open(&mut ctl, folder.clone());
    assert!(ctl.has_backup());
    assert_eq!(ctl.backup_folder(), Some(folder.as_path()));
    assert_eq!(ctl.size_rows().len(), 1);
    assert_eq!(ctl.size_rows()[0].mode, SizeMode::Original);
    assert!(ctl.backup_summary().is_some());
    assert!(ctl
        .take_log()
        .iter()
        .any(|(_, m)| m.contains("Loaded backup")));
    assert_eq!(ctl.source_size(), Some(2 * 1024 * 1024));
    // The same folder again does not reload it.
    ctl.take_requests();
    ctl.apply(RestoreAction::OpenBackup(folder));
    assert!(ctl.take_requests().is_empty());
}

#[test]
fn start_asks_before_overwriting_and_restores_the_disk() {
    let dir = tempfile::tempdir().unwrap();
    let (img, folder) = backup_of(dir.path());
    let mut ctl = controller();
    assert_eq!(ctl.validate(), Err("Choose a backup folder.".to_string()));
    open(&mut ctl, folder);
    assert_eq!(ctl.validate(), Err("Choose a target device.".to_string()));
    ctl.apply(RestoreAction::SetTargetIsDevice(
        TargetSlot::FullDisk,
        false,
    ));
    assert_eq!(
        ctl.validate(),
        Err("Enter a target image path.".to_string())
    );
    let target = dir.path().join("restored.img");
    let fx = ctl.apply(RestoreAction::PickTargetImage(TargetSlot::FullDisk));
    assert!(
        matches!(&fx[..], [Effect::PickFile(s)] if s.purpose == purpose::TARGET_IMAGE && s.save)
    );
    ctl.apply(RestoreAction::Picked {
        purpose: purpose::TARGET_IMAGE,
        path: Some(target.clone()),
    });
    assert!(ctl.can_start());
    let fx = ctl.apply(RestoreAction::Start);
    match &fx[..] {
        [Effect::Confirm(spec)] => {
            assert_eq!(spec.purpose, purpose::RESTORE);
            assert!(spec
                .message
                .contains("restored.img will be permanently overwritten"));
        }
        other => panic!("expected a confirmation, got {other:?}"),
    }
    assert!(!ctl.is_running());
    ctl.apply(RestoreAction::Confirmed {
        purpose: purpose::RESTORE,
        yes: true,
    });
    assert!(ctl.is_running());
    ctl.wait_finished();
    assert_eq!(ctl.last_result(), Some(&Ok(())));
    assert!(ctl.progress().is_none());
    let log = ctl.take_log();
    assert!(log
        .iter()
        .any(|(_, m)| m == "Restore completed successfully."));
    assert_eq!(
        std::fs::read(&target).unwrap(),
        std::fs::read(&img).unwrap()
    );
}

#[test]
fn a_device_target_drops_the_trailing_free_space() {
    let dir = tempfile::tempdir().unwrap();
    let (_, folder) = backup_of(dir.path());
    let mut ctl = controller();
    open(&mut ctl, folder);
    ctl.apply(RestoreAction::SetTargetIsDevice(
        TargetSlot::FullDisk,
        false,
    ));
    assert!(ctl.expand_shown());
    ctl.apply(RestoreAction::SetExpand(true));
    ctl.apply(RestoreAction::SetExpandMib(3));
    assert_eq!(ctl.target_size(), 5 * 1024 * 1024);
    ctl.apply(RestoreAction::SetTargetIsDevice(TargetSlot::FullDisk, true));
    assert!(!ctl.expand().enabled);
    assert!(!ctl.expand_shown());
}

#[test]
fn a_dropped_file_is_a_partition_image() {
    let dir = tempfile::tempdir().unwrap();
    let img = blank_fat(dir.path());
    let mut ctl = controller();
    ctl.apply(RestoreAction::OpenDropped(img.clone()));
    ctl.wait_idle();
    assert_eq!(ctl.mode(), RestoreMode::SinglePartition);
    assert_eq!(ctl.source_image(), Some(img.as_path()));
    assert!(ctl.has_other_source());
    assert_eq!(ctl.partition_source_size(), Some(2 * 1024 * 1024));
    assert_eq!(ctl.validate(), Err("Choose a target.".to_string()));
}

#[test]
fn write_image_measures_the_source_and_hands_it_to_the_shell() {
    let dir = tempfile::tempdir().unwrap();
    let img = blank_fat(dir.path());
    let mut ctl = controller();
    ctl.apply(RestoreAction::SetMode(RestoreMode::WriteImage));
    let fx = ctl.apply(RestoreAction::PickWriteImage);
    assert!(matches!(&fx[..], [Effect::PickFile(s)] if s.purpose == purpose::WRITE_IMAGE));
    ctl.apply(RestoreAction::Picked {
        purpose: purpose::WRITE_IMAGE,
        path: Some(img.clone()),
    });
    ctl.wait_idle();
    assert_eq!(ctl.write_image(), Some((img.as_path(), 2 * 1024 * 1024)));
    // A table-less FAT volume: the writer may wrap it, but starts unticked.
    assert!(ctl.write_image_superfloppy().is_some());
    ctl.apply(RestoreAction::WriteImageTarget);
    let reqs = ctl.take_requests();
    let [HostRequest::WriteImage(open)] = reqs.as_slice() else {
        panic!("{reqs:?}");
    };
    assert_eq!(open.path, img);
    assert_eq!(open.size_bytes, Some(2 * 1024 * 1024));
    assert!(open.superfloppy && !open.has_partition_table && !open.synthesize);
}

#[test]
fn size_rows_offer_their_modes_and_clamp_a_custom_size() {
    let dir = tempfile::tempdir().unwrap();
    let (_, folder) = backup_of(dir.path());
    let mut ctl = controller();
    open(&mut ctl, folder);
    let row = ctl.size_rows()[0].clone();
    // The only row is the last, so it may fill.
    let modes = ctl.size_mode_choices(row.index);
    assert_eq!(modes.first(), Some(&SizeMode::Original));
    assert!(modes.contains(&SizeMode::Custom) && modes.contains(&SizeMode::FillRemaining));
    assert_eq!(
        modes.contains(&SizeMode::Minimum),
        row.minimum_size < row.original_size
    );
    // Into Custom starts at the original size; a typed size below the minimum is clamped.
    ctl.apply(RestoreAction::SetPartitionSize {
        index: row.index,
        mode: SizeMode::Custom,
        custom_mib: 0,
    });
    let mib = (row.original_size / (1024 * 1024)).max(1) as u32;
    assert_eq!(ctl.size_rows()[0].custom_mib, mib);
    ctl.apply(RestoreAction::SetPartitionSize {
        index: row.index,
        mode: SizeMode::Custom,
        custom_mib: 0,
    });
    let r = &ctl.size_rows()[0];
    assert_eq!(r.custom_mib, 0);
    assert_eq!(r.custom_mib_effective(), r.custom_bounds_mib().0);
    assert!(r.effective_size() >= 1024 * 1024);
}

#[test]
fn typed_alignment_out_of_range_is_refused_and_free_space_clamped() {
    let dir = tempfile::tempdir().unwrap();
    let (_, folder) = backup_of(dir.path());
    let mut ctl = controller();
    open(&mut ctl, folder.clone());
    ctl.apply(RestoreAction::SetAlignment(AlignmentChoice::Custom));
    ctl.apply(RestoreAction::SetCustomAlignment(1_000_000));
    assert_eq!(ctl.alignment().1, 1_000_000);
    assert!(ctl.validate().unwrap_err().contains("Custom alignment"));
    ctl.apply(RestoreAction::SetCustomAlignment(0));
    assert!(ctl.validate().unwrap_err().contains("Custom alignment"));
    ctl.apply(RestoreAction::SetCustomAlignment(ALIGN_SECTORS_MAX));
    assert!(!ctl.validate().unwrap_err().contains("Custom alignment"));
    ctl.apply(RestoreAction::SetExpandMib(u32::MAX));
    assert_eq!(ctl.expand().free_mib, ctl.expand_cap_mib());
    let mut nd = ctl.new_disk();
    nd.alignment = AlignmentChoice::Custom;
    nd.custom_alignment = 99_999;
    ctl.apply(RestoreAction::SetNewDisk(nd));
    assert_eq!(ctl.new_disk().custom_alignment, 99_999);
    // The default image target sits beside the backup.
    let name = folder.file_name().unwrap().to_string_lossy().into_owned();
    assert_eq!(
        ctl.default_target_image(),
        Some(
            folder
                .parent()
                .unwrap()
                .join(format!("{name}_restored.img"))
        )
    );
}

#[test]
fn the_remote_target_turns_on_only_when_built() {
    let mut ctl = controller();
    ctl.apply(RestoreAction::SetRemote(true));
    assert_eq!(ctl.remote_active(), RestoreController::remote_available());
    if !RestoreController::remote_available() {
        let log = ctl.take_log();
        assert!(log
            .iter()
            .any(|(_, m)| m == crate::controller::backup::REMOTE_NOT_BUILT));
    }
}

fn fake_device(path: &Path) -> DiskDevice {
    DiskDevice {
        name: "disk".into(),
        path: path.to_path_buf(),
        size_bytes: 8 * 1024 * 1024,
        is_removable: true,
        is_read_only: false,
        is_system: false,
        bus_protocol: "test".into(),
        media_name: "Test Disk".into(),
        partitions: Vec::new(),
    }
}

#[test]
fn a_refreshed_list_drops_the_old_disks_scan() {
    let dir = tempfile::tempdir().unwrap();
    let a = fake_device(dir.path().join("a").as_path());
    let b = fake_device(dir.path().join("b").as_path());
    let mut ctl = controller();
    ctl.apply(RestoreAction::SelectDevice {
        slot: TargetSlot::SinglePartition,
        row: 0,
        device: a.clone(),
    });
    ctl.reconcile_devices(std::slice::from_ref(&a));
    assert_eq!(ctl.device_row(TargetSlot::SinglePartition), Some(0));
    ctl.reconcile_devices(&[b.clone(), a.clone()]);
    assert_eq!(ctl.device_row(TargetSlot::SinglePartition), Some(1));
    ctl.reconcile_devices(std::slice::from_ref(&b));
    assert!(
        ctl.device(TargetSlot::SinglePartition).is_none(),
        "a write target never becomes the disk that took its row"
    );
}

/// A 16 MiB HFS volume at 512-byte blocks on an MBR disk, backed up through the Backup controller.
fn hfs_backup(dir: &Path) -> PathBuf {
    use crate::controller::backup::{BackupAction, BackupController, BackupServices};
    const MIB: u64 = 1024 * 1024;
    let img = dir.join("hfs.img");
    let mut disk = std::io::Cursor::new(vec![0u8; (17 * MIB) as usize]);
    {
        let mut part = crate::model::format::Window::new(&mut disk, MIB, 16 * MIB);
        fs_mac::hfs::write_blank_hfs_into(&mut part, 0, 16 * MIB, 512, "Mac").unwrap();
    }
    let mut raw = disk.into_inner();
    raw[446 + 4] = 0xAF;
    raw[446 + 8..446 + 12].copy_from_slice(&2048u32.to_le_bytes());
    raw[446 + 12..446 + 16].copy_from_slice(&((16 * MIB / 512) as u32).to_le_bytes());
    raw[510] = 0x55;
    raw[511] = 0xAA;
    std::fs::write(&img, raw).unwrap();
    let out = dir.join("out");
    std::fs::create_dir_all(&out).unwrap();
    let mut b = BackupController::new(BackupServices {
        jobs: JobRegistry::new(),
        notify: Arc::new(NoNotify),
    });
    b.apply(BackupAction::OpenImage {
        path: img,
        rename: false,
    });
    b.wait_idle();
    b.apply(BackupAction::SetDestination(Some(out.clone())));
    b.apply(BackupAction::SetName("b".into()));
    b.apply(BackupAction::SetResize(false));
    b.apply(BackupAction::Start(None));
    b.wait_finished();
    assert_eq!(b.last_result(), Some(&Ok(())));
    out.join("b")
}

/// The first switch into Custom only seeds the original size, so the size goes in second.
fn custom_size(ctl: &mut RestoreController, mib: u32) {
    let index = ctl.size_rows()[0].index;
    for _ in 0..2 {
        ctl.apply(RestoreAction::SetPartitionSize {
            index,
            mode: SizeMode::Custom,
            custom_mib: mib,
        });
    }
}

#[test]
fn caveats_follow_the_size_and_a_volume_past_its_limit_cannot_start() {
    let dir = tempfile::tempdir().unwrap();
    let folder = hfs_backup(dir.path());
    let mut ctl = controller();
    open(&mut ctl, folder);
    let target = dir.path().join("r.img");
    ctl.apply(RestoreAction::SetTargetIsDevice(
        TargetSlot::FullDisk,
        false,
    ));
    ctl.apply(RestoreAction::SetTargetImage(
        TargetSlot::FullDisk,
        Some(target),
    ));
    assert!(ctl.size_caveats().is_empty(), "nothing to say at 16 MiB");
    assert!(ctl.validate().is_ok());

    // Room in the image, so only the volume's own limits are in play.
    ctl.apply(RestoreAction::SetExpand(true));
    ctl.apply(RestoreAction::SetExpandMib(6 * 1024));
    custom_size(&mut ctl, 3 * 1024);
    let lines: Vec<String> = ctl.size_caveats().iter().map(|c| c.line()).collect();
    assert!(lines.iter().any(|l| l.contains("rebuilt")), "{lines:?}");
    assert!(lines.iter().any(|l| l.contains("System 7.5")), "{lines:?}");
    assert!(lines[0].starts_with("Partition 1: "), "{lines:?}");
    assert!(ctl.validate().is_ok());

    custom_size(&mut ctl, 5 * 1024);
    assert_eq!(ctl.size_caveats()[0].caveat.level, CaveatLevel::Blocked);
    assert!(ctl.validate().unwrap_err().contains("Classic HFS stops"));
    assert!(!ctl.can_start());
}

#[test]
fn a_single_partition_restore_rebuilds_an_outgrown_hfs() {
    use crate::model::restore_plan::{single_partition_config, PartitionSource};
    use crate::restore::RestoreProgress;
    use disk_core::filesystem::Filesystem as _;
    const MIB: u64 = 1024 * 1024;
    let dir = tempfile::tempdir().unwrap();
    let source = dir.path().join("hfs.img");
    let mut file = std::fs::File::create(&source).unwrap();
    fs_mac::hfs::write_blank_hfs_into(&mut file, 0, 16 * MIB, 512, "Mac").unwrap();
    file.set_len(16 * MIB).unwrap();
    let target = dir.path().join("disk.img");
    std::fs::File::create(&target)
        .unwrap()
        .set_len(64 * MIB)
        .unwrap();

    let mut config =
        single_partition_config(&PartitionSource::Image(&source), &target, 2048, 48 * MIB);
    config.target_is_device = false;
    let progress = Arc::new(Mutex::new(RestoreProgress::new()));
    crate::restore::single::run_single_partition_restore(config, progress).unwrap();

    let mut disk = std::fs::File::open(&target).unwrap();
    let mut fs = fs_mac::hfs::HfsFilesystem::open(&mut disk, MIB).unwrap();
    assert_eq!(fs.volume_summary().volume_name, "Mac");
    assert!(fs.fsck().unwrap().errors.is_empty());
    assert!(fs.total_size() > 40 * MIB, "{}", fs.total_size());
}

#[test]
fn a_new_apm_disk_gets_a_mac_driver() {
    use crate::model::restore_plan::{new_disk_config, PartitionSource};
    use crate::restore::RestoreProgress;
    const MIB: u64 = 1024 * 1024;
    let dir = tempfile::tempdir().unwrap();
    let source = dir.path().join("hfs.img");
    let mut file = std::fs::File::create(&source).unwrap();
    fs_mac::hfs::write_blank_hfs_into(&mut file, 0, 16 * MIB, 4096, "Mac").unwrap();
    file.set_len(16 * MIB).unwrap();
    let target = dir.path().join("disk.img");
    let choice = NewDiskChoice {
        table: NewTableType::Apm,
        alignment: AlignmentChoice::Modern1MB,
        custom_alignment: 2048,
        bootable: true,
    };
    let config = new_disk_config(
        &PartitionSource::Image(&source),
        &target,
        false,
        None,
        &choice,
    );
    let progress = Arc::new(Mutex::new(RestoreProgress::new()));
    crate::restore::single::run_single_partition_restore(config, progress).unwrap();

    let mut disk = std::fs::File::open(&target).unwrap();
    let apm = part_tables::apm::Apm::parse(&mut disk).unwrap();
    assert_eq!(apm.ddr.driver_count, 1);
    assert!(apm
        .entries
        .iter()
        .any(|e| e.partition_type == "Apple_Driver43"));
}

#[test]
fn a_backup_that_lost_its_mac_driver_offers_the_bundled_one() {
    use crate::controller::backup::{BackupAction, BackupController, BackupServices};
    use part_tables::apm::{build_minimal_apm, DriverInfo};
    const MIB: u64 = 1024 * 1024;
    let dir = tempfile::tempdir().unwrap();
    let mut apm = build_minimal_apm(
        &[
            ("Apple_Driver43".to_string(), 64, 32),
            ("Apple_HFS".to_string(), 96, 32768),
        ],
        512,
        32864,
    );
    apm.ddr.driver_count = 1;
    apm.ddr.driver_info = vec![DriverInfo {
        block: 64,
        size: 19,
        kind: 1,
    }];
    let mut disk = std::io::Cursor::new(vec![0u8; 32864 * 512]);
    {
        let mut part = crate::model::format::Window::new(&mut disk, 96 * 512, 16 * MIB);
        fs_mac::hfs::write_blank_hfs_into(&mut part, 0, 16 * MIB, 512, "Mac").unwrap();
    }
    let mut raw = disk.into_inner();
    let head = apm.build_apm_blocks(Some(32864));
    raw[..head.len()].copy_from_slice(&head);
    let img = dir.path().join("mac.img");
    std::fs::write(&img, raw).unwrap();

    let out = dir.path().join("out");
    std::fs::create_dir_all(&out).unwrap();
    let mut b = BackupController::new(BackupServices {
        jobs: JobRegistry::new(),
        notify: Arc::new(NoNotify),
    });
    b.apply(BackupAction::OpenImage {
        path: img,
        rename: false,
    });
    b.wait_idle();
    b.apply(BackupAction::SetDestination(Some(out.clone())));
    b.apply(BackupAction::SetName("b".into()));
    b.apply(BackupAction::SetResize(false));
    b.apply(BackupAction::Start(None));
    b.wait_finished();
    assert_eq!(b.last_result(), Some(&Ok(())));
    let folder = out.join("b");

    let mut ctl = controller();
    open(&mut ctl, folder.clone());
    assert!(!ctl.mac_driver_missing(), "a new backup keeps it");

    std::fs::remove_file(folder.join("apm-extras.bin")).unwrap();
    let mut ctl = controller();
    open(&mut ctl, folder);
    assert!(ctl.mac_driver_missing());
    let says = |ctl: &RestoreController, what: &str| {
        ctl.size_caveats().iter().any(|c| c.line().contains(what))
    };
    assert!(says(&ctl, "bundled Apple SCSI driver"));
    ctl.apply(RestoreAction::SetInstallMacDriver(false));
    assert!(says(&ctl, "cannot start up"));
}

/// A loaded backup with an image target, ready to ask.
fn ready_to_ask(dir: &Path) -> (RestoreController, PathBuf) {
    let (_, folder) = backup_of(dir);
    let mut ctl = controller();
    open(&mut ctl, folder);
    ctl.apply(RestoreAction::SetTargetIsDevice(
        TargetSlot::FullDisk,
        false,
    ));
    let target = dir.join("restored.img");
    ctl.apply(RestoreAction::SetTargetImage(
        TargetSlot::FullDisk,
        Some(target.clone()),
    ));
    (ctl, target)
}

fn answer(ctl: &mut RestoreController, yes: bool) {
    ctl.apply(RestoreAction::Confirmed {
        purpose: purpose::RESTORE,
        yes,
    });
}

#[test]
fn a_yes_with_no_question_out_starts_nothing() {
    let dir = tempfile::tempdir().unwrap();
    let (mut ctl, target) = ready_to_ask(dir.path());
    answer(&mut ctl, true);
    assert!(!ctl.is_running());
    ctl.apply(RestoreAction::Start);
    answer(&mut ctl, false);
    answer(&mut ctl, true);
    assert!(!ctl.is_running());
    assert!(!target.exists());
}

#[test]
fn a_yes_only_counts_for_the_target_it_named() {
    let dir = tempfile::tempdir().unwrap();
    let (mut ctl, target) = ready_to_ask(dir.path());
    assert_eq!(
        ctl.write_target(),
        Some(target.display().to_string()),
        "the target on screen is the one the question names"
    );
    ctl.apply(RestoreAction::Start);
    let other = dir.path().join("other.img");
    ctl.apply(RestoreAction::SetTargetImage(
        TargetSlot::FullDisk,
        Some(other.clone()),
    ));
    answer(&mut ctl, true);
    assert!(!ctl.is_running());
    assert!(!other.exists() && !target.exists());
    assert!(matches!(ctl.last_result(), Some(Err(e)) if e.contains("nothing was written")));
}

#[test]
fn a_refresh_moving_the_device_voids_the_question() {
    let dir = tempfile::tempdir().unwrap();
    let a = fake_device(dir.path().join("a").as_path());
    let b = fake_device(dir.path().join("b").as_path());
    let (_, folder) = backup_of(dir.path());
    let mut ctl = controller();
    open(&mut ctl, folder);
    ctl.apply(RestoreAction::SelectDevice {
        slot: TargetSlot::FullDisk,
        row: 0,
        device: a,
    });
    ctl.apply(RestoreAction::Start);
    ctl.reconcile_devices(std::slice::from_ref(&b));
    assert_eq!(ctl.write_target(), None);
    answer(&mut ctl, true);
    assert!(!ctl.is_running());
}

#[test]
fn nothing_starts_while_the_source_is_read() {
    let dir = tempfile::tempdir().unwrap();
    let img = blank_fat(dir.path());
    let mut ctl = controller();
    ctl.apply(RestoreAction::SetMode(RestoreMode::NewDisk));
    ctl.apply(RestoreAction::SetTargetIsDevice(TargetSlot::NewDisk, false));
    ctl.apply(RestoreAction::SetTargetImage(
        TargetSlot::NewDisk,
        Some(dir.path().join("new.img")),
    ));
    ctl.apply(RestoreAction::OpenSourceImage(img));
    assert!(!ctl.can_start(), "the volume's limits are not known yet");
    ctl.wait_idle();
    assert_eq!(ctl.validate(), Ok(()));
}

#[test]
fn a_layout_the_engine_refuses_cannot_start() {
    let dir = tempfile::tempdir().unwrap();
    let folder = hfs_backup(dir.path());
    let mut ctl = controller();
    open(&mut ctl, folder);
    ctl.apply(RestoreAction::SetTargetIsDevice(
        TargetSlot::FullDisk,
        false,
    ));
    ctl.apply(RestoreAction::SetTargetImage(
        TargetSlot::FullDisk,
        Some(dir.path().join("r.img")),
    ));
    assert!(ctl.can_start());
    custom_size(&mut ctl, 64);
    assert!(ctl
        .size_notes()
        .iter()
        .any(|n| n.level == CaveatLevel::Blocked));
    assert!(!ctl.can_start());
}

/// Two FAT volumes on an MBR disk, the second holding data past its first bytes.
#[cfg(feature = "chd")]
fn two_fat_disk(path: &Path) -> (u64, u64) {
    const MIB: u64 = 1024 * 1024;
    let (first, second) = (MIB, 17 * MIB);
    let mut disk = vec![0u8; (34 * MIB) as usize];
    for (slot, start) in [first, second].into_iter().enumerate() {
        let fat = fs_pc::fat::create_blank_fat(16 * MIB, Some("V")).unwrap();
        disk[start as usize..start as usize + fat.len()].copy_from_slice(&fat);
        let entry = 446 + slot * 16;
        disk[entry + 4] = 0x06;
        disk[entry + 8..entry + 12].copy_from_slice(&((start / 512) as u32).to_le_bytes());
        disk[entry + 12..entry + 16].copy_from_slice(&((16 * MIB / 512) as u32).to_le_bytes());
    }
    disk[510] = 0x55;
    disk[511] = 0xAA;
    std::fs::write(path, disk).unwrap();
    (first, second)
}

#[cfg(feature = "chd")]
#[test]
fn a_resized_chd_comes_back_at_its_original_sizes() {
    use crate::controller::backup::{
        BackupAction, BackupController, BackupServices, CompressionType,
    };
    let dir = tempfile::tempdir().unwrap();
    let img = dir.path().join("two.img");
    let (first, second) = two_fat_disk(&img);
    let out = dir.path().join("out");
    std::fs::create_dir_all(&out).unwrap();
    let mut b = BackupController::new(BackupServices {
        jobs: JobRegistry::new(),
        notify: Arc::new(NoNotify),
    });
    b.apply(BackupAction::OpenImage {
        path: img,
        rename: false,
    });
    b.wait_idle();
    b.apply(BackupAction::SetDestination(Some(out.clone())));
    b.apply(BackupAction::SetName("c".into()));
    b.apply(BackupAction::SetFormat(CompressionType::Chd));
    b.apply(BackupAction::Start(None));
    b.wait_finished();
    assert_eq!(b.last_result(), Some(&Ok(())));

    let mut ctl = controller();
    open(&mut ctl, out.join("c"));
    let target = dir.path().join("r.img");
    ctl.apply(RestoreAction::SetTargetIsDevice(
        TargetSlot::FullDisk,
        false,
    ));
    ctl.apply(RestoreAction::SetTargetImage(
        TargetSlot::FullDisk,
        Some(target.clone()),
    ));
    ctl.apply(RestoreAction::Start);
    answer(&mut ctl, true);
    ctl.wait_finished();
    assert_eq!(ctl.last_result(), Some(&Ok(())));

    let restored = std::fs::read(&target).unwrap();
    for start in [first, second] {
        assert_eq!(restored[start as usize], 0xEB, "a boot sector at {start}");
    }
    let lba = |entry: usize| {
        let field = &restored[entry + 8..entry + 12];
        u32::from_le_bytes(field.try_into().unwrap()) as u64
    };
    assert_eq!(lba(446) * 512, first);
    assert_eq!(lba(462) * 512, second);
}

#[test]
fn a_disk_image_opens_as_a_resizable_backup_from_both_entry_points() {
    let dir = tempfile::tempdir().unwrap();
    let img = crate::model::image_backup::tests::fat_disk(dir.path());

    // Write Image File's "Adjust partitions..." moves the image into Full Disk Restore.
    let mut ctl = controller();
    ctl.apply(RestoreAction::SetMode(RestoreMode::WriteImage));
    ctl.apply(RestoreAction::OpenWriteImage(img.clone()));
    ctl.wait_idle();
    ctl.apply(RestoreAction::AdjustWriteImage);
    ctl.wait_idle();
    assert_eq!(ctl.mode(), RestoreMode::FullDisk);
    assert!(ctl.has_native_backup(), "{:?}", ctl.load_error());
    let rows = ctl.size_rows();
    assert_eq!(rows.len(), 1);
    assert!(
        rows[0].minimum_size < rows[0].original_size,
        "{:?}",
        rows[0]
    );
    assert!(ctl
        .size_mode_choices(rows[0].index)
        .contains(&SizeMode::FillRemaining));

    // "Disk image..." asks for a file, then opens it the same way.
    let mut ctl = controller();
    let fx = ctl.apply(RestoreAction::PickResizeImage);
    assert!(matches!(fx.as_slice(), [Effect::PickFile(p)] if p.purpose == purpose::RESIZE_IMAGE));
    ctl.apply(RestoreAction::Picked {
        purpose: purpose::RESIZE_IMAGE,
        path: Some(img),
    });
    ctl.wait_idle();
    assert_eq!(ctl.mode(), RestoreMode::FullDisk);
    assert!(ctl.has_native_backup());
}

#[test]
fn an_images_pagefile_is_offered_then_dropped_after_a_yes() {
    let dir = tempfile::tempdir().unwrap();
    let img = crate::model::image_backup::tests::fat_disk_with_pagefile(dir.path());
    let mut ctl = controller();
    open(&mut ctl, img);
    assert_eq!(ctl.swap_files().len(), 1);
    assert!(ctl
        .swap_files_line()
        .unwrap()
        .contains("rebuilt by Windows at boot"));
    let pinned = ctl.size_rows()[0].minimum_size;

    let fx = ctl.apply(RestoreAction::DropSwapFiles);
    assert!(
        matches!(fx.as_slice(), [Effect::Confirm(c)] if c.purpose == purpose::DROP_SWAP
            && c.message.contains("your file is not changed")),
        "{fx:?}"
    );
    ctl.apply(RestoreAction::Confirmed {
        purpose: purpose::DROP_SWAP,
        yes: false,
    });
    ctl.wait_idle();
    assert_eq!(ctl.swap_files().len(), 1, "a no leaves it");

    ctl.apply(RestoreAction::DropSwapFiles);
    ctl.apply(RestoreAction::Confirmed {
        purpose: purpose::DROP_SWAP,
        yes: true,
    });
    ctl.wait_idle();
    assert!(ctl.swap_files().is_empty());
    assert!(ctl.swap_files_line().is_none());
    assert!(
        ctl.size_rows()[0].minimum_size < pinned,
        "{:?}",
        ctl.size_rows()[0]
    );
}

#[cfg(feature = "chd")]
#[test]
fn a_disk_image_opened_as_a_backup_is_never_its_own_target() {
    let dir = tempfile::tempdir().unwrap();
    let img = dir.path().join("two.img");
    two_fat_disk(&img);
    let mut ctl = controller();
    open(&mut ctl, img.clone());
    assert!(ctl.has_backup(), "{:?}", ctl.load_error());
    ctl.apply(RestoreAction::SetTargetIsDevice(
        TargetSlot::FullDisk,
        false,
    ));
    let target = |ctl: &mut RestoreController, p: PathBuf| {
        ctl.apply(RestoreAction::SetTargetImage(TargetSlot::FullDisk, Some(p)))
    };
    target(&mut ctl, img.clone());
    assert!(ctl.validate().unwrap_err().contains("source image"));
    target(&mut ctl, dir.path().join("other.img"));
    assert_eq!(ctl.validate(), Ok(()));
    // The question names the file picked, not the temporary folder it was loaded from.
    let asked = ctl.apply(RestoreAction::Start);
    let from = format!("From: {}", img.display());
    assert!(
        matches!(&asked[..], [Effect::Confirm(c)] if c.message.starts_with(&from)),
        "{asked:?}"
    );
}

#[cfg(feature = "chd")]
#[test]
fn a_recent_disk_image_opens_as_the_whole_disk_it_was() {
    let dir = tempfile::tempdir().unwrap();
    let img = dir.path().join("two.img");
    two_fat_disk(&img);
    let mut ctl = controller();
    ctl.apply(RestoreAction::SetMode(RestoreMode::SinglePartition));
    ctl.apply(RestoreAction::OpenRecent(img));
    ctl.wait_idle();
    assert_eq!(ctl.mode(), RestoreMode::FullDisk);
    assert!(ctl.has_backup());
}

#[test]
fn a_new_disk_is_never_written_over_a_file_of_its_backup() {
    let dir = tempfile::tempdir().unwrap();
    let (_, folder) = backup_of(dir.path());
    let member = folder.join("metadata.json");
    let mut ctl = controller();
    open(&mut ctl, folder);
    ctl.apply(RestoreAction::SetMode(RestoreMode::NewDisk));
    ctl.apply(RestoreAction::SetSourcePartition(Some(0)));
    ctl.apply(RestoreAction::SetTargetIsDevice(TargetSlot::NewDisk, false));
    let target = |ctl: &mut RestoreController, p: PathBuf| {
        ctl.apply(RestoreAction::SetTargetImage(TargetSlot::NewDisk, Some(p)))
    };
    target(&mut ctl, member);
    assert!(ctl.validate().unwrap_err().contains("source image"));
    target(&mut ctl, dir.path().join("new.img"));
    assert!(!ctl.validate().is_err_and(|e| e.contains("source image")));
}
