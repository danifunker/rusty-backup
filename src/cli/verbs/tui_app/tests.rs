use super::*;

/// `g`/`G` is the deliberate exception - the vim top/bottom pair. It is
/// kept *and* spelled out in the hint tables, rather than left to be
/// discovered.
#[test]
fn the_vim_top_bottom_pair_is_listed() {
    for table in [
        HINTS_TAB,
        HINTS_INSPECT_DISKS,
        inspect::HINTS_INSPECT_SOURCE,
    ] {
        assert!(
            table.iter().any(|h| h.keys == "g/G"),
            "a screen using g/G must say so in its key list"
        );
    }
}

/// The footer clips to the terminal, and never at the cost of the one hint
/// that leads to all the others.
#[test]
fn the_footer_always_offers_the_key_list() {
    for width in [12usize, 24, 40, 80, 200] {
        let strip = footer_strip(HINTS_EDITOR, width);
        assert!(
            strip.contains("?=keys"),
            "width {width} dropped the route to the full list: {strip:?}"
        );
    }
    // Wide enough to show the save key.
    assert!(footer_strip(HINTS_EDITOR, 200).contains("F2"));
}

/// F2 saves, not Ctrl-S: Ctrl-S is XOFF and freezes a serial console, which
/// is exactly where this editor is worth having.
#[test]
fn the_editor_lists_save_and_line_endings() {
    assert!(HINTS_EDITOR.iter().any(|h| h.keys == "F2"));
    assert!(HINTS_EDITOR.iter().any(|h| h.keys == "F3"));
    assert!(!HINTS_EDITOR.iter().any(|h| h.keys.contains("Ctrl-S")));
}

/// A disk-list entry pointing at a real path, so the open path can run.
fn fake_disk(path: &std::path::Path, size: u64) -> DiskDevice {
    DiskDevice {
        name: "test".into(),
        path: path.to_path_buf(),
        size_bytes: size,
        is_removable: false,
        is_read_only: false,
        is_system: false,
        bus_protocol: "test".into(),
        media_name: "Test Disk".into(),
        partitions: Vec::new(),
    }
}

/// Build an MBR disk with a FAT16 and an ext partition - the shape of an
/// ordinary Linux system disk (ESP + root).
fn mbr_with_ext(dir: &std::path::Path) -> std::path::PathBuf {
    const START: u32 = 2048;
    let vol = crate::controller::test_fixtures::blank_ext4(16 * 1024 * 1024, "ROOT");
    let img = dir.join("disk.img");
    let mut bytes = vec![0u8; START as usize * 512 + vol.len()];
    bytes[START as usize * 512..].copy_from_slice(&vol);
    let e = 0x1BE;
    bytes[e + 4] = 0x83; // Linux
    bytes[e + 8..e + 12].copy_from_slice(&START.to_le_bytes());
    bytes[e + 12..e + 16].copy_from_slice(&((vol.len() / 512) as u32).to_le_bytes());
    bytes[510] = 0x55;
    bytes[511] = 0xAA;
    std::fs::write(&img, &bytes).expect("write img");
    img
}

/// A **single** Enter on a disk must reach its partition table, with the
/// disk's own facts carried along for the header.
///
/// The disk list used to dead-end: the first Enter opened a pane listing
/// only the partitions the *OS* had mounted, and a second Enter did nothing
/// whatsoever because `activate` required `detail.is_none()` - while the
/// footer still advertised "Enter Open". An unmounted volume was therefore
/// unreachable, and a mounted one could only be read about, never opened.
/// Wiring the second press up fixed the dead end but left the extra step,
/// which nothing on screen mentioned; the two screens described the same
/// disk, so they are now one. This asserts the count of keypresses, because
/// that is the part a user notices.
#[test]
fn one_enter_on_a_disk_reaches_its_partition_table() {
    let dir = tempfile::tempdir().expect("tempdir");
    let img = mbr_with_ext(dir.path());
    let size = std::fs::metadata(&img).unwrap().len();

    let mut app = App::new_on(DEFAULT_TAB);
    app.set_test_devices(vec![fake_disk(&img, size)]);
    app.selection = 0;
    assert!(app.inspect_list_active());

    app.activate(); // one press
    inspect_settle(&mut app);

    let s = app.inspect.as_ref().unwrap();
    assert!(s.source_open(), "a single Enter should open the disk");
    assert_eq!(
        s.ctl.device_slot(),
        Some(0),
        "opened through the controller"
    );
    assert_eq!(s.ctl.partitions().len(), 1, "the ext partition is listed");
    assert!(
        s.disk.is_some(),
        "the disk's hardware facts must come along so the header can show \
         them instead of needing a screen of their own"
    );
}

/// The Backup screen runs a backup through the controller and reports its end.
#[test]
fn the_backup_screen_backs_up_a_disk_through_the_controller() {
    let dir = tempfile::tempdir().expect("tempdir");
    let out = tempfile::tempdir().expect("tempdir");
    let img = mbr_with_ext(dir.path());
    let size = std::fs::metadata(&img).unwrap().len();

    let mut app = App::new_on(BACKUP_TAB);
    app.set_test_devices(vec![fake_disk(&img, size)]);
    assert!(app.handle_backup_key(KeyCode::Char('d')));
    assert!(app.handle_backup_key(KeyCode::Enter));
    let b = app.backup.as_mut().unwrap();
    assert!(b.step == backup::BackupStep::Config);
    assert!(!b.ctl.name().is_empty());
    b.out_dir = out.path().display().to_string();
    b.focus = backup::Field::Start;
    assert!(app.handle_backup_key(KeyCode::Enter));
    assert!(app.progress.is_some());
    let b = run_backup_to_end(&mut app);
    assert_eq!(
        b.result(),
        Some((crate::controller::backup::labels::DONE.to_string(), false))
    );
    let folder = out.path().join(b.ctl.name());
    assert!(folder.join("metadata.json").exists());
}

/// Type `text` and press Enter (a picker's path field, or a form row).
fn type_line(app: &mut App, text: &str) {
    for c in text.chars() {
        app.handle_backup_key(KeyCode::Char(c));
    }
    app.handle_backup_key(KeyCode::Enter);
}

/// The Backup screen with `img` opened through `o` and its preview read.
fn backup_on_image(img: &std::path::Path) -> App {
    let mut app = App::headless_on(BACKUP_TAB);
    assert!(app.handle_backup_key(KeyCode::Char('o')));
    type_line(&mut app, img.display().to_string().as_str());
    let b = app.backup.as_mut().unwrap();
    assert!(b.step == backup::BackupStep::Config);
    b.ctl.wait_idle();
    app.tick();
    app
}

fn focus_on(app: &mut App, field: backup::Field) {
    for _ in 0..40 {
        if app.backup.as_ref().unwrap().focus == field {
            return;
        }
        app.handle_backup_key(KeyCode::Down);
    }
    panic!("no row {field:?} on the form");
}

fn run_backup_to_end(app: &mut App) -> &BackupState {
    for _ in 0..6000 {
        app.tick();
        if app.backup.as_ref().unwrap().result().is_some() {
            break;
        }
        std::thread::sleep(std::time::Duration::from_millis(10));
    }
    app.backup.as_ref().unwrap()
}

/// The partition grid: Space includes, a / n select all / none, c runs Calc min as a job.
#[test]
fn the_backup_grid_selects_partitions_and_calcs_min() {
    use crate::controller::backup::MinCell;
    let dir = tempfile::tempdir().expect("tempdir");
    let img = mbr_with_ext(dir.path());
    let mut app = backup_on_image(&img);
    let b = app.backup.as_ref().unwrap();
    assert_eq!(b.ctl.partition_count(), 1);
    assert_eq!(b.ctl.selected_count(), 1);
    let index = b.ctl.rows()[0].index;
    assert_eq!(b.ctl.rows()[0].min, MinCell::CanCalc);
    assert_eq!(b.fields()[0], backup::Field::Partition(index));

    app.handle_backup_key(KeyCode::Up);
    assert_eq!(
        app.backup.as_ref().unwrap().focus,
        backup::Field::Partition(index)
    );
    app.handle_backup_key(KeyCode::Char(' '));
    assert_eq!(app.backup.as_ref().unwrap().ctl.selected_count(), 0);
    app.handle_backup_key(KeyCode::Char('a'));
    assert_eq!(app.backup.as_ref().unwrap().ctl.selected_count(), 1);
    app.handle_backup_key(KeyCode::Char('n'));
    assert_eq!(app.backup.as_ref().unwrap().ctl.selected_count(), 0);
    app.handle_backup_key(KeyCode::Char(' '));
    assert_eq!(app.backup.as_ref().unwrap().ctl.selected_count(), 1);

    app.handle_backup_key(KeyCode::Char('c'));
    let b = app.backup.as_mut().unwrap();
    b.ctl.wait_idle();
    app.tick();
    let b = app.backup.as_ref().unwrap();
    assert!(
        matches!(b.ctl.rows()[0].min, MinCell::Size(_) | MinCell::Empty),
        "{:?}",
        b.ctl.rows()[0].min
    );
}

/// Split, sector-by-sector and the CHD codec rows reach the controller.
#[test]
fn the_backup_options_reach_the_controller() {
    let dir = tempfile::tempdir().expect("tempdir");
    let img = mbr_with_ext(dir.path());
    let mut app = backup_on_image(&img);

    focus_on(&mut app, backup::Field::SplitMib);
    for _ in 0..5 {
        app.handle_backup_key(KeyCode::Backspace);
    }
    for c in "750".chars() {
        app.handle_backup_key(KeyCode::Char(c));
    }
    let opts = app.backup.as_ref().unwrap().ctl.options().clone();
    assert_eq!(opts.split_size(), Some(750));
    focus_on(&mut app, backup::Field::Split);
    app.handle_backup_key(KeyCode::Char(' '));
    assert_eq!(
        app.backup.as_ref().unwrap().ctl.options().split_size(),
        None
    );

    focus_on(&mut app, backup::Field::SectorBySector);
    app.handle_backup_key(KeyCode::Char(' '));
    let opts = app.backup.as_ref().unwrap().ctl.options().clone();
    assert!(opts.sector_by_sector && !opts.resize_effective());
    // Resize is locked while sector-by-sector is on.
    focus_on(&mut app, backup::Field::Resize);
    app.handle_backup_key(KeyCode::Char(' '));
    assert!(!app.backup.as_ref().unwrap().ctl.options().resize);

    #[cfg(feature = "chd")]
    {
        use crate::controller::app::chd::{hunk_presets, ChdOptionsMode, ChdProfile};
        use crate::controller::backup::CompressionType;
        focus_on(&mut app, backup::Field::Format);
        app.handle_backup_key(KeyCode::Right);
        let b = app.backup.as_ref().unwrap();
        assert_eq!(b.ctl.options().compression, CompressionType::Chd);
        assert!(!b.fields().contains(&backup::Field::Split));
        focus_on(&mut app, backup::Field::ChdMode);
        app.handle_backup_key(KeyCode::Right);
        assert_eq!(
            app.backup.as_ref().unwrap().chd.mode,
            ChdOptionsMode::Custom
        );
        focus_on(&mut app, backup::Field::ChdHunk);
        let before = app.backup.as_ref().unwrap().chd.custom.hunk_size;
        app.handle_backup_key(KeyCode::Right);
        let hunk = app.backup.as_ref().unwrap().chd.custom.hunk_size;
        assert_ne!(hunk, before);
        assert!(hunk_presets(ChdProfile::Hd).contains(&hunk));
        focus_on(&mut app, backup::Field::ChdCodec(0));
        let codec = app.backup.as_ref().unwrap().chd.custom.codecs[0];
        app.handle_backup_key(KeyCode::Right);
        let codec2 = app.backup.as_ref().unwrap().chd.custom.codecs[0];
        assert_ne!(codec, codec2);

        // A hunk off the unit is refused by the form, as the GUI disables Start.
        let out = tempfile::tempdir().expect("tempdir");
        let b = app.backup.as_mut().unwrap();
        b.out_dir = out.path().display().to_string();
        b.chd.custom.hunk_size = 1000;
        b.focus = backup::Field::Format;
        app.handle_backup_key(KeyCode::Char('s'));
        assert!(!app.backup.as_ref().unwrap().busy());
        app.backup.as_mut().unwrap().chd.custom.hunk_size = hunk;
        app.handle_backup_key(KeyCode::Char('s'));
        let b = app.backup.as_mut().unwrap();
        let chd = b
            .ctl
            .options()
            .chd
            .clone()
            .expect("the CHD choice went with Start");
        assert_eq!(chd.hunk_size, hunk);
        assert_eq!(chd.codecs[0], codec2);
        app.handle_backup_key(KeyCode::Esc);
        app.backup.as_mut().unwrap().ctl.wait_finished();
    }
}

/// The VHD window: per-partition layout, a Custom size typed in MiB, then the backup runs.
#[test]
fn the_backup_vhd_window_sets_sizes_and_starts() {
    use crate::controller::backup::{CompressionType, SizeMode};
    let dir = tempfile::tempdir().expect("tempdir");
    let out = tempfile::tempdir().expect("tempdir");
    let img = mbr_with_ext(dir.path());
    let mut app = backup_on_image(&img);
    app.backup.as_mut().unwrap().out_dir = out.path().display().to_string();
    focus_on(&mut app, backup::Field::Format);
    while app.backup.as_ref().unwrap().ctl.options().compression != CompressionType::Vhd {
        app.handle_backup_key(KeyCode::Right);
    }
    app.handle_backup_key(KeyCode::Char('s'));
    let b = app.backup.as_ref().unwrap();
    assert!(b.ctl.vhd_open());
    assert!(b.ctl.vhd_whole_disk());
    app.handle_backup_key(KeyCode::Right);
    assert!(!app.backup.as_ref().unwrap().ctl.vhd_whole_disk());
    app.handle_backup_key(KeyCode::Down);
    app.handle_backup_key(KeyCode::Left);
    let row = app.backup.as_ref().unwrap().ctl.vhd_rows()[0].clone();
    assert_eq!(row.mode, SizeMode::Custom);
    assert_eq!(row.custom_mib, row.custom_bounds_mib().0);
    app.handle_backup_key(KeyCode::Backspace);
    app.handle_backup_key(KeyCode::Backspace);
    app.handle_backup_key(KeyCode::Char('9'));
    assert_eq!(app.backup.as_ref().unwrap().ctl.vhd_rows()[0].custom_mib, 9);
    app.handle_backup_key(KeyCode::Down);
    app.handle_backup_key(KeyCode::Enter);
    assert!(!app.backup.as_ref().unwrap().ctl.vhd_open());
    assert!(app.progress.is_some());
    let b = run_backup_to_end(&mut app);
    assert_eq!(
        b.result(),
        Some((crate::controller::backup::labels::DONE.to_string(), false))
    );
    assert!(out.path().join(b.ctl.name()).join("metadata.json").exists());
}

fn backup_screen(app: &App) -> String {
    let backend = ratatui::backend::TestBackend::new(80, 24);
    let mut term = ratatui::Terminal::new(backend).unwrap();
    term.draw(|f| app.draw(f)).unwrap();
    let buf = term.backend().buffer().clone();
    let mut out = String::new();
    for y in 0..buf.area.height {
        for x in 0..buf.area.width {
            out.push_str(buf[(x, y)].symbol());
        }
        out.push('\n');
    }
    out
}

/// The form scrolls to its focused row in a small terminal; the VHD window draws over it.
#[test]
fn the_backup_form_and_windows_draw_in_a_small_terminal() {
    use crate::controller::backup::CompressionType;
    let dir = tempfile::tempdir().expect("tempdir");
    let img = mbr_with_ext(dir.path());
    let mut app = backup_on_image(&img);
    let text = backup_screen(&app);
    assert!(
        text.contains("Partitions") && text.contains("Destination:"),
        "{text}"
    );
    focus_on(&mut app, backup::Field::Start);
    let text = backup_screen(&app);
    assert!(text.contains("[ Start Backup ]"), "{text}");
    eprintln!("{text}");
    focus_on(&mut app, backup::Field::Format);
    while app.backup.as_ref().unwrap().ctl.options().compression != CompressionType::Vhd {
        app.handle_backup_key(KeyCode::Right);
    }
    app.backup.as_mut().unwrap().out_dir = dir.path().display().to_string();
    app.handle_backup_key(KeyCode::Char('s'));
    let text = backup_screen(&app);
    assert!(
        text.contains("VHD Backup Options") && text.contains("Start VHD backup"),
        "{text}"
    );
    eprintln!("{text}");
    assert_eq!(app.key_context().0, "Backup - VHD options");
}

/// `r` opens the Remote Drive window, or says the build has no remote support.
#[test]
fn the_backup_remote_drive_opens_or_is_refused() {
    use crate::controller::backup::{BackupController, REMOTE_NOT_BUILT};
    let mut app = App::headless_on(BACKUP_TAB);
    assert!(app.handle_backup_key(KeyCode::Char('r')));
    let open = app.backup.as_ref().unwrap().ctl.remote_dialog_open();
    if BackupController::remote_available() {
        assert!(open);
        for c in "127.0.0.1".chars() {
            app.handle_backup_key(KeyCode::Char(c));
        }
        assert_eq!(
            app.backup.as_ref().unwrap().ctl.remote_address(),
            "127.0.0.1"
        );
        app.handle_backup_key(KeyCode::Esc);
        assert!(!app.backup.as_ref().unwrap().ctl.remote_dialog_open());
    } else {
        assert!(!open);
        let b = app.backup.as_ref().unwrap();
        assert!(b.log.iter().any(|l| l == REMOTE_NOT_BUILT));
    }
}

/// A zstd backup of a 2 MiB blank FAT image, made through the Backup controller.
fn restore_fixture(dir: &std::path::Path) -> (std::path::PathBuf, Vec<u8>) {
    use crate::controller::backup::{BackupAction, BackupController, BackupServices};
    use crate::controller::Controller as _;
    let img = dir.join("vol.img");
    let bytes = crate::controller::test_fixtures::blank_fat(2 * 1024 * 1024, Some("T"));
    std::fs::write(&img, &bytes).unwrap();
    let mut b = BackupController::new(BackupServices {
        jobs: crate::controller::backup::JobRegistry::new(),
        notify: Arc::new(crate::controller::backup::NoNotify),
    });
    b.apply(BackupAction::OpenImage {
        path: img,
        rename: false,
    });
    b.wait_idle();
    b.apply(BackupAction::SetDestination(Some(dir.to_path_buf())));
    b.apply(BackupAction::SetName("bk".into()));
    b.apply(BackupAction::SetResize(false));
    b.apply(BackupAction::Start(None));
    b.wait_finished();
    (dir.join("bk"), bytes)
}

fn restore_keys(app: &mut App, text: &str) {
    for c in text.chars() {
        app.handle_restore_key(KeyCode::Char(c));
    }
}

/// Let the controllers' jobs end and the screen follow them.
fn restore_settle(app: &mut App) {
    let r = app.restore.as_mut().unwrap();
    r.ctl.wait_idle();
    r.writer.wait_idle();
    app.tick();
}

fn restore_focus(app: &mut App, field: restore::Field) {
    for _ in 0..60 {
        if app.restore.as_ref().unwrap().focus == field {
            return;
        }
        app.handle_restore_key(KeyCode::Down);
    }
    panic!("no row {field:?} on the form");
}

fn restore_wfocus(app: &mut App, row: writer::WRow) {
    for _ in 0..30 {
        if app.restore.as_ref().unwrap().win.sel == row {
            return;
        }
        app.handle_restore_key(KeyCode::Down);
    }
    panic!("no row {row:?} in the writer");
}

fn restore_run_to_end(app: &mut App) -> (String, bool) {
    for _ in 0..6000 {
        app.tick();
        if let Some(res) = app.restore.as_ref().unwrap().result() {
            if !app.restore.as_ref().unwrap().busy() {
                return res;
            }
        }
        std::thread::sleep(std::time::Duration::from_millis(10));
    }
    panic!("the run did not end");
}

/// The Restore screen with the fixture backup opened through `o` and the picker.
fn restore_on_backup(dir: &std::path::Path) -> (App, std::path::PathBuf, Vec<u8>) {
    let (folder, bytes) = restore_fixture(dir);
    let mut app = App::headless_on(BACKUP_TAB + 1);
    assert!(app.handle_restore_key(KeyCode::Char('o')));
    restore_keys(&mut app, folder.display().to_string().as_str());
    app.handle_restore_key(KeyCode::Enter);
    restore_settle(&mut app);
    assert!(app.restore.as_ref().unwrap().ctl.has_backup());
    (app, folder, bytes)
}

fn restore_screen(app: &App) -> String {
    backup_screen(app)
}

/// A disk-image file standing in for a device, with one MBR partition at LBA 2048.
fn restore_fake_disk(app: &mut App, path: &std::path::Path, sectors: u32) -> Vec<u8> {
    let mut d = vec![0u8; 8 << 20];
    d[0x1BE + 4] = 0x06;
    d[0x1BE + 8..0x1BE + 12].copy_from_slice(&2048u32.to_le_bytes());
    d[0x1BE + 12..0x1BE + 16].copy_from_slice(&sectors.to_le_bytes());
    d[510] = 0x55;
    d[511] = 0xAA;
    std::fs::write(path, &d).unwrap();
    app.set_test_devices(vec![DiskDevice {
        name: "fake".into(),
        path: path.to_path_buf(),
        size_bytes: 8 << 20,
        is_removable: true,
        is_read_only: false,
        is_system: false,
        bus_protocol: "USB".into(),
        media_name: "Fake".into(),
        partitions: Vec::new(),
    }]);
    d
}

/// Full Disk: sizes, alignment and free space reach the controller; the run restores bytes.
#[test]
fn the_restore_full_disk_form_restores_a_backup() {
    use crate::controller::restore::{AlignmentChoice, SizeMode};
    use restore::Field;
    let dir = tempfile::tempdir().expect("tempdir");
    let (mut app, _, bytes) = restore_on_backup(dir.path());
    let out = dir.path().join("bk_restored.img");
    let r = app.restore.as_ref().unwrap();
    assert_eq!(r.full_target, out.display().to_string());
    let index = r.ctl.size_rows()[0].index;
    // The target defaults to a device; Space switches it to the image file.
    restore_focus(&mut app, Field::TargetKind);
    app.handle_restore_key(KeyCode::Char(' '));
    let r = app.restore.as_ref().unwrap();
    assert_eq!(
        r.ctl
            .target_image(crate::controller::restore::TargetSlot::FullDisk),
        Some(out.as_path())
    );
    // Size: Right steps through the row's modes; Custom starts at the original and types.
    restore_focus(&mut app, Field::Size(index));
    while app.restore.as_ref().unwrap().ctl.size_rows()[0].mode != SizeMode::Custom {
        assert!(app.handle_restore_key(KeyCode::Right));
    }
    assert_eq!(
        app.restore.as_ref().unwrap().ctl.size_rows()[0].custom_mib,
        2
    );
    app.handle_restore_key(KeyCode::Char('3'));
    assert_eq!(
        app.restore.as_ref().unwrap().ctl.size_rows()[0].custom_mib,
        23
    );
    while app.restore.as_ref().unwrap().ctl.size_rows()[0].mode != SizeMode::Original {
        app.handle_restore_key(KeyCode::Left);
    }
    // Alignment: Custom opens its sector row.
    restore_focus(&mut app, Field::Alignment);
    while app.restore.as_ref().unwrap().ctl.alignment().0 != AlignmentChoice::Custom {
        app.handle_restore_key(KeyCode::Right);
    }
    restore_focus(&mut app, Field::AlignCustom);
    app.handle_restore_key(KeyCode::Backspace);
    assert_eq!(app.restore.as_ref().unwrap().ctl.alignment().1, 204);
    restore_focus(&mut app, Field::Alignment);
    app.handle_restore_key(KeyCode::Right);
    assert_eq!(
        app.restore.as_ref().unwrap().ctl.alignment().0,
        AlignmentChoice::Original
    );
    // Free space: the toggle opens MiB and extend-last; the screen shows the preview.
    restore_focus(&mut app, Field::Expand);
    app.handle_restore_key(KeyCode::Char(' '));
    restore_focus(&mut app, Field::ExpandMib);
    restore_keys(&mut app, "4");
    restore_focus(&mut app, Field::ExtendLast);
    app.handle_restore_key(KeyCode::Char(' '));
    let plan = app.restore.as_ref().unwrap().ctl.expand();
    assert!(plan.enabled && plan.extend_last && plan.free_mib == 4);
    let text = restore_screen(&app);
    assert!(text.contains("After:"), "{text}");
    restore_focus(&mut app, Field::Expand);
    app.handle_restore_key(KeyCode::Char(' '));
    // Start asks; `y` runs it.
    app.handle_restore_key(KeyCode::Char('s'));
    // The question's own text: the box wraps it by the temp path's length.
    let Some(ask::Ask::Confirm(_, spec)) = &app.restore.as_ref().unwrap().ask else {
        panic!("Start asks first");
    };
    assert!(
        spec.message.contains("permanently overwritten"),
        "{}",
        spec.message
    );
    assert!(restore_screen(&app).contains("permanently"));
    app.handle_restore_key(KeyCode::Char('y'));
    assert!(app.progress.is_some());
    let (res, err) = restore_run_to_end(&mut app);
    assert_eq!(
        (res.as_str(), err),
        (crate::controller::restore::labels::DONE, false)
    );
    assert_eq!(std::fs::read(&out).unwrap(), bytes);
    app.handle_restore_key(KeyCode::Esc);
    assert_eq!(
        app.restore.as_ref().unwrap().step,
        restore::RestoreStep::Form
    );
}

/// New Disk: a backup partition onto an image under a fresh bootable MBR.
#[test]
fn the_restore_new_disk_mode_writes_a_fresh_table() {
    use crate::controller::restore::{NewTableType, RestoreMode, TargetSlot};
    use restore::Field;
    let dir = tempfile::tempdir().expect("tempdir");
    let (mut app, _, _) = restore_on_backup(dir.path());
    restore_focus(&mut app, Field::Mode);
    while app.restore.as_ref().unwrap().ctl.mode() != RestoreMode::NewDisk {
        app.handle_restore_key(KeyCode::Right);
    }
    restore_focus(&mut app, Field::SourcePartition);
    app.handle_restore_key(KeyCode::Char(' '));
    assert!(app
        .restore
        .as_ref()
        .unwrap()
        .ctl
        .source_partition()
        .is_some());
    restore_focus(&mut app, Field::TargetKind);
    app.handle_restore_key(KeyCode::Char(' '));
    restore_focus(&mut app, Field::TargetImage);
    let out = dir.path().join("new.img");
    restore_keys(&mut app, out.display().to_string().as_str());
    assert_eq!(
        app.restore
            .as_ref()
            .unwrap()
            .ctl
            .target_image(TargetSlot::NewDisk),
        Some(out.as_path())
    );
    restore_focus(&mut app, Field::NdTable);
    app.handle_restore_key(KeyCode::Right);
    assert_eq!(
        app.restore.as_ref().unwrap().ctl.new_disk().table,
        NewTableType::Gpt
    );
    app.handle_restore_key(KeyCode::Left);
    restore_focus(&mut app, Field::NdBootable);
    app.handle_restore_key(KeyCode::Char(' '));
    assert!(app.restore.as_ref().unwrap().ctl.new_disk().bootable);
    let text = restore_screen(&app);
    assert!(text.contains("starts at LBA 2048"), "{text}");
    app.handle_restore_key(KeyCode::Char('s'));
    app.handle_restore_key(KeyCode::Char('y'));
    let (res, err) = restore_run_to_end(&mut app);
    assert_eq!(
        (res.as_str(), err),
        (crate::controller::restore::labels::DONE, false),
        "{res}"
    );
    let d = std::fs::read(&out).unwrap();
    assert_eq!(&d[510..512], &[0x55, 0xAA]);
    assert_eq!(d[0x1BE], 0x80);
    assert_eq!(&d[0x1BE + 8..0x1BE + 12], &2048u32.to_le_bytes());
}

/// Single Partition: pick the device, scan it, pick its partition; Start names it.
#[test]
fn the_restore_single_partition_mode_scans_and_picks_a_partition() {
    use crate::controller::restore::RestoreMode;
    use restore::Field;
    let dir = tempfile::tempdir().expect("tempdir");
    let (mut app, _, _) = restore_on_backup(dir.path());
    restore_fake_disk(&mut app, dir.path().join("disk.img").as_path(), 8192);
    restore_focus(&mut app, Field::Mode);
    app.handle_restore_key(KeyCode::Right);
    assert_eq!(
        app.restore.as_ref().unwrap().ctl.mode(),
        RestoreMode::SinglePartition
    );
    restore_focus(&mut app, Field::SourcePartition);
    app.handle_restore_key(KeyCode::Char(' '));
    restore_focus(&mut app, Field::TargetDevice);
    app.handle_restore_key(KeyCode::Enter);
    app.handle_restore_key(KeyCode::Enter);
    restore_focus(&mut app, Field::Scan);
    app.handle_restore_key(KeyCode::Enter);
    restore_settle(&mut app);
    let parts = app.restore.as_ref().unwrap().ctl.target_partitions();
    assert_eq!(parts.len(), 1);
    assert_eq!(parts[0].fits, Some(true));
    restore_focus(&mut app, Field::TargetPartition(parts[0].index));
    app.handle_restore_key(KeyCode::Enter);
    let r = app.restore.as_ref().unwrap();
    assert_eq!(r.ctl.target_partition(), Some(parts[0].index));
    assert_eq!(r.ctl.validate(), Ok(()));
    app.handle_restore_key(KeyCode::Char('s'));
    let Some(ask::Ask::Confirm(_, spec)) = &app.restore.as_ref().unwrap().ask else {
        panic!("Start asks first");
    };
    assert!(
        spec.message.contains("will NOT be modified"),
        "{}",
        spec.message
    );
    // `n` leaves the device alone.
    app.handle_restore_key(KeyCode::Char('n'));
    let r = app.restore.as_ref().unwrap();
    assert!(r.ask.is_none() && !r.busy());
}

/// Write Image File: the writer window wraps a superfloppy into an image file, then writes
/// into one partition of a disk-image "device" behind its typed name.
#[test]
fn the_restore_write_image_mode_writes_through_the_writer() {
    use crate::controller::restore::RestoreMode;
    use restore::Field;
    use writer::WRow;
    let dir = tempfile::tempdir().expect("tempdir");
    let vol = dir.path().join("vol.img");
    let bytes = crate::controller::test_fixtures::blank_fat(1024 * 1024, Some("T"));
    std::fs::write(&vol, &bytes).unwrap();
    let mut app = App::headless_on(BACKUP_TAB + 1);
    restore_focus(&mut app, Field::Mode);
    while app.restore.as_ref().unwrap().ctl.mode() != RestoreMode::WriteImage {
        app.handle_restore_key(KeyCode::Right);
    }
    restore_focus(&mut app, Field::WriteSource);
    app.handle_restore_key(KeyCode::Enter);
    restore_keys(&mut app, vol.display().to_string().as_str());
    app.handle_restore_key(KeyCode::Enter);
    restore_settle(&mut app);
    assert!(restore_screen(&app).contains("the writer can wrap it"));
    restore_focus(&mut app, Field::WriteTarget);
    app.handle_restore_key(KeyCode::Enter);
    restore_settle(&mut app);
    assert!(app.restore.as_ref().unwrap().writer.is_open());
    assert_eq!(app.key_context().0, "Restore - write image");
    // An image-file target, wrapped in a fresh MBR.
    let out = dir.path().join("out.img");
    restore_wfocus(&mut app, WRow::Image);
    restore_keys(&mut app, out.display().to_string().as_str());
    app.handle_restore_key(KeyCode::Enter);
    restore_wfocus(&mut app, WRow::Synthesize);
    app.handle_restore_key(KeyCode::Char(' '));
    restore_wfocus(&mut app, WRow::TypeByte);
    restore_keys(&mut app, "0e");
    assert_eq!(app.restore.as_ref().unwrap().writer.form().type_byte, 0x0E);
    let text = restore_screen(&app);
    assert!(text.contains("Synthesize partition table"), "{text}");
    app.handle_restore_key(KeyCode::Char('w'));
    let r = app.restore.as_ref().unwrap();
    assert!(
        matches!(r.ask, Some(ask::Ask::Confirm(..))),
        "{:?} {:?}",
        r.writer.error(),
        r.writer.target_image()
    );
    app.handle_restore_key(KeyCode::Char('y'));
    let (res, err) = restore_run_to_end(&mut app);
    assert!(!err && res.starts_with("Wrote "), "{res}");
    let d = std::fs::read(&out).unwrap();
    assert_eq!(&d[510..512], &[0x55, 0xAA]);
    assert_eq!(d[0x1BE + 4], 0x0E);
    // The volume follows at LBA 2048, its VBR's hidden sectors patched to match.
    assert_eq!(&d[(1 << 20) + 512..2 << 20], &bytes[512..]);
    assert_eq!(
        &d[(1 << 20) + 0x1C..(1 << 20) + 0x20],
        &2048u32.to_le_bytes()
    );
    app.handle_restore_key(KeyCode::Esc);
    assert!(!app.restore.as_ref().unwrap().writer.is_open());

    // Into the partition of a stand-in device; the name must be typed exactly.
    let disk = dir.path().join("disk.img");
    let before = restore_fake_disk(&mut app, disk.as_path(), 4096);
    restore_focus(&mut app, Field::WriteTarget);
    app.handle_restore_key(KeyCode::Enter);
    restore_settle(&mut app);
    restore_wfocus(&mut app, WRow::Device);
    app.handle_restore_key(KeyCode::Enter);
    app.handle_restore_key(KeyCode::Enter);
    restore_settle(&mut app);
    restore_wfocus(&mut app, WRow::Region);
    app.handle_restore_key(KeyCode::Right);
    assert!(app
        .restore
        .as_ref()
        .unwrap()
        .writer
        .target_partition()
        .is_some());
    restore_wfocus(&mut app, WRow::Write);
    app.handle_restore_key(KeyCode::Enter);
    assert!(matches!(
        app.restore.as_ref().unwrap().ask,
        Some(ask::Ask::Text { .. })
    ));
    restore_keys(&mut app, "wrong");
    app.handle_restore_key(KeyCode::Enter);
    assert!(app.restore.as_ref().unwrap().ask.is_some());
    for _ in 0..5 {
        app.handle_restore_key(KeyCode::Backspace);
    }
    let name = app.restore.as_ref().unwrap().writer.device_name().unwrap();
    restore_keys(&mut app, name.as_str());
    app.handle_restore_key(KeyCode::Enter);
    let (res, err) = restore_run_to_end(&mut app);
    assert!(!err && res.starts_with("Wrote "), "{res}");
    let after = std::fs::read(&disk).unwrap();
    assert_eq!(&after[..512], &before[..512]);
    assert_eq!(&after[1 << 20..2 << 20], &bytes[..]);
}

/// The remote target turns on and takes a host only in a build with `remote`.
#[test]
fn the_restore_remote_target_opens_or_is_absent() {
    use crate::controller::restore::RestoreController;
    use restore::Field;
    let mut app = App::headless_on(BACKUP_TAB + 1);
    app.handle_restore_key(KeyCode::Down);
    let fields = app.restore.as_ref().unwrap().fields();
    if !RestoreController::remote_available() {
        assert!(!fields.contains(&Field::Remote));
        return;
    }
    restore_focus(&mut app, Field::Remote);
    app.handle_restore_key(KeyCode::Char(' '));
    assert!(app.restore.as_ref().unwrap().ctl.remote_active());
    restore_focus(&mut app, Field::RemoteHost);
    restore_keys(&mut app, "127.0.0.1");
    assert_eq!(
        app.restore.as_ref().unwrap().ctl.remote_address(),
        "127.0.0.1"
    );
    assert!(app
        .restore
        .as_ref()
        .unwrap()
        .ctl
        .remote_target_label()
        .is_none());
}

/// Every mode's form and the writer window draw in an 80x24 terminal.
#[test]
fn the_restore_forms_draw_in_a_small_terminal() {
    use crate::controller::restore::RestoreMode;
    use restore::Field;
    let dir = tempfile::tempdir().expect("tempdir");
    let (mut app, _, _) = restore_on_backup(dir.path());
    restore_focus(&mut app, Field::Start);
    let text = restore_screen(&app);
    assert!(text.contains("[ Restore ]"), "{text}");
    assert_eq!(app.key_context().0, "Restore");
    restore_focus(&mut app, Field::Mode);
    for mode in [
        RestoreMode::SinglePartition,
        RestoreMode::NewDisk,
        RestoreMode::WriteImage,
    ] {
        app.handle_restore_key(KeyCode::Right);
        assert_eq!(app.restore.as_ref().unwrap().ctl.mode(), mode);
        let text = restore_screen(&app);
        assert!(text.contains("Mode:"), "{text}");
    }
    // Build Disk is not on the TUI's mode list; Right wraps to Full Disk.
    app.handle_restore_key(KeyCode::Right);
    assert_eq!(
        app.restore.as_ref().unwrap().ctl.mode(),
        RestoreMode::FullDisk
    );
}

/// The file picker must accept a raw device path.
///
/// `PickKind::File` gated on `is_file()`, which is false for a block device,
/// so every picker in the TUI - Commander's image open included - refused
/// `/dev/sda` with "No such file". That single line was what stopped
/// Commander from opening a raw disk partition at all.
#[test]
fn the_file_picker_accepts_a_device_and_still_rejects_a_directory() {
    let dir = tempfile::tempdir().expect("tempdir");
    let file = dir.path().join("img.bin");
    std::fs::write(&file, b"x").unwrap();

    let mut p = FilePicker::new(PickKind::File, "Open");
    assert!(
        p.validate(file.clone()).is_some(),
        "a regular file must still be accepted"
    );

    // A directory is the wrong kind and must stay rejected, with a message
    // that says so rather than claiming the path is absent.
    let mut p = FilePicker::new(PickKind::File, "Open");
    assert!(p.validate(dir.path().to_path_buf()).is_none());
    let err = p.error.clone().unwrap_or_default();
    assert!(
        err.contains("Not a file"),
        "an existing directory should report the wrong kind, got: {err}"
    );

    // Character devices exist on every platform this runs on and are, like
    // block devices, neither file nor directory - the exact shape that used
    // to be rejected.
    let devnull = std::path::PathBuf::from("/dev/null");
    if devnull.exists() {
        let mut p = FilePicker::new(PickKind::File, "Open");
        assert!(
            p.validate(devnull).is_some(),
            "a device node must be accepted: {:?}",
            p.error
        );
    }
}

/// Esc from the merged view goes straight back to the disk list - one level,
/// since there is no longer an intermediate pane to unwind through.
/// A task keeps the screen live, applies its result in `tick`, and reports a panic instead of hanging.
#[test]
fn a_task_lands_in_tick_and_a_panicking_one_reports_its_failure() {
    let wait = |app: &mut App| {
        app.task.wait();
        app.poll_task();
    };
    let mut app = App::new_on(DEFAULT_TAB);
    app.start_task("Counting", |_| {
        Ok(Box::new(|app: &mut App| app.status = Some("counted".into())) as TaskDone)
    });
    assert!(app.task.is_active());
    app.start_task("Second", |_| Ok(Box::new(|_: &mut App| {}) as TaskDone));
    wait(&mut app);
    assert_eq!(app.status.as_deref(), Some("counted"));
    assert!(!app.task.is_active());

    app.start_task("Exploding", |_| -> anyhow::Result<TaskDone> {
        panic!("boom")
    });
    wait(&mut app);
    let status = app.status.clone().unwrap_or_default();
    assert!(status.starts_with("Exploding failed:"), "{status}");
    assert!(status.contains("boom"), "{status}");
}

#[test]
fn esc_from_the_partition_view_returns_to_the_disk_list() {
    let dir = tempfile::tempdir().expect("tempdir");
    let img = mbr_with_ext(dir.path());
    let size = std::fs::metadata(&img).unwrap().len();

    let mut app = App::new_on(DEFAULT_TAB);
    app.set_test_devices(vec![fake_disk(&img, size)]);
    app.activate();
    inspect_settle(&mut app);
    assert!(!app.inspect_list_active());

    ikey(&mut app, KeyCode::Esc);
    assert!(
        !app.inspect.as_ref().unwrap().ctl.has_source(),
        "Esc should close the source"
    );
    assert!(
        app.inspect_list_active(),
        "and land back on the selectable disk list"
    );
    assert!(!app.should_quit, "Esc must not quit from one level in");
}

/// A raw device path is neither a file nor a directory, so the picker's
/// `is_file()` test sent every one of them to "No such file or directory" -
/// a flat denial for something plainly present.
#[test]
fn opening_a_path_that_is_not_a_regular_file_does_not_claim_it_is_missing() {
    let mut app = App::new_on(DEFAULT_TAB);
    // A directory that is not a backup folder stands in for the shape of the
    // bug without needing a real device: it exists, so whatever the status
    // says, it must not be "No such file or directory".
    let dir = tempfile::tempdir().expect("tempdir");
    app.open_target(dir.path().to_path_buf());
    inspect_settle(&mut app);
    let status = app.status.clone().unwrap_or_default();
    assert!(
        !status.contains("No such file or directory"),
        "an existing path must not be reported as missing: {status}"
    );
}

/// An Inspect open is recorded through the app controller, and `o` offers it next time.
#[test]
fn an_image_open_is_remembered_through_the_app_controller() {
    let mut app = App::headless_on(tab_index(TabId::Inspect));
    let dir = tempfile::tempdir().unwrap();
    let path = crate::controller::commander::blank_fat_image(dir.path());
    let shown = vec![path.display().to_string()];
    app.open_target(path);
    assert_eq!(app.shell.recent(RecentMode::Inspect), shown);
    inspect_settle(&mut app);
    ikey(&mut app, KeyCode::Esc);
    app.on_key_inner(crossterm::event::KeyEvent::new(
        KeyCode::Char('o'),
        KeyModifiers::NONE,
    ));
    let picker = app.open_picker.as_ref().expect("o opens the picker");
    assert_eq!(picker.recent, shown);
}

/// `parse_partitions` must report an unreadable target rather than return an
/// empty list, which the image view rendered as a disk with no partitions -
/// indistinguishable from a genuinely empty one.
#[test]
fn parse_partitions_reports_an_unreadable_target() {
    let missing = std::path::Path::new("/nonexistent/rb-tui-test/disk.img");
    assert!(
        parse_partitions(missing, 0).is_err(),
        "an unreadable path must surface its error"
    );
}

fn ikey(app: &mut App, code: KeyCode) {
    app.on_key(crossterm::event::KeyEvent::new(code, KeyModifiers::NONE));
}

fn ikeys(app: &mut App, text: &str) {
    for c in text.chars() {
        ikey(app, KeyCode::Char(c));
    }
}

/// Tick until the Inspect screen's jobs and the app's task have ended.
fn inspect_settle(app: &mut App) {
    let start = std::time::Instant::now();
    loop {
        app.tick();
        let busy = app.inspect.as_ref().is_some_and(|s| s.busy()) || app.task.is_active();
        if !busy {
            app.tick();
            return;
        }
        assert!(
            start.elapsed() < Duration::from_secs(120),
            "the Inspect jobs never ended"
        );
        std::thread::sleep(Duration::from_millis(5));
    }
}

/// The Inspect screen on `path`, opened through `o` and the picker.
fn inspect_on(path: &std::path::Path) -> App {
    let mut app = App::headless_on(tab_index(TabId::Inspect));
    ikey(&mut app, KeyCode::Char('o'));
    ikeys(&mut app, path.display().to_string().as_str());
    ikey(&mut app, KeyCode::Enter);
    inspect_settle(&mut app);
    assert!(app.inspect.as_ref().unwrap().source_open());
    app
}

fn inspect_note(app: &App) -> String {
    app.inspect
        .as_ref()
        .unwrap()
        .note
        .clone()
        .unwrap_or_default()
}

/// The grid: Calc min on a volume that needs a walk, Check with its results window, and
/// Browse handing the partition to the Explorer.
#[test]
fn the_inspect_grid_calcs_min_checks_and_browses() {
    use crate::controller::inspect::MinCell;
    let dir = tempfile::tempdir().expect("tempdir");
    let img = mbr_with_ext(dir.path());
    let mut app = inspect_on(&img);
    let part = app.inspect.as_ref().unwrap().ctl.partitions()[0].clone();
    assert_eq!(
        app.inspect.as_ref().unwrap().ctl.min_cell(&part),
        MinCell::CanCalc
    );
    let text = backup_screen(&app);
    assert!(text.contains("m=Calc min"), "{text}");
    ikey(&mut app, KeyCode::Char('m'));
    inspect_settle(&mut app);
    let min = app.inspect.as_ref().unwrap().ctl.min_cell(&part);
    assert!(matches!(min, MinCell::Size(_)), "{min:?}");
    ikey(&mut app, KeyCode::Enter);
    inspect_settle(&mut app);
    assert!(app.explorer.is_some(), "Enter opens the Explorer");
    app.explorer = None;

    let fat = tempfile::tempdir().expect("tempdir");
    let vol = crate::controller::commander::blank_fat_image(fat.path());
    let mut app = inspect_on(&vol);
    ikey(&mut app, KeyCode::Char('c'));
    inspect_settle(&mut app);
    let s = app.inspect.as_ref().unwrap();
    assert!(s.ctl.fsck_view().is_some_and(|v| v.result.is_clean()));
    assert_eq!(app.key_context().0, "Inspect - window");
    let text = backup_screen(&app);
    assert!(text.contains("Filesystem is clean."), "{text}");
    ikey(&mut app, KeyCode::Esc);
    assert!(app.inspect.as_ref().unwrap().ctl.fsck_view().is_none());
    assert_eq!(app.key_context().0, "Inspect - partitions");
}

/// Export writes a raw whole-disk copy; its Physical Disk Export opens the shared writer
/// window, which wraps the superfloppy in a table and writes an image file.
#[test]
fn the_inspect_export_window_exports_and_hands_over_to_the_writer() {
    use crate::controller::inspect::ExportFormat;
    let dir = tempfile::tempdir().expect("tempdir");
    let img = crate::controller::commander::blank_fat_image(dir.path());
    let bytes = std::fs::read(&img).unwrap();
    let mut app = inspect_on(&img);
    ikey(&mut app, KeyCode::Char('e'));
    assert_eq!(app.key_context().0, "Inspect - export");
    while app.inspect.as_ref().unwrap().ctl.export_settings().format != ExportFormat::Raw {
        ikey(&mut app, KeyCode::Right);
    }
    let text = backup_screen(&app);
    assert!(text.contains("Export Disk Image"), "{text}");
    ikey(&mut app, KeyCode::Char('s'));
    assert!(app.inspect.as_ref().unwrap().picker_open());
    for _ in 0..400 {
        ikey(&mut app, KeyCode::Backspace);
    }
    let out = dir.path().join("whole.img");
    ikeys(&mut app, out.display().to_string().as_str());
    ikey(&mut app, KeyCode::Enter);
    inspect_settle(&mut app);
    assert_eq!(std::fs::read(&out).unwrap(), bytes);

    ikey(&mut app, KeyCode::Char('e'));
    while app.inspect.as_ref().unwrap().esel != inspect::ERow::Physical {
        ikey(&mut app, KeyCode::Down);
    }
    ikey(&mut app, KeyCode::Enter);
    inspect_settle(&mut app);
    assert!(app.inspect.as_ref().unwrap().writer.is_open());
    assert_eq!(app.key_context().0, "Inspect - Physical Disk Export");
    ikey(&mut app, KeyCode::Down);
    let wrapped = dir.path().join("wrapped.img");
    ikeys(&mut app, wrapped.display().to_string().as_str());
    ikey(&mut app, KeyCode::Enter);
    ikey(&mut app, KeyCode::Down);
    ikey(&mut app, KeyCode::Char('w'));
    let s = app.inspect.as_ref().unwrap();
    assert!(
        matches!(s.ask, Some(ask::Ask::Confirm(..))),
        "{:?} {:?} {:?}",
        s.writer.error(),
        s.writer.target_image(),
        s.log
    );
    // A frame passes while the question is up; it must not close the writer (LTS-002).
    app.tick();
    ikey(&mut app, KeyCode::Char('y'));
    inspect_settle(&mut app);
    let note = inspect_note(&app);
    assert!(note.starts_with("Wrote "), "{note}");
    assert!(!app.inspect.as_ref().unwrap().writer.is_open());
    let d = std::fs::read(&wrapped).unwrap();
    assert_eq!(&d[510..512], &[0x55, 0xAA]);
    assert!(d.len() > bytes.len());
}

/// Expand Image grows the file; tools that do not apply say so instead of acting.
#[test]
fn the_inspect_tools_expand_the_image_and_refuse_what_does_not_apply() {
    let dir = tempfile::tempdir().expect("tempdir");
    // FAT16, so the grow stays inside what its clusters reach.
    let img = dir.path().join("vol.img");
    std::fs::write(
        &img,
        crate::controller::test_fixtures::blank_fat(16 << 20, Some("T")),
    )
    .unwrap();
    let before = std::fs::metadata(&img).unwrap().len();
    let mut app = inspect_on(&img);
    // Expand Image opens Resize Image: the bare volume grows with its disk, as a copy.
    ikey(&mut app, KeyCode::Char('x'));
    wizard_settle(&mut app);
    let text = backup_screen(&app);
    assert!(text.contains("Resize Image"), "{text}");
    for _ in 0..4 {
        ikey(&mut app, KeyCode::Backspace);
    }
    ikeys(&mut app, "20M");
    for _ in 0..3 {
        ikey(&mut app, KeyCode::Char('n'));
        wizard_settle(&mut app);
    }
    ikey(&mut app, KeyCode::Char('n'));
    wizard_settle(&mut app);
    let w = &app.inspect.as_ref().unwrap().wizard;
    assert_eq!(w.outcome(), Some(&Ok(())), "{:?}", w.steps());
    let copy = w.output().expect("a copy");
    assert_eq!(std::fs::metadata(&copy).unwrap().len(), 20 * 1024 * 1024);
    assert_eq!(std::fs::metadata(&img).unwrap().len(), before);
    ikey(&mut app, KeyCode::Esc);
    for k in ['B', 'w', 'i', 'u'] {
        ikey(&mut app, KeyCode::Char(k));
        assert!(inspect_note(&app).contains("does not apply"), "{k}");
    }
    ikey(&mut app, KeyCode::Char('d'));
    assert!(inspect_note(&app).contains("Human68k"));
}

/// A backup folder opens through the controller, its summary shown and a partition browsable.
#[test]
fn the_inspect_screen_opens_a_backup_folder_and_browses_it() {
    let dir = tempfile::tempdir().expect("tempdir");
    let (folder, _) = restore_fixture(dir.path());
    let mut app = inspect_on(&folder);
    let s = app.inspect.as_ref().unwrap();
    assert!(s.ctl.backup_folder().is_some());
    assert_eq!(s.ctl.partitions().len(), 1);
    let text = backup_screen(&app);
    assert!(text.contains("Backup of:"), "{text}");
    ikey(&mut app, KeyCode::Enter);
    inspect_settle(&mut app);
    assert!(app.explorer.is_some());
}

#[test]
fn osc52_payloads_are_base64_and_capped() {
    assert_eq!(base64(b""), "");
    assert_eq!(base64(b"f"), "Zg==");
    assert_eq!(base64(b"fo"), "Zm8=");
    assert_eq!(base64(b"foo"), "Zm9v");
    assert_eq!(base64(b"hello world"), "aGVsbG8gd29ybGQ=");
    assert!(osc52_copy("short"));
    assert!(!osc52_copy(&"x".repeat(OSC52_MAX + 1)));
}

/// A backup opened on Inspect is shared with Restore, and closing it on Restore closes both.
#[test]
fn restore_and_inspect_share_the_backup_folder() {
    let dir = tempfile::tempdir().expect("tempdir");
    let (folder, _) = restore_fixture(dir.path());
    let mut app = inspect_on(&folder);
    let opened = app
        .inspect
        .as_ref()
        .unwrap()
        .ctl
        .backup_folder()
        .map(|p| p.to_path_buf());
    assert_eq!(app.shell.shared_backup(), opened.as_deref());
    let line = app.shell_line().expect("the shell line names the backup").0;
    assert!(line.starts_with("Backup: "), "{line}");
    app.restore
        .as_mut()
        .expect("Restore got it")
        .ctl
        .wait_idle();
    app.tick();
    let r = app.restore.as_ref().unwrap();
    assert_eq!(r.ctl.backup_folder(), opened.as_deref());
    app.active = tab_index(TabId::Restore);
    app.on_tab_changed();
    restore_focus(&mut app, restore::Field::Backup);
    assert!(app.handle_restore_key(KeyCode::Char('c')));
    app.tick();
    assert!(app.shell.shared_backup().is_none());
    assert!(app.inspect.as_ref().unwrap().ctl.backup_folder().is_none());
    assert!(!app.restore.as_ref().unwrap().ctl.has_backup());
    // Opened on Restore, an empty Inspect adopts it when shown.
    assert!(app.handle_restore_key(KeyCode::Char('o')));
    restore_keys(&mut app, folder.display().to_string().as_str());
    app.handle_restore_key(KeyCode::Enter);
    restore_settle(&mut app);
    assert!(app.shell.shared_backup().is_some());
    app.active = tab_index(TabId::Inspect);
    app.on_tab_changed();
    inspect_settle(&mut app);
    let s = app.inspect.as_ref().unwrap();
    assert_eq!(s.ctl.backup_folder(), app.shell.shared_backup());
}

/// Without `tui-update` there is no banner; with it the shell's announced release shows.
#[test]
fn the_update_banner_follows_the_shell_and_f12_hides_it() {
    let mut app = App::headless_on(tab_index(TabId::Settings));
    assert!(app.update_banner().is_none());
    #[cfg(feature = "tui-update")]
    {
        app.shell
            .set_update_info(crate::controller::app::UpdateInfo {
                current_version: "1.0.0".into(),
                latest_version: "2.0.0".into(),
                releases_url: String::new(),
                is_outdated: true,
                asset_url: None,
                cli_asset_url: None,
            });
        let line = app.shell_line().unwrap().0;
        assert!(
            line.contains("2.0.0") && line.contains("update --apply"),
            "{line}"
        );
        ikey(&mut app, KeyCode::F(12));
        assert!(app.update_banner().is_none());
    }
    ikey(&mut app, KeyCode::F(12));
    assert!(!app.show_help && !app.should_quit);
}

fn explorer_settle(app: &mut App) {
    let start = std::time::Instant::now();
    loop {
        app.tick();
        if !app.explorer.as_ref().is_some_and(|e| e.is_working()) {
            app.tick();
            return;
        }
        assert!(
            start.elapsed() < Duration::from_secs(120),
            "a job never ended"
        );
        std::thread::sleep(Duration::from_millis(5));
    }
}

fn explorer_names(app: &App) -> Vec<String> {
    let ex = app.explorer.as_ref().expect("the Explorer is open");
    let pane = ex.ctl.pane(crate::controller::commander::Side::Left);
    pane.rows().iter().map(|r| r.name.clone()).collect()
}

/// A zstd backup partition: read-only until Ctrl+W, a new folder written to the copy, and
/// the close question's Apply recompresses it, so the next browse lists the folder.
#[test]
fn the_explorer_edits_a_zstd_backup_partition_in_edit_mode() {
    let ctrl = |c: char| crossterm::event::KeyEvent::new(KeyCode::Char(c), KeyModifiers::CONTROL);
    let dir = tempfile::tempdir().expect("tempdir");
    let (folder, _) = restore_fixture(dir.path());
    let mut app = inspect_on(&folder);
    ikey(&mut app, KeyCode::Enter);
    inspect_settle(&mut app);
    explorer_settle(&mut app);
    let ex = app.explorer.as_ref().expect("browsing");
    assert!(ex.edits_through_modes());
    assert!(ex.explorer_title().contains("Ctrl+W Edit Mode"));
    assert!(ex
        .ctl
        .pane(crate::controller::commander::Side::Left)
        .is_read_only());
    app.on_key(ctrl('w'));
    explorer_settle(&mut app);
    assert!(app.explorer.as_ref().unwrap().ctl.edit_mode());
    app.on_key(ctrl('n'));
    ikeys(&mut app, "EDITED");
    ikey(&mut app, KeyCode::Enter);
    explorer_settle(&mut app);
    assert!(explorer_names(&app).contains(&"EDITED".to_string()));
    assert!(app.explorer.as_ref().unwrap().has_unsaved_mode_edits());
    // q asks through the same question instead of quitting.
    ikey(&mut app, KeyCode::Char('q'));
    assert!(!app.should_quit);
    assert!(app.explorer.as_ref().unwrap().ctl.unsaved_shown());
    ikey(&mut app, KeyCode::Esc);
    ikey(&mut app, KeyCode::Esc);
    assert!(app.explorer.as_ref().unwrap().ctl.unsaved_shown());
    ikey(&mut app, KeyCode::Char('a'));
    explorer_settle(&mut app);
    assert!(app.explorer.is_none(), "saved, then closed");
    ikey(&mut app, KeyCode::Enter);
    inspect_settle(&mut app);
    explorer_settle(&mut app);
    assert!(explorer_names(&app).contains(&"EDITED".to_string()));
}

/// A disk the controller cannot open falls back to the plain read, which reports why.
#[test]
fn a_disk_that_cannot_be_opened_falls_back_to_the_plain_read() {
    let mut app = App::headless_on(tab_index(TabId::Inspect));
    let missing = std::path::Path::new("/nonexistent/rb-tui-test/disk");
    app.set_test_devices(vec![fake_disk(missing, 1 << 20)]);
    ikey(&mut app, KeyCode::Enter);
    inspect_settle(&mut app);
    let s = app.inspect.as_ref().unwrap();
    assert!(s.ctl.last_error().is_some());
    assert!(s.plain.is_some());
    assert!(inspect_note(&app).contains("/nonexistent/rb-tui-test/disk"));
    let text = backup_screen(&app);
    assert!(text.contains("Error:"), "{text}");
    ikey(&mut app, KeyCode::Esc);
    assert!(app.inspect_list_active());
}

/// `R` asks for a daemon in a build with `remote`; without it the key does nothing.
#[test]
fn the_inspect_remote_window_asks_for_a_daemon_or_is_absent() {
    use crate::controller::inspect::InspectController;
    let mut app = App::headless_on(tab_index(TabId::Inspect));
    ikey(&mut app, KeyCode::Char('R'));
    let s = app.inspect.as_ref().unwrap();
    if InspectController::remote_available() {
        assert!(matches!(s.ask, Some(ask::Ask::Text { .. })));
        let text = backup_screen(&app);
        assert!(text.contains("Connect to remote"), "{text}");
        ikey(&mut app, KeyCode::Esc);
        assert!(app.inspect.as_ref().unwrap().ask.is_none());
        ikey(&mut app, KeyCode::Esc);
        assert!(app.inspect.as_ref().unwrap().window.is_none());
    } else {
        assert!(s.ask.is_none() && s.window.is_none());
    }
    assert!(app.inspect_list_active());
}

/// The grid and its windows draw in an 80x24 terminal.
#[test]
fn the_inspect_screen_and_windows_draw_in_a_small_terminal() {
    let dir = tempfile::tempdir().expect("tempdir");
    let img = mbr_with_ext(dir.path());
    let size = std::fs::metadata(&img).unwrap().len();
    let mut app = App::headless_on(tab_index(TabId::Inspect));
    app.set_test_devices(vec![fake_disk(&img, size)]);
    ikey(&mut app, KeyCode::Enter);
    inspect_settle(&mut app);
    let text = backup_screen(&app);
    assert!(
        text.contains("Partition table:") && text.contains("Layout:"),
        "{text}"
    );
    assert!(
        text.contains("Disk "),
        "the disk's facts head the screen: {text}"
    );
    eprintln!("{text}");
    ikey(&mut app, KeyCode::Char('e'));
    let text = backup_screen(&app);
    assert!(text.contains("Export Disk Image"), "{text}");
    eprintln!("{text}");
    ikey(&mut app, KeyCode::Esc);
    ikey(&mut app, KeyCode::Char('?'));
    let text = backup_screen(&app);
    assert!(text.contains("Calc min"), "{text}");
}

/// Move the table editor's cursor to `row` with the arrow keys.
fn table_cursor_to(app: &mut App, row: table_edit::TRow) {
    for _ in 0..64 {
        if app.inspect.as_ref().unwrap().twin.sel == row {
            return;
        }
        ikey(app, KeyCode::Up);
    }
    panic!("the editor has no row {row:?}");
}

/// Clear a picker's prefilled path and confirm `path`.
fn pick_path(app: &mut App, path: &std::path::Path) {
    assert!(app.inspect.as_ref().unwrap().picker_open());
    for _ in 0..400 {
        ikey(app, KeyCode::Backspace);
    }
    ikeys(app, path.display().to_string().as_str());
    ikey(app, KeyCode::Enter);
}

/// Add Partition fills the free gap; the type is typed and stepped through the catalog, a
/// delete is undone, and Validate + Apply write the table, which the grid reads again.
#[test]
fn the_inspect_table_editor_adds_a_partition_and_applies() {
    use table_edit::TRow;
    let dir = tempfile::tempdir().expect("tempdir");
    let img = crate::controller::test_fixtures::mbr_with_gap(dir.path());
    let mut app = inspect_on(&img);
    assert_eq!(app.inspect.as_ref().unwrap().ctl.partitions().len(), 1);
    ikey(&mut app, KeyCode::Char('a'));
    assert_eq!(app.key_context().0, "Inspect - partition table");
    let s = app.inspect.as_ref().unwrap();
    assert_eq!(s.twin.sel, TRow::Add);
    let v = s.ctl.table_editor().expect("the editor is open");
    assert!(!v.add_start.is_empty() && v.add_type == "83");
    ikey(&mut app, KeyCode::Enter);
    let view = |app: &App| app.inspect.as_ref().unwrap().ctl.table_editor().unwrap();
    assert_eq!(view(&app).rows.len(), 2);

    table_cursor_to(&mut app, TRow::Type(0));
    ikey(&mut app, KeyCode::Backspace);
    ikey(&mut app, KeyCode::Backspace);
    ikeys(&mut app, "0E");
    assert_eq!(view(&app).rows[0].type_text, "0E");
    ikey(&mut app, KeyCode::Right);
    let stepped = view(&app).rows[0].type_text.clone();
    assert_ne!(stepped, "0E", "Right steps through the catalog");
    ikey(&mut app, KeyCode::Left);
    assert_eq!(view(&app).rows[0].type_text, "0E");
    table_cursor_to(&mut app, TRow::Mode(0));
    ikey(&mut app, KeyCode::Char(' '));
    assert_ne!(
        view(&app).rows[0].size_mode,
        crate::controller::partition_edit::SizeMode::Original
    );
    while view(&app).rows[0].size_mode != crate::controller::partition_edit::SizeMode::Original {
        ikey(&mut app, KeyCode::Right);
    }
    table_cursor_to(&mut app, TRow::Part(1));
    ikey(&mut app, KeyCode::Delete);
    assert!(view(&app).rows[1].deleted);
    ikey(&mut app, KeyCode::Char('x'));
    assert!(!view(&app).rows[1].deleted);

    ikey(&mut app, KeyCode::Char('v'));
    let v = view(&app);
    assert!(v.errors.is_empty() && v.can_apply, "{:?}", v.errors);
    ikey(&mut app, KeyCode::Char('w'));
    let asked = &app.inspect.as_ref().unwrap().ask;
    assert!(
        matches!(asked, Some(ask::Ask::Confirm(..))),
        "Apply asks first"
    );
    ikey(&mut app, KeyCode::Char('y'));
    inspect_settle(&mut app);
    let s = app.inspect.as_ref().unwrap();
    assert_eq!(s.ctl.partitions().len(), 2, "{:?}", s.log);
    assert!(s
        .log
        .iter()
        .any(|l| l == "Partition table updated successfully."));
    let mbr = std::fs::read(&img).unwrap();
    assert_eq!(mbr[0x1BE + 4], 0x0E);
    assert_eq!(mbr[0x1CE + 4], 0x83);
    // The editor closes with the table it edited, or it would offer the same edits again.
    assert!(!app.inspect.as_ref().unwrap().dialog_open());
    assert_eq!(app.key_context().0, "Inspect - partitions");
}

/// Wait out the wizard's own jobs (probe, checks, plan, write).
fn wizard_settle(app: &mut App) {
    let start = std::time::Instant::now();
    loop {
        app.tick();
        let w = &app.inspect.as_ref().unwrap().wizard;
        // `sizing` too: Next on the Size page waits for it, and CI is slow enough to show it.
        if !(w.probing() || w.sizing() || w.checking() || w.planning() || w.is_running()) {
            app.tick();
            return;
        }
        assert!(
            start.elapsed() < Duration::from_secs(120),
            "the wizard never settled"
        );
        std::thread::sleep(Duration::from_millis(5));
    }
}

/// Expand Image (`x`) opens Resize Image; by keys: a bigger disk, partition 2 filling it, a copy.
#[test]
fn the_resize_image_wizard_grows_a_copy_by_keys() {
    use crate::controller::resize_image::{Page, PartMode};
    let dir = tempfile::tempdir().expect("tempdir");
    let img = crate::controller::test_fixtures::fat_disk(
        dir.path(),
        crate::controller::test_fixtures::TableKind::Mbr,
        64,
        &[16, 16],
    );
    let mut app = inspect_on(&img);
    ikey(&mut app, KeyCode::Char('x'));
    assert_eq!(app.key_context().0, "Inspect - resize image");
    wizard_settle(&mut app);
    for _ in 0..3 {
        ikey(&mut app, KeyCode::Backspace);
    }
    ikeys(&mut app, "96M");
    assert_eq!(app.inspect.as_ref().unwrap().wizard.disk_text(), "96M");
    // The new size is measured first; Next waits for that.
    wizard_settle(&mut app);
    ikey(&mut app, KeyCode::Char('n'));
    wizard_settle(&mut app);
    assert_eq!(app.inspect.as_ref().unwrap().wizard.page(), Page::Check);
    ikey(&mut app, KeyCode::Char('n'));
    assert_eq!(
        app.inspect.as_ref().unwrap().wizard.page(),
        Page::Partitions
    );
    while app.inspect.as_ref().unwrap().iwin.sel != resize_image::WRow::Mode(1) {
        ikey(&mut app, KeyCode::Down);
    }
    while app.inspect.as_ref().unwrap().wizard.rows()[1].mode != PartMode::Fill {
        ikey(&mut app, KeyCode::Right);
    }
    let text = backup_screen(&app);
    assert!(text.contains("Resize Image"), "{text}");
    ikey(&mut app, KeyCode::Char('n'));
    wizard_settle(&mut app);
    let w = &app.inspect.as_ref().unwrap().wizard;
    assert_eq!(w.page(), Page::Review, "{:?}", w.plan_error());
    ikey(&mut app, KeyCode::Char('n'));
    wizard_settle(&mut app);
    let w = &app.inspect.as_ref().unwrap().wizard;
    assert_eq!(w.page(), Page::Done);
    assert_eq!(w.outcome(), Some(&Ok(())));
    let out = dir.path().join("disk-resized.img");
    assert_eq!(std::fs::metadata(&out).unwrap().len(), 96 * 1024 * 1024);
    ikey(&mut app, KeyCode::Esc);
    assert!(!app.inspect.as_ref().unwrap().dialog_open());
}

/// Resize Partitions shrinks an EFS partition: Custom size typed, Preview, Apply, and the grid
/// is read again after the write.
#[test]
fn the_inspect_resize_window_previews_and_shrinks_a_partition() {
    use crate::controller::partition_edit::SizeMode;
    let dir = tempfile::tempdir().expect("tempdir");
    let img = crate::controller::test_fixtures::sgi_efs_disk(dir.path());
    let mut app = inspect_on(&img);
    // A shrink needs the measured minimum, so Calc Min runs on the EFS partition first.
    let efs_part = app
        .inspect
        .as_ref()
        .unwrap()
        .ctl
        .partitions()
        .iter()
        .find(|p| p.type_name.contains("EFS"))
        .map(|p| p.index)
        .expect("an EFS partition");
    crate::controller::Controller::apply(
        &mut app.inspect.as_mut().unwrap().ctl,
        crate::controller::inspect::InspectAction::CalcMin(efs_part),
    );
    inspect_settle(&mut app);
    ikey(&mut app, KeyCode::Char('s'));
    assert_eq!(app.key_context().0, "Inspect - resize");
    let s = app.inspect.as_ref().unwrap();
    assert!(s.resize.is_open() && !s.resize.is_device());
    let efs = s
        .resize
        .rows()
        .iter()
        .position(|r| r.type_name.contains("EFS"))
        .expect("an EFS row");
    while app.inspect.as_ref().unwrap().rwin.sel != resize::RRow::Mode(efs) {
        ikey(&mut app, KeyCode::Down);
    }
    while app.inspect.as_ref().unwrap().resize.rows()[efs].mode != SizeMode::Custom {
        ikey(&mut app, KeyCode::Right);
    }
    ikey(&mut app, KeyCode::Down);
    assert_eq!(
        app.inspect.as_ref().unwrap().rwin.sel,
        resize::RRow::Size(efs)
    );
    for _ in 0..12 {
        ikey(&mut app, KeyCode::Backspace);
    }
    ikeys(&mut app, "32");
    ikey(&mut app, KeyCode::Char('w'));
    assert!(
        !app.inspect.as_ref().unwrap().resize.is_running(),
        "Apply waits for Preview"
    );
    ikey(&mut app, KeyCode::Char('p'));
    let s = app.inspect.as_ref().unwrap();
    assert!(
        s.resize.preview().is_some() && s.resize.can_apply(),
        "{:?}",
        s.resize.plan_error()
    );
    let text = backup_screen(&app);
    assert!(text.contains("Resize Partitions"), "{text}");
    ikey(&mut app, KeyCode::Char('w'));
    let asked = &app.inspect.as_ref().unwrap().ask;
    assert!(
        matches!(asked, Some(ask::Ask::Confirm(..))),
        "Apply asks first"
    );
    ikey(&mut app, KeyCode::Char('y'));
    inspect_settle(&mut app);
    let s = app.inspect.as_ref().unwrap();
    assert!(
        s.log
            .iter()
            .any(|l| l.starts_with("Partition resize completed successfully")),
        "{:?}",
        s.log
    );
    assert_eq!(std::fs::metadata(&img).unwrap().len() >> 20, 34);
    let part = s
        .ctl
        .partitions()
        .iter()
        .find(|p| p.type_name.contains("EFS"))
        .expect("the EFS row after the re-read");
    assert_eq!(part.size_bytes, 32 << 20);
    ikey(&mut app, KeyCode::Esc);
    assert!(!app.inspect.as_ref().unwrap().resize.is_open());
}

/// Resize Alto Disk and Expand HFS Volume from their keys through their windows, and `f`
/// hands the image to the Convert tab.
#[test]
fn the_inspect_dialogs_resize_alto_expand_hfs_and_hand_off_to_convert() {
    use crate::controller::alto_resize::AltoTarget;
    let dir = tempfile::tempdir().expect("tempdir");
    let fx = crate::controller::test_fixtures::alto_pack(dir.path());
    let mut app = inspect_on(&fx);
    ikey(&mut app, KeyCode::Char('A'));
    inspect_settle(&mut app);
    assert_eq!(app.key_context().0, "Inspect - resize Alto");
    let s = app.inspect.as_ref().unwrap();
    assert!(s.alto.summary_line().is_some() && s.alto.can_save());
    while app.inspect.as_ref().unwrap().alto.target() != AltoTarget::Diablo44 {
        ikey(&mut app, KeyCode::Right);
    }
    ikey(&mut app, KeyCode::Enter);
    ikey(&mut app, KeyCode::Enter);
    let out = dir.path().join("big.pdi");
    pick_path(&mut app, &out);
    inspect_settle(&mut app);
    let s = app.inspect.as_ref().unwrap();
    assert!(
        matches!(s.alto.result(), Some(Ok(_))),
        "{:?}",
        s.alto.result()
    );
    assert!(std::fs::metadata(&out).unwrap().len() > std::fs::metadata(&fx).unwrap().len());
    ikey(&mut app, KeyCode::Esc);
    assert!(!app.inspect.as_ref().unwrap().alto.is_open());

    let hfv = crate::controller::test_fixtures::hfs_volume(dir.path());
    let mut app = inspect_on(&hfv);
    ikey(&mut app, KeyCode::Char('H'));
    inspect_settle(&mut app);
    assert_eq!(app.key_context().0, "Inspect - expand HFS");
    let s = app.inspect.as_ref().unwrap();
    assert!(s.hfs.flat_hfv() && s.hfs.size_mib() == 4);
    ikey(&mut app, KeyCode::Down);
    ikey(&mut app, KeyCode::Down);
    ikeys(&mut app, "8");
    ikey(&mut app, KeyCode::Enter);
    assert_eq!(app.inspect.as_ref().unwrap().hfs.size_mib(), 8);
    ikey(&mut app, KeyCode::Enter);
    let big = dir.path().join("big.hfv");
    pick_path(&mut app, &big);
    assert_eq!(
        app.inspect.as_ref().unwrap().hfs.output(),
        Some(big.as_path())
    );
    ikey(&mut app, KeyCode::Char('s'));
    inspect_settle(&mut app);
    let s = app.inspect.as_ref().unwrap();
    assert_eq!(s.hfs.outcome(), Some(&Ok(())), "{:?}", s.hfs.lines());
    let len = std::fs::metadata(&big).unwrap().len();
    assert!(len > 7 << 20 && len <= 8 << 20, "{len}");
    ikey(&mut app, KeyCode::Esc);
    assert!(!app.inspect.as_ref().unwrap().hfs.is_open());

    // `f` hands the image to the Convert tab.
    let xdf = crate::controller::test_fixtures::blank_xdf(dir.path());
    let mut app = inspect_on(&xdf);
    ikey(&mut app, KeyCode::Char('f'));
    assert!(app.current() == TabId::Convert);
    let c = app.convert.as_ref().expect("the Convert screen");
    assert_eq!(c.ctl.source(), Some(xdf.as_path()));
}

/// The new keys refuse a source they do not apply to, and the dialogs draw in 80x24.
#[test]
fn the_inspect_dialogs_refuse_what_does_not_apply_and_draw_in_a_small_terminal() {
    let dir = tempfile::tempdir().expect("tempdir");
    let img = crate::controller::commander::blank_fat_image(dir.path());
    let mut app = inspect_on(&img);
    for k in ['t', 'a', 's'] {
        ikey(&mut app, KeyCode::Char(k));
        assert!(inspect_note(&app).contains("does not apply"), "{k}");
    }
    ikey(&mut app, KeyCode::Char('H'));
    assert!(inspect_note(&app).contains("classic HFS"));
    ikey(&mut app, KeyCode::Char('A'));
    assert!(inspect_note(&app).contains("Alto"));
    assert!(!app.inspect.as_ref().unwrap().dialog_open());

    let gap = crate::controller::test_fixtures::mbr_with_gap(dir.path());
    let mut app = inspect_on(&gap);
    let text = backup_screen(&app);
    assert!(
        text.contains("t edit table") || text.contains("Tools:"),
        "{text}"
    );
    ikey(&mut app, KeyCode::Char('t'));
    let text = backup_screen(&app);
    assert!(text.contains("Edit Partition Table"), "{text}");
    ikey(&mut app, KeyCode::Char('?'));
    let text = backup_screen(&app);
    assert!(text.contains("Validate"), "{text}");
    ikey(&mut app, KeyCode::Esc);
    ikey(&mut app, KeyCode::Esc);
    ikey(&mut app, KeyCode::Char('s'));
    let text = backup_screen(&app);
    assert!(
        text.contains("Resize Partitions") && text.contains("Preview"),
        "{text}"
    );
    ikey(&mut app, KeyCode::Esc);
    assert!(!app.inspect.as_ref().unwrap().dialog_open());
}

/// LTU-012: New Disk holds no wizard; each entry opens Build Disk on its kind, past step one.
#[test]
fn new_disk_entries_open_build_disk_on_their_kind() {
    use crate::controller::build_disk::DiskKind;
    for (downs, kind) in [(0, DiskKind::Preset), (1, DiskKind::Cd)] {
        let mut app = App::headless_on(tab_index(TabId::NewDisk));
        for _ in 0..downs {
            app.on_key_inner(crossterm::event::KeyEvent::new(
                KeyCode::Down,
                KeyModifiers::NONE,
            ));
        }
        app.on_key_inner(crossterm::event::KeyEvent::new(
            KeyCode::Enter,
            KeyModifiers::NONE,
        ));
        assert!(app.current() == TabId::Build);
        let b = app.build_disk.as_ref().expect("Build Disk opened");
        assert_eq!(b.ctl.kind(), kind);
        assert_ne!(b.ctl.step(), b.ctl.steps()[0], "past the first step");
    }
    // Left on its last step, Build Disk starts over rather than building what that step held.
    use crate::controller::build_disk::{BuildDiskAction, Step};
    let mut app = App::headless_on(tab_index(TabId::NewDisk));
    app.open_build_disk(DiskKind::Partitioned);
    let dir = tempfile::tempdir().unwrap();
    let b = app.build_disk.as_mut().unwrap();
    b.act(BuildDiskAction::Picked {
        purpose: crate::controller::build_disk::purpose::OUTPUT_IMAGE,
        path: Some(dir.path().join("out.img")),
    });
    while b.ctl.step() != Step::Review && b.ctl.next_blocked().is_none() {
        b.act(BuildDiskAction::Next);
    }
    assert_eq!(b.ctl.step(), Step::Review, "{:?}", b.ctl.next_blocked());
    app.active = tab_index(TabId::NewDisk);
    app.on_key_inner(crossterm::event::KeyEvent::new(
        KeyCode::Enter,
        KeyModifiers::NONE,
    ));
    let b = app.build_disk.as_ref().unwrap();
    assert!(!b.ctl.is_running(), "no build started");
    assert_eq!(b.ctl.kind(), DiskKind::Preset);
    assert_ne!(b.ctl.step(), Step::Review);
}

fn tab_index(tab: TabId) -> usize {
    TABS.iter().position(|(t, _)| *t == tab).unwrap()
}

/// `r` refreshes the device list through the app shell's job and reports the count.
#[test]
fn r_refreshes_the_device_list_in_the_shell_job() {
    let mut app = App::new_on(tab_index(TabId::Inspect));
    app.on_key_inner(crossterm::event::KeyEvent::new(
        KeyCode::Char('r'),
        KeyModifiers::NONE,
    ));
    assert!(app.devices_loaded);
    assert_eq!(app.status.as_deref(), Some("Looking for devices..."));
    let start = std::time::Instant::now();
    while app.refreshing_devices && start.elapsed() < Duration::from_secs(60) {
        app.tick();
        std::thread::sleep(Duration::from_millis(5));
    }
    let status = app.status.clone().unwrap_or_default();
    let counted = status.starts_with("Refreshed: ") && status.ends_with("device(s) found");
    let none = status.starts_with("No disk devices") || status.contains("image files only");
    assert!(counted || none, "{status}");
}

#[test]
fn ctrl_c_waits_for_a_running_task_unless_pressed_twice() {
    let mut app = App::headless_on(0);
    app.start_task("Writing", |ctx| loop {
        ctx.check_cancel()?;
        std::thread::sleep(std::time::Duration::from_millis(2));
    });
    let ctrl_c = crossterm::event::KeyEvent::new(KeyCode::Char('c'), KeyModifiers::CONTROL);
    app.on_key(ctrl_c);
    assert!(!app.should_quit, "a running write keeps the app open");
    assert!(app.status.as_deref().unwrap_or("").contains("Ctrl-C again"));
    app.on_key(ctrl_c);
    assert!(app.should_quit, "a second press quits anyway");
    app.task.cancel();
}
