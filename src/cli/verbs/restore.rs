//! `rb-cli restore BACKUP_DIR TARGET` — restore a backup folder to a
//! target file or device. Thin headless front-end over
//! [`crate::restore::run_restore`].

use anyhow::{bail, Context, Result};
use clap::{Args, ValueEnum};
use std::path::PathBuf;
use std::sync::{Arc, Mutex};

use crate::cli::logging::log_stderr;
use crate::restore::{
    run_restore, RestoreAlignment, RestoreConfig, RestoreProgress, RestoreSizeChoice,
};

#[derive(Debug, Clone, Copy, ValueEnum)]
pub enum SizeMode {
    /// Use each partition's original size from the backup metadata.
    Original,
    /// Use the imaged minimum size from the backup metadata.
    Minimum,
    /// Grow the last partition to the end of the target; the others keep their original size.
    Fill,
}

#[derive(Debug, Clone, Copy, ValueEnum)]
pub enum AlignmentMode {
    /// Use the alignment recorded in the backup metadata.
    Original,
    /// Modern 1 MB / LBA 2048 alignment.
    Modern1mb,
}

#[derive(Debug, Args)]
pub struct RestoreArgs {
    /// Source backup folder (the directory containing `metadata.json`), a `.cbk`, or a disk
    /// image (`.img`, `.img.xz`, ...) restored as a backup of itself so `--size` can resize it.
    pub backup_dir: PathBuf,

    /// Target image file or block-device path.
    pub target: PathBuf,

    /// Target size in bytes (defaults to the original disk size from
    /// the backup metadata).
    #[arg(long = "target-size")]
    pub target_size: Option<u64>,

    /// Per-partition size policy: `original`, `minimum` or `fill`. Defaults to `original`, or
    /// `[restore] size` from the config file when set.
    #[arg(long, value_enum)]
    pub size: Option<SizeMode>,

    /// Partition alignment policy. Defaults to `original`, or
    /// `[restore] alignment` from the config file when set.
    #[arg(long, value_enum)]
    pub alignment: Option<AlignmentMode>,

    /// Treat `TARGET` as a block device (enables sector-aligned writes
    /// and the full device-write safety preflight in
    /// [`crate::cli::device_safety`]).
    #[arg(long)]
    pub device: bool,

    /// Confirm the destructive write: required for a device target and to
    /// replace an existing remote image file; a no-op for a local file.
    #[arg(long)]
    pub yes: bool,

    /// Replace an existing local image file at the target.
    #[arg(long)]
    pub overwrite: bool,

    /// Allow writing to the system boot disk (refused by default; only
    /// meaningful with `--device`).
    #[arg(long = "write-to-system-disk")]
    pub write_to_system_disk: bool,

    /// Write zeros to unused filesystem space.
    #[arg(long = "write-zeros-to-unused")]
    pub write_zeros_to_unused: bool,

    /// Leave out the bundled Mac driver a backup that lost its own would otherwise get.
    #[arg(long = "no-mac-driver")]
    pub no_mac_driver: bool,

    /// With a disk image source: delete Windows' swap and hibernation files (PAGEFILE.SYS,
    /// HIBERFIL.SYS, WIN386.SWP, ...) first, from a temporary copy, so `--size minimum` can shrink
    /// past them. Windows recreates them at boot; the image file itself is not changed.
    #[arg(long = "drop-swap-files")]
    pub drop_swap_files: bool,
}

/// Turn a `.cbk` or a disk image into a backup folder in a temp dir the caller keeps alive.
fn prepare_source(backup_dir: &mut PathBuf, drop_swap: bool) -> Result<Option<tempfile::TempDir>> {
    if !backup_dir.is_file() {
        return Ok(None);
    }
    let tmp = tempfile::TempDir::new().context("creating a temp folder for the restore source")?;
    if crate::rbformats::cbk::is_cbk(backup_dir) {
        // The resize-on-restore path consumes the native folder (cb_dos_network_and_state.md §2b).
        crate::rbformats::cbk::materialize_cbk_to_folder(backup_dir, tmp.path())
            .context("materializing .cbk container")?;
        log_stderr(format!(
            "rb-cli restore: materialized {} (.cbk) to a temp folder",
            backup_dir.display()
        ));
    } else if crate::model::image_backup::is_image_file(backup_dir) {
        crate::model::image_backup::virtualize(backup_dir, tmp.path(), &mut |m| log_stderr(m))
            .with_context(|| format!("reading {} as a restore source", backup_dir.display()))?;
        log_stderr(format!(
            "rb-cli restore: reading {} as a backup of itself",
            backup_dir.display()
        ));
        let swap = crate::model::image_backup::swap_files(tmp.path());
        if drop_swap && !swap.is_empty() {
            crate::model::image_backup::drop_swap_files(tmp.path(), &mut |m| log_stderr(m))
                .context("dropping the swap files")?;
        } else if !swap.is_empty() {
            let names: Vec<&str> = swap.iter().map(|s| s.name.as_str()).collect();
            log_stderr(format!(
                "rb-cli restore: {} would be rebuilt by Windows at boot; --drop-swap-files deletes \
                 them first so --size minimum can shrink past them",
                names.join(", ")
            ));
        }
    } else {
        return Ok(None);
    }
    *backup_dir = tmp.path().to_path_buf();
    Ok(Some(tmp))
}

pub fn run(args: RestoreArgs) -> Result<()> {
    let mut args = args;
    // Writing the image being read destroys it before it is copied (LWR-001, CWR-008).
    let into_source = if args.backup_dir.is_file() {
        crate::model::same_file(&args.target, &args.backup_dir)
    } else {
        let folder = args.backup_dir.canonicalize().ok();
        let target = args.target.canonicalize().ok();
        target.zip(folder).is_some_and(|(t, f)| t.starts_with(f))
    };
    if into_source {
        bail!(
            "{} is the backup being restored; choose another target",
            args.target.display()
        );
    }
    let _source_guard = prepare_source(&mut args.backup_dir, args.drop_swap_files)?;
    // Remote target (`rb://host[:port]/path`): restore over the block tier. The
    // local device-safety preflight below is for local device paths only; a
    // remote device is gated on the daemon side, so dispatch before it.
    #[cfg(feature = "remote")]
    if let Some(remote) = crate::remote::RemoteRef::parse(&args.target.to_string_lossy()) {
        return run_remote(args, remote);
    }
    crate::os::ensure_physical_allowed(&args.target)?;

    if device_target_needs_flag(&args.target, args.device) {
        bail!(
            "{} is a device path, but --device was not given, so it would be written \
             as if it were an image file — skipping the safety preflight, the unmount \
             and the write-protect check. Pass --device --yes to restore to it, or \
             give an image-file path.",
            args.target.display()
        );
    }
    if !args.device && args.target.is_file() && !args.overwrite {
        bail!(
            "{} already exists; pass --overwrite to replace it",
            args.target.display()
        );
    }
    if args.device && !args.yes {
        bail!(
            "--device target requires --yes (this will overwrite {}).",
            args.target.display()
        );
    }
    // A device target defaults to its real size, so a GPT's backup header lands at the true end
    let mut device_size = None;
    if args.device {
        let pre = crate::cli::device_safety::preflight(&args.target, args.write_to_system_disk)?;
        device_size = pre.device.as_ref().map(|d| d.size_bytes).filter(|&n| n > 0);
        crate::cli::device_safety::print_safety_summary(
            "restore",
            &args.backup_dir.display().to_string(),
            &args.target,
            args.target_size.or(device_size).unwrap_or(0),
            pre.device.as_ref(),
        );
    }

    let target_size = match args.target_size.or(device_size) {
        Some(n) => n,
        None => read_source_size_from_metadata(&args.backup_dir)?,
    };
    let alignment_choice = args
        .alignment
        .or_else(|| {
            crate::cli::logging::loaded_config()
                .and_then(|c| c.get("restore", "alignment"))
                .and_then(parse_alignment_mode)
        })
        .unwrap_or(AlignmentMode::Original);
    let alignment = match alignment_choice {
        AlignmentMode::Original => RestoreAlignment::Original,
        AlignmentMode::Modern1mb => RestoreAlignment::Modern1MB,
    };
    let partition_sizes = resolve_partition_sizes(args.size, &args.backup_dir)?;
    report_caveats(
        &args.backup_dir,
        &alignment,
        &partition_sizes,
        target_size,
        !args.no_mac_driver,
    )?;

    let config = RestoreConfig {
        backup_folder: args.backup_dir,
        target_path: args.target,
        target_is_device: args.device,
        target_size,
        alignment,
        // Phase D's batch + per-partition flag map lets the user vary the
        // choice per partition; `--size` is uniform across all of them.
        partition_sizes,
        write_zeros_to_unused: args.write_zeros_to_unused,
        install_mac_driver: !args.no_mac_driver,
    };

    let progress = Arc::new(Mutex::new(RestoreProgress::default()));
    let pump = spawn_progress_pump(progress.clone());
    let _status = crate::cli::status::watch({
        let p = Arc::clone(&progress);
        move || {
            let g = crate::model::worker::lock_status(&p);
            Some(crate::cli::status::Sample {
                step: g.operation.clone(),
                done: g.current_bytes,
                total: g.total_bytes,
                finished: g.finished,
            })
        }
    });

    log_stderr(format!(
        "rb-cli restore: {} -> {}",
        config.backup_folder.display(),
        config.target_path.display()
    ));

    let result = run_restore(config, progress);
    pump.finish();
    result.context("restore failed")
}

/// Restore a backup folder to a remote target (device or image file) over the
/// block tier. Materializes locally then pushes — see
/// [`crate::model::restore_remote`].
#[cfg(feature = "remote")]
fn run_remote(args: RestoreArgs, remote: crate::remote::RemoteRef) -> Result<()> {
    use crate::model::restore_remote::restore_to_remote;
    use crate::remote::RemoteConnection;

    if args.device && !args.yes {
        bail!(
            "--device target requires --yes (this will overwrite the remote device {}).",
            remote.path
        );
    }

    let conn = RemoteConnection::connect_shared(&remote.addr())
        .with_context(|| format!("connecting to {}", remote.addr()))?;
    // A remote device is sized from the daemon, so `fill` reaches its end and a GPT's backup
    // header lands there, as the local path and the GUI do (LWR-009, CWR-004).
    let device_size = match args.device && args.target_size.is_none() {
        true => remote_device_size(&conn, &remote.path)?,
        false => None,
    };
    let target_size = match args.target_size.or(device_size) {
        Some(n) => n,
        None => read_source_size_from_metadata(&args.backup_dir)?,
    };
    let alignment_choice = args
        .alignment
        .or_else(|| {
            crate::cli::logging::loaded_config()
                .and_then(|c| c.get("restore", "alignment"))
                .and_then(parse_alignment_mode)
        })
        .unwrap_or(AlignmentMode::Original);
    let alignment = match alignment_choice {
        AlignmentMode::Original => RestoreAlignment::Original,
        AlignmentMode::Modern1mb => RestoreAlignment::Modern1MB,
    };

    let partition_sizes = resolve_partition_sizes(args.size, &args.backup_dir)?;
    report_caveats(
        &args.backup_dir,
        &alignment,
        &partition_sizes,
        target_size,
        !args.no_mac_driver,
    )?;

    let config = RestoreConfig {
        backup_folder: args.backup_dir,
        // Overridden by restore_to_remote (a local staging image is used for the
        // materialize step before the push); set to a placeholder.
        target_path: PathBuf::new(),
        target_is_device: false,
        target_size,
        alignment,
        partition_sizes,
        write_zeros_to_unused: args.write_zeros_to_unused,
        install_mac_driver: !args.no_mac_driver,
    };

    let progress = Arc::new(Mutex::new(RestoreProgress::default()));
    let pump = spawn_progress_pump(progress.clone());
    let _status = crate::cli::status::watch({
        let p = Arc::clone(&progress);
        move || {
            let g = crate::model::worker::lock_status(&p);
            Some(crate::cli::status::Sample {
                step: g.operation.clone(),
                done: g.current_bytes,
                total: g.total_bytes,
                finished: g.finished,
            })
        }
    });

    log_stderr(format!(
        "rb-cli restore: {} -> rb://{}{} ({})",
        config.backup_folder.display(),
        remote.addr(),
        remote.path,
        if args.device { "device" } else { "image" },
    ));

    let result = restore_to_remote(
        config,
        conn,
        &remote.path,
        args.device,
        progress,
        None,
        // An existing remote image is replaced with --overwrite, as a local one is.
        args.yes || args.overwrite,
    );
    pump.finish();
    result.context("remote restore failed")
}

/// The size the daemon reports for its device at `path`; `None` when it does not list it.
#[cfg(feature = "remote")]
fn remote_device_size(
    conn: &std::sync::Arc<std::sync::Mutex<crate::remote::RemoteConnection>>,
    path: &str,
) -> Result<Option<u64>> {
    let mut c = conn
        .lock()
        .map_err(|_| anyhow::anyhow!("the remote connection is poisoned"))?;
    let devices = c.list_devices().context("listing the remote devices")?;
    Ok(devices
        .into_iter()
        .find(|d| d.path == path)
        .map(|d| d.size_bytes)
        .filter(|&n| n > 0))
}

/// Expand the uniform `--size` policy across every partition in the backup.
///
/// `RestoreConfig::partition_sizes` is per-partition, and an empty list already
/// means "original size for everything", so only `Minimum` needs entries.
///
/// Both restore paths used to hardcode this empty. The local path at least
/// resolved the flag first — into a variable named `_size_choice` that was then
/// dropped on the floor (the leading underscore is why no dead-code warning
/// ever pointed at it); the remote path never read `--size` at all. Either way
/// `--size minimum` parsed, validated against the config file, and then did
/// nothing. Note this also silently disabled resizing for the *default* backup
/// format: `run_restore` picks the single-file-CHD resize path over the plain
/// byte-copy only when some partition is non-Original, so an empty list sent
/// every CHD restore down the as-is branch.
fn resolve_partition_sizes(
    size: Option<SizeMode>,
    backup_dir: &std::path::Path,
) -> Result<Vec<crate::restore::RestorePartitionSize>> {
    let size_choice = size
        .or_else(|| {
            crate::cli::logging::loaded_config()
                .and_then(|c| c.get("restore", "size"))
                .and_then(parse_size_mode)
        })
        .unwrap_or(SizeMode::Original);
    Ok(match size_choice {
        SizeMode::Original => Vec::new(),
        SizeMode::Minimum => read_metadata(backup_dir)?
            .partitions
            .iter()
            .map(|pm| crate::restore::RestorePartitionSize {
                index: pm.index,
                size_choice: RestoreSizeChoice::Minimum,
            })
            .collect(),
        SizeMode::Fill => read_metadata(backup_dir)?
            .partitions
            .iter()
            .max_by_key(|pm| pm.start_lba)
            .map(|pm| crate::restore::RestorePartitionSize {
                index: pm.index,
                size_choice: RestoreSizeChoice::FillRemaining,
            })
            .into_iter()
            .collect(),
    })
}

/// Print what each volume asks of the machine reading it, and refuse what cannot be built.
fn report_caveats(
    backup_dir: &std::path::Path,
    alignment: &RestoreAlignment,
    sizes: &[crate::restore::RestorePartitionSize],
    target_size: u64,
    install_mac_driver: bool,
) -> Result<()> {
    use crate::model::fs_limits::CaveatLevel;
    use crate::model::restore_plan::{load_backup, plan_caveats};
    // A backup the planner cannot read skipped every Blocked caveat and restored anyway (LWR-015).
    let loaded = load_backup(backup_dir)
        .map_err(|e| anyhow::anyhow!("reading the backup to check the layout: {e}"))?;
    let caveats = plan_caveats(&loaded, alignment, sizes, target_size, install_mac_driver);
    for c in &caveats {
        log_stderr(format!("rb-cli restore: {}", c.line()));
    }
    match caveats
        .iter()
        .find(|c| c.caveat.level == CaveatLevel::Blocked)
    {
        Some(c) => bail!("{}", c.caveat.text),
        None => Ok(()),
    }
}

fn read_metadata(backup_dir: &std::path::Path) -> Result<crate::backup::metadata::BackupMetadata> {
    let meta_path = backup_dir.join("metadata.json");
    let text = std::fs::read_to_string(&meta_path)
        .with_context(|| format!("reading {}", meta_path.display()))?;
    serde_json::from_str(&text).with_context(|| format!("parsing {}", meta_path.display()))
}

fn read_source_size_from_metadata(backup_dir: &std::path::Path) -> Result<u64> {
    if !backup_dir.join("metadata.json").exists() {
        if let Some(cz) = dsk_clonezilla::metadata::resolve_clonezilla_folder(backup_dir) {
            return Ok(dsk_clonezilla::metadata::load(&cz)?.source_size_bytes);
        }
    }
    Ok(read_metadata(backup_dir)?.source_size_bytes)
}

fn spawn_progress_pump(progress: Arc<Mutex<RestoreProgress>>) -> crate::cli::status::LogPump {
    use std::time::Duration;
    crate::cli::status::LogPump::spawn(move |stop| {
        let mut last_op = String::new();
        let mut last_pct: i32 = -1;
        loop {
            let stopping = stop.wait(Duration::from_millis(200));
            let snapshot = match progress.lock() {
                Ok(mut p) => {
                    let drained: Vec<crate::restore::LogMessage> =
                        p.log_messages.drain(..).collect();
                    (
                        p.operation.clone(),
                        p.current_bytes,
                        p.total_bytes,
                        p.finished,
                        drained,
                    )
                }
                Err(_) => return,
            };
            let (op, cur, total, finished, logs) = snapshot;
            for log in logs {
                log_stderr(format!("[{:?}] {}", log.level, log.message));
            }
            if op != last_op {
                last_op = op.clone();
                last_pct = -1;
                if !op.is_empty() {
                    log_stderr(format!("status: {op}"));
                }
            }
            if total > 0 {
                let pct = ((cur as f64 / total as f64) * 100.0) as i32;
                if pct / 5 != last_pct / 5 {
                    log_stderr(format!(
                        "  progress: {:>3}% ({}/{})",
                        pct,
                        disk_core::display::format_size(cur),
                        disk_core::display::format_size(total),
                    ));
                    last_pct = pct;
                }
            }
            if finished || stopping {
                return;
            }
        }
    })
}

fn parse_size_mode(s: &str) -> Option<SizeMode> {
    match s.to_ascii_lowercase().as_str() {
        "original" => Some(SizeMode::Original),
        "minimum" => Some(SizeMode::Minimum),
        "fill" => Some(SizeMode::Fill),
        _ => None,
    }
}

fn parse_alignment_mode(s: &str) -> Option<AlignmentMode> {
    match s.to_ascii_lowercase().as_str() {
        "original" => Some(AlignmentMode::Original),
        "modern1mb" | "modern-1mb" => Some(AlignmentMode::Modern1mb),
        _ => None,
    }
}

/// Whether a restore target must be refused for want of `--device`.
///
/// Without the flag `run_restore` takes its image-file arm and create/truncates
/// the target, which on a device node skips the safety preflight, the unmount,
/// the disk claim and the write-protect bail while still writing (R-070).
fn device_target_needs_flag(target: &std::path::Path, device_flag: bool) -> bool {
    !device_flag && crate::cli::device_safety::looks_like_device_path(target)
}

#[cfg(test)]
mod tests {
    use super::*;
    use std::path::Path;

    #[test]
    fn a_device_target_without_the_flag_is_refused() {
        for p in [
            "/dev/disk4",
            "/dev/rdisk4",
            "/dev/sda",
            r"\\.\PhysicalDrive0",
        ] {
            assert!(
                device_target_needs_flag(Path::new(p), false),
                "{p} should need --device"
            );
        }
    }

    #[test]
    fn the_flag_and_ordinary_image_paths_are_allowed() {
        assert!(!device_target_needs_flag(Path::new("/dev/disk4"), true));
        assert!(!device_target_needs_flag(Path::new("/tmp/out.img"), false));
    }
}
