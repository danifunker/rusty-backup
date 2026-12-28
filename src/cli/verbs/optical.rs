//! `rb-cli optical <SUBCOMMAND>` — CD/DVD-focused verbs that mirror the
//! GUI's Optical tab. Thin CLI over the existing engine layer in
//! `src/optical/`.
//!
//! Subcommands:
//! - `drives` — list connected physical optical drives
//! - `rip` — rip a physical disc to ISO or BIN/CUE
//! - `convert` — re-encode an optical image (ISO ↔ BIN/CUE ↔ CHD)
//! - `browse` — list files on an optical image (ISO9660 / Joliet / HFS)
//! - `extract` — extract files from an optical image to a host folder
//! - `new` — create a blank CD-ROM disc image (`new sgi-efs`, `new mac-hfs`, `new next-ufs`,
//!   `new mac-hfsplus`)
//!
//! The GUI's interactive drive picker has no terminal equivalent; run
//! `rb-cli optical drives` to find a drive path, then pass it as
//! `--device PATH` to `rip`.

use anyhow::{bail, Context, Result};
use clap::{Args, Subcommand, ValueEnum};
use std::path::{Path, PathBuf};
use std::sync::{Arc, Mutex};
use std::time::Duration;

use serde::Serialize;
use sha2::{Digest, Sha256};

use crate::backup::LogMessage;
use crate::cli::logging::log_stderr;
use crate::cli::output::{emit_envelope, require_non_flat, Envelope, OutputFormat};
use crate::model::job::{Job, NoNotify, Status};

use crate::optical::{
    convert::ConvertProgress,
    rip::{OpticalTarget, RipProgress},
};
use crate::rbformats::chd_options::{ChdOptions, ChdProfile};
use disk_core::display::format_size;

#[derive(Debug, Subcommand)]
pub enum OpticalCommand {
    /// List connected physical optical drives and their device paths.
    Drives(DrivesArgs),
    /// Rip a physical CD/DVD drive to a disk image file.
    Rip(RipArgs),
    /// Re-encode an optical image into a different format.
    Convert(ConvertArgs),
    /// List the file tree on an optical disc image.
    Browse(BrowseArgs),
    /// Recursive both-fork (data + resource) disk usage of paths on an optical
    /// disc image - the disc counterpart of the top-level `du` verb, for
    /// hybrid Mac discs whose apps keep code in the resource fork.
    Du(OpticalDuArgs),
    /// Print volume-level metadata for an optical disc image (leniently).
    Info(InfoArgs),
    /// Extract files from an optical disc image into a host folder.
    Extract(ExtractArgs),
    /// Create a blank CD-ROM disc image.
    New {
        #[command(subcommand)]
        cmd: OpticalNewCommand,
    },
    /// Work with El Torito boot images (extract / replace).
    Boot {
        #[command(subcommand)]
        cmd: BootCommand,
    },
}

/// `optical new <target> IMG` - build a blank CD-ROM disc image. Split out from
/// `new` because CD geometry and volume-header conventions differ from the
/// hard-disk / floppy targets.
#[derive(Debug, Subcommand)]
pub enum OpticalNewCommand {
    /// IRIX EFS CD-ROM (`.iso`): an SGI volume header with the EFS filesystem
    /// in slot 7 (typed SYSV, the IRIX EFS-CD convention) and CD geometry.
    /// Mounts on IRIX with `mount -t efs <dev>s7`. Pass `--from-dir` to fill
    /// it from a host folder in the same step (`--size auto` then sizes the
    /// disc to fit, and `--expand-archives --flatten-folders` unpacks a
    /// `.tardist` set into one `inst`-ready root); otherwise it comes out
    /// blank for `import` / `put`.
    #[command(name = "sgi-efs")]
    SgiEfs(super::new_sgi_cdrom::NewSgiCdromArgs),

    /// Classic Mac CD-ROM (`.iso`): an Apple Partition Map with one
    /// `Apple_HFS` partition holding a blank HFS volume - what every Mac since
    /// System 3 mounts. Pass `--from-dir` to fill it from a host folder in the
    /// same step (`--size auto` then sizes the disc to fit); otherwise it comes
    /// out blank for `import` / `put`. Mac-only: no ISO 9660 side is written.
    #[command(name = "mac-hfs")]
    MacHfs(super::new_mac_cdrom::NewMacCdromArgs),

    /// Mac CD-ROM with an HFS+ (Mac OS Extended) volume instead of HFS -
    /// readable by Mac OS 8.1 and later. Same layout and flags as `mac-hfs`.
    #[command(name = "mac-hfsplus")]
    MacHfsPlus(super::new_mac_cdrom::NewMacCdromArgs),

    /// NeXTSTEP CD-ROM (`.iso`): a NeXT label in 2048-byte sectors around one 4.3BSD UFS, as
    /// NeXT's own discs are (not ISO 9660). `--from-dir` fills it; a data disc, no boot blocks.
    #[command(name = "next-ufs", alias = "nextstep")]
    NextUfs(super::new_next_cdrom::NewNextCdromArgs),
}

pub fn run(cmd: OpticalCommand) -> Result<()> {
    match cmd {
        OpticalCommand::Drives(a) => run_drives_verb(a),
        OpticalCommand::Rip(a) => run_rip_verb(a),
        OpticalCommand::Convert(a) => run_convert_verb(a),
        OpticalCommand::Browse(a) => run_browse_verb(a),
        OpticalCommand::Du(a) => run_du_verb(a),
        OpticalCommand::Info(a) => run_info_verb(a),
        OpticalCommand::Extract(a) => run_extract_verb(a),
        OpticalCommand::New { cmd } => run_new(cmd),
        OpticalCommand::Boot { cmd } => run_boot(cmd),
    }
}

fn run_new(cmd: OpticalNewCommand) -> Result<()> {
    use crate::partition::mac_cd_builder::MacCdFs;
    match cmd {
        OpticalNewCommand::SgiEfs(a) => super::new_sgi_cdrom::run(a),
        OpticalNewCommand::MacHfs(a) => super::new_mac_cdrom::run(MacCdFs::Hfs, a),
        OpticalNewCommand::MacHfsPlus(a) => super::new_mac_cdrom::run(MacCdFs::HfsPlus, a),
        OpticalNewCommand::NextUfs(a) => super::new_next_cdrom::run(a),
    }
}

/// `optical boot <SUBCOMMAND>` - El Torito boot-image operations. The disc layer
/// (this crate + opticaldiscs) extracts / places the boot image as an opaque
/// blob; the boot image *is* a nested disk image, so its filesystem is browsed
/// and edited with rusty-backup's ordinary disk-image verbs (`ls`, `inspect`,
/// `get`, `put`, `rm`, `mkdir`, `fsck`, ...).
#[derive(Debug, Subcommand)]
pub enum BootCommand {
    /// Extract a boot image to a file - then inspect or edit it with the
    /// disk-image verbs, and put it back with `optical boot replace`.
    Extract(BootExtractArgs),
    /// Replace a boot image with the bytes of a (edited) disk-image file.
    /// Raw `.iso` only; same-size replaces in place, a grown image relocates.
    Replace(BootReplaceArgs),
}

fn run_boot(cmd: BootCommand) -> Result<()> {
    match cmd {
        BootCommand::Extract(a) => run_boot_extract(a),
        BootCommand::Replace(a) => run_boot_replace(a),
    }
}

#[derive(Debug, Args)]
pub struct BootExtractArgs {
    /// Bootable optical disc image (.iso, ...).
    pub source: PathBuf,
    /// Destination file for the extracted boot image.
    #[arg(long)]
    pub to: PathBuf,
    /// Which boot entry to extract (default 0; see `optical info`).
    #[arg(long, default_value_t = 0)]
    pub index: usize,
    /// Replace `--to` if it already exists.
    #[arg(long)]
    pub overwrite: bool,
}

#[derive(Debug, Args)]
pub struct BootReplaceArgs {
    /// Bootable optical image to edit - raw `.iso` only.
    pub source: PathBuf,
    /// Disk-image file whose bytes become the new boot image.
    #[arg(long)]
    pub from: PathBuf,
    /// Which boot entry to replace (default 0).
    #[arg(long, default_value_t = 0)]
    pub index: usize,
    /// Override the emulation/media type (default: keep the entry's current
    /// one). One of `floppy1.2` / `floppy1.44` / `floppy2.88` / `no-emulation`
    /// / `harddisk`.
    #[arg(long)]
    pub media: Option<String>,
}

fn run_boot_extract(args: BootExtractArgs) -> Result<()> {
    let info = crate::optical::open_disc_image(&args.source)
        .with_context(|| format!("opening {}", args.source.display()))?;
    let catalog = info.el_torito.as_ref().ok_or_else(|| {
        anyhow::anyhow!("{}: not an El Torito bootable disc", args.source.display())
    })?;
    let entry = catalog.entries.get(args.index).ok_or_else(|| {
        anyhow::anyhow!(
            "boot entry {} out of range ({} present)",
            args.index,
            catalog.entries.len()
        )
    })?;
    let mut reader = open_sector_reader(&info).ok_or_else(|| {
        anyhow::anyhow!(
            "raw-sector reads are unavailable for the {} container",
            disc_format_token(info.format)
        )
    })?;
    let bytes = opticaldiscs::read_boot_image(&mut *reader, entry)
        .map_err(|e| anyhow::anyhow!("reading boot image: {e}"))?;
    // Writing the disc's own path would replace the whole ISO with its boot image (LOP-002).
    if crate::model::same_file(&args.to, &args.source) {
        bail!(
            "{} is the disc being read; write the boot image elsewhere",
            args.to.display()
        );
    }
    crate::cli::outputs::check_new_output(&args.to, args.overwrite)?;
    std::fs::write(&args.to, &bytes).with_context(|| format!("writing {}", args.to.display()))?;
    log_stderr(format!(
        "Extracted boot image {} ({}) to {}",
        args.index,
        format_size(bytes.len() as u64),
        args.to.display()
    ));
    if let Some(fs) = detect_boot_image_fs(&bytes) {
        log_stderr(format!(
            "Filesystem: {fs} -- inspect with `rb-cli ls {}` / `inspect`, edit with \
             `rb-cli put`/`rm`/`mkdir`, then put it back with `optical boot replace`.",
            args.to.display()
        ));
    }
    Ok(())
}

fn run_boot_replace(args: BootReplaceArgs) -> Result<()> {
    use opticaldiscs::el_torito_edit::ElToritoEditor;

    // Boot images are floppy- or small-disk-sized; a whole ISO passed by mistake is refused before
    // it is read into memory (LOP-012).
    const BOOT_IMAGE_MAX: u64 = 64 << 20;
    let len = std::fs::metadata(&args.from)
        .with_context(|| format!("reading {}", args.from.display()))?
        .len();
    if len > BOOT_IMAGE_MAX {
        bail!(
            "{} is {}; a boot image is at most {} (is it the right file?)",
            args.from.display(),
            format_size(len),
            format_size(BOOT_IMAGE_MAX)
        );
    }
    let bytes =
        std::fs::read(&args.from).with_context(|| format!("reading {}", args.from.display()))?;
    let mut editor = ElToritoEditor::open_path(&args.source)
        .map_err(|e| anyhow::anyhow!("opening {} for editing: {e}", args.source.display()))?;

    let entries = editor.entries();
    let media = match &args.media {
        Some(s) => {
            media_type_from_str(s).ok_or_else(|| anyhow::anyhow!("unknown --media '{s}'"))?
        }
        None => {
            entries
                .get(args.index)
                .ok_or_else(|| {
                    anyhow::anyhow!(
                        "boot entry {} out of range ({} present)",
                        args.index,
                        entries.len()
                    )
                })?
                .media_type
        }
    };
    drop(entries);

    editor
        .replace_image(args.index, &bytes, media)
        .map_err(|e| anyhow::anyhow!("replacing boot image: {e}"))?;
    editor
        .commit()
        .map_err(|e| anyhow::anyhow!("writing changes to {}: {e}", args.source.display()))?;
    log_stderr(format!(
        "Replaced boot image {} in {} ({})",
        args.index,
        args.source.display(),
        format_size(bytes.len() as u64)
    ));
    Ok(())
}

fn media_type_from_str(s: &str) -> Option<opticaldiscs::BootMediaType> {
    use opticaldiscs::BootMediaType as M;
    match s
        .to_ascii_lowercase()
        .replace(['_', '-', '.', ' '], "")
        .as_str()
    {
        "floppy12m" | "floppy12" | "12m" => Some(M::Floppy1_2M),
        "floppy144m" | "floppy144" | "144m" => Some(M::Floppy1_44M),
        "floppy288m" | "floppy288" | "288m" => Some(M::Floppy2_88M),
        "noemulation" | "noemul" | "none" => Some(M::NoEmulation),
        "harddisk" | "hdd" | "hd" => Some(M::HardDisk),
        _ => None,
    }
}

// ---------------- drives ----------------

#[derive(Debug, Args)]
pub struct DrivesArgs {
    /// Also query these daemons for their optical drives (repeatable), e.g.
    /// `--remote mister.local:7341`. Remote rows print an `rb://...` device arg
    /// you can pass straight to `optical rip --device`.
    #[arg(long = "remote", value_name = "HOST:PORT")]
    pub remotes: Vec<String>,
}

/// List optical drives via the unified picker core: local drives, plus the
/// drives of each `--remote` daemon. Prints one drive per line to stdout as
/// `<device-arg>  <display-name>` - `<device-arg>` is a local path or an
/// `rb://host:port/dev/sr0` URL, feedable straight to `optical rip --device`.
/// ASCII only (no glyphs) per the project's terminal-output rule.
fn run_drives_verb(args: DrivesArgs) -> Result<()> {
    // `devices` is only mutated by the remote arm below.
    #[cfg_attr(not(feature = "remote"), allow(unused_mut))]
    let mut devices = crate::model::optical_devices::list_local_rip_devices();
    // One unreachable daemon is reported and skipped, so the rest still list (LOP-014).
    #[cfg_attr(not(feature = "remote"), allow(unused_mut))]
    let mut unreachable = 0usize;
    #[cfg(feature = "remote")]
    for addr in &args.remotes {
        match crate::remote::connection::RemoteConnection::connect_shared(addr) {
            Ok(conn) => {
                crate::model::optical_devices::append_remote_rip_devices(&mut devices, &conn);
            }
            Err(e) => {
                log_stderr(format!("error: connecting to {addr}: {e:#}"));
                unreachable += 1;
            }
        }
    }
    #[cfg(not(feature = "remote"))]
    if !args.remotes.is_empty() {
        bail!("--remote needs the `remote` feature; this binary was built without it");
    }

    let done = || match unreachable {
        0 => Ok(()),
        n => Err(anyhow::anyhow!("{n} remote daemon(s) could not be reached")),
    };
    if devices.is_empty() {
        log_stderr("No optical drives found.");
        return done();
    }
    log_stderr(format!("Found {} optical drive(s):", devices.len()));
    for d in &devices {
        // A connected drive with an empty tray has no device node to rip from
        // yet (macOS only creates /dev/diskN once a disc is loaded). Print a "-"
        // placeholder so the column never comes out blank, and say why.
        let arg = d.cli_device_arg();
        if arg.is_empty() {
            println!("-  {}  (no disc)", d.display_name);
        } else {
            println!("{}  {}", arg, d.display_name);
        }
    }
    done()
}

// ---------------- rip ----------------

#[derive(Debug, Clone, Copy, ValueEnum)]
pub enum RipFmt {
    /// Single .iso (data tracks only, 2048-byte sectors).
    Iso,
    /// BIN/CUE pair (raw 2352-byte sectors, all tracks).
    Bincue,
    /// One CD CHD (all tracks), as the GUI and TUI rip it.
    Chd,
}

#[derive(Debug, Args)]
pub struct RipArgs {
    /// Source drive: a local path (e.g. `/dev/sr0`, `disk6`, `\\.\E:`) or a
    /// remote daemon's drive as `rb://host:port/dev/sr0` (the daemon issues the
    /// SCSI reads; this side does the encoding). `rb-cli optical drives` lists
    /// local drives.
    #[arg(long)]
    pub device: PathBuf,

    /// Output path: `.iso` for `--format iso`, `.cue` for `--format bincue`, `.chd` for `chd`.
    #[arg(long)]
    pub output: PathBuf,

    #[arg(long, value_enum, default_value = "iso")]
    pub format: RipFmt,

    /// Eject the disc after a successful rip.
    #[arg(long)]
    pub eject: bool,

    /// Replace the output files if it already exists.
    #[arg(long)]
    pub overwrite: bool,
}

fn run_rip_verb(args: RipArgs) -> Result<()> {
    // The GUI checked this and the CLI didn't: `-o disc.bin --format bincue` wrote the cue over the BIN (OPT-003).
    let out_fmt = match args.format {
        RipFmt::Iso => crate::model::optical_ops::OutputFormat::Iso,
        RipFmt::Bincue => crate::model::optical_ops::OutputFormat::BinCue,
        RipFmt::Chd => crate::model::optical_ops::OutputFormat::Chd,
    };
    if let Some(why) = crate::model::optical_ops::output_refusal(&args.output, out_fmt, &[]) {
        bail!("{why}");
    }
    // The GUI asks "Replace Output Files?"; here an existing one needs --overwrite (LOP-008).
    for file in crate::model::optical_ops::written_files(&args.output, out_fmt, false) {
        crate::cli::outputs::check_new_output(&file, args.overwrite)?;
    }
    log_stderr(format!(
        "rb-cli optical rip: {} -> {} (format: {:?})",
        args.device.display(),
        args.output.display(),
        args.format
    ));
    let target = OpticalTarget::resolve(&args.device.to_string_lossy())?;
    let _sigint = interrupt::install();
    // The model's rip as a job, as the GUI and TUI run it, not a thread of the verb's own (LOP-006).
    if let RipFmt::Chd = args.format {
        let progress = Arc::new(Mutex::new(ConvertProgress::new()));
        let p = Arc::clone(&progress);
        let (out, eject) = (args.output.clone(), args.eject);
        let job = Job::spawn("rip", Arc::new(NoNotify), move |_| {
            let _wake = crate::os::wakelock::acquire("Rusty Backup: optical rip to CHD");
            let options = ChdOptions::defaults_for(ChdProfile::Cd);
            crate::model::optical_ops::rip_to_chd(target, &out, eject, options, &p)
        });
        let _status = watch_convert(&progress);
        drain_convert(Arc::clone(&progress), || !job.is_running())?;
        return finish(job, "rip");
    }
    let progress = Arc::new(Mutex::new(RipProgress::new()));
    let p = Arc::clone(&progress);
    let (out, eject) = (args.output, args.eject);
    let job = Job::spawn("rip", Arc::new(NoNotify), move |_| {
        let _wake = crate::os::wakelock::acquire("Rusty Backup: optical rip");
        crate::model::optical_ops::rip(target, out, out_fmt, eject, p)
    });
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
    drain_rip(progress, || !job.is_running())?;
    finish(job, "rip")
}

/// The finished job's own result: an error, a cancel or a panic is a failure.
fn finish(job: Job<()>, what: &str) -> Result<()> {
    // The engine says `finished` just before its job ends, so wait for the job's own verdict.
    match job.wait().status {
        Status::Done => Ok(()),
        Status::Failed(e) => bail!("{what} failed: {e}"),
        _ => bail!("{what} cancelled"),
    }
}

/// The status line for a conversion-style job.
fn watch_convert(
    progress: &Arc<Mutex<ConvertProgress>>,
) -> Option<crate::cli::status::StatusGuard> {
    let p = Arc::clone(progress);
    crate::cli::status::watch(move || {
        let g = crate::model::worker::lock_status(&p);
        Some(crate::cli::status::Sample {
            step: g.operation.clone(),
            done: g.current_bytes,
            total: g.total_bytes,
            finished: g.finished,
        })
    })
}

/// Ctrl-C asks the running rip or conversion to stop, so it removes its partial output; a second
/// press exits at once (LOP-010).
mod interrupt {
    use std::sync::atomic::{AtomicBool, Ordering};

    static HIT: AtomicBool = AtomicBool::new(false);

    pub fn hit() -> bool {
        HIT.load(Ordering::SeqCst)
    }

    #[cfg(any(target_os = "linux", target_os = "macos"))]
    extern "C" fn on_sigint(_: libc::c_int) {
        if HIT.swap(true, Ordering::SeqCst) {
            // SAFETY: `_exit` is async-signal-safe.
            unsafe { libc::_exit(130) };
        }
    }

    /// Puts the previous SIGINT handler back, so `terminal` and the TUI palette's later verbs keep theirs.
    pub struct Installed(#[allow(dead_code)] usize);

    impl Drop for Installed {
        fn drop(&mut self) {
            #[cfg(any(target_os = "linux", target_os = "macos"))]
            // SAFETY: restores the disposition `signal` returned when this was installed.
            unsafe {
                libc::signal(libc::SIGINT, self.0 as libc::sighandler_t);
            }
            HIT.store(false, Ordering::SeqCst);
        }
    }

    #[must_use]
    pub fn install() -> Installed {
        HIT.store(false, Ordering::SeqCst);
        #[cfg(any(target_os = "linux", target_os = "macos"))]
        // SAFETY: the handler only touches an atomic and calls `_exit`.
        let prev: libc::sighandler_t = unsafe {
            libc::signal(
                libc::SIGINT,
                on_sigint as extern "C" fn(libc::c_int) as libc::sighandler_t,
            )
        };
        #[cfg(not(any(target_os = "linux", target_os = "macos")))]
        let prev: usize = 0;
        Installed(prev)
    }
}

/// One look at a worker's shared status: (new log lines, step, done, total, finished, error).
type Tick = (Vec<LogMessage>, String, u64, u64, bool, Option<String>);

/// Print a worker's progress until it says it finished, or until its thread ends without
/// saying so: the engines set `finished` only on success, so a failure hung here (LOP-001).
fn drain(
    what: &str,
    worker_ended: impl Fn() -> bool,
    cancel: impl Fn(),
    mut tick: impl FnMut() -> Result<Tick>,
) -> Result<()> {
    let mut cancelled = false;
    let mut last_op = String::new();
    let mut last_pct: i32 = -1;
    let mut tracker = crate::model::rate_tracker::RateTracker::default();
    loop {
        std::thread::sleep(Duration::from_millis(250));
        if interrupt::hit() && !cancelled {
            cancelled = true;
            log_stderr(format!(
                "Stopping the {what}... (Ctrl-C again to quit at once)"
            ));
            cancel();
        }
        let ended = worker_ended();
        let (logs, op, cur, total, finished, error) = tick()?;
        for LogMessage { level, message } in logs {
            log_stderr(format!("[{level:?}] {message}"));
        }
        // Sample every tick (the stage label resets the window between phases),
        // even though we only print every 5%, so the rate/ETA is warm by then.
        tracker.record(cur, &op);
        if op != last_op {
            log_stderr(format!("status: {op}"));
            last_op = op;
            last_pct = -1;
        }
        if total > 0 {
            let pct = ((cur as f64 / total as f64) * 100.0) as i32;
            if pct / 5 != last_pct / 5 {
                log_stderr(format!(
                    "  progress: {pct:>3}% ({}/{}){}",
                    format_size(cur),
                    format_size(total),
                    tracker.suffix(cur, total),
                ));
                last_pct = pct;
            }
        }
        if let (true, Some(e)) = (finished, error) {
            bail!("{what} failed: {e}");
        }
        // The thread's own result (taken by the caller's join) says how it ended.
        if finished || ended {
            return Ok(());
        }
    }
}

fn drain_rip(progress: Arc<Mutex<RipProgress>>, worker_ended: impl Fn() -> bool) -> Result<()> {
    let flag = Arc::clone(&progress);
    let cancel = move || {
        if let Ok(mut p) = flag.lock() {
            p.cancel_requested = true;
        }
    };
    drain("rip", worker_ended, cancel, || match progress.lock() {
        Ok(mut p) => Ok((
            p.log_messages.drain(..).collect(),
            p.operation.clone(),
            p.current_bytes,
            p.total_bytes,
            p.finished,
            p.error.clone(),
        )),
        Err(_) => bail!("rip worker poisoned its status mutex"),
    })
}

// ---------------- convert ----------------

#[derive(Debug, Clone, Copy, ValueEnum)]
pub enum OpticalConvertFmt {
    /// Output a plain `.iso` (data tracks only).
    Iso,
    /// Output a BIN/CUE pair.
    Bincue,
    /// Output a CD CHD via libchdman-rs.
    Chd,
}

#[derive(Debug, Args)]
pub struct ConvertArgs {
    /// Source image (.iso, .cue, or .chd).
    pub source: PathBuf,
    /// Destination file. Extension is *not* auto-derived - pass it explicitly.
    pub dest: PathBuf,
    /// Output format.
    #[arg(long, value_enum)]
    pub format: OpticalConvertFmt,

    /// Replace the output files if it already exists.
    #[arg(long)]
    pub overwrite: bool,
}

fn run_convert_verb(args: ConvertArgs) -> Result<()> {
    // The disc says what it is, as the GUI reads it: by extension a .bin of a BIN/CUE, a .toast
    // or a mislabelled file went wrong (LOP-006).
    let info = crate::model::optical_ops::detect(&args.source, false)
        .map_err(|e| anyhow::anyhow!("reading {}: {e}", args.source.display()))?;
    let source_format = info.format;
    let out_fmt = match args.format {
        OpticalConvertFmt::Iso => crate::model::optical_ops::OutputFormat::Iso,
        OpticalConvertFmt::Bincue => crate::model::optical_ops::OutputFormat::BinCue,
        OpticalConvertFmt::Chd => crate::model::optical_ops::OutputFormat::Chd,
    };
    // An output that is the source was truncated before it was read (OPT-002).
    let sources = crate::model::optical_ops::source_files(&args.source, Some(source_format));
    if let Some(why) = crate::model::optical_ops::output_refusal(&args.dest, out_fmt, &sources) {
        bail!("{why}");
    }
    let from_chd = source_format == opticaldiscs::formats::DiscFormat::Chd;
    for file in crate::model::optical_ops::written_files(&args.dest, out_fmt, from_chd) {
        crate::cli::outputs::check_new_output(&file, args.overwrite)?;
    }
    log_stderr(format!(
        "rb-cli optical convert: {} ({}) -> {} (format: {:?})",
        args.source.display(),
        disc_format_token(source_format),
        args.dest.display(),
        args.format
    ));
    let _sigint = interrupt::install();
    let progress = Arc::new(Mutex::new(ConvertProgress::new()));
    let p = Arc::clone(&progress);
    let (source, dest) = (args.source.clone(), args.dest.clone());
    let chd_options = Some(ChdOptions::defaults_for(ChdProfile::Cd));
    let job = Job::spawn("convert", Arc::new(NoNotify), move |_| {
        let _wake = crate::os::wakelock::acquire("Rusty Backup: optical convert");
        crate::model::optical_ops::run_conversion(
            &source,
            &dest,
            Some(source_format),
            out_fmt,
            chd_options,
            p,
        )
    });
    let _status = watch_convert(&progress);
    drain_convert(progress, || !job.is_running())?;
    finish(job, "convert")
}

fn drain_convert(
    progress: Arc<Mutex<ConvertProgress>>,
    worker_ended: impl Fn() -> bool,
) -> Result<()> {
    let flag = Arc::clone(&progress);
    let cancel = move || {
        if let Ok(mut p) = flag.lock() {
            p.cancel_requested = true;
        }
    };
    drain("convert", worker_ended, cancel, || match progress.lock() {
        Ok(mut p) => Ok((
            p.log_messages.drain(..).collect(),
            p.operation.clone(),
            p.current_bytes,
            p.total_bytes,
            p.finished,
            p.error.clone(),
        )),
        Err(_) => bail!("convert worker poisoned its status mutex"),
    })
}

// ---------------- browse ----------------

/// Per-file content-hash algorithm for `optical browse --hash`.
#[derive(Debug, Clone, Copy, ValueEnum)]
pub enum HashAlgo {
    Sha256,
}

/// Which filesystem to open on a disc that carries more than one (a hybrid
/// Mac/PC disc: an ISO 9660 volume plus an Apple HFS partition on one track).
#[derive(Debug, Clone, Copy, PartialEq, Eq, Default, ValueEnum)]
pub enum FilesystemSelect {
    /// The primary filesystem opticaldiscs detects - ISO 9660 on a hybrid disc.
    #[default]
    Auto,
    /// The ISO 9660 / High Sierra volume (the PC side).
    Iso,
    /// The Apple HFS / HFS+ volume (the Mac side of a hybrid disc).
    Hfs,
    /// The HP LIF boot area at the start of an HP-UX or NetBSD/hppa disc.
    Lif,
    /// The PowerPC PReP boot partition (AIX CHRP, OS/2 for PowerPC), as one file.
    Prep,
    /// The first BeOS (BFS) volume: track 1, or a later data track of a BeOS install CD.
    Bfs,
}

/// Open the filesystem the `--filesystem` selection asks for, returning it along
/// with the [`FilesystemType`](opticaldiscs::FilesystemType) actually opened (so
/// callers report the real tree, not the primary). Errors clearly when the
/// requested side isn't on the disc.
///
/// Shared by `optical browse` and `optical extract` so the two never diverge.
fn open_selected_filesystem(
    info: &opticaldiscs::detect::DiscImageInfo,
    select: FilesystemSelect,
    index: Option<usize>,
) -> Result<(
    Box<dyn opticaldiscs::browse::filesystem::Filesystem>,
    String,
)> {
    use opticaldiscs::browse::{open_disc_filesystem, open_hybrid_filesystem};
    use opticaldiscs::FilesystemType as F;

    let primary = || {
        open_disc_filesystem(info)
            .map(|fs| (fs, fs_token(info.filesystem)))
            .map_err(|e| {
                // NKit-scrubbed GC/Wii images can't be reconstructed by `nod`;
                // replace the opaque "Unsupported filesystem" with a fix.
                crate::cli::optical_hint::with_nkit_hint(
                    anyhow::anyhow!("opening disc filesystem: {e}"),
                    &info.path,
                )
            })
    };

    // An explicit index wins: it is the only way to reach the *second* volume
    // of a kind, and --filesystem selects by type, which always finds the first.
    if let Some(i) = index {
        let n = info.hybrid_filesystems.len() + info.track_filesystems.len();
        if i >= n {
            return Err(crate::cli::exit::usage(format!(
                "--filesystem-index {i} is out of range: this disc has {n} \
                 selectable filesystem(s). `optical info` lists them."
            )));
        }
        let (fs, ty) = crate::model::optical_tracks::open_secondary_optical(info, i)?;
        return Ok((fs, fs_token(ty)));
    }

    match select {
        FilesystemSelect::Auto => primary(),
        FilesystemSelect::Lif | FilesystemSelect::Prep => {
            use crate::optical::boot_area::{self, BootAreaKind};
            let (want, token) = if select == FilesystemSelect::Lif {
                (BootAreaKind::Lif, "lif")
            } else {
                (BootAreaKind::Prep, "prep")
            };
            let areas = boot_area::detect(&info.path);
            let Some(area) = areas.iter().find(|a| a.kind == want) else {
                bail!("no {token} boot area on this disc (only plain .iso images are probed)");
            };
            let fs = boot_area::open(&info.path, area)
                .map_err(|e| anyhow::anyhow!("opening {token} boot area: {e}"))?;
            Ok((fs, token.to_string()))
        }
        FilesystemSelect::Hfs => {
            if matches!(info.filesystem, F::Hfs | F::HfsPlus) {
                // A pure-Mac disc: the primary already is the HFS volume.
                primary()
            } else if let Some(idx) = info
                .hybrid_filesystems
                .iter()
                .position(|h| matches!(h.filesystem, F::Hfs | F::HfsPlus))
            {
                let ty = info.hybrid_filesystems[idx].filesystem;
                open_hybrid_filesystem(info, idx)
                    .map(|fs| (fs, fs_token(ty)))
                    .map_err(|e| anyhow::anyhow!("opening hybrid HFS filesystem: {e}"))
            } else {
                bail!(
                    "no HFS filesystem on this disc (not a hybrid Mac/PC disc); its filesystem is {}",
                    fs_token(info.filesystem)
                )
            }
        }
        FilesystemSelect::Bfs => {
            if info.filesystem == F::Bfs {
                use crate::model::optical_tracks::{
                    choice_track, open_bfs_track, track_bytes, OpticalChoice, RbAsOptical,
                };
                let track = choice_track(info, OpticalChoice::Primary).ok_or_else(|| {
                    anyhow::anyhow!("this disc's BFS volume has no track to read")
                })?;
                let fs = open_bfs_track(info, track, track_bytes(info, track))?;
                return Ok((Box::new(RbAsOptical::new(fs)), fs_token(F::Bfs)));
            }
            let Some(i) = info
                .track_filesystems
                .iter()
                .position(|t| t.filesystem == F::Bfs)
            else {
                bail!("no BFS volume on this disc; `optical info` lists what it carries");
            };
            let (fs, ty) = crate::model::optical_tracks::open_secondary_optical(
                info,
                info.hybrid_filesystems.len() + i,
            )?;
            Ok((fs, fs_token(ty)))
        }
        FilesystemSelect::Iso => {
            if matches!(info.filesystem, F::Iso9660 | F::HighSierra) {
                primary()
            } else {
                bail!(
                    "no ISO 9660 filesystem to select on this disc; its primary filesystem is {}",
                    fs_token(info.filesystem)
                )
            }
        }
    }
}

#[derive(Debug, Args)]
pub struct BrowseArgs {
    /// Optical disc image (.iso, .cue, .chd).
    pub source: PathBuf,
    /// Output format. `text` (default) prints the human file tree unchanged;
    /// `json` / `yaml` emit a machine-readable, deterministically path-sorted
    /// listing.
    #[arg(long, value_enum, default_value_t = OutputFormat::Text)]
    pub format: OutputFormat,
    /// Per-file content hash to attach to each file entry. Structured output
    /// only (`--format json`). Currently only `sha256`.
    #[arg(long, value_enum)]
    pub hash: Option<HashAlgo>,
    /// Which filesystem to browse on a hybrid Mac/PC disc. `auto` (default)
    /// opens the primary (ISO 9660); `hfs` opens the Apple HFS side; `iso`
    /// forces the ISO 9660 tree; `lif` / `prep` open an HP LIF or PowerPC PReP
    /// boot area. See `optical info` to see what a disc carries.
    #[arg(long = "filesystem", value_enum, default_value_t = FilesystemSelect::Auto)]
    pub filesystem: FilesystemSelect,

    /// Which filesystem to open when a disc carries more than one of the same
    /// kind - Apple shipped CD-ROMs with two HFS volumes. 0-based, indexing the
    /// list `optical info` prints. Overrides `--filesystem`.
    #[arg(long = "filesystem-index", value_name = "N")]
    pub filesystem_index: Option<usize>,
}

fn run_browse_verb(args: BrowseArgs) -> Result<()> {
    require_non_flat(args.format, "optical browse")?;
    if args.hash.is_some() && !args.format.is_structured() {
        bail!(
            "--hash requires --format json (per-file hashes are only emitted in structured output)"
        );
    }

    let info = crate::optical::open_disc_image(&args.source)
        .with_context(|| format!("opening {}", args.source.display()))?;
    let (mut fs, opened_fs) =
        open_selected_filesystem(&info, args.filesystem, args.filesystem_index)?;
    let root = fs
        .root()
        .map_err(|e| anyhow::anyhow!("reading root: {e}"))?;

    if args.format.is_structured() {
        let mut entries = Vec::new();
        collect_entries(&mut *fs, &root, args.hash.is_some(), &mut entries)?;
        // Deterministic, byte-wise sort so consumers can fingerprint the listing.
        entries.sort_by(|a, b| a.path.as_bytes().cmp(b.path.as_bytes()));
        let unhashed = entries.iter().filter(|e| e.hash_error.is_some()).count();
        let payload = BrowsePayload {
            image: args.source.display().to_string(),
            volume_name: fs.volume_name().map(str::to_owned),
            filesystem: opened_fs,
            game: info.game.as_ref().map(crate::optical::format_game_identity),
            entries,
        };
        if unhashed == 0 {
            return emit_envelope(args.format, &Envelope::ok(payload));
        }
        let why = format!("{unhashed} file(s) could not be hashed (see hash_error)");
        emit_envelope(
            args.format,
            &Envelope::error(
                crate::cli::exit::GENERIC_FAILURE,
                why.clone(),
                Some(payload),
            ),
        )?;
        bail!(why);
    }

    // Text (default): the human ASCII tree, byte-for-byte unchanged.
    let label = fs.volume_name().unwrap_or("/").to_owned();
    let mut out = String::new();
    if let Some(g) = &info.game {
        out.push_str(&format!(
            "Game disc: {}\n",
            crate::optical::format_game_identity(g)
        ));
    }
    out.push_str(&label);
    out.push('\n');
    let mut dirs = 0u64;
    let mut files = 0u64;
    walk_tree(&mut *fs, &root, "", &mut out, &mut dirs, &mut files)?;
    out.push_str(&format!("\n{dirs} directories, {files} files\n"));
    print!("{out}");
    Ok(())
}

/// A single entry in the flat, machine-readable browse listing.
#[derive(Debug, Serialize)]
struct BrowseEntry {
    path: String,
    /// `file` | `dir` | `symlink`.
    kind: &'static str,
    /// Data-fork size, files only.
    #[serde(skip_serializing_if = "Option::is_none")]
    size_bytes: Option<u64>,
    /// HFS/HFS+ resource-fork size, present only when non-empty.
    #[serde(skip_serializing_if = "Option::is_none")]
    resource_fork_bytes: Option<u64>,
    /// HFS/HFS+ Finder type / creator codes, files only.
    #[serde(skip_serializing_if = "Option::is_none")]
    hfs_type: Option<String>,
    #[serde(skip_serializing_if = "Option::is_none")]
    hfs_creator: Option<String>,
    /// Data-fork content hash, present only with `--hash`.
    #[serde(skip_serializing_if = "Option::is_none")]
    sha256: Option<String>,
    /// Resource-fork content hash, present with `--hash` when a fork exists.
    #[serde(skip_serializing_if = "Option::is_none")]
    resource_fork_sha256: Option<String>,
    /// Why this file's hash is missing: its read stopped short or failed.
    #[serde(skip_serializing_if = "Option::is_none")]
    hash_error: Option<String>,
    /// Rock Ridge / UDF / Mac-alias symlink target, symlinks only.
    #[serde(skip_serializing_if = "Option::is_none")]
    symlink_target: Option<String>,
}

#[derive(Debug, Serialize)]
struct BrowsePayload {
    image: String,
    #[serde(skip_serializing_if = "Option::is_none")]
    volume_name: Option<String>,
    filesystem: String,
    /// Game-disc identity string, when the image is a recognized game disc.
    #[serde(skip_serializing_if = "Option::is_none")]
    game: Option<String>,
    entries: Vec<BrowseEntry>,
}

/// Stable lowercase machine token for a detected filesystem, for JSON output.
fn fs_token(ft: opticaldiscs::FilesystemType) -> String {
    use opticaldiscs::FilesystemType as F;
    match ft {
        F::Iso9660 => "iso9660",
        F::HighSierra => "high_sierra",
        F::Joliet => "joliet",
        F::Udf => "udf",
        F::Hfs => "hfs",
        F::HfsPlus => "hfsplus",
        F::Efs => "efs",
        F::Ufs => "ufs",
        F::Ods2 => "ods2",
        F::GameCube => "gamecube",
        F::Wii => "wii",
        F::Cdi => "cdi",
        F::Opera => "opera",
        F::Xdvdfs => "xdvdfs",
        F::Bfs => "bfs",
        // opticaldiscs 0.15 reports a disc that carries no data track at all —
        // a pure CD-DA audio disc — rather than refusing to open it (R-012).
        // Distinct from `Unknown`, which means "there is a filesystem here and
        // we did not recognise it".
        F::None => "none",
        F::Unknown => "unknown",
    }
    .to_string()
}

/// 1 MiB streaming-hash chunk - keeps a full-disc walk bounded regardless of
/// individual file size.
const HASH_CHUNK: usize = 1 << 20;

use crate::model::checksum::hex_lower;

fn hash_data_fork(
    fs: &mut dyn opticaldiscs::browse::filesystem::Filesystem,
    entry: &opticaldiscs::browse::entry::FileEntry,
) -> Result<String> {
    let mut hasher = Sha256::new();
    let size = entry.size;
    let mut off = 0u64;
    while off < size {
        let want = (size - off).min(HASH_CHUNK as u64) as usize;
        let buf = fs
            .read_file_range(entry, off, want)
            .map_err(|e| anyhow::anyhow!("read_file_range: {e}"))?;
        // A short read hashed what it had and reported it as the file's hash (LOP-013).
        if buf.is_empty() {
            bail!(
                "{} ended {} bytes short of its size",
                entry.path,
                size - off
            );
        }
        hasher.update(&buf);
        off += buf.len() as u64;
    }
    Ok(hex_lower(&hasher.finalize()))
}

fn hash_resource_fork(
    fs: &mut dyn opticaldiscs::browse::filesystem::Filesystem,
    entry: &opticaldiscs::browse::entry::FileEntry,
    size: u64,
) -> Result<Option<String>> {
    let mut hasher = Sha256::new();
    let mut off = 0u64;
    let mut any = false;
    while off < size {
        let want = (size - off).min(HASH_CHUNK as u64) as usize;
        match fs
            .read_resource_fork_range(entry, off, want)
            .map_err(|e| anyhow::anyhow!("read_resource_fork_range: {e}"))?
        {
            Some(buf) if !buf.is_empty() => {
                any = true;
                hasher.update(&buf);
                off += buf.len() as u64;
            }
            // A fork that stopped part-way is a read error, not a shorter fork (LOP-013).
            _ if any => bail!(
                "{}'s resource fork ended {} bytes short",
                entry.path,
                size - off
            ),
            _ => break,
        }
    }
    Ok(any.then(|| hex_lower(&hasher.finalize())))
}

/// Recursively collect a flat listing of `dir`'s subtree into `out`.
fn collect_entries(
    fs: &mut dyn opticaldiscs::browse::filesystem::Filesystem,
    dir: &opticaldiscs::browse::entry::FileEntry,
    hash: bool,
    out: &mut Vec<BrowseEntry>,
) -> Result<()> {
    let children = fs
        .list_directory(dir)
        .map_err(|e| anyhow::anyhow!("list_directory: {e}"))?;
    for child in children {
        // A symlink is an `entry_type == File` whose target resolved, so test
        // the target before the file/dir split.
        let kind = if child.symlink_target.is_some() {
            "symlink"
        } else if child.is_directory() {
            "dir"
        } else {
            "file"
        };
        let mut entry = BrowseEntry {
            path: child.path.clone(),
            kind,
            size_bytes: None,
            resource_fork_bytes: None,
            hfs_type: None,
            hfs_creator: None,
            sha256: None,
            resource_fork_sha256: None,
            hash_error: None,
            symlink_target: child.symlink_target.clone(),
        };
        if kind == "file" {
            entry.size_bytes = Some(child.size);
            let rsrc = child.resource_fork_size.filter(|&r| r > 0);
            entry.resource_fork_bytes = rsrc;
            entry.hfs_type = child.type_code_string();
            entry.hfs_creator = child.creator_code_string();
            // One unreadable file is noted on its row; the listing goes on and the run fails at the end.
            if hash {
                let hashed = hash_data_fork(fs, &child).and_then(|data| {
                    let rsrc = match rsrc {
                        Some(rs) => hash_resource_fork(fs, &child, rs)?,
                        None => None,
                    };
                    Ok((data, rsrc))
                });
                match hashed {
                    Ok((data, rsrc)) => {
                        entry.sha256 = Some(data);
                        entry.resource_fork_sha256 = rsrc;
                    }
                    Err(e) => entry.hash_error = Some(format!("{e:#}")),
                }
            }
        }
        out.push(entry);
        // Recurse only into real directories (never through a symlink).
        if kind == "dir" {
            collect_entries(fs, &child, hash, out)?;
        }
    }
    Ok(())
}

fn walk_tree(
    fs: &mut dyn opticaldiscs::browse::filesystem::Filesystem,
    dir: &opticaldiscs::browse::entry::FileEntry,
    prefix: &str,
    out: &mut String,
    dirs: &mut u64,
    files: &mut u64,
) -> Result<()> {
    let children = fs
        .list_directory(dir)
        .map_err(|e| anyhow::anyhow!("list_directory: {e}"))?;
    let count = children.len();
    for (i, child) in children.iter().enumerate() {
        let is_last = i == count - 1;
        let connector = if is_last { "`-- " } else { "|-- " };
        out.push_str(prefix);
        out.push_str(connector);
        out.push_str(&child.name);
        if let Some(t) = &child.symlink_target {
            out.push_str(&format!(" -> {t}"));
        }
        if child.is_file() {
            out.push_str(&format!("  [{}]", format_size(child.total_size())));
            if let Some(rs) = child.resource_fork_size {
                if rs > 0 {
                    out.push_str(&format!(" (rsrc: {})", format_size(rs)));
                }
            }
            if let Some(tc) = child.type_code_string() {
                out.push_str(&format!("  {tc}"));
                if let Some(cc) = child.creator_code_string() {
                    out.push_str(&format!("/{cc}"));
                }
            }
        }
        out.push('\n');
        if child.is_directory() {
            *dirs += 1;
            let new_prefix = if is_last {
                format!("{prefix}    ")
            } else {
                format!("{prefix}|   ")
            };
            walk_tree(fs, child, &new_prefix, out, dirs, files)?;
        } else {
            *files += 1;
        }
    }
    Ok(())
}

// ---------------- du ----------------

#[derive(Debug, Args)]
pub struct OpticalDuArgs {
    /// Optical disc image (.iso, .cue, .chd).
    pub source: PathBuf,
    /// One or more paths inside the disc filesystem (use `/` as the
    /// separator). Defaults to the volume root when none are given.
    #[arg(value_name = "PATH")]
    pub paths: Vec<String>,
    /// Report subdirectory totals down to this many levels below each PATH
    /// (`0`, the default, prints only the totals for the path itself). The
    /// full subtree is always summed regardless.
    #[arg(long, default_value_t = 0)]
    pub depth: u32,
    /// Emit machine-readable JSON. Shorthand for `--format json`.
    #[arg(long, conflicts_with = "format")]
    pub json: bool,
    /// Output format.
    #[arg(long, value_enum, default_value_t = OutputFormat::Text)]
    pub format: OutputFormat,
    /// Which filesystem to measure on a hybrid Mac/PC disc. `auto` (default)
    /// opens the primary (ISO 9660); `hfs` opens the Apple HFS side - the one
    /// carrying resource forks. See `optical info` for what a disc holds.
    #[arg(long = "filesystem", value_enum, default_value_t = FilesystemSelect::Auto)]
    pub filesystem: FilesystemSelect,

    /// Which filesystem to open when a disc carries more than one of the same
    /// kind - Apple shipped CD-ROMs with two HFS volumes. 0-based, indexing the
    /// list `optical info` prints. Overrides `--filesystem`.
    #[arg(long = "filesystem-index", value_name = "N")]
    pub filesystem_index: Option<usize>,
}

fn run_du_verb(args: OpticalDuArgs) -> Result<()> {
    let format = if args.json {
        OutputFormat::Json
    } else {
        args.format
    };
    require_non_flat(format, "optical du")?;

    let info = crate::optical::open_disc_image(&args.source)
        .with_context(|| format!("opening {}", args.source.display()))?;
    let (inner, opened_fs) =
        open_selected_filesystem(&info, args.filesystem, args.filesystem_index)?;

    // Wrap the selected opticaldiscs filesystem in our adapter so the shared
    // `du` engine (both-fork sums + allocation-block rounding via the adapter's
    // allocation_unit) runs identically to the top-level `du` verb.
    // Label defaults to the inner filesystem's own volume name (see
    // `OpticalFilesystem::volume_label`).
    let mut fs = crate::fs::optical_fs::OpticalFilesystem::from_inner(inner, opened_fs, None)
        .map_err(|e| anyhow::anyhow!("opening disc filesystem: {e}"))?;

    crate::cli::verbs::du::emit_du(&mut fs, args.paths, args.depth, format)
}

// ---------------- info ----------------

#[derive(Debug, Args)]
pub struct InfoArgs {
    /// Optical disc image (.iso, .cue, .chd).
    pub source: PathBuf,
    /// Output format: `text` (default), `json`, or `yaml`.
    #[arg(long, value_enum, default_value_t = OutputFormat::Text)]
    pub format: OutputFormat,
}

#[derive(Debug, Serialize)]
struct Iso9660Info {
    volume_id: String,
    system_id: String,
    #[serde(skip_serializing_if = "Option::is_none")]
    publisher_id: Option<String>,
    #[serde(skip_serializing_if = "Option::is_none")]
    preparer_id: Option<String>,
    #[serde(skip_serializing_if = "Option::is_none")]
    application_id: Option<String>,
    #[serde(skip_serializing_if = "Option::is_none")]
    volume_creation_date: Option<String>,
    #[serde(skip_serializing_if = "Option::is_none")]
    volume_modification_date: Option<String>,
    volume_space_size: u32,
    logical_block_size: u16,
    has_rock_ridge: bool,
    has_joliet: bool,
    has_udf: bool,
}

#[derive(Debug, Serialize)]
struct HfsInfo {
    volume_name: String,
    #[serde(skip_serializing_if = "Option::is_none")]
    created: Option<String>,
    partition_table: String,
    ddr_present: bool,
}

/// A filesystem co-resident with the primary on a hybrid Mac/PC disc - the
/// Apple_HFS side an ISO 9660 primary otherwise hides. Mirrors
/// `opticaldiscs::detect::HybridFilesystem`.
/// One boot area for `optical info`: its selector token, label and file names.
#[derive(Debug, Serialize)]
struct BootAreaInfo {
    filesystem: String,
    label: String,
    files: Vec<String>,
}

#[derive(Debug, Serialize)]
struct HybridFsInfo {
    /// `hfs` or `hfsplus`.
    filesystem: String,
    #[serde(skip_serializing_if = "Option::is_none")]
    volume_name: Option<String>,
    /// Byte offset of the partition within the data track.
    partition_offset: u64,
}

/// A data track after the first and the filesystem on it (a BeOS CD's BFS volumes).
#[derive(Debug, Serialize)]
struct TrackFsInfo {
    track: u32,
    filesystem: String,
    #[serde(skip_serializing_if = "Option::is_none")]
    volume_name: Option<String>,
    size_bytes: u64,
    /// The `--filesystem-index` that opens it.
    filesystem_index: usize,
}

#[derive(Debug, Serialize)]
struct ElToritoInfo {
    present: bool,
    entries: Vec<BootEntryInfo>,
}

#[derive(Debug, Serialize)]
struct BootEntryInfo {
    #[serde(skip_serializing_if = "Option::is_none")]
    platform: Option<String>,
    bootable: bool,
    media_type: String,
    load_rba: u32,
    boot_image_size_bytes: u64,
    /// The filesystem *inside* the boot image, detected by rusty-backup's own
    /// engine - the crate hands over an opaque blob and we interpret it.
    #[serde(skip_serializing_if = "Option::is_none")]
    boot_image_filesystem: Option<String>,
    #[serde(skip_serializing_if = "Option::is_none")]
    boot_image_sha256: Option<String>,
    #[serde(skip_serializing_if = "Option::is_none")]
    id: Option<String>,
}

#[derive(Debug, Serialize)]
struct InfoPayload {
    image: String,
    /// Disc data size. For BIN/CUE this is the referenced BIN file(s), not the
    /// tiny CUE text; for a plain ISO/CHD it is the file itself.
    size_bytes: u64,
    /// Size of the sidecar `.cue`, when the image is a BIN/CUE pair and the cue
    /// exists. `None` for single-file containers.
    #[serde(skip_serializing_if = "Option::is_none")]
    cue_size_bytes: Option<u64>,
    container: String,
    filesystems: Vec<String>,
    /// Co-resident filesystems on a hybrid disc (the Mac HFS side beside an ISO
    /// 9660 primary). Empty for a single-filesystem disc.
    #[serde(skip_serializing_if = "Vec::is_empty")]
    hybrid_filesystems: Vec<HybridFsInfo>,
    #[serde(skip_serializing_if = "Vec::is_empty")]
    track_filesystems: Vec<TrackFsInfo>,
    /// Boot areas beside the disc's filesystem (HP LIF, PReP), each selectable by name.
    #[serde(skip_serializing_if = "Vec::is_empty")]
    boot_areas: Vec<BootAreaInfo>,
    #[serde(skip_serializing_if = "Vec::is_empty")]
    warnings: Vec<String>,
    #[serde(skip_serializing_if = "Option::is_none")]
    iso9660: Option<Iso9660Info>,
    #[serde(skip_serializing_if = "Option::is_none")]
    hfs: Option<HfsInfo>,
    #[serde(skip_serializing_if = "Option::is_none")]
    el_torito: Option<ElToritoInfo>,
}

fn run_info_verb(args: InfoArgs) -> Result<()> {
    require_non_flat(args.format, "optical info")?;
    let image = args.source.display().to_string();
    let size_bytes = std::fs::metadata(&args.source)
        .map(|m| m.len())
        .unwrap_or(0);

    // Opening detects container + filesystem. A hard I/O failure is an error;
    // an unrecognized/unsupported disc is DATA (exit 0 + a warning), because
    // this verb exists precisely to survive discs strict parsers reject.
    let info = match crate::optical::open_disc_image(&args.source) {
        Ok(i) => i,
        Err(opticaldiscs::OpticaldiscsError::Io(e)) => {
            bail!("reading {}: {e}", args.source.display());
        }
        Err(e) => {
            return emit_info(
                args.format,
                InfoPayload {
                    image,
                    size_bytes,
                    container: "unknown".to_string(),
                    cue_size_bytes: None,
                    filesystems: Vec::new(),
                    hybrid_filesystems: Vec::new(),
                    track_filesystems: Vec::new(),
                    boot_areas: Vec::new(),
                    warnings: vec![format!("unrecognized disc image: {e}")],
                    iso9660: None,
                    hfs: None,
                    el_torito: None,
                },
            );
        }
    };

    // For BIN/CUE, report the BIN data size (not the tiny CUE text the initial
    // `size_bytes` captured) plus the sidecar CUE size.
    let (size_bytes, cue_size_bytes) = optical_data_and_cue_sizes(&args.source, info.format);

    let mut warnings: Vec<String> = Vec::new();
    let mut reader = open_sector_reader(&info);
    if reader.is_none() && !matches!(info.format, opticaldiscs::DiscFormat::Iso) {
        warnings.push(format!(
            "raw-sector metadata (preparer id, El Torito) unavailable for the {} container",
            disc_format_token(info.format)
        ));
    }

    // A single borrow of the raw sector reader gathers everything needing
    // direct sector access: the preparer id, RR/Joliet/UDF presence, the LE/BE
    // consistency checks, and the El Torito boot catalog.
    let mut preparer_id = None;
    let mut has_rock_ridge = false;
    let mut has_joliet = false;
    let mut has_udf = false;
    if let Some(r) = reader.as_deref_mut() {
        if let Some(pvd) = info.pvd.as_ref() {
            if let Ok(sec) = r.read_sector(16) {
                if sec.len() >= 574 {
                    preparer_id = iso_trim(&String::from_utf8_lossy(&sec[446..574]));
                }
                if sec.len() >= 132 {
                    let sp_le = u32::from_le_bytes([sec[80], sec[81], sec[82], sec[83]]);
                    let sp_be = u32::from_be_bytes([sec[84], sec[85], sec[86], sec[87]]);
                    if sp_le != sp_be {
                        warnings.push(format!(
                            "PVD volume_space_size little/big-endian disagree ({sp_le} vs {sp_be}); using little-endian"
                        ));
                    }
                    let bs_le = u16::from_le_bytes([sec[128], sec[129]]);
                    let bs_be = u16::from_be_bytes([sec[130], sec[131]]);
                    if bs_le != bs_be {
                        warnings.push(format!(
                            "PVD logical_block_size little/big-endian disagree ({bs_le} vs {bs_be}); using little-endian"
                        ));
                    }
                }
            }
            has_rock_ridge = probe_rock_ridge(r, pvd);
            has_joliet = opticaldiscs::JolietVolumeDescriptor::find(r)
                .ok()
                .flatten()
                .is_some();
            has_udf = opticaldiscs::browse::udf::detect_udf(r);
        }
    }

    // El Torito: the crate parses the boot catalog into `info.el_torito`; per the
    // disc-layer / disk-image-layer boundary we (rusty-backup) hash each boot
    // image and detect its *nested* filesystem with our own engine.
    let el_torito = build_el_torito_info(info.el_torito.as_ref(), &mut reader);

    let iso9660 = info.pvd.as_ref().map(|pvd| Iso9660Info {
        volume_id: pvd.volume_id.trim().to_string(),
        system_id: iso_trim(&pvd.system_id).unwrap_or_default(),
        publisher_id: iso_trim(&pvd.publisher_id),
        preparer_id,
        application_id: iso_trim(&pvd.application_id),
        volume_creation_date: pvd.creation_date.as_ref().map(|d| d.to_iso8601()),
        volume_modification_date: pvd.modification_date.as_ref().map(|d| d.to_iso8601()),
        volume_space_size: pvd.volume_space_size,
        logical_block_size: pvd.logical_block_size,
        has_rock_ridge,
        has_joliet,
        has_udf,
    });

    // Partition table / HFS. Our own detector handles the zeroed-DDR case.
    let (partition_table, ddr_present, apm_has_hfs) = match probe_apple_map(&args.source) {
        Some(found) => found,
        None => ("none".to_string(), false, false),
    };
    let hfs = build_hfs_info(&info, partition_table, ddr_present);

    // Assemble the filesystems list from everything detected.
    let mut filesystems: Vec<String> = Vec::new();
    if let Some(pvd) = &info.pvd {
        add_fs(
            &mut filesystems,
            if pvd.high_sierra {
                "high_sierra"
            } else {
                "iso9660"
            },
        );
    }
    if let Some(iso) = &iso9660 {
        if iso.has_joliet {
            add_fs(&mut filesystems, "joliet");
        }
        if iso.has_udf {
            add_fs(&mut filesystems, "udf");
        }
    }
    if info.hfs_mdb.is_some() || apm_has_hfs {
        add_fs(&mut filesystems, "hfs");
    }
    if info.hfsplus_header.is_some() {
        add_fs(&mut filesystems, "hfsplus");
    }
    // Hybrid Mac/PC disc: opticaldiscs detects the Apple_HFS side that the ISO
    // 9660 primary hides. Surface it in the token list and as structured detail
    // so a user knows the Mac tree is there (and can reach it with the browse /
    // extract filesystem selector).
    let hybrid_filesystems: Vec<HybridFsInfo> = info
        .hybrid_filesystems
        .iter()
        .map(|h| {
            let token = fs_token(h.filesystem);
            add_fs(&mut filesystems, &token);
            HybridFsInfo {
                filesystem: token,
                volume_name: h.volume_label.clone(),
                partition_offset: h.partition_offset,
            }
        })
        .collect();
    let track_filesystems: Vec<TrackFsInfo> = info
        .track_filesystems
        .iter()
        .enumerate()
        .map(|(i, t)| {
            let token = fs_token(t.filesystem);
            add_fs(&mut filesystems, &token);
            TrackFsInfo {
                track: t.track,
                filesystem: token,
                volume_name: t.volume_label.clone(),
                size_bytes: t.bytes,
                filesystem_index: info.hybrid_filesystems.len() + i,
            }
        })
        .collect();
    // A non-ISO, non-HFS primary (EFS / UFS / ODS-2 / game formats).
    if info.pvd.is_none() && info.hfs_mdb.is_none() && info.hfsplus_header.is_none() {
        let token = fs_token(info.filesystem);
        if token != "unknown" {
            add_fs(&mut filesystems, &token);
        }
    }
    let boot_areas: Vec<BootAreaInfo> = crate::optical::boot_area::detect(&args.source)
        .into_iter()
        .map(|a| {
            let token = match a.kind {
                crate::optical::boot_area::BootAreaKind::Lif => "lif",
                crate::optical::boot_area::BootAreaKind::Prep => "prep",
            };
            add_fs(&mut filesystems, token);
            BootAreaInfo {
                filesystem: token.to_string(),
                label: a.label,
                files: a.files.into_iter().map(|f| f.name).collect(),
            }
        })
        .collect();
    if filesystems.is_empty() {
        warnings.push("no supported filesystem identified on this image".to_string());
    }

    emit_info(
        args.format,
        InfoPayload {
            image,
            size_bytes,
            container: disc_format_token(info.format),
            cue_size_bytes,
            filesystems,
            hybrid_filesystems,
            track_filesystems,
            boot_areas,
            warnings,
            iso9660,
            hfs,
            el_torito,
        },
    )
}

fn add_fs(list: &mut Vec<String>, token: &str) {
    if !list.iter().any(|x| x == token) {
        list.push(token.to_string());
    }
}

/// Lowercase machine token for the container format (`iso`, `bincue`, `chd`, ...).
fn disc_format_token(f: opticaldiscs::DiscFormat) -> String {
    use opticaldiscs::DiscFormat as F;
    // Chosen tokens, not Debug names, so a variant rename upstream can't change the JSON (LOP-016).
    let t = match f {
        F::Iso => "iso",
        F::BinCue => "bincue",
        F::Chd => "chd",
        F::MdsMdf => "mdsmdf",
        F::Gdi => "gdi",
        F::Nintendo => "nintendo",
        F::Cso => "cso",
        F::Gz => "gz",
        F::CloneCd => "clonecd",
        F::Nrg => "nrg",
        F::DiscJuggler => "discjuggler",
        F::Mdx => "mdx",
    };
    t.to_string()
}

/// A raw sector reader for the raw-PVD / El Torito reads, for the containers we
/// can address directly. `None` (with a warning) for the rest - the
/// `DiscImageInfo`-derived fields still populate.
fn open_sector_reader(
    info: &opticaldiscs::detect::DiscImageInfo,
) -> Option<Box<dyn opticaldiscs::SectorReader>> {
    match info.format {
        opticaldiscs::DiscFormat::Iso => {
            opticaldiscs::sector_reader::IsoSectorReader::new(&info.path)
                .ok()
                .map(|r| Box::new(r) as Box<dyn opticaldiscs::SectorReader>)
        }
        _ => None,
    }
}

/// Detect the partition table with our own engine (which handles zeroed DDRs).
/// Resolve the disc *data* size and the sidecar `.cue` size for `optical info`.
///
/// A BIN/CUE image passed by its `.cue` would otherwise report the CUE's tiny
/// text size as "the disc" - misleading for a multi-hundred-MB rip. Here
/// `size_bytes` becomes the referenced BIN file(s) (summed, de-duplicated for
/// multi-FILE cues) and the CUE is reported alongside. Every other container is
/// a single file with no cue.
fn optical_data_and_cue_sizes(
    source: &Path,
    format: opticaldiscs::DiscFormat,
) -> (u64, Option<u64>) {
    let file_size = std::fs::metadata(source).map(|m| m.len()).unwrap_or(0);
    if format != opticaldiscs::DiscFormat::BinCue {
        return (file_size, None);
    }
    // Locate the .cue: the source itself, or the sibling of a .bin.
    let cue_path = if source
        .extension()
        .is_some_and(|e| e.eq_ignore_ascii_case("cue"))
    {
        Some(source.to_path_buf())
    } else {
        let stem = source.file_stem().unwrap_or_default();
        let sibling = source.with_file_name(format!("{}.cue", stem.to_string_lossy()));
        sibling.exists().then_some(sibling)
    };
    let Some(cue_path) = cue_path else {
        return (file_size, None); // a bare .bin with no cue beside it
    };
    let cue_size = std::fs::metadata(&cue_path).map(|m| m.len()).ok();
    // Sum the unique BIN file(s) the cue references (opticaldiscs resolves each
    // path, including the stem fallback for a mismatched FILE line).
    let data_size = opticaldiscs::bincue::parse_cue_tracks(&cue_path)
        .ok()
        .map(|tracks| {
            let mut seen = std::collections::HashSet::new();
            tracks
                .iter()
                .filter(|t| seen.insert(t.bin_path.clone()))
                .map(|t| std::fs::metadata(&t.bin_path).map(|m| m.len()).unwrap_or(0))
                .sum::<u64>()
        })
        .filter(|&n| n > 0)
        .unwrap_or(file_size);
    (data_size, cue_size)
}

/// An Apple map on a flat image: (scheme name, DDR present, has an HFS partition).
fn probe_apple_map(path: &Path) -> Option<(String, bool, bool)> {
    use crate::partition::PartitionTable;
    let f = std::fs::File::open(path).ok()?;
    let mut r = std::io::BufReader::new(f);
    match PartitionTable::detect(&mut r) {
        Ok(PartitionTable::Apm(apm)) => {
            let hfs = apm
                .entries
                .iter()
                .any(|e| e.partition_type.to_ascii_uppercase().contains("HFS"));
            Some(("APM".to_string(), apm.ddr_present, hfs))
        }
        Ok(PartitionTable::ApmTs(map)) => {
            let hfs = map.entries.iter().any(|e| e.is_hfs());
            Some(("APM-TS".to_string(), true, hfs))
        }
        _ => None,
    }
}

fn iso_trim(s: &str) -> Option<String> {
    let t = s.trim_end_matches([' ', '\0']).trim().to_string();
    (!t.is_empty()).then_some(t)
}

/// Probe the root directory's `.` record System-Use area for SUSP/Rock Ridge.
fn probe_rock_ridge(
    reader: &mut dyn opticaldiscs::SectorReader,
    pvd: &opticaldiscs::PrimaryVolumeDescriptor,
) -> bool {
    let dir = match reader.read_sector(pvd.root_directory_lba as u64) {
        Ok(d) => d,
        Err(_) => return false,
    };
    if dir.len() < 34 {
        return false;
    }
    let rec_len = dir[0] as usize;
    let name_len = dir[32] as usize;
    let mut su_start = 33 + name_len;
    if su_start % 2 == 1 {
        su_start += 1; // pad to even
    }
    if rec_len < 34 || rec_len > dir.len() || su_start >= rec_len {
        return false;
    }
    opticaldiscs::browse::rockridge::detect(&dir[su_start..rec_len])
}

fn platform_token(p: &opticaldiscs::Platform) -> String {
    use opticaldiscs::Platform as P;
    match p {
        P::X86 => "x86".to_string(),
        P::PowerPc => "ppc".to_string(),
        P::Mac => "mac".to_string(),
        P::Efi => "efi".to_string(),
        P::Other(v) => format!("0x{v:02x}"),
    }
}

fn media_type_token(m: &opticaldiscs::BootMediaType) -> String {
    use opticaldiscs::BootMediaType as M;
    match m {
        M::NoEmulation => "no_emulation".to_string(),
        M::Floppy1_2M => "floppy_1.2m".to_string(),
        M::Floppy1_44M => "floppy_1.44m".to_string(),
        M::Floppy2_88M => "floppy_2.88m".to_string(),
        M::HardDisk => "hard_disk".to_string(),
        M::Other(v) => format!("0x{v:02x}"),
    }
}

/// Detect the filesystem *inside* a boot image, using rusty-backup's own disk
/// engine - a floppy-emulation image is a FAT superfloppy; an HDD-emulation
/// image carries a partition table. Returns a short token / summary.
fn detect_boot_image_fs(bytes: &[u8]) -> Option<String> {
    use crate::partition::PartitionTable;
    let mut cur = std::io::Cursor::new(bytes);
    let pt = PartitionTable::detect(&mut cur).ok()?;
    match &pt {
        PartitionTable::None { fs_hint, .. } => Some(fs_hint.to_ascii_lowercase()),
        _ => {
            let types: Vec<String> = pt
                .partitions()
                .iter()
                .map(|p| p.type_name.clone())
                .filter(|t| !t.is_empty())
                .collect();
            Some(if types.is_empty() {
                pt.type_name().to_string()
            } else {
                types.join(", ")
            })
        }
    }
}

/// Build the `info` El Torito section from the crate's parsed boot catalog.
/// The crate owns the catalog; we (the disk-image layer) hash each boot image
/// and interpret its nested filesystem.
fn build_el_torito_info(
    catalog: Option<&opticaldiscs::ElTorito>,
    reader: &mut Option<Box<dyn opticaldiscs::SectorReader>>,
) -> Option<ElToritoInfo> {
    let catalog = catalog?;
    let mut entries = Vec::with_capacity(catalog.entries.len());
    for e in &catalog.entries {
        // Read the boot image blob once; hash it and detect its nested FS.
        let (sha256, fs) = match reader.as_deref_mut() {
            Some(r) => match opticaldiscs::read_boot_image(r, e) {
                Ok(bytes) if !bytes.is_empty() => (
                    Some(hex_lower(&Sha256::digest(&bytes))),
                    detect_boot_image_fs(&bytes),
                ),
                _ => (None, None),
            },
            None => (None, None),
        };
        entries.push(BootEntryInfo {
            platform: Some(platform_token(&e.platform)),
            bootable: e.bootable,
            media_type: media_type_token(&e.media_type),
            load_rba: e.load_rba,
            boot_image_size_bytes: e.image_size,
            boot_image_filesystem: fs,
            boot_image_sha256: sha256,
            id: e.id.clone(),
        });
    }
    Some(ElToritoInfo {
        present: true,
        entries,
    })
}

fn mac_date_string(mac_secs: u32) -> Option<String> {
    if mac_secs == 0 {
        return None;
    }
    let unix = mac_secs as i64 - 2_082_844_800;
    chrono::DateTime::from_timestamp(unix, 0)
        .map(|dt| dt.naive_utc().format("%Y-%m-%dT%H:%M:%S").to_string())
}

fn build_hfs_info(
    info: &opticaldiscs::detect::DiscImageInfo,
    partition_table: String,
    ddr_present: bool,
) -> Option<HfsInfo> {
    if let Some(mdb) = &info.hfs_mdb {
        return Some(HfsInfo {
            volume_name: mdb.volume_name.clone(),
            created: mac_date_string(mdb.creation_date),
            partition_table,
            ddr_present,
        });
    }
    if let Some(h) = &info.hfsplus_header {
        return Some(HfsInfo {
            volume_name: info.volume_label.clone().unwrap_or_default(),
            created: mac_date_string(h.create_date),
            partition_table,
            ddr_present,
        });
    }
    None
}

fn emit_info(format: OutputFormat, payload: InfoPayload) -> Result<()> {
    if format.is_structured() {
        return emit_envelope(format, &Envelope::ok(payload));
    }
    // Human text.
    println!("Image:       {}", payload.image);
    println!("Size:        {}", format_size(payload.size_bytes));
    if let Some(cue) = payload.cue_size_bytes {
        println!("Cue:         {}", format_size(cue));
    }
    println!("Container:   {}", payload.container);
    println!(
        "Filesystems: {}",
        if payload.filesystems.is_empty() {
            "(none recognized)".to_string()
        } else {
            payload.filesystems.join(", ")
        }
    );
    if let Some(iso) = &payload.iso9660 {
        println!("ISO 9660:");
        println!("  Volume id:   {}", iso.volume_id);
        if let Some(p) = &iso.preparer_id {
            println!("  Preparer:    {p}");
        }
        if let Some(d) = &iso.volume_creation_date {
            println!("  Created:     {d}");
        }
        println!(
            "  Space size:  {} blocks x {} B",
            iso.volume_space_size, iso.logical_block_size
        );
        println!(
            "  Extensions:  rock_ridge={} joliet={} udf={}",
            iso.has_rock_ridge, iso.has_joliet, iso.has_udf
        );
    }
    if let Some(hfs) = &payload.hfs {
        println!("HFS:");
        println!("  Volume:      {}", hfs.volume_name);
        println!(
            "  Partitions:  {} (ddr_present={})",
            hfs.partition_table, hfs.ddr_present
        );
    }
    if !payload.hybrid_filesystems.is_empty() {
        println!("Hybrid (Mac side):");
        for h in &payload.hybrid_filesystems {
            println!(
                "  {}  volume {:?}  @ offset {}",
                h.filesystem,
                h.volume_name.as_deref().unwrap_or("(unnamed)"),
                h.partition_offset
            );
        }
        println!("  browse with: optical browse --filesystem hfs <image>");
    }
    if !payload.track_filesystems.is_empty() {
        println!("Data tracks:");
        for t in &payload.track_filesystems {
            println!(
                "  track {}  {}  volume {:?}  {} MiB  (--filesystem-index {})",
                t.track,
                t.filesystem,
                t.volume_name.as_deref().unwrap_or("(unnamed)"),
                t.size_bytes >> 20,
                t.filesystem_index
            );
        }
    }
    for b in &payload.boot_areas {
        println!("{}: {}", b.label, b.files.join(", "));
        println!(
            "  browse with: optical browse --filesystem {} <image>",
            b.filesystem
        );
    }
    if let Some(et) = &payload.el_torito {
        println!("El Torito: {} boot image(s)", et.entries.len());
        for (i, e) in et.entries.iter().enumerate() {
            println!(
                "  [{i}] platform={} bootable={} media={} image={} fs={}",
                e.platform.as_deref().unwrap_or("?"),
                e.bootable,
                e.media_type,
                format_size(e.boot_image_size_bytes),
                e.boot_image_filesystem.as_deref().unwrap_or("?"),
            );
        }
    }
    for w in &payload.warnings {
        log_stderr(format!("warning: {w}"));
    }
    Ok(())
}

// ---------------- extract ----------------

pub use super::get::CliResourceForkMode;

#[derive(Debug, Args)]
pub struct ExtractArgs {
    /// Optical disc image (.iso, .cue, .chd).
    pub source: PathBuf,

    /// Destination folder (created if absent). Mutually exclusive with
    /// `--tar`; exactly one of the two is required.
    #[arg(long, required_unless_present = "tar", conflicts_with = "tar")]
    pub to: Option<PathBuf>,

    /// Write a `.tar` / `.tar.gz` / `.tar.zst` instead of loose files.
    ///
    /// The faithful option for archiving: a tar entry carries the POSIX mode,
    /// uid and gid a Rock Ridge / HFS+ / EFS disc records, and its symlinks,
    /// which a host without them (Windows without the privilege) can't hold.
    /// Compression follows the extension.
    #[arg(long = "tar", value_name = "FILE")]
    pub tar: Option<PathBuf>,

    /// Extract only this path from the disc instead of the whole tree.
    /// Disc-relative, e.g. `/DOCS/README.TXT` or `/DOCS`. A file extracts on
    /// its own; a directory extracts the files directly inside it, and its
    /// subdirectories too when `--recursive` is given.
    #[arg(long = "path", value_name = "PATH")]
    pub path: Option<String>,

    /// Include subdirectories when `--path` names a directory. Whole-disc
    /// extraction (no `--path`) always recurses and ignores this.
    #[arg(long = "recursive", short = 'r')]
    pub recursive: bool,

    /// Apply the POSIX mode a disc records (Rock Ridge, HFS+, EFS) to the
    /// extracted files. Unix hosts only - on Windows the bits have nowhere to
    /// go, so use `--tar`, which carries them regardless of host.
    #[arg(long = "preserve-permissions")]
    pub preserve_permissions: bool,

    /// How to handle HFS resource forks. Ignored on non-HFS discs; `--tar` keeps data forks only.
    /// Defaults to `appledouble`, or `[optical] resource-forks` from
    /// the config file when set.
    #[arg(long = "resource-forks", value_enum)]
    pub resource_forks: Option<CliResourceForkMode>,

    /// What to do when two names on a **case-sensitive** disc (UFS, NeXT,
    /// Rock Ridge, ...) collide only by case on a **case-insensitive**
    /// destination (e.g. macOS). Defaults to `rename`, or `[optical]
    /// on-collision` from the config. Ignored when the destination is
    /// case-sensitive - everything extracts verbatim there.
    #[arg(long = "on-collision", value_enum)]
    pub on_collision: Option<CliCaseCollisionMode>,

    /// What to do when an entry can't be extracted (a read error, a file the
    /// destination refuses). `ask` prompts on the terminal: skip it, continue
    /// with all errors, or stop. Defaults to `ask` when stdin and stderr are
    /// a terminal, otherwise `stop`. Ignored with `--tar`.
    #[arg(long = "on-error", value_enum)]
    pub on_error: Option<CliOnError>,

    /// Which filesystem to extract from on a hybrid Mac/PC disc. `auto`
    /// (default) uses the primary (ISO 9660); `hfs` extracts the Apple HFS
    /// side; `iso` forces the ISO 9660 tree. See `optical info`.
    #[arg(long = "filesystem", value_enum, default_value_t = FilesystemSelect::Auto)]
    pub filesystem: FilesystemSelect,

    /// Which filesystem to open when a disc carries more than one of the same
    /// kind - Apple shipped CD-ROMs with two HFS volumes. 0-based, indexing the
    /// list `optical info` prints. Overrides `--filesystem`.
    #[arg(long = "filesystem-index", value_name = "N")]
    pub filesystem_index: Option<usize>,

    /// With `--tar`: replace the tar file if it already exists.
    #[arg(long)]
    pub overwrite: bool,
}

/// What `optical extract --to` does when an entry fails.
#[derive(Debug, Clone, Copy, PartialEq, Eq, ValueEnum)]
pub enum CliOnError {
    /// Ask on the terminal for each failure: skip, continue with all errors, or stop.
    Ask,
    /// Skip every failed entry (each named on stderr, then listed in a summary).
    Skip,
    /// Stop at the first failure; what was written stays.
    Stop,
}

impl CliOnError {
    /// `ask` on an interactive terminal (stdin and stderr), otherwise `stop`.
    fn default_for_terminal() -> Self {
        use std::io::IsTerminal;
        match std::io::stdin().is_terminal() && std::io::stderr().is_terminal() {
            true => CliOnError::Ask,
            false => CliOnError::Stop,
        }
    }
}

/// How to resolve case-insensitive filename collisions during extraction.
#[derive(Debug, Clone, Copy, ValueEnum)]
pub enum CliCaseCollisionMode {
    /// Disambiguate by appending `~N` to later colliding names (nothing lost).
    Rename,
    /// Skip later colliding entries (log a warning).
    Skip,
    /// Treat a collision as a hard error (the old strict behaviour).
    Fail,
}

fn run_extract_verb(args: ExtractArgs) -> Result<()> {
    let info = crate::optical::open_disc_image(&args.source)
        .with_context(|| format!("opening {}", args.source.display()))?;
    let (mut fs, opened_fs) =
        open_selected_filesystem(&info, args.filesystem, args.filesystem_index)?;
    let root = fs
        .root()
        .map_err(|e| anyhow::anyhow!("reading root: {e}"))?;

    // Resolve --path before anything is created, so naming a path that is not
    // on the disc fails without leaving an empty destination behind.
    let target = match args.path.as_deref() {
        None => None,
        Some(p) => Some(resolve_disc_path(&mut *fs, &root, p)?),
    };

    if let Some(tar_path) = args.tar.clone() {
        // Creating the tar truncates it, so the disc being read must not be the output (LOP-004).
        if crate::model::same_file(&tar_path, &args.source) {
            bail!(
                "{} is the disc being read; write the tar elsewhere",
                tar_path.display()
            );
        }
        crate::cli::outputs::check_new_output(&tar_path, args.overwrite)?;
        return extract_to_tar(&mut *fs, &root, target.as_ref(), &args, &tar_path);
    }
    let to = args
        .to
        .clone()
        .expect("clap requires --to unless --tar is given");
    std::fs::create_dir_all(&to).with_context(|| format!("creating {}", to.display()))?;

    let rf_mode = args
        .resource_forks
        .or_else(|| {
            crate::cli::logging::loaded_config()
                .and_then(|c| c.get("optical", "resource-forks"))
                .and_then(parse_resource_fork_mode)
        })
        .unwrap_or(CliResourceForkMode::Appledouble);
    log_stderr(format!(
        "rb-cli optical extract: {} -> {} (resource forks: {:?})",
        args.source.display(),
        to.display(),
        rf_mode
    ));

    let collision = args
        .on_collision
        .map(CaseCollisionMode::from)
        .or_else(|| {
            crate::cli::logging::loaded_config()
                .and_then(|c| c.get("optical", "on-collision"))
                .and_then(parse_collision_mode)
        })
        .unwrap_or(CaseCollisionMode::Rename);

    let mut opts = rb_fsexporter::Options::new(rf_mode.into());
    // Only disambiguate when the destination genuinely can't tell the names apart; on a
    // case-sensitive host everything extracts verbatim.
    opts.case_collision = match rb_fsexporter::folds_case(&to) {
        true => Some(collision.into()),
        false => None,
    };
    // No --path means the whole disc, which has always recursed.
    opts.recursive = args.path.is_none() || args.recursive;
    opts.posix_modes = args.preserve_permissions;
    opts.volume_folder = false;

    let mut rfs =
        crate::fs::optical_fs::OpticalFilesystem::from_inner(fs, opened_fs.to_string(), None)
            .map_err(|e| anyhow::anyhow!("reading root: {e}"))?
            .with_extract_metadata();
    let start = match &target {
        Some(t) => t.path.clone(),
        None => root.path.clone(),
    };
    let start = rfs
        .entry_at(start.as_str())
        .map_err(|e| anyhow::anyhow!("{start}: {e}"))?;
    let mut host = CliExtractHost::new(
        args.on_error
            .unwrap_or_else(CliOnError::default_for_terminal),
    );
    // A named file extracts on its own; a named directory extracts its contents into --to
    // rather than recreating the directory itself, as `cp -r DIR/. DEST` does.
    let result = match start.is_directory() {
        true => rb_fsexporter::extract_contents(&mut rfs, &start, &to, &opts, &mut host),
        false => rb_fsexporter::extract(&mut rfs, &start, &to, &opts, &mut host),
    };
    let count = match result {
        Ok(done) => done.files,
        Err(_) if host.stopped.is_some() => host.wrote,
        Err(e) => {
            log_stderr(format!("warning: skipping {}: {e:#}", start.path));
            host.errors += 1;
            host.wrote
        }
    };

    let mut summary = format!("extracted {count} entry/entries");
    if host.skipped > 0 {
        summary.push_str(&format!(", skipped {}", host.skipped));
    }
    if host.errors > 0 {
        summary.push_str(&format!(", {} error(s)", host.errors));
    }
    log_stderr(summary);
    if !host.failed.is_empty() {
        log_stderr(format!("skipped {} entry/entries:", host.failed.len()));
        for f in &host.failed {
            log_stderr(format!("  {f}"));
        }
    }
    if let Some(at) = host.stopped {
        anyhow::bail!("extraction stopped at {at}");
    }

    // Every error is a failure the script must see, after what did extract is kept; that covers
    // a refused name under `--on-collision fail`, which used to exit 0 (LOP-009).
    if host.errors > 0 {
        anyhow::bail!(
            "extraction finished with {} error(s); {count} entry/entries written",
            host.errors
        );
    }
    Ok(())
}

/// What `optical extract` reports while the extractor runs: skips and errors, on stderr; a
/// failed entry is asked about, skipped or stops the run per `--on-error`.
struct CliExtractHost {
    on_error: CliOnError,
    skipped: u64,
    errors: u64,
    wrote: usize,
    /// Each entry skipped after an error, with the error, for the summary.
    failed: Vec<String>,
    /// The entry (and its error) the run stopped at.
    stopped: Option<String>,
}

impl CliExtractHost {
    fn new(on_error: CliOnError) -> Self {
        CliExtractHost {
            on_error,
            skipped: 0,
            errors: 0,
            wrote: 0,
            failed: Vec::new(),
            stopped: None,
        }
    }
}

/// Ask on stderr what to do about a failed entry; end of input stops.
fn ask_entry_failed(path: &str, err: &anyhow::Error) -> rb_fsexporter::ErrorChoice {
    use rb_fsexporter::ErrorChoice;
    use std::io::{BufRead, Write};
    eprintln!("Could not extract {path}: {err:#}");
    let stdin = std::io::stdin();
    loop {
        eprint!("[s]kip, [c]ontinue with all errors, s[t]op? ");
        let _ = std::io::stderr().flush();
        let mut line = String::new();
        match stdin.lock().read_line(&mut line) {
            Ok(0) | Err(_) => return ErrorChoice::Stop,
            Ok(_) => {}
        }
        match line.trim().to_ascii_lowercase().as_str() {
            "s" | "skip" => return ErrorChoice::Skip,
            "c" | "continue" => return ErrorChoice::SkipAll,
            "t" | "stop" => return ErrorChoice::Stop,
            _ => {}
        }
    }
}

impl rb_fsexporter::Host for CliExtractHost {
    fn wrote(
        &mut self,
        _entry: &disk_core::entry::FileEntry,
        _bytes: u64,
        total: &rb_fsexporter::Summary,
    ) {
        self.wrote = total.files;
    }

    fn on_error(
        &mut self,
        entry: &disk_core::entry::FileEntry,
        err: &anyhow::Error,
    ) -> Option<rb_fsexporter::ErrorChoice> {
        use rb_fsexporter::ErrorChoice;
        let choice = match self.on_error {
            CliOnError::Skip => ErrorChoice::SkipAll,
            CliOnError::Stop => ErrorChoice::Stop,
            CliOnError::Ask => ask_entry_failed(entry.path.as_str(), err),
        };
        match choice {
            ErrorChoice::SkipAll => self.on_error = CliOnError::Skip,
            ErrorChoice::Stop => self.stopped = Some(format!("{}: {err:#}", entry.path)),
            ErrorChoice::Skip => {}
        }
        Some(choice)
    }

    fn special(&mut self, entry: &disk_core::entry::FileEntry) {
        let kind = entry.special_type.as_deref().unwrap_or("unknown kind");
        log_stderr(format!("  skip special file: {} ({kind})", entry.path));
    }

    fn failed(&mut self, entry: &disk_core::entry::FileEntry, err: &anyhow::Error) {
        log_stderr(format!("warning: skipping {}: {err:#}", entry.path));
        self.failed.push(format!("{}: {err:#}", entry.path));
        self.errors += 1;
    }

    fn collision(&mut self, name: &str, outcome: rb_fsexporter::Collision<'_>) {
        match outcome {
            rb_fsexporter::Collision::Refused => {
                log_stderr(format!(
                    "warning: name collision (case-insensitive destination): {name} - skipping (use --on-collision rename to keep both)"
                ));
                self.errors += 1;
            }
            rb_fsexporter::Collision::Skipped => {
                log_stderr(format!("warning: skipping case-collision: {name}"));
                self.skipped += 1;
            }
            rb_fsexporter::Collision::Renamed(to) => {
                log_stderr(format!("info: case-collision: {name} -> {to}"));
            }
        }
    }
}

/// How to resolve case-insensitive filename collisions (core enum).
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
enum CaseCollisionMode {
    Rename,
    Skip,
    Fail,
}

impl From<CliCaseCollisionMode> for CaseCollisionMode {
    fn from(m: CliCaseCollisionMode) -> Self {
        match m {
            CliCaseCollisionMode::Rename => CaseCollisionMode::Rename,
            CliCaseCollisionMode::Skip => CaseCollisionMode::Skip,
            CliCaseCollisionMode::Fail => CaseCollisionMode::Fail,
        }
    }
}

impl From<CaseCollisionMode> for rb_fsexporter::CaseCollision {
    fn from(m: CaseCollisionMode) -> Self {
        match m {
            CaseCollisionMode::Rename => rb_fsexporter::CaseCollision::Rename,
            CaseCollisionMode::Skip => rb_fsexporter::CaseCollision::Skip,
            CaseCollisionMode::Fail => rb_fsexporter::CaseCollision::Fail,
        }
    }
}

fn parse_collision_mode(s: &str) -> Option<CaseCollisionMode> {
    match s.trim().to_ascii_lowercase().as_str() {
        "rename" => Some(CaseCollisionMode::Rename),
        "skip" => Some(CaseCollisionMode::Skip),
        "fail" => Some(CaseCollisionMode::Fail),
        _ => None,
    }
}

/// Walk `/A/B/C` from the disc root to the entry it names.
///
/// Falls back to a case-insensitive match: ISO 9660 upper-cases names, while
/// the user reads them off `optical browse` in whatever case the Joliet or
/// Rock Ridge tree reported.
fn resolve_disc_path(
    fs: &mut dyn opticaldiscs::browse::filesystem::Filesystem,
    root: &opticaldiscs::browse::entry::FileEntry,
    path: &str,
) -> Result<opticaldiscs::browse::entry::FileEntry> {
    let mut current = root.clone();
    let mut walked = String::new();
    for component in path.split('/').filter(|c| !c.is_empty() && *c != ".") {
        let children = fs
            .list_directory(&current)
            .map_err(|e| anyhow::anyhow!("listing {}: {e}", walked))?;
        let hit = children.iter().find(|c| c.name == component).or_else(|| {
            children
                .iter()
                .find(|c| c.name.eq_ignore_ascii_case(component))
        });
        current = match hit {
            Some(c) => c.clone(),
            None => {
                return Err(crate::cli::exit::not_found(format!(
                    "{}/{} is not on this disc",
                    walked, component
                )))
            }
        };
        walked.push('/');
        walked.push_str(component);
    }
    Ok(current)
}

/// Archive to `.tar` / `.tar.gz` / `.tar.zst`, carrying mode, uid, gid and
/// symlinks - the metadata plain extraction drops on a host that cannot store
/// it. Compression follows the extension.
fn extract_to_tar(
    fs: &mut dyn opticaldiscs::browse::filesystem::Filesystem,
    root: &opticaldiscs::browse::entry::FileEntry,
    target: Option<&opticaldiscs::browse::entry::FileEntry>,
    args: &ExtractArgs,
    out: &Path,
) -> Result<()> {
    let recursive = args.path.is_none() || args.recursive;
    // A tar holds data forks only, so asking for forks there is refused, not ignored (LOP-011).
    if args
        .resource_forks
        .is_some_and(|m| !matches!(m, CliResourceForkMode::DataOnly))
    {
        bail!("--tar keeps data forks only; extract with --to to keep resource forks");
    }
    let file = std::fs::File::create(out).with_context(|| format!("creating {}", out.display()))?;
    // Only a tar this run created is removed on failure, never a file it could not open.
    let made = write_tar(fs, root, target, recursive, out, file);
    if made.is_err() {
        let _ = std::fs::remove_file(out);
    }
    let count = made?;
    log_stderr(format!(
        "rb-cli optical extract: {} -> {} ({count} entry/entries)",
        args.source.display(),
        out.display()
    ));
    Ok(())
}

/// Fill a created tar, compressed by its extension; returns the entry count.
fn write_tar(
    fs: &mut dyn opticaldiscs::browse::filesystem::Filesystem,
    root: &opticaldiscs::browse::entry::FileEntry,
    target: Option<&opticaldiscs::browse::entry::FileEntry>,
    recursive: bool,
    out: &Path,
    file: std::fs::File,
) -> Result<u64> {
    let name = out.to_string_lossy().to_ascii_lowercase();
    let mut count = 0u64;

    // Each arm finishes its own builder: `tar::Builder` is generic over the
    // writer and the compressors do not share an object-safe trait.
    if name.ends_with(".tar.gz") || name.ends_with(".tgz") {
        let enc = flate2::write::GzEncoder::new(file, flate2::Compression::default());
        let mut b = tar::Builder::new(enc);
        tar_walk(fs, root, target, recursive, &mut b, &mut count)?;
        b.into_inner()?.finish()?;
    } else if name.ends_with(".tar.zst") || name.ends_with(".tzst") {
        // Through the backend shim, not the `zstd` crate: the MiSTer armv7 build
        // has `optical` on and `native-zstd` off (it uses `pure-zstd`), so naming
        // the C crate here fails to compile there. `fs_tar::tar_export` does the same
        // job the same way.
        let enc = crate::rbformats::zstd_compat::ZstdEncoder::new(file, 0)
            .context("init zstd encoder")?;
        let mut b = tar::Builder::new(enc);
        tar_walk(fs, root, target, recursive, &mut b, &mut count)?;
        b.into_inner()?.finish().context("finishing zstd stream")?;
    } else {
        let mut b = tar::Builder::new(file);
        tar_walk(fs, root, target, recursive, &mut b, &mut count)?;
        b.into_inner()?;
    }
    Ok(count)
}

fn tar_walk<W: std::io::Write>(
    fs: &mut dyn opticaldiscs::browse::filesystem::Filesystem,
    root: &opticaldiscs::browse::entry::FileEntry,
    target: Option<&opticaldiscs::browse::entry::FileEntry>,
    recursive: bool,
    builder: &mut tar::Builder<W>,
    count: &mut u64,
) -> Result<()> {
    use opticaldiscs::browse::entry::EntryType;
    let start = match target {
        Some(t) if t.entry_type == EntryType::File => {
            let n = t.name.clone();
            return tar_add(fs, t, &n, builder, count);
        }
        Some(t) => t,
        None => root,
    };
    for child in fs
        .list_directory(start)
        .map_err(|e| anyhow::anyhow!("list_directory: {e}"))?
    {
        let n = child.name.clone();
        tar_add_tree(fs, &child, &n, recursive, builder, count)?;
    }
    Ok(())
}

fn tar_add_tree<W: std::io::Write>(
    fs: &mut dyn opticaldiscs::browse::filesystem::Filesystem,
    entry: &opticaldiscs::browse::entry::FileEntry,
    rel: &str,
    recursive: bool,
    builder: &mut tar::Builder<W>,
    count: &mut u64,
) -> Result<()> {
    use opticaldiscs::browse::entry::EntryType;
    if entry.entry_type == EntryType::Directory {
        if !recursive {
            return Ok(());
        }
        for child in fs
            .list_directory(entry)
            .map_err(|e| anyhow::anyhow!("list_directory: {e}"))?
        {
            let sub = format!("{rel}/{}", child.name);
            tar_add_tree(fs, &child, &sub, recursive, builder, count)?;
        }
        return Ok(());
    }
    tar_add(fs, entry, rel, builder, count)
}

fn tar_add<W: std::io::Write>(
    fs: &mut dyn opticaldiscs::browse::filesystem::Filesystem,
    entry: &opticaldiscs::browse::entry::FileEntry,
    rel: &str,
    builder: &mut tar::Builder<W>,
    count: &mut u64,
) -> Result<()> {
    let mut header = tar::Header::new_gnu();
    // A symlink carries its target, not its bytes; storing the bytes would
    // silently turn a link into a copy.
    if let Some(link) = &entry.symlink_target {
        header.set_entry_type(tar::EntryType::Symlink);
        header.set_size(0);
        set_tar_meta(&mut header, entry);
        header.set_cksum();
        builder.append_link(&mut header, rel, link)?;
        *count += 1;
        return Ok(());
    }
    // Streamed a chunk at a time: a DVD's 4 GB file never sits in memory whole (LOP-003).
    header.set_size(entry.size);
    set_tar_meta(&mut header, entry);
    header.set_cksum();
    let reader = RangeReader {
        fs,
        entry,
        off: 0,
        buf: Vec::new(),
        at: 0,
    };
    builder
        .append_data(&mut header, rel, reader)
        .with_context(|| format!("adding {} to the tar", entry.path))?;
    *count += 1;
    Ok(())
}

/// A disc file read through `read_file_range`, [`HASH_CHUNK`] bytes at a time.
struct RangeReader<'a> {
    fs: &'a mut dyn opticaldiscs::browse::filesystem::Filesystem,
    entry: &'a opticaldiscs::browse::entry::FileEntry,
    off: u64,
    buf: Vec<u8>,
    at: usize,
}

impl std::io::Read for RangeReader<'_> {
    fn read(&mut self, out: &mut [u8]) -> std::io::Result<usize> {
        if self.at == self.buf.len() {
            let left = self.entry.size.saturating_sub(self.off);
            if left == 0 {
                return Ok(0);
            }
            let want = left.min(HASH_CHUNK as u64) as usize;
            let mut chunk = self
                .fs
                .read_file_range(self.entry, self.off, want)
                .map_err(|e| crate::compat::io_other(format!("read {}: {e}", self.entry.path)))?;
            // The tar header promised `entry.size` bytes: a short file would shift every later
            // header, so it fails instead of writing a corrupt archive.
            if chunk.is_empty() {
                return Err(std::io::Error::new(
                    std::io::ErrorKind::UnexpectedEof,
                    format!("{} ended {left} bytes short of its size", self.entry.path),
                ));
            }
            chunk.truncate(want);
            self.buf = chunk;
            self.at = 0;
            self.off += self.buf.len() as u64;
        }
        let n = out.len().min(self.buf.len() - self.at);
        out[..n].copy_from_slice(&self.buf[self.at..self.at + n]);
        self.at += n;
        Ok(n)
    }
}

/// Mode / uid / gid from the disc where it records them, else a plain 0644.
fn set_tar_meta(header: &mut tar::Header, entry: &opticaldiscs::browse::entry::FileEntry) {
    match &entry.posix {
        Some(p) => {
            header.set_mode(p.permission_bits());
            header.set_uid(p.uid as u64);
            header.set_gid(p.gid as u64);
        }
        None => {
            header.set_mode(0o644);
            header.set_uid(0);
            header.set_gid(0);
        }
    }
}

fn parse_resource_fork_mode(s: &str) -> Option<CliResourceForkMode> {
    match s.to_ascii_lowercase().replace('-', "").as_str() {
        "dataonly" | "data" => Some(CliResourceForkMode::DataOnly),
        "native" => Some(CliResourceForkMode::Native),
        "appledouble" => Some(CliResourceForkMode::Appledouble),
        "separatersrc" | "separate" => Some(CliResourceForkMode::SeparateRsrc),
        "macbinary" => Some(CliResourceForkMode::Macbinary),
        _ => None,
    }
}

#[cfg(test)]
mod tests {
    use super::*;

    /// A minimal FAT12 boot-floppy image - a valid-enough FAT BPB at sector 0
    /// in a 1.44 MB buffer, which is what an El Torito floppy-emulation boot
    /// image looks like once extracted.
    fn fat12_floppy() -> Vec<u8> {
        let mut data = vec![0u8; 1_474_560];
        data[0..3].copy_from_slice(&[0xEB, 0x3C, 0x90]);
        data[3..11].copy_from_slice(b"MSDOS5.0");
        data[11] = 0x00; // bytes/sector = 512
        data[12] = 0x02;
        data[13] = 1; // sectors/cluster
        data[14] = 1; // reserved sectors
        data[16] = 2; // number of FATs
        data[21] = 0xF0; // media descriptor (floppy)
        data[510] = 0x55;
        data[511] = 0xAA;
        data
    }

    #[test]
    fn detect_boot_image_fs_names_fat_floppy() {
        // rusty-backup interprets the boot image the crate hands back.
        let fs = detect_boot_image_fs(&fat12_floppy()).expect("should detect a filesystem");
        assert!(fs.contains("fat"), "expected a FAT token, got {fs:?}");
    }

    #[test]
    fn detect_boot_image_fs_none_on_garbage() {
        // An unrecognizable blob must not panic and must not claim a bogus FS.
        assert!(detect_boot_image_fs(&vec![0u8; 64 * 1024]).is_none());
    }

    #[test]
    fn el_torito_platform_and_media_tokens() {
        use opticaldiscs::{BootMediaType, Platform};
        assert_eq!(platform_token(&Platform::X86), "x86");
        assert_eq!(platform_token(&Platform::Efi), "efi");
        assert_eq!(platform_token(&Platform::Other(0x42)), "0x42");
        assert_eq!(
            media_type_token(&BootMediaType::Floppy1_44M),
            "floppy_1.44m"
        );
        assert_eq!(
            media_type_token(&BootMediaType::NoEmulation),
            "no_emulation"
        );
        assert_eq!(media_type_token(&BootMediaType::HardDisk), "hard_disk");
    }

    /// A synthetic bootable ISO whose single boot image is a 1.44 MB FAT12
    /// floppy (media type 2), pointed at boot image LBA 20.
    fn build_bootable_fat_iso() -> Vec<u8> {
        const SECTOR: usize = 2048;
        let image_lba: u32 = 20;
        let floppy = fat12_floppy(); // 1_474_560 bytes
        let total = image_lba as usize + floppy.len().div_ceil(SECTOR) + 1;
        let mut img = vec![0u8; total * SECTOR];

        // PVD @16 (root dir at LBA 18) — the crate helper builds an acceptable one.
        let pvd = opticaldiscs::iso9660::build_test_pvd_sector("BOOTFAT", 18, SECTOR as u32);
        img[16 * SECTOR..16 * SECTOR + pvd.len()].copy_from_slice(&pvd);

        // Boot Record VD @17 -> boot catalog at LBA 19.
        {
            let vd = &mut img[17 * SECTOR..18 * SECTOR];
            vd[0] = 0x00;
            vd[1..6].copy_from_slice(b"CD001");
            vd[6] = 1;
            vd[7..30].copy_from_slice(b"EL TORITO SPECIFICATION");
            vd[71..75].copy_from_slice(&19u32.to_le_bytes());
        }

        // Boot catalog @19: validation entry (x86, valid checksum) + a bootable
        // 1.44 MB floppy-emulation entry pointing at the boot image LBA.
        {
            let cat = 19 * SECTOR;
            let mut v = [0u8; 32];
            v[0] = 0x01;
            v[1] = 0x00; // x86
            v[30] = 0x55;
            v[31] = 0xAA;
            let mut sum: u16 = 0;
            for w in v.chunks_exact(2) {
                sum = sum.wrapping_add(u16::from_le_bytes([w[0], w[1]]));
            }
            v[28..30].copy_from_slice(&0u16.wrapping_sub(sum).to_le_bytes());
            img[cat..cat + 32].copy_from_slice(&v);

            let mut e = [0u8; 32];
            e[0] = 0x88; // bootable
            e[1] = 0x02; // media type 2 = 1.44 MB floppy
            e[8..12].copy_from_slice(&image_lba.to_le_bytes());
            img[cat + 32..cat + 64].copy_from_slice(&e);
        }

        // The boot image: the FAT12 floppy.
        img[image_lba as usize * SECTOR..image_lba as usize * SECTOR + floppy.len()]
            .copy_from_slice(&floppy);
        img
    }

    fn write_temp_iso(bytes: &[u8]) -> tempfile::NamedTempFile {
        use std::io::Write;
        let mut f = tempfile::Builder::new().suffix(".iso").tempfile().unwrap();
        f.write_all(bytes).unwrap();
        f.flush().unwrap();
        f
    }

    /// End-to-end: `optical info`'s builder surfaces the crate-parsed entry and -
    /// per the disc-layer / disk-image-layer boundary - detects the *nested* FAT
    /// filesystem with rusty-backup's own engine.
    #[test]
    fn info_reports_el_torito_with_nested_fat_fs() {
        let f = write_temp_iso(&build_bootable_fat_iso());
        let info = opticaldiscs::detect::DiscImageInfo::open(f.path()).expect("open bootable ISO");
        let mut reader = open_sector_reader(&info);
        let et = build_el_torito_info(info.el_torito.as_ref(), &mut reader).expect("el_torito");
        assert!(et.present);
        assert_eq!(et.entries.len(), 1);
        let e0 = &et.entries[0];
        assert_eq!(e0.platform.as_deref(), Some("x86"));
        assert!(e0.bootable);
        assert_eq!(e0.media_type, "floppy_1.44m");
        assert_eq!(e0.boot_image_size_bytes, 1_474_560);
        assert!(
            e0.boot_image_filesystem
                .as_deref()
                .is_some_and(|fs| fs.contains("fat")),
            "nested FS should be FAT, got {:?}",
            e0.boot_image_filesystem
        );
        assert!(e0.boot_image_sha256.is_some());
    }

    /// End-to-end: extract a boot image (as `optical boot extract` does), edit a
    /// byte, and put it back same-size in place (as `optical boot replace` does),
    /// then confirm the new bytes re-read through the catalog.
    #[test]
    fn boot_extract_replace_round_trips() {
        use opticaldiscs::el_torito_edit::ElToritoEditor;
        use opticaldiscs::BootMediaType;

        let f = write_temp_iso(&build_bootable_fat_iso());

        // Extract.
        let info = opticaldiscs::detect::DiscImageInfo::open(f.path()).expect("open");
        let entry = info.el_torito.as_ref().unwrap().entries[0].clone();
        let mut reader = open_sector_reader(&info).unwrap();
        let extracted = opticaldiscs::read_boot_image(&mut *reader, &entry).expect("read image");
        assert_eq!(extracted.len(), 1_474_560);
        drop(reader);

        // Edit a byte (same size) and replace in place.
        let mut edited = extracted.clone();
        edited[600_000] ^= 0xFF;
        let mut editor = ElToritoEditor::open_path(f.path()).expect("open editor");
        editor
            .replace_image(0, &edited, BootMediaType::Floppy1_44M)
            .expect("replace");
        editor.commit().expect("commit");

        // Re-read through the catalog — the new bytes must be there.
        let info2 = opticaldiscs::detect::DiscImageInfo::open(f.path()).expect("reopen");
        let entry2 = info2.el_torito.as_ref().unwrap().entries[0].clone();
        let mut reader2 = open_sector_reader(&info2).unwrap();
        let after = opticaldiscs::read_boot_image(&mut *reader2, &entry2).expect("re-read");
        assert_eq!(after, edited);
        assert_ne!(after, extracted);
    }
}
