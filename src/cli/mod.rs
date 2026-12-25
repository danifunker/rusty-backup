//! Command-line surface for rusty-backup (`rb-cli`).
//!
//! The grammar follows two axes:
//!
//! 1. **Flat verbs** at the crate root — `backup`, `restore`, `inspect`,
//!    `ls`, `put`, `get`, `rm`, `fsck`, `new`, `expand`, `resize`,
//!    `shrink`, `convert`, `optical`, `write`, `batch`, `batch-template`,
//!    `terminal`, `show`, `completions`, `install-completions`. These are
//!    the stable, documented surface scripts should target.
//!
//! 2. **`api` namespace** (deprecated) — the original scratch grammar
//!    (`api hfs put …`, `api apm info`, `api sgi shrink`). Kept working
//!    through the transition so existing pipelines don't break.
//!
//! Mac paths on the CLI use `/` as the separator. `/` is illegal in HFS
//! filenames so there's no ambiguity. The HFS native separator `:` is
//! not accepted to keep the surface small and shell-friendly.

use anyhow::Result;
use clap::{Parser, Subcommand};

pub mod api;
pub use crate::model::backup_edit;
pub mod config;
pub mod copy_paths;
pub mod device_safety;
pub mod dir_picker;
pub mod exit;
pub mod glob;
pub use crate::model::image_io as io;
pub use crate::model::img_at;
pub mod logging;
pub mod outputs;
pub use crate::model::optical_hint;
pub mod output;
pub mod parse;
pub mod resolve;
pub mod status;
pub mod tui;
pub mod verbs;

#[derive(Parser, Debug)]
#[command(
    name = "rb-cli",
    // Same compile-time APP_VERSION the GUI reports (build.rs bakes it from
    // the CI RELEASE_VERSION, falling back to CARGO_PKG_VERSION). Gives the
    // CLI a `--version` / `-V` flag at parity with the GUI's version display.
    version = env!("APP_VERSION"),
    about = "Headless image-construction CLI for rusty-backup",
    disable_help_subcommand = true
)]
pub struct Cli {
    /// Global verbosity / progress / color / log-file flags applied to
    /// every verb (see `logging::GlobalFlags`).
    #[command(flatten)]
    pub globals: logging::GlobalFlags,

    #[command(subcommand)]
    pub command: Option<Command>,
}

#[derive(Subcommand, Debug)]
pub enum Command {
    /// Build a disk in one step: a partition table with each partition
    /// formatted, filled from an image or left empty, or one bare volume;
    /// to an image file or a device (`--yes`). The command-line form of
    /// the Build Disk tab: `build disk.img --size 2G --table mbr
    /// --partition 512M --partition rest --format 1=fat:DOS --format 2=ext4`.
    Build(verbs::build::BuildArgs),

    /// Create a blank image, grouped by media class: `new floppy <fs>`,
    /// `new volume <fs>` (bare superfloppy), or `new hd {x68k|sgi-efs}`
    /// (partition-table-wrapped, bootable). CD-ROM images are under
    /// `optical new`; multi-partition images go through `batch`.
    New {
        #[command(subcommand)]
        cmd: verbs::new::NewCommand,
    },

    /// Install an Apple SCSI driver + Driver Descriptor Record into an APM
    /// disk so a classic-Mac ROM (e.g. Quadra 800) registers it over SCSI.
    /// Operates in place; partition data is never moved. (This registers the
    /// driver so the ROM can read the disk - it does not change HFS
    /// boot-block behavior.)
    #[command(name = "mac-scsi-bless")]
    MacScsiBless(verbs::mac_scsi_bless::MacScsiBlessArgs),

    /// Auto-detect what a Mac disk needs to boot and apply only the missing
    /// pieces: SCSI driver + DDR (full APM disks), boot blocks (copied from a
    /// `--boot-from` donor), and a blessed System Folder. Idempotent; a flat
    /// HFV is kept flat. Works on flat HFVs and full APM disks alike.
    #[command(name = "make-bootable")]
    MakeBootable(verbs::make_bootable::MakeBootableArgs),

    /// List a directory inside a filesystem.
    Ls(verbs::ls::LsArgs),

    /// A `tree`-style listing of every volume on a disk (each partition, or each filesystem of a
    /// disc), or of one with `IMG@N`: the browser's Tree, for the whole disk at once.
    Tree(verbs::tree::TreeArgs),

    /// Recursive both-fork (data + resource) disk usage of paths inside a
    /// filesystem. Unlike `ls`, which reports data-fork sizes only, `du`
    /// counts the resource fork too - essential for classic-Mac apps whose
    /// code lives in a resource fork over a 0-byte data fork.
    Du(verbs::du::DuArgs),

    /// Print the absolute byte offset and length of a file inside an
    /// image (HFS only today). Output is JSON so build scripts that
    /// patch disk offsets into boot blocks can parse it with `jq`.
    Locate(verbs::locate::LocateArgs),

    /// Copy a host file (or zero-fill / write boot blocks) into a filesystem.
    Put(verbs::put::PutArgs),

    /// Extract a file, directory tree, or glob match from a filesystem
    /// to the host.
    Get(verbs::get::GetArgs),

    /// Edit a text file inside a filesystem in `$EDITOR`, converting the
    /// file's encoding and line endings on the way out and back so the
    /// editor never sees (or rewrites) its vintage form.
    Edit(verbs::edit::EditArgs),

    /// Archive a filesystem (or a subtree) to a single `.tar.gz` /
    /// `.tar.zst` / `.tar`. Preserves exact case-sensitive names and real
    /// symlinks, so extracting on a case-insensitive host won't clobber
    /// files that differ only in case.
    Tar(verbs::tar::TarArgs),

    /// Archive a whole volume to one file: zip, tar (plain / gzip / zstd), or on a Mac volume
    /// Mac Archive / StuffIt. The format is `--format`, OUT's extension, or the filesystem's own.
    Export(verbs::export::ExportArgs),

    /// Import a `.tar.gz` / `.tar.bz2` / `.tar.zst` / `.tar` archive's contents INTO a
    /// filesystem in an image (the inverse of `tar`). Recreates the tree,
    /// streams files in, and recreates symlinks where the target FS
    /// supports them.
    Untar(verbs::untar::UntarArgs),

    /// Copy a host directory tree INTO a filesystem in an image - the bulk
    /// counterpart to `put`, with no tarball needed. `--expand-archives`
    /// unpacks tar archives found in the tree instead of copying them in
    /// whole.
    Import(verbs::import::ImportArgs),

    /// Copy files / directory trees between two disk images without
    /// staging through the host. SRC may be a glob; DST follows `cp`
    /// semantics (into an existing directory, or rename to a target).
    Cp(verbs::cp::CpArgs),

    /// Delete a file or directory from a filesystem.
    Rm(verbs::rm::RmArgs),

    /// Rename a file or directory in place inside a filesystem.
    Mv(verbs::mv::MvArgs),

    /// Create a directory inside a filesystem.
    Mkdir(verbs::mkdir::MkdirArgs),

    /// Check (and optionally repair) a filesystem.
    Fsck(verbs::fsck::FsckArgs),

    /// Re-encode a disk image into a CHD with trailing zero padding
    /// dropped (SGI/IRIX today).
    Shrink(verbs::shrink::ShrinkArgs),

    /// Inspect or set the bootable System Folder on an HFS / HFS+ volume
    /// (`set` / `show` / `pick`).
    Bless {
        #[command(subcommand)]
        cmd: verbs::bless::BlessCommand,
    },

    /// Change the type and/or creator code on an existing HFS / HFS+ /
    /// ProDOS file.
    Chmeta(verbs::chmeta::ChmetaArgs),

    /// Change POSIX permission bits on an entry inside an image. Works on
    /// every filesystem that stores a Unix mode - ext, EFS, UFS, Minix,
    /// JFS, XFS, SquashFS, and HFS+ (its `HFSPlusBSDInfo`, which is how
    /// OS X carries permissions).
    Chmod(verbs::chmod::ChmodArgs),

    /// Change the owning uid / gid on an entry inside an image. Same
    /// filesystem support as `chmod`.
    Chown(verbs::chmod::ChownArgs),

    /// SquashFS edits with an explicit size budget (`plan` / `put` / `rm`).
    /// The format has no in-place write, so committing rebuilds the whole
    /// image and its final size can only be bounded, never predicted.
    Squashfs {
        #[command(subcommand)]
        cmd: verbs::squashfs::SquashfsCommand,
    },

    /// Read or edit a file's extended attributes (`list` / `set` / `rm`) -
    /// the scriptable form of the GUI and TUI File Info panel. SquashFS
    /// today; other xattr-bearing filesystems as their write side lands.
    Xattr {
        #[command(subcommand)]
        cmd: verbs::xattr::XattrCommand,
    },

    /// Write the resource fork of an existing HFS / HFS+ / MFS file from a
    /// host file.
    Setrsrc(verbs::setrsrc::SetRsrcArgs),

    /// Rename the volume at IMG[@N] (HFS only today).
    Setvolname(verbs::setvolname::SetVolNameArgs),

    /// Reformat a partition in place, leaving the partition table intact
    /// (HFS only today).
    Reformat(verbs::reformat::ReformatArgs),

    /// Put a MacBinary I / II archive: both forks + full Finder info in
    /// one shot (HFS; on MFS both forks + type/creator, extended Finder
    /// flags/dates skipped).
    #[command(name = "put-macbinary")]
    PutMacBinary(verbs::put_macbinary::PutMacBinaryArgs),

    /// Decode a BinHex 4.0 (.hqx) file and write it (both forks + Finder
    /// info) into a filesystem.
    #[command(name = "put-binhex")]
    PutBinHex(verbs::binhex::PutBinHexArgs),

    /// Extract a file and encode it as BinHex 4.0 (.hqx), preserving both
    /// forks and the type/creator codes.
    #[command(name = "get-binhex")]
    GetBinHex(verbs::binhex::GetBinHexArgs),

    /// Resize the filesystem at IMG@N to a new size (FAT/NTFS/exFAT/HFS+/
    /// ext/btrfs/SFS/PFS3/AFFS/EFS/UFS/ODS-2 - whichever magic matches).
    Resize(verbs::resize::ResizeArgs),

    /// Defragment a Human68k (X68000) partition in place: clone it into a
    /// fresh, contiguously-packed volume and write that back. Reclaims
    /// holes the in-place resizer can't (it keeps cluster byte-offsets).
    Repack(verbs::repack::RepackArgs),

    /// Convert an NTFS volume to the version another Windows uses: NT 4.0, 2000, XP / Server
    /// 2003, or Windows 7 and later. Writes a copy unless `--in-place`.
    ConvertNtfs(verbs::convert_ntfs::ConvertNtfsArgs),

    /// Expand a classic-HFS volume to a new size + allocation block size
    /// by cloning into a fresh APM disk image (default) or a bare HFS
    /// image (`--to-hfv`). Accepts APM-wrapped sources or raw single-
    /// partition HFS images.
    Expand(verbs::expand::ExpandArgs),

    /// Grow a disk image by `--add SIZE` of trailing zero-padding so a
    /// subsequent `partmap` edit can place a new partition.
    Grow(verbs::grow::GrowArgs),

    /// Give a disk image a new size and resize its partitions with their filesystems, checking
    /// the volumes before and after (the GUI's Resize Image). Writes a copy unless `--in-place`.
    ResizeImage(verbs::resize_image::ResizeImageArgs),

    /// Whole-disk aggregate read-only view (partition table + per-partition
    /// summary + CHD metadata when applicable). The `idx` column is the
    /// selector: pass it back as `IMG@N`, `--partition N`, `--partitions N`,
    /// or as the index argument to `partmap`.
    Inspect(verbs::inspect::InspectArgs),

    /// Run the network daemon so a remote `rb-cli` (or the GUI / TUI Commander)
    /// can browse, read, and write files inside images this host holds
    /// (`rb://host:port/img@N`) and on its host filesystem. Writable under the
    /// serve root by default; pass `--read-only` for a browse-only daemon. See
    /// docs/remote_transfer_plan.md.
    #[cfg(feature = "remote")]
    Serve(verbs::serve::ServeArgs),

    /// Back up a disk image or device to a backup folder.
    Backup(verbs::backup::BackupArgs),

    /// Restore a backup folder to a target image or device.
    Restore(verbs::restore::RestoreArgs),

    /// Pack a backup folder into a single `.cbk` container, or unpack one
    /// (`cbk pack` / `cbk unpack`). `restore` also reads a `.cbk` directly.
    Cbk(verbs::cbk::CbkArgs),

    /// Open the interactive terminal UI on its Backup screen. Needs an
    /// interactive terminal.
    ///
    // With `tui` (the default), `menu` is an alias for the full app; without
    // it, `menu` is the standalone appliance screen. Keeping the help text
    // cfg-split means each build describes what it actually does -- the old
    // shared wording claimed backup/restore-only on builds that ship all nine
    // tabs, which reads as "rb-cli is just a backup client".
    #[cfg_attr(
        feature = "tui",
        doc = "This build has the `tui` feature, so `menu` is an alias for `tui` \
               started on its Backup tab. Every other tab (Restore, Inspect, New \
               Disk, Optical, Archives, Commander, Bulk, Settings) is a keypress \
               away; `tui` itself opens on Inspect."
    )]
    #[cfg_attr(
        not(feature = "tui"),
        doc = "This build has no `tui` feature, so `menu` is the standalone \
               appliance screen: pick a disk, then Inspect / Backup / Restore. \
               Builds with `tui` open the full terminal UI here instead."
    )]
    Menu(verbs::menu::MenuArgs),

    /// Stream an image file onto a block device.
    Write(verbs::write::WriteArgs),

    /// Re-encode one or more disk images into a chosen output format.
    Convert(verbs::convert::ConvertArgs),

    /// Swap the two bytes of every 16-bit word in a disk image. Fixes up a
    /// capture taken through a controller that reverses words (e.g. SGI IRIS
    /// disks); the transform is its own inverse.
    Swab16(verbs::swab16::Swab16Args),

    /// Copy a Unisys ICON hard disk for the other system release: release 4.10 stores QNX 2
    /// partition starts 1-based, 5.00 stores them 0-based. The source is never changed.
    IconStarts(verbs::icon_starts::IconStartsArgs),

    /// Apply a JSON-described sequence of FS operations to an image as
    /// one transaction-like batch.
    Batch(verbs::batch::BatchArgs),

    /// Generate a starter `batch` JSON script from a host directory.
    #[command(name = "batch-template")]
    BatchTemplate(verbs::batch_template::BatchTemplateArgs),

    /// Manage the rbcli.conf config file.
    Config {
        #[command(subcommand)]
        cmd: verbs::config::ConfigCommand,
    },

    /// Focused read-only queries.
    Show {
        #[command(subcommand)]
        cmd: verbs::show::ShowCommand,
    },

    /// Optical-media verbs (drives / rip / convert / browse / extract).
    #[cfg(feature = "optical")]
    Optical {
        #[command(subcommand)]
        cmd: verbs::optical::OpticalCommand,
    },

    /// Floppy-container verbs (convert / info) for XDF, HDM, DIM, D88.
    Floppy {
        #[command(subcommand)]
        cmd: verbs::floppy::FloppyCommand,
    },

    /// Edit the partition table (add / resize / delete / set-type /
    /// set-bootable). Partition *data* is never moved.
    Partmap {
        #[command(subcommand)]
        cmd: verbs::partmap::PartmapCommand,
    },

    /// Read/write classic Mac archives (list / extract / create; accepts
    /// .sit, .sea, .cpt, .mar, and their BinHex-wrapped .hqx forms).
    #[command(alias = "sit")]
    Archive {
        #[command(subcommand)]
        cmd: verbs::archive::ArchiveCommand,
    },

    /// Open an interactive rb-cli shell (rustyline-based REPL).
    Terminal,

    /// Check for a newer release and (when built with `--features tui-update`)
    /// self-update. Without that feature it reports that updates weren't compiled
    /// in and prints the releases URL, exiting non-zero. Pass `--apply` to
    /// download and replace this binary in place.
    Update(verbs::update::UpdateArgs),

    /// Launch the full-screen terminal UI: a menu-driven ratatui
    /// app that runs anywhere rusty-backup does, including serial consoles and
    /// vintage terminals. Needs an interactive terminal.
    #[cfg(feature = "tui")]
    Tui,

    /// Emit a shell-completion script to stdout.
    #[command(name = "completions")]
    Completions(verbs::completions::EmitArgs),

    /// Install shell completions to the user-scoped canonical location.
    #[command(name = "install-completions")]
    InstallCompletions(verbs::completions::InstallArgs),

    /// Every controller's control labels as `id<TAB>label` lines, for the flow drivers (FLOWS.md).
    #[command(name = "ui-labels", hide = true)]
    UiLabels,

    /// Unstable scratch namespace for low-level operations. Kept as a
    /// deprecated alias for the flat verbs above; grammar inside `api`
    /// is expected to churn - do not depend on it from durable scripts.
    #[command(hide = true)]
    Api {
        #[command(subcommand)]
        group: api::ApiGroup,
    },
}

/// Run the parsed CLI and return on completion. Installs logging from
/// the global flags before dispatching. Errors propagate to the `main`
/// shim, which maps them onto the exit-code table in
/// [`crate::cli::exit`].
pub fn run(cli: Cli) -> Result<()> {
    logging::install(&cli.globals)?;
    // Model progress notes reach the terminal the way the CLI's own do (`--quiet` included).
    crate::model::notice::set_sink(|m: &str| logging::log_stderr(m));
    match cli.command {
        Some(command) => dispatch(command),
        None => no_command(),
    }
}

/// Handle `rb-cli` with no subcommand. On an interactive terminal this offers to
/// launch the TUI (respecting the `[tui] launch` config preference); otherwise -
/// or when the `tui` feature isn't built - it prints the help text, so a bare
/// `rb-cli` in a script or pipe still behaves like `--help`.
fn no_command() -> Result<()> {
    #[cfg(feature = "tui")]
    {
        use std::io::IsTerminal;
        if std::io::stdin().is_terminal() && std::io::stdout().is_terminal() {
            return match tui_launch_pref() {
                TuiLaunch::Never => print_help(),
                TuiLaunch::Always => verbs::tui_app::run(),
                TuiLaunch::Ask => prompt_and_launch_tui(),
            };
        }
    }
    print_help()
}

/// Print the top-level `--help` text (used when there's no subcommand and no
/// interactive launch).
fn print_help() -> Result<()> {
    use clap::CommandFactory;
    Cli::command().print_help()?;
    println!();
    Ok(())
}

/// The `[tui] launch` preference: `ask` (default), `always`, or `never`.
#[cfg(feature = "tui")]
enum TuiLaunch {
    Ask,
    Always,
    Never,
}

#[cfg(feature = "tui")]
fn tui_launch_pref() -> TuiLaunch {
    let val = config::default_path().and_then(|p| {
        config::Config::load(&p)
            .ok()
            .and_then(|c| c.get("tui", "launch").map(|s| s.to_ascii_lowercase()))
    });
    match val.as_deref() {
        Some("never") | Some("off") | Some("false") => TuiLaunch::Never,
        Some("always") | Some("on") | Some("true") => TuiLaunch::Always,
        _ => TuiLaunch::Ask,
    }
}

/// Ask whether to launch the TUI. Enter / `y` launches it; `n` prints help;
/// `never` persists `[tui] launch = never` and prints help (so a bare `rb-cli`
/// will show help from then on).
#[cfg(feature = "tui")]
fn prompt_and_launch_tui() -> Result<()> {
    use std::io::Write;

    eprintln!(
        "rusty-backup {} - interactive terminal UI",
        env!("APP_VERSION")
    );
    eprint!("Launch the TUI now? [Y/n]  (type 'never' to stop asking): ");
    std::io::stderr().flush().ok();

    let mut line = String::new();
    if std::io::stdin().read_line(&mut line)? == 0 {
        // EOF (e.g. stdin closed): fall back to help.
        return print_help();
    }
    match line.trim().to_ascii_lowercase().as_str() {
        "" | "y" | "yes" => verbs::tui_app::run(),
        "never" => {
            if let Some(path) = config::default_path() {
                match config::append_setting(&path, "tui", "launch", "never") {
                    Ok(()) => eprintln!(
                        "Saved: bare `rb-cli` will show help. Run `rb-cli tui` to open the UI, \
                         or set `[tui] launch = ask` in {} to be asked again.",
                        path.display()
                    ),
                    Err(e) => eprintln!("warning: could not save preference: {e:#}"),
                }
            }
            print_help()
        }
        _ => print_help(),
    }
}

/// Dispatch one parsed `Command` to its verb. Separated from `run` so the
/// REPL (`verbs::terminal`) can dispatch follow-up commands without
/// re-installing logging.
pub fn dispatch(command: Command) -> Result<()> {
    match command {
        Command::New { cmd } => verbs::new::run(cmd),
        Command::Build(args) => verbs::build::run(args),
        Command::MacScsiBless(args) => verbs::mac_scsi_bless::run(args),
        Command::MakeBootable(args) => verbs::make_bootable::run(args),
        Command::Ls(args) => verbs::ls::run(args),
        Command::Tree(args) => verbs::tree::run(args),
        Command::Du(args) => verbs::du::run(args),
        Command::Locate(args) => verbs::locate::run(args),
        Command::Put(args) => verbs::put::run(args),
        Command::Get(args) => verbs::get::run(args),
        Command::Edit(args) => verbs::edit::run(args),
        Command::Tar(args) => verbs::tar::run(args),
        Command::Export(args) => verbs::export::run(args),
        Command::Untar(args) => verbs::untar::run(args),
        Command::Import(args) => verbs::import::run(args),
        Command::Cp(args) => verbs::cp::run(args),
        Command::Rm(args) => verbs::rm::run(args),
        Command::Mv(args) => verbs::mv::run(args),
        Command::Mkdir(args) => verbs::mkdir::run(args),
        Command::Fsck(args) => verbs::fsck::run(args),
        Command::Shrink(args) => verbs::shrink::run(args),
        Command::Bless { cmd } => verbs::bless::run(cmd),
        Command::Chmeta(args) => verbs::chmeta::run(args),
        Command::Chmod(args) => verbs::chmod::run_chmod(args),
        Command::Chown(args) => verbs::chmod::run_chown(args),
        Command::Squashfs { cmd } => verbs::squashfs::run(cmd),
        Command::Xattr { cmd } => verbs::xattr::run(cmd),
        Command::Setrsrc(args) => verbs::setrsrc::run(args),
        Command::Setvolname(args) => verbs::setvolname::run(args),
        Command::Reformat(args) => verbs::reformat::run(args),
        Command::PutMacBinary(args) => verbs::put_macbinary::run(args),
        Command::PutBinHex(args) => verbs::binhex::run_put(args),
        Command::GetBinHex(args) => verbs::binhex::run_get(args),
        Command::Resize(args) => verbs::resize::run(args),
        Command::Repack(args) => verbs::repack::run(args),
        Command::ConvertNtfs(args) => verbs::convert_ntfs::run(args),
        Command::Expand(args) => verbs::expand::run(args),
        Command::Grow(args) => verbs::grow::run(args),
        Command::ResizeImage(args) => verbs::resize_image::run(args),
        Command::Inspect(args) => verbs::inspect::run(args),
        #[cfg(feature = "remote")]
        Command::Serve(args) => verbs::serve::run(args),
        Command::Backup(args) => verbs::backup::run(args),
        Command::Restore(args) => verbs::restore::run(args),
        Command::Cbk(args) => verbs::cbk::run(args),
        Command::Menu(args) => verbs::menu::run(args),
        Command::Write(args) => verbs::write::run(args),
        Command::Convert(args) => verbs::convert::run(args),
        Command::Swab16(args) => verbs::swab16::run(args),
        Command::IconStarts(args) => verbs::icon_starts::run(args),
        Command::Batch(args) => verbs::batch::run(args),
        Command::BatchTemplate(args) => verbs::batch_template::run(args),
        Command::Config { cmd } => verbs::config::run(cmd),
        Command::Show { cmd } => verbs::show::run(cmd),
        #[cfg(feature = "optical")]
        Command::Optical { cmd } => verbs::optical::run(cmd),
        Command::Floppy { cmd } => verbs::floppy::run(cmd),
        Command::Partmap { cmd } => verbs::partmap::run(cmd),
        Command::Archive { cmd } => verbs::archive::run(cmd),
        Command::Terminal => verbs::terminal::run(),
        Command::Update(args) => verbs::update::run(args),
        #[cfg(feature = "tui")]
        Command::Tui => verbs::tui_app::run(),
        Command::Completions(args) => verbs::completions::run_emit(args),
        Command::InstallCompletions(args) => verbs::completions::run_install(args),
        Command::UiLabels => {
            for (id, label) in crate::controller::labels::table() {
                println!("{id}\t{label}");
            }
            Ok(())
        }
        Command::Api { group } => api::run(group),
    }
}
