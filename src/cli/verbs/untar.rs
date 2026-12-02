//! `rb-cli untar IMG[@N] ARCHIVE [DEST]` — import a `.tar.gz` / `.tar.bz2` / `.tar.zst`
//! / `.tar` archive's contents INTO a filesystem in a disk image. The
//! inverse of `tar`.
//!
//! Compression is auto-detected from the archive's magic. The directory
//! tree is recreated under DEST (default `/`), files are streamed in, and
//! symlinks are recreated where the target filesystem supports them
//! (skipped + counted where it can't — e.g. FAT/HFS). Unix modes are
//! applied best-effort.
//!
//! Conflicts: by default an existing destination name is an error; `--force`
//! overwrites, `--skip-existing` skips.

#[cfg(feature = "rust173-polyfill")]
use crate::rust173_compat::IntIsMultipleOf as _;
use anyhow::{anyhow, bail, Result};
use clap::Args;
use std::path::PathBuf;

use crate::cli::img_at::ImageRef;
use crate::cli::logging::log_stderr;
use crate::cli::resolve::{resolve_partition_rw_forced, FsDispatchOverride};
use fs_tar::tar_import::{import_tar_from_path, ImportConflict, TarImportOptions, TarImportStats};

#[derive(Debug, Args)]
pub struct UntarArgs {
    /// Image reference (`path` or `path@N` for the 1-based partition index).
    pub image: ImageRef,

    /// Host archive to import (`.tar.gz` / `.tar.bz2` / `.tar.zst` / `.tar`; the
    /// compression is detected from the file's contents, not its name).
    pub archive: PathBuf,

    /// Destination directory inside the filesystem. Defaults to the root.
    #[arg(default_value = "/")]
    pub dest: String,

    /// Overwrite entries that already exist at the destination. Mutually
    /// exclusive with `--skip-existing`.
    #[arg(long, conflicts_with = "skip_existing")]
    pub force: bool,

    /// Skip entries that already exist at the destination. Mutually
    /// exclusive with `--force`.
    #[arg(long = "skip-existing", conflicts_with = "force")]
    pub skip_existing: bool,

    /// Ignore the archive's Unix mode and ownership. Imported entries
    /// then inherit uid/gid from the directory they land in and take the
    /// filesystem's default mode, the same rule `put` follows.
    #[arg(long = "no-permissions")]
    pub no_permissions: bool,

    /// Import macOS AppleDouble sidecars (`._*`) too. By default they are
    /// skipped as Mac metadata cruft.
    #[arg(long = "include-appledouble")]
    pub include_appledouble: bool,

    /// Convert text files' line endings as they go in: keep (default), unix, mac or dos.
    #[arg(long = "line-endings", value_name = "MODE", default_value = "keep", value_parser = super::import::parse_line_endings)]
    pub line_endings: fs_tar::line_endings::LineEndings,

    #[command(flatten)]
    pub fs_override: FsDispatchOverride,
}

pub fn run(args: UntarArgs) -> Result<()> {
    if !args.archive.is_file() {
        bail!("archive not found: {}", args.archive.display());
    }

    let (file, mut ctx, commit) = resolve_partition_rw_forced(
        &args.image.path,
        args.image.partition,
        args.fs_override.fs_type.as_deref(),
    )?;
    args.fs_override.apply(&mut ctx);
    log_stderr(&ctx.label);

    let mut fs = ctx
        .open_editable(file)
        .map_err(|e| anyhow!("opening filesystem for writing: {e}"))?;

    let dest = super::ls::resolve_path(fs.as_filesystem_mut(), &args.dest)
        .map_err(|e| anyhow!("resolving destination {:?}: {e}", args.dest))?;
    if !dest.is_directory() {
        bail!("destination {:?} is not a directory", args.dest);
    }

    let conflict = match (args.force, args.skip_existing) {
        (true, _) => ImportConflict::Overwrite,
        (_, true) => ImportConflict::Skip,
        _ => ImportConflict::Error,
    };
    let opts = TarImportOptions {
        conflict,
        apply_permissions: !args.no_permissions,
        skip_appledouble: !args.include_appledouble,
        line_endings: args.line_endings,
    };

    let landed = std::cell::Cell::new(0u64);
    let progress = |s: &TarImportStats| {
        let done = s.files + s.dirs_created + s.symlinks;
        landed.set(done);
        if done > 0 && done.is_multiple_of(200) {
            log_stderr(format!(
                "  importing... {} files, {} dirs",
                s.files, s.dirs_created
            ));
        }
    };

    // The import runs in bulk mode, without per-entry rollback, so a failure keeps nothing (LFI-016).
    let stats =
        import_tar_from_path(&mut *fs, &dest, &args.archive, &opts, &progress).map_err(|e| {
            let done = landed.get();
            let e = anyhow!("importing {}: {e}", args.archive.display());
            match done {
                0 => e,
                n => e.context(format!(
                    "stopped after {n} entries; none were kept, the image is unchanged"
                )),
            }
        })?;

    fs.sync_metadata()
        .map_err(|e| anyhow!("sync_metadata: {e}"))?;
    // The edit handle goes before the container is re-encoded from the flat it wrote (LFI-011).
    drop(fs);
    commit.commit()?;

    summarize(&args.archive, &args.dest, &stats);
    Ok(())
}

fn summarize(archive: &std::path::Path, dest: &str, stats: &TarImportStats) {
    log_stderr(format!(
        "Imported {} into {dest}: {} files, {} dirs, {} symlinks, {} bytes",
        archive.display(),
        stats.files,
        stats.dirs_created,
        stats.symlinks,
        stats.total_bytes
    ));
    if stats.symlinks_skipped > 0 {
        log_stderr(format!(
            "  {} symlink(s) skipped (this filesystem can't store symlinks)",
            stats.symlinks_skipped
        ));
    }
    if stats.appledouble_skipped > 0 {
        log_stderr(format!(
            "  {} macOS AppleDouble (._*) sidecar(s) skipped",
            stats.appledouble_skipped
        ));
    }
    if stats.appledouble_paired > 0 {
        log_stderr(format!(
            "  {} macOS AppleDouble (._*) sidecar(s) joined to their file",
            stats.appledouble_paired
        ));
    }
    if stats.invalid_names_skipped > 0 {
        log_stderr(format!(
            "  {} entr(ies) skipped (name not valid on this filesystem, e.g. macOS ._ cruft)",
            stats.invalid_names_skipped
        ));
    }
    if stats.skipped_existing > 0 {
        log_stderr(format!(
            "  {} entr(ies) skipped (already existed)",
            stats.skipped_existing
        ));
    }
    if stats.overwritten > 0 {
        log_stderr(format!("  {} entr(ies) overwritten", stats.overwritten));
    }
    if stats.other_skipped > 0 {
        log_stderr(format!(
            "  {} entr(ies) skipped (hardlinks / devices / not representable)",
            stats.other_skipped
        ));
    }
}
