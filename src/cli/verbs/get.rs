//! `rb-cli get IMG[@N] SRC HOST` — extract a file or directory tree
//! from a filesystem to the host.
//!
//! Generic across every read-only filesystem the engine layer supports.
//!
//! Three shapes, dispatched on the source argument:
//!
//!  1. **Single literal file** — `get IMG /foo/a.txt out.txt` writes the
//!     file to the exact host path.
//!  2. **Literal directory** — `get IMG /foo out/ -r` walks `/foo`
//!     recursively, mirroring the tree under `out/foo/...`. Without
//!     `-r` the verb refuses.
//!  3. **Glob** — `get IMG '/foo/*.txt' out/` walks the volume,
//!     collects every match, and lays them out under `out/` rooted at
//!     the longest non-glob prefix (so `/foo/a.txt` becomes
//!     `out/a.txt`, and `/foo/sub/a.txt` under `/foo/**/*.txt` becomes
//!     `out/sub/a.txt`).
//!
//! Glob syntax follows `ls` / `rm` / `put`: `*`, `?`, `[abc]`, `**`,
//! `{a,b}`, plus `--exclude` (exclude-wins). Case sensitivity follows
//! the filesystem's native rule with `--ignore-case` /
//! `--case-sensitive` overrides.
//!
//! Conflicts on the host: default is error; `--force` overwrites,
//! `--skip-existing` skips silently. Symlinks land as plain text files
//! containing the target — lossy but cross-platform safe.
//!
//! Mac resource forks and Finder info are dropped (and counted) unless
//! `--resource-forks` names a layout; then each file goes through
//! `fs_mac::fork_export`, the writer the GUI, TUI and Commander use, into a
//! temporary folder beside the target that is moved into place when done.

use anyhow::{anyhow, bail, Context, Result};
use clap::{Args, ValueEnum};
use std::path::{Path, PathBuf};

use crate::cli::copy_paths::{compute_glob_root, has_glob_chars, strip_root_prefix};
use crate::cli::glob::{collect_matches, compile_patterns};
use crate::cli::img_at::ImageRef;
use crate::cli::logging::{log_stderr, out_stdout};
use crate::cli::resolve::{resolve_partition_streaming_forced_inside, FsDispatchOverride};
use disk_core::entry::FileEntry;
use disk_core::filesystem::Filesystem;

#[derive(Debug, Args)]
pub struct GetArgs {
    /// Image reference (`path` or `path@N` for the 1-based partition index).
    pub image: ImageRef,

    /// Source path or glob inside the filesystem. Patterns containing
    /// `*`, `?`, `[`, or `{` walk the volume and extract every match.
    /// Pass `--literal` to extract a single path verbatim when its name
    /// contains those characters. A literal `/` in a name is written `\/`
    /// (or use a `:`-separated path on HFS / HFS+, which also forces literal).
    pub src: String,

    /// Destination path on the host. Single-match: the literal target
    /// file. Multi-match or directory source: a directory under which
    /// matched entries are laid out (created if it doesn't exist).
    pub dst: PathBuf,

    /// Recursively extract directories (literal dir source or glob
    /// match against a directory). Without this flag, matched
    /// directories are skipped with a warning.
    #[arg(long, short = 'r')]
    pub recursive: bool,

    /// Exclude paths matching this glob. Repeatable.
    /// Exclude always wins over `--include` / the positional source.
    #[arg(long = "exclude")]
    pub exclude: Vec<String>,

    /// Treat the source as an exact, literal path: never interpret `*`, `?`,
    /// `[`, `]`, `{`, `}` as glob metacharacters. Use for names that contain
    /// those characters. Conflicts with `--exclude`.
    #[arg(
        short = 'L',
        long = "literal",
        alias = "no-glob",
        conflicts_with = "exclude"
    )]
    pub literal: bool,

    /// Match case-insensitively regardless of the target's native rule.
    #[arg(long, conflicts_with = "case_sensitive")]
    pub ignore_case: bool,

    /// Match case-sensitively regardless of the target's native rule.
    #[arg(long, conflicts_with = "ignore_case")]
    pub case_sensitive: bool,

    /// Overwrite existing host files. Mutually exclusive with `--skip-existing`.
    #[arg(long, conflicts_with = "skip_existing")]
    pub force: bool,

    /// Skip silently when a host file already exists. Mutually
    /// exclusive with `--force`. Without either flag, an existing
    /// destination is a hard error.
    #[arg(long = "skip-existing", conflicts_with = "force")]
    pub skip_existing: bool,

    /// Password for encrypted containers (WinImage IMZ, password-protected
    /// `.zip` disks) or an encrypted filesystem (APFS FileVault - the volume
    /// password or personal recovery key).
    #[arg(long)]
    pub password: Option<String>,

    /// For a `.zip` holding more than one disk image, the archive entry to
    /// open (e.g. `--inside backup.img`). Matched by exact name, then case-
    /// insensitively, then by basename. Ignored for non-zip sources.
    #[arg(long = "inside", value_name = "NAME")]
    pub inside: Option<String>,

    /// Make deleted entries the filesystem can still read addressable as
    /// `NAME [deleted]` (QNX 2; see `ls --deleted`).
    #[arg(long)]
    pub deleted: bool,

    /// Convert text files' RS (0x1E) line separators to LF (QNX 2). Files that
    /// do not look like RS-separated text are extracted unchanged.
    #[arg(long = "rs-to-lf")]
    pub rs_to_lf: bool,

    /// How a file's resource fork and Finder info are written (HFS, HFS+, ProDOS, MFS).
    /// The default copies the data fork only and counts what it left behind.
    #[arg(long = "resource-forks", value_enum, default_value = "data-only")]
    pub resource_forks: CliResourceForkMode,

    #[command(flatten)]
    pub fs_override: FsDispatchOverride,
}

#[derive(Debug, Clone, Copy, ValueEnum)]
pub enum CliResourceForkMode {
    /// Drop resource forks entirely; write data forks only.
    DataOnly,
    /// macOS native: write the resource fork to `<file>/..namedfork/rsrc`.
    Native,
    /// AppleDouble sidecar: `._<filename>` next to each file.
    Appledouble,
    /// Separate `<filename>.rsrc` file alongside the data fork.
    SeparateRsrc,
    /// MacBinary: single `<filename>.bin` containing data + resource fork.
    Macbinary,
}

impl From<CliResourceForkMode> for fs_mac::resource_fork::ResourceForkMode {
    fn from(m: CliResourceForkMode) -> Self {
        use fs_mac::resource_fork::ResourceForkMode as M;
        match m {
            CliResourceForkMode::DataOnly => M::DataForkOnly,
            CliResourceForkMode::Native => M::Native,
            CliResourceForkMode::Appledouble => M::AppleDouble,
            CliResourceForkMode::SeparateRsrc => M::SeparateRsrc,
            CliResourceForkMode::Macbinary => M::MacBinary,
        }
    }
}

/// How to handle a host destination that already exists.
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub enum ConflictMode {
    Error,
    Force,
    SkipExisting,
}

/// Per-run extraction settings threaded through the walkers.
#[derive(Debug, Clone, Copy)]
struct ExtractOpts {
    conflict: ConflictMode,
    rs_to_lf: bool,
    forks: fs_mac::resource_fork::ResourceForkMode,
}

impl ConflictMode {
    fn from_flags(force: bool, skip_existing: bool) -> Self {
        match (force, skip_existing) {
            (true, _) => Self::Force,
            (_, true) => Self::SkipExisting,
            _ => Self::Error,
        }
    }
}

pub fn run(args: GetArgs) -> Result<()> {
    // Remote source: `rb-cli get rb://host:port/img@N SRC DST`. The daemon
    // streams the file's bytes; the client lands them on the host.
    // The fork layout writes `name/..namedfork/rsrc`, which only a macOS volume has.
    if cfg!(not(target_os = "macos")) && matches!(args.resource_forks, CliResourceForkMode::Native)
    {
        bail!("--resource-forks native needs macOS; use appledouble, separate-rsrc or macbinary");
    }
    #[cfg(feature = "remote")]
    if let Some(rref) = crate::remote::RemoteRef::parse(&args.image.path.to_string_lossy()) {
        if !matches!(args.resource_forks, CliResourceForkMode::DataOnly) {
            bail!("--resource-forks is not available for an rb:// source yet; it copies data forks only");
        }
        return remote_get(
            &rref,
            args.image.partition,
            &args.src,
            &args.dst,
            ConflictMode::from_flags(args.force, args.skip_existing),
        );
    }

    let pw_bytes = args.password.as_deref().map(|s| s.as_bytes());
    let (reader, mut ctx) = resolve_partition_streaming_forced_inside(
        &args.image.path,
        args.image.partition,
        pw_bytes,
        args.fs_override.fs_type.as_deref(),
        args.inside.as_deref(),
    )
    .map_err(|e| crate::cli::optical_hint::with_optical_hint(e, &args.image.path))?;
    args.fs_override.apply(&mut ctx);
    log_stderr(&ctx.label);
    let mut fs = ctx.open_ro(reader, args.password.as_deref()).map_err(|e| {
        crate::cli::optical_hint::with_optical_hint(
            anyhow!("opening filesystem: {e}"),
            &args.image.path,
        )
    })?;
    if args.deleted && !fs.set_show_deleted(true) {
        bail!("{} volumes keep no readable deleted entries", fs.fs_type());
    }

    // With neither flag, match the way the filesystem looks names up (LFI-005).
    let case_insensitive = crate::cli::glob::case_insensitive(
        args.ignore_case,
        args.case_sensitive,
        fs.case_insensitive_lookup(),
    );
    let opts = ExtractOpts {
        conflict: ConflictMode::from_flags(args.force, args.skip_existing),
        rs_to_lf: args.rs_to_lf,
        forks: args.resource_forks.into(),
    };

    // Decide the dispatch shape. Globs and exclude lists always go
    // through the glob walker; a literal source goes through resolve_path
    // and is treated as a single file or a recursive directory dump.
    // `--literal` (or a colon-grammar path on HFS / HFS+) forces the
    // resolve_path branch even for names that contain glob metacharacters.
    let colon = super::ls::colon_mode(&*fs, &args.src);
    if !args.literal && !colon && (has_glob_chars(&args.src) || !args.exclude.is_empty()) {
        return run_glob(
            &mut *fs,
            &args.src,
            &args.dst,
            &args.exclude,
            case_insensitive,
            args.recursive,
            opts,
        );
    }

    // Literal path.
    let entry = super::ls::resolve_path(&mut *fs, &args.src)
        .with_context(|| format!("resolving {:?}", args.src))?;
    if entry.is_directory() {
        if !args.recursive {
            bail!(
                "{src} is a directory; pass -r / --recursive to extract the tree",
                src = args.src
            );
        }
        // Directory dump: lay the tree under DST/<source-basename>/...,
        // matching cp/rsync convention. Implemented as a recursive walk
        // over the live FS — no need to spin up the glob matcher for a
        // single-rooted recursion. Decode the basename with the same escape /
        // colon rules used to resolve it, so a `\/`-bearing source folder lands
        // under its real name on the host.
        let base_name = crate::cli::parse::split_image_parent(&args.src, colon).1;
        let target_root = if base_name.is_empty() {
            args.dst.clone()
        } else {
            args.dst
                .join(fs_mac::resource_fork::sanitize_filename(&base_name))
        };
        ensure_dir(&target_root)?;
        let mut stats = ExtractStats::default();
        extract_directory_recursive(&mut *fs, &entry, &target_root, opts, &mut stats)?;
        summarize(&stats);
        return Ok(());
    }
    // Single entry: a symlink or special file goes the way it does inside a recursive dump.
    let host_target = decide_single_host_target(&args.dst, &entry);
    let mut stats = ExtractStats::default();
    extract_entry_to_host(&mut *fs, &entry, &host_target, opts, &mut stats)
        .with_context(|| format!("extracting {} to {}", args.src, host_target.display()))?;
    fork_note(stats.forks_left);
    Ok(())
}

/// Remote single-file extract over an `rb://` reference (Phase 0: one literal
/// file - globs and recursive-directory pulls need server-side walking and are
/// deferred to a later phase).
#[cfg(feature = "remote")]
fn remote_get(
    rref: &crate::remote::RemoteRef,
    partition: Option<crate::cli::img_at::PartSelector>,
    src: &str,
    dst: &Path,
    conflict: ConflictMode,
) -> Result<()> {
    if has_glob_chars(src) {
        bail!("glob patterns aren't supported over rb:// yet (Phase 0 fetches one literal file)");
    }
    let mut session = crate::remote::RemoteSession::connect(&rref.addr())?;
    let opened = session.open_image(&rref.path, partition)?;
    let handle = opened.handle;
    log_stderr(opened.label);

    // If DST is an existing dir (or written with a trailing separator), land
    // the file under it as SRC's basename — same rule as the local path.
    let dst_str = dst.to_string_lossy();
    let trailing_sep = dst_str.ends_with('/') || dst_str.ends_with('\\');
    let host_target = if dst.is_dir() || trailing_sep {
        dst.join(remote_basename(src))
    } else {
        dst.to_path_buf()
    };

    if host_target.exists() {
        match conflict {
            ConflictMode::Force => {}
            ConflictMode::SkipExisting => {
                log_stderr(format!("  skip (exists): {}", host_target.display()));
                return Ok(());
            }
            ConflictMode::Error => bail!(
                "destination exists: {} (pass --force or --skip-existing)",
                host_target.display()
            ),
        }
    }
    if let Some(parent) = host_target.parent() {
        ensure_dir(parent)?;
    }
    let mut out = std::fs::File::create(&host_target)
        .with_context(|| format!("creating {}", host_target.display()))?;
    let n = session
        .read_file(handle, src, &mut out)
        .with_context(|| format!("fetching {src}"))?;
    out_stdout(format!("Extracted: 1 file ({n} bytes)"));
    Ok(())
}

/// Last path component of a slash-separated source path.
#[cfg(feature = "remote")]
fn remote_basename(src: &str) -> &str {
    src.trim_end_matches('/').rsplit('/').next().unwrap_or(src)
}

fn run_glob(
    fs: &mut dyn Filesystem,
    src: &str,
    dst: &Path,
    exclude: &[String],
    case_insensitive: bool,
    recursive: bool,
    opts: ExtractOpts,
) -> Result<()> {
    let includes = compile_patterns(src, case_insensitive)?;
    let mut excludes = Vec::new();
    for ex in exclude {
        excludes.extend(compile_patterns(ex, case_insensitive)?);
    }
    let mut matches = collect_matches(fs, &includes, &excludes)?;
    if matches.is_empty() {
        bail!("no matches for {:?}", src);
    }

    // Sort shallowest-first so parent dirs land before their files.
    // Counting `/` is a cheap proxy for depth and matches the order
    // we'd need for `mkdir -p` to win.
    matches.sort_by_key(|(_, _, full)| full.matches('/').count());
    if recursive {
        crate::cli::glob::drop_nested(&mut matches);
    }

    let glob_root = compute_glob_root(src);
    ensure_dir(dst)?;

    let mut stats = ExtractStats::default();
    for (_parent, entry, full) in matches {
        let rel = strip_root_prefix(&full, &glob_root);
        let host_target = if rel.is_empty() {
            // The glob matched the root itself (rare); fall back to the
            // entry's name under DST.
            dst.join(fs_mac::resource_fork::sanitize_filename(&entry.name))
        } else {
            join_relative(dst, &rel)
        };

        match entry.entry_type {
            disk_core::entry::EntryType::Directory => {
                if !recursive {
                    log_stderr(format!("skip dir (no -r): {full}"));
                    stats.skipped_dirs += 1;
                    continue;
                }
                ensure_dir(&host_target)?;
                extract_directory_recursive(fs, &entry, &host_target, opts, &mut stats)?;
            }
            disk_core::entry::EntryType::File
            | disk_core::entry::EntryType::Symlink
            | disk_core::entry::EntryType::Special => {
                if let Some(parent) = host_target.parent() {
                    ensure_dir(parent)?;
                }
                let _ = extract_entry_to_host(fs, &entry, &host_target, opts, &mut stats)
                    .with_context(|| format!("extracting {full} to {}", host_target.display()))?;
            }
        }
    }
    summarize(&stats);
    Ok(())
}

/// Walk a directory and copy its contents into `host_target`. Used by
/// both the literal-directory path and matched-directory entries in
/// the glob path. `host_target` should already exist.
fn extract_directory_recursive(
    fs: &mut dyn Filesystem,
    dir: &FileEntry,
    host_target: &Path,
    opts: ExtractOpts,
    stats: &mut ExtractStats,
) -> Result<()> {
    crate::cli::glob::check_depth(&dir.path)?;
    let children = fs
        .list_directory(dir)
        .map_err(|e| anyhow!("list_directory {}: {e}", dir.path))?;
    for child in children {
        let host_child = host_target.join(fs_mac::resource_fork::sanitize_filename(&child.name));
        match child.entry_type {
            disk_core::entry::EntryType::Directory => {
                ensure_dir(&host_child)?;
                extract_directory_recursive(fs, &child, &host_child, opts, stats)?;
            }
            disk_core::entry::EntryType::File
            | disk_core::entry::EntryType::Symlink
            | disk_core::entry::EntryType::Special => {
                extract_entry_to_host(fs, &child, &host_child, opts, stats).with_context(|| {
                    format!("extracting {} to {}", child.path, host_child.display())
                })?;
            }
        }
    }
    Ok(())
}

/// Dispatch a single non-directory entry (file / symlink / special) to
/// the host. Returns `Ok(true)` if a file was written, `Ok(false)` if
/// skipped.
fn extract_entry_to_host(
    fs: &mut dyn Filesystem,
    entry: &FileEntry,
    host_target: &Path,
    opts: ExtractOpts,
    stats: &mut ExtractStats,
) -> Result<bool> {
    match entry.entry_type {
        disk_core::entry::EntryType::File => {
            let host_target = &claim_host_name(entry, host_target, opts, stats);
            let wrote = extract_file_to_host(fs, entry, host_target, opts)?;
            let data_only = opts.forks == fs_mac::resource_fork::ResourceForkMode::DataForkOnly;
            if wrote && data_only && entry.resource_fork_size.is_some_and(|n| n > 0) {
                stats.forks_left += 1;
            }
            if wrote {
                stats.files += 1;
            } else {
                stats.skipped_existing += 1;
            }
            Ok(wrote)
        }
        disk_core::entry::EntryType::Symlink => {
            // Cross-platform safe fallback: write the target as a plain
            // text file. Lossy but doesn't fail on Windows without
            // developer mode. Add `--symlinks=native` in a follow-up if
            // demand surfaces.
            let target = entry.symlink_target.clone().unwrap_or_default();
            let body = if target.is_empty() {
                String::new()
            } else {
                format!("{target}\n")
            };
            let host_target = &claim_host_name(entry, host_target, opts, stats);
            let wrote = write_bytes_to_host(host_target, body.as_bytes(), opts.conflict)?;
            if wrote {
                stats.symlinks += 1;
                log_stderr(format!(
                    "  symlink as text: {} -> {target} (use platform tools to recreate the link)",
                    host_target.display()
                ));
            } else {
                stats.skipped_existing += 1;
            }
            Ok(wrote)
        }
        disk_core::entry::EntryType::Special => {
            stats.skipped_special += 1;
            log_stderr(format!(
                "  skip special file: {} ({})",
                entry.path,
                entry.special_type.as_deref().unwrap_or("unknown kind")
            ));
            Ok(false)
        }
        disk_core::entry::EntryType::Directory => {
            // Caller is responsible for directory dispatch.
            unreachable!("extract_entry_to_host called on a directory");
        }
    }
}

/// Extract a single regular file. Returns `Ok(true)` if the file was
/// written, `Ok(false)` if it was skipped due to a conflict.
fn extract_file_to_host(
    fs: &mut dyn Filesystem,
    entry: &FileEntry,
    host_target: &Path,
    opts: ExtractOpts,
) -> Result<bool> {
    let regular = std::fs::symlink_metadata(host_target).map_or(true, |m| m.is_file());
    if regular && carries_mac_info(entry, opts.forks) {
        return extract_with_forks(fs, entry, host_target, opts);
    }
    if !settle_existing(host_target, opts.conflict)? {
        return Ok(false);
    }
    if let Some(parent) = host_target.parent() {
        ensure_dir(parent)?;
    }
    // Text files are small; anything bigger streams unchanged instead of loading into RAM.
    if opts.rs_to_lf && entry.size <= 16 << 20 {
        let data = fs
            .read_file(entry, usize::MAX)
            .map_err(|e| anyhow!("read_file({}): {e}", entry.path))?;
        if crate::fs::qnx2::looks_like_rs_text(&data) {
            std::fs::write(host_target, crate::fs::qnx2::rs_to_lf(&data))
                .with_context(|| format!("writing {}", host_target.display()))?;
            return Ok(true);
        }
    }
    write_host_file(host_target, |out| {
        fs.write_file_to(entry, out)
            .map(|_| ())
            .map_err(|e| anyhow!("write_file_to({}): {e}", entry.path))
    })?;
    Ok(true)
}

/// `target`, or `name~N` beside it when a file this run already wrote there takes one of its
/// outputs (`a` as MacBinary is `a.bin`, as a real `a.bin` is), the way the shared extractor names it.
fn claim_host_name(
    entry: &FileEntry,
    target: &Path,
    opts: ExtractOpts,
    stats: &mut ExtractStats,
) -> PathBuf {
    let dir = target
        .parent()
        .filter(|p| !p.as_os_str().is_empty())
        .unwrap_or_else(|| Path::new("."));
    let Some(name) = target.file_name().map(|n| n.to_string_lossy().into_owned()) else {
        return target.to_path_buf();
    };
    let mode = match carries_mac_info(entry, opts.forks) {
        true => opts.forks,
        false => fs_mac::resource_fork::ResourceForkMode::DataForkOnly,
    };
    let (folds, used) = stats
        .claims
        .entry(dir.to_path_buf())
        .or_insert_with(|| (rb_fsexporter::folds_case(dir), Default::default()));
    if rb_fsexporter::claim_outputs(entry, dir, &name, mode, *folds, used) {
        return target.to_path_buf();
    }
    match rb_fsexporter::free_name(entry, dir, &name, mode, *folds, used) {
        Some(free) => {
            log_stderr(format!(
                "  renamed: {} -> {free} (another file here writes that name)",
                entry.path
            ));
            dir.join(free)
        }
        None => target.to_path_buf(),
    }
}

/// Whether `mode` writes more than the data fork for `entry`.
fn carries_mac_info(entry: &FileEntry, mode: fs_mac::resource_fork::ResourceForkMode) -> bool {
    use fs_mac::resource_fork::ResourceForkMode as M;
    let rsrc = entry.resource_fork_size.is_some_and(|n| n > 0);
    let codes = [entry.type_code, entry.creator_code]
        .iter()
        .any(|c| c.is_some_and(|c| c != [0; 4]));
    match mode {
        M::DataForkOnly => false,
        M::AppleDouble => rsrc || codes,
        M::BinHex => true,
        _ => rsrc,
    }
}

/// `false` (after saying so) when `path` exists and is to be skipped; an error when it may not be replaced.
fn settle_existing(path: &Path, conflict: ConflictMode) -> Result<bool> {
    if !path.exists() {
        return Ok(true);
    }
    match conflict {
        ConflictMode::Force => Ok(true),
        ConflictMode::SkipExisting => {
            log_stderr(format!("  skip (exists): {}", path.display()));
            Ok(false)
        }
        ConflictMode::Error => bail!(
            "destination exists: {} (pass --force or --skip-existing)",
            path.display()
        ),
    }
}

/// Write `entry` with its fork through the shared exporter (LFI-013), staged beside the target
/// so a failure leaves nothing half-written; `name.bin` replaces `name` under MacBinary.
fn extract_with_forks(
    fs: &mut dyn Filesystem,
    entry: &FileEntry,
    host_target: &Path,
    opts: ExtractOpts,
) -> Result<bool> {
    let dir = host_target
        .parent()
        .filter(|p| !p.as_os_str().is_empty())
        .unwrap_or_else(|| Path::new("."));
    let name = host_target
        .file_name()
        .map(|n| n.to_string_lossy().into_owned())
        .ok_or_else(|| anyhow!("{} names no file", host_target.display()))?;
    let primary = fs_mac::fork_export::primary_output_path(entry, dir, &name, opts.forks);
    if !settle_existing(&primary, opts.conflict)? {
        return Ok(false);
    }
    ensure_dir(dir)?;
    let stage = tempfile::Builder::new()
        .prefix(".rb-")
        .tempdir_in(dir)
        .with_context(|| format!("creating a temporary folder in {}", dir.display()))?;
    fs_mac::fork_export::export_file_with_fork(fs, entry, stage.path(), &name, opts.forks)?;
    let mut made = Vec::new();
    for f in std::fs::read_dir(stage.path())? {
        let f = f?;
        let to = dir.join(f.file_name());
        if to != primary && !settle_existing(&to, opts.conflict)? {
            continue;
        }
        made.push((f.path(), to));
    }
    for (from, to) in made {
        std::fs::rename(&from, &to).with_context(|| format!("moving it to {}", to.display()))?;
    }
    if primary.file_name() != host_target.file_name() {
        log_stderr(format!("  wrote {}", primary.display()));
    }
    Ok(true)
}

/// Write a host file through `fill`. A regular file is written beside the target and moved over it,
/// so an error leaves no truncated file and keeps the one it replaced (LFI-015); a pipe is direct.
pub(crate) fn write_host_file(
    host_target: &Path,
    fill: impl FnOnce(&mut dyn std::io::Write) -> Result<()>,
) -> Result<()> {
    let regular = std::fs::symlink_metadata(host_target).map_or(true, |m| m.is_file());
    if !regular {
        let mut out = std::fs::File::create(host_target)
            .with_context(|| format!("opening {}", host_target.display()))?;
        return fill(&mut out);
    }
    let dir = host_target
        .parent()
        .filter(|p| !p.as_os_str().is_empty())
        .unwrap_or_else(|| Path::new("."));
    // A replaced file keeps its mode, a new one gets what `File::create` gave (0666 less umask).
    let kept = std::fs::metadata(host_target).ok().map(|m| m.permissions());
    let mut builder = tempfile::Builder::new();
    builder.prefix(".rb-");
    #[cfg(unix)]
    builder.permissions(std::os::unix::fs::PermissionsExt::from_mode(0o666));
    let mut part = builder
        .tempfile_in(dir)
        .with_context(|| format!("creating a temporary file in {}", dir.display()))?;
    fill(part.as_file_mut())?;
    part.persist(host_target).map_err(|e| {
        anyhow!(
            "moving it into place at {}: {}",
            host_target.display(),
            e.error
        )
    })?;
    if let Some(mode) = kept {
        let _ = std::fs::set_permissions(host_target, mode);
    }
    Ok(())
}

/// Write raw bytes to the host with conflict-handling. Used for
/// symlink-as-text payloads.
fn write_bytes_to_host(host_target: &Path, bytes: &[u8], conflict: ConflictMode) -> Result<bool> {
    if host_target.exists() {
        match conflict {
            ConflictMode::Force => {}
            ConflictMode::SkipExisting => return Ok(false),
            ConflictMode::Error => bail!(
                "destination exists: {} (pass --force or --skip-existing)",
                host_target.display()
            ),
        }
    }
    if let Some(parent) = host_target.parent() {
        ensure_dir(parent)?;
    }
    std::fs::write(host_target, bytes)
        .with_context(|| format!("writing {}", host_target.display()))?;
    Ok(true)
}

/// Decide where a single-file extract should land on the host.
///
///  * If `dst` is an existing directory **or** the user wrote it with
///    a trailing separator, the target is `dst/<entry.name>`.
///  * Otherwise the target is `dst` verbatim.
fn decide_single_host_target(dst: &Path, entry: &FileEntry) -> PathBuf {
    let dst_str = dst.to_string_lossy();
    let trailing_sep = dst_str.ends_with('/') || dst_str.ends_with('\\');
    // The on-disk name made safe for the host, as the glob and recursive paths do: an HFS `/`
    // made a subfolder, and on Windows a `:` opened an alternate stream (LFI-009).
    if dst.is_dir() || trailing_sep {
        dst.join(fs_mac::resource_fork::sanitize_filename(&entry.name))
    } else {
        dst.to_path_buf()
    }
}

/// `mkdir -p` with a clean error message. No-op on a path that already
/// exists as a directory; errors if the path exists as a non-directory.
fn ensure_dir(p: &Path) -> Result<()> {
    if p.as_os_str().is_empty() {
        return Ok(());
    }
    if p.exists() {
        if !p.is_dir() {
            bail!(
                "destination already exists and is not a directory: {}",
                p.display()
            );
        }
        return Ok(());
    }
    std::fs::create_dir_all(p).with_context(|| format!("creating directory {}", p.display()))
}

/// Join a slash-separated relative path onto a host base. Splits on
/// `/` rather than passing the whole string in one shot so Windows
/// host paths don't get confused.
fn join_relative(base: &Path, rel: &str) -> PathBuf {
    let mut out = base.to_path_buf();
    // Catalog names are data: `..` or an absolute name must stay under `base`; a name's own `/`
    // arrives escaped from the walker, so the components are the real names.
    for component in crate::cli::glob::split_walked(rel) {
        out.push(fs_mac::resource_fork::sanitize_filename(&component));
    }
    out
}

#[derive(Debug, Default)]
struct ExtractStats {
    files: u64,
    /// Files written whose resource fork `get` does not copy.
    forks_left: u64,
    symlinks: u64,
    skipped_dirs: u64,
    skipped_existing: u64,
    skipped_special: u64,
    /// Per host folder: whether it folds case, and the outputs this run wrote there.
    claims: std::collections::HashMap<PathBuf, (bool, std::collections::HashSet<String>)>,
}

fn summarize(stats: &ExtractStats) {
    if stats.files == 0
        && stats.symlinks == 0
        && stats.skipped_dirs == 0
        && stats.skipped_existing == 0
        && stats.skipped_special == 0
    {
        return;
    }
    let mut parts = Vec::new();
    if stats.files > 0 {
        parts.push(format!("{} file(s)", stats.files));
    }
    if stats.symlinks > 0 {
        parts.push(format!("{} symlink(s)", stats.symlinks));
    }
    if stats.skipped_dirs > 0 {
        parts.push(format!("{} dir(s) skipped (no -r)", stats.skipped_dirs));
    }
    if stats.skipped_existing > 0 {
        parts.push(format!("{} skipped existing", stats.skipped_existing));
    }
    if stats.skipped_special > 0 {
        parts.push(format!("{} special skipped", stats.skipped_special));
    }
    out_stdout(format!("Extracted: {}", parts.join(", ")));
    fork_note(stats.forks_left);
}

/// `get` writes data forks only; one that leaves a fork behind says so, not silently (LFI-013).
fn fork_note(forks_left: u64) {
    if forks_left > 0 {
        log_stderr(format!(
            "Note: {forks_left} file(s) have a resource fork that was not copied; \
             pass --resource-forks appledouble (or macbinary, separate-rsrc, native) to keep it"
        ));
    }
}

#[cfg(test)]
mod tests {
    use super::*;

    #[test]
    fn join_relative_splits_on_slashes() {
        let base = PathBuf::from("/tmp/out");
        assert_eq!(
            join_relative(&base, "a.txt"),
            PathBuf::from("/tmp/out/a.txt")
        );
        assert_eq!(
            join_relative(&base, "sub/a.txt"),
            PathBuf::from("/tmp/out/sub/a.txt")
        );
        // Empty components are dropped.
        assert_eq!(
            join_relative(&base, "/foo//bar"),
            PathBuf::from("/tmp/out/foo/bar")
        );
    }

    #[test]
    fn conflict_mode_precedence() {
        assert_eq!(ConflictMode::from_flags(false, false), ConflictMode::Error);
        assert_eq!(ConflictMode::from_flags(true, false), ConflictMode::Force);
        assert_eq!(
            ConflictMode::from_flags(false, true),
            ConflictMode::SkipExisting
        );
        // `clap` rejects `--force --skip-existing` at parse time; if both
        // somehow set, --force wins (matches the cli behaviour shown by
        // run flow before clap conflicts kick in).
        assert_eq!(ConflictMode::from_flags(true, true), ConflictMode::Force);
    }

    #[test]
    fn decide_single_target_with_trailing_slash_descends() {
        let entry = FileEntry::new_file("a.txt".into(), "/a.txt".into(), 0, 0);
        // Trailing slash forces directory semantics.
        let target = decide_single_host_target(&PathBuf::from("out/"), &entry);
        assert_eq!(target, PathBuf::from("out/").join("a.txt"));
    }

    #[test]
    fn decide_single_target_literal_keeps_path() {
        let entry = FileEntry::new_file("a.txt".into(), "/a.txt".into(), 0, 0);
        let target = decide_single_host_target(&PathBuf::from("out.txt"), &entry);
        assert_eq!(target, PathBuf::from("out.txt"));
    }
}
