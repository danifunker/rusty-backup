//! `rb-cli rm IMG[@N] PATH` — delete a file or directory from a
//! filesystem. Generic across every EditableFilesystem.

use anyhow::{anyhow, bail, Result};
use clap::Args;

use crate::cli::glob::{collect_matches, compile_patterns};
use crate::cli::img_at::ImageRef;
use crate::cli::logging::{log_stderr, out_stdout};
use crate::cli::resolve::{resolve_partition_rw_forced, FsDispatchOverride};

#[derive(Debug, Args)]
pub struct RmArgs {
    /// Image reference (`path` or `path@N` for the 1-based partition index).
    pub image: ImageRef,

    /// Path or glob pattern inside the filesystem (one exact path on a remote `rb://` image). Patterns containing
    /// `*`, `?`, `[`, or `{` walk the volume and delete every match.
    /// Pass `--literal` to delete a single path verbatim when its name
    /// contains those characters. A literal `/` in a name is written `\/`
    /// (or use a `:`-separated path on HFS / HFS+, which also forces literal).
    pub path: String,

    /// Recursively delete directories (matches will include directories
    /// without this flag, but they get rejected unless --recursive).
    #[arg(long, short = 'r')]
    pub recursive: bool,

    /// Exclude paths matching this glob from deletion. Repeatable.
    /// Exclude always wins over the positional pattern.
    #[arg(long = "exclude")]
    pub exclude: Vec<String>,

    /// Treat the path as an exact, literal path: never interpret `*`, `?`,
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

    #[command(flatten)]
    pub fs_override: FsDispatchOverride,
}

pub fn run(args: RmArgs) -> Result<()> {
    run_with_budget(args, None)
}

/// As [`run`], with a size ceiling for the filesystems that rebuild their whole
/// image on commit (SquashFS). `rb-cli squashfs rm` is the only caller that
/// passes one; see [`super::squashfs`].
pub fn run_with_budget(
    args: RmArgs,
    budget: Option<fs_squashfs::squashfs_edit::SizeBudget>,
) -> Result<()> {
    // Remote: `rb-cli rm rb://host:port/img@N /PATH` - one exact path, stage + apply.
    #[cfg(feature = "remote")]
    if let Some(rref) = crate::remote::RemoteRef::parse(&args.image.path.to_string_lossy()) {
        return run_remote(&args, &rref);
    }
    let (file, mut ctx, commit) = resolve_partition_rw_forced(
        &args.image.path,
        args.image.partition,
        args.fs_override.fs_type.as_deref(),
    )?;
    args.fs_override.apply(&mut ctx);
    ctx.rebuild_budget = budget;
    log_stderr(&ctx.label);
    let mut fs = ctx
        .open_editable(file)
        .map_err(|e| crate::cli::resolve::write_open_error("opening filesystem for write", e))?;

    // With neither flag, match the way the filesystem looks names up (LFI-005).
    let case_insensitive = crate::cli::glob::case_insensitive(
        args.ignore_case,
        args.case_sensitive,
        fs.case_insensitive_lookup(),
    );

    // `--literal` (or a colon-grammar path on HFS / HFS+) forces the exact
    // single-path delete even for names that contain glob metacharacters.
    let colon = super::ls::colon_mode(fs.as_filesystem(), &args.path);
    if !args.literal && !colon && (has_glob_chars(&args.path) || !args.exclude.is_empty()) {
        // Glob path — collect everything, sort deepest-first so we delete
        // children before parents, then apply.
        let includes = compile_patterns(&args.path, case_insensitive)?;
        let mut excludes = Vec::new();
        for ex in &args.exclude {
            excludes.extend(compile_patterns(ex, case_insensitive)?);
        }
        let mut matches = collect_matches(fs.as_filesystem_mut(), &includes, &excludes)?;
        // Deepest-first: more slashes = deeper.
        matches.sort_by_key(|m| std::cmp::Reverse(m.2.matches('/').count()));
        if matches.is_empty() {
            bail!("no matches for {:?}", args.path);
        }
        let mut count_files = 0u64;
        let mut count_dirs = 0u64;
        let remove_all = || -> Result<()> {
            for (parent, entry, full) in matches {
                // Looked up again: earlier deletes can move a record (an HFS B-tree reshuffle), so a
                // handle from the walk, or a listing kept from before, may be stale (LFI-024).
                let fresh = disk_core::filesystem::lookup_child(
                    fs.as_filesystem_mut(),
                    &parent,
                    &entry.name,
                )
                .map_err(|e| anyhow!("list_directory for {full}: {e}"))?;
                let Some(entry) = fresh else {
                    continue;
                };
                if entry.is_directory() {
                    if !args.recursive {
                        out_stdout(format!("  SKIP {full} (directory; pass --recursive)"));
                        continue;
                    }
                    fs.delete_recursive(&parent, &entry)
                        .map_err(|e| anyhow!("delete_recursive {full}: {e}"))?;
                    count_dirs += 1;
                } else {
                    fs.delete_entry(&parent, &entry)
                        .map_err(|e| anyhow!("delete_entry {full}: {e}"))?;
                    count_files += 1;
                }
            }
            Ok(())
        };
        if let Err(e) = remove_all() {
            let sync = move || {
                let synced = fs.sync_metadata().map_err(|e| e.to_string());
                drop(fs);
                synced
            };
            let done = count_files + count_dirs;
            return Err(super::keep_partial(
                e,
                done,
                "item(s) removed",
                sync,
                || commit.commit(),
            ));
        }
        fs.sync_metadata()
            .map_err(|e| anyhow!("sync_metadata: {e}"))?;
        drop(fs);
        commit.commit()?;
        out_stdout(format!(
            "Removed {count_files} file(s) and {count_dirs} directory tree(s)"
        ));
        return Ok(());
    }

    // Literal-path single delete. Resolve parent + leaf with the shared escape
    // / colon grammar so a name containing a literal `/` is addressable.
    let (parent, name) = super::ls::resolve_parent(fs.as_filesystem_mut(), &args.path)?;
    if name.is_empty() {
        bail!("path has no basename");
    }
    let fold = fs.case_insensitive_lookup();
    let children = fs
        .list_directory(&parent)
        .map_err(|e| anyhow!("list_directory: {e}"))?;
    let entry = disk_core::filesystem::find_child(fold, &children, &name)
        .cloned()
        .ok_or_else(|| anyhow!("not found: {}", args.path))?;

    if entry.is_directory() {
        if !args.recursive {
            bail!(
                "{} is a directory; pass -r / --recursive to delete it and its contents",
                args.path
            );
        }
        fs.delete_recursive(&parent, &entry)
            .map_err(|e| anyhow!("delete_recursive: {e}"))?;
    } else {
        fs.delete_entry(&parent, &entry)
            .map_err(|e| anyhow!("delete_entry: {e}"))?;
    }
    fs.sync_metadata()
        .map_err(|e| anyhow!("sync_metadata: {e}"))?;
    drop(fs);
    commit.commit()?;
    Ok(())
}

#[cfg(feature = "remote")]
fn run_remote(args: &RmArgs, rref: &crate::remote::RemoteRef) -> Result<()> {
    if !args.literal && (has_glob_chars(&args.path) || !args.exclude.is_empty()) {
        bail!("patterns are not supported on a remote image; name one path, or pass --literal");
    }
    let (folders, name) = crate::cli::parse::split_image_parent(&args.path, false);
    if name.is_empty() {
        bail!("path has no basename");
    }
    let escape = |c: &String| crate::cli::parse::escape_path_component(c);
    let parent = format!(
        "/{}",
        folders.iter().map(escape).collect::<Vec<_>>().join("/")
    );
    let mut session = crate::remote::RemoteSession::connect(&rref.addr())?;
    let sid = session.open_session(&rref.path, args.image.partition.clone())?;
    session.stage_delete(sid, &parent, &name, args.recursive)?;
    let removed = session.apply(sid);
    session.close_session(sid)?;
    if removed? == 0 {
        bail!("not found: {}", args.path);
    }
    Ok(())
}

use crate::cli::copy_paths::has_glob_chars;
