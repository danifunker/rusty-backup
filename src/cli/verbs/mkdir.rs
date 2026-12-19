//! `rb-cli mkdir IMG[@N] PATH` — create a directory inside a filesystem.
//! Generic across every EditableFilesystem.

use anyhow::{anyhow, bail, Result};
use clap::Args;

use crate::cli::img_at::ImageRef;
use crate::cli::logging::log_stderr;
#[cfg(feature = "remote")]
use crate::cli::parse::split_mac_path;
use disk_core::filesystem::CreateDirectoryOptions;

#[derive(Debug, Args)]
pub struct MkdirArgs {
    /// Image reference (`path` or `path@N` for the 1-based partition index).
    pub image: ImageRef,

    /// `--fs-type`, for a volume with no signature (CP/M), as `put` takes it (LFI-029).
    #[command(flatten)]
    pub fs_override: crate::cli::resolve::FsDispatchOverride,

    /// Directory path to create. The parent must exist (no `-p`-style
    /// auto-creation in Phase B). A literal `/` in the new name is written
    /// `\/`; on HFS / HFS+ a `:`-separated path also works.
    pub path: String,

    /// Accepted for consistency with `ls`/`get`/`rm`; `mkdir` always treats
    /// the path as an exact literal path (it never globs), so glob
    /// metacharacters in a name are used verbatim with or without it.
    #[arg(short = 'L', long = "literal", alias = "no-glob")]
    pub literal: bool,
}

pub fn run(args: MkdirArgs) -> Result<()> {
    // Remote: `rb-cli mkdir rb://host:port/img@N /NEWDIR` — stage + apply.
    // Remote addressing is slash-only (the daemon resolves the path itself).
    #[cfg(feature = "remote")]
    if let Some(rref) = crate::remote::RemoteRef::parse(&args.image.path.to_string_lossy()) {
        let (parent_path, name) = split_mac_path(&args.path)?;
        if name.is_empty() {
            bail!("directory path has no basename");
        }
        let mut session = crate::remote::RemoteSession::connect(&rref.addr())?;
        let sid = session.open_session(&rref.path, args.image.partition)?;
        session.stage_mkdir(sid, &parent_path, &name, None)?;
        let made = session.apply(sid)?;
        session.close_session(sid)?;
        if made == 0 {
            bail!("{} already exists", args.path);
        }
        return Ok(());
    }

    let (file, mut ctx, commit) = crate::cli::resolve::resolve_partition_rw_forced(
        &args.image.path,
        args.image.partition,
        args.fs_override.fs_type.as_deref(),
    )?;
    args.fs_override.apply(&mut ctx);
    log_stderr(&ctx.label);
    let mut fs = ctx
        .open_editable(file)
        .map_err(|e| crate::cli::resolve::write_open_error("opening filesystem for write", e))?;

    // Resolve parent + leaf with the shared escape / colon grammar so a new
    // directory whose name contains a literal `/` can be created.
    let (parent, name) = super::ls::resolve_parent(fs.as_filesystem_mut(), &args.path)?;
    if name.is_empty() {
        bail!("directory path has no basename");
    }
    if !parent.is_directory() {
        bail!("parent is not a directory: {}", args.path);
    }

    // Early duplicate check so the user-facing message names the path.
    let fold = fs.case_insensitive_lookup();
    let children = fs
        .list_directory(&parent)
        .map_err(|e| anyhow!("list_directory: {e}"))?;
    let already = disk_core::filesystem::find_child(fold, &children, &name).is_some();
    if already {
        bail!("{} already exists", args.path);
    }

    fs.create_directory(&parent, &name, &CreateDirectoryOptions::default())
        .map_err(|e| anyhow!("create_directory: {e}"))?;
    fs.sync_metadata()
        .map_err(|e| anyhow!("sync_metadata: {e}"))?;
    drop(fs);
    commit.commit()?;
    Ok(())
}
