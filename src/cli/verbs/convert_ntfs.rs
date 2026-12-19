//! `rb-cli convert-ntfs IMG[@N] --to VERSION` - make an NTFS volume the version another Windows
//! uses, in a copy of the image unless `--in-place`. The work is `model::ntfs_version`.

use std::path::PathBuf;

use anyhow::{bail, Context, Result};
use clap::Args;

use crate::cli::img_at::ImageRef;
use crate::cli::logging::log_stderr;
use crate::cli::resolve::{resolve_partition_ro, resolve_partition_rw};
use crate::cli::verbs::new::NtfsVersionArg;
use crate::model::ntfs_version;

#[derive(Debug, Args)]
pub struct ConvertNtfsArgs {
    /// Image reference (`path` or `path@N` for the 1-based partition index).
    pub image: ImageRef,
    /// The version to make it: `1.2` (NT 3.5 to 4.0), `3.0` (Windows 2000), `xp` (XP and
    /// Server 2003) or `3.1` (Windows 7 and later).
    #[arg(long, value_enum)]
    pub to: NtfsVersionArg,
    /// Write the converted image here (default: `NAME-ntfs-VERSION.EXT` beside the image).
    #[arg(long, conflicts_with = "in_place")]
    pub out: Option<PathBuf>,
    /// Change the image itself instead of writing a copy.
    #[arg(long)]
    pub in_place: bool,
    /// Replace the output file if it exists.
    #[arg(long)]
    pub overwrite: bool,
}

pub fn run(args: ConvertNtfsArgs) -> Result<()> {
    let source = args.image.path.clone();
    let to = args.to.version();
    let (file, ctx) = resolve_partition_ro(&source, args.image.partition.clone())?;
    log_stderr(&ctx.label);
    // Said before a large image is copied for nothing.
    if ntfs_version::check(file, ctx.offset, to)? == to {
        println!("The volume is already NTFS {}", to.label());
        return Ok(());
    }
    let target = if args.in_place {
        source.clone()
    } else {
        if !source.is_file() {
            bail!("{} is not an image file; pass --in-place", source.display());
        }
        let out = args.out.unwrap_or_else(|| {
            let stem = source.file_stem().unwrap_or_default().to_string_lossy();
            let mut name = format!("{stem}-ntfs-{}", args.to.name());
            if let Some(ext) = source.extension() {
                name.push('.');
                name.push_str(&ext.to_string_lossy());
            }
            source.with_file_name(name)
        });
        crate::cli::outputs::check_new_output(&out, args.overwrite)?;
        if out.exists() && out.canonicalize()? == source.canonicalize()? {
            bail!("the output is the image itself; pass --in-place");
        }
        log_stderr(format!("Copying the image to {}", out.display()));
        std::fs::copy(&source, &out).with_context(|| format!("writing {}", out.display()))?;
        out
    };
    let result = resolve_partition_rw(&target, args.image.partition.clone()).and_then(
        |(mut io, ctx, commit)| {
            let mut log = |s: &str| log_stderr(format!("  {s}"));
            let said =
                ntfs_version::convert(&mut io, ctx.offset, ctx.size, to, &mut log, &mut |_, _| {})?;
            drop(io);
            commit.commit()?;
            Ok(said)
        },
    );
    if result.is_err() && !args.in_place {
        let _ = std::fs::remove_file(&target);
    }
    println!("{}", result?);
    if !args.in_place {
        println!("wrote {}", target.display());
    }
    Ok(())
}
