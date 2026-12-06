//! `rb-cli icon-starts IN OUT [--to one-based|zero-based]`: copy a Unisys ICON hard disk for the
//! other system release by restating its QNX 2 partition starts.
//!
//! Release 4.10 (LEXICON) stores a QNX 2 entry's start 1-based and release 5.00 stores it
//! 0-based; each release's disk driver, loader and `mount` read only their own, so a disk moves
//! between releases by converting it. Rusty Backup reads both. The source is never changed. See
//! `docs/PLAN-qnx.md` and `crate::rbformats::icon_hd`.

use anyhow::{bail, Result};
use clap::Args;
use std::path::PathBuf;

use crate::cli::logging::{log_stderr, out_stdout};
use crate::rbformats::icon_hd::{rebase_starts, start_base_of_path, StartBase};

#[derive(Debug, Args)]
pub struct IconStartsArgs {
    /// ICON hard-disk image to read.
    pub input: PathBuf,
    /// Image to write.
    pub output: PathBuf,
    /// The convention to write: one-based (release 4.10) or zero-based (release 5.00). Defaults
    /// to the one INPUT does not use.
    #[arg(long)]
    pub to: Option<String>,
    /// Replace OUTPUT when it already exists.
    #[arg(long)]
    pub overwrite: bool,
}

pub fn run(args: IconStartsArgs) -> Result<()> {
    if !args.input.is_file() {
        bail!("{} is not a file", args.input.display());
    }
    let Some(from) = start_base_of_path(&args.input) else {
        bail!(
            "{} is not an ICON hard disk with a formatted QNX 2 partition",
            args.input.display()
        );
    };
    let to = match &args.to {
        Some(s) => match StartBase::parse(s) {
            Some(b) => b,
            None => bail!("--to takes one-based or zero-based, not {s:?}"),
        },
        None => from.other(),
    };
    if args.output.exists() && !args.overwrite {
        bail!(
            "{} already exists; pass --overwrite to replace it",
            args.output.display()
        );
    }
    log_stderr(format!(
        "rb-cli icon-starts: {} (release {}, {}) -> {} (release {}, {})",
        args.input.display(),
        from.release(),
        from.label(),
        args.output.display(),
        to.release(),
        to.label()
    ));
    let rebased = rebase_starts(&args.input, &args.output, to, |_, _| true)?;
    for r in &rebased {
        out_stdout(format!(
            "partition {}: start {} -> {}",
            r.slot + 1,
            r.from,
            r.to
        ));
    }
    Ok(())
}
