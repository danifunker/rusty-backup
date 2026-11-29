//! `rb-cli repack IMG[@N]` — defragment a Human68k (X68000) partition in
//! place. Clones the volume into a fresh, contiguously-packed copy and
//! writes that back over the partition region.
//!
//! **Scope.** This repacks the *filesystem* inside the partition — it does
//! NOT modify the partition table. With `--size` smaller than the
//! partition, the volume is packed into the smaller footprint and the
//! freed tail is left unused (shrinking the partition table itself is a
//! separate operation, out of scope for v1). Human68k FAT16 volumes only
//! (the real X68000 SCSI/SASI HDD shape); FAT12 floppies use the
//! floppy-container converter.
//!
//! Why this exists: the in-place resizer
//! ([`fs_pc::human68k::resize_human68k_in_place`]) keeps every cluster
//! at its original byte offset so existing files stay byte-exact, which
//! means it can only trim trailing free space. `repack` reclaims holes
//! left by deleted/relocated files.

use anyhow::{Context, Result};
use clap::Args;

use crate::cli::img_at::ImageRef;
use crate::cli::logging::log_stderr;
use crate::cli::parse::parse_size;
use crate::cli::resolve::{resolve_partition_ro, resolve_partition_rw};

#[derive(Debug, Args)]
pub struct RepackArgs {
    /// Image reference (`path` or `path@N` for the 1-based partition index).
    pub image: ImageRef,

    /// New filesystem size in bytes (default: the partition's current
    /// size). Accepts suffixes (`K`, `M`, `G`). Must not exceed the
    /// partition capacity.
    #[arg(long)]
    pub size: Option<String>,
}

pub fn run(args: RepackArgs) -> Result<()> {
    // Read-only handle for the clone source. Opening the filesystem also
    // validates that the selected partition is actually a Human68k volume.
    let (ro_file, ctx) = resolve_partition_ro(&args.image.path, args.image.partition.clone())?;
    log_stderr(&ctx.label);
    // Opening the Human68k driver directly used to skip the routing decision the
    // read path had already made, and a plain FAT16 volume opens cleanly as
    // Human68k — the two share a BPB layout, which is deliberate (X68000
    // floppies use the standard MS-DOS one). So `repack` silently rebuilt a FAT
    // volume through a driver with no long-filename concept and `payload.bin`
    // came back as `PAYLOAD.BIN` (R-023). Ask the dispatch instead.
    if ctx.type_string.as_deref() != Some("human68k") {
        return Err(crate::cli::exit::usage(format!(
            "`repack` is for Human68k (X68000) volumes; the volume at offset {} is {}. \
             A plain FAT volume opens as Human68k because the two share a BPB layout, but \
             rebuilding it through the Human68k driver would drop every long filename. \
             Use `rb-cli resize` to change a FAT volume's size.",
            ctx.offset, ctx.type_name,
        )));
    }
    let target = match &args.size {
        Some(t) => Some(parse_size(t).context("parsing --size")?),
        None => None,
    };
    // The model's repack, shared with the GUI's Defragment (LWR-017). Its source reads into a
    // temp file before writing back, so the separate RW handle never races it.
    let (mut rw_file, _, commit) =
        resolve_partition_rw(&args.image.path, args.image.partition.clone())?;
    let mut log_cb = |s: &str| log_stderr(format!("  {s}"));
    let summary = crate::model::repack_runner::repack_human68k(
        ro_file,
        ctx.offset,
        ctx.size,
        target,
        &mut rw_file,
        &mut log_cb,
        &mut |_, _| {},
    )?;
    drop(rw_file);
    commit.commit()?;
    log_stderr(summary);
    Ok(())
}
