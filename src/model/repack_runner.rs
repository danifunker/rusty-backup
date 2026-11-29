//! Background worker for the Human68k (X68000) "Defragment" action: clone
//! the partition into a fresh, contiguously-packed volume and write it back
//! over the partition region of the image file.
//!
//! Shared by the GUI inspect tab (the per-partition "Defragment" button)
//! and modeled on [`super::chd_expand_runner`]: spawn returns a shared
//! [`RepackStatus`] the caller polls each frame. The heavy lifting lives in
//! [`fs_pc::human68k_clone::stream_defragmented_human68k`] — the same
//! engine the `rb-cli repack` verb calls — so the GUI and CLI behave
//! identically.
//!
//! The clone reads the source fully into a tempfile before draining it back
//! to the writer, so the read-only source handle and the read-write
//! write-back handle (both onto the same file) never race.

use std::fs::OpenOptions;
use std::io::{Seek, SeekFrom, Write};
use std::path::{Path, PathBuf};
use std::sync::{Arc, Mutex};

use super::status::RepackStatus;
use disk_core::display::format_size;
use disk_core::filesystem::Filesystem;
use fs_pc::human68k::Human68kFilesystem;
use fs_pc::human68k_clone::stream_defragmented_human68k;

/// Spawn a worker that defragments the Human68k partition at
/// `partition_offset` inside the image at `path`, in place. Returns a
/// shared status the caller polls each frame.
pub fn spawn(
    path: PathBuf,
    partition_offset: u64,
    partition_size: u64,
) -> Arc<Mutex<RepackStatus>> {
    let status = Arc::new(Mutex::new(RepackStatus::default()));
    let status_clone = Arc::clone(&status);
    crate::model::worker::spawn_guarded(Arc::clone(&status), "repack", move || {
        if let Err(e) = run_repack(&path, partition_offset, partition_size, &status_clone) {
            if let Ok(mut s) = status_clone.lock() {
                s.error = Some(format!("{e}"));
            }
        }
        if let Ok(mut s) = status_clone.lock() {
            s.finished = true;
        }
        Ok(())
    });
    status
}

fn log(status: &Arc<Mutex<RepackStatus>>, msg: impl Into<String>) {
    if let Ok(mut s) = status.lock() {
        s.log_messages.push(msg.into());
    }
}

fn run_repack(
    path: &Path,
    partition_offset: u64,
    partition_size: u64,
    status: &Arc<Mutex<RepackStatus>>,
) -> anyhow::Result<()> {
    let ro = std::fs::File::open(path)
        .map_err(|e| anyhow::anyhow!("opening {} for reading: {e}", path.display()))?;
    let mut rw = OpenOptions::new()
        .read(true)
        .write(true)
        .open(path)
        .map_err(|e| anyhow::anyhow!("opening {} for writing: {e}", path.display()))?;
    let mut log_cb = |s: &str| log(status, s.to_string());
    let mut progress_cb = |done: u64, total: u64| {
        if let Ok(mut s) = status.lock() {
            s.current_bytes = done;
            s.total_bytes = total;
        }
    };
    let summary = repack_human68k(
        ro,
        partition_offset,
        partition_size,
        None,
        &mut rw,
        &mut log_cb,
        &mut progress_cb,
    )?;
    if let Ok(mut s) = status.lock() {
        s.summary = Some(summary);
    }
    Ok(())
}

/// Defragment the Human68k volume at `offset` in `source` into `rw` at the same offset, packed into
/// `target` bytes (default: the volume's own size); the GUI's job and `rb-cli repack` share it.
pub fn repack_human68k<R: std::io::Read + Seek + Send + 'static, W: Write + Seek>(
    source: R,
    offset: u64,
    partition_size: u64,
    target: Option<u64>,
    rw: &mut W,
    log_cb: &mut dyn FnMut(&str),
    progress_cb: &mut dyn FnMut(u64, u64),
) -> anyhow::Result<String> {
    // Opening the filesystem also checks the partition really is a Human68k volume.
    let mut source = Human68kFilesystem::open(source, offset).map_err(|e| {
        anyhow::anyhow!("partition at offset {offset} is not a Human68k volume: {e}")
    })?;
    // The volume's declared size is a whole number of its sectors, unlike a 256-byte SASI table's.
    let fs_size = source.total_size();
    let target = target.unwrap_or(fs_size);
    // The repack writes all of it, so a size past the partition would run into the next (MWR-004).
    if partition_size > 0 && target > partition_size {
        anyhow::bail!(
            "packing into {} would pass the partition's {}; refusing to write past it",
            format_size(target),
            format_size(partition_size)
        );
    }
    log_cb(&format!(
        "Defragmenting Human68k volume into {}",
        format_size(target)
    ));
    rw.seek(SeekFrom::Start(offset))?;
    let mut progress = |done: u64| progress_cb(done, target);
    let report = stream_defragmented_human68k(&mut source, target, rw, log_cb, &mut progress)
        .map_err(|e| anyhow::anyhow!("repack failed: {e}"))?;
    rw.flush()?;
    for w in &report.warnings {
        log_cb(&format!("Warning: {w}"));
    }
    let summary = format!(
        "Defragment complete: {} dir(s) / {} file(s) / {} packed",
        report.dirs_copied,
        report.files_copied,
        format_size(report.bytes_copied),
    );
    log_cb(&summary);
    Ok(summary)
}
