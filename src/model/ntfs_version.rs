//! Converting an NTFS volume to the version another Windows makes: `rb-cli convert-ntfs` and
//! Inspect's "NTFS Version..." share this. The 3.x versions convert in place; going to or from
//! 1.2 (NT 4.0) rebuilds the volume in a temporary file and writes it back. What each carries
//! over is in `fs_pc::ntfs::convert`.

use std::io::{Read, Seek, SeekFrom, Write};
use std::path::Path;

use anyhow::{anyhow, bail, Result};
use fs_pc::ntfs::{convert, NtfsFilesystem};
use fs_pc::ntfs_clone::rebuild_ntfs;

use crate::model::format::NtfsVersion;
use disk_core::filesystem::Filesystem;

fn open<R: Read + Seek + Send>(io: R, offset: u64) -> Result<NtfsFilesystem<R>> {
    NtfsFilesystem::open(io, offset).map_err(|e| anyhow!("not an NTFS volume that opens: {e}"))
}

/// The version of the volume at `offset` of a plain image file; `None` for a container.
pub fn version_at(path: &Path, offset: u64) -> Option<NtfsVersion> {
    let file = std::fs::File::open(path).ok()?;
    convert::version_of(&mut open(file, offset).ok()?)
}

/// The version of the volume at `offset`, after checking that it can be converted to `to`.
pub fn check<R: Read + Seek + Send>(io: R, offset: u64, to: NtfsVersion) -> Result<NtfsVersion> {
    let mut fs = open(io, offset)?;
    let from = convert::version_of(&mut fs)
        .ok_or_else(|| anyhow!("this volume's NTFS version is not one this converts"))?;
    if from == to {
        return Ok(from);
    }
    convert::check_ready(&mut fs)?;
    if convert::needs_copy(from, to) {
        if to == NtfsVersion::V1_2 && fs.bytes_per_sector() != 512 {
            bail!("NTFS 1.2 volumes have 512-byte sectors; this one has larger ones");
        }
        match convert::encrypted_files(&mut fs)? {
            0 => {}
            n => bail!(
                "{n} file(s) are encrypted, and only the Windows that encrypted them can read \
                 them; decrypt them there first"
            ),
        }
    }
    Ok(from)
}

/// Convert the volume at `offset` of `io`, in a partition of `size` bytes (0 if unknown).
/// Returns a sentence saying what was done.
pub fn convert<RW: Read + Write + Seek + Send>(
    mut io: RW,
    offset: u64,
    size: u64,
    to: NtfsVersion,
    log: &mut dyn FnMut(&str),
    progress: &mut dyn FnMut(u64, u64),
) -> Result<String> {
    log("Checking the volume");
    let from = check(&mut io, offset, to)?;
    if from == to {
        return Ok(format!("The volume is already NTFS {}", to.label()));
    }
    let mut fs = open(io, offset)?;
    if !convert::needs_copy(from, to) {
        let done = convert::convert_in_place(&mut fs, to, log)?;
        return Ok(format!(
            "Converted NTFS {} to {}; {} folder(s) re-sorted",
            from.label(),
            to.label(),
            done.resorted
        ));
    }
    // One sector past what the volume counts is its backup boot sector.
    let whole = fs.total_size() + fs.bytes_per_sector();
    let room = if size == 0 { whole } else { whole.min(size) };
    let target = room / fs.cluster_size() * fs.cluster_size();
    let (mut built, report) = rebuild_ntfs(&mut fs, to, target, log)?;
    log("Writing the converted volume back");
    let mut io = fs.into_reader();
    io.seek(SeekFrom::Start(offset))?;
    let mut buf = vec![0u8; 1 << 20];
    let mut done = 0;
    while done < target {
        let n = (target - done).min(buf.len() as u64) as usize;
        built.read_exact(&mut buf[..n])?;
        io.write_all(&buf[..n])?;
        done += n as u64;
        progress(done, target);
    }
    io.flush()?;
    Ok(format!(
        "Converted NTFS {} to {}; {} file(s) in {} folder(s) copied, {} note(s)",
        from.label(),
        to.label(),
        report.files_copied,
        report.dirs_copied,
        report.warnings.len()
    ))
}

/// [`convert`] on the partition at `offset` of the image at `path`, a container included.
pub fn convert_image(
    path: &Path,
    offset: u64,
    size: u64,
    to: NtfsVersion,
    log: &mut dyn FnMut(&str),
    progress: &mut dyn FnMut(u64, u64),
) -> Result<String> {
    let (mut io, commit, _) = crate::model::resolve::resolve_image_rw(path)?;
    let said = convert(&mut io, offset, size, to, log, progress)?;
    drop(io);
    commit.commit()?;
    Ok(said)
}
