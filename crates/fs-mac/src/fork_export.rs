//! Fork-preserving single-file export, shared by the browse view's "Extract"
//! and Commander's copy/export-to-host.
//!
//! Reads a file's data fork (`read_file`) and resource fork
//! (`write_resource_fork_to`) off any [`Filesystem`] and writes it into a host
//! directory in the chosen [`ResourceForkMode`]:
//! - **MacBinary** — single `.bin` carrying both forks (only when a resource
//!   fork is present; otherwise falls through to a plain data-fork write).
//! - **BinHex** — single `.hqx` text file (always applicable; carries Finder
//!   info even with no resource fork).
//! - **AppleDouble** — data fork under the plain name + a `._name` sidecar
//!   (emitted whenever there's a resource fork *or* type/creator to preserve).
//! - **Native** — data fork + the macOS `..namedfork/rsrc` write (macOS only).
//! - **SeparateRsrc** — data fork + a `name.rsrc` sidecar.
//! - **DataForkOnly** — just the data fork.
//!
//! This mirrors the browse view's `extract_entry` per-file logic in one place
//! so Commander gets identical output, and it works over the remote wire too
//! (`RemoteFilesystem` implements `write_resource_fork_to` via the daemon's
//! resource-fork read op).

use std::io::{Seek, SeekFrom, Write};
use std::path::Path;

use anyhow::{Context, Result};

use crate::binhex;
use crate::resource_fork::{self, MacFileDates, ResourceForkMode};
use disk_core::entry::FileEntry;
use disk_core::filesystem::Filesystem;

/// The default sanitized host filename for `entry` (no ProDOS type suffix).
/// Callers with no special naming needs pass this as `out_name`.
pub fn safe_name(entry: &FileEntry) -> String {
    resource_fork::sanitize_filename(&entry.name)
}

/// The host path [`export_file_with_fork`] writes `entry`'s data to under
/// `mode`, so a caller can see a collision before anything is overwritten.
pub fn primary_output_path(
    entry: &FileEntry,
    dest_dir: &Path,
    out_name: &str,
    mode: ResourceForkMode,
) -> std::path::PathBuf {
    let has_rsrc = entry.resource_fork_size.map(|s| s > 0).unwrap_or(false);
    match mode {
        ResourceForkMode::MacBinary if has_rsrc => dest_dir.join(format!("{out_name}.bin")),
        ResourceForkMode::BinHex => dest_dir.join(format!("{out_name}.hqx")),
        _ => dest_dir.join(out_name),
    }
}

/// Export one FILE `entry` into `dest_dir` under the base name `out_name`
/// (already sanitized / suffixed by the caller — e.g. the browse view appends a
/// ProDOS `#TTAAAA` suffix), using `mode`. Returns the number of bytes written
/// (data + resource) for progress accounting. The caller handles directories
/// (create + recurse). Use [`safe_name`] for the default sanitized name.
pub fn export_file_with_fork(
    fs: &mut dyn Filesystem,
    entry: &FileEntry,
    dest_dir: &Path,
    out_name: &str,
    mode: ResourceForkMode,
) -> Result<u64> {
    let opts = ForkExportOptions::default();
    export_file_with_fork_opts(fs, entry, dest_dir, out_name, mode, opts)
}

/// Choices [`export_file_with_fork_opts`] adds to [`export_file_with_fork`].
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub struct ForkExportOptions {
    /// AppleDouble mode: write a `._name` sidecar for type / creator codes alone (no fork).
    pub finder_info_sidecar: bool,
}

impl Default for ForkExportOptions {
    fn default() -> Self {
        ForkExportOptions {
            finder_info_sidecar: true,
        }
    }
}

/// [`export_file_with_fork`] with its [`ForkExportOptions`] spelled out.
pub fn export_file_with_fork_opts(
    fs: &mut dyn Filesystem,
    entry: &FileEntry,
    dest_dir: &Path,
    out_name: &str,
    mode: ResourceForkMode,
    opts: ForkExportOptions,
) -> Result<u64> {
    let safe = out_name;
    let has_rsrc = entry.resource_fork_size.map(|s| s > 0).unwrap_or(false);
    let type_code = entry.type_code.unwrap_or([0; 4]);
    let creator_code = entry.creator_code.unwrap_or([0; 4]);
    // HFS/HFS+ catalog dates are already raw Mac-1904 seconds — the exact
    // MacBinary / AppleDouble encoding — so carry them straight through.
    let dates = entry
        .mac_dates
        .map(|(created, modified, _backup)| MacFileDates { created, modified })
        .unwrap_or_default();

    let read_data = |fs: &mut dyn Filesystem| -> Result<Vec<u8>> {
        fs.read_file(entry, usize::MAX)
            .with_context(|| format!("reading '{}'", entry.name))
    };
    let read_rsrc = |fs: &mut dyn Filesystem| -> Result<Vec<u8>> {
        let mut buf = Vec::new();
        fs.write_resource_fork_to(entry, &mut buf)
            .with_context(|| format!("reading resource fork of '{}'", entry.name))?;
        Ok(buf)
    };

    if mode == ResourceForkMode::MacBinary && has_rsrc {
        let out = dest_dir.join(format!("{safe}.bin"));
        let flags = entry.finder_flags.unwrap_or(0);
        let codes = (type_code, creator_code);
        let result = stream_macbinary(fs, entry, &out, safe, codes, flags, dates);
        // A cut-short .bin would read as a damaged one, and a Skip rerun would keep it.
        if result.is_err() {
            let _ = std::fs::remove_file(&out);
        }
        return result;
    }

    if mode == ResourceForkMode::BinHex {
        // Streamed on the listing's fork sizes; a driver whose count differs gets the
        // whole-file build below instead (FEX-007).
        let out = dest_dir.join(format!("{safe}.hqx"));
        if let Some(n) = stream_binhex(fs, entry, &out, has_rsrc, type_code, creator_code)? {
            return Ok(n);
        }
        let data = read_data(fs)?;
        let rsrc = if has_rsrc { read_rsrc(fs)? } else { Vec::new() };
        let bh = binhex::BinHexFile {
            name: entry.name.clone(),
            type_code,
            creator_code,
            flags: entry.finder_flags.unwrap_or(0),
            data_fork: data,
            resource_fork: rsrc,
        };
        let text = binhex::build_binhex(&bh);
        let out = dest_dir.join(format!("{safe}.hqx"));
        std::fs::write(&out, text.as_bytes())
            .with_context(|| format!("writing {}", out.display()))?;
        return Ok(bh.data_fork.len() as u64 + bh.resource_fork.len() as u64);
    }

    // Data fork to the plain name...
    let out = dest_dir.join(safe);
    let mut f =
        std::fs::File::create(&out).with_context(|| format!("creating {}", out.display()))?;
    let written = fs
        .write_file_to(entry, &mut f)
        .with_context(|| format!("extracting '{}'", entry.name))?;
    drop(f);
    // Preserve the source's mtime on the extracted host file when the
    // source recorded one — a plain image->host extract now round-trips
    // the date the same way tar's `-p` flag does. Best-effort: a
    // filesystem that doesn't record dates leaves this None and the OS
    // stamps the current time as before. Errors are non-fatal (some
    // network filesystems / SMB shares reject setting mtime).
    apply_host_mtime(&out, entry);

    // ...plus a resource-fork sidecar for the fork-carrying "beside the data
    // fork" modes. MacBinary-without-rsrc and DataForkOnly land here as a plain
    // data-fork write with no sidecar.
    let mut extra = 0u64;
    let has_finfo = opts.finder_info_sidecar && (type_code != [0; 4] || creator_code != [0; 4]);
    match mode {
        ResourceForkMode::Native if has_rsrc => {
            let rsrc = read_rsrc(fs)?;
            let p = out.join("..namedfork/rsrc");
            std::fs::write(&p, &rsrc)
                .with_context(|| format!("writing native resource fork of '{}'", entry.name))?;
            extra = rsrc.len() as u64;
        }
        ResourceForkMode::AppleDouble if has_rsrc || has_finfo => {
            let rsrc = if has_rsrc { read_rsrc(fs)? } else { Vec::new() };
            let flags = entry.finder_flags.unwrap_or(0);
            let ad = resource_fork::build_appledouble_with_flags(
                &type_code,
                &creator_code,
                flags,
                dates,
                &rsrc,
            );
            let p = dest_dir.join(format!("._{safe}"));
            std::fs::write(&p, &ad)
                .with_context(|| format!("writing AppleDouble sidecar of '{}'", entry.name))?;
            extra = rsrc.len() as u64;
        }
        ResourceForkMode::SeparateRsrc if has_rsrc => {
            let rsrc = read_rsrc(fs)?;
            let p = dest_dir.join(format!("{safe}.rsrc"));
            std::fs::write(&p, &rsrc)
                .with_context(|| format!("writing .rsrc sidecar of '{}'", entry.name))?;
            extra = rsrc.len() as u64;
        }
        _ => {}
    }

    Ok(written + extra)
}

/// Stamp the extracted host file's mtime/atime from `entry.modified_unix`.
/// A best-effort call: filesystems that can't set times (network mounts,
/// some FUSE-backed FSes) just leave the OS default, they don't fail the
/// export.
fn apply_host_mtime(path: &Path, entry: &FileEntry) {
    let Some(secs) = entry.modified_unix else {
        return;
    };
    let ft = filetime::FileTime::from_unix_time(secs as i64, 0);
    // The std call that replaces it is newer than Rust 1.73.
    #[allow(deprecated)]
    let _ = filetime::set_file_times(path, ft, ft);
}

/// Write `entry` as BinHex through the streaming encoder; `None` (and no file) when the
/// forks' real lengths differ from the listing's, which the header has already committed to.
fn stream_binhex(
    fs: &mut dyn Filesystem,
    entry: &FileEntry,
    out: &Path,
    has_rsrc: bool,
    type_code: [u8; 4],
    creator_code: [u8; 4],
) -> Result<Option<u64>> {
    let rsrc_len = if has_rsrc {
        entry.resource_fork_size.unwrap_or(0)
    } else {
        0
    };
    let file = std::fs::File::create(out).with_context(|| format!("creating {}", out.display()))?;
    let run = || -> Result<Option<u64>> {
        let mut w = binhex::BinHexWriter::new(
            std::io::BufWriter::new(file),
            &entry.name,
            type_code,
            creator_code,
            entry.finder_flags.unwrap_or(0),
            entry.size,
            rsrc_len,
        )?;
        let data = fs
            .write_file_to(entry, &mut w)
            .with_context(|| format!("reading '{}'", entry.name))?;
        if w.end_fork().is_err() {
            return Ok(None);
        }
        let rsrc = match has_rsrc {
            true => fs
                .write_resource_fork_to(entry, &mut w)
                .with_context(|| format!("reading resource fork of '{}'", entry.name))?,
            false => 0,
        };
        if w.end_fork().is_err() {
            return Ok(None);
        }
        w.finish()?.flush()?;
        Ok(Some(data + rsrc))
    };
    let result = run();
    if !matches!(result, Ok(Some(_))) {
        let _ = std::fs::remove_file(out);
    }
    result
}

/// Write `entry` as MacBinary to `out`: the forks after a header slot, the header (which
/// needs their lengths) last, so neither fork sits in RAM (FEX-007).
fn stream_macbinary(
    fs: &mut dyn Filesystem,
    entry: &FileEntry,
    out: &Path,
    name: &str,
    (type_code, creator_code): ([u8; 4], [u8; 4]),
    flags: u16,
    dates: MacFileDates,
) -> Result<u64> {
    let limit = u64::from(u32::MAX);
    if entry.size > limit || entry.resource_fork_size.unwrap_or(0) > limit {
        anyhow::bail!(
            "'{}' has a fork over 4 GiB, which MacBinary can't hold",
            entry.name
        );
    }
    let file = std::fs::File::create(out).with_context(|| format!("creating {}", out.display()))?;
    let mut f = std::io::BufWriter::new(file);
    let pad = |f: &mut std::io::BufWriter<std::fs::File>, len: u64| -> std::io::Result<()> {
        f.write_all(&vec![0u8; ((128 - len % 128) % 128) as usize])
    };
    f.seek(SeekFrom::Start(128))?;
    let data_len = fs
        .write_file_to(entry, &mut f)
        .with_context(|| format!("reading '{}'", entry.name))?;
    pad(&mut f, data_len)?;
    let rsrc_len = fs
        .write_resource_fork_to(entry, &mut f)
        .with_context(|| format!("reading resource fork of '{}'", entry.name))?;
    pad(&mut f, rsrc_len)?;
    let fits = |n: u64| u32::try_from(n).ok();
    let (Some(dl), Some(rl)) = (fits(data_len), fits(rsrc_len)) else {
        anyhow::bail!(
            "'{}' has a fork over 4 GiB, which MacBinary can't hold",
            entry.name
        );
    };
    let header =
        resource_fork::macbinary_header(name, &type_code, &creator_code, flags, dates, dl, rl);
    // BufWriter's seek flushes what it holds first.
    f.seek(SeekFrom::Start(0))?;
    f.write_all(&header)?;
    f.flush()?;
    Ok(data_len + rsrc_len)
}
