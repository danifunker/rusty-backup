//! `rb-cli put-binhex IMG[@N] HOST.hqx [--dst-dir …]` — decode a BinHex 4.0
//! file and write it (both forks + Finder info) into a filesystem.
//!
//! `rb-cli get-binhex IMG[@N] SRC OUT.hqx` — extract a file from a filesystem
//! and encode it as a BinHex 4.0 (`.hqx`) document, preserving both forks and
//! the type/creator codes.
//!
//! BinHex is the natural single-file, 7-bit-safe container for preserving a
//! Mac file's full stream data. The encode/decode engine lives in
//! `fs_mac::binhex`; these verbs are the thin CLI glue around it, mirroring
//! `put-macbinary`.

use anyhow::{anyhow, bail, Context, Result};
use byteorder::{BigEndian, ByteOrder};
use clap::Args;
use std::path::PathBuf;

use crate::cli::img_at::ImageRef;
use crate::cli::logging::log_stderr;
use crate::cli::resolve::{resolve_partition_rw, resolve_partition_streaming_with_password};
use disk_core::filesystem::{CreateFileOptions, ResourceForkSource};

#[derive(Debug, Args)]
pub struct PutBinHexArgs {
    /// Image reference (`path` or `path@N`).
    pub image: ImageRef,

    /// BinHex 4.0 (`.hqx`) file on the host.
    pub host_file: PathBuf,

    /// Destination directory inside the filesystem (`/` for root). The
    /// filename comes from the BinHex header. Defaults to `/`. A literal `/`
    /// in a directory name is written `\/`; on HFS / HFS+ a `:`-separated path
    /// also works (so `/` is plain data). Defaults to `/`.
    #[arg(long = "dst-dir", default_value = "/")]
    pub dst_dir: String,

    /// Override the filename from the BinHex header.
    #[arg(long)]
    pub rename: Option<String>,

    /// Replace an existing entry at the destination path (`--force` is the old spelling).
    #[arg(long, alias = "force")]
    pub overwrite: bool,

    /// Clear the `hasBeenInited` Finder flag (0x0100) on the written file. Use
    /// when injecting an app onto a fresh disk so the Finder re-reads its `BNDL`
    /// and registers real icons (a file copied with `hasBeenInited` already set is
    /// treated as already-catalogued, so it shows a generic icon until a desktop
    /// rebuild). Mirrors what a MacBinary install does to byte 73.
    #[arg(long = "clear-inited")]
    pub clear_inited: bool,
}

#[derive(Debug, Args)]
pub struct GetBinHexArgs {
    /// Image reference (`path` or `path@N`).
    pub image: ImageRef,

    /// Source path inside the filesystem.
    pub src: String,

    /// Destination `.hqx` path on the host.
    pub dst: PathBuf,

    /// Password for encrypted containers (WinImage IMZ) or an encrypted
    /// filesystem (APFS FileVault - the volume password or recovery key).
    #[arg(long)]
    pub password: Option<String>,

    /// Replace the output file if it already exists.
    #[arg(long)]
    pub overwrite: bool,

    /// Accepted for consistency with `ls`/`get`/`rm`; `get-binhex` always
    /// treats the source as an exact literal path (it never globs), so glob
    /// metacharacters in a name are addressed verbatim with or without it.
    /// A literal `/` in a name is written `\/` (or use a `:`-separated path on
    /// HFS / HFS+).
    #[arg(short = 'L', long = "literal", alias = "no-glob")]
    pub literal: bool,
}

/// Copy a `len`-byte resource fork from `src` into a temp file the driver streams from.
pub(crate) fn fork_to_temp(src: impl std::io::Read, len: u64) -> Result<tempfile::TempPath> {
    let mut tmp = tempfile::NamedTempFile::new().context("creating a temporary file")?;
    let copied = std::io::copy(&mut src.take(len), tmp.as_file_mut())?;
    if copied != len {
        bail!("the resource fork ends after {copied} of {len} bytes");
    }
    Ok(tmp.into_temp_path())
}

pub fn run_put(args: PutBinHexArgs) -> Result<()> {
    // Decoded to a temp file, then each fork is read from it as it is written (LFI-017).
    let host = std::fs::File::open(&args.host_file)
        .with_context(|| format!("reading {}", args.host_file.display()))?;
    let decoded = arc_mac::binhex_file::decode(std::io::BufReader::new(host))
        .with_context(|| format!("decoding {}", args.host_file.display()))?;

    let target_name = args.rename.clone().unwrap_or_else(|| decoded.name.clone());
    if target_name.is_empty() {
        bail!("BinHex: empty filename");
    }

    let (file, ctx, commit) = resolve_partition_rw(&args.image.path, args.image.partition)?;
    log_stderr(&ctx.label);
    let mut fs = ctx
        .open_editable(file)
        .map_err(|e| crate::cli::resolve::write_open_error("opening filesystem for write", e))?;

    // `--dst-dir` is the destination *directory* (the filename comes from the
    // BinHex header), resolved with the shared escape / colon grammar so a
    // donor folder named with a literal `/` is addressable.
    let parent = super::ls::resolve_path(fs.as_filesystem_mut(), &args.dst_dir)?;
    if !parent.is_directory() {
        bail!("destination is not a directory: {}", args.dst_dir);
    }

    // Read as MacRoman, as the Finder shows them; lossy UTF-8 put a replacement glyph in the log.
    let type_str = fs_mac::mac_roman::mac_roman_to_utf8(&decoded.type_code);
    let creator_str = fs_mac::mac_roman::mac_roman_to_utf8(&decoded.creator_code);

    let (rsrc_at, rsrc_len) = decoded.rsrc_fork;
    let rsrc_temp = match rsrc_len {
        0 => None,
        n => Some(fork_to_temp(decoded.data.sub(rsrc_at, n)?.reader(), n)?),
    };
    let resource_fork = rsrc_temp
        .as_ref()
        .map(|p| ResourceForkSource::File(p.to_path_buf()));
    let options = CreateFileOptions {
        // The raw OSType, so a high-bit code (`Po\xC4P`) is stored as it is; text only for others (LFI-019).
        type_code: decoded.type_code.is_ascii().then(|| type_str.clone()),
        creator_code: decoded.creator_code.is_ascii().then(|| creator_str.clone()),
        os_type: Some(decoded.type_code),
        os_creator: Some(decoded.creator_code),
        resource_fork,
        ..Default::default()
    };

    let (data_at, data_len) = decoded.data_fork;
    let data = decoded.data.sub(data_at, data_len)?;
    let mut reader = data.reader();
    // Found the way the replace will find it: case-folded where the filesystem folds.
    let fold = fs.case_insensitive_lookup();
    let siblings = fs
        .list_directory(&parent)
        .map_err(|e| anyhow!("list_directory: {e}"))?;
    let exists = disk_core::filesystem::find_child(fold, &siblings, &target_name).is_some();
    if exists && !args.overwrite {
        bail!(
            "{}/{} already exists (pass --overwrite to replace it)",
            args.dst_dir.trim_end_matches('/'),
            target_name
        );
    }
    // The old entry goes only once the new one is written, so a failed create keeps it (LFI-002).
    let policy = crate::fs::replace::ReplacePolicy {
        on_conflict: crate::fs::replace::OnConflict::Replace,
        preserve_meta: false,
    };
    let outcome = crate::fs::replace::create_or_replace(
        fs.as_mut(),
        &parent,
        &target_name,
        &mut reader,
        data_len,
        &options,
        policy,
    )
    .map_err(|e| crate::cli::resolve::write_open_error("create_file", e))?;
    if outcome.unsafe_fallback {
        log_stderr(
            "Note: this filesystem cannot stage a replace (no rename), so the original \
             was removed before the new contents were written",
        );
    }

    // Apply Finder flags (BinHex carries them; type/creator already set above).
    let created = fs
        .list_directory(&parent)
        .map_err(|e| anyhow!("list_directory after create: {e}"))?
        .into_iter()
        .find(|e| e.name == target_name)
        .ok_or_else(|| anyhow!("created entry not found after create_file"))?;

    let mut finfo = [0u8; 16];
    finfo[0..4].copy_from_slice(&decoded.type_code);
    finfo[4..8].copy_from_slice(&decoded.creator_code);
    // Optionally clear hasBeenInited so the Finder re-registers the app's BNDL
    // (real icons) on a fresh disk instead of treating it as already-catalogued.
    let out_flags = if args.clear_inited {
        decoded.flags & !0x0100
    } else {
        decoded.flags
    };
    BigEndian::write_u16(&mut finfo[8..10], out_flags);
    let fxinfo = [0u8; 16];
    if let Err(e) = fs.set_finder_info(&created, finfo, fxinfo) {
        log_stderr(format!("warning: set_finder_info skipped: {e}"));
    }

    fs.sync_metadata()
        .map_err(|e| anyhow!("sync_metadata: {e}"))?;
    drop(fs);
    commit.commit()?;

    log_stderr(format!(
        "put-binhex: {} ({} data, {} rsrc, type={} creator={} flags=0x{:04x})",
        target_name, data_len, rsrc_len, type_str, creator_str, decoded.flags,
    ));
    Ok(())
}

pub fn run_get(args: GetBinHexArgs) -> Result<()> {
    let pw_bytes = args.password.as_deref().map(|s| s.as_bytes());
    let (reader, ctx) = resolve_partition_streaming_with_password(
        &args.image.path,
        args.image.partition,
        pw_bytes,
    )?;
    log_stderr(&ctx.label);
    let mut fs = ctx
        .open_ro(reader, args.password.as_deref())
        .map_err(|e| anyhow!("opening filesystem: {e}"))?;

    let entry = super::ls::resolve_path(&mut *fs, &args.src)?;
    if entry.is_directory() {
        bail!("{} is a directory; BinHex encodes a single file", args.src);
    }

    // Use the raw 4-byte Mac OSType verbatim so high-bit type/creator bytes (the MacRoman
    // florin in PoP's creator) survive into the .hqx; the display string maps them to `.`.
    let type_code = entry.type_code.unwrap_or(*b"????");
    let creator_code = entry.creator_code.unwrap_or(*b"????");
    // Finder flags verbatim (hasBundle, hasCustomIcon, ...); see docs/bug_binhex_finder_flags.md.
    let flags = entry.finder_flags.unwrap_or(0);
    // Read both forks before the header, which needs their lengths: a listing size can be an
    // estimate. The data fork spools to a temp file, so a large one never sits in RAM (LFI-017).
    let mut rsrc = Vec::new();
    fs.write_resource_fork_to(&entry, &mut rsrc)
        .map_err(|e| anyhow!("read resource fork: {e}"))?;
    let mut spool = tempfile::tempfile().context("creating a temporary file")?;
    let data_len = fs
        .write_file_to(&entry, &mut spool)
        .map_err(|e| anyhow!("read data fork: {e}"))?;
    let rsrc_len = rsrc.len() as u64;

    crate::cli::outputs::check_new_output(&args.dst, args.overwrite)?;
    super::get::write_host_file(&args.dst, |out| {
        use std::io::{Seek, Write};
        let mut w = fs_mac::binhex::BinHexWriter::new(
            std::io::BufWriter::new(out),
            &entry.name,
            type_code,
            creator_code,
            flags,
            data_len,
            rsrc_len,
        )?;
        spool.seek(std::io::SeekFrom::Start(0))?;
        std::io::copy(&mut spool, &mut w)?;
        w.end_fork()?;
        w.write_all(&rsrc)?;
        w.end_fork()?;
        w.finish()?.flush()?;
        Ok(())
    })
    .with_context(|| format!("writing {}", args.dst.display()))?;

    log_stderr(format!(
        "get-binhex: {} ({} data, {} rsrc, type={} creator={}) -> {}",
        entry.name,
        data_len,
        rsrc_len,
        String::from_utf8_lossy(&type_code),
        String::from_utf8_lossy(&creator_code),
        args.dst.display(),
    ));
    Ok(())
}
