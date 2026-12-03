//! `rb-cli put-macbinary IMG[@N] HOST [DST]` — write a MacBinary I / II
//! file into an HFS volume in one shot.
//!
//! MacBinary archives carry both forks plus the full Finder info
//! (type/creator, fdFlags, fdLocation, fdFldr, creation + modification
//! dates) for a single Mac file. Replaces the put + setrsrc + chmeta
//! dance; without it, `rb-cli put` can only set type and creator from
//! the command line, dropping every other field the archive holds.
//!
//! HFS only today (`set_finder_info` / `set_dates` return `Unsupported`
//! on other filesystems). HFS+ support follows when those setters land
//! over there.

use anyhow::{anyhow, bail, Context, Result};
use byteorder::{BigEndian, ByteOrder};
use clap::Args;
use std::io::{Read, Seek, SeekFrom};
use std::path::PathBuf;

use crate::cli::img_at::ImageRef;
use crate::cli::logging::log_stderr;
use crate::cli::resolve::resolve_partition_rw;
use disk_core::filesystem::{CreateFileOptions, ResourceForkSource};

#[derive(Debug, Args)]
pub struct PutMacBinaryArgs {
    /// Image reference (`path` or `path@N`).
    pub image: ImageRef,

    /// MacBinary I / II archive on the host.
    pub host_file: PathBuf,

    /// Destination directory inside the filesystem (`/` for root). The
    /// filename comes from the MacBinary header. Defaults to `/`.
    #[arg(long = "dst-dir", default_value = "/")]
    pub dst_dir: String,

    /// Override the filename from the MacBinary header.
    #[arg(long)]
    pub rename: Option<String>,

    /// Replace an existing entry at the destination path (`--force` is the old spelling).
    #[arg(long, alias = "force")]
    pub overwrite: bool,
}

pub fn run(args: PutMacBinaryArgs) -> Result<()> {
    // The header says where the forks are; each is then read from the file as it is written (LFI-017).
    let mut host = std::fs::File::open(&args.host_file)
        .with_context(|| format!("reading {}", args.host_file.display()))?;
    let total = host.metadata()?.len();
    let mut head = [0u8; 128];
    host.read_exact(&mut head)
        .map_err(|_| anyhow!("MacBinary: {} is too short", args.host_file.display()))?;
    // Lenient (no CRC check): put-macbinary is an explicit "this is MacBinary" command.
    let hdr = arc_mac::macbinary::layout_lenient(&head, total).ok_or_else(|| {
        anyhow!(
            "{} is not a MacBinary file (bad header, or forks past its end)",
            args.host_file.display()
        )
    })?;
    let version = arc_mac::macbinary::is_macbinary(&head).map_or("MacBinary", |v| v.label());
    let finder_location = (
        BigEndian::read_i16(&head[75..77]),
        BigEndian::read_i16(&head[77..79]),
    );
    let finder_folder = BigEndian::read_i16(&head[79..81]);
    let (data_start, data_length) = hdr.data_fork;
    let (rsrc_start, rsrc_length) = hdr.rsrc_fork;
    let rsrc_temp = match rsrc_length {
        0 => None,
        n => {
            host.seek(SeekFrom::Start(rsrc_start))?;
            Some(super::binhex::fork_to_temp(&mut host, n)?)
        }
    };
    host.seek(SeekFrom::Start(data_start))?;
    let mut reader = std::io::BufReader::new(host).take(data_length);

    let target_name = args.rename.clone().unwrap_or_else(|| hdr.filename.clone());
    if target_name.is_empty() {
        bail!("MacBinary: empty filename");
    }

    let (file, ctx, commit) = resolve_partition_rw(&args.image.path, args.image.partition)?;
    log_stderr(&ctx.label);
    let mut fs = ctx
        .open_editable(file)
        .map_err(|e| crate::cli::resolve::write_open_error("opening filesystem for write", e))?;

    // `--dst-dir` is the destination *directory* (the filename comes from the
    // MacBinary header), resolved with the shared escape / colon grammar.
    let parent = super::ls::resolve_path(fs.as_filesystem_mut(), &args.dst_dir)?;
    if !parent.is_directory() {
        bail!("destination is not a directory: {}", args.dst_dir);
    }

    let type_str = fs_mac::mac_roman::mac_roman_to_utf8(&hdr.type_code);
    let creator_str = fs_mac::mac_roman::mac_roman_to_utf8(&hdr.creator_code);
    let options = CreateFileOptions {
        // The raw OSType, so a high-bit code is stored as it is; text only for others (LFI-019).
        type_code: hdr.type_code.is_ascii().then(|| type_str.clone()),
        creator_code: hdr.creator_code.is_ascii().then(|| creator_str.clone()),
        os_type: Some(hdr.type_code),
        os_creator: Some(hdr.creator_code),
        resource_fork: rsrc_temp
            .as_ref()
            .map(|p| ResourceForkSource::File(p.to_path_buf())),
        ..Default::default()
    };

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
        data_length,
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

    // Look up the entry we just created so we can apply the rest of the
    // Finder info + dates. `resolve_path` invalidates between calls but
    // the entry we want is `parent/target_name` and `list_directory`
    // returns fresh FileEntry instances.
    let created = fs
        .list_directory(&parent)
        .map_err(|e| anyhow!("list_directory after create: {e}"))?
        .into_iter()
        .find(|e| e.name == target_name)
        .ok_or_else(|| anyhow!("created entry not found after create_file"))?;

    // Build the 16-byte FInfo: type, creator, fdFlags, fdLocation v,h, fdFldr.
    let mut finfo = [0u8; 16];
    finfo[0..4].copy_from_slice(&hdr.type_code);
    finfo[4..8].copy_from_slice(&hdr.creator_code);
    BigEndian::write_u16(&mut finfo[8..10], hdr.finder_flags);
    BigEndian::write_i16(&mut finfo[10..12], finder_location.0);
    BigEndian::write_i16(&mut finfo[12..14], finder_location.1);
    BigEndian::write_i16(&mut finfo[14..16], finder_folder);
    // FXInfo stays zero — MacBinary doesn't carry those bits explicitly.
    let fxinfo = [0u8; 16];

    if let Err(e) = fs.set_finder_info(&created, finfo, fxinfo) {
        // Non-HFS filesystems don't support this. Surface as a warning so
        // the file still lands; users can run `chmeta` separately if they
        // need to.
        log_stderr(format!("warning: set_finder_info skipped: {e}"));
    }

    if hdr.create_date != 0 || hdr.modify_date != 0 {
        let backup = 0; // MacBinary doesn't carry a backup date.
        if let Err(e) = fs.set_dates(&created, hdr.create_date, hdr.modify_date, backup) {
            log_stderr(format!("warning: set_dates skipped: {e}"));
        }
    }

    fs.sync_metadata()
        .map_err(|e| anyhow!("sync_metadata: {e}"))?;
    drop(fs);
    commit.commit()?;

    log_stderr(format!(
        "put-macbinary: {} ({} data, {} rsrc, type={} creator={} fdFlags=0x{:04x}, {})",
        target_name, data_length, rsrc_length, type_str, creator_str, hdr.finder_flags, version,
    ));
    Ok(())
}

#[cfg(test)]
#[allow(unused_imports)]
mod tests {
    use super::*;

    // MacBinary parsing is exercised in src/macarchive/macbinary.rs; this verb
    // is now a thin wrapper around `macbinary::parse`.

    #[test]
    fn delegates_to_canonical_parser() {
        // Spot-check that the shared parser is reachable and round-trips a
        // type/creator + flags through, the way `run` consumes it.
        let mut hdr = [0u8; 128];
        hdr[1] = 1;
        hdr[2] = b'x';
        hdr[65..69].copy_from_slice(b"TEXT");
        hdr[69..73].copy_from_slice(b"ttxt");
        hdr[73] = 0x20; // fdFlags high byte (hasBundle)
        byteorder::BigEndian::write_u32(&mut hdr[83..87], 1);
        hdr[122] = 129;
        hdr[123] = 129;
        let crc = fs_mac::resource_fork::macbinary_crc16(&hdr[0..124]);
        byteorder::BigEndian::write_u16(&mut hdr[124..126], crc);
        let mut buf = hdr.to_vec();
        buf.push(b'D'); // 1-byte data fork
        while buf.len() % 128 != 0 {
            buf.push(0);
        }
        let f = arc_mac::macbinary::parse(&buf).unwrap();
        assert_eq!(f.filename, "x");
        assert_eq!(&f.type_code, b"TEXT");
        assert_eq!(f.finder_flags, 0x2000);
        assert_eq!(f.data_fork, b"D");
    }
}
