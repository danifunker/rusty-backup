//! Cross-image file copy engine.
//!
//! Copies files and directory trees between two open filesystems —
//! source (`Filesystem`, read) and destination (`EditableFilesystem`,
//! write) — without staging through host files. The headline use case is
//! consolidating many small media images (floppies, cartridges) onto a
//! single larger disk image, but it works between any read source and any
//! writable destination the engine supports.
//!
//! This module is GUI-/CLI-agnostic on purpose: the `rb-cli cp` verb is a
//! thin wrapper, and a future browse-view "copy between volumes" action
//! plus the `batch` `from_image` op will call the same entry points.
//!
//! ## Fidelity
//!
//! Per-file metadata is carried across the boundary on a best-effort
//! basis: whatever the *destination* filesystem can store is translated
//! from the source's [`FileEntry`] into [`CreateFileOptions`]; whatever it
//! can't is dropped with a warning (counted in [`CopyStats`]). The axes:
//! resource forks, HFS type/creator, ProDOS aux, Unix mode/uid/gid, Amiga
//! protection/comment/dates, and DOS attribute bits (FAT/exFAT). NTFS
//! security descriptors / alternate data streams are out of scope — when
//! Unix perms are dropped onto an NTFS destination, new files simply
//! inherit the parent folder's ACL (NTFS's own default).
//!
//! ## Streaming
//!
//! Source files are bridged to the destination through a
//! [`tempfile::SpooledTempFile`]: the bytes stay in RAM for small files
//! (the common vintage case — whole floppies never touch disk) and spill
//! to a temp file only past [`SPOOL_THRESHOLD`], so a rare multi-GB file
//! can't exhaust memory.

use std::collections::HashSet;
use std::io::{Seek, SeekFrom};

use anyhow::{anyhow, bail, Result};

use disk_core::entry::{EntryType, FileEntry};
use disk_core::filesystem::{
    CreateDirectoryOptions, CreateFileOptions, EditableFilesystem, Filesystem, ResourceForkSource,
};

/// Files up to this size are bridged entirely in RAM; larger files spill
/// to a temp file. 16 MiB comfortably holds any floppy / cartridge image's
/// individual files while bounding memory on the occasional huge file.
pub const SPOOL_THRESHOLD: usize = 16 * 1024 * 1024;

/// What to do when a destination entry of the same name already exists.
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub enum ConflictMode {
    /// Hard error (default).
    Error,
    /// Delete the existing entry and write the new one.
    Force,
    /// Leave the existing entry, skip the source.
    SkipExisting,
}

/// What to do when a source name is illegal on the destination filesystem
/// (too long, illegal characters, wrong encoding).
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub enum NamePolicy {
    /// Mangle the name to fit (truncate + `~N` uniquifier), warn (default).
    Truncate,
    /// Skip the offending entry, warn.
    Skip,
    /// Hard error.
    Error,
}

/// Whether to carry filesystem-specific attributes (type/creator, Unix
/// perms, DOS attribute bits, Amiga bits). Resource forks are treated as
/// data, not attributes, and are always copied when the destination
/// supports them regardless of this setting.
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub enum AttrPolicy {
    /// Carry every attribute the destination supports (default).
    Preserve,
    /// Don't carry any FS-specific attribute. On NTFS this means new files
    /// inherit the parent folder's ACL.
    Skip,
}

/// Tunables for a copy run.
#[derive(Debug, Clone)]
pub struct CopyOptions {
    pub recursive: bool,
    pub conflict: ConflictMode,
    pub names: NamePolicy,
    pub attrs: AttrPolicy,
    /// Collapse a source directory tree into the destination directory when
    /// the destination filesystem has no subdirectory support (CP/M, DFS,
    /// CBM, Apple/Atari DOS, MFS, …). Without it, copying a tree into a
    /// flat filesystem is a hard error.
    pub flatten: bool,
    /// Carry each source entry's dates onto the copy (archive expansion, `cp -p`). HFS/MFS to
    /// HFS keeps the raw catalog create/modify/backup dates; other pairs keep the modification
    /// date. Off by default, so `cp` stamps the time of the copy; QNX 2 to QNX 2 always keeps dates.
    pub preserve_times: bool,
}

impl Default for CopyOptions {
    fn default() -> Self {
        Self {
            recursive: false,
            conflict: ConflictMode::Error,
            names: NamePolicy::Truncate,
            attrs: AttrPolicy::Preserve,
            flatten: false,
            preserve_times: false,
        }
    }
}

/// Running totals for a copy, returned for the CLI summary line and the
/// (future) GUI report.
#[derive(Debug, Default, Clone)]
pub struct CopyStats {
    pub files: u64,
    pub dirs: u64,
    pub symlinks: u64,
    pub bytes: u64,
    pub renamed: u64,
    pub skipped_existing: u64,
    pub skipped_special: u64,
    pub skipped_names: u64,
    pub dropped_forks: u64,
    pub dropped_type_creator: u64,
    pub dropped_perms: u64,
    pub dropped_attrs: u64,
    pub dropped_amiga: u64,
    /// Names this run already wrote into a flat destination, folded as it looks names up (FSX-010).
    pub flat_names: std::collections::HashSet<String>,
}

/// Per-axis record of metadata that couldn't cross to the destination,
/// folded into [`CopyStats`] and surfaced as warnings.
#[derive(Debug, Default, Clone, Copy)]
pub(crate) struct Dropped {
    forks: bool,
    type_creator: bool,
    perms: bool,
    dos_attrs: bool,
    amiga: bool,
}

pub use disk_core::caps::Capabilities;

/// Project the on-disk bytes a source entry tree will consume on a
/// destination with allocation unit `alloc_unit` and capabilities
/// `dst_caps`. Conservative-approximate: rounds each fork up to the
/// allocation unit and adds one unit per directory. The caller compares
/// the sum against `EditableFilesystem::free_space()` before copying; the
/// `DiskFull` runtime error remains a backstop.
pub fn project(
    src: &mut dyn Filesystem,
    entry: &FileEntry,
    dst_caps: &Capabilities,
    alloc_unit: Option<u64>,
    recursive: bool,
) -> Result<u64> {
    project_at(src, entry, dst_caps, alloc_unit, recursive, 0)
}

fn project_at(
    src: &mut dyn Filesystem,
    entry: &FileEntry,
    dst_caps: &Capabilities,
    alloc_unit: Option<u64>,
    recursive: bool,
    depth: usize,
) -> Result<u64> {
    // A folder listing its ancestor would recurse until the stack ran out, as copy guards (FSX-012).
    if depth > MAX_DEPTH {
        bail!(
            "{} is nested more than {MAX_DEPTH} folders deep; the source may be damaged",
            entry.path
        );
    }
    let unit = alloc_unit.unwrap_or(512).max(1);
    let round = |n: u64| n.div_ceil(unit).saturating_mul(unit);
    match entry.entry_type {
        EntryType::Directory => {
            if !recursive {
                return Ok(0);
            }
            let mut total = unit; // the directory itself
            for child in src
                .list_directory(entry)
                .map_err(|e| anyhow!("list_directory {}: {e}", entry.path))?
            {
                let child_total =
                    project_at(src, &child, dst_caps, alloc_unit, recursive, depth + 1)?;
                total = total.saturating_add(child_total);
            }
            Ok(total)
        }
        EntryType::File => {
            let mut total = round(entry.size);
            if dst_caps.resource_forks {
                let rsrc = entry.resource_fork_size.unwrap_or(0);
                if rsrc > 0 {
                    total = total.saturating_add(round(rsrc));
                }
            }
            Ok(total)
        }
        // Symlinks/specials are tiny; ignore for projection.
        EntryType::Symlink | EntryType::Special => Ok(0),
    }
}

/// Copy a single source entry (file, directory, symlink, or special) into
/// `dst_parent` on the destination under the name `desired_name`.
/// Directories recurse when `opts.recursive` is set. Accumulates into
/// `stats` and emits human-readable warnings via `log`.
#[allow(clippy::too_many_arguments)]
pub fn copy_into(
    src: &mut dyn Filesystem,
    src_entry: &FileEntry,
    dst: &mut dyn EditableFilesystem,
    dst_parent: &FileEntry,
    desired_name: &str,
    opts: &CopyOptions,
    stats: &mut CopyStats,
    log: &dyn Fn(&str),
) -> Result<()> {
    let src_caps = Capabilities::infer(src.fs_type());
    let dst_caps = Capabilities::infer(dst.fs_type());
    // QNX 2 to QNX 2 keeps dates, as the shared qnx2fs crate's own copy does.
    let qnx2 = src.fs_type() == "QNX 2" && dst.fs_type() == "QNX 2";
    let opts = &CopyOptions {
        preserve_times: opts.preserve_times || qnx2,
        ..opts.clone()
    };
    copy_recursive(
        src,
        &src_caps,
        src_entry,
        dst,
        &dst_caps,
        dst_parent,
        desired_name,
        opts,
        stats,
        log,
        0,
    )
}

/// The deepest folder nesting a copy follows before calling the source damaged.
pub const MAX_DEPTH: usize = 512;

#[allow(clippy::too_many_arguments)]
fn copy_recursive(
    src: &mut dyn Filesystem,
    src_caps: &Capabilities,
    src_entry: &FileEntry,
    dst: &mut dyn EditableFilesystem,
    dst_caps: &Capabilities,
    dst_parent: &FileEntry,
    desired_name: &str,
    opts: &CopyOptions,
    stats: &mut CopyStats,
    log: &dyn Fn(&str),
    depth: usize,
) -> Result<()> {
    // A catalog whose folder lists an ancestor would recurse until the stack ran out (FSX-012).
    if depth > MAX_DEPTH {
        bail!(
            "{} is nested more than {MAX_DEPTH} folders deep; the source may be damaged",
            src_entry.path
        );
    }
    match src_entry.entry_type {
        EntryType::Directory => {
            if !opts.recursive {
                log(&format!("skip dir (no -r): {}", src_entry.path));
                return Ok(());
            }
            // Flat destination: either flatten children into dst_parent, or
            // refuse with an actionable message.
            if !dst_caps.subdirectories {
                if opts.flatten {
                    for child in list_children(src, src_entry)? {
                        copy_recursive(
                            src,
                            src_caps,
                            &child,
                            dst,
                            dst_caps,
                            dst_parent,
                            &child.name,
                            opts,
                            stats,
                            log,
                            depth + 1,
                        )?;
                    }
                    return Ok(());
                }
                bail!(
                    "destination filesystem ({}) has no subdirectories; pass --flatten to collapse \
                     the tree into the destination directory",
                    dst.fs_type()
                );
            }

            let name = match resolve_name(dst, dst_parent, desired_name, opts, stats, log)? {
                Some(n) => n,
                None => return Ok(()),
            };
            let times = opts
                .preserve_times
                .then(|| source_times(src_entry))
                .flatten();
            let created_dir = find_child(dst, dst_parent, &name)?.is_none();
            let dir_entry = ensure_directory(src_caps, src_entry, dst, dst_parent, &name, times)?;
            stats.dirs += 1;
            for child in list_children(src, src_entry)? {
                copy_recursive(
                    src,
                    src_caps,
                    &child,
                    dst,
                    dst_caps,
                    &dir_entry,
                    &child.name,
                    opts,
                    stats,
                    log,
                    depth + 1,
                )?;
            }
            // Stamp the folder's own dates last, so nothing written into it
            // afterwards can touch them. A folder merged into (one that already
            // existed) keeps its own dates.
            if opts.preserve_times && created_dir {
                apply_mac_dates(dst, &dir_entry, src_entry, log);
            }
            Ok(())
        }
        EntryType::File => copy_file(
            src,
            src_caps,
            src_entry,
            dst,
            dst_caps,
            dst_parent,
            desired_name,
            opts,
            stats,
            log,
        ),
        EntryType::Symlink => {
            if !dst_caps.symlinks {
                log(&format!(
                    "Warning: dropped symlink {} (destination has no symlink support)",
                    src_entry.path
                ));
                return Ok(());
            }
            let name = match flat_name(dst, dst_caps, dst_parent, desired_name, opts, stats, log)? {
                Some((n, _)) => n,
                None => return Ok(()),
            };
            if let Some(existing) = handle_conflict(dst, dst_parent, &name, opts, stats, log)? {
                if existing {
                    return Ok(());
                }
            }
            let target = src_entry.symlink_target.clone().unwrap_or_default();
            dst.create_symlink(dst_parent, &name, &target, &CreateFileOptions::default())
                .map_err(|e| anyhow!("create_symlink {name}: {e}"))?;
            stats.symlinks += 1;
            Ok(())
        }
        EntryType::Special => {
            log(&format!(
                "skip special file: {} ({})",
                src_entry.path,
                src_entry.special_type.as_deref().unwrap_or("unknown kind")
            ));
            stats.skipped_special += 1;
            Ok(())
        }
    }
}

#[allow(clippy::too_many_arguments)]
fn copy_file(
    src: &mut dyn Filesystem,
    src_caps: &Capabilities,
    src_entry: &FileEntry,
    dst: &mut dyn EditableFilesystem,
    dst_caps: &Capabilities,
    dst_parent: &FileEntry,
    desired_name: &str,
    opts: &CopyOptions,
    stats: &mut CopyStats,
    log: &dyn Fn(&str),
) -> Result<()> {
    let (name, desired_name) =
        match flat_name(dst, dst_caps, dst_parent, desired_name, opts, stats, log)? {
            Some(n) => n,
            None => return Ok(()),
        };
    let desired_name = desired_name.as_str();
    // A file in the way is replaced only once the new copy exists (FSX-002).
    let replace_file = opts.conflict == ConflictMode::Force
        && find_child(dst, dst_parent, &name)?.is_some_and(|e| !e.is_directory());
    if !replace_file {
        if let Some(true) = handle_conflict(dst, dst_parent, &name, opts, stats, log)? {
            return Ok(());
        }
    }

    // Translate whatever metadata the destination can carry.
    let (mut options, mut dropped) = translate_metadata(src_entry, src_caps, dst_caps, opts.attrs);
    if opts.preserve_times {
        options.unix_times = source_times(src_entry);
    }

    // Resource fork is data, not an attribute: copy it whenever the
    // destination supports forks, regardless of AttrPolicy.
    let rsrc_size = src_entry.resource_fork_size.unwrap_or(0);
    if rsrc_size > 0 {
        if dst_caps.resource_forks {
            // The size is the image's word; reserve modestly and let real bytes grow it (FSX-005).
            let mut buf = Vec::with_capacity(rsrc_size.min(16 << 20) as usize);
            src.write_resource_fork_to(src_entry, &mut buf)
                .map_err(|e| anyhow!("reading resource fork of {}: {e}", src_entry.path))?;
            options.resource_fork = Some(ResourceForkSource::Data(buf));
        } else {
            dropped.forks = true;
        }
    }

    // Bridge the data fork: source pushes into a spooled temp (RAM-first),
    // destination pulls from it. Use the bytes actually produced as the
    // length rather than trusting entry.size (hardlink stubs etc. lie).
    let mut spool = tempfile::spooled_tempfile(SPOOL_THRESHOLD);
    let len = src
        .write_file_to(src_entry, &mut spool)
        .map_err(|e| anyhow!("reading {}: {e}", src_entry.path))?;
    spool
        .seek(SeekFrom::Start(0))
        .map_err(|e| anyhow!("rewinding spool for {}: {e}", src_entry.path))?;

    let created = if replace_file {
        let policy = crate::fs::replace::ReplacePolicy {
            on_conflict: crate::fs::replace::OnConflict::Replace,
            preserve_meta: false,
        };
        crate::fs::replace::create_or_replace(
            dst, dst_parent, &name, &mut spool, len, &options, policy,
        )
        .map_err(|e| anyhow!("writing {name}: {e}"))?
        .created
        .ok_or_else(|| anyhow!("writing {name}: the replace produced no file"))?
    } else {
        dst.create_file(dst_parent, &name, &mut spool, len, &options)
            .map_err(|e| anyhow!("writing {name}: {e}"))?
    };

    // Finder flags (hasBundle, hasCustomIcon, isInvisible, ...) don't ride in
    // CreateFileOptions; stamp them after creation via set_finder_info — the
    // same path put-binhex / put-macbinary use. Only on Mac destinations
    // (type/creator capable) under Preserve, and only when the source carried
    // non-zero flags. set_finder_info rewrites the whole FInfo, so re-supply
    // the type/creator create_file just wrote. See docs/bug_binhex_finder_flags.md.
    if opts.attrs == AttrPolicy::Preserve && dst_caps.type_creator {
        if let Some(flags) = copied_finder_flags(src_entry) {
            if let Err(e) = set_finder_flags(dst, &created, &options, flags) {
                log(&format!(
                    "Warning: could not set Finder flags on {name}: {e}"
                ));
            }
        }
    }

    if opts.preserve_times {
        apply_mac_dates(dst, &created, src_entry, log);
    }

    stats.files += 1;
    stats.bytes = stats.bytes.saturating_add(len);
    if name != desired_name {
        stats.renamed += 1;
        log(&format!(
            "Warning: renamed \"{desired_name}\" -> \"{name}\" (destination name limits)"
        ));
    }
    record_dropped(&dropped, &src_entry.path, stats, log);
    Ok(())
}

/// Finder flag `hasBeenInited`: this volume's desktop database already holds the file's icons.
const HAS_BEEN_INITED: u16 = 0x0100;

/// Finder `flags` for a copy on another volume. The Finder skips a file marked as registered, so
/// a copied mark leaves its icons generic there; clearing it makes the Finder read them.
pub(crate) fn unregistered(flags: u16) -> u16 {
    flags & !HAS_BEEN_INITED
}

/// The Finder flags a copy of `source` takes, when there are any.
pub(crate) fn copied_finder_flags(source: &FileEntry) -> Option<u16> {
    source.finder_flags.map(unregistered).filter(|&f| f != 0)
}

/// Stamp `source`'s Finder flags (custom icon, invisible) on the folder created for it. Best
/// effort, as only HFS and HFS+ folders hold them.
pub(crate) fn copy_folder_flags(
    dst: &mut dyn EditableFilesystem,
    created: &FileEntry,
    source: &FileEntry,
) {
    if let Some(flags) = copied_finder_flags(source) {
        let mut dinfo = [0u8; 16];
        dinfo[8..10].copy_from_slice(&flags.to_be_bytes());
        let _ = dst.set_finder_info(created, dinfo, [0u8; 16]);
    }
}

/// Stamp Finder `flags` on a file just created with `options`. `set_finder_info` rewrites the
/// whole FInfo, so the raw type and creator go back in with them.
pub(crate) fn set_finder_flags(
    dst: &mut dyn EditableFilesystem,
    created: &FileEntry,
    options: &CreateFileOptions,
    flags: u16,
) -> Result<(), disk_core::filesystem::FilesystemError> {
    let type_code = options.os_type.or(created.type_code).unwrap_or([0; 4]);
    let creator = options.os_creator.or(created.creator_code);
    let mut finfo = [0u8; 16];
    finfo[0..4].copy_from_slice(&type_code);
    finfo[4..8].copy_from_slice(&creator.unwrap_or([0; 4]));
    finfo[8..10].copy_from_slice(&flags.to_be_bytes());
    dst.set_finder_info(created, finfo, [0u8; 16])
}

/// Write the source's raw classic-Mac catalog dates `(create, modify, backup)`
/// onto `created` byte for byte. `create_file` / `create_directory` only take a
/// Unix mtime, which loses the creation and backup dates and round-trips the
/// modify date through the host time zone; `set_dates` writes the catalog words
/// verbatim. Only HFS and MFS sources carry `mac_dates` (both in local time, as
/// HFS stores them), and only HFS implements `set_dates`, so every other pair
/// is a silent no-op that keeps the mtime path.
fn apply_mac_dates(
    dst: &mut dyn EditableFilesystem,
    created: &FileEntry,
    src_entry: &FileEntry,
    log: &dyn Fn(&str),
) {
    let Some((create, modify, backup)) = src_entry.mac_dates else {
        return;
    };
    match dst.set_dates(created, create, modify, backup) {
        Ok(()) | Err(disk_core::filesystem::FilesystemError::Unsupported(_)) => {}
        Err(e) => log(&format!(
            "Warning: could not keep dates on {}: {e}",
            src_entry.path
        )),
    }
}

/// An entry's modification date as Unix time: its own Unix mtime, else its classic-Mac date,
/// which (as on HFS) is local wall-clock time.
fn source_times(e: &FileEntry) -> Option<disk_core::times::UnixTimes> {
    let secs = e.modified_unix.or_else(|| {
        e.mac_dates
            .and_then(|(_, modified, _)| disk_core::times::mac_local_to_unix(modified))
    })?;
    Some(disk_core::times::UnixTimes::mtime_only(secs))
}

/// `src`'s mode as a Unix inode takes it, with the type bits of what is being created: QNX 4 / 6
/// list none. ProDOS keeps its storage type in `mode`, and HFS+ without BSD info has 0.
fn unix_mode(src: &FileEntry, type_bits: u32) -> Option<u32> {
    let mode = src.mode.filter(|&m| m != 0)?;
    let prodos = src.prodos_file_type.is_some();
    (!prodos).then_some(type_bits | (mode & 0o7777))
}

/// Build the [`CreateFileOptions`] carrying every metadata axis the
/// destination supports, recording which axes had to be dropped.
pub(crate) fn translate_metadata(
    src: &FileEntry,
    _src_caps: &Capabilities,
    dst_caps: &Capabilities,
    policy: AttrPolicy,
) -> (CreateFileOptions, Dropped) {
    let mut o = CreateFileOptions::default();
    let mut d = Dropped::default();
    if policy == AttrPolicy::Skip {
        // Caller asked to drop FS-specific attributes entirely. On NTFS the
        // new file then inherits the parent folder's ACL (no explicit DACL).
        // Resource forks are handled by the caller (data, not attribute).
        return (o, d);
    }

    // HFS/HFS+/MFS type & creator: pass the raw OSType bytes through
    // `os_type`/`os_creator` so high-bit codes survive byte-exact.
    if src.type_code.is_some() || src.creator_code.is_some() {
        if dst_caps.type_creator {
            o.os_type = src.type_code;
            o.os_creator = src.creator_code;
        } else {
            d.type_creator = true;
        }
    }
    // ProDOS file type (rendered `$XX`, re-parsed by the ProDOS create path) +
    // its auxiliary type.
    if src.prodos_file_type.is_some() {
        if dst_caps.type_creator {
            // `$XX` alone: the writer cannot parse the display form, `$B3 S16`.
            o.type_code = src.prodos_file_type.map(|t| format!("${t:02X}"));
            o.aux_type = src.aux_type;
        } else {
            d.type_creator = true;
        }
    }

    // Unix mode/uid/gid.
    if let Some(mode) = unix_mode(src, 0o100000) {
        if dst_caps.unix_permissions {
            o.mode = Some(mode);
            o.uid = src.uid;
            o.gid = src.gid;
        } else {
            d.perms = true;
        }
    }

    if dst_caps.qnx2_attributes {
        o.qnx2_attrs = src.qnx2_attrs;
    }

    // DOS attribute bits.
    if src.dos_attributes.is_some() {
        if dst_caps.dos_attributes {
            o.dos_attributes = src.dos_attributes;
        } else {
            d.dos_attrs = true;
        }
    }

    // AmigaDOS protection / comment / datestamp.
    if src.amiga_protection.is_some() || src.amiga_comment.is_some() || src.amiga_date.is_some() {
        if dst_caps.amiga_metadata {
            o.amiga_protection = src.amiga_protection;
            o.amiga_comment = src.amiga_comment.clone();
            o.amiga_dates = src.amiga_date;
        } else {
            d.amiga = true;
        }
    }

    (o, d)
}

fn record_dropped(d: &Dropped, path: &str, stats: &mut CopyStats, log: &dyn Fn(&str)) {
    if d.forks {
        stats.dropped_forks += 1;
        log(&format!(
            "Warning: dropped resource fork of {path} (destination has no fork support)"
        ));
    }
    if d.type_creator {
        stats.dropped_type_creator += 1;
    }
    if d.perms {
        stats.dropped_perms += 1;
    }
    if d.dos_attrs {
        stats.dropped_attrs += 1;
    }
    if d.amiga {
        stats.dropped_amiga += 1;
    }
}

/// Create the destination directory `name` under `parent`, or reuse it if
/// a directory of that name already exists (tree merge). Carries the
/// source directory's Amiga/Unix metadata where supported.
fn ensure_directory(
    src_caps: &Capabilities,
    src_dir: &FileEntry,
    dst: &mut dyn EditableFilesystem,
    parent: &FileEntry,
    name: &str,
    times: Option<disk_core::times::UnixTimes>,
) -> Result<FileEntry> {
    if let Some(existing) = find_child(dst, parent, name)? {
        if existing.is_directory() {
            return Ok(existing);
        }
        bail!("cannot create directory {name}: a file of that name already exists");
    }
    let mut opts = CreateDirectoryOptions {
        unix_times: times,
        ..Default::default()
    };
    let dst_caps = Capabilities::infer(dst.fs_type());
    if src_caps.unix_permissions && dst_caps.unix_permissions {
        opts.mode = unix_mode(src_dir, 0o040000);
        opts.uid = src_dir.uid;
        opts.gid = src_dir.gid;
    }
    if dst_caps.qnx2_attributes {
        opts.qnx2_attrs = src_dir.qnx2_attrs;
    }
    if src_caps.amiga_metadata && dst_caps.amiga_metadata {
        opts.amiga_protection = src_dir.amiga_protection;
        opts.amiga_comment = src_dir.amiga_comment.clone();
        opts.amiga_dates = src_dir.amiga_date;
    }
    let created = dst
        .create_directory(parent, name, &opts)
        .map_err(|e| anyhow!("create_directory {name}: {e}"))?;
    if dst_caps.type_creator {
        copy_folder_flags(dst, &created, src_dir);
    }
    Ok(created)
}

/// Resolve the destination name for `desired`, applying the name policy
/// when the destination filesystem rejects it. Returns `None` when the
/// entry should be skipped (NamePolicy::Skip on an invalid name).
fn resolve_name(
    dst: &mut dyn EditableFilesystem,
    parent: &FileEntry,
    desired: &str,
    opts: &CopyOptions,
    stats: &mut CopyStats,
    log: &dyn Fn(&str),
) -> Result<Option<String>> {
    if dst.validate_name(desired).is_ok() {
        return Ok(Some(desired.to_string()));
    }
    match opts.names {
        NamePolicy::Error => bail!(
            "name \"{desired}\" is invalid for the destination filesystem ({}); \
             pass --names truncate or --names skip",
            dst.fs_type()
        ),
        NamePolicy::Skip => {
            stats.skipped_names += 1;
            log(&format!(
                "skip \"{desired}\": invalid name for destination ({})",
                dst.fs_type()
            ));
            Ok(None)
        }
        NamePolicy::Truncate => {
            let base = mangle_to_fit(dst, desired).ok_or_else(|| {
                anyhow!("could not derive a valid destination name from \"{desired}\"")
            })?;
            let unique = uniquify(dst, parent, &base)?;
            Ok(Some(unique))
        }
    }
}

/// How many `_` prefixes a flattened name tries before the copy gives up.
const MAX_FLAT_PREFIX: usize = 8;

/// The destination name, with `_` prefixed while an earlier entry of this flatten already took it, and the name it came from (FSX-010).
#[allow(clippy::too_many_arguments)]
fn flat_name(
    dst: &mut dyn EditableFilesystem,
    dst_caps: &Capabilities,
    parent: &FileEntry,
    desired: &str,
    opts: &CopyOptions,
    stats: &mut CopyStats,
    log: &dyn Fn(&str),
) -> Result<Option<(String, String)>> {
    if !opts.flatten || dst_caps.subdirectories {
        let name = resolve_name(dst, parent, desired, opts, stats, log)?;
        return Ok(name.map(|n| (n, desired.to_string())));
    }
    let folds = dst.case_insensitive_lookup();
    for n in 0..=MAX_FLAT_PREFIX {
        let candidate = format!("{}{desired}", "_".repeat(n));
        let Some(name) = resolve_name(dst, parent, &candidate, opts, stats, log)? else {
            return Ok(None);
        };
        if stats.flat_names.insert(flat_key(&name, folds)) {
            if n > 0 {
                stats.renamed += 1;
                log(&format!("Warning: renamed \"{desired}\" -> \"{name}\" (same name as an earlier file in the flattened copy)"));
            }
            return Ok(Some((name, candidate)));
        }
    }
    bail!("\"{desired}\": too many files share this name in the flattened copy")
}

fn flat_key(name: &str, folds: bool) -> String {
    match folds {
        true => name.to_lowercase(),
        false => name.to_string(),
    }
}

/// File names that more than one entry under `entries` shares once flattened, as `folds` looks them up.
pub fn flatten_collisions(
    src: &mut dyn Filesystem,
    entries: &[FileEntry],
    folds: bool,
) -> Result<Vec<String>> {
    let mut seen = std::collections::HashMap::<String, (String, usize)>::new();
    let mut stack: Vec<(FileEntry, usize)> = entries.iter().map(|e| (e.clone(), 0)).collect();
    while let Some((e, depth)) = stack.pop() {
        if !e.is_directory() {
            let slot = seen
                .entry(flat_key(&e.name, folds))
                .or_insert((e.name.clone(), 0));
            slot.1 += 1;
            continue;
        }
        if depth > MAX_DEPTH {
            bail!(
                "{} is nested more than {MAX_DEPTH} folders deep; the source may be damaged",
                e.path
            );
        }
        for child in list_children(src, &e)? {
            stack.push((child, depth + 1));
        }
    }
    let mut dups: Vec<String> = seen
        .into_values()
        .filter(|(_, n)| *n > 1)
        .map(|(name, _)| name)
        .collect();
    dups.sort();
    Ok(dups)
}

/// The closest name the destination accepts (bad characters replaced, then
/// shortened keeping the extension); the shared legalizer the GUI and TUI use.
fn mangle_to_fit(dst: &mut dyn EditableFilesystem, desired: &str) -> Option<String> {
    let validate = |n: &str| dst.validate_name(n);
    disk_core::name_legalize::legalize_name(&validate, desired).ok()
}

/// Ensure `base` doesn't collide with an existing destination entry; if it
/// does, insert a `~N` suffix (re-validated against the filesystem) until
/// it's unique. Used only on the mangled-name path so self-collisions from
/// truncation never silently clobber.
fn uniquify(dst: &mut dyn EditableFilesystem, parent: &FileEntry, base: &str) -> Result<String> {
    let existing: HashSet<String> = dst
        .list_directory(parent)
        .map_err(|e| anyhow!("list_directory {}: {e}", parent.path))?
        .into_iter()
        .map(|e| e.name)
        .collect();
    if !existing.contains(base) {
        return Ok(base.to_string());
    }
    let (stem, ext) = match base.rsplit_once('.') {
        Some((s, e)) if !s.is_empty() && !e.is_empty() => (s.to_string(), Some(e.to_string())),
        _ => (base.to_string(), None),
    };
    for n in 1..10000u32 {
        let suffix = format!("~{n}");
        // Trim the stem so stem+suffix(+ext) still validates.
        let mut keep = stem.chars().count();
        loop {
            let trimmed: String = stem.chars().take(keep).collect();
            let mut cand = format!("{trimmed}{suffix}");
            if let Some(e) = &ext {
                cand.push('.');
                cand.push_str(e);
            }
            if !existing.contains(&cand) && dst.validate_name(&cand).is_ok() {
                return Ok(cand);
            }
            if keep == 0 {
                break;
            }
            keep -= 1;
        }
    }
    bail!("could not find a unique destination name for \"{base}\"")
}

/// Apply the conflict policy for an existing entry named `name`. Returns
/// `Some(true)` to skip the source, `Some(false)` after deleting the
/// existing entry (proceed), or `None` when no conflict exists.
fn handle_conflict(
    dst: &mut dyn EditableFilesystem,
    parent: &FileEntry,
    name: &str,
    opts: &CopyOptions,
    stats: &mut CopyStats,
    log: &dyn Fn(&str),
) -> Result<Option<bool>> {
    let Some(existing) = find_child(dst, parent, name)? else {
        return Ok(None);
    };
    match opts.conflict {
        ConflictMode::Error => bail!(
            "{}/{name} already exists on the destination (pass --force or --skip-existing)",
            parent.path.trim_end_matches('/')
        ),
        ConflictMode::SkipExisting => {
            stats.skipped_existing += 1;
            log(&format!(
                "skip (exists): {}/{name}",
                parent.path.trim_end_matches('/')
            ));
            Ok(Some(true))
        }
        ConflictMode::Force => {
            if existing.is_directory() {
                dst.delete_recursive(parent, &existing)
                    .map_err(|e| anyhow!("removing existing {name}: {e}"))?;
            } else {
                dst.delete_entry(parent, &existing)
                    .map_err(|e| anyhow!("removing existing {name}: {e}"))?;
            }
            Ok(Some(false))
        }
    }
}

fn find_child(
    dst: &mut dyn EditableFilesystem,
    parent: &FileEntry,
    name: &str,
) -> Result<Option<FileEntry>> {
    disk_core::filesystem::lookup_child(dst.as_filesystem_mut(), parent, name)
        .map_err(|e| anyhow!("list_directory {}: {e}", parent.path))
}

fn list_children(src: &mut dyn Filesystem, dir: &FileEntry) -> Result<Vec<FileEntry>> {
    src.list_directory(dir)
        .map_err(|e| anyhow!("list_directory {}: {e}", dir.path))
}

#[cfg(test)]
mod tests {
    use super::*;

    /// A FAT driver refuses `readme.txt` next to `README.TXT`, so a lookup that
    /// only matched exactly told `--force` there was nothing to replace.
    #[test]
    fn find_child_follows_the_filesystem_case_rules() {
        let children = vec![
            FileEntry::new_file("README.TXT".to_string(), "/README.TXT".to_string(), 0, 3),
            FileEntry::new_file("notes".to_string(), "/notes".to_string(), 0, 4),
        ];
        assert!(disk_core::filesystem::folds_case("FAT16"));
        assert!(disk_core::filesystem::folds_case("HFS+"));
        assert!(!disk_core::filesystem::folds_case("HFSX"));
        assert!(!disk_core::filesystem::folds_case("ext4"));
        assert_eq!(
            disk_core::filesystem::find_child(true, &children, "readme.txt")
                .map(|e| e.name.as_str()),
            Some("README.TXT")
        );
        assert_eq!(
            disk_core::filesystem::find_child(true, &children, "Notes").map(|e| e.name.as_str()),
            Some("notes")
        );
        assert!(disk_core::filesystem::find_child(false, &children, "readme.txt").is_none());
        assert_eq!(
            disk_core::filesystem::find_child(false, &children, "notes").map(|e| e.name.as_str()),
            Some("notes")
        );
    }

    /// Disk-to-disk copy of a Mac file must preserve its Finder flags
    /// (`fdFlags`), so harvested apps keep their hasBundle/custom-icon bits.
    /// Regression for docs/bug_binhex_finder_flags.md (the `cp` half).
    #[test]
    fn copy_preserves_finder_flags_hfs_to_hfs() {
        use fs_mac::hfs::{create_blank_hfs, HfsFilesystem};
        use std::io::Cursor;

        let mut src = HfsFilesystem::open(
            Cursor::new(create_blank_hfs(4 * 1024 * 1024, 512, "Src").unwrap()),
            0,
        )
        .unwrap();
        let sroot = src.root().unwrap();
        let body = b"app";
        let fe = src
            .create_file(
                &sroot,
                "Game",
                &mut Cursor::new(body.as_slice()),
                body.len() as u64,
                &CreateFileOptions::default(),
            )
            .unwrap();
        let mut finfo = [0u8; 16];
        finfo[0..4].copy_from_slice(b"APPL");
        finfo[4..8].copy_from_slice(b"Po.P");
        finfo[8..10].copy_from_slice(&0x2000u16.to_be_bytes()); // hasBundle
        src.set_finder_info(&fe, finfo, [0u8; 16]).unwrap();

        // Read back so the FileEntry carries finder_flags, as a real copy would.
        let src_entry = src
            .list_directory(&sroot)
            .unwrap()
            .into_iter()
            .find(|e| e.name == "Game")
            .unwrap();
        assert_eq!(src_entry.finder_flags, Some(0x2000));

        let mut dst = HfsFilesystem::open(
            Cursor::new(create_blank_hfs(4 * 1024 * 1024, 512, "Dst").unwrap()),
            0,
        )
        .unwrap();
        let droot = dst.root().unwrap();

        let mut stats = CopyStats::default();
        copy_into(
            &mut src,
            &src_entry,
            &mut dst,
            &droot,
            "Game",
            &CopyOptions::default(),
            &mut stats,
            &|_| {},
        )
        .unwrap();

        let copied = dst
            .list_directory(&droot)
            .unwrap()
            .into_iter()
            .find(|e| e.name == "Game")
            .unwrap();
        assert_eq!(
            copied.finder_flags,
            Some(0x2000),
            "fdFlags must survive disk-to-disk cp"
        );
    }

    /// A copy must not say its icons are registered on the new volume, and a folder's custom icon
    /// needs its flag as well as the `Icon\r` file in it.
    #[test]
    fn copied_icons_show_on_hfs_and_hfsplus() {
        use fs_mac::hfs::{create_blank_hfs, HfsFilesystem};
        use fs_mac::hfsplus::{create_blank_hfsplus, HfsPlusFilesystem};
        use std::io::Cursor;

        let hfs = |name: &str| {
            let img = create_blank_hfs(4 * 1024 * 1024, 512, name).unwrap();
            HfsFilesystem::open(Cursor::new(img), 0).unwrap()
        };
        let info = |kind: &[u8; 8], flags: u16| {
            let mut f = [0u8; 16];
            f[..8].copy_from_slice(kind);
            f[8..10].copy_from_slice(&flags.to_be_bytes());
            f
        };
        let mut src = hfs("Src");
        let root = src.root().unwrap();
        let opts = CreateFileOptions {
            resource_fork: Some(ResourceForkSource::Data(b"icons".to_vec())),
            ..Default::default()
        };
        let folder = src
            .create_directory(&root, "Games", &CreateDirectoryOptions::default())
            .unwrap();
        let efs: &mut dyn EditableFilesystem = &mut src;
        efs.set_finder_info(&folder, info(&[0; 8], 0x0500), [0; 16])
            .unwrap();
        for (name, kind, flags) in [
            ("Icon\r", b"icon\0\0\0\0", 0x4100u16),
            ("App", b"APPLGAME", 0x2100),
        ] {
            let f = efs
                .create_file(&folder, name, &mut &[][..], 0, &opts)
                .unwrap();
            efs.set_finder_info(&f, info(kind, flags), [0; 16]).unwrap();
        }
        let games = src.list_directory(&root).unwrap().remove(0);
        assert_eq!(games.finder_flags, Some(0x0500), "folder flags are read");

        let plus = create_blank_hfsplus(8 * 1024 * 1024, 4096, "Dst", false);
        let targets: [Box<dyn EditableFilesystem>; 2] = [
            Box::new(hfs("Dst")),
            Box::new(HfsPlusFilesystem::open(Cursor::new(plus), 0).unwrap()),
        ];
        for mut dst in targets {
            let droot = dst.root().unwrap();
            copy_into(
                &mut src,
                &games,
                &mut *dst,
                &droot,
                "Games",
                &CopyOptions {
                    recursive: true,
                    ..Default::default()
                },
                &mut CopyStats::default(),
                &|_| {},
            )
            .unwrap();
            let kind = dst.fs_type().to_string();
            let copied = dst.list_directory(&droot).unwrap();
            let copied = copied.iter().find(|e| e.name == "Games").unwrap();
            assert_eq!(copied.finder_flags, Some(0x0400), "{kind}: custom icon");
            for f in dst.list_directory(copied).unwrap() {
                let want = if f.name == "App" { 0x2000 } else { 0x4000 };
                assert_eq!(f.finder_flags, Some(want), "{kind}: {:?}", f.name);
                assert_eq!(f.resource_fork_size, Some(5), "{kind}: {:?}", f.name);
            }
        }
    }

    /// FSX-010: a flattened tree's same-named files all land, later ones under a `_` prefix.
    #[test]
    fn flatten_keeps_same_named_files() {
        use fs_mac::hfs::{create_blank_hfs, HfsFilesystem};
        use fs_mac::mfs::{create_blank_mfs, MfsFilesystem};
        use std::io::Cursor;

        let mut src = HfsFilesystem::open(
            Cursor::new(create_blank_hfs(4 * 1024 * 1024, 512, "Src").unwrap()),
            0,
        )
        .unwrap();
        let sroot = src.root().unwrap();
        for (dir, body) in [("a", b"one".as_slice()), ("b", b"two".as_slice())] {
            let d = src
                .create_directory(&sroot, dir, &CreateDirectoryOptions::default())
                .unwrap();
            src.create_file(
                &d,
                "README",
                &mut Cursor::new(body),
                body.len() as u64,
                &CreateFileOptions::default(),
            )
            .unwrap();
        }
        let dirs = src.list_directory(&sroot).unwrap();
        assert_eq!(
            flatten_collisions(&mut src, &dirs, true).unwrap(),
            vec!["README"]
        );

        let mut dst =
            MfsFilesystem::open(Cursor::new(create_blank_mfs(400 * 1024, "Dst").unwrap()), 0)
                .unwrap();
        let droot = dst.root().unwrap();
        let opts = CopyOptions {
            recursive: true,
            flatten: true,
            conflict: ConflictMode::Force,
            ..CopyOptions::default()
        };
        let mut stats = CopyStats::default();
        for d in &dirs {
            copy_into(
                &mut src,
                d,
                &mut dst,
                &droot,
                &d.name,
                &opts,
                &mut stats,
                &|_| {},
            )
            .unwrap();
        }
        let mut names: Vec<String> = dst
            .list_directory(&droot)
            .unwrap()
            .into_iter()
            .map(|e| e.name)
            .collect();
        names.sort();
        assert_eq!(names, vec!["README", "_README"]);
        assert_eq!((stats.files, stats.renamed), (2, 1));
    }

    /// FSX-002: `--force` deleted the destination first, so a copy that couldn't fit lost it.
    #[test]
    fn a_forced_copy_that_cannot_fit_keeps_the_destination_file() {
        use fs_pc::fat::{create_blank_fat, FatFilesystem};
        use std::io::Cursor;
        let mut src = FatFilesystem::open(
            Cursor::new(create_blank_fat(16 << 20, Some("S")).unwrap()),
            0,
        )
        .unwrap();
        let sroot = src.root().unwrap();
        let big = vec![9u8; 6 << 20];
        let opts = CreateFileOptions::default();
        src.create_file(
            &sroot,
            "A.BIN",
            &mut Cursor::new(big.clone()),
            big.len() as u64,
            &opts,
        )
        .unwrap();
        let src_entry = src
            .list_directory(&sroot)
            .unwrap()
            .into_iter()
            .find(|e| e.name == "A.BIN")
            .unwrap();
        let mut dst = FatFilesystem::open(
            Cursor::new(create_blank_fat(4 << 20, Some("D")).unwrap()),
            0,
        )
        .unwrap();
        let droot = dst.root().unwrap();
        dst.create_file(
            &droot,
            "A.BIN",
            &mut Cursor::new(b"keep".to_vec()),
            4,
            &opts,
        )
        .unwrap();
        let force = CopyOptions {
            conflict: ConflictMode::Force,
            ..CopyOptions::default()
        };
        let r = copy_into(
            &mut src,
            &src_entry,
            &mut dst,
            &droot,
            "A.BIN",
            &force,
            &mut CopyStats::default(),
            &|_| {},
        );
        assert!(r.is_err(), "6 MiB can't fit a 4 MiB volume");
        let kept = dst
            .list_directory(&droot)
            .unwrap()
            .into_iter()
            .find(|e| e.name == "A.BIN")
            .unwrap();
        assert_eq!(dst.read_file(&kept, usize::MAX).unwrap(), b"keep");
    }

    /// `cp --preserve-times` from HFS to HFS keeps the raw catalog create,
    /// modify and backup dates of files and folders exactly, so a pack built
    /// by copying stays byte-faithful to its source. Without the option the
    /// copy is stamped with the time of the copy, as before.
    #[test]
    fn copy_preserve_times_keeps_raw_mac_dates_hfs_to_hfs() {
        use fs_mac::hfs::{create_blank_hfs, HfsFilesystem};
        use std::io::Cursor;

        // Distinct, early-1990s values that can't be mistaken for "now".
        const FILE_DATES: (u32, u32, u32) = (2_750_000_000, 2_760_000_000, 2_770_000_000);
        const DIR_DATES: (u32, u32, u32) = (2_740_000_000, 2_745_000_000, 0);

        let mut src = HfsFilesystem::open(
            Cursor::new(create_blank_hfs(4 * 1024 * 1024, 512, "Src").unwrap()),
            0,
        )
        .unwrap();
        let sroot = src.root().unwrap();
        let dir = src
            .create_directory(&sroot, "Games", &CreateDirectoryOptions::default())
            .unwrap();
        let body = b"app";
        let fe = src
            .create_file(
                &dir,
                "Game",
                &mut Cursor::new(body.as_slice()),
                body.len() as u64,
                &CreateFileOptions::default(),
            )
            .unwrap();
        src.set_dates(&fe, FILE_DATES.0, FILE_DATES.1, FILE_DATES.2)
            .unwrap();
        src.set_dates(&dir, DIR_DATES.0, DIR_DATES.1, DIR_DATES.2)
            .unwrap();
        let src_dir = src
            .list_directory(&sroot)
            .unwrap()
            .into_iter()
            .find(|e| e.name == "Games")
            .unwrap();
        assert_eq!(src_dir.mac_dates, Some(DIR_DATES));

        let mut copy = |preserve_times: bool| {
            let mut dst = HfsFilesystem::open(
                Cursor::new(create_blank_hfs(4 * 1024 * 1024, 512, "Dst").unwrap()),
                0,
            )
            .unwrap();
            let droot = dst.root().unwrap();
            let mut stats = CopyStats::default();
            copy_into(
                &mut src,
                &src_dir,
                &mut dst,
                &droot,
                "Games",
                &CopyOptions {
                    recursive: true,
                    preserve_times,
                    ..CopyOptions::default()
                },
                &mut stats,
                &|_| {},
            )
            .unwrap();
            let ddir = dst
                .list_directory(&droot)
                .unwrap()
                .into_iter()
                .find(|e| e.name == "Games")
                .unwrap();
            let dfile = dst
                .list_directory(&ddir)
                .unwrap()
                .into_iter()
                .find(|e| e.name == "Game")
                .unwrap();
            (ddir.mac_dates, dfile.mac_dates)
        };

        let (dir_dates, file_dates) = copy(true);
        assert_eq!(
            dir_dates,
            Some(DIR_DATES),
            "folder dates must survive cp -p"
        );
        assert_eq!(
            file_dates,
            Some(FILE_DATES),
            "file dates must survive cp -p"
        );

        let (dir_dates, file_dates) = copy(false);
        assert_ne!(dir_dates, Some(DIR_DATES), "plain cp stamps the copy time");
        assert_ne!(
            file_dates,
            Some(FILE_DATES),
            "plain cp stamps the copy time"
        );
    }

    #[test]
    fn caps_hfs_has_forks_and_type_creator() {
        let c = Capabilities::infer("HFS");
        assert!(c.resource_forks && c.type_creator && c.subdirectories);
        assert!(!c.unix_permissions && !c.dos_attributes);
        let p = Capabilities::infer("HFS+");
        assert!(p.resource_forks && p.type_creator);
    }

    #[test]
    fn caps_fat_has_dos_attrs_no_forks() {
        for t in ["FAT12", "FAT16", "FAT32", "exFAT", "Human68k (FAT12)"] {
            let c = Capabilities::infer(t);
            assert!(c.dos_attributes, "{t} should carry dos attrs");
            assert!(!c.resource_forks, "{t} has no forks");
            assert!(c.subdirectories, "{t} is hierarchical");
        }
    }

    #[test]
    fn caps_unix_families() {
        for t in [
            "ext2",
            "ext4",
            "btrfs",
            "XFS v5",
            "UFS2",
            "ReiserFS 3.6",
            "EFS",
            "JFS2",
        ] {
            let c = Capabilities::infer(t);
            assert!(c.unix_permissions && c.symlinks, "{t} should be unix-y");
        }
    }

    #[test]
    fn caps_flat_filesystems() {
        for t in [
            "CP/M",
            "Acorn DFS",
            "DOS 3.3",
            "Atari DOS 2",
            "RS-DOS",
            "CBM DOS (1541)",
            "MFS",
        ] {
            assert!(!Capabilities::infer(t).subdirectories, "{t} should be flat");
        }
    }

    #[test]
    fn caps_amiga_family() {
        for t in ["OFS", "FFS Intl", "PFS3", "SFS", "AFS"] {
            let c = Capabilities::infer(t);
            assert!(c.amiga_metadata, "{t} should carry amiga metadata");
        }
    }

    #[test]
    fn translate_drops_unsupported_axes() {
        // HFS-ish source file → FAT-ish dest: type/creator dropped.
        let mut src = FileEntry::new_file("doc.txt".into(), "/doc.txt".into(), 10, 0);
        src.type_code = Some(*b"TEXT");
        src.creator_code = Some(*b"ttxt");
        src.resource_fork_size = Some(40);
        let dst = Capabilities::infer("FAT16");
        let (opts, dropped) = translate_metadata(
            &src,
            &Capabilities::infer("HFS"),
            &dst,
            AttrPolicy::Preserve,
        );
        assert!(opts.type_code.is_none());
        assert!(dropped.type_creator);
        // forks are handled in copy_file, not translate_metadata
        assert!(!dropped.forks);
    }

    #[test]
    fn translate_carries_dos_attrs_fat_to_fat() {
        let mut src = FileEntry::new_file("a.sys".into(), "/a.sys".into(), 1, 0);
        src.dos_attributes = Some(0x01 | 0x04); // RO+SYS
        let (opts, dropped) = translate_metadata(
            &src,
            &Capabilities::infer("FAT16"),
            &Capabilities::infer("FAT32"),
            AttrPolicy::Preserve,
        );
        assert_eq!(opts.dos_attributes, Some(0x05));
        assert!(!dropped.dos_attrs);
    }

    #[test]
    fn translate_skip_policy_carries_nothing() {
        let mut src = FileEntry::new_file("a".into(), "/a".into(), 1, 0);
        src.mode = Some(0o100644);
        src.dos_attributes = Some(0x20);
        let (opts, dropped) = translate_metadata(
            &src,
            &Capabilities::infer("ext4"),
            &Capabilities::infer("ext4"),
            AttrPolicy::Skip,
        );
        assert!(opts.mode.is_none() && opts.dos_attributes.is_none());
        // Skip means "intentionally not carried", not "dropped because unsupported".
        assert!(!dropped.perms && !dropped.dos_attrs);
    }
}
