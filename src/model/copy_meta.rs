//! What a copied file or folder takes from its source besides its data.
//!
//! One mapping for every staged copy: Commander applying to a local image and the daemon applying
//! an upload both go through here, and the attribute rules are `rb-cli cp`'s own
//! ([`crate::fs::copy::translate_metadata`]). Permissions, owners, types and attributes come from
//! the source entry; dates only from [`PreservedDates`], so "Keep original dates" decides nothing
//! else.

use disk_core::caps::Capabilities;
use disk_core::entry::FileEntry;
use disk_core::filesystem::{CreateDirectoryOptions, CreateFileOptions, EditableFilesystem};

use super::edit_queue::PreservedDates;
use crate::fs::copy::{
    copied_finder_flags, copy_folder_flags, set_finder_flags, translate_metadata, unregistered,
    AttrPolicy,
};

/// Options for a file created on `fs_type` as a copy of `source`, dated by `dates`.
pub(crate) fn file_options(
    fs_type: &str,
    source: Option<&FileEntry>,
    dates: Option<&PreservedDates>,
) -> CreateFileOptions {
    let mut opts = match source {
        Some(src) => {
            let caps = Capabilities::infer(fs_type);
            let mut o = translate_metadata(src, &caps, &caps, AttrPolicy::Preserve).0;
            // A `$06` ProDOS type means nothing in a Mac OSType, so only ProDOS takes one.
            if fs_type != "ProDOS" {
                o.type_code = None;
                o.aux_type = None;
            }
            // Said even when empty, or a replaced file's flags or comment would fill the gap.
            if caps.type_creator {
                o.finder_flags = src.finder_flags.map(unregistered);
            }
            if caps.amiga_metadata && src.amiga_protection.is_some() {
                o.amiga_comment.get_or_insert_with(String::new);
            }
            o
        }
        None => CreateFileOptions::default(),
    };
    opts.amiga_dates = dates.and_then(|d| d.amiga);
    opts.unix_times = dates
        .and_then(|d| d.unix_mtime)
        .map(disk_core::times::UnixTimes::mtime_only);
    opts.qnx2_attrs = dates.and_then(|d| d.qnx2);
    opts
}

/// Options for a folder created on `fs_type` as a copy of `source`, dated by `dates`.
pub(crate) fn folder_options(
    fs_type: &str,
    source: Option<&FileEntry>,
    dates: Option<&PreservedDates>,
) -> CreateDirectoryOptions {
    let file = file_options(fs_type, source, dates);
    CreateDirectoryOptions {
        mode: file.mode.map(|m| 0o040000 | (m & 0o7777)),
        uid: file.uid,
        gid: file.gid,
        amiga_protection: file.amiga_protection,
        amiga_comment: file.amiga_comment,
        amiga_dates: file.amiga_dates,
        unix_times: file.unix_times,
        qnx2_attrs: file.qnx2_attrs,
    }
}

/// The parts no create option carries: Finder flags, then the raw Mac dates. Best effort, as a
/// filesystem without them answers Unsupported.
pub(crate) fn finish_file(
    efs: &mut dyn EditableFilesystem,
    created: &FileEntry,
    opts: &CreateFileOptions,
    source: Option<&FileEntry>,
    dates: Option<&PreservedDates>,
) {
    if let Some(flags) = source.and_then(copied_finder_flags) {
        let _ = set_finder_flags(efs, created, opts, flags);
    }
    stamp_mac_dates(efs, created, dates);
}

/// The Finder flags of a copied folder, which no create option carries.
pub(crate) fn finish_folder(
    efs: &mut dyn EditableFilesystem,
    created: &FileEntry,
    source: Option<&FileEntry>,
) {
    if let Some(src) = source.filter(|_| Capabilities::infer(efs.fs_type()).type_creator) {
        copy_folder_flags(efs, created, src);
    }
}

/// Write the source's raw `(create, modify, backup)` words; HFS is the only family with them.
pub(crate) fn stamp_mac_dates(
    efs: &mut dyn EditableFilesystem,
    entry: &FileEntry,
    dates: Option<&PreservedDates>,
) {
    if let Some((create, modify, backup)) = dates.and_then(|d| d.mac) {
        let _ = efs.set_dates(entry, create, modify, backup);
    }
}
