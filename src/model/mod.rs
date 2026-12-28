//! Model layer: non-GUI state and business logic.
//!
//! The eventual goal is for every GUI tab to be a renderer over an object in
//! this tree. See §5 / §10 of `docs/codecleanup.md`.

pub mod alto_resize;
pub mod archive_edit;
pub mod archive_import;
pub mod backup_edit;
pub mod backup_loader;
pub mod backup_plan;
#[cfg(feature = "remote")]
pub mod backup_remote;
pub mod browse_session;
pub mod bulk_convert_runner;
pub mod cache_runner;
#[cfg(feature = "audio")]
pub mod cd_audio_player;
pub mod cd_build;
#[cfg(feature = "chd")]
pub mod chd_edit_open;
#[cfg(feature = "chd")]
pub mod chd_expand_runner;
pub mod checksum;
pub mod commander_descend;
pub mod commander_ops;
pub mod commander_source;
pub mod container_edit;
pub mod convert;
pub(crate) mod copy_meta;
pub mod dir_listing;
pub mod disk_builder;
pub mod disk_tree;
pub mod disk_write_plan;
pub mod edit_queue;
pub mod entry_detail;
pub mod export_runner;
pub mod extract;
pub mod fault;
pub mod file_types;
pub mod format;
pub mod fs_limits;
pub mod fsck_runner;
pub mod hfs_expand_runner;
pub mod host_ops;
pub mod image_backup;
pub mod image_io;
pub mod image_prep;
pub mod img_at;
pub mod inspect_runner;
pub mod job;
pub mod mac_archive_extract;
pub mod mac_archive_read;
pub mod min_size_runner;
pub mod multi_volume_fs;
pub mod notice;
#[cfg(feature = "optical")]
pub mod optical_browse;
#[cfg(feature = "optical")]
pub mod optical_devices;
pub mod optical_hint;
#[cfg(feature = "optical")]
pub mod optical_ops;
#[cfg(feature = "optical")]
pub mod optical_tracks;
pub mod partition_editor;
pub mod partition_resize;
pub mod physical_write_runner;
pub mod provision_runner;
pub mod rate_tracker;
pub mod resolve;
pub mod wrapper_tree;
// The remote file-browser core depends on `crate::remote`, which is itself
// behind the `remote` feature.
pub mod ntfs_version;
#[cfg(feature = "remote")]
pub mod remote_browser;
pub mod repack_runner;
pub mod resize_image;
#[cfg(feature = "remote")]
pub mod resize_remote;
pub mod restore_plan;
#[cfg(feature = "remote")]
pub mod restore_remote;
pub mod size_mode;
pub mod source_reader;
pub mod source_scan;
pub mod stage_names;
pub mod status;
pub mod swab_runner;
pub mod text_edit;
pub mod volume_label_runner;
pub mod worker;

/// A name from inside an archive or volume as one safe host path component (never `..` or a
/// path), or `fallback` for an empty name; shared by every temp writer (MCM-025).
pub fn host_component(name: &str, fallback: &str) -> String {
    match name.is_empty() {
        true => fallback.to_string(),
        false => fs_mac::resource_fork::sanitize_filename(name),
    }
}

/// Whether two paths name one file, spelled alike or resolved: a runner that truncates its output
/// first must refuse an output that is one of its inputs (MWR-001, MWR-003, MWR-005).
pub fn same_file(a: &std::path::Path, b: &std::path::Path) -> bool {
    a == b || matches!((a.canonicalize(), b.canonicalize()), (Ok(x), Ok(y)) if x == y)
}
