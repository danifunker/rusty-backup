//! Flat verbs — the stable top-level CLI surface.
//!
//! Each verb is a thin handler that parses its clap struct, validates
//! inputs, and dispatches into the engine layer (`src/fs/`, `src/backup/`,
//! `src/restore/`, `src/partition/`, `src/rbformats/`). The handler never
//! touches threads or status structs directly; long-running work goes
//! through `src/model/*_runner.rs` runners shared with the GUI.

pub mod archive;
pub mod backup;
pub mod batch;
pub mod batch_template;
pub mod binhex;
pub mod bless;
pub mod bless_pick;
pub mod build;
pub mod cbk;
pub mod chmeta;
pub mod chmod;
pub mod completions;
pub mod config;
pub mod convert;
pub mod convert_ntfs;
pub mod cp;
pub mod du;
pub mod edit;
pub mod expand;
pub mod export;
pub mod floppy;
pub mod fsck;
pub mod get;
pub mod grow;
pub mod icon_starts;
pub mod import;
pub mod inspect;
pub mod locate;
pub mod ls;
pub mod mac_scsi_bless;
pub mod make_bootable;
pub mod menu;
pub mod mkdir;
pub mod mv;
pub mod new;
pub mod new_bsd_alpha_hd;
pub mod new_mac_cdrom;
pub mod new_next_cdrom;
pub mod new_partitioned_hd;
pub mod new_sgi_cdrom;
pub mod new_sgi_hdd;
pub mod new_x68k_hdd;
#[cfg(feature = "optical")]
pub mod optical;
pub mod partmap;
pub mod put;
pub mod put_macbinary;
pub mod reformat;
pub mod repack;
pub mod resize;
pub mod resize_image;
pub mod restore;
pub mod rm;
#[cfg(feature = "remote")]
pub mod serve;
pub mod setrsrc;
#[cfg(feature = "remote")]
pub mod setup;
pub mod setvolname;
pub mod show;
pub mod shrink;
pub mod squashfs;
pub mod swab16;
pub mod tar;
pub mod terminal;
pub mod tree;
#[cfg(feature = "tui")]
pub mod tui_app;
pub mod untar;
pub mod update;
pub mod write;
pub mod xattr;

/// After a multi-item write fails: keep what landed by syncing then committing, or with nothing done, leave the image untouched (LFI-016).
pub(crate) fn keep_partial(
    err: anyhow::Error,
    done: u64,
    what: &str,
    sync: impl FnOnce() -> Result<(), String>,
    commit: impl FnOnce() -> anyhow::Result<()>,
) -> anyhow::Error {
    if done == 0 {
        return err;
    }
    if let Err(e) = sync() {
        return err.context(format!(
            "stopped after {done} {what}; saving them failed ({e}), so none were kept"
        ));
    }
    if let Err(e) = commit() {
        return err.context(format!(
            "stopped after {done} {what}; writing the image back failed ({e:#})"
        ));
    }
    err.context(format!("stopped after {done} {what}; those were kept"))
}
