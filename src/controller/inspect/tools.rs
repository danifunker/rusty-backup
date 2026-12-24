//! Disk and partition tools: Check / Repair, Make Bootable, the table editor, Expand Image,
//! Defragment, the word-order swap, Expand HFS's summary and CHD Info. Each slow step is a job.

use std::collections::HashMap;
use std::path::PathBuf;
use std::sync::Arc;

use super::{purpose, push_log, HostRequest, InspectController, LogSink, Source};
use crate::controller::build_disk::{FsChoice, NTFS_VERSIONS};
use crate::controller::log::LogLevel;
use crate::controller::{Choice, ChoiceSpec, ConfirmSpec, Effect};
use crate::fs::make_bootable::{
    Assessment, BootDiskKind, DriverSource, MakeBootableOptions, MakeBootableReport,
};
use crate::fs::{FsckResult, RepairReport};
use crate::model::format::{FsKind, NtfsVersion};
use crate::model::fsck_runner::{FsckRun, FsckSource, FsckTarget};
use crate::model::job::{Job, JobCtx, Snapshot};
use crate::model::partition_editor::PartitionEditor;
use crate::partition::{PartitionInfo, PartitionTable};
use disk_core::display::format_size;

/// A Make Bootable step: the assessment (for the image it read), or the write's report.
enum BootStep {
    Assessed(PathBuf, Result<Assessment, String>),
    Written(Result<MakeBootableReport, String>),
}

const MIB: u64 = 1024 * 1024;

/// A partition-table write: the engine's messages and its error text.
type TableApply = (Vec<String>, Result<(), String>);

#[derive(Default)]
pub(super) struct ToolState {
    fsck: Option<Job<FsckRun>>,
    fsck_result: Option<FsckResult>,
    repair_report: Option<RepairReport>,
    fsck_open: bool,
    show_debug: bool,
    /// What a Repair rewrites: the checked partition's (offset, type byte, type string).
    repair_target: Option<(u64, u8, Option<String>)>,
    /// The fsck job is a Repair (a write), not a check.
    repairing: bool,
    /// The source the fsck job reads, so a result for an earlier one is not shown (CIN-007).
    fsck_for: Option<PathBuf>,
    bootable: Option<Job<BootStep>>,
    /// The assessed image waiting for a boot-block donor.
    boot_pending: Option<PathBuf>,
    table_apply: Option<Job<TableApply>>,
    editor: PartitionEditor,
    editor_open: bool,
    /// Apply Changes' question on screen: a yes only counts for exactly what it named.
    table_asked: Option<String>,
    expand: Option<Job<u64>>,
    expand_chd: bool,
    repack: Option<Job<()>>,
    pending_repack: Option<(u64, u64, String)>,
    /// What `repack` is doing, for its last log line.
    repack_name: &'static str,
    /// The NTFS partition being asked about: its offset and size, and the versions offered.
    pending_ntfs: Option<(u64, u64, Vec<NtfsVersion>)>,
    swab: Option<Job<()>>,
    /// Convert ICON Disk: the copy being written for the other release.
    icon_rebase: Option<Job<Vec<crate::rbformats::icon_hd::Rebased>>>,
    hfs_summary: Option<Job<Result<crate::model::hfs_expand_runner::ExpandSource, String>>>,
    /// The partition Expand HFS reads, named for its dialog.
    hfs_place: Option<crate::model::hfs_expand_runner::PartitionPlace>,
    chd_info: Option<Job<Result<String, String>>>,
    chd_info_text: Option<String>,
    /// Disks a view's own resize window works on; no tool here touches one meanwhile (W32-003).
    held: Vec<String>,
}

impl ToolState {
    /// The source changed: results and questions about the old one go; running writes finish.
    pub fn reset(&mut self) {
        // A plain check of the old source is dropped (a remote or backup has no path to tell them
        // apart by); a Repair keeps running, as it owns its write (CIN-007).
        if !self.repairing {
            if let Some(job) = self.fsck.take() {
                job.cancel();
            }
        }
        self.fsck_result = None;
        self.repair_report = None;
        self.fsck_open = false;
        self.repair_target = None;
        self.pending_repack = None;
        self.pending_ntfs = None;
        self.boot_pending = None;
        self.table_asked = None;
        // Its rows describe the table read before: applied to another one they delete or resize
        // the wrong entries (W32-004).
        self.editor_open = false;
        self.editor = Default::default();
    }

    pub fn repacking(&self) -> bool {
        self.repack.is_some()
    }

    /// A tool is writing the disk: each write refused only a second run of its own kind (CIN-002).
    pub fn writing(&self) -> bool {
        self.repairing
            || self.bootable.is_some()
            || self.boot_pending.is_some()
            || self.table_apply.is_some()
            || self.expand.is_some()
            || self.repack.is_some()
            || self.swab.is_some()
            || self.icon_rebase.is_some()
    }

    /// A write job is running (`writing` without the donor question still being asked).
    fn job_writing(&self) -> bool {
        self.repairing
            || self.bootable.is_some()
            || self.table_apply.is_some()
            || self.expand.is_some()
            || self.repack.is_some()
            || self.swab.is_some()
            || self.icon_rebase.is_some()
    }

    pub fn running(&self) -> Option<&'static str> {
        if self.expand.is_some() && self.expand_chd {
            Some("Inspect: Expand CHD")
        } else if self.repack.is_some() {
            Some("Inspect: Repack")
        } else if self.swab.is_some() {
            Some("Inspect: Swab16")
        } else if self.icon_rebase.is_some() {
            Some("Inspect: Convert ICON Disk")
        } else if self.job_writing() {
            Some("Inspect: a disk tool")
        } else {
            None
        }
    }

    pub fn close_check(&mut self) {
        self.fsck_open = false;
    }

    pub fn show_debug(&mut self, on: bool) {
        self.show_debug = on;
    }

    pub fn close_chd_info(&mut self) {
        self.chd_info_text = None;
    }

    pub fn close_editor(&mut self) {
        self.editor_open = false;
        self.table_asked = None;
    }
}

/// The Check results window.
pub struct FsckView<'a> {
    pub result: &'a FsckResult,
    pub repair: Option<&'a RepairReport>,
    pub show_debug: bool,
}

/// The Check results window as plain data, for a view that names no engine type.
#[derive(Debug, Clone, PartialEq, Eq)]
pub struct CheckReport {
    pub check: crate::controller::browser::CheckSummary,
    pub repair: Option<crate::controller::browser::RepairSummary>,
    pub show_debug: bool,
}

impl CheckReport {
    /// The window's first line: clean, or how many errors.
    pub fn headline(&self) -> String {
        if self.check.clean {
            "Filesystem is clean.".to_string()
        } else {
            format!("{} error(s) found.", self.check.errors.len())
        }
    }

    /// The window's body under the statistics line, the debug warnings only when asked for.
    pub fn lines(&self) -> Vec<String> {
        let check = &self.check;
        let mut text = Vec::new();
        if !check.errors.is_empty() {
            text.push("Errors:".to_string());
            text.extend(check.errors.iter().cloned());
        }
        for (parent, entries) in &check.orphans {
            text.push(format!("Missing parent ID {parent}:"));
            text.extend(entries.iter().map(|e| format!("    {e}")));
        }
        let shown: Vec<&String> = check
            .warnings
            .iter()
            .filter(|(_, debug)| !debug || self.show_debug)
            .map(|(line, _)| line)
            .collect();
        if !shown.is_empty() {
            text.push("Warnings:".to_string());
            text.extend(shown.into_iter().cloned());
        }
        if let Some(repair) = &self.repair {
            text.push("Repair Report:".to_string());
            text.extend(repair.applied.iter().map(|f| format!("  {f}")));
            text.extend(repair.failed.iter().map(|f| format!("  {f}")));
        }
        text
    }

    /// Some warnings are debug-level, so the window offers "Show debug messages".
    pub fn has_debug(&self) -> bool {
        self.check.warnings.iter().any(|(_, debug)| *debug)
    }
}

/// What the Resize Partitions dialog starts from.
pub struct ResizePlan {
    pub table: PartitionTable,
    pub partitions: Vec<PartitionInfo>,
    pub min_sizes: HashMap<usize, u64>,
    pub alignment_sectors: u64,
    /// The container's real capacity, never less than the table describes.
    pub size_bytes: u64,
    pub is_device: bool,
    /// The device the plan was read from, so a refreshed list can tell it left.
    pub device: Option<crate::device::DeviceIdentity>,
    /// A plain image file can be grown; a device or CHD cannot.
    pub can_grow: bool,
    pub path: PathBuf,
}

use crate::controller::job_outcome as finished;

impl InspectController {
    // --- enablement ---------------------------------------------------------------------

    /// A local device or image with a real table: the editor, Add Partition and Resize work on it.
    pub fn can_edit_table(&self) -> bool {
        matches!(
            self.source,
            Some(Source::Device { .. }) | Some(Source::Image { .. })
        ) && !self.temp_backed()
            && self.found.clonezilla.is_none()
            && !matches!(self.found.table, None | Some(PartitionTable::None { .. }))
            && !self.export_running()
    }

    pub fn can_expand_image(&self) -> bool {
        self.is_image_file() && !self.export_running() && self.tools.expand.is_none()
    }

    /// Resize Image applies: a plain image file with a partition table, read as it is on disk,
    /// or a remote image whose daemon offers to resize it.
    pub fn can_resize_image(&self) -> bool {
        let local = self.can_expand_image()
            && (self.found.chd_path.is_none() || cfg!(feature = "chd"))
            && !self.temp_backed();
        let remote = self.remote_resizable() && !self.export_running();
        (local || remote) && self.found.table.is_some()
    }

    /// A remote image on a daemon that resizes images (writable, and new enough to offer it).
    fn remote_resizable(&self) -> bool {
        #[cfg(feature = "remote")]
        if let Some(Source::Remote { conn }) = &self.source {
            return conn.0.try_lock().is_ok_and(|c| c.can_resize());
        }
        false
    }

    pub fn expanding(&self) -> bool {
        self.tools.expand.is_some()
    }

    pub fn can_make_bootable(&self) -> bool {
        let mac = self.found.partitions.iter().any(|p| {
            crate::fs::is_classic_hfs(
                p.partition_type_byte,
                p.partition_type_string.as_deref(),
                p.type_name.as_str(),
            )
        });
        self.can_expand_image() && mac
    }

    /// The largest gap a new partition could take, never below the first partition (or LBA 2048).
    pub fn largest_gap(&mut self) -> Option<crate::partition::FreeRegion> {
        let disk_size = self.disk_size()?;
        let min_start = self
            .found
            .partitions
            .iter()
            .filter(|p| !p.is_extended_container)
            .map(|p| p.start_lba)
            .min()
            .unwrap_or(2048);
        crate::partition::largest_free_region(
            self.found.partitions.as_slice(),
            disk_size,
            min_start,
        )
    }

    /// Add Partition applies: the table is editable and its largest gap holds at least 1 MiB.
    pub fn can_add_partition(&mut self) -> bool {
        self.can_edit_table() && self.largest_gap().is_some_and(|g| g.size_bytes >= MIB)
    }

    /// What Add Partition would fill, or why it is off.
    pub fn add_partition_hint(&mut self) -> String {
        match self.largest_gap() {
            Some(gap) if gap.size_bytes >= MIB => format!(
                "Add a new partition into the {} gap at LBA {}",
                format_size(gap.size_bytes),
                gap.start_lba,
            ),
            _ => "No free space available".to_string(),
        }
    }

    /// The image Resize Alto Disk re-lays, or the error the shell logs.
    pub fn alto_resize_source(&self) -> Result<PathBuf, String> {
        self.image_path()
            .map(|p| p.to_path_buf())
            .ok_or_else(|| "Resize: no image file loaded".to_string())
    }

    /// The image file Convert takes over, when the source is one (not a device, backup or remote).
    pub fn convert_source(&self) -> Option<PathBuf> {
        self.image_path().map(|p| p.to_path_buf())
    }

    /// Expand HFS is reading its source volume; `HostRequest::ExpandHfs` follows.
    pub fn summarizing_hfs(&self) -> bool {
        self.tools.hfs_summary.is_some()
    }

    /// Running tools a shell shows in small windows.
    pub fn tool_jobs(&self) -> Vec<Snapshot> {
        let fsck = self.tools.fsck.as_ref().map(|j| j.snapshot());
        let table = self.tools.table_apply.as_ref().map(|j| j.snapshot());
        let boot = self.tools.bootable.as_ref().map(|j| j.snapshot());
        let expand = self.tools.expand.as_ref().map(|j| j.snapshot());
        let repack = self.tools.repack.as_ref().map(|j| j.snapshot());
        let chd = self.tools.chd_info.as_ref().map(|j| j.snapshot());
        let icon = self.tools.icon_rebase.as_ref().map(|j| j.snapshot());
        [fsck, table, boot, expand, repack, chd, icon]
            .into_iter()
            .flatten()
            .collect()
    }

    /// A tool or export is writing the disk or an output file; closing the app would cut it off.
    pub fn writing_now(&self) -> bool {
        // A Bless donor picker waiting for an answer has written nothing yet.
        self.tools.job_writing() || self.export_running()
    }

    pub fn swabbing(&self) -> bool {
        self.tools.swab.is_some()
    }

    /// An ICON disk whose start convention is known: Convert ICON Disk can move it to the
    /// other release (4.10 stores starts 1-based, 5.00 0-based).
    pub fn icon_disk_convertible(&self) -> bool {
        self.found.icon_start_base.is_some()
    }

    /// The ICON release this disk's partition starts are stored for, when it is an ICON disk.
    pub fn icon_disk_release(&self) -> Option<&'static str> {
        self.found.icon_start_base.map(|b| b.release())
    }

    /// Whether Convert ICON Disk can start now (not while it, or a write, runs).
    pub fn can_convert_icon_disk(&self) -> bool {
        self.icon_disk_convertible() && !self.tools.writing()
    }

    pub fn fsck_view(&self) -> Option<FsckView<'_>> {
        if !self.tools.fsck_open {
            return None;
        }
        Some(FsckView {
            result: self.tools.fsck_result.as_ref()?,
            repair: self.tools.repair_report.as_ref(),
            show_debug: self.tools.show_debug,
        })
    }

    /// The Check results window's content, while it is open.
    pub fn check_report(&self) -> Option<CheckReport> {
        let view = self.fsck_view()?;
        Some(CheckReport {
            check: crate::controller::browser::CheckSummary::of(view.result),
            repair: view
                .repair
                .map(crate::controller::browser::RepairSummary::of),
            show_debug: view.show_debug,
        })
    }

    pub fn chd_info_text(&self) -> Option<&str> {
        self.tools.chd_info_text.as_deref()
    }

    pub fn editor_open(&self) -> bool {
        self.tools.editor_open
    }

    pub(super) fn table_edit(&mut self, edit: crate::controller::partition_edit::TableEditAction) {
        crate::controller::partition_edit::apply_table_edit(
            &mut self.tools.editor,
            self.found.table.as_ref(),
            edit,
        );
    }

    /// The partition-table window's content, while it is open.
    pub fn table_editor(&self) -> Option<crate::controller::partition_edit::TableEditView> {
        self.tools.editor_open.then(|| {
            crate::controller::partition_edit::table_view(
                &self.tools.editor,
                self.found.partitions.as_slice(),
                self.found.table.as_ref(),
                self.backup_folder().is_none(),
            )
        })
    }

    // --- Check / Repair -----------------------------------------------------------------

    fn fsck_source(&self) -> Option<FsckSource> {
        #[cfg(feature = "remote")]
        if let Some(conn) = self.remote() {
            return Some(FsckSource::Remote(Arc::clone(&conn.0), conn.1.clone()));
        }
        self.disk_path().map(FsckSource::Path)
    }

    pub(super) fn check(&mut self, index: usize) {
        let Some(part) = self.found.partitions.iter().find(|p| p.index == index) else {
            return;
        };
        let target = (
            part.byte_offset(),
            Self::effective_type(part),
            part.partition_type_string.clone(),
        );
        if self.tools.fsck.is_some() {
            return;
        }
        // The shown result and the Repair target always describe one partition (CIN-001).
        self.tools.repair_target = Some(target.clone());
        self.tools.fsck_result = None;
        self.tools.repair_report = None;
        let Some(source) = self.fsck_source() else {
            self.error("No source available for filesystem check");
            return;
        };
        let (offset, ptype, type_string) = target;
        let target = FsckTarget {
            source,
            offset,
            ptype,
            type_string,
        };
        self.tools.fsck_for = self.disk_path();
        self.tools.fsck = Some(self.spawn("Checking the filesystem...", move |job| {
            job.set_can_cancel(false);
            Ok(FsckRun {
                repair: None,
                check: crate::model::fsck_runner::check_target(&target)
                    .map_err(|e| format!("{e:#}")),
            })
        }));
    }

    /// Hold the open disk for a window of the view's own that rewrites it (Resize Partitions,
    /// Resize Image) until [`Self::release_disks`].
    pub fn hold_disk(&mut self) {
        self.tools.held.extend(self.disk_key());
    }

    /// The open disk's name among those held: its path, or a remote image's on its connection.
    fn disk_key(&self) -> Option<String> {
        #[cfg(feature = "remote")]
        if let Some(Source::Remote { conn }) = &self.source {
            return Some(format!("{:p} {}", Arc::as_ptr(&conn.0), conn.1));
        }
        self.disk_path().map(|p| p.display().to_string())
    }

    pub fn release_disks(&mut self) {
        self.tools.held.clear();
    }

    /// Why nothing here may write the open disk right now.
    fn disk_taken(&self) -> Option<&'static str> {
        if self.tools.writing() {
            return Some("Another tool is writing to this disk; wait for it to finish.");
        }
        self.disk_changing()
    }

    /// Why the open disk can't be read for browsing: something rewrites it, or is about to.
    pub(super) fn disk_changing(&self) -> Option<&'static str> {
        // A swap or an ICON conversion only reads this disk; its output is another file.
        if self.tools.job_writing() && self.tools.swab.is_none() && self.tools.icon_rebase.is_none()
        {
            return Some("Another tool is writing to this disk; wait for it to finish.");
        }
        let key = self.disk_key()?;
        self.tools
            .held
            .contains(&key)
            .then_some("A resize window is open for this disk; close it first.")
    }

    /// Before an in-place write: no other tool writing, and the browse view closed so its cached
    /// metadata can't write stale edits after; staged edits there must go first (CIN-002/004/005).
    fn ready_to_write(&mut self) -> bool {
        if self.temp_backed() {
            self.error("This image is a temporary copy unpacked from an archive, so a change to it would be lost. Extract it to a file and open that.");
            return false;
        }
        if let Some(why) = self.disk_taken() {
            self.error(why);
            return false;
        }
        if self.browse_dirty {
            self.error("Apply or discard the staged edits in the browse view first.");
            return false;
        }
        if self.browsing().is_some() {
            self.requests.push(HostRequest::CloseBrowse);
        }
        true
    }

    pub(super) fn ask_repair(&mut self) -> Vec<Effect> {
        let count = self
            .tools
            .fsck_result
            .as_ref()
            .map(|r| r.errors.iter().filter(|e| e.repairable).count())
            .unwrap_or(0);
        // A repaired WOZ / D88 / DIM is re-encoded from its sectors, like a save (MCM-003).
        let loss = self
            .image_path()
            .and_then(crate::model::container_edit::reencode_loss)
            .map(|l| format!("\n\n{l}"))
            .unwrap_or_default();
        vec![Effect::Confirm(ConfirmSpec {
            purpose: purpose::REPAIR,
            title: "Repair Filesystem?".into(),
            message: format!(
                "This will attempt to fix {count} repairable error(s). Unrepairable issues \
                 (B-tree structural damage) will be skipped.{loss}\n\nContinue?"
            ),
            confirm_label: "OK".into(),
            destructive: true,
        })]
    }

    pub(super) fn repair(&mut self) {
        let Some((offset, ptype, type_string)) = self.tools.repair_target.clone() else {
            self.error("No repair context available");
            return;
        };
        if self.tools.fsck.is_some() {
            return;
        }
        let Some(source) = self.fsck_source() else {
            self.error("No source available for repair");
            return;
        };
        let target = FsckTarget {
            source,
            offset,
            ptype,
            type_string,
        };
        if !self.ready_to_write() {
            return;
        }
        self.tools.repairing = true;
        self.tools.fsck_for = self.disk_path();
        self.tools.fsck = Some(self.spawn("Repairing the filesystem...", move |job| {
            job.set_can_cancel(false);
            crate::model::fsck_runner::repair_and_recheck(&target)
        }));
    }

    fn fsck_done(&mut self, run: Result<FsckRun, String>) {
        let run = match run {
            Ok(run) => run,
            Err(e) => {
                self.error(e);
                return;
            }
        };
        if let Some(report) = run.repair {
            self.info(format!(
                "Repair complete: {} fix(es) applied, {} failed",
                report.fixes_applied.len(),
                report.fixes_failed.len(),
            ));
            self.tools.repair_report = Some(report);
        }
        match run.check {
            Ok(Some(result)) => {
                if result.is_clean() {
                    self.info(format!(
                        "Filesystem check: clean ({} files, {} dirs)",
                        result.stats.files_checked, result.stats.directories_checked,
                    ));
                } else {
                    let warns = result.warnings.iter().filter(|w| !w.debug).count();
                    self.warn(format!(
                        "Filesystem check: {} error(s), {} warning(s)",
                        result.errors.len(),
                        warns,
                    ));
                }
                self.tools.fsck_result = Some(result);
                self.tools.fsck_open = true;
            }
            Ok(None) => self.info("Filesystem check not supported for this filesystem type"),
            Err(e) => self.error(e),
        }
    }

    // --- Make Bootable ------------------------------------------------------------------

    pub(super) fn make_bootable(&mut self) {
        let Some(path) = self.image_path().map(|p| p.to_path_buf()) else {
            return;
        };
        if self.tools.bootable.is_some() {
            return;
        }
        if !self.ready_to_write() {
            return;
        }
        self.tools.bootable = Some(self.spawn(
            "Checking what the disk needs to boot...",
            move |job| {
                job.set_can_cancel(false);
                let assessed = crate::fs::make_bootable::assess_bootability(path.as_path())
                    .map_err(|e| e.to_string());
                Ok(BootStep::Assessed(path, assessed))
            },
        ));
    }

    fn boot_step(&mut self, step: Result<BootStep, String>) -> Vec<Effect> {
        match step {
            Err(e) | Ok(BootStep::Written(Err(e))) => {
                self.error(format!("Make Bootable failed: {e}"))
            }
            Ok(BootStep::Assessed(_, Err(e))) => self.error(format!("Make Bootable: {e}")),
            // An assess of the previous image must not open a picker or write it (CIN-011).
            Ok(BootStep::Assessed(path, Ok(_))) if self.image_path() != Some(path.as_path()) => {
                self.info("Make Bootable: the image changed; nothing was written.")
            }
            Ok(BootStep::Assessed(path, Ok(a))) => {
                let kind = match a.kind {
                    BootDiskKind::FlatHfs => "flat HFS image (kept flat)",
                    BootDiskKind::ApmHfs => "full APM disk",
                };
                self.info(format!(
                    "Make Bootable: detected {kind} - boot blocks {}, System Folder {}",
                    if a.has_boot_blocks {
                        "present"
                    } else {
                        "absent"
                    },
                    match &a.blessed_folder {
                        Some(n) => format!("blessed ({n})"),
                        None => "not blessed".to_string(),
                    }
                ));
                if a.is_bootable() {
                    self.info("Make Bootable: disk is already bootable; nothing to do.");
                } else if a.has_boot_blocks {
                    self.write_bootable(path, None);
                } else {
                    // Boot blocks cannot be synthesised; they come from a donor disk.
                    self.tools.boot_pending = Some(path);
                    return vec![Effect::PickFile(crate::controller::PickSpec {
                        purpose: purpose::BOOT_DONOR,
                        title: "Boot blocks needed - pick a bootable donor disk".into(),
                        filters: vec![(
                            "Disk images".into(),
                            ["dsk", "hfv", "img", "hda", "raw"]
                                .iter()
                                .map(|s| s.to_string())
                                .collect(),
                        )],
                        save: false,
                        file_name: String::new(),
                    })];
                }
            }
            Ok(BootStep::Written(Ok(report))) => {
                for s in &report.applied {
                    self.info(format!("Make Bootable: {s}"));
                }
                for s in &report.skipped {
                    self.info(format!("Make Bootable: skip - {s}"));
                }
                for s in &report.still_missing {
                    self.warn(format!("Make Bootable: MISSING - {s}"));
                }
                if report.now_bootable {
                    self.info("Make Bootable: disk is now bootable.");
                } else {
                    self.warn("Make Bootable: disk is not yet bootable (see MISSING above).");
                }
                self.reinspect();
            }
        }
        Vec::new()
    }

    pub(super) fn boot_donor_picked(&mut self, donor: Option<PathBuf>) {
        let Some(path) = self.tools.boot_pending.take() else {
            return;
        };
        match donor {
            Some(d) => self.write_bootable(path, Some(d)),
            None => self.info("Make Bootable: cancelled (boot blocks need a donor disk)."),
        }
    }

    fn write_bootable(&mut self, path: PathBuf, donor: Option<PathBuf>) {
        // The write itself is gated too: the assess may have waited on a donor meanwhile.
        if !self.ready_to_write() {
            return;
        }
        let opts = MakeBootableOptions {
            donor,
            driver: DriverSource::Builtin,
            bless_path: None,
            dry_run: false,
        };
        self.tools.bootable = Some(self.spawn("Making the disk bootable...", move |job| {
            job.set_can_cancel(false);
            Ok(BootStep::Written(
                crate::fs::make_bootable::make_bootable(path.as_path(), &opts)
                    .map_err(|e| e.to_string()),
            ))
        }));
    }

    // --- the partition-table editor -----------------------------------------------------

    pub(super) fn edit_table(&mut self) {
        let disk_size = self.disk_size();
        self.tools.editor.seed_from_with_minimums(
            self.found.partitions.as_slice(),
            &self.found.min_sizes,
            disk_size,
        );
        self.tools.editor_open = true;
    }

    /// The editor, pre-filled to add one partition filling the largest gap.
    pub(super) fn add_partition(&mut self) {
        if !self.can_add_partition() {
            return;
        }
        let Some(gap) = self.largest_gap() else {
            return;
        };
        self.edit_table();
        let default_type = match self.found.table.as_ref() {
            Some(PartitionTable::Sgi(_)) => "XFS",
            Some(PartitionTable::Apm(_)) => "Apple_HFS",
            Some(PartitionTable::Gpt { .. }) => "0FC63DAF-8483-4772-8E79-3D69D8477DE4",
            _ => "83",
        };
        let ed = &mut self.tools.editor;
        ed.add_start_lba = gap.start_lba.to_string();
        ed.add_size_mb = format!("{}", (gap.size_bytes / (1024 * 1024)).max(1));
        ed.add_type = default_type.to_string();
        ed.add_bootable = false;
    }

    /// The disk or image Apply Changes writes, as its question names it.
    pub fn table_write_target(&self) -> Option<String> {
        if let Some(Source::Device { identity, .. }) = &self.source {
            return Some(format!(
                "{} ({}, {})",
                identity.path.display(),
                identity.media_name,
                format_size(identity.size_bytes)
            ));
        }
        self.disk_path().map(|p| p.display().to_string())
    }

    /// Validate the editor; the question Apply Changes asks, when there is something to write.
    fn table_question(&mut self) -> Option<String> {
        let table = self.found.table.clone()?;
        let target = self.table_write_target()?;
        self.tools.editor.build_and_validate(&table);
        let editor = &self.tools.editor;
        if !editor.errors.is_empty() || editor.edits.is_empty() {
            return None;
        }
        let mut msg = format!(
            "Write {} partition table edit(s) to {target}?\n",
            editor.edits.len()
        );
        for edit in &editor.edits {
            msg.push_str(&format!("\n  {}", describe_edit(edit)));
        }
        msg.push_str("\n\nOnly the table changes: no data is moved or formatted.");
        Some(msg)
    }

    /// Apply Changes: validate, then ask before the table is written.
    pub(super) fn ask_apply_table(&mut self) -> Vec<Effect> {
        if self.found.table.is_none() {
            self.error("No partition table loaded");
            return Vec::new();
        }
        if self.tools.table_apply.is_some() || self.backup_folder().is_some() {
            return Vec::new();
        }
        let Some(message) = self.table_question() else {
            return Vec::new();
        };
        self.tools.table_asked = Some(message.clone());
        vec![Effect::Confirm(ConfirmSpec {
            purpose: purpose::APPLY_TABLE,
            title: "Apply Partition Table Changes".into(),
            message,
            confirm_label: "Write Table".into(),
            destructive: true,
        })]
    }

    /// The answer to Apply Changes; a yes for a question no longer on screen writes nothing.
    pub(super) fn apply_table_answered(&mut self, yes: bool) {
        let Some(asked) = self.tools.table_asked.take() else {
            return;
        };
        if !yes {
            return;
        }
        if self.table_question().as_deref() != Some(asked.as_str()) {
            self.warn("The table edits changed while the question was open; nothing was written.");
            return;
        }
        self.apply_table_edits();
    }

    fn apply_table_edits(&mut self) {
        let Some(table) = self.found.table.clone() else {
            self.error("No partition table loaded");
            return;
        };
        let Some(path) = self.disk_path() else {
            self.error("No source path for editing");
            return;
        };
        if self.tools.table_apply.is_some() || self.backup_folder().is_some() {
            return;
        }
        self.tools.editor.build_and_validate(&table);
        if !self.tools.editor.errors.is_empty() || self.tools.editor.edits.is_empty() {
            return;
        }
        let edits = self.tools.editor.edits.clone();
        let disk_size = self.tools.editor.disk_size;
        let is_device = self.device_path().is_some();
        self.info(format!(
            "Applying {} partition table edit(s) to {}...",
            edits.len(),
            path.display()
        ));
        if !self.ready_to_write() {
            return;
        }
        self.tools.table_apply = Some(self.spawn("Writing the partition table...", move |job| {
            job.set_can_cancel(false);
            Ok(crate::model::partition_editor::apply_to_source(
                path.as_path(),
                is_device,
                &table,
                edits.as_slice(),
                disk_size,
            ))
        }));
    }

    fn table_applied(&mut self, out: Result<TableApply, String>) {
        let result = match out {
            Ok((messages, result)) => {
                for msg in messages {
                    self.info(msg);
                }
                result
            }
            Err(e) => Err(e),
        };
        match result {
            Ok(()) => {
                self.info("Partition table updated successfully.");
                // Closes the editor too: its rows would offer the same edits against the new table.
                self.reinspect();
            }
            Err(e) => {
                self.error(format!("Failed to apply edits: {e}"));
                self.tools.editor.status = Some(format!("Error: {e}"));
            }
        }
    }

    /// Resize Partitions' plan, past the same gate the other in-place tools have: not over staged
    /// browse edits, and the browse view closed (GUA-004). `None` says why in the error.
    pub fn begin_resize(&mut self) -> Option<ResizePlan> {
        if !self.ready_to_write() {
            return None;
        }
        self.resize_plan()
    }

    pub fn resize_plan(&self) -> Option<ResizePlan> {
        let table = self.found.table.clone()?;
        let path = self.disk_path()?;
        let is_device = self.device_path().is_some();
        let partition_end = self
            .found
            .partitions
            .iter()
            .map(|p| p.byte_offset() + p.size_bytes)
            .max()
            .unwrap_or(0);
        // The container's capacity, not the last partition's end, so slack can be grown into.
        let size = if is_device {
            self.device_size().unwrap_or(partition_end)
        } else {
            std::fs::metadata(path.as_path())
                .map(|m| m.len())
                .unwrap_or(partition_end)
        }
        .max(partition_end);
        Some(ResizePlan {
            table,
            partitions: self.found.partitions.clone(),
            min_sizes: self.found.min_sizes.clone(),
            alignment_sectors: self
                .found
                .alignment
                .as_ref()
                .map(|a| a.alignment_sectors)
                .unwrap_or(0),
            size_bytes: size,
            is_device,
            device: match &self.source {
                Some(Source::Device { identity, .. }) => Some(identity.clone()),
                _ => None,
            },
            can_grow: !is_device && self.found.chd_path.is_none(),
            path,
        })
    }

    /// Resize Image for a remote image: Inspect's reading of it, run by its daemon.
    #[cfg(feature = "remote")]
    fn remote_resize_source(
        &mut self,
        conn: crate::model::inspect_runner::RemoteImage,
    ) -> Result<crate::controller::resize_image::ResizeImageSource, String> {
        if !crate::model::worker::lock_status(&*conn.0).can_resize() {
            return Err(
                "This daemon cannot resize images: it is read-only, or its rb-cli is \
                        older than this one. Update rb-cli there and run serve without \
                        --read-only."
                    .to_string(),
            );
        }
        let table = self
            .found
            .table
            .clone()
            .ok_or_else(|| "This image has no partition table to resize.".to_string())?;
        let partition_end = self.found.partitions.iter();
        let partition_end = partition_end
            .map(|p| p.byte_offset() + p.size_bytes)
            .max()
            .unwrap_or(0);
        let size = self.disk_size().unwrap_or(partition_end).max(partition_end);
        let plan = ResizePlan {
            table,
            partitions: self.found.partitions.clone(),
            min_sizes: self.found.min_sizes.clone(),
            alignment_sectors: self
                .found
                .alignment
                .as_ref()
                .map_or(0, |a| a.alignment_sectors),
            size_bytes: size,
            is_device: false,
            device: None,
            can_grow: true,
            path: PathBuf::from(conn.1.as_str()),
        };
        let places = plan.partitions.iter();
        let places = places
            .filter_map(|p| self.partition_place(p.index).map(|pl| (p.index, pl)))
            .collect();
        Ok(crate::controller::resize_image::ResizeImageSource {
            plan,
            places,
            backend: crate::model::resize_image::Backend::Remote(conn),
        })
    }

    /// What Resize Image starts from, or why this source cannot be resized as an image file.
    pub fn resize_image_source(
        &mut self,
    ) -> Result<crate::controller::resize_image::ResizeImageSource, String> {
        if let Some(why) = self.disk_taken() {
            return Err(why.to_string());
        }
        if self.browse_dirty {
            return Err("Apply or discard the staged edits in the browse view first.".to_string());
        }
        if self.browsing().is_some() {
            self.requests.push(HostRequest::CloseBrowse);
        }
        #[cfg(feature = "remote")]
        if let Some(Source::Remote { conn }) = &self.source {
            return self.remote_resize_source(conn.clone());
        }
        if self.temp_backed() {
            return Err(
                "This image is unpacked from a container; convert it to a raw image first."
                    .to_string(),
            );
        }
        if !self.is_image_file() {
            return Err("Resize Image works on a disk image file.".to_string());
        }
        if self.found.chd_path.is_some() && !cfg!(feature = "chd") {
            return Err("This build has no CHD support.".to_string());
        }
        let plan = self
            .resize_plan()
            .ok_or_else(|| "This image has no partition table to resize.".to_string())?;
        let places = plan
            .partitions
            .iter()
            .filter_map(|p| self.partition_place(p.index).map(|pl| (p.index, pl)))
            .collect();
        Ok(crate::controller::resize_image::ResizeImageSource {
            plan,
            places,
            backend: crate::model::resize_image::Backend::Local,
        })
    }

    /// The device size the shell knows for the open device.
    pub fn device_size(&self) -> Option<u64> {
        match &self.source {
            Some(Source::Device { identity, .. }) => Some(identity.size_bytes),
            _ => None,
        }
    }

    /// What the Physical Disk Export window writes; the disk writer measures its decoded size.
    pub fn physical_source(&self) -> Option<crate::controller::disk_write::WriteOpen> {
        let path = self.image_path()?.to_path_buf();
        let (fs_hint, has_partition_table, superfloppy) = match &self.found.table {
            Some(PartitionTable::None { fs_hint, .. }) => (fs_hint.clone(), false, true),
            Some(_) => ("partitioned".to_string(), true, false),
            None => ("Unknown".to_string(), false, false),
        };
        Some(crate::controller::disk_write::WriteOpen {
            path,
            size_bytes: None,
            fs_hint,
            has_partition_table,
            superfloppy,
            synthesize: !has_partition_table,
        })
    }

    // --- Expand Image -------------------------------------------------------------------

    pub(super) fn expand_image(&mut self, add_bytes: u64) {
        let Some(path) = self.image_path().map(|p| p.to_path_buf()) else {
            self.error("Expand Image: no image file loaded");
            return;
        };
        if add_bytes == 0 || self.tools.expand.is_some() {
            return;
        }
        let is_chd = self.found.chd_path.is_some();
        self.info(format!(
            "Expanding image '{}' by {}...",
            path.display(),
            format_size(add_bytes),
        ));
        let sink = Arc::clone(&self.log);
        self.tools.expand_chd = is_chd;
        if !self.ready_to_write() {
            return;
        }
        self.tools.expand = Some(self.spawn("Expanding the image...", move |job| {
            job.set_can_cancel(false);
            if is_chd {
                expand_chd_in_job(path, add_bytes, &sink, job)
            } else {
                let mut log = |m: &str| push_log(&sink, LogLevel::Info, m);
                Ok(crate::partition::resize::expand_image_file(
                    path.as_path(),
                    add_bytes,
                    &mut log,
                )?)
            }
        }));
    }

    fn expanded(&mut self, out: Result<u64, String>) {
        let chd = self.tools.expand_chd;
        let grown = out.as_ref().ok().copied().filter(|&n| n > 0);
        match out {
            Ok(_) if chd => self.info("CHD expansion complete. Click Re-inspect to refresh."),
            Ok(total) => self.info(format!(
                "Image expanded to {}. Click Re-inspect to refresh.",
                format_size(total),
            )),
            Err(e) if chd => self.error(format!("Expand Image (CHD) failed: {e}")),
            Err(e) => self.error(format!("Expand Image failed: {e}")),
        }
        self.found.disk_size = grown.map(Some);
    }

    // --- NTFS version -------------------------------------------------------------------

    pub(super) fn ask_ntfs_version(&mut self, index: usize) -> Vec<Effect> {
        let Some(part) = self.found.partitions.iter().find(|p| p.index == index) else {
            return Vec::new();
        };
        if !self.row_actions(part).ntfs_version {
            return Vec::new();
        }
        let (offset, size) = (part.byte_offset(), part.size_bytes);
        let path = self.image_path().map(|p| p.to_path_buf());
        let now = path.and_then(|p| crate::model::ntfs_version::version_at(&p, offset));
        let others: Vec<NtfsVersion> = NTFS_VERSIONS
            .iter()
            .map(|(v, _)| *v)
            .filter(|v| Some(*v) != now)
            .collect();
        // Cancel comes first: a shell's Enter takes the first answer.
        let mut choices = vec![Choice {
            label: "Cancel".into(),
            key: 'c',
        }];
        choices.extend(others.iter().map(|&v| Choice {
            label: ntfs_label(v),
            key: match v {
                NtfsVersion::V1_2 => 'n',
                NtfsVersion::V3_0 => '2',
                NtfsVersion::V3_1Xp => 'x',
                NtfsVersion::V3_1 => '7',
            },
        }));
        let now = now.map_or(String::new(), |v| {
            format!("This volume is {}.\n\n", ntfs_label(v))
        });
        self.tools.pending_ntfs = Some((offset, size, others));
        vec![Effect::Choose(ChoiceSpec {
            purpose: purpose::NTFS_VERSION,
            title: "Convert NTFS volume".into(),
            message: format!(
                "{now}Which version should it be? The partition is changed in place: back up \
                 the image first."
            ),
            dismiss: 0,
            choices,
        })]
    }

    pub(super) fn ntfs_version_chosen(&mut self, choice: usize) {
        let Some((offset, size, others)) = self.tools.pending_ntfs.take() else {
            return;
        };
        let Some(&to) = choice.checked_sub(1).and_then(|i| others.get(i)) else {
            return;
        };
        let Some(path) = self.image_path().map(|p| p.to_path_buf()) else {
            self.error("No image file loaded to convert.");
            return;
        };
        // The browse view's handles go first so the conversion can rewrite the volume.
        if !self.ready_to_write() {
            return;
        }
        self.info(format!("Converting the volume to {}...", ntfs_label(to)));
        let sink = Arc::clone(&self.log);
        self.tools.repack_name = "NTFS conversion";
        self.tools.repack = Some(self.spawn("Converting NTFS...", move |job| {
            job.set_can_cancel(false);
            let mut log = |line: &str| drain(&sink, &mut vec![line.to_string()]);
            let said = crate::model::ntfs_version::convert_image(
                &path,
                offset,
                size,
                to,
                &mut log,
                &mut |done, total| job.set_bytes(done, total),
            )?;
            log(&said);
            Ok(())
        }));
    }

    // --- Defragment (Human68k) ----------------------------------------------------------

    pub(super) fn ask_defragment(&mut self, index: usize) -> Vec<Effect> {
        let Some(part) = self.found.partitions.iter().find(|p| p.index == index) else {
            return Vec::new();
        };
        if !self.row_actions(part).defragment {
            return Vec::new();
        }
        let label = part.type_name.clone();
        self.tools.pending_repack = Some((part.byte_offset(), part.size_bytes, label.clone()));
        vec![Effect::Confirm(ConfirmSpec {
            purpose: purpose::DEFRAGMENT,
            title: "Defragment Human68k partition".into(),
            message: format!(
                "Defragment \"{label}\"?\n\nRepacks the volume so files are stored contiguously, \
                 reclaiming holes left by deleted files.\n\nThe partition is rewritten in place. \
                 Back up the image first."
            ),
            confirm_label: "Defragment".into(),
            destructive: true,
        })]
    }

    pub(super) fn defragment_answered(&mut self, yes: bool) {
        let Some((offset, size, _)) = self.tools.pending_repack.take() else {
            return;
        };
        if !yes {
            return;
        }
        let Some(path) = self.image_path().map(|p| p.to_path_buf()) else {
            self.error("No image file loaded to defragment.");
            return;
        };
        // The browse view's handles go first so the repack can rewrite the file.
        if !self.ready_to_write() {
            return;
        }
        self.info("Starting Human68k defragment (repack)...");
        let sink = Arc::clone(&self.log);
        self.tools.repack_name = "Defragment";
        self.tools.repack = Some(self.spawn("Defragmenting...", move |job| {
            job.set_can_cancel(false);
            let status = crate::model::repack_runner::spawn(path, offset, size);
            let mut err = None;
            crate::model::worker::wait_spawned(job, &status, |s, ctx| {
                drain(&sink, &mut s.log_messages);
                ctx.set_bytes(s.current_bytes, s.total_bytes);
                if s.finished {
                    err = s.error.take();
                }
                s.finished
            });
            match err {
                Some(e) => Err(anyhow::anyhow!(e)),
                None => Ok(()),
            }
        }));
    }

    // --- ICON partition-start convention -------------------------------------------------

    /// The release a converted copy targets: the one this disk's starts are not stored for.
    fn icon_convert_target(&self) -> Option<crate::rbformats::icon_hd::StartBase> {
        self.found.icon_start_base.map(|b| b.other())
    }

    pub(super) fn ask_icon_starts(&mut self) -> Vec<Effect> {
        let (Some(path), Some(to)) = (self.image_path(), self.icon_convert_target()) else {
            self.error("Convert ICON Disk needs an ICON hard-disk image with a QNX 2 partition.");
            return Vec::new();
        };
        let tag = to.release().replace('.', "");
        let name = path
            .file_stem()
            .map(|s| format!("{}-r{tag}.img", s.to_string_lossy()))
            .unwrap_or_else(|| format!("icon-r{tag}.img"));
        let title = format!(
            "Save a copy for ICON release {} ({} partition starts)",
            to.release(),
            to.label()
        );
        let mut spec = Self::picker(purpose::ICON_CONVERT_DEST, &title, true, name);
        spec.filters = vec![(
            "Disk image".into(),
            vec!["img".into(), "raw".into(), "hd".into(), "bin".into()],
        )];
        vec![Effect::PickFile(spec)]
    }

    pub(super) fn icon_starts_picked(&mut self, dest: Option<PathBuf>) {
        let (Some(dest), Some(path)) = (dest, self.image_path().map(|p| p.to_path_buf())) else {
            return;
        };
        let Some(to) = self.icon_convert_target() else {
            return;
        };
        if crate::model::same_file(&dest, &path) {
            self.error("Pick a different destination; the source image is never rewritten.");
            return;
        }
        if self.tools.writing() {
            self.error("Another tool is writing to this disk; wait for it to finish.");
            return;
        }
        self.info(format!(
            "Writing {}: the disk for ICON release {} ({} partition starts)...",
            dest.display(),
            to.release(),
            to.label()
        ));
        self.tools.icon_rebase = Some(self.spawn("Converting the ICON disk...", move |job| {
            let done = crate::rbformats::icon_hd::rebase_starts(&path, &dest, to, |n, total| {
                job.set_bytes(n, total);
                !job.is_cancelled()
            })?;
            Ok(done)
        }));
    }

    // --- word-order swap ----------------------------------------------------------------

    pub(super) fn ask_swab(&mut self) -> Vec<Effect> {
        let Some(path) = self.image_path() else {
            self.error("Word-order swap needs a loaded image file (not a device).");
            return Vec::new();
        };
        let name = path
            .file_stem()
            .map(|s| format!("{}-swab16.img", s.to_string_lossy()))
            .unwrap_or_else(|| "swab16.img".to_string());
        let mut spec = Self::picker(
            purpose::SWAB_DEST,
            "Save the word-swapped image",
            true,
            name,
        );
        spec.filters = vec![(
            "Disk image".into(),
            vec!["img".into(), "raw".into(), "hd".into()],
        )];
        vec![Effect::PickFile(spec)]
    }

    pub(super) fn swab_picked(&mut self, dest: Option<PathBuf>) {
        let (Some(dest), Some(path)) = (dest, self.image_path().map(|p| p.to_path_buf())) else {
            return;
        };
        if dest == path {
            self.error("Pick a different destination; `rb-cli swab16 --in-place` rewrites a file.");
            return;
        }
        if self.tools.swab.is_some() {
            return;
        }
        let sink = Arc::clone(&self.log);
        // A separate output: only another write is in the way, not an open browse.
        if self.tools.writing() {
            self.error("Another tool is writing to this disk; wait for it to finish.");
            return;
        }
        self.tools.swab = Some(self.spawn("Swapping word order...", move |job| {
            job.set_can_cancel(false);
            let status = crate::model::swab_runner::spawn(path, Some(dest));
            let mut err = None;
            crate::model::worker::wait_spawned(job, &status, |s, ctx| {
                drain(&sink, &mut s.log_messages);
                ctx.set_bytes(s.current_bytes, s.total_bytes);
                if s.finished {
                    err = s.error.take();
                }
                s.finished
            });
            match err {
                Some(e) => Err(anyhow::anyhow!(e)),
                None => Ok(()),
            }
        }));
    }

    // --- Expand HFS and CHD Info --------------------------------------------------------

    pub(super) fn expand_hfs(&mut self, index: usize) {
        let Some(part) = self.found.partitions.iter().find(|p| p.index == index) else {
            return;
        };
        let (offset, size) = (part.byte_offset(), part.size_bytes);
        let Some(path) = self.disk_path() else {
            self.error("No source available for HFS expand");
            return;
        };
        if self.tools.hfs_summary.is_some() {
            return;
        }
        self.tools.hfs_place = self.partition_place(index);
        self.tools.hfs_summary = Some(self.spawn("Reading the HFS volume...", move |_| {
            Ok(
                crate::model::hfs_expand_runner::summarize_source(path.as_path(), offset, size)
                    .map_err(|e| e.to_string()),
            )
        }));
    }

    pub(super) fn chd_info(&mut self) {
        let Some(path) = self.found.chd_path.clone() else {
            return;
        };
        if self.tools.chd_info.is_some() {
            return;
        }
        self.tools.chd_info = Some(self.spawn("Reading the CHD header...", move |job| {
            job.set_can_cancel(false);
            Ok(crate::rbformats::chd::format_chd_info(path.as_path()).map_err(|e| format!("{e}")))
        }));
    }

    // --- polling ------------------------------------------------------------------------

    pub(super) fn poll_tools(&mut self) -> Vec<Effect> {
        let mut fx = Vec::new();
        if let Some(done) = self.tools.fsck.as_ref().and_then(finished) {
            self.tools.fsck = None;
            self.tools.repairing = false;
            match self.tools.fsck_for.take() == self.disk_path() {
                true => self.fsck_done(done),
                false => {
                    self.info("A check of the previous source finished; its result is not shown.")
                }
            }
        }
        if let Some(done) = self.tools.bootable.as_ref().and_then(finished) {
            self.tools.bootable = None;
            fx.extend(self.boot_step(done));
        }
        if let Some(done) = self.tools.table_apply.as_ref().and_then(finished) {
            self.tools.table_apply = None;
            self.table_applied(done);
        }
        if let Some(done) = self.tools.expand.as_ref().and_then(finished) {
            self.tools.expand = None;
            self.expanded(done);
        }
        if let Some(done) = self.tools.repack.as_ref().and_then(finished) {
            self.tools.repack = None;
            match done {
                Ok(()) => {
                    self.info(format!("{} complete.", self.tools.repack_name));
                    // The layout inside the partition changed.
                    self.reinspect();
                }
                Err(e) => self.error(format!("{} failed: {e:#}", self.tools.repack_name)),
            }
        }
        if let Some(done) = self.tools.icon_rebase.as_ref().and_then(finished) {
            self.tools.icon_rebase = None;
            match done {
                Ok(rebased) => {
                    for r in rebased {
                        self.info(format!(
                            "Partition {}: start {} -> {}",
                            r.slot + 1,
                            r.from,
                            r.to
                        ));
                    }
                    self.info("ICON disk converted.");
                }
                Err(e) => self.error(format!("Convert ICON Disk failed: {e}")),
            }
        }
        if let Some(done) = self.tools.swab.as_ref().and_then(finished) {
            self.tools.swab = None;
            match done {
                Ok(()) => self.info("Word-order swap complete."),
                Err(e) => self.error(format!("Word-order swap failed: {e}")),
            }
        }
        if let Some(done) = self.tools.hfs_summary.as_ref().and_then(finished) {
            self.tools.hfs_summary = None;
            match done.and_then(|r| r) {
                Ok(mut source) => {
                    source.place = self.tools.hfs_place.take();
                    self.requests.push(HostRequest::ExpandHfs(Box::new(source)));
                }
                Err(e) => self.error(format!("Cannot read source HFS volume: {e}")),
            }
        }
        if let Some(done) = self.tools.chd_info.as_ref().and_then(finished) {
            self.tools.chd_info = None;
            match done.and_then(|r| r) {
                Ok(text) => self.tools.chd_info_text = Some(text),
                Err(e) => self.error(format!("CHD Info failed: {e}")),
            }
        }
        fx
    }
}

/// One edit as Apply Changes' question lists it.
fn describe_edit(edit: &crate::partition::editor::PartitionTableEdit) -> String {
    use crate::partition::editor::PartitionTableEdit as E;
    match edit {
        E::ResizeEntry {
            index,
            new_size_bytes,
        } => format!("Partition {index}: size {}", format_size(*new_size_bytes)),
        E::MoveEntry {
            index,
            new_start_lba,
        } => format!("Partition {index}: start at LBA {new_start_lba}"),
        E::ChangeType {
            index,
            new_type_byte,
            new_type_string,
        } => match new_type_string {
            Some(t) => format!("Partition {index}: type {t}"),
            None => format!("Partition {index}: type 0x{new_type_byte:02X}"),
        },
        E::DeleteEntry { index } => format!("Partition {index}: delete"),
        E::AddEntry {
            start_lba,
            size_bytes,
            partition_type,
            type_string,
            bootable,
        } => {
            let kind = match type_string {
                Some(t) => t.clone(),
                None => format!("0x{partition_type:02X}"),
            };
            let boot = if *bootable { ", bootable" } else { "" };
            format!(
                "Add: {} at LBA {start_lba}, type {kind}{boot}",
                format_size(*size_bytes)
            )
        }
        E::SetBootable { index, bootable } => {
            let on = if *bootable { "boot" } else { "no boot" };
            format!("Partition {index}: {on}")
        }
    }
}

/// Move a runner's log lines into the log panel.
/// `NTFS 3.0 (Windows 2000)`: the same words Build Disk lists.
fn ntfs_label(version: NtfsVersion) -> String {
    FsChoice {
        kind: FsKind::Ntfs,
        ntfs: Some(version),
        fat32: false,
    }
    .label()
}

pub(super) fn drain(sink: &LogSink, lines: &mut Vec<String>) {
    if lines.is_empty() {
        return;
    }
    let mut out = crate::model::worker::lock_status(&**sink);
    out.extend(lines.drain(..).map(|m| (LogLevel::Info, m)));
}

#[cfg(feature = "chd")]
fn expand_chd_in_job(
    path: PathBuf,
    add_bytes: u64,
    sink: &LogSink,
    job: &JobCtx,
) -> anyhow::Result<u64> {
    let status = crate::model::chd_expand_runner::spawn(path.clone(), add_bytes);
    let mut err = None;
    crate::model::worker::wait_spawned(job, &status, |s, ctx| {
        drain(sink, &mut s.log_messages);
        ctx.set_bytes(s.current_bytes, s.total_bytes);
        if ctx.is_cancelled() {
            s.cancel_requested = true;
        }
        if s.finished {
            err = s.error.take();
        }
        s.finished
    });
    match err {
        Some(e) => Err(anyhow::anyhow!(e)),
        // The new logical size, read here so the view never opens the CHD for it (CIN-018).
        None => {
            Ok(crate::rbformats::chd::ChdReader::open(path.as_path())
                .map_or(0, |r| r.logical_size()))
        }
    }
}

#[cfg(not(feature = "chd"))]
fn expand_chd_in_job(_: PathBuf, _: u64, _: &LogSink, _: &JobCtx) -> anyhow::Result<u64> {
    anyhow::bail!("CHD support is not built in")
}
