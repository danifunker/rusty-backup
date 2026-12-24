//! Edit/copy engine for Commander Mode panes.
//!
//! An image pane stages [`StagedEdit`]s into an
//! [`EditQueue`](crate::model::edit_queue::EditQueue) (delete + copy-in);
//! nothing touches disk until Apply. [`apply_edits`] is the leaf that opens the
//! pane's source read-write, replays the queue, syncs, and commits the container
//! — the same shape as the browse view's `apply_staged_edits`; [`apply_in_job`]
//! runs it as a job so a slow write never blocks the frame.
//!
//! The cross-pane copy has four backends by source/destination kind:
//! [`stage_copy`] (image->image, extract to temp + stage) and
//! [`stage_host_to_image`] (host->image, stage real host paths) feed the
//! destination queue; [`spawn_host_copy`] performs the immediate image->host and
//! host->host writes on a worker thread.

use std::path::{Path, PathBuf};
use std::sync::{Arc, Mutex};

use anyhow::{bail, Context, Result};

use crate::fs::replace::OnConflict;
use crate::model::browse_session::BrowseSession;
use crate::model::commander_descend::DescendKind;
use crate::model::edit_queue::{
    apply_edit, dated_new_folder, stamp_folder_dates, PreservedDates, QueueScan, StagedEdit,
};
use crate::model::wrapper_tree::{PreparedMount, WrapperSource, WrapperTree};
#[cfg(feature = "remote")]
use crate::remote::RemoteConnection;
use disk_core::entry::{EntryType, FileEntry};
use disk_core::filesystem::Filesystem;
use fs_mac::fork_export::{primary_output_path, safe_name};
use fs_mac::resource_fork::{ImportedResourceFork, ResourceForkMode};

/// Apply `edits` to `session`'s source in order, stopping at the first failure.
/// What landed is synced and committed; the error names how many applied.
pub fn apply_edits(session: &BrowseSession, edits: &[StagedEdit]) -> Result<()> {
    let outcome = apply_edits_reporting(session, edits, false, |_| {})?;
    match outcome.failed.first() {
        Some(f) => bail!(
            "{} of {} edit(s) were applied and are on the volume; drop them from the queue \
             before retrying: applying edit {} of {} ({}): {}",
            outcome.applied(),
            edits.len(),
            f.index + 1,
            edits.len(),
            f.label,
            f.error
        ),
        None => Ok(()),
    }
}

/// One staged edit that did not land, with the destination's reason.
#[derive(Debug, Clone)]
pub struct FailedEdit {
    /// Index into the applied edit list.
    pub index: usize,
    pub label: String,
    pub error: String,
}

/// What an apply run did. Only open / sync / commit failures are an `Err` of the engine.
#[derive(Debug, Default, Clone)]
pub struct ApplyOutcome {
    /// Indices of the edits that are now on the volume.
    pub applied_indices: Vec<usize>,
    pub failed: Vec<FailedEdit>,
    /// First index never attempted, when the run stopped early.
    pub stopped_at: Option<usize>,
    /// Something the copy could not carry, for the log.
    pub note: Option<String>,
}

impl ApplyOutcome {
    pub fn applied(&self) -> usize {
        self.applied_indices.len()
    }
}

/// Failures in a row after which a keep-going apply stops: the volume is likely full or failing.
pub const MAX_CONSECUTIVE_FAILURES: usize = 25;

/// The apply engine, with a per-edit progress callback. With `keep_going`, a failed
/// edit is recorded and the batch continues; edits under a failed folder are reported, not tried.
pub fn apply_edits_reporting(
    session: &BrowseSession,
    edits: &[StagedEdit],
    keep_going: bool,
    mut on_progress: impl FnMut(EditProgress<'_>),
) -> Result<ApplyOutcome> {
    let (mut efs, commit) = session
        .open_editable()
        .context("opening source for editing")?;
    let mut outcome = ApplyOutcome::default();
    let mut failed_dirs: Vec<String> = Vec::new();
    let mut streak = 0usize;
    let mut new_folders = Vec::new();
    for (index, edit) in edits.iter().enumerate() {
        new_folders.extend(dated_new_folder(efs.as_mut(), edit));
        let blocked = copy_parent(edit)
            .and_then(|p| failed_dirs.iter().find(|d| path_within(p, d)))
            .cloned();
        let result = match &blocked {
            Some(dir) => Err(format!("its folder {dir} could not be created")),
            None => apply_edit(efs.as_mut(), edit).map_err(|e| e.to_string()),
        };
        match result {
            Ok(()) => {
                streak = 0;
                outcome.applied_indices.push(index);
            }
            Err(error) => {
                if let Some(dir) = created_dir(edit) {
                    failed_dirs.push(dir);
                }
                outcome.failed.push(FailedEdit {
                    index,
                    label: edit_label(edit),
                    error,
                });
                // A skipped child is a consequence, not a new failure, so it doesn't feed the streak.
                if blocked.is_none() {
                    streak += 1;
                }
                if !keep_going || streak >= MAX_CONSECUTIVE_FAILURES {
                    outcome.stopped_at = Some(index + 1);
                    break;
                }
            }
        }
        on_progress(EditProgress { index, edit });
    }
    // What already landed still has to reach the disk and the container,
    // or a failure at edit 7 leaves edits 1-6 unsynced on a temp flat.
    let landed = outcome.applied() > 0;
    if landed {
        stamp_folder_dates(efs.as_mut(), &new_folders);
        efs.sync_metadata().context("writing filesystem metadata")?;
    }
    drop(efs);
    if landed {
        commit.commit().context("committing container edits")?;
    }
    Ok(outcome)
}

/// The volume details a browse view refreshes after an apply.
pub struct VolumeAfter {
    pub blessed: Option<(u64, String)>,
    pub total: u64,
    pub used: u64,
}

/// What [`apply_queue`] did; the edits always come back so the caller can restage what didn't land.
pub enum QueueApply {
    /// Adds onto existing names were found and nothing was written; ask, then apply again.
    Conflicts {
        edits: Vec<StagedEdit>,
        conflicts: Vec<(String, String)>,
    },
    /// The run finished: `outcome` says which edits landed (it stops at the first failure).
    Applied {
        edits: Vec<StagedEdit>,
        outcome: ApplyOutcome,
        volume: Option<VolumeAfter>,
    },
    /// Opening, syncing or committing failed; `restage` is false once edits may be on the volume.
    Failed {
        edits: Vec<StagedEdit>,
        message: String,
        restage: bool,
    },
}

/// The browse view's Apply: check for name conflicts (unless already reviewed), apply in order
/// stopping at the first failure, and read back the volume details; meant to run as a job.
pub fn apply_queue(
    session: &BrowseSession,
    edits: Vec<StagedEdit>,
    check_conflicts: bool,
    job: &crate::model::job::JobCtx,
) -> QueueApply {
    use crate::model::job::{Progress, Unit};
    job.set_can_cancel(false);
    if check_conflicts {
        job.set_phase("Checking for name conflicts...");
        if let Ok(mut fs) = session.open() {
            let mut queue = super::edit_queue::EditQueue::default();
            for e in &edits {
                queue.push(e.clone());
            }
            let conflicts = queue.scan_against(&mut *fs).conflicts;
            if !conflicts.is_empty() {
                return QueueApply::Conflicts { edits, conflicts };
            }
        }
    }
    let total = edits.len() as u64;
    job.set_phase("Writing...");
    let result = apply_edits_reporting(session, &edits, false, |p| {
        job.set_phase(format!("Writing {}", edit_label(p.edit)));
        job.set_progress(Progress::Determinate {
            done: p.index as u64 + 1,
            total,
            unit: Unit::Items,
        });
    });
    let outcome = match result {
        Ok(outcome) => outcome,
        Err(e) => {
            let (message, restage) = match e.to_string().as_str() {
                "opening source for editing" => (
                    format!("Error opening filesystem: {}", e.root_cause()),
                    true,
                ),
                "writing filesystem metadata" => {
                    (format!("Error saving to disk: {}", e.root_cause()), false)
                }
                "committing container edits" => (
                    format!("Error writing container: {}", e.root_cause()),
                    false,
                ),
                _ => (format!("Error: {e:#}"), false),
            };
            return QueueApply::Failed {
                edits,
                message,
                restage,
            };
        }
    };
    let volume = if outcome.failed.is_empty() {
        session.open().ok().map(|mut fs| VolumeAfter {
            blessed: fs.blessed_system_folder(),
            total: fs.total_size(),
            used: fs.used_size(),
        })
    } else {
        None
    };
    QueueApply::Applied {
        edits,
        outcome,
        volume,
    }
}

/// The Apply preflight's verdict for a staged queue, from a fresh read-only open.
#[derive(Debug, Default, Clone)]
pub struct ApplyPreflight {
    pub fs_type: String,
    pub scan: QueueScan,
    /// Allocation-rounded bytes the queue will consume (net of staged deletes).
    pub bytes_needed: u64,
    pub bytes_free: u64,
}

impl ApplyPreflight {
    pub fn shortfall(&self) -> u64 {
        self.bytes_needed.saturating_sub(self.bytes_free)
    }

    /// Nothing for the user to decide: apply straight away.
    pub fn is_clean(&self) -> bool {
        self.scan.conflicts.is_empty()
            && self.scan.blocked_folders.is_empty()
            && self.scan.missing_folders.is_empty()
            && self.shortfall() == 0
    }
}

/// Check `edits` against `session`'s volume without writing: name conflicts,
/// folders blocked by files, missing parent folders, and free space.
pub fn preflight_apply(session: &BrowseSession, edits: &[StagedEdit]) -> Result<ApplyPreflight> {
    let mut fs = session
        .open()
        .context("opening the destination to check the staged edits")?;
    Ok(preflight_fs(fs.as_mut(), edits))
}

/// [`preflight_apply`] for a remote image, read through a fresh daemon connection.
#[cfg(feature = "remote")]
pub fn preflight_remote_apply(
    addr: &str,
    image_path: &str,
    partition: Option<crate::model::img_at::PartSelector>,
    edits: &[StagedEdit],
) -> Result<ApplyPreflight> {
    let (mut fs, _, _) = crate::remote::fs::RemoteFilesystem::open(addr, image_path, partition)
        .context("opening the remote image to check the staged edits")?;
    Ok(preflight_fs(&mut fs, edits))
}

fn preflight_fs(fs: &mut dyn Filesystem, edits: &[StagedEdit]) -> ApplyPreflight {
    // Read in place: a staged MacBinary import holds its data fork, so a copy doubles it (MCM-023).
    let scan = crate::model::edit_queue::scan_edits(edits, fs);
    let unit = fs.allocation_unit().unwrap_or(512);
    ApplyPreflight {
        fs_type: fs.fs_type().to_string(),
        scan,
        bytes_needed: crate::model::edit_queue::bytes_needed_on(edits, fs, unit),
        bytes_free: fs.total_size().saturating_sub(fs.used_size()),
    }
}

/// Destination folder of a copy-in edit (the only edits that nest under staged folders).
fn copy_parent(edit: &StagedEdit) -> Option<&str> {
    match edit {
        StagedEdit::AddFile { parent, .. } | StagedEdit::CreateDirectory { parent, .. } => {
            Some(&parent.path)
        }
        _ => None,
    }
}

/// Full path of the folder a `CreateDirectory` makes.
fn created_dir(edit: &StagedEdit) -> Option<String> {
    match edit {
        StagedEdit::CreateDirectory { parent, name, .. } => Some(join_path(&parent.path, name)),
        _ => None,
    }
}

fn path_within(path: &str, dir: &str) -> bool {
    path == dir
        || path
            .strip_prefix(dir)
            .is_some_and(|rest| rest.starts_with('/'))
}

/// One edit's completion snapshot, handed to the `apply_edits_reporting`
/// callback so the progress modal can label + count what's happening.
pub struct EditProgress<'a> {
    pub index: usize,
    pub edit: &'a StagedEdit,
}

/// Total bytes that will actually be written for an edit queue: the sum of
/// every `AddFile.size` (deletes / renames / mkdir contribute nothing). This
/// is what an apply job's progress bar tracks against.
fn edits_total_bytes(edits: &[StagedEdit]) -> u64 {
    edits
        .iter()
        .map(|e| match e {
            StagedEdit::AddFile { size, .. } => *size,
            _ => 0,
        })
        .sum()
}

/// Human-readable label for one edit, shown as the "Writing X" line while
/// that edit is in flight. Kept short and stable across edit shapes.
pub fn edit_label(edit: &StagedEdit) -> String {
    match edit {
        StagedEdit::AddFile { parent, name, .. } => join_path(&parent.path, name),
        StagedEdit::CreateDirectory { parent, name, .. } => join_path(&parent.path, name),
        StagedEdit::DeleteEntry { entry, .. } => format!("Delete {}", entry.path),
        StagedEdit::DeleteRecursive { entry, .. } => format!("Delete {}", entry.path),
        StagedEdit::Rename {
            entry, new_name, ..
        } => format!("Rename {} -> {}", entry.path, new_name),
        StagedEdit::SetProdosType { entry, .. } => format!("Set ProDOS type: {}", entry.path),
        StagedEdit::SetProdosAccess { entry, .. } => format!("Set ProDOS access: {}", entry.path),
        StagedEdit::BlessFolder { entry } => format!("Bless {}", entry.path),
        StagedEdit::WriteBootBlocks { .. } => "Write boot blocks".to_string(),
        StagedEdit::SetTypeCreator { entry, .. } => {
            format!("Set type/creator: {}", entry.path)
        }
        StagedEdit::SetPermissions { entry, .. } => format!("Set permissions: {}", entry.path),
        StagedEdit::SetOwner { entry, .. } => format!("Set owner: {}", entry.path),
        StagedEdit::SetXattr { entry, name, .. } => format!("Set xattr {name}: {}", entry.path),
        StagedEdit::RemoveXattr { entry, name } => {
            format!("Remove xattr {name}: {}", entry.path)
        }
        StagedEdit::SetDates { entry, .. } => format!("Set dates: {}", entry.path),
    }
}

/// Stage a cross-volume (image -> image) copy of `entries` from `src_fs` into
/// the directory `dest_parent` on another volume, returning the [`StagedEdit`]s
/// to push onto the destination pane's queue.
///
/// Files are extracted (data fork, plus resource fork and HFS type/creator when
/// present) to uniquely-named blobs under `temp_dir`; the staged `AddFile`
/// references the blob by path, so `temp_dir` must outlive the destination queue
/// (Commander keeps it alive until Apply/close). Directories are recreated and
/// their contents recursed. Symlinks and special files are skipped.
///
/// The destination filesystem silently drops metadata it can't hold (e.g. a
/// resource fork copied onto FAT) at apply time — `create_file` ignores
/// unsupported options.
/// When `keep_dates` is set, each copied file carries its source timestamps
/// (HFS catalog dates / Amiga datestamp) so the destination reproduces them
/// instead of stamping the current time.
pub fn stage_copy(
    src_fs: &mut dyn Filesystem,
    entries: &[FileEntry],
    dest_parent: &FileEntry,
    temp_dir: &Path,
    keep_dates: bool,
) -> Result<Vec<StagedEdit>> {
    let mut edits = Vec::new();
    stage_copy_into(
        src_fs,
        entries,
        dest_parent,
        temp_dir,
        keep_dates,
        &mut edits,
        None,
    )?;
    Ok(edits)
}

/// Shared state between the GUI and a [`spawn_stage_copy`] worker. Mirrors
/// [`HostCopyStatus`]'s fields so the progress modal can render both with the
/// same code; on success, `edits` carries the staged edit list back for the
/// destination pane to push into its queue.
#[derive(Default)]
pub struct StageCopyStatus {
    pub finished: bool,
    pub error: Option<String>,
    /// Staged edits ready to be pushed onto the destination queue.
    pub edits: Vec<StagedEdit>,
    pub files_done: usize,
    pub files_total: usize,
    pub bytes_done: u64,
    pub bytes_total: u64,
    pub current_file: String,
    pub cancel_requested: bool,
}

/// How a [`spawn_stage_copy`] worker obtains its own owned source filesystem to
/// read off the UI thread. Both variants are reopened *fresh* on the worker so
/// the pane's own handle is never touched:
/// - `Session` reopens a local image via its [`BrowseSession`];
/// - `Remote` opens a fresh daemon connection to the same `(image, partition)`.
///
/// A live wrapper-mount fs can't be reopened this way, so those copies stay on
/// the synchronous [`stage_copy`] path (they're small, local sources).
#[derive(Clone)]
pub enum StageSource {
    /// Reopen a local image through its browse session.
    Session(BrowseSession),
    /// Reopen a remote image on a fresh daemon connection to `addr`.
    #[cfg(feature = "remote")]
    Remote {
        addr: String,
        path: String,
        partition: Option<crate::model::img_at::PartSelector>,
    },
    /// Reopen a session-less local source — a Mac archive or an inline-expanded
    /// disk-image / optical wrapper mount — fresh from a
    /// [`ReopenRecipe`](crate::model::commander_descend::ReopenRecipe).
    Reopen(crate::model::commander_descend::ReopenRecipe),
}

impl StageSource {
    /// Open the owned source filesystem this describes, on the calling (worker)
    /// thread. Every variant reopens *fresh*, so the pane's own handle is never
    /// touched. Shared by the copy ([`spawn_stage_copy`], [`spawn_host_copy`])
    /// and checksum ([`crate::model::checksum::checksum_in_job`]) workers.
    pub fn open(self) -> Result<Box<dyn Filesystem>> {
        match self {
            StageSource::Session(session) => Ok(session.open().context("opening source image")?),
            #[cfg(feature = "remote")]
            StageSource::Remote {
                addr,
                path,
                partition,
            } => {
                let (fs, _root, _entries) =
                    crate::remote::fs::RemoteFilesystem::open(&addr, &path, partition)
                        .context("opening remote source image")?;
                Ok(Box::new(fs))
            }
            StageSource::Reopen(recipe) => recipe.open(),
        }
    }

    /// The disc a browser pane's disc source reopens (the extractor opens it with its dates).
    #[cfg(feature = "optical")]
    pub fn disc(&self) -> Option<&crate::model::optical_browse::DiscChoice> {
        match self {
            StageSource::Reopen(crate::model::commander_descend::ReopenRecipe::Disc(d)) => Some(d),
            _ => None,
        }
    }
}

/// How a wrapper-open worker gets the wrapper file's bytes to mount. Materializing
/// a large `.toast` / `.chd` / `.iso` and probing it can take seconds, so the
/// pane runs this as a job behind a spinner ([`prepare_wrapper`]).
pub enum WrapperOpenPlan {
    /// A host file — opened by its real path (no extraction; also the only form
    /// multi-file optical formats like bin/cue can use).
    HostPath(PathBuf),
    /// Extract the wrapper file from a reopenable enclosing source (a local
    /// image session, a remote image, or a Mac archive), then mount it. Boxed —
    /// a `StageSource` + `FileEntry` dwarfs the other variants.
    Extract(Box<WrapperExtract>),
    /// The wrapper bytes, already pulled off a non-reopenable enclosing layer on
    /// the UI thread; the worker still owns the materialize + probe + open.
    Bytes(Vec<u8>),
    /// A wrapper inside an expanded one: reopen the parent from its recipe and read it there (CBR-014).
    Nested(Box<(crate::model::commander_descend::ReopenRecipe, FileEntry)>),
}

/// The reopenable source + wrapper entry for a [`WrapperOpenPlan::Extract`].
pub struct WrapperExtract {
    pub base: StageSource,
    pub entry: FileEntry,
}

/// Mount a wrapper (`file_name`, classified as `kind`) for `WrapperTree::install_prepared`; meant to run as a job.
pub fn prepare_wrapper(
    plan: WrapperOpenPlan,
    kind: DescendKind,
    file_name: &str,
    job: &crate::model::job::JobCtx,
) -> Result<PreparedMount> {
    job.set_phase("Reading...");
    let source = match plan {
        WrapperOpenPlan::HostPath(path) => WrapperSource::Path(path),
        WrapperOpenPlan::Bytes(bytes) => WrapperSource::Bytes(bytes),
        WrapperOpenPlan::Nested(nested) => {
            let (recipe, entry) = *nested;
            let mut fs = recipe.open()?;
            crate::model::wrapper_tree::wrapper_source_from(fs.as_mut(), &entry)?
        }
        WrapperOpenPlan::Extract(ex) => {
            let WrapperExtract { base, entry } = *ex;
            let mut fs = base.open()?;
            let large = entry.size > fs_tar::mem_archive::INLINE_MAX;
            if large || matches!(kind, DescendKind::DiskImage | DescendKind::Optical) {
                // Stream to disk so a multi-GB image or archive never sits in RAM.
                let (dir, path) =
                    crate::model::commander_descend::materialize_streamed(file_name, |f| {
                        let mut w = std::io::BufWriter::new(f);
                        fs.write_file_to(&entry, &mut w)?;
                        std::io::Write::flush(&mut w)?;
                        Ok(())
                    })
                    .with_context(|| format!("reading '{}'", entry.name))?;
                WrapperSource::TempFile(dir, path)
            } else {
                let mut buf = Vec::new();
                fs.write_file_to(&entry, &mut buf)
                    .map_err(|e| anyhow::anyhow!("reading '{}': {e}", entry.name))?;
                WrapperSource::Bytes(buf)
            }
        }
    };
    job.set_phase("Opening...");
    WrapperTree::prepare(source, file_name, kind)
}

/// Off-thread [`stage_copy`]: reopens the source on a worker, extracts each file
/// to `temp_dir`, and hands the resulting [`StagedEdit`]s back via
/// [`StageCopyStatus`]. Keeps large or remote image->image copies from freezing
/// the UI — the same progress modal a local image->image copy uses.
pub fn spawn_stage_copy(
    source: StageSource,
    entries: Vec<FileEntry>,
    dest_parent: FileEntry,
    temp_dir: PathBuf,
    keep_dates: bool,
) -> Arc<Mutex<StageCopyStatus>> {
    let status = Arc::new(Mutex::new(StageCopyStatus::default()));
    let status_thread = Arc::clone(&status);
    crate::model::worker::spawn_guarded(Arc::clone(&status), "stage copy", move || {
        let result = run_stage_copy(
            source,
            &entries,
            &dest_parent,
            &temp_dir,
            keep_dates,
            &status_thread,
        );
        if let Ok(mut g) = status_thread.lock() {
            match result {
                Ok(edits) => g.edits = edits,
                Err(e) => g.error = Some(format!("{e:#}")),
            }
            g.finished = true;
        }
        Ok(())
    });
    status
}

fn run_stage_copy(
    source: StageSource,
    entries: &[FileEntry],
    dest_parent: &FileEntry,
    temp_dir: &Path,
    keep_dates: bool,
    status: &Arc<Mutex<StageCopyStatus>>,
) -> Result<Vec<StagedEdit>> {
    let mut fs = source.open()?;
    let (files_total, bytes_total) = scan_image_entries_stage(fs.as_mut(), entries)?;
    if let Ok(mut g) = status.lock() {
        g.files_total = files_total;
        g.bytes_total = bytes_total;
    }
    let mut edits = Vec::new();
    stage_copy_into(
        fs.as_mut(),
        entries,
        dest_parent,
        temp_dir,
        keep_dates,
        &mut edits,
        Some(status),
    )?;
    Ok(edits)
}

/// Same tally as `scan_image_entries` but keyed to [`StageCopyStatus`]'s
/// cancel gate — kept separate so its `?`s bubble the same way.
fn scan_image_entries_stage(
    fs: &mut dyn Filesystem,
    entries: &[FileEntry],
) -> Result<(usize, u64)> {
    let mut files = 0usize;
    let mut bytes = 0u64;
    for entry in entries {
        if entry.is_directory() {
            too_deep(entry)?;
            let children = fs
                .list_directory(entry)
                .with_context(|| format!("listing '{}' for scan", entry.name))?;
            let (f, b) = scan_image_entries_stage(fs, &children)?;
            files += f;
            bytes += b;
        } else if entry.is_file() {
            files += 1;
            bytes = bytes.saturating_add(entry.size);
        }
    }
    Ok((files, bytes))
}

fn stage_copy_into(
    src_fs: &mut dyn Filesystem,
    entries: &[FileEntry],
    dest_parent: &FileEntry,
    temp_dir: &Path,
    keep_dates: bool,
    edits: &mut Vec<StagedEdit>,
    status: Option<&Arc<Mutex<StageCopyStatus>>>,
) -> Result<()> {
    for entry in entries {
        if let Some(s) = status {
            if s.lock().map(|g| g.cancel_requested).unwrap_or(false) {
                return Err(anyhow::anyhow!("copy cancelled"));
            }
        }
        match entry.entry_type {
            EntryType::Directory => {
                too_deep(entry)?;
                edits.push(StagedEdit::CreateDirectory {
                    source: Some(Box::new(entry.clone())),
                    parent: dest_parent.clone(),
                    name: entry.name.clone(),
                    dates: copied_dates(entry, keep_dates),
                });
                let child_parent = FileEntry::new_directory(
                    entry.name.clone(),
                    join_path(&dest_parent.path, &entry.name),
                    0,
                );
                let children = src_fs
                    .list_directory(entry)
                    .with_context(|| format!("listing '{}' to copy", entry.name))?;
                stage_copy_into(
                    src_fs,
                    &children,
                    &child_parent,
                    temp_dir,
                    keep_dates,
                    edits,
                    status,
                )?;
            }
            EntryType::File => {
                if let Some(s) = status {
                    if let Ok(mut g) = s.lock() {
                        g.current_file = entry.path.clone();
                    }
                }
                let (mut blob, blob_path) = tempfile::Builder::new()
                    .prefix("blob")
                    .tempfile_in(temp_dir)
                    .context("creating temp file for copy")?
                    .keep()
                    .context("persisting temp file for copy")?;
                let size = src_fs
                    .write_file_to(entry, &mut blob)
                    .with_context(|| format!("extracting '{}'", entry.name))?;
                drop(blob);

                // Only ask when the entry claims a fork: the trait default is
                // `Ok(0)`, so an error here is a real decode / read failure and
                // must not be swallowed into a silently fork-less copy (R-041).
                let resource_fork = if entry.resource_fork_size.unwrap_or(0) > 0 {
                    let mut rsrc = Vec::new();
                    src_fs
                        .write_resource_fork_to(entry, &mut rsrc)
                        .with_context(|| format!("reading resource fork of '{}'", entry.name))?;
                    if rsrc.is_empty() {
                        None
                    } else {
                        Some(ImportedResourceFork {
                            data: rsrc,
                            data_fork: None,
                            type_code: None,
                            creator_code: None,
                            name: None,
                            finder_flags: entry.finder_flags,
                        })
                    }
                } else {
                    None
                };

                edits.push(StagedEdit::AddFile {
                    source: Some(Box::new(entry.clone())),
                    parent: dest_parent.clone(),
                    name: entry.name.clone(),
                    host_path: blob_path,
                    size,
                    prodos_type: None,
                    prodos_aux: entry.aux_type,
                    resource_fork,
                    hfs_type_override: entry.type_code,
                    hfs_creator_override: entry.creator_code,
                    dates: copied_dates(entry, keep_dates),
                    on_conflict: crate::fs::replace::OnConflict::Fail,
                });

                if let Some(s) = status {
                    if let Ok(mut g) = s.lock() {
                        g.files_done = g.files_done.saturating_add(1);
                        g.bytes_done = g.bytes_done.saturating_add(size);
                    }
                }
            }
            EntryType::Symlink | EntryType::Special => {
                // Not representable as a plain cross-volume copy; skip.
            }
        }
    }
    Ok(())
}

/// The dates a copy of `entry` keeps. QNX 2 permissions and owner share a record with the date,
/// so without `keep_dates` they go on with the date now (the local wall clock, folded).
fn copied_dates(entry: &FileEntry, keep_dates: bool) -> Option<PreservedDates> {
    if keep_dates {
        return PreservedDates::from_entry(entry);
    }
    let mut attrs = entry.qnx2_attrs?;
    let wall = qnx2fs::adapter::unix_to_wall(chrono::Utc::now().timestamp());
    attrs.date = qnx2fs::encode_date(qnx2fs::fold_date(wall));
    Some(PreservedDates {
        qnx2: Some(attrs),
        ..Default::default()
    })
}

/// Join a parent directory path and a child name, anchored at root.
fn join_path(parent: &str, name: &str) -> String {
    if parent == "/" {
        format!("/{name}")
    } else {
        format!("{parent}/{name}")
    }
}

/// Stage a **host -> image** copy of `entries` into `dest_parent` on the image
/// pane's queue. Unlike the image->image path this needs no temp extraction:
/// each `AddFile` references the real host file by path; directories recurse
/// over the host tree. Symlinks / special files are skipped.
pub fn stage_host_to_image(entries: &[FileEntry], dest_parent: &FileEntry) -> HostStaging {
    let mut out = HostStaging::default();
    stage_host_into(entries, dest_parent, &mut out);
    out
}

/// A host copy's staged edits, and the folders left out because they can't be listed (MCM-015).
#[derive(Default)]
pub struct HostStaging {
    pub edits: Vec<StagedEdit>,
    /// `(host path, why)`.
    pub unreadable: Vec<(String, String)>,
}

/// Stage host files for a volume of `fs_type`: forks only into HFS / HFS+, and ProDOS takes
/// CiderPress `#TTAAAA` name suffixes as the file's type and aux (what the Inspect tab always did).
pub fn stage_host_for(
    entries: &[FileEntry],
    dest_parent: &FileEntry,
    fs_type: &str,
) -> HostStaging {
    let mut staged = stage_host_to_image(entries, dest_parent);
    let forks = matches!(fs_type, "HFS" | "HFS+" | "HFSX");
    for edit in staged.edits.iter_mut() {
        let StagedEdit::AddFile {
            name,
            host_path,
            size,
            prodos_type,
            prodos_aux,
            resource_fork,
            ..
        } = edit
        else {
            continue;
        };
        if !forks && resource_fork.take().is_some() {
            *name = host_path
                .file_name()
                .map(|n| n.to_string_lossy().into_owned())
                .unwrap_or_default();
            *size = std::fs::metadata(&*host_path)
                .map(|m| m.len())
                .unwrap_or(*size);
        }
        if fs_type == "ProDOS" {
            if let Some((stem, tt, aa)) = fs_apple2::prodos_types::decode_cp_suffix(name.as_str()) {
                let stem = stem.to_string();
                *name = stem;
                *prodos_type = Some(tt);
                *prodos_aux = Some(aa);
            }
        }
    }
    staged
}

fn stage_host_into(entries: &[FileEntry], dest_parent: &FileEntry, out: &mut HostStaging) {
    for entry in entries {
        if entry.is_directory() {
            let children = match host_children(&entry.path) {
                Ok(children) => children,
                Err(e) => {
                    out.unreadable.push((entry.path.clone(), e.to_string()));
                    continue;
                }
            };
            out.edits.push(StagedEdit::CreateDirectory {
                source: None,
                parent: dest_parent.clone(),
                name: entry.name.clone(),
                dates: None,
            });
            let child_parent = FileEntry::new_directory(
                entry.name.clone(),
                join_path(&dest_parent.path, &entry.name),
                0,
            );
            stage_host_into(&children, &child_parent, out);
        } else if entry.is_file() {
            let host_path = PathBuf::from(&entry.path);
            // A sidecar is consumed as part of its primary file below; staging
            // it as well would land resource-fork bytes as their own file.
            if fs_mac::resource_fork::is_resource_fork_sidecar(&host_path) {
                continue;
            }
            // Mac files reach a host folder in one of four containers (native
            // fork, `._name`, `.bin`, `.hqx`). Reading them here is what makes
            // a Commander drag from the host pane preserve forks the way the
            // Inspect tab's import already did (R-041).
            let resource_fork = fs_mac::resource_fork::detect_resource_fork(&host_path);
            // A whole-file container carries the real Mac name and the data
            // fork; `apply_edit` writes those bytes instead of the wrapper.
            let name = resource_fork
                .as_ref()
                .and_then(|i| i.name.clone())
                .unwrap_or_else(|| entry.name.clone());
            let size = resource_fork
                .as_ref()
                .and_then(|i| i.data_fork.as_ref())
                .map(|d| d.len() as u64)
                .unwrap_or(entry.size);
            out.edits.push(StagedEdit::AddFile {
                source: None,
                parent: dest_parent.clone(),
                name,
                host_path,
                size,
                prodos_type: None,
                prodos_aux: None,
                resource_fork,
                hfs_type_override: None,
                hfs_creator_override: None,
                // Host files carry no Amiga/HFS raw dates to preserve.
                dates: None,
                on_conflict: crate::fs::replace::OnConflict::Fail,
            });
        }
    }
}

/// Minimal host directory listing (name / path / dir-or-file / size) for the
/// copy walkers. Symlinks and special files are dropped.
fn host_children(path: &str) -> std::io::Result<Vec<FileEntry>> {
    let mut out = Vec::new();
    for dent in std::fs::read_dir(path)? {
        let dent = dent?;
        let name = dent.file_name().to_string_lossy().to_string();
        let full = dent.path().to_string_lossy().to_string();
        let Ok(meta) = dent.path().symlink_metadata() else {
            continue;
        };
        let ft = meta.file_type();
        if ft.is_dir() {
            out.push(FileEntry::new_directory(name, full, 0));
        } else if ft.is_file() {
            out.push(FileEntry::new_file(name, full, meta.len(), 0));
        }
    }
    Ok(out)
}

/// An immediate (unstaged) host-write copy, run on a worker thread.
pub enum HostCopyJob {
    /// Extract image-volume `entries` into the host directory `dest_dir`,
    /// preserving resource forks per `fork_mode`. `source` is reopened on the
    /// worker (a local session or a fresh remote connection) so both local and
    /// remote image sources extract off the UI thread with progress.
    ImageToHost {
        source: StageSource,
        entries: Vec<FileEntry>,
        dest_dir: PathBuf,
        fork_mode: ResourceForkMode,
        on_conflict: OnConflict,
    },
    /// Copy host `entries` into the host directory `dest_dir`.
    HostToHost {
        entries: Vec<FileEntry>,
        dest_dir: PathBuf,
        on_conflict: OnConflict,
    },
    /// Upload image-volume `entries` onto a remote daemon's host filesystem
    /// under `dest_parent`, preserving resource forks per `fork_mode`. `source`
    /// reopens the image (local or remote) on the worker; a fresh connection to
    /// `dest_addr` receives the files. The remote analog of `ImageToHost`.
    #[cfg(feature = "remote")]
    ImageToRemoteHost {
        source: StageSource,
        entries: Vec<FileEntry>,
        dest_addr: String,
        dest_parent: String,
        fork_mode: ResourceForkMode,
        on_conflict: OnConflict,
    },
    /// Upload host `entries` (local paths) onto a remote daemon's host
    /// filesystem under `dest_parent`. The remote analog of `HostToHost`.
    #[cfg(feature = "remote")]
    HostToRemoteHost {
        entries: Vec<FileEntry>,
        dest_addr: String,
        dest_parent: String,
        on_conflict: OnConflict,
    },
    /// Export image-volume `entries` to the host in `format` — loose files / a
    /// per-file-compressed tree into a folder, or one tar/zip/sit archive file.
    /// `dest` is the folder or the archive file per `format.is_single_file()`.
    /// Boxed to keep the enum's variants close in size.
    ExportSelection(Box<ExportJob>),
    /// Extract one entry (a folder with its contents) to a host folder.
    Extract(Box<crate::model::extract::ExtractJob>),
}

/// Payload for [`HostCopyJob::ExportSelection`].
pub struct ExportJob {
    pub source: StageSource,
    pub entries: Vec<FileEntry>,
    pub dest: PathBuf,
    pub format: crate::fs::export_selection::ExportFormat,
    pub fork_mode: ResourceForkMode,
}

/// Shared state between the GUI and the [`spawn_host_copy`] worker.
///
/// Byte- and file-level counters are updated live so the Commander progress
/// modal can render a percentage + rate + ETA. `files_total` / `bytes_total`
/// are seeded from a pre-scan of the source tree before the copy starts; a
/// value of 0 means "unknown, show a spinner instead".
#[derive(Default)]
pub struct HostCopyStatus {
    pub finished: bool,
    pub error: Option<String>,
    /// Number of files written so far (directories aren't counted). Bumps
    /// after each file completes.
    pub copied: usize,
    /// Total files the worker plans to copy, from the pre-scan. 0 until set.
    pub files_total: usize,
    /// Bytes written so far. Bumped after each file completes.
    pub bytes_done: u64,
    /// Total bytes the worker plans to copy, from the pre-scan. 0 until set.
    pub bytes_total: u64,
    /// The file currently being written, for the modal's "Copying X" line.
    pub current_file: String,
    /// Set by the GUI to ask the worker to stop at the next file boundary.
    /// When honoured, the worker sets `error` to a cancellation message and
    /// finishes early.
    pub cancel_requested: bool,
    /// Host paths the copy passed over (symlinks, sockets, devices), for the
    /// completion message; a silent omission looked like a complete copy.
    pub skipped: Vec<String>,
    /// The entry (and its error) at which the user chose Stop; the run ended there.
    pub stopped: Option<String>,
}

/// Record a source entry the copy will not carry over.
fn note_skipped(status: &Arc<Mutex<HostCopyStatus>>, path: &Path, why: &str) {
    if let Ok(mut g) = status.lock() {
        g.skipped.push(format!("{} ({why})", path.display()));
    }
}

impl HostCopyJob {
    /// The same job with its answer to an existing host file decided.
    pub fn with_conflict(mut self, on: OnConflict) -> Self {
        match &mut self {
            HostCopyJob::ImageToHost { on_conflict, .. }
            | HostCopyJob::HostToHost { on_conflict, .. } => *on_conflict = on,
            #[cfg(feature = "remote")]
            HostCopyJob::ImageToRemoteHost { on_conflict, .. }
            | HostCopyJob::HostToRemoteHost { on_conflict, .. } => *on_conflict = on,
            HostCopyJob::Extract(job) => job.on_conflict = on,
            _ => {}
        }
        self
    }
}

/// What a finished [`host_copy_in_job`] did.
#[derive(Debug, Clone, Default, PartialEq, Eq)]
pub struct HostCopyDone {
    pub copied: usize,
    /// Host paths passed over (special files, or existing ones under `OnConflict::Skip`).
    pub skipped: Vec<String>,
    /// The entry at which the user chose Stop (an extraction's failed entry), with its error.
    pub stopped: Option<String>,
}

/// Run a [`HostCopyJob`] as a job body, reporting through `ctx`.
pub fn host_copy_in_job(job: HostCopyJob, ctx: &crate::model::job::JobCtx) -> Result<HostCopyDone> {
    let status = Arc::new(Mutex::new(HostCopyStatus::default()));
    let last = std::cell::RefCell::new(String::new());
    let mirror = |s: &mut HostCopyStatus, ctx: &crate::model::job::JobCtx| {
        if ctx.is_cancelled() {
            s.cancel_requested = true;
        }
        mirror_progress(ctx, &last, &s.current_file, s.bytes_done, s.bytes_total);
    };
    let copied = crate::model::worker::run_mirrored(ctx, &status, mirror, || {
        run_host_copy(job, &status, Some(ctx))
    })?;
    let mut g = crate::model::worker::lock_status(&status);
    Ok(HostCopyDone {
        copied,
        skipped: std::mem::take(&mut g.skipped),
        stopped: g.stopped.take(),
    })
}

/// Off-thread [`stage_copy`] as a job body: reopens `source` and extracts into `temp_dir`.
pub fn stage_copy_in_job(
    source: StageSource,
    entries: Vec<FileEntry>,
    dest_parent: FileEntry,
    temp_dir: PathBuf,
    keep_dates: bool,
    ctx: &crate::model::job::JobCtx,
) -> Result<Vec<StagedEdit>> {
    let status = Arc::new(Mutex::new(StageCopyStatus::default()));
    let last = std::cell::RefCell::new(String::new());
    let mirror = |s: &mut StageCopyStatus, ctx: &crate::model::job::JobCtx| {
        if ctx.is_cancelled() {
            s.cancel_requested = true;
        }
        mirror_progress(ctx, &last, &s.current_file, s.bytes_done, s.bytes_total);
    };
    crate::model::worker::run_mirrored(ctx, &status, mirror, || {
        run_stage_copy(
            source,
            &entries,
            &dest_parent,
            &temp_dir,
            keep_dates,
            &status,
        )
    })
}

/// Phase and byte progress from a copy status; the phase is only set when the file changes.
pub(crate) fn mirror_progress(
    ctx: &crate::model::job::JobCtx,
    last: &std::cell::RefCell<String>,
    current: &str,
    done: u64,
    total: u64,
) {
    if !current.is_empty() && *last.borrow() != current {
        *last.borrow_mut() = current.to_string();
        ctx.set_phase(format!("Copying {current}"));
    }
    if total > 0 {
        ctx.set_bytes(done, total);
    }
}

/// Run a [`HostCopyJob`] on a worker thread (host writes are immediate, not
/// staged). The returned status flips `finished` when done, with live
/// byte/file counters the Commander progress modal reads each frame.
pub fn spawn_host_copy(job: HostCopyJob) -> Arc<Mutex<HostCopyStatus>> {
    let status = Arc::new(Mutex::new(HostCopyStatus::default()));
    let status_thread = Arc::clone(&status);
    crate::model::worker::spawn_guarded(Arc::clone(&status), "host copy", move || {
        let result = run_host_copy(job, &status_thread, None);
        if let Ok(mut g) = status_thread.lock() {
            match result {
                Ok(n) => g.copied = n,
                Err(e) => g.error = Some(format!("{e:#}")),
            }
            g.finished = true;
        }
        Ok(())
    });
    status
}

fn run_host_copy(
    job: HostCopyJob,
    status: &Arc<Mutex<HostCopyStatus>>,
    ask: Option<&crate::model::job::JobCtx>,
) -> Result<usize> {
    match job {
        HostCopyJob::ImageToHost {
            source,
            entries,
            dest_dir,
            fork_mode,
            on_conflict,
        } => {
            let mut fs = source.open()?;
            let (files_total, bytes_total) = scan_image_entries(fs.as_mut(), &entries)?;
            if let Ok(mut g) = status.lock() {
                g.files_total = files_total;
                g.bytes_total = bytes_total;
            }
            copy_image_entries_to_host(
                fs.as_mut(),
                &entries,
                &dest_dir,
                fork_mode,
                on_conflict,
                status,
                ask,
            )
        }
        HostCopyJob::HostToHost {
            entries,
            dest_dir,
            on_conflict,
        } => {
            let (files_total, bytes_total) = scan_host_entries(&entries);
            if let Ok(mut g) = status.lock() {
                g.files_total = files_total;
                g.bytes_total = bytes_total;
            }
            copy_host_entries_to_host(&entries, &dest_dir, on_conflict, status)
        }
        #[cfg(feature = "remote")]
        HostCopyJob::ImageToRemoteHost {
            source,
            entries,
            dest_addr,
            dest_parent,
            fork_mode,
            on_conflict,
        } => {
            let mut fs = source.open()?;
            let (files_total, bytes_total) = scan_image_entries(fs.as_mut(), &entries)?;
            if let Ok(mut g) = status.lock() {
                g.files_total = files_total;
                g.bytes_total = bytes_total;
            }
            let mut conn = RemoteConnection::connect(&dest_addr)
                .context("connecting to the destination daemon")?;
            upload_image_entries_to_remote_host(
                fs.as_mut(),
                &entries,
                &mut conn,
                &dest_parent,
                fork_mode,
                on_conflict,
                status,
            )
        }
        #[cfg(feature = "remote")]
        HostCopyJob::HostToRemoteHost {
            entries,
            dest_addr,
            dest_parent,
            on_conflict,
        } => {
            let (files_total, bytes_total) = scan_host_entries(&entries);
            if let Ok(mut g) = status.lock() {
                g.files_total = files_total;
                g.bytes_total = bytes_total;
            }
            let mut conn = RemoteConnection::connect(&dest_addr)
                .context("connecting to the destination daemon")?;
            upload_host_entries_to_remote_host(
                &entries,
                &mut conn,
                &dest_parent,
                on_conflict,
                status,
            )
        }
        HostCopyJob::ExportSelection(job) => run_export(*job, status),
        HostCopyJob::Extract(job) => crate::model::extract::run(*job, status, ask),
    }
}

fn run_export(job: ExportJob, status: &Arc<Mutex<HostCopyStatus>>) -> Result<usize> {
    use crate::fs::export_selection::{export_to_file, export_to_folder};
    let ExportJob {
        source,
        entries,
        dest,
        format,
        fork_mode,
    } = job;
    let mut fs = source.open()?;
    let (files_total, bytes_total) = scan_image_entries(fs.as_mut(), &entries)?;
    if let Ok(mut g) = status.lock() {
        g.files_total = files_total;
        g.bytes_total = bytes_total;
    }
    let ps = Arc::clone(status);
    let progress = move |cur: &str, done: usize, bytes: u64| {
        if let Ok(mut g) = ps.lock() {
            g.current_file = cur.to_string();
            g.copied = done;
            g.bytes_done = bytes;
        }
    };
    let cs = Arc::clone(status);
    let cancelled = move || cs.lock().map(|g| g.cancel_requested).unwrap_or(false);
    let summary = if format.is_single_file() {
        export_to_file(fs.as_mut(), &entries, &dest, format, &progress, &cancelled)?
    } else {
        export_to_folder(
            fs.as_mut(),
            &entries,
            &dest,
            format,
            fork_mode,
            &progress,
            &cancelled,
        )?
    };
    Ok(summary.files)
}

/// Extract image `entries` into the host folder `dest_dir` synchronously,
/// recursing directories and preserving forks per `fork_mode`.
///
/// The blocking form of [`HostCopyJob::ImageToHost`], for callers with no
/// reopenable source: the TUI's Commander and the GUI's `+`-expanded wrapper
/// mounts. It exists so those two cannot drift from the threaded path — the TUI
/// had its own flat loop that wrote a folder as a zero-byte file (R-041).
pub fn export_fs_entries_to_host(
    fs: &mut dyn Filesystem,
    entries: &[FileEntry],
    dest_dir: &Path,
    fork_mode: ResourceForkMode,
) -> Result<usize> {
    let status = Arc::new(Mutex::new(HostCopyStatus::default()));
    copy_image_entries_to_host(
        fs,
        entries,
        dest_dir,
        fork_mode,
        OnConflict::Replace,
        &status,
        None,
    )
}

/// Host files a copy would write over: the top-level names of `entries` that
/// already exist in `dest_dir` (a directory merging into a directory is not
/// one). `fork_mode` is the image-to-host container choice, `None` for a
/// host-to-host copy.
pub fn host_copy_conflicts(
    entries: &[FileEntry],
    dest_dir: &Path,
    fork_mode: Option<ResourceForkMode>,
) -> Vec<String> {
    let mut out = Vec::new();
    for entry in entries {
        let target = match fork_mode {
            Some(mode) if entry.is_file() => {
                primary_output_path(entry, dest_dir, &safe_name(entry), mode)
            }
            Some(_) => dest_dir.join(safe_name(entry)),
            None => dest_dir.join(&entry.name),
        };
        let Ok(meta) = target.symlink_metadata() else {
            continue;
        };
        if entry.is_directory() && meta.is_dir() {
            continue;
        }
        out.push(
            target
                .file_name()
                .map(|n| n.to_string_lossy().into_owned())
                .unwrap_or_else(|| entry.name.clone()),
        );
    }
    out
}

/// [`host_copy_conflicts`] against a remote folder's listed `existing` names: the encoded
/// names an upload writes, compared case-insensitively since the daemon's host may fold case.
pub fn remote_copy_conflicts(
    entries: &[FileEntry],
    existing: &[String],
    fork_mode: Option<ResourceForkMode>,
) -> Vec<String> {
    let mut out = Vec::new();
    for entry in entries.iter().filter(|e| !e.is_directory()) {
        let name = match fork_mode {
            Some(mode) => primary_output_path(entry, Path::new(""), &safe_name(entry), mode)
                .file_name()
                .map(|n| n.to_string_lossy().into_owned())
                .unwrap_or_else(|| entry.name.clone()),
            None => entry.name.clone(),
        };
        if existing.iter().any(|n| n.eq_ignore_ascii_case(&name)) {
            out.push(name);
        }
    }
    out
}

/// What to do about an existing host file: `Ok(true)` writes over it.
fn resolve_host_conflict(
    target: &Path,
    on_conflict: OnConflict,
    status: &Arc<Mutex<HostCopyStatus>>,
) -> Result<bool> {
    // `exists` follows links: a dangling one read as free and the copy wrote through it (MCM-004).
    let Ok(meta) = std::fs::symlink_metadata(target) else {
        return Ok(true);
    };
    match on_conflict {
        OnConflict::Replace => {
            // The link itself is replaced, never the file it points at.
            if meta.file_type().is_symlink() {
                std::fs::remove_file(target)
                    .with_context(|| format!("removing the link at {}", target.display()))?;
            }
            Ok(true)
        }
        OnConflict::Skip => {
            note_skipped(status, target, "already exists");
            Ok(false)
        }
        OnConflict::Fail => bail!("{} already exists", target.display()),
    }
}

/// True if the GUI has flipped `cancel_requested`. Checked at every file
/// boundary; when set, the worker returns early with a cancellation error.
fn is_cancelled(status: &Arc<Mutex<HostCopyStatus>>) -> bool {
    status.lock().map(|g| g.cancel_requested).unwrap_or(false)
}

fn cancelled_err() -> anyhow::Error {
    anyhow::anyhow!("copy cancelled")
}

/// Recursively tally `entries`' file count + byte count on the source
/// filesystem, so the modal can render a meaningful percentage.
/// Folders that loop back on themselves nest without end; stop past any real tree (MCM-011).
fn too_deep(entry: &FileEntry) -> Result<()> {
    const MAX_DEPTH: usize = 256;
    if entry.path.split('/').filter(|c| !c.is_empty()).count() > MAX_DEPTH {
        anyhow::bail!(
            "'{}' is nested over {MAX_DEPTH} folders deep; the image may be corrupt",
            entry.name
        );
    }
    Ok(())
}

fn scan_image_entries(fs: &mut dyn Filesystem, entries: &[FileEntry]) -> Result<(usize, u64)> {
    let mut files = 0usize;
    let mut bytes = 0u64;
    for entry in entries {
        if entry.is_directory() {
            too_deep(entry)?;
            let children = fs
                .list_directory(entry)
                .with_context(|| format!("listing '{}'", entry.name))?;
            let (f, b) = scan_image_entries(fs, &children)?;
            files += f;
            bytes += b;
        } else if entry.is_file() {
            files += 1;
            bytes = bytes.saturating_add(entry.size);
        }
    }
    Ok((files, bytes))
}

fn scan_host_entries(entries: &[FileEntry]) -> (usize, u64) {
    let mut files = 0usize;
    let mut bytes = 0u64;
    for entry in entries {
        let path = PathBuf::from(&entry.path);
        if entry.is_directory() {
            let (f, b) = scan_host_dir(&path);
            files += f;
            bytes += b;
        } else if entry.is_file() {
            files += 1;
            bytes = bytes.saturating_add(entry.size);
        }
    }
    (files, bytes)
}

fn scan_host_dir(dir: &Path) -> (usize, u64) {
    let mut files = 0usize;
    let mut bytes = 0u64;
    let Ok(rd) = std::fs::read_dir(dir) else {
        return (files, bytes);
    };
    for dent in rd.flatten() {
        let Ok(meta) = dent.path().symlink_metadata() else {
            continue;
        };
        let ft = meta.file_type();
        if ft.is_dir() {
            let (f, b) = scan_host_dir(&dent.path());
            files += f;
            bytes += b;
        } else if ft.is_file() {
            files += 1;
            bytes = bytes.saturating_add(meta.len());
        }
    }
    (files, bytes)
}

/// Extract image `entries` into `dest_dir` through the `rb-fsexporter` crate: folders recursed,
/// forks per `fork_mode`, symlinks and special files left out, `on_conflict` per file. A failed
/// entry is put to `ask`'s user (skip, skip all, stop); without one it stops the copy.
fn copy_image_entries_to_host(
    fs: &mut dyn Filesystem,
    entries: &[FileEntry],
    dest_dir: &Path,
    fork_mode: ResourceForkMode,
    on_conflict: OnConflict,
    status: &Arc<Mutex<HostCopyStatus>>,
    ask: Option<&crate::model::job::JobCtx>,
) -> Result<usize> {
    let mut opts = rb_fsexporter::Options::new(fork_mode);
    opts.symlinks = rb_fsexporter::Symlinks::Skip;
    opts.on_error = rb_fsexporter::OnError::Stop;
    opts.existing = match on_conflict {
        OnConflict::Replace => rb_fsexporter::Existing::Overwrite,
        OnConflict::Skip => rb_fsexporter::Existing::Skip,
        OnConflict::Fail => rb_fsexporter::Existing::Fail,
    };
    let mut host = CopyHost {
        status,
        count: 0,
        asker: crate::model::extract::ErrorAsker::new(ask, status),
    };
    for entry in entries {
        let Err(e) = rb_fsexporter::extract(fs, entry, dest_dir, &opts, &mut host) else {
            continue;
        };
        if e.is::<rb_fsexporter::Cancelled>() || is_cancelled(status) {
            return Err(cancelled_err());
        }
        if host.asker.stopped() {
            break;
        }
        let e = e.context(format!("extracting '{}'", entry.name));
        match host.asker.decide(entry.path.as_str(), &e) {
            None => return Err(e),
            Some(rb_fsexporter::ErrorChoice::Stop) => break,
            Some(_) => host.asker.skipped(entry.path.as_str(), &e),
        }
    }
    Ok(host.count)
}

/// An image-to-host copy as the extractor's host, reporting through the copy status.
struct CopyHost<'a> {
    status: &'a Arc<Mutex<HostCopyStatus>>,
    count: usize,
    asker: crate::model::extract::ErrorAsker<'a>,
}

impl rb_fsexporter::Host for CopyHost<'_> {
    fn cancelled(&self) -> bool {
        is_cancelled(self.status)
    }

    fn started(&mut self, entry: &FileEntry) {
        if let Ok(mut g) = self.status.lock() {
            g.current_file = entry.path.clone();
        }
    }

    fn wrote(&mut self, entry: &FileEntry, _bytes: u64, _total: &rb_fsexporter::Summary) {
        self.count += 1;
        if let Ok(mut g) = self.status.lock() {
            g.copied = self.count;
            g.bytes_done = g.bytes_done.saturating_add(entry.size);
        }
    }

    fn on_error(
        &mut self,
        entry: &FileEntry,
        err: &anyhow::Error,
    ) -> Option<rb_fsexporter::ErrorChoice> {
        self.asker.decide(entry.path.as_str(), err)
    }

    fn failed(&mut self, entry: &FileEntry, err: &anyhow::Error) {
        self.asker.skipped(entry.path.as_str(), err);
    }

    fn special(&mut self, entry: &FileEntry) {
        self.asker.special(entry);
    }

    fn exists(&mut self, path: &Path) {
        note_skipped(self.status, path, "already exists");
    }
}

/// Copy host `entries` into `dest_dir`, recursing directories.
fn copy_host_entries_to_host(
    entries: &[FileEntry],
    dest_dir: &Path,
    on_conflict: OnConflict,
    status: &Arc<Mutex<HostCopyStatus>>,
) -> Result<usize> {
    let mut count = 0;
    // A destination inside a source folder recursed without end, and a file
    // copied onto itself was truncated before it was read.
    let dest_canon = dest_dir
        .canonicalize()
        .unwrap_or_else(|_| dest_dir.to_path_buf());
    for entry in entries {
        if is_cancelled(status) {
            return Err(cancelled_err());
        }
        let src = PathBuf::from(&entry.path);
        let dst = dest_dir.join(&entry.name);
        let src_canon = src.canonicalize().unwrap_or_else(|_| src.clone());
        if dest_canon == src_canon.parent().unwrap_or(&src_canon) {
            bail!("{} is already in {}", entry.name, dest_dir.display());
        }
        if entry.is_directory() && dest_canon.starts_with(&src_canon) {
            bail!(
                "cannot copy {} into itself ({})",
                src.display(),
                dest_dir.display()
            );
        }
        if entry.is_directory() {
            copy_host_dir(&src, &dst, on_conflict, &mut count, status)?;
        } else if entry.is_file() {
            if !resolve_host_conflict(&dst, on_conflict, status)? {
                continue;
            }
            if let Ok(mut g) = status.lock() {
                g.current_file = entry.path.clone();
            }
            let bytes = std::fs::copy(&src, &dst)
                .with_context(|| format!("copying {} -> {}", src.display(), dst.display()))?;
            count += 1;
            if let Ok(mut g) = status.lock() {
                g.copied = count;
                g.bytes_done = g.bytes_done.saturating_add(bytes);
            }
        } else {
            note_skipped(status, &src, "not a regular file or directory");
        }
    }
    Ok(count)
}

/// Recurse into `src`, mirroring its file tree under `dst`. `count` is the
/// single running total across the whole batch — each file bump feeds both
/// the caller's return value and the progress modal's `copied` counter. Kept
/// as one counter (not one per level) so the modal shows a monotonically
/// increasing "N of M" instead of double-counting subdirectories.
fn copy_host_dir(
    src: &Path,
    dst: &Path,
    on_conflict: OnConflict,
    count: &mut usize,
    status: &Arc<Mutex<HostCopyStatus>>,
) -> Result<()> {
    std::fs::create_dir_all(dst).with_context(|| format!("creating {}", dst.display()))?;
    for dent in std::fs::read_dir(src)
        .with_context(|| format!("reading {}", src.display()))?
        .flatten()
    {
        if is_cancelled(status) {
            return Err(cancelled_err());
        }
        let meta = match dent.path().symlink_metadata() {
            Ok(m) => m,
            Err(_) => continue,
        };
        let ft = meta.file_type();
        let child_dst = dst.join(dent.file_name());
        if ft.is_dir() {
            copy_host_dir(&dent.path(), &child_dst, on_conflict, count, status)?;
        } else if ft.is_file() {
            if !resolve_host_conflict(&child_dst, on_conflict, status)? {
                continue;
            }
            if let Ok(mut g) = status.lock() {
                g.current_file = dent.path().display().to_string();
            }
            let bytes = std::fs::copy(dent.path(), &child_dst)
                .with_context(|| format!("copying {}", dent.path().display()))?;
            *count += 1;
            if let Ok(mut g) = status.lock() {
                g.copied = *count;
                g.bytes_done = g.bytes_done.saturating_add(bytes);
            }
        } else if ft.is_symlink() {
            note_skipped(status, &dent.path(), "symlink");
        } else {
            note_skipped(status, &dent.path(), "special file");
        }
    }
    Ok(())
}

/// Join a `/`-rooted remote parent path with a child name.
#[cfg(feature = "remote")]
fn join_remote(parent: &str, name: &str) -> String {
    if parent.is_empty() || parent == "/" {
        format!("/{name}")
    } else {
        format!("{}/{name}", parent.trim_end_matches('/'))
    }
}

/// Upload image-volume `entries` onto a remote daemon's host filesystem under
/// `dest_parent`, recursing directories and preserving resource forks per
/// `fork_mode`. Each file is materialized locally with [`export_file_with_fork`]
/// (so every fork mode — AppleDouble sidecar, MacBinary, BinHex, … — is
/// honored) and its produced file(s) are streamed to the daemon. The remote
/// analog of [`copy_image_entries_to_host`]. `dest_parent` must already exist on
/// the daemon (it is the pane's current directory); nested dirs are created as
/// the walk descends.
#[cfg(feature = "remote")]
fn upload_image_entries_to_remote_host(
    fs: &mut dyn Filesystem,
    entries: &[FileEntry],
    conn: &mut RemoteConnection,
    dest_parent: &str,
    fork_mode: ResourceForkMode,
    on: OnConflict,
    status: &Arc<Mutex<HostCopyStatus>>,
) -> Result<usize> {
    let mut count = 0;
    for entry in entries {
        if is_cancelled(status) {
            return Err(cancelled_err());
        }
        if entry.is_directory() {
            too_deep(entry)?;
            // An image folder named `..` or holding `/` must not reach outside `dest_parent` (MCM-007).
            let name = fs_mac::resource_fork::sanitize_filename(&entry.name);
            let sub = join_remote(dest_parent, &name);
            conn.mkdir_host(&sub)
                .with_context(|| format!("creating remote directory '{}'", entry.name))?;
            let children = fs
                .list_directory(entry)
                .with_context(|| format!("listing '{}'", entry.name))?;
            count += upload_image_entries_to_remote_host(
                fs, &children, conn, &sub, fork_mode, on, status,
            )?;
        } else if entry.is_file() {
            if let Ok(mut g) = status.lock() {
                g.current_file = entry.path.clone();
            }
            // Materialize the file (+ any fork sidecar) locally, then stream
            // whatever export produced to the daemon.
            let temp = tempfile::tempdir().context("staging remote upload")?;
            fs_mac::fork_export::export_file_with_fork(
                fs,
                entry,
                temp.path(),
                &safe_name(entry),
                fork_mode,
            )
            .with_context(|| format!("encoding '{}'", entry.name))?;
            if upload_dir_files_to_remote(conn, temp.path(), dest_parent, on, status)? {
                count += 1;
            }
            if let Ok(mut g) = status.lock() {
                g.copied = count;
                g.bytes_done = g.bytes_done.saturating_add(entry.size);
            }
        }
    }
    Ok(count)
}

/// Upload every regular file directly inside `dir` to `dest_parent` on the
/// daemon. Non-recursive: [`export_file_with_fork`] writes a flat set (the data
/// fork plus at most one sidecar) into a fresh temp dir.
#[cfg(feature = "remote")]
fn upload_dir_files_to_remote(
    conn: &mut RemoteConnection,
    dir: &Path,
    dest_parent: &str,
    on: OnConflict,
    status: &Arc<Mutex<HostCopyStatus>>,
) -> Result<bool> {
    let files: Vec<(String, PathBuf)> = std::fs::read_dir(dir)?
        .flatten()
        .filter(|d| d.file_type().map(|t| t.is_file()).unwrap_or(false))
        .map(|d| {
            (
                join_remote(dest_parent, &d.file_name().to_string_lossy()),
                d.path(),
            )
        })
        .collect();
    // One entry's encoded files (data and sidecar) are skipped or refused together.
    if on != OnConflict::Replace {
        if let Some((dest, _)) = files
            .iter()
            .find(|(d, _)| matches!(conn.host_stat(d), Ok((true, _))))
        {
            if on == OnConflict::Fail {
                bail!("{dest} already exists on the daemon");
            }
            note_skipped(status, Path::new(dest), "already exists");
            return Ok(false);
        }
    }
    for (dest, src) in &files {
        conn.write_host_file(dest, src, true)
            .with_context(|| format!("uploading '{dest}'"))?;
    }
    Ok(!files.is_empty())
}

/// Write one file to the daemon under the conflict policy: uploads always forced before, so the
/// daemon's existing files were replaced without the review local copies get (MCM-002).
#[cfg(feature = "remote")]
fn put_remote(
    conn: &mut RemoteConnection,
    dest: &str,
    src: &Path,
    on: OnConflict,
    status: &Arc<Mutex<HostCopyStatus>>,
) -> Result<bool> {
    if on != OnConflict::Replace && matches!(conn.host_stat(dest), Ok((true, _))) {
        if on == OnConflict::Fail {
            bail!("{dest} already exists on the daemon");
        }
        note_skipped(status, Path::new(dest), "already exists");
        return Ok(false);
    }
    conn.write_host_file(dest, src, true)?;
    Ok(true)
}

/// Upload host `entries` (local paths) onto the daemon's host FS under
/// `dest_parent`, recursing directories. The remote analog of
/// [`copy_host_entries_to_host`]. Local host files are plain (no fork encoding);
/// any AppleDouble `._name` siblings already on disk copy through as files.
#[cfg(feature = "remote")]
fn upload_host_entries_to_remote_host(
    entries: &[FileEntry],
    conn: &mut RemoteConnection,
    dest_parent: &str,
    on: OnConflict,
    status: &Arc<Mutex<HostCopyStatus>>,
) -> Result<usize> {
    let mut count = 0;
    for entry in entries {
        if is_cancelled(status) {
            return Err(cancelled_err());
        }
        let src = PathBuf::from(&entry.path);
        let dest = join_remote(dest_parent, &entry.name);
        if entry.is_directory() {
            conn.mkdir_host(&dest)
                .with_context(|| format!("creating remote directory '{}'", entry.name))?;
            upload_host_dir_to_remote(&src, &dest, conn, &mut count, on, status)?;
        } else if entry.is_file() {
            if let Ok(mut g) = status.lock() {
                g.current_file = entry.path.clone();
            }
            if !put_remote(conn, &dest, &src, on, status)
                .with_context(|| format!("uploading '{}'", entry.name))?
            {
                continue;
            }
            count += 1;
            if let Ok(mut g) = status.lock() {
                g.copied = count;
                g.bytes_done = g.bytes_done.saturating_add(entry.size);
            }
        }
    }
    Ok(count)
}

/// Recurse a local directory `src`, mirroring its tree under the remote `dest`
/// path. Mirrors [`copy_host_dir`] over the wire; `count` is the single running
/// file total the progress modal reads.
#[cfg(feature = "remote")]
fn upload_host_dir_to_remote(
    src: &Path,
    dest: &str,
    conn: &mut RemoteConnection,
    count: &mut usize,
    on: OnConflict,
    status: &Arc<Mutex<HostCopyStatus>>,
) -> Result<()> {
    for dent in std::fs::read_dir(src)
        .with_context(|| format!("reading {}", src.display()))?
        .flatten()
    {
        if is_cancelled(status) {
            return Err(cancelled_err());
        }
        let meta = match dent.path().symlink_metadata() {
            Ok(m) => m,
            Err(_) => continue,
        };
        let ft = meta.file_type();
        let name = dent.file_name().to_string_lossy().into_owned();
        let child_dest = join_remote(dest, &name);
        if ft.is_symlink() {
            note_skipped(status, &dent.path(), "symlink");
        } else if !ft.is_dir() && !ft.is_file() {
            note_skipped(status, &dent.path(), "special file");
        } else if ft.is_dir() {
            conn.mkdir_host(&child_dest)
                .with_context(|| format!("creating remote directory '{name}'"))?;
            upload_host_dir_to_remote(&dent.path(), &child_dest, conn, count, on, status)?;
        } else if ft.is_file() {
            if let Ok(mut g) = status.lock() {
                g.current_file = dent.path().display().to_string();
            }
            if !put_remote(conn, &child_dest, &dent.path(), on, status)
                .with_context(|| format!("uploading {}", dent.path().display()))?
            {
                continue;
            }
            *count += 1;
            if let Ok(mut g) = status.lock() {
                g.copied = *count;
                g.bytes_done = g.bytes_done.saturating_add(meta.len());
            }
        }
    }
    Ok(())
}

/// Synchronously upload host `entries` (local paths) onto the daemon at `addr`
/// under `dest_parent`, recursing directories. The blocking entry point the TUI
/// uses (the GUI drives the async [`HostCopyJob::HostToRemoteHost`] job instead).
#[cfg(feature = "remote")]
pub fn upload_host_entries_to_remote(
    entries: &[FileEntry],
    addr: &str,
    dest_parent: &str,
) -> Result<usize> {
    let mut conn =
        RemoteConnection::connect(addr).context("connecting to the destination daemon")?;
    let status = Arc::new(Mutex::new(HostCopyStatus::default()));
    upload_host_entries_to_remote_host(
        entries,
        &mut conn,
        dest_parent,
        OnConflict::Replace,
        &status,
    )
}

/// Synchronously upload image-volume `entries` (read through `fs`) onto the
/// daemon at `addr` under `dest_parent`, preserving resource forks per
/// `fork_mode`. The blocking entry point the TUI uses (the GUI drives the async
/// [`HostCopyJob::ImageToRemoteHost`] job instead).
#[cfg(feature = "remote")]
pub fn upload_fs_entries_to_remote(
    fs: &mut dyn Filesystem,
    entries: &[FileEntry],
    addr: &str,
    dest_parent: &str,
    fork_mode: ResourceForkMode,
) -> Result<usize> {
    let mut conn =
        RemoteConnection::connect(addr).context("connecting to the destination daemon")?;
    let status = Arc::new(Mutex::new(HostCopyStatus::default()));
    upload_image_entries_to_remote_host(
        fs,
        entries,
        &mut conn,
        dest_parent,
        fork_mode,
        OnConflict::Replace,
        &status,
    )
}

/// Write the queue as a job, continuing past failed items; progress counts bytes (or edits when none).
pub fn apply_in_job(
    session: &BrowseSession,
    edits: &[StagedEdit],
    job: &crate::model::job::JobCtx,
) -> Result<ApplyOutcome> {
    job.set_can_cancel(false);
    job.set_phase("Writing...");
    apply_edits_reporting(session, edits, true, job_progress(edits, job))
}

/// A per-edit callback that reports bytes written (or edits done when none carry bytes).
fn job_progress<'a>(
    edits: &[StagedEdit],
    job: &'a crate::model::job::JobCtx,
) -> impl FnMut(EditProgress<'_>) + 'a {
    use crate::model::job::{Progress, Unit};
    let bytes_total = edits_total_bytes(edits);
    let count = edits.len() as u64;
    let mut bytes_done = 0u64;
    move |p: EditProgress<'_>| {
        if let StagedEdit::AddFile { size, .. } = p.edit {
            bytes_done = bytes_done.saturating_add(*size);
        }
        job.set_phase(format!("Writing {}", edit_label(p.edit)));
        let (done, total, unit) = if bytes_total > 0 {
            (bytes_done, bytes_total, Unit::Bytes)
        } else {
            (p.index as u64 + 1, count, Unit::Items)
        };
        job.set_progress(Progress::Determinate { done, total, unit });
    }
}

/// Send a remote image's staged edits as a job; the daemon keeps what landed if one fails.
#[cfg(feature = "remote")]
pub fn remote_apply_in_job(
    addr: &str,
    image_path: &str,
    partition: Option<crate::model::img_at::PartSelector>,
    edits: &[StagedEdit],
    job: &crate::model::job::JobCtx,
) -> Result<ApplyOutcome> {
    job.set_can_cancel(false);
    job.set_phase("Uploading...");
    let note = remote_apply(addr, image_path, partition, edits, job_progress(edits, job))?;
    Ok(ApplyOutcome {
        applied_indices: (0..edits.len()).collect(),
        note,
        ..Default::default()
    })
}

/// A 4-byte HFS OSType as the string the daemon's `StageUpload` carries. Lossy
/// for high-bit bytes, matching the CLI `put` path's text round-trip.
#[cfg(feature = "remote")]
fn os4_to_string(code: &[u8; 4]) -> String {
    String::from_utf8_lossy(code).into_owned()
}

/// Apply a remote destination pane's staged edits over the Family-F
/// write path (`OpenSession` → `StageUpload` / `StageMkdir` / `StageDelete` → `Apply`).
///
/// A remote pane has no local [`BrowseSession`]: the daemon holds the image open
/// and resolves the partition server-side, so this connects a fresh
/// `RemoteSession` bound to the same `(image_path, partition)` the pane is
/// browsing. Copies, new folders and deletes are carried — the protocol has no
/// rename / metadata verbs yet. Each carries its source's metadata
/// ([`WireMeta`](crate::remote::protocol::WireMeta)); a daemon too old to read
/// it still takes the data, and the returned note says what was lost.
/// The caller rejects a queue containing any other edit before spawning; this
/// re-checks defensively and, on any staging error, closes the session so
/// nothing is half-applied (Apply is what commits).
#[cfg(feature = "remote")]
fn remote_apply(
    addr: &str,
    image_path: &str,
    partition: Option<crate::model::img_at::PartSelector>,
    edits: &[StagedEdit],
    mut on_progress: impl FnMut(EditProgress<'_>),
) -> Result<Option<String>> {
    use crate::remote::protocol::{WireMeta, CAP_METADATA};
    use crate::remote::RemoteSession;
    let mut session = RemoteSession::connect(addr).context("connecting to the daemon")?;
    let sid = session
        .open_session(image_path, partition)
        .context("opening a remote write session")?;
    let mut carries_meta = false;
    let staged = (|| -> Result<()> {
        // Before any upload, so an old daemon costs nothing.
        if edits.iter().any(is_delete) {
            session.require_delete()?;
        }
        for (index, edit) in edits.iter().enumerate() {
            match edit {
                StagedEdit::AddFile {
                    parent,
                    name,
                    host_path,
                    resource_fork,
                    hfs_type_override,
                    hfs_creator_override,
                    prodos_type,
                    prodos_aux,
                    dates,
                    source,
                    on_conflict,
                    size: _,
                } => {
                    let mut meta = WireMeta::for_copy(source.as_deref(), dates.as_ref());
                    carries_meta |= meta.is_some();
                    if prodos_type.is_some() || prodos_aux.is_some() {
                        let m = meta.get_or_insert_with(Default::default);
                        m.prodos_file_type = prodos_type.or(m.prodos_file_type);
                        m.aux_type = prodos_aux.or(m.aux_type);
                    }
                    let force = matches!(on_conflict, OnConflict::Replace);
                    let type_code = hfs_type_override
                        .as_ref()
                        .or_else(|| resource_fork.as_ref().and_then(|r| r.type_code.as_ref()))
                        .copied();
                    let creator_code = hfs_creator_override
                        .as_ref()
                        .or_else(|| resource_fork.as_ref().and_then(|r| r.creator_code.as_ref()))
                        .copied();
                    // The raw bytes ride in the metadata; the text is for a daemon without it.
                    if type_code.is_some() || creator_code.is_some() {
                        let m = meta.get_or_insert_with(Default::default);
                        m.type_code = type_code;
                        m.creator_code = creator_code;
                    }
                    // The fork bytes, not just the codes lifted off them: a
                    // classic Mac file with only its data fork is inert, so a
                    // copy that drops the fork is not a copy. This used to read
                    // `resource_fork` for type/creator and discard the rest.
                    let fork_bytes = resource_fork.as_ref().map(|r| r.data.as_slice());
                    session
                        .stage_upload_with_fork(
                            sid,
                            &wire_parent_path(&parent.path),
                            name,
                            host_path,
                            force,
                            type_code.as_ref().map(os4_to_string),
                            creator_code.as_ref().map(os4_to_string),
                            fork_bytes,
                            meta,
                        )
                        .with_context(|| format!("uploading {name}"))?;
                }
                StagedEdit::CreateDirectory {
                    parent,
                    name,
                    dates,
                    source,
                } => {
                    let meta = WireMeta::for_copy(source.as_deref(), dates.as_ref());
                    carries_meta |= meta.is_some();
                    session
                        .stage_mkdir(sid, &wire_parent_path(&parent.path), name, meta)
                        .with_context(|| format!("creating directory {name}"))?;
                }
                StagedEdit::DeleteEntry { parent, entry }
                | StagedEdit::DeleteRecursive { parent, entry } => {
                    let recursive = matches!(edit, StagedEdit::DeleteRecursive { .. });
                    session
                        .stage_delete(sid, &wire_parent_path(&parent.path), &entry.name, recursive)
                        .with_context(|| format!("deleting {}", entry.name))?;
                }
                _ => {
                    return Err(anyhow::anyhow!(
                        "renames and metadata changes can't be applied to a remote image yet"
                    ));
                }
            }
            on_progress(EditProgress { index, edit });
        }
        session.apply(sid).context("applying the remote edits")?;
        Ok(())
    })();
    // Always release the session + staging blobs, even on error.
    let _ = session.close_session(sid);
    staged?;
    Ok((carries_meta && !session.offers(CAP_METADATA)).then(|| {
        "the daemon is too old to keep dates, permissions and attributes; update rb-cli there"
            .to_string()
    }))
}

/// True for the edits [`remote_apply`] can send.
pub fn remote_carries(edit: &StagedEdit) -> bool {
    matches!(
        edit,
        StagedEdit::AddFile { .. } | StagedEdit::CreateDirectory { .. }
    ) || is_delete(edit)
}

fn is_delete(edit: &StagedEdit) -> bool {
    matches!(
        edit,
        StagedEdit::DeleteEntry { .. } | StagedEdit::DeleteRecursive { .. }
    )
}

/// The daemon parses `\` as an escape, so a literal backslash in a Mac name must be doubled.
#[cfg(feature = "remote")]
fn wire_parent_path(path: &str) -> String {
    path.replace('\\', "\\\\")
}

/// Synchronously apply `edits` ([`remote_carries`]) to the remote image
/// at `(image_path, partition)` on the daemon at `addr`, over the Family-F
/// stage->apply path. The blocking entry point the TUI uses; the GUI drives the
/// [`remote_apply_in_job`] instead.
#[cfg(feature = "remote")]
pub fn apply_edits_to_remote_image(
    addr: &str,
    image_path: &str,
    partition: Option<crate::model::img_at::PartSelector>,
    edits: &[StagedEdit],
) -> Result<()> {
    remote_apply(addr, image_path, partition, edits, |_| {}).map(|_| ())
}

crate::model::worker::finished_with_error!(HostCopyStatus, StageCopyStatus);

#[cfg(test)]
mod tests {
    use super::*;

    /// MCM-002: the upload's review sees the names it will write, whatever their case.
    #[test]
    fn remote_conflicts_use_the_written_names_and_ignore_case() {
        let file = FileEntry::new_file("README".into(), "/README".into(), 4, 0);
        let dir = FileEntry::new_directory("Docs".into(), "/Docs".into(), 0);
        let existing = vec!["readme".to_string(), "docs".to_string()];
        let hits = remote_copy_conflicts(&[file.clone(), dir], &existing, None);
        assert_eq!(
            hits,
            vec!["README".to_string()],
            "folders merge; files conflict"
        );
        let hqx = remote_copy_conflicts(
            &[file],
            &["README.hqx".to_string()],
            Some(ResourceForkMode::BinHex),
        );
        assert_eq!(
            hqx,
            vec!["README.hqx".to_string()],
            "BinHex writes README.hqx"
        );
    }

    #[test]
    fn stage_host_for_reads_prodos_suffixes_and_keeps_forks_to_hfs() {
        let dir = tempfile::tempdir().unwrap();
        let file = dir.path().join("PROG#060800");
        std::fs::write(&file, b"x").unwrap();
        let host = FileEntry::new_file("PROG#060800".into(), file.display().to_string(), 1, 0);
        let root = FileEntry::root();
        let named =
            |fs: &str| match &stage_host_for(std::slice::from_ref(&host), &root, fs).edits[0] {
                StagedEdit::AddFile {
                    name,
                    prodos_type,
                    prodos_aux,
                    ..
                } => (name.clone(), *prodos_type, *prodos_aux),
                other => panic!("{other:?}"),
            };
        assert_eq!(named("ProDOS"), ("PROG".into(), Some(0x06), Some(0x0800)));
        assert_eq!(named("FAT16"), ("PROG#060800".into(), None, None));
    }
    use disk_core::entry::FileEntry;

    /// X12: a host copy wrote over existing files without asking. The
    /// preflight names them and the copy honours Skip and Overwrite.
    #[test]
    fn host_copy_sees_existing_files_and_honours_the_choice() {
        let tmp = tempfile::tempdir().unwrap();
        let src = tmp.path().join("src");
        let dst = tmp.path().join("dst");
        std::fs::create_dir_all(&src).unwrap();
        std::fs::create_dir_all(dst.join("sub")).unwrap();
        std::fs::write(src.join("a.txt"), b"new").unwrap();
        std::fs::write(src.join("b.txt"), b"fresh").unwrap();
        std::fs::create_dir_all(src.join("sub")).unwrap();
        std::fs::write(dst.join("a.txt"), b"old").unwrap();

        let entries = vec![
            FileEntry::new_file(
                "a.txt".into(),
                src.join("a.txt").display().to_string(),
                3,
                0,
            ),
            FileEntry::new_file(
                "b.txt".into(),
                src.join("b.txt").display().to_string(),
                5,
                0,
            ),
            FileEntry::new_directory("sub".into(), src.join("sub").display().to_string(), 0),
        ];
        // Only a.txt collides; a directory merging into a directory does not.
        assert_eq!(
            host_copy_conflicts(&entries, &dst, None),
            vec!["a.txt".to_string()]
        );

        let status = Arc::new(Mutex::new(HostCopyStatus::default()));
        let n = copy_host_entries_to_host(&entries, &dst, OnConflict::Skip, &status).unwrap();
        assert_eq!(n, 1, "only b.txt is written");
        assert_eq!(std::fs::read(dst.join("a.txt")).unwrap(), b"old");
        assert_eq!(std::fs::read(dst.join("b.txt")).unwrap(), b"fresh");
        assert_eq!(status.lock().unwrap().skipped.len(), 1);

        let status = Arc::new(Mutex::new(HostCopyStatus::default()));
        copy_host_entries_to_host(&entries, &dst, OnConflict::Replace, &status).unwrap();
        assert_eq!(std::fs::read(dst.join("a.txt")).unwrap(), b"new");
        assert!(status.lock().unwrap().skipped.is_empty());

        let err = copy_host_entries_to_host(&entries, &dst, OnConflict::Fail, &status).unwrap_err();
        assert!(format!("{err:#}").contains("already exists"), "{err:#}");
    }

    /// A blank flat HFS image on disk with `/Existing` (file) and `/Plug-ins` (folder).
    fn hfs_session() -> (tempfile::NamedTempFile, BrowseSession) {
        use disk_core::filesystem::{
            CreateDirectoryOptions, CreateFileOptions, EditableFilesystem,
        };
        let mut img = fs_mac::hfs::create_blank_hfs(8 << 20, 4096, "Dest").unwrap();
        let file = tempfile::Builder::new().suffix(".hfv").tempfile().unwrap();
        {
            let mut fs =
                fs_mac::hfs::HfsFilesystem::open(std::io::Cursor::new(&mut img), 0).unwrap();
            let root = fs.root().unwrap();
            let mut data: &[u8] = b"old";
            fs.create_file(
                &root,
                "Existing",
                &mut data,
                3,
                &CreateFileOptions::default(),
            )
            .unwrap();
            fs.create_directory(&root, "Plug-ins", &CreateDirectoryOptions::default())
                .unwrap();
            fs.sync_metadata().unwrap();
        }
        std::fs::write(file.path(), &img).unwrap();
        let session = BrowseSession {
            source_path: Some(file.path().to_path_buf()),
            partition_type_string: Some("Apple_HFS".into()),
            ..Default::default()
        };
        (file, session)
    }

    fn add(parent: &str, name: &str, host: &Path) -> StagedEdit {
        StagedEdit::AddFile {
            source: None,
            parent: FileEntry::new_directory(String::new(), parent.into(), 0),
            name: name.into(),
            host_path: host.to_path_buf(),
            size: 3,
            prodos_type: None,
            prodos_aux: None,
            resource_fork: None,
            hfs_type_override: None,
            hfs_creator_override: None,
            dates: None,
            on_conflict: OnConflict::Fail,
        }
    }

    fn mkdir(parent: &str, name: &str) -> StagedEdit {
        StagedEdit::CreateDirectory {
            source: None,
            parent: FileEntry::new_directory(String::new(), parent.into(), 0),
            name: name.into(),
            dates: None,
        }
    }

    /// The reported shape: a big copy with one bad item must not strand the rest.
    #[test]
    fn keep_going_apply_lands_everything_but_the_failures() {
        let (_img, session) = hfs_session();
        let host = tempfile::NamedTempFile::new().unwrap();
        std::fs::write(host.path(), b"abc").unwrap();
        let edits = vec![
            mkdir("/Plug-ins", "Acquire/Export"),
            add("/Plug-ins/Acquire/Export", "Anti-Aliased PICT", host.path()),
            add("/", "Existing", host.path()), // conflict, OnConflict::Fail
            mkdir("/", "Existing"),            // blocked by the file
            add("/Existing", "inside", host.path()),
            add("/", "After", host.path()),
        ];
        let outcome = apply_edits_reporting(&session, &edits, true, |_| {}).unwrap();
        assert_eq!(outcome.applied_indices, [0, 1, 5]);
        let failed: Vec<usize> = outcome.failed.iter().map(|f| f.index).collect();
        assert_eq!(failed, [2, 3, 4]);
        assert!(
            outcome.failed[2].error.contains("could not be created"),
            "{:?}",
            outcome.failed[2]
        );
        assert!(outcome.stopped_at.is_none());

        // Stop-on-error keeps the old contract: nothing after the first failure runs.
        let (_img2, session2) = hfs_session();
        let outcome = apply_edits_reporting(&session2, &edits, false, |_| {}).unwrap();
        assert_eq!(outcome.applied_indices, [0, 1]);
        assert_eq!(outcome.stopped_at, Some(3));

        let mut queue = crate::model::edit_queue::EditQueue::new();
        for e in edits {
            queue.push(e);
        }
        queue.remove_indices(&[0, 1, 5]);
        assert_eq!(queue.len(), 3);
    }

    fn run_apply_queue(session: &BrowseSession, edits: Vec<StagedEdit>, check: bool) -> QueueApply {
        let session = session.clone();
        let job = crate::model::job::Job::spawn(
            "apply",
            Arc::new(crate::model::job::NoNotify),
            move |job| Ok(apply_queue(&session, edits, check, job)),
        );
        job.wait();
        job.take_result().unwrap()
    }

    #[test]
    fn apply_queue_asks_first_stops_at_a_failure_and_reports_the_volume() {
        let (_img, session) = hfs_session();
        let host = tempfile::NamedTempFile::new().unwrap();
        std::fs::write(host.path(), b"abc").unwrap();

        // A name collision is found before anything is written, and the edits come back.
        match run_apply_queue(&session, vec![add("/", "Existing", host.path())], true) {
            QueueApply::Conflicts { edits, conflicts } => {
                assert_eq!(edits.len(), 1);
                assert_eq!(
                    conflicts,
                    [("/Existing".to_string(), "Existing".to_string())]
                );
            }
            _ => panic!("expected the conflict"),
        }

        // Without the check, the run stops at the failing add and reports where.
        let edits = vec![
            mkdir("/", "First"),
            add("/", "Existing", host.path()),
            add("/", "After", host.path()),
        ];
        match run_apply_queue(&session, edits, false) {
            QueueApply::Applied {
                edits,
                outcome,
                volume,
            } => {
                assert_eq!(edits.len(), 3);
                assert_eq!(outcome.applied_indices, [0]);
                assert_eq!(outcome.failed[0].index, 1);
                assert!(volume.is_none());
            }
            _ => panic!("expected an applied run"),
        }

        // A clean run reads the volume back.
        match run_apply_queue(&session, vec![add("/", "New", host.path())], true) {
            QueueApply::Applied {
                outcome, volume, ..
            } => {
                assert!(outcome.failed.is_empty());
                let v = volume.expect("volume details after a clean apply");
                assert!(v.used > 0 && v.total >= v.used);
            }
            _ => panic!("expected an applied run"),
        }
    }

    #[test]
    fn apply_queue_keeps_the_edits_staged_when_the_source_will_not_open() {
        let session = BrowseSession {
            source_path: Some(PathBuf::from("/nonexistent/disk.hfv")),
            partition_type_string: Some("Apple_HFS".into()),
            ..Default::default()
        };
        match run_apply_queue(&session, vec![mkdir("/", "x")], false) {
            QueueApply::Failed {
                edits,
                message,
                restage,
            } => {
                assert_eq!(edits.len(), 1);
                assert!(restage);
                assert!(
                    message.starts_with("Error opening filesystem:"),
                    "{message}"
                );
            }
            _ => panic!("expected a failure"),
        }
    }

    #[test]
    fn preflight_finds_conflicts_blocked_and_missing_folders() {
        let (_img, session) = hfs_session();
        let host = tempfile::NamedTempFile::new().unwrap();
        let edits = vec![
            add("/", "EXISTING", host.path()), // HFS folds case: a conflict
            mkdir("/", "Existing"),            // a file holds the name
            add("/Gone", "x", host.path()),    // no such folder, none staged
            mkdir("/Plug-ins", "New"),
            add("/Plug-ins/New", "ok", host.path()), // parent created by the queue
        ];
        let p = preflight_apply(&session, &edits).unwrap();
        assert_eq!(p.fs_type, "HFS");
        assert_eq!(
            p.scan.conflicts,
            [("/EXISTING".to_string(), "EXISTING".to_string())]
        );
        assert_eq!(p.scan.blocked_folders, ["/Existing"]);
        assert_eq!(p.scan.missing_folders, ["/Gone"]);
        assert!(!p.is_clean());
        // Three 3-byte files plus two folders, each rounded to one 4 KiB-or-larger block.
        assert!(p.bytes_needed >= 5 * 512, "{}", p.bytes_needed);
        assert_eq!(p.shortfall(), 0);
    }

    /// Build a blank FAT12 floppy on disk with one file, then apply a staged
    /// delete-plus-add batch through `apply_edits` and confirm the result lands.
    #[test]
    fn apply_edits_deletes_and_adds_on_a_real_image() {
        use disk_core::filesystem::CreateFileOptions;
        use std::fs::OpenOptions;
        use std::io::Cursor;

        // Seed image: KEEP.TXT + GONE.TXT at the root.
        let flat = fs_pc::fat::create_blank_fat(737280, Some("OPS")).unwrap();
        let tmp = tempfile::Builder::new().suffix(".img").tempfile().unwrap();
        std::fs::write(tmp.path(), &flat).unwrap();
        {
            let f = OpenOptions::new()
                .read(true)
                .write(true)
                .open(tmp.path())
                .unwrap();
            let mut efs = crate::fs::open_editable_filesystem(f, 0, 0x01, None).unwrap();
            let root = efs.root().unwrap();
            for name in ["KEEP.TXT", "GONE.TXT"] {
                let mut data = Cursor::new(b"x".to_vec());
                efs.create_file(&root, name, &mut data, 1, &CreateFileOptions::default())
                    .unwrap();
            }
            efs.sync_metadata().unwrap();
        }

        // A host file to import.
        let host = tempfile::NamedTempFile::new().unwrap();
        std::fs::write(host.path(), b"new contents").unwrap();

        let session = BrowseSession {
            source_path: Some(tmp.path().to_path_buf()),
            partition_type: 0x01,
            ..Default::default()
        };

        // Resolve the live entries to delete.
        let mut fs = session.open().unwrap();
        let root = fs.root().unwrap();
        let gone = fs
            .list_directory(&root)
            .unwrap()
            .into_iter()
            .find(|e| e.name == "GONE.TXT")
            .unwrap();
        drop(fs);

        let edits = vec![
            StagedEdit::DeleteEntry {
                parent: root.clone(),
                entry: gone,
            },
            StagedEdit::AddFile {
                source: None,
                parent: FileEntry::root(),
                name: "ADDED.TXT".to_string(),
                host_path: host.path().to_path_buf(),
                size: 12,
                prodos_type: None,
                prodos_aux: None,
                resource_fork: None,
                hfs_type_override: None,
                hfs_creator_override: None,
                dates: None,
                on_conflict: crate::fs::replace::OnConflict::Fail,
            },
        ];
        apply_edits(&session, &edits).expect("apply");

        // Re-open: GONE.TXT removed, ADDED.TXT present, KEEP.TXT untouched.
        let mut fs = session.open().unwrap();
        let root = fs.root().unwrap();
        let names: Vec<String> = fs
            .list_directory(&root)
            .unwrap()
            .into_iter()
            .map(|e| e.name)
            .collect();
        assert!(names.iter().any(|n| n == "KEEP.TXT"), "{names:?}");
        assert!(names.iter().any(|n| n == "ADDED.TXT"), "{names:?}");
        assert!(!names.iter().any(|n| n == "GONE.TXT"), "{names:?}");
    }

    /// A staged `Rename` applied through `apply_edits` renames the entry in
    /// place on a real FAT image (the M6.3 staging path).
    #[test]
    fn apply_edits_renames_in_place_on_a_real_image() {
        use disk_core::filesystem::CreateFileOptions;
        use std::fs::OpenOptions;
        use std::io::Cursor;

        let flat = fs_pc::fat::create_blank_fat(737280, Some("REN")).unwrap();
        let tmp = tempfile::Builder::new().suffix(".img").tempfile().unwrap();
        std::fs::write(tmp.path(), &flat).unwrap();
        {
            let f = OpenOptions::new()
                .read(true)
                .write(true)
                .open(tmp.path())
                .unwrap();
            let mut efs = crate::fs::open_editable_filesystem(f, 0, 0x01, None).unwrap();
            let root = efs.root().unwrap();
            let mut data = Cursor::new(b"keep my bytes".to_vec());
            efs.create_file(
                &root,
                "BEFORE.TXT",
                &mut data,
                13,
                &CreateFileOptions::default(),
            )
            .unwrap();
            efs.sync_metadata().unwrap();
        }

        let session = BrowseSession {
            source_path: Some(tmp.path().to_path_buf()),
            partition_type: 0x01,
            ..Default::default()
        };

        let mut fs = session.open().unwrap();
        let root = fs.root().unwrap();
        let before = fs
            .list_directory(&root)
            .unwrap()
            .into_iter()
            .find(|e| e.name == "BEFORE.TXT")
            .unwrap();
        drop(fs);

        let edits = vec![StagedEdit::Rename {
            parent: FileEntry::root(),
            entry: before,
            new_name: "After File.txt".to_string(),
        }];
        apply_edits(&session, &edits).expect("apply rename");

        let mut fs = session.open().unwrap();
        let root = fs.root().unwrap();
        let entries = fs.list_directory(&root).unwrap();
        let renamed = entries
            .iter()
            .find(|e| e.name == "After File.txt")
            .expect("renamed entry present");
        assert!(!entries.iter().any(|e| e.name == "BEFORE.TXT"));
        assert_eq!(
            &fs.read_file(renamed, usize::MAX).unwrap(),
            b"keep my bytes"
        );
    }

    /// Image -> image copy: stage a file and a directory subtree from one FAT
    /// volume, apply onto a blank one, and confirm the whole subtree lands.
    #[test]
    fn stage_copy_recreates_a_subtree_on_another_volume() {
        use disk_core::filesystem::{CreateDirectoryOptions, CreateFileOptions};
        use std::fs::OpenOptions;
        use std::io::Cursor;

        // Source: /TOP.TXT and /SUB/INNER.TXT.
        let src_flat = fs_pc::fat::create_blank_fat(737280, Some("SRC")).unwrap();
        let src_img = tempfile::Builder::new().suffix(".img").tempfile().unwrap();
        std::fs::write(src_img.path(), &src_flat).unwrap();
        {
            let f = OpenOptions::new()
                .read(true)
                .write(true)
                .open(src_img.path())
                .unwrap();
            let mut efs = crate::fs::open_editable_filesystem(f, 0, 0x01, None).unwrap();
            let root = efs.root().unwrap();
            let mut top = Cursor::new(b"top".to_vec());
            efs.create_file(&root, "TOP.TXT", &mut top, 3, &CreateFileOptions::default())
                .unwrap();
            efs.create_directory(&root, "SUB", &CreateDirectoryOptions::default())
                .unwrap();
            let sub = efs
                .list_directory(&root)
                .unwrap()
                .into_iter()
                .find(|e| e.name == "SUB")
                .unwrap();
            let mut inner = Cursor::new(b"inner!".to_vec());
            efs.create_file(
                &sub,
                "INNER.TXT",
                &mut inner,
                6,
                &CreateFileOptions::default(),
            )
            .unwrap();
            efs.sync_metadata().unwrap();
        }

        // Destination: a blank FAT volume.
        let dst_flat = fs_pc::fat::create_blank_fat(737280, Some("DST")).unwrap();
        let dst_img = tempfile::Builder::new().suffix(".img").tempfile().unwrap();
        std::fs::write(dst_img.path(), &dst_flat).unwrap();
        let dst_session = BrowseSession {
            source_path: Some(dst_img.path().to_path_buf()),
            partition_type: 0x01,
            ..Default::default()
        };

        // Stage a copy of [TOP.TXT, SUB] into the destination root.
        let src_session = BrowseSession {
            source_path: Some(src_img.path().to_path_buf()),
            partition_type: 0x01,
            ..Default::default()
        };
        let mut src_fs = src_session.open().unwrap();
        let src_root = src_fs.root().unwrap();
        let to_copy: Vec<FileEntry> = src_fs.list_directory(&src_root).unwrap();
        assert_eq!(to_copy.len(), 2);

        let temp = tempfile::tempdir().unwrap();
        let edits = stage_copy(
            src_fs.as_mut(),
            &to_copy,
            &FileEntry::root(),
            temp.path(),
            false,
        )
        .expect("stage");
        drop(src_fs);

        apply_edits(&dst_session, &edits).expect("apply copy");

        // Destination now mirrors the source tree.
        let mut fs = dst_session.open().unwrap();
        let root = fs.root().unwrap();
        let names: Vec<String> = fs
            .list_directory(&root)
            .unwrap()
            .into_iter()
            .map(|e| e.name)
            .collect();
        assert!(names.iter().any(|n| n == "TOP.TXT"), "{names:?}");
        let sub = fs
            .list_directory(&root)
            .unwrap()
            .into_iter()
            .find(|e| e.name == "SUB")
            .expect("SUB copied");
        let inner: Vec<String> = fs
            .list_directory(&sub)
            .unwrap()
            .into_iter()
            .map(|e| e.name)
            .collect();
        assert!(inner.iter().any(|n| n == "INNER.TXT"), "{inner:?}");
    }

    /// QNX 2 -> QNX 2: a copy keeps the ICON attribute letters and owners, dates on or off.
    #[test]
    fn a_qnx2_copy_keeps_permissions_and_owners() {
        let blank = |path: &Path| {
            let mut f = std::fs::File::create(path).unwrap();
            f.set_len(2000 * 512).unwrap();
            qnx2fs::format(&mut f, 0, 2000).unwrap();
        };
        let dir = tempfile::tempdir().unwrap();
        let src = dir.path().join("src.img");
        blank(&src);
        let attrs = |attr: u8| qnx2fs::Attributes {
            attr,
            group_perms: 0x09,
            other_perms: 0x09,
            member: 5,
            group: 3,
            date: [0x5242, 1000],
        };
        {
            let img = std::fs::read(&src).unwrap();
            let mut vol = qnx2fs::Volume::open(std::io::Cursor::new(img), 0).unwrap();
            let with = |a: u8| qnx2fs::NewEntry {
                attributes: Some(attrs(a)),
                ..Default::default()
            };
            vol.mkdir("/bin", &with(0x35)).unwrap();
            vol.put("/bin/prog", b"run me", &with(0x1F)).unwrap();
            vol.put("/notes", b"text", &with(0x13)).unwrap();
            // Writing /bin/prog restamped /bin as now; pin it so "now" on the copy differs.
            let bin = vol.lookup("/bin").unwrap();
            vol.set_attributes(&bin, attrs(0x35)).unwrap();
            std::fs::write(&src, vol.into_inner().into_inner()).unwrap();
        }
        let src_date = |path: &str| {
            let img = std::fs::read(&src).unwrap();
            let mut vol = qnx2fs::Volume::open(std::io::Cursor::new(img), 0).unwrap();
            vol.lookup(path).unwrap().attributes().date
        };
        let session = |path: &Path| BrowseSession {
            source_path: Some(path.to_path_buf()),
            partition_type_string: Some("QNX2".into()),
            ..Default::default()
        };
        for keep_dates in [true, false] {
            let dst = dir.path().join(format!("dst-{keep_dates}.img"));
            blank(&dst);
            let mut src_fs = session(&src).open().unwrap();
            let root = src_fs.root().unwrap();
            let entries = src_fs.list_directory(&root).unwrap();
            let entries: Vec<FileEntry> =
                entries.into_iter().filter(|e| e.name != "bitmap").collect();
            let temp = tempfile::tempdir().unwrap();
            let edits = stage_copy(
                src_fs.as_mut(),
                &entries,
                &FileEntry::root(),
                temp.path(),
                keep_dates,
            )
            .unwrap();
            drop(src_fs);
            apply_edits(&session(&dst), &edits).unwrap();
            let img = std::fs::read(&dst).unwrap();
            let mut vol = qnx2fs::Volume::open(std::io::Cursor::new(img), 0).unwrap();
            for (path, attr) in [("/bin", 0x35u8), ("/bin/prog", 0x1F), ("/notes", 0x13)] {
                let e = vol.lookup(path).unwrap();
                let a = e.attributes();
                assert_eq!(
                    (
                        a.attr & !0x20,
                        a.group_perms,
                        a.other_perms,
                        a.member,
                        a.group
                    ),
                    (attr & !0x20, 0x09, 0x09, 5, 3),
                    "{path} with keep_dates = {keep_dates}"
                );
                // The checkbox decides only the date.
                assert_eq!(a.date == src_date(path), keep_dates, "{path} date");
            }
        }
    }

    /// "Keep original dates" off still carries permissions, owners and attributes, on every family.
    #[test]
    fn a_copy_without_dates_keeps_permissions_and_attributes() {
        use crate::model::format::{format_to_file, FormatOptions, FsKind};
        let dir = tempfile::tempdir().unwrap();
        // (kind, size, session type byte, session type string, how to set and read it back)
        type Set = fn(&mut disk_core::filesystem::CreateFileOptions);
        type Get = fn(&FileEntry) -> String;
        type Case = (FsKind, u64, u8, Option<&'static str>, Set, Get);
        let cases: [Case; 3] = [
            (
                FsKind::Ext,
                4 * 1024 * 1024,
                0x83,
                None,
                |o| {
                    o.mode = Some(0o100750);
                    o.uid = Some(1234);
                    o.gid = Some(56);
                },
                |e| format!("{:o} {:?} {:?}", e.mode.unwrap() & 0o7777, e.uid, e.gid),
            ),
            (
                FsKind::Fat,
                1440 * 1024,
                0x01,
                None,
                |o| o.dos_attributes = Some(0x01 | 0x02 | 0x20),
                |e| format!("{:?}", e.dos_attributes.map(|a| a & 0x27)),
            ),
            (
                FsKind::Affs,
                880 * 1024,
                0,
                Some("DOS\\1"),
                |o| {
                    o.amiga_protection = Some(0x0000_00A5);
                    o.amiga_comment = Some("kept".into());
                },
                |e| format!("{:?} {:?}", e.amiga_protection, e.amiga_comment),
            ),
        ];
        for (kind, size, ty, ty_str, set, get) in cases {
            let session = |name: &str| {
                let path = dir.path().join(format!("{}-{name}.img", kind.id()));
                format_to_file(&path, size, kind, &FormatOptions::default()).unwrap();
                BrowseSession {
                    source_path: Some(path),
                    partition_type: ty,
                    partition_type_string: ty_str.map(str::to_string),
                    ..Default::default()
                }
            };
            let (src, dst) = (session("src"), session("dst"));
            {
                let (mut efs, commit) = src.open_editable().unwrap();
                let root = efs.root().unwrap();
                let mut opts = disk_core::filesystem::CreateFileOptions::default();
                set(&mut opts);
                let mut data = std::io::Cursor::new(b"run".to_vec());
                efs.create_file(&root, "PROG", &mut data, 3, &opts).unwrap();
                efs.sync_metadata().unwrap();
                drop(efs);
                commit.commit().unwrap();
            }
            let mut src_fs = src.open().unwrap();
            let root = src_fs.root().unwrap();
            let prog: Vec<FileEntry> = src_fs
                .list_directory(&root)
                .unwrap()
                .into_iter()
                .filter(|e| e.name == "PROG")
                .collect();
            let want = get(&prog[0]);
            let temp = tempfile::tempdir().unwrap();
            let edits = stage_copy(
                src_fs.as_mut(),
                &prog,
                &FileEntry::root(),
                temp.path(),
                false,
            )
            .unwrap();
            drop(src_fs);
            apply_edits(&dst, &edits).unwrap();
            let mut fs = dst.open().unwrap();
            let root = fs.root().unwrap();
            let copied = fs
                .list_directory(&root)
                .unwrap()
                .into_iter()
                .find(|e| e.name == "PROG")
                .unwrap();
            assert_eq!(get(&copied), want, "{}", kind.id());
        }
    }

    /// Staged copies of `names` in `src`'s root, onto `dst`, replacing what is there.
    fn copy_over(src: &BrowseSession, names: &[&str], dst: &BrowseSession) -> Vec<FileEntry> {
        let mut fs = src.open().unwrap();
        let root = fs.root().unwrap();
        let mut list = fs.list_directory(&root).unwrap();
        list.retain(|e| names.contains(&e.name.as_str()));
        let temp = tempfile::tempdir().unwrap();
        let mut edits =
            stage_copy(fs.as_mut(), &list, &FileEntry::root(), temp.path(), true).unwrap();
        for e in &mut edits {
            if let StagedEdit::AddFile { on_conflict, .. } = e {
                *on_conflict = OnConflict::Replace;
            }
        }
        apply_edits(dst, &edits).unwrap();
        let mut fs = dst.open().unwrap();
        let root = fs.root().unwrap();
        fs.list_directory(&root).unwrap()
    }

    fn blank_session(dir: &Path, name: &str, kind: crate::model::format::FsKind) -> BrowseSession {
        use crate::model::format::{format_to_file, FormatOptions, FsKind as K};
        let (size, ty, ty_str) = match kind {
            K::Ext => (4 << 20, 0x83, None),
            K::Hfs => (4 << 20, 0, Some("Apple_HFS")),
            K::Affs => (880 << 10, 0, Some("DOS\\1")),
            _ => (4 << 20, 0, None),
        };
        let path = dir.join(name);
        let opts = FormatOptions {
            label: "VOL".into(),
            ..Default::default()
        };
        format_to_file(&path, size, kind, &opts).unwrap();
        BrowseSession {
            source_path: Some(path),
            partition_type: ty,
            partition_type_string: ty_str.map(str::to_string),
            ..Default::default()
        }
    }

    fn add_file(on: &BrowseSession, opts: &disk_core::filesystem::CreateFileOptions) {
        let (mut efs, commit) = on.open_editable().unwrap();
        let root = efs.root().unwrap();
        let mut data = std::io::Cursor::new(b"x".to_vec());
        efs.create_file(&root, "F", &mut data, 1, opts).unwrap();
        efs.sync_metadata().unwrap();
        drop(efs);
        commit.commit().unwrap();
    }

    /// ProDOS keeps its storage type in `mode`; on ext that made an inode of no file type.
    #[test]
    fn a_prodos_file_copied_to_ext_is_a_regular_file() {
        use crate::model::format::FsKind;
        let dir = tempfile::tempdir().unwrap();
        let src = blank_session(dir.path(), "p.img", FsKind::Prodos);
        add_file(&src, &Default::default());
        let dst = blank_session(dir.path(), "e.img", FsKind::Ext);
        let list = copy_over(&src, &["F"], &dst);
        let f = list.iter().find(|e| e.name == "F").unwrap();
        assert!(f.is_file());
        assert_eq!(f.mode, Some(0o100644));
    }

    /// A copy that replaces a file takes the source's empty flags and comment, not the old file's.
    #[test]
    fn a_replacing_copy_does_not_inherit_flags_or_comments() {
        use crate::model::format::FsKind;
        use disk_core::filesystem::CreateFileOptions;
        let dir = tempfile::tempdir().unwrap();
        for kind in [FsKind::Hfs, FsKind::Affs] {
            let src = blank_session(dir.path(), &format!("{}-s.img", kind.id()), kind);
            add_file(&src, &Default::default());
            let dst = blank_session(dir.path(), &format!("{}-d.img", kind.id()), kind);
            let old = CreateFileOptions {
                finder_flags: Some(0x4000),
                amiga_comment: Some("old note".into()),
                ..Default::default()
            };
            add_file(&dst, &old);
            let list = copy_over(&src, &["F"], &dst);
            let f = list.iter().find(|e| e.name == "F").unwrap();
            assert_eq!(f.finder_flags.unwrap_or(0), 0, "{}", kind.id());
            assert_eq!(f.amiga_comment, None, "{}", kind.id());
        }
    }

    /// host -> image: stage real host files (a file + a subtree) onto an image
    /// queue and apply; the tree must land on the volume.
    #[test]
    fn stage_host_to_image_recreates_a_subtree() {
        // Host tree: base/TOP.TXT and base/SUB/INNER.TXT.
        let base = tempfile::tempdir().unwrap();
        std::fs::write(base.path().join("TOP.TXT"), b"top").unwrap();
        std::fs::create_dir(base.path().join("SUB")).unwrap();
        std::fs::write(base.path().join("SUB").join("INNER.TXT"), b"inner!").unwrap();

        let host_entries = host_children(&base.path().to_string_lossy()).unwrap();
        assert_eq!(host_entries.len(), 2);

        let edits = stage_host_to_image(&host_entries, &FileEntry::root()).edits;

        // Apply onto a blank FAT image.
        let flat = fs_pc::fat::create_blank_fat(737280, Some("DST")).unwrap();
        let dst = tempfile::Builder::new().suffix(".img").tempfile().unwrap();
        std::fs::write(dst.path(), &flat).unwrap();
        let session = BrowseSession {
            source_path: Some(dst.path().to_path_buf()),
            partition_type: 0x01,
            ..Default::default()
        };
        apply_edits(&session, &edits).expect("apply host->image");

        let mut fs = session.open().unwrap();
        let root = fs.root().unwrap();
        let kids = fs.list_directory(&root).unwrap();
        assert!(kids.iter().any(|e| e.name == "TOP.TXT"), "{kids:?}");
        let sub = kids.into_iter().find(|e| e.name == "SUB").expect("SUB");
        assert!(fs
            .list_directory(&sub)
            .unwrap()
            .iter()
            .any(|e| e.name == "INNER.TXT"));
    }

    /// image -> host: extract a file + subtree from a FAT volume to a host dir.
    #[test]
    fn copy_image_to_host_extracts_tree() {
        use disk_core::filesystem::{CreateDirectoryOptions, CreateFileOptions};
        use std::fs::OpenOptions;
        use std::io::Cursor;

        let flat = fs_pc::fat::create_blank_fat(737280, Some("SRC")).unwrap();
        let img = tempfile::Builder::new().suffix(".img").tempfile().unwrap();
        std::fs::write(img.path(), &flat).unwrap();
        {
            let f = OpenOptions::new()
                .read(true)
                .write(true)
                .open(img.path())
                .unwrap();
            let mut efs = crate::fs::open_editable_filesystem(f, 0, 0x01, None).unwrap();
            let root = efs.root().unwrap();
            let mut top = Cursor::new(b"hello".to_vec());
            efs.create_file(&root, "A.TXT", &mut top, 5, &CreateFileOptions::default())
                .unwrap();
            efs.create_directory(&root, "D", &CreateDirectoryOptions::default())
                .unwrap();
            let d = efs
                .list_directory(&root)
                .unwrap()
                .into_iter()
                .find(|e| e.name == "D")
                .unwrap();
            let mut inner = Cursor::new(b"deep".to_vec());
            efs.create_file(&d, "B.TXT", &mut inner, 4, &CreateFileOptions::default())
                .unwrap();
            efs.sync_metadata().unwrap();
        }

        let session = BrowseSession {
            source_path: Some(img.path().to_path_buf()),
            partition_type: 0x01,
            ..Default::default()
        };
        let mut fs = session.open().unwrap();
        let root = fs.root().unwrap();
        let entries = fs.list_directory(&root).unwrap();

        let out = tempfile::tempdir().unwrap();
        let status = Arc::new(Mutex::new(HostCopyStatus::default()));
        let n = copy_image_entries_to_host(
            fs.as_mut(),
            &entries,
            out.path(),
            ResourceForkMode::DataForkOnly,
            OnConflict::Replace,
            &status,
            None,
        )
        .expect("extract");
        assert_eq!(n, 2);
        assert_eq!(std::fs::read(out.path().join("A.TXT")).unwrap(), b"hello");
        assert_eq!(
            std::fs::read(out.path().join("D").join("B.TXT")).unwrap(),
            b"deep"
        );
    }

    /// A destination inside the source recursed forever; a file copied onto
    /// itself was truncated before it was read.
    #[test]
    fn copy_host_to_host_refuses_to_copy_into_itself() {
        let src = tempfile::tempdir().unwrap();
        std::fs::create_dir(src.path().join("dir")).unwrap();
        std::fs::write(src.path().join("dir").join("g.txt"), b"more").unwrap();
        std::fs::write(src.path().join("f.txt"), b"data").unwrap();
        let entries = host_children(&src.path().to_string_lossy()).unwrap();
        let status = Arc::new(Mutex::new(HostCopyStatus::default()));

        let dir_entry: Vec<FileEntry> = entries
            .iter()
            .filter(|e| e.name == "dir")
            .cloned()
            .collect();
        let inside = src.path().join("dir");
        assert!(
            copy_host_entries_to_host(&dir_entry, &inside, OnConflict::Replace, &status).is_err()
        );
        assert_eq!(
            std::fs::read(src.path().join("dir").join("g.txt")).unwrap(),
            b"more"
        );

        let file_entry: Vec<FileEntry> = entries
            .iter()
            .filter(|e| e.name == "f.txt")
            .cloned()
            .collect();
        assert!(
            copy_host_entries_to_host(&file_entry, src.path(), OnConflict::Replace, &status)
                .is_err()
        );
        assert_eq!(std::fs::read(src.path().join("f.txt")).unwrap(), b"data");
    }

    /// host -> host: copy a file and a directory subtree between host folders.
    #[test]
    fn copy_host_to_host_copies_tree() {
        let src = tempfile::tempdir().unwrap();
        std::fs::write(src.path().join("f.txt"), b"data").unwrap();
        std::fs::create_dir(src.path().join("dir")).unwrap();
        std::fs::write(src.path().join("dir").join("g.txt"), b"more").unwrap();

        let entries = host_children(&src.path().to_string_lossy()).unwrap();
        let dest = tempfile::tempdir().unwrap();
        let status = Arc::new(Mutex::new(HostCopyStatus::default()));
        let n = copy_host_entries_to_host(&entries, dest.path(), OnConflict::Replace, &status)
            .expect("copy");
        assert_eq!(n, 2);
        assert_eq!(std::fs::read(dest.path().join("f.txt")).unwrap(), b"data");
        assert_eq!(
            std::fs::read(dest.path().join("dir").join("g.txt")).unwrap(),
            b"more"
        );
    }
}
