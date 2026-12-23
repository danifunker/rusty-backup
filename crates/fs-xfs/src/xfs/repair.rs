//! XFS conservative repair (the write side of `docs/xfs_edit_and_repair.md`).
//!
//! This module implements `EditableFilesystem::repair` for XFS. The first
//! slice (**R4**) is the only repair that is fully self-verifiable without
//! the free-space btree rebuild: rewriting a damaged per-AG **superblock
//! replica** from the authoritative primary.
//!
//! Why R4 first: it touches nothing structural — every allocation group
//! begins with a copy of the superblock, and the geometry fields in those
//! copies must match the primary exactly. Corruption there is repaired by a
//! straight field copy, and the fix is provable by re-running the verifier
//! (and, externally, `xfs_repair -n` via `scripts/xfs-oracle.sh`).
//!
//! The editable surface's mutations (create, delete, rename, permissions, owner) live in
//! `edit.rs`. Every mutation and repair first refuses a volume whose features the editor
//! does not maintain ([`XfsSuperblock::edit_blocker`]: finobt, rmapbt, reflink, sparse
//! inodes, bigtime, dir1, ...).
//!
//! Behavioural reference: `xfs_repair`, validated against `xfs_repair -n`.

use std::io::{Read, Seek, SeekFrom, Write};

use byteorder::{BigEndian, ByteOrder};

use super::ag::{XfsAgf, XfsAgi};
use super::log_replay::{replay_log, zero_log, ReplayOutcome};
use super::sb::XfsSuperblock;
use super::{read_at_aligned, XfsFilesystem};
use disk_core::entry::FileEntry;
use disk_core::filesystem::{
    CreateDirectoryOptions, CreateFileOptions, EditStatus, EditableFilesystem, FilesystemError,
};
use disk_core::fsck::RepairReport;

/// Geometry fields replicated into every AG superblock, as
/// `(start, end, name)` byte ranges within the sb sector. These are exactly
/// the fields the verifier's `check_sb_replica` compares; the inode-pointer
/// fields (rootino/rbmino/rsumino/quota) are intentionally excluded because
/// XFS leaves them NULLFSINO in secondaries.
const GEOM_FIELDS: &[(usize, usize, &str)] = &[
    (4, 8, "blocksize"),
    (8, 16, "dblocks"),
    (84, 88, "agblocks"),
    (88, 92, "agcount"),
    (104, 106, "inodesize"),
];

impl<R: Read + Write + Seek + Send> XfsFilesystem<R> {
    /// R4: rewrite damaged secondary-superblock geometry from the primary.
    ///
    /// Each AG (1..agcount) carries a superblock copy. For every copy whose
    /// replicated geometry fields disagree with the primary, copy those exact
    /// fields back and write the sector. Inode-pointer and counter fields are
    /// left untouched (secondaries legitimately differ there). Per-AG and
    /// independent, so a mid-run write error leaves the volume no worse than
    /// before and is re-detected on the next verifier pass.
    pub(crate) fn run_repair(&mut self) -> Result<RepairReport, FilesystemError> {
        let mut report = RepairReport {
            fixes_applied: Vec::new(),
            fixes_failed: Vec::new(),
            unrepairable_count: 0,
        };

        let sb = self.superblock().clone();
        let sectsize = sb.sectsize as u64;
        let agblocks = sb.agblocks as u64;
        let blocksize = sb.blocksize as u64;

        // Authoritative primary superblock sector (AG 0, sector 0).
        let mut primary = vec![0u8; sectsize as usize];
        read_at_aligned(
            &mut self.reader,
            self.partition_offset,
            sectsize,
            &mut primary,
        )?;

        let mut sec = vec![0u8; sectsize as usize];
        for agno in 1..sb.agcount as u64 {
            let ag_byte = self.partition_offset + agno * agblocks * blocksize;
            if read_at_aligned(&mut self.reader, ag_byte, sectsize, &mut sec).is_err() {
                report
                    .fixes_failed
                    .push(format!("AG {agno}: could not read secondary superblock"));
                continue;
            }

            // Only repair a sector that is still a parseable XFS superblock —
            // pure geometry corruption. A trashed-magic secondary needs full
            // regeneration (a later phase), so flag it unrepairable here.
            if XfsSuperblock::parse(&sec).is_err() {
                report.unrepairable_count += 1;
                report.fixes_failed.push(format!(
                    "AG {agno}: secondary superblock unreadable; needs full regeneration"
                ));
                continue;
            }

            let mut changed: Vec<&str> = Vec::new();
            for &(start, end, name) in GEOM_FIELDS {
                if sec[start..end] != primary[start..end] {
                    sec[start..end].copy_from_slice(&primary[start..end]);
                    changed.push(name);
                }
            }
            if changed.is_empty() {
                continue;
            }

            // v5 secondary SBs have an `sb_crc` at byte 224 — re-stamp before
            // the write so a geometry-only patch doesn't invalidate the
            // checksum.
            if sb.is_v5() {
                super::v5_crc::stamp_superblock(&mut sec);
            }

            self.reader.seek(SeekFrom::Start(ag_byte))?;
            match self.reader.write_all(&sec) {
                Ok(()) => report.fixes_applied.push(format!(
                    "AG {agno}: rewrote superblock {} from primary",
                    changed.join(", ")
                )),
                Err(e) => report
                    .fixes_failed
                    .push(format!("AG {agno}: superblock write failed: {e}")),
            }
        }

        self.reader.flush()?;
        Ok(report)
    }

    /// R4b: recompute the AGF/AGI summary counters from the btrees and rewrite
    /// them if the cached values are wrong.
    ///
    /// `agf_freeblks` is recomputed by summing the free-space btree; `agi_count`
    /// and `agi_freecount` from the inode btree. These are cached summaries —
    /// the btrees themselves are authoritative — so a straight overwrite is
    /// safe and self-verifiable (re-run the verifier; xfs_repair -n agrees).
    /// Field offsets within the AGF/AGI sectors per the on-disk layout:
    /// AGF freeblks @ 52..56; AGI count @ 16..20, freecount @ 28..32.
    pub(crate) fn run_repair_summaries(&mut self) -> Result<RepairReport, FilesystemError> {
        let mut report = RepairReport {
            fixes_applied: Vec::new(),
            fixes_failed: Vec::new(),
            unrepairable_count: 0,
        };
        let sb = self.superblock().clone();
        let sectsize = sb.sectsize as u64;
        let agblocks = sb.agblocks as u64;
        let blocksize = sb.blocksize as u64;

        for agno in 0..sb.agcount as u64 {
            let expected_len = if agno == sb.agcount as u64 - 1 {
                sb.dblocks - agno * agblocks
            } else {
                agblocks
            };
            let ag_byte = self.partition_offset + agno * agblocks * blocksize;
            let agf_byte = ag_byte + sectsize;
            let agi_byte = ag_byte + 2 * sectsize;

            // --- AGF freeblks ---
            let mut agf = vec![0u8; sectsize as usize];
            if read_at_aligned(&mut self.reader, agf_byte, sectsize, &mut agf).is_ok() {
                if let Ok(parsed) = XfsAgf::parse(&agf) {
                    match self.freesp_block_total(&sb, agno, parsed.bno_root, expected_len) {
                        Ok(correct) if correct != parsed.freeblks as u64 => {
                            BigEndian::write_u32(&mut agf[52..56], correct as u32);
                            if sb.is_v5() {
                                super::v5_crc::stamp_agf(&mut agf, &sb);
                            }
                            self.write_sector(agf_byte, &agf, &mut report, agno, "AGF freeblks");
                        }
                        Ok(_) => {}
                        // Tree too damaged to walk: the structural rebuild
                        // (R2) runs after R4b and will both rebuild it and set
                        // the correct summary, so this is not a failure — skip
                        // quietly rather than reporting an alarming error.
                        Err(_) => {}
                    }
                }
            }

            // --- AGI count / freecount ---
            let mut agi = vec![0u8; sectsize as usize];
            if read_at_aligned(&mut self.reader, agi_byte, sectsize, &mut agi).is_ok() {
                if let Ok(parsed) = XfsAgi::parse(&agi) {
                    match self.inode_count_freecount(&sb, agno, parsed.root, expected_len) {
                        Ok((count, freecount))
                            if count != parsed.count || freecount != parsed.freecount =>
                        {
                            BigEndian::write_u32(&mut agi[16..20], count);
                            BigEndian::write_u32(&mut agi[28..32], freecount);
                            if sb.is_v5() {
                                super::v5_crc::stamp_agi(&mut agi, &sb);
                            }
                            self.write_sector(agi_byte, &agi, &mut report, agno, "AGI count");
                        }
                        Ok(_) => {}
                        // Tree too damaged to walk: R3 (inobt) runs after R4b
                        // and will rebuild it and set the correct AGI summary,
                        // so skip quietly rather than reporting a failure.
                        Err(_) => {}
                    }
                }
            }
        }
        self.reader.flush()?;
        Ok(report)
    }

    /// Write a full sector at `byte_off`, recording success/failure.
    fn write_sector(
        &mut self,
        byte_off: u64,
        data: &[u8],
        report: &mut RepairReport,
        agno: u64,
        what: &str,
    ) {
        if self.reader.seek(SeekFrom::Start(byte_off)).is_err() {
            report
                .fixes_failed
                .push(format!("AG {agno}: seek for {what} failed"));
            return;
        }
        match self.reader.write_all(data) {
            Ok(()) => report
                .fixes_applied
                .push(format!("AG {agno}: rewrote {what} from btree")),
            Err(e) => report
                .fixes_failed
                .push(format!("AG {agno}: {what} write failed: {e}")),
        }
    }

    /// Sum free blocks across all AGFs → free bytes. Used by `free_space`.
    fn free_bytes(&mut self) -> Result<u64, FilesystemError> {
        let sb = self.superblock().clone();
        let sectsize = sb.sectsize as u64;
        let agblocks = sb.agblocks as u64;
        let blocksize = sb.blocksize as u64;
        // AGF is sector 1 of each AG; read sb+AGF (2 sectors) per AG.
        let span = 2 * sectsize;
        let mut buf = vec![0u8; span as usize];
        let mut free_blocks: u64 = 0;
        for agno in 0..sb.agcount as u64 {
            let ag_byte = self.partition_offset + agno * agblocks * blocksize;
            read_at_aligned(&mut self.reader, ag_byte, span, &mut buf)?;
            let agf = XfsAgf::parse(&buf[sectsize as usize..])?;
            free_blocks += agf.freeblks as u64;
        }
        Ok(free_blocks * blocksize)
    }
}

impl<R: Read + Write + Seek + Send> XfsFilesystem<R> {
    /// Refuse any change to a volume whose features the editor does not maintain.
    fn ensure_editable(&mut self) -> Result<(), FilesystemError> {
        if let Some(why) = self.superblock().edit_blocker() {
            return Err(FilesystemError::Unsupported(why));
        }
        self.ensure_log_clean()
    }

    /// Replay a dirty log, as a mount would; `None` when it was already clean.
    fn replay_dirty_log(&mut self) -> Result<Option<RepairReport>, FilesystemError> {
        if !matches!(self.log_state()?, super::log::LogState::Dirty { .. }) {
            return Ok(None);
        }
        let sb = self.superblock().clone();
        let r = match replay_log(&mut self.reader, self.partition_offset, &sb)? {
            ReplayOutcome::Clean => {
                self.log = Some(super::log::LogState::Clean);
                return Ok(None);
            }
            ReplayOutcome::Unrecoverable(why) => {
                return Err(FilesystemError::Unsupported(format!(
                    "this XFS was not cleanly unmounted and its log cannot be replayed ({why}); \
                     discarding the log (`rb-cli fsck --repair --discard-log`, or xfs_repair -L) \
                     makes it usable but loses the changes the log holds"
                )))
            }
            ReplayOutcome::Replayed(r) => r,
        };
        self.reader.flush()?;
        self.reload_superblock()?;
        let mut fix = format!(
            "log: replayed {} committed transactions ({} buffers, {} inodes, {} inode chunks)",
            r.transactions, r.buffers, r.inodes, r.inode_chunks
        );
        if r.quotas > 0 {
            fix.push_str(&format!(", {} quota records", r.quotas));
        }
        if r.quota_recount {
            fix.push_str("; quotas will be recounted on the next quota mount");
        }
        if r.incomplete > 0 {
            fix.push_str(&format!(
                "; dropped {} that never committed, as a mount does",
                r.incomplete
            ));
        }
        let mut report = RepairReport {
            fixes_applied: vec![fix],
            fixes_failed: Vec::new(),
            unrepairable_count: 0,
        };
        if r.unfinished_frees > 0 {
            let line = format!("log: {} unfinished extent frees", r.unfinished_frees);
            if self.superblock().edit_blocker().is_some() {
                // No free-space rebuild runs on this volume, so those blocks stay leaked.
                report.unrepairable_count += 1;
                report.fixes_failed.push(format!(
                    "{line}: their blocks stay allocated until xfs_repair rebuilds the free space"
                ));
            } else {
                report
                    .fixes_applied
                    .push(format!("{line} left to the free-space rebuild"));
            }
        }
        Ok(Some(report))
    }

    /// Throw the log away (`xfs_repair -L`), losing every change it holds that is not on disk.
    pub fn discard_log(&mut self) -> Result<(), FilesystemError> {
        let sb = self.superblock().clone();
        zero_log(&mut self.reader, self.partition_offset, &sb)?;
        self.reader.flush()?;
        self.reload_superblock()
    }

    /// Refuse to write while the log holds transactions a mount would replay over our changes.
    fn ensure_log_clean(&mut self) -> Result<(), FilesystemError> {
        match self.log_state()? {
            super::log::LogState::Dirty { head_lsn } => Err(FilesystemError::Unsupported(format!(
                "this XFS was not cleanly unmounted (log head at cycle {}, block {}); mount it \
                 or run xfs_repair on its own system first, or the replay would undo edits",
                head_lsn >> 32,
                head_lsn & 0xFFFF_FFFF
            ))),
            _ => Ok(()),
        }
    }
}

impl<R: Read + Write + Seek + Send> EditableFilesystem for XfsFilesystem<R> {
    fn as_filesystem(&self) -> &dyn disk_core::filesystem::Filesystem {
        self
    }
    fn as_filesystem_mut(&mut self) -> &mut dyn disk_core::filesystem::Filesystem {
        self
    }
    fn create_file(
        &mut self,
        parent: &FileEntry,
        name: &str,
        data: &mut dyn std::io::Read,
        data_len: u64,
        options: &CreateFileOptions,
    ) -> Result<FileEntry, FilesystemError> {
        self.ensure_editable()?;
        let mode = ((options.mode.unwrap_or(0o644) & 0o7777) | 0o100000) as u16;
        let uid = options.uid.unwrap_or(0);
        let gid = options.gid.unwrap_or(0);
        let ino = self.do_create_file(
            parent.location,
            name,
            data,
            data_len,
            mode,
            uid,
            gid,
            options.unix_times,
        )?;
        self.child_entry(&parent.path, name.to_string(), ino)
    }

    fn create_directory(
        &mut self,
        parent: &FileEntry,
        name: &str,
        options: &CreateDirectoryOptions,
    ) -> Result<FileEntry, FilesystemError> {
        self.ensure_editable()?;
        // Force the directory format bit onto whatever permission bits the caller passed.
        let mode = ((options.mode.unwrap_or(0o755) & 0o7777) | 0o040000) as u16;
        let uid = options.uid.unwrap_or(0);
        let gid = options.gid.unwrap_or(0);
        let ino =
            self.do_create_directory(parent.location, name, mode, uid, gid, options.unix_times)?;
        self.child_entry(&parent.path, name.to_string(), ino)
    }

    /// By the hash index, else by the raw names, so only the entry's own inode is read.
    fn child_by_name(
        &mut self,
        parent: &FileEntry,
        name: &str,
    ) -> Result<Option<FileEntry>, FilesystemError> {
        if !parent.is_directory() {
            return Err(FilesystemError::NotADirectory(parent.path.clone()));
        }
        // A damaged or absent index still leaves the names to search.
        let mut ino = match self.dir_format {
            super::types::DirFormat::Dir2 => {
                self.indexed_lookup(parent.location, name).ok().flatten()
            }
            super::types::DirFormat::Dir1 => None,
        };
        if ino.is_none() {
            let names = self.raw_children(parent)?;
            ino = names.iter().find(|e| e.name == name).map(|e| e.inumber);
        }
        match ino {
            Some(ino) => self
                .child_entry(&parent.path, name.to_string(), ino)
                .map(Some),
            // The listing's stand-in name for an entry whose inode can't be read.
            None if name.starts_with("<unreadable inode ") => {
                disk_core::filesystem::lookup_child(self, parent, name)
            }
            None => Ok(None),
        }
    }

    fn delete_entry(
        &mut self,
        parent: &FileEntry,
        entry: &FileEntry,
    ) -> Result<(), FilesystemError> {
        self.ensure_editable()?;
        self.do_delete_entry(parent.location, &entry.name, entry.location)
    }

    fn rename(
        &mut self,
        parent: &FileEntry,
        entry: &FileEntry,
        new_name: &str,
    ) -> Result<(), FilesystemError> {
        self.ensure_editable()?;
        // Same-parent, in-place rename (short-form / single-block parents).
        self.do_rename(parent.location, &entry.name, new_name, entry.location)
    }

    fn edit_status(&mut self) -> EditStatus {
        // Asked first: `repair` replays the log even where edits stay refused.
        let log = match self.log_state() {
            Ok(state) => state,
            Err(e) => {
                return EditStatus::Refused(format!("this XFS volume's log can't be read: {e}"))
            }
        };
        if let super::log::LogState::Dirty { .. } = log {
            return EditStatus::NeedsRepair(
                "this XFS volume wasn't unmounted cleanly, so its log must be replayed first (run Repair)".into(),
            );
        }
        match self.superblock().edit_blocker() {
            Some(why) => EditStatus::Refused(why),
            None => EditStatus::Ready,
        }
    }

    fn repair(&mut self) -> Result<RepairReport, FilesystemError> {
        // A dirty log is replayed first: it needs none of the editor's features.
        let replayed = self.replay_dirty_log()?;
        if let Some(why) = self.superblock().edit_blocker() {
            return match replayed {
                Some(mut report) => {
                    report.unrepairable_count += 1;
                    report
                        .fixes_failed
                        .push(format!("further checks and repairs skipped: {why}"));
                    Ok(report)
                }
                None => Err(FilesystemError::Unsupported(why)),
            };
        }
        self.ensure_editable()?;
        // Order matters: R4 (secondary-superblock geometry) → R4b (AGF/AGI
        // summary counters) → R3 (inobt free-mask/freecount repair) → R5
        // (inode-core counters) → R2 (free-space btree rebuild). R3 runs after
        // R4b so its corrected AGI counters aren't re-clobbered, and before R5
        // so R5 walks the now-correct inobt. R5 only rewrites cached inode
        // counters (di_nblocks/di_nextents), touching no block ownership, so it
        // is independent of R2. R2 runs *last* because its final step resyncs
        // `sb_fdblocks` by summing every AGF's freeblks. Each phase is gated
        // hard and is a no-op on a clean volume.
        let mut report = self.run_repair()?;
        if let Some(r) = replayed {
            report.fixes_applied.splice(0..0, r.fixes_applied);
            // A mount frees what was deleted while open at the crash; so do we, before R2.
            let freed = self.free_unlinked_inodes()?;
            if freed > 0 {
                report.fixes_applied.push(format!(
                    "log: freed {freed} inodes deleted while still open, as a mount does"
                ));
            }
        }
        let summaries = self.run_repair_summaries()?;
        report.fixes_applied.extend(summaries.fixes_applied);
        report.fixes_failed.extend(summaries.fixes_failed);
        report.unrepairable_count += summaries.unrepairable_count;
        let inobt = self.run_inobt_repair()?;
        report.fixes_applied.extend(inobt.fixes_applied);
        report.fixes_failed.extend(inobt.fixes_failed);
        report.unrepairable_count += inobt.unrepairable_count;
        let inode_core = self.run_inode_core_repair()?;
        report.fixes_applied.extend(inode_core.fixes_applied);
        report.fixes_failed.extend(inode_core.fixes_failed);
        report.unrepairable_count += inode_core.unrepairable_count;
        let freespace = self.run_freespace_rebuild()?;
        report.fixes_applied.extend(freespace.fixes_applied);
        report.fixes_failed.extend(freespace.fixes_failed);
        report.unrepairable_count += freespace.unrepairable_count;
        // R6 (directory connectivity) runs last: it only rewrites short-form
        // directory inodes (inline data — no block-ownership change), and needs
        // R3's corrected allocated-inode state to tell dangling entries from
        // live ones.
        let dirs = self.run_dir_repair()?;
        report.fixes_applied.extend(dirs.fixes_applied);
        report.fixes_failed.extend(dirs.fixes_failed);
        report.unrepairable_count += dirs.unrepairable_count;
        // R7 reconnection: link allocated-but-unreachable inodes into
        // /lost+found (using the edit primitives). Runs after R6 (so the graph
        // is free of dangling entries) and before the nlink pass below.
        let reconnect = self.run_orphan_reconnect()?;
        report.fixes_applied.extend(reconnect.fixes_applied);
        report.fixes_failed.extend(reconnect.fixes_failed);
        report.unrepairable_count += reconnect.unrepairable_count;
        // R7 (link-count half) runs last so it counts the now-connected
        // directory graph (reconnected orphans included).
        let nlinks = self.run_nlink_repair()?;
        report.fixes_applied.extend(nlinks.fixes_applied);
        report.fixes_failed.extend(nlinks.fixes_failed);
        report.unrepairable_count += nlinks.unrepairable_count;
        Ok(report)
    }

    fn set_permissions(&mut self, entry: &FileEntry, mode: u32) -> Result<(), FilesystemError> {
        // Only the inode core changes, so the feature gate in `ensure_editable` does not apply.
        self.ensure_log_clean()?;
        // di_mode is a big-endian u16 at offset 2 of the dinode core.
        // `write_inode_region` re-stamps the v5 CRC for us.
        let sb = self.superblock().clone();
        let (_core, mut buf) = self.read_inode_buf(entry.location)?;
        let cur = byteorder::BigEndian::read_u16(&buf[2..4]) as u32;
        let new = disk_core::unix_common::inode::with_permission_bits(cur, mode) as u16;
        byteorder::BigEndian::write_u16(&mut buf[2..4], new);
        self.write_inode_region(&sb, entry.location, &buf)?;
        self.reader.flush()?;
        Ok(())
    }

    fn set_owner(&mut self, entry: &FileEntry, uid: u32, gid: u32) -> Result<(), FilesystemError> {
        // Inode core only, like `set_permissions`; no tree the gated features cover is touched.
        self.ensure_log_clean()?;
        // di_uid / di_gid are big-endian u32s at offsets 8 and 12 — XFS
        // has carried 32-bit ids since v1, so no width check is needed.
        let sb = self.superblock().clone();
        let (_core, mut buf) = self.read_inode_buf(entry.location)?;
        byteorder::BigEndian::write_u32(&mut buf[8..12], uid);
        byteorder::BigEndian::write_u32(&mut buf[12..16], gid);
        self.write_inode_region(&sb, entry.location, &buf)?;
        self.reader.flush()?;
        Ok(())
    }

    fn sync_metadata(&mut self) -> Result<(), FilesystemError> {
        // Repair writes through to the device immediately; just flush.
        self.reader.flush()?;
        Ok(())
    }

    fn free_space(&mut self) -> Result<u64, FilesystemError> {
        self.free_bytes()
    }
}
