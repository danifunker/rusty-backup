//! NTFS integrity check (fsck) and repair.
//!
//! Same `analyze()`-shared-by-check-and-repair shape as `exfat_fsck` /
//! `ext_fsck`: one pass computes both the read-only [`FsckResult`] and the
//! concrete fixes the writable path applies. `docs/ntfs_fsck_plan.md` has the
//! phase plan and the fixtures; `docs/fsck.md` the shared architecture.
//!
//! ## What it checks
//!
//! - **Volume allocation bitmap** (`$Bitmap`, record 6): every in-use MFT
//!   record's non-resident runs are walked into a cluster bitset the size of
//!   `$Bitmap` itself, so memory is bounded by the bitmap, not the used space.
//!   Extension records are in-use records like any other and their runs carry
//!   absolute LCNs, so files with an `$ATTRIBUTE_LIST` are traced in full.
//!   Divergence is `BitmapUsedButFree` / `BitmapLeaked`; a cluster claimed
//!   twice is `CrossLinkedClusters`, past the end `OutOfRangeCluster`.
//! - **`$MFT` reachability**: when `$MFT`'s own attribute list cannot be
//!   followed, later records are unreachable and the bitmap is not rebuilt.
//! - **$MFTMirr** against the first 4 MFT records, and the **boot backup**
//!   (the sector past the volume) against the VBR.
//! - **Volume dirty flag** (`$VOLUME_INFORMATION` bit 0).
//! - **Directory indexes** (`ntfs_fsck_index`): every `$I30` B-tree walked in
//!   order against the names the MFT walk collected, and link counts against
//!   names. Report-only.
//! - **System files** (`ntfs_fsck_system`): records 0-11, `$UpCase`,
//!   `$Secure` and the `$Extend` indexes. Report-only.
//! - **`$LogFile` and hibernation**: the restart area with the highest LSN
//!   must say the volume is clean (no client in use, or the clean flag), and
//!   `hiberfil.sys` must not hold a hibernation image (`hibr`). Otherwise the
//!   metadata on disk is not the volume's real state yet: Windows replays the
//!   log or resumes first. Both are warnings (pending, not damage) that refuse
//!   every repair (`LogFileNotClean`, `VolumeHibernated`); so does an
//!   unreadable log. A log filled with 0xFF (fresh, or reset) is clean.
//!
//! ## What it repairs
//!
//! Rebuild `$Bitmap`, resync `$MFTMirr`, rewrite the boot backup, clear
//! VolumeDirty. All are non-destructive metadata rewrites; MFT records and
//! indexes are not rewritten (Phase 2 / 3 of the plan).
//!
//! The restart-area fields come from the public NTFS format documentation
//! (`docs/ntfs_format_cleanroom_notes.md` § License discipline).

use std::io::{Read, Seek, Write};

use std::collections::{HashMap, HashSet};

use crate::ntfs::{apply_fixup, parse_mft_attributes, NtfsFilesystem, NtfsGeom};
use crate::ntfs_fsck_index::IndexScan;
use crate::ntfs_fsck_record::{attribute_list_refs, check_fixup, check_record, classify, RawState};
use crate::ntfs_fsck_system::SystemScan;
use disk_core::filesystem::{Filesystem, FilesystemError};
use disk_core::fsck::{FsckIssue, FsckResult, FsckStats, RepairReport};

/// Bit 0 of the `$VOLUME_INFORMATION` flags word.
const VOLUME_DIRTY_FLAG: u16 = 0x0001;

/// How many example clusters an error message names.
const EXAMPLES: usize = 4;

/// Enough of `$LogFile` for both restart pages at any page size NT used (Alpha: 8 KiB).
pub(crate) const LOGFILE_PREFIX: u64 = 64 * 1024;

/// A concrete repair action.
enum Fix {
    /// Rewrite `$Bitmap`'s $DATA from these computed bytes.
    Bitmap(Vec<u8>),
    /// Bring `$Bitmap` to the length the volume's clusters need.
    BitmapLength,
    /// Rewrite the boot backup (last sector) from sector 0.
    BackupBoot,
    /// Rewrite `$MFTMirr` from the current first-4 MFT records.
    MftMirror,
    /// Clear the `VolumeDirty` bit in `$Volume`'s `$VOLUME_INFORMATION`.
    ClearVolumeDirty,
    /// Rewrite `$MFT:$BITMAP` from the records' own in-use flags.
    MftBitmap(Vec<u8>),
}

/// Per-record findings grouped by code, in the order first seen.
#[derive(Default)]
struct FindingLog {
    order: Vec<&'static str>,
    by_code: HashMap<&'static str, (u64, Vec<String>)>,
}

impl FindingLog {
    fn add(&mut self, code: &'static str, rec: u64, detail: String) {
        let e = self.by_code.entry(code).or_insert_with(|| {
            self.order.push(code);
            (0, Vec::new())
        });
        e.0 += 1;
        if e.1.len() < EXAMPLES {
            e.1.push(format!("record {rec} ({detail})"));
        }
    }
}

/// What a per-record finding code means, for the report line.
fn describe(code: &str) -> &'static str {
    match code {
        "RecordFixupMismatch" => "a torn write: the update sequence does not match",
        "FileWithoutData" => "no $DATA: the file's contents were lost when it was written",
        "RecordBaad" => "marked BAAD by Windows after a torn write",
        "RecordMissing" => "in use in $MFT:$BITMAP but not a FILE record",
        "RecordAllocatedSize"
        | "RecordNumberMismatch"
        | "RecordBytesInUse"
        | "RecordAttrOffset" => "a wrong record header field",
        "RunListMalformed" | "RunListOverrun" | "RunListLength" => "a damaged run list",
        "AttributeSizes" | "AttributeAllocatedSize" => "inconsistent attribute sizes",
        "AttributeListMalformed" => "an unreadable $ATTRIBUTE_LIST",
        "AttributeListDangling" => {
            "an $ATTRIBUTE_LIST entry naming a record that is not its extension"
        }
        "ExtensionRecordOrphan" => "an extension record whose base record is gone",
        "ExtensionRecordUnlisted" => "an extension record its base's $ATTRIBUTE_LIST does not name",
        "IndexRootMissing" | "IndexRootBad" => "a damaged $I30 $INDEX_ROOT",
        "IndexBlockBad" | "IndexBlockUnreadable" | "IndexEntryBad" | "IndexUnbalanced" => {
            "a damaged $I30 index B-tree"
        }
        "IndexBlockFixup" => "a torn $I30 INDX block",
        "IndexBlockReused" => "an $I30 INDX block reached twice",
        "IndexBitmapBad" | "IndexBitmapClear" | "IndexBitmapLeaked" => {
            "an $I30 $BITMAP that disagrees with the index"
        }
        "IndexOrder" => "$I30 entries out of collation order",
        "IndexEntryDangling" => "an $I30 entry naming a free or extension record",
        "IndexEntrySequence" => "an $I30 entry with a stale sequence number",
        "IndexKeyMismatch" => "an $I30 entry matching none of the record's $FILE_NAMEs",
        "IndexEntryDuplicate" => "a name indexed twice",
        "FileNotIndexed" => "a $FILE_NAME missing from its parent directory's index",
        "SystemRecordFree" => "a system file that is not in use",
        "SystemRecordName" => "a system record not named as its number requires",
        "SystemRecordParent" => "a system file outside the root directory",
        "SystemRecordFlags" => "a system record with the wrong directory flag",
        "UpCaseBad" => "a damaged $UpCase table",
        "SecureBad" => "a $Secure file missing a stream or index",
        "SdsBad" => "a damaged $Secure:$SDS stream",
        "SiiEntryBad" => "a $Secure:$SII entry that disagrees with $SDS",
        "SdhEntryBad" => "a $Secure:$SDH entry that disagrees with $SII",
        "SecureIndexMismatch" => "$SII and $SDH indexing different descriptors",
        "SecurityIdUnknown" => "a security id $Secure does not hold",
        "ViewIndexBad" => "a damaged system index B-tree",
        "ViewIndexOrder" => "system index entries out of collation order",
        "ObjIdEntryBad" => "an $ObjId entry naming no record with that object id",
        "ObjIdNotIndexed" => "an object id missing from $ObjId",
        "ReparseEntryBad" => "a $Reparse entry naming no record with that tag",
        "ReparseNotIndexed" => "a reparse point missing from $Reparse",
        "QuotaEntryBad" => "a $Quota:$O entry naming an owner $Q lacks",
        "SecurityIdBeside" => "a security id beside its own $SECURITY_DESCRIPTOR",
        _ => "a damaged attribute header",
    }
}

/// What `$LogFile`'s restart area says about the last dismount.
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub(crate) enum LogState {
    /// A restart area marks the volume clean.
    Clean,
    /// The log is 0xFF-filled: nothing to replay.
    Empty,
    /// The newest restart area has a client in use and no clean flag.
    NotClean,
    /// No restart page could be parsed.
    Unreadable,
}

impl LogState {
    fn as_str(self) -> &'static str {
        match self {
            LogState::Clean => "clean",
            LogState::Empty => "empty",
            LogState::NotClean => "not-clean",
            LogState::Unreadable => "unreadable",
        }
    }
}

/// The newest restart area's fields, kept for the fsck stats.
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub(crate) struct RestartArea {
    pub(crate) version: (i16, i16),
    pub(crate) lsn: u64,
    pub(crate) in_use: u16,
    pub(crate) flags: u16,
}

impl RestartArea {
    fn clean(&self) -> bool {
        self.in_use == 0xFFFF || self.flags & 0x0002 != 0
    }

    fn describe(&self) -> String {
        format!(
            "v{}.{} lsn={:#x} client_in_use={:#06x} flags={:#06x}",
            self.version.0, self.version.1, self.lsn, self.in_use, self.flags
        )
    }
}

/// Read the restart pages at the start of `$LogFile` and decide whether it needs replay.
pub(crate) fn logfile_state(log: &[u8]) -> (LogState, Option<RestartArea>) {
    let head = &log[..log.len().min(4096)];
    if !head.is_empty() && head.iter().all(|&b| b == 0xFF) {
        return (LogState::Empty, None);
    }
    // The second restart page sits one system page in; the first page's header names it.
    let mut offsets = vec![0usize];
    if log.len() >= 0x14 && is_restart_page(log) {
        let sps = u32::from_le_bytes([log[0x10], log[0x11], log[0x12], log[0x13]]) as usize;
        if sps >= 512 && sps.is_power_of_two() {
            offsets.push(sps);
        }
    }
    offsets.extend([4096usize, 8192]);
    let mut best: Option<RestartArea> = None;
    for off in offsets {
        if let Some(r) = restart_area(log, off) {
            if best.map_or(true, |b| r.lsn > b.lsn) {
                best = Some(r);
            }
        }
    }
    match best {
        Some(r) if r.clean() => (LogState::Clean, best),
        Some(_) => (LogState::NotClean, best),
        None => (LogState::Unreadable, None),
    }
}

/// `RSTR`, or `CHKD` on the page chkdsk leaves after repairing a volume.
fn is_restart_page(page: &[u8]) -> bool {
    page.starts_with(b"RSTR") || page.starts_with(b"CHKD")
}

/// The restart area of the restart page at `off`, when it is one.
fn restart_area(log: &[u8], off: usize) -> Option<RestartArea> {
    let page = log.get(off..)?;
    if page.len() < 0x20 || !is_restart_page(page) {
        return None;
    }
    let ra = u16::from_le_bytes([page[0x18], page[0x19]]) as usize;
    // The fields read sit inside the first sector, so the fixup array never covers them.
    if ra < 0x1E || ra % 8 != 0 || ra + 16 > 510 || ra + 16 > page.len() {
        return None;
    }
    Some(RestartArea {
        version: (
            i16::from_le_bytes([page[0x1C], page[0x1D]]),
            i16::from_le_bytes([page[0x1A], page[0x1B]]),
        ),
        lsn: u64::from_le_bytes(page[ra..ra + 8].try_into().ok()?),
        in_use: u16::from_le_bytes([page[ra + 12], page[ra + 13]]),
        flags: u16::from_le_bytes([page[ra + 14], page[ra + 15]]),
    })
}

struct Analysis {
    geom: NtfsGeom,
    errors: Vec<FsckIssue>,
    warnings: Vec<FsckIssue>,
    unrepairable: usize,
    fixes: Vec<Fix>,

    files_checked: u32,
    dirs_checked: u32,
    index_entries: u64,
    security_descriptors: u64,
    records_in_use: u32,
    clusters_used: u64,
    bitmap_used_but_free: u64,
    bitmap_leaked: u64,
    log_state: LogState,
    restart: Option<RestartArea>,
    hibernated: bool,
}

impl Analysis {
    fn err(&mut self, code: &str, message: String, repairable: bool) {
        if !repairable {
            self.unrepairable += 1;
        }
        self.errors.push(FsckIssue {
            code: code.into(),
            message,
            repairable,
            debug: false,
        });
    }

    fn warn(&mut self, code: &str, message: String) {
        self.warnings.push(FsckIssue {
            code: code.into(),
            message,
            repairable: false,
            debug: false,
        });
    }

    /// Withdraw every fix: the on-disk metadata is not the volume's settled state.
    fn refuse_repairs(&mut self) {
        self.fixes.clear();
        for e in &mut self.errors {
            if e.repairable {
                e.repairable = false;
                self.unrepairable += 1;
            }
        }
    }
}

fn list_examples(ex: &[(u64, u64)]) -> String {
    let parts: Vec<String> = ex
        .iter()
        .map(|(lcn, rec)| format!("LCN {lcn} (record {rec})"))
        .collect();
    parts.join(", ")
}

/// True when the root's `hiberfil.sys` starts with a hibernation signature.
fn is_hibernated<R: Read + Seek + Send>(fs: &mut NtfsFilesystem<R>) -> bool {
    let Ok(root) = fs.root() else { return false };
    let Ok(entries) = fs.list_directory(&root) else {
        return false;
    };
    let Some(hib) = entries
        .iter()
        .find(|e| !e.is_directory() && e.name.eq_ignore_ascii_case("hiberfil.sys"))
    else {
        return false;
    };
    match fs.read_file(hib, 4) {
        Ok(sig) => sig.eq_ignore_ascii_case(b"hibr"),
        Err(_) => false,
    }
}

/// The shared analysis pass. Read-only.
fn analyze<R: Read + Seek + Send>(fs: &mut NtfsFilesystem<R>) -> Result<Analysis, FilesystemError> {
    let g = fs.fsck_geometry();
    let mut a = Analysis {
        geom: g,
        errors: Vec::new(),
        warnings: Vec::new(),
        unrepairable: 0,
        fixes: Vec::new(),
        files_checked: 0,
        dirs_checked: 0,
        index_entries: 0,
        security_descriptors: 0,
        records_in_use: 0,
        clusters_used: 0,
        bitmap_used_but_free: 0,
        bitmap_leaked: 0,
        log_state: LogState::Unreadable,
        restart: None,
        hibernated: false,
    };

    // ---- Walk the MFT into a bitset laid out like $Bitmap (bit c%8 of byte c/8). ----
    let total_clusters = g.total_clusters;
    let on_disk = fs.fsck_read_volume_bitmap()?;
    let bytes_needed = (total_clusters as usize).div_ceil(8);
    let mut used = vec![0u8; bytes_needed];
    let disk_has = |c: u64| -> bool {
        let b = (c / 8) as usize;
        b < on_disk.len() && on_disk[b] & (1u8 << (c % 8)) != 0
    };

    let cap = fs.fsck_mft_records();
    let mut cross_linked = 0u64;
    let mut out_of_range = 0u64;
    let mut cross_ex: Vec<(u64, u64)> = Vec::new();
    let mut free_ex: Vec<(u64, u64)> = Vec::new();

    // $MFT:$BITMAP marks the records in use; the records' own flags are checked against it.
    let mft_bitmap = fs.read_mft_bitmap().ok();
    if mft_bitmap.is_none() {
        a.warn(
            "MftBitmapUnreadable",
            "$MFT's $BITMAP could not be read, so record allocation was not checked".into(),
        );
    }
    let marked = |n: u64| -> Option<bool> {
        let b = mft_bitmap.as_ref()?.get((n / 8) as usize)?;
        Some(b & (1u8 << (n % 8)) != 0)
    };
    let mut flags_bm = vec![0u8; (cap as usize).div_ceil(8)];
    let mut seq = vec![0u16; cap as usize];
    let mut log = FindingLog::default();
    // Every file has an unnamed $DATA, an empty one included.
    let mut plain_files: Vec<u64> = Vec::new();
    let mut has_data: HashSet<u64> = HashSet::new();
    // In-use records whose clusters are unknown: unreadable, or with a damaged run list.
    let mut unknown_in_use = 0u64;
    let (mut mft_used_free, mut mft_leaked) = (Vec::<u64>::new(), Vec::<u64>::new());
    let mut extensions: Vec<(u64, u64, u16)> = Vec::new();
    let mut list_refs: Vec<(u64, u64, u16)> = Vec::new();
    let mut index = IndexScan::new(cap);
    let mut system = SystemScan::new(fs.ntfs_version().0);

    for rec_num in 0..cap {
        let raw = fs.fsck_read_raw_record(rec_num)?;
        let in_bitmap = marked(rec_num);
        let state = classify(&raw);
        if state != RawState::File {
            if in_bitmap == Some(true) {
                unknown_in_use += 1;
                let (code, what) = match state {
                    RawState::Baad => ("RecordBaad", "BAAD"),
                    RawState::Empty => ("RecordMissing", "all zeros"),
                    _ => ("RecordMissing", "no FILE signature"),
                };
                log.add(code, rec_num, what.into());
                index.mark_damaged(rec_num);
            }
            continue;
        }
        let flagged = u16::from_le_bytes([raw[0x16], raw[0x17]]) & 0x0001 != 0;
        if let Err(f) = check_fixup(&raw) {
            if flagged || in_bitmap == Some(true) {
                unknown_in_use += 1;
                log.add(f.code, rec_num, f.detail);
                index.mark_damaged(rec_num);
            }
            continue;
        }
        let mut record = raw;
        apply_fixup(&mut record)?;
        if !flagged {
            if in_bitmap == Some(true) {
                mft_leaked.push(rec_num);
            }
            continue;
        }
        if in_bitmap == Some(false) {
            mft_used_free.push(rec_num);
        }
        flags_bm[(rec_num / 8) as usize] |= 1u8 << (rec_num % 8);
        seq[rec_num as usize] = u16::from_le_bytes([record[0x10], record[0x11]]);
        a.records_in_use += 1;

        let flags = u16::from_le_bytes([record[0x16], record[0x17]]);
        // 3.x hands out records from 24, but a volume upgraded from 1.2 has its files from 16.
        // Flag 0x04 marks Windows' own files in $Extend; an extension record is no file of its own.
        let extends = record[0x20..0x28] != [0u8; 8];
        if parse_mft_attributes(&record, g.mft_record_size)
            .iter()
            .any(|a| a.attr_type == 0x80)
        {
            let base = u64::from_le_bytes(record[0x20..0x28].try_into().unwrap());
            let owner = if extends {
                base & 0xFFFF_FFFF_FFFF
            } else {
                rec_num
            };
            has_data.insert(owner);
        }
        if rec_num >= 16 && flags & 0x0004 == 0 && !extends {
            if flags & 0x0002 != 0 {
                a.dirs_checked += 1;
            } else {
                a.files_checked += 1;
                plain_files.push(rec_num);
            }
        }

        let found = check_record(&record, rec_num, g.cluster_size);
        let untraceable = found.iter().any(|f| f.untraceable());
        for f in found {
            log.add(f.code, rec_num, f.detail);
        }
        let base = u64::from_le_bytes(record[0x20..0x28].try_into().unwrap());
        // Record 0 is a valid base ($MFT's own extensions), so test the whole reference.
        if base != 0 {
            extensions.push((rec_num, base & 0xFFFF_FFFF_FFFF, (base >> 48) as u16));
        }
        if untraceable {
            unknown_in_use += 1;
            index.mark_damaged(if base != 0 {
                base & 0xFFFF_FFFF_FFFF
            } else {
                rec_num
            });
            continue;
        }
        let base_rec = (base != 0).then_some(base & 0xFFFF_FFFF_FFFF);
        index.note_record(rec_num, &record, base_rec);
        system.note_record(rec_num, &record, base_rec);
        match fs.fsck_attribute_list(&record) {
            Ok(Some(al)) => match attribute_list_refs(&al) {
                Ok(refs) => list_refs.extend(
                    refs.into_iter()
                        .filter(|&(r, _)| r != rec_num)
                        .map(|(r, s)| (rec_num, r, s)),
                ),
                Err(f) => log.add(f.code, rec_num, f.detail),
            },
            Ok(None) => {}
            Err(e) => log.add("AttributeListMalformed", rec_num, e.to_string()),
        }

        // LCN 0 is a legal run start ($Boot); sparse runs never reach here.
        for (lcn, len) in fs.fsck_record_clusters(&record) {
            let end = lcn.saturating_add(len);
            if end > total_clusters {
                out_of_range += 1;
                continue;
            }
            for c in lcn..end {
                let (b, m) = ((c / 8) as usize, 1u8 << (c % 8));
                if used[b] & m != 0 {
                    cross_linked += 1;
                    if cross_ex.len() < EXAMPLES {
                        cross_ex.push((c, rec_num));
                    }
                } else {
                    used[b] |= m;
                    if !disk_has(c) && free_ex.len() < EXAMPLES {
                        free_ex.push((c, rec_num));
                    }
                }
            }
        }
    }

    // ---- Extension records against their base records' attribute lists. ----
    let live = |n: u64| n < cap && flags_bm[(n / 8) as usize] & (1u8 << (n % 8)) != 0;
    let ext_base: HashMap<u64, u64> = extensions.iter().map(|&(r, b, _)| (r, b)).collect();
    let listed: HashSet<(u64, u64)> = list_refs.iter().map(|&(b, r, _)| (b, r)).collect();
    for &(rec, base, bseq) in &extensions {
        if !live(base) || seq[base as usize] != bseq || ext_base.contains_key(&base) {
            log.add("ExtensionRecordOrphan", rec, format!("base record {base}"));
        } else if !listed.contains(&(base, rec)) {
            log.add(
                "ExtensionRecordUnlisted",
                rec,
                format!("base record {base}"),
            );
        }
    }
    for &(base, rec, rseq) in &list_refs {
        if !live(rec) || seq[rec as usize] != rseq || ext_base.get(&rec) != Some(&base) {
            log.add(
                "AttributeListDangling",
                base,
                format!("entry for record {rec}"),
            );
        }
    }
    // ---- Directory indexes, names and link counts (ntfs_fsck_index). ----
    if fs.fsck_mft_runs_partial() {
        a.warn(
            "IndexesUnchecked",
            "directory indexes were not checked: records past $MFT's first fragment are unread"
                .into(),
        );
    } else {
        let is_ext = |n: u64| ext_base.contains_key(&n);
        let ordered = index.check(fs, &seq, &live, &is_ext, &mut |c, r, d| log.add(c, r, d))?;
        a.index_entries = index.entries;
        system.check(fs, cap, &seq, &live, &is_ext, &mut |c, r, d| {
            log.add(c, r, d)
        })?;
        a.security_descriptors = system.descriptors;
        for (code, message) in std::mem::take(&mut system.warnings) {
            a.warn(code, message);
        }
        let (links, ex) = &index.link_mismatch;
        if *links > 0 {
            a.warn(
                "LinkCount",
                format!(
                    "{links} file(s) with a link count that differs from their names, e.g. {}: \
                     chkdsk accepts this",
                    ex.join(", ")
                ),
            );
        }
        let lone = index.unpaired_names();
        if !lone.is_empty() {
            let ex: Vec<String> = lone.iter().take(EXAMPLES).map(u64::to_string).collect();
            a.err(
                "DosNameMissing",
                format!(
                    "{} file(s) whose long name is marked as having a DOS name that is not \
                     there, or the reverse, e.g. record {}",
                    lone.len(),
                    ex.join(", ")
                ),
                false,
            );
        }
        if !ordered {
            a.warn(
                "IndexOrderUnchecked",
                "$UpCase could not be read, so index collation order was not checked".into(),
            );
        }
    }
    for rec in plain_files.iter().filter(|r| !has_data.contains(r)) {
        log.add("FileWithoutData", *rec, String::new());
    }
    for code in &log.order {
        let (n, ex) = &log.by_code[code];
        a.err(
            code,
            format!(
                "{n} MFT record(s) with {}, e.g. {}",
                describe(code),
                ex.join(", ")
            ),
            false,
        );
    }

    // ---- $MFT:$BITMAP against the in-use flags. ----
    // Rebuilding it from the flags would free a record we could not read, so that blocks it.
    let mft_bitmap_repairable = unknown_in_use == 0;
    let ex = |v: &[u64]| -> String {
        let s: Vec<String> = v
            .iter()
            .take(EXAMPLES)
            .map(|r| format!("record {r}"))
            .collect();
        s.join(", ")
    };
    if !mft_used_free.is_empty() {
        a.err(
            "MftBitmapUsedButFree",
            format!(
                "{} record(s) in use but marked free in $MFT:$BITMAP, e.g. {}",
                mft_used_free.len(),
                ex(&mft_used_free)
            ),
            mft_bitmap_repairable,
        );
    }
    if !mft_leaked.is_empty() {
        a.err(
            "MftBitmapLeaked",
            format!(
                "{} record(s) marked in use in $MFT:$BITMAP but free, e.g. {}",
                mft_leaked.len(),
                ex(&mft_leaked)
            ),
            mft_bitmap_repairable,
        );
    }
    let records = fs.mft_record_count().unwrap_or(cap).min(cap);
    let past_end = mft_bitmap.as_ref().map_or(0, |bm| {
        (records..bm.len() as u64 * 8)
            .filter(|n| bm[(n / 8) as usize] & (1u8 << (n % 8)) != 0)
            .count()
    });
    if past_end > 0 {
        a.err(
            "MftBitmapPastEnd",
            format!("{past_end} bit(s) set in $MFT:$BITMAP past the last of {records} records"),
            mft_bitmap_repairable,
        );
    }
    let bitmap_len = mft_bitmap.as_ref().map_or(0, |bm| bm.len());
    if bitmap_len % 8 != 0 {
        a.warn(
            "MftBitmapSize",
            format!("$MFT:$BITMAP is {bitmap_len} bytes; Windows keeps a multiple of 8"),
        );
    }
    if mft_bitmap_repairable
        && (!mft_used_free.is_empty() || !mft_leaked.is_empty() || past_end > 0)
    {
        if let Some(on_disk_mft) = &mft_bitmap {
            let mut rebuilt = on_disk_mft.clone();
            for n in records..rebuilt.len() as u64 * 8 {
                rebuilt[(n / 8) as usize] &= !(1u8 << (n % 8));
            }
            for n in 0..records.min(rebuilt.len() as u64 * 8) {
                let (b, m) = ((n / 8) as usize, 1u8 << (n % 8));
                rebuilt[b] = (rebuilt[b] & !m) | (flags_bm[b] & m);
            }
            a.fixes.push(Fix::MftBitmap(rebuilt));
        }
    }

    a.clusters_used = used.iter().map(|b| b.count_ones() as u64).sum();

    let mft_partial = fs.fsck_mft_runs_partial();
    if mft_partial {
        a.err(
            "MftNotFullyTraced",
            "$MFT's attribute list could not be followed, so records past its first \
             fragment were not read"
                .into(),
            false,
        );
    }
    if out_of_range > 0 {
        a.err(
            "OutOfRangeCluster",
            format!("{out_of_range} data run(s) reference clusters past the volume end"),
            false,
        );
    }
    if cross_linked > 0 {
        a.err(
            "CrossLinkedClusters",
            format!(
                "{cross_linked} cluster(s) claimed more than once, e.g. {}",
                list_examples(&cross_ex)
            ),
            false,
        );
    }

    // ---- Reconcile against $Bitmap, a byte at a time. ----
    let mut used_but_free = 0u64;
    let mut leaked = 0u64;
    let mut leak_ex: Vec<u64> = Vec::new();
    for (i, &want) in used.iter().enumerate() {
        let mask = if i + 1 == bytes_needed && total_clusters % 8 != 0 {
            (1u8 << (total_clusters % 8)) - 1
        } else {
            0xFF
        };
        let have = on_disk.get(i).copied().unwrap_or(0) & mask;
        used_but_free += (want & !have).count_ones() as u64;
        let leak = have & !want;
        leaked += leak.count_ones() as u64;
        if leak != 0 && leak_ex.len() < EXAMPLES {
            leak_ex.push(i as u64 * 8 + (leak as u32).trailing_zeros() as u64);
        }
    }
    a.bitmap_used_but_free = used_but_free;
    a.bitmap_leaked = leaked;
    // Clusters of a record we could not trace would look leaked, so any such record blocks it.
    let bitmap_repairable = !mft_partial && unknown_in_use == 0;
    if used_but_free > 0 || leaked > 0 {
        if bitmap_repairable {
            // Bits past the volume's last cluster keep their on-disk value.
            let mut rebuilt = on_disk.clone();
            let valid = bytes_needed.min(rebuilt.len());
            rebuilt[..valid].copy_from_slice(&used[..valid]);
            if valid == bytes_needed && total_clusters % 8 != 0 {
                let tail = !((1u8 << (total_clusters % 8)) - 1);
                rebuilt[valid - 1] |= on_disk[valid - 1] & tail;
            }
            a.fixes.push(Fix::Bitmap(rebuilt));
        }
        if used_but_free > 0 {
            a.err(
                "BitmapUsedButFree",
                format!(
                    "{used_but_free} cluster(s) claimed by an MFT record but marked free in \
                     $Bitmap, e.g. {}",
                    list_examples(&free_ex)
                ),
                bitmap_repairable,
            );
        }
        if leaked > 0 {
            let ex: Vec<String> = leak_ex.iter().map(|c| format!("LCN {c}")).collect();
            a.err(
                "BitmapLeaked",
                format!(
                    "{leaked} cluster(s) marked allocated in $Bitmap but referenced by \
                     nothing, e.g. {}",
                    ex.join(", ")
                ),
                bitmap_repairable,
            );
        }
    }

    // Windows keeps whole quadwords, and chkdsk calls any other length incorrect.
    let wanted = total_clusters.div_ceil(64) * 8;
    if (on_disk.len() as u64) < wanted || on_disk.len() % 8 != 0 {
        a.err(
            "BitmapLength",
            format!("$Bitmap is {} bytes long, expected {wanted}", on_disk.len()),
            true,
        );
        a.fixes.push(Fix::BitmapLength);
    }

    // ---- $MFTMirr. ----
    let first4 = fs.fsck_read_first_mft_records()?;
    let mirr_off = fs.fsck_mftmirr_offset();
    let mirr = fs.fsck_read_raw(mirr_off, first4.len())?;
    if mirr != first4 {
        a.err(
            "MftMirrorMismatch",
            "$MFTMirr does not match the first 4 records of $MFT".into(),
            true,
        );
        a.fixes.push(Fix::MftMirror);
    }

    // ---- Boot backup: one sector past the last one the VBR counts, or where NT 3.x put it. ----
    let bps = g.bytes_per_sector;
    let vbr = fs.fsck_read_raw(g.partition_offset, bps as usize)?;
    let backup_off = fs.fsck_backup_boot_offset()?;
    let backup = fs.fsck_read_raw(backup_off, bps as usize)?;
    if backup != vbr {
        a.err(
            "BackupBootMismatch",
            format!(
                "backup boot sector (sector {}) does not match the VBR",
                (backup_off - g.partition_offset) / bps
            ),
            true,
        );
        a.fixes.push(Fix::BackupBoot);
    }

    // ---- Volume dirty flag. ----
    let vflags = fs.fsck_volume_flags()?;
    if vflags & VOLUME_DIRTY_FLAG != 0 {
        a.warn(
            "VolumeDirty",
            "VolumeDirty flag is set in $Volume: Windows will run chkdsk on next mount".into(),
        );
        a.fixes.push(Fix::ClearVolumeDirty);
    }

    // ---- $LogFile and hibernation: repair only a volume Windows left settled. ----
    (a.log_state, a.restart) = match fs.fsck_logfile_prefix(LOGFILE_PREFIX) {
        Ok(log) => logfile_state(&log),
        Err(_) => (LogState::Unreadable, None),
    };
    a.hibernated = is_hibernated(fs);
    // Both are pending states, not damage: Windows settles them on the next mount.
    if a.hibernated {
        a.warn(
            "VolumeHibernated",
            "hiberfil.sys holds a hibernation image (Fast Startup or hibernate): resume or \
             fully shut down Windows before repairing"
                .into(),
        );
    }
    match a.log_state {
        LogState::Clean | LogState::Empty => {}
        LogState::NotClean => a.warn(
            "LogFileNotClean",
            "$LogFile has transactions to replay (not dismounted cleanly), so the metadata \
             above may not be final: mount it in Windows before repairing"
                .into(),
        ),
        LogState::Unreadable => a.warn(
            "LogFileUnreadable",
            "no $LogFile restart page could be read, so a clean dismount cannot be confirmed"
                .into(),
        ),
    }
    if a.hibernated || a.log_state == LogState::NotClean || a.log_state == LogState::Unreadable {
        a.refuse_repairs();
    }

    Ok(a)
}

fn stats(a: &Analysis) -> FsckStats {
    FsckStats {
        files_checked: a.files_checked,
        directories_checked: a.dirs_checked,
        extra: vec![
            ("cluster_size".into(), a.geom.cluster_size.to_string()),
            ("total_clusters".into(), a.geom.total_clusters.to_string()),
            ("clusters_used".into(), a.clusters_used.to_string()),
            ("records_in_use".into(), a.records_in_use.to_string()),
            ("index_entries".into(), a.index_entries.to_string()),
            (
                "security_descriptors".into(),
                a.security_descriptors.to_string(),
            ),
            (
                "bitmap_used_but_free".into(),
                a.bitmap_used_but_free.to_string(),
            ),
            ("bitmap_leaked".into(), a.bitmap_leaked.to_string()),
            ("logfile".into(), a.log_state.as_str().into()),
            (
                "logfile_restart".into(),
                a.restart.map(|r| r.describe()).unwrap_or_default(),
            ),
            ("hibernated".into(), a.hibernated.to_string()),
        ],
    }
}

/// Run the NTFS integrity check (read-only).
pub fn fsck_ntfs<R: Read + Seek + Send>(
    fs: &mut NtfsFilesystem<R>,
) -> Result<FsckResult, FilesystemError> {
    let a = analyze(fs)?;
    let repairable = a.errors.iter().any(|e| e.repairable);
    let stats = stats(&a);
    Ok(FsckResult {
        errors: a.errors,
        warnings: a.warnings,
        stats,
        repairable,
        orphaned_entries: Vec::new(),
    })
}

/// Apply the fixes `analyze` produced: rebuild `$Bitmap`, resync `$MFTMirr`,
/// rewrite the boot backup, clear the dirty flag.
pub fn repair_ntfs<R: Read + Write + Seek + Send>(
    fs: &mut NtfsFilesystem<R>,
) -> Result<RepairReport, FilesystemError> {
    let a = analyze(fs)?;
    let g = a.geom;
    let mut applied: Vec<String> = Vec::new();
    let mut failed: Vec<String> = Vec::new();

    for fix in &a.fixes {
        let r: Result<String, FilesystemError> = match fix {
            Fix::Bitmap(bytes) => fs.fsck_write_volume_bitmap(bytes).map(|_| {
                format!(
                    "rebuilt $Bitmap ({} used-but-free, {} leaked)",
                    a.bitmap_used_but_free, a.bitmap_leaked
                )
            }),
            Fix::BitmapLength => fs
                .fsck_fit_volume_bitmap()
                .map(|_| "brought $Bitmap to its full length".into()),
            Fix::MftMirror => {
                let first4 = fs.fsck_read_first_mft_records()?;
                fs.fsck_write_raw(fs.fsck_mftmirr_offset(), &first4)
                    .map(|_| "resynchronised $MFTMirr from $MFT".into())
            }
            Fix::BackupBoot => {
                let vbr = fs.fsck_read_raw(g.partition_offset, g.bytes_per_sector as usize)?;
                let backup_off = fs.fsck_backup_boot_offset()?;
                fs.fsck_write_raw(backup_off, &vbr)
                    .map(|_| "rewrote backup boot sector from the VBR".into())
            }
            Fix::MftBitmap(bytes) => fs
                .fsck_write_mft_bitmap(bytes)
                .map(|_| "rebuilt $MFT:$BITMAP from the records' in-use flags".into()),
            Fix::ClearVolumeDirty => {
                // The $VOLUME_INFORMATION flags live at offset 10 of the value.
                // Read the record, clear bit 0, write it back through the same
                // path `write_mft_record` uses. Doing this via update_resident
                // would need extra plumbing; instead we splice the two bytes
                // into the record buffer and re-write the whole record via
                // `fsck_write_raw` at the correct MFT offset — the fixup is
                // preserved because we do not alter any 512-byte block ends.
                clear_volume_dirty(fs).map(|_| "cleared VolumeDirty flag in $Volume".into())
            }
        };
        match r {
            Ok(desc) => applied.push(desc),
            Err(e) => failed.push(format!("{e}")),
        }
    }

    if !applied.is_empty() {
        fs.fsck_flush_writer()?;
    }

    Ok(RepairReport {
        fixes_applied: applied,
        fixes_failed: failed,
        unrepairable_count: a.unrepairable,
    })
}

/// Clear the `VolumeDirty` bit by patching the two flag bytes in `$Volume`'s
/// resident `$VOLUME_INFORMATION` attribute on disk. Walking the record
/// attributes gives us the exact byte offset; we then splice a single 2-byte
/// write at that location. The USA (last 2 bytes per 512-byte block) is not
/// touched, so no fixup rewrite is needed.
fn clear_volume_dirty<R: Read + Write + Seek + Send>(
    fs: &mut NtfsFilesystem<R>,
) -> Result<(), FilesystemError> {
    let g = fs.fsck_geometry();
    // $Volume is MFT record 3.
    let record = match fs.fsck_read_in_use_record(3)? {
        Some(r) => r,
        None => {
            return Err(FilesystemError::Parse(
                "$Volume MFT record (3) is not in use".into(),
            ));
        }
    };
    // $VOLUME_INFORMATION layout: reserved u64, major_ver u8, minor_ver u8,
    // flags u16. Flags word starts at value+10 (see `fsck_volume_flags` and
    // `read_ntfs_version` in ntfs.rs for the same offsets).
    let flags_off_in_attr_value = 10usize;
    let attr_off = find_resident_attr_value_offset(&record, 0x70)
        .ok_or_else(|| FilesystemError::Parse("$VOLUME_INFORMATION not found".into()))?;
    let target = attr_off + flags_off_in_attr_value;
    if target + 2 > record.len() {
        return Err(FilesystemError::Parse(
            "$VOLUME_INFORMATION too short".into(),
        ));
    }
    let old = u16::from_le_bytes([record[target], record[target + 1]]);
    let new = old & !VOLUME_DIRTY_FLAG;
    if new == old {
        return Ok(());
    }
    // MFT record 3 always lives in the first fragment at mft_cluster (records
    // 0..24 are metadata, laid down contiguously by both mkntfs and $MFT
    // relocation), so we can compute its disk offset directly.
    let record_off = g.partition_offset
        + g.mft_cluster * g.cluster_size
        + 3 * g.mft_record_size as u64
        + target as u64;
    fs.fsck_write_raw(record_off, &new.to_le_bytes())?;
    Ok(())
}

/// Scan resident attributes in an MFT record; return the offset (within the
/// record) of `target_type`'s value bytes, if found.
fn find_resident_attr_value_offset(record: &[u8], target_type: u32) -> Option<usize> {
    if record.len() < 0x18 {
        return None;
    }
    let mut pos = u16::from_le_bytes([record[0x14], record[0x15]]) as usize;
    while pos + 16 <= record.len() {
        let atype = u32::from_le_bytes([
            record[pos],
            record[pos + 1],
            record[pos + 2],
            record[pos + 3],
        ]);
        if atype == 0xFFFF_FFFF || atype == 0 {
            return None;
        }
        let alen = u32::from_le_bytes([
            record[pos + 4],
            record[pos + 5],
            record[pos + 6],
            record[pos + 7],
        ]) as usize;
        if alen < 16 || pos + alen > record.len() {
            return None;
        }
        let non_resident = record[pos + 8];
        if atype == target_type && non_resident == 0 {
            let vo = u16::from_le_bytes([record[pos + 0x14], record[pos + 0x15]]) as usize;
            return Some(pos + vo);
        }
        pos += alen;
    }
    None
}

#[cfg(test)]
mod tests {
    use super::*;
    use crate::ntfs::NtfsFilesystem;
    use std::io::Cursor;

    type Img = Cursor<Vec<u8>>;

    /// Decompress the committed fixture. The fixture was created by our own
    /// clean-room formatter and carries two harmless baseline defects that
    /// `chkdsk` would also flag: a couple of leaked bits in `$Bitmap` and no
    /// backup boot sector. `load()` runs `repair_ntfs` once so every test
    /// starts from a truly clean image.
    fn load() -> Img {
        let path = concat!(
            env!("CARGO_MANIFEST_DIR"),
            "/../../tests/fixtures/test_ntfs.img.zst"
        );
        let compressed = std::fs::read(path).unwrap_or_else(|e| panic!("read {path}: {e}"));
        let mut dec =
            zstd::stream::read::Decoder::new(Cursor::new(compressed)).expect("zstd decoder");
        let mut out = Vec::new();
        dec.read_to_end(&mut out).expect("decompress");
        let mut img = Cursor::new(out);
        // Bring the fixture up to a repair-verified-clean baseline. This is the
        // same normalisation `rb-cli fsck --repair` performs on first run.
        {
            let mut fs = NtfsFilesystem::open(&mut img, 0).expect("open fixture");
            repair_ntfs(&mut fs).expect("baseline repair");
        }
        img.set_position(0);
        img
    }

    fn open(img: &mut Img) -> NtfsFilesystem<&mut Img> {
        NtfsFilesystem::open(img, 0).expect("open NTFS")
    }

    fn run_fsck(img: &mut Img) -> FsckResult {
        let mut fs = open(img);
        fsck_ntfs(&mut fs).expect("fsck runs")
    }

    fn run_repair(img: &mut Img) -> RepairReport {
        let mut fs = open(img);
        repair_ntfs(&mut fs).expect("repair runs")
    }

    fn codes(r: &FsckResult) -> Vec<String> {
        r.errors.iter().map(|e| e.code.clone()).collect()
    }

    fn read_bitmap(img: &mut Img) -> (NtfsGeom, Vec<u8>) {
        let mut fs = open(img);
        let g = fs.fsck_geometry();
        let bm = fs.fsck_read_volume_bitmap().unwrap();
        (g, bm)
    }

    fn write_bitmap(img: &mut Img, bm: &[u8]) {
        let mut fs = open(img);
        fs.fsck_write_volume_bitmap(bm).unwrap();
        fs.fsck_flush_writer().unwrap();
    }

    #[test]
    fn clean_fixture_reports_no_errors() {
        let mut img = load();
        let r = run_fsck(&mut img);
        assert!(
            r.is_clean(),
            "clean fixture reported errors: {:?}",
            r.errors
        );
    }

    #[test]
    fn detects_and_repairs_bitmap_leak() {
        let mut img = load();
        let (g, mut bm) = read_bitmap(&mut img);
        let leaked = (0..g.total_clusters)
            .find(|&c| {
                let byte = (c / 8) as usize;
                let off = (c % 8) as u8;
                byte < bm.len() && bm[byte] & (1 << off) == 0
            })
            .expect("a free cluster");
        let byte = (leaked / 8) as usize;
        let off = (leaked % 8) as u8;
        bm[byte] |= 1 << off;
        write_bitmap(&mut img, &bm);

        let r = run_fsck(&mut img);
        assert!(
            codes(&r).contains(&"BitmapLeaked".to_string()),
            "{:?}",
            r.errors
        );
        assert!(r.repairable);

        let rep = run_repair(&mut img);
        assert!(rep.fixes_failed.is_empty(), "{:?}", rep.fixes_failed);
        assert!(run_fsck(&mut img).is_clean());
    }

    #[test]
    fn detects_and_repairs_bitmap_used_but_free() {
        let mut img = load();
        let (g, mut bm) = read_bitmap(&mut img);
        // Find a cluster the walk claims (any bit currently 1) and clear it.
        let used = (0..g.total_clusters)
            .find(|&c| {
                let byte = (c / 8) as usize;
                let off = (c % 8) as u8;
                byte < bm.len() && bm[byte] & (1 << off) != 0
            })
            .expect("a used cluster");
        let byte = (used / 8) as usize;
        let off = (used % 8) as u8;
        bm[byte] &= !(1 << off);
        write_bitmap(&mut img, &bm);

        let r = run_fsck(&mut img);
        assert!(
            codes(&r).contains(&"BitmapUsedButFree".to_string()),
            "{:?}",
            r.errors
        );

        run_repair(&mut img);
        assert!(run_fsck(&mut img).is_clean());
    }

    #[test]
    fn detects_and_repairs_backup_boot() {
        let mut img = load();
        // Overwrite the backup boot sector so it no longer matches the VBR.
        {
            let mut fs = open(&mut img);
            let g = fs.fsck_geometry();
            let backup_off = fs.fsck_backup_boot_offset().unwrap();
            fs.fsck_write_raw(backup_off, &vec![0xAA; g.bytes_per_sector as usize])
                .unwrap();
            fs.fsck_flush_writer().unwrap();
        }
        let r = run_fsck(&mut img);
        assert!(
            codes(&r).contains(&"BackupBootMismatch".to_string()),
            "{:?}",
            r.errors
        );

        let rep = run_repair(&mut img);
        assert!(rep.fixes_failed.is_empty(), "{:?}", rep.fixes_failed);
        assert!(run_fsck(&mut img).is_clean());
    }

    /// A volume as NT 3.51 lays it out: it fills its partition, and `$Boot` lists the backup
    /// boot sector in the middle. A sentinel sector stands for the next partition.
    fn nt351_volume() -> (Vec<u8>, usize) {
        use crate::ntfs_format::{
            create_ntfs_version, NtfsFormatParams, NtfsGeometry, NtfsVersion,
        };
        const SIZE: usize = 16 * 1024 * 1024;
        const MID: usize = SIZE / 512 / 2;
        let mut cur = Cursor::new(Vec::new());
        let params = NtfsFormatParams {
            total_size: SIZE as u64,
            geometry: NtfsGeometry::with_cluster_size(512, 512).unwrap(),
            mft_records_hint: 64,
            label: None,
        };
        create_ntfs_version(&mut cur, &params, NtfsVersion::V1_2).unwrap();
        let mut img = cur.into_inner();
        img[0x28..0x30].copy_from_slice(&((SIZE / 512) as u64).to_le_bytes());
        img.copy_within(0..512, MID * 512);
        img[SIZE - 512..].fill(0);

        let lcn = u64::from_le_bytes(img[0x30..0x38].try_into().unwrap()) as usize;
        let rec = &mut img[lcn * 512 + 7 * 1024..][..1024];
        let mut a = u16::from_le_bytes([rec[20], rec[21]]) as usize;
        while rec[a] != 0x80 {
            a += u32::from_le_bytes(rec[a + 4..a + 8].try_into().unwrap()) as usize;
        }
        rec[a + 24] = 16; // last VCN
        for size in [40, 48, 56] {
            rec[a + size..a + size + 8].copy_from_slice(&8704u64.to_le_bytes());
        }
        let runs = a + u16::from_le_bytes([rec[a + 32], rec[a + 33]]) as usize;
        rec[runs..runs + 8].copy_from_slice(&[0x11, 16, 0, 0x21, 1, 0x00, 0x40, 0]);

        let mut fs = NtfsFilesystem::open(Cursor::new(&mut img), 0).unwrap();
        let bitmap = fs.fsck_bitmap_data_runs().unwrap()[0].cluster_offset as usize * 512;
        drop(fs);
        img[bitmap + MID / 8] |= 1 << (MID % 8);
        img[bitmap + SIZE / 512 / 8 - 1] &= 0x7F;
        img.extend_from_slice(&[0xEE; 512]);
        (img, MID * 512)
    }

    #[test]
    fn nt351_backup_boot_sector_sits_in_the_middle() {
        use crate::ntfs::{
            ensure_backup_boot_sector, patch_ntfs_hidden_sectors, resize_ntfs_in_place,
        };
        let (good, mid) = nt351_volume();
        let intact = |img: &[u8], what: &str| {
            assert_eq!(
                &img[img.len() - 512..],
                &[0xEE; 512],
                "{what}: next partition"
            );
            assert_eq!(&img[mid..mid + 512], &img[..512], "{what}: backup");
        };
        let mut img = Cursor::new(good.clone());
        let r = run_fsck(&mut img);
        assert!(r.is_clean() && r.warnings.is_empty(), "{r:?}");

        img.get_mut()[mid..mid + 512].fill(0);
        assert_eq!(codes(&run_fsck(&mut img)), ["BackupBootMismatch"]);
        run_repair(&mut img);
        intact(img.get_ref(), "repair");
        assert!(run_fsck(&mut img).is_clean());

        assert!(!ensure_backup_boot_sector(&mut img, 0, &mut |_| {}).unwrap());
        patch_ntfs_hidden_sectors(&mut img, 0, 63, &mut |_| {}).unwrap();
        intact(img.get_ref(), "hidden sectors");
        let sectors = good.len() as u64 / 512 - 1;
        assert!(!resize_ntfs_in_place(&mut img, 0, sectors, &mut |_| {}).unwrap());
        intact(img.get_ref(), "same size");

        // A real resize moves to the layout of NT 4.0 and later.
        assert!(resize_ntfs_in_place(&mut img, 0, sectors - 2048, &mut |_| {}).unwrap());
        assert!(img.get_ref().ends_with(&[0xEE; 512]));
        let r = run_fsck(&mut img);
        assert!(r.is_clean(), "{r:?}");
    }

    #[test]
    fn the_fat_and_ntfs_hidden_sector_patchers_together_keep_the_backup_in_step() {
        let mut img = load();
        assert!(run_fsck(&mut img).is_clean());
        crate::fat::patch_bpb_hidden_sectors(&mut img, 0, 4096, &mut |_| {}).unwrap();
        crate::ntfs::patch_ntfs_hidden_sectors(&mut img, 0, 4096, &mut |_| {}).unwrap();
        let r = run_fsck(&mut img);
        assert!(r.is_clean(), "{r:?}");
        assert_eq!(&img.get_ref()[0x1C..0x20], &4096u32.to_le_bytes());
    }

    #[test]
    fn detects_and_repairs_mft_mirror() {
        let mut img = load();
        // Scribble on the first 16 bytes of $MFTMirr.
        {
            let mut fs = open(&mut img);
            let off = fs.fsck_mftmirr_offset();
            let mut byt = fs.fsck_read_raw(off, 16).unwrap();
            byt[0] ^= 0xFF; // "FILE" -> not-"FILE"
            fs.fsck_write_raw(off, &byt).unwrap();
            fs.fsck_flush_writer().unwrap();
        }
        let r = run_fsck(&mut img);
        assert!(
            codes(&r).contains(&"MftMirrorMismatch".to_string()),
            "{:?}",
            r.errors
        );

        let rep = run_repair(&mut img);
        assert!(rep.fixes_failed.is_empty(), "{:?}", rep.fixes_failed);
        assert!(run_fsck(&mut img).is_clean());
    }

    #[test]
    fn detects_and_clears_volume_dirty() {
        let mut img = load();
        // Set the VolumeDirty bit via a targeted 2-byte splice at $Volume's
        // $VOLUME_INFORMATION flags. We locate the byte the same way repair
        // does so we're patching the exact spot.
        {
            let mut fs = open(&mut img);
            let g = fs.fsck_geometry();
            let record = fs.fsck_read_in_use_record(3).unwrap().unwrap();
            let attr_off = super::find_resident_attr_value_offset(&record, 0x70).unwrap();
            let target = attr_off + 10; // flags word offset within $VOLUME_INFORMATION
            let record_off =
                g.partition_offset + g.mft_cluster * g.cluster_size + 3 * g.mft_record_size as u64;
            let mut cur = fs.fsck_read_raw(record_off + target as u64, 2).unwrap();
            let cur_flags = u16::from_le_bytes([cur[0], cur[1]]);
            let dirtied = cur_flags | VOLUME_DIRTY_FLAG;
            cur.copy_from_slice(&dirtied.to_le_bytes());
            fs.fsck_write_raw(record_off + target as u64, &cur).unwrap();
            fs.fsck_flush_writer().unwrap();
        }

        let r = run_fsck(&mut img);
        assert!(
            r.warnings.iter().any(|w| w.code == "VolumeDirty"),
            "{:?}",
            r.warnings
        );

        let rep = run_repair(&mut img);
        assert!(rep.fixes_applied.iter().any(|f| f.contains("VolumeDirty")));
        let r2 = run_fsck(&mut img);
        assert!(!r2.warnings.iter().any(|w| w.code == "VolumeDirty"));
    }

    // ---- Phase 1: cross-links, out-of-range runs, $LogFile and hibernation. ----

    /// A fresh 32 MiB volume holding `a.bin` and `b.bin`, 16 KiB each; returns their records.
    fn blank_with_two_files() -> (Img, u64, u64) {
        use disk_core::filesystem::{CreateFileOptions, EditableFilesystem};
        let mut raw = Cursor::new(Vec::new());
        crate::ntfs_format::create_blank_ntfs(&mut raw, 32 * 1024 * 1024, 64, Some("P1")).unwrap();
        let mut img = Cursor::new(raw.into_inner());
        let mut recs = Vec::new();
        {
            let mut fs = open(&mut img);
            let root = fs.root().unwrap();
            for (name, fill) in [("a.bin", 0xAAu8), ("b.bin", 0xBB)] {
                let data = vec![fill; 16384];
                let e = fs
                    .create_file(
                        &root,
                        name,
                        &mut &data[..],
                        16384,
                        &CreateFileOptions::default(),
                    )
                    .unwrap();
                recs.push(e.location & 0xFFFF_FFFF_FFFF);
            }
            fs.sync_metadata().unwrap();
        }
        img.set_position(0);
        (img, recs[0], recs[1])
    }

    /// First run of record `rec`'s non-resident `$DATA`.
    fn first_run(img: &mut Img, rec: u64) -> (u64, u64) {
        let mut fs = open(img);
        let r = fs.fsck_read_in_use_record(rec).unwrap().unwrap();
        fs.fsck_record_clusters(&r)[0]
    }

    /// Point the first run of `rec`'s `$DATA` at `lcn`, in the field width it already has.
    fn set_first_run_lcn(img: &mut Img, rec: u64, lcn: u64) {
        let mut fs = open(img);
        let mut r = fs.fsck_read_in_use_record(rec).unwrap().unwrap();
        let mut pos = u16::from_le_bytes([r[0x14], r[0x15]]) as usize;
        loop {
            let atype = u32::from_le_bytes(r[pos..pos + 4].try_into().unwrap());
            let alen = u32::from_le_bytes(r[pos + 4..pos + 8].try_into().unwrap()) as usize;
            assert!(
                atype != 0xFFFF_FFFF,
                "no non-resident $DATA in record {rec}"
            );
            if atype == 0x80 && r[pos + 8] == 1 {
                let mp = pos + u16::from_le_bytes([r[pos + 0x20], r[pos + 0x21]]) as usize;
                let (lb, ob) = ((r[mp] & 0x0F) as usize, (r[mp] >> 4) as usize);
                assert!(
                    lcn < 1u64 << (8 * ob - 1),
                    "LCN {lcn} does not fit {ob} bytes"
                );
                r[mp + 1 + lb..mp + 1 + lb + ob].copy_from_slice(&lcn.to_le_bytes()[..ob]);
                break;
            }
            pos += alen;
        }
        fs.write_mft_record(rec, &mut r).unwrap();
        fs.fsck_flush_writer().unwrap();
    }

    fn issue<'a>(issues: &'a [FsckIssue], code: &str) -> Option<&'a FsckIssue> {
        issues.iter().find(|i| i.code == code)
    }

    #[test]
    fn detects_cross_linked_clusters() {
        let (mut img, a, b) = blank_with_two_files();
        assert!(run_fsck(&mut img).errors.is_empty());
        let (a_lcn, len) = first_run(&mut img, a);
        set_first_run_lcn(&mut img, b, a_lcn);
        let r = run_fsck(&mut img);
        let x = issue(&r.errors, "CrossLinkedClusters").expect("cross-link reported");
        assert!(!x.repairable);
        assert!(
            x.message.starts_with(&format!("{len} cluster(s)")),
            "{}",
            x.message
        );
        assert!(x.message.contains(&format!("record {b}")), "{}", x.message);
        // b's own clusters are now claimed by nothing.
        assert!(issue(&r.errors, "BitmapLeaked").is_some());
    }

    #[test]
    fn detects_run_past_volume_end() {
        let (mut img, _, b) = blank_with_two_files();
        let total = read_bitmap(&mut img).0.total_clusters;
        set_first_run_lcn(&mut img, b, total - 2);
        let r = run_fsck(&mut img);
        assert!(!issue(&r.errors, "OutOfRangeCluster").unwrap().repairable);
    }

    #[test]
    fn bitmap_rebuild_keeps_bits_past_the_last_cluster() {
        let mut raw = Cursor::new(Vec::new());
        crate::ntfs_format::create_blank_ntfs(&mut raw, 32 * 1024 * 1024 - 3 * 4096, 64, None)
            .unwrap();
        let mut img = Cursor::new(raw.into_inner());
        run_repair(&mut img);
        let (g, mut bm) = read_bitmap(&mut img);
        let (last, tail) = (
            (g.total_clusters / 8) as usize,
            !((1u8 << (g.total_clusters % 8)) - 1),
        );
        assert_ne!(g.total_clusters % 8, 0, "need a partial last byte");
        bm[last] |= tail;
        write_bitmap(&mut img, &bm);
        assert!(run_fsck(&mut img).errors.is_empty());
        leak_one_cluster(&mut img);
        run_repair(&mut img);
        assert!(run_fsck(&mut img).errors.is_empty());
        assert_eq!(read_bitmap(&mut img).1[last] & tail, tail);
    }

    // ---- Phase 2: per-record damage, $MFT:$BITMAP. ----

    /// Disk offset of MFT record `rec` on a fresh volume, whose MFT is one run.
    fn record_offset(img: &mut Img, rec: u64) -> u64 {
        let g = open(img).fsck_geometry();
        g.partition_offset + g.mft_cluster * g.cluster_size + rec * g.mft_record_size as u64
    }

    /// Apply `edit` to record `rec` as stored on disk (fixup in place, not applied).
    fn edit_raw_record(img: &mut Img, rec: u64, edit: impl FnOnce(&mut Vec<u8>)) {
        let off = record_offset(img, rec);
        let mut fs = open(img);
        let mut raw = fs.fsck_read_raw_record(rec).unwrap();
        edit(&mut raw);
        fs.fsck_write_raw(off, &raw).unwrap();
        fs.fsck_flush_writer().unwrap();
    }

    /// Apply `edit` to the fixed-up record `rec` and write it back with a fresh fixup.
    fn edit_record(img: &mut Img, rec: u64, edit: impl FnOnce(&mut Vec<u8>)) {
        let mut fs = open(img);
        let mut r = fs.fsck_read_in_use_record(rec).unwrap().unwrap();
        edit(&mut r);
        fs.write_mft_record(rec, &mut r).unwrap();
        fs.fsck_flush_writer().unwrap();
    }

    fn flip_mft_bitmap_bit(img: &mut Img, rec: u64) {
        let mut fs = open(img);
        let mut bm = fs.read_mft_bitmap().unwrap();
        bm[(rec / 8) as usize] ^= 1 << (rec % 8);
        fs.fsck_write_mft_bitmap(&bm).unwrap();
        fs.fsck_flush_writer().unwrap();
    }

    /// The flags, sizes and runs of a file's non-resident `$DATA`, edited in place.
    fn edit_data_attr(img: &mut Img, rec: u64, edit: impl FnOnce(&mut [u8])) {
        edit_record(img, rec, |r| {
            let mut a = u16::from_le_bytes([r[0x14], r[0x15]]) as usize;
            while r[a] != 0x80 {
                a += u32::from_le_bytes(r[a + 4..a + 8].try_into().unwrap()) as usize;
            }
            assert_eq!(r[a + 8], 1, "non-resident");
            edit(&mut r[a..])
        });
    }

    #[test]
    fn compressed_uninitialised_and_encrypted_data() {
        use disk_core::filesystem::{CreateFileOptions, EditableFilesystem};
        const UNIT: usize = 65536;
        let mut img = Cursor::new(Vec::new());
        crate::ntfs_format::create_blank_ntfs(&mut img, 16 * 1024 * 1024, 64, None).unwrap();
        // Sixteen 4 KiB chunks of one letter each, as LZNT1 stores them; 6 bytes a chunk.
        let mut data = vec![0u8; UNIT + 5000];
        for i in 0..16 {
            data[i * 6..i * 6 + 6].copy_from_slice(&[3, 0xB0, 2, b'a' + i as u8, 0xFC, 0x0F]);
        }
        data[UNIT..].fill(b'z');
        {
            let mut fs = open(&mut img);
            let root = fs.root().unwrap();
            let opts = CreateFileOptions::default();
            let len = data.len() as u64;
            fs.create_file(&root, "c", &mut Cursor::new(&data), len, &opts)
                .unwrap();
            fs.sync_metadata().unwrap();
        }
        let read = |img: &mut Img| {
            let mut fs = open(img);
            let root = fs.root().unwrap();
            let e = fs.list_directory(&root).unwrap().remove(0);
            let mut out = Vec::new();
            let streamed = fs.write_file_to(&e, &mut out).map(|_| out);
            let whole = fs.read_file(&e, usize::MAX);
            assert_eq!(whole.is_ok(), streamed.is_ok());
            if let (Ok(a), Ok(b)) = (&whole, &streamed) {
                assert!(a.starts_with(b), "read_file and write_file_to agree");
                assert_eq!(fs.read_file(&e, 5000).unwrap(), a[..5000]);
            }
            streamed
        };
        assert_eq!(read(&mut img).unwrap(), data);
        let rec = {
            let mut fs = open(&mut img);
            let root = fs.root().unwrap();
            fs.list_directory(&root).unwrap()[0].location
        };

        // Unit 0 keeps its first cluster and a hole; unit 1 is full, so stored raw.
        edit_data_attr(&mut img, rec, |a| {
            assert_eq!((a[0x40], a[0x41]), (0x21, 18));
            let lcn = [a[0x42], a[0x43]];
            a[0x0C] = 1;
            a[0x22] = 4;
            let runs = [0x21, 1, lcn[0], lcn[1], 1, 15, 0x11, 16, 16, 0];
            let len = u32::from_le_bytes(a[4..8].try_into().unwrap()) as usize;
            let tail = a[len..].to_vec();
            a[0x40..0x4A].copy_from_slice(&runs);
            a[0x4A..0x50].fill(0);
            a[4..8].copy_from_slice(&0x50u32.to_le_bytes());
            let end = a.len();
            a[0x50..].copy_from_slice(&tail[..end - 0x50]);
        });
        let mut want: Vec<u8> = (0..16).flat_map(|i| [b'a' + i as u8; 4096]).collect();
        want.extend_from_slice(&[b'z'; 5000]);
        assert!(read(&mut img).unwrap() == want, "decompressed");

        // Past the initialised size a file reads as zeros.
        edit_data_attr(&mut img, rec, |a| {
            a[0x38..0x40].copy_from_slice(&(UNIT as u64 + 10).to_le_bytes());
        });
        want[UNIT + 10..].fill(0);
        assert!(read(&mut img).unwrap() == want, "uninitialised tail");

        // A damaged size cannot outrun the runs, and damaged chunks are an error.
        edit_data_attr(&mut img, rec, |a| a[0x30..0x38].fill(0x7F));
        let _ = read(&mut img);
        edit_data_attr(&mut img, rec, |a| a[0x22] = 60);
        assert!(read(&mut img).is_err());

        // Encrypted data is refused, not handed out as the file.
        edit_data_attr(&mut img, rec, |a| a[0x0C..0x0E].copy_from_slice(&[0, 0x40]));
        let err = read(&mut img).unwrap_err().to_string();
        assert!(err.contains("encrypted"), "{err}");
    }

    /// Windows leaves stale sizes in directory entries; NT's own `setuplog.txt` had one.
    #[test]
    fn a_files_size_comes_from_its_record() {
        use disk_core::filesystem::{CreateFileOptions, EditableFilesystem};
        let mut img = Cursor::new(Vec::new());
        crate::ntfs_format::create_blank_ntfs(&mut img, 16 * 1024 * 1024, 64, None).unwrap();
        let mut fs = open(&mut img);
        let root = fs.root().unwrap();
        let opts = CreateFileOptions::default();
        let body = [9u8; 5000];
        let e = fs
            .create_file(&root, "log", &mut Cursor::new(&body), 5000, &opts)
            .unwrap();
        fs.sync_metadata().unwrap();
        drop(fs);
        edit_data_attr(&mut img, e.location, |a| {
            a[0x30..0x38].copy_from_slice(&6000u64.to_le_bytes());
            a[0x38..0x40].copy_from_slice(&6000u64.to_le_bytes());
        });
        let mut fs = open(&mut img);
        let listed = fs.list_directory(&root).unwrap().remove(0);
        assert_eq!(listed.size, 6000);
        let mut out = Vec::new();
        fs.write_file_to(&listed, &mut out).unwrap();
        assert_eq!(out.len(), 6000);
    }

    /// fs-pc before 0.2.8 dropped a small file's `$DATA` when it did not fit beside the name.
    #[test]
    fn a_file_keeps_its_data_at_every_name_and_size() {
        use crate::ntfs_format::{
            create_ntfs_version, NtfsFormatParams, NtfsGeometry, NtfsVersion,
        };
        use disk_core::filesystem::{
            CreateDirectoryOptions, CreateFileOptions, EditableFilesystem,
        };
        for version in [NtfsVersion::V1_2, NtfsVersion::V3_1] {
            let mut img = Cursor::new(Vec::new());
            let params = NtfsFormatParams {
                total_size: 32 * 1024 * 1024,
                geometry: NtfsGeometry::with_cluster_size(512, 512).unwrap(),
                mft_records_hint: 2048,
                label: None,
            };
            create_ntfs_version(&mut img, &params, version).unwrap();
            let mut fs = open(&mut img);
            let root = fs.root().unwrap();
            let dirs = CreateDirectoryOptions::default();
            let opts = CreateFileOptions::default();
            let body = |len: usize| -> Vec<u8> { (0..len).map(|i| (i % 251) as u8).collect() };
            // A folder under the root inherits by id on 3.x, one in it by descriptor.
            for name_len in [5usize, 12, 30, 31, 32, 60, 120, 200, 254, 255] {
                let at = fs
                    .create_directory(&root, &format!("in {name_len}"), &dirs)
                    .unwrap();
                let parent = if name_len == 12 { &root } else { &at };
                let mut made = Vec::new();
                {
                    for len in (0..800).filter(|l| l % 37 == 0 || (600..700).contains(l)) {
                        if name_len != 12 && name_len != 31 && len % 37 != 0 && len % 8 != 0 {
                            continue;
                        }
                        let name = format!("{len:04}{}", "n".repeat(name_len - 4));
                        let data = body(len);
                        fs.create_file(parent, &name, &mut Cursor::new(&data), len as u64, &opts)
                            .unwrap();
                        made.push((name, len));
                    }
                }
                let listed = fs.list_directory(parent).unwrap();
                for (name, len) in &made {
                    let e = listed.iter().find(|e| &e.name == name).unwrap();
                    assert_eq!(e.size, *len as u64, "{version:?} {len}");
                    assert!(
                        fs.read_file(e, 9999).unwrap() == body(*len),
                        "{version:?} {len}"
                    );
                }
            }
            // A folder whose own name leaves no room to grow its index refuses the file whole.
            let full = fs.create_directory(&root, &"f".repeat(255), &dirs).unwrap();
            for i in 0..60 {
                let name = format!("{i:03}{}", "m".repeat(60));
                let made = fs.create_file(&full, &name, &mut Cursor::new(b"x"), 1, &opts);
                let there = fs.list_directory(&full).unwrap();
                assert_eq!(there.iter().any(|e| e.name == name), made.is_ok());
            }
            // A longer name that no longer fits is refused with the file still in its place.
            let data = body(600);
            let e = fs
                .create_file(&root, "short", &mut Cursor::new(&data), 600, &opts)
                .unwrap();
            let long = "L".repeat(255);
            if fs.rename(&root, &e, &long).is_err() {
                let found = fs.list_directory(&root).unwrap();
                assert!(found.iter().any(|f| f.name == "short"));
            }
            fs.sync_metadata().unwrap();
            drop(fs);
            let r = run_fsck(&mut img);
            assert!(r.is_clean(), "{version:?}: {:?}", r.errors);
            edit_record(&mut img, e.location, |r| {
                let mut a = u16::from_le_bytes([r[0x14], r[0x15]]) as usize;
                while r[a] != 0x80 {
                    a += u32::from_le_bytes(r[a + 4..a + 8].try_into().unwrap()) as usize;
                }
                r[a..a + 8].copy_from_slice(&[0xFF, 0xFF, 0xFF, 0xFF, 0, 0, 0, 0]);
                r[0x18..0x1C].copy_from_slice(&(a as u32 + 8).to_le_bytes());
            });
            assert!(codes(&run_fsck(&mut img)).contains(&"FileWithoutData".to_string()));
        }
    }

    /// Bits set in `$MFT:$BITMAP` past the last record, and the number of bits there.
    fn bits_past_mft_end(img: &mut Img) -> (usize, u64) {
        let mut fs = open(img);
        let (bm, records) = (
            fs.read_mft_bitmap().unwrap(),
            fs.mft_record_count().unwrap(),
        );
        let bits = bm.len() as u64 * 8;
        let set = (records..bits).filter(|n| bm[(n / 8) as usize] & (1 << (n % 8)) != 0);
        (set.count(), bits - records)
    }

    #[test]
    fn grown_mft_leaves_the_bits_past_its_end_clear() {
        use crate::ntfs_format::{
            create_ntfs_version, NtfsFormatParams, NtfsGeometry, NtfsVersion,
        };
        use disk_core::filesystem::{CreateFileOptions, EditableFilesystem};
        for version in [NtfsVersion::V1_2, NtfsVersion::V3_1] {
            let mut img = Cursor::new(Vec::new());
            let params = NtfsFormatParams {
                total_size: 16 * 1024 * 1024,
                geometry: NtfsGeometry::with_cluster_size(512, 512).unwrap(),
                mft_records_hint: 66,
                label: None,
            };
            create_ntfs_version(&mut img, &params, version).unwrap();
            assert_eq!(bits_past_mft_end(&mut img).0, 0, "{version:?}: fresh");
            assert!(run_fsck(&mut img).warnings.is_empty(), "{version:?}: fresh");
            {
                let mut fs = open(&mut img);
                let root = fs.root().unwrap();
                for i in 0..220 {
                    let opts = CreateFileOptions::default();
                    fs.create_file(&root, &format!("f{i}"), &mut Cursor::new(b"x"), 1, &opts)
                        .unwrap();
                }
                fs.sync_metadata().unwrap();
            }
            let (set, spare) = bits_past_mft_end(&mut img);
            assert!(set == 0 && spare > 0, "{version:?}: {set} of {spare}");
            let r = run_fsck(&mut img);
            assert!(r.is_clean(), "{version:?}: {r:?}");

            // What fs-pc before 0.2.8 left after growing the MFT.
            let last = bits_past_mft_end(&mut img).1 - 1;
            let end = open(&mut img).mft_record_count().unwrap();
            flip_mft_bitmap_bit(&mut img, end + last);
            assert_eq!(codes(&run_fsck(&mut img)), ["MftBitmapPastEnd"]);
            run_repair(&mut img);
            assert!(run_fsck(&mut img).is_clean());
            assert_eq!(bits_past_mft_end(&mut img).0, 0);
        }
    }

    #[test]
    fn mft_mapping_only_sixteen_records_is_checked_not_refused() {
        // A raw read taken mid-format, as win11-unclean is, has $MFT mapping 16 records.
        let (mut img, _, _) = blank_with_two_files();
        let clusters = {
            let fs = open(&mut img);
            16 * 1024 / fs.fsck_geometry().cluster_size
        };
        edit_record(&mut img, 0, |r| {
            let mut pos = u16::from_le_bytes([r[0x14], r[0x15]]) as usize;
            while u32::from_le_bytes(r[pos..pos + 4].try_into().unwrap()) != 0x80 {
                pos += u32::from_le_bytes(r[pos + 4..pos + 8].try_into().unwrap()) as usize;
            }
            let mp = pos + u16::from_le_bytes([r[pos + 0x20], r[pos + 0x21]]) as usize;
            let lb = (r[mp] & 0x0F) as usize;
            let len = clusters.to_le_bytes();
            r[mp + 1..mp + 1 + lb].copy_from_slice(&len[..lb]);
        });
        let r = run_fsck(&mut img);
        assert!(!r.errors.is_empty(), "the shortened $MFT leaves findings");
    }

    #[test]
    fn torn_record_is_reported_and_blocks_the_bitmap_rebuild() {
        let (mut img, _, b) = blank_with_two_files();
        edit_raw_record(&mut img, b, |r| r[510] ^= 0xFF);
        leak_one_cluster(&mut img);
        let r = run_fsck(&mut img);
        let torn = issue(&r.errors, "RecordFixupMismatch").expect("torn record reported");
        assert!(
            torn.message.contains(&format!("record {b}")),
            "{}",
            torn.message
        );
        // b's clusters are unknown now, so freeing "leaked" clusters could free b's data.
        assert!(!issue(&r.errors, "BitmapLeaked").unwrap().repairable);
        assert!(run_repair(&mut img).fixes_applied.is_empty());
    }

    #[test]
    fn baad_record_is_reported() {
        let (mut img, a, _) = blank_with_two_files();
        edit_raw_record(&mut img, a, |r| r[0..4].copy_from_slice(b"BAAD"));
        assert!(issue(&run_fsck(&mut img).errors, "RecordBaad").is_some());
    }

    #[test]
    fn bad_record_header_is_reported() {
        let (mut img, a, _) = blank_with_two_files();
        edit_record(&mut img, a, |r| {
            let n = u32::from_le_bytes(r[0x18..0x1C].try_into().unwrap()) + 8;
            r[0x18..0x1C].copy_from_slice(&n.to_le_bytes());
        });
        let r = run_fsck(&mut img);
        let x = issue(&r.errors, "RecordBytesInUse").expect("bytes in use reported");
        assert!(
            !x.repairable && x.message.contains(&format!("record {a}")),
            "{}",
            x.message
        );
    }

    #[test]
    fn orphan_extension_record_is_reported() {
        let (mut img, a, b) = blank_with_two_files();
        // b claims to extend a, but a's (absent) attribute list does not name it.
        let a_seq = {
            let mut fs = open(&mut img);
            let r = fs.fsck_read_in_use_record(a).unwrap().unwrap();
            u16::from_le_bytes([r[0x10], r[0x11]])
        };
        edit_record(&mut img, b, |r| {
            r[0x20..0x28].copy_from_slice(&(a | (a_seq as u64) << 48).to_le_bytes())
        });
        assert!(issue(&run_fsck(&mut img).errors, "ExtensionRecordUnlisted").is_some());
        edit_record(&mut img, b, |r| {
            r[0x20..0x28].copy_from_slice(&(a | 0x7777u64 << 48).to_le_bytes())
        });
        assert!(issue(&run_fsck(&mut img).errors, "ExtensionRecordOrphan").is_some());
        // An extension of $MFT names record 0; Windows writes them once $MFT fragments.
        edit_record(&mut img, b, |r| {
            r[0x20..0x28].copy_from_slice(&(1u64 << 48).to_le_bytes())
        });
        let r = run_fsck(&mut img);
        let x = issue(&r.errors, "ExtensionRecordUnlisted").expect("an extension of record 0");
        assert!(x.message.contains("base record 0"), "{}", x.message);
    }

    #[test]
    fn mft_bitmap_mismatches_are_repaired() {
        let (mut img, a, _) = blank_with_two_files();
        let free = {
            let mut fs = open(&mut img);
            (30..64)
                .find(|&n| fs.fsck_read_in_use_record(n).unwrap().is_none())
                .unwrap()
        };
        flip_mft_bitmap_bit(&mut img, a);
        flip_mft_bitmap_bit(&mut img, free);
        let r = run_fsck(&mut img);
        let used = issue(&r.errors, "MftBitmapUsedButFree").expect("cleared bit reported");
        let leak = issue(&r.errors, "MftBitmapLeaked").expect("set bit reported");
        assert!(used.repairable && used.message.contains(&format!("record {a}")));
        assert!(leak.repairable && leak.message.contains(&format!("record {free}")));
        let rep = run_repair(&mut img);
        assert!(
            rep.fixes_applied.iter().any(|f| f.contains("$MFT:$BITMAP")),
            "{:?}",
            rep
        );
        let after = run_fsck(&mut img);
        assert!(after.errors.is_empty(), "{:?}", after.errors);
    }

    /// One 4 KiB restart page: system page 4096, restart area at 0x30, log version 1.1.
    fn restart_page(lsn: u64, in_use: u16, flags: u16) -> Vec<u8> {
        let mut p = vec![0u8; 4096];
        p[0..4].copy_from_slice(b"RSTR");
        p[0x10..0x14].copy_from_slice(&4096u32.to_le_bytes());
        p[0x18..0x1A].copy_from_slice(&0x30u16.to_le_bytes());
        p[0x1A..0x1C].copy_from_slice(&1i16.to_le_bytes());
        p[0x1C..0x1E].copy_from_slice(&1i16.to_le_bytes());
        p[0x30..0x38].copy_from_slice(&lsn.to_le_bytes());
        p[0x3C..0x3E].copy_from_slice(&in_use.to_le_bytes());
        p[0x3E..0x40].copy_from_slice(&flags.to_le_bytes());
        p
    }

    #[test]
    fn logfile_state_reads_restart_areas() {
        let two = |x: Vec<u8>, y: Vec<u8>| [x, y].concat();
        assert_eq!(logfile_state(&[0xFF; 8192]).0, LogState::Empty);
        assert_eq!(logfile_state(&[0u8; 8192]).0, LogState::Unreadable);
        // Windows 2000 / NT 4.0: no client in use. Server 2003: the clean flag.
        let c = two(restart_page(5, 0xFFFF, 0), restart_page(4, 0, 0));
        assert_eq!(logfile_state(&c).0, LogState::Clean);
        let c = two(restart_page(5, 0, 2), restart_page(4, 0, 2));
        assert_eq!(logfile_state(&c).0, LogState::Clean);
        // NT 4.0's and 3.51's `chkdsk /f` rewrite both pages under their own signature.
        let mut c = two(restart_page(5, 0xFFFF, 1), restart_page(5, 0xFFFF, 1));
        c[..4].copy_from_slice(b"CHKD");
        c[4096..4100].copy_from_slice(b"CHKD");
        assert_eq!(logfile_state(&c).0, LogState::Clean);
        // The page with the newer LSN wins, whichever slot it is in.
        let (st, ra) = logfile_state(&two(restart_page(4, 0xFFFF, 0), restart_page(9, 0, 1)));
        assert_eq!(st, LogState::NotClean);
        assert_eq!(ra.unwrap().lsn, 9);
    }

    /// Overwrite the start of `$LogFile` with two not-clean restart pages.
    fn make_log_not_clean(img: &mut Img) {
        let mut fs = open(img);
        let g = fs.fsck_geometry();
        let r = fs.fsck_read_in_use_record(2).unwrap().unwrap();
        let (lcn, _) = fs.fsck_record_clusters(&r)[0];
        let pages = [restart_page(9, 0, 0), restart_page(8, 0, 0)].concat();
        fs.fsck_write_raw(g.partition_offset + lcn * g.cluster_size, &pages)
            .unwrap();
        fs.fsck_flush_writer().unwrap();
    }

    #[test]
    fn unclean_log_refuses_every_repair() {
        let mut img = load();
        make_log_not_clean(&mut img);
        leak_one_cluster(&mut img);
        let r = run_fsck(&mut img);
        assert!(issue(&r.warnings, "LogFileNotClean").is_some());
        assert!(!issue(&r.errors, "BitmapLeaked").unwrap().repairable);
        assert!(!r.repairable);
        let rep = run_repair(&mut img);
        assert!(rep.fixes_applied.is_empty(), "{:?}", rep.fixes_applied);
        assert!(codes(&run_fsck(&mut img)).contains(&"BitmapLeaked".to_string()));
    }

    #[test]
    fn hibernated_volume_refuses_every_repair() {
        use disk_core::filesystem::{CreateFileOptions, EditableFilesystem};
        for (sig, hibernated) in [(b"HIBR", true), (b"wake", false)] {
            let (mut img, _, _) = blank_with_two_files();
            {
                let mut fs = open(&mut img);
                let root = fs.root().unwrap();
                let mut data = vec![0u8; 8192];
                data[..4].copy_from_slice(sig);
                fs.create_file(
                    &root,
                    "hiberfil.sys",
                    &mut &data[..],
                    8192,
                    &CreateFileOptions::default(),
                )
                .unwrap();
                fs.sync_metadata().unwrap();
            }
            img.set_position(0);
            leak_one_cluster(&mut img);
            let r = run_fsck(&mut img);
            assert_eq!(issue(&r.warnings, "VolumeHibernated").is_some(), hibernated);
            assert_eq!(r.repairable, !hibernated);
        }
    }

    // ---- Oracle: Windows chkdsk via scripts/ntfs-chkdsk.ps1 (docs/ntfs_fsck_plan.md). ----

    /// Mark one free cluster allocated in `$Bitmap`: a leak both our fsck and chkdsk report.
    fn leak_one_cluster(img: &mut Img) {
        let (g, mut bm) = read_bitmap(img);
        let free = (0..g.total_clusters)
            .find(|&c| (c / 8) < bm.len() as u64 && bm[(c / 8) as usize] & (1 << (c % 8)) == 0)
            .expect("a free cluster");
        bm[(free / 8) as usize] |= 1 << (free % 8);
        write_bitmap(img, &bm);
    }

    /// Some(true) when chkdsk finds the volume clean; None when the oracle is not opted in.
    /// Opt in with RB_CHKDSK_ORACLE=1 from an elevated prompt; once in, a harness error fails.
    #[cfg(windows)]
    fn chkdsk_says_clean(img: &Img) -> Option<bool> {
        use std::process::Command;
        use std::sync::atomic::{AtomicU32, Ordering};
        static NONCE: AtomicU32 = AtomicU32::new(0);

        if std::env::var_os("RB_CHKDSK_ORACLE").is_none() {
            eprintln!("skipping: set RB_CHKDSK_ORACLE=1 in an elevated prompt to run chkdsk");
            return None;
        }
        let n = NONCE.fetch_add(1, Ordering::Relaxed);
        let path = std::env::temp_dir().join(format!("rb_ntfs_{}_{n}.img", std::process::id()));
        std::fs::write(&path, img.get_ref()).unwrap();
        let script = concat!(env!("CARGO_MANIFEST_DIR"), "/../../scripts/ntfs-chkdsk.ps1");
        let out = Command::new("pwsh")
            .args(["-NoProfile", "-File", script, "-Image"])
            .arg(&path)
            .output();
        let _ = std::fs::remove_file(&path);
        let out = out.expect("run pwsh (PowerShell 7) for the chkdsk oracle");
        let text = String::from_utf8_lossy(&out.stdout);
        match out.status.code() {
            Some(0) => Some(true),
            Some(1) => Some(false),
            _ => panic!("chkdsk oracle could not run:\n{text}"),
        }
    }

    #[cfg(windows)]
    #[test]
    fn oracle_chkdsk_agrees_after_repair() {
        let mut img = load();
        leak_one_cluster(&mut img);
        run_repair(&mut img);
        if let Some(clean) = chkdsk_says_clean(&img) {
            assert!(clean, "chkdsk should find our repaired volume clean");
        }
    }

    // The control: chkdsk must flag the same damage unrepaired, or its "clean" above means nothing.
    #[cfg(windows)]
    #[test]
    fn oracle_chkdsk_control_flags_damage() {
        let mut img = load();
        leak_one_cluster(&mut img);
        assert!(codes(&run_fsck(&mut img)).contains(&"BitmapLeaked".to_string()));
        if let Some(clean) = chkdsk_says_clean(&img) {
            assert!(!clean, "chkdsk should flag a leaked cluster");
        }
    }
}
