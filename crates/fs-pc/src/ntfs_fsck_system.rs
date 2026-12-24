//! System-file checks for NTFS fsck (Phase 4 of `docs/ntfs_fsck_plan.md`).
//!
//! The MFT walk hands every in-use record to [`SystemScan::note_record`], which keeps each
//! security id and quota owner id `$STANDARD_INFORMATION` names, and each `$OBJECT_ID` and
//! `$REPARSE_POINT`. [`SystemScan::check`] then checks:
//!
//! - **System records 0-11**: in use, named as their number says (`$Secure` at 9 on NTFS
//!   3.x, `$Quota` on 1.x, where 11 is unnamed), filed in the root, and flagged a directory
//!   exactly when they are one (the root, and `$Extend` on 3.x).
//! - **`$UpCase`**: 128 KiB, ASCII mapped as Windows maps it, and every code unit's upper
//!   case its own upper case. When it is Windows 8 to 11's table, `$Info` must hold its
//!   checksum; a missing `$Info` is a warning, as Windows 7 and older write none.
//! - **`$Secure`** (3.x): each `$SDS` entry sits where its header says, hashes as its header
//!   says, and matches its mirror copy 256 KiB on; `$SII` (by id) and `$SDH` (by hash, id)
//!   index exactly the same entries, each pointing at its `$SDS` entry; every security id a
//!   record names is in `$SII`, and no record has both an id and its own descriptor. The hash and layout are those of the public format notes.
//! - **`$Extend`** (3.x): `$ObjId:$O` and `$Reparse:$R` entries each name a live record
//!   holding that object id or reparse tag, and every such record is indexed; every owner id
//!   in `$Quota:$O` and in the records' `$STANDARD_INFORMATION` has a `$Quota:$Q` entry.
//! - **The view indexes themselves**: the same B-tree structure rules as `$I30`, collation
//!   order for the numeric collations (`$Quota:$O` sorts by SID and is not judged), and the
//!   `$BITMAP` against the blocks reached.
//!
//! Memory is one entry per security id, owner id, object id and reparse point, plus one
//! 256 KiB `$SDS` chunk and its mirror. Everything here is report-only.

use std::cmp::Ordering;
use std::collections::{HashMap, HashSet};
use std::io::{Read, Seek};

use crate::ntfs::{apply_fixup, idx_vcn_to_stream_offset, DataRun, NtfsFilesystem};
use crate::ntfs_fsck_index::{
    attrs, bad_clusters_per_block, bit, joined_stream, key_name, read_record, read_stream,
    read_upcase, record_attrs, set_bit, show, u16_at, u32_at, u64_at, utf16, Attr, Report,
    REF_MASK,
};
use crate::ntfs_fsck_record::check_fixup;
use crate::ntfs_tables::{UPCASE, UPCASE_INFO};
use disk_core::filesystem::FilesystemError;

const ENTRY_NODE: u32 = 0x01;
const ENTRY_END: u32 = 0x02;
const MAX_DEPTH: usize = 32;
/// `$SDS` is written in 256 KiB chunks, each followed by its mirror.
const SDS_CHUNK: u64 = 256 * 1024;
/// hash, security id, offset, length.
const SDS_HEADER: usize = 20;

/// The names records 0-11 carry on NTFS 3.x.
const SYSTEM_NAMES: [&str; 12] = [
    "$MFT", "$MFTMirr", "$LogFile", "$Volume", "$AttrDef", ".", "$Bitmap", "$Boot", "$BadClus",
    "$Secure", "$UpCase", "$Extend",
];

fn units(s: &str) -> Vec<u16> {
    s.encode_utf16().collect()
}

/// The `$SDS` hash: each 32-bit word added to the running hash rotated left by 3.
fn sd_hash(sd: &[u8]) -> u32 {
    sd.chunks_exact(4).fold(0u32, |h, w| {
        u32::from_le_bytes([w[0], w[1], w[2], w[3]]).wrapping_add(h.rotate_left(3))
    })
}

/// A reparse point as the MFT walk saw it: the tag, or the runs to read it from.
struct Reparse {
    tag: Option<u32>,
    runs: Vec<DataRun>,
    indexed: bool,
}

/// What the MFT walk learned that the system-file checks need.
pub(crate) struct SystemScan {
    major: u8,
    /// Security id -> (records naming it, first such record).
    sec_ids: HashMap<u32, (u64, u64)>,
    /// Quota owner id -> (records naming it, first such record).
    owners: HashMap<u32, (u64, u64)>,
    /// Record -> (object id, indexed).
    obj_ids: HashMap<u64, ([u8; 16], bool)>,
    reparse: HashMap<u64, Reparse>,
    /// Records with both a security id and a `$SECURITY_DESCRIPTOR`.
    beside: Vec<(u64, u32)>,
    /// What chkdsk accepts but Windows does not write: (code, message).
    pub(crate) warnings: Vec<(&'static str, String)>,
    /// `$SII` entries, for the stats.
    pub(crate) descriptors: u64,
}

impl SystemScan {
    pub(crate) fn new(major: u8) -> Self {
        SystemScan {
            major,
            sec_ids: HashMap::new(),
            owners: HashMap::new(),
            obj_ids: HashMap::new(),
            reparse: HashMap::new(),
            beside: Vec::new(),
            warnings: Vec::new(),
            descriptors: 0,
        }
    }

    /// Note an in-use, fixed-up record; `base` is its base record when it is an extension.
    pub(crate) fn note_record(&mut self, n: u64, rec: &[u8], base: Option<u64>) {
        let owner = base.unwrap_or(n);
        let all = attrs(rec);
        let own_sd = all.iter().any(|a| a.atype == 0x50);
        for a in all {
            match a.atype {
                0x10 if a.resident() => {
                    // A 48-byte NTFS 1.x $STANDARD_INFORMATION has neither id.
                    let Some(v) = a.value().filter(|v| v.len() >= 0x38) else {
                        continue;
                    };
                    let tally = |m: &mut HashMap<u32, (u64, u64)>, id: u32| {
                        m.entry(id).or_insert((0, owner)).0 += 1;
                    };
                    // Id 0 is none assigned: Windows 2000 writes it on ordinary files.
                    if u32_at(v, 0x34) != 0 {
                        tally(&mut self.sec_ids, u32_at(v, 0x34));
                        if own_sd {
                            self.beside.push((owner, u32_at(v, 0x34)));
                        }
                    }
                    if u32_at(v, 0x30) != 0 {
                        tally(&mut self.owners, u32_at(v, 0x30));
                    }
                }
                0x40 if a.resident() => {
                    if let Some(id) = a.value().and_then(|v| v.get(0..16)) {
                        self.obj_ids.insert(owner, (id.try_into().unwrap(), false));
                    }
                }
                0xC0 => {
                    let (tag, runs) = if a.resident() {
                        (
                            a.value().filter(|v| v.len() >= 4).map(|v| u32_at(v, 0)),
                            Vec::new(),
                        )
                    } else {
                        (None, a.stream().map(|s| s.2).unwrap_or_default())
                    };
                    self.reparse.insert(
                        owner,
                        Reparse {
                            tag,
                            runs,
                            indexed: false,
                        },
                    );
                }
                _ => {}
            }
        }
    }

    pub(crate) fn check<R: Read + Seek + Send>(
        &mut self,
        fs: &mut NtfsFilesystem<R>,
        cap: u64,
        seq: &[u16],
        live: &dyn Fn(u64) -> bool,
        is_ext: &dyn Fn(u64) -> bool,
        report: &mut Report,
    ) -> Result<(), FilesystemError> {
        let named = self.system_records(fs, cap, live, report)?;
        check_upcase(fs, report);
        self.upcase_info(fs, report)?;
        if self.major < 3 {
            return Ok(());
        }
        for (rec, id) in std::mem::take(&mut self.beside) {
            report("SecurityIdBeside", rec, format!("security id {id}"));
        }
        if named.contains(&9) {
            self.secure(fs, report)?;
        }
        if named.contains(&11) {
            let refs = Refs { seq, live, is_ext };
            self.extend(fs, &refs, report)?;
        }
        Ok(())
    }

    /// Records 0-11 by name, parent and directory flag; returns those named as expected.
    fn system_records<R: Read + Seek + Send>(
        &self,
        fs: &mut NtfsFilesystem<R>,
        cap: u64,
        live: &dyn Fn(u64) -> bool,
        report: &mut Report,
    ) -> Result<Vec<u64>, FilesystemError> {
        let mut named = Vec::new();
        for n in 0..12u64.min(cap) {
            let want = match (self.major >= 3, n) {
                (false, 9) => "$Quota",
                (false, 11) => continue,
                _ => SYSTEM_NAMES[n as usize],
            };
            if !live(n) {
                report("SystemRecordFree", n, format!("{want} is not in use"));
                continue;
            }
            let Some(rec) = read_record(fs, n)? else {
                continue;
            };
            let names: Vec<(u64, Vec<u16>)> = attrs(&rec)
                .iter()
                .filter(|a| a.atype == 0x30 && a.resident())
                .filter_map(|a| {
                    let v = a.value()?;
                    // Namespace 2 is a DOS 8.3 alias.
                    (v.get(65) != Some(&2))
                        .then(|| Some((u64_at(v, 0) & REF_MASK, utf16(key_name(v)?))))?
                })
                .collect();
            match names.iter().find(|(_, name)| *name == units(want)) {
                Some(&(parent, _)) => {
                    named.push(n);
                    if parent != 5 {
                        report(
                            "SystemRecordParent",
                            n,
                            format!("{want} filed in directory {parent}"),
                        );
                    }
                }
                None => {
                    let has: Vec<String> = names
                        .iter()
                        .map(|(_, u)| String::from_utf16_lossy(u))
                        .collect();
                    report(
                        "SystemRecordName",
                        n,
                        format!("named '{}', expected {want}", has.join("', '")),
                    );
                }
            }
            let is_dir = u16_at(&rec, 0x16) & 0x0002 != 0;
            if is_dir != (n == 5 || (n == 11 && self.major >= 3)) {
                report(
                    "SystemRecordFlags",
                    n,
                    format!(
                        "{want} {} the directory flag",
                        if is_dir { "has" } else { "lacks" }
                    ),
                );
            }
        }
        Ok(named)
    }

    /// `$UpCase:$Info` against the table it sums, when that is Windows 8 to 11's own table.
    fn upcase_info<R: Read + Seek + Send>(
        &mut self,
        fs: &mut NtfsFilesystem<R>,
        report: &mut Report,
    ) -> Result<(), FilesystemError> {
        if read_upcase(fs) != Some(utf16(UPCASE)) {
            return Ok(());
        }
        let Some(rec) = read_record(fs, 10)? else {
            return Ok(());
        };
        let all = attrs(&rec);
        let info = all
            .iter()
            .find(|a| a.atype == 0x80 && a.name == units("$Info"));
        match info {
            Some(a) if a.value().and_then(|v| v.get(8..16)) == Some(&UPCASE_INFO[8..16]) => {}
            Some(_) => report("UpCaseBad", 10, "$Info holds the wrong checksum".into()),
            None => self.warnings.push((
                "UpCaseInfoMissing",
                "$UpCase has no $Info stream: chkdsk on Windows 11 calls the table bad and \
                 rewrites it"
                    .into(),
            )),
        }
        Ok(())
    }

    fn secure<R: Read + Seek + Send>(
        &mut self,
        fs: &mut NtfsFilesystem<R>,
        report: &mut Report,
    ) -> Result<(), FilesystemError> {
        let Some(rec) = read_record(fs, 9)? else {
            return Ok(());
        };
        let all = record_attrs(fs, 9, &rec)?;
        let sds_pieces: Vec<&Attr> = all
            .iter()
            .filter(|a| a.atype == 0x80 && a.name == units("$SDS"))
            .collect();
        let Some((size, runs)) = joined_stream(&sds_pieces) else {
            report("SecureBad", 9, "no non-resident $SDS stream".into());
            return Ok(());
        };
        let sds = read_sds(fs, size, &runs, report)?;
        let (Some(sii), Some(sdh)) = (
            view(fs, 9, &all, "$SII", report)?,
            view(fs, 9, &all, "$SDH", report)?,
        ) else {
            report("SecureBad", 9, "$SII or $SDH index missing".into());
            return Ok(());
        };

        let header = |d: &[u8]| -> Option<(u32, u32, u64, u32)> {
            (d.len() >= SDS_HEADER)
                .then(|| (u32_at(d, 0), u32_at(d, 4), u64_at(d, 8), u32_at(d, 16)))
        };
        let mut by_id: HashMap<u32, (u32, u64, u32)> = HashMap::new();
        // Ids with an entry, even a wrong one: that is reported once, not per record using it.
        let listed: HashSet<u32> = sii
            .iter()
            .filter_map(|e| e.key.get(0..4).map(|k| u32_at(k, 0)))
            .collect();
        for e in &sii {
            let h = header(&e.data);
            match h {
                Some((hash, id, off, len))
                    if e.key.len() >= 4
                        && u32_at(&e.key, 0) == id
                        && sds.get(&id) == Some(&(hash, off, len)) =>
                {
                    by_id.insert(id, (hash, off, len));
                }
                _ => report(
                    "SiiEntryBad",
                    9,
                    format!(
                        "entry for id {}",
                        e.key.get(0..4).map_or(0, |k| u32_at(k, 0))
                    ),
                ),
            }
        }
        let mut in_sdh = HashSet::new();
        for e in &sdh {
            match header(&e.data) {
                Some((hash, id, off, len))
                    if e.key.len() >= 8
                        && u32_at(&e.key, 0) == hash
                        && u32_at(&e.key, 4) == id
                        && by_id.get(&id) == Some(&(hash, off, len)) =>
                {
                    in_sdh.insert(id);
                }
                _ => report(
                    "SdhEntryBad",
                    9,
                    format!(
                        "entry for id {} matches no $SII entry",
                        e.key.get(4..8).map_or(0, |k| u32_at(k, 0))
                    ),
                ),
            }
        }
        let mut lost: Vec<u32> = by_id
            .keys()
            .filter(|id| !in_sdh.contains(*id))
            .copied()
            .collect();
        lost.sort_unstable();
        if let Some(first) = lost.first() {
            report(
                "SecureIndexMismatch",
                9,
                format!("{} $SII id(s) missing from $SDH, e.g. {first}", lost.len()),
            );
        }
        self.descriptors = by_id.len() as u64;

        let mut unknown: Vec<(u64, u32, u64)> = self
            .sec_ids
            .iter()
            .filter(|(id, _)| !listed.contains(*id))
            .map(|(&id, &(count, first))| (first, id, count))
            .collect();
        unknown.sort_unstable();
        for (first, id, count) in unknown {
            report(
                "SecurityIdUnknown",
                first,
                format!("security id {id}, named by {count} record(s)"),
            );
        }
        Ok(())
    }

    fn extend<R: Read + Seek + Send>(
        &mut self,
        fs: &mut NtfsFilesystem<R>,
        refs: &Refs,
        report: &mut Report,
    ) -> Result<(), FilesystemError> {
        let Some(rec) = read_record(fs, 11)? else {
            return Ok(());
        };
        let all = record_attrs(fs, 11, &rec)?;
        let mut children: HashMap<String, u64> = HashMap::new();
        for e in view(fs, 11, &all, "$I30", report)?.unwrap_or_default() {
            if let Some(name) = key_name(&e.key) {
                children.insert(show(name), e.head & REF_MASK);
            }
        }
        let mut opened = |name: &str| -> Result<Option<Vec<Attr>>, FilesystemError> {
            let Some(&n) = children.get(name) else {
                return Ok(None);
            };
            if !(refs.live)(n) {
                return Ok(None);
            }
            match read_record(fs, n)? {
                Some(r) => Ok(Some(record_attrs(fs, n, &r)?)),
                None => Ok(None),
            }
        };
        let objid = opened("$ObjId")?;
        let reparse = opened("$Reparse")?;
        let quota = opened("$Quota")?;
        let id_of = |name: &str| children.get(name).copied().unwrap_or(11);

        let owner = id_of("$ObjId");
        if let Some(all) = objid {
            for e in view(fs, owner, &all, "$O", report)?.unwrap_or_default() {
                let target = e.data.get(0..8).map(|d| u64_at(d, 0));
                let ok = match (e.key.get(0..16), target) {
                    (Some(id), Some(r)) if refs.names_base(r) => self
                        .obj_ids
                        .get_mut(&(r & REF_MASK))
                        .filter(|(have, _)| have[..] == *id)
                        .map(|f| f.1 = true)
                        .is_some(),
                    _ => false,
                };
                if !ok {
                    let what =
                        target.map_or("no record".into(), |r| format!("record {}", r & REF_MASK));
                    report("ObjIdEntryBad", owner, format!("$O entry naming {what}"));
                }
            }
        }
        let mut missing: Vec<u64> = self
            .obj_ids
            .iter()
            .filter(|(_, v)| !v.1)
            .map(|(&r, _)| r)
            .collect();
        missing.sort_unstable();
        for r in missing {
            report(
                "ObjIdNotIndexed",
                r,
                "$OBJECT_ID missing from $ObjId:$O".into(),
            );
        }

        for p in self
            .reparse
            .values_mut()
            .filter(|p| p.tag.is_none() && !p.runs.is_empty())
        {
            p.tag = read_stream(fs, &p.runs, 4).map(|b| u32_at(&b, 0));
        }
        let owner = id_of("$Reparse");
        if let Some(all) = reparse {
            for e in view(fs, owner, &all, "$R", report)?.unwrap_or_default() {
                let (tag, target) = match e.key.get(0..12) {
                    Some(k) => (u32_at(k, 0), u64_at(k, 4)),
                    None => (0, 0),
                };
                let ok = refs.names_base(target)
                    && self
                        .reparse
                        .get_mut(&(target & REF_MASK))
                        .filter(|p| p.tag == Some(tag))
                        .map(|p| p.indexed = true)
                        .is_some();
                if !ok {
                    report(
                        "ReparseEntryBad",
                        owner,
                        format!(
                            "$R entry for tag {tag:#x} naming record {}",
                            target & REF_MASK
                        ),
                    );
                }
            }
        }
        let mut missing: Vec<u64> = self
            .reparse
            .iter()
            .filter(|(_, p)| !p.indexed)
            .map(|(&r, _)| r)
            .collect();
        missing.sort_unstable();
        for r in missing {
            report(
                "ReparseNotIndexed",
                r,
                "$REPARSE_POINT missing from $Reparse:$R".into(),
            );
        }

        let owner = id_of("$Quota");
        if let Some(all) = quota {
            let q: HashSet<u32> = view(fs, owner, &all, "$Q", report)?
                .unwrap_or_default()
                .iter()
                .filter_map(|e| e.key.get(0..4).map(|k| u32_at(k, 0)))
                .collect();
            for e in view(fs, owner, &all, "$O", report)?.unwrap_or_default() {
                let id = e.data.get(0..4).map(|d| u32_at(d, 0));
                if !id.is_some_and(|id| q.contains(&id)) {
                    report(
                        "QuotaEntryBad",
                        owner,
                        format!("$O entry naming owner {id:?} not in $Q"),
                    );
                }
            }
            let mut unknown: Vec<(u64, u32, u64)> = self
                .owners
                .iter()
                .filter(|(id, _)| !q.contains(*id))
                .map(|(&id, &(count, first))| (first, id, count))
                .collect();
            unknown.sort_unstable();
            if let Some((first, id, _)) = unknown.first() {
                let records: u64 = unknown.iter().map(|u| u.2).sum();
                self.warnings.push((
                    "QuotaOwnerUnknown",
                    format!(
                        "{records} file(s) with an owner id $Quota:$Q lacks, e.g. record {first} \
                         (owner id {id}): chkdsk accepts this"
                    ),
                ));
            }
        }
        Ok(())
    }
}

/// What a file reference is checked against.
struct Refs<'a> {
    seq: &'a [u16],
    live: &'a dyn Fn(u64) -> bool,
    is_ext: &'a dyn Fn(u64) -> bool,
}

impl Refs<'_> {
    /// True when `r` names a live base record with its current sequence number.
    fn names_base(&self, r: u64) -> bool {
        let n = r & REF_MASK;
        (self.live)(n) && !(self.is_ext)(n) && self.seq.get(n as usize) == Some(&((r >> 48) as u16))
    }
}

fn check_upcase<R: Read + Seek + Send>(fs: &mut NtfsFilesystem<R>, report: &mut Report) {
    let Some(up) = read_upcase(fs) else {
        report("UpCaseBad", 10, "unreadable or shorter than 128 KiB".into());
        return;
    };
    let ascii = (0u16..128).find(|&c| {
        let want = if (0x61..=0x7A).contains(&c) {
            c - 0x20
        } else {
            c
        };
        up[c as usize] != want
    });
    if let Some(c) = ascii {
        report(
            "UpCaseBad",
            10,
            format!("maps U+{c:04X} to U+{:04X}", up[c as usize]),
        );
        return;
    }
    if let Some(c) = (0..up.len()).find(|&c| up[up[c] as usize] != up[c]) {
        report(
            "UpCaseBad",
            10,
            format!("U+{c:04X} upcases to U+{:04X}, which upcases again", up[c]),
        );
    }
}

/// Every `$SDS` entry by security id: (hash, offset, length), checking each as it goes.
fn read_sds<R: Read + Seek + Send>(
    fs: &mut NtfsFilesystem<R>,
    size: u64,
    runs: &[DataRun],
    report: &mut Report,
) -> Result<HashMap<u32, (u32, u64, u32)>, FilesystemError> {
    let mut out = HashMap::new();
    let mut primary = 0u64;
    while primary < size {
        let len = SDS_CHUNK.min(size - primary) as usize;
        let mut buf = vec![0u8; len];
        if !fs.fsck_read_stream(runs, primary, &mut buf)? {
            report("SdsBad", 9, format!("$SDS unreadable at {primary:#x}"));
            break;
        }
        let mirror_at = primary + SDS_CHUNK;
        let mirror = if mirror_at < size {
            let mut m = vec![0u8; SDS_CHUNK.min(size - mirror_at) as usize];
            fs.fsck_read_stream(runs, mirror_at, &mut m)?.then_some(m)
        } else {
            None
        };
        let mut pos = 0usize;
        while pos + SDS_HEADER <= len {
            let (hash, id, off, elen) = (
                u32_at(&buf, pos),
                u32_at(&buf, pos + 4),
                u64_at(&buf, pos + 8),
                u32_at(&buf, pos + 16) as usize,
            );
            if elen == 0 {
                break;
            }
            let at = primary + pos as u64;
            // Windows 7's chkdsk drops an unused descriptor by zeroing all but its length.
            if (hash, id, off) == (0, 0, 0) && at != 0 && pos + elen <= len {
                pos = (pos + elen).next_multiple_of(16);
                continue;
            }
            if off != at || elen < SDS_HEADER + 20 || pos + elen > len {
                report(
                    "SdsBad",
                    9,
                    format!("entry at {at:#x} says offset {off:#x}, length {elen:#x}"),
                );
                break;
            }
            let entry = &buf[pos..pos + elen];
            if sd_hash(&entry[SDS_HEADER..]) != hash {
                report(
                    "SdsBad",
                    9,
                    format!("id {id}: descriptor does not match its hash"),
                );
            }
            if mirror
                .as_ref()
                .is_some_and(|m| m.get(pos..pos + elen) != Some(entry))
            {
                report("SdsBad", 9, format!("id {id}: mirror copy differs"));
            }
            if out.insert(id, (hash, off, elen as u32)).is_some() {
                report("SdsBad", 9, format!("id {id} stored twice"));
            }
            pos = (pos + elen).next_multiple_of(16);
        }
        primary += 2 * SDS_CHUNK;
    }
    Ok(out)
}

/// One entry of a view index: its first 8 bytes (an `$I30` entry's file reference), key, data.
#[derive(Default)]
struct ViewEntry {
    head: u64,
    key: Vec<u8>,
    data: Vec<u8>,
}

/// Every entry of index `name` among `all`, in order, or `None` when it has no `$INDEX_ROOT`.
fn view<R: Read + Seek + Send>(
    fs: &mut NtfsFilesystem<R>,
    owner: u64,
    all: &[Attr],
    name: &str,
    report: &mut Report,
) -> Result<Option<Vec<ViewEntry>>, FilesystemError> {
    let n16 = units(name);
    let n16 = &n16;
    let named = |t: u32| all.iter().filter(move |a| a.atype == t && a.name == *n16);
    let Some(root) = named(0x90).find(|a| a.resident()).and_then(|a| a.value()) else {
        return Ok(None);
    };
    let alloc: Vec<&Attr> = named(0xA0).collect();
    let bitmap = named(0xB0).next();
    let mut w = ViewWalk {
        fs,
        owner,
        label: name,
        report,
        runs: Vec::new(),
        bs: 0,
        cluster: 0,
        blocks: 0,
        visited: Vec::new(),
        leaf_depth: None,
        collation: 0,
        prev: None,
        out: Vec::new(),
    };
    w.cluster = w.fs.fsck_geometry().cluster_size;
    w.run(root, &alloc, bitmap)?;
    Ok(Some(w.out))
}

struct ViewWalk<'a, 'r, R: Read + Seek + Send> {
    fs: &'a mut NtfsFilesystem<R>,
    owner: u64,
    label: &'a str,
    report: &'a mut Report<'r>,
    runs: Vec<DataRun>,
    bs: u32,
    cluster: u64,
    blocks: u64,
    visited: Vec<u8>,
    leaf_depth: Option<usize>,
    collation: u32,
    prev: Option<Vec<u8>>,
    out: Vec<ViewEntry>,
}

impl<R: Read + Seek + Send> ViewWalk<'_, '_, R> {
    fn bad(&mut self, detail: String) {
        let d = format!("{}: {detail}", self.label);
        (self.report)("ViewIndexBad", self.owner, d);
    }

    fn run(
        &mut self,
        root: &[u8],
        alloc: &[&Attr],
        bitmap: Option<&Attr>,
    ) -> Result<(), FilesystemError> {
        if root.len() < 0x20 {
            self.bad(format!("$INDEX_ROOT of {} bytes", root.len()));
            return Ok(());
        }
        let bs = u32_at(root, 8);
        if bs < 512 || !bs.is_power_of_two() {
            self.bad(format!("blocks of {bs} bytes"));
            return Ok(());
        }
        (self.collation, self.bs) = (u32_at(root, 4), bs);
        let sector = self.fs.fsck_geometry().bytes_per_sector;
        if let Some(d) = bad_clusters_per_block(root, sector, self.cluster) {
            self.bad(d);
        }
        let (es, ee) = (
            16 + u32_at(root, 16) as usize,
            16 + u32_at(root, 20) as usize,
        );
        if es > ee || ee > root.len() {
            self.bad(format!("root node header: entries {es:#x}..{ee:#x}"));
            return Ok(());
        }
        let children = root[28] & 0x01 != 0;
        match joined_stream(alloc) {
            Some((size, runs)) => {
                self.blocks = size / bs as u64;
                self.runs = runs;
            }
            None if children => {
                self.bad("root has children but no $INDEX_ALLOCATION".into());
                return Ok(());
            }
            None => {}
        }
        self.visited = vec![0u8; (self.blocks as usize).div_ceil(8)];
        self.node(&root[es..ee], children, 0)?;
        if self.blocks == 0 {
            return Ok(());
        }
        let bm = match bitmap {
            Some(a) if a.resident() => a.value().map(|v| v.to_vec()),
            Some(a) => a
                .stream()
                .and_then(|(_, size, runs)| read_stream(self.fs, &runs, size as usize)),
            None => None,
        };
        let Some(bm) = bm else {
            self.bad("no readable $BITMAP".into());
            return Ok(());
        };
        if let Some(i) = (0..self.blocks).find(|&i| bit(&bm, i) != bit(&self.visited, i)) {
            let state = if bit(&bm, i) { "set" } else { "clear" };
            self.bad(format!("$BITMAP bit {i} is {state}, unlike the tree"));
        }
        Ok(())
    }

    fn node(&mut self, region: &[u8], children: bool, depth: usize) -> Result<(), FilesystemError> {
        let mut pos = 0usize;
        loop {
            if pos + 16 > region.len() {
                self.bad("node with no end entry".into());
                break;
            }
            let (elen, klen, flags) = (
                u16_at(region, pos + 8) as usize,
                u16_at(region, pos + 10) as usize,
                u32_at(region, pos + 12),
            );
            if elen < 16 || elen % 8 != 0 || pos + elen > region.len() {
                self.bad(format!("entry of {elen:#x} bytes"));
                break;
            }
            let e = &region[pos..pos + elen];
            let node = flags & ENTRY_NODE != 0;
            if node != children {
                self.bad("entry child flag disagrees with its node".into());
            }
            if node {
                if elen < 24 {
                    self.bad(format!("child entry of {elen:#x} bytes"));
                    break;
                }
                self.child(u64_at(e, elen - 8), depth + 1)?;
            }
            if flags & ENTRY_END != 0 {
                break;
            }
            self.entry(e, klen);
            pos += elen;
        }
        if !children {
            match self.leaf_depth {
                None => self.leaf_depth = Some(depth),
                Some(d) if d != depth => self.bad("leaves at different depths".into()),
                Some(_) => {}
            }
        }
        Ok(())
    }

    fn entry(&mut self, e: &[u8], klen: usize) {
        let Some(key) = e.get(16..16 + klen) else {
            self.bad(format!("key of {klen:#x} bytes"));
            return;
        };
        let data = if self.collation == 1 {
            Vec::new()
        } else {
            let (doff, dlen) = (u16_at(e, 0) as usize, u16_at(e, 2) as usize);
            match e.get(doff..doff + dlen) {
                Some(d) => d.to_vec(),
                None => {
                    self.bad(format!("data at {doff:#x}+{dlen:#x} outside its entry"));
                    return;
                }
            }
        };
        if let Some(prev) = &self.prev {
            if collate(self.collation, prev, key) == Some(Ordering::Greater)
                || collate(self.collation, prev, key) == Some(Ordering::Equal)
            {
                (self.report)(
                    "ViewIndexOrder",
                    self.owner,
                    format!("{}: key {} after {}", self.label, hex(key), hex(prev)),
                );
            }
        }
        self.prev = Some(key.to_vec());
        self.out.push(ViewEntry {
            head: u64_at(e, 0),
            key: key.to_vec(),
            data,
        });
    }

    fn child(&mut self, vcn: u64, depth: usize) -> Result<(), FilesystemError> {
        let bs = self.bs as u64;
        let off = idx_vcn_to_stream_offset(vcn, self.bs, self.cluster);
        if depth > MAX_DEPTH || off % bs != 0 || off / bs >= self.blocks {
            self.bad(format!("child VCN {vcn} outside $INDEX_ALLOCATION"));
            return Ok(());
        }
        let i = off / bs;
        if bit(&self.visited, i) {
            self.bad(format!("block at VCN {vcn} reached twice"));
            return Ok(());
        }
        set_bit(&mut self.visited, i);
        let mut buf = vec![0u8; bs as usize];
        if !matches!(
            self.fs.fsck_read_stream(&self.runs, off, &mut buf),
            Ok(true)
        ) {
            self.bad(format!("block at VCN {vcn} unreadable"));
            return Ok(());
        }
        if &buf[0..4] != b"INDX" || check_fixup(&buf).is_err() {
            self.bad(format!("block at VCN {vcn}: no INDX signature or torn"));
            return Ok(());
        }
        apply_fixup(&mut buf)?;
        if u64_at(&buf, 0x10) != vcn {
            self.bad(format!(
                "block at VCN {vcn} says VCN {}",
                u64_at(&buf, 0x10)
            ));
        }
        let (es, ee, ae) = (
            0x18 + u32_at(&buf, 0x18) as usize,
            0x18 + u32_at(&buf, 0x1C) as usize,
            0x18 + u32_at(&buf, 0x20) as usize,
        );
        if es < 0x28 || es > ee || ee > ae || ae > buf.len() {
            self.bad(format!("block at VCN {vcn}: bad node header"));
            return Ok(());
        }
        let children = buf[0x24] & 0x01 != 0;
        self.node(&buf[es..ee], children, depth)
    }
}

/// Order of two keys under the numeric collations; `None` for those not judged here.
fn collate(collation: u32, a: &[u8], b: &[u8]) -> Option<Ordering> {
    let words = |k: &[u8], n: usize| -> Vec<u32> {
        k.chunks_exact(4).take(n).map(|w| u32_at(w, 0)).collect()
    };
    match collation {
        0x10 => Some(words(a, 1).cmp(&words(b, 1))),
        0x12 | 0x13 => Some(words(a, usize::MAX).cmp(&words(b, usize::MAX))),
        _ => None,
    }
}

fn hex(k: &[u8]) -> String {
    k.iter().take(16).map(|b| format!("{b:02x}")).collect()
}

#[cfg(test)]
mod tests {
    use super::*;
    use crate::ntfs_format::{create_ntfs, NtfsFormatParams, NtfsGeometry};
    use crate::ntfs_fsck::fsck_ntfs;
    use disk_core::filesystem::{CreateFileOptions, EditableFilesystem, Filesystem};
    use std::io::Cursor;

    type Img = Cursor<Vec<u8>>;

    /// A fresh 32 MiB volume with one file; returns it and the file's record.
    fn volume() -> (Img, u64) {
        let mut raw = Cursor::new(Vec::new());
        crate::ntfs_format::create_blank_ntfs(&mut raw, 32 * 1024 * 1024, 64, Some("SY")).unwrap();
        let mut img = Cursor::new(raw.into_inner());
        let rec = {
            let mut fs = NtfsFilesystem::open(&mut img, 0).unwrap();
            let root = fs.root().unwrap();
            let opts = CreateFileOptions::default();
            let e = fs
                .create_file(&root, "a.bin", &mut &[][..], 0, &opts)
                .unwrap();
            fs.sync_metadata().unwrap();
            e.location & REF_MASK
        };
        (img, rec)
    }

    fn codes(img: &mut Img) -> Vec<String> {
        let mut fs = NtfsFilesystem::open(img, 0).unwrap();
        let r = fsck_ntfs(&mut fs).unwrap();
        r.errors.iter().map(|e| e.code.clone()).collect()
    }

    fn warnings(img: &mut Img) -> Vec<String> {
        let mut fs = NtfsFilesystem::open(img, 0).unwrap();
        let r = fsck_ntfs(&mut fs).unwrap();
        r.warnings.iter().map(|e| e.code.clone()).collect()
    }

    fn edit_record(img: &mut Img, rec: u64, edit: impl FnOnce(&mut Vec<u8>)) {
        let mut fs = NtfsFilesystem::open(img, 0).unwrap();
        let mut r = fs.fsck_read_in_use_record(rec).unwrap().unwrap();
        edit(&mut r);
        fs.write_mft_record(rec, &mut r).unwrap();
        fs.fsck_flush_writer().unwrap();
    }

    /// Byte offset in the record of the value of its attribute `atype` named `name`.
    fn value_at(rec: &[u8], atype: u32, name: &str) -> usize {
        let mut pos = u16_at(rec, 0x14) as usize;
        loop {
            let (t, len) = (u32_at(rec, pos), u32_at(rec, pos + 4) as usize);
            assert_ne!(t, 0xFFFF_FFFF, "no attribute {atype:#x} {name}");
            let a = &rec[pos..pos + len];
            let n = utf16(&a[u16_at(a, 10) as usize..][..2 * a[9] as usize]);
            if t == atype && n == units(name) {
                return pos + u16_at(a, 20) as usize;
            }
            pos += len;
        }
    }

    /// Image offset of the first cluster of record `rec`'s non-resident stream `name`.
    fn stream_at(img: &mut Img, rec: u64, name: &str) -> usize {
        let mut fs = NtfsFilesystem::open(img, 0).unwrap();
        let r = read_record(&mut fs, rec).unwrap().unwrap();
        let a = attrs(&r)
            .into_iter()
            .find(|a| a.atype == 0x80 && a.name == units(name))
            .unwrap();
        let lcn = a.stream().unwrap().2[0].cluster_offset as u64;
        (lcn * fs.fsck_geometry().cluster_size) as usize
    }

    #[test]
    fn our_volume_is_clean() {
        let (mut img, _) = volume();
        assert!(codes(&mut img).is_empty(), "{:?}", codes(&mut img));
    }

    #[test]
    fn system_record_with_the_wrong_name() {
        let (mut img, _) = volume();
        edit_record(&mut img, 7, |r| {
            let v = value_at(r, 0x30, "");
            r[v + 66 + 8] = b'X';
        });
        assert!(codes(&mut img).contains(&"SystemRecordName".to_string()));
    }

    #[test]
    fn system_record_with_the_wrong_flags_or_parent() {
        let (mut img, _) = volume();
        edit_record(&mut img, 11, |r| r[0x16] &= !0x02);
        edit_record(&mut img, 6, |r| {
            let v = value_at(r, 0x30, "");
            r[v] = 11;
        });
        let c = codes(&mut img);
        assert!(c.contains(&"SystemRecordFlags".to_string()), "{c:?}");
        assert!(c.contains(&"SystemRecordParent".to_string()), "{c:?}");
    }

    #[test]
    fn damaged_upcase() {
        let (mut img, _) = volume();
        let at = stream_at(&mut img, 10, "") + 2 * 0x61;
        img.get_mut()[at] = 0x61;
        assert!(codes(&mut img).contains(&"UpCaseBad".to_string()));
    }

    #[test]
    fn damaged_descriptor_in_sds() {
        let (mut img, _) = volume();
        let at = stream_at(&mut img, 9, "$SDS") + SDS_HEADER + 8;
        img.get_mut()[at] ^= 0x10;
        let c = codes(&mut img);
        assert_eq!(
            c,
            ["SdsBad"],
            "hash and mirror both reported under one code"
        );
    }

    /// Windows 7's chkdsk blanks an unused descriptor and keeps its length.
    #[test]
    fn blanked_sds_entry_is_skipped() {
        let (mut img, _) = volume();
        let at = stream_at(&mut img, 9, "$SDS") + 0x80;
        for copy in [at, at + SDS_CHUNK as usize] {
            let e = &mut img.get_mut()[copy..];
            let len = u32_at(e, 16) as usize;
            e[..16].fill(0);
            e[SDS_HEADER..len].fill(0);
        }
        // Our two entries are both in the indexes, so those object; the stream itself does not.
        let c = codes(&mut img);
        assert!(!c.contains(&"SdsBad".to_string()), "{c:?}");
    }

    #[test]
    fn sii_key_differing_from_its_entry() {
        let (mut img, _) = volume();
        edit_record(&mut img, 9, |r| {
            let v = value_at(r, 0x90, "$SII");
            let first = v + 16 + u32_at(r, v + 16) as usize;
            r[first + 16..first + 20].copy_from_slice(&0x7000u32.to_le_bytes());
        });
        let c = codes(&mut img);
        for want in ["SiiEntryBad", "ViewIndexOrder", "SdhEntryBad"] {
            assert!(c.contains(&want.to_string()), "{want} missing from {c:?}");
        }
    }

    #[test]
    fn security_id_not_in_secure() {
        let (mut img, rec) = volume();
        edit_record(&mut img, rec, |r| {
            let v = value_at(r, 0x10, "");
            r[v + 0x34..v + 0x38].copy_from_slice(&9999u32.to_le_bytes());
        });
        // Our created files carry their own descriptor, so the id is wrong twice over.
        assert_eq!(codes(&mut img), ["SecurityIdBeside", "SecurityIdUnknown"]);
    }

    /// Rewrite the attributes of `rec`, kept in type order with fresh instance ids.
    fn edit_attrs(img: &mut Img, rec: u64, edit: impl FnOnce(&mut Vec<Vec<u8>>)) {
        edit_record(img, rec, |r| {
            let mut all: Vec<Vec<u8>> = attrs(r).into_iter().map(|a| a.bytes).collect();
            edit(&mut all);
            all.sort_by_key(|a| u32_at(a, 0));
            let mut pos = u16_at(r, 0x14) as usize;
            for (i, a) in all.iter_mut().enumerate() {
                a[14..16].copy_from_slice(&(i as u16).to_le_bytes());
                r[pos..pos + a.len()].copy_from_slice(a);
                pos += a.len();
            }
            r[pos..pos + 4].copy_from_slice(&[0xFF; 4]);
            r[0x18..0x1C].copy_from_slice(&(pos as u32 + 8).to_le_bytes());
            r[0x28..0x2A].copy_from_slice(&(all.len() as u16).to_le_bytes());
        });
    }

    fn resident(atype: u32, name: &str, value: &[u8]) -> Vec<u8> {
        let n16 = units(name);
        let at = (0x18 + 2 * n16.len()).next_multiple_of(8);
        let mut a = vec![0u8; (at + value.len()).next_multiple_of(8)];
        let total = a.len() as u32;
        a[0..4].copy_from_slice(&atype.to_le_bytes());
        a[4..8].copy_from_slice(&total.to_le_bytes());
        a[9] = n16.len() as u8;
        a[10] = 0x18;
        a[16..20].copy_from_slice(&(value.len() as u32).to_le_bytes());
        a[20] = at as u8;
        for (i, u) in n16.iter().enumerate() {
            a[0x18 + 2 * i..][..2].copy_from_slice(&u.to_le_bytes());
        }
        a[at..at + value.len()].copy_from_slice(value);
        a
    }

    /// A resident view index `name` holding `entries` (key, data) in the order given.
    fn view_root(name: &str, collation: u32, entries: &[(Vec<u8>, Vec<u8>)]) -> Vec<u8> {
        let mut body = Vec::new();
        for (key, data) in entries {
            let doff = 16 + key.len();
            let mut e = vec![0u8; (doff + data.len()).next_multiple_of(8)];
            let len = e.len() as u16;
            for (at, v) in [(0, doff as u16), (2, data.len() as u16), (8, len)] {
                e[at..at + 2].copy_from_slice(&v.to_le_bytes());
            }
            e[10] = key.len() as u8;
            e[16..doff].copy_from_slice(key);
            e[doff..doff + data.len()].copy_from_slice(data);
            body.extend(e);
        }
        body.extend([0, 0, 0, 0, 0, 0, 0, 0, 16, 0, 0, 0, 2, 0, 0, 0]);
        let used = 16 + body.len() as u32;
        let mut v: Vec<u8> = [0, collation, 4096, 1, 16, used, used, 0]
            .iter()
            .flat_map(|w: &u32| w.to_le_bytes())
            .collect();
        v.extend(body);
        resident(0x90, name, &v)
    }

    const GUID: [u8; 16] = [7; 16];
    const JUNCTION: u32 = 0xA000_0003;
    const OWNER: u32 = 0x100;

    /// [`volume`] whose file has an object id, a reparse tag and an owner, all indexed in
    /// `$Extend`. Returns (image, file, `$ObjId`, `$Reparse`, `$Quota`).
    fn extended() -> (Img, u64, u64, u64, u64) {
        let (mut img, file) = volume();
        let mut seq = 0u16;
        edit_attrs(&mut img, file, |all| {
            all.push(resident(0x40, "", &GUID));
            let mut junction = JUNCTION.to_le_bytes().to_vec();
            junction.extend([0; 4]);
            all.push(resident(0xC0, "", &junction));
        });
        edit_record(&mut img, file, |r| {
            seq = u16_at(r, 0x10);
            let v = value_at(r, 0x10, "");
            r[v + 0x30..v + 0x34].copy_from_slice(&OWNER.to_le_bytes());
        });
        let link = (file | (seq as u64) << 48).to_le_bytes().to_vec();
        let mut objid = link.clone();
        objid.resize(56, 0);
        let tagged = [&JUNCTION.to_le_bytes()[..], &link].concat();
        let id = OWNER.to_le_bytes().to_vec();
        let roots = [
            vec![view_root("$O", 0x13, &[(GUID.to_vec(), objid)])],
            vec![view_root("$R", 0x13, &[(tagged, vec![])])],
            vec![
                view_root("$O", 0x11, &[(vec![1; 12], id.clone())]),
                view_root(
                    "$Q",
                    0x10,
                    &[(vec![1, 0, 0, 0], vec![0; 48]), (id, vec![0; 48])],
                ),
            ],
        ];
        for (rec, views) in [25, 26, 24].into_iter().zip(roots) {
            edit_attrs(&mut img, rec, |all| {
                all.retain(|a| u32_at(a, 0) != 0x90);
                all.extend(views);
            });
        }
        (img, file, 25, 26, 24)
    }

    /// Damage [`extended`] with `edit` on one record and compare the codes found.
    fn extend_case(
        rec: impl Fn(&(Img, u64, u64, u64, u64)) -> u64,
        edit: impl FnOnce(&mut Vec<u8>),
        want: &[&str],
    ) {
        let mut all = extended();
        let n = rec(&all);
        edit_record(&mut all.0, n, edit);
        assert_eq!(codes(&mut all.0), want);
    }

    #[test]
    fn extend_indexes_that_agree_are_clean() {
        let mut img = extended().0;
        assert_eq!(codes(&mut img), Vec::<String>::new());
    }

    #[test]
    fn object_id_not_matching_its_index() {
        let edit = |r: &mut Vec<u8>| {
            let v = value_at(r, 0x40, "");
            r[v] ^= 0xFF;
        };
        extend_case(|a| a.1, edit, &["ObjIdEntryBad", "ObjIdNotIndexed"]);
    }

    #[test]
    fn object_id_entry_with_a_stale_sequence() {
        let edit = |r: &mut Vec<u8>| {
            let data = value_at(r, 0x90, "$O") + 32 + 16 + 16;
            r[data + 6] ^= 1;
        };
        extend_case(|a| a.2, edit, &["ObjIdEntryBad", "ObjIdNotIndexed"]);
    }

    #[test]
    fn reparse_tag_not_matching_its_index() {
        let edit = |r: &mut Vec<u8>| {
            let v = value_at(r, 0xC0, "");
            r[v] ^= 0x01;
        };
        extend_case(|a| a.1, edit, &["ReparseEntryBad", "ReparseNotIndexed"]);
    }

    #[test]
    fn owner_id_without_a_quota_entry_is_a_warning() {
        let (mut img, file, ..) = extended();
        edit_record(&mut img, file, |r| {
            let v = value_at(r, 0x10, "");
            r[v + 0x30..v + 0x34].copy_from_slice(&77777u32.to_le_bytes());
        });
        assert_eq!(codes(&mut img), Vec::<String>::new());
        assert_eq!(warnings(&mut img), ["QuotaOwnerUnknown"]);
    }

    #[test]
    fn upcase_info_wrong_or_missing() {
        let (mut img, _) = volume();
        edit_record(&mut img, 10, |r| {
            let v = value_at(r, 0x80, "$Info");
            r[v + 8] ^= 0xFF;
        });
        assert_eq!(codes(&mut img), ["UpCaseBad"]);

        let (mut img, _) = volume();
        edit_attrs(&mut img, 10, |all| {
            all.retain(|a| u32_at(a, 0) != 0x80 || a[9] == 0)
        });
        assert_eq!(codes(&mut img), Vec::<String>::new());
        assert_eq!(warnings(&mut img), ["UpCaseInfoMissing"]);
    }

    #[test]
    fn index_roots_give_clusters_per_block_at_every_cluster_size() {
        // 4 KiB blocks: 8 x 512 B clusters, one 4 KiB cluster, or 8 sectors of a 64 KiB one.
        for (cluster, want) in [(512u64, 8u8), (4096, 1), (65536, 8)] {
            let mut img = Cursor::new(Vec::new());
            let params = NtfsFormatParams {
                total_size: 64 << 20,
                geometry: NtfsGeometry::with_cluster_size(cluster as u32, 512).unwrap(),
                mft_records_hint: 64,
                label: None,
            };
            create_ntfs(&mut img, &params).unwrap();
            assert_eq!(codes(&mut img), Vec::<String>::new(), "cluster {cluster}");
            let mut fs = NtfsFilesystem::open(&mut img, 0).unwrap();
            let rec = fs.fsck_read_in_use_record(9).unwrap().unwrap();
            for name in ["$SII", "$SDH"] {
                assert_eq!(
                    rec[value_at(&rec, 0x90, name) + 12],
                    want,
                    "{name}, cluster {cluster}"
                );
            }
            edit_record(&mut img, 9, |r| {
                let v = value_at(r, 0x90, "$SII");
                r[v + 12] = 3;
            });
            assert_eq!(codes(&mut img), ["ViewIndexBad"]);
        }
    }

    #[test]
    fn security_id_beside_a_descriptor() {
        let (mut img, _) = volume();
        edit_record(&mut img, 5, |r| {
            let v = value_at(r, 0x10, "");
            r[v + 0x34..v + 0x38].copy_from_slice(&0x100u32.to_le_bytes());
        });
        assert_eq!(codes(&mut img), ["SecurityIdBeside"]);
    }

    #[test]
    fn quota_sid_naming_a_missing_owner() {
        let edit = |r: &mut Vec<u8>| {
            let data = value_at(r, 0x90, "$O") + 32 + 16 + 12;
            r[data] ^= 0x55;
        };
        extend_case(|a| a.4, edit, &["QuotaEntryBad"]);
    }

    #[test]
    fn quota_entries_out_of_order() {
        let edit = |r: &mut Vec<u8>| {
            let first_key = value_at(r, 0x90, "$Q") + 32 + 16;
            r[first_key + 2] = 1;
        };
        extend_case(|a| a.4, edit, &["ViewIndexOrder"]);
    }

    #[test]
    fn sd_hash_matches_a_known_value() {
        // Every hash on four Windows volumes agreed with it; this pins the rotation.
        assert_eq!(sd_hash(&[1, 0, 0, 0, 2, 0, 0, 0]), 2 + (1 << 3));
    }
}
