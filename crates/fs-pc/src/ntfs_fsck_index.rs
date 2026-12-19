//! Directory index checks for NTFS fsck (Phase 3 of `docs/ntfs_fsck_plan.md`).
//!
//! The MFT walk in `ntfs_fsck` hands every in-use record to [`IndexScan::note_record`],
//! which keeps the record's link count, its name counts, and a 64-bit hash of each
//! `$FILE_NAME` it holds (owning base record, parent reference, namespace, name).
//! [`IndexScan::check`] then walks each directory's `$I30` B-tree in order and checks:
//!
//! - **Structure**: `$INDEX_ROOT` indexes `$FILE_NAME` by file-name collation; each INDX
//!   block reached passes its fixup, names its own VCN, has a sane node header and ends
//!   in an end entry; every entry's child flag agrees with its node; leaves sit at one
//!   depth; no block is reached twice.
//! - **`$BITMAP`**: set for exactly the blocks the tree reaches.
//! - **Order**: each key sorts after the one before it, names compared upcased through the
//!   volume's own `$UpCase` (the public file-name collation). Keys equal once upcased are
//!   not judged, since the tie order is not documented.
//! - **Entries**: each names an in-use base record with the entry's sequence number, its
//!   key's parent is this directory, and the key matches one of that record's
//!   `$FILE_NAME` attributes; no name is indexed twice.
//! - **Names and links**: every `$FILE_NAME` is indexed in its parent, and the record's
//!   link count equals its `$FILE_NAME` attributes, DOS names included (Windows counts a
//!   Win32 name and its 8.3 alias as two). A difference is only a
//!   warning: chkdsk accepts it either way, and the Windows 10 disk has 1717 such files.
//!
//! Memory is two `u16` per MFT record plus one hash entry per name; the tree walk holds
//! one block per level. Everything here is report-only: fixing an index goes through
//! edit mode's B-tree code, a later step.

use std::collections::HashMap;
use std::io::{Read, Seek};

use crate::ntfs::{
    apply_fixup, decode_data_runs, idx_vcn_to_stream_offset, DataRun, NtfsFilesystem,
};
use crate::ntfs_fsck_record::{attribute_list_refs, check_fixup};
use disk_core::filesystem::FilesystemError;

const ENTRY_NODE: u32 = 0x01;
const ENTRY_END: u32 = 0x02;
pub(crate) const REF_MASK: u64 = 0xFFFF_FFFF_FFFF;
/// Set in a name's hash-map value once an index entry has matched it.
const FOUND: u64 = 1 << 63;
/// Deeper than any real directory tree: a deeper walk is a cycle the visited set missed.
const MAX_DEPTH: usize = 32;
/// `$UpCase` maps all 65536 UTF-16 code units.
const UPCASE_BYTES: usize = 65536 * 2;

pub(crate) fn u16_at(b: &[u8], o: usize) -> u16 {
    u16::from_le_bytes([b[o], b[o + 1]])
}

pub(crate) fn u32_at(b: &[u8], o: usize) -> u32 {
    u32::from_le_bytes([b[o], b[o + 1], b[o + 2], b[o + 3]])
}

pub(crate) fn u64_at(b: &[u8], o: usize) -> u64 {
    u64::from_le_bytes(b[o..o + 8].try_into().unwrap())
}

/// Where a finding goes: code, the record it concerns, a short detail.
pub(crate) type Report<'a> = dyn FnMut(&'static str, u64, String) + 'a;

/// One attribute of a fixed-up record, copied out.
pub(crate) struct Attr {
    pub(crate) atype: u32,
    pub(crate) name: Vec<u16>,
    pub(crate) bytes: Vec<u8>,
}

impl Attr {
    pub(crate) fn resident(&self) -> bool {
        self.bytes[8] == 0
    }

    pub(crate) fn value(&self) -> Option<&[u8]> {
        let (len, off) = (
            u32_at(&self.bytes, 16) as usize,
            u16_at(&self.bytes, 20) as usize,
        );
        self.bytes.get(off..off.checked_add(len)?)
    }

    /// (starting VCN, data size, runs) of a non-resident attribute.
    pub(crate) fn stream(&self) -> Option<(u64, u64, Vec<DataRun>)> {
        if self.resident() || self.bytes.len() < 0x40 {
            return None;
        }
        let mp = u16_at(&self.bytes, 0x20) as usize;
        let runs = decode_data_runs(self.bytes.get(mp..)?);
        Some((u64_at(&self.bytes, 0x10), u64_at(&self.bytes, 0x30), runs))
    }

    fn is_i30(&self) -> bool {
        self.name == [0x24, 0x49, 0x33, 0x30]
    }
}

/// Every attribute up to the end marker, stopping quietly at damage (Phase 2 reports it).
pub(crate) fn attrs(rec: &[u8]) -> Vec<Attr> {
    let mut out = Vec::new();
    if rec.len() < 0x30 {
        return out;
    }
    let end = (u32_at(rec, 0x18) as usize).min(rec.len());
    let mut pos = u16_at(rec, 0x14) as usize;
    while pos + 0x18 <= end {
        let atype = u32_at(rec, pos);
        let len = u32_at(rec, pos + 4) as usize;
        if atype == 0xFFFF_FFFF || len < 0x18 || pos + len > end {
            break;
        }
        let a = &rec[pos..pos + len];
        let (nlen, noff) = (a[9] as usize, u16_at(a, 10) as usize);
        let name = match a.get(noff..noff + 2 * nlen) {
            Some(n) => n
                .chunks_exact(2)
                .map(|c| u16::from_le_bytes([c[0], c[1]]))
                .collect(),
            None => Vec::new(),
        };
        out.push(Attr {
            atype,
            name,
            bytes: a.to_vec(),
        });
        pos += len;
    }
    out
}

/// The UTF-16 name inside a `$FILE_NAME` value, when the value is long enough to hold it.
pub(crate) fn key_name(key: &[u8]) -> Option<&[u8]> {
    let n = *key.get(64)? as usize;
    key.get(66..66 + 2 * n)
}

pub(crate) fn utf16(b: &[u8]) -> Vec<u16> {
    b.chunks_exact(2)
        .map(|c| u16::from_le_bytes([c[0], c[1]]))
        .collect()
}

pub(crate) fn show(b: &[u8]) -> String {
    String::from_utf16_lossy(&utf16(b))
}

/// FNV-1a over what a `$FILE_NAME` and the index key naming it share.
fn name_hash(owner: u64, key: &[u8]) -> Option<u64> {
    let name = key_name(key)?;
    let mut h: u64 = 0xcbf2_9ce4_8422_2325;
    let parts: [&[u8]; 4] = [&owner.to_le_bytes(), &key[0..8], &key[65..66], name];
    for b in parts.iter().flat_map(|p| p.iter()) {
        h = (h ^ *b as u64).wrapping_mul(0x0100_0000_01b3);
    }
    Some(h)
}

/// Read a fixed-up record, or `None` when it is not a sound `FILE` record (Phase 2 reports why).
pub(crate) fn read_record<R: Read + Seek + Send>(
    fs: &mut NtfsFilesystem<R>,
    n: u64,
) -> Result<Option<Vec<u8>>, FilesystemError> {
    let mut rec = fs.fsck_read_raw_record(n)?;
    if rec.get(0..4) != Some(b"FILE") || check_fixup(&rec).is_err() {
        return Ok(None);
    }
    apply_fixup(&mut rec)?;
    Ok(Some(rec))
}

/// The bytes of a non-resident stream's first `len` bytes, or `None` past a hole.
pub(crate) fn read_stream<R: Read + Seek + Send>(
    fs: &mut NtfsFilesystem<R>,
    runs: &[DataRun],
    len: usize,
) -> Option<Vec<u8>> {
    let mut buf = vec![0u8; len];
    match fs.fsck_read_stream(runs, 0, &mut buf) {
        Ok(true) => Some(buf),
        _ => None,
    }
}

/// `$UpCase` (record 10), or `None` when it cannot be read whole.
pub(crate) fn read_upcase<R: Read + Seek + Send>(fs: &mut NtfsFilesystem<R>) -> Option<Vec<u16>> {
    let rec = read_record(fs, 10).ok()??;
    let data = attrs(&rec)
        .into_iter()
        .find(|a| a.atype == 0x80 && a.name.is_empty())?;
    let (_, size, runs) = data.stream()?;
    if size < UPCASE_BYTES as u64 {
        return None;
    }
    Some(utf16(&read_stream(fs, &runs, UPCASE_BYTES)?))
}

/// Every attribute of base record `n`, its extension records' included.
pub(crate) fn record_attrs<R: Read + Seek + Send>(
    fs: &mut NtfsFilesystem<R>,
    n: u64,
    rec: &[u8],
) -> Result<Vec<Attr>, FilesystemError> {
    let mut out = attrs(rec);
    if let Ok(Some(al)) = fs.fsck_attribute_list(rec) {
        let mut others: Vec<u64> = attribute_list_refs(&al)
            .unwrap_or_default()
            .into_iter()
            .map(|(r, _)| r)
            .filter(|&r| r != n)
            .collect();
        others.sort_unstable();
        others.dedup();
        for r in others {
            if let Some(x) = read_record(fs, r)? {
                out.extend(attrs(&x));
            }
        }
    }
    Ok(out)
}

/// The pieces of one non-resident attribute joined: (data size, runs), from its VCN-0 piece.
pub(crate) fn joined_stream(pieces: &[&Attr]) -> Option<(u64, Vec<DataRun>)> {
    let mut parts: Vec<(u64, u64, Vec<DataRun>)> =
        pieces.iter().filter_map(|a| a.stream()).collect();
    parts.sort_by_key(|p| p.0);
    let size = parts.first().filter(|p| p.0 == 0)?.1;
    Some((size, parts.into_iter().flat_map(|p| p.2).collect()))
}

/// The fault in an `$INDEX_ROOT`'s clusters-per-block byte: sectors when a cluster is larger.
pub(crate) fn bad_clusters_per_block(
    root: &[u8],
    bytes_per_sector: u64,
    cluster: u64,
) -> Option<String> {
    let block = u32_at(root, 8) as u64;
    let want = if block >= cluster {
        block / cluster
    } else {
        block / bytes_per_sector
    };
    (root[12] as u64 != want).then(|| format!("{} clusters per block, expected {want}", root[12]))
}

/// What the MFT walk learned that the index checks need.
pub(crate) struct IndexScan {
    links: Vec<u16>,
    names: Vec<u16>,
    /// Win32 names less DOS names, for the files where the two differ.
    unpaired: HashMap<u64, i32>,
    noted: Vec<u8>,
    damaged: Vec<u8>,
    hashes: HashMap<u64, u64>,
    dirs: Vec<u64>,
    /// Index entries read, for the stats.
    pub(crate) entries: u64,
    /// Files whose link count differs from their names: count, examples.
    pub(crate) link_mismatch: (u64, Vec<String>),
}

pub(crate) fn bit(set: &[u8], n: u64) -> bool {
    set.get((n / 8) as usize)
        .is_some_and(|b| b & (1u8 << (n % 8)) != 0)
}

pub(crate) fn set_bit(set: &mut [u8], n: u64) {
    if let Some(b) = set.get_mut((n / 8) as usize) {
        *b |= 1u8 << (n % 8);
    }
}

impl IndexScan {
    pub(crate) fn new(cap: u64) -> Self {
        let n = cap as usize;
        IndexScan {
            links: vec![0; n],
            names: vec![0; n],
            unpaired: HashMap::new(),
            noted: vec![0; n.div_ceil(8)],
            damaged: vec![0; n.div_ceil(8)],
            hashes: HashMap::new(),
            dirs: Vec::new(),
            entries: 0,
            link_mismatch: (0, Vec::new()),
        }
    }

    /// A record in use whose attributes cannot be read: its names and entries are not judged.
    pub(crate) fn mark_damaged(&mut self, n: u64) {
        set_bit(&mut self.damaged, n);
    }

    /// Note an in-use, fixed-up record; `base` is its base record when it is an extension.
    pub(crate) fn note_record(&mut self, n: u64, rec: &[u8], base: Option<u64>) {
        let owner = base.unwrap_or(n);
        if owner as usize >= self.links.len() {
            return;
        }
        if base.is_none() {
            set_bit(&mut self.noted, n);
            self.links[n as usize] = u16_at(rec, 0x12);
            if u16_at(rec, 0x16) & 0x0002 != 0 {
                self.dirs.push(n);
            }
        }
        let attrs = attrs(rec);
        for a in attrs.iter().filter(|a| a.atype == 0x30 && a.resident()) {
            let Some(key) = a.value() else { continue };
            let Some(h) = name_hash(owner, key) else {
                continue;
            };
            self.names[owner as usize] = self.names[owner as usize].saturating_add(1);
            self.hashes.entry(h).or_insert(owner);
            let step: i32 = match key.get(0x41) {
                Some(1) => 1,
                Some(2) => -1,
                _ => continue,
            };
            let sum = self.unpaired.entry(owner).or_insert(0);
            *sum += step;
            if *sum == 0 {
                self.unpaired.remove(&owner);
            }
        }
    }

    /// Walk every directory's `$I30` index, then check names against entries and link counts.
    /// Returns false when `$UpCase` could not be read, so collation order went unchecked.
    pub(crate) fn check<R: Read + Seek + Send>(
        &mut self,
        fs: &mut NtfsFilesystem<R>,
        seq: &[u16],
        live: &dyn Fn(u64) -> bool,
        is_ext: &dyn Fn(u64) -> bool,
        report: &mut Report,
    ) -> Result<bool, FilesystemError> {
        let upcase = read_upcase(fs);
        let cluster = fs.fsck_geometry().cluster_size;
        for dir in std::mem::take(&mut self.dirs) {
            if bit(&self.damaged, dir) {
                continue;
            }
            let Some(rec) = read_record(fs, dir)? else {
                continue;
            };
            let parts = I30::gather(fs, dir, &rec)?;
            let mut w = DirWalk {
                fs: &mut *fs,
                scan: &mut *self,
                dir,
                dir_seq: seq[dir as usize],
                seq,
                live,
                is_ext,
                upcase: upcase.as_deref(),
                report: &mut *report,
                runs: Vec::new(),
                block_size: 0,
                cluster,
                blocks: 0,
                visited: Vec::new(),
                leaf_depth: None,
                unbalanced: false,
                prev: None,
            };
            w.run(parts)?;
        }
        self.unindexed_names(fs, report)?;
        self.link_counts(live, is_ext);
        Ok(upcase.is_some())
    }

    /// Names that no index entry matched, reported once per record.
    fn unindexed_names<R: Read + Seek + Send>(
        &self,
        fs: &mut NtfsFilesystem<R>,
        report: &mut Report,
    ) -> Result<(), FilesystemError> {
        let mut owners: Vec<u64> = self
            .hashes
            .values()
            .filter(|v| *v & FOUND == 0)
            .map(|v| v & !FOUND)
            .filter(|&o| !bit(&self.damaged, o))
            .collect();
        owners.sort_unstable();
        owners.dedup();
        for (i, &owner) in owners.iter().enumerate() {
            // Only the examples the report keeps are worth a record read.
            let detail = if i < 4 {
                self.missing_detail(fs, owner)?
            } else {
                String::new()
            };
            report("FileNotIndexed", owner, detail);
        }
        Ok(())
    }

    fn missing_detail<R: Read + Seek + Send>(
        &self,
        fs: &mut NtfsFilesystem<R>,
        owner: u64,
    ) -> Result<String, FilesystemError> {
        let Some(rec) = read_record(fs, owner)? else {
            return Ok(String::new());
        };
        for a in attrs(&rec)
            .iter()
            .filter(|a| a.atype == 0x30 && a.resident())
        {
            let Some(key) = a.value() else { continue };
            let found = name_hash(owner, key).and_then(|h| self.hashes.get(&h));
            if found.is_some_and(|v| v & FOUND == 0) {
                let name = key_name(key).map(show).unwrap_or_default();
                return Ok(format!(
                    "'{name}' missing from directory {}",
                    u64_at(key, 0) & REF_MASK
                ));
            }
        }
        // The unmatched name sits in an extension record.
        Ok("a name held in an extension record".into())
    }

    /// Records with a Win32 name that has no DOS name beside it, or the reverse.
    pub(crate) fn unpaired_names(&self) -> Vec<u64> {
        let judged = |n: &u64| bit(&self.noted, *n) && !bit(&self.damaged, *n);
        let mut out: Vec<u64> = self.unpaired.keys().copied().filter(judged).collect();
        out.sort_unstable();
        out
    }

    fn link_counts(&mut self, live: &dyn Fn(u64) -> bool, is_ext: &dyn Fn(u64) -> bool) {
        for n in 0..self.links.len() as u64 {
            if !bit(&self.noted, n) || bit(&self.damaged, n) || !live(n) || is_ext(n) {
                continue;
            }
            let (have, want) = (self.links[n as usize], self.names[n as usize]);
            if have != want {
                self.link_mismatch.0 += 1;
                if self.link_mismatch.1.len() < 4 {
                    self.link_mismatch
                        .1
                        .push(format!("record {n} (header says {have}, {want} name(s))"));
                }
            }
        }
    }
}

/// A directory's `$I30` attributes, gathered from its base and extension records.
#[derive(Default)]
struct I30 {
    root: Option<Vec<u8>>,
    alloc: Vec<(u64, u64, Vec<DataRun>)>,
    bitmap: Option<Attr>,
}

impl I30 {
    fn gather<R: Read + Seek + Send>(
        fs: &mut NtfsFilesystem<R>,
        dir: u64,
        rec: &[u8],
    ) -> Result<Self, FilesystemError> {
        let mut parts = I30::default();
        for a in record_attrs(fs, dir, rec)? {
            if !a.is_i30() {
                continue;
            }
            match a.atype {
                0x90 if a.resident() => parts.root = a.value().map(|v| v.to_vec()),
                0xA0 => parts.alloc.extend(a.stream()),
                0xB0 => parts.bitmap = Some(a),
                _ => {}
            }
        }
        parts.alloc.sort_by_key(|f| f.0);
        Ok(parts)
    }
}

/// The in-order walk of one directory's B-tree.
struct DirWalk<'a, 'r, R: Read + Seek + Send> {
    fs: &'a mut NtfsFilesystem<R>,
    scan: &'a mut IndexScan,
    dir: u64,
    dir_seq: u16,
    seq: &'a [u16],
    live: &'a dyn Fn(u64) -> bool,
    is_ext: &'a dyn Fn(u64) -> bool,
    upcase: Option<&'a [u16]>,
    report: &'a mut Report<'r>,
    runs: Vec<DataRun>,
    block_size: u32,
    cluster: u64,
    blocks: u64,
    visited: Vec<u8>,
    leaf_depth: Option<usize>,
    unbalanced: bool,
    prev: Option<(Vec<u16>, String)>,
}

impl<'a, 'r, R: Read + Seek + Send> DirWalk<'a, 'r, R> {
    fn bad(&mut self, code: &'static str, detail: String) {
        (self.report)(code, self.dir, detail);
    }

    fn run(&mut self, parts: I30) -> Result<(), FilesystemError> {
        let Some(root) = parts.root else {
            self.bad(
                "IndexRootMissing",
                "directory with no $I30 $INDEX_ROOT".into(),
            );
            return Ok(());
        };
        if root.len() < 0x20 {
            self.bad(
                "IndexRootBad",
                format!("$INDEX_ROOT value of {} bytes", root.len()),
            );
            return Ok(());
        }
        let (itype, collation, bs) = (u32_at(&root, 0), u32_at(&root, 4), u32_at(&root, 8));
        if itype != 0x30 || collation != 1 || bs < 512 || !bs.is_power_of_two() {
            self.bad(
                "IndexRootBad",
                format!("indexes type {itype:#x}, collation {collation}, blocks of {bs}"),
            );
            return Ok(());
        }
        self.block_size = bs;
        let sector = self.fs.fsck_geometry().bytes_per_sector;
        if let Some(d) = bad_clusters_per_block(&root, sector, self.cluster) {
            self.bad("IndexRootBad", d);
        }
        let (eo, used, flags) = (
            u32_at(&root, 16) as usize,
            u32_at(&root, 20) as usize,
            root[28],
        );
        let (es, ee) = (16 + eo, 16 + used);
        if es > ee || ee > root.len() {
            self.bad(
                "IndexRootBad",
                format!("node header: entries {es:#x}..{ee:#x}"),
            );
            return Ok(());
        }
        let children = flags & 0x01 != 0;

        if let Some(size) = parts.alloc.first().filter(|f| f.0 == 0).map(|f| f.1) {
            self.blocks = size / bs as u64;
            self.runs = parts.alloc.into_iter().flat_map(|f| f.2).collect();
        } else if children {
            self.bad(
                "IndexRootBad",
                "root has children but no $INDEX_ALLOCATION".into(),
            );
            return Ok(());
        }
        self.visited = vec![0u8; (self.blocks as usize).div_ceil(8)];

        self.node(&root[es..ee], children, 0, "the root")?;
        if self.unbalanced {
            self.bad("IndexUnbalanced", "leaves at different depths".into());
        }
        self.check_bitmap(parts.bitmap)
    }

    /// Entries of one node, in order: each child subtree before the entry that points to it.
    fn node(
        &mut self,
        region: &[u8],
        children: bool,
        depth: usize,
        place: &str,
    ) -> Result<(), FilesystemError> {
        let mut pos = 0usize;
        loop {
            if pos + 16 > region.len() {
                self.bad("IndexBlockBad", format!("{place}: no end entry"));
                break;
            }
            let (elen, klen) = (
                u16_at(region, pos + 8) as usize,
                u16_at(region, pos + 10) as usize,
            );
            let flags = u32_at(region, pos + 12);
            if elen < 16 || elen % 8 != 0 || pos + elen > region.len() {
                self.bad(
                    "IndexEntryBad",
                    format!("{place}: entry at {pos:#x}, length {elen:#x}"),
                );
                break;
            }
            let e = &region[pos..pos + elen];
            let node = flags & ENTRY_NODE != 0;
            if node != children {
                self.bad(
                    "IndexBlockBad",
                    format!("{place}: entry child flag disagrees with its node"),
                );
            }
            if node {
                if elen < 24 {
                    self.bad(
                        "IndexEntryBad",
                        format!("{place}: child entry of {elen:#x} bytes"),
                    );
                    break;
                }
                self.child(u64_at(e, elen - 8), depth + 1)?;
            }
            if flags & ENTRY_END != 0 {
                break;
            }
            let room = elen - 16 - if node { 8 } else { 0 };
            match e.get(16..16 + klen) {
                Some(key) if klen <= room && key_name(key).is_some() => self.entry(e, key),
                _ => self.bad("IndexEntryBad", format!("{place}: key of {klen:#x} bytes")),
            }
            pos += elen;
        }
        if !children {
            match self.leaf_depth {
                None => self.leaf_depth = Some(depth),
                Some(d) if d != depth => self.unbalanced = true,
                Some(_) => {}
            }
        }
        Ok(())
    }

    fn child(&mut self, vcn: u64, depth: usize) -> Result<(), FilesystemError> {
        let bs = self.block_size as u64;
        let off = idx_vcn_to_stream_offset(vcn, self.block_size, self.cluster);
        if depth > MAX_DEPTH || off % bs != 0 || off / bs >= self.blocks {
            self.bad(
                "IndexBlockBad",
                format!("child VCN {vcn} is outside $INDEX_ALLOCATION"),
            );
            return Ok(());
        }
        let i = off / bs;
        if bit(&self.visited, i) {
            self.bad(
                "IndexBlockReused",
                format!("block at VCN {vcn} reached twice"),
            );
            return Ok(());
        }
        set_bit(&mut self.visited, i);
        let mut buf = vec![0u8; bs as usize];
        if !matches!(
            self.fs.fsck_read_stream(&self.runs, off, &mut buf),
            Ok(true)
        ) {
            self.bad("IndexBlockUnreadable", format!("block at VCN {vcn}"));
            return Ok(());
        }
        let place = format!("INDX block at VCN {vcn}");
        if &buf[0..4] != b"INDX" {
            self.bad("IndexBlockBad", format!("{place}: no INDX signature"));
            return Ok(());
        }
        if let Err(f) = check_fixup(&buf) {
            self.bad("IndexBlockFixup", format!("{place}: {}", f.detail));
            return Ok(());
        }
        apply_fixup(&mut buf)?;
        if u64_at(&buf, 0x10) != vcn {
            self.bad(
                "IndexBlockBad",
                format!("{place}: header says VCN {}", u64_at(&buf, 0x10)),
            );
        }
        let (eo, used, alloc) = (
            u32_at(&buf, 0x18) as usize,
            u32_at(&buf, 0x1C) as usize,
            u32_at(&buf, 0x20) as usize,
        );
        let (es, ee, ae) = (0x18 + eo, 0x18 + used, 0x18 + alloc);
        if es < 0x28 || es > ee || ee > ae || ae > buf.len() {
            self.bad(
                "IndexBlockBad",
                format!("{place}: node header {eo:#x}/{used:#x}/{alloc:#x}"),
            );
            return Ok(());
        }
        let children = buf[0x24] & 0x01 != 0;
        self.node(&buf[es..ee], children, depth, &place)
    }

    fn entry(&mut self, e: &[u8], key: &[u8]) {
        self.scan.entries += 1;
        let name_bytes = key_name(key).unwrap_or_default();
        let name = show(name_bytes);
        if let Some(up) = self.upcase {
            let folded: Vec<u16> = utf16(name_bytes).iter().map(|&c| up[c as usize]).collect();
            if let Some((p, pname)) = &self.prev {
                if *p > folded {
                    let detail = format!("'{pname}' before '{name}'");
                    self.bad("IndexOrder", detail);
                }
            }
            self.prev = Some((folded, name.clone()));
        }
        let fref = u64_at(e, 0);
        let (rec, rseq) = (fref & REF_MASK, (fref >> 48) as u16);
        let parent = u64_at(key, 0);
        if parent & REF_MASK != self.dir || (parent >> 48) as u16 != self.dir_seq {
            let p = parent & REF_MASK;
            self.bad("IndexKeyMismatch", format!("'{name}' names parent {p}"));
            return;
        }
        if bit(&self.scan.damaged, rec) {
            return;
        }
        if !(self.live)(rec) || (self.is_ext)(rec) {
            self.bad("IndexEntryDangling", format!("'{name}' -> record {rec}"));
            return;
        }
        if self.seq.get(rec as usize) != Some(&rseq) {
            self.bad(
                "IndexEntrySequence",
                format!("'{name}' -> record {rec} seq {rseq}"),
            );
            return;
        }
        match name_hash(rec, key).and_then(|h| self.scan.hashes.get_mut(&h)) {
            None => self.bad(
                "IndexKeyMismatch",
                format!("'{name}' is no name of record {rec}"),
            ),
            Some(v) if *v & FOUND != 0 => {
                self.bad("IndexEntryDuplicate", format!("'{name}' -> record {rec}"))
            }
            Some(v) => *v |= FOUND,
        }
    }

    fn check_bitmap(&mut self, bitmap: Option<Attr>) -> Result<(), FilesystemError> {
        if self.blocks == 0 {
            return Ok(());
        }
        let want = (self.blocks as usize).div_ceil(8);
        let bytes = match bitmap {
            Some(a) if a.resident() => a.value().map(|v| v.to_vec()),
            Some(a) => match a.stream() {
                Some((_, size, runs)) if size >= want as u64 => read_stream(self.fs, &runs, want),
                _ => None,
            },
            None => None,
        };
        let Some(bm) = bytes.filter(|b| b.len() >= want) else {
            self.bad("IndexBitmapBad", "$I30 $BITMAP missing or too short".into());
            return Ok(());
        };
        let (mut clear, mut leaked) = (Vec::new(), Vec::new());
        for i in 0..self.blocks {
            match (bit(&self.visited, i), bit(&bm, i)) {
                (true, false) => clear.push(i),
                (false, true) => leaked.push(i),
                _ => {}
            }
        }
        if !clear.is_empty() {
            let d = format!(
                "{} block(s) in use but clear, first {}",
                clear.len(),
                clear[0]
            );
            self.bad("IndexBitmapClear", d);
        }
        if !leaked.is_empty() {
            let d = format!(
                "{} block(s) set but unused, first {}",
                leaked.len(),
                leaked[0]
            );
            self.bad("IndexBitmapLeaked", d);
        }
        Ok(())
    }
}

#[cfg(test)]
mod tests {
    use crate::ntfs::NtfsFilesystem;
    use crate::ntfs_fsck::fsck_ntfs;
    use disk_core::filesystem::{CreateFileOptions, EditableFilesystem, Filesystem};
    use std::io::Cursor;

    type Img = Cursor<Vec<u8>>;

    /// A fresh 32 MiB volume with `n` empty files in the root; returns their records by name.
    fn volume(names: &[String]) -> (Img, Vec<u64>) {
        let mut raw = Cursor::new(Vec::new());
        crate::ntfs_format::create_blank_ntfs(&mut raw, 32 * 1024 * 1024, 64, Some("IX")).unwrap();
        let mut img = Cursor::new(raw.into_inner());
        let mut recs = Vec::new();
        {
            let mut fs = NtfsFilesystem::open(&mut img, 0).unwrap();
            let root = fs.root().unwrap();
            for name in names {
                let opts = CreateFileOptions::default();
                let e = fs.create_file(&root, name, &mut &[][..], 0, &opts).unwrap();
                recs.push(e.location & 0xFFFF_FFFF_FFFF);
            }
            fs.sync_metadata().unwrap();
        }
        (img, recs)
    }

    fn two_files() -> (Img, u64, u64) {
        let (img, r) = volume(&["a.bin".into(), "b.bin".into()]);
        (img, r[0], r[1])
    }

    fn many_files() -> Img {
        let names: Vec<String> = (0..120)
            .map(|i| format!("file-number-{i:03}.dat"))
            .collect();
        volume(&names).0
    }

    fn codes(img: &mut Img) -> Vec<String> {
        let mut fs = NtfsFilesystem::open(img, 0).unwrap();
        let r = fsck_ntfs(&mut fs).unwrap();
        let mut c: Vec<String> = r.errors.iter().map(|e| e.code.clone()).collect();
        c.sort();
        c
    }

    fn edit_record(img: &mut Img, rec: u64, edit: impl FnOnce(&mut Vec<u8>)) {
        let mut fs = NtfsFilesystem::open(img, 0).unwrap();
        let mut r = fs.fsck_read_in_use_record(rec).unwrap().unwrap();
        edit(&mut r);
        fs.write_mft_record(rec, &mut r).unwrap();
        fs.fsck_flush_writer().unwrap();
    }

    fn utf16(s: &str) -> Vec<u8> {
        s.encode_utf16().flat_map(|c| c.to_le_bytes()).collect()
    }

    /// Offset of the only occurrence of `s` (UTF-16) in `buf`.
    fn find(buf: &[u8], s: &str) -> usize {
        let pat = utf16(s);
        let hits: Vec<usize> = (0..buf.len() - pat.len())
            .filter(|&i| buf[i..i + pat.len()] == pat[..])
            .collect();
        assert_eq!(hits.len(), 1, "{s} found {} times", hits.len());
        hits[0]
    }

    /// Offset of the root's first INDX block: our formatter keeps even a small root there.
    fn first_indx(img: &Img) -> usize {
        let buf = img.get_ref();
        (0..buf.len())
            .step_by(4096)
            .find(|&o| &buf[o..o + 4] == b"INDX")
            .expect("an INDX block")
    }

    /// Apply `edit` to the root's first INDX block as stored, away from its fixup words.
    fn edit_indx(img: &mut Img, edit: impl FnOnce(&mut [u8]) -> std::ops::Range<usize>) {
        let off = first_indx(img);
        let block = &mut img.get_mut()[off..off + 4096];
        let touched = edit(block);
        assert!(
            touched.clone().all(|i| i % 512 < 510),
            "edit hits a fixup word: {touched:?}"
        );
    }

    /// Rename `from` to `to` (same length) where it appears in record `rec`.
    fn rename_in(img: &mut Img, rec: u64, from: &str, to: &str) {
        edit_record(img, rec, |r| {
            let at = find(r, from);
            r[at..at + 2 * to.len()].copy_from_slice(&utf16(to));
        });
    }

    #[test]
    fn our_volumes_check_clean() {
        let (mut img, _, _) = two_files();
        assert!(codes(&mut img).is_empty());
        let mut img = many_files();
        let mut fs = NtfsFilesystem::open(&mut img, 0).unwrap();
        let r = fsck_ntfs(&mut fs).unwrap();
        assert!(r.errors.is_empty(), "{:?}", r.errors);
        let entries = &r
            .stats
            .extra
            .iter()
            .find(|(k, _)| k == "index_entries")
            .unwrap()
            .1;
        // 120 files and the 12 named metafiles, the root's own "." among them.
        assert_eq!(entries, "135");
    }

    /// Names whose Rust `to_uppercase()` order differs from `$UpCase` order.
    fn awkward(i: usize) -> String {
        let lead = [
            "\u{df}", "s", "S", "\u{149}", "\u{3c2}", "t", "\u{fb00}", "e",
        ][i % 8];
        format!("{lead}{i:03}-awkward.txt")
    }

    #[test]
    fn our_edits_collate_by_upcase() {
        let (mut img, _) = volume(&["st.txt".into(), "\u{df}a.txt".into()]);
        assert!(codes(&mut img).is_empty());
        // Enough names for a multi-level tree, so inserts also route through internal nodes.
        let names: Vec<String> = (0..400).map(awkward).collect();
        let (mut img, _) = volume(&names);
        let mut fs = NtfsFilesystem::open(&mut img, 0).unwrap();
        let r = fsck_ntfs(&mut fs).unwrap();
        assert!(r.errors.is_empty(), "{:?}", r.errors);
        let root = fs.root().unwrap();
        assert_eq!(fs.list_directory(&root).unwrap().len(), 400);
    }

    #[test]
    fn link_count_differing_from_the_names_is_a_warning() {
        let (mut img, a, b) = two_files();
        edit_record(&mut img, a, |r| r[0x12] = 2);
        edit_record(&mut img, b, |r| r[0x12] = 0);
        assert!(codes(&mut img).is_empty(), "chkdsk accepts both");
        let mut fs = NtfsFilesystem::open(&mut img, 0).unwrap();
        let r = fsck_ntfs(&mut fs).unwrap();
        assert_eq!(r.warnings.len(), 1);
        assert_eq!(r.warnings[0].code, "LinkCount");
        assert!(r.warnings[0].message.starts_with("2 file(s)"));
    }

    #[test]
    fn stale_sequence_number() {
        let (mut img, a, _) = two_files();
        edit_record(&mut img, a, |r| r[0x10] = r[0x10].wrapping_add(1));
        assert_eq!(codes(&mut img), ["FileNotIndexed", "IndexEntrySequence"]);
    }

    #[test]
    fn entry_naming_a_free_record() {
        let (mut img, _, b) = two_files();
        edit_indx(&mut img, |blk| {
            // The entry's file reference sits 0x52 bytes before its name.
            let at = find(blk, "b.bin") - 0x52;
            assert_eq!(blk[at..at + 6], b.to_le_bytes()[..6]);
            blk[at..at + 6].copy_from_slice(&200u64.to_le_bytes()[..6]);
            at..at + 6
        });
        assert_eq!(codes(&mut img), ["FileNotIndexed", "IndexEntryDangling"]);
    }

    #[test]
    fn key_differs_from_the_file_name() {
        let (mut img, a, _) = two_files();
        rename_in(&mut img, a, "a.bin", "c.bin");
        assert_eq!(codes(&mut img), ["FileNotIndexed", "IndexKeyMismatch"]);
    }

    #[test]
    fn entries_out_of_order() {
        let (mut img, a, _) = two_files();
        rename_in(&mut img, a, "a.bin", "z.bin");
        edit_indx(&mut img, |blk| {
            let at = find(blk, "a.bin");
            blk[at] = b'z';
            at..at + 1
        });
        assert_eq!(codes(&mut img), ["IndexOrder"]);
    }

    #[test]
    fn file_missing_from_its_parent() {
        let (mut img, _, b) = two_files();
        // Its name now claims $Extend (record 11) as the parent, whose index lacks it.
        edit_record(&mut img, b, |r| {
            let at = find(r, "b.bin") - 0x42;
            r[at] = 11;
        });
        assert_eq!(codes(&mut img), ["FileNotIndexed", "IndexKeyMismatch"]);
    }

    #[test]
    fn torn_indx_block() {
        let mut img = many_files();
        let off = first_indx(&img);
        img.get_mut()[off + 1022] ^= 0xFF;
        assert_eq!(codes(&mut img), ["FileNotIndexed", "IndexBlockFixup"]);
    }

    #[test]
    fn indx_block_naming_another_vcn() {
        let mut img = many_files();
        let off = first_indx(&img);
        img.get_mut()[off + 0x10] ^= 0x40;
        assert_eq!(codes(&mut img), ["IndexBlockBad"]);
    }

    #[test]
    fn index_bitmap_clear_for_a_used_block() {
        let mut img = many_files();
        edit_record(&mut img, 5, |r| {
            // The resident $BITMAP named $I30 is the record's last attribute.
            let mut pos = u16::from_le_bytes([r[0x14], r[0x15]]) as usize;
            loop {
                let t = u32::from_le_bytes(r[pos..pos + 4].try_into().unwrap());
                let len = u32::from_le_bytes(r[pos + 4..pos + 8].try_into().unwrap()) as usize;
                assert_ne!(t, 0xFFFF_FFFF, "no $BITMAP in the root");
                if t == 0xB0 {
                    let v = pos + u16::from_le_bytes([r[pos + 20], r[pos + 21]]) as usize;
                    r[v] &= !1;
                    break;
                }
                pos += len;
            }
        });
        assert_eq!(codes(&mut img), ["IndexBitmapClear"]);
    }
}
