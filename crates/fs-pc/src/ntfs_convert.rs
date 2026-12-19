//! Remaking a volume as another Windows makes it: between NTFS 1.2 (NT 4.0), 3.0 (2000), 3.1
//! as XP and Server 2003 write it, and 3.1 as Windows 7 and later do.
//!
//! - **Within 3.x, in place** ([`convert_in_place`]). The versions share every structure; what
//!   differs is the `$UpCase` table, `$UpCase:$Info`, the version number and, from Windows 8 on,
//!   the `$LogFile` format. File data does not move. `$UpCase` orders every directory, so one
//!   whose order changes under the new table is rebuilt. Two names the new table folds into one
//!   are found before anything is written, and refuse the conversion.
//! - **To or from 1.2, by copying** ([`copy_volume`]) into a volume formatted as the target:
//!   permissions sit in each file's record instead of `$Secure`, and the system files differ.
//!   The copy keeps names (8.3 ones too), hard links, all four dates, attributes, descriptors
//!   and named streams. The defragmenting clone is the same copy, to the same version.
//!
//! A copy leaves out reparse points, object ids and quotas, none of which NTFS 1.2 has: links and
//! mount points get a note. Encrypted files refuse it, as only their owner's key opens them.
//! Compressed and sparse files are written out in full.

use std::collections::HashMap;
use std::io::{Cursor, Read, Seek, SeekFrom, Write};

use super::*;
use crate::ntfs_format::NtfsVersion;

/// What a conversion did.
#[derive(Debug, Default, Clone)]
pub struct Converted {
    pub files: u64,
    pub folders: u64,
    pub bytes: u64,
    /// Directories whose order changed with `$UpCase`.
    pub resorted: u64,
    /// What could not be carried over, for the user to read.
    pub notes: Vec<String>,
}

const REPARSE_POINT: u32 = 0xC0;
/// Room a directory record needs for its index to grow into blocks.
const INDEX_ROOM: usize = 152;
const SYMLINK: u32 = 0xA000_000C;
const MOUNT_POINT: u32 = 0xA000_0003;
const SECURE_RECORD: u64 = 9;
/// DOS attributes a copy keeps: read-only, hidden, system, archive, temporary, offline and
/// not-indexed. The rest describe how the source stored the data.
const KEPT_ATTRIBUTES: u32 = 0x3127;

/// The kind of volume `fs` is, by its version and `$UpCase`.
pub fn version_of<R: Read + Seek + Send>(fs: &mut NtfsFilesystem<R>) -> Option<NtfsVersion> {
    let (major, minor) = fs.ntfs_version();
    let table = crate::ntfs_fsck_index::read_upcase(fs)?;
    NtfsVersion::like(major, minor, &table)
}

/// True when going between these rebuilds the volume instead of changing it in place.
pub fn needs_copy(from: NtfsVersion, to: NtfsVersion) -> bool {
    (from == NtfsVersion::V1_2) != (to == NtfsVersion::V1_2)
}

/// Refuse a volume whose structures cannot be relied on: damaged, or not cleanly dismounted.
pub fn check_ready<R: Read + Seek + Send>(
    fs: &mut NtfsFilesystem<R>,
) -> Result<(), FilesystemError> {
    let checked = crate::ntfs_fsck::fsck_ntfs(fs)?;
    let unsettled = |code: &str| {
        matches!(
            code,
            "LogFileNotClean" | "LogFileUnreadable" | "VolumeDirty" | "VolumeHibernated"
        )
    };
    if let Some(e) = checked.errors.first() {
        return Err(FilesystemError::InvalidData(format!(
            "the volume has errors, so it was left as it is; check it first ({}: {})",
            e.code, e.message
        )));
    }
    if let Some(w) = checked.warnings.iter().find(|w| unsettled(&w.code)) {
        return Err(FilesystemError::InvalidData(format!(
            "the volume was not shut down cleanly, so it was left as it is; start and shut down \
             the Windows it belongs to first ({})",
            w.code
        )));
    }
    Ok(())
}

// ---- Within 3.x -------------------------------------------------------------------------------

/// A directory to rebuild: its record, and its entries in the new order.
type Resorted = (u64, Vec<Vec<u8>>);

/// Make a 3.x volume the `to` kind of 3.x volume, in place. Nothing is written unless every
/// check passes; call [`check_ready`] first.
pub fn convert_in_place<R: Read + Write + Seek + Send>(
    fs: &mut NtfsFilesystem<R>,
    to: NtfsVersion,
    log: &mut dyn FnMut(&str),
) -> Result<Converted, FilesystemError> {
    let from = version_of(fs).ok_or_else(|| {
        FilesystemError::Unsupported("the volume's NTFS version is not known".into())
    })?;
    if from == NtfsVersion::V1_2 || to == NtfsVersion::V1_2 {
        return Err(FilesystemError::Unsupported(
            "NTFS 1.2 converts by copying, not in place".into(),
        ));
    }
    let mut done = Converted::default();
    let bytes = to.upcase_table();
    let table = utf16_units(&bytes);
    fs.ensure_upcase();
    let old = fs.upcase.clone().unwrap_or_default();

    if old != table {
        log("Checking the order of every folder under the new uppercase table");
        let resorted = plan_resort(fs, &old, &table)?;
        let record = fs.read_mft_record(MFT_RECORD_UPCASE)?;
        let data = unnamed_data(&record, fs.mft_record_size)?;
        fs.write_data_to_runs(&data.data_runs, &bytes)?;
        fs.upcase = Some(table);
        for (dir, entries) in &resorted {
            rebuild_directory(fs, *dir, entries)?;
        }
        done.resorted = resorted.len() as u64;
    }

    set_upcase_info(fs, to)?;
    let mut record = fs.read_mft_record(MFT_RECORD_VOLUME)?;
    let (at, _) = find_attr_pos(&record, ATTR_VOLUME_INFORMATION, true)
        .ok_or_else(|| FilesystemError::Parse("$Volume has no version".into()))?;
    let value = value_at(&record, at);
    let (major, minor) = to.major_minor();
    record[value + 8] = major;
    record[value + 9] = minor;
    fs.write_mft_record(MFT_RECORD_VOLUME, &mut record)?;
    fs.ntfs_version = to.major_minor();

    if to != NtfsVersion::V3_1 && empty_newer_log(fs)? {
        log("Emptied $LogFile: it was in Windows 8's format, which older Windows cannot read");
    }
    let first4 = fs.fsck_read_first_mft_records()?;
    let mirror = fs.fsck_mftmirr_offset();
    fs.fsck_write_raw(mirror, &first4)?;
    fs.reader.flush()?;
    Ok(done)
}

/// Where the value of the resident attribute at `at` starts.
fn value_at(record: &[u8], at: usize) -> usize {
    at + u16::from_le_bytes([record[at + 0x14], record[at + 0x15]]) as usize
}

fn unnamed_data(record: &[u8], record_size: u32) -> Result<MftAttribute, FilesystemError> {
    parse_mft_attributes(record, record_size)
        .into_iter()
        .find(|a| a.attr_type == ATTR_DATA && a.name.is_empty() && !a.resident)
        .ok_or_else(|| FilesystemError::Parse("a system file has no data".into()))
}

fn fold(name: &[u16], table: &[u16]) -> Vec<u16> {
    let up = |c: &u16| table.get(*c as usize).copied().unwrap_or(*c);
    name.iter().map(up).collect()
}

/// The directories whose order `table` changes, sorted by it. Errs when it makes two names of
/// one directory the same, or when a directory to rebuild is one the writer cannot.
fn plan_resort<R: Read + Write + Seek + Send>(
    fs: &mut NtfsFilesystem<R>,
    old: &[u16],
    table: &[u16],
) -> Result<Vec<Resorted>, FilesystemError> {
    let mut out = Vec::new();
    for rec in 0..fs.mft_record_count()? {
        let Some(record) = fs.fsck_read_in_use_record(rec)? else {
            continue;
        };
        let extension = record[0x20..0x28] != [0u8; 8];
        if record[0x16] as u16 & MFT_RECORD_IS_DIRECTORY == 0 || extension {
            continue;
        }
        let mut entries: Vec<(Vec<u16>, Vec<u8>)> = directory_entries(fs, rec)?
            .into_iter()
            .map(|e| (index_entry_name_units(&e), e))
            .collect();
        let differs = |c: &u16| old.get(*c as usize) != table.get(*c as usize);
        if !entries.iter().any(|(n, _)| n.iter().any(differs)) {
            continue;
        }
        entries.sort_by_cached_key(|(n, _)| fold(n, old));
        let moved = entries
            .windows(2)
            .any(|p| fold(&p[0].0, table) > fold(&p[1].0, table));
        entries.sort_by_cached_key(|(n, _)| fold(n, table));
        for pair in entries.windows(2) {
            let (a, b) = (&pair[0].0, &pair[1].0);
            if fold(a, table) == fold(b, table) && fold(a, old) != fold(b, old) {
                return Err(FilesystemError::InvalidData(format!(
                    "'{}' and '{}' are in one folder, and the same name to the other Windows; \
                     rename one first",
                    String::from_utf16_lossy(a),
                    String::from_utf16_lossy(b)
                )));
            }
        }
        if moved {
            fs.refuse_listed_record(rec, "a folder whose order changes")?;
            out.push((rec, entries.into_iter().map(|(_, e)| e).collect()));
        }
    }
    Ok(out)
}

/// Every `$FILE_NAME` entry of a directory, without the child pointers its place in the tree
/// gave it.
fn directory_entries<R: Read + Seek + Send>(
    fs: &mut NtfsFilesystem<R>,
    rec: u64,
) -> Result<Vec<Vec<u8>>, FilesystemError> {
    let attrs = fs.directory_attributes(rec)?;
    let of = |kind: u32| {
        let mut all = attrs.iter();
        all.find(|a| a.attr_type == kind && a.name == "$I30")
            .cloned()
    };
    let Some(root) = of(ATTR_INDEX_ROOT) else {
        return Ok(Vec::new());
    };
    let mut out = Vec::new();
    take_entries(root.value.get(16..).unwrap_or(&[]), &mut out);
    if let Some(tree) = of(ATTR_INDEX_ALLOCATION) {
        let size = root
            .value
            .get(8..12)
            .map(|b| u32::from_le_bytes(b.try_into().unwrap()) as usize)
            .filter(|n| n.is_power_of_two() && *n >= 512)
            .unwrap_or(4096);
        let used = match of(ATTR_BITMAP) {
            Some(b) => fs.read_attribute_data(&b, None)?,
            None => Vec::new(),
        };
        let stream = fs.read_attribute_data(&tree, None)?;
        for (i, block) in stream.chunks_exact(size).enumerate() {
            let in_use = used.get(i / 8).map_or(true, |b| *b & (1u8 << (i % 8)) != 0);
            if !in_use || &block[..4] != b"INDX" {
                continue;
            }
            let mut block = block.to_vec();
            apply_fixup(&mut block)?;
            take_entries(&block[0x18..], &mut out);
        }
    }
    Ok(out)
}

/// The entries of one index node (from its header on), as leaf entries.
fn take_entries(node: &[u8], out: &mut Vec<Vec<u8>>) {
    let word = |o: usize| {
        node.get(o..o + 4)
            .map(|b| u32::from_le_bytes(b.try_into().unwrap()) as usize)
    };
    let (Some(mut at), Some(end)) = (word(0), word(4)) else {
        return;
    };
    let end = end.min(node.len());
    while at + 16 <= end {
        let len = u16::from_le_bytes([node[at + 8], node[at + 9]]) as usize;
        let flags = node[at + 12] as u32;
        if len < 16 || at + len > end || flags & INDEX_ENTRY_END != 0 {
            return;
        }
        let mut e = node[at..at + len].to_vec();
        if flags & INDEX_ENTRY_NODE != 0 && len >= 24 {
            e.truncate(len - 8);
            e[8..10].copy_from_slice(&((len - 8) as u16).to_le_bytes());
            e[12] &= !(INDEX_ENTRY_NODE as u8);
        }
        out.push(e);
        at += len;
    }
}

/// The clusters of every attribute of `record` that `keep` picks.
fn clusters_of(
    record: &[u8],
    record_size: u32,
    keep: impl Fn(&MftAttribute) -> bool,
) -> Vec<(u64, u64)> {
    parse_mft_attributes(record, record_size)
        .iter()
        .filter(|a| keep(a))
        .flat_map(|a| a.data_runs.iter())
        .filter(|r| !r.sparse)
        .map(|r| (r.cluster_offset as u64, r.length))
        .collect()
}

/// Empty a directory's index and insert `entries` again, under the table now in `fs.upcase`.
fn rebuild_directory<R: Read + Write + Seek + Send>(
    fs: &mut NtfsFilesystem<R>,
    rec: u64,
    entries: &[Vec<u8>],
) -> Result<(), FilesystemError> {
    let mut record = fs.read_mft_record(rec)?;
    let freed = clusters_of(&record, fs.mft_record_size, |a| {
        matches!(a.attr_type, ATTR_INDEX_ALLOCATION | ATTR_BITMAP)
    });
    for (kind, resident) in [
        (ATTR_INDEX_ALLOCATION, false),
        (ATTR_BITMAP, true),
        (ATTR_BITMAP, false),
    ] {
        while let Some((at, _)) = find_attr_pos(&record, kind, resident) {
            remove_attr_at(&mut record, at)?;
        }
    }
    let root = parse_root_node(&record, fs.index_record_size)
        .ok_or_else(|| FilesystemError::Parse(format!("directory record {rec} has no index")))?;
    let empty =
        build_empty_index_root(root.block_size, fs.cluster_size, fs.bytes_per_sector, false);
    let mut attr = build_named_resident_attr(ATTR_INDEX_ROOT, "$I30", &empty);
    attr[14..16].copy_from_slice(&record[root.attr_pos + 14..root.attr_pos + 16]);
    replace_attr_at(&mut record, root.attr_pos, &attr)?;
    fs.write_mft_record(rec, &mut record)?;
    if !freed.is_empty() {
        fs.free_volume_clusters(&freed)?;
    }
    for e in entries {
        fs.insert_index_entry(rec, e)?;
    }
    Ok(())
}

/// `$UpCase:$Info`, a checksum of the table: Windows 8 and later want it, older ones write none.
fn set_upcase_info<R: Read + Write + Seek + Send>(
    fs: &mut NtfsFilesystem<R>,
    to: NtfsVersion,
) -> Result<(), FilesystemError> {
    let mut record = fs.read_mft_record(MFT_RECORD_UPCASE)?;
    while let Some((at, _)) = find_attr_pos(&record, ATTR_DATA, true) {
        remove_attr_at(&mut record, at)?;
    }
    if to == NtfsVersion::V3_1 {
        let info = build_named_resident_attr(ATTR_DATA, "$Info", crate::ntfs_tables::UPCASE_INFO);
        add_attribute(&mut record, info)?;
    }
    fs.write_mft_record(MFT_RECORD_UPCASE, &mut record)
}

/// Fill `$LogFile` with 0xFF, which every Windows takes as a new log, when its pages are in the
/// format Windows 8 brought. True if it did.
fn empty_newer_log<R: Read + Write + Seek + Send>(
    fs: &mut NtfsFilesystem<R>,
) -> Result<bool, FilesystemError> {
    let head = fs.fsck_logfile_prefix(64 * 1024)?;
    let (_, area) = crate::ntfs_fsck::logfile_state(&head);
    if area.map_or(true, |a| a.version.0 < 2) {
        return Ok(false);
    }
    let record = fs.read_mft_record(MFT_RECORD_LOGFILE)?;
    let data = unnamed_data(&record, fs.mft_record_size)?;
    fs.check_runs(&data.data_runs)?;
    let blank = vec![0xFFu8; 64 * 1024];
    for run in &data.data_runs {
        let at = fs.cluster_offset(run.cluster_offset as u64);
        fs.reader.seek(SeekFrom::Start(at))?;
        let mut left = run.length * fs.cluster_size;
        while left > 0 {
            let n = left.min(blank.len() as u64);
            fs.reader.write_all(&blank[..n as usize])?;
            left -= n;
        }
    }
    Ok(true)
}

/// Add an attribute where its type and name sort, with an instance id of its own.
fn add_attribute(record: &mut [u8], mut attr: Vec<u8>) -> Result<(), FilesystemError> {
    let key = |a: &[u8]| {
        let kind = u32::from_le_bytes(a[..4].try_into().unwrap());
        let at = u16::from_le_bytes([a[10], a[11]]) as usize;
        let name = utf16_units(a.get(at..at + 2 * a[9] as usize).unwrap_or(&[]));
        let upper: Vec<u16> = name
            .iter()
            .map(|&c| u8::try_from(c).map_or(c, |b| b.to_ascii_uppercase() as u16))
            .collect();
        (kind, upper)
    };
    let new = key(&attr);
    let mut at = u16::from_le_bytes([record[0x14], record[0x15]]) as usize;
    while at + 16 <= record.len() && record[at..at + 4] != ATTR_END.to_le_bytes() {
        if key(&record[at..]) > new {
            break;
        }
        at += u32::from_le_bytes(record[at + 4..at + 8].try_into().unwrap()) as usize;
    }
    let id = u16::from_le_bytes([record[0x28], record[0x29]]);
    attr[14..16].copy_from_slice(&id.to_le_bytes());
    insert_attr_at(record, at, &attr)?;
    record[0x28..0x2A].copy_from_slice(&(id + 1).to_le_bytes());
    Ok(())
}

// ---- By copying -------------------------------------------------------------------------------

/// One `$FILE_NAME`: the directory it is in, its namespace and its value as stored.
struct Link {
    parent: u64,
    space: u8,
    name: String,
    value: Vec<u8>,
}

/// What a source record says about its file, besides the main data.
struct Source {
    info: Vec<u8>,
    links: Vec<Link>,
    descriptor: Option<Vec<u8>>,
    streams: Vec<MftAttribute>,
    /// The tag of its reparse point, if it has one.
    reparse: Option<u32>,
}

/// A volume-to-volume copy in progress.
struct Copier<'a> {
    done: Converted,
    /// `$Secure`'s descriptors by id, when the target keeps them in each file instead.
    descriptors: Option<HashMap<u32, Vec<u8>>>,
    /// The target is NTFS 1.2.
    to_nt4: bool,
    /// Copied files with more than one link: source record to target record.
    linked: HashMap<u64, u64>,
    log: &'a mut dyn FnMut(&str),
    last_log: std::time::Instant,
}

/// Copy every file and folder of `source` into `target`, a fresh volume of any version, with
/// its names, links, dates, attributes, permissions and streams.
pub fn copy_volume<RS, RT>(
    source: &mut NtfsFilesystem<RS>,
    target: &mut NtfsFilesystem<RT>,
    log: &mut dyn FnMut(&str),
) -> Result<Converted, FilesystemError>
where
    RS: Read + Seek + Send,
    RT: Read + Write + Seek + Send,
{
    let (from3, to3) = (source.ntfs_version.0 >= 3, target.ntfs_version.0 >= 3);
    if from3 && to3 {
        copy_secure(source, target, usize::MAX)?;
    }
    let mut c = Copier {
        done: Converted::default(),
        descriptors: match from3 && !to3 {
            true => Some(secure_descriptors(source)?),
            false => None,
        },
        to_nt4: !to3,
        linked: HashMap::new(),
        log,
        last_log: std::time::Instant::now(),
    };
    let root = c.read(source, MFT_RECORD_ROOT)?;
    c.keep_root(target, &root)?;
    c.directory(source, target, (MFT_RECORD_ROOT, MFT_RECORD_ROOT), "/")?;
    copy_boot_code(source, target)?;
    target.reader.flush()?;
    Ok(c.done)
}

/// How many files only their owner's key opens; they make a copy impossible.
pub fn encrypted_files<R: Read + Seek + Send>(
    fs: &mut NtfsFilesystem<R>,
) -> Result<u64, FilesystemError> {
    let mut n = 0;
    for rec in 16..fs.fsck_mft_records() {
        let Some(record) = fs.fsck_read_in_use_record(rec)? else {
            continue;
        };
        let locked = parse_mft_attributes(&record, fs.mft_record_size)
            .iter()
            .any(|a| a.attr_type == ATTR_DATA && a.flags & ATTR_FLAG_ENCRYPTED != 0);
        n += locked as u64;
    }
    Ok(n)
}

impl Copier<'_> {
    fn note(&mut self, text: String) {
        (self.log)(&text);
        self.done.notes.push(text);
    }

    /// Read what `rec` and the records continuing it hold.
    fn read<R: Read + Seek + Send>(
        &self,
        fs: &mut NtfsFilesystem<R>,
        rec: u64,
    ) -> Result<Source, FilesystemError> {
        let mut records = vec![rec];
        records.extend(fs.extension_records(rec)?.unwrap_or_default());
        let mut src = Source {
            info: vec![0; 48],
            links: Vec::new(),
            descriptor: None,
            streams: Vec::new(),
            reparse: None,
        };
        for n in records {
            let record = fs.read_mft_record(n)?;
            for a in parse_mft_attributes(&record, fs.mft_record_size) {
                match a.attr_type {
                    ATTR_STANDARD_INFORMATION if a.value.len() >= 48 => src.info = a.value,
                    ATTR_FILE_NAME if a.value.len() >= 66 => {
                        let v = a.value;
                        let end = (66 + 2 * v[64] as usize).min(v.len());
                        src.links.push(Link {
                            parent: u64::from_le_bytes(v[..8].try_into().unwrap())
                                & 0xFFFF_FFFF_FFFF,
                            space: v[65],
                            name: String::from_utf16_lossy(&utf16_units(&v[66..end])),
                            value: v,
                        });
                    }
                    ATTR_SECURITY_DESCRIPTOR => {
                        src.descriptor = Some(fs.read_attribute_data(&a, None)?);
                    }
                    ATTR_DATA if !a.name.is_empty() => {
                        if src.streams.iter().any(|s| s.name == a.name) {
                            continue;
                        }
                        // Pieces over several records join here; one record has it whole.
                        let whole = fs.collect_listed_attribute(rec, ATTR_DATA, &a.name)?;
                        src.streams.push(whole.unwrap_or(a));
                    }
                    REPARSE_POINT => {
                        let tag = fs.read_attribute_data(&a, Some(4))?;
                        let tag = tag.try_into().map(u32::from_le_bytes);
                        src.reparse = Some(tag.unwrap_or(0));
                    }
                    _ => {}
                }
            }
        }
        if let (None, Some(all)) = (&src.descriptor, &self.descriptors) {
            src.descriptor = all.get(&security_id(&src.info)).cloned();
        }
        if self.to_nt4 {
            src.descriptor = src.descriptor.map(descriptor_for_nt4);
        }
        Ok(src)
    }

    fn details(&self, src: &Source, space: u8) -> Details {
        let word = |o: usize| u64::from_le_bytes(src.info[o..o + 8].try_into().unwrap());
        let dos = u32::from_le_bytes(src.info[32..36].try_into().unwrap()) & KEPT_ATTRIBUTES;
        let id = security_id(&src.info);
        let keeps_id = !self.to_nt4 && src.descriptor.is_none() && id != 0;
        Details {
            times: [word(0), word(8), word(16), word(24)],
            // Not-indexed came with Windows 2000.
            dos: Some(if self.to_nt4 { dos & !0x2000 } else { dos }),
            descriptor: src.descriptor.clone(),
            security_id: keeps_id.then_some(id),
            namespace: Some(space),
            data_outside: src.links.len() > 1 || !src.streams.is_empty(),
            beside: {
                let further = src.links.iter().skip(1);
                let names: usize = further.map(|l| (0x18 + l.value.len() + 7) & !7).sum();
                let streams = src.streams.iter().map(|s| {
                    let name = 2 * s.name.encode_utf16().count();
                    name + 0x20 + (s.real_size as usize).min(0x38)
                });
                names + streams.sum::<usize>()
            },
        }
    }

    /// The root exists already: give it the source's dates and permissions.
    fn keep_root<R: Read + Write + Seek + Send>(
        &mut self,
        target: &mut NtfsFilesystem<R>,
        src: &Source,
    ) -> Result<(), FilesystemError> {
        let Some(sd) = &src.descriptor else {
            return Ok(());
        };
        let mut record = target.read_mft_record(MFT_RECORD_ROOT)?;
        let freed = clusters_of(&record, target.mft_record_size, |a| {
            a.attr_type == ATTR_SECURITY_DESCRIPTOR
        });
        for resident in [true, false] {
            while let Some((at, _)) = find_attr_pos(&record, ATTR_SECURITY_DESCRIPTOR, resident) {
                remove_attr_at(&mut record, at)?;
            }
        }
        let attr = target.outside_attribute(ATTR_SECURITY_DESCRIPTOR, "", sd)?;
        add_attribute(&mut record, attr)?;
        if let Some((at, _)) = find_attr_pos(&record, ATTR_STANDARD_INFORMATION, true) {
            let value = value_at(&record, at);
            record[value..value + 32].copy_from_slice(&src.info[..32]);
        }
        target.write_mft_record(MFT_RECORD_ROOT, &mut record)?;
        if !freed.is_empty() {
            target.free_volume_clusters(&freed)?;
        }
        Ok(())
    }

    /// Give `k`, now record `at.0` in directory `at.1`, its 8.3 name.
    fn alias<R: Read + Write + Seek + Send>(
        &mut self,
        target: &mut NtfsFilesystem<R>,
        at: (u64, u64),
        k: &FileEntry,
        alias: Option<&Link>,
    ) -> Result<(), FilesystemError> {
        let Some(alias) = alias else {
            return Ok(());
        };
        match target.add_link(at.0, at.1, alias.value.clone()) {
            Err(FilesystemError::DiskFull(_)) => {
                target.unpair_name(at.0, at.1, &k.name)?;
                self.note(format!("{}: its 8.3 name did not fit", k.path));
                Ok(())
            }
            other => other,
        }
    }

    /// Copy what directory `dirs.0` of the source holds into `dirs.1` of the target.
    fn directory<RS, RT>(
        &mut self,
        source: &mut NtfsFilesystem<RS>,
        target: &mut NtfsFilesystem<RT>,
        dirs: (u64, u64),
        path: &str,
    ) -> Result<(), FilesystemError>
    where
        RS: Read + Seek + Send,
        RT: Read + Write + Seek + Send,
    {
        for k in source.list_directory_entries(dirs.0, path)? {
            self.entry(source, target, dirs, &k)
                .map_err(|e| naming(e, &k.path))?;
        }
        Ok(())
    }

    /// Copy one entry of directory `dirs.0`, a folder with all it holds.
    fn entry<RS, RT>(
        &mut self,
        source: &mut NtfsFilesystem<RS>,
        target: &mut NtfsFilesystem<RT>,
        dirs: (u64, u64),
        k: &FileEntry,
    ) -> Result<(), FilesystemError>
    where
        RS: Read + Seek + Send,
        RT: Read + Write + Seek + Send,
    {
        let src = self.read(source, k.location)?;
        let here = || src.links.iter().filter(|l| l.parent == dirs.0);
        let Some(link) = here().find(|l| l.space != 2 && l.name == k.name) else {
            return Err(FilesystemError::Parse(format!(
                "{}: its record does not have this name",
                k.path
            )));
        };
        // Only a Win32 name has an 8.3 one beside it.
        let alias = here().find(|l| l.space == 2 && link.space == 1);

        if let Some(&rec) = self.linked.get(&k.location) {
            match target.add_link(rec, dirs.1, link.value.clone()) {
                Ok(()) => {
                    self.done.files += 1;
                    self.alias(target, (rec, dirs.1), k, alias)?;
                    return Ok(());
                }
                Err(FilesystemError::DiskFull(_)) => self.note(format!(
                    "{}: copied as a file of its own; a record holds no more hard links",
                    k.path
                )),
                Err(e) => return Err(e),
            }
        }
        let mount = matches!(src.reparse, Some(SYMLINK | MOUNT_POINT));
        if mount {
            let left = match k.is_directory() {
                true => "an empty folder is in its place",
                false => "left out",
            };
            self.note(format!(
                "{}: a link or mount point, which a copy does not keep; {left}",
                k.path
            ));
            if !k.is_directory() {
                return Ok(());
            }
        }
        let details = self.details(&src, link.space);
        let rec = if k.is_directory() {
            self.done.folders += 1;
            target.create_directory_with(dirs.1, &k.name, &details, INDEX_ROOM)?
        } else {
            self.done.files += 1;
            self.done.bytes += k.size;
            disk_core::stream_pipe::with_file_reader(source, k, |r| {
                target.create_file_with(dirs.1, &k.name, r, k.size, &details)
            })?
        };
        self.alias(target, (rec, dirs.1), k, alias)?;
        for s in &src.streams {
            match copy_stream(source, target, rec, s) {
                Err(FilesystemError::DiskFull(why)) => self.note(format!(
                    "{}: its stream '{}' was left out ({why})",
                    k.path, s.name
                )),
                other => other?,
            }
        }
        if !k.is_directory() && src.links.iter().filter(|l| l.space != 2).count() > 1 {
            self.linked.insert(k.location, rec);
        }
        if self.last_log.elapsed().as_secs() >= 2 {
            self.last_log = std::time::Instant::now();
            (self.log)(&format!(
                "Copied {} files in {} folders, {} MiB",
                self.done.files,
                self.done.folders,
                self.done.bytes >> 20
            ));
        }
        if k.is_directory() && !mount {
            self.directory(source, target, (k.location, rec), &k.path)?;
        }
        Ok(())
    }
}

/// `e`, saying which file it happened on.
fn naming(e: FilesystemError, path: &str) -> FilesystemError {
    use FilesystemError::*;
    let add = |why: String| match why.starts_with('/') {
        true => why,
        false => format!("{path}: {why}"),
    };
    match e {
        DiskFull(why) => DiskFull(add(why)),
        InvalidData(why) => InvalidData(add(why)),
        Parse(why) => Parse(add(why)),
        Unsupported(why) => Unsupported(add(why)),
        other => other,
    }
}

/// The `$Secure` id in a `$STANDARD_INFORMATION`; 0 when it has none.
fn security_id(info: &[u8]) -> u32 {
    info.get(0x34..0x38)
        .map_or(0, |b| u32::from_le_bytes(b.try_into().unwrap()))
}

/// Copy one named stream, a large one through a temporary file.
fn copy_stream<RS, RT>(
    source: &mut NtfsFilesystem<RS>,
    target: &mut NtfsFilesystem<RT>,
    rec: u64,
    stream: &MftAttribute,
) -> Result<(), FilesystemError>
where
    RS: Read + Seek + Send,
    RT: Read + Write + Seek + Send,
{
    let size = stream.real_size;
    if size <= 1 << 20 {
        let data = source.read_attribute_data(stream, None)?;
        return target.add_stream(rec, &stream.name, &mut Cursor::new(data), size);
    }
    let mut file = tempfile::tempfile()?;
    source.write_attribute_data_to(stream, &mut file, size)?;
    file.seek(SeekFrom::Start(0))?;
    target.add_stream(rec, &stream.name, &mut file, size)
}

impl<R: Read + Write + Seek + Send> NtfsFilesystem<R> {
    /// A non-resident attribute holding `data` in clusters of its own.
    fn outside_attribute(
        &mut self,
        kind: u32,
        name: &str,
        data: &[u8],
    ) -> Result<Vec<u8>, FilesystemError> {
        let clusters = (data.len() as u64).div_ceil(self.cluster_size).max(1);
        let runs = self.allocate_volume_clusters(clusters as u32)?;
        self.write_data_to_runs(&Self::runs_to_data_runs(&runs), data)?;
        let allocated = clusters * self.cluster_size;
        let size = data.len() as u64;
        Ok(build_named_nonresident_attr(
            kind, name, &runs, allocated, size,
        ))
    }

    /// Give file `rec` another name: `value` is a `$FILE_NAME`, put in directory `parent`.
    fn add_link(
        &mut self,
        rec: u64,
        parent: u64,
        mut value: Vec<u8>,
    ) -> Result<(), FilesystemError> {
        let mut record = self.read_mft_record(rec)?;
        let reference = self.file_reference(parent);
        value[..8].copy_from_slice(&reference.to_le_bytes());
        // Dates, sizes and attributes as the file has them here: it may have been compressed.
        if let Some((at, _)) = find_attr_pos(&record, ATTR_FILE_NAME, true) {
            let own = value_at(&record, at);
            value[8..64].copy_from_slice(&record[own + 8..own + 64]);
        }
        add_attribute(&mut record, build_resident_attr(ATTR_FILE_NAME, &value))?;
        let links = file_name_attrs(&record).len() as u16;
        record[0x12..0x14].copy_from_slice(&links.to_le_bytes());
        let seq = u16::from_le_bytes([record[0x10], record[0x11]]);
        self.insert_index_entry(parent, &build_index_entry(rec, seq, &value))?;
        self.write_mft_record(rec, &mut record)
    }

    /// Mark the Win32 name of `rec` as one that has no 8.3 name beside it.
    fn unpair_name(&mut self, rec: u64, parent: u64, name: &str) -> Result<(), FilesystemError> {
        const POSIX: u8 = 0;
        let mut record = self.read_mft_record(rec)?;
        let Some((at, _)) = find_attr_pos(&record, ATTR_FILE_NAME, true) else {
            return Ok(());
        };
        let start = value_at(&record, at);
        record[start + 65] = POSIX;
        let end = start + 66 + 2 * record[start + 64] as usize;
        let seq = u16::from_le_bytes([record[0x10], record[0x11]]);
        let entry = build_index_entry(rec, seq, &record[start..end]);
        self.remove_index_entry(parent, name)?;
        self.insert_index_entry(parent, &entry)?;
        self.write_mft_record(rec, &mut record)
    }

    /// Add a named stream to file `rec`.
    fn add_stream(
        &mut self,
        rec: u64,
        name: &str,
        data: &mut dyn Read,
        len: u64,
    ) -> Result<(), FilesystemError> {
        let mut record = self.read_mft_record(rec)?;
        // A folder keeps the room its index needs to move into blocks.
        let folder = find_attr_pos(&record, ATTR_INDEX_ROOT, true).is_some();
        let kept = if folder { INDEX_ROOM } else { 0 };
        let room = record
            .len()
            .saturating_sub(record_used_size(&record) + kept);
        let header = 0x20 + 2 * name.encode_utf16().count() as u64;
        // Half the room at most, for the streams after it.
        if header + len <= room as u64 / 2 {
            let mut bytes = vec![0u8; len as usize];
            data.read_exact(&mut bytes)?;
            let attr = build_named_resident_attr(ATTR_DATA, name, &bytes);
            add_attribute(&mut record, attr)?;
            return self.write_mft_record(rec, &mut record);
        }
        let clusters = len.div_ceil(self.cluster_size);
        let runs = self.allocate_volume_clusters(clusters as u32)?;
        let allocated = clusters * self.cluster_size;
        let attr = match len {
            0 => build_named_resident_attr(ATTR_DATA, name, &[]),
            _ => build_named_nonresident_attr(ATTR_DATA, name, &runs, allocated, len),
        };
        if attr.len() > room {
            self.free_volume_clusters(&runs)?;
            return Err(FilesystemError::DiskFull(
                "the file's record has no room for it".into(),
            ));
        }
        add_attribute(&mut record, attr)?;
        self.stream_into_runs(&runs, data, len)?;
        self.write_mft_record(rec, &mut record)
    }
}

/// An attribute of `$Secure`: type, name, resident, value.
type Part = (u32, String, bool, Vec<u8>);

/// Make `$Secure`'s attributes fit `room` bytes of one record. Windows spreads them over several;
/// here an index's root hands its entries down to a block of their own, the largest root first.
fn fit_secure(parts: &mut Vec<Part>, room: usize, cluster: u64) -> Result<(), FilesystemError> {
    const ROOT_HEAD: usize = 32;
    let size = |parts: &[Part]| -> usize {
        let one = |p: &Part| {
            let name = 2 * p.1.encode_utf16().count();
            0x18 + ((name + 7) & !7) + if p.2 { (p.3.len() + 7) & !7 } else { 0x40 }
        };
        parts.iter().map(one).sum()
    };
    while size(parts) > room {
        let root = (0..parts.len())
            .filter(|&i| parts[i].0 == ATTR_INDEX_ROOT && parts[i].3.len() > ROOT_HEAD + 24)
            .max_by_key(|&i| parts[i].3.len());
        let Some(root) = root else {
            return Ok(()); // add_attribute says so if it truly does not fit.
        };
        let name = parts[root].1.clone();
        let value = parts[root].3.clone();
        let block_size = u32::from_le_bytes(value[8..12].try_into().unwrap());
        let mut take = |kind: u32| {
            let at = parts.iter().position(|p| p.0 == kind && p.1 == name);
            at.map_or(Vec::new(), |i| parts.remove(i).3)
        };
        let (mut blocks, mut used) = (take(ATTR_INDEX_ALLOCATION), take(ATTR_BITMAP));
        let index = blocks.len() / block_size as usize;
        let vcn = index as u64 * idx_vcn_units_per_block(block_size, cluster);
        let (body, end) = split_end_sentinel(&value[ROOT_HEAD..])?;
        let mut block = build_indx_block(block_size, vcn, &body, &end)?;
        prepare_fixup(&mut block);
        blocks.extend(block);
        used.resize(used.len().max((index / 64 + 1) * 8), 0);
        used[index / 8] |= 1u8 << (index % 8);

        let pointer = internal_end_sentinel(vcn);
        let mut small = value[..ROOT_HEAD].to_vec();
        let filled = (ROOT_HEAD - 16 + pointer.len()) as u32;
        small[20..24].copy_from_slice(&filled.to_le_bytes());
        small[24..28].copy_from_slice(&filled.to_le_bytes());
        small[28] |= 1; // Large: the entries are in blocks.
        small.extend(pointer);
        let of = |p: &Part| p.0 == ATTR_INDEX_ROOT && p.1 == name;
        if let Some(p) = parts.iter_mut().find(|p| of(p)) {
            p.3 = small;
        }
        parts.push((ATTR_INDEX_ALLOCATION, name.clone(), false, blocks));
        parts.push((ATTR_BITMAP, name, true, used));
    }
    Ok(())
}

/// Copy `$Secure` whole, so every file's security id means on the target what it did. Its record
/// gives it `most` bytes at most.
fn copy_secure<RS, RT>(
    source: &mut NtfsFilesystem<RS>,
    target: &mut NtfsFilesystem<RT>,
    most: usize,
) -> Result<(), FilesystemError>
where
    RS: Read + Seek + Send,
    RT: Read + Write + Seek + Send,
{
    let mut records = vec![SECURE_RECORD];
    records.extend(source.extension_records(SECURE_RECORD)?.unwrap_or_default());
    let mut theirs: Vec<MftAttribute> = Vec::new();
    for n in records {
        let record = source.read_mft_record(n)?;
        for a in parse_mft_attributes(&record, source.mft_record_size) {
            let seen = |t: &MftAttribute| t.attr_type == a.attr_type && t.name == a.name;
            if a.name.is_empty() || theirs.iter().any(seen) {
                continue;
            }
            let whole = source.collect_listed_attribute(SECURE_RECORD, a.attr_type, &a.name)?;
            theirs.push(whole.unwrap_or(a));
        }
    }

    let mut record = target.read_mft_record(SECURE_RECORD)?;
    let freed = clusters_of(&record, target.mft_record_size, |a| !a.name.is_empty());
    let mut at = u16::from_le_bytes([record[0x14], record[0x15]]) as usize;
    while record[at..at + 4] != ATTR_END.to_le_bytes() {
        if record[at + 9] != 0 {
            remove_attr_at(&mut record, at)?;
        } else {
            at += u32::from_le_bytes(record[at + 4..at + 8].try_into().unwrap()) as usize;
        }
    }
    let mut parts = Vec::new();
    for a in theirs {
        let data = source.read_attribute_data(&a, None)?;
        parts.push((a.attr_type, a.name, a.resident, data));
    }
    let room = record.len() - record_used_size(&record);
    fit_secure(&mut parts, room.min(most), target.cluster_size)?;
    for (kind, name, resident, data) in parts {
        let attr = match resident {
            true => build_named_resident_attr(kind, &name, &data),
            false => target.outside_attribute(kind, &name, &data)?,
        };
        add_attribute(&mut record, attr)?;
    }
    target.write_mft_record(SECURE_RECORD, &mut record)?;
    target.free_volume_clusters(&freed)
}

/// Every descriptor in `$Secure:$SDS`, by security id.
fn secure_descriptors<R: Read + Seek + Send>(
    fs: &mut NtfsFilesystem<R>,
) -> Result<HashMap<u32, Vec<u8>>, FilesystemError> {
    const CHUNK: usize = 256 * 1024;
    let mut out = HashMap::new();
    let record = fs.read_mft_record(SECURE_RECORD)?;
    let here = parse_mft_attributes(&record, fs.mft_record_size)
        .into_iter()
        .find(|a| a.attr_type == ATTR_DATA && a.name == "$SDS");
    let joined = fs.collect_listed_attribute(SECURE_RECORD, ATTR_DATA, "$SDS")?;
    let Some(sds) = joined.or(here) else {
        return Ok(out);
    };
    let data = fs.read_attribute_data(&sds, None)?;
    // Each 256 KiB of entries is followed by its copy.
    for part in data.chunks(CHUNK).step_by(2) {
        let mut at = 0;
        while let Some(head) = part.get(at..at + 20) {
            let id = u32::from_le_bytes(head[4..8].try_into().unwrap());
            let len = u32::from_le_bytes(head[16..20].try_into().unwrap()) as usize;
            let Some(entry) = part.get(at..at + len).filter(|_| len >= 20) else {
                break;
            };
            if id != 0 {
                out.insert(id, entry[20..].to_vec());
            }
            at = (at + len + 15) & !15;
        }
    }
    Ok(out)
}

/// A descriptor as NT 4.0 writes them: without the inheritance marks Windows 2000 added, and
/// without an audit list in which NT 4.0 would meet entry types it does not know.
fn descriptor_for_nt4(mut sd: Vec<u8>) -> Vec<u8> {
    const SACL_PRESENT: u16 = 0x0010;
    const INHERITED_ACE: u8 = 0x10;
    if sd.len() < 20 {
        return sd;
    }
    let mut control = u16::from_le_bytes([sd[2], sd[3]]) & !0x3F00;
    for (at, audit) in [(12, true), (16, false)] {
        let acl = u32::from_le_bytes(sd[at..at + 4].try_into().unwrap()) as usize;
        if acl == 0 || acl + 8 > sd.len() {
            continue;
        }
        let count = u16::from_le_bytes([sd[acl + 4], sd[acl + 5]]);
        let mut ace = acl + 8;
        let mut known = true;
        for _ in 0..count {
            let Some(head) = sd.get_mut(ace..ace + 4) else {
                break;
            };
            known &= head[0] <= 3;
            head[1] &= !INHERITED_ACE;
            ace += (u16::from_le_bytes([head[2], head[3]]) as usize).max(4);
        }
        if audit && !known {
            control &= !SACL_PRESENT;
            sd[at..at + 4].fill(0);
        }
    }
    sd[2..4].copy_from_slice(&control.to_le_bytes());
    sd
}

/// The boot code, the disk geometry it uses and the volume's serial number; the rest of the boot
/// sector describes the target and stays.
fn copy_boot_code<RS, RT>(
    source: &mut NtfsFilesystem<RS>,
    target: &mut NtfsFilesystem<RT>,
) -> Result<(), FilesystemError>
where
    RS: Read + Seek + Send,
    RT: Read + Write + Seek + Send,
{
    const BOOT_BYTES: usize = 8192;
    let theirs = source.fsck_read_raw(source.partition_offset, BOOT_BYTES)?;
    let mut ours = target.fsck_read_raw(target.partition_offset, BOOT_BYTES)?;
    for part in [0..3, 0x18..0x20, 0x48..0x50, 0x54..BOOT_BYTES] {
        ours[part.clone()].copy_from_slice(&theirs[part]);
    }
    target.fsck_write_raw(target.partition_offset, &ours)?;
    let backup = target.fsck_backup_boot_offset()?;
    let sector = target.bytes_per_sector as usize;
    target.fsck_write_raw(backup, &ours[..sector])
}

#[cfg(test)]
mod tests {
    use super::*;
    use crate::ntfs_clone::stream_rebuilt_ntfs;
    use crate::ntfs_format::{create_ntfs_version, NtfsFormatParams, NtfsGeometry};
    use NtfsVersion::*;

    type Image = Cursor<Vec<u8>>;
    /// Not a multiple of 64 clusters, which hid a short `$Bitmap` from every round size.
    const SIZE: u64 = (24 << 20) - 35 * 4096;

    fn blank(version: NtfsVersion) -> NtfsFilesystem<Image> {
        let mut cur = Cursor::new(Vec::new());
        let params = NtfsFormatParams {
            total_size: SIZE,
            geometry: NtfsGeometry::with_cluster_size(4096, 512).unwrap(),
            mft_records_hint: 128,
            label: Some("CONV".into()),
        };
        create_ntfs_version(&mut cur, &params, version).unwrap();
        NtfsFilesystem::open(cur, 0).unwrap()
    }

    fn put(fs: &mut NtfsFilesystem<Image>, dir: u64, name: &str, body: &[u8], d: &Details) -> u64 {
        fs.create_file_with(dir, name, &mut &body[..], body.len() as u64, d)
            .unwrap_or_else(|e| panic!("{name}: {e}"))
    }

    fn clean(fs: &mut NtfsFilesystem<Image>, what: &str) {
        EditableFilesystem::sync_metadata(fs).unwrap();
        let r = crate::ntfs_fsck::fsck_ntfs(fs).unwrap();
        assert!(r.errors.is_empty(), "{what}: {:?}", r.errors);
        assert!(r.warnings.is_empty(), "{what}: {:?}", r.warnings);
    }

    /// Every path with its data, sorted.
    fn contents(fs: &mut NtfsFilesystem<Image>) -> Vec<(String, Vec<u8>)> {
        let mut out = Vec::new();
        let mut dirs = vec![fs.root().unwrap()];
        while let Some(d) = dirs.pop() {
            for e in fs.list_directory(&d).unwrap() {
                if e.is_directory() {
                    out.push((e.path.clone(), Vec::new()));
                    dirs.push(e);
                } else {
                    let data = fs.read_file(&e, usize::MAX).unwrap();
                    out.push((e.path.clone(), data));
                }
            }
        }
        out.sort();
        out
    }

    /// Characters the two tables fold differently.
    fn differing(a: NtfsVersion, b: NtfsVersion) -> Vec<char> {
        let (a, b) = (
            utf16_units(&a.upcase_table()),
            utf16_units(&b.upcase_table()),
        );
        (0..a.len())
            .filter(|&i| a[i] != b[i])
            .filter_map(|i| char::from_u32(i as u32))
            .collect()
    }

    #[test]
    fn three_x_versions_convert_in_place() {
        let d = Details::stamped(0x01D0_0000_0000_0000);
        let mut fs = blank(V3_1);
        let odd = differing(V3_1, V3_0);
        assert!(!odd.is_empty());
        let many = fs
            .create_directory_with(MFT_RECORD_ROOT, "many", &d, 152)
            .unwrap();
        for (i, c) in odd.iter().step_by(odd.len() / 300 + 1).enumerate() {
            put(&mut fs, many, &format!("{c}{i:04}"), &[i as u8; 900], &d);
            put(&mut fs, many, &format!("plain{i:04}"), b"x", &d);
        }
        clean(&mut fs, "before");
        let before = contents(&mut fs);
        let mut resorted = 0;
        for to in [V3_1Xp, V3_0, V3_1, V3_0, V3_1] {
            let done = convert_in_place(&mut fs, to, &mut |_| {}).unwrap();
            resorted += done.resorted;
            assert_eq!(version_of(&mut fs), Some(to));
            clean(&mut fs, to.label());
            assert_eq!(contents(&mut fs), before, "{}", to.label());
            // Reopened, so from the disk and not from what is in memory.
            fs = NtfsFilesystem::open(fs.into_reader(), 0).unwrap();
            assert_eq!(fs.ntfs_version(), to.major_minor());
            let name = format!("after {}", to.label());
            let rec = put(&mut fs, many, &name, b"new", &d);
            clean(&mut fs, "written after");
            let parent = fs.root().unwrap();
            let dir = fs.list_directory(&parent).unwrap();
            let dir = dir.iter().find(|e| e.name == "many").unwrap().clone();
            let e = fs.list_directory(&dir).unwrap();
            let e = e.iter().find(|e| e.location == rec).unwrap().clone();
            fs.delete_entry(&dir, &e).unwrap();
        }
        assert!(resorted > 0, "no folder changed order");
    }

    #[test]
    fn names_the_new_table_joins_refuse_before_writing() {
        let d = Details::stamped(0);
        let (from, to) = (V3_0, V3_1);
        let (a, b) = (
            utf16_units(&from.upcase_table()),
            utf16_units(&to.upcase_table()),
        );
        let c = (0..a.len()).find(|&i| a[i] as usize == i && b[i] as usize != i);
        let c = c.expect("a letter only the newer table folds");
        let mut fs = blank(from);
        let name = |u: u16| String::from_utf16(&[u]).unwrap();
        put(&mut fs, MFT_RECORD_ROOT, &name(c as u16), b"1", &d);
        put(&mut fs, MFT_RECORD_ROOT, &name(b[c]), b"2", &d);
        EditableFilesystem::sync_metadata(&mut fs).unwrap();
        let before = fs.into_reader().into_inner();
        let mut fs = NtfsFilesystem::open(Cursor::new(before.clone()), 0).unwrap();
        let e = convert_in_place(&mut fs, to, &mut |_| {}).unwrap_err();
        assert!(e.to_string().contains("same name"), "{e}");
        assert!(fs.into_reader().into_inner() == before, "it wrote first");
    }

    #[test]
    fn version_1_2_converts_by_copying_both_ways() {
        let times = [
            0x01D0_0000_0000_1111,
            0x01D1_0000_0000_2222,
            0x01D2_0000_0000_3333,
            0x01D3_0000_0000_4444,
        ];
        let mut d = Details::stamped(0);
        d.times = times;
        d.dos = Some(0x23);
        d.data_outside = true;
        let mut fs = blank(V3_1);
        let dir = fs
            .create_directory_with(MFT_RECORD_ROOT, "$Recycle.Bin", &d, 152)
            .unwrap();
        let small = put(&mut fs, MFT_RECORD_ROOT, "small.txt", b"hello", &d);
        fs.add_stream(small, "Zone.Identifier", &mut &b"[Zone]"[..], 6)
            .unwrap();
        let large = vec![7u8; 50_000];
        fs.add_stream(small, "large", &mut &large[..], 50_000)
            .unwrap();
        // A folder with a stream of its own, as Services for Macintosh leaves them, and more names
        // than its record holds.
        let mac = fs
            .create_directory_with(dir, "from a Mac", &d, INDEX_ROOM + 120)
            .unwrap();
        fs.add_stream(mac, "AFP_AfpInfo", &mut &[3u8; 60][..], 60)
            .unwrap();
        for i in 0..40 {
            put(&mut fs, mac, &format!("one of many files {i:03}"), b"m", &d);
        }
        put(&mut fs, dir, "big.bin", &vec![9u8; 300_000], &d);
        let record = fs.read_mft_record(small).unwrap();
        let names = parse_mft_attributes(&record, fs.mft_record_size);
        let name = names.into_iter().find(|a| a.attr_type == ATTR_FILE_NAME);
        let mut value = name.unwrap().value;
        value.truncate(66);
        let units: Vec<u8> = "linked.txt"
            .encode_utf16()
            .flat_map(u16::to_le_bytes)
            .collect();
        value[64] = 10;
        value.extend(units);
        fs.add_link(small, dir, value).unwrap();
        // The longest name with an 8.3 one beside it: the descriptor has to make way.
        let long = "n".repeat(255);
        d.namespace = Some(1);
        d.beside = 120;
        let rec = put(&mut fs, dir, &long, b"long", &d);
        let mut value = vec![0u8; 66];
        value[64..66].copy_from_slice(&[8, 2]);
        value.extend("NNNNNN~1".encode_utf16().flat_map(u16::to_le_bytes));
        fs.add_link(rec, dir, value).unwrap();
        clean(&mut fs, "source");
        let before = contents(&mut fs);

        for to in [V1_2, V3_1, V1_2, V3_0] {
            let mut out = Cursor::new(Vec::new());
            let r = stream_rebuilt_ntfs(&mut fs, to, SIZE, &mut out, &mut |_| {}, &mut |_| {});
            let r = r.unwrap();
            assert!(r.warnings.is_empty(), "{:?}", r.warnings);
            fs = NtfsFilesystem::open(out, 0).unwrap();
            assert_eq!(version_of(&mut fs), Some(to));
            clean(&mut fs, to.label());
            assert_eq!(contents(&mut fs), before, "{}", to.label());
            let root = fs.root().unwrap();
            let list = fs.list_directory(&root).unwrap();
            let e = list.iter().find(|e| e.name == "small.txt").unwrap();
            let sub = list.iter().find(|e| e.name == "$Recycle.Bin").unwrap();
            let there = fs.list_directory(sub).unwrap();
            let twin = there.iter().find(|e| e.name == "linked.txt").unwrap();
            assert_eq!(twin.location, e.location, "one file, two names");
            let rec = e.location;
            let copier = Copier {
                done: Converted::default(),
                descriptors: None,
                to_nt4: false,
                linked: HashMap::new(),
                log: &mut |_| {},
                last_log: std::time::Instant::now(),
            };
            let src = copier.read(&mut fs, rec).unwrap();
            let got = copier.details(&src, 1);
            assert_eq!(got.times, times);
            assert_eq!(got.dos, Some(0x23));
            assert!(got.descriptor.is_some() || got.security_id.is_some());
            assert_eq!(src.streams.len(), 2);
            for s in &src.streams {
                let data = fs.read_attribute_data(s, None).unwrap();
                match s.name.as_str() {
                    "large" => assert_eq!(data, large),
                    _ => assert_eq!(data, b"[Zone]"),
                }
            }
        }
    }

    /// Windows 2000's own system disk has a `$Secure` in four records, more than one can hold.
    #[test]
    fn a_secure_too_big_for_its_record_moves_its_indexes_out() {
        let mut from = blank(V3_0);
        for most in [usize::MAX, 400, 0] {
            let mut to = blank(V3_0);
            copy_secure(&mut from, &mut to, most).unwrap();
            let d = Details::stamped(0x01D0_0000_0000_0000);
            put(&mut to, MFT_RECORD_ROOT, "a.txt", b"a", &d);
            clean(&mut to, &format!("{most}"));
            let record = to.read_mft_record(SECURE_RECORD).unwrap();
            let attrs = parse_mft_attributes(&record, to.mft_record_size);
            let out = attrs
                .iter()
                .filter(|a| a.attr_type == ATTR_INDEX_ALLOCATION);
            assert_eq!(out.count() > 0, most < usize::MAX);
            assert_eq!(
                secure_descriptors(&mut to).unwrap(),
                secure_descriptors(&mut from).unwrap()
            );
        }
    }

    #[test]
    fn nt4_descriptors_lose_only_what_nt4_lacks() {
        // Self-relative: a SACL with a label entry, and a DACL with one inherited entry.
        let mut sd = vec![1, 0, 0x14, 0x8C];
        sd.extend([0u8; 8]);
        sd.extend(20u32.to_le_bytes());
        sd.extend(48u32.to_le_bytes());
        for (kind, flags) in [(0x11u8, 0u8), (0, 0x13)] {
            sd.extend([2, 0, 28, 0, 1, 0, 0, 0]);
            sd.extend([kind, flags, 20, 0, 1, 0, 0, 0]);
            sd.extend([1, 1, 0, 0, 0, 0, 0, 1, 0, 0, 0, 0]);
        }
        let out = descriptor_for_nt4(sd.clone());
        assert_eq!(out.len(), sd.len());
        let control = u16::from_le_bytes([out[2], out[3]]);
        assert_eq!(control, 0x8004, "self-relative with a DACL");
        assert_eq!(out[12..16], [0; 4], "the label list is dropped");
        assert_eq!(out[48 + 9], 0x03, "inherited mark only");
    }
}
