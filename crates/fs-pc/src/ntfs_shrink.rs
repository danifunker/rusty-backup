//! Shrink an NTFS volume in place by moving every cluster past the new end into free space
//! below it, as `ntfsresize` does.
//!
//! Every in-use MFT record (base and extension alike) is read, and each non-resident attribute
//! whose runs reach past the new end gets those clusters a new home below it: the tightest free
//! extent that holds a run whole, or the largest ones in turn when none does. Its mapping pairs
//! are re-encoded in place (sparse runs, and NT 4.0's LCN -1 runs, kept as they were) and the
//! attribute grows or shrinks inside its record. `$BadClus:$Bad` is not moved: it is sized to the
//! volume and rewritten by the caller. A volume whose `$MFT` data reaches past the new end, or
//! whose log still needs replaying, is refused.
//!
//! Everything is planned before the first write. The writes then copy the data into what was
//! free space, write the changed records, refresh `$MFTMirr` at its (possibly new) home, write
//! the volume bitmap through `$Bitmap`'s (possibly new) runs, and point the boot sector at the
//! mirror. See docs/ntfs_shrink.md.

use std::collections::HashMap;

use super::*;
use crate::ntfs_fsck::{logfile_state, LogState};

/// One run copied out of the space that goes, in clusters.
struct Move {
    from: u64,
    to: u64,
    len: u64,
}

/// Free extents below the new end, tightest fit first.
struct FreeSpace {
    extents: Vec<(u64, u64)>,
}

impl FreeSpace {
    fn new(bitmap: &[u8], limit: u64) -> Self {
        let used = |c: u64| bitmap[(c / 8) as usize] & (1 << (c % 8)) != 0;
        let mut extents = Vec::new();
        let mut c = 0;
        while c < limit {
            if used(c) {
                c += 1;
                continue;
            }
            let start = c;
            while c < limit && !used(c) {
                c += 1;
            }
            extents.push((start, c - start));
        }
        FreeSpace { extents }
    }

    /// `want` clusters, as few pieces as the free space allows: `(lcn, length)` in order.
    fn take(&mut self, mut want: u64) -> Option<Vec<(u64, u64)>> {
        let mut out = Vec::new();
        while want > 0 {
            let best = (0..self.extents.len())
                .filter(|&i| self.extents[i].1 >= want)
                .min_by_key(|&i| self.extents[i].1)
                .or_else(|| (0..self.extents.len()).max_by_key(|&i| self.extents[i].1))?;
            let (start, len) = self.extents[best];
            if len == 0 {
                return None;
            }
            let n = len.min(want);
            out.push((start, n));
            if n == len {
                self.extents.swap_remove(best);
            } else {
                self.extents[best] = (start + n, len - n);
            }
            want -= n;
        }
        Some(out)
    }
}

/// Re-encode a run list, keeping each run's form: sparse runs without an LCN field, every
/// other LCN (NT 4.0's -1 included) as a signed delta from the previous one.
pub(super) fn encode_runs(runs: &[DataRun]) -> Vec<u8> {
    let signed_len = |v: i64| {
        (1..=8)
            .find(|&n| {
                let shift = 8 * n - 1;
                n == 8 || (-(1i64 << shift)..(1i64 << shift)).contains(&v)
            })
            .unwrap_or(8)
    };
    let mut out = Vec::new();
    let mut prev = 0i64;
    for r in runs {
        // Lengths are signed on disk too: a high bit set reads as negative, so it gets a byte more.
        let len_bytes = (1..=8)
            .find(|&n| n == 8 || r.length < 1u64 << (8 * n - 1))
            .unwrap_or(8);
        if r.sparse {
            out.push(len_bytes as u8);
            out.extend_from_slice(&r.length.to_le_bytes()[..len_bytes]);
            continue;
        }
        let delta = r.cluster_offset - prev;
        let off_bytes = signed_len(delta);
        out.push(((off_bytes as u8) << 4) | len_bytes as u8);
        out.extend_from_slice(&r.length.to_le_bytes()[..len_bytes]);
        out.extend_from_slice(&delta.to_le_bytes()[..off_bytes]);
        prev = r.cluster_offset;
    }
    out.push(0);
    out
}

/// Each attribute in `record` as `(offset, type, name, non-resident)`.
fn attributes(record: &[u8]) -> Vec<(usize, u32, String, bool)> {
    let mut out = Vec::new();
    let mut pos = u16::from_le_bytes([record[0x14], record[0x15]]) as usize;
    while pos + 16 <= record.len() {
        let t = u32::from_le_bytes(record[pos..pos + 4].try_into().unwrap());
        let len = u32::from_le_bytes(record[pos + 4..pos + 8].try_into().unwrap()) as usize;
        if t == ATTR_END || t == 0 || len < 16 || pos + len > record.len() {
            break;
        }
        let nlen = record[pos + 9] as usize;
        let noff = u16::from_le_bytes([record[pos + 10], record[pos + 11]]) as usize;
        let name = record
            .get(pos + noff..pos + noff + nlen * 2)
            .map(|b| {
                let units: Vec<u16> = b
                    .chunks_exact(2)
                    .map(|c| u16::from_le_bytes([c[0], c[1]]))
                    .collect();
                String::from_utf16_lossy(&units)
            })
            .unwrap_or_default();
        out.push((pos, t, name, record[pos + 8] != 0));
        pos += len;
    }
    out
}

/// The runs of the non-resident attribute at `pos`.
fn runs_at(record: &[u8], pos: usize) -> Vec<DataRun> {
    let len = u32::from_le_bytes(record[pos + 4..pos + 8].try_into().unwrap()) as usize;
    let mp = u16::from_le_bytes([record[pos + 0x20], record[pos + 0x21]]) as usize;
    decode_data_runs(&record[pos + mp..pos + len])
}

/// The non-resident attribute at `pos` with `runs` as its mapping pairs.
fn with_runs(record: &[u8], pos: usize, runs: &[DataRun]) -> Vec<u8> {
    let mp = u16::from_le_bytes([record[pos + 0x20], record[pos + 0x21]]) as usize;
    let mut attr = record[pos..pos + mp].to_vec();
    attr.extend_from_slice(&encode_runs(runs));
    attr.resize(attr.len().next_multiple_of(8), 0);
    let len = attr.len() as u32;
    attr[4..8].copy_from_slice(&len.to_le_bytes());
    attr
}

/// Adjacent runs that continue each other become one.
fn merge(runs: Vec<DataRun>) -> Vec<DataRun> {
    let mut out: Vec<DataRun> = Vec::new();
    for r in runs {
        if let Some(last) = out.last_mut() {
            let joins = match (last.sparse, r.sparse) {
                (true, true) => true,
                (false, false) => {
                    last.cluster_offset >= 0
                        && r.cluster_offset == last.cluster_offset + last.length as i64
                }
                _ => false,
            };
            if joins {
                last.length += r.length;
                continue;
            }
        }
        out.push(r);
    }
    out
}

/// A shrink cannot run on a volume Windows has not settled; why, when it has not.
pub(super) fn unsettled<R: Read + Seek>(fs: &mut NtfsFilesystem<R>) -> Option<&'static str> {
    match fs.fsck_logfile_prefix(crate::ntfs_fsck::LOGFILE_PREFIX) {
        Ok(log) => match logfile_state(&log).0 {
            LogState::Clean | LogState::Empty => None,
            LogState::NotClean => Some(
                "its $LogFile still has transactions to replay: start Windows and shut it down \
                 cleanly first",
            ),
            LogState::Unreadable => Some("its $LogFile cannot be read"),
        },
        Err(_) => Some("its $LogFile cannot be read"),
    }
}

impl<R: Read + Write + Seek> NtfsFilesystem<R> {
    /// Move every cluster at or past `target` below it; the caller then cuts the volume there.
    pub(super) fn relocate_past(
        &mut self,
        target: u64,
        log_cb: &mut impl FnMut(&str),
    ) -> Result<(), FilesystemError> {
        if let Some(why) = unsettled(self) {
            return Err(FilesystemError::Unsupported(format!(
                "NTFS cannot shrink here: {why}"
            )));
        }
        let cs = self.cluster_size;
        let (mut bitmap, bitmap_runs) = self.read_volume_bitmap()?;
        let mut free = FreeSpace::new(&bitmap, target);
        let in_use = self.read_mft_bitmap()?;
        let count = self.mft_record_count()?;

        // 1. Plan: every attribute's runs past the end get a home below it.
        let mut moves: Vec<Move> = Vec::new();
        let mut changed: HashMap<u64, Vec<u8>> = HashMap::new();
        for n in 0..count {
            if in_use
                .get((n / 8) as usize)
                .map_or(true, |b| b & (1 << (n % 8)) == 0)
            {
                continue;
            }
            let Ok(mut record) = self.read_mft_record(n) else {
                continue;
            };
            if u16::from_le_bytes([record[0x16], record[0x17]]) & 1 == 0 {
                continue;
            }
            let mut dirty = false;
            // Attributes are rewritten back to front, so earlier offsets stay valid.
            for (pos, t, name, nonres) in attributes(&record).into_iter().rev() {
                if !nonres || (n == MFT_RECORD_BADCLUS && t == ATTR_DATA && name == "$Bad") {
                    continue;
                }
                let runs = runs_at(&record, pos);
                let past = |r: &DataRun| {
                    !r.sparse
                        && r.cluster_offset >= 0
                        && r.cluster_offset as u64 + r.length > target
                };
                if !runs.iter().any(past) {
                    continue;
                }
                if n == MFT_RECORD_MFT && t == ATTR_DATA {
                    return Err(FilesystemError::Unsupported(
                        "NTFS cannot shrink here: the $MFT itself reaches past the new end".into(),
                    ));
                }
                let mut new_runs = Vec::new();
                for r in runs {
                    if !past(&r) {
                        new_runs.push(r);
                        continue;
                    }
                    let start = r.cluster_offset as u64;
                    let keep = target.saturating_sub(start).min(r.length);
                    if keep > 0 {
                        new_runs.push(DataRun {
                            cluster_offset: start as i64,
                            length: keep,
                            sparse: false,
                        });
                    }
                    let mut from = start + keep;
                    let pieces = free.take(r.length - keep).ok_or_else(|| {
                        FilesystemError::DiskFull(
                            "NTFS: the space below the new end cannot hold what has to move".into(),
                        )
                    })?;
                    for (to, len) in pieces {
                        moves.push(Move { from, to, len });
                        for c in to..to + len {
                            bitmap[(c / 8) as usize] |= 1 << (c % 8);
                        }
                        new_runs.push(DataRun {
                            cluster_offset: to as i64,
                            length: len,
                            sparse: false,
                        });
                        from += len;
                    }
                }
                let attr = with_runs(&record, pos, &merge(new_runs));
                replace_attr_at(&mut record, pos, &attr).map_err(|_| {
                    FilesystemError::Unsupported(format!(
                        "NTFS cannot shrink here: record {n}'s run list would outgrow the record"
                    ))
                })?;
                dirty = true;
            }
            if dirty {
                changed.insert(n, record);
            }
        }

        // 2. Write: the data, the records, the mirror, the bitmap, the boot sector.
        let moved: u64 = moves.iter().map(|m| m.len).sum();
        log_cb(&format!(
            "NTFS: moving {moved} clusters in {} runs below cluster {target}, {} records rewritten",
            moves.len(),
            changed.len()
        ));
        let chunk = (1u64 << 20).div_ceil(cs).max(1);
        let mut buf = Vec::new();
        for m in &moves {
            let mut done = 0;
            while done < m.len {
                let n = chunk.min(m.len - done);
                buf.resize((n * cs) as usize, 0);
                self.reader
                    .seek(SeekFrom::Start(self.cluster_offset(m.from + done)))?;
                self.reader.read_exact(&mut buf)?;
                self.reader
                    .seek(SeekFrom::Start(self.cluster_offset(m.to + done)))?;
                self.reader.write_all(&buf)?;
                done += n;
            }
        }
        let mut numbers: Vec<u64> = changed.keys().copied().collect();
        numbers.sort_unstable();
        for n in numbers {
            let mut record = changed.remove(&n).unwrap();
            self.write_mft_record(n, &mut record)?;
        }
        self.mft_cache.clear();
        self.refresh_mirror()?;
        let runs = self.read_volume_bitmap()?.1;
        let allocated: u64 = runs.iter().filter(|r| !r.sparse).map(|r| r.length).sum();
        let mut padded = bitmap;
        padded.resize((allocated * cs) as usize, 0xFF);
        let _ = bitmap_runs;
        self.write_volume_bitmap(&padded, &runs)?;
        self.point_boot_sector_at_mirror()?;
        Ok(())
    }

    /// Copy records 0-3 into `$MFTMirr`, wherever its runs now are.
    fn refresh_mirror(&mut self) -> Result<(), FilesystemError> {
        let mirror = self.read_mft_record(MFT_RECORD_MFTMIRR)?;
        let attr = parse_mft_attributes(&mirror, self.mft_record_size)
            .into_iter()
            .find(|a| a.attr_type == ATTR_DATA && !a.resident)
            .ok_or_else(|| FilesystemError::Parse("$MFTMirr has no $DATA runs".into()))?;
        // The mirror holds the records' bytes as they are on disk, update sequence and all.
        let bytes =
            (attr.real_size / self.mft_record_size as u64).min(4) * self.mft_record_size as u64;
        let mut raw = vec![0u8; bytes as usize];
        self.read_mft_bytes(0, &mut raw)?;
        self.write_in_runs(&attr.data_runs, 0, &raw)
    }

    /// The boot sector's `$MFTMirr` cluster, after the mirror may have moved.
    fn point_boot_sector_at_mirror(&mut self) -> Result<(), FilesystemError> {
        let mirror = self.read_mft_record(MFT_RECORD_MFTMIRR)?;
        let lcn = parse_mft_attributes(&mirror, self.mft_record_size)
            .into_iter()
            .find(|a| a.attr_type == ATTR_DATA && !a.resident)
            .and_then(|a| a.data_runs.first().map(|r| r.cluster_offset))
            .filter(|l| *l >= 0)
            .ok_or_else(|| FilesystemError::Parse("$MFTMirr has no first run".into()))?;
        let mut vbr = [0u8; 512];
        self.reader.seek(SeekFrom::Start(self.partition_offset))?;
        self.reader.read_exact(&mut vbr)?;
        vbr[0x38..0x40].copy_from_slice(&(lcn as u64).to_le_bytes());
        self.reader.seek(SeekFrom::Start(self.partition_offset))?;
        self.reader.write_all(&vbr)?;
        self.mft_mirror_cluster = lcn as u64;
        Ok(())
    }

    /// `$BadClus:$Bad` spans the volume: give it `clusters`, keeping its bad clusters and form.
    pub(super) fn resize_bad_clusters(&mut self, clusters: u64) -> Result<(), FilesystemError> {
        let cs = self.cluster_size;
        let mut record = self.read_mft_record(MFT_RECORD_BADCLUS)?;
        let Some((pos, ..)) = attributes(&record)
            .into_iter()
            .find(|(_, t, name, nonres)| *t == ATTR_DATA && name == "$Bad" && *nonres)
        else {
            return Ok(());
        };
        let mut runs = runs_at(&record, pos);
        let hole = |r: &DataRun| r.sparse || r.cluster_offset < 0;
        if runs
            .iter()
            .any(|r| !hole(r) && r.cluster_offset as u64 + r.length > clusters)
        {
            return Err(FilesystemError::Unsupported(
                "NTFS: a cluster marked bad lies past the new end".into(),
            ));
        }
        let mut total: u64 = runs.iter().map(|r| r.length).sum();
        // Trim holes off the end, or extend the last hole, until the stream spans the volume.
        while total > clusters {
            let last = runs.last_mut().filter(|r| hole(r)).ok_or_else(|| {
                FilesystemError::Unsupported("NTFS: $Bad ends in a bad cluster".into())
            })?;
            let cut = (total - clusters).min(last.length);
            last.length -= cut;
            total -= cut;
            if last.length == 0 {
                runs.pop();
            }
        }
        if total < clusters {
            match runs.last_mut().filter(|r| hole(r)) {
                Some(last) => last.length += clusters - total,
                None => runs.push(DataRun {
                    cluster_offset: 0,
                    length: clusters - total,
                    sparse: true,
                }),
            }
        }
        let mut attr = with_runs(&record, pos, &runs);
        let bytes = clusters * cs;
        attr[0x18..0x20].copy_from_slice(&(clusters.saturating_sub(1)).to_le_bytes());
        attr[0x28..0x30].copy_from_slice(&bytes.to_le_bytes());
        attr[0x30..0x38].copy_from_slice(&bytes.to_le_bytes());
        // Windows leaves it 0; a formatter that set it to the volume must not leave it past the end.
        let init = u64::from_le_bytes(attr[0x38..0x40].try_into().unwrap()).min(bytes);
        attr[0x38..0x40].copy_from_slice(&init.to_le_bytes());
        replace_attr_at(&mut record, pos, &attr)?;
        self.write_mft_record(MFT_RECORD_BADCLUS, &mut record)
    }
}

/// The smallest size, in bytes, an NTFS shrink reaches: what is in use with a margin, and never
/// short of the `$MFT`. The partition keeps one more sector, for the backup boot sector.
pub fn ntfs_shrink_floor<R: Read + Seek + Send>(r: R, partition_offset: u64) -> Option<u64> {
    let mut fs = NtfsFilesystem::open(r, partition_offset).ok()?;
    let clusters = fs.total_sectors * fs.bytes_per_sector / fs.cluster_size;
    let bitmap = fs.fsck_read_volume_bitmap().ok()?;
    let used = (0..clusters)
        .filter(|c| {
            bitmap
                .get((c / 8) as usize)
                .is_some_and(|b| b & (1 << (c % 8)) != 0)
        })
        .count() as u64;
    let mft_end = fs
        .mft_data_runs
        .iter()
        .filter(|r| !r.sparse && r.cluster_offset >= 0)
        .map(|r| r.cluster_offset as u64 + r.length)
        .max()
        .unwrap_or(0);
    let floor = (used + used / 50 + (1 << 20) / fs.cluster_size).max(mft_end);
    Some(floor.min(clusters) * fs.cluster_size + fs.bytes_per_sector)
}

#[cfg(test)]
mod tests {
    use super::*;
    use crate::ntfs_format::{create_ntfs_version, NtfsFormatParams, NtfsGeometry, NtfsVersion};
    use disk_core::filesystem::{CreateDirectoryOptions, EditableFilesystem, Filesystem};
    use std::io::Cursor;

    const MIB: u64 = 1024 * 1024;

    fn blank(version: NtfsVersion, size: u64, cluster: u32) -> Vec<u8> {
        let mut cur = Cursor::new(Vec::new());
        let params = NtfsFormatParams {
            total_size: size,
            geometry: NtfsGeometry::with_cluster_size(cluster, 512).unwrap(),
            mft_records_hint: 256,
            label: Some("SHRINK".into()),
        };
        create_ntfs_version(&mut cur, &params, version).unwrap();
        let mut img = cur.into_inner();
        img.resize((size + 512) as usize, 0);
        img
    }

    /// Files and folders put after a big file that then goes, so they sit at the far end.
    fn populate_late(img: &mut Vec<u8>, fill: u64) {
        let mut fs = NtfsFilesystem::open(Cursor::new(&mut *img), 0).unwrap();
        let root = fs.root().unwrap();
        let big = vec![0x11u8; fill as usize];
        let filler = fs
            .create_file(
                &root,
                "filler.bin",
                &mut &big[..],
                fill,
                &Default::default(),
            )
            .unwrap();
        for d in 0..5 {
            let dir = fs
                .create_directory(
                    &root,
                    &format!("dir{d}"),
                    &CreateDirectoryOptions::default(),
                )
                .unwrap();
            for (i, len) in [0usize, 300, 5000, 90_000, 700_000].iter().enumerate() {
                let data: Vec<u8> = (0..*len).map(|b| (b * 31 + i + d) as u8).collect();
                fs.create_file(
                    &dir,
                    &format!("file{i}.dat"),
                    &mut &data[..],
                    *len as u64,
                    &Default::default(),
                )
                .unwrap();
            }
        }
        fs.delete_entry(&root, &filler).unwrap();
        EditableFilesystem::sync_metadata(&mut fs).unwrap();
    }

    fn tree(img: &[u8]) -> Vec<(String, Vec<u8>)> {
        let mut fs = NtfsFilesystem::open(Cursor::new(img.to_vec()), 0).unwrap();
        let mut out = Vec::new();
        let mut todo = vec![fs.root().unwrap()];
        while let Some(d) = todo.pop() {
            for e in fs.list_directory(&d).unwrap() {
                if e.is_directory() {
                    todo.push(e.clone());
                    out.push((e.path.clone(), Vec::new()));
                } else {
                    out.push((e.path.clone(), fs.read_file(&e, usize::MAX).unwrap()));
                }
            }
        }
        out.sort();
        out
    }

    fn assert_clean(img: &[u8], what: &str) {
        let mut fs = NtfsFilesystem::open(Cursor::new(img.to_vec()), 0).unwrap();
        let r = crate::ntfs_fsck::fsck_ntfs(&mut fs).unwrap();
        assert!(r.errors.is_empty(), "{what}: {:?}", r.errors);
    }

    #[test]
    fn a_shrink_moves_what_lies_past_the_new_end_and_stays_clean() {
        for (version, cluster) in [
            (NtfsVersion::V1_2, 512),
            (NtfsVersion::V3_0, 4096),
            (NtfsVersion::V3_1, 4096),
        ] {
            let what = format!("{version:?} {cluster}");
            let mut img = blank(version, 48 * MIB, cluster);
            populate_late(&mut img, 30 * MIB);
            let before = tree(&img);
            let floor = ntfs_shrink_floor(Cursor::new(img.clone()), 0).unwrap();
            assert!(floor < 24 * MIB, "{what}: floor {floor}");
            let new = 20 * MIB;
            assert!(
                resize_ntfs_in_place(&mut Cursor::new(&mut img), 0, new / 512, &mut |_| {})
                    .unwrap_or_else(|e| panic!("{what}: {e}")),
                "{what}"
            );
            img.truncate(new as usize);
            assert_eq!(tree(&img), before, "{what}");
            assert_clean(&img, &what);
            // The shrunk volume grows back and takes data again.
            img.resize((40 * MIB) as usize, 0);
            resize_ntfs_in_place(&mut Cursor::new(&mut img), 0, 40 * MIB / 512, &mut |_| {})
                .unwrap();
            assert_eq!(tree(&img), before, "{what}, regrown");
            assert_clean(&img, &format!("{what}, regrown"));
        }
    }

    #[test]
    fn a_shrink_below_what_is_in_use_is_refused_before_a_write() {
        let mut img = blank(NtfsVersion::V3_1, 48 * MIB, 4096);
        populate_late(&mut img, 30 * MIB);
        let pristine = img.clone();
        let e = resize_ntfs_in_place(&mut Cursor::new(&mut img), 0, 3 * MIB / 512, &mut |_| {})
            .unwrap_err();
        assert!(img == pristine, "refused shrink wrote: {e}");
    }

    #[test]
    fn runs_reencode_as_they_were_read() {
        // NT 4.0's $Bad: one run at LCN -1; a sparse run; then real runs either side.
        for hex in ["13dfaf3fff00", "0320e70f00", "2110400311200521"] {
            let raw: Vec<u8> = (0..hex.len())
                .step_by(2)
                .map(|i| u8::from_str_radix(&hex[i..i + 2], 16).unwrap())
                .collect();
            let key = |runs: Vec<DataRun>| -> Vec<(i64, u64, bool)> {
                runs.iter()
                    .map(|r| (r.cluster_offset, r.length, r.sparse))
                    .collect()
            };
            let runs = decode_data_runs(&raw);
            let again = decode_data_runs(&encode_runs(&runs));
            assert_eq!(key(again), key(runs), "{hex}");
        }
    }
}
