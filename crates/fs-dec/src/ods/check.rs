//! A read-only check of an ODS-2 / ODS-5 volume: the structure `ANALYZE/DISK_STRUCTURE` looks
//! at first, so a grow (or a backup) can trust what it reads.
//!
//! In order: the home block and its alternate, the storage control block (its checksum, cluster
//! factor and volume size against the device and the bitmap), every file header the index-file
//! bitmap marks in use (checksum, structure level, file number, extents inside the volume), no
//! cluster claimed by two headers, the storage bitmap against those claims, and every directory
//! entry naming a header that is in use. A cluster in use with no owner is only a warning (VMS
//! itself leaves those after a crash, and `ANALYZE/DISK/REPAIR` returns them); an owned cluster
//! marked free is an error, since the next allocation would hand it out twice.

use super::*;
use disk_core::fsck::{FsckBuilder, FsckResult};

const SEG_NUM_OFF: usize = 4;
/// `hm2$w_checksum1` sums the first 29 words of the home block.
const HOME_CHECKSUM1_OFF: usize = 0x3A;

fn not_repairable(_: &str) -> bool {
    false
}

impl<R: Read + Seek> OdsFilesystem<R> {
    /// The storage control block, its LBN and `BITMAP.SYS`'s extents.
    pub(crate) fn storage_control(
        &mut self,
    ) -> Result<([u8; BLOCK], Vec<Extent>), FilesystemError> {
        let info = self.file_info(FID_BITMAP)?;
        let lbn = Self::vbn_to_lbn(&info.extents, 1)
            .ok_or_else(|| FilesystemError::InvalidData("BITMAP.SYS is empty".into()))?;
        let mut scb = [0u8; BLOCK];
        self.read_lbn(lbn, &mut scb)?;
        Ok((scb, info.extents))
    }

    /// Check the volume without writing; see the module docs.
    pub fn check(&mut self) -> Result<FsckResult, FilesystemError> {
        let mut b = FsckBuilder::new(not_repairable);
        let cluster = self.home.cluster as u64;
        let device_blocks = self.device_bytes / BLOCK64;

        let mut home = [0u8; BLOCK];
        self.read_lbn(HOME_LBN, &mut home)?;
        if word_sum(&home, 29) != u16le(&home, HOME_CHECKSUM1_OFF) {
            b.err(
                "HomeChecksum1",
                "the home block's first checksum is wrong".into(),
            );
        }
        let alt = u32le(&home, 4) as u64;
        let mut alt_home = [0u8; BLOCK];
        match self
            .read_lbn(alt, &mut alt_home)
            .ok()
            .and_then(|_| HomeBlock::parse(&alt_home))
        {
            Some(a)
                if a.cluster != self.home.cluster
                    || a.ibmaplbn != self.home.ibmaplbn
                    || a.maxfiles != self.home.maxfiles =>
            {
                b.warn(
                    "AltHomeDiffers",
                    format!("the alternate home block at LBN {alt} differs"),
                );
            }
            Some(_) => {}
            None => b.warn(
                "AltHomeMissing",
                format!("no valid alternate home block at LBN {alt}"),
            ),
        }

        let (scb, bitmap) = self.storage_control()?;
        if word_sum(&scb, 255) != u16le(&scb, 0x1FE) {
            b.err(
                "ScbChecksum",
                "the storage control block's checksum is wrong".into(),
            );
        }
        let volsize = u32le(&scb, 4) as u64;
        if u16le(&scb, 2) as u64 != cluster {
            b.err(
                "ScbCluster",
                "the storage control block and home block disagree on the cluster factor".into(),
            );
        }
        if volsize > device_blocks {
            b.err(
                "VolsizePastDevice",
                format!("the volume claims {volsize} blocks but the image holds {device_blocks}"),
            );
        }
        let nclusters = volsize.div_ceil(cluster);
        let bitmap_blocks: u64 = bitmap
            .iter()
            .map(|e| e.count)
            .sum::<u64>()
            .saturating_sub(1);
        if bitmap_blocks * 4096 < nclusters {
            b.err(
                "BitmapTooSmall",
                format!(
                    "BITMAP.SYS maps {} clusters, the volume has {nclusters}",
                    bitmap_blocks * 4096
                ),
            );
        }

        // Headers in use, and who owns each cluster.
        let maxfiles = self.home.maxfiles;
        let mut ibmap = vec![0u8; self.home.ibmapsize as usize * BLOCK];
        for i in 0..self.home.ibmapsize as u64 {
            let at = i as usize * BLOCK;
            self.read_lbn(self.home.ibmaplbn as u64 + i, &mut ibmap[at..at + BLOCK])?;
        }
        let in_use = |fid: u32| {
            let i = (fid - 1) as usize;
            ibmap
                .get(i / 8)
                .is_some_and(|byte| byte & (1 << (i % 8)) != 0)
        };
        let mut owner = vec![0u32; nclusters as usize];
        let mut primaries = Vec::new();
        for fid in 1..=maxfiles {
            if !in_use(fid) {
                continue;
            }
            let vbn = self.home.ibmapvbn as u64 + self.home.ibmapsize as u64 + fid as u64 - 1;
            let Some(lbn) = Self::vbn_to_lbn(&self.indexf, vbn) else {
                b.err(
                    "HeaderPastIndexf",
                    format!("file {fid} is marked in use past INDEXF.SYS"),
                );
                continue;
            };
            let mut raw = [0u8; BLOCK];
            self.read_lbn(lbn, &mut raw)?;
            let Some(h) = parse_header(&raw) else {
                b.err(
                    "BadHeader",
                    format!("file {fid}: the header at LBN {lbn} is not valid"),
                );
                continue;
            };
            if h.fid != fid {
                b.err(
                    "HeaderFidMismatch",
                    format!("file {fid}: the header at LBN {lbn} says {}", h.fid),
                );
                continue;
            }
            if u16le(&raw, SEG_NUM_OFF) == 0 {
                primaries.push(fid);
            }
            for e in &h.extents {
                // The last cluster may run past the volume: INIT gives the tail to BADBLK.SYS.
                if e.lbn + e.count > nclusters * cluster {
                    b.err(
                        "ExtentPastVolume",
                        format!(
                            "file {fid}: blocks {}..{} are past the volume",
                            e.lbn,
                            e.lbn + e.count
                        ),
                    );
                    continue;
                }
                for c in e.lbn / cluster..=(e.lbn + e.count - 1) / cluster {
                    match owner[c as usize] {
                        0 => owner[c as usize] = fid,
                        o if o == fid => {}
                        o => b.err(
                            "MultiplyAllocated",
                            format!("cluster {c} belongs to file {o} and file {fid}"),
                        ),
                    }
                }
            }
            b.files_checked += 1;
        }

        // The storage bitmap against the owners: set bit = free.
        let (mut lost, mut owned_free) = (0u64, 0u64);
        let mut blk = [0u8; BLOCK];
        for vb in 0..nclusters.div_ceil(4096) {
            let Some(lbn) = Self::vbn_to_lbn(&bitmap, 2 + vb) else {
                break;
            };
            self.read_lbn(lbn, &mut blk)?;
            for i in 0..4096u64 {
                let c = vb * 4096 + i;
                if c >= nclusters {
                    break;
                }
                let free = blk[(i / 8) as usize] & (1 << (i % 8)) != 0;
                match (free, owner[c as usize]) {
                    (true, o) if o != 0 => {
                        owned_free += 1;
                        if owned_free <= 20 {
                            b.err(
                                "AllocatedButFree",
                                format!("cluster {c} of file {o} is marked free"),
                            );
                        }
                    }
                    (false, 0) => lost += 1,
                    _ => {}
                }
            }
        }
        if owned_free > 20 {
            b.err(
                "AllocatedButFree",
                format!("{owned_free} owned clusters are marked free in all"),
            );
        }
        if lost > 0 {
            b.warn(
                "MarkedAllocatedButUnused",
                format!("{lost} cluster(s) are marked in use but no file holds them (ANALYZE/DISK/REPAIR frees them)"),
            );
        }

        // Directory entries name headers in use.
        let mut seen = BTreeSet::new();
        let mut todo = vec![FID_MFD];
        let mut reached = BTreeSet::new();
        reached.insert(FID_MFD);
        while let Some(dir) = todo.pop() {
            if !seen.insert(dir) {
                continue;
            }
            let recs = match self.read_directory(dir) {
                Ok(r) => r,
                Err(e) => {
                    b.err("BadDirectory", format!("directory file {dir}: {e}"));
                    continue;
                }
            };
            b.dirs_checked += 1;
            for r in recs {
                for (ver, fid) in r.versions {
                    if fid == 0 || fid > maxfiles || !in_use(fid) {
                        b.err(
                            "DanglingEntry",
                            format!("{};{ver} in directory file {dir} names file {fid}, which is not in use", r.name),
                        );
                        continue;
                    }
                    reached.insert(fid);
                    if r.name.ends_with(".DIR") && fid != dir {
                        if let Ok(info) = self.file_info(fid) {
                            if info.is_dir {
                                todo.push(fid);
                            }
                        }
                    }
                }
            }
        }
        let unlisted = primaries.iter().filter(|f| !reached.contains(f)).count();
        if unlisted > 0 {
            b.warn(
                "LostFiles",
                format!("{unlisted} file header(s) in use are in no directory ([SYSLOST] would get them)"),
            );
        }
        b.stat("Volume blocks", volsize.to_string());
        b.stat("Cluster", cluster.to_string());
        Ok(b.finish())
    }
}
