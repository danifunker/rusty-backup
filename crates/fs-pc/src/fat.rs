// FAT12/16/32 ops take many parameters by nature (partition_offset,
// bytes_per_sector, sectors_per_cluster, FAT count, BPB fields, log
// callbacks, cancel checks).
#![allow(clippy::too_many_arguments)]

use std::collections::{HashMap, HashSet, VecDeque};
use std::io::{self, Read, Seek, SeekFrom, Write};

use anyhow::{Context, Result};
use byteorder::{LittleEndian, ReadBytesExt};

use byteorder::WriteBytesExt;

use disk_core::entry::FileEntry;
use disk_core::filesystem::CompactResult;
use disk_core::filesystem::{
    CreateDirectoryOptions, CreateFileOptions, EditableFilesystem, Filesystem, FilesystemError,
};

const CHUNK_SIZE: usize = 256 * 1024; // 256 KB I/O buffer

/// FAT12/16/32 filesystem reader.
pub struct FatFilesystem<R> {
    reader: R,
    /// Bytes per sector (typically 512).
    bytes_per_sector: u64,
    /// Sectors per cluster.
    sectors_per_cluster: u64,
    /// Number of reserved sectors before the first FAT.
    reserved_sectors: u64,
    /// Number of FATs (typically 2).
    num_fats: u8,
    /// Total sectors on the volume.
    total_sectors: u64,
    /// Sectors per FAT.
    sectors_per_fat: u64,
    /// Root directory entry count (FAT12/16 only; 0 for FAT32).
    root_entry_count: u16,
    /// Root cluster (FAT32 only).
    root_cluster: u32,
    /// FAT type.
    fat_type: FatType,
    /// Byte offset of the partition within the reader.
    partition_offset: u64,
    /// Volume label from boot sector.
    label: Option<String>,
    /// Total clusters.
    total_clusters: u64,
    /// Cluster count used (lazily computed).
    #[allow(dead_code)]
    used_clusters: Option<u64>,
    /// Hint for the next free cluster scan start.  Avoids O(n^2)
    /// allocation on fresh volumes where clusters are filled
    /// sequentially.
    next_free_hint: u32,
    /// Short names handed out per directory, so `skip_name_checks` creates
    /// (which never read the directory back) still get unique 8.3 names.
    sfn_cache: HashMap<String, HashSet<[u8; 11]>>,
    /// The format and in-memory boot sector used when the disk has no usable BPB.
    inferred_bpb: Option<(&'static str, Box<[u8; 512]>)>,
    /// The inferred geometry is one of two that fit.
    ambiguous: bool,
}

#[derive(Debug, Clone, Copy, PartialEq)]
pub enum FatType {
    Fat12,
    Fat16,
    Fat32,
}

impl FatType {
    pub(crate) fn name(&self) -> &'static str {
        match self {
            FatType::Fat12 => "FAT12",
            FatType::Fat16 => "FAT16",
            FatType::Fat32 => "FAT32",
        }
    }
}

// FAT directory entry constants
const DIR_ENTRY_SIZE: usize = 32;

/// Largest logical sector the read paths accept; Atari TOS BGM partitions use up to 8192.
const MAX_READ_SECTOR_SIZE: u64 = 8192;

/// Whether `bpb` opens like a FAT boot sector: an x86 jump, or (Atari TOS) any start over a sane BPB.
pub fn has_fat_boot_start(bpb: &[u8]) -> bool {
    if bpb.len() < 24 {
        return false;
    }
    if bpb[0] == 0xEB || bpb[0] == 0xE9 {
        return true;
    }
    let bps = u16::from_le_bytes([bpb[11], bpb[12]]);
    let spc = bpb[13];
    let reserved = u16::from_le_bytes([bpb[14], bpb[15]]);
    let media = bpb[21];
    matches!(bps, 512 | 1024 | 2048 | 4096 | 8192)
        && spc != 0
        && spc.is_power_of_two()
        && reserved != 0
        && matches!(bpb[16], 1 | 2)
        && (media == 0xF0 || media >= 0xF8)
        && u16::from_le_bytes([bpb[22], bpb[23]]) != 0
}
/// Whether the BPB at 0x0B lays out a volume: a power-of-two sector size and regions that fit.
fn standard_bpb_usable(bpb: &[u8; 512]) -> bool {
    let u16_at = |o: usize| u64::from(u16::from_le_bytes([bpb[o], bpb[o + 1]]));
    let u32_at = |o: usize| {
        u64::from(u32::from_le_bytes([
            bpb[o],
            bpb[o + 1],
            bpb[o + 2],
            bpb[o + 3],
        ]))
    };
    let bps = u16_at(11);
    let total = if u16_at(19) != 0 {
        u16_at(19)
    } else {
        u32_at(32)
    };
    let spf = if u16_at(22) != 0 {
        u16_at(22)
    } else {
        u32_at(36)
    };
    let fats = u64::from(bpb[16]);
    if !has_fat_boot_start(bpb)
        || !bps.is_power_of_two()
        || !(128..=MAX_READ_SECTOR_SIZE).contains(&bps)
    {
        return false;
    }
    let root_sectors = (u16_at(17) * 32).div_ceil(bps);
    bpb[13] != 0 && fats != 0 && total != 0 && u16_at(14) + fats * spf + root_sectors <= total
}

const ATTR_READ_ONLY: u8 = 0x01;
const ATTR_HIDDEN: u8 = 0x02;
const ATTR_SYSTEM: u8 = 0x04;
const ATTR_VOLUME_ID: u8 = 0x08;
const ATTR_DIRECTORY: u8 = 0x10;
#[allow(dead_code)]
const ATTR_ARCHIVE: u8 = 0x20;
const ATTR_LONG_NAME: u8 = ATTR_READ_ONLY | ATTR_HIDDEN | ATTR_SYSTEM | ATTR_VOLUME_ID;

/// Immutable geometry snapshot handed to the fsck module (`fat_fsck`) so the
/// checker can reason about clusters, FAT layout, and the valid data-cluster
/// range without reaching into private fields. All values are derived from the
/// BPB at open time.
#[derive(Debug, Clone, Copy)]
pub(crate) struct FatGeom {
    pub(crate) fat_type: FatType,
    pub(crate) num_fats: u8,
    pub(crate) root_cluster: u32,
    pub(crate) total_clusters: u64,
    /// Bytes per cluster (`bytes_per_sector * sectors_per_cluster`).
    pub(crate) cluster_size: u64,
    /// Highest addressable data cluster (inclusive). Data clusters are numbered
    /// `2..=max_data_cluster`; anything outside that is reserved / out of range.
    pub(crate) max_data_cluster: u32,
}

impl<R: Read + Seek> FatFilesystem<R> {
    /// Open a FAT filesystem at the given offset within a reader.
    pub fn open(mut reader: R, partition_offset: u64) -> Result<Self, FilesystemError> {
        reader.seek(SeekFrom::Start(partition_offset))?;

        let mut bpb = [0u8; 512];
        reader
            .read_exact(&mut bpb)
            .map_err(|e| FilesystemError::Parse(format!("cannot read boot sector: {e}")))?;

        // DOS 1.x and a few non-PC floppies keep no BPB at 0x0B; see `fat_nobpb`.
        let mut inferred_bpb = None;
        let mut ambiguous = false;
        if !standard_bpb_usable(&bpb) {
            if let Some(found) = crate::fat_nobpb::infer_bpb(&mut reader, partition_offset) {
                bpb = found.boot_sector;
                ambiguous = found.ambiguous;
                inferred_bpb = Some((found.source, Box::new(found.boot_sector)));
            }
        }

        if !has_fat_boot_start(&bpb) {
            return Err(FilesystemError::Parse(
                "invalid FAT boot sector: bad jump instruction".into(),
            ));
        }

        let bytes_per_sector = u16::from_le_bytes([bpb[11], bpb[12]]) as u64;
        if bytes_per_sector == 0 || bytes_per_sector > MAX_READ_SECTOR_SIZE {
            return Err(FilesystemError::Parse(format!(
                "invalid bytes per sector: {bytes_per_sector}"
            )));
        }

        let sectors_per_cluster = bpb[13] as u64;
        if sectors_per_cluster == 0 {
            return Err(FilesystemError::Parse(
                "invalid sectors per cluster: 0".into(),
            ));
        }

        let reserved_sectors = u16::from_le_bytes([bpb[14], bpb[15]]) as u64;
        let num_fats = bpb[16];
        let root_entry_count = u16::from_le_bytes([bpb[17], bpb[18]]);

        let total_sectors_16 = u16::from_le_bytes([bpb[19], bpb[20]]) as u64;
        let total_sectors_32 = u32::from_le_bytes([bpb[32], bpb[33], bpb[34], bpb[35]]) as u64;
        let total_sectors = if total_sectors_16 != 0 {
            total_sectors_16
        } else {
            total_sectors_32
        };

        let sectors_per_fat_16 = u16::from_le_bytes([bpb[22], bpb[23]]) as u64;
        let sectors_per_fat_32 = u32::from_le_bytes([bpb[36], bpb[37], bpb[38], bpb[39]]) as u64;
        let sectors_per_fat = if sectors_per_fat_16 != 0 {
            sectors_per_fat_16
        } else {
            sectors_per_fat_32
        };

        // Determine data region start
        let root_dir_sectors = (root_entry_count as u64 * 32).div_ceil(bytes_per_sector);
        let data_start_sector =
            reserved_sectors + (num_fats as u64 * sectors_per_fat) + root_dir_sectors;
        let data_sectors = total_sectors.saturating_sub(data_start_sector);
        let total_clusters = data_sectors / sectors_per_cluster;

        // Determine FAT type.
        //
        // The Microsoft spec uses cluster count thresholds, but compacted
        // images may have fewer clusters than the FAT32 minimum while still
        // using FAT32 on-disk structures.  When the 16-bit sectors-per-FAT
        // field is zero and the root entry count is zero the BPB is FAT32
        // format regardless of cluster count.
        let fat_type = if sectors_per_fat_16 == 0 && root_entry_count == 0 {
            FatType::Fat32
        } else if total_clusters < 4085 {
            FatType::Fat12
        } else if total_clusters < 65525 {
            FatType::Fat16
        } else {
            FatType::Fat32
        };

        // The regions must fit the volume; whether the FAT is really in the image is checked before each read of it.
        if num_fats == 0 || data_start_sector > total_sectors {
            return Err(FilesystemError::Parse(format!(
                "FAT BPB regions ({} reserved + {} x {} FAT sectors) do not fit {} sectors",
                reserved_sectors, num_fats, sectors_per_fat, total_sectors
            )));
        }

        // Root cluster for FAT32
        let root_cluster = if fat_type == FatType::Fat32 {
            u32::from_le_bytes([bpb[44], bpb[45], bpb[46], bpb[47]])
        } else {
            0
        };

        // Volume label
        let label_offset = if fat_type == FatType::Fat32 { 71 } else { 43 };
        let label_bytes = &bpb[label_offset..label_offset + 11];
        let label_str = std::str::from_utf8(label_bytes)
            .unwrap_or("")
            .trim()
            .to_string();
        let label = if label_str.is_empty() || label_str == "NO NAME" {
            None
        } else {
            Some(label_str)
        };

        let mut fs = Self {
            reader,
            bytes_per_sector,
            sectors_per_cluster,
            reserved_sectors,
            num_fats,
            total_sectors,
            sectors_per_fat,
            root_entry_count,
            root_cluster,
            fat_type,
            partition_offset,
            label,
            total_clusters,
            used_clusters: None,
            next_free_hint: 2,
            sfn_cache: HashMap::new(),
            inferred_bpb,
            ambiguous,
        };
        // Cache the used-cluster count so used_size() / the browse free-space
        // line are accurate (one FAT scan at open, the same way exFAT computes
        // used_bytes). Best-effort: a read error just leaves it unknown and
        // used_size() falls back to a rough estimate.
        if let Ok(used) = fs.scan_used_clusters() {
            fs.used_clusters = Some(used);
        }
        Ok(fs)
    }

    /// [`open`](Self::open) for writing: refuses a BPB-less disk that fits two layouts.
    pub fn open_editable(reader: R, partition_offset: u64) -> Result<Self, FilesystemError> {
        let fs = Self::open(reader, partition_offset)?;
        if fs.ambiguous {
            return Err(FilesystemError::Unsupported(
                "this disk does not say how big its root folder is, and two layouts fit it; \
                 changing it could overwrite files"
                    .into(),
            ));
        }
        Ok(fs)
    }

    /// The format a BPB-less disk was recognised as (`fat_nobpb`), or `None` when it has its own BPB.
    pub fn inferred_geometry(&self) -> Option<&'static str> {
        self.inferred_bpb.as_ref().map(|(name, _)| *name)
    }

    /// Absolute byte offset for a given sector number.
    fn sector_offset(&self, sector: u64) -> u64 {
        self.partition_offset + sector * self.bytes_per_sector
    }

    /// Absolute byte offset for the start of a cluster's data.
    fn cluster_offset(&self, cluster: u32) -> u64 {
        let root_dir_sectors = (self.root_entry_count as u64 * 32).div_ceil(self.bytes_per_sector);
        let data_start_sector = self.reserved_sectors
            + (self.num_fats as u64 * self.sectors_per_fat)
            + root_dir_sectors;
        let first_sector = data_start_sector + (cluster as u64 - 2) * self.sectors_per_cluster;
        self.sector_offset(first_sector)
    }

    /// Bytes per cluster.
    fn cluster_size(&self) -> u64 {
        self.bytes_per_sector * self.sectors_per_cluster
    }

    /// Snapshot the geometry the fsck module needs. Read-only, so it works
    /// through the `Filesystem::fsck` path (no `Write` bound required).
    pub(crate) fn fsck_geometry(&self) -> FatGeom {
        FatGeom {
            fat_type: self.fat_type,
            num_fats: self.num_fats,
            root_cluster: self.root_cluster,
            total_clusters: self.total_clusters,
            cluster_size: self.cluster_size(),
            // Clusters are numbered from 2; the last valid one is total+1.
            max_data_cluster: (self.total_clusters + 1) as u32,
        }
    }

    /// Read the 512-byte boot sector / BPB. Used by `fat_fsck` to recover the
    /// media descriptor byte for the FAT[0] identifier check.
    pub(crate) fn read_bpb(&mut self) -> Result<[u8; 512], FilesystemError> {
        if let Some((_, bpb)) = &self.inferred_bpb {
            return Ok(**bpb);
        }
        self.reader.seek(SeekFrom::Start(self.partition_offset))?;
        let mut bpb = [0u8; 512];
        self.reader.read_exact(&mut bpb)?;
        Ok(bpb)
    }

    /// Read FAT copy `idx` (0-based) into memory. Read-only counterpart of
    /// [`read_fat_table`](Self::read_fat_table) that also reaches the mirror
    /// copies for the FAT-consistency check. Returns the raw FAT bytes.
    /// Refuse to size a buffer from a FAT that runs past the image (a damaged BPB can claim TiBs).
    fn check_fat_in_image(&mut self) -> Result<(), FilesystemError> {
        let fat_bytes = self.sectors_per_fat * self.bytes_per_sector;
        let fat_start = self.sector_offset(self.reserved_sectors);
        // A raw device can report 0 here; only a known length can rule a FAT out. Callers may have seeked already.
        let here = self.reader.stream_position()?;
        let end = self.reader.seek(SeekFrom::End(0))?;
        self.reader.seek(SeekFrom::Start(here))?;
        if end > fat_start && fat_bytes > end - fat_start {
            return Err(FilesystemError::Parse(format!(
                "FAT of {fat_bytes} bytes runs past the end of the image"
            )));
        }
        Ok(())
    }

    pub(crate) fn read_fat_copy(&mut self, idx: u8) -> Result<Vec<u8>, FilesystemError> {
        self.check_fat_in_image()?;
        let fat_size = (self.sectors_per_fat * self.bytes_per_sector) as usize;
        let base = self.sector_offset(self.reserved_sectors)
            + idx as u64 * self.sectors_per_fat * self.bytes_per_sector;
        self.reader.seek(SeekFrom::Start(base))?;
        let mut buf = vec![0u8; fat_size];
        self.reader.read_exact(&mut buf)?;
        Ok(buf)
    }

    /// Scan the FAT once and return the number of in-use data clusters.
    /// Read-only (so it works from `open`); cached into `used_clusters`.
    fn scan_used_clusters(&mut self) -> Result<u64, FilesystemError> {
        self.check_fat_in_image()?;
        let fat_offset = self.sector_offset(self.reserved_sectors);
        let fat_size = (self.sectors_per_fat * self.bytes_per_sector) as usize;
        self.reader.seek(SeekFrom::Start(fat_offset))?;
        let mut fat_data = vec![0u8; fat_size];
        self.reader.read_exact(&mut fat_data)?;
        let total_entries = (self.total_clusters + 2).min(u32::MAX as u64) as u32;
        let mut free: u64 = 0;
        for cluster in 2..total_entries {
            if read_fat_entry(&fat_data, cluster, self.fat_type) == 0 {
                free += 1;
            }
        }
        Ok(self.total_clusters.saturating_sub(free))
    }

    /// Start of the data region, in bytes from partition start.
    fn data_region_offset(&self) -> u64 {
        let root_dir_sectors = (self.root_entry_count as u64 * 32).div_ceil(self.bytes_per_sector);
        let data_start_sector = self.reserved_sectors
            + (self.num_fats as u64 * self.sectors_per_fat)
            + root_dir_sectors;
        data_start_sector * self.bytes_per_sector
    }

    /// Scan the FAT table backwards to find the highest cluster number in use.
    /// Returns `None` if no data clusters are allocated.
    fn highest_used_cluster(&mut self) -> Result<Option<u32>, FilesystemError> {
        let fat_offset = self.sector_offset(self.reserved_sectors);
        let cluster_count = self.total_clusters as u32;

        if cluster_count == 0 {
            return Ok(None);
        }

        // Total entries in the FAT (clusters 0..cluster_count+1)
        let total_entries = cluster_count + 2;

        match self.fat_type {
            FatType::Fat12 => {
                // FAT12 is always small (max ~6 KB) — read entire FAT
                let fat_size = ((total_entries as usize) * 3).div_ceil(2);
                self.reader.seek(SeekFrom::Start(fat_offset))?;
                self.check_fat_in_image()?;
                let mut fat_data = vec![0u8; fat_size];
                self.reader.read_exact(&mut fat_data)?;

                for cluster in (2..total_entries).rev() {
                    let byte_off = (cluster as usize * 3) / 2;
                    if byte_off + 1 >= fat_data.len() {
                        continue;
                    }
                    let val = u16::from_le_bytes([fat_data[byte_off], fat_data[byte_off + 1]]);
                    let entry = if cluster & 1 == 1 {
                        val >> 4
                    } else {
                        val & 0x0FFF
                    };
                    if entry != 0 {
                        return Ok(Some(cluster));
                    }
                }
                Ok(None)
            }
            FatType::Fat16 => {
                // FAT16 is at most ~128 KB — read entire FAT
                let fat_size = total_entries as usize * 2;
                self.reader.seek(SeekFrom::Start(fat_offset))?;
                self.check_fat_in_image()?;
                let mut fat_data = vec![0u8; fat_size];
                self.reader.read_exact(&mut fat_data)?;

                for cluster in (2..total_entries).rev() {
                    let off = cluster as usize * 2;
                    if off + 1 >= fat_data.len() {
                        continue;
                    }
                    let val = u16::from_le_bytes([fat_data[off], fat_data[off + 1]]);
                    if val != 0 {
                        return Ok(Some(cluster));
                    }
                }
                Ok(None)
            }
            FatType::Fat32 => {
                // FAT32 can be large — scan backwards in 64 KB chunks
                let entries_per_chunk: u32 = 16384; // 64 KB per chunk
                let mut end = total_entries; // exclusive upper bound

                while end > 2 {
                    let start = end.saturating_sub(entries_per_chunk).max(2);
                    let chunk_entries = (end - start) as usize;
                    let byte_start = start as u64 * 4;

                    self.reader.seek(SeekFrom::Start(fat_offset + byte_start))?;
                    let mut buf = vec![0u8; chunk_entries * 4];
                    self.reader.read_exact(&mut buf)?;

                    for i in (0..chunk_entries).rev() {
                        let off = i * 4;
                        let val = u32::from_le_bytes([
                            buf[off],
                            buf[off + 1],
                            buf[off + 2],
                            buf[off + 3],
                        ]) & 0x0FFF_FFFF;
                        if val != 0 {
                            return Ok(Some(start + i as u32));
                        }
                    }

                    end = start;
                }
                Ok(None)
            }
        }
    }

    /// Read the next cluster number from the FAT.
    pub fn next_cluster(&mut self, cluster: u32) -> Result<Option<u32>, FilesystemError> {
        // A link past the volume's last cluster is a corrupt FAT; following it would read or write outside the volume.
        Ok(self
            .next_cluster_raw(cluster)?
            .filter(|&next| (next as u64) <= self.total_clusters + 1))
    }

    fn next_cluster_raw(&mut self, cluster: u32) -> Result<Option<u32>, FilesystemError> {
        let fat_offset = self.sector_offset(self.reserved_sectors);
        match self.fat_type {
            FatType::Fat12 => {
                let entry_offset = cluster as u64 + (cluster as u64 / 2);
                self.reader
                    .seek(SeekFrom::Start(fat_offset + entry_offset))?;
                let val = self.reader.read_u16::<LittleEndian>()?;
                let next = if cluster & 1 == 1 {
                    val >> 4
                } else {
                    val & 0x0FFF
                };
                // FAT12: end-of-chain (>=0x0FF8), bad/reserved (0 or >=0x0FF0),
                // otherwise it's a valid forward cluster.
                if next == 0 || next >= 0x0FF0 {
                    Ok(None)
                } else {
                    Ok(Some(next as u32))
                }
            }
            FatType::Fat16 => {
                let entry_offset = cluster as u64 * 2;
                self.reader
                    .seek(SeekFrom::Start(fat_offset + entry_offset))?;
                let next = self.reader.read_u16::<LittleEndian>()?;
                // FAT16: end-of-chain (>=0xFFF8) and bad/reserved (0 or
                // >=0xFFF0) both terminate the chain.
                if next == 0 || next >= 0xFFF0 {
                    Ok(None)
                } else {
                    Ok(Some(next as u32))
                }
            }
            FatType::Fat32 => {
                let entry_offset = cluster as u64 * 4;
                self.reader
                    .seek(SeekFrom::Start(fat_offset + entry_offset))?;
                let next = self.reader.read_u32::<LittleEndian>()? & 0x0FFF_FFFF;
                // FAT32: terminate on end-of-chain (>=0x0FFF_FFF8) or
                // bad/reserved (outside 2..0x0FFF_FFF0).
                if !(2..0x0FFF_FFF0).contains(&next) {
                    Ok(None)
                } else {
                    Ok(Some(next))
                }
            }
        }
    }

    /// Follow the cluster chain and read all cluster data.
    /// Stream a cluster chain to a writer up to `max_bytes`, returning bytes
    /// written. Avoids the full-file allocation in `read_cluster_chain`; used
    /// by the streaming `write_file_to` override.
    fn write_cluster_chain_to(
        &mut self,
        start_cluster: u32,
        writer: &mut dyn std::io::Write,
        max_bytes: u64,
    ) -> Result<u64, FilesystemError> {
        let cluster_size = self.cluster_size() as usize;
        let mut written: u64 = 0;
        let mut cluster = start_cluster;
        let mut count = 0u32;
        let mut buf = vec![0u8; cluster_size];

        loop {
            if cluster < 2 || count > self.total_clusters as u32 || written >= max_bytes {
                break;
            }
            let offset = self.cluster_offset(cluster);
            self.reader.seek(SeekFrom::Start(offset))?;
            // read_exact: clusters are always fully present on disk. Don't use
            // .read() — wrapped readers (VMDK sparse, qcow2) legitimately return
            // short reads at grain boundaries, which is not EOF.
            self.reader.read_exact(&mut buf)?;
            let remaining = max_bytes - written;
            let to_write = (cluster_size as u64).min(remaining) as usize;
            writer.write_all(&buf[..to_write])?;
            written += to_write as u64;
            count += 1;
            match self.next_cluster(cluster)? {
                Some(next) => cluster = next,
                None => break,
            }
        }
        Ok(written)
    }

    fn read_cluster_chain(&mut self, start_cluster: u32) -> Result<Vec<u8>, FilesystemError> {
        let cluster_size = self.cluster_size() as usize;
        let mut data = Vec::new();
        let mut cluster = start_cluster;
        let mut count = 0u32;

        loop {
            if cluster < 2 || count > self.total_clusters as u32 {
                break;
            }

            let offset = self.cluster_offset(cluster);
            self.reader.seek(SeekFrom::Start(offset))?;
            let mut buf = vec![0u8; cluster_size];

            // read_exact: clusters are always fully present on disk. Don't use
            // .read() — wrapped readers (VMDK sparse, qcow2) legitimately return
            // short reads at grain boundaries, which is not EOF.
            self.reader.read_exact(&mut buf)?;
            data.extend_from_slice(&buf);
            count += 1;

            match self.next_cluster(cluster)? {
                Some(next) => cluster = next,
                None => break,
            }
        }

        Ok(data)
    }

    /// Read the root directory data.
    fn read_root_directory(&mut self) -> Result<Vec<u8>, FilesystemError> {
        match self.fat_type {
            FatType::Fat12 | FatType::Fat16 => {
                // Fixed root directory region after the FATs
                let root_start =
                    self.reserved_sectors + (self.num_fats as u64 * self.sectors_per_fat);
                let root_size = self.root_entry_count as u64 * DIR_ENTRY_SIZE as u64;
                let offset = self.sector_offset(root_start);
                self.reader.seek(SeekFrom::Start(offset))?;
                let mut buf = vec![0u8; root_size as usize];
                self.reader.read_exact(&mut buf)?;
                Ok(buf)
            }
            FatType::Fat32 => {
                // Root directory is a cluster chain starting at root_cluster
                self.read_cluster_chain(self.root_cluster)
            }
        }
    }

    /// Parse directory entries from raw data bytes.
    fn parse_directory(&self, data: &[u8], parent_path: &str) -> Vec<FileEntry> {
        let mut entries = Vec::new();
        let mut lfn_parts: Vec<(u8, String)> = Vec::new();
        let num_entries = data.len() / DIR_ENTRY_SIZE;

        for i in 0..num_entries {
            let off = i * DIR_ENTRY_SIZE;
            let entry_bytes = &data[off..off + DIR_ENTRY_SIZE];

            // End of directory marker
            if entry_bytes[0] == 0x00 {
                break;
            }

            // Deleted entry
            if entry_bytes[0] == 0xE5 {
                lfn_parts.clear();
                continue;
            }

            let attr = entry_bytes[11];

            // Long filename entry
            if attr == ATTR_LONG_NAME {
                let seq = entry_bytes[0] & 0x3F;
                // LFN entry layout (13 UTF-16LE characters per entry):
                //   Bytes 1-10:  characters 1-5
                //   Bytes 14-25: characters 6-11
                //   Bytes 26-27: first cluster low (always 0, NOT character data)
                //   Bytes 28-31: characters 12-13
                let chars: Vec<u16> = vec![
                    u16::from_le_bytes([entry_bytes[1], entry_bytes[2]]),
                    u16::from_le_bytes([entry_bytes[3], entry_bytes[4]]),
                    u16::from_le_bytes([entry_bytes[5], entry_bytes[6]]),
                    u16::from_le_bytes([entry_bytes[7], entry_bytes[8]]),
                    u16::from_le_bytes([entry_bytes[9], entry_bytes[10]]),
                    u16::from_le_bytes([entry_bytes[14], entry_bytes[15]]),
                    u16::from_le_bytes([entry_bytes[16], entry_bytes[17]]),
                    u16::from_le_bytes([entry_bytes[18], entry_bytes[19]]),
                    u16::from_le_bytes([entry_bytes[20], entry_bytes[21]]),
                    u16::from_le_bytes([entry_bytes[22], entry_bytes[23]]),
                    u16::from_le_bytes([entry_bytes[24], entry_bytes[25]]),
                    u16::from_le_bytes([entry_bytes[28], entry_bytes[29]]),
                    u16::from_le_bytes([entry_bytes[30], entry_bytes[31]]),
                ];

                // Filter out padding (0x0000 and 0xFFFF)
                let part: String = chars
                    .into_iter()
                    .take_while(|&c| c != 0x0000 && c != 0xFFFF)
                    .flat_map(|c| std::char::from_u32(c as u32))
                    .collect();

                if entry_bytes[0] & 0x40 != 0 {
                    // First (last physical) LFN entry
                    lfn_parts.clear();
                }
                lfn_parts.push((seq, part));
                continue;
            }

            // Volume ID entry
            if attr & ATTR_VOLUME_ID != 0 {
                lfn_parts.clear();
                continue;
            }

            // Regular 8.3 entry
            let is_dir = attr & ATTR_DIRECTORY != 0;

            // Build short name
            let name_bytes = &entry_bytes[0..8];
            let ext_bytes = &entry_bytes[8..11];
            let short_name = build_short_name(name_bytes, ext_bytes);

            // Skip . and .. entries
            if short_name == "." || short_name == ".." {
                lfn_parts.clear();
                continue;
            }

            // Build long name from accumulated LFN parts
            let long_name = if !lfn_parts.is_empty() {
                lfn_parts.sort_by_key(|&(seq, _)| seq);
                let name: String = lfn_parts.iter().map(|(_, s)| s.as_str()).collect();
                lfn_parts.clear();
                name
            } else {
                lfn_parts.clear();
                String::new()
            };

            let display_name = if !long_name.is_empty() {
                long_name
            } else {
                short_name
            };

            // Cluster number. Bytes 20..21 are the high half of the
            // first-cluster pointer ONLY on FAT32 — on FAT12/16 those
            // bytes are reserved (often zero, but some formatters leak
            // timestamp / NT bits there, which spuriously inflate the
            // cluster value if read unconditionally). Mask them off
            // when the volume isn't FAT32. See the X68000 d88 fixture
            // for a real-world FAT12 disc that triggers this — its
            // bytes 20..21 read `20 20` and corrupted the inferred
            // first cluster into the hundred-millions range.
            let cluster_hi = if matches!(self.fat_type, FatType::Fat32) {
                u16::from_le_bytes([entry_bytes[20], entry_bytes[21]]) as u32
            } else {
                0
            };
            let cluster_lo = u16::from_le_bytes([entry_bytes[26], entry_bytes[27]]) as u32;
            let cluster = (cluster_hi << 16) | cluster_lo;

            let size = u32::from_le_bytes([
                entry_bytes[28],
                entry_bytes[29],
                entry_bytes[30],
                entry_bytes[31],
            ]) as u64;

            // Date/time
            let date_val = u16::from_le_bytes([entry_bytes[24], entry_bytes[25]]);
            let time_val = u16::from_le_bytes([entry_bytes[22], entry_bytes[23]]);
            let modified = format_fat_datetime(date_val, time_val);

            let path = if parent_path == "/" {
                format!("/{display_name}")
            } else {
                format!("{parent_path}/{display_name}")
            };

            let mut entry = if is_dir {
                FileEntry::new_directory(display_name, path, cluster as u64)
            } else {
                FileEntry::new_file(display_name, path, size, cluster as u64)
            };
            entry.modified = Some(modified);
            entry.modified_unix = disk_core::times::dos_local_to_unix(date_val, time_val);
            // Carry RO/HID/SYS/ARC so the cross-image copy engine can
            // preserve them on FAT/exFAT destinations (drop the directory /
            // volume-id bits — those are structural, not user attributes).
            entry.dos_attributes = Some((attr & 0x27) as u16);
            entries.push(entry);
        }

        // Sort: directories first, then alphabetically
        entries.sort_by(|a, b| {
            let dir_ord = b.is_directory().cmp(&a.is_directory());
            if dir_ord != std::cmp::Ordering::Equal {
                dir_ord
            } else {
                a.name.to_lowercase().cmp(&b.name.to_lowercase())
            }
        });

        entries
    }
}

impl<R: Read + Seek + Send> Filesystem for FatFilesystem<R> {
    fn root(&mut self) -> Result<FileEntry, FilesystemError> {
        let mut root = FileEntry::root();
        root.location = if self.fat_type == FatType::Fat32 {
            self.root_cluster as u64
        } else {
            0
        };
        Ok(root)
    }

    fn list_directory(&mut self, entry: &FileEntry) -> Result<Vec<FileEntry>, FilesystemError> {
        if !entry.is_directory() {
            return Err(FilesystemError::NotADirectory(entry.path.clone()));
        }

        let data = if entry.path == "/" {
            self.read_root_directory()?
        } else {
            if entry.location < 2 {
                return Err(FilesystemError::InvalidData(format!(
                    "invalid cluster for directory: {}",
                    entry.location
                )));
            }
            self.read_cluster_chain(entry.location as u32)?
        };

        Ok(self.parse_directory(&data, &entry.path))
    }

    fn read_file(
        &mut self,
        entry: &FileEntry,
        max_bytes: usize,
    ) -> Result<Vec<u8>, FilesystemError> {
        if entry.is_directory() {
            return Err(FilesystemError::NotADirectory(entry.path.clone()));
        }

        if entry.location < 2 {
            // Zero-length file or invalid cluster
            return Ok(Vec::new());
        }

        let data = self.read_cluster_chain(entry.location as u32)?;
        let actual_size = (entry.size as usize).min(data.len()).min(max_bytes);
        Ok(data[..actual_size].to_vec())
    }

    fn write_file_to(
        &mut self,
        entry: &FileEntry,
        writer: &mut dyn std::io::Write,
    ) -> Result<u64, FilesystemError> {
        if entry.is_directory() {
            return Err(FilesystemError::NotADirectory(entry.path.clone()));
        }
        if entry.location < 2 {
            return Ok(0);
        }
        self.write_cluster_chain_to(entry.location as u32, writer, entry.size)
    }

    fn volume_label(&self) -> Option<&str> {
        self.label.as_deref()
    }

    fn fs_type(&self) -> &str {
        self.fat_type.name()
    }

    fn fsck(&mut self) -> Option<Result<disk_core::fsck::FsckResult, FilesystemError>> {
        Some(crate::fat_fsck::fsck_fat(self))
    }

    fn validate_name(&self, name: &str) -> Result<(), FilesystemError> {
        validate_fat_name(name)
    }

    fn total_size(&self) -> u64 {
        self.total_sectors * self.bytes_per_sector
    }

    fn used_size(&self) -> u64 {
        match self.used_clusters {
            // "used" = the whole volume minus free data space, so it includes
            // the boot sector / FATs / root-directory system area (matching how
            // DOS reports disk usage). `used_clusters` is cached at open.
            Some(used) => {
                let free = self.total_clusters.saturating_sub(used);
                self.total_size()
                    .saturating_sub(free.saturating_mul(self.cluster_size()))
            }
            // FAT couldn't be scanned at open — rough fallback.
            None => self.total_size() / 2,
        }
    }

    fn allocation_unit(&self) -> Option<u64> {
        Some(self.cluster_size())
    }

    fn last_data_byte(&mut self) -> Result<u64, FilesystemError> {
        // A BPB-less disk can't be resized back up after a trimmed restore, so it images whole.
        if self.inferred_bpb.is_some() {
            return Ok(self.total_size());
        }
        // A FAT16 shrunk below 4085 clusters reads as FAT12, so the in-place resize refuses it.
        let floor = match self.fat_type {
            FatType::Fat16 => (self.data_region_offset() + (4085 + 16) * self.cluster_size())
                .min(self.total_size()),
            FatType::Fat12 | FatType::Fat32 => 0,
        };
        let used = match self.highest_used_cluster()? {
            Some(cluster) => {
                // Include all bytes from partition start through the end of
                // the highest allocated cluster.
                let cluster_end_abs = self.cluster_offset(cluster) + self.cluster_size();
                let relative = cluster_end_abs - self.partition_offset;
                // Round up to sector boundary
                relative.div_ceil(self.bytes_per_sector) * self.bytes_per_sector
            }
            None => {
                // No data clusters allocated — still need boot sector, FATs,
                // and root directory area.
                self.data_region_offset()
            }
        };
        Ok(used.max(floor))
    }

    fn defragmented_minimum_size(&mut self) -> Result<u64, FilesystemError> {
        if self.inferred_bpb.is_some() {
            return Ok(self.total_size());
        }
        // Smallest FAT volume that could host the live data after a packed
        // clone: reserved + (num_fats * sectors_per_fat) + root_dir_sectors +
        // used_clusters * sectors_per_cluster. Mirrors the geometry that
        // CompactFatReader emits.
        let fat_offset = self.sector_offset(self.reserved_sectors);
        let fat_size = (self.sectors_per_fat * self.bytes_per_sector) as usize;
        self.reader.seek(SeekFrom::Start(fat_offset))?;
        self.check_fat_in_image()?;
        let mut fat_data = vec![0u8; fat_size];
        self.reader.read_exact(&mut fat_data)?;
        let total_entries = (self.total_clusters + 2).min(u32::MAX as u64) as u32;
        let mut free: u64 = 0;
        for cluster in 2..total_entries {
            if read_fat_entry(&fat_data, cluster, self.fat_type) == 0 {
                free += 1;
            }
        }
        let used_clusters = self.total_clusters.saturating_sub(free);

        // Apply the same FAT16 cluster floor `CompactFatReader` applies when it
        // actually writes the packed volume (see the `type_min_clusters` note
        // there). Without it the two disagree: a lightly-used FAT16 volume
        // reports a minimum of a few kilobytes while compaction emits ~8 MB,
        // because the packed volume has to keep at least 4085 clusters or it
        // gets re-read as FAT12 and every multi-cluster chain is misparsed.
        //
        // The reported number is what a restore *targets* — it lands in
        // metadata as `defragmented_min_size_bytes`, and both the GUI's and the
        // TUI's "Minimum" pick it up. Reporting a size smaller than the image
        // that has to fit in it made restore-at-minimum fail outright ("size is
        // smaller than minimum") for any FAT16 volume that wasn't nearly full.
        let type_min_clusters: u64 = match self.fat_type {
            FatType::Fat16 => 4085 + 16,
            // FAT12 is already the narrowest type, and FAT32 is detected by BPB
            // shape rather than cluster count, so neither needs a floor.
            FatType::Fat12 | FatType::Fat32 => 0,
        };
        let used_clusters = used_clusters.max(type_min_clusters);

        let fat_bytes = match self.fat_type {
            FatType::Fat12 => ((used_clusters + 2) * 3).div_ceil(2),
            FatType::Fat16 => (used_clusters + 2) * 2,
            FatType::Fat32 => (used_clusters + 2) * 4,
        };
        let new_sectors_per_fat = fat_bytes.div_ceil(self.bytes_per_sector);
        let root_dir_sectors = (self.root_entry_count as u64 * 32).div_ceil(self.bytes_per_sector);
        let new_data_sectors = used_clusters * self.sectors_per_cluster;
        let new_total_sectors = self.reserved_sectors
            + (self.num_fats as u64 * new_sectors_per_fat)
            + root_dir_sectors
            + new_data_sectors;
        Ok(new_total_sectors * self.bytes_per_sector)
    }
}

// ---------------------------------------------------------------------------
// Editable filesystem support — FAT write operations
// ---------------------------------------------------------------------------

/// FAT forbidden characters for long filenames.
const FAT_LFN_FORBIDDEN: &[char] = &['"', '*', '/', ':', '<', '>', '?', '\\', '|'];

/// FAT forbidden characters for short filenames (additional beyond LFN).
const FAT_SFN_FORBIDDEN: &[char] = &[
    '"', '*', '+', ',', '/', ':', ';', '<', '=', '>', '?', '[', '\\', ']', '|',
];

/// Compute LFN checksum for a short name (11-byte SFN).
fn lfn_checksum(sfn: &[u8; 11]) -> u8 {
    let mut sum: u8 = 0;
    for &b in sfn.iter() {
        sum = sum
            .wrapping_shr(1)
            .wrapping_add(sum.wrapping_shl(7))
            .wrapping_add(b);
    }
    sum
}

/// Encode a string as UCS-2 for LFN entries (pad with 0xFFFF after null terminator).
fn encode_ucs2_lfn(name: &str) -> Vec<u16> {
    let mut chars: Vec<u16> = name.encode_utf16().collect();
    chars.push(0x0000); // null terminator
    chars
}

/// Get current FAT date/time as (date_word, time_word), on the local wall clock.
fn current_fat_datetime() -> (u16, u16) {
    disk_core::times::dos_local_now()
}

impl<R: Read + Write + Seek> FatFilesystem<R> {
    /// Read the entire FAT table into memory.
    fn read_fat_table(&mut self) -> Result<Vec<u8>, FilesystemError> {
        let fat_offset = self.sector_offset(self.reserved_sectors);
        let fat_size = (self.sectors_per_fat * self.bytes_per_sector) as usize;
        self.reader.seek(SeekFrom::Start(fat_offset))?;
        self.check_fat_in_image()?;
        let mut fat_data = vec![0u8; fat_size];
        self.reader.read_exact(&mut fat_data)?;
        Ok(fat_data)
    }

    fn read_fat_entry_single(&mut self, cluster: u32) -> Result<u32, FilesystemError> {
        let fat_offset = self.sector_offset(self.reserved_sectors);
        match self.fat_type {
            FatType::Fat32 => {
                let off = fat_offset + cluster as u64 * 4;
                self.reader.seek(SeekFrom::Start(off))?;
                let mut buf = [0u8; 4];
                self.reader.read_exact(&mut buf)?;
                Ok(u32::from_le_bytes(buf) & 0x0FFF_FFFF)
            }
            FatType::Fat16 => {
                let off = fat_offset + cluster as u64 * 2;
                self.reader.seek(SeekFrom::Start(off))?;
                let mut buf = [0u8; 2];
                self.reader.read_exact(&mut buf)?;
                Ok(u16::from_le_bytes(buf) as u32)
            }
            FatType::Fat12 => {
                let byte_off = fat_offset + (cluster as u64 * 3) / 2;
                self.reader.seek(SeekFrom::Start(byte_off))?;
                let mut buf = [0u8; 2];
                self.reader.read_exact(&mut buf)?;
                let val = u16::from_le_bytes(buf);
                Ok(if cluster & 1 == 1 {
                    (val >> 4) as u32
                } else {
                    (val & 0x0FFF) as u32
                })
            }
        }
    }

    /// Write a FAT entry for a given cluster on disk (updates all FAT copies).
    pub(crate) fn write_fat_entry_disk(
        &mut self,
        cluster: u32,
        value: u32,
    ) -> Result<(), FilesystemError> {
        let fat_start = self.sector_offset(self.reserved_sectors);
        let fat_size = self.sectors_per_fat * self.bytes_per_sector;

        for fat_idx in 0..self.num_fats as u64 {
            let fat_base = fat_start + fat_idx * fat_size;
            match self.fat_type {
                FatType::Fat12 => {
                    let byte_off = (cluster as u64 * 3) / 2;
                    self.reader.seek(SeekFrom::Start(fat_base + byte_off))?;
                    let existing = self.reader.read_u16::<LittleEndian>()?;
                    let new_val = if cluster & 1 == 1 {
                        (existing & 0x000F) | ((value as u16) << 4)
                    } else {
                        (existing & 0xF000) | (value as u16 & 0x0FFF)
                    };
                    self.reader.seek(SeekFrom::Start(fat_base + byte_off))?;
                    self.reader.write_u16::<LittleEndian>(new_val)?;
                }
                FatType::Fat16 => {
                    let byte_off = cluster as u64 * 2;
                    self.reader.seek(SeekFrom::Start(fat_base + byte_off))?;
                    self.reader.write_u16::<LittleEndian>(value as u16)?;
                }
                FatType::Fat32 => {
                    let byte_off = cluster as u64 * 4;
                    self.reader.seek(SeekFrom::Start(fat_base + byte_off))?;
                    let existing = self.reader.read_u32::<LittleEndian>()?;
                    let new_val = (existing & 0xF000_0000) | (value & 0x0FFF_FFFF);
                    self.reader.seek(SeekFrom::Start(fat_base + byte_off))?;
                    self.reader.write_u32::<LittleEndian>(new_val)?;
                }
            }
        }
        Ok(())
    }

    /// Overwrite FAT copy `idx` (0-based) with `bytes` verbatim. Used by
    /// `fat_fsck`'s repair to resynchronise mirror FATs from the primary.
    pub(crate) fn write_fat_copy(&mut self, idx: u8, bytes: &[u8]) -> Result<(), FilesystemError> {
        let base = self.sector_offset(self.reserved_sectors)
            + idx as u64 * self.sectors_per_fat * self.bytes_per_sector;
        self.reader.seek(SeekFrom::Start(base))?;
        self.reader.write_all(bytes)?;
        Ok(())
    }

    /// Flush the underlying writer. Called once at the end of a repair pass.
    pub(crate) fn flush_fat(&mut self) -> Result<(), FilesystemError> {
        self.reader.flush()?;
        Ok(())
    }

    /// Find `count` free clusters by scanning the FAT. Returns cluster numbers.
    fn find_free_clusters(&mut self, count: u32) -> Result<Vec<u32>, FilesystemError> {
        let total_entries = self.total_clusters as u32 + 2;
        let mut free = Vec::with_capacity(count as usize);

        let start = self.next_free_hint.max(2);
        for cluster in start..total_entries {
            if self.read_fat_entry_single(cluster)? == 0 {
                free.push(cluster);
                if free.len() == count as usize {
                    self.next_free_hint = cluster + 1;
                    return Ok(free);
                }
            }
        }
        for cluster in 2..start {
            if self.read_fat_entry_single(cluster)? == 0 {
                free.push(cluster);
                if free.len() == count as usize {
                    self.next_free_hint = cluster + 1;
                    return Ok(free);
                }
            }
        }

        Err(FilesystemError::DiskFull(format!(
            "need {} free clusters, found {}",
            count,
            free.len()
        )))
    }

    /// Allocate a chain of clusters. Returns the first cluster number.
    fn allocate_cluster_chain(&mut self, count: u32) -> Result<u32, FilesystemError> {
        if count == 0 {
            return Ok(0);
        }
        let clusters = self.find_free_clusters(count)?;
        let eoc = end_of_chain_marker(self.fat_type);

        // Chain them together
        for i in 0..clusters.len() {
            let next = if i + 1 < clusters.len() {
                clusters[i + 1]
            } else {
                eoc
            };
            self.write_fat_entry_disk(clusters[i], next)?;
        }

        Ok(clusters[0])
    }

    /// Free a cluster chain starting at `start`.
    fn free_cluster_chain(&mut self, start: u32) -> Result<(), FilesystemError> {
        let mut cluster = start;
        let mut count = 0u32;
        loop {
            if cluster < 2 || count > self.total_clusters as u32 {
                break;
            }
            let next = self.next_cluster(cluster)?;
            self.write_fat_entry_disk(cluster, 0)?;
            count += 1;
            match next {
                Some(n) => cluster = n,
                None => break,
            }
        }
        Ok(())
    }

    /// Write data to a cluster.
    fn write_cluster_data(&mut self, cluster: u32, data: &[u8]) -> Result<(), FilesystemError> {
        let offset = self.cluster_offset(cluster);
        self.reader.seek(SeekFrom::Start(offset))?;
        self.reader.write_all(data)?;
        Ok(())
    }

    /// Count free clusters by scanning FAT.
    fn count_free_clusters(&mut self) -> Result<u32, FilesystemError> {
        let fat_data = self.read_fat_table()?;
        let total_entries = self.total_clusters as u32 + 2;
        let mut free = 0u32;
        for cluster in 2..total_entries {
            if read_fat_entry(&fat_data, cluster, self.fat_type) == 0 {
                free += 1;
            }
        }
        Ok(free)
    }

    /// Generate an 8.3 short name from a long name, handling collisions.
    /// `existing_sfns` contains the 11-byte short names already present in the directory.
    fn generate_short_name(long_name: &str, existing_sfns: &HashSet<[u8; 11]>) -> [u8; 11] {
        let upper = long_name.to_uppercase();
        // Split name and extension
        let (base, ext) = if let Some(dot_pos) = upper.rfind('.') {
            (&upper[..dot_pos], &upper[dot_pos + 1..])
        } else {
            (upper.as_str(), "")
        };

        // Strip forbidden characters and leading/trailing spaces/dots
        let clean_base: String = base
            .chars()
            .filter(|c| !FAT_SFN_FORBIDDEN.contains(c) && *c != ' ' && *c != '.')
            .collect();
        let clean_ext: String = ext
            .chars()
            .filter(|c| !FAT_SFN_FORBIDDEN.contains(c) && *c != ' ' && *c != '.')
            .take(3)
            .collect();

        // Build candidate without numeric tail first
        let base_part: String = clean_base.chars().take(8).collect();
        let mut sfn = [b' '; 11];

        // The alias is an OEM-code-page name: raw UTF-8 bytes put CJK names
        // behind the 0xE5 deleted marker and showed garbage under DOS.
        let oem = |c: char| -> u8 {
            if c.is_ascii() {
                c as u8
            } else {
                b'_'
            }
        };
        let fill_sfn = |sfn: &mut [u8; 11], name: &str, ext: &str| {
            for (i, c) in name.chars().take(8).enumerate() {
                sfn[i] = oem(c);
            }
            for (i, c) in ext.chars().take(3).enumerate() {
                sfn[8 + i] = oem(c);
            }
            if sfn[0] == 0xE5 {
                sfn[0] = 0x05;
            }
        };

        // Try without numeric tail
        fill_sfn(&mut sfn, &base_part, &clean_ext);
        if !existing_sfns.contains(&sfn) {
            return sfn;
        }

        // Try with ~1 through ~999999
        for n in 1..1000000u32 {
            let tail = format!("~{n}");
            let max_base = 8 - tail.len();
            let truncated: String = clean_base.chars().take(max_base).collect();
            let candidate = format!("{truncated}{tail}");
            sfn = [b' '; 11];
            fill_sfn(&mut sfn, &candidate, &clean_ext);
            if !existing_sfns.contains(&sfn) {
                return sfn;
            }
        }

        // Fallback (should never happen in practice)
        sfn
    }

    /// Collect existing short names in a directory.
    fn collect_existing_sfns(&self, dir_data: &[u8]) -> HashSet<[u8; 11]> {
        let mut sfns = HashSet::new();
        let num_entries = dir_data.len() / DIR_ENTRY_SIZE;
        for i in 0..num_entries {
            let off = i * DIR_ENTRY_SIZE;
            if dir_data[off] == 0x00 || dir_data[off] == 0xE5 {
                continue;
            }
            let attr = dir_data[off + 11];
            if attr == ATTR_LONG_NAME || (attr & ATTR_VOLUME_ID) != 0 {
                continue;
            }
            let mut sfn = [0u8; 11];
            sfn.copy_from_slice(&dir_data[off..off + 11]);
            sfns.insert(sfn);
        }
        sfns
    }

    /// Check if a name already exists in a directory (case-insensitive).
    fn name_exists_in_dir(&self, dir_data: &[u8], name: &str) -> bool {
        let entries = self.parse_directory(dir_data, "/");
        entries.iter().any(|e| e.name.eq_ignore_ascii_case(name))
    }

    /// Find contiguous free slots in directory data.
    /// Returns the byte offset of the first free slot, or None if not enough space.
    fn find_free_dir_slots(dir_data: &[u8], slots_needed: usize) -> Option<usize> {
        let num_entries = dir_data.len() / DIR_ENTRY_SIZE;
        let mut consecutive = 0usize;
        let mut start = 0usize;

        for i in 0..num_entries {
            let off = i * DIR_ENTRY_SIZE;
            if dir_data[off] == 0x00 || dir_data[off] == 0xE5 {
                if consecutive == 0 {
                    start = off;
                }
                consecutive += 1;
                if consecutive >= slots_needed {
                    return Some(start);
                }
                // If we hit end-of-dir marker (0x00), all subsequent slots are free too
                if dir_data[off] == 0x00 {
                    let remaining = num_entries - i;
                    if consecutive + remaining > slots_needed {
                        return Some(start);
                    }
                }
            } else {
                consecutive = 0;
            }
        }
        None
    }

    /// Build LFN + SFN directory entries for a new file/directory.
    /// Returns the raw bytes (multiple of 32) to write into the directory.
    ///
    /// `mtime_secs = Some(secs)` stamps that Unix time into the DOS date/time
    /// fields (from an import that carried the source's mtime through); `None`
    /// stamps `now` (a fresh new file, or a rename which keeps its behaviour).
    fn build_dir_entries(
        name: &str,
        sfn: &[u8; 11],
        attr: u8,
        first_cluster: u32,
        file_size: u32,
        mtime_secs: Option<u64>,
    ) -> Vec<u8> {
        let (date, time) = match mtime_secs {
            Some(s) => disk_core::times::unix_to_dos_local(s),
            None => current_fat_datetime(),
        };
        let checksum = lfn_checksum(sfn);

        // Determine if LFN is needed
        let needs_lfn = name.len() > 11
            || name.contains(|c: char| c.is_lowercase() || FAT_LFN_FORBIDDEN.contains(&c))
            || {
                // Check if the name differs from the SFN
                let sfn_name = build_short_name(&sfn[0..8], &sfn[8..11]);
                !name.eq_ignore_ascii_case(&sfn_name)
            };

        let mut entries = Vec::new();

        if needs_lfn {
            let ucs2 = encode_ucs2_lfn(name);
            // LFN entries hold 13 chars each
            let lfn_count = ucs2.len().div_ceil(13);
            // Pad to full 13-char slots
            let mut padded = ucs2;
            while padded.len() < lfn_count * 13 {
                padded.push(0xFFFF);
            }

            // Write LFN entries in reverse order
            for seq in (0..lfn_count).rev() {
                let mut entry = [0u8; 32];
                let seq_num = (seq + 1) as u8;
                entry[0] = if seq == lfn_count - 1 {
                    seq_num | 0x40
                } else {
                    seq_num
                };
                entry[11] = ATTR_LONG_NAME;
                entry[13] = checksum;
                // Bytes 26-27 must be 0 for LFN

                let base = seq * 13;
                // Chars 1-5 → bytes 1-10
                for j in 0..5 {
                    let c = padded[base + j];
                    entry[1 + j * 2] = c as u8;
                    entry[2 + j * 2] = (c >> 8) as u8;
                }
                // Chars 6-11 → bytes 14-25
                for j in 0..6 {
                    let c = padded[base + 5 + j];
                    entry[14 + j * 2] = c as u8;
                    entry[15 + j * 2] = (c >> 8) as u8;
                }
                // Chars 12-13 → bytes 28-31
                for j in 0..2 {
                    let c = padded[base + 11 + j];
                    entry[28 + j * 2] = c as u8;
                    entry[29 + j * 2] = (c >> 8) as u8;
                }

                entries.extend_from_slice(&entry);
            }
        }

        // SFN entry
        let mut sfn_entry = [0u8; 32];
        sfn_entry[0..11].copy_from_slice(sfn);
        sfn_entry[11] = attr;
        // Creation time/date (bytes 14-17)
        sfn_entry[14] = time as u8;
        sfn_entry[15] = (time >> 8) as u8;
        sfn_entry[16] = date as u8;
        sfn_entry[17] = (date >> 8) as u8;
        // Last access date (bytes 18-19)
        sfn_entry[18] = date as u8;
        sfn_entry[19] = (date >> 8) as u8;
        // First cluster high (bytes 20-21)
        sfn_entry[20] = ((first_cluster >> 16) & 0xFF) as u8;
        sfn_entry[21] = ((first_cluster >> 24) & 0xFF) as u8;
        // Modification time/date (bytes 22-25)
        sfn_entry[22] = time as u8;
        sfn_entry[23] = (time >> 8) as u8;
        sfn_entry[24] = date as u8;
        sfn_entry[25] = (date >> 8) as u8;
        // First cluster low (bytes 26-27)
        sfn_entry[26] = (first_cluster & 0xFF) as u8;
        sfn_entry[27] = ((first_cluster >> 8) & 0xFF) as u8;
        // File size (bytes 28-31)
        sfn_entry[28..32].copy_from_slice(&file_size.to_le_bytes());

        entries.extend_from_slice(&sfn_entry);
        entries
    }

    /// Add directory entries to a parent directory.
    /// For FAT12/16 root: writes to the fixed root directory area.
    /// For FAT32 or subdirectories: writes to cluster chain, allocating new clusters if needed.
    fn add_to_directory(
        &mut self,
        parent: &FileEntry,
        entry_bytes: &[u8],
    ) -> Result<(), FilesystemError> {
        let slots_needed = entry_bytes.len() / DIR_ENTRY_SIZE;

        if parent.path == "/" && self.fat_type != FatType::Fat32 {
            // FAT12/16 fixed root directory
            let mut dir_data = self.read_root_directory()?;
            match Self::find_free_dir_slots(&dir_data, slots_needed) {
                Some(offset) => {
                    dir_data[offset..offset + entry_bytes.len()].copy_from_slice(entry_bytes);
                    // Write back
                    let root_start =
                        self.reserved_sectors + (self.num_fats as u64 * self.sectors_per_fat);
                    let abs_offset = self.sector_offset(root_start);
                    self.reader.seek(SeekFrom::Start(abs_offset))?;
                    self.reader.write_all(&dir_data)?;
                    Ok(())
                }
                None => Err(FilesystemError::DiskFull("root directory is full".into())),
            }
        } else {
            // Cluster-based directory
            let start_cluster = parent.location as u32;
            if start_cluster < 2 {
                return Err(FilesystemError::InvalidData(
                    "invalid parent directory cluster".into(),
                ));
            }

            let mut dir_data = self.read_cluster_chain(start_cluster)?;
            match Self::find_free_dir_slots(&dir_data, slots_needed) {
                Some(offset) => {
                    dir_data[offset..offset + entry_bytes.len()].copy_from_slice(entry_bytes);
                    // Write back the modified clusters
                    self.write_cluster_chain(start_cluster, &dir_data)?;
                    Ok(())
                }
                None => {
                    // Need to allocate a new cluster for the directory
                    let new_cluster = self.allocate_cluster_chain(1)?;
                    // Zero out the new cluster
                    let cluster_size = self.cluster_size() as usize;
                    let zeros = vec![0u8; cluster_size];
                    self.write_cluster_data(new_cluster, &zeros)?;

                    // Append to the chain
                    let mut last = start_cluster;
                    while let Some(next) = self.next_cluster(last)? {
                        last = next;
                    }
                    self.write_fat_entry_disk(last, new_cluster)?;

                    // Re-read and try again
                    let mut dir_data = self.read_cluster_chain(start_cluster)?;
                    match Self::find_free_dir_slots(&dir_data, slots_needed) {
                        Some(offset) => {
                            dir_data[offset..offset + entry_bytes.len()]
                                .copy_from_slice(entry_bytes);
                            self.write_cluster_chain(start_cluster, &dir_data)?;
                            Ok(())
                        }
                        None => Err(FilesystemError::DiskFull(
                            "could not add directory entry".into(),
                        )),
                    }
                }
            }
        }
    }

    /// Write data back to a cluster chain (assumes chain is already allocated and long enough).
    fn write_cluster_chain(
        &mut self,
        start_cluster: u32,
        data: &[u8],
    ) -> Result<(), FilesystemError> {
        let cluster_size = self.cluster_size() as usize;
        let mut cluster = start_cluster;
        let mut offset = 0usize;
        let mut count = 0u32;

        while offset < data.len() {
            if cluster < 2 || count > self.total_clusters as u32 {
                break;
            }
            let end = (offset + cluster_size).min(data.len());
            let abs_offset = self.cluster_offset(cluster);
            self.reader.seek(SeekFrom::Start(abs_offset))?;
            self.reader.write_all(&data[offset..end])?;
            // Pad with zeros if partial cluster
            if end - offset < cluster_size {
                let padding = vec![0u8; cluster_size - (end - offset)];
                self.reader.write_all(&padding)?;
            }
            offset = end;
            count += 1;
            match self.next_cluster(cluster)? {
                Some(next) => cluster = next,
                None => break,
            }
        }
        Ok(())
    }

    /// Remove directory entries (SFN + any preceding LFN entries) for the given entry.
    fn remove_dir_entries(
        &mut self,
        parent: &FileEntry,
        entry: &FileEntry,
    ) -> Result<(), FilesystemError> {
        let is_root_fat16 = parent.path == "/" && self.fat_type != FatType::Fat32;

        let (mut dir_data, write_back) = if is_root_fat16 {
            let data = self.read_root_directory()?;
            (data, None) // None means root directory
        } else {
            let cluster = parent.location as u32;
            let data = self.read_cluster_chain(cluster)?;
            (data, Some(cluster))
        };

        // Find the SFN entry matching this FileEntry
        let num_entries = dir_data.len() / DIR_ENTRY_SIZE;
        let mut found_off = None;
        let mut lfn_parts: Vec<(u8, String)> = Vec::new();

        for i in 0..num_entries {
            let off = i * DIR_ENTRY_SIZE;
            if dir_data[off] == 0x00 {
                break;
            }
            if dir_data[off] == 0xE5 {
                lfn_parts.clear();
                continue;
            }

            let attr = dir_data[off + 11];
            if attr == ATTR_LONG_NAME {
                let seq = dir_data[off] & 0x3F;
                if dir_data[off] & 0x40 != 0 {
                    lfn_parts.clear();
                }
                // Decode LFN chars
                let chars: Vec<u16> = vec![
                    u16::from_le_bytes([dir_data[off + 1], dir_data[off + 2]]),
                    u16::from_le_bytes([dir_data[off + 3], dir_data[off + 4]]),
                    u16::from_le_bytes([dir_data[off + 5], dir_data[off + 6]]),
                    u16::from_le_bytes([dir_data[off + 7], dir_data[off + 8]]),
                    u16::from_le_bytes([dir_data[off + 9], dir_data[off + 10]]),
                    u16::from_le_bytes([dir_data[off + 14], dir_data[off + 15]]),
                    u16::from_le_bytes([dir_data[off + 16], dir_data[off + 17]]),
                    u16::from_le_bytes([dir_data[off + 18], dir_data[off + 19]]),
                    u16::from_le_bytes([dir_data[off + 20], dir_data[off + 21]]),
                    u16::from_le_bytes([dir_data[off + 22], dir_data[off + 23]]),
                    u16::from_le_bytes([dir_data[off + 24], dir_data[off + 25]]),
                    u16::from_le_bytes([dir_data[off + 28], dir_data[off + 29]]),
                    u16::from_le_bytes([dir_data[off + 30], dir_data[off + 31]]),
                ];
                let part: String = chars
                    .into_iter()
                    .take_while(|&c| c != 0x0000 && c != 0xFFFF)
                    .flat_map(|c| std::char::from_u32(c as u32))
                    .collect();
                lfn_parts.push((seq, part));
                continue;
            }
            if (attr & ATTR_VOLUME_ID) != 0 {
                lfn_parts.clear();
                continue;
            }

            // SFN entry — check if it matches
            let name_bytes = &dir_data[off..off + 8];
            let ext_bytes = &dir_data[off + 8..off + 11];
            let short_name = build_short_name(name_bytes, ext_bytes);

            let long_name = if !lfn_parts.is_empty() {
                lfn_parts.sort_by_key(|&(seq, _)| seq);
                let name: String = lfn_parts.iter().map(|(_, s)| s.as_str()).collect();
                lfn_parts.clear();
                name
            } else {
                lfn_parts.clear();
                String::new()
            };

            let display_name = if !long_name.is_empty() {
                &long_name
            } else {
                &short_name
            };

            let cluster_hi = dirent_hi_word(dir_data[off + 20], dir_data[off + 21], self.fat_type);
            let cluster_lo = u16::from_le_bytes([dir_data[off + 26], dir_data[off + 27]]) as u32;
            let cluster = (cluster_hi << 16) | cluster_lo;

            if display_name == &entry.name && cluster == entry.location as u32 {
                found_off = Some(off);
                break;
            }
        }

        let sfn_off = found_off.ok_or_else(|| {
            FilesystemError::NotFound(format!("entry '{}' not found in parent", entry.name))
        })?;

        // Mark SFN entry as deleted
        dir_data[sfn_off] = 0xE5;

        // Mark preceding LFN entries as deleted (walk backwards)
        let mut j = (sfn_off / DIR_ENTRY_SIZE).wrapping_sub(1);
        loop {
            if j >= num_entries {
                break;
            }
            let off = j * DIR_ENTRY_SIZE;
            if dir_data[off] == 0xE5 || dir_data[off] == 0x00 {
                break;
            }
            let attr = dir_data[off + 11];
            if attr != ATTR_LONG_NAME {
                break;
            }
            dir_data[off] = 0xE5;
            j = j.wrapping_sub(1);
        }

        // Write directory data back
        match write_back {
            None => {
                let root_start =
                    self.reserved_sectors + (self.num_fats as u64 * self.sectors_per_fat);
                let abs_offset = self.sector_offset(root_start);
                self.reader.seek(SeekFrom::Start(abs_offset))?;
                self.reader.write_all(&dir_data)?;
            }
            Some(cluster) => {
                self.write_cluster_chain(cluster, &dir_data)?;
            }
        }

        Ok(())
    }

    /// Update FAT32 FSInfo sector (free count and next free hint).
    fn update_fsinfo(&mut self) -> Result<(), FilesystemError> {
        if self.fat_type != FatType::Fat32 {
            return Ok(());
        }

        // Read boot sector to get FSInfo sector number
        self.reader.seek(SeekFrom::Start(self.partition_offset))?;
        let mut bpb = [0u8; 512];
        self.reader.read_exact(&mut bpb)?;

        let fsinfo_sector = u16::from_le_bytes([bpb[48], bpb[49]]);
        if fsinfo_sector == 0 || fsinfo_sector as u64 >= self.reserved_sectors {
            return Ok(());
        }

        let fsinfo_offset = self.sector_offset(fsinfo_sector as u64);
        self.reader.seek(SeekFrom::Start(fsinfo_offset))?;
        let mut fsinfo = [0u8; 512];
        self.reader.read_exact(&mut fsinfo)?;

        // Validate signatures
        let sig1 = u32::from_le_bytes(fsinfo[0..4].try_into().unwrap());
        let sig2 = u32::from_le_bytes(fsinfo[484..488].try_into().unwrap());
        if sig1 != 0x41615252 || sig2 != 0x61417272 {
            return Ok(()); // Not a valid FSInfo sector
        }

        // Count free clusters
        let free_count = self.count_free_clusters()?;
        fsinfo[488..492].copy_from_slice(&free_count.to_le_bytes());

        // Find next free cluster hint
        let fat_data = self.read_fat_table()?;
        let total_entries = self.total_clusters as u32 + 2;
        let mut next_free = 0xFFFF_FFFFu32;
        for cluster in 2..total_entries {
            if read_fat_entry(&fat_data, cluster, self.fat_type) == 0 {
                next_free = cluster;
                break;
            }
        }
        fsinfo[492..496].copy_from_slice(&next_free.to_le_bytes());

        // Write back
        self.reader.seek(SeekFrom::Start(fsinfo_offset))?;
        self.reader.write_all(&fsinfo)?;

        Ok(())
    }
}

/// Validate a filename for FAT LFN rules.
fn validate_fat_name(name: &str) -> Result<(), FilesystemError> {
    if name.is_empty() {
        return Err(FilesystemError::InvalidData(
            "filename is empty — pick a non-blank name".into(),
        ));
    }
    let char_count = name.chars().count();
    if char_count > 255 {
        return Err(FilesystemError::InvalidData(format!(
            "filename is too long ({char_count} chars); FAT allows up to 255 — shorten the name"
        )));
    }
    for c in name.chars() {
        if FAT_LFN_FORBIDDEN.contains(&c) {
            return Err(FilesystemError::InvalidData(format!(
                "filename contains '{c}', which FAT does not allow \
                 (forbidden: \" * / : < > ? \\ |) — rename the file"
            )));
        }
        if (c as u32) < 0x20 {
            return Err(FilesystemError::InvalidData(format!(
                "filename contains a control character (U+{:04X}); \
                 FAT disallows control codes — rename the file",
                c as u32
            )));
        }
    }
    if disk_core::name_legalize::is_dos_device_name(name) {
        return Err(FilesystemError::InvalidData(format!(
            "'{name}' is a reserved DOS/Windows device name — rename the file"
        )));
    }
    if name.ends_with(' ') || name.ends_with('.') {
        return Err(FilesystemError::InvalidData(
            "filename ends with a space or '.' — FAT strips trailing spaces/dots; \
             remove the trailing character and try again"
                .into(),
        ));
    }
    Ok(())
}

impl<R: Read + Write + Seek + Send> EditableFilesystem for FatFilesystem<R> {
    fn as_filesystem(&self) -> &dyn disk_core::filesystem::Filesystem {
        self
    }
    fn as_filesystem_mut(&mut self) -> &mut dyn disk_core::filesystem::Filesystem {
        self
    }
    fn repair(&mut self) -> Result<disk_core::fsck::RepairReport, FilesystemError> {
        crate::fat_fsck::repair_fat(self)
    }

    fn create_file(
        &mut self,
        parent: &FileEntry,
        name: &str,
        data: &mut dyn std::io::Read,
        data_len: u64,
        options: &CreateFileOptions,
    ) -> Result<FileEntry, FilesystemError> {
        validate_fat_name(name)?;
        // The directory entry's size field is 32 bits; past it the entry would
        // silently describe the low bytes of the length.
        if data_len > u32::MAX as u64 {
            return Err(FilesystemError::InvalidData(format!(
                "'{name}' is {data_len} bytes; a FAT file cannot exceed 4 GiB - 1"
            )));
        }

        let (existing_sfns, dir_data_for_sfn);
        if options.skip_name_checks {
            existing_sfns = std::collections::HashSet::new();
            dir_data_for_sfn = None;
        } else {
            let dir_data = if parent.path == "/" && self.fat_type != FatType::Fat32 {
                self.read_root_directory()?
            } else {
                self.read_cluster_chain(parent.location as u32)?
            };
            if self.name_exists_in_dir(&dir_data, name) {
                return Err(FilesystemError::AlreadyExists(name.to_string()));
            }
            let sfns = self.collect_existing_sfns(&dir_data);
            self.sfn_cache.insert(parent.path.clone(), sfns.clone());
            existing_sfns = sfns;
            dir_data_for_sfn = Some(dir_data);
        }
        let _ = dir_data_for_sfn;

        // Allocate clusters for file data
        let cluster_size = self.cluster_size() as usize;
        let clusters_needed = if data_len == 0 {
            0
        } else {
            (data_len as usize).div_ceil(cluster_size) as u32
        };

        let first_cluster = if clusters_needed > 0 {
            self.allocate_cluster_chain(clusters_needed)?
        } else {
            0
        };

        // Write file data to clusters (skipped when skip_data_write is
        // set — caller only needs the FAT chain, not the content).
        if clusters_needed > 0 && !options.skip_data_write {
            let mut cluster = first_cluster;
            let mut remaining = data_len as usize;
            let mut buf = vec![0u8; cluster_size];
            loop {
                if cluster < 2 || remaining == 0 {
                    break;
                }
                let to_read = remaining.min(cluster_size);
                buf.fill(0);
                let mut total_read = 0;
                while total_read < to_read {
                    match data.read(&mut buf[total_read..to_read]) {
                        Ok(0) => break,
                        Ok(n) => total_read += n,
                        Err(e) => return Err(FilesystemError::Io(e)),
                    }
                }
                self.write_cluster_data(cluster, &buf)?;
                remaining -= to_read;
                match self.next_cluster(cluster)? {
                    Some(next) => cluster = next,
                    None => break,
                }
            }
        }

        // Generate SFN and build directory entries. Carry RO/HID/SYS/ARC from
        // the caller (the cross-image copy engine) when present; default to
        // Archive for brand-new files. Mask off structural bits so a stray
        // directory / volume-id bit can never be stamped onto a file.
        let sfn = if options.skip_name_checks {
            let handed_out = self.sfn_cache.entry(parent.path.clone()).or_default();
            let sfn = Self::generate_short_name(name, handed_out);
            handed_out.insert(sfn);
            sfn
        } else {
            let sfn = Self::generate_short_name(name, &existing_sfns);
            self.sfn_cache
                .entry(parent.path.clone())
                .or_default()
                .insert(sfn);
            sfn
        };
        let attr = options
            .dos_attributes
            .map(|a| (a as u8) & 0x27)
            .unwrap_or(ATTR_ARCHIVE);
        let mtime = options.unix_times.map(|t| t.mtime_or_now());
        let entry_bytes =
            Self::build_dir_entries(name, &sfn, attr, first_cluster, data_len as u32, mtime);

        self.add_to_directory(parent, &entry_bytes)?;
        if !options.skip_fsinfo_update {
            self.update_fsinfo()?;
        }

        let path = if parent.path == "/" {
            format!("/{name}")
        } else {
            format!("{}/{name}", parent.path)
        };

        let mut file_entry =
            FileEntry::new_file(name.to_string(), path, data_len, first_cluster as u64);
        let (date, time) = match mtime {
            Some(s) => disk_core::times::unix_to_dos_local(s),
            None => current_fat_datetime(),
        };
        file_entry.modified = Some(format_fat_datetime(date, time));
        file_entry.modified_unix = disk_core::times::dos_local_to_unix(date, time);

        Ok(file_entry)
    }

    fn create_directory(
        &mut self,
        parent: &FileEntry,
        name: &str,
        options: &CreateDirectoryOptions,
    ) -> Result<FileEntry, FilesystemError> {
        validate_fat_name(name)?;

        let dir_data = if parent.path == "/" && self.fat_type != FatType::Fat32 {
            self.read_root_directory()?
        } else {
            self.read_cluster_chain(parent.location as u32)?
        };

        if self.name_exists_in_dir(&dir_data, name) {
            return Err(FilesystemError::AlreadyExists(name.to_string()));
        }

        // Allocate 1 cluster for the new directory
        let new_cluster = self.allocate_cluster_chain(1)?;

        // Initialize directory with . and .. entries
        let cluster_size = self.cluster_size() as usize;
        let mut new_dir = vec![0u8; cluster_size];
        let mtime = options.unix_times.map(|t| t.mtime_or_now());
        let (date, time) = match mtime {
            Some(s) => disk_core::times::unix_to_dos_local(s),
            None => current_fat_datetime(),
        };

        // . entry
        new_dir[0..11].copy_from_slice(b".          ");
        new_dir[11] = ATTR_DIRECTORY;
        new_dir[14] = time as u8;
        new_dir[15] = (time >> 8) as u8;
        new_dir[16] = date as u8;
        new_dir[17] = (date >> 8) as u8;
        new_dir[22] = time as u8;
        new_dir[23] = (time >> 8) as u8;
        new_dir[24] = date as u8;
        new_dir[25] = (date >> 8) as u8;
        new_dir[20] = ((new_cluster >> 16) & 0xFF) as u8;
        new_dir[21] = ((new_cluster >> 24) & 0xFF) as u8;
        new_dir[26] = (new_cluster & 0xFF) as u8;
        new_dir[27] = ((new_cluster >> 8) & 0xFF) as u8;

        // .. entry
        let parent_cluster = if parent.path == "/" {
            0u32
        } else {
            parent.location as u32
        };
        new_dir[32..43].copy_from_slice(b"..         ");
        new_dir[43] = ATTR_DIRECTORY;
        new_dir[46] = time as u8;
        new_dir[47] = (time >> 8) as u8;
        new_dir[48] = date as u8;
        new_dir[49] = (date >> 8) as u8;
        new_dir[54] = time as u8;
        new_dir[55] = (time >> 8) as u8;
        new_dir[56] = date as u8;
        new_dir[57] = (date >> 8) as u8;
        new_dir[52] = ((parent_cluster >> 16) & 0xFF) as u8;
        new_dir[53] = ((parent_cluster >> 24) & 0xFF) as u8;
        new_dir[58] = (parent_cluster & 0xFF) as u8;
        new_dir[59] = ((parent_cluster >> 8) & 0xFF) as u8;

        self.write_cluster_data(new_cluster, &new_dir)?;

        // Add entry in parent directory
        let existing_sfns = self.collect_existing_sfns(&dir_data);
        let sfn = Self::generate_short_name(name, &existing_sfns);
        self.sfn_cache
            .entry(parent.path.clone())
            .or_default()
            .insert(sfn);
        let entry_bytes =
            Self::build_dir_entries(name, &sfn, ATTR_DIRECTORY, new_cluster, 0, mtime);

        self.add_to_directory(parent, &entry_bytes)?;
        self.update_fsinfo()?;

        let path = if parent.path == "/" {
            format!("/{name}")
        } else {
            format!("{}/{name}", parent.path)
        };

        let mut dir_entry = FileEntry::new_directory(name.to_string(), path, new_cluster as u64);
        dir_entry.modified = Some(format_fat_datetime(date, time));
        dir_entry.modified_unix = disk_core::times::dos_local_to_unix(date, time);

        Ok(dir_entry)
    }

    fn delete_entry(
        &mut self,
        parent: &FileEntry,
        entry: &FileEntry,
    ) -> Result<(), FilesystemError> {
        // If it's a directory, check that it's empty
        if entry.is_directory() {
            let children = self.list_directory(entry)?;
            if !children.is_empty() {
                return Err(FilesystemError::InvalidData(format!(
                    "directory '{}' is not empty",
                    entry.name
                )));
            }
        }

        // Remove directory entries (SFN + LFN)
        self.remove_dir_entries(parent, entry)?;

        // Free cluster chain
        if entry.location >= 2 {
            self.free_cluster_chain(entry.location as u32)?;
        }

        self.update_fsinfo()?;
        Ok(())
    }

    /// Rename an entry in place: the file/dir keeps its start cluster, size,
    /// and attributes (only its directory entry's name changes), so no data is
    /// copied and a directory's `.`/`..` and contents are untouched. New LFN +
    /// SFN entries are added for `new_name`, then the old entries removed —
    /// add-then-remove so a failure mid-way never orphans the file's data.
    fn rename(
        &mut self,
        parent: &FileEntry,
        entry: &FileEntry,
        new_name: &str,
    ) -> Result<(), FilesystemError> {
        if new_name == entry.name {
            return Ok(());
        }
        validate_fat_name(new_name)?;

        let dir_data = if parent.path == "/" && self.fat_type != FatType::Fat32 {
            self.read_root_directory()?
        } else {
            self.read_cluster_chain(parent.location as u32)?
        };
        // Reject a collision with a *different* entry; a case-only rename
        // (e.g. "readme" -> "README") still resolves to the same entry, so
        // allow it when the names match case-insensitively.
        if !new_name.eq_ignore_ascii_case(&entry.name)
            && self.name_exists_in_dir(&dir_data, new_name)
        {
            return Err(FilesystemError::AlreadyExists(new_name.to_string()));
        }

        // Preserve the entry's identity: same start cluster + size, and its
        // attribute byte (forcing the directory bit for a directory).
        let cluster = entry.location as u32;
        let size = entry.size as u32;
        let attr = if entry.is_directory() {
            ATTR_DIRECTORY
        } else {
            entry
                .dos_attributes
                .map(|a| (a as u8) & 0x27)
                .unwrap_or(ATTR_ARCHIVE)
        };

        let existing_sfns = self.collect_existing_sfns(&dir_data);
        let sfn = Self::generate_short_name(new_name, &existing_sfns);
        self.sfn_cache
            .entry(parent.path.clone())
            .or_default()
            .insert(sfn);
        let entry_bytes = Self::build_dir_entries(new_name, &sfn, attr, cluster, size, None);

        // Add the new name first, then remove the old (matched by old name +
        // cluster, so the just-added new entry is never the one removed).
        self.add_to_directory(parent, &entry_bytes)?;
        self.remove_dir_entries(parent, entry)?;
        Ok(())
    }

    fn set_dos_attributes(
        &mut self,
        parent: &FileEntry,
        entry: &FileEntry,
        attrs: u16,
    ) -> Result<(), FilesystemError> {
        if entry.is_directory() {
            // The directory bit is structural; changing the rest of a
            // directory's attributes is legal but not what any caller here
            // means, and getting it wrong corrupts the tree.
            return Err(FilesystemError::Unsupported(
                "attributes on a directory are not editable".into(),
            ));
        }
        // Mask to the user-settable bits. Directory (0x10) and volume-id (0x08)
        // describe what the entry *is*; accepting them from a caller would let
        // an attribute edit turn a file into something else.
        let attr = (attrs as u8) & 0x27;

        // Patched in place rather than re-added. `rename`'s add-then-remove
        // works because the names differ, so the removal can tell the two
        // records apart - here the name is unchanged, and the removal took out
        // the record that had just been added, silently leaving the old
        // attributes in place.
        let is_root_fat16 = parent.path == "/" && self.fat_type != FatType::Fat32;
        let (mut dir_data, write_back) = if is_root_fat16 {
            (self.read_root_directory()?, None)
        } else {
            let cluster = parent.location as u32;
            (self.read_cluster_chain(cluster)?, Some(cluster))
        };

        let num_entries = dir_data.len() / DIR_ENTRY_SIZE;
        let mut target = None;
        for i in 0..num_entries {
            let off = i * DIR_ENTRY_SIZE;
            if dir_data[off] == 0x00 {
                break;
            }
            if dir_data[off] == 0xE5 || dir_data[off + 11] == ATTR_LONG_NAME {
                continue;
            }
            let lo = u16::from_le_bytes([dir_data[off + 26], dir_data[off + 27]]) as u32;
            let hi = dirent_hi_word(dir_data[off + 20], dir_data[off + 21], self.fat_type);
            let cluster = (hi << 16) | lo;
            let size = u32::from_le_bytes([
                dir_data[off + 28],
                dir_data[off + 29],
                dir_data[off + 30],
                dir_data[off + 31],
            ]);
            if cluster != entry.location as u32 || size != entry.size as u32 {
                continue;
            }
            // An empty file has no start cluster, so cluster+size cannot
            // identify it on its own - two empty files look identical. Fall
            // back to the 8.3 name for those.
            if cluster == 0 {
                let sfn = build_short_name(&dir_data[off..off + 8], &dir_data[off + 8..off + 11]);
                if !sfn.eq_ignore_ascii_case(&entry.name) {
                    continue;
                }
            }
            target = Some(off);
            break;
        }
        let off = target.ok_or_else(|| {
            FilesystemError::NotFound(format!("entry '{}' not found in parent", entry.name))
        })?;

        // Keep whatever structural bits the record already had.
        let structural = dir_data[off + 11] & 0x18;
        dir_data[off + 11] = attr | structural;

        match write_back {
            None => {
                let root_start =
                    self.reserved_sectors + (self.num_fats as u64 * self.sectors_per_fat);
                let abs_offset = self.sector_offset(root_start);
                self.reader.seek(SeekFrom::Start(abs_offset))?;
                self.reader.write_all(&dir_data)?;
            }
            Some(cluster) => {
                self.write_cluster_chain(cluster, &dir_data)?;
            }
        }
        Ok(())
    }

    fn sync_metadata(&mut self) -> Result<(), FilesystemError> {
        self.update_fsinfo()?;
        self.reader.flush()?;
        Ok(())
    }

    fn free_space(&mut self) -> Result<u64, FilesystemError> {
        let free_clusters = self.count_free_clusters()?;
        Ok(free_clusters as u64 * self.cluster_size())
    }
}

/// Build a DOS 8.3 short filename from the name and extension bytes.
///
/// FAT short names use OEM codepage encoding (typically CP437). Bytes 0x80-0xFF
/// are decoded using the CP437 table rather than assuming UTF-8.
fn build_short_name(name: &[u8], ext: &[u8]) -> String {
    let name_str = decode_oem_string(name);
    let name_trimmed = name_str.trim_end();
    let ext_str = decode_oem_string(ext);
    let ext_trimmed = ext_str.trim_end();

    if ext_trimmed.is_empty() {
        name_trimmed.to_string()
    } else {
        format!("{name_trimmed}.{ext_trimmed}")
    }
}

/// Decode a byte slice from OEM codepage (CP437) to a UTF-8 String.
///
/// Bytes 0x00-0x7F are ASCII. Bytes 0x80-0xFF are mapped using the standard
/// CP437 table used by DOS and FAT short filenames.
fn decode_oem_string(bytes: &[u8]) -> String {
    bytes.iter().map(|&b| cp437_to_char(b)).collect()
}

/// Map a single CP437 byte to a Unicode character.
pub fn cp437_to_char(b: u8) -> char {
    if b < 0x80 {
        b as char
    } else {
        CP437_HIGH[b as usize - 0x80]
    }
}

/// Map a Unicode character back to its CP437 byte, if it has one.
///
/// The inverse of [`cp437_to_char`], derived from the same table so the two
/// cannot drift. `None` means the character has no CP437 representation — the
/// caller decides whether that is an error or a substitution, since silently
/// replacing it is how a DOS text file quietly stops being what it was.
pub fn char_to_cp437(c: char) -> Option<u8> {
    if (c as u32) < 0x80 {
        return Some(c as u8);
    }
    CP437_HIGH
        .iter()
        .position(|&t| t == c)
        .map(|i| (i + 0x80) as u8)
}

/// CP437 to Unicode mapping for bytes 0x80-0xFF.
#[rustfmt::skip]
const CP437_HIGH: [char; 128] = [
    // 0x80-0x8F
    'Ç','ü','é','â','ä','à','å','ç', 'ê','ë','è','ï','î','ì','Ä','Å',
    // 0x90-0x9F
    'É','æ','Æ','ô','ö','ò','û','ù', 'ÿ','Ö','Ü','¢','£','¥','₧','ƒ',
    // 0xA0-0xAF
    'á','í','ó','ú','ñ','Ñ','ª','º', '¿','⌐','¬','½','¼','¡','«','»',
    // 0xB0-0xBF
    '░','▒','▓','│','┤','╡','╢','╖', '╕','╣','║','╗','╝','╜','╛','┐',
    // 0xC0-0xCF
    '└','┴','┬','├','─','┼','╞','╟', '╚','╔','╩','╦','╠','═','╬','╧',
    // 0xD0-0xDF
    '╨','╤','╥','╙','╘','╒','╓','╫', '╪','┘','┌','█','▄','▌','▐','▀',
    // 0xE0-0xEF
    'α','ß','Γ','π','Σ','σ','µ','τ', 'Φ','Θ','Ω','δ','∞','φ','ε','∩',
    // 0xF0-0xFF
    '≡','±','≥','≤','⌠','⌡','÷','≈', '°','∙','·','√','ⁿ','²','■','\u{00A0}',
];

/// Format a FAT date/time pair as "YYYY-MM-DD HH:MM:SS".
fn format_fat_datetime(date: u16, time: u16) -> String {
    if date == 0 {
        return String::new();
    }
    let day = date & 0x1F;
    let month = (date >> 5) & 0x0F;
    let year = ((date >> 9) & 0x7F) + 1980;
    let second = (time & 0x1F) * 2;
    let minute = (time >> 5) & 0x3F;
    let hour = (time >> 11) & 0x1F;
    format!("{year:04}-{month:02}-{day:02} {hour:02}:{minute:02}:{second:02}")
}

// ---------------------------------------------------------------------------
// CompactFatReader — streaming compacted FAT image
// ---------------------------------------------------------------------------

/// A streaming `Read` that produces a compacted FAT partition image.
///
/// Allocated clusters are packed contiguously from cluster 2 onwards, producing
/// a smaller image where all data is defragmented. Directory entries have their
/// cluster references remapped to match the new layout.
///
/// The virtual image layout is:
///   [ Reserved sectors (boot sector + extras) ]
///   [ FAT table #1 (rebuilt) ]
///   [ FAT table #2 (copy of #1) ]
///   [ Root directory (FAT12/16 only, cluster refs patched) ]
///   [ Data clusters 2, 3, 4, ... packed contiguously ]
pub struct CompactFatReader<R> {
    source: R,
    partition_offset: u64,

    // Pre-built sections
    boot_sector: Vec<u8>,
    fat_tables: Vec<u8>,
    root_dir: Vec<u8>,

    // Cluster mapping
    new_to_old: Vec<u32>,
    old_to_new: HashMap<u32, u32>,
    directory_clusters: HashSet<u32>,
    /// Old cluster numbers belonging to excluded swap/page files (§6 Level-1).
    /// Empty when `keep_swap`. Their allocation is preserved (the file stays
    /// full-size in the packed image) but their content is emitted as zeros.
    swap_clusters: HashSet<u32>,

    // Source geometry (original, for seeking to source clusters)
    src_data_start_abs: u64,
    bytes_per_sector: u64,
    sectors_per_cluster: u64,
    /// Source's total data-cluster count (entries 2..2+total_clusters).
    /// Needed by `into_layout_preserving` to derive free-cluster ranges.
    src_total_clusters: u64,
    /// Source partition's original byte size; equals
    /// `original_total_sectors * bytes_per_sector`.
    src_original_size: u64,

    // Virtual image geometry
    cluster_size: usize,
    fat_offset: u64,
    root_dir_offset: u64,
    data_offset: u64,
    total_size: u64,

    // Streaming state
    position: u64,
    cluster_buf: Vec<u8>,
    cluster_buf_idx: Option<usize>,
}

impl<R: Read + Seek> CompactFatReader<R> {
    /// Create a new compacted FAT reader.
    ///
    /// The constructor reads the BPB and entire FAT table, scans for allocated
    /// clusters, builds the remapping, and pre-computes boot sector, FAT tables,
    /// and root directory bytes.
    pub fn new(source: R, partition_offset: u64) -> Result<(Self, CompactResult), FilesystemError> {
        Self::new_inner(source, partition_offset, false, true)
    }

    /// Like [`new`](Self::new) / [`new_defrag`](Self::new_defrag) but **excludes
    /// swap/page files** (§6 Level-1): allowlisted swap files keep their
    /// allocation (the file stays full-size in the packed image) but their
    /// content is emitted as zeros — gzip/zstd/CHD then crush them. `defrag`
    /// selects the plain-compaction vs. file-contiguous ordering, exactly as the
    /// two constructors above. The desktop sibling of cb-dos's default swap
    /// zeroing (its `/KEEPSWAP` opts back in); see `crusty-backup/src/cbswap.c`.
    pub fn new_excluding_swap(
        source: R,
        partition_offset: u64,
        defrag: bool,
    ) -> Result<(Self, CompactResult), FilesystemError> {
        Self::new_inner(source, partition_offset, defrag, false)
    }

    /// Like [`new`](Self::new) but **defragments**: each file's clusters are
    /// relocated into a contiguous run, walking the directory tree (boot files
    /// `IO.SYS`/`MSDOS.SYS`/`IBMBIO.COM`/`IBMDOS.COM`/`KERNEL.SYS` pinned first so
    /// the volume still boots), with any lost/unreferenced clusters preserved at
    /// the end. The output is the same *size* as plain compaction — only the
    /// cluster ordering changes — so restore is unaffected and produces a
    /// defragmented disk.
    pub fn new_defrag(
        source: R,
        partition_offset: u64,
    ) -> Result<(Self, CompactResult), FilesystemError> {
        Self::new_inner(source, partition_offset, true, true)
    }

    fn new_inner(
        mut source: R,
        partition_offset: u64,
        defrag: bool,
        keep_swap: bool,
    ) -> Result<(Self, CompactResult), FilesystemError> {
        // --- Parse BPB ---
        source.seek(SeekFrom::Start(partition_offset))?;
        let mut bpb = [0u8; 512];
        source
            .read_exact(&mut bpb)
            .map_err(|e| FilesystemError::Parse(format!("cannot read boot sector: {e}")))?;

        if !standard_bpb_usable(&bpb) {
            return Err(FilesystemError::Parse("invalid FAT boot sector".into()));
        }

        let bytes_per_sector = u16::from_le_bytes([bpb[11], bpb[12]]) as u64;
        if bytes_per_sector == 0 || bytes_per_sector > MAX_READ_SECTOR_SIZE {
            return Err(FilesystemError::Parse(format!(
                "invalid bytes per sector: {bytes_per_sector}"
            )));
        }

        let sectors_per_cluster = bpb[13] as u64;
        if sectors_per_cluster == 0 {
            return Err(FilesystemError::Parse(
                "invalid sectors per cluster: 0".into(),
            ));
        }

        let reserved_sectors = u16::from_le_bytes([bpb[14], bpb[15]]) as u64;
        let num_fats = bpb[16] as u64;
        let root_entry_count = u16::from_le_bytes([bpb[17], bpb[18]]);

        let total_sectors_16 = u16::from_le_bytes([bpb[19], bpb[20]]) as u64;
        let total_sectors_32 = u32::from_le_bytes([bpb[32], bpb[33], bpb[34], bpb[35]]) as u64;
        let original_total_sectors = if total_sectors_16 != 0 {
            total_sectors_16
        } else {
            total_sectors_32
        };

        let sectors_per_fat_16 = u16::from_le_bytes([bpb[22], bpb[23]]) as u64;
        let sectors_per_fat_32 = u32::from_le_bytes([bpb[36], bpb[37], bpb[38], bpb[39]]) as u64;
        let original_sectors_per_fat = if sectors_per_fat_16 != 0 {
            sectors_per_fat_16
        } else {
            sectors_per_fat_32
        };

        let root_dir_sectors = (root_entry_count as u64 * 32).div_ceil(bytes_per_sector);
        let original_data_start_sector =
            reserved_sectors + (num_fats * original_sectors_per_fat) + root_dir_sectors;
        let data_sectors = original_total_sectors.saturating_sub(original_data_start_sector);
        let total_clusters = data_sectors / sectors_per_cluster;

        let fat_type = if sectors_per_fat_16 == 0 && root_entry_count == 0 {
            FatType::Fat32
        } else if total_clusters < 4085 {
            FatType::Fat12
        } else if total_clusters < 65525 {
            FatType::Fat16
        } else {
            FatType::Fat32
        };

        let original_root_cluster = if fat_type == FatType::Fat32 {
            u32::from_le_bytes([bpb[44], bpb[45], bpb[46], bpb[47]])
        } else {
            0
        };

        let cluster_size = (bytes_per_sector * sectors_per_cluster) as usize;
        let original_size = original_total_sectors * bytes_per_sector;

        // Absolute byte offset of the data region in the source
        let src_data_start_abs = partition_offset + original_data_start_sector * bytes_per_sector;

        // --- Read entire FAT table ---
        let fat_byte_offset = partition_offset + reserved_sectors * bytes_per_sector;
        source.seek(SeekFrom::Start(fat_byte_offset))?;
        let fat_byte_size = (original_sectors_per_fat * bytes_per_sector) as usize;
        let mut fat_data = vec![0u8; fat_byte_size];
        source.read_exact(&mut fat_data)?;

        // --- Identify allocated clusters ---
        let total_entries = (total_clusters as u32) + 2;
        let mut allocated: Vec<u32> = Vec::new();

        for cluster in 2..total_entries {
            let entry = read_fat_entry(&fat_data, cluster, fat_type);
            if entry != 0 {
                allocated.push(cluster);
            }
        }

        let clusters_used = allocated.len() as u32;

        // --- Defrag: reorder the allocated clusters file-by-file (boot first) ---
        // Same set of clusters, just a contiguous-per-file ordering, so the new
        // image is the same size as plain compaction but defragmented.
        if defrag {
            allocated = build_defrag_order(
                &mut source,
                partition_offset,
                &fat_data,
                fat_type,
                original_root_cluster,
                reserved_sectors,
                num_fats,
                original_sectors_per_fat,
                root_entry_count,
                bytes_per_sector,
                sectors_per_cluster,
                original_data_start_sector,
                cluster_size,
                total_entries,
            )?;
            debug_assert_eq!(allocated.len() as u32, clusters_used);
        }

        // --- Build cluster mapping ---
        let mut old_to_new: HashMap<u32, u32> = HashMap::with_capacity(allocated.len());
        let mut new_to_old: Vec<u32> = Vec::with_capacity(allocated.len());

        for (i, &old_cluster) in allocated.iter().enumerate() {
            let new_cluster = (i as u32) + 2;
            old_to_new.insert(old_cluster, new_cluster);
            new_to_old.push(old_cluster);
        }

        // --- Walk directory tree to identify directory clusters ---
        let mut directory_clusters: HashSet<u32> = HashSet::new();

        if fat_type == FatType::Fat32 {
            walk_directory_tree_fat32(
                &mut source,
                partition_offset,
                &fat_data,
                fat_type,
                original_root_cluster,
                bytes_per_sector,
                sectors_per_cluster,
                original_data_start_sector,
                cluster_size,
                total_entries,
                &mut directory_clusters,
            )?;
        } else {
            // FAT12/16: root directory is fixed, walk subdirectories from it
            let root_start_sector = reserved_sectors + (num_fats * original_sectors_per_fat);
            let root_size = root_entry_count as u64 * DIR_ENTRY_SIZE as u64;
            let root_abs_offset = partition_offset + root_start_sector * bytes_per_sector;
            source.seek(SeekFrom::Start(root_abs_offset))?;
            let mut root_data = vec![0u8; root_size as usize];
            source.read_exact(&mut root_data)?;

            let mut queue: VecDeque<u32> = VecDeque::new();
            let mut visited_dirs: HashSet<u32> = HashSet::new();

            find_subdirectories_in_data(
                &root_data,
                &mut queue,
                &mut visited_dirs,
                &mut directory_clusters,
                &fat_data,
                fat_type,
                total_entries,
            );

            while let Some(dir_start) = queue.pop_front() {
                let dir_data = read_chain_from_source(
                    &mut source,
                    partition_offset,
                    &fat_data,
                    fat_type,
                    dir_start,
                    bytes_per_sector,
                    sectors_per_cluster,
                    original_data_start_sector,
                    cluster_size,
                    total_entries,
                )?;

                find_subdirectories_in_data(
                    &dir_data,
                    &mut queue,
                    &mut visited_dirs,
                    &mut directory_clusters,
                    &fat_data,
                    fat_type,
                    total_entries,
                );
            }
        }

        // --- Identify swap/page-file clusters to exclude (§6 Level-1) ---
        // Allocation is kept (the file stays full-size); only the *content* is
        // zeroed in the data-region read path. Keyed by old cluster number, which
        // survives the defrag remap, so this works in both plain and defrag mode.
        let swap_clusters: HashSet<u32> = if keep_swap {
            HashSet::new()
        } else {
            collect_swap_clusters(
                &mut source,
                partition_offset,
                &fat_data,
                fat_type,
                original_root_cluster,
                reserved_sectors,
                num_fats,
                original_sectors_per_fat,
                root_entry_count,
                bytes_per_sector,
                sectors_per_cluster,
                original_data_start_sector,
                cluster_size,
                total_entries,
            )
            .unwrap_or_default()
        };

        // --- Calculate new volume geometry ---
        //
        // We rebuild the FAT at the *source's* entry width (12/16/32-bit), so
        // the packed cluster count must land back in the same FAT type when
        // `FatFilesystem::open` re-derives it — otherwise the wide entries get
        // re-read as a narrower type and every multi-cluster chain is misparsed
        // (silent file truncation / read-past-EOF).
        //
        // How `open()` re-derives the type (see `FatFilesystem::open`):
        //   * FAT32 is detected by the **BPB shape** — `sectors_per_fat_16 == 0
        //     && root_entries == 0` — NOT by cluster count. We keep that BPB
        //     shape, so a packed FAT32 is always re-read as FAT32 regardless of
        //     how few clusters it has. No floor needed (real below-spec FAT32
        //     volumes with < 65525 clusters exist, e.g. mkfs.fat -F32 on small
        //     media — padding them up to 65525 would inflate the packed image
        //     above the original).
        //   * FAT12 vs FAT16 IS cluster-count-derived: < 4085 -> FAT12, else
        //     FAT16. So a FAT16 volume packed below 4085 clusters gets re-read
        //     as FAT12 and misparses. THAT is the real data-loss case, so FAT16
        //     gets a floor at 4085. The +16 margin clears the well-known
        //     off-by-a-few fencepost bugs in real DOS/Windows drivers. The pad
        //     clusters are free and stream out as zeros (handled in the
        //     data-region `read` path), costing ~nothing through zstd/CHD.
        let type_min_clusters: u64 = match fat_type {
            FatType::Fat12 => 0,
            FatType::Fat16 => 4085 + 16,
            FatType::Fat32 => 0,
        };
        let new_cluster_count = (clusters_used as u64).max(type_min_clusters);

        let new_sectors_per_fat = if fat_type == FatType::Fat12 {
            let fat_bytes = ((new_cluster_count + 2) * 3).div_ceil(2);
            fat_bytes.div_ceil(bytes_per_sector)
        } else {
            let entry_bytes: u64 = match fat_type {
                FatType::Fat16 => 2,
                FatType::Fat32 => 4,
                _ => unreachable!(),
            };
            let fat_bytes = (new_cluster_count + 2) * entry_bytes;
            fat_bytes.div_ceil(bytes_per_sector)
        };

        let new_data_sectors = new_cluster_count * sectors_per_cluster;
        let new_total_sectors = reserved_sectors
            + (num_fats * new_sectors_per_fat)
            + root_dir_sectors
            + new_data_sectors;

        // --- Build boot sector bytes ---
        source.seek(SeekFrom::Start(partition_offset))?;
        let reserved_bytes = (reserved_sectors * bytes_per_sector) as usize;
        let mut boot_sector = vec![0u8; reserved_bytes];
        source.read_exact(&mut boot_sector)?;

        // Patch total sectors
        if new_total_sectors <= 0xFFFF && total_sectors_16 != 0 {
            let ts16 = (new_total_sectors as u16).to_le_bytes();
            boot_sector[19] = ts16[0];
            boot_sector[20] = ts16[1];
            boot_sector[32] = 0;
            boot_sector[33] = 0;
            boot_sector[34] = 0;
            boot_sector[35] = 0;
        } else {
            boot_sector[19] = 0;
            boot_sector[20] = 0;
            let ts32 = (new_total_sectors as u32).to_le_bytes();
            boot_sector[32] = ts32[0];
            boot_sector[33] = ts32[1];
            boot_sector[34] = ts32[2];
            boot_sector[35] = ts32[3];
        }

        // Patch sectors per FAT
        if fat_type == FatType::Fat32 {
            boot_sector[22] = 0;
            boot_sector[23] = 0;
            let spf32 = (new_sectors_per_fat as u32).to_le_bytes();
            boot_sector[36] = spf32[0];
            boot_sector[37] = spf32[1];
            boot_sector[38] = spf32[2];
            boot_sector[39] = spf32[3];

            // Patch root cluster
            let new_root = old_to_new
                .get(&original_root_cluster)
                .copied()
                .unwrap_or(original_root_cluster);
            let rc = new_root.to_le_bytes();
            boot_sector[44] = rc[0];
            boot_sector[45] = rc[1];
            boot_sector[46] = rc[2];
            boot_sector[47] = rc[3];
        } else {
            let spf16 = (new_sectors_per_fat as u16).to_le_bytes();
            boot_sector[22] = spf16[0];
            boot_sector[23] = spf16[1];
        }

        // --- Patch FAT32 FSInfo in boot sector ---
        // After compaction, the FSInfo sector must have the correct free cluster
        // count (0 — all clusters in the compacted image are allocated) and
        // next_free hint.
        if fat_type == FatType::Fat32 {
            let fsinfo_sector = u16::from_le_bytes([bpb[48], bpb[49]]);
            if fsinfo_sector > 0
                && (fsinfo_sector as u64) < reserved_sectors
                && ((fsinfo_sector as u64 + 1) * bytes_per_sector) <= boot_sector.len() as u64
            {
                let fs_off = fsinfo_sector as usize * bytes_per_sector as usize;
                let sig1 = u32::from_le_bytes(
                    boot_sector[fs_off..fs_off + 4].try_into().unwrap_or([0; 4]),
                );
                let sig2 = u32::from_le_bytes(
                    boot_sector[fs_off + 484..fs_off + 488]
                        .try_into()
                        .unwrap_or([0; 4]),
                );
                if sig1 == 0x41615252 && sig2 == 0x61417272 {
                    // Free count = 0 (all clusters in compacted image are used)
                    boot_sector[fs_off + 488..fs_off + 492].copy_from_slice(&0u32.to_le_bytes());
                    // Next free = first cluster past used data
                    let next_free = clusters_used + 2;
                    boot_sector[fs_off + 492..fs_off + 496]
                        .copy_from_slice(&next_free.to_le_bytes());
                }
            }
        }

        // --- Build FAT table bytes ---
        let new_fat_byte_size = (new_sectors_per_fat * bytes_per_sector) as usize;
        let mut single_fat = vec![0u8; new_fat_byte_size];

        // Set FAT[0] and FAT[1] with proper values.
        // FAT[0] must contain the media byte (0xF8 for hard disk) with high bits set.
        // FAT[1] must contain the end-of-chain marker with clean shutdown flags.
        // (Cross-reference: partclone's fatclone.c check_fat_status())
        let media_byte = bpb[21]; // BPB media byte (typically 0xF8 for hard disks)
        match fat_type {
            FatType::Fat12 => {
                // FAT12: entries are 12 bits. Entry 0 = media | 0xF00, entry 1 = 0xFFF (EOC)
                // FAT12 has no dirty flags in FAT[1]
                let entry0 = 0x0F00u16 | media_byte as u16;
                let entry1 = 0x0FFFu16;
                // Pack two 12-bit entries into 3 bytes:
                // entry0 occupies bits [0..11], entry1 occupies bits [12..23]
                let packed: u32 = (entry0 as u32) | ((entry1 as u32) << 12);
                if single_fat.len() >= 3 {
                    single_fat[0] = packed as u8;
                    single_fat[1] = (packed >> 8) as u8;
                    single_fat[2] = (packed >> 16) as u8;
                }
            }
            FatType::Fat16 => {
                // FAT16: entry 0 = media | 0xFF00, entry 1 = 0xFFFF (EOC + clean flags)
                // Bits 15 = clean shutdown, bit 14 = no I/O errors (both set = 0xC000)
                let entry0 = 0xFF00u16 | media_byte as u16;
                let entry1 = 0xFFFFu16; // EOC marker with all flag bits set
                if single_fat.len() >= 4 {
                    single_fat[0..2].copy_from_slice(&entry0.to_le_bytes());
                    single_fat[2..4].copy_from_slice(&entry1.to_le_bytes());
                }
            }
            FatType::Fat32 => {
                // FAT32: entry 0 = media | 0x0FFFFF00, entry 1 = 0x0FFFFFFF (EOC + clean flags)
                // Bits 27 = clean shutdown, bit 26 = no I/O errors (both set = 0x0C000000)
                let entry0 = 0x0FFF_FF00u32 | media_byte as u32;
                let entry1 = 0x0FFF_FFFFu32; // EOC marker with all flag bits set
                if single_fat.len() >= 8 {
                    single_fat[0..4].copy_from_slice(&entry0.to_le_bytes());
                    single_fat[4..8].copy_from_slice(&entry1.to_le_bytes());
                }
            }
        }

        // Remap entries for allocated clusters
        for (new_idx, &old_cluster) in new_to_old.iter().enumerate() {
            let new_cluster = (new_idx as u32) + 2;
            let old_entry = read_fat_entry(&fat_data, old_cluster, fat_type);

            let new_entry = if is_end_of_chain(old_entry, fat_type) {
                end_of_chain_marker(fat_type)
            } else if is_bad_cluster(old_entry, fat_type) {
                bad_cluster_marker(fat_type)
            } else if old_entry >= 2 {
                old_to_new
                    .get(&old_entry)
                    .copied()
                    .unwrap_or_else(|| end_of_chain_marker(fat_type))
            } else {
                0
            };

            write_fat_entry(&mut single_fat, new_cluster, new_entry, fat_type);
        }

        // Build complete FAT tables (num_fats copies)
        let mut fat_tables = Vec::with_capacity(new_fat_byte_size * num_fats as usize);
        for _ in 0..num_fats {
            fat_tables.extend_from_slice(&single_fat);
        }

        // --- Build root directory (FAT12/16 only) ---
        let root_dir = if fat_type != FatType::Fat32 && root_entry_count > 0 {
            let root_start_sector = reserved_sectors + (num_fats * original_sectors_per_fat);
            let root_size = root_entry_count as u64 * DIR_ENTRY_SIZE as u64;
            let root_abs_offset = partition_offset + root_start_sector * bytes_per_sector;
            source.seek(SeekFrom::Start(root_abs_offset))?;
            let mut rd = vec![0u8; root_size as usize];
            source.read_exact(&mut rd)?;
            patch_directory_cluster_refs(&mut rd, &old_to_new);
            rd
        } else {
            Vec::new()
        };

        // --- Calculate virtual layout offsets ---
        let fat_offset_in_image = reserved_sectors * bytes_per_sector;
        let root_dir_offset_in_image =
            fat_offset_in_image + (num_fats * new_sectors_per_fat * bytes_per_sector);
        let data_offset_in_image = root_dir_offset_in_image + (root_dir_sectors * bytes_per_sector);
        let total_virtual_size = new_total_sectors * bytes_per_sector;

        let info = CompactResult {
            original_size,
            compacted_size: total_virtual_size,
            data_size: total_virtual_size,
            clusters_used,
        };

        Ok((
            CompactFatReader {
                source,
                partition_offset,
                boot_sector,
                fat_tables,
                root_dir,
                new_to_old,
                old_to_new,
                directory_clusters,
                swap_clusters,
                src_data_start_abs,
                bytes_per_sector,
                sectors_per_cluster,
                src_total_clusters: total_clusters,
                src_original_size: original_size,
                cluster_size,
                fat_offset: fat_offset_in_image,
                root_dir_offset: root_dir_offset_in_image,
                data_offset: data_offset_in_image,
                total_size: total_virtual_size,
                position: 0,
                cluster_buf: vec![0u8; cluster_size],
                cluster_buf_idx: None,
            },
            info,
        ))
    }

    /// Load a data cluster from the source into the internal buffer,
    /// patching directory entries if the cluster contains directory data.
    fn load_cluster(&mut self, new_cluster_idx: usize) -> io::Result<()> {
        if self.cluster_buf_idx == Some(new_cluster_idx) {
            return Ok(());
        }

        let old_cluster = self.new_to_old[new_cluster_idx];

        // Excluded swap/page-file cluster (§6 Level-1): keep the allocation but
        // emit zeros for the content (no source read needed).
        if self.swap_clusters.contains(&old_cluster) {
            self.cluster_buf.iter_mut().for_each(|b| *b = 0);
            self.cluster_buf_idx = Some(new_cluster_idx);
            return Ok(());
        }

        // Compute source absolute offset for this cluster
        let src_offset = self.src_data_start_abs
            + (old_cluster as u64 - 2) * self.sectors_per_cluster * self.bytes_per_sector;

        self.source.seek(SeekFrom::Start(src_offset))?;
        self.source.read_exact(&mut self.cluster_buf)?;

        // If this cluster contains directory data, patch cluster references
        if self.directory_clusters.contains(&old_cluster) {
            patch_directory_cluster_refs(&mut self.cluster_buf, &self.old_to_new);
        }

        self.cluster_buf_idx = Some(new_cluster_idx);
        Ok(())
    }

    /// Total size of the compacted virtual image.
    pub fn total_size(&self) -> u64 {
        self.total_size
    }

    /// Convert this packed-output compact reader into a layout-preserving
    /// reader over the same source. The returned reader streams the
    /// partition's bytes verbatim except for unallocated data clusters,
    /// which are emitted as zeros — handing the result to `compress_chd`
    /// produces a CHD whose hunks line up with the source disk image.
    ///
    /// All FAT metadata (boot sector, reserved sectors, FAT tables, and
    /// the FAT12/16 root directory) is read straight from the source, so
    /// the output disk-image is byte-equal to the source for every
    /// allocated cluster and zero elsewhere.
    pub fn into_layout_preserving(
        self,
    ) -> (
        crate::layout_preserving::LayoutPreservingReader<R>,
        CompactResult,
    ) {
        let cluster_size = self.cluster_size as u64;
        // Where data clusters begin, *relative to the start of the partition*.
        let data_start_in_partition = self.src_data_start_abs - self.partition_offset;

        // Walk the cluster index range and merge runs of free clusters
        // into single zero ranges. Cluster numbers run 2..2+total_clusters.
        let mut zero_ranges: Vec<(u64, u64)> = Vec::new();
        let mut run_start: Option<u64> = None;
        let last_cluster = self.src_total_clusters as u32 + 2;
        for cluster in 2..last_cluster {
            let off = data_start_in_partition + (cluster as u64 - 2) * cluster_size;
            let is_free = !self.old_to_new.contains_key(&cluster);
            match (is_free, run_start) {
                (true, None) => run_start = Some(off),
                (false, Some(start)) => {
                    zero_ranges.push((start, off - start));
                    run_start = None;
                }
                _ => {}
            }
        }
        if let Some(start) = run_start {
            let end = data_start_in_partition + self.src_total_clusters * cluster_size;
            zero_ranges.push((start, end - start));
        }

        let clusters_used = self.old_to_new.len() as u32;
        let info = CompactResult {
            original_size: self.src_original_size,
            compacted_size: self.src_original_size,
            data_size: clusters_used as u64 * cluster_size,
            clusters_used,
        };
        let reader = crate::layout_preserving::LayoutPreservingReader::new(
            self.source,
            self.partition_offset,
            self.src_original_size,
            zero_ranges,
        )
        .expect("FAT zero ranges must be sorted, non-overlapping, in-bounds");
        (reader, info)
    }
}

impl<R: Read + Seek> Read for CompactFatReader<R> {
    fn read(&mut self, buf: &mut [u8]) -> io::Result<usize> {
        if self.position >= self.total_size {
            return Ok(0);
        }

        let pos = self.position;
        let to_read = buf.len().min((self.total_size - pos) as usize);
        if to_read == 0 {
            return Ok(0);
        }

        let mut filled = 0;

        while filled < to_read {
            let current_pos = pos + filled as u64;
            if current_pos >= self.total_size {
                break;
            }

            let (src_slice, offset_in_src) = if current_pos < self.fat_offset {
                // Boot sector / reserved sectors region
                let off = current_pos as usize;
                (&self.boot_sector[..], off)
            } else if current_pos < self.root_dir_offset {
                // FAT tables region
                let off = (current_pos - self.fat_offset) as usize;
                (&self.fat_tables[..], off)
            } else if current_pos < self.data_offset {
                // Root directory region (FAT12/16) or empty (FAT32)
                let off = (current_pos - self.root_dir_offset) as usize;
                if self.root_dir.is_empty() {
                    // FAT32: data_offset == root_dir_offset, so this shouldn't
                    // happen, but produce zeros as safety
                    buf[filled] = 0;
                    filled += 1;
                    continue;
                }
                (&self.root_dir[..], off)
            } else {
                // Data cluster region — need to load from source
                let rel = (current_pos - self.data_offset) as usize;
                let cluster_idx = rel / self.cluster_size;
                let offset_in_cluster = rel % self.cluster_size;

                if cluster_idx >= self.new_to_old.len() {
                    // Beyond mapped clusters — emit zeros (safety fallback)
                    let remaining_in_pad = self.cluster_size - offset_in_cluster;
                    let copy_len = (to_read - filled).min(remaining_in_pad);
                    buf[filled..filled + copy_len].fill(0);
                    filled += copy_len;
                    continue;
                }

                self.load_cluster(cluster_idx)?;
                let remaining_in_cluster = self.cluster_size - offset_in_cluster;
                let copy_len = (to_read - filled).min(remaining_in_cluster);
                buf[filled..filled + copy_len].copy_from_slice(
                    &self.cluster_buf[offset_in_cluster..offset_in_cluster + copy_len],
                );
                filled += copy_len;
                continue;
            };

            // Copy from pre-built section
            let remaining_in_section = src_slice.len() - offset_in_src;
            let copy_len = (to_read - filled).min(remaining_in_section);
            buf[filled..filled + copy_len]
                .copy_from_slice(&src_slice[offset_in_src..offset_in_src + copy_len]);
            filled += copy_len;
        }

        self.position += filled as u64;
        Ok(filled)
    }
}

// ---------------------------------------------------------------------------
// Helper functions for FAT entry manipulation and directory walking
// ---------------------------------------------------------------------------

/// Read a FAT entry value for the given cluster number.
pub(crate) fn read_fat_entry(fat_data: &[u8], cluster: u32, fat_type: FatType) -> u32 {
    match fat_type {
        FatType::Fat12 => {
            let byte_off = (cluster as usize * 3) / 2;
            if byte_off + 1 >= fat_data.len() {
                return 0;
            }
            let val = u16::from_le_bytes([fat_data[byte_off], fat_data[byte_off + 1]]);
            if cluster & 1 == 1 {
                (val >> 4) as u32
            } else {
                (val & 0x0FFF) as u32
            }
        }
        FatType::Fat16 => {
            let off = cluster as usize * 2;
            if off + 1 >= fat_data.len() {
                return 0;
            }
            u16::from_le_bytes([fat_data[off], fat_data[off + 1]]) as u32
        }
        FatType::Fat32 => {
            let off = cluster as usize * 4;
            if off + 3 >= fat_data.len() {
                return 0;
            }
            u32::from_le_bytes([
                fat_data[off],
                fat_data[off + 1],
                fat_data[off + 2],
                fat_data[off + 3],
            ]) & 0x0FFF_FFFF
        }
    }
}

/// Write a FAT entry value for the given cluster number.
fn write_fat_entry(fat_data: &mut [u8], cluster: u32, value: u32, fat_type: FatType) {
    match fat_type {
        FatType::Fat12 => {
            let byte_off = (cluster as usize * 3) / 2;
            if byte_off + 1 >= fat_data.len() {
                return;
            }
            let existing = u16::from_le_bytes([fat_data[byte_off], fat_data[byte_off + 1]]);
            let new_val = if cluster & 1 == 1 {
                (existing & 0x000F) | ((value as u16) << 4)
            } else {
                (existing & 0xF000) | (value as u16 & 0x0FFF)
            };
            let bytes = new_val.to_le_bytes();
            fat_data[byte_off] = bytes[0];
            fat_data[byte_off + 1] = bytes[1];
        }
        FatType::Fat16 => {
            let off = cluster as usize * 2;
            if off + 1 >= fat_data.len() {
                return;
            }
            let bytes = (value as u16).to_le_bytes();
            fat_data[off] = bytes[0];
            fat_data[off + 1] = bytes[1];
        }
        FatType::Fat32 => {
            let off = cluster as usize * 4;
            if off + 3 >= fat_data.len() {
                return;
            }
            // Preserve upper 4 bits of original entry
            let existing = u32::from_le_bytes([
                fat_data[off],
                fat_data[off + 1],
                fat_data[off + 2],
                fat_data[off + 3],
            ]);
            let new_val = (existing & 0xF000_0000) | (value & 0x0FFF_FFFF);
            let bytes = new_val.to_le_bytes();
            fat_data[off] = bytes[0];
            fat_data[off + 1] = bytes[1];
            fat_data[off + 2] = bytes[2];
            fat_data[off + 3] = bytes[3];
        }
    }
}

pub(crate) fn is_end_of_chain(entry: u32, fat_type: FatType) -> bool {
    match fat_type {
        FatType::Fat12 => entry >= 0x0FF8,
        FatType::Fat16 => entry >= 0xFFF8,
        FatType::Fat32 => entry >= 0x0FFF_FFF8,
    }
}

pub(crate) fn is_bad_cluster(entry: u32, fat_type: FatType) -> bool {
    match fat_type {
        FatType::Fat12 => entry == 0x0FF7,
        FatType::Fat16 => entry == 0xFFF7,
        FatType::Fat32 => entry == 0x0FFF_FFF7,
    }
}

pub(crate) fn end_of_chain_marker(fat_type: FatType) -> u32 {
    match fat_type {
        FatType::Fat12 => 0x0FFF,
        FatType::Fat16 => 0xFFFF,
        FatType::Fat32 => 0x0FFF_FFFF,
    }
}

fn bad_cluster_marker(fat_type: FatType) -> u32 {
    match fat_type {
        FatType::Fat12 => 0x0FF7,
        FatType::Fat16 => 0xFFF7,
        FatType::Fat32 => 0x0FFF_FFF7,
    }
}

/// Patch cluster references in directory entry data.
///
/// For each 32-byte entry that is a regular file or directory (not LFN,
/// not volume ID, not deleted, not end-of-dir), remap the cluster number
/// fields (bytes 20-21 high, 26-27 low) using the old_to_new mapping.
fn patch_directory_cluster_refs(data: &mut [u8], old_to_new: &HashMap<u32, u32>) {
    let num_entries = data.len() / DIR_ENTRY_SIZE;
    for i in 0..num_entries {
        let off = i * DIR_ENTRY_SIZE;
        if data[off] == 0x00 {
            break;
        }
        if data[off] == 0xE5 {
            continue;
        }
        let attr = data[off + 11];
        if attr == ATTR_LONG_NAME || (attr & ATTR_VOLUME_ID) != 0 {
            continue;
        }

        let cluster_hi = u16::from_le_bytes([data[off + 20], data[off + 21]]) as u32;
        let cluster_lo = u16::from_le_bytes([data[off + 26], data[off + 27]]) as u32;
        let old_cluster = (cluster_hi << 16) | cluster_lo;

        if old_cluster == 0 {
            continue; // zero-length file, leave as 0
        }

        if let Some(&new_cluster) = old_to_new.get(&old_cluster) {
            let new_hi = ((new_cluster >> 16) as u16).to_le_bytes();
            let new_lo = ((new_cluster & 0xFFFF) as u16).to_le_bytes();
            data[off + 20] = new_hi[0];
            data[off + 21] = new_hi[1];
            data[off + 26] = new_lo[0];
            data[off + 27] = new_lo[1];
        }
    }
}

/// Read a cluster chain from the source, following FAT links.
fn read_chain_from_source<R: Read + Seek>(
    source: &mut R,
    partition_offset: u64,
    fat_data: &[u8],
    fat_type: FatType,
    start_cluster: u32,
    bytes_per_sector: u64,
    sectors_per_cluster: u64,
    data_start_sector: u64,
    cluster_size: usize,
    max_entries: u32,
) -> Result<Vec<u8>, FilesystemError> {
    let mut data = Vec::new();
    let mut cluster = start_cluster;
    let mut count = 0u32;

    loop {
        if cluster < 2 || cluster >= max_entries || count > max_entries {
            break;
        }

        let first_sector = data_start_sector + (cluster as u64 - 2) * sectors_per_cluster;
        let abs_offset = partition_offset + first_sector * bytes_per_sector;
        source.seek(SeekFrom::Start(abs_offset))?;
        let mut buf = vec![0u8; cluster_size];
        source.read_exact(&mut buf)?;
        data.extend_from_slice(&buf);
        count += 1;

        let entry = read_fat_entry(fat_data, cluster, fat_type);
        if is_end_of_chain(entry, fat_type) || entry < 2 {
            break;
        }
        cluster = entry;
    }

    Ok(data)
}

/// Boot files pinned first in a defrag so the volume still boots (the DOS `SYS`
/// rule). Matched by raw 8.3 name (padded) in the root directory.
const DEFRAG_BOOT_FILES: [&[u8; 11]; 5] = [
    b"IO      SYS",
    b"MSDOS   SYS",
    b"IBMBIO  COM",
    b"IBMDOS  COM",
    b"KERNEL  SYS",
];

/// Follow a cluster chain from `start`, returning its (old) cluster numbers.
/// Bounded by `max_entries` against a corrupt loop.
fn chain_clusters(fat_data: &[u8], fat_type: FatType, start: u32, max_entries: u32) -> Vec<u32> {
    let mut out = Vec::new();
    let mut c = start;
    while c >= 2 && c < max_entries && (out.len() as u32) <= max_entries {
        out.push(c);
        let e = read_fat_entry(fat_data, c, fat_type);
        if is_end_of_chain(e, fat_type) || e < 2 {
            break;
        }
        c = e;
    }
    out
}

/// The high cluster word of a directory entry; FAT12/16 keep an OS/2 EA index there.
fn dirent_hi_word(b20: u8, b21: u8, fat_type: FatType) -> u32 {
    if matches!(fat_type, FatType::Fat32) {
        u16::from_le_bytes([b20, b21]) as u32
    } else {
        0
    }
}

/// Append `start`'s chain to `order`, skipping clusters already placed.
fn push_chain(
    order: &mut Vec<u32>,
    placed: &mut HashSet<u32>,
    fat_data: &[u8],
    fat_type: FatType,
    start: u32,
    max_entries: u32,
) {
    // A dangling entry (its first cluster is free) owns nothing; placing it
    // over-counted the allocation and dropped the last file's final cluster.
    if start >= max_entries || read_fat_entry(fat_data, start, fat_type) == 0 {
        return;
    }
    for c in chain_clusters(fat_data, fat_type, start, max_entries) {
        if placed.insert(c) {
            order.push(c);
        }
    }
}

/// Find a root-level entry by raw 8.3 name; returns its first cluster (or None).
/// `want_dir` selects a directory vs a file entry.
fn find_entry_cluster(
    dir_data: &[u8],
    fat_type: FatType,
    name11: &[u8; 11],
    want_dir: bool,
) -> Option<u32> {
    let n = dir_data.len() / DIR_ENTRY_SIZE;
    for i in 0..n {
        let off = i * DIR_ENTRY_SIZE;
        let e = &dir_data[off..off + DIR_ENTRY_SIZE];
        if e[0] == 0x00 {
            break;
        }
        if e[0] == 0xE5 {
            continue;
        }
        let attr = e[11];
        if attr == ATTR_LONG_NAME || (attr & ATTR_VOLUME_ID) != 0 {
            continue;
        }
        if ((attr & ATTR_DIRECTORY) != 0) != want_dir {
            continue;
        }
        if &e[0..11] == name11 {
            let hi = dirent_hi_word(e[20], e[21], fat_type);
            let lo = u16::from_le_bytes([e[26], e[27]]) as u32;
            return Some((hi << 16) | lo);
        }
    }
    None
}

/// A swap/page file we Level-1 exclude during compaction (§6 of
/// docs/cb_dos_network_and_state.md): keep the allocation, zero the content.
/// Strict allowlist — exact 8.3 name + required attribute mask + accepted
/// location. The cb-dos sibling is `crusty-backup/src/cbswap.c`.
/// DBLSPACE/DRVSPACE/STACVOL are deliberately absent — those ARE the filesystem.
struct SwapRule {
    /// Raw 8.3 directory name (8 name + 3 ext, space-padded), as stored on disk.
    name11: &'static [u8; 11],
    /// Required attribute bits: a match needs `(attr & need_attr) == need_attr`
    /// (0 = no attribute requirement — name + location are specific enough).
    need_attr: u8,
    in_root: bool,
    in_windows: bool,
    in_os2sys: bool,
}

const SWAP_RULES: [SwapRule; 5] = [
    // Win3.x permanent swap (root, hidden).
    SwapRule {
        name11: b"386SPARTPAR",
        need_attr: ATTR_HIDDEN,
        in_root: true,
        in_windows: false,
        in_os2sys: false,
    },
    // Win3.x temp swap / Win9x (root or \WINDOWS).
    SwapRule {
        name11: b"WIN386  SWP",
        need_attr: 0,
        in_root: true,
        in_windows: true,
        in_os2sys: false,
    },
    // NT/2k/XP page file + hibernation (root, hidden+system).
    SwapRule {
        name11: b"PAGEFILESYS",
        need_attr: ATTR_HIDDEN | ATTR_SYSTEM,
        in_root: true,
        in_windows: false,
        in_os2sys: false,
    },
    SwapRule {
        name11: b"HIBERFILSYS",
        need_attr: ATTR_HIDDEN | ATTR_SYSTEM,
        in_root: true,
        in_windows: false,
        in_os2sys: false,
    },
    // OS/2 swap (\OS2\SYSTEM).
    SwapRule {
        name11: b"SWAPPER DAT",
        need_attr: 0,
        in_root: false,
        in_windows: false,
        in_os2sys: true,
    },
];

/// Does the 32-byte directory entry `e` match an allowlisted swap file at the
/// given location? (`e` is one regular directory slot.)
fn entry_is_swap(e: &[u8], in_root: bool, in_win: bool, in_os2: bool) -> bool {
    let attr = e[11];
    if attr == ATTR_LONG_NAME || (attr & (ATTR_VOLUME_ID | ATTR_DIRECTORY)) != 0 {
        return false;
    }
    SWAP_RULES.iter().any(|r| {
        let loc_ok = (r.in_root && in_root) || (r.in_windows && in_win) || (r.in_os2sys && in_os2);
        loc_ok && &e[0..11] == r.name11.as_slice() && (attr & r.need_attr) == r.need_attr
    })
}

/// Scan one directory's raw bytes for allowlisted swap files; add each match's
/// cluster chain (old cluster numbers) to `out`.
fn scan_dir_for_swap(
    dir_data: &[u8],
    in_root: bool,
    in_win: bool,
    in_os2: bool,
    fat_data: &[u8],
    fat_type: FatType,
    total_entries: u32,
    out: &mut HashSet<u32>,
) {
    let n = dir_data.len() / DIR_ENTRY_SIZE;
    for i in 0..n {
        let off = i * DIR_ENTRY_SIZE;
        let e = &dir_data[off..off + DIR_ENTRY_SIZE];
        if e[0] == 0x00 {
            break;
        }
        if e[0] == 0xE5 || e[0] == b'.' {
            continue;
        }
        if !entry_is_swap(e, in_root, in_win, in_os2) {
            continue;
        }
        let hi = dirent_hi_word(e[20], e[21], fat_type);
        let lo = u16::from_le_bytes([e[26], e[27]]) as u32;
        let fc = (hi << 16) | lo;
        if fc >= 2 {
            for c in chain_clusters(fat_data, fat_type, fc, total_entries) {
                out.insert(c);
            }
        }
    }
}

/// Walk the volume for Level-1 swap/page files and return their data clusters
/// (old cluster numbers). Targets just the directories swap files live in (root,
/// `\WINDOWS`, `\OS2\SYSTEM`) rather than the whole tree. Mirrors cb-dos's
/// `cbswap_collect`.
#[allow(clippy::too_many_arguments)]
fn collect_swap_clusters<R: Read + Seek>(
    source: &mut R,
    partition_offset: u64,
    fat_data: &[u8],
    fat_type: FatType,
    fat32_root_cluster: u32,
    reserved_sectors: u64,
    num_fats: u64,
    sectors_per_fat: u64,
    root_entry_count: u16,
    bytes_per_sector: u64,
    sectors_per_cluster: u64,
    data_start_sector: u64,
    cluster_size: usize,
    total_entries: u32,
) -> Result<HashSet<u32>, FilesystemError> {
    let mut out: HashSet<u32> = HashSet::new();

    // Root directory bytes (FAT32: a cluster chain; FAT12/16: the fixed region).
    let root_data: Vec<u8> = if fat_type == FatType::Fat32 {
        read_chain_from_source(
            source,
            partition_offset,
            fat_data,
            fat_type,
            fat32_root_cluster,
            bytes_per_sector,
            sectors_per_cluster,
            data_start_sector,
            cluster_size,
            total_entries,
        )?
    } else {
        let root_start_sector = reserved_sectors + num_fats * sectors_per_fat;
        let root_size = root_entry_count as usize * DIR_ENTRY_SIZE;
        let abs = partition_offset + root_start_sector * bytes_per_sector;
        source.seek(SeekFrom::Start(abs))?;
        let mut buf = vec![0u8; root_size];
        source.read_exact(&mut buf)?;
        buf
    };

    let read_subdir = |source: &mut R, fc: u32| -> Result<Vec<u8>, FilesystemError> {
        read_chain_from_source(
            source,
            partition_offset,
            fat_data,
            fat_type,
            fc,
            bytes_per_sector,
            sectors_per_cluster,
            data_start_sector,
            cluster_size,
            total_entries,
        )
    };

    scan_dir_for_swap(
        &root_data,
        true,
        false,
        false,
        fat_data,
        fat_type,
        total_entries,
        &mut out,
    );

    // \WINDOWS\WIN386.SWP
    if let Some(win_fc) = find_entry_cluster(&root_data, fat_type, b"WINDOWS    ", true) {
        if win_fc >= 2 {
            let win_data = read_subdir(source, win_fc)?;
            scan_dir_for_swap(
                &win_data,
                false,
                true,
                false,
                fat_data,
                fat_type,
                total_entries,
                &mut out,
            );
        }
    }

    // \OS2\SYSTEM\SWAPPER.DAT
    if let Some(os2_fc) = find_entry_cluster(&root_data, fat_type, b"OS2        ", true) {
        if os2_fc >= 2 {
            let os2_data = read_subdir(source, os2_fc)?;
            if let Some(sys_fc) = find_entry_cluster(&os2_data, fat_type, b"SYSTEM     ", true) {
                if sys_fc >= 2 {
                    let sys_data = read_subdir(source, sys_fc)?;
                    scan_dir_for_swap(
                        &sys_data,
                        false,
                        false,
                        true,
                        fat_data,
                        fat_type,
                        total_entries,
                        &mut out,
                    );
                }
            }
        }
    }

    Ok(out)
}

/// Build a file-aware **defrag ordering** of a FAT volume's allocated clusters:
/// boot files first, then a depth-first walk of the directory tree (each file's
/// and subdir's chain contiguous), then any allocated-but-unreferenced (lost)
/// clusters appended in source order. The result is a permutation of every
/// allocated cluster — `CompactFatReader` then renumbers them 2,3,4,… in this
/// order, so files come out contiguous.
#[allow(clippy::too_many_arguments)]
fn build_defrag_order<R: Read + Seek>(
    source: &mut R,
    partition_offset: u64,
    fat_data: &[u8],
    fat_type: FatType,
    fat32_root_cluster: u32,
    reserved_sectors: u64,
    num_fats: u64,
    sectors_per_fat: u64,
    root_entry_count: u16,
    bytes_per_sector: u64,
    sectors_per_cluster: u64,
    data_start_sector: u64,
    cluster_size: usize,
    total_entries: u32,
) -> Result<Vec<u32>, FilesystemError> {
    let mut order: Vec<u32> = Vec::new();
    let mut placed: HashSet<u32> = HashSet::new();

    // Read the root directory's entry bytes. For FAT32 the root is a cluster
    // chain (assign its clusters first, so the root lands at cluster 2); for
    // FAT12/16 it's the fixed region just before the data area.
    let root_data: Vec<u8> = if fat_type == FatType::Fat32 {
        push_chain(
            &mut order,
            &mut placed,
            fat_data,
            fat_type,
            fat32_root_cluster,
            total_entries,
        );
        read_chain_from_source(
            source,
            partition_offset,
            fat_data,
            fat_type,
            fat32_root_cluster,
            bytes_per_sector,
            sectors_per_cluster,
            data_start_sector,
            cluster_size,
            total_entries,
        )?
    } else {
        let root_start_sector = reserved_sectors + num_fats * sectors_per_fat;
        let root_size = root_entry_count as usize * DIR_ENTRY_SIZE;
        let abs = partition_offset + root_start_sector * bytes_per_sector;
        source.seek(SeekFrom::Start(abs))?;
        let mut buf = vec![0u8; root_size];
        source.read_exact(&mut buf)?;
        buf
    };

    // Boot files pinned first (root-level files matching a boot 8.3 name).
    for boot in DEFRAG_BOOT_FILES {
        if let Some(fc) = find_entry_cluster(&root_data, fat_type, boot, false) {
            if fc >= 2 {
                push_chain(
                    &mut order,
                    &mut placed,
                    fat_data,
                    fat_type,
                    fc,
                    total_entries,
                );
            }
        }
    }

    // Depth-first walk: each file's chain, then recurse into subdirs.
    let mut stack: Vec<Vec<u8>> = vec![root_data];
    let mut guard = 0u32;
    while let Some(dir_data) = stack.pop() {
        guard += 1;
        if guard > total_entries.saturating_add(64) {
            break; // loop guard against a corrupt tree
        }
        let n = dir_data.len() / DIR_ENTRY_SIZE;
        let mut subdirs: Vec<u32> = Vec::new();
        for i in 0..n {
            let off = i * DIR_ENTRY_SIZE;
            let e = &dir_data[off..off + DIR_ENTRY_SIZE];
            if e[0] == 0x00 {
                break;
            }
            if e[0] == 0xE5 || e[0] == b'.' {
                continue; // deleted, or "." / ".."
            }
            let attr = e[11];
            if attr == ATTR_LONG_NAME || (attr & ATTR_VOLUME_ID) != 0 {
                continue;
            }
            let hi = dirent_hi_word(e[20], e[21], fat_type);
            let lo = u16::from_le_bytes([e[26], e[27]]) as u32;
            let fc = (hi << 16) | lo;
            if (attr & ATTR_DIRECTORY) != 0 {
                if fc >= 2 && !placed.contains(&fc) {
                    push_chain(
                        &mut order,
                        &mut placed,
                        fat_data,
                        fat_type,
                        fc,
                        total_entries,
                    );
                    subdirs.push(fc);
                }
            } else if fc >= 2 {
                push_chain(
                    &mut order,
                    &mut placed,
                    fat_data,
                    fat_type,
                    fc,
                    total_entries,
                );
            }
        }
        // Recurse (reverse so the first child is processed first off the stack).
        for &sub in subdirs.iter().rev() {
            let d = read_chain_from_source(
                source,
                partition_offset,
                fat_data,
                fat_type,
                sub,
                bytes_per_sector,
                sectors_per_cluster,
                data_start_sector,
                cluster_size,
                total_entries,
            )?;
            stack.push(d);
        }
    }

    // Lost / unreferenced allocated clusters: preserve them, appended in source
    // order. Guarantees `order` is a permutation of every allocated cluster.
    for c in 2..total_entries {
        if read_fat_entry(fat_data, c, fat_type) != 0 && placed.insert(c) {
            order.push(c);
        }
    }

    Ok(order)
}

/// Scan directory data for subdirectory entries, adding them to the BFS queue.
fn find_subdirectories_in_data(
    dir_data: &[u8],
    queue: &mut VecDeque<u32>,
    visited_dirs: &mut HashSet<u32>,
    directory_clusters: &mut HashSet<u32>,
    fat_data: &[u8],
    fat_type: FatType,
    max_entries: u32,
) {
    let num_entries = dir_data.len() / DIR_ENTRY_SIZE;
    for i in 0..num_entries {
        let off = i * DIR_ENTRY_SIZE;
        let entry_bytes = &dir_data[off..off + DIR_ENTRY_SIZE];

        if entry_bytes[0] == 0x00 {
            break;
        }
        if entry_bytes[0] == 0xE5 {
            continue;
        }

        let attr = entry_bytes[11];
        if attr == ATTR_LONG_NAME || (attr & ATTR_VOLUME_ID) != 0 {
            continue;
        }
        if entry_bytes[0] == b'.' {
            continue;
        }

        if (attr & ATTR_DIRECTORY) != 0 {
            let cluster_hi = dirent_hi_word(entry_bytes[20], entry_bytes[21], fat_type);
            let cluster_lo = u16::from_le_bytes([entry_bytes[26], entry_bytes[27]]) as u32;
            let sub_cluster = (cluster_hi << 16) | cluster_lo;

            if sub_cluster >= 2 && sub_cluster < max_entries && !visited_dirs.contains(&sub_cluster)
            {
                visited_dirs.insert(sub_cluster);
                queue.push_back(sub_cluster);

                // Mark all clusters in this subdirectory's chain as directory clusters
                let mut c = sub_cluster;
                loop {
                    if c < 2 || c >= max_entries {
                        break;
                    }
                    directory_clusters.insert(c);
                    let e = read_fat_entry(fat_data, c, fat_type);
                    if is_end_of_chain(e, fat_type) || e < 2 {
                        break;
                    }
                    c = e;
                }
            }
        }
    }
}

/// Walk directory tree for FAT32 (root directory is in data clusters).
fn walk_directory_tree_fat32<R: Read + Seek>(
    source: &mut R,
    partition_offset: u64,
    fat_data: &[u8],
    fat_type: FatType,
    root_cluster: u32,
    bytes_per_sector: u64,
    sectors_per_cluster: u64,
    data_start_sector: u64,
    cluster_size: usize,
    max_entries: u32,
    directory_clusters: &mut HashSet<u32>,
) -> Result<(), FilesystemError> {
    // Mark root chain as directory
    let mut cluster = root_cluster;
    loop {
        if cluster < 2 || cluster >= max_entries {
            break;
        }
        directory_clusters.insert(cluster);
        let entry = read_fat_entry(fat_data, cluster, fat_type);
        if is_end_of_chain(entry, fat_type) || entry < 2 {
            break;
        }
        cluster = entry;
    }

    let mut queue: VecDeque<u32> = VecDeque::new();
    queue.push_back(root_cluster);
    let mut visited_dirs: HashSet<u32> = HashSet::new();
    visited_dirs.insert(root_cluster);

    while let Some(dir_start) = queue.pop_front() {
        let dir_data = read_chain_from_source(
            source,
            partition_offset,
            fat_data,
            fat_type,
            dir_start,
            bytes_per_sector,
            sectors_per_cluster,
            data_start_sector,
            cluster_size,
            max_entries,
        )?;

        find_subdirectories_in_data(
            &dir_data,
            &mut queue,
            &mut visited_dirs,
            directory_clusters,
            fat_data,
            fat_type,
            max_entries,
        );
    }

    Ok(())
}

// ---------------------------------------------------------------------------
// FAT manipulation functions (resize, validate, BPB patching)
// ---------------------------------------------------------------------------

/// The largest size in bytes [`resize_fat_in_place`] grows the FAT volume at `partition_offset`
/// to, at its cluster size: `None` if it is not FAT. `max_clusters` lowers the cap (TOS: 32766).
pub fn fat_grow_limit(
    file: &mut (impl Read + Seek),
    partition_offset: u64,
    max_clusters: Option<u32>,
) -> std::io::Result<Option<u64>> {
    file.seek(SeekFrom::Start(partition_offset))?;
    let mut bpb = [0u8; 512];
    file.read_exact(&mut bpb)?;
    if !standard_bpb_usable(&bpb) {
        return Ok(None);
    }
    let bytes_per_sector = u16::from_le_bytes([bpb[11], bpb[12]]);
    let spc = bpb[13] as u32;
    let num_fats = bpb[16] as u32;
    if !matches!(bytes_per_sector, 512 | 1024 | 2048 | 4096)
        || spc == 0
        || !spc.is_power_of_two()
        || num_fats == 0
        || num_fats > 2
    {
        return Ok(None);
    }
    let reserved = u16::from_le_bytes([bpb[14], bpb[15]]) as u32;
    let root_entries = u16::from_le_bytes([bpb[17], bpb[18]]) as u32;
    let ts16 = u16::from_le_bytes([bpb[19], bpb[20]]) as u32;
    let spf16 = u16::from_le_bytes([bpb[22], bpb[23]]) as u32;
    let ts32 = u32::from_le_bytes([bpb[32], bpb[33], bpb[34], bpb[35]]);
    let spf32 = u32::from_le_bytes([bpb[36], bpb[37], bpb[38], bpb[39]]);
    let is_fat32 = spf16 == 0 && root_entries == 0;
    let old_spf = if is_fat32 { spf32 } else { spf16 };
    let old_total = if ts16 != 0 { ts16 } else { ts32 };
    let root_dir_sectors = match is_fat32 {
        true => 0,
        false => (root_entries * 32).div_ceil(bytes_per_sector as u32),
    };
    let old_clusters =
        old_total.saturating_sub(reserved + num_fats * old_spf + root_dir_sectors) / spc;
    let fat_bits = match (is_fat32, old_clusters < 4085) {
        (true, _) => 32,
        (false, true) => 12,
        (false, false) => 16,
    };
    let width_max: u32 = match fat_bits {
        12 => 4084,
        16 => 65524,
        _ => 268_435_444,
    };
    let cap = max_clusters.map_or(width_max, |m| m.min(width_max));
    // The same layout the grower computes: the FAT only ever gets longer.
    let clusters = |total: u32| {
        let spf = compute_fat_sectors(
            total,
            reserved,
            num_fats,
            root_dir_sectors,
            spc,
            fat_bits,
            bytes_per_sector,
        )
        .max(old_spf);
        total.saturating_sub(reserved + num_fats * spf + root_dir_sectors) / spc
    };
    if clusters(old_total) > cap {
        return Ok(Some(old_total as u64 * bytes_per_sector as u64));
    }
    let (mut lo, mut hi) = (old_total, u32::MAX);
    if clusters(hi) <= cap {
        return Ok(Some(hi as u64 * bytes_per_sector as u64));
    }
    while hi - lo > 1 {
        let mid = lo + (hi - lo) / 2;
        match clusters(mid) <= cap {
            true => lo = mid,
            false => hi = mid,
        }
    }
    Ok(Some(lo as u64 * bytes_per_sector as u64))
}

/// Resize a FAT12/16/32 filesystem in-place within an output file.
///
/// The partition data must already be written starting at `partition_offset`.
/// This function:
///
/// - For shrinking: updates BPB `total_sectors` only (the oversized FAT is harmless)
/// - For growing: extends FAT tables with free cluster entries, shifting the
///   data region forward if the FAT needs additional sectors, then updates BPB
/// - For FAT32: also updates the backup BPB at sector 6 and the FSInfo sector
///
/// Silently returns `Ok(false)` for non-FAT partitions.
/// Returns `Ok(true)` if the resize was performed.
pub fn resize_fat_in_place(
    file: &mut (impl Read + Write + Seek),
    partition_offset: u64,
    new_total_sectors: u32,
    log_cb: &mut impl FnMut(&str),
) -> Result<bool> {
    // --- 1. Read and validate BPB ---
    file.seek(SeekFrom::Start(partition_offset))?;
    let mut bpb = [0u8; 512];
    file.read_exact(&mut bpb)?;

    if !standard_bpb_usable(&bpb) {
        return Ok(false); // Not a FAT BPB
    }

    let bytes_per_sector = u16::from_le_bytes([bpb[11], bpb[12]]);
    if !matches!(bytes_per_sector, 512 | 1024 | 2048 | 4096) {
        return Ok(false);
    }
    let bps = bytes_per_sector as u64;

    let sectors_per_cluster = bpb[13];
    if sectors_per_cluster == 0 || !sectors_per_cluster.is_power_of_two() {
        return Ok(false);
    }
    let spc = sectors_per_cluster as u32;

    let reserved_sectors = u16::from_le_bytes([bpb[14], bpb[15]]) as u32;
    let num_fats = bpb[16] as u32;
    if num_fats == 0 || num_fats > 2 {
        return Ok(false);
    }

    let root_entry_count = u16::from_le_bytes([bpb[17], bpb[18]]);
    let ts16 = u16::from_le_bytes([bpb[19], bpb[20]]);
    let spf16 = u16::from_le_bytes([bpb[22], bpb[23]]);
    let ts32 = u32::from_le_bytes([bpb[32], bpb[33], bpb[34], bpb[35]]);
    let spf32 = u32::from_le_bytes([bpb[36], bpb[37], bpb[38], bpb[39]]);

    let is_fat32 = spf16 == 0 && root_entry_count == 0;
    let old_spf = if is_fat32 { spf32 } else { spf16 as u32 };
    let old_total = if ts16 != 0 { ts16 as u32 } else { ts32 };

    if old_total == new_total_sectors {
        return Ok(false); // Nothing to do
    }

    let root_dir_sectors = if is_fat32 {
        0u32
    } else {
        (root_entry_count as u32 * 32).div_ceil(bytes_per_sector as u32)
    };

    // --- 2. Calculate old layout ---
    let old_data_start = reserved_sectors + num_fats * old_spf + root_dir_sectors;
    let old_data_sectors = old_total.saturating_sub(old_data_start);
    let old_clusters = old_data_sectors / spc;

    let fat_bits: u32 = if is_fat32 {
        32
    } else if old_clusters < 4085 {
        12
    } else {
        16
    };

    // --- 3. Calculate new layout ---
    // On shrink, we must keep the FAT (and thus the data region) at the old
    // sectors-per-FAT: shortening the FAT would move the root directory + data
    // region backward on disk, but this in-place resize deliberately doesn't
    // shift the data (that would require walking every cluster chain to check
    // nothing collides). Leaving the FAT at its old length just wastes a few
    // FAT sectors at the tail — all data stays exactly where it was, and the
    // FAT still describes the (smaller) cluster count correctly. We only grow
    // the FAT when a resize genuinely needs more entries.
    // Recomputed below if the request has to be capped, so this is a closure
    // rather than a straight-line calculation.
    let layout_for = |total: u32| -> (u32, u32) {
        let min_spf = compute_fat_sectors(
            total,
            reserved_sectors,
            num_fats,
            root_dir_sectors,
            spc,
            fat_bits,
            bytes_per_sector,
        );
        let spf = min_spf.max(old_spf);
        let data_start = reserved_sectors + num_fats * spf + root_dir_sectors;
        let clusters = total.saturating_sub(data_start) / spc;
        (spf, clusters)
    };
    let (mut new_spf, mut new_clusters) = layout_for(new_total_sectors);
    let mut new_total_sectors = new_total_sectors;

    // How many clusters the *current* width can address at all. These are the
    // classic limits every implementation uses to decide the type, and they
    // matter here because the FAT12/16 rule below can never return 32 for a
    // volume that is not already FAT32: a FAT16 grown past 65524 clusters would
    // otherwise compare equal to itself and sail straight through into a BPB
    // describing more clusters than its FAT can index.
    let max_clusters_for_width: u32 = match fat_bits {
        12 => 4084,
        16 => 65524,
        _ => 268_435_444,
    };

    // A growth that runs past the width's ceiling is capped at the largest size
    // this width can actually describe, rather than refused outright: the user
    // asked for more room and we give them all of it we can represent. Widening
    // the FAT to reach the rest would mean rewriting every entry at a new width,
    // which this in-place resize does not do.
    //
    // Writing the requested size without that rewrite is what the code used to
    // do, and it produced a filesystem claiming the whole container while its
    // FAT still described the old, smaller one - unmountable. Restoring an
    // 800 KB FAT12 floppy onto a 40 MB target is enough to hit it: 1600 sectors
    // -> 81920, far past FAT12's 4084-cluster ceiling. The restore reported
    // success and the image failed on its first directory read.
    let requested_total = new_total_sectors;
    if new_total_sectors > old_total && new_clusters > max_clusters_for_width {
        // Find the largest total this width can describe. Solving directly is
        // awkward because the FAT's own length depends on the cluster count it
        // has to cover (and for FAT12 that sizing is iterative), so search for
        // it instead: more sectors never yields fewer clusters, so the "fits in
        // this width" predicate crosses exactly once between the current size
        // (representable by definition - it is what the volume already is) and
        // the requested one.
        let mut lo = old_total;
        let mut hi = requested_total;
        while hi - lo > 1 {
            let mid = lo + (hi - lo) / 2;
            if layout_for(mid).1 <= max_clusters_for_width {
                lo = mid;
            } else {
                hi = mid;
            }
        }
        let capped_total = lo;

        // Re-derive through the same path the uncapped request took, so the
        // numbers we act on are the ones the resize will actually produce.
        let (capped_spf, capped_clusters_actual) = layout_for(capped_total);
        if capped_total <= old_total || capped_clusters_actual > max_clusters_for_width {
            // No representable growth left - the volume is already at (or past)
            // what this width can describe. Leave it alone.
            log_cb(&format!(
                "Warning: FAT resize: {} sectors declined - FAT{} already spans {} of its \
                 {} addressable clusters, so there is no room to grow without widening \
                 the FAT. Leaving it at {} sectors",
                requested_total, fat_bits, old_clusters, max_clusters_for_width, old_total,
            ));
            return Ok(false);
        }

        log_cb(&format!(
            "Warning: FAT resize: {} sectors is past what FAT{} can address ({} clusters, \
             max {}). Growing to the largest size this width can describe instead: {} \
             sectors ({} clusters). The remaining {} sectors stay unclaimed - using them \
             would mean converting to FAT{}, which rewrites every FAT entry and is not \
             something an in-place resize does",
            requested_total,
            fat_bits,
            new_clusters,
            max_clusters_for_width,
            capped_total,
            capped_clusters_actual,
            requested_total - capped_total,
            if fat_bits == 12 { 16 } else { 32 },
        ));

        new_total_sectors = capped_total;
        new_spf = capped_spf;
        new_clusters = capped_clusters_actual;
    }

    // Re-derive the type from the (possibly capped) cluster count.
    let new_fat_bits = if is_fat32 {
        32
    } else if new_clusters < 4085 {
        12
    } else {
        16
    };
    if new_fat_bits != fat_bits || new_clusters > max_clusters_for_width {
        // Still not representable at this width. Growth was handled above, so
        // this is the shrink direction: the cluster count fell *below* this
        // width's floor, which by the standard rule makes it a narrower type.
        // Capping doesn't help there - the nearest representable size is
        // *larger* than what was asked for, and a filesystem bigger than the
        // partition holding it is worse than one that simply didn't shrink.
        log_cb(&format!(
            "Warning: FAT resize: {} sectors declined - {} clusters makes this a FAT{} \
             volume by the usual rule, not FAT{}. Converting the width means rewriting \
             every FAT entry, which this in-place resize does not do, and writing the new \
             size without it would leave a volume whose BPB and FAT disagree. Leaving it \
             at {} sectors",
            requested_total, new_clusters, new_fat_bits, fat_bits, old_total,
        ));
        return Ok(false);
    }

    let growing = new_total_sectors > old_total;
    let fat_needs_growth = new_spf > old_spf;

    log_cb(&format!(
        "FAT{}: clusters {} -> {}, spf {} -> {}",
        fat_bits, old_clusters, new_clusters, old_spf, new_spf,
    ));

    // --- 4. Growing with FAT growth: shift data + extend FAT ---
    if growing && fat_needs_growth {
        let shift_sectors = (new_spf - old_spf) * num_fats;
        let shift_bytes = shift_sectors as u64 * bps;

        // Read old FAT data (one copy — both copies are identical)
        let old_fat_start = partition_offset + reserved_sectors as u64 * bps;
        file.seek(SeekFrom::Start(old_fat_start))?;
        let old_fat_bytes = old_spf as usize * bps as usize;
        let mut fat_data = vec![0u8; old_fat_bytes];
        file.read_exact(&mut fat_data)?;

        // Shift rootdir (FAT12/16) + data region forward to make room for larger FATs
        let move_start_sector = reserved_sectors + num_fats * old_spf;
        let move_start = partition_offset + move_start_sector as u64 * bps;
        let move_end = partition_offset + old_total as u64 * bps;

        if move_end > move_start {
            shift_region_forward(file, move_start, move_end, shift_bytes)?;
            log_cb(&format!(
                "Shifted data region forward by {} sectors",
                shift_sectors,
            ));
        }

        // Extend FAT data with free entries (zero = free for all FAT types)
        let new_fat_bytes = new_spf as usize * bps as usize;
        fat_data.resize(new_fat_bytes, 0);

        // Write extended FAT to each copy
        log_cb(&format!(
            "Writing {} FAT copies of {} bytes each...",
            num_fats, new_fat_bytes
        ));
        for i in 0..num_fats as u64 {
            let fat_pos =
                partition_offset + reserved_sectors as u64 * bps + i * new_fat_bytes as u64;
            log_cb(&format!("FAT copy {}: seeking to offset {}", i, fat_pos));
            file.seek(SeekFrom::Start(fat_pos)).with_context(|| {
                format!("failed to seek to FAT copy {} at offset {}", i, fat_pos)
            })?;
            log_cb(&format!("FAT copy {}: writing {} bytes", i, fat_data.len()));
            file.write_all(&fat_data).with_context(|| {
                format!("failed to write FAT copy {} ({} bytes)", i, fat_data.len())
            })?;
        }

        log_cb(&format!(
            "Extended FAT: {} -> {} sectors per copy",
            old_spf, new_spf,
        ));

        // Flush FAT writes before updating BPB
        file.flush().context("failed to flush FAT writes")?;
    } else if growing {
        log_cb("FAT has spare capacity, no table extension needed");
    }

    // --- 5. Update BPB ---
    patch_bpb_total_sectors(&mut bpb, new_total_sectors, ts16);
    if new_spf != old_spf {
        if is_fat32 {
            bpb[36..40].copy_from_slice(&new_spf.to_le_bytes());
        } else {
            bpb[22..24].copy_from_slice(&(new_spf as u16).to_le_bytes());
        }
    }
    log_cb("Updating BPB with new parameters...");
    write_bpb(file, partition_offset, &bpb, is_fat32, bytes_per_sector)
        .context("failed to write updated BPB")?;
    log_cb("BPB updated successfully");

    // Flush writes before reading (required for raw devices on macOS)
    file.flush()
        .context("failed to flush before reading FAT flags")?;

    // --- 6. Set FAT dirty/clean flags ---
    // FAT[1] contains volume status flags. After manipulation we must set the
    // clean shutdown + no I/O error bits, otherwise Windows 95/98 and scandisk
    // will detect corruption.
    // FAT12 has no dirty flags in FAT[1].
    //
    // NOTE: On macOS raw devices (/dev/rdisk), read-after-write may fail with EINVAL.
    // The caller should close this file handle and reopen before calling set_fat_clean_flags().

    log_cb("FAT resize complete (clean flags must be set separately after reopening file)");
    Ok(true)
}

/// Set FAT clean shutdown flags in FAT[1] for FAT16/32 filesystems.
/// Should be called AFTER resize_fat_in_place() with a fresh file handle (reopened).
pub fn set_fat_clean_flags(
    file: &mut (impl Read + Write + Seek),
    partition_offset: u64,
    log_cb: &mut impl FnMut(&str),
) -> Result<()> {
    // Read BPB to get filesystem parameters
    file.seek(SeekFrom::Start(partition_offset))?;
    let mut bpb = [0u8; 512];
    file.read_exact(&mut bpb)?;

    if !standard_bpb_usable(&bpb) {
        return Ok(()); // Not a FAT BPB
    }

    let bytes_per_sector = u16::from_le_bytes([bpb[11], bpb[12]]);
    let reserved_sectors = u16::from_le_bytes([bpb[14], bpb[15]]) as u32;
    let num_fats = bpb[16] as u32;
    let spf16 = u16::from_le_bytes([bpb[22], bpb[23]]);
    let root_entry_count = u16::from_le_bytes([bpb[17], bpb[18]]);
    let is_fat32 = spf16 == 0 && root_entry_count == 0;

    let sectors_per_fat = if is_fat32 {
        u32::from_le_bytes([bpb[36], bpb[37], bpb[38], bpb[39]])
    } else {
        spf16 as u32
    };

    let fat_bits = if is_fat32 {
        32
    } else if spf16 > 0 {
        // Determine FAT12 vs FAT16 based on cluster count
        let total_sectors16 = u16::from_le_bytes([bpb[19], bpb[20]]);
        let total_sectors32 = u32::from_le_bytes([bpb[32], bpb[33], bpb[34], bpb[35]]);
        let total_sectors = if total_sectors16 != 0 {
            total_sectors16 as u32
        } else {
            total_sectors32
        };
        let root_dir_sectors = (root_entry_count as u32 * 32).div_ceil(bytes_per_sector as u32);
        let data_sectors = total_sectors
            .saturating_sub(reserved_sectors)
            .saturating_sub(num_fats * spf16 as u32)
            .saturating_sub(root_dir_sectors);
        let sectors_per_cluster = bpb[13] as u32;
        let cluster_count = data_sectors.checked_div(sectors_per_cluster).unwrap_or(0);
        if cluster_count < 4085 {
            12
        } else {
            16
        }
    } else {
        return Ok(()); // Invalid
    };

    if fat_bits == 12 {
        return Ok(()); // FAT12 has no clean flags
    }

    log_cb(&format!("Setting FAT{} clean shutdown flags...", fat_bits));

    let bps = bytes_per_sector as u64;
    let fat_start = partition_offset + reserved_sectors as u64 * bps;

    for fat_copy in 0..num_fats as u64 {
        let fat_copy_start = fat_start + fat_copy * sectors_per_fat as u64 * bps;

        // Read the entire first sector of this FAT copy (sector-aligned I/O
        // required on raw devices like macOS /dev/rdiskN)
        file.seek(SeekFrom::Start(fat_copy_start))
            .with_context(|| {
                format!(
                    "failed to seek to FAT copy start at offset {}",
                    fat_copy_start
                )
            })?;
        let mut sector = [0u8; 512];
        file.read_exact(&mut sector)
            .context("failed to read FAT sector for clean flags")?;

        match fat_bits {
            16 => {
                // FAT16: entry 1 at byte offset 2
                let mut val = u16::from_le_bytes([sector[2], sector[3]]);
                val |= 0xC000; // bit 15 = clean shutdown, bit 14 = no I/O errors
                sector[2..4].copy_from_slice(&val.to_le_bytes());
            }
            32 => {
                // FAT32: entry 1 at byte offset 4
                let mut val = u32::from_le_bytes([sector[4], sector[5], sector[6], sector[7]]);
                val |= 0x0C00_0000; // bit 27 = clean shutdown, bit 26 = no I/O errors
                sector[4..8].copy_from_slice(&val.to_le_bytes());
            }
            _ => unreachable!(),
        }

        // Write the modified sector back
        file.seek(SeekFrom::Start(fat_copy_start))?;
        file.write_all(&sector)
            .context("failed to write FAT sector with clean flags")?;
    }

    log_cb(&format!(
        "FAT{}: set clean shutdown flags in FAT[1]",
        fat_bits
    ));

    Ok(())
}

/// Validate the integrity of a FAT filesystem after resize/manipulation.
///
/// Checks BPB consistency, FAT[0] media byte, FAT[1] clean flags,
/// FSInfo signatures (FAT32), and cluster chain bounds.
/// Returns a list of warning messages (empty = all good).
pub fn validate_fat_integrity(
    file: &mut (impl Read + Write + Seek),
    partition_offset: u64,
    log_cb: &mut impl FnMut(&str),
) -> Result<Vec<String>> {
    let mut warnings = Vec::new();

    // Read BPB
    file.seek(SeekFrom::Start(partition_offset))?;
    let mut bpb = [0u8; 512];
    file.read_exact(&mut bpb)?;

    if !standard_bpb_usable(&bpb) {
        warnings.push("BPB: invalid jump instruction".to_string());
        return Ok(warnings);
    }

    let bytes_per_sector = u16::from_le_bytes([bpb[11], bpb[12]]);
    if !matches!(bytes_per_sector, 512 | 1024 | 2048 | 4096) {
        warnings.push(format!(
            "BPB: invalid bytes_per_sector: {}",
            bytes_per_sector
        ));
        return Ok(warnings);
    }
    let bps = bytes_per_sector as u64;

    let sectors_per_cluster = bpb[13];
    if sectors_per_cluster == 0 || !sectors_per_cluster.is_power_of_two() {
        warnings.push(format!(
            "BPB: invalid sectors_per_cluster: {}",
            sectors_per_cluster
        ));
        return Ok(warnings);
    }
    let spc = sectors_per_cluster as u32;

    let reserved_sectors = u16::from_le_bytes([bpb[14], bpb[15]]) as u32;
    let num_fats = bpb[16] as u32;
    let root_entry_count = u16::from_le_bytes([bpb[17], bpb[18]]);
    let ts16 = u16::from_le_bytes([bpb[19], bpb[20]]);
    let spf16 = u16::from_le_bytes([bpb[22], bpb[23]]);
    let ts32 = u32::from_le_bytes([bpb[32], bpb[33], bpb[34], bpb[35]]);
    let spf32 = u32::from_le_bytes([bpb[36], bpb[37], bpb[38], bpb[39]]);

    let is_fat32 = spf16 == 0 && root_entry_count == 0;
    let spf = if is_fat32 { spf32 } else { spf16 as u32 };
    let total = if ts16 != 0 { ts16 as u32 } else { ts32 };

    let root_dir_sectors = if is_fat32 {
        0u32
    } else {
        (root_entry_count as u32 * 32).div_ceil(bytes_per_sector as u32)
    };

    let data_start = reserved_sectors + num_fats * spf + root_dir_sectors;
    let data_sectors = total.saturating_sub(data_start);
    let clusters = data_sectors / spc;

    let fat_bits: u32 = if is_fat32 {
        32
    } else if clusters < 4085 {
        12
    } else {
        16
    };

    // Check BPB self-consistency
    if data_start > total {
        warnings.push(format!(
            "BPB: data_start ({}) > total_sectors ({})",
            data_start, total
        ));
    }

    // Check FAT[0] media byte and FAT[1] clean flags
    // Read the first sector of the FAT (sector-aligned I/O for raw device compat)
    let fat_start = partition_offset + reserved_sectors as u64 * bps;
    file.seek(SeekFrom::Start(fat_start))?;
    let mut fat_sector = [0u8; 512];
    file.read_exact(&mut fat_sector)?;

    match fat_bits {
        12 => {
            let val = u16::from_le_bytes([fat_sector[0], fat_sector[1]]) & 0x0FFF;
            let media = bpb[21];
            if val != (0x0F00 | media as u16) {
                warnings.push(format!(
                    "FAT12: FAT[0] = 0x{:03X}, expected 0x{:03X}",
                    val,
                    0x0F00 | media as u16
                ));
            }
        }
        16 => {
            // FAT[0] at bytes 0-1, FAT[1] at bytes 2-3
            let val0 = u16::from_le_bytes([fat_sector[0], fat_sector[1]]);
            if val0 & 0x00FF != bpb[21] as u16 {
                warnings.push(format!(
                    "FAT16: FAT[0] low byte = 0x{:02X}, media byte = 0x{:02X}",
                    val0 & 0xFF,
                    bpb[21]
                ));
            }
            let val1 = u16::from_le_bytes([fat_sector[2], fat_sector[3]]);
            if val1 & 0x8000 == 0 {
                warnings.push("FAT16: FAT[1] clean shutdown bit not set".to_string());
            }
            if val1 & 0x4000 == 0 {
                warnings.push("FAT16: FAT[1] no-error bit not set".to_string());
            }
        }
        32 => {
            // FAT[0] at bytes 0-3, FAT[1] at bytes 4-7
            let val0 =
                u32::from_le_bytes([fat_sector[0], fat_sector[1], fat_sector[2], fat_sector[3]])
                    & 0x0FFF_FFFF;
            if val0 & 0xFF != bpb[21] as u32 {
                warnings.push(format!(
                    "FAT32: FAT[0] low byte = 0x{:02X}, media byte = 0x{:02X}",
                    val0 & 0xFF,
                    bpb[21]
                ));
            }
            let val1 =
                u32::from_le_bytes([fat_sector[4], fat_sector[5], fat_sector[6], fat_sector[7]]);
            if val1 & 0x0800_0000 == 0 {
                warnings.push("FAT32: FAT[1] clean shutdown bit not set".to_string());
            }
            if val1 & 0x0400_0000 == 0 {
                warnings.push("FAT32: FAT[1] no-error bit not set".to_string());
            }
        }
        _ => {}
    }

    // Check FSInfo (FAT32 only)
    if is_fat32 {
        let fsinfo_sector = u16::from_le_bytes([bpb[48], bpb[49]]);
        if fsinfo_sector > 0 && (fsinfo_sector as u32) < reserved_sectors {
            let fsinfo_offset = partition_offset + fsinfo_sector as u64 * bps;
            file.seek(SeekFrom::Start(fsinfo_offset))?;
            let mut fsinfo = [0u8; 512];
            file.read_exact(&mut fsinfo)?;

            let sig1 = u32::from_le_bytes(fsinfo[0..4].try_into().unwrap());
            let sig2 = u32::from_le_bytes(fsinfo[484..488].try_into().unwrap());
            if sig1 != 0x41615252 {
                warnings.push(format!("FSInfo: bad signature1 0x{:08X}", sig1));
            }
            if sig2 != 0x61417272 {
                warnings.push(format!("FSInfo: bad signature2 0x{:08X}", sig2));
            }

            let free_count = u32::from_le_bytes(fsinfo[488..492].try_into().unwrap());
            if free_count != 0xFFFF_FFFF && free_count > clusters {
                warnings.push(format!(
                    "FSInfo: free_count ({}) > total clusters ({})",
                    free_count, clusters
                ));
            }
        }
    }

    // Check for cluster chains referencing beyond total
    let fat_byte_size = spf as u64 * bps;
    file.seek(SeekFrom::Start(fat_start))?;
    let mut fat_data = vec![0u8; fat_byte_size as usize];
    file.read_exact(&mut fat_data)?;

    let total_entries = clusters + 2;
    let mut out_of_bounds = 0u32;
    for cluster in 2..total_entries {
        let entry = match fat_bits {
            12 => {
                let byte_off = (cluster as usize * 3) / 2;
                if byte_off + 1 >= fat_data.len() {
                    continue;
                }
                let val = u16::from_le_bytes([fat_data[byte_off], fat_data[byte_off + 1]]);
                if cluster & 1 == 1 {
                    (val >> 4) as u32
                } else {
                    (val & 0x0FFF) as u32
                }
            }
            16 => {
                let off = cluster as usize * 2;
                if off + 1 >= fat_data.len() {
                    continue;
                }
                u16::from_le_bytes([fat_data[off], fat_data[off + 1]]) as u32
            }
            32 => {
                let off = cluster as usize * 4;
                if off + 3 >= fat_data.len() {
                    continue;
                }
                u32::from_le_bytes([
                    fat_data[off],
                    fat_data[off + 1],
                    fat_data[off + 2],
                    fat_data[off + 3],
                ]) & 0x0FFF_FFFF
            }
            _ => continue,
        };

        // Check if entry points to a valid cluster (not free, not EOC, not bad)
        let is_free = entry == 0;
        let is_eoc = match fat_bits {
            12 => entry >= 0x0FF8,
            16 => entry >= 0xFFF8,
            32 => entry >= 0x0FFF_FFF8,
            _ => false,
        };
        let is_bad = match fat_bits {
            12 => entry == 0x0FF7,
            16 => entry == 0xFFF7,
            32 => entry == 0x0FFF_FFF7,
            _ => false,
        };

        if !is_free && !is_eoc && !is_bad && (entry < 2 || entry >= total_entries) {
            out_of_bounds += 1;
        }
    }

    if out_of_bounds > 0 {
        warnings.push(format!(
            "{} cluster(s) reference beyond total ({})",
            out_of_bounds, total_entries
        ));
    }

    for w in &warnings {
        log_cb(&format!("FAT validation warning: {}", w));
    }
    if warnings.is_empty() {
        log_cb("FAT validation: all checks passed");
    }

    Ok(warnings)
}

/// Whether the FAT volume here has no BPB of its own, so nothing on it records its size.
pub fn lacks_bpb(file: &mut (impl Read + Seek), partition_offset: u64) -> bool {
    crate::patch::read_boot_sector(file, partition_offset).map_or(true, |bpb| {
        !standard_bpb_usable(&bpb) && crate::fat_nobpb::infer_bpb(file, partition_offset).is_some()
    })
}

/// Update the BPB hidden sectors field (offset 0x1C) with the partition's
/// actual start LBA. This field must match the partition's position on disk.
pub fn patch_bpb_hidden_sectors(
    file: &mut (impl Read + Write + Seek),
    partition_offset: u64,
    start_lba: u64,
    log_cb: &mut impl FnMut(&str),
) -> Result<()> {
    let mut bpb = crate::patch::read_boot_sector(file, partition_offset)?;

    if !has_fat_boot_start(&bpb) {
        return Ok(()); // Not a FAT BPB
    }
    // NTFS keeps a backup boot sector, which only its own patcher rewrites.
    if &bpb[3..11] == b"NTFS    " {
        return Ok(());
    }

    let bytes_per_sector = u16::from_le_bytes([bpb[11], bpb[12]]);
    if !matches!(bytes_per_sector, 512 | 1024 | 2048 | 4096) {
        return Ok(()); // Not a valid FAT BPB
    }
    // On a BPB-less floppy 0x1C is boot code, not a hidden-sectors field; on a larger target the
    // format is no longer recognised, but such a floppy is never a partition (NTFS has no FATs).
    if !standard_bpb_usable(&bpb)
        && ((start_lba == 0 && bpb[16] != 0)
            || crate::fat_nobpb::infer_bpb(file, partition_offset).is_some())
    {
        return Ok(());
    }

    if let Some(old_hidden) = crate::patch::patch_u32_le_in_buf(&mut bpb, 0x1C, start_lba as u32) {
        // NTFS and HPFS keep hidden sectors here too and need the patch, but
        // they have no FAT: zero FATs is what tells them apart from FAT32.
        let num_fats = bpb[16];
        let spf16 = u16::from_le_bytes([bpb[22], bpb[23]]);
        let root_entry_count = u16::from_le_bytes([bpb[17], bpb[18]]);
        let is_fat32 = (1..=2).contains(&num_fats) && spf16 == 0 && root_entry_count == 0;

        write_bpb(file, partition_offset, &bpb, is_fat32, bytes_per_sector)?;
        log_cb(&format!(
            "Patched BPB hidden sectors: {} -> {}",
            old_hidden, start_lba as u32
        ));
    }

    Ok(())
}

/// Patch BPB total_sectors fields (16-bit or 32-bit) in a BPB buffer.
fn patch_bpb_total_sectors(bpb: &mut [u8; 512], new_total: u32, old_ts16: u16) {
    if old_ts16 != 0 && new_total <= u16::MAX as u32 {
        bpb[19..21].copy_from_slice(&(new_total as u16).to_le_bytes());
        bpb[32..36].copy_from_slice(&0u32.to_le_bytes());
    } else {
        bpb[19..21].copy_from_slice(&0u16.to_le_bytes());
        bpb[32..36].copy_from_slice(&new_total.to_le_bytes());
    }
}

/// Write a BPB to the primary boot sector and (for FAT32) the backup at sector 6.
fn write_bpb(
    file: &mut (impl Write + Seek),
    partition_offset: u64,
    bpb: &[u8; 512],
    is_fat32: bool,
    bytes_per_sector: u16,
) -> Result<()> {
    file.seek(SeekFrom::Start(partition_offset))?;
    file.write_all(bpb)?;
    // BkBootSec says where the copy lives; a value outside the reserved area
    // (NTFS reserves 0 sectors, HPFS 1) means there is none to update.
    let backup_sector = u16::from_le_bytes([bpb[0x32], bpb[0x33]]);
    let reserved = u16::from_le_bytes([bpb[0x0E], bpb[0x0F]]);
    if is_fat32 && backup_sector > 0 && backup_sector < reserved {
        let backup = partition_offset + backup_sector as u64 * bytes_per_sector as u64;
        file.seek(SeekFrom::Start(backup))?;
        file.write_all(bpb)?;
    }
    Ok(())
}

/// Compute the number of sectors needed for one FAT copy given the partition
/// parameters and FAT type.
fn compute_fat_sectors(
    total_sectors: u32,
    reserved: u32,
    num_fats: u32,
    root_dir_sectors: u32,
    sectors_per_cluster: u32,
    fat_bits: u32,
    bytes_per_sector: u16,
) -> u32 {
    let avail = total_sectors.saturating_sub(reserved + root_dir_sectors) as u64;
    let bps = bytes_per_sector as u64;
    let spc = sectors_per_cluster as u64;
    let n = num_fats as u64;

    match fat_bits {
        12 => {
            // FAT12: 1.5 bytes per entry — use iterative approach
            let mut spf = 1u32;
            loop {
                let data_sectors = avail.saturating_sub(n * spf as u64);
                let clusters = data_sectors / spc;
                let fat_bytes = ((clusters + 2) * 3).div_ceil(2);
                let needed = fat_bytes.div_ceil(bps) as u32;
                if needed <= spf {
                    return spf;
                }
                spf = needed;
            }
        }
        16 => {
            // FAT16: 2 bytes per entry
            // Closed-form: ceil(2 * (avail + 2*spc) / (bps*spc + 2*n))
            let num = 2 * (avail + 2 * spc);
            let den = bps * spc + 2 * n;
            num.div_ceil(den) as u32
        }
        32 => {
            // FAT32: 4 bytes per entry
            let num = 4 * (avail + 2 * spc);
            let den = bps * spc + 4 * n;
            num.div_ceil(den) as u32
        }
        _ => 1,
    }
}

/// Shift a region of a file forward by `shift` bytes.
/// Reads backward from the end to avoid overwriting unread data.
fn shift_region_forward(
    file: &mut (impl Read + Write + Seek),
    src_start: u64,
    src_end: u64,
    shift: u64,
) -> Result<()> {
    let data_len = src_end.saturating_sub(src_start);
    if data_len == 0 || shift == 0 {
        return Ok(());
    }

    let mut buf = vec![0u8; CHUNK_SIZE];
    let mut remaining = data_len;

    // Copy backward: read from the end, write to offset + shift
    while remaining > 0 {
        let chunk = remaining.min(CHUNK_SIZE as u64);
        let read_pos = src_start + remaining - chunk;

        file.seek(SeekFrom::Start(read_pos))?;
        file.read_exact(&mut buf[..chunk as usize])?;

        file.seek(SeekFrom::Start(read_pos + shift))?;
        file.write_all(&buf[..chunk as usize])?;

        remaining -= chunk;
    }

    // Zero-fill the gap left by the shift
    let zeros = vec![0u8; CHUNK_SIZE];
    let mut gap = shift;
    file.seek(SeekFrom::Start(src_start))?;
    while gap > 0 {
        let n = (gap as usize).min(CHUNK_SIZE);
        file.write_all(&zeros[..n])?;
        gap -= n as u64;
    }

    Ok(())
}

/// Count the number of free (zero-value) cluster entries in the FAT.
#[allow(dead_code)]
fn compute_free_clusters(
    file: &mut (impl Read + Seek),
    partition_offset: u64,
    reserved_sectors: u32,
    sectors_per_fat: u32,
    total_clusters: u32,
    bps: u64,
    fat_bits: u32,
) -> Result<u32> {
    let fat_start = partition_offset + reserved_sectors as u64 * bps;
    let fat_size = sectors_per_fat as u64 * bps;
    file.seek(SeekFrom::Start(fat_start))?;
    let mut fat_data = vec![0u8; fat_size as usize];
    file.read_exact(&mut fat_data)?;

    let total_entries = total_clusters + 2;
    let mut free_count: u32 = 0;

    for cluster in 2..total_entries {
        let entry = match fat_bits {
            12 => {
                let byte_off = (cluster as usize * 3) / 2;
                if byte_off + 1 >= fat_data.len() {
                    0
                } else {
                    let val = u16::from_le_bytes([fat_data[byte_off], fat_data[byte_off + 1]]);
                    if cluster & 1 == 1 {
                        (val >> 4) as u32
                    } else {
                        (val & 0x0FFF) as u32
                    }
                }
            }
            16 => {
                let off = cluster as usize * 2;
                if off + 1 >= fat_data.len() {
                    0
                } else {
                    u16::from_le_bytes([fat_data[off], fat_data[off + 1]]) as u32
                }
            }
            32 => {
                let off = cluster as usize * 4;
                if off + 3 >= fat_data.len() {
                    0
                } else {
                    u32::from_le_bytes([
                        fat_data[off],
                        fat_data[off + 1],
                        fat_data[off + 2],
                        fat_data[off + 3],
                    ]) & 0x0FFF_FFFF
                }
            }
            _ => 0,
        };
        if entry == 0 {
            free_count += 1;
        }
    }

    Ok(free_count)
}

/// Build a freshly-formatted FAT12, FAT16, or FAT32 volume in memory.
///
/// Auto-selects by size:
/// - ≤ 32 MiB → FAT12 (classic floppy / small CF)
/// - ≤ 2 GiB → FAT16
/// - > 2 GiB → FAT32 (with FSInfo + backup-boot sector)
///
/// `label` is the 11-byte short volume label written to the BPB + a
/// root directory volume-ID entry. Padded with spaces; characters
/// beyond 11 bytes are truncated; non-ASCII is replaced with `_`.
///
/// `size_bytes` must be at least 64 KiB (FAT12/16) or 33 MiB (FAT32).
/// It is rounded down to a 512-byte sector boundary.
/// Pre-computed geometry for a blank FAT image of a given size. Lets
/// callers (e.g. the file-aware GHO reader) format only the metadata
/// region into a sparse sink without allocating the full image.
#[derive(Debug, Clone, Copy)]
pub struct FatBlankLayout {
    pub fat_type: FatType,
    pub bytes_per_sector: u32,
    pub sectors_per_cluster: u32,
    pub reserved_sectors: u16,
    pub num_fats: u8,
    pub root_entry_count: u16,
    pub root_dir_sectors: u32,
    pub sectors_per_fat: u32,
    pub fsinfo_sector: u16,
    pub backup_boot_sector: u16,
    pub total_sectors: u32,
}

impl FatBlankLayout {
    /// Byte offset where the data region (cluster 2 onwards) begins.
    pub fn data_start_byte(&self) -> u64 {
        let sector = self.reserved_sectors as u32
            + (self.num_fats as u32 * self.sectors_per_fat)
            + self.root_dir_sectors;
        sector as u64 * self.bytes_per_sector as u64
    }

    /// Total image size in bytes.
    pub fn image_size(&self) -> u64 {
        self.total_sectors as u64 * self.bytes_per_sector as u64
    }

    /// Cluster size in bytes.
    pub fn cluster_size(&self) -> u64 {
        self.bytes_per_sector as u64 * self.sectors_per_cluster as u64
    }
}

/// Compute the layout that [`create_blank_fat`] would use for `size_bytes`.
pub fn compute_fat_blank_layout(size_bytes: u64) -> Result<FatBlankLayout> {
    compute_fat_blank_layout_with_sector_size(size_bytes, 512)
}

/// Like [`compute_fat_blank_layout`], but lets the caller choose the
/// logical sector size. Needed for X68000 SCSI HDDs (1024-byte sectors)
/// and SASI HDDs (256-byte sectors) so the generated FAT BPB matches
/// the donor partition boot sector's sector-size assumption when
/// rusty-backup's `x68k_hdd_builder::extract_partition_boot_sector`
/// overlays a real Sharp `hd0.hds`-style boot block.
///
/// `bytes_per_sector` must be one of `256`, `512`, `1024`, `2048`. For
/// anything other than `512` the FAT12/16 cutoff thresholds stay the
/// same in *byte* terms — the cluster-count budget for FAT12 (≤ 4084)
/// drives the sectors-per-cluster picker.
pub fn compute_fat_blank_layout_with_sector_size(
    size_bytes: u64,
    bytes_per_sector: u32,
) -> Result<FatBlankLayout> {
    compute_fat_blank_layout_forced(size_bytes, bytes_per_sector, false)
}

/// Like [`compute_fat_blank_layout_with_sector_size`], but can be told to emit
/// FAT32 whatever the capacity.
///
/// Needed because an EFI System Partition is FAT32 and typically 100-512 MiB:
/// firmware wants the FAT32 BPB, and size-based selection would hand back
/// FAT16 for every ESP anyone actually builds.
pub fn compute_fat_blank_layout_forced(
    size_bytes: u64,
    bytes_per_sector: u32,
    force_fat32: bool,
) -> Result<FatBlankLayout> {
    if size_bytes < 64 * 1024 {
        return Err(anyhow::anyhow!(
            "FAT volume must be at least 64 KiB, got {size_bytes}"
        ));
    }
    if !matches!(bytes_per_sector, 256 | 512 | 1024 | 2048) {
        return Err(anyhow::anyhow!(
            "bytes_per_sector must be 256/512/1024/2048, got {bytes_per_sector}"
        ));
    }

    let total_sectors_u64 = size_bytes / bytes_per_sector as u64;
    if total_sectors_u64 > u32::MAX as u64 {
        return Err(anyhow::anyhow!(
            "FAT volume size {size_bytes} exceeds u32 sector range"
        ));
    }
    let total_sectors = total_sectors_u64 as u32;

    let num_fats: u8 = 2;

    // Size the FAT table for a candidate (type, root-dir, cluster-size) and
    // return the settled `(sectors_per_fat, cluster_count)`. `FatFilesystem::open`
    // derives the FAT type purely from the cluster count, so the caller uses this
    // to pick the type that is *self-consistent* with the FAT it sizes — the whole
    // point of this function. (An undersized FAT was the pre-fix bug: a FAT12
    // label whose cluster count actually implied FAT16, with the FAT sized for
    // 12-bit entries.)
    let size_fat = |fat_type: FatType, root_entry_count: u16, spc: u32| -> Result<(u32, u32)> {
        let reserved: u32 = if fat_type == FatType::Fat32 { 32 } else { 1 };
        let root_dir_sectors = (root_entry_count as u32 * 32).div_ceil(bytes_per_sector);
        let mut spf: u32 = 1;
        loop {
            let data_start = reserved + num_fats as u32 * spf + root_dir_sectors;
            if data_start >= total_sectors {
                return Err(anyhow::anyhow!(
                    "FAT geometry overflowed (data_start={data_start} >= total_sectors={total_sectors})"
                ));
            }
            let clusters = (total_sectors - data_start) / spc;
            let fat_bytes_needed = match fat_type {
                FatType::Fat12 => ((clusters + 2) as u64 * 3).div_ceil(2) as u32,
                FatType::Fat16 => (clusters + 2) * 2,
                FatType::Fat32 => (clusters + 2) * 4,
            };
            let needed_spf = fat_bytes_needed.div_ceil(bytes_per_sector);
            if needed_spf <= spf {
                return Ok((spf, clusters));
            }
            spf = needed_spf;
        }
    };

    // --- FAT32: capacity above 2 GiB, or asked for outright. Distinct BPB
    //     shape (32 reserved sectors, no fixed root directory, FSInfo + backup
    //     boot). ---
    //
    // Size alone cannot decide this. An EFI System Partition is FAT32 and is
    // routinely 100-512 MiB, so "big enough for FAT32" and "must be FAT32" are
    // different questions - firmware wants the FAT32 BPB regardless of how
    // little the partition holds. Without `force_fat32` the only way to get a
    // FAT32 volume out of this formatter was to ask for more than 2 GiB of it.
    if force_fat32 || size_bytes > 2u64 * 1024 * 1024 * 1024 {
        // Smallest cluster the size allows, so a small volume still clears the
        // spec's 65525-cluster FAT32 floor: 512-byte clusters reach it from
        // ~32 MiB up. Below that the volume is under-clustered for the letter
        // of the spec, which mkfs.vfat also permits and which `open` reads back
        // correctly - it takes the type from the BPB before the cluster count,
        // exactly for these.
        let spc: u32 = match size_bytes {
            0..=2_147_483_648 => 1,
            2_147_483_649..=8_589_934_592 => 8,
            8_589_934_593..=17_179_869_184 => 16,
            17_179_869_185..=34_359_738_368 => 32,
            _ => 64,
        };
        let (sectors_per_fat, _clusters) = size_fat(FatType::Fat32, 0, spc)?;
        return Ok(FatBlankLayout {
            fat_type: FatType::Fat32,
            bytes_per_sector,
            sectors_per_cluster: spc,
            reserved_sectors: 32,
            num_fats,
            root_entry_count: 0,
            root_dir_sectors: 0,
            sectors_per_fat,
            fsinfo_sector: 1,
            backup_boot_sector: 6,
            total_sectors,
        });
    }

    // --- FAT12 / FAT16: identical BPB shape (1 reserved sector, fixed root
    //     directory). The type is whatever the cluster count resolves to under
    //     `open`'s thresholds (<4085 = FAT12), and the FAT is sized precisely for
    //     that type. Cluster size is chosen by capacity; it is only bumped to
    //     escape the narrow FAT12/16 boundary "dead zone" where neither type is
    //     self-consistent (unreachable for the size table below, but kept as a
    //     guard). ---
    let mut spc: u32 = match size_bytes {
        0..=2_097_152 => 1,
        2_097_153..=8_388_608 => 2,
        8_388_609..=16_777_216 => 4,
        16_777_217..=33_554_432 => 8,
        _ => {
            // 32 MiB .. 2 GiB: keep the cluster count under the FAT16 ceiling.
            let mut s: u32 = 1;
            while (total_sectors / s) > 65_500 && s < 64 {
                s *= 2;
            }
            s
        }
    };

    let make =
        |fat_type: FatType, root_entry_count: u16, spc: u32, sectors_per_fat: u32| FatBlankLayout {
            fat_type,
            bytes_per_sector,
            sectors_per_cluster: spc,
            reserved_sectors: 1,
            num_fats,
            root_entry_count,
            root_dir_sectors: (root_entry_count as u32 * 32).div_ceil(bytes_per_sector),
            sectors_per_fat,
            fsinfo_sector: 0,
            backup_boot_sector: 0,
            total_sectors,
        };

    loop {
        // Try FAT16 first: its 16-bit entries make the largest FAT, hence the
        // lowest cluster count, so if *this* already reaches the FAT16 range the
        // volume is unambiguously FAT16.
        let (spf16, cl16) = size_fat(FatType::Fat16, 512, spc)?;
        if cl16 >= 4085 {
            return Ok(make(FatType::Fat16, 512, spc, spf16));
        }

        // FAT16 sizing lands below the FAT12 ceiling; size for FAT12 (224 root
        // entries, the floppy convention) and confirm it stays below it.
        let (spf12, cl12) = size_fat(FatType::Fat12, 224, spc)?;
        if cl12 < 4085 {
            return Ok(make(FatType::Fat12, 224, spc, spf12));
        }

        // Dead zone: FAT12 sizing reaches the ceiling while FAT16 sizing stays
        // below it. Doubling the cluster size drops both counts clear of the
        // boundary; one step always suffices for real geometries.
        if spc >= 64 {
            // Truly unreachable; fall back to FAT16 sized for FAT16 so the FAT is
            // never undersized.
            return Ok(make(FatType::Fat16, 512, spc, spf16));
        }
        spc *= 2;
    }
}

/// Write a blank FAT image's metadata (BPB, FATs, FSInfo, backup boot,
/// volume-label entry) into `sink`. The data region is **not** touched
/// — sink positions ≥ `layout.data_start_byte()` are left untouched, so
/// callers using a sparse sink pay metadata-only cost regardless of the
/// virtual image size. The sink must support seeking to arbitrary
/// positions.
pub fn write_blank_fat_metadata_to_sink<W: std::io::Write + std::io::Seek>(
    sink: &mut W,
    layout: &FatBlankLayout,
    label: Option<&str>,
) -> Result<()> {
    use std::io::SeekFrom;
    let bps = layout.bytes_per_sector as usize;
    let label_bytes = fat_label_bytes(label);

    // ---- Boot sector ----
    let mut boot = vec![0u8; bps];
    write_fat_boot_sector(
        &mut boot,
        layout.fat_type,
        layout.bytes_per_sector,
        layout.sectors_per_cluster,
        layout.reserved_sectors,
        layout.num_fats,
        layout.root_entry_count,
        layout.total_sectors,
        layout.sectors_per_fat,
        layout.fsinfo_sector,
        layout.backup_boot_sector,
        &label_bytes,
    );
    sink.seek(SeekFrom::Start(0))?;
    sink.write_all(&boot)?;

    // ---- FSInfo + backup boot (FAT32 only) ----
    let mut fsinfo_buf: Option<Vec<u8>> = None;
    if layout.fat_type == FatType::Fat32 {
        let mut fsinfo = vec![0u8; bps];
        fsinfo[0..4].copy_from_slice(&0x4161_5252u32.to_le_bytes());
        fsinfo[484..488].copy_from_slice(&0x6141_7272u32.to_le_bytes());
        fsinfo[488..492].copy_from_slice(&0xFFFF_FFFFu32.to_le_bytes());
        fsinfo[492..496].copy_from_slice(&3u32.to_le_bytes());
        fsinfo[508..512].copy_from_slice(&0xAA55_0000u32.to_le_bytes());
        sink.seek(SeekFrom::Start(layout.fsinfo_sector as u64 * bps as u64))?;
        sink.write_all(&fsinfo)?;

        let backup_off = layout.backup_boot_sector as u64 * bps as u64;
        sink.seek(SeekFrom::Start(backup_off))?;
        sink.write_all(&boot)?;
        sink.seek(SeekFrom::Start(backup_off + bps as u64))?;
        sink.write_all(&fsinfo)?;
        fsinfo_buf = Some(fsinfo);
    }
    let _ = fsinfo_buf;

    // ---- FAT 0 (full sector with first few entries set) + FAT 1 ----
    let mut fat_first = vec![0u8; bps];
    match layout.fat_type {
        FatType::Fat12 => {
            fat_first[0] = 0xF8;
            fat_first[1] = 0xFF;
            fat_first[2] = 0xFF;
        }
        FatType::Fat16 => {
            fat_first[0..2].copy_from_slice(&0xFFF8u16.to_le_bytes());
            fat_first[2..4].copy_from_slice(&0xFFFFu16.to_le_bytes());
        }
        FatType::Fat32 => {
            fat_first[0..4].copy_from_slice(&0x0FFF_FFF8u32.to_le_bytes());
            fat_first[4..8].copy_from_slice(&0x0FFF_FFFFu32.to_le_bytes());
            fat_first[8..12].copy_from_slice(&0x0FFF_FFFFu32.to_le_bytes());
        }
    }
    let fat0_byte = layout.reserved_sectors as u64 * bps as u64;
    let fat_size_bytes = layout.sectors_per_fat as u64 * bps as u64;
    sink.seek(SeekFrom::Start(fat0_byte))?;
    sink.write_all(&fat_first)?;
    let fat1_byte = fat0_byte + fat_size_bytes;
    sink.seek(SeekFrom::Start(fat1_byte))?;
    sink.write_all(&fat_first)?;

    // ---- Volume label entry (if any) in the root directory ----
    if label.is_some() {
        match layout.fat_type {
            FatType::Fat12 | FatType::Fat16 => {
                let root_dir_off = fat1_byte + fat_size_bytes;
                sink.seek(SeekFrom::Start(root_dir_off))?;
                let mut entry = vec![0u8; 32];
                entry[0..11].copy_from_slice(&label_bytes);
                entry[11] = ATTR_VOLUME_ID;
                sink.write_all(&entry)?;
            }
            FatType::Fat32 => {
                let root_cluster_byte = layout.data_start_byte();
                sink.seek(SeekFrom::Start(root_cluster_byte))?;
                let mut entry = vec![0u8; 32];
                entry[0..11].copy_from_slice(&label_bytes);
                entry[11] = ATTR_VOLUME_ID;
                sink.write_all(&entry)?;
            }
        }
    }

    Ok(())
}

pub fn create_blank_fat(size_bytes: u64, label: Option<&str>) -> Result<Vec<u8>> {
    create_blank_fat_with_sector_size(size_bytes, 512, label)
}

/// Format a blank **FAT32** volume regardless of capacity.
///
/// [`create_blank_fat`] picks the type from the size and so only reaches FAT32
/// above 2 GiB, which cannot express an EFI System Partition - FAT32, and
/// usually 100-512 MiB.
pub fn create_blank_fat32(size_bytes: u64, label: Option<&str>) -> Result<Vec<u8>> {
    let layout = compute_fat_blank_layout_forced(size_bytes, 512, true)?;
    let mut img = vec![0u8; layout.image_size() as usize];
    let mut cur = std::io::Cursor::new(&mut img);
    write_blank_fat_metadata_to_sink(&mut cur, &layout, label)?;
    Ok(img)
}

/// Like [`create_blank_fat`], but lets the caller choose the logical
/// sector size. Used by the X68000 HDD builder
/// (rusty-backup's `x68k_hdd_builder`) to emit 1024-byte-sector
/// FAT for SCSI variants so an overlaid `hd0.hds`-style Sharp partition
/// boot sector's BPB matches our actual FAT layout. See
/// [`compute_fat_blank_layout_with_sector_size`] for the constraints.
pub fn create_blank_fat_with_sector_size(
    size_bytes: u64,
    bytes_per_sector: u32,
    label: Option<&str>,
) -> Result<Vec<u8>> {
    let layout = compute_fat_blank_layout_with_sector_size(size_bytes, bytes_per_sector)?;
    let image_size = layout.image_size() as usize;
    let mut img = vec![0u8; image_size];
    let mut cur = std::io::Cursor::new(&mut img);
    write_blank_fat_metadata_to_sink(&mut cur, &layout, label)?;
    Ok(img)
}

/// A standard DOS floppy layout: size in bytes, sectors per cluster, root entries, sectors
/// per FAT, sectors per track, heads and media byte (two FATs, one reserved sector).
const DOS_FLOPPIES: &[(u64, u8, u16, u16, u16, u16, u8)] = &[
    (163_840, 1, 64, 1, 8, 1, 0xFE),
    (184_320, 1, 64, 2, 9, 1, 0xFC),
    (327_680, 2, 112, 1, 8, 2, 0xFF),
    (368_640, 2, 112, 2, 9, 2, 0xFD),
    (737_280, 2, 112, 3, 9, 2, 0xF9),
    (1_228_800, 1, 224, 7, 15, 2, 0xF9),
    (1_474_560, 1, 224, 9, 18, 2, 0xF0),
    (2_949_120, 2, 240, 9, 36, 2, 0xF0),
];

/// The floppy sizes [`create_dos_floppy`] formats, in bytes.
pub fn dos_floppy_sizes() -> impl Iterator<Item = u64> {
    DOS_FLOPPIES.iter().map(|f| f.0)
}

/// Format a blank FAT12 floppy with the BPB, media byte and geometry DOS itself writes
/// for that size, so a real drive of that kind reads it. `size_bytes` must be a DOS floppy size.
pub fn create_dos_floppy(size_bytes: u64, label: Option<&str>) -> Result<Vec<u8>> {
    let &(size, spc, root, spf, spt, heads, media) = DOS_FLOPPIES
        .iter()
        .find(|f| f.0 == size_bytes)
        .ok_or_else(|| anyhow::anyhow!("{size_bytes} bytes is not a DOS floppy size"))?;
    let total = (size / 512) as u32;
    let mut img = vec![0u8; size as usize];
    let label_bytes = fat_label_bytes(label);
    write_fat_boot_sector(
        &mut img[..512],
        FatType::Fat12,
        512,
        spc as u32,
        1,
        2,
        root,
        total,
        spf as u32,
        0,
        0,
        &label_bytes,
    );
    img[21] = media;
    img[24..26].copy_from_slice(&spt.to_le_bytes());
    img[26..28].copy_from_slice(&heads.to_le_bytes());
    img[36] = 0x00;
    for fat in 0..2u64 {
        let at = (512 + fat * spf as u64 * 512) as usize;
        img[at..at + 3].copy_from_slice(&[media, 0xFF, 0xFF]);
    }
    if label.is_some() {
        let root_at = (512 + 2 * spf as u64 * 512) as usize;
        img[root_at..root_at + 11].copy_from_slice(&label_bytes);
        img[root_at + 11] = 0x08;
    }
    Ok(img)
}

/// Write the FAT BPB + boot-sector signature into `boot` (must be ≥ 512 bytes).
#[allow(clippy::too_many_arguments)]
fn write_fat_boot_sector(
    boot: &mut [u8],
    fat_type: FatType,
    bytes_per_sector: u32,
    sectors_per_cluster: u32,
    reserved_sectors: u16,
    num_fats: u8,
    root_entry_count: u16,
    total_sectors: u32,
    sectors_per_fat: u32,
    fsinfo_sector: u16,
    backup_boot_sector: u16,
    label_bytes: &[u8; 11],
) {
    boot[0..3].copy_from_slice(&[0xEB, 0x3C, 0x90]);
    boot[3..11].copy_from_slice(b"MSDOS5.0");
    boot[11..13].copy_from_slice(&(bytes_per_sector as u16).to_le_bytes());
    boot[13] = sectors_per_cluster as u8;
    boot[14..16].copy_from_slice(&reserved_sectors.to_le_bytes());
    boot[16] = num_fats;
    boot[17..19].copy_from_slice(&root_entry_count.to_le_bytes());
    if fat_type == FatType::Fat32 {
        boot[19..21].copy_from_slice(&0u16.to_le_bytes());
    } else if total_sectors <= u16::MAX as u32 {
        boot[19..21].copy_from_slice(&(total_sectors as u16).to_le_bytes());
    } else {
        boot[19..21].copy_from_slice(&0u16.to_le_bytes());
    }
    boot[21] = 0xF8; // media descriptor: fixed disk
    if fat_type == FatType::Fat32 {
        boot[22..24].copy_from_slice(&0u16.to_le_bytes());
    } else {
        boot[22..24].copy_from_slice(&(sectors_per_fat as u16).to_le_bytes());
    }
    boot[24..26].copy_from_slice(&63u16.to_le_bytes()); // sectors per track (cosmetic)
    boot[26..28].copy_from_slice(&255u16.to_le_bytes()); // heads (cosmetic)
    boot[28..32].copy_from_slice(&0u32.to_le_bytes()); // hidden sectors
    if fat_type == FatType::Fat32 || total_sectors > u16::MAX as u32 {
        boot[32..36].copy_from_slice(&total_sectors.to_le_bytes());
    } else {
        boot[32..36].copy_from_slice(&0u32.to_le_bytes());
    }

    match fat_type {
        FatType::Fat12 | FatType::Fat16 => {
            boot[36] = 0x80;
            boot[37] = 0;
            boot[38] = 0x29;
            boot[39..43].copy_from_slice(&0xDEAD_BEEFu32.to_le_bytes());
            boot[43..54].copy_from_slice(label_bytes);
            boot[54..62].copy_from_slice(match fat_type {
                FatType::Fat12 => b"FAT12   ",
                FatType::Fat16 => b"FAT16   ",
                FatType::Fat32 => unreachable!(),
            });
        }
        FatType::Fat32 => {
            boot[36..40].copy_from_slice(&sectors_per_fat.to_le_bytes());
            boot[40..42].copy_from_slice(&0u16.to_le_bytes()); // flags (active FAT, mirroring on)
            boot[42..44].copy_from_slice(&0u16.to_le_bytes()); // fs version
            boot[44..48].copy_from_slice(&2u32.to_le_bytes()); // root cluster
            boot[48..50].copy_from_slice(&fsinfo_sector.to_le_bytes());
            boot[50..52].copy_from_slice(&backup_boot_sector.to_le_bytes());
            // boot[52..64] reserved (zero)
            boot[64] = 0x80;
            boot[65] = 0;
            boot[66] = 0x29;
            boot[67..71].copy_from_slice(&0xDEAD_BEEFu32.to_le_bytes());
            boot[71..82].copy_from_slice(label_bytes);
            boot[82..90].copy_from_slice(b"FAT32   ");
        }
    }

    boot[510] = 0x55;
    boot[511] = 0xAA;
}

/// Format an 11-byte FAT volume label. Trims to 11 bytes, pads with
/// spaces, uppercases ASCII, replaces non-ASCII with `_`. `None`
/// produces "NO NAME    " (canonical sentinel).
fn fat_label_bytes(label: Option<&str>) -> [u8; 11] {
    let mut out = [b' '; 11];
    let s = label.unwrap_or("NO NAME");
    for (written, ch) in s.chars().enumerate() {
        if written >= 11 {
            break;
        }
        let b = if ch.is_ascii() {
            let c = ch as u8;
            if c.is_ascii_alphanumeric() || matches!(c, b' ' | b'_' | b'-' | b'.') {
                if c.is_ascii_lowercase() {
                    c.to_ascii_uppercase()
                } else {
                    c
                }
            } else {
                b'_'
            }
        } else {
            b'_'
        };
        out[written] = b;
    }
    out
}

/// A resized FAT32's FSInfo still counts the old free clusters; count them again from the FAT.
pub fn recount_fat32_free(
    file: &mut (impl Read + Write + Seek),
    partition_offset: u64,
    log_cb: &mut impl FnMut(&str),
) -> Result<()> {
    file.seek(SeekFrom::Start(partition_offset))?;
    let mut bpb = [0u8; 512];
    file.read_exact(&mut bpb)?;
    let bps = u64::from(u16::from_le_bytes([bpb[11], bpb[12]]));
    let fat32 = bpb[22] == 0 && bpb[23] == 0 && bpb[17] == 0 && bpb[18] == 0;
    if !fat32 || bps < 512 {
        return Ok(());
    }
    let le32 = |at: usize| {
        u64::from(u32::from_le_bytes([
            bpb[at],
            bpb[at + 1],
            bpb[at + 2],
            bpb[at + 3],
        ]))
    };
    let (reserved, fats) = (
        u64::from(u16::from_le_bytes([bpb[14], bpb[15]])),
        u64::from(bpb[16]),
    );
    let (total, spf, spc) = (le32(32), le32(36), u64::from(bpb[13].max(1)));
    let clusters = total.saturating_sub(reserved + fats * spf) / spc;
    let mut free: u64 = 0;
    file.seek(SeekFrom::Start(partition_offset + reserved * bps))?;
    let mut buf = vec![0u8; 1 << 20];
    let mut entry: u64 = 0;
    let entries = (clusters + 2).min(spf * bps / 4);
    while entry < entries {
        let n = ((entries - entry) * 4).min(buf.len() as u64) as usize;
        file.read_exact(&mut buf[..n])?;
        for e in buf[..n].chunks_exact(4) {
            if entry >= 2 && u32::from_le_bytes([e[0], e[1], e[2], e[3]]) & 0x0FFF_FFFF == 0 {
                free += 1;
            }
            entry += 1;
        }
    }
    let info = u64::from(u16::from_le_bytes([bpb[48], bpb[49]]));
    let backup = u64::from(u16::from_le_bytes([bpb[50], bpb[51]]));
    let mut sectors = vec![info];
    if backup != 0 && backup != 0xFFFF {
        sectors.push(backup + info);
    }
    for sector in sectors.into_iter().filter(|&s| s != 0 && s != 0xFFFF) {
        let at = partition_offset + sector * bps;
        let mut fsinfo = [0u8; 512];
        file.seek(SeekFrom::Start(at))?;
        file.read_exact(&mut fsinfo)?;
        if fsinfo[0..4] != *b"RRaA" || fsinfo[484..488] != *b"rrAa" {
            continue;
        }
        fsinfo[488..492].copy_from_slice(&(free as u32).to_le_bytes());
        fsinfo[492..496].copy_from_slice(&[0xFF; 4]);
        file.seek(SeekFrom::Start(at))?;
        file.write_all(&fsinfo)?;
    }
    log_cb(&format!("FAT32: FSInfo free count set to {free} clusters"));
    Ok(())
}

/// The size a FAT boot sector says its volume is.
pub fn fat_declared_bytes(file: &mut (impl Read + Seek), offset: u64) -> Result<u64> {
    let mut bpb = [0u8; 36];
    file.seek(SeekFrom::Start(offset))?;
    file.read_exact(&mut bpb)?;
    let per_sector = u64::from(u16::from_le_bytes([bpb[11], bpb[12]]));
    let small = u64::from(u16::from_le_bytes([bpb[19], bpb[20]]));
    let large = u64::from(u32::from_le_bytes([bpb[32], bpb[33], bpb[34], bpb[35]]));
    Ok(per_sector * if small != 0 { small } else { large })
}

#[cfg(test)]
mod grow_limit_tests {
    use super::*;
    use std::io::Cursor;

    fn grow(disk: &[u8], bytes: u64) -> (Vec<u8>, bool) {
        let mut d = disk.to_vec();
        d.resize(bytes as usize, 0);
        let mut warned = false;
        resize_fat_in_place(
            &mut Cursor::new(&mut d),
            0,
            (bytes / 512) as u32,
            &mut |m| warned |= m.contains("Warning"),
        )
        .unwrap();
        (d, warned)
    }

    fn clusters(d: &[u8]) -> u32 {
        let u16_at = |o: usize| u16::from_le_bytes([d[o], d[o + 1]]) as u32;
        let root = (u16_at(17) * 32).div_ceil(512);
        (u16_at(19).max(u32::from_le_bytes([d[32], d[33], d[34], d[35]]))
            - u16_at(14)
            - 2 * u16_at(22)
            - root)
            / d[13] as u32
    }

    #[test]
    fn a_fat16_grows_to_its_limit_without_a_cap_and_is_capped_past_it() {
        let disk = create_blank_fat(16 * 1024 * 1024, Some("LIMIT")).unwrap();
        let limit = fat_grow_limit(&mut Cursor::new(&disk), 0, None)
            .unwrap()
            .unwrap();
        let (at, warned) = grow(&disk, limit);
        assert!(!warned && clusters(&at) <= 65524 && clusters(&at) > 65000);
        let spc = disk[13] as u64;
        assert!(
            grow(&disk, limit + spc * 512).1,
            "one cluster more is past FAT16"
        );
    }

    #[test]
    fn a_tos_cap_holds_the_volume_to_32766_clusters() {
        let disk = create_blank_fat(16 * 1024 * 1024, Some("TOS")).unwrap();
        let tos = fat_grow_limit(&mut Cursor::new(&disk), 0, Some(32766))
            .unwrap()
            .unwrap();
        let full = fat_grow_limit(&mut Cursor::new(&disk), 0, None)
            .unwrap()
            .unwrap();
        assert!(tos < full);
        let (at, _) = grow(&disk, tos);
        assert!(
            clusters(&at) <= 32766 && clusters(&at) > 32000,
            "{}",
            clusters(&at)
        );
    }
}

#[cfg(test)]
mod tests {
    use super::*;

    /// NTFS is the NTFS patcher's (it keeps the backup boot sector); its boot code stays too.
    #[test]
    fn hidden_sectors_patch_leaves_ntfs_boot_code_alone() {
        let mut img = vec![0u8; 8 * 512];
        img[0] = 0xEB;
        img[1] = 0x52;
        img[2] = 0x90;
        img[3..11].copy_from_slice(b"NTFS    ");
        img[11..13].copy_from_slice(&512u16.to_le_bytes());
        // Reserved sectors, FATs, root entries and sectors/FAT all 0: NTFS.
        img[0x1C..0x20].copy_from_slice(&63u32.to_le_bytes());
        for b in &mut img[6 * 512..7 * 512] {
            *b = 0xCC;
        }
        let mut cur = std::io::Cursor::new(img);
        patch_bpb_hidden_sectors(&mut cur, 0, 2048, &mut |_| {}).unwrap();
        let img = cur.into_inner();
        assert_eq!(
            u32::from_le_bytes([img[0x1C], img[0x1D], img[0x1E], img[0x1F]]),
            63
        );
        assert!(
            img[6 * 512..7 * 512].iter().all(|&b| b == 0xCC),
            "sector 6 was overwritten"
        );
    }

    #[test]
    fn hidden_sectors_patch_updates_the_fat32_backup_where_bkbootsec_says() {
        let mut img = vec![0u8; 40 * 512];
        img[0] = 0xEB;
        img[1] = 0x58;
        img[2] = 0x90;
        img[3..11].copy_from_slice(b"MSWIN4.1");
        img[11..13].copy_from_slice(&512u16.to_le_bytes());
        img[13] = 8;
        img[0x0E..0x10].copy_from_slice(&32u16.to_le_bytes());
        img[16] = 2;
        // Root entries 0 and sectors/FAT16 0: FAT32.
        img[0x24..0x28].copy_from_slice(&1024u32.to_le_bytes());
        img[0x32..0x34].copy_from_slice(&6u16.to_le_bytes());
        img[0x52..0x5A].copy_from_slice(b"FAT32   ");
        let mut cur = std::io::Cursor::new(img);
        patch_bpb_hidden_sectors(&mut cur, 0, 2048, &mut |_| {}).unwrap();
        let img = cur.into_inner();
        let backup = &img[6 * 512..7 * 512];
        assert_eq!(backup, &img[..512]);
        assert_eq!(
            u32::from_le_bytes([backup[0x1C], backup[0x1D], backup[0x1E], backup[0x1F]]),
            2048
        );
    }

    /// A multi-cluster file must survive `CompactFatReader` packing: the packed
    /// volume has to keep the *source* FAT type, because a compliant driver (and
    /// `FatFilesystem::open`) derives the type from the cluster count alone. If
    /// packing dropped a FAT16 volume below 4085 clusters, its rebuilt 16-bit
    /// FAT would be re-read as FAT12 and every chain past the first cluster would
    /// be misparsed — silent file truncation. Regression guard for that fix.
    #[test]
    fn compact_fat16_preserves_type_and_round_trips_multicluster() {
        use std::io::{Cursor, Read};

        let blank = create_blank_fat(8 * 1024 * 1024, Some("VOL")).unwrap();
        let mut img = Cursor::new(blank);
        let payload = vec![0x7Eu8; 21_000]; // ~21 clusters
        {
            let mut fs = FatFilesystem::open(&mut img, 0).unwrap();
            let root = fs.root().unwrap();
            let mut data = &payload[..];
            fs.create_file(
                &root,
                "BIG.BIN",
                &mut data,
                payload.len() as u64,
                &CreateFileOptions::default(),
            )
            .unwrap();
            fs.sync_metadata().unwrap();
        }
        let disk = img.into_inner();

        let (mut packer, info) = CompactFatReader::new(Cursor::new(disk), 0).unwrap();
        let mut packed = Vec::new();
        packer.read_to_end(&mut packed).unwrap();
        assert!(
            info.compacted_size < info.original_size,
            "packing still shrinks the volume ({} -> {})",
            info.original_size,
            info.compacted_size
        );

        let mut cur = Cursor::new(packed);
        let mut fs = FatFilesystem::open(&mut cur, 0).unwrap();
        assert_eq!(
            fs.fs_type(),
            "FAT16",
            "packed volume must keep the source FAT type"
        );
        let root = fs.root().unwrap();
        let entry = fs
            .list_directory(&root)
            .unwrap()
            .into_iter()
            .find(|e| e.name == "BIG.BIN")
            .expect("BIG.BIN present in the packed volume");
        let got = fs.read_file(&entry, usize::MAX).unwrap();
        assert_eq!(
            got, payload,
            "multi-cluster file round-trips byte-exact through the packer"
        );
    }

    /// `CompactFatReader::new_defrag` must relocate each file's clusters into a
    /// contiguous run, while plain packing (ascending source order) leaves an
    /// already-fragmented file fragmented. Both must round-trip the file bytes.
    #[test]
    fn defrag_makes_a_fragmented_file_contiguous() {
        use std::io::{Cursor, Read};

        // D.BIN's cluster chain in a raw image (by raw 8.3 name).
        fn d_chain(image: &[u8], fat_type: FatType) -> Vec<u32> {
            let bps = u16::from_le_bytes([image[11], image[12]]) as usize;
            let reserved = u16::from_le_bytes([image[14], image[15]]) as usize;
            let num_fats = image[16] as usize;
            let root_ents = u16::from_le_bytes([image[17], image[18]]) as usize;
            let spf = u16::from_le_bytes([image[22], image[23]]) as usize;
            let fat = &image[reserved * bps..reserved * bps + spf * bps];
            let root_off = (reserved + num_fats * spf) * bps;
            let root = &image[root_off..root_off + root_ents * 32];
            let mut first = 0u32;
            for i in 0..root_ents {
                let e = &root[i * 32..i * 32 + 32];
                if e[0] == 0 {
                    break;
                }
                if &e[0..11] == b"D       BIN" {
                    first = ((dirent_hi_word(e[20], e[21], fat_type)) << 16)
                        | (u16::from_le_bytes([e[26], e[27]]) as u32);
                    break;
                }
            }
            let mut chain = Vec::new();
            let mut c = first;
            while c >= 2 && chain.len() < 64 {
                chain.push(c);
                let e = read_fat_entry(fat, c, fat_type);
                if is_end_of_chain(e, fat_type) || e < 2 {
                    break;
                }
                c = e;
            }
            chain
        }
        let contiguous = |ch: &[u32]| ch.len() >= 2 && ch.windows(2).all(|w| w[1] == w[0] + 1);

        // Build a volume with a deliberately fragmented file D. The allocator
        // hands out clusters from a forward hint, so to force fragmentation we
        // FILL the disk (hint reaches the end), free two non-adjacent 1-cluster
        // holes, then create D(2) — which wraps and lands in the two holes.
        let blank = create_blank_fat(2 * 1024 * 1024, Some("VOL")).unwrap();
        let mut img = Cursor::new(blank);
        let cs;
        let fat_type;
        {
            let mut fs = FatFilesystem::open(&mut img, 0).unwrap();
            cs = fs.cluster_size() as usize;
            fat_type = fs.fat_type;
            let total = fs.total_clusters as usize;
            let opt = CreateFileOptions::default();
            let root = fs.root().unwrap();
            // S0..S4 take clusters 2..6.
            for i in 0..5u8 {
                let data = vec![0x10 + i; cs];
                let mut r = &data[..];
                fs.create_file(&root, &format!("S{i}.BIN"), &mut r, cs as u64, &opt)
                    .unwrap();
            }
            // FILL takes the rest, so the disk is full and the hint is at the end.
            let remaining = total.saturating_sub(5);
            assert!(remaining > 2, "test disk too small ({total} clusters)");
            let fill = vec![0xEEu8; remaining * cs];
            let mut r = &fill[..];
            fs.create_file(&root, "FILL.BIN", &mut r, fill.len() as u64, &opt)
                .unwrap();
            // Free two non-adjacent holes (S1 -> cluster 3, S3 -> cluster 5).
            let root2 = fs.root().unwrap();
            for nm in ["S1.BIN", "S3.BIN"] {
                let e = fs
                    .list_directory(&root2)
                    .unwrap()
                    .into_iter()
                    .find(|e| e.name == nm)
                    .unwrap();
                fs.delete_entry(&root2, &e).unwrap();
            }
            // D(2) wraps into the two holes -> a fragmented chain.
            let d = vec![0xD4u8; cs * 2];
            let mut r = &d[..];
            fs.create_file(&root, "D.BIN", &mut r, d.len() as u64, &opt)
                .unwrap();
            fs.sync_metadata().unwrap();
        }
        let disk = img.into_inner();

        // Sanity: D really is fragmented on the source.
        let src = d_chain(&disk, fat_type);
        assert_eq!(src.len(), 2, "D should be 2 clusters, got {src:?}");
        assert!(
            !contiguous(&src),
            "test setup: D must be fragmented on the source ({src:?})"
        );

        // Pack plain + defrag.
        let mut plain = Vec::new();
        CompactFatReader::new(Cursor::new(disk.clone()), 0)
            .unwrap()
            .0
            .read_to_end(&mut plain)
            .unwrap();
        let mut defr = Vec::new();
        CompactFatReader::new_defrag(Cursor::new(disk.clone()), 0)
            .unwrap()
            .0
            .read_to_end(&mut defr)
            .unwrap();

        // Defrag makes D contiguous; plain (ascending source) leaves it fragmented.
        assert!(
            contiguous(&d_chain(&defr, fat_type)),
            "defrag must make D contiguous, got {:?}",
            d_chain(&defr, fat_type)
        );
        assert!(
            !contiguous(&d_chain(&plain, fat_type)),
            "plain packing should leave D fragmented, got {:?}",
            d_chain(&plain, fat_type)
        );

        // Both must round-trip D byte-exact.
        let want = vec![0xD4u8; cs * 2];
        for (label, image) in [("plain", &plain), ("defrag", &defr)] {
            let mut cur = Cursor::new(image.clone());
            let mut fs = FatFilesystem::open(&mut cur, 0).unwrap();
            let root = fs.root().unwrap();
            let d = fs
                .list_directory(&root)
                .unwrap()
                .into_iter()
                .find(|e| e.name == "D.BIN")
                .unwrap();
            let got = fs.read_file(&d, usize::MAX).unwrap();
            assert_eq!(got, want, "{label}: D.BIN round-trips byte-exact");
        }
    }

    /// Level-1 swap exclusion (§6): `new_excluding_swap` keeps a swap/page
    /// file's allocation (the file stays full-size in the packed image) but zeros
    /// its content, while a non-swap file — and the plain `new` constructor —
    /// preserve content verbatim.
    #[test]
    fn excluding_swap_zeros_swap_content_keeps_allocation() {
        use std::io::{Cursor, Read};

        let blank = create_blank_fat(2 * 1024 * 1024, Some("VOL")).unwrap();
        let mut img = Cursor::new(blank);
        let cs;
        {
            let mut fs = FatFilesystem::open(&mut img, 0).unwrap();
            cs = fs.cluster_size() as usize;
            let opt = CreateFileOptions::default();
            let root = fs.root().unwrap();
            let keep = vec![0xAAu8; cs];
            let mut r = &keep[..];
            fs.create_file(&root, "KEEP.BIN", &mut r, keep.len() as u64, &opt)
                .unwrap();
            // WIN386.SWP matches the swap allowlist by name + root location (no
            // attribute requirement), so it is excluded with no attr fiddling.
            let swap = vec![0xCDu8; cs * 2];
            let mut r = &swap[..];
            fs.create_file(&root, "WIN386.SWP", &mut r, swap.len() as u64, &opt)
                .unwrap();
            fs.sync_metadata().unwrap();
        }
        let disk = img.into_inner();

        // Read a named root file's bytes back out of a packed image.
        let read_named = |image: &[u8], name: &str| -> Vec<u8> {
            let mut cur = Cursor::new(image.to_vec());
            let mut fs = FatFilesystem::open(&mut cur, 0).unwrap();
            let root = fs.root().unwrap();
            let e = fs
                .list_directory(&root)
                .unwrap()
                .into_iter()
                .find(|e| e.name == name)
                .unwrap();
            fs.read_file(&e, usize::MAX).unwrap()
        };

        // Plain `new` keeps swap content verbatim.
        let mut kept = Vec::new();
        CompactFatReader::new(Cursor::new(disk.clone()), 0)
            .unwrap()
            .0
            .read_to_end(&mut kept)
            .unwrap();
        assert_eq!(
            read_named(&kept, "WIN386.SWP"),
            vec![0xCDu8; cs * 2],
            "plain new keeps swap content verbatim"
        );
        assert_eq!(read_named(&kept, "KEEP.BIN"), vec![0xAAu8; cs]);

        // `new_excluding_swap`: swap content zeroed, full size kept; KEEP intact.
        let mut excl = Vec::new();
        CompactFatReader::new_excluding_swap(Cursor::new(disk.clone()), 0, false)
            .unwrap()
            .0
            .read_to_end(&mut excl)
            .unwrap();
        let swap_out = read_named(&excl, "WIN386.SWP");
        assert_eq!(
            swap_out.len(),
            cs * 2,
            "swap file keeps full size (allocation preserved)"
        );
        assert!(
            swap_out.iter().all(|&b| b == 0),
            "swap content must be zeroed"
        );
        assert_eq!(
            read_named(&excl, "KEEP.BIN"),
            vec![0xAAu8; cs],
            "non-swap file preserved"
        );
    }

    #[test]
    fn test_build_short_name() {
        assert_eq!(build_short_name(b"KERNEL  ", b"SYS"), "KERNEL.SYS");
        assert_eq!(build_short_name(b"README  ", b"TXT"), "README.TXT");
        assert_eq!(build_short_name(b"BOOTMGR ", b"   "), "BOOTMGR");
        assert_eq!(build_short_name(b"IO      ", b"SYS"), "IO.SYS");
    }

    #[test]
    fn test_build_short_name_cp437() {
        // CP437 byte 0xAB = ½, 0xAC = ¼
        assert_eq!(build_short_name(b"3\xABFLOP~1", b"LNK"), "3½FLOP~1.LNK");
        // CP437 byte 0x81 = ü
        assert_eq!(build_short_name(b"GR\x81\x81E   ", b"TXT"), "GRüüE.TXT");
        // CP437 byte 0x82 = é
        assert_eq!(build_short_name(b"CAF\x82    ", b"   "), "CAFé");
    }

    #[test]
    fn test_format_fat_datetime() {
        // 2026-01-29 14:30:00
        // Date: day=29, month=1, year=2026-1980=46
        let date = 29 | (1 << 5) | (46 << 9);
        // Time: second=0, minute=30, hour=14
        // (intentional `0 |` keeps the bit-packed columns aligned)
        #[allow(clippy::identity_op, clippy::erasing_op)]
        let time = 0 | (30 << 5) | (14 << 11);
        assert_eq!(format_fat_datetime(date, time), "2026-01-29 14:30:00");
    }

    #[test]
    fn test_format_fat_datetime_zero() {
        assert_eq!(format_fat_datetime(0, 0), "");
    }

    /// Create a minimal FAT16 image in memory for editing tests.
    /// 512 bytes/sector, 1 sector/cluster, 4 reserved, 2 FATs, 16 root entries,
    /// 128 total sectors. This gives us ~120 data clusters.
    fn create_test_fat16_image() -> std::io::Cursor<Vec<u8>> {
        let bytes_per_sector: u16 = 512;
        let sectors_per_cluster: u8 = 1;
        let reserved_sectors: u16 = 4;
        let num_fats: u8 = 2;
        let root_entry_count: u16 = 16;
        let total_sectors: u16 = 128;
        // FAT16 with 120 data clusters (needs sectors_per_fat to cover them)
        let root_dir_sectors = (root_entry_count as u64 * 32).div_ceil(bytes_per_sector as u64);
        let _data_start = reserved_sectors as u64 + root_dir_sectors;
        // We need FAT to cover at least total_sectors entries × 2 bytes
        let sectors_per_fat: u16 = 1;

        let image_size = total_sectors as usize * bytes_per_sector as usize;
        let mut img = vec![0u8; image_size];

        // Boot sector
        img[0] = 0xEB; // jump
        img[1] = 0x3C;
        img[2] = 0x90;
        // OEM
        img[3..11].copy_from_slice(b"MSDOS5.0");
        // BPB
        img[11..13].copy_from_slice(&bytes_per_sector.to_le_bytes());
        img[13] = sectors_per_cluster;
        img[14..16].copy_from_slice(&reserved_sectors.to_le_bytes());
        img[16] = num_fats;
        img[17..19].copy_from_slice(&root_entry_count.to_le_bytes());
        img[19..21].copy_from_slice(&total_sectors.to_le_bytes());
        img[21] = 0xF8; // media byte
        img[22..24].copy_from_slice(&sectors_per_fat.to_le_bytes());
        // Boot signature
        img[510] = 0x55;
        img[511] = 0xAA;

        // Initialize FAT entries 0 and 1
        let fat_offset = reserved_sectors as usize * bytes_per_sector as usize;
        // FAT16 entry 0 = 0xFFF8, entry 1 = 0xFFFF
        img[fat_offset..fat_offset + 2].copy_from_slice(&0xFFF8u16.to_le_bytes());
        img[fat_offset + 2..fat_offset + 4].copy_from_slice(&0xFFFFu16.to_le_bytes());
        // Copy to second FAT
        let fat2_offset = fat_offset + sectors_per_fat as usize * bytes_per_sector as usize;
        img[fat2_offset..fat2_offset + 2].copy_from_slice(&0xFFF8u16.to_le_bytes());
        img[fat2_offset + 2..fat2_offset + 4].copy_from_slice(&0xFFFFu16.to_le_bytes());

        std::io::Cursor::new(img)
    }

    #[test]
    fn create_blank_fat_floppy_round_trips_through_open() {
        let img = create_blank_fat(1_474_560, Some("FloppyVol")).expect("format 1.44M floppy");
        let mut cur = std::io::Cursor::new(img);
        let mut fs = FatFilesystem::open(&mut cur, 0).expect("open");
        assert_eq!(fs.fat_type, FatType::Fat12);
        assert_eq!(fs.label.as_deref(), Some("FLOPPYVOL"));
        let root = fs.root().expect("root");
        let entries = fs.list_directory(&root).expect("list root");
        assert!(entries.is_empty(), "blank volume root must be empty");
    }

    #[test]
    fn atari_bra_boot_sector_opens_with_large_logical_sectors() {
        // Shape of the Falcon `cp-2088.vhd` BGM partition (issue #89): 68000 BRA.S, 2048-B sectors.
        let mut img = create_blank_fat_with_sector_size(16 << 20, 2048, Some("FALCON")).unwrap();
        img[0..3].copy_from_slice(&[0x60, 0x1C, 0x00]);
        assert!(has_fat_boot_start(&img));
        let mut cur = std::io::Cursor::new(img);
        let mut fs = FatFilesystem::open(&mut cur, 0).expect("Atari BGM must open");
        let root = fs.root().unwrap();
        assert!(fs.list_directory(&root).unwrap().is_empty());
    }

    #[test]
    fn non_x86_start_needs_a_sane_bpb() {
        let mut img = create_blank_fat(1_474_560, None).unwrap();
        img[0] = 0x60;
        assert!(has_fat_boot_start(&img), "Atari floppy with a real BPB");
        img[21] = 0x12; // media byte no FAT volume uses
        assert!(!has_fat_boot_start(&img));
        let junk = [0x60u8; 512];
        assert!(!has_fat_boot_start(&junk));
        assert!(FatFilesystem::open(std::io::Cursor::new(junk.to_vec()), 0).is_err());
    }

    #[test]
    fn used_size_reflects_occupancy_not_half_placeholder() {
        // Regression: used_size() used to return total_size()/2, so a nearly
        // empty 1.44 MB floppy reported "720 KiB used / 720 KiB free".
        let total = 1_474_560u64;
        let img = create_blank_fat(total, Some("VOL")).expect("format floppy");
        let mut cur = std::io::Cursor::new(img);
        let fs = FatFilesystem::open(&mut cur, 0).expect("open");
        let used = fs.used_size();
        let free = fs.total_size().saturating_sub(used);
        assert_ne!(
            used,
            fs.total_size() / 2,
            "must not be the total/2 placeholder"
        );
        // A freshly-formatted volume is almost entirely free.
        assert!(
            used < total / 8,
            "blank FAT used {used} should be small vs {total}"
        );
        assert!(
            free > total - total / 8,
            "blank FAT should report most space free"
        );

        // After writing ~40 KiB, used must grow by at least that much.
        let mut cur2 = std::io::Cursor::new(create_blank_fat(total, None).unwrap());
        let mut fs2 = FatFilesystem::open(&mut cur2, 0).unwrap();
        let payload = vec![0xABu8; 40 * 1024];
        let root = fs2.root().unwrap();
        fs2.create_file(
            &root,
            "BIG.BIN",
            &mut &payload[..],
            payload.len() as u64,
            &CreateFileOptions::default(),
        )
        .unwrap();
        fs2.sync_metadata().unwrap();
        cur2.set_position(0);
        let fs2b = FatFilesystem::open(&mut cur2, 0).unwrap();
        assert!(
            fs2b.used_size() >= used + 40 * 1024,
            "writing 40 KiB should grow used_size ({} -> {})",
            used,
            fs2b.used_size()
        );
    }

    #[test]
    fn create_blank_fat_picks_fat16_for_larger_volumes() {
        // 64 MiB → over the FAT12 cap.
        let img = create_blank_fat(64 * 1024 * 1024, Some("CFCARD")).expect("format 64M");
        let mut cur = std::io::Cursor::new(img);
        let fs = FatFilesystem::open(&mut cur, 0).expect("open");
        assert_eq!(fs.fat_type, FatType::Fat16);
        assert_eq!(fs.label.as_deref(), Some("CFCARD"));
    }

    // FAT32 selection requires a volume > 2 GiB (see compute_fat_blank_layout),
    // and create_blank_fat materializes the whole image as a Vec — a >2 GiB
    // allocation that a 32-bit address space can't satisfy. Gate to 64-bit.
    // One test covers the whole FAT32 blank path: format just over the 2 GiB
    // FAT16->FAT32 boundary (the minimum that selects FAT32, so we allocate ~2
    // GiB instead of 4), verify type/label/empty-root, then create + read back a
    // file. (Was two separate 4 GiB tests — 8 GiB of allocation for one path.)
    #[test]
    #[cfg(target_pointer_width = "64")]
    fn create_blank_fat32_round_trips_and_supports_create_file() {
        // Just over 2 GiB -> the smallest volume create_blank_fat formats as FAT32.
        let size = 2u64 * 1024 * 1024 * 1024 + 512;
        let img = create_blank_fat(size, Some("BIGFAT32")).expect("format FAT32");
        let mut cur = std::io::Cursor::new(img);
        let mut fs = FatFilesystem::open(&mut cur, 0).expect("open");
        assert_eq!(fs.fat_type, FatType::Fat32);
        assert_eq!(fs.label.as_deref(), Some("BIGFAT32"));
        let root = fs.root().expect("root");
        let entries = fs.list_directory(&root).expect("list root");
        assert!(entries.is_empty(), "fresh FAT32 root must be empty");

        let mut data = std::io::Cursor::new(b"fat32 hello".to_vec());
        let f = fs
            .create_file(&root, "h.txt", &mut data, 11, &CreateFileOptions::default())
            .expect("create file");
        assert_eq!(f.name, "h.txt");
        let listing = fs.list_directory(&root).expect("list");
        assert_eq!(listing.len(), 1);
        let read_back = fs.read_file(&listing[0], usize::MAX).expect("read");
        assert_eq!(&read_back, b"fat32 hello");
    }

    #[test]
    fn create_blank_fat_supports_create_file() {
        let img = create_blank_fat(8 * 1024 * 1024, Some("RW")).expect("format 8M");
        let mut cur = std::io::Cursor::new(img);
        let mut fs = FatFilesystem::open(&mut cur, 0).expect("open");
        let root = fs.root().expect("root");
        let mut data = std::io::Cursor::new(b"hello".to_vec());
        let f = fs
            .create_file(&root, "hi.txt", &mut data, 5, &CreateFileOptions::default())
            .expect("create file");
        assert_eq!(f.name, "hi.txt");
        let listing = fs.list_directory(&root).expect("list");
        assert_eq!(listing.len(), 1);
    }

    #[test]
    fn test_fat_create_file_and_read_back() {
        let mut img = create_test_fat16_image();
        let mut fs = FatFilesystem::open(&mut img, 0).unwrap();
        let root = fs.root().unwrap();

        // Verify empty directory
        let entries = fs.list_directory(&root).unwrap();
        assert!(entries.is_empty());

        // Need Read+Write+Seek for editing
        drop(fs);

        let mut fs = FatFilesystem::open(&mut img, 0).unwrap();
        let root = fs.root().unwrap();

        // Create a file
        let test_data = b"Hello, FAT world!";
        let mut reader = std::io::Cursor::new(test_data.to_vec());
        let file = fs
            .create_file(
                &root,
                "hello.txt",
                &mut reader,
                test_data.len() as u64,
                &CreateFileOptions::default(),
            )
            .unwrap();

        assert_eq!(file.name, "hello.txt");
        assert_eq!(file.size, test_data.len() as u64);

        // List directory - should have 1 entry
        let entries = fs.list_directory(&root).unwrap();
        assert_eq!(entries.len(), 1);
        assert_eq!(entries[0].name, "hello.txt");

        // Read file back
        let data = fs.read_file(&entries[0], usize::MAX).unwrap();
        assert_eq!(&data, test_data);

        // write_file_to streams the same bytes (no full-file allocation).
        let mut streamed: Vec<u8> = Vec::new();
        let n = fs.write_file_to(&entries[0], &mut streamed).unwrap();
        assert_eq!(n as usize, test_data.len());
        assert_eq!(&streamed, test_data);
    }

    #[test]
    fn test_fat_create_directory() {
        let mut img = create_test_fat16_image();
        let mut fs = FatFilesystem::open(&mut img, 0).unwrap();
        let root = fs.root().unwrap();

        let dir = fs
            .create_directory(&root, "SUBDIR", &CreateDirectoryOptions::default())
            .unwrap();

        assert_eq!(dir.name, "SUBDIR");
        assert!(dir.is_directory());

        // List root — should have the directory
        let entries = fs.list_directory(&root).unwrap();
        assert_eq!(entries.len(), 1);
        assert!(entries[0].is_directory());

        // List the new directory — should be empty
        let sub_entries = fs.list_directory(&entries[0]).unwrap();
        assert!(sub_entries.is_empty());
    }

    #[test]
    fn test_fat_rename_file_preserves_data() {
        let mut img = create_test_fat16_image();
        let mut fs = FatFilesystem::open(&mut img, 0).unwrap();
        let root = fs.root().unwrap();

        let data = b"rename me please";
        let mut reader = std::io::Cursor::new(data.to_vec());
        fs.create_file(
            &root,
            "OLDNAME.TXT",
            &mut reader,
            data.len() as u64,
            &CreateFileOptions::default(),
        )
        .unwrap();
        let entry = fs.list_directory(&root).unwrap().pop().unwrap();
        let original_cluster = entry.location;

        // Rename to a long (LFN-requiring) name.
        fs.rename(&root, &entry, "A Renamed File.txt").unwrap();

        let entries = fs.list_directory(&root).unwrap();
        assert_eq!(
            entries.len(),
            1,
            "exactly one entry after rename: {entries:?}"
        );
        let renamed = &entries[0];
        assert_eq!(renamed.name, "A Renamed File.txt");
        // Identity preserved: same start cluster, same size, same content.
        assert_eq!(renamed.location, original_cluster);
        assert_eq!(renamed.size, data.len() as u64);
        assert_eq!(&fs.read_file(renamed, usize::MAX).unwrap(), data);
    }

    #[test]
    fn test_fat_rename_rejects_collision() {
        let mut img = create_test_fat16_image();
        let mut fs = FatFilesystem::open(&mut img, 0).unwrap();
        let root = fs.root().unwrap();

        for name in ["A.TXT", "B.TXT"] {
            let mut r = std::io::Cursor::new(b"x".to_vec());
            fs.create_file(&root, name, &mut r, 1, &CreateFileOptions::default())
                .unwrap();
        }
        let a = fs
            .list_directory(&root)
            .unwrap()
            .into_iter()
            .find(|e| e.name == "A.TXT")
            .unwrap();
        // Renaming A.TXT onto the existing B.TXT must fail and leave both intact.
        assert!(matches!(
            fs.rename(&root, &a, "B.TXT"),
            Err(FilesystemError::AlreadyExists(_))
        ));
        let names: Vec<String> = fs
            .list_directory(&root)
            .unwrap()
            .into_iter()
            .map(|e| e.name)
            .collect();
        assert!(names.iter().any(|n| n == "A.TXT"), "{names:?}");
        assert!(names.iter().any(|n| n == "B.TXT"), "{names:?}");
    }

    #[test]
    fn test_fat_rename_directory_keeps_contents() {
        let mut img = create_test_fat16_image();
        let mut fs = FatFilesystem::open(&mut img, 0).unwrap();
        let root = fs.root().unwrap();

        fs.create_directory(&root, "OLDDIR", &CreateDirectoryOptions::default())
            .unwrap();
        let dir = fs.list_directory(&root).unwrap().pop().unwrap();
        let mut r = std::io::Cursor::new(b"inside".to_vec());
        fs.create_file(&dir, "INNER.TXT", &mut r, 6, &CreateFileOptions::default())
            .unwrap();

        fs.rename(&root, &dir, "NewDir").unwrap();

        let renamed = fs.list_directory(&root).unwrap().pop().unwrap();
        assert_eq!(renamed.name, "NewDir");
        assert!(renamed.is_directory());
        // The directory's contents survive the parent-entry rewrite.
        let children = fs.list_directory(&renamed).unwrap();
        assert_eq!(children.len(), 1);
        assert_eq!(children[0].name, "INNER.TXT");
        assert_eq!(&fs.read_file(&children[0], usize::MAX).unwrap(), b"inside");
    }

    #[test]
    fn test_fat_delete_file() {
        let mut img = create_test_fat16_image();
        let mut fs = FatFilesystem::open(&mut img, 0).unwrap();
        let root = fs.root().unwrap();

        // Create a file
        let test_data = b"delete me";
        let mut reader = std::io::Cursor::new(test_data.to_vec());
        fs.create_file(
            &root,
            "temp.txt",
            &mut reader,
            test_data.len() as u64,
            &CreateFileOptions::default(),
        )
        .unwrap();

        let entries = fs.list_directory(&root).unwrap();
        assert_eq!(entries.len(), 1);

        // Get free space before delete
        let free_before = fs.free_space().unwrap();

        // Delete it
        fs.delete_entry(&root, &entries[0]).unwrap();

        let entries = fs.list_directory(&root).unwrap();
        assert!(entries.is_empty());

        // Free space should have increased
        let free_after = fs.free_space().unwrap();
        assert!(free_after > free_before);
    }

    #[test]
    fn test_fat_delete_recursive() {
        let mut img = create_test_fat16_image();
        let mut fs = FatFilesystem::open(&mut img, 0).unwrap();
        let root = fs.root().unwrap();

        // Create a directory with a file inside
        let dir = fs
            .create_directory(&root, "mydir", &CreateDirectoryOptions::default())
            .unwrap();

        let test_data = b"nested file";
        let mut reader = std::io::Cursor::new(test_data.to_vec());
        fs.create_file(
            &dir,
            "inner.txt",
            &mut reader,
            test_data.len() as u64,
            &CreateFileOptions::default(),
        )
        .unwrap();

        // Verify structure
        let root_entries = fs.list_directory(&root).unwrap();
        assert_eq!(root_entries.len(), 1);
        let dir_entries = fs.list_directory(&root_entries[0]).unwrap();
        assert_eq!(dir_entries.len(), 1);

        // Delete recursively
        fs.delete_recursive(&root, &root_entries[0]).unwrap();

        let root_entries = fs.list_directory(&root).unwrap();
        assert!(root_entries.is_empty());
    }

    #[test]
    fn test_fat_duplicate_name_rejected() {
        let mut img = create_test_fat16_image();
        let mut fs = FatFilesystem::open(&mut img, 0).unwrap();
        let root = fs.root().unwrap();

        let mut reader = std::io::Cursor::new(b"data".to_vec());
        fs.create_file(
            &root,
            "test.txt",
            &mut reader,
            4,
            &CreateFileOptions::default(),
        )
        .unwrap();

        let mut reader = std::io::Cursor::new(b"data2".to_vec());
        let result = fs.create_file(
            &root,
            "test.txt",
            &mut reader,
            5,
            &CreateFileOptions::default(),
        );
        assert!(matches!(result, Err(FilesystemError::AlreadyExists(_))));
    }

    #[test]
    fn test_fat_forbidden_chars_rejected() {
        let mut img = create_test_fat16_image();
        let mut fs = FatFilesystem::open(&mut img, 0).unwrap();
        let root = fs.root().unwrap();

        let mut reader = std::io::Cursor::new(b"data".to_vec());
        let result = fs.create_file(
            &root,
            "test:file.txt",
            &mut reader,
            4,
            &CreateFileOptions::default(),
        );
        assert!(matches!(result, Err(FilesystemError::InvalidData(_))));
    }

    #[test]
    fn test_fat_free_space() {
        let mut img = create_test_fat16_image();
        let mut fs = FatFilesystem::open(&mut img, 0).unwrap();

        let initial_free = fs.free_space().unwrap();
        assert!(initial_free > 0);

        let root = fs.root().unwrap();
        let test_data = vec![0xABu8; 512];
        let mut reader = std::io::Cursor::new(test_data);
        fs.create_file(
            &root,
            "big.bin",
            &mut reader,
            512,
            &CreateFileOptions::default(),
        )
        .unwrap();

        let after_free = fs.free_space().unwrap();
        assert!(after_free < initial_free);
    }

    #[test]
    fn test_fat_zero_length_file() {
        let mut img = create_test_fat16_image();
        let mut fs = FatFilesystem::open(&mut img, 0).unwrap();
        let root = fs.root().unwrap();

        let mut reader = std::io::Cursor::new(Vec::new());
        let file = fs
            .create_file(
                &root,
                "empty.txt",
                &mut reader,
                0,
                &CreateFileOptions::default(),
            )
            .unwrap();

        assert_eq!(file.size, 0);

        let entries = fs.list_directory(&root).unwrap();
        assert_eq!(entries.len(), 1);
        assert_eq!(entries[0].size, 0);

        let data = fs.read_file(&entries[0], usize::MAX).unwrap();
        assert!(data.is_empty());
    }

    #[test]
    fn test_fat_lfn_checksum() {
        // Known test vector: "KERNEL  SYS" → specific checksum
        let sfn = *b"KERNEL  SYS";
        let cs = lfn_checksum(&sfn);
        // Just verify it's deterministic and non-zero
        assert_ne!(cs, 0);
        assert_eq!(cs, lfn_checksum(&sfn)); // idempotent
    }

    #[test]
    fn test_fat_short_name_generation() {
        let mut existing = HashSet::new();

        let sfn1 = FatFilesystem::<std::io::Cursor<Vec<u8>>>::generate_short_name(
            "longfilename.txt",
            &existing,
        );
        assert_ne!(sfn1, [b' '; 11]);

        existing.insert(sfn1);
        let sfn2 = FatFilesystem::<std::io::Cursor<Vec<u8>>>::generate_short_name(
            "longfilename.txt",
            &existing,
        );
        // Should generate a different SFN (with ~N tail)
        assert_ne!(sfn1, sfn2);
    }

    /// Read the BPB's effective total-sector count (small field, else large).
    fn bpb_total_sectors(img: &[u8]) -> u32 {
        let small = u16::from_le_bytes([img[19], img[20]]) as u32;
        if small != 0 {
            small
        } else {
            u32::from_le_bytes([img[32], img[33], img[34], img[35]])
        }
    }

    /// The read-only / hidden / system / archive bits must be settable and
    /// must survive a re-read, and the structural bits must not be reachable
    /// from a caller.
    /// D15: a 4 GiB source was accepted and its size stored modulo 2^32.
    #[test]
    fn a_file_of_four_gib_or_more_is_refused_up_front() {
        use disk_core::filesystem::EditableFilesystem;
        let img = create_blank_fat(1024 * 1024, Some("BIG")).expect("blank");
        let mut fs = FatFilesystem::open(std::io::Cursor::new(img), 0).expect("open");
        let root = fs.root().expect("root");
        let mut never_read = std::io::repeat(0);
        let err = fs
            .create_file(
                &root,
                "HUGE.BIN",
                &mut never_read,
                1 << 32,
                &CreateFileOptions::default(),
            )
            .unwrap_err();
        assert!(format!("{err}").contains("4 GiB"), "{err}");
        assert!(
            fs.list_directory(&root).unwrap().is_empty(),
            "nothing must be written"
        );
    }

    #[test]
    fn dos_attributes_can_be_set_and_read_back() {
        use disk_core::filesystem::EditableFilesystem;

        let img = create_blank_fat(1024 * 1024, Some("ATTRS")).expect("blank");
        let mut fs = FatFilesystem::open(std::io::Cursor::new(img), 0).expect("open");
        let root = fs.root().expect("root");
        let mut data = std::io::Cursor::new(b"x".to_vec());
        fs.create_file(&root, "A.TXT", &mut data, 1, &CreateFileOptions::default())
            .expect("create");

        let find = |fs: &mut FatFilesystem<std::io::Cursor<Vec<u8>>>| {
            let root = fs.root().unwrap();
            fs.list_directory(&root)
                .unwrap()
                .into_iter()
                .find(|e| e.name.eq_ignore_ascii_case("A.TXT"))
                .expect("entry")
        };

        // Read-only + hidden + system.
        let e = find(&mut fs);
        let root = fs.root().unwrap();
        fs.set_dos_attributes(&root, &e, 0x07).expect("set attrs");
        let e = find(&mut fs);
        assert_eq!(
            e.dos_attributes.map(|a| a & 0x07),
            Some(0x07),
            "read-only + hidden + system should have stuck"
        );

        // Clearing works too - an attribute editor that can only add is not an
        // editor.
        let root = fs.root().unwrap();
        fs.set_dos_attributes(&root, &e, 0x20).expect("clear attrs");
        let e = find(&mut fs);
        assert_eq!(e.dos_attributes.map(|a| a & 0x07), Some(0x00));

        // The directory bit is structural: a caller must not be able to set it
        // and turn a file into something the tree walker will follow.
        let root = fs.root().unwrap();
        fs.set_dos_attributes(&root, &e, 0x10).expect("masked");
        let e = find(&mut fs);
        assert_eq!(
            e.dos_attributes.map(|a| a & 0x10),
            Some(0x00),
            "the directory bit must be masked off"
        );
        assert!(!e.is_directory(), "and the entry must still be a file");

        // The volume still reads cleanly afterwards.
        let root = fs.root().unwrap();
        fs.list_directory(&root).expect("directory still lists");
    }

    /// Growing a volume past what its FAT width can address grows it as far as
    /// the width *can* describe, and says so - it must never write the size it
    /// was asked for.
    ///
    /// The old code patched the total-sector count whenever the type "would
    /// change" and reported success, leaving a filesystem that claimed the
    /// whole target while its FAT still described the original, smaller one.
    /// It was reachable from an ordinary restore - an 800 KB FAT12 floppy onto
    /// a 40 MB target - and the damage only surfaced on the first directory
    /// read, long after the restore said it had succeeded.
    #[test]
    fn resize_caps_growth_at_what_the_fat_width_can_address() {
        // 800 KB FAT12, as `new floppy fat` produces.
        let img = create_blank_fat(819_200, Some("SMALL")).expect("blank fat12");
        let old_total = bpb_total_sectors(&img);
        let mut buf = img.clone();
        buf.resize(40 * 1024 * 1024, 0); // the oversized target to grow into
        let mut cursor = std::io::Cursor::new(buf);

        // Ask for 40 MB worth of sectors. At 1 sector per cluster that leaves
        // 81425 data clusters, far past FAT12's 4084 ceiling.
        let mut log = Vec::new();
        let resized = resize_fat_in_place(&mut cursor, 0, 81_920, &mut |m| log.push(m.to_string()))
            .expect("resize call");

        assert!(resized, "a capped growth still resizes: {log:?}");
        let after = cursor.into_inner();
        let new_total = bpb_total_sectors(&after);
        assert!(
            new_total > old_total,
            "should have grown past {old_total}, got {new_total}"
        );
        assert!(
            new_total < 81_920,
            "must not write the requested size ({new_total} sectors)"
        );
        assert!(
            log.iter()
                .any(|m| m.starts_with("Warning:") && m.contains("past what FAT12 can address")),
            "should warn that the request was capped: {log:?}"
        );

        // The capped size must still be a FAT12 volume by the standard rule -
        // that is the whole point of stopping where we did.
        let mut fs = FatFilesystem::open(std::io::Cursor::new(after), 0).expect("still opens");
        assert_eq!(fs.fat_type, FatType::Fat12, "must still be FAT12");
        assert!(
            fs.total_clusters <= 4084,
            "capped at {} clusters, past FAT12's 4084 ceiling",
            fs.total_clusters
        );
        let root = fs.root().expect("root");
        fs.list_directory(&root).expect("root still lists");
    }

    /// The same ceiling one width up. The FAT12/16 rule can never compute 32 for
    /// a non-FAT32 volume, so a FAT16 grown past 65524 clusters compared equal
    /// to itself and went straight through the guard - the identical
    /// corruption, just needing a larger target to reach.
    #[test]
    fn resize_caps_growth_of_a_fat16_at_its_ceiling() {
        // 64 MB is comfortably FAT16.
        let img = create_blank_fat(64 * 1024 * 1024, Some("MID")).expect("blank fat16");
        let old_total = bpb_total_sectors(&img);
        let spc = img[0x0D] as u32;
        // Enough sectors that even at this cluster size the count clears 65524.
        let huge_sectors = 70_000u32.saturating_mul(spc).saturating_add(1_000);
        let mut buf = img.clone();
        buf.resize(huge_sectors as usize * 512, 0);
        let mut cursor = std::io::Cursor::new(buf);

        let mut log = Vec::new();
        let resized = resize_fat_in_place(&mut cursor, 0, huge_sectors, &mut |m| {
            log.push(m.to_string())
        })
        .expect("resize call");

        assert!(resized, "a capped growth still resizes: {log:?}");
        let after = cursor.into_inner();
        let new_total = bpb_total_sectors(&after);
        assert!(
            new_total > old_total && new_total < huge_sectors,
            "{new_total}"
        );
        assert!(
            log.iter()
                .any(|m| m.starts_with("Warning:") && m.contains("past what FAT16 can address")),
            "should warn that the request was capped: {log:?}"
        );

        let mut fs = FatFilesystem::open(std::io::Cursor::new(after), 0).expect("still opens");
        assert_eq!(fs.fat_type, FatType::Fat16, "must still be FAT16");
        assert!(
            fs.total_clusters <= 65524,
            "capped at {} clusters, past FAT16's 65524 ceiling",
            fs.total_clusters
        );
        let root = fs.root().expect("root");
        fs.list_directory(&root).expect("root still lists");
    }

    /// The cap must land on the largest size the width can describe, not merely
    /// on *a* smaller one - "you get the maximum" is the promise.
    #[test]
    fn resize_cap_lands_on_the_largest_representable_size() {
        let img = create_blank_fat(819_200, Some("SMALL")).expect("blank fat12");
        let mut buf = img.clone();
        buf.resize(40 * 1024 * 1024, 0);
        let mut cursor = std::io::Cursor::new(buf);
        resize_fat_in_place(&mut cursor, 0, 81_920, &mut |_| {}).expect("resize call");
        let capped = bpb_total_sectors(&cursor.into_inner());

        // One sector more must not fit: growing the original to capped+1 has to
        // land on the same capped total, proving nothing was left on the table.
        let img2 = create_blank_fat(819_200, Some("SMALL")).expect("blank fat12");
        let mut buf2 = img2;
        buf2.resize(40 * 1024 * 1024, 0);
        let mut cursor2 = std::io::Cursor::new(buf2);
        resize_fat_in_place(&mut cursor2, 0, capped + 1, &mut |_| {}).expect("resize call");
        assert_eq!(
            bpb_total_sectors(&cursor2.into_inner()),
            capped,
            "asking for one sector more should still cap at the same maximum"
        );
    }

    /// The refusal must be narrow: a growth the width *can* represent still has
    /// to work, or the fix would trade a corruption bug for a silent no-op.
    #[test]
    fn resize_still_grows_within_the_same_fat_width() {
        let img = create_blank_fat(819_200, Some("SMALL")).expect("blank fat12");
        let mut buf = img.clone();
        buf.resize(2 * 1024 * 1024, 0); // room to grow into
        let mut cursor = std::io::Cursor::new(buf);

        let mut log = Vec::new();
        let resized = resize_fat_in_place(&mut cursor, 0, 3_000, &mut |m| log.push(m.to_string()))
            .expect("resize call");

        assert!(resized, "a representable growth should proceed: {log:?}");
        let mut fs =
            FatFilesystem::open(std::io::Cursor::new(cursor.into_inner()), 0).expect("opens");
        let root = fs.root().expect("root");
        fs.list_directory(&root).expect("lists");
    }

    /// The reported minimum has to be big enough to hold the image compaction
    /// actually produces, because that number is what a restore targets.
    ///
    /// `CompactFatReader` floors FAT16 at 4085+16 clusters so the packed volume
    /// isn't re-read as FAT12; `defragmented_minimum_size` did not, so a
    /// lightly-used FAT16 volume advertised a minimum of ~18 KB while
    /// compaction emitted ~8 MB. The gap surfaced as a restore-at-minimum that
    /// refused to run at all ("size is smaller than minimum") in the GUI and
    /// TUI, both of which prefer `defragmented_min_size_bytes`.
    #[test]
    fn defragmented_minimum_can_hold_what_compaction_emits() {
        for size in [16 * 1024 * 1024u64, 64 * 1024 * 1024, 512 * 1024 * 1024] {
            let img = create_blank_fat(size, Some("MID")).expect("blank fat");

            let mut fs = FatFilesystem::open(std::io::Cursor::new(img.clone()), 0).expect("opens");
            let fat_type = fs.fat_type;
            let reported = fs
                .defragmented_minimum_size()
                .expect("defragmented minimum");

            let (_reader, info) =
                CompactFatReader::new(std::io::Cursor::new(img), 0).expect("compact reader");

            assert!(
                reported >= info.compacted_size,
                "{size}-byte {fat_type:?} volume: reported minimum {reported} is smaller \
                 than the {} bytes compaction emits - a restore at Minimum would size the \
                 partition too small to hold its own image",
                info.compacted_size,
            );
        }
    }
}

#[cfg(test)]
mod sfn_cache_tests {
    use super::*;
    use disk_core::filesystem::{CreateFileOptions, Filesystem};
    use std::io::Cursor;

    /// D13: `skip_name_checks` creates never read the directory back, so every
    /// long name that shared a prefix got the same `~1` short name.
    #[test]
    fn skip_name_checks_creates_still_get_unique_short_names() {
        let img = create_blank_fat(4 * 1024 * 1024, Some("T")).unwrap();
        let mut fs = FatFilesystem::open(Cursor::new(img), 0).unwrap();
        let root = fs.root().unwrap();
        let opts = CreateFileOptions {
            skip_data_write: true,
            skip_name_checks: true,
            skip_fsinfo_update: true,
            ..Default::default()
        };
        for name in ["LongName1.txt", "LongName2.txt", "LongName3.txt"] {
            let mut empty = std::io::empty();
            fs.create_file(&root, name, &mut empty, 0, &opts).unwrap();
        }
        let dir = fs.read_root_directory().unwrap();
        let sfns = fs.collect_existing_sfns(&dir);
        assert_eq!(sfns.len(), 3, "three distinct 8.3 names: {sfns:?}");
        let names: Vec<String> = fs
            .list_directory(&root)
            .unwrap()
            .into_iter()
            .map(|e| e.name)
            .collect();
        assert_eq!(names.len(), 3, "{names:?}");
    }

    /// FP-002: a FAT link past the volume's last cluster ends the chain instead of leaving the volume.
    #[test]
    fn a_link_past_the_volume_ends_the_chain() {
        let img = create_blank_fat(2 * 1024 * 1024, Some("VOL")).unwrap();
        let mut fs = FatFilesystem::open(Cursor::new(img), 0).unwrap();
        let last = (fs.total_clusters + 1) as u32;
        fs.write_fat_entry_disk(2, last).unwrap();
        assert_eq!(
            fs.next_cluster(2).unwrap(),
            Some(last),
            "the last cluster is still valid"
        );
        fs.write_fat_entry_disk(2, last + 1).unwrap();
        assert_eq!(fs.next_cluster(2).unwrap(), None);
        fs.write_fat_entry_disk(2, 0xFFEF).unwrap();
        assert_eq!(fs.next_cluster(2).unwrap(), None);
    }

    /// A head buffer holding only the boot sector still opens (detection does this); reading its FAT is refused.
    #[test]
    fn a_truncated_image_opens_but_its_fat_is_not_allocated() {
        let img = create_blank_fat(2 * 1024 * 1024, Some("VOL")).unwrap();
        let head = img[..512].to_vec();
        let mut fs = FatFilesystem::open(Cursor::new(head), 0).unwrap();
        assert!(
            fs.used_clusters.is_none(),
            "the best-effort scan skips a FAT the image lacks"
        );
        assert!(fs.read_fat_copy(0).is_err());
    }

    /// FP-001: a BPB whose FAT cannot exist in the image is refused before anything is allocated.
    #[test]
    fn a_bpb_with_an_impossible_fat_is_refused() {
        let mut img = create_blank_fat(2 * 1024 * 1024, Some("VOL")).unwrap();
        // FAT32-style 32-bit sectors-per-FAT field, with the 16-bit one cleared: about 2 TiB of FAT.
        img[22..24].fill(0);
        img[36..40].copy_from_slice(&0xF000_0000u32.to_le_bytes());
        assert!(FatFilesystem::open(Cursor::new(img.clone()), 0).is_err());
        // No FAT copies at all is just as impossible.
        let mut img = create_blank_fat(2 * 1024 * 1024, Some("VOL")).unwrap();
        img[16] = 0;
        assert!(FatFilesystem::open(Cursor::new(img), 0).is_err());
    }
}
