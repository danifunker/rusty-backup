//! OpenVMS Files-11 On-Disk Structure, levels 2 and 5 (ODS-2 / ODS-5): browse + extract, and
//! editing on ODS-2.
//!
//! Layout (all fields little-endian, 512-byte logical blocks):
//! - The **home block** at LBN 1 (`hm2$`) carries `DECFILE11B` at 0x1F0, the structure level at 0x0C
//!   (major byte 2 or 5), the cluster factor, the index-file bitmap's VBN / LBN / size, and the
//!   volume name at 0x1D8.
//! - The **index file** `INDEXF.SYS` (file 1) holds one 512-byte **file header** (`fh2$`) per file:
//!   file N's header is index-file VBN `ibmapvbn + ibmapsize + N - 1`. Its own header sits right
//!   after the bitmap, at LBN `ibmaplbn + ibmapsize`, which bootstraps the VBN-to-LBN mapping.
//! - A header has the ident area (name, dates), the **map area** of retrieval pointers (extents in
//!   three formats, chosen by the top two bits of the first word) and the record attributes, whose
//!   end-of-file block and first free byte give the file's length. A long extent list continues in
//!   **extension headers** named by `fh2$w_ext_fid`.
//! - A **directory** is a file of variable-length records in 512-byte blocks: a name (ODS-2 text,
//!   or ISO Latin-1 / UCS-2 on ODS-5) followed by one `(version, file ID)` pair per version, highest
//!   version first. The master directory `[000000]` is file 4; `BITMAP.SYS` (file 2) holds the
//!   storage bitmap behind a one-block control block.
//!
//! **Names.** The newest version of `NAME.EXT` lists as `NAME.EXT`, older ones as `NAME.EXT;N`;
//! a name with no type drops its trailing dot; directories drop their `.DIR`.
//!
//! **Editing** (ODS-2, `write.rs`) works the way the file system does: a new file takes a free
//! header slot from the index-file bitmap (set bit = in use) inside INDEXF.SYS's allocation, its
//! sequence number one past what a deleted header there left, and whole clusters from the storage
//! bitmap (set bit = free), one run if there is one. Its header is a fresh `fh2$` block (ident at
//! 0x50, map at 0xC8, no ACL) with the parent directory as backlink and `highwater` = `hiblk + 1`.
//! New files are Stream_LF with carriage-return carriage control; directories are contiguous,
//! variable-length, no-span files of sorted records (names upper-cased, versions highest first,
//! each block ended by `0xFFFF`), rewritten whole and moved to a longer run when they outgrow
//! theirs. A deleted header has its file number and checksum cleared and its index bit freed.
//! Names follow ODS-2: 39 characters, a dot, 39 more, from `A-Z 0-9 $ _ -`.
//!
//! **Limits.** Files are extracted as stored, so record-format files (variable-length, VFC) keep
//! their record-length words. Volume sets (relative volume numbers above 1) and ODS-5 symbolic
//! links are not followed. ODS-5 volumes are read-only; editing doesn't grow INDEXF.SYS, write
//! extension headers, or update disk quotas (`DISKQUOTA REBUILD` fixes a volume that has them).

use std::collections::BTreeSet;
use std::io::{Read, Seek, SeekFrom, Write};

use disk_core::entry::FileEntry;
use disk_core::filesystem::{Filesystem, FilesystemError};

const BLOCK: usize = 512;
const BLOCK64: u64 = BLOCK as u64;
/// The home block is LBN 1.
const HOME_LBN: u64 = 1;
const FORMAT_OFF: usize = 0x1F0;
const FORMAT: &[u8] = b"DECFILE11B";
const VOLNAME_OFF: usize = 0x1D8;
/// Well-known file numbers.
const FID_INDEXF: u32 = 1;
const FID_BITMAP: u32 = 2;
const FID_MFD: u32 = 4;
/// `fh2$m_directory` in the file characteristics.
const FCH_DIRECTORY: u32 = 0x2000;
/// Directory record end-of-block marker.
const DIR_END: u16 = 0xFFFF;
/// Guard against a corrupt header chain.
const MAX_EXTENSION_HEADERS: usize = 4096;
/// 100 ns ticks from 1858-11-17 (the VMS epoch) to 1970-01-01.
const VMS_EPOCH_TO_UNIX_SECS: u64 = 3_506_716_800;

fn u16le(b: &[u8], o: usize) -> u16 {
    u16::from_le_bytes([b[o], b[o + 1]])
}

fn u32le(b: &[u8], o: usize) -> u32 {
    u32::from_le_bytes([b[o], b[o + 1], b[o + 2], b[o + 3]])
}

fn u64le(b: &[u8], o: usize) -> u64 {
    u32le(b, o) as u64 | (u32le(b, o + 4) as u64) << 32
}

/// Sum of the first `words` little-endian words, the Files-11 block checksum.
fn word_sum(b: &[u8], words: usize) -> u16 {
    (0..words).fold(0u16, |acc, i| acc.wrapping_add(u16le(b, i * 2)))
}

/// Seconds since 1970 (UTC) for a VMS quadword time, which is this host's wall clock, if set.
fn vms_time_to_unix(t: u64) -> Option<u64> {
    if t == 0 {
        return None;
    }
    let local = (t / 10_000_000).checked_sub(VMS_EPOCH_TO_UNIX_SECS)?;
    u64::try_from(local as i64 - disk_core::times::utc_offset_at(local)).ok()
}

/// The parsed home block fields the reader needs.
#[derive(Debug, Clone)]
pub struct HomeBlock {
    /// ODS level: 2 or 5.
    pub level: u8,
    /// Blocks per allocation cluster.
    pub cluster: u32,
    pub ibmapvbn: u32,
    pub ibmaplbn: u32,
    pub ibmapsize: u32,
    pub maxfiles: u32,
    /// Files reserved for the volume structure (`hm2$w_resfiles`).
    pub resfiles: u32,
    /// Default file protection (`hm2$w_fileprot`).
    pub fileprot: u16,
    pub volume_name: String,
}

impl HomeBlock {
    /// Parse and validate a home block.
    pub fn parse(b: &[u8]) -> Option<Self> {
        if b.len() < BLOCK || &b[FORMAT_OFF..FORMAT_OFF + FORMAT.len()] != FORMAT {
            return None;
        }
        let level = b[0x0D];
        if !matches!(level, 2 | 5) {
            return None;
        }
        // hm2$w_checksum2 covers the first 255 words.
        if word_sum(b, 255) != u16le(b, 0x1FE) {
            return None;
        }
        let cluster = u16le(b, 0x0E) as u32;
        let ibmapvbn = u16le(b, 0x16) as u32;
        let ibmaplbn = u32le(b, 0x18);
        let ibmapsize = u16le(b, 0x20) as u32;
        if cluster == 0 || ibmaplbn == 0 || ibmapsize == 0 || ibmapvbn == 0 {
            return None;
        }
        let raw = &b[VOLNAME_OFF..VOLNAME_OFF + 12];
        let volume_name = raw
            .iter()
            .take_while(|&&c| c != 0)
            .map(|&c| c as char)
            .collect::<String>()
            .trim()
            .to_string();
        Some(HomeBlock {
            level,
            cluster,
            ibmapvbn,
            ibmaplbn,
            ibmapsize,
            maxfiles: u32le(b, 0x1C),
            resfiles: u16le(b, 0x22) as u32,
            fileprot: u16le(b, 0x36),
            volume_name,
        })
    }
}

/// One run of a file: `count` blocks from `lbn`, in VBN order.
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub struct Extent {
    pub lbn: u64,
    pub count: u64,
}

/// What a file header (and its extension headers) say about one file.
#[derive(Debug, Clone)]
struct FileInfo {
    is_dir: bool,
    /// Bytes up to end-of-file.
    size: u64,
    extents: Vec<Extent>,
    modified_unix: Option<u64>,
    uic: (u16, u16),
    protection: u16,
}

impl FileInfo {
    fn allocated(&self) -> u64 {
        self.extents.iter().map(|e| e.count).sum::<u64>() * BLOCK64
    }
}

/// Decode a header's map area into extents. Placement pointers carry no blocks and are skipped.
fn parse_map(map: &[u8]) -> Vec<Extent> {
    let mut out = Vec::new();
    let mut i = 0usize;
    while i + 2 <= map.len() {
        let w0 = u16le(map, i);
        match w0 >> 14 {
            0 => i += 2,
            1 => {
                if i + 4 > map.len() {
                    break;
                }
                let count = (w0 & 0xFF) as u64 + 1;
                let lbn = ((w0 as u64 >> 8) & 0x3F) << 16 | u16le(map, i + 2) as u64;
                out.push(Extent { lbn, count });
                i += 4;
            }
            2 => {
                if i + 6 > map.len() {
                    break;
                }
                let count = (w0 & 0x3FFF) as u64 + 1;
                let lbn = u32le(map, i + 2) as u64;
                out.push(Extent { lbn, count });
                i += 6;
            }
            _ => {
                if i + 8 > map.len() {
                    break;
                }
                let count = (((w0 & 0x3FFF) as u64) << 16 | u16le(map, i + 2) as u64) + 1;
                let lbn = u32le(map, i + 4) as u64;
                out.push(Extent { lbn, count });
                i += 8;
            }
        }
    }
    out
}

/// A file ID's full number (`nmx` is the high byte).
fn fid_number(b: &[u8], off: usize) -> u32 {
    u16le(b, off) as u32 | (b[off + 5] as u32) << 16
}

/// The fields of one validated header block.
struct Header {
    fid: u32,
    ext_fid: u32,
    extents: Vec<Extent>,
    filechar: u32,
    efblk: u32,
    ffbyte: u16,
    revdate: u64,
    uic: (u16, u16),
    protection: u16,
}

fn parse_header(b: &[u8]) -> Option<Header> {
    let idoff = b[0] as usize * 2;
    let mpoff = b[1] as usize * 2;
    let level = b[7];
    if !matches!(level, 2 | 5) {
        return None;
    }
    // fh2$w_checksum: the last word sums the 255 before it.
    if word_sum(b, 255) != u16le(b, 0x1FE) {
        return None;
    }
    let fid = fid_number(b, 8);
    if fid == 0 || !(0x50..=BLOCK - 2).contains(&mpoff) {
        return None;
    }
    let map_words = b[0x3A] as usize;
    let map_end = (mpoff + map_words * 2).min(BLOCK - 2);
    let extents = parse_map(&b[mpoff..map_end]);
    let efblk = (u16le(b, 0x1C) as u32) << 16 | u16le(b, 0x1E) as u32;
    let revdate = if idoff >= 0x50 && idoff + 0x26 <= BLOCK {
        // fi2$q_revdate at 30; fi5$q_revdate at 12.
        if level == 5 {
            u64le(b, idoff + 12)
        } else {
            u64le(b, idoff + 30)
        }
    } else {
        0
    };
    Some(Header {
        fid,
        ext_fid: fid_number(b, 14),
        extents,
        filechar: u32le(b, 0x34),
        efblk,
        ffbyte: u16le(b, 0x20),
        revdate,
        uic: (u16le(b, 0x3E), u16le(b, 0x3C)),
        protection: u16le(b, 0x40),
    })
}

/// One directory entry: the name and its versions, highest first.
#[derive(Debug, Clone, PartialEq, Eq)]
struct DirRecord {
    name: String,
    versions: Vec<(u16, u32)>,
}

/// Decode an ODS-2 / ODS-5 directory record name by its name-type bits.
fn decode_dir_name(flags: u8, raw: &[u8]) -> String {
    match (flags >> 3) & 7 {
        // UCS-2, little-endian.
        3 => {
            let units: Vec<u16> = raw
                .chunks_exact(2)
                .map(|c| u16::from_le_bytes([c[0], c[1]]))
                .collect();
            String::from_utf16_lossy(&units)
        }
        // ODS-2 and ISO Latin-1 both map byte-for-byte.
        _ => raw.iter().map(|&c| c as char).collect(),
    }
}

/// Parse the records of one 512-byte directory block.
fn parse_dir_block(b: &[u8], out: &mut Vec<DirRecord>) {
    let mut pos = 0usize;
    while pos + 6 <= b.len() {
        let reclen = u16le(b, pos);
        if reclen == DIR_END || reclen < 4 {
            break;
        }
        let end = (pos + 2 + reclen as usize).min(b.len());
        let flags = b[pos + 4];
        let namelen = b[pos + 5] as usize;
        let name_start = pos + 6;
        if name_start + namelen > end {
            break;
        }
        let name = decode_dir_name(flags, &b[name_start..name_start + namelen]);
        let mut v = name_start + namelen + (namelen & 1);
        let mut versions = Vec::new();
        // Only FID-type records (type 0) carry (version, fid) pairs.
        if flags & 7 == 0 {
            while v + 8 <= end {
                versions.push((u16le(b, v), fid_number(b, v + 2)));
                v += 8;
            }
        }
        if !versions.is_empty() {
            out.push(DirRecord { name, versions });
        }
        pos = end;
    }
}

/// Split `NAME.EXT` into its listing name: drop a bare trailing dot.
fn display_name(name: &str) -> String {
    name.strip_suffix('.').unwrap_or(name).to_string()
}

/// VMS protection word as `(S:RWED,O:RWED,G:RE,W:)`; a set bit denies.
fn protection_string(p: u16) -> String {
    let field = |shift: u16| {
        let bits = p >> shift;
        let mut s = String::new();
        for (i, c) in ['R', 'W', 'E', 'D'].iter().enumerate() {
            if bits & (1 << i) == 0 {
                s.push(*c);
            }
        }
        s
    };
    format!(
        "(S:{},O:{},G:{},W:{})",
        field(0),
        field(4),
        field(8),
        field(12)
    )
}

/// A Files-11 ODS-2 / ODS-5 volume.
pub struct OdsFilesystem<R> {
    reader: R,
    offset: u64,
    home: HomeBlock,
    /// Extents of `INDEXF.SYS`, for finding headers.
    indexf: Vec<Extent>,
    total_bytes: u64,
    free_bytes: Option<u64>,
    /// Bytes the reader holds past `offset`; clusters may round a file past it.
    device_bytes: u64,
}

/// Whether the volume at `offset` carries a valid Files-11 ODS-2 / ODS-5 home block.
pub fn looks_like_ods<R: Read + Seek>(reader: &mut R, offset: u64) -> bool {
    let mut b = [0u8; BLOCK];
    reader
        .seek(SeekFrom::Start(offset + HOME_LBN * BLOCK64))
        .is_ok()
        && reader.read_exact(&mut b).is_ok()
        && HomeBlock::parse(&b).is_some()
}

impl<R: Read + Seek> OdsFilesystem<R> {
    /// Open the volume whose LBN 0 is at byte `offset`.
    pub fn open(mut reader: R, offset: u64) -> Result<Self, FilesystemError> {
        let mut b = [0u8; BLOCK];
        reader
            .seek(SeekFrom::Start(offset + HOME_LBN * BLOCK64))
            .map_err(FilesystemError::Io)?;
        reader.read_exact(&mut b).map_err(FilesystemError::Io)?;
        let home = HomeBlock::parse(&b).ok_or_else(|| {
            FilesystemError::Parse("no Files-11 ODS-2/ODS-5 home block at LBN 1".into())
        })?;
        let end = reader.seek(SeekFrom::End(0)).map_err(FilesystemError::Io)?;
        let mut fs = OdsFilesystem {
            reader,
            offset,
            indexf: Vec::new(),
            home,
            total_bytes: end.saturating_sub(offset),
            free_bytes: None,
            device_bytes: end.saturating_sub(offset),
        };
        // INDEXF.SYS's own header (VBN ibmapvbn + ibmapsize) follows the bitmap; map just that run first.
        let first_vbn = fs.home.ibmapvbn as u64 + fs.home.ibmapsize as u64;
        fs.indexf = vec![Extent {
            lbn: fs.home.ibmaplbn as u64 + fs.home.ibmapsize as u64 - (first_vbn - 1),
            count: first_vbn - 1 + 16,
        }];
        // Map INDEXF.SYS from its primary header first: an extension header may sit past header 16.
        let primary = fs.read_header_block(FID_INDEXF)?;
        if !primary.extents.is_empty() {
            fs.indexf = primary.extents;
        }
        let indexf = fs.file_info(FID_INDEXF)?;
        if indexf.extents.is_empty() {
            return Err(FilesystemError::InvalidData(
                "INDEXF.SYS has no extents".into(),
            ));
        }
        fs.indexf = indexf.extents;
        fs.read_bitmap();
        Ok(fs)
    }

    /// The parsed home block.
    pub fn home_block(&self) -> &HomeBlock {
        &self.home
    }

    fn read_lbn(&mut self, lbn: u64, buf: &mut [u8]) -> Result<(), FilesystemError> {
        self.reader
            .seek(SeekFrom::Start(self.offset + lbn * BLOCK64))
            .map_err(FilesystemError::Io)?;
        self.reader.read_exact(buf).map_err(FilesystemError::Io)
    }

    /// LBN of virtual block `vbn` (1-based) of a file with these extents.
    fn vbn_to_lbn(extents: &[Extent], vbn: u64) -> Option<u64> {
        if vbn == 0 {
            return None;
        }
        let mut base = 1u64;
        for e in extents {
            if vbn < base + e.count {
                return Some(e.lbn + (vbn - base));
            }
            base += e.count;
        }
        None
    }

    fn read_header_block(&mut self, fid: u32) -> Result<Header, FilesystemError> {
        let vbn = self.home.ibmapvbn as u64 + self.home.ibmapsize as u64 + fid as u64 - 1;
        let lbn = Self::vbn_to_lbn(&self.indexf, vbn)
            .ok_or_else(|| FilesystemError::NotFound(format!("file {fid} is beyond INDEXF.SYS")))?;
        let mut b = [0u8; BLOCK];
        self.read_lbn(lbn, &mut b)?;
        let h = parse_header(&b).ok_or_else(|| {
            FilesystemError::InvalidData(format!("file {fid}: bad header at LBN {lbn}"))
        })?;
        if h.fid != fid {
            return Err(FilesystemError::InvalidData(format!(
                "file {fid}: header at LBN {lbn} belongs to file {}",
                h.fid
            )));
        }
        Ok(h)
    }

    /// Gather a file's header and its extension headers.
    fn file_info(&mut self, fid: u32) -> Result<FileInfo, FilesystemError> {
        let first = self.read_header_block(fid)?;
        let mut extents = first.extents.clone();
        let mut next = first.ext_fid;
        let mut seen = BTreeSet::new();
        while next != 0 && seen.insert(next) && seen.len() <= MAX_EXTENSION_HEADERS {
            let h = self.read_header_block(next)?;
            extents.extend_from_slice(&h.extents);
            next = h.ext_fid;
        }
        let alloc = extents.iter().map(|e| e.count).sum::<u64>() * BLOCK64;
        let size = if first.efblk == 0 {
            0
        } else {
            ((first.efblk as u64 - 1) * BLOCK64 + first.ffbyte as u64).min(alloc)
        };
        Ok(FileInfo {
            is_dir: first.filechar & FCH_DIRECTORY != 0,
            size,
            extents,
            modified_unix: vms_time_to_unix(first.revdate),
            uic: first.uic,
            protection: first.protection,
        })
    }

    /// Volume size and free space from `BITMAP.SYS`: a control block, then one bit per cluster (set = free).
    fn read_bitmap(&mut self) {
        let info = match self.file_info(FID_BITMAP) {
            Ok(i) => i,
            Err(_) => return,
        };
        let mut scb = [0u8; BLOCK];
        let lbn = match Self::vbn_to_lbn(&info.extents, 1) {
            Some(l) => l,
            None => return,
        };
        if self.read_lbn(lbn, &mut scb).is_err() {
            return;
        }
        let volsize = u32le(&scb, 4) as u64;
        if volsize == 0 {
            return;
        }
        self.total_bytes = volsize * BLOCK64;
        let cluster = self.home.cluster as u64;
        let clusters = volsize.div_ceil(cluster);
        let mut free = 0u64;
        let mut counted = 0u64;
        let mut vbn = 2u64;
        let mut blk = [0u8; BLOCK];
        while counted < clusters {
            let lbn = match Self::vbn_to_lbn(&info.extents, vbn) {
                Some(l) => l,
                None => return,
            };
            if self.read_lbn(lbn, &mut blk).is_err() {
                return;
            }
            for byte in blk.iter() {
                let bits = (clusters - counted).min(8);
                let mask = if bits == 8 {
                    0xFF
                } else {
                    (1u16 << bits) as u8 - 1
                };
                free += (byte & mask).count_ones() as u64;
                counted += bits;
                if counted >= clusters {
                    break;
                }
            }
            vbn += 1;
        }
        self.free_bytes = Some(free * cluster * BLOCK64);
    }

    /// Stream `max_bytes` of a file to `out`.
    fn copy_file(
        &mut self,
        info: &FileInfo,
        max_bytes: u64,
        out: &mut dyn Write,
    ) -> Result<u64, FilesystemError> {
        let want = info.size.min(max_bytes);
        let mut written = 0u64;
        let mut buf = vec![0u8; 64 * BLOCK];
        for e in &info.extents {
            let mut lbn = e.lbn;
            let mut left = e.count;
            while left > 0 && written < want {
                let n = left.min(64);
                let chunk = &mut buf[..n as usize * BLOCK];
                // The last cluster can run past the media (BADBLK.SYS does): that part reads as zeros.
                let have = self
                    .device_bytes
                    .saturating_sub(lbn * BLOCK64)
                    .min(chunk.len() as u64) as usize;
                chunk[have..].iter_mut().for_each(|c| *c = 0);
                if have > 0 {
                    self.read_lbn(lbn, &mut chunk[..have])?;
                }
                let take = (chunk.len() as u64).min(want - written) as usize;
                out.write_all(&chunk[..take]).map_err(FilesystemError::Io)?;
                written += take as u64;
                lbn += n;
                left -= n;
            }
            if written >= want {
                break;
            }
        }
        Ok(written)
    }

    fn read_directory(&mut self, fid: u32) -> Result<Vec<DirRecord>, FilesystemError> {
        let info = self.file_info(fid)?;
        if !info.is_dir {
            return Err(FilesystemError::InvalidData(format!(
                "file {fid} is not a directory"
            )));
        }
        let blocks = info.size.div_ceil(BLOCK64).min(info.allocated() / BLOCK64);
        let mut out = Vec::new();
        let mut b = [0u8; BLOCK];
        for vbn in 1..=blocks {
            if let Some(lbn) = Self::vbn_to_lbn(&info.extents, vbn) {
                self.read_lbn(lbn, &mut b)?;
                parse_dir_block(&b, &mut out);
            }
        }
        Ok(out)
    }

    fn entry_for(&mut self, parent_path: &str, name: String, fid: u32) -> FileEntry {
        let path = if parent_path == "/" {
            format!("/{name}")
        } else {
            format!("{}/{name}", parent_path.trim_end_matches('/'))
        };
        let info = match self.file_info(fid) {
            Ok(i) => i,
            Err(_) => {
                return FileEntry::new_special(name, path, fid as u64, "unreadable header".into());
            }
        };
        let mut fe = if info.is_dir {
            FileEntry::new_directory(name, path, fid as u64)
        } else {
            FileEntry::new_file(name, path, info.size, fid as u64)
        };
        if let Some(t) = info.modified_unix {
            fe.modified_unix = Some(t);
            fe.modified = Some(disk_core::unix_common::inode::format_unix_timestamp(
                t as i64,
            ));
        }
        fe.uid = Some(info.uic.1 as u32);
        fe.gid = Some(info.uic.0 as u32);
        fe.native_attrs = Some(format!(
            "[{:o},{:o}] {}",
            info.uic.0,
            info.uic.1,
            protection_string(info.protection)
        ));
        fe
    }
}

impl<R: Read + Seek + Send> Filesystem for OdsFilesystem<R> {
    fn root(&mut self) -> Result<FileEntry, FilesystemError> {
        Ok(FileEntry::new_directory(
            "/".into(),
            "/".into(),
            FID_MFD as u64,
        ))
    }

    fn list_directory(&mut self, entry: &FileEntry) -> Result<Vec<FileEntry>, FilesystemError> {
        let dir_fid = entry.location as u32;
        let records = self.read_directory(dir_fid)?;
        let mut out = Vec::new();
        for rec in records {
            for (i, &(version, fid)) in rec.versions.iter().enumerate() {
                // [000000] lists itself; never recurse into the directory being listed.
                if fid == dir_fid {
                    continue;
                }
                let mut name = display_name(&rec.name);
                if let Some(stem) = name.strip_suffix(".DIR").filter(|_| version == 1) {
                    let stem = stem.to_string();
                    let fe = self.entry_for(&entry.path, stem.clone(), fid);
                    if fe.is_directory() {
                        out.push(fe);
                        continue;
                    }
                }
                if i > 0 {
                    name = format!("{name};{version}");
                }
                out.push(self.entry_for(&entry.path, name, fid));
            }
        }
        Ok(out)
    }

    fn read_file(
        &mut self,
        entry: &FileEntry,
        max_bytes: usize,
    ) -> Result<Vec<u8>, FilesystemError> {
        let info = self.file_info(entry.location as u32)?;
        let mut out = Vec::with_capacity(info.size.min(max_bytes as u64) as usize);
        self.copy_file(&info, max_bytes as u64, &mut out)?;
        Ok(out)
    }

    fn write_file_to(
        &mut self,
        entry: &FileEntry,
        writer: &mut dyn Write,
    ) -> Result<u64, FilesystemError> {
        let info = self.file_info(entry.location as u32)?;
        self.copy_file(&info, u64::MAX, writer)
    }

    fn volume_label(&self) -> Option<&str> {
        if self.home.volume_name.is_empty() {
            None
        } else {
            Some(&self.home.volume_name)
        }
    }

    fn fs_type(&self) -> &str {
        if self.home.level == 5 {
            "Files-11 ODS-5"
        } else {
            "Files-11 ODS-2"
        }
    }

    fn total_size(&self) -> u64 {
        self.total_bytes
    }

    fn used_size(&self) -> u64 {
        match self.free_bytes {
            Some(f) => self.total_bytes.saturating_sub(f),
            None => self.total_bytes,
        }
    }

    fn allocation_unit(&self) -> Option<u64> {
        Some(self.home.cluster as u64 * BLOCK64)
    }

    fn fsck(&mut self) -> Option<Result<disk_core::fsck::FsckResult, FilesystemError>> {
        Some(self.check())
    }
}

mod check;
pub mod resize;
pub mod shrink;
mod write;

#[cfg(test)]
mod tests;
