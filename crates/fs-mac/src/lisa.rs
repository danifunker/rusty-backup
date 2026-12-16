//! Apple Lisa File System: browse + extract, and editing on 0x0f / 0x11 volumes, on floppies and
//! ProFile hard disks. The volume's own structures are in `lisa/vol.rs`, editing in `lisa/write.rs`.
//!
//! Every Lisa disk block carries a **tag** beside its 512 data bytes: 12 bytes on a
//! Sony / Twiggy floppy, 20 on a ProFile or Widget hard disk. The tag holds the
//! **file ID** the block belongs to and its file-**relative block** index, so a file
//! is rebuilt by gathering every block with a given file ID and ordering them by
//! relative block, independent of the three version-specific catalog formats. This
//! mirrors Ray Arachelian's `lisafsh-tool`, the reference implementation.
//!
//! Tag layouts (big-endian):
//! - floppy (12 bytes): file ID at 4, relative block at 6 (low 11 bits);
//! - ProFile (20 bytes): file ID at 4, absolute page at 8 (24 bits), relative page at 12.
//!
//! **Names.** Each user file `X` has a header ("s-file") block tagged with the file ID
//! `-X` (`0x10000 - X`); it starts with the file's name as a Pascal string, with the
//! creation / access / modification dates at 0x2E / 0x32 / 0x36 (seconds since 1901).
//! That works on every volume version, including the hierarchical B-tree catalog
//! (`0x11`) that Lisa Office System 3.x writes. Older flat-catalog volumes (`0x0e`,
//! `0x0f`) fall back to the 54-byte catalog entries of file ID `0x0004`. Lisa names may
//! contain `/` (the Workshop's `tmp/x.text` convention); those are shown as folders.
//!
//! **Containers.** DiskCopy 4.2 with 12- or 20-byte tags (LisaEm writes ProFiles that
//! way), and raw ProFile dumps: a flat run of 532-byte blocks, either tag-first (a
//! parallel-port read, Cameo/Aphid, the Selector) or data-first (BLU, Widget).
//! Blocks are read on demand, so a 50 MB ProFile never sits in RAM.
//!
//! ## Limitations
//! - **0x0e (Lisa OS 1.0) is read-only**: no sample to check writes against.
//! - **Tag view sizes.** When the structures don't parse, files are rebuilt from tags alone and
//!   padded to a whole block.
//! - **Tags required.** DiskCopy versions after 4.2 strip tags; such an image can't be
//!   browsed (detection fails cleanly).

#[cfg(feature = "rust173-polyfill")]
use disk_core::rust173::IntIsMultipleOf as _;
use std::collections::{BTreeMap, BTreeSet};
use std::io::{Cursor, Read, Seek, SeekFrom, Write};

use disk_core::entry::FileEntry;
use disk_core::filesystem::{Filesystem, FilesystemError};
use dsk_apple::dc42;

const SECTOR_SIZE: usize = 512;
/// Tag bytes per block on a floppy.
const FLOPPY_TAG: usize = 12;
/// Tag bytes per block on a ProFile / Widget.
const PROFILE_TAG: usize = 20;
/// One raw ProFile block: tag plus data.
pub const PROFILE_BLOCK: usize = PROFILE_TAG + SECTOR_SIZE;
/// Catalog (directory) entry stride, in bytes.
const CATALOG_ENTRY: usize = 54;
/// Offset of the big-endian file-ID within a 54-byte catalog entry.
const CATALOG_FILEID_OFF: usize = 36;
/// Offset of the modification date in a file's header block.
const HDR_MODIFIED: usize = 0x36;
/// Seconds from the Lisa epoch (1901-01-01) to the Unix one.
const LISA_EPOCH_TO_UNIX: u64 = 2_177_452_800;
/// How far into a raw image detection looks for the MDDF, in blocks.
const DETECT_SCAN_BLOCKS: usize = 4096;
/// `FileEntry::location` of directories starts here; files use their index below it.
const DIR_LOCATION_BASE: u64 = 1 << 32;
/// In structural mode a file's location is this plus its s-file number.
const VOL_FILE_BASE: u64 = 1 << 48;

// Reserved / special file IDs (see `lisafsh-tool`).
const FID_FREE: u16 = 0x0000;
const FID_MDDF: u16 = 0x0001;
const FID_BITMAP: u16 = 0x0002;
const FID_SRECORDS: u16 = 0x0003;
const FID_DIRECTORY: u16 = 0x0004;
const FID_ERASED: u16 = 0x7fff;
const FID_MAXTAG: u16 = 0x7fff;
const FID_BOOT: u16 = 0xaaaa;
const FID_OSLOADER: u16 = 0xbbbb;

fn be16(b: &[u8], o: usize) -> u16 {
    ((b[o] as u16) << 8) | (b[o + 1] as u16)
}

fn be32(b: &[u8], o: usize) -> u32 {
    ((be16(b, o) as u32) << 16) | be16(b, o + 2) as u32
}

/// Where a Lisa image keeps its blocks.
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub enum LisaContainer {
    /// DiskCopy 4.2: all data, then all tags.
    Dc42,
    /// Raw ProFile dump, each 532-byte block tag-first.
    ProfileTagFirst,
    /// Raw ProFile dump, each 532-byte block data-first.
    ProfileDataFirst,
    /// In-memory `(data, tags)` pair.
    Parts,
}

impl LisaContainer {
    /// Short human name for diagnostics and the inspect view.
    pub fn name(self) -> &'static str {
        match self {
            LisaContainer::Dc42 => "DiskCopy 4.2",
            LisaContainer::ProfileTagFirst => "raw ProFile image (tag-first)",
            LisaContainer::ProfileDataFirst => "raw ProFile image (data-first)",
            LisaContainer::Parts => "in-memory",
        }
    }
}

/// Where block `n`'s data lives: `data_base + n * data_stride`.
#[derive(Debug, Clone, Copy)]
struct Geometry {
    container: LisaContainer,
    numblocks: usize,
    data_base: u64,
    data_stride: u64,
    tag_size: usize,
}

impl Geometry {
    fn data_offset(&self, n: usize) -> u64 {
        self.data_base + n as u64 * self.data_stride
    }
}

/// One reconstructed Lisa file (or system pseudo-file), keyed by file ID.
struct LisaEntry {
    fileid: u16,
    /// Folder part of the name (`tmp` for `tmp/x.text`), empty for the root.
    dir: String,
    /// Leaf name shown in the listing.
    name: String,
    /// Block indices in file-relative-block order.
    sectors: Vec<usize>,
    /// Reconstructed length in bytes (block-granular).
    size: u64,
    modified_unix: Option<u64>,
    /// Deleted: no name anywhere and every block free in the allocation bitmap; listed only on request.
    deleted: bool,
}

/// Anything the reader can stream blocks from.
pub trait LisaSource: Read + Seek + Send {}
impl<T: Read + Seek + Send> LisaSource for T {}

/// A source edits can be written back to.
pub trait LisaRw: Read + Write + Seek + Send {}
impl<T: Read + Write + Seek + Send> LisaRw for T {}

/// A read-only source behind the read-write interface; writes fail.
struct ReadOnly<R>(R);

impl<R: Read> Read for ReadOnly<R> {
    fn read(&mut self, buf: &mut [u8]) -> std::io::Result<usize> {
        self.0.read(buf)
    }
}

impl<R: Seek> Seek for ReadOnly<R> {
    fn seek(&mut self, pos: SeekFrom) -> std::io::Result<u64> {
        self.0.seek(pos)
    }
}

impl<R> Write for ReadOnly<R> {
    fn write(&mut self, _: &[u8]) -> std::io::Result<usize> {
        Err(std::io::Error::new(
            std::io::ErrorKind::PermissionDenied,
            "opened read-only",
        ))
    }

    fn flush(&mut self) -> std::io::Result<()> {
        Ok(())
    }
}

/// A read-only view over an Apple Lisa File System volume.
pub struct LisaFilesystem {
    reader: Box<dyn LisaRw>,
    geo: Geometry,
    tags: Vec<u8>,
    volume_name: String,
    fs_version_name: &'static str,
    /// Indexed by `FileEntry::location`.
    entries: Vec<LisaEntry>,
    /// Every folder path (`""` is the root), in sorted order.
    dirs: BTreeSet<String>,
    free_blocks: usize,
    show_deleted: bool,
    /// The volume's real structures, when they parse; listing and reading then go through them.
    vol: Option<vol::Vol>,
    /// Folders handed out as `FileEntry::location`s in structural mode: (folder ID, name prefix).
    vdirs: Vec<(u16, String)>,
    /// Whether the source was opened for editing.
    writable: bool,
    dirty_dc42: bool,
}

/// Human label for an MDDF `fsversion`.
fn fsversion_name(v: u16) -> &'static str {
    match v {
        0x0e => "Lisa FS (flat table)",
        0x0f => "Lisa FS (flat hash)",
        0x11 => "Lisa FS (B-tree)",
        _ => "Lisa FS",
    }
}

fn is_valid_fsversion(v: u16) -> bool {
    matches!(v, 0x0e | 0x0f | 0x11)
}

/// Friendly name for a reserved file ID; `None` for ordinary files.
fn reserved_name(fileid: u16) -> Option<&'static str> {
    match fileid {
        FID_FREE => Some("freeblocks-0000"),
        FID_MDDF => Some("MDDF-0001"),
        FID_BITMAP => Some("alloc-bitmap-0002"),
        FID_SRECORDS => Some("srecords-0003"),
        FID_DIRECTORY => Some("directory-0004"),
        FID_ERASED => Some("deleted-7fff"),
        FID_BOOT => Some("bootsect-aaaa"),
        FID_OSLOADER => Some("OSLoader-bbbb"),
        _ => None,
    }
}

/// A user file: named by the catalog / its header block, not system scaffolding.
fn is_normal_file(fileid: u16) -> bool {
    fileid > FID_DIRECTORY && fileid < FID_ERASED
}

/// Read the tag of block `n` from a tag table of `tag_size`-byte entries.
fn tag_fileid(tags: &[u8], tag_size: usize, n: usize) -> u16 {
    be16(tags, n * tag_size + 4)
}

/// The relative page: a full 16-bit field on every format.
fn tag_relblock(tags: &[u8], tag_size: usize, n: usize) -> u16 {
    if tag_size == FLOPPY_TAG {
        be16(tags, n * tag_size + 6)
    } else {
        be16(tags, n * tag_size + 12)
    }
}

/// Size of the stream, leaving the position at 0.
fn stream_len<R: Read + Seek>(reader: &mut R) -> std::io::Result<u64> {
    let end = reader.seek(SeekFrom::End(0))?;
    reader.seek(SeekFrom::Start(0))?;
    Ok(end)
}

/// Find the geometry of a DiskCopy 4.2 Lisa image (12- or 20-byte tags).
fn probe_dc42<R: Read + Seek>(reader: &mut R, len: u64) -> Option<Geometry> {
    reader.seek(SeekFrom::Start(0)).ok()?;
    let header = dc42::parse_dc42_header(reader)?;
    let data_size = header.data_size as usize;
    if data_size == 0 || !data_size.is_multiple_of(SECTOR_SIZE) {
        return None;
    }
    let numblocks = data_size / SECTOR_SIZE;
    let tag_size = header.tag_size as usize / numblocks;
    if !matches!(tag_size, FLOPPY_TAG | PROFILE_TAG)
        || header.tag_size as usize != numblocks * tag_size
    {
        return None;
    }
    if dc42::DC42_HEADER_SIZE + header.data_size + header.tag_size > len {
        return None;
    }
    Some(Geometry {
        container: LisaContainer::Dc42,
        numblocks,
        data_base: dc42::DC42_HEADER_SIZE,
        data_stride: SECTOR_SIZE as u64,
        tag_size,
    })
}

/// Load the whole tag table of a geometry.
fn read_tags<R: Read + Seek>(reader: &mut R, geo: &Geometry) -> std::io::Result<Vec<u8>> {
    let mut tags = vec![0u8; geo.numblocks * geo.tag_size];
    match geo.container {
        LisaContainer::Dc42 => {
            let off = geo.data_base + (geo.numblocks * SECTOR_SIZE) as u64;
            reader.seek(SeekFrom::Start(off))?;
            reader.read_exact(&mut tags)?;
        }
        LisaContainer::ProfileTagFirst | LisaContainer::ProfileDataFirst => {
            let tag_in_block = if geo.container == LisaContainer::ProfileTagFirst {
                0
            } else {
                SECTOR_SIZE
            };
            reader.seek(SeekFrom::Start(0))?;
            // Whole blocks in 1 MiB batches: one seek per batch, not per tag.
            let batch_blocks = 2048usize;
            let mut buf = vec![0u8; batch_blocks * PROFILE_BLOCK];
            let mut n = 0usize;
            while n < geo.numblocks {
                let count = batch_blocks.min(geo.numblocks - n);
                let chunk = &mut buf[..count * PROFILE_BLOCK];
                reader.read_exact(chunk)?;
                for i in 0..count {
                    let src = i * PROFILE_BLOCK + tag_in_block;
                    let dst = (n + i) * PROFILE_TAG;
                    tags[dst..dst + PROFILE_TAG].copy_from_slice(&chunk[src..src + PROFILE_TAG]);
                }
                n += count;
            }
        }
        LisaContainer::Parts => {}
    }
    Ok(tags)
}

/// Whether some block among the first [`DETECT_SCAN_BLOCKS`] is an MDDF with a known version.
fn raw_profile_has_mddf<R: Read + Seek>(reader: &mut R, numblocks: usize, tag_first: bool) -> bool {
    let scan = numblocks.min(DETECT_SCAN_BLOCKS);
    if reader.seek(SeekFrom::Start(0)).is_err() {
        return false;
    }
    let mut block = [0u8; PROFILE_BLOCK];
    for _ in 0..scan {
        if reader.read_exact(&mut block).is_err() {
            return false;
        }
        let (tag, data) = if tag_first {
            (&block[..PROFILE_TAG], &block[PROFILE_TAG..])
        } else {
            (&block[SECTOR_SIZE..], &block[..SECTOR_SIZE])
        };
        if be16(tag, 4) == FID_MDDF && is_valid_fsversion(be16(data, 0)) {
            return true;
        }
    }
    false
}

/// Find the geometry of a raw ProFile dump holding a Lisa File System.
fn probe_raw_profile<R: Read + Seek>(reader: &mut R, len: u64) -> Option<Geometry> {
    if len == 0 || len % PROFILE_BLOCK as u64 != 0 {
        return None;
    }
    let numblocks = (len / PROFILE_BLOCK as u64) as usize;
    // A ProFile has at least 9728 blocks; leave room for smaller hand-made volumes.
    if numblocks < 64 {
        return None;
    }
    for tag_first in [true, false] {
        if raw_profile_has_mddf(reader, numblocks, tag_first) {
            let (container, data_base) = if tag_first {
                (LisaContainer::ProfileTagFirst, PROFILE_TAG as u64)
            } else {
                (LisaContainer::ProfileDataFirst, 0)
            };
            return Some(Geometry {
                container,
                numblocks,
                data_base,
                data_stride: PROFILE_BLOCK as u64,
                tag_size: PROFILE_TAG,
            });
        }
    }
    None
}

/// Whether a DiskCopy image's tags name an MDDF block whose version word is a known one;
/// that separates a Lisa disk from a tagged Mac GCR one.
fn dc42_has_mddf<R: Read + Seek>(reader: &mut R, geo: &Geometry, tags: &[u8]) -> bool {
    for n in 0..geo.numblocks {
        if tag_fileid(tags, geo.tag_size, n) == FID_MDDF {
            let mut v = [0u8; 2];
            if reader.seek(SeekFrom::Start(geo.data_offset(n))).is_ok()
                && reader.read_exact(&mut v).is_ok()
                && is_valid_fsversion(be16(&v, 0))
            {
                return true;
            }
        }
    }
    false
}

/// Locate a Lisa volume in a DiskCopy 4.2 or raw ProFile container and load its tags.
fn probe<R: Read + Seek>(reader: &mut R) -> Option<(Geometry, Vec<u8>)> {
    let len = stream_len(reader).ok()?;
    if let Some(geo) = probe_dc42(reader, len) {
        let tags = read_tags(reader, &geo).ok()?;
        return dc42_has_mddf(reader, &geo, &tags).then_some((geo, tags));
    }
    let geo = probe_raw_profile(reader, len)?;
    let tags = read_tags(reader, &geo).ok()?;
    Some((geo, tags))
}

impl LisaFilesystem {
    /// Open a Lisa File System image: DiskCopy 4.2 with tags, or a raw ProFile dump.
    /// `reader` must cover the **whole** file, never an unwrapped data region.
    pub fn open<R: Read + Seek + Send + 'static>(mut reader: R) -> Result<Self, FilesystemError> {
        let (geo, tags) = probe(&mut reader).ok_or_else(|| {
            FilesystemError::Parse(
                "not a Lisa disk: needs a DiskCopy 4.2 image with tags or a raw 532-byte-block ProFile image"
                    .into(),
            )
        })?;
        Self::with_geometry(Box::new(ReadOnly(reader)), geo, tags)
    }

    fn with_geometry(
        reader: Box<dyn LisaRw>,
        geo: Geometry,
        tags: Vec<u8>,
    ) -> Result<Self, FilesystemError> {
        let mut fs = LisaFilesystem {
            reader,
            geo,
            tags,
            volume_name: String::new(),
            fs_version_name: "Lisa FS",
            entries: Vec::new(),
            dirs: BTreeSet::new(),
            free_blocks: 0,
            show_deleted: false,
            vol: None,
            vdirs: Vec::new(),
            writable: false,
            dirty_dc42: false,
        };
        fs.build()?;
        fs.vol = fs.load_vol();
        Ok(fs)
    }

    /// Open a Lisa volume for editing; the same whole-container rules as [`LisaFilesystem::open`].
    pub fn open_editable<R: Read + Write + Seek + Send + 'static>(
        mut reader: R,
    ) -> Result<Self, FilesystemError> {
        let (geo, tags) =
            probe(&mut reader).ok_or_else(|| FilesystemError::Parse("not a Lisa disk".into()))?;
        let mut fs = Self::with_geometry(Box::new(reader), geo, tags)?;
        fs.writable = true;
        Ok(fs)
    }

    /// Which container the volume was found in.
    pub fn container(&self) -> LisaContainer {
        self.geo.container
    }

    fn read_block(&mut self, n: usize, buf: &mut [u8; SECTOR_SIZE]) -> Result<(), FilesystemError> {
        self.reader
            .seek(SeekFrom::Start(self.geo.data_offset(n)))
            .map_err(FilesystemError::Io)?;
        self.reader.read_exact(buf).map_err(FilesystemError::Io)
    }

    fn build(&mut self) -> Result<(), FilesystemError> {
        let ts = self.geo.tag_size;
        // Group blocks by file ID, ordered by file-relative block.
        let mut by_file: BTreeMap<u16, Vec<usize>> = BTreeMap::new();
        let mut free_blocks = 0usize;
        for n in 0..self.geo.numblocks {
            let fid = tag_fileid(&self.tags, ts, n);
            if fid == FID_FREE {
                free_blocks += 1;
            }
            by_file.entry(fid).or_default().push(n);
        }
        let tags = &self.tags;
        for secs in by_file.values_mut() {
            secs.sort_by_key(|&n| tag_relblock(tags, ts, n));
        }
        self.free_blocks = free_blocks;

        // MDDF: volume name + filesystem version.
        if let Some(&n) = by_file.get(&FID_MDDF).and_then(|s| s.first()) {
            let mut s = [0u8; SECTOR_SIZE];
            self.read_block(n, &mut s)?;
            self.fs_version_name = fsversion_name(be16(&s, 0));
            self.volume_name = read_mddf_volume_name(&s);
        }

        let real_files: BTreeSet<u16> = by_file
            .keys()
            .copied()
            .filter(|&f| is_normal_file(f))
            .collect();
        let mut headers: BTreeMap<u16, (String, Option<u64>)> = BTreeMap::new();
        for &fid in &real_files {
            if let Some(&n) = by_file.get(&fid.wrapping_neg()).and_then(|s| s.first()) {
                let mut s = [0u8; SECTOR_SIZE];
                self.read_block(n, &mut s)?;
                if let Some(h) = read_file_header(&s) {
                    headers.insert(fid, h);
                }
            }
        }
        let catalog = if headers.len() < real_files.len() {
            let dir = by_file.get(&FID_DIRECTORY).cloned();
            self.read_catalog_names(dir.as_ref(), &real_files)?
        } else {
            BTreeMap::new()
        };

        // Deleting a file frees its blocks but keeps their tags; the bitmap tells them apart.
        let bitmap = self.allocation_bitmap(by_file.get(&FID_BITMAP))?;
        let mut deleted_blocks = 0usize;

        // Browsable list: user files plus recognised system files.
        let mut taken: BTreeSet<String> = BTreeSet::new();
        for (&fileid, sectors) in &by_file {
            if !should_list(fileid) {
                continue;
            }
            let deleted = is_normal_file(fileid)
                && !headers.contains_key(&fileid)
                && !catalog.contains_key(&fileid)
                && self.all_free(&bitmap, sectors);
            if deleted {
                deleted_blocks += sectors.len();
            }
            let (full, modified_unix) = match headers.get(&fileid) {
                None if deleted => (format!("file-{fileid:04x} [deleted]"), None),
                Some((n, m)) => (n.clone(), *m),
                None => (
                    catalog
                        .get(&fileid)
                        .cloned()
                        .or_else(|| reserved_name(fileid).map(String::from))
                        .unwrap_or_else(|| format!("file-{fileid:04x}")),
                    None,
                ),
            };
            let (dir, mut name) = split_lisa_name(&full);
            if taken.contains(&format!("{dir}/{name}")) || self.dirs_hint(&dir, &name, &headers) {
                name = format!("{name} [{fileid:04x}]");
            }
            taken.insert(format!("{dir}/{name}"));
            let mut d = dir.clone();
            while !d.is_empty() {
                self.dirs.insert(d.clone());
                d = match d.rfind('/') {
                    Some(i) => d[..i].to_string(),
                    None => String::new(),
                };
            }
            // Lisa file data starts at byte 0 of block 0 (a .TEXT file's 1 KB header is there).
            let size = (sectors.len() * SECTOR_SIZE) as u64;
            self.entries.push(LisaEntry {
                fileid,
                dir,
                name,
                sectors: sectors.clone(),
                size,
                modified_unix,
                deleted,
            });
        }
        self.free_blocks += deleted_blocks;
        self.dirs.insert(String::new());
        Ok(())
    }

    /// The allocation bitmap's bytes (bit `p` of the volume, least significant first, set = in use);
    /// empty on floppies, whose 12-byte tags carry no absolute page to look up.
    fn allocation_bitmap(
        &mut self,
        blocks: Option<&Vec<usize>>,
    ) -> Result<Vec<u8>, FilesystemError> {
        let mut out = Vec::new();
        if self.geo.tag_size != PROFILE_TAG {
            return Ok(out);
        }
        let mut s = [0u8; SECTOR_SIZE];
        for &n in blocks.map(|b| b.as_slice()).unwrap_or(&[]) {
            self.read_block(n, &mut s)?;
            out.extend_from_slice(&s);
        }
        Ok(out)
    }

    /// Whether every block's absolute page (tag bytes 8-10) is free in a non-empty bitmap; a page
    /// past the bitmap is a stale tag on a never-used block, so it counts as free too.
    fn all_free(&self, bitmap: &[u8], sectors: &[usize]) -> bool {
        !bitmap.is_empty()
            && sectors.iter().all(|&n| {
                let t = n * PROFILE_TAG + 8;
                let page = (self.tags[t] as usize) << 16
                    | (self.tags[t + 1] as usize) << 8
                    | self.tags[t + 2] as usize;
                page / 8 >= bitmap.len() || bitmap[page / 8] & (1 << (page % 8)) == 0
            })
    }

    /// A file whose leaf name is also some other file's folder (`a` and `a/b`) gets a suffix.
    fn dirs_hint(
        &self,
        dir: &str,
        name: &str,
        headers: &BTreeMap<u16, (String, Option<u64>)>,
    ) -> bool {
        let as_dir = if dir.is_empty() {
            format!("{name}/")
        } else {
            format!("{dir}/{name}/")
        };
        headers.values().any(|(n, _)| n.starts_with(&as_dir))
    }

    /// Parse the flat catalog into a file-ID → name map (54-byte entries).
    fn read_catalog_names(
        &mut self,
        dir_sectors: Option<&Vec<usize>>,
        real_files: &BTreeSet<u16>,
    ) -> Result<BTreeMap<u16, String>, FilesystemError> {
        let mut names = BTreeMap::new();
        let dir_sectors = match dir_sectors {
            Some(s) if !s.is_empty() => s,
            _ => return Ok(names),
        };
        let mut cat = Vec::with_capacity(dir_sectors.len() * SECTOR_SIZE);
        let mut s = [0u8; SECTOR_SIZE];
        for &n in dir_sectors {
            self.read_block(n, &mut s)?;
            cat.extend_from_slice(&s);
        }
        let mut o = 0usize;
        while o + CATALOG_ENTRY <= cat.len() {
            let len = cat[o] as usize;
            let name_ok = (1..=31).contains(&len)
                && cat[o + 1..o + 1 + len]
                    .iter()
                    .all(|&c| (32..127).contains(&c));
            if name_ok {
                let fileid = be16(&cat, o + CATALOG_FILEID_OFF);
                if real_files.contains(&fileid) {
                    let name: String = cat[o + 1..o + 1 + len].iter().map(|&c| c as char).collect();
                    names.entry(fileid).or_insert(name);
                    o += CATALOG_ENTRY;
                    continue;
                }
            }
            o += 2;
        }
        Ok(names)
    }

    /// Stream a file's blocks in order.
    fn copy_entry(
        &mut self,
        idx: usize,
        max_bytes: u64,
        out: &mut dyn Write,
    ) -> Result<u64, FilesystemError> {
        let sectors = self.entries[idx].sectors.clone();
        let mut written = 0u64;
        let mut s = [0u8; SECTOR_SIZE];
        for &sec in &sectors {
            if written >= max_bytes {
                break;
            }
            self.read_block(sec, &mut s)?;
            let take = (SECTOR_SIZE as u64).min(max_bytes - written) as usize;
            out.write_all(&s[..take]).map_err(FilesystemError::Io)?;
            written += take as u64;
        }
        Ok(written)
    }

    fn file_index(&self, entry: &FileEntry) -> Result<usize, FilesystemError> {
        if entry.location >= DIR_LOCATION_BASE || entry.location as usize >= self.entries.len() {
            return Err(FilesystemError::NotFound(format!(
                "{} is not a file",
                entry.path
            )));
        }
        Ok(entry.location as usize)
    }
}

impl LisaFilesystem {
    /// Construct from a de-containerized `(data, tags)` pair: `data` is `numblocks * 512`
    /// bytes and `tags` `numblocks * 12` (floppy) or `numblocks * 20` (ProFile).
    pub fn from_parts(data: Vec<u8>, tags: Vec<u8>) -> Result<Self, FilesystemError> {
        if data.is_empty() || !data.len().is_multiple_of(SECTOR_SIZE) {
            return Err(FilesystemError::Parse(format!(
                "unexpected data length {}",
                data.len()
            )));
        }
        let numblocks = data.len() / SECTOR_SIZE;
        let tag_size = tags.len() / numblocks;
        if !matches!(tag_size, FLOPPY_TAG | PROFILE_TAG) || tags.len() != numblocks * tag_size {
            return Err(FilesystemError::Parse(format!(
                "tag length {} is not {numblocks} blocks of 12 or 20 bytes",
                tags.len()
            )));
        }
        let geo = Geometry {
            container: LisaContainer::Parts,
            numblocks,
            data_base: 0,
            data_stride: SECTOR_SIZE as u64,
            tag_size,
        };
        Self::with_geometry(Box::new(Cursor::new(data)), geo, tags)
    }
}

/// Split a Lisa name at its last `/` into (folder, leaf); empty parts collapse.
fn split_lisa_name(full: &str) -> (String, String) {
    let parts: Vec<&str> = full.split('/').filter(|p| !p.is_empty()).collect();
    match parts.split_last() {
        Some((leaf, dirs)) if !dirs.is_empty() => (dirs.join("/"), leaf.to_string()),
        Some((leaf, _)) => (String::new(), leaf.to_string()),
        None => (String::new(), full.replace('/', "_")),
    }
}

/// Name and modification time from a file's header ("s-file") block, if it holds a sane name.
fn read_file_header(s: &[u8]) -> Option<(String, Option<u64>)> {
    let len = s[0] as usize;
    if !(1..=63).contains(&len) || !s[1..1 + len].iter().all(|&c| (32..127).contains(&c)) {
        return None;
    }
    let name: String = s[1..1 + len].iter().map(|&c| c as char).collect();
    let raw = be32(s, HDR_MODIFIED) as u64;
    let modified = raw.checked_sub(LISA_EPOCH_TO_UNIX).filter(|_| raw != 0);
    Some((name, modified))
}

/// Read the MDDF volume name (fixed field at 0x0d..0x20), trimming at the first
/// non-printable byte and dropping trailing spaces.
fn read_mddf_volume_name(mddf: &[u8]) -> String {
    let field = &mddf[0x0d..0x20];
    let end = field
        .iter()
        .position(|&c| !(32..127).contains(&c))
        .unwrap_or(field.len());
    String::from_utf8_lossy(&field[..end])
        .trim_end()
        .to_string()
}

/// Whether a file ID appears in the listing: user and recognised system files, not
/// free / erased blocks or the high-ID scaffolding (except boot / OS loader).
fn should_list(fileid: u16) -> bool {
    if fileid == FID_FREE || fileid == FID_ERASED {
        return false;
    }
    if fileid > FID_MAXTAG {
        return matches!(fileid, FID_BOOT | FID_OSLOADER);
    }
    true
}

/// Detect an Apple Lisa File System image: a DiskCopy 4.2 file with 12- or 20-byte tags,
/// or a raw 532-byte-block ProFile dump, holding an MDDF with a known version.
pub fn looks_like_lisa<R: Read + Seek>(reader: &mut R) -> bool {
    let len = match stream_len(reader) {
        Ok(l) => l,
        Err(_) => return false,
    };
    if let Some(geo) = probe_dc42(reader, len) {
        return match read_tags(reader, &geo) {
            Ok(tags) => dc42_has_mddf(reader, &geo, &tags),
            Err(_) => false,
        };
    }
    // Raw dumps stop at the MDDF rather than loading every tag.
    probe_raw_profile(reader, len).is_some()
}

/// Whether a stream is a raw ProFile dump (532-byte blocks) of a Lisa volume.
pub fn looks_like_raw_profile<R: Read + Seek>(reader: &mut R) -> bool {
    match stream_len(reader) {
        Ok(len) => probe_raw_profile(reader, len).is_some(),
        Err(_) => false,
    }
}

impl Filesystem for LisaFilesystem {
    fn root(&mut self) -> Result<FileEntry, FilesystemError> {
        Ok(FileEntry::new_directory(
            "/".into(),
            "/".into(),
            DIR_LOCATION_BASE,
        ))
    }

    fn list_directory(&mut self, entry: &FileEntry) -> Result<Vec<FileEntry>, FilesystemError> {
        if self.vol.is_some() {
            return self.vol_list(entry);
        }
        let dir = entry.path.trim_matches('/').to_string();
        if !self.dirs.contains(&dir) {
            return Ok(Vec::new());
        }
        let mut out = Vec::new();
        for (di, d) in self.dirs.iter().enumerate() {
            let parent = match d.rfind('/') {
                Some(i) => &d[..i],
                None => "",
            };
            if !d.is_empty() && parent == dir {
                let leaf = d.rsplit('/').next().unwrap_or(d).to_string();
                out.push(FileEntry::new_directory(
                    leaf,
                    format!("/{d}"),
                    DIR_LOCATION_BASE + di as u64,
                ));
            }
        }
        for (idx, e) in self.entries.iter().enumerate() {
            if e.dir != dir || (e.deleted && !self.show_deleted) {
                continue;
            }
            let path = if dir.is_empty() {
                format!("/{}", e.name)
            } else {
                format!("/{dir}/{}", e.name)
            };
            let mut fe = FileEntry::new_file(e.name.clone(), path, e.size, idx as u64);
            if !is_normal_file(e.fileid) {
                fe.special_type = Some("system".into());
            }
            if e.deleted {
                fe.native_attrs = Some("deleted: blocks free in the allocation bitmap".into());
            }
            if let Some(t) = e.modified_unix {
                fe.modified_unix = Some(t);
                fe.modified = Some(disk_core::unix_common::inode::format_unix_timestamp(
                    t as i64,
                ));
            }
            out.push(fe);
        }
        Ok(out)
    }

    fn read_file(
        &mut self,
        entry: &FileEntry,
        max_bytes: usize,
    ) -> Result<Vec<u8>, FilesystemError> {
        if self.vol.is_some() && entry.location >= VOL_FILE_BASE {
            let mut out = Vec::new();
            self.vol_copy(entry, max_bytes as u64, &mut out)?;
            return Ok(out);
        }
        let idx = self.file_index(entry)?;
        let cap = (self.entries[idx].size as usize).min(max_bytes);
        let mut out = Vec::with_capacity(cap);
        self.copy_entry(idx, max_bytes as u64, &mut out)?;
        Ok(out)
    }

    fn write_file_to(
        &mut self,
        entry: &FileEntry,
        writer: &mut dyn Write,
    ) -> Result<u64, FilesystemError> {
        if self.vol.is_some() && entry.location >= VOL_FILE_BASE {
            return self.vol_copy(entry, u64::MAX, writer);
        }
        let idx = self.file_index(entry)?;
        self.copy_entry(idx, u64::MAX, writer)
    }

    fn fs_type(&self) -> &str {
        self.fs_version_name
    }

    fn set_show_deleted(&mut self, on: bool) -> bool {
        self.show_deleted = on;
        true
    }

    fn volume_label(&self) -> Option<&str> {
        if self.volume_name.is_empty() {
            None
        } else {
            Some(&self.volume_name)
        }
    }

    fn total_size(&self) -> u64 {
        (self.geo.numblocks * SECTOR_SIZE) as u64
    }

    fn used_size(&self) -> u64 {
        if let Some(v) = &self.vol {
            let pages = v.i32(vol::m::LASTFSPAGE) as u64 + 1;
            return pages.saturating_sub(v.i32(vol::m::FREECOUNT).max(0) as u64)
                * SECTOR_SIZE as u64;
        }
        ((self.geo.numblocks - self.free_blocks) * SECTOR_SIZE) as u64
    }
}

impl LisaFilesystem {
    /// The location of a structural folder, handing out a new one the first time it is seen.
    fn vdir_location(&mut self, real: u16, prefix: &str) -> u64 {
        let i = match self
            .vdirs
            .iter()
            .position(|(r, p)| *r == real && p == prefix)
        {
            Some(i) => i,
            None => {
                self.vdirs.push((real, prefix.to_string()));
                self.vdirs.len() - 1
            }
        };
        DIR_LOCATION_BASE + i as u64
    }

    fn vdir_of(&self, entry: &FileEntry) -> Result<(u16, String), FilesystemError> {
        if entry.location == DIR_LOCATION_BASE && self.vdirs.is_empty() {
            return Ok((0, String::new()));
        }
        entry
            .location
            .checked_sub(DIR_LOCATION_BASE)
            .and_then(|i| self.vdirs.get(i as usize))
            .cloned()
            .ok_or_else(|| FilesystemError::NotFound(entry.path.clone()))
    }

    /// A folder's children in structural mode: real folders, `/`-prefix folders and files.
    fn vol_list(&mut self, entry: &FileEntry) -> Result<Vec<FileEntry>, FilesystemError> {
        if self.vdirs.is_empty() {
            self.vdirs.push((0, String::new()));
        }
        let (real, prefix) = self.vdir_of(entry)?;
        let base = entry.path.trim_end_matches('/').to_string();
        let vol = self.vol.as_ref().expect("structural mode");
        let mut dirs: Vec<(u16, String, String)> = Vec::new();
        if prefix.is_empty() {
            for d in &vol.dirs {
                if d.parent == real && d.id != real {
                    dirs.push((d.id, String::new(), d.name.clone()));
                }
            }
        }
        let mut files = Vec::new();
        for f in &vol.files {
            if f.parent != real || !f.name.starts_with(prefix.as_str()) {
                continue;
            }
            let rest = &f.name[prefix.len()..];
            match rest.find('/') {
                Some(i) if i > 0 => {
                    let leaf = rest[..i].to_string();
                    let p = format!("{prefix}{leaf}/");
                    if !dirs.iter().any(|(r, q, _)| *r == real && *q == p) {
                        dirs.push((real, p, leaf));
                    }
                }
                _ if !rest.is_empty() => files.push(f.clone()),
                _ => {}
            }
        }
        let mut out = Vec::new();
        for (r, p, name) in dirs {
            let loc = self.vdir_location(r, &p);
            out.push(FileEntry::new_directory(
                name.clone(),
                format!("{base}/{name}"),
                loc,
            ));
        }
        for f in files {
            let leaf = f.name[prefix.len()..].to_string();
            let mut fe = FileEntry::new_file(
                leaf.clone(),
                format!("{base}/{leaf}"),
                f.size,
                VOL_FILE_BASE + f.sfile as u64,
            );
            if let Some(t) = (f.dtm as u64)
                .checked_sub(LISA_EPOCH_TO_UNIX)
                .filter(|_| f.dtm != 0)
            {
                fe.modified_unix = Some(t);
                fe.modified = Some(disk_core::unix_common::inode::format_unix_timestamp(
                    t as i64,
                ));
            }
            out.push(fe);
        }
        if self.show_deleted && real == 0 && prefix.is_empty() {
            for (idx, e) in self.entries.iter().enumerate() {
                if e.deleted {
                    let mut fe = FileEntry::new_file(
                        e.name.clone(),
                        format!("{base}/{}", e.name),
                        e.size,
                        idx as u64,
                    );
                    fe.native_attrs = Some("deleted: blocks free in the allocation bitmap".into());
                    out.push(fe);
                }
            }
        }
        Ok(out)
    }

    /// Stream a file through its s-list entry and file map, up to its LEOF.
    fn vol_copy(
        &mut self,
        entry: &FileEntry,
        max: u64,
        out: &mut dyn Write,
    ) -> Result<u64, FilesystemError> {
        let sfile = (entry.location - VOL_FILE_BASE) as u16;
        let e = self.sentry(sfile)?;
        if e.hint <= 0 {
            return Err(FilesystemError::NotFound(entry.path.clone()));
        }
        let pages = self.file_pages(&e)?;
        let want = (e.size.max(0) as u64).min(max);
        let mut done = 0u64;
        for p in pages {
            if done >= want {
                break;
            }
            let (d, _) = self.read_page(p)?;
            let take = (SECTOR_SIZE as u64).min(want - done) as usize;
            out.write_all(&d[..take]).map_err(FilesystemError::Io)?;
            done += take as u64;
        }
        Ok(done)
    }
}

mod vol;
mod write;

#[cfg(test)]
#[path = "lisa/tests_write.rs"]
mod tests_write;

#[cfg(test)]
mod tests {
    use super::*;
    use std::io::Cursor;

    const TAG_SIZE: usize = FLOPPY_TAG;

    /// Build a synthetic DiskCopy 4.2 Lisa image from a per-sector
    /// `(fileid, relblock, data)` layout. `data` is copied into the sector at
    /// offset 0.
    fn build_image(sectors: &[(u16, u16, Vec<u8>)]) -> Vec<u8> {
        let numblocks = sectors.len();
        let data_size = numblocks * SECTOR_SIZE;
        let tag_size = numblocks * TAG_SIZE;

        let mut header = vec![0u8; 84];
        let name = b"-lisa test-";
        header[0] = name.len() as u8;
        header[1..1 + name.len()].copy_from_slice(name);
        header[64..68].copy_from_slice(&(data_size as u32).to_be_bytes());
        header[68..72].copy_from_slice(&(tag_size as u32).to_be_bytes());
        header[80] = 0; // 400K GCR
        header[81] = 0x02;
        header[82..84].copy_from_slice(&0x0100u16.to_be_bytes());

        let mut data = vec![0u8; data_size];
        let mut tags = vec![0u8; tag_size];
        for (i, (fileid, relblock, bytes)) in sectors.iter().enumerate() {
            let off = i * SECTOR_SIZE;
            let n = bytes.len().min(SECTOR_SIZE);
            data[off..off + n].copy_from_slice(&bytes[..n]);
            tags[i * TAG_SIZE + 4..i * TAG_SIZE + 6].copy_from_slice(&fileid.to_be_bytes());
            tags[i * TAG_SIZE + 6..i * TAG_SIZE + 8].copy_from_slice(&relblock.to_be_bytes());
        }

        let mut out = header;
        out.extend_from_slice(&data);
        out.extend_from_slice(&tags);
        out
    }

    /// An MDDF sector: fsversion at 0, volume name at 0x0d.
    fn mddf_sector(fsversion: u16, volume: &str) -> Vec<u8> {
        let mut s = vec![0u8; SECTOR_SIZE];
        s[0..2].copy_from_slice(&fsversion.to_be_bytes());
        let v = volume.as_bytes();
        let n = v.len().min(0x20 - 0x0d);
        s[0x0d..0x0d + n].copy_from_slice(&v[..n]);
        s
    }

    /// A catalog sector containing one entry (Pascal name at 0, file ID at 36).
    fn catalog_sector(name: &str, fileid: u16) -> Vec<u8> {
        let mut s = vec![0u8; SECTOR_SIZE];
        let nm = name.as_bytes();
        s[0] = nm.len() as u8;
        s[1..1 + nm.len()].copy_from_slice(nm);
        s[CATALOG_FILEID_OFF..CATALOG_FILEID_OFF + 2].copy_from_slice(&fileid.to_be_bytes());
        s
    }

    fn sample_image() -> Vec<u8> {
        build_image(&[
            (FID_BOOT, 0, b"BOOTBLOCK".to_vec()),                // 0
            (FID_MDDF, 0, mddf_sector(0x0f, "TESTVOL")),         // 1
            (FID_DIRECTORY, 0, catalog_sector("HELLO", 0x0005)), // 2
            (0x0005, 0, b"Hello, Lisa!".to_vec()),               // 3
            (0x0005, 1, b"SECOND-BLOCK".to_vec()),               // 4
            (FID_FREE, 0, vec![]),                               // 5
        ])
    }

    #[test]
    fn detects_lisa_image() {
        let img = sample_image();
        assert!(looks_like_lisa(&mut Cursor::new(&img)));
    }

    #[test]
    fn rejects_non_lisa_dc42() {
        // Same geometry but tags all zero (no MDDF) → not Lisa.
        let img = build_image(&[
            (FID_FREE, 0, vec![]),
            (FID_FREE, 0, vec![]),
            (FID_FREE, 0, vec![]),
        ]);
        assert!(!looks_like_lisa(&mut Cursor::new(&img)));
    }

    #[test]
    fn reads_volume_and_version() {
        let mut fs = LisaFilesystem::open(Cursor::new(sample_image())).expect("open");
        assert_eq!(fs.volume_label(), Some("TESTVOL"));
        assert_eq!(fs.fs_type(), "Lisa FS (flat hash)");
        assert_eq!(fs.total_size(), 6 * SECTOR_SIZE as u64);
        assert_eq!(fs.used_size(), 5 * SECTOR_SIZE as u64); // one free block
                                                            // root lists correctly
        let root = fs.root().unwrap();
        assert_eq!(root.path, "/");
    }

    #[test]
    fn lists_named_file_and_system_files() {
        let mut fs = LisaFilesystem::open(Cursor::new(sample_image())).expect("open");
        let root = fs.root().unwrap();
        let entries = fs.list_directory(&root).unwrap();
        let names: Vec<&str> = entries.iter().map(|e| e.name.as_str()).collect();
        assert!(names.contains(&"HELLO"), "catalog name resolved: {names:?}");
        assert!(names.contains(&"bootsect-aaaa"));
        assert!(names.contains(&"MDDF-0001"));
        assert!(names.contains(&"directory-0004"));
        // free block is not listed
        assert!(!names.iter().any(|n| n.starts_with("freeblocks")));
    }

    #[test]
    fn reconstructs_file_from_byte_zero() {
        let mut fs = LisaFilesystem::open(Cursor::new(sample_image())).expect("open");
        let root = fs.root().unwrap();
        let entries = fs.list_directory(&root).unwrap();
        let hello = entries.iter().find(|e| e.name == "HELLO").unwrap();
        // Two whole blocks: no version of the Lisa FS keeps a label in the file data.
        assert_eq!(hello.size, (2 * SECTOR_SIZE) as u64);
        let data = fs.read_file(hello, usize::MAX).unwrap();
        assert!(data.starts_with(b"Hello, Lisa!"));
        assert!(
            data.windows(12).any(|w| w == b"SECOND-BLOCK"),
            "second block present"
        );
        // write_file_to matches read_file
        let mut buf = Vec::new();
        let n = fs.write_file_to(hello, &mut buf).unwrap();
        assert_eq!(n as usize, buf.len());
        assert_eq!(buf, data);
    }

    #[test]
    fn system_file_keeps_full_first_sector() {
        let mut fs = LisaFilesystem::open(Cursor::new(sample_image())).expect("open");
        let root = fs.root().unwrap();
        let entries = fs.list_directory(&root).unwrap();
        let boot = entries.iter().find(|e| e.name == "bootsect-aaaa").unwrap();
        let data = fs.read_file(boot, usize::MAX).unwrap();
        assert!(
            data.starts_with(b"BOOTBLOCK"),
            "no label strip on system file"
        );
        assert_eq!(data.len(), SECTOR_SIZE);
    }

    #[test]
    fn btree_volume_falls_back_to_fileid_names() {
        // fsversion 0x11, no catalog and no header block: file-XXXX names, no label strip.
        let img = build_image(&[
            (FID_MDDF, 0, mddf_sector(0x11, "Lisa Guide")),
            (0x0007, 0, b"payload".to_vec()),
        ]);
        let mut fs = LisaFilesystem::open(Cursor::new(img)).expect("open");
        assert_eq!(fs.fs_type(), "Lisa FS (B-tree)");
        let root = fs.root().unwrap();
        let entries = fs.list_directory(&root).unwrap();
        let f = entries.iter().find(|e| e.name == "file-0007").unwrap();
        assert_eq!(f.size, SECTOR_SIZE as u64);
        let data = fs.read_file(f, usize::MAX).unwrap();
        assert!(data.starts_with(b"payload"));
    }

    /// A file header block: Pascal name at 0, modification date at 0x36.
    fn header_sector(name: &str, modified_lisa: u32) -> Vec<u8> {
        let mut s = vec![0u8; SECTOR_SIZE];
        s[0] = name.len() as u8;
        s[1..1 + name.len()].copy_from_slice(name.as_bytes());
        s[HDR_MODIFIED..HDR_MODIFIED + 4].copy_from_slice(&modified_lisa.to_be_bytes());
        s
    }

    fn btree_sample() -> Vec<(u16, u16, Vec<u8>)> {
        vec![
            (FID_BOOT, 0, b"BOOT".to_vec()),
            (FID_MDDF, 0, mddf_sector(0x11, "AOS 3.0")),
            (
                0x0005u16.wrapping_neg(),
                0,
                header_sector("system.os", 2_646_833_130),
            ),
            (0x0005, 1, b"OS-TWO".to_vec()),
            (0x0005, 0, b"OS-ONE".to_vec()),
            (
                0x0006u16.wrapping_neg(),
                0,
                header_sector("tmp/DoUpdate.text", 0),
            ),
            (0x0006, 0, b"UPDATE".to_vec()),
            (FID_FREE, 0, vec![]),
        ]
    }

    #[test]
    fn btree_names_come_from_header_blocks_and_slashes_make_folders() {
        let mut fs = LisaFilesystem::open(Cursor::new(build_image(&btree_sample()))).expect("open");
        let root = fs.root().unwrap();
        let entries = fs.list_directory(&root).unwrap();
        let os = entries
            .iter()
            .find(|e| e.name == "system.os")
            .expect("named from header");
        assert_eq!(os.path, "/system.os");
        assert_eq!(os.modified_unix, Some(2_646_833_130 - LISA_EPOCH_TO_UNIX));
        let data = fs.read_file(os, usize::MAX).unwrap();
        assert!(
            data.starts_with(b"OS-ONE"),
            "blocks ordered by relative block, no label strip"
        );
        assert_eq!(&data[SECTOR_SIZE..SECTOR_SIZE + 6], b"OS-TWO");
        let tmp = entries
            .iter()
            .find(|e| e.name == "tmp")
            .expect("folder from a / name");
        assert!(tmp.is_directory());
        let inner = fs.list_directory(tmp).unwrap();
        assert_eq!(inner.len(), 1);
        assert_eq!(inner[0].path, "/tmp/DoUpdate.text");
        assert_eq!(inner[0].modified_unix, None, "zero date stays unset");
        assert!(fs.read_file(&inner[0], 6).unwrap() == b"UPDATE");
        // Header blocks are scaffolding, never listed.
        assert!(!entries.iter().any(|e| e.name.starts_with("file-")));
    }

    /// The same layout as a raw ProFile dump: 532-byte blocks with 20-byte tags.
    fn raw_profile(sectors: &[(u16, u16, Vec<u8>)], tag_first: bool) -> Vec<u8> {
        let mut out = Vec::new();
        let n = sectors.len().max(64);
        for i in 0..n {
            let (fid, rel, bytes) = sectors.get(i).cloned().unwrap_or((FID_FREE, 0, vec![]));
            let mut tag = [0u8; PROFILE_TAG];
            tag[4..6].copy_from_slice(&fid.to_be_bytes());
            tag[12..14].copy_from_slice(&rel.to_be_bytes());
            let mut data = vec![0u8; SECTOR_SIZE];
            data[..bytes.len()].copy_from_slice(&bytes);
            if tag_first {
                out.extend_from_slice(&tag);
                out.extend_from_slice(&data);
            } else {
                out.extend_from_slice(&data);
                out.extend_from_slice(&tag);
            }
        }
        out
    }

    #[test]
    fn raw_profile_dumps_open_in_both_block_orders() {
        for (tag_first, container) in [
            (true, LisaContainer::ProfileTagFirst),
            (false, LisaContainer::ProfileDataFirst),
        ] {
            let img = raw_profile(&btree_sample(), tag_first);
            assert!(looks_like_lisa(&mut Cursor::new(&img)));
            assert!(looks_like_raw_profile(&mut Cursor::new(&img)));
            let mut fs = LisaFilesystem::open(Cursor::new(img)).expect("open");
            assert_eq!(fs.container(), container);
            assert_eq!(fs.volume_label(), Some("AOS 3.0"));
            let root = fs.root().unwrap();
            let entries = fs.list_directory(&root).unwrap();
            let os = entries.iter().find(|e| e.name == "system.os").unwrap();
            let mut buf = Vec::new();
            fs.write_file_to(os, &mut buf).unwrap();
            assert!(buf.starts_with(b"OS-ONE"));
        }
    }

    #[test]
    fn raw_profile_without_mddf_is_not_lisa() {
        let img = raw_profile(&[(FID_BOOT, 0, b"XENIX".to_vec())], true);
        assert!(!looks_like_lisa(&mut Cursor::new(&img)));
    }

    #[test]
    fn dc42_with_profile_tags_opens() {
        // LisaEm's ProFile files: a DiskCopy 4.2 header with 20-byte tags.
        let sectors = btree_sample();
        let n = sectors.len();
        let mut header = vec![0u8; 84];
        header[0] = 1;
        header[1] = b'P';
        header[64..68].copy_from_slice(&((n * SECTOR_SIZE) as u32).to_be_bytes());
        header[68..72].copy_from_slice(&((n * PROFILE_TAG) as u32).to_be_bytes());
        header[82..84].copy_from_slice(&0x0100u16.to_be_bytes());
        let mut data = vec![0u8; n * SECTOR_SIZE];
        let mut tags = vec![0u8; n * PROFILE_TAG];
        for (i, (fid, rel, bytes)) in sectors.iter().enumerate() {
            data[i * SECTOR_SIZE..i * SECTOR_SIZE + bytes.len()].copy_from_slice(bytes);
            tags[i * PROFILE_TAG + 4..i * PROFILE_TAG + 6].copy_from_slice(&fid.to_be_bytes());
            tags[i * PROFILE_TAG + 12..i * PROFILE_TAG + 14].copy_from_slice(&rel.to_be_bytes());
        }
        let mut img = header;
        img.extend_from_slice(&data);
        img.extend_from_slice(&tags);
        let mut fs = LisaFilesystem::open(Cursor::new(img)).expect("open");
        assert_eq!(fs.container(), LisaContainer::Dc42);
        let root = fs.root().unwrap();
        assert!(fs
            .list_directory(&root)
            .unwrap()
            .iter()
            .any(|e| e.name == "system.os"));
        let mut parts = LisaFilesystem::from_parts(data, tags).expect("from_parts");
        let root = parts.root().unwrap();
        assert!(parts
            .list_directory(&root)
            .unwrap()
            .iter()
            .any(|e| e.name == "system.os"));
    }

    #[test]
    fn profile_files_freed_in_the_bitmap_are_deleted_and_hidden() {
        // Bitmap (file 2) marks page 0 in use, page 1 free. File 5 (named) sits on page 0;
        // file 6 (no header, no catalog) on page 1: deleted. File 7's page is past the bitmap.
        let mut bitmap = vec![0u8; SECTOR_SIZE];
        bitmap[0] = 0b0000_0001;
        let sectors = [
            (FID_MDDF, 0u16, mddf_sector(0x11, "VOL"), 0x00FF_0000u32),
            (FID_BITMAP, 0, bitmap, 0x00FF_0001),
            (
                0x0005u16.wrapping_neg(),
                0,
                header_sector("kept.text", 0),
                0x00FF_0002,
            ),
            (0x0005, 0, b"KEPT".to_vec(), 0),
            (0x0006, 0, b"GONE".to_vec(), 1),
            (0x0007, 0, b"JUNK".to_vec(), 0x0000_4000),
        ];
        let mut img = Vec::new();
        for i in 0..64 {
            let (fid, rel, data, abs) = sectors.get(i).cloned().unwrap_or((FID_FREE, 0, vec![], 0));
            let mut tag = [0u8; PROFILE_TAG];
            tag[4..6].copy_from_slice(&fid.to_be_bytes());
            tag[8..11].copy_from_slice(&abs.to_be_bytes()[1..]);
            tag[12..14].copy_from_slice(&rel.to_be_bytes());
            let mut block = vec![0u8; SECTOR_SIZE];
            block[..data.len()].copy_from_slice(&data);
            img.extend_from_slice(&tag);
            img.extend_from_slice(&block);
        }
        let mut fs = LisaFilesystem::open(Cursor::new(img)).expect("open");
        let root = fs.root().unwrap();
        let names: Vec<String> = fs
            .list_directory(&root)
            .unwrap()
            .into_iter()
            .map(|e| e.name)
            .collect();
        assert!(names.contains(&"kept.text".to_string()));
        assert!(!names.iter().any(|n| n.starts_with("file-")), "{names:?}");
        assert!(fs.set_show_deleted(true));
        let all = fs.list_directory(&root).unwrap();
        let gone = all
            .iter()
            .find(|e| e.name == "file-0006 [deleted]")
            .expect("shown on request");
        assert_eq!(fs.read_file(gone, 4).unwrap(), b"GONE");
        assert!(all.iter().any(|e| e.name == "file-0007 [deleted]"));
    }
}
