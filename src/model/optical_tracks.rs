//! The data tracks of a disc past the first, and BFS volumes, as browser choices.
//!
//! A BeOS install CD carries an ISO 9660 / HFS track 1, then its x86 and PowerPC BFS volumes as
//! tracks 2 and 3. `opticaldiscs` finds them (`DiscImageInfo::track_filesystems`) and reads any
//! track through a cooked-sector reader; ISO 9660 and HFS tracks then browse through its own
//! filesystems, and BFS through `fs_unix::bfs` over [`SectorStream`].
//!
//! A disc's choices, in picker order: the primary filesystem, the hybrid sides of track 1, the
//! later data tracks, then the boot areas.

use std::io::{self, Read, Seek, SeekFrom};

use opticaldiscs::detect::DiscImageInfo;
use opticaldiscs::formats::FilesystemType;
use opticaldiscs::sector_reader::SectorReader;

use disk_core::filesystem::Filesystem;

/// What picker choice `selected` of a disc is.
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub enum OpticalChoice {
    Primary,
    /// `hybrid_filesystems[i]`.
    Hybrid(usize),
    /// `track_filesystems[i]`.
    Track(usize),
    /// The boot areas, after everything else.
    BootArea(usize),
}

/// Picker choice `selected` of `info`, with `areas` boot areas after its filesystems.
pub fn choice(info: &DiscImageInfo, areas: usize, selected: usize) -> Option<OpticalChoice> {
    let (h, t) = (info.hybrid_filesystems.len(), info.track_filesystems.len());
    match selected {
        0 => Some(OpticalChoice::Primary),
        i if i <= h => Some(OpticalChoice::Hybrid(i - 1)),
        i if i <= h + t => Some(OpticalChoice::Track(i - 1 - h)),
        i if i <= h + t + areas => Some(OpticalChoice::BootArea(i - 1 - h - t)),
        _ => None,
    }
}

/// The filesystem type of a choice; a boot area has none.
pub fn choice_fs(info: &DiscImageInfo, c: OpticalChoice) -> Option<FilesystemType> {
    match c {
        OpticalChoice::Primary => Some(info.filesystem),
        OpticalChoice::Hybrid(i) => info.hybrid_filesystems.get(i).map(|h| h.filesystem),
        OpticalChoice::Track(i) => info.track_filesystems.get(i).map(|t| t.filesystem),
        OpticalChoice::BootArea(_) => None,
    }
}

/// The track number a choice reads from: a later track, or the first data track for a BFS
/// primary.
pub fn choice_track(info: &DiscImageInfo, c: OpticalChoice) -> Option<u32> {
    match c {
        OpticalChoice::Track(i) => info.track_filesystems.get(i).map(|t| t.track),
        OpticalChoice::Primary => info.tracks.iter().find(|t| t.is_data()).map(|t| t.number),
        _ => None,
    }
}

/// A track's cooked bytes as a seekable stream, a sector at a time.
pub struct SectorStream {
    reader: Box<dyn SectorReader>,
    len: u64,
    pos: u64,
    cached: Option<(u64, Vec<u8>)>,
}

impl SectorStream {
    pub fn new(reader: Box<dyn SectorReader>, len: u64) -> Self {
        Self {
            reader,
            len,
            pos: 0,
            cached: None,
        }
    }
}

impl Read for SectorStream {
    fn read(&mut self, buf: &mut [u8]) -> io::Result<usize> {
        if self.pos >= self.len || buf.is_empty() {
            return Ok(0);
        }
        let (lba, within) = (self.pos / 2048, (self.pos % 2048) as usize);
        if self.cached.as_ref().map(|c| c.0) != Some(lba) {
            let data = self
                .reader
                .read_sector(lba)
                .map_err(|e| io::Error::new(io::ErrorKind::Other, e.to_string()))?;
            self.cached = Some((lba, data));
        }
        let data = &self.cached.as_ref().expect("just read").1;
        let n = buf
            .len()
            .min(data.len().saturating_sub(within))
            .min((self.len - self.pos) as usize);
        buf[..n].copy_from_slice(&data[within..within + n]);
        self.pos += n as u64;
        Ok(n)
    }
}

impl Seek for SectorStream {
    fn seek(&mut self, to: SeekFrom) -> io::Result<u64> {
        let target = match to {
            SeekFrom::Start(n) => n as i128,
            SeekFrom::End(d) => self.len as i128 + d as i128,
            SeekFrom::Current(d) => self.pos as i128 + d as i128,
        };
        if target < 0 {
            return Err(io::Error::new(
                io::ErrorKind::InvalidInput,
                "seek before the track",
            ));
        }
        self.pos = target as u64;
        Ok(self.pos)
    }
}

/// The BFS volume on track `track` of `info`, read-only.
pub fn open_bfs_track(
    info: &DiscImageInfo,
    track: u32,
    bytes: u64,
) -> anyhow::Result<Box<dyn Filesystem>> {
    let reader = info
        .open_track_reader(track)
        .map_err(|e| anyhow::anyhow!("open track {track}: {e}"))?;
    let fs = fs_unix::bfs::BfsFilesystem::open(SectorStream::new(reader, bytes), 0)
        .map_err(|e| anyhow::anyhow!("track {track}: {e}"))?;
    Ok(Box::new(fs))
}

/// A track's length in bytes: its probed size, or its listing's.
pub fn track_bytes(info: &DiscImageInfo, track: u32) -> u64 {
    info.track_filesystems
        .iter()
        .find(|t| t.track == track)
        .map(|t| t.bytes)
        .filter(|&b| b > 0)
        .or_else(|| {
            info.tracks
                .iter()
                .find(|t| t.number == track)
                .map(|t| t.length_sectors * 2048)
                .filter(|&b| b > 0)
        })
        .unwrap_or(u64::MAX / 4)
}

/// One of rusty-backup's filesystems (a BFS track) behind `opticaldiscs`' browse trait, for the
/// paths that list and extract through it (`rb-cli optical browse` / `extract`).
pub struct RbAsOptical {
    fs: Box<dyn Filesystem>,
    by_path: std::collections::HashMap<String, disk_core::entry::FileEntry>,
    label: Option<String>,
    /// The last file read whole, so ranged reads of one file do not reread it each time.
    cached: Option<(String, Vec<u8>)>,
}

impl RbAsOptical {
    pub fn new(fs: Box<dyn Filesystem>) -> Self {
        let label = fs.volume_label().map(str::to_string);
        Self {
            fs,
            by_path: std::collections::HashMap::new(),
            label,
            cached: None,
        }
    }

    fn translate(
        &mut self,
        e: disk_core::entry::FileEntry,
    ) -> opticaldiscs::browse::entry::FileEntry {
        use opticaldiscs::browse::entry::{FileEntry as O, FileTimestamps, PosixMetadata};
        let mut o = match e.is_directory() {
            true => O::new_directory(e.name.clone(), e.path.clone(), e.location),
            false => O::new_file(e.name.clone(), e.path.clone(), e.size, e.location),
        };
        o.symlink_target = e.symlink_target.clone();
        if let (Some(mode), Some(uid), Some(gid)) = (e.mode, e.uid, e.gid) {
            o.posix = Some(PosixMetadata { mode, uid, gid });
        }
        if let Some(t) = e.modified_unix {
            o.timestamps = Some(FileTimestamps::Unix {
                atime: t as i64,
                mtime: t as i64,
                ctime: t as i64,
            });
        }
        self.by_path.insert(e.path.clone(), e);
        o
    }

    fn rb_entry(
        &self,
        e: &opticaldiscs::browse::entry::FileEntry,
    ) -> Result<disk_core::entry::FileEntry, opticaldiscs::browse::filesystem::FilesystemError>
    {
        self.by_path.get(&e.path).cloned().ok_or_else(|| {
            opticaldiscs::browse::filesystem::FilesystemError::NotFound(e.path.clone())
        })
    }

    fn whole(
        &mut self,
        e: &opticaldiscs::browse::entry::FileEntry,
    ) -> Result<&[u8], opticaldiscs::browse::filesystem::FilesystemError> {
        if self.cached.as_ref().map(|c| c.0.as_str()) != Some(e.path.as_str()) {
            let rb = self.rb_entry(e)?;
            let mut data = Vec::new();
            self.fs.write_file_to(&rb, &mut data).map_err(opt_err)?;
            self.cached = Some((e.path.clone(), data));
        }
        Ok(&self.cached.as_ref().expect("just filled").1)
    }
}

fn opt_err(
    e: disk_core::filesystem::FilesystemError,
) -> opticaldiscs::browse::filesystem::FilesystemError {
    opticaldiscs::browse::filesystem::FilesystemError::InvalidData(e.to_string())
}

impl opticaldiscs::browse::filesystem::Filesystem for RbAsOptical {
    fn root(
        &mut self,
    ) -> Result<
        opticaldiscs::browse::entry::FileEntry,
        opticaldiscs::browse::filesystem::FilesystemError,
    > {
        let r = self.fs.root().map_err(opt_err)?;
        Ok(self.translate(r))
    }

    fn list_directory(
        &mut self,
        entry: &opticaldiscs::browse::entry::FileEntry,
    ) -> Result<
        Vec<opticaldiscs::browse::entry::FileEntry>,
        opticaldiscs::browse::filesystem::FilesystemError,
    > {
        let dir = self.rb_entry(entry)?;
        let kids = self.fs.list_directory(&dir).map_err(opt_err)?;
        Ok(kids.into_iter().map(|k| self.translate(k)).collect())
    }

    fn read_file(
        &mut self,
        entry: &opticaldiscs::browse::entry::FileEntry,
    ) -> Result<Vec<u8>, opticaldiscs::browse::filesystem::FilesystemError> {
        Ok(self.whole(entry)?.to_vec())
    }

    fn read_file_range(
        &mut self,
        entry: &opticaldiscs::browse::entry::FileEntry,
        offset: u64,
        length: usize,
    ) -> Result<Vec<u8>, opticaldiscs::browse::filesystem::FilesystemError> {
        let data = self.whole(entry)?;
        let start = (offset as usize).min(data.len());
        Ok(data[start..(start + length).min(data.len())].to_vec())
    }

    fn read_resource_fork(
        &mut self,
        _: &opticaldiscs::browse::entry::FileEntry,
    ) -> Result<Option<Vec<u8>>, opticaldiscs::browse::filesystem::FilesystemError> {
        Ok(None)
    }

    fn read_resource_fork_range(
        &mut self,
        _: &opticaldiscs::browse::entry::FileEntry,
        _: u64,
        _: usize,
    ) -> Result<Option<Vec<u8>>, opticaldiscs::browse::filesystem::FilesystemError> {
        Ok(None)
    }

    fn volume_name(&self) -> Option<&str> {
        self.label.as_deref()
    }
}

/// Choice `index` past the primary of `info` (a hybrid side or a later track) through
/// `opticaldiscs`' browse trait, with its machine token (`hfs`, `bfs`, ...).
pub fn open_secondary_optical(
    info: &DiscImageInfo,
    index: usize,
) -> anyhow::Result<(
    Box<dyn opticaldiscs::browse::filesystem::Filesystem>,
    FilesystemType,
)> {
    let h = info.hybrid_filesystems.len();
    if let Some(hy) = info.hybrid_filesystems.get(index) {
        let fs = opticaldiscs::browse::open_hybrid_filesystem(info, index)
            .map_err(|e| anyhow::anyhow!("opening filesystem #{index}: {e}"))?;
        return Ok((fs, hy.filesystem));
    }
    let t = info
        .track_filesystems
        .get(index - h)
        .ok_or_else(|| anyhow::anyhow!("no filesystem #{index} on this disc"))?;
    if t.filesystem == FilesystemType::Bfs {
        let fs = open_bfs_track(info, t.track, track_bytes(info, t.track))?;
        return Ok((Box::new(RbAsOptical::new(fs)), t.filesystem));
    }
    let reader = info
        .open_track_reader(t.track)
        .map_err(|e| anyhow::anyhow!("open track {}: {e}", t.track))?;
    let fs = opticaldiscs::browse::open_filesystem_from_reader(reader, t.filesystem)
        .map_err(|e| anyhow::anyhow!("open track {}: {e}", t.track))?;
    Ok((fs, t.filesystem))
}

#[cfg(test)]
mod tests {
    use super::*;
    use fs_unix::bfs::BfsEndian;
    use fs_unix::bfs_write::create_blank_bfs;

    /// A BeOS-style CD: an ISO 9660 track 1, then a little- and a big-endian BFS track.
    fn beos_like_disc(dir: &std::path::Path) -> std::path::PathBuf {
        let root = std::path::Path::new(env!("CARGO_MANIFEST_DIR"));
        let iso = zstd::decode_all(
            std::fs::read(root.join("tests/fixtures/optical/rock_ridge.iso.zst"))
                .unwrap()
                .as_slice(),
        )
        .unwrap();
        let x86 = create_blank_bfs(76 << 20, 1024, "BeOS x86", BfsEndian::Little).unwrap();
        let ppc = create_blank_bfs(76 << 20, 1024, "BeOS PPC", BfsEndian::Big).unwrap();
        let mut bin = iso.clone();
        bin.resize(bin.len().div_ceil(2048) * 2048, 0);
        let msf = |bytes: usize| {
            let f = bytes / 2048;
            format!("{:02}:{:02}:{:02}", f / 75 / 60, f / 75 % 60, f % 75)
        };
        let t2 = bin.len();
        bin.extend_from_slice(&x86);
        let t3 = bin.len();
        bin.extend_from_slice(&ppc);
        std::fs::write(dir.join("beos.bin"), &bin).unwrap();
        let cue = format!(
            "FILE \"beos.bin\" BINARY\n  TRACK 01 MODE1/2048\n    INDEX 01 00:00:00\n  TRACK 02 MODE1/2048\n    INDEX 01 {}\n  TRACK 03 MODE1/2048\n    INDEX 01 {}\n",
            msf(t2),
            msf(t3)
        );
        let path = dir.join("beos.cue");
        std::fs::write(&path, cue).unwrap();
        path
    }

    #[test]
    fn later_bfs_tracks_are_choices_that_open() {
        let dir = tempfile::tempdir().unwrap();
        let cue = beos_like_disc(dir.path());
        let info = DiscImageInfo::open(&cue).unwrap();
        let tracks: Vec<_> = info
            .track_filesystems
            .iter()
            .map(|t| (t.track, t.filesystem, t.volume_label.clone()))
            .collect();
        assert_eq!(
            tracks,
            vec![
                (2, FilesystemType::Bfs, Some("BeOS x86".into())),
                (3, FilesystemType::Bfs, Some("BeOS PPC".into())),
            ]
        );
        let src = crate::model::optical_browse::DiscSource {
            path: cue.clone(),
            physical: false,
        };
        let open = crate::model::optical_browse::open_source(&src).unwrap();
        assert_eq!(open.labels.len(), 3, "{:?}", open.labels);
        assert!(
            open.labels[1].starts_with("Track 2: BeOS x86"),
            "{:?}",
            open.labels
        );
        for choice in [1, 2] {
            let disc = open.disc.with_choice(choice);
            assert_eq!(disc.fs_name(), "BFS");
            let mut fs = disc.filesystem().unwrap();
            let root = fs.root().unwrap();
            fs.list_directory(&root).unwrap();
            assert!(disc.tree_listing().unwrap().contains("directories"));
        }
        // The CLI's path: the same tracks through opticaldiscs' browse trait.
        let (mut fs, ty) = open_secondary_optical(&info, 1).unwrap();
        assert_eq!(ty, FilesystemType::Bfs);
        let root = fs.root().unwrap();
        fs.list_directory(&root).unwrap();
        assert_eq!(fs.volume_name(), Some("BeOS PPC"));
    }
}
