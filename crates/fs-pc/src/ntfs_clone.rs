//! Defragmenting NTFS clone: walk a source NTFS volume and replay every
//! directory and file onto a freshly-formatted target via the
//! `EditableFilesystem` write path (which allocates fresh clusters + rewrites
//! the MFT data runs correctly). The NTFS peer of [`crate::exfat_clone`].
//!
//! This is the correct way to pack NTFS: the old dense compaction emitted
//! clusters without rewriting the absolute-cluster data runs and silently
//! corrupted non-resident files; it was replaced with a layout-preserving
//! stream (safe but unshrinkable). The clone packs by re-creating every file in
//! a fresh, smaller volume so a fragmented source shrinks to ~its real data.
//!
//! The copy is [`crate::ntfs::convert::copy_volume`], to the source's own version: names, hard
//! links, dates, attributes, permissions, named streams and the boot code all come along, so a
//! system volume still starts. Reparse data, object ids and quotas do not.

use std::io::{Read, Seek, SeekFrom, Write};

use crate::ntfs::NtfsFilesystem;
use crate::ntfs_format::{create_ntfs_version, NtfsFormatParams, NtfsGeometry, NtfsVersion};
use disk_core::filesystem::{EditableFilesystem, Filesystem, FilesystemError};

/// Per-clone result: counters + non-fatal warnings.
#[derive(Debug, Default, Clone)]
pub struct NtfsCloneReport {
    pub files_copied: u64,
    pub dirs_copied: u64,
    pub bytes_copied: u64,
    pub warnings: Vec<String>,
}

/// Clone every reachable directory and file from `source` to `target`.
pub fn clone_ntfs_volume<RS, RT>(
    source: &mut NtfsFilesystem<RS>,
    target: &mut NtfsFilesystem<RT>,
    log_cb: &mut dyn FnMut(&str),
) -> Result<NtfsCloneReport, FilesystemError>
where
    RS: Read + Seek + Send,
    RT: Read + Write + Seek + Send,
{
    let done = crate::ntfs::convert::copy_volume(source, target, log_cb)?;
    EditableFilesystem::sync_metadata(target)?;
    Ok(NtfsCloneReport {
        files_copied: done.files,
        dirs_copied: done.folders,
        bytes_copied: done.bytes,
        warnings: done.notes,
    })
}

/// [`stream_rebuilt_ntfs`] in the source's own version: an NT 4.0 volume cloned to 3.1 no longer
/// mounts on NT 4.0.
pub fn stream_defragmented_ntfs<R, W>(
    source: &mut NtfsFilesystem<R>,
    target_size: u64,
    dst: &mut W,
    log_cb: &mut dyn FnMut(&str),
    progress_cb: &mut dyn FnMut(u64),
) -> Result<NtfsCloneReport, FilesystemError>
where
    R: Read + Seek + Send,
    W: Write,
{
    let (major, minor) = source.ntfs_version();
    let upcase = crate::ntfs_fsck_index::read_upcase(source).unwrap_or_default();
    let version = NtfsVersion::like(major, minor, &upcase).unwrap_or_default();
    stream_rebuilt_ntfs(source, version, target_size, dst, log_cb, progress_cb)
}

/// [`rebuild_ntfs`], drained to `dst`; nothing reaches `dst` unless the copy succeeded.
pub fn stream_rebuilt_ntfs<R, W>(
    source: &mut NtfsFilesystem<R>,
    version: NtfsVersion,
    target_size: u64,
    dst: &mut W,
    log_cb: &mut dyn FnMut(&str),
    progress_cb: &mut dyn FnMut(u64),
) -> Result<NtfsCloneReport, FilesystemError>
where
    R: Read + Seek + Send,
    W: Write,
{
    let (mut tmp, report) = rebuild_ntfs(source, version, target_size, log_cb)?;
    log_cb("NTFS clone: draining cloned image to output");
    let mut buf = vec![0u8; 1024 * 1024];
    let mut emitted: u64 = 0;
    while emitted < target_size {
        let want = ((target_size - emitted) as usize).min(buf.len());
        tmp.read_exact(&mut buf[..want])?;
        dst.write_all(&buf[..want])?;
        emitted += want as u64;
        progress_cb(emitted);
    }
    Ok(report)
}

/// Format a blank `version` volume of `target_size` (same label and geometry) in a tempfile and
/// copy `source` into it. The file comes back rewound.
pub fn rebuild_ntfs<R: Read + Seek + Send>(
    source: &mut NtfsFilesystem<R>,
    version: NtfsVersion,
    target_size: u64,
    log_cb: &mut dyn FnMut(&str),
) -> Result<(std::fs::File, NtfsCloneReport), FilesystemError> {
    let mft_records = source.mft_record_capacity();
    let label = source.volume_label().map(|s| s.to_string());
    // Inherit the source volume's geometry so the repacked target keeps the
    // same sector and cluster size (the target size from
    // `defragmented_minimum_size` is already a multiple of the source cluster).
    let geometry = NtfsGeometry::with_cluster_size(
        source.cluster_size() as u32,
        source.bytes_per_sector() as u32,
    )?;

    log_cb(&format!(
        "NTFS clone: formatting blank {} MiB NTFS {} target volume (cluster {}, sector {})",
        target_size / (1024 * 1024),
        version.label(),
        geometry.cluster_size(),
        geometry.bytes_per_sector,
    ));

    let mut tmp = tempfile::tempfile().map_err(|e| {
        FilesystemError::Io(disk_core::io_other(format!(
            "create tempfile for NTFS clone: {e}"
        )))
    })?;
    create_ntfs_version(
        &mut tmp,
        &NtfsFormatParams {
            total_size: target_size,
            geometry,
            mft_records_hint: mft_records,
            label,
        },
        version,
    )?;
    tmp.seek(SeekFrom::Start(0))?;

    let mut target = NtfsFilesystem::open(tmp, 0)?;
    let report = clone_ntfs_volume(source, &mut target, log_cb)?;

    let mut tmp = target.into_reader();
    tmp.seek(SeekFrom::Start(0))?;
    Ok((tmp, report))
}

#[cfg(test)]
mod tests {
    use super::*;
    use crate::ntfs_format::{create_ntfs, ntfs_min_packed_size};
    use disk_core::entry::FileEntry;
    use disk_core::filesystem::{CreateDirectoryOptions, CreateFileOptions};
    use std::io::Cursor;

    fn blank(size: u64, cluster: u32, sector: u32) -> Cursor<Vec<u8>> {
        let mut cur = Cursor::new(Vec::<u8>::new());
        create_ntfs(
            &mut cur,
            &NtfsFormatParams {
                total_size: size,
                geometry: NtfsGeometry::with_cluster_size(cluster, sector).unwrap(),
                mft_records_hint: 128,
                label: Some("SRC".to_string()),
            },
        )
        .unwrap();
        cur.seek(SeekFrom::Start(0)).unwrap();
        cur
    }

    fn write_file(
        fs: &mut NtfsFilesystem<Cursor<Vec<u8>>>,
        parent: &FileEntry,
        name: &str,
        body: &[u8],
    ) {
        let mut cur = Cursor::new(body.to_vec());
        fs.create_file(
            parent,
            name,
            &mut cur,
            body.len() as u64,
            &CreateFileOptions::default(),
        )
        .expect("create_file");
    }

    #[test]
    fn stream_defragmented_ntfs_round_trips() {
        // Across a few source geometries: the clone must preserve the source's
        // sector + cluster size and round-trip every file.
        for (cluster, sector) in [(512u32, 512u32), (4096, 512), (4096, 4096)] {
            let label = format!("c{cluster}s{sector}");
            let mut src = NtfsFilesystem::open(blank(48 * 1024 * 1024, cluster, sector), 0)
                .unwrap_or_else(|e| panic!("open source {label}: {e:?}"));
            let root = src.root().unwrap();
            write_file(&mut src, &root, "readme.txt", b"hello ntfs");
            let big = vec![0x5Au8; 20_000]; // multi-cluster, non-resident
            write_file(&mut src, &root, "big.bin", &big);
            let sub = src
                .create_directory(&root, "sub", &CreateDirectoryOptions::default())
                .unwrap();
            write_file(&mut src, &sub, "nested.bin", &[1, 2, 3, 4, 5, 6, 7, 8]);
            EditableFilesystem::sync_metadata(&mut src).unwrap();

            let target_size = ntfs_min_packed_size(src.used_size(), 64, cluster as u64);
            let mut out = Cursor::new(Vec::<u8>::new());
            let report =
                stream_defragmented_ntfs(&mut src, target_size, &mut out, &mut |_| {}, &mut |_| {})
                    .unwrap_or_else(|e| panic!("stream clone {label}: {e:?}"));
            assert_eq!(report.files_copied, 3, "{label}");
            assert_eq!(report.dirs_copied, 1, "{label}");
            assert_eq!(out.get_ref().len() as u64, target_size, "{label}");

            out.seek(SeekFrom::Start(0)).unwrap();
            let mut dst = NtfsFilesystem::open(out, 0).unwrap();
            // Geometry inherited from the source.
            assert_eq!(
                dst.cluster_size(),
                cluster as u64,
                "cluster preserved {label}"
            );
            assert_eq!(
                dst.bytes_per_sector(),
                sector as u64,
                "sector preserved {label}"
            );
            let droot = dst.root().unwrap();
            let entries = dst.list_directory(&droot).unwrap();
            let e = entries
                .iter()
                .find(|e| e.name == "big.bin")
                .expect("big present");
            assert_eq!(dst.read_file(e, e.size as usize).unwrap(), big, "{label}");
            let sub = entries
                .iter()
                .find(|e| e.name == "sub" && e.is_directory())
                .expect("subdir present");
            let nested = dst.list_directory(sub).unwrap();
            let n = nested
                .iter()
                .find(|e| e.name == "nested.bin")
                .expect("nested");
            assert_eq!(
                dst.read_file(n, n.size as usize).unwrap(),
                vec![1, 2, 3, 4, 5, 6, 7, 8],
                "{label}"
            );
        }
    }

    /// Cloning an NT 4.0 volume to 3.1 made a disk NT 4.0 could no longer mount.
    #[test]
    fn clone_keeps_the_source_ntfs_version() {
        for version in [NtfsVersion::V1_2, NtfsVersion::V3_1] {
            let mut img = Cursor::new(Vec::<u8>::new());
            let params = NtfsFormatParams {
                total_size: 32 * 1024 * 1024,
                geometry: NtfsGeometry::with_cluster_size(512, 512).unwrap(),
                mft_records_hint: 128,
                label: Some("SRC".to_string()),
            };
            create_ntfs_version(&mut img, &params, version).unwrap();
            img.seek(SeekFrom::Start(0)).unwrap();
            let mut src = NtfsFilesystem::open(img, 0).unwrap();
            let root = src.root().unwrap();
            write_file(&mut src, &root, "BOOT.INI", b"[boot loader]");
            EditableFilesystem::sync_metadata(&mut src).unwrap();

            let size = ntfs_min_packed_size(src.used_size(), 64, 512);
            let mut out = Cursor::new(Vec::<u8>::new());
            stream_defragmented_ntfs(&mut src, size, &mut out, &mut |_| {}, &mut |_| {}).unwrap();
            out.seek(SeekFrom::Start(0)).unwrap();
            let mut dst = NtfsFilesystem::open(out, 0).unwrap();
            assert_eq!(dst.ntfs_version(), version.major_minor(), "{version:?}");
            let report = crate::ntfs_fsck::fsck_ntfs(&mut dst).unwrap();
            assert!(report.errors.is_empty(), "{version:?}: {:?}", report.errors);
            let droot = dst.root().unwrap();
            let e = dst.list_directory(&droot).unwrap().remove(0);
            assert_eq!(
                dst.read_file(&e, e.size as usize).unwrap(),
                b"[boot loader]"
            );
        }
    }
}
