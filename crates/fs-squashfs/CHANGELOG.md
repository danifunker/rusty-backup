# Changelog

All notable changes to this crate are documented here. This project follows
[Semantic Versioning](https://semver.org/).

## 0.3.1

### Added
- Damage and unsupported parts stay local in every reader above: a file, dataset or volume that can't be read is
  listed as a special entry with the reason, and its neighbours still open. Data checksums are verified where the
  format has them, a file cut short is an error, and tables an image describes are bounded before use.
- `cramfs`: a read-only cramfs reader for initrds and firmware.
  - Reads both byte orders (`mkfs.cramfs -N big`).
  - Works at any page size from 4 to 64 KiB, found per image (`-b`).
  - Reads holes (`-z`) as zeros.
  - Finds the superblock behind a 512-byte boot pad (`-p`).
  - Refuses images with extended (XIP) block pointers.
- `jffs2`: a read-only JFFS2 reader for router and embedded flash dumps.
  - Reads both byte orders.
  - Reads zlib, LZO, rtime, uncompressed and zero (hole) nodes. Newest versions win, and deleted
    names are hidden.
  - Refuses LZMA and rubin data per file.
- `ubifs`: a read-only UBIFS reader, for bare volumes and UBI images.
  - Reads LZO, zlib, zstd and uncompressed data.
  - Replays the journal, so an image of a mounted device shows its newest files.
  - Lists the volumes of a UBI image that holds more than one.
  - Refuses encrypted files per file.
- SquashFS images compressed with LZO are read. Editing them is still refused.
- `erofs`: a read-only EROFS reader for Android system images and container layers.
  - Reads compact and extended inodes, flat-plain and inline-tail data, and multi-block
    directories.
  - Reads mtimes, including under the `mtime` compat feature.
  - Reads chunk-based files, and files compressed with LZ4, LZMA, Deflate or Zstandard: large
    clusters, inline tails, shared tails (fragments) and deduplicated data included.
  - Refuses images with 48-bit addresses or a metadata zone, and files on a second device.
- `zfs`: a read-only ZFS reader for a single disk or one side of a mirror.
  - Reads LZJB, gzip, ZLE, LZ4 and zstd data, embedded and gang blocks, and both znode layouts.
  - Verifies fletcher checksums and falls back to another copy of a damaged block.
  - Shows child datasets as folders and volumes as files.
  - Refuses RAID-Z, pools over several disks, encrypted datasets and unknown features.

## 0.3.0

### Changed
- `SquashfsEditor` no longer holds the image's file contents in RAM. Unchanged
  files are `FileContent::Source` references read from the image block by block as
  the rebuild reaches them, added files over 1 MiB are spooled to a temp file, and
  the rebuild goes to a temp file rather than a buffer. Editing a 200 MB image
  peaks at about 8 MB instead of about 430 MB. After each commit the tree reloads
  from the image just written.
- `SquashfsEditor` and its trait impls now require `RW: Send + 'static`.

### Added
- `FileContent::Source`, the `SourceFile` trait and `SharedSource`, for content read
  lazily from another image (breaking for exhaustive matches on `FileContent`).
- `SquashfsFilesystem::read_file_at` (a positioned read of a regular file) and
  `read_build_tree_lazy`.
