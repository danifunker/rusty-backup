# Changelog

All notable changes to this crate are documented here. This project follows
[Semantic Versioning](https://semver.org/).

## 0.2.10

### Fixed
- HFS and HFS+ folders report their Finder flags (`FileEntry::finder_flags`), and
  `set_finder_info` writes them on a classic HFS folder as it did on HFS+. Copies lost a
  folder's custom icon because the flag was never read.

## 0.2.9

### Added
- Lisa: editing on 0x0f (flat catalog) and 0x11 (B-tree) volumes: create, delete and rename
  files, and on 0x11 create, delete and rename folders. New files get a leader page, a small
  map of at most ten extents, labels in the volume's own tag format with the s-list version
  and the 20-byte checksum, an s-list entry and a catalog entry; deletes free every page with
  a free label. A B-tree change rebuilds the tree into new nodes before freeing the old ones.
  DiskCopy 4.2 checksums are rewritten. 0x0e volumes stay read-only.
- Lisa: a structural reader. When the MDDF, s-list and catalog parse, listing and reading go
  through them: exact file sizes (LEOF, not whole blocks), real B-tree folders, and file maps
  instead of tag scans. Raw ProFile dumps are mapped through the Lisa 5:1 interleave and the
  mapping is checked against every in-use page label. The tag view stays as the fallback.

### Fixed
- Lisa: floppy relative-page numbers are 16 bits (were masked to 11).
- Lisa: Widget-order 20-byte tags (file ID at bytes 2-3) are recognised.

## 0.2.8

### Fixed
- Lisa: deleted files are no longer listed as live `file-XXXX` entries. Deleting a file frees
  its blocks but leaves their tags, which the reader rebuilt files from; on ProFile volumes a
  file with no name whose blocks are all free in the allocation bitmap (or whose tags name a
  page past it) is now deleted: hidden, shown as `file-XXXX [deleted]` with "show deleted",
  and not counted as used space.
- Lisa: files no longer lose their first 240 bytes on flat-catalog volumes (`0x0e`, `0x0f`).
  The "label" that was stripped is not there on any version checked (Lisa OS 1.0, 2.0, 3.x):
  file data starts at byte 0 of block 0.

## 0.2.7

### Added
- Lisa: ProFile hard disks. Raw 532-byte-block dumps (tag-first or data-first) and
  DiskCopy 4.2 images with 20-byte tags open alongside floppies; blocks are read on
  demand instead of loading the image. `looks_like_raw_profile`, `LisaContainer`.
- Lisa: file names and modification dates come from each file's header block, so
  B-tree (Office System 3.x) volumes list real names; `/` in a name makes folders.

### Fixed
- Lisa: files on B-tree volumes lost their first 240 bytes; the label strip now
  applies only to flat-catalog volumes.

### Changed
- `LisaFilesystem::open` takes `R: Read + Seek + Send + 'static`.

## 0.2.6

### Added
- HFS+ `set_finder_info`: writes FInfo / FXInfo (DInfo / DXInfo for a folder) on
  the catalog record. A copy onto HFS+ kept type and creator but dropped the
  Finder flags (custom icon, bundle, invisible), with a "not supported" warning.

### Fixed
- Names arriving decomposed (from HFS+, APFS or a macOS host) are written to
  HFS and MFS with their precomposed MacRoman letters, through disk-core 0.3.5;
  `Blödelhaus` was renamed `Blo_delhaus`.

## 0.2.5

### Changed
- `fork_export` streams MacBinary (forks written after a header slot, the
  header last) and BinHex (through `BinHexWriter`, falling back to the
  whole-file build when a listing's fork size is off), so neither fork of a
  large file sits in RAM.

### Added
- `resource_fork::macbinary_header`: the 128-byte MacBinary III header for
  given fork lengths; `build_macbinary_with_flags` is built on it.

## 0.2.4

### Added
- `binhex::BinHexWriter`: a streaming BinHex 4.0 encoder (write the data fork,
  `end_fork`, the resource fork, `end_fork`, `finish`) that holds a few bytes of
  state, so a large fork never sits in RAM. `build_binhex` is built on it and
  its output is unchanged.

### Fixed
- HFS+ reads a hardlinked file's resource fork from the link's target inode,
  as it already did the data fork; it read the empty stub and lost the fork.

## 0.2.2

### Fixed
- HFS, HFS+ and MFS implement `set_type_creator_raw`, writing the four OSType bytes as given, so
  high-bit MacRoman type and creator codes survive an edit (MCM-006); `set_type_creator` now
  converts and calls it.

## 0.2.1

### Fixed
- A shrunk HFS+-in-HFS-wrapper volume resizes the wrapper's bad-block run with it; it was
  left at the old length, past the new volume's end (MAC-016). Checked on a Mac OS 8.1
  volume with fsck_hfs and Mac OS 8.1's Disk First Aid.
- The HFS+ defrag clone works on 512-byte and 1 KiB allocation blocks (Mac OS 8.1's choice
  for small volumes); it used to panic.
- `create_blank_hfsplus` with 512-byte or 1 KiB blocks writes volumes fsck_hfs accepts.
- The classic-HFS checker flags a catalog node whose offset table repeats an offset
  (a zero-length record), as it already did for the extents tree; extents problems
  now carry the same specific codes as catalog ones instead of one catch-all.

### Added
- `mfs::write_blank_mfs_into` and `hfv::write_blank_hfv_into` stream a blank volume
  (MAC-018).

### Changed
- One HFS+ catalog-key comparator (`catalog_compare_keys`); hardlink stubs share one writer.

## 0.2.0

### Changed
- Built on `disk-core` 0.3 and `fs-mac-unicode` 0.2 (MIT; HFS+ names compare as
  Apple's `FastUnicodeCompare` does).
- New `fork-export` feature: the AppleDouble / MacBinary / BinHex writers
  without HFS. `forks` is `fork-export` plus `hfs`, as before.
- `build_appledouble_with_flags` / `build_macbinary_with_flags`; fork export
  now keeps the Finder flags in all three formats.
- `hfsplus_journal::replay_journal_within` takes the volume length;
  `replay_journal` is bounded by the image end.

### Fixed (review, 2026-11-21)
- MFS keeps existing names longer than 27 bytes on every directory write; its
  MDB geometry (map vs directory, 4094-block limit, free count, volume end) is
  checked at open; file counters no longer overflow.
- HFS repair no longer deletes a directory whose missing thread will not fit,
  puts the old thread back when a corrected one will not fit, refuses to rebuild
  the bitmap when the extents tree is unreadable, re-checks overlapping extents
  without dropping the first owner's blocks, zeroes the rest of a fork after a
  bad extent, and restores the catalog when an index rebuild fails part-way.
- B-tree walks stop on leaf-chain loops; record counts larger than the node,
  header-node bitmap offsets and HFS+ node sizes outside 512..32768 are refused;
  an insert into a damaged index (loop, bad root) or a rootless tree with records
  is refused instead of misplacing the record; large records get a three-way
  split budget.
- Journal replay refuses blocks outside the volume; BinHex, MacBinary and alias
  parsing no longer wrap on 32-bit targets; B-tree file and Lisa image sizes are
  checked before allocation; defrag progress goes to the log, not stderr.
- Alias volume and target names decode as Mac Roman.
