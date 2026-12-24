# Changelog

All notable changes to this crate are documented here. This project follows
[Semantic Versioning](https://semver.org/).

## 0.4.4

### Fixed
- `create_dir` works in a folder whose first block is past 65535: the new folder takes
  QNX 2's long header `{u16 low, u16 slot | 0x8000, u16 high}` and is 486 bytes, not 484,
  as QNX itself writes it (checked against a 336 MB ICON fileserver disk). Slots past
  32767 are refused.
- Folders with the long header can be edited: adding an entry (growing the folder) and
  dating it on a change find its own entry through the long header instead of refusing.

## 0.4.3

### Added
- `Volume::open_sized` and the adapter's `Qnx2Filesystem::open_sized` take the partition's
  length: a volume in a partition followed by another (the LEXICON 64 MB disk's) no longer
  counts, or allocates, the bitmap's padding bits past its end as blocks.

### Fixed
- `free_blocks` counts only the volume's own blocks, not the padding bits in the bitmap's
  last byte.

## 0.4.2

### Added
- `format` writes an empty QNX 2 volume of any size laid out as QNX's `dinit` does it
  (block 1, a multi-block `bitmap` file from block 2, the root directory after it); a
  1,280-block volume matches a 640K diskette `dinit` formatted byte for byte.
- `MAX_BLOCKS`, the largest volume `format` makes (268,423,040 blocks, about 128 GiB).
- `format_mbr_partition` formats a partition from an MBR entry, with the start read
  1-based (ICON release 4.10) or 0-based (release 5.00).

### Changed
- The docs describe the ICON start convention by release: 4.10 disks store a QNX 2
  partition's start 1-based, 5.00 disks 0-based.

## 0.4.1

### Added
- `Volume::write_file_to` and a streaming `Filesystem::write_file_to`: extraction copies a
  file's extents a megabyte at a time instead of reading it whole into memory (DC-006).

## 0.4.0

### Changed
- Built on `disk-core` 0.3 instead of 0.2.

## 0.3.4

### Fixed
- On Windows, the `disk-core` adapter now honours the `TZ` environment
  variable. chrono's `Local` reads `TZ` on Unix but always uses the system zone
  on Windows, so `TZ=UTC` had no effect there. When `TZ` is set on Windows,
  dates convert through [jiff](https://crates.io/crates/jiff) and its bundled
  zone database. Without `TZ`, and on every other platform, nothing changes.

### Changed
- The `disk-core` feature pulls in `jiff` on Windows only.

## 0.3.3

### Changed
- The crate moved into the [RustyBackup](https://github.com/danifunker/rusty-backup)
  workspace (`crates/qnx2fs`); the `repository` link points there. No code
  changes.
- The `disk-core` feature requires disk-core 0.2.

## 0.3.2

### Changed
- The `disk-core` feature accepts disk-core 0.1 or 0.2 (`>=0.1, <0.3`). The
  adapter uses only the filesystem and entry interfaces, which 0.2 leaves
  unchanged; 0.2 dropped Unix-only helpers this crate never used. Tested
  against both.

## 0.3.1

### Added
- Optional `disk-core` feature: `qnx2fs::adapter` puts a `Volume` behind the
  [disk-core](https://crates.io/crates/disk-core) `Filesystem` /
  `EditableFilesystem` traits, with `From` conversions for `Error` and
  `Attributes`. It moved here from RustyBackup unchanged. The default build
  still has no dependencies.

## 0.3.0

Modern dates are folded into the ICON's range instead of clamped.

An ICON date holds only the years 1980-1995. Until now a date outside that
range, such as any file from a modern computer, was written as 31 December 1995
11:59:59 pm.

### Added
- `fold_date(unix)`: the same month, day and time of day in **1994**, with
  29 February going to **1992**, the last leap year the ICON can store. Dates
  already in 1980-1995 are kept. 1994 sorts after all the ICON system software
  (the last release is from 1991), and a clock running past New Year's Eve moves
  into 1995, which can still be stored. icon-emu's emulated clock uses the same
  rule.

### Changed
- "Now" (from `set_clock` or the system clock) and `NewEntry::mtime` are folded
  with `fold_date` before they are written. `encode_date` itself still clamps;
  call `encode_date(fold_date(t))` to get the new behaviour from it.
- Without `set_clock` on `wasm32-unknown-unknown`, dates come out as
  1 January 1994 (it was 1 January 1980).



Copying between volumes, and keeping metadata when files move or change.

### Added
- `Attributes`: an entry's QNX metadata exactly as stored (owner attributes,
  group and other permissions, owner, raw date), from `Entry::attributes()`.
- `NewEntry::attributes` (and `NewEntry::like(&entry)`): create an entry with
  exactly that metadata. `mtime`, if also set, replaces the date.
- `Volume::copy_from(&mut src, src_path, dst_dir, replace)`: copy a file or a
  folder tree from another volume, keeping every entry's permissions, owner and
  date (folders get their own date back after being filled). Existing folders
  are merged into; existing files need `replace`. Copying `/` copies a disk's
  contents without its `bitmap`. Returns a `CopyReport`.
- `Volume::replace(path, data, opts)`: overwrite a file keeping its permissions
  and owner, with a new date; checks the space first, so a full disk keeps the
  old file.
- `Volume::set_attributes(&entry, attributes)`.

### Changed (breaking)
- `NewEntry` has a new public field, `attributes`. Code that builds it with a
  struct literal must add `..Default::default()` (or `attributes: None`).

## 0.1.0

First release. Extracted from RustyBackup's QNX 2 support (same author) and
relicensed MIT, so that MIT projects such as icon-emu can use it.

- Read: list directories (deleted entries on request), read files, look up paths.
- Write, as QNX 4.10.01 itself writes (checked with its `chkfsys` in icon-emu):
  create files and directories, delete, rename, set permissions and owners.
- Path-based helpers: `put`, `get`, `mkdir`, `remove`, `rename_path`, `list`.
- `Volume::check`: broken chains, cross-links, bitmap against the blocks files
  hold, recoverable deleted files.
- Text: `rs_to_lf`, `lf_to_rs`, `looks_like_rs_text`. Names: `validate_name`,
  `sanitize_name`. Dates: `decode_date`, `encode_date`, `format_date`.
- No dependencies; Rust 1.73; builds for `wasm32-unknown-unknown` (set the clock
  with `Volume::set_clock` there).
