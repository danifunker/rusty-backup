# Changelog

All notable changes to this crate are documented here. This project follows
[Semantic Versioning](https://semver.org/).

## 0.2.10

### Added
- `fat::fat_grow_limit` gives the largest size `resize_fat_in_place` grows a volume to at its
  cluster size, with an optional lower cluster cap (TOS reads at most 32,766 clusters).
- `human68k::human68k_grow_limit` does the same for a big-endian SHARP/KG volume.

### Fixed
- `resize_human68k_in_place` refuses, before writing, a grow past FAT16's 65,524 clusters; it
  used to write a FAT that could not index the volume.

## 0.2.9

### Added
- `FatFilesystem::open_editable` opens for writing, and refuses a BPB-less floppy that fits two layouts
  (`InferredBpb::ambiguous`): a 1,232 KB disk can be PC-98 or 86-DOS, whose root folders differ in size.
- `fat::lacks_bpb` says whether the FAT volume at an offset has no BPB of its own, so nothing on the disk
  records its size and it can't be resized.
- FAT floppies with no usable BPB open for read and edit (new `fat_nobpb` module). This covers
  DOS 1.x disks, Zenith Z-100 (BPB at 0x04), Apricot (BPB at 0x50), Acorn DOS 800K and
  Victor 9000. The geometry is inferred from the image size and the FAT heads, then held in
  memory; the disk's own boot sector is never rewritten. `FatFilesystem::inferred_geometry`
  names the format that matched. The geometry table and detection order follow TotalImage
  (MIT).
- `fatx`: a read-only reader for Xbox FATX and Xbox 360 XTAF volumes. It handles FAT16 / FAT32 widths
  from the partition size (`FatxFilesystem::open_sized`) and console-specific timestamps.

### Changed
- On such disks, `last_data_byte` and `defragmented_minimum_size` report the whole volume:
  a trimmed restore can't be grown back without a BPB. `resize_fat_in_place`,
  `set_fat_clean_flags`, `validate_fat_integrity`, `patch_bpb_hidden_sectors` and
  `CompactFatReader` refuse a boot sector whose BPB can't lay out a volume (sector size not
  a power of two from 128 to 8192, or regions that don't fit). They no longer write BPB
  fields into DOS 1.x boot code.

### Fixed
- `fatx` reads the FAT a page at a time instead of holding all of it in memory twice.

## 0.2.8

### Added
- NTFS fsck checks the system files (Phase 4 of `docs/ntfs_fsck_plan.md`): the name,
  parent and directory flag of records 0-11; `$UpCase`; `$Secure`'s `$SDS` entries
  (position, hash, mirror), its `$SII` and `$SDH` indexes and every record's security
  id; and `$Extend`'s `$ObjId`, `$Reparse` and `$Quota` indexes against the records'
  object ids, reparse tags and owner ids. All report-only.

- NTFS files stored compressed read back decompressed (new `ntfs_lznt1` module). They used to
  come out as raw LZNT1 data of the right length, with no error. `MftAttribute` gains `flags`,
  `compression_unit` and `initialized_size`.

- `NtfsVersion::V3_0` formats as Windows 2000 does and `V3_1Xp` as XP and Server 2003 do: their
  `$UpCase`, which those systems' chkdsk insists on, no `$UpCase:$Info`, and for 3.0 the older
  record header. `V3_1` stays Windows 7's and later. The clone keeps its source's kind.

- `ntfs::convert` makes a volume another version: `convert_in_place` between the 3.x kinds
  (`$UpCase`, the order of every folder it changes, `$UpCase:$Info`, the version number, a log in
  Windows 8's format), and `copy_volume` / `ntfs_clone::rebuild_ntfs` to or from 1.2.
- fsck reports a `$Bitmap` that is not whole quadwords long (`BitmapLength`, repaired) and a long
  name marked as having a DOS name that is not there (`DosNameMissing`).

### Changed
- The defragmenting clone keeps hard links, 8.3 names, all four dates, DOS attributes,
  permissions, named streams, the boot code and the serial number. It used to copy data only, and
  skipped whatever in the root began with `$`, such as `$Recycle.Bin`.
- Adding a file no longer rereads and rewrites the folder's whole index and the volume's whole
  bitmap, so filling a folder takes time in proportion to its files.
- NTFS fsck warns, instead of reporting an error, when a link count differs from the file's
  names: chkdsk accepts it. This replaces `LinkCountAboveNames`.

### Fixed
- **Creating a file could lose its contents.** A file of up to 684 bytes was kept inside its MFT
  record on an estimate of the room there; when its name, or the folder's security descriptor,
  left less, the data was left out with no error. The room is now computed, the data goes to
  clusters when it does not fit, and a record that overflows is an error. fsck reports files
  already written this way (`FileWithoutData`); what they held is gone.
- Renaming to a name that does not fit the record took the old directory entry away first. A
  create or rename the folder has no room for is undone, its clusters included.
- A folder filled one file at a time refused more after some 1300, its index in too many pieces
  to list. The index moves into one piece instead.
- The NTFS 3.1 formatter gave the root directory both a security id and its own
  `$SECURITY_DESCRIPTOR`, so chkdsk called the root's descriptor "missing or invalid" on
  every new volume. The root now has id 0, as Windows writes it.
- It also gave `$Secure`'s `$SII` and `$SDH` one cluster per index block at every cluster
  size, right only for 4 KiB clusters; chkdsk reported both indexes at 512 bytes. fsck checks
  the field in every index root.
- It left `$Extend` empty, so chkdsk stopped at "The object id file is missing". New volumes
  hold `$Quota`, `$ObjId` and `$Reparse` with the indexes Windows gives a fresh volume.
- Its `$LogFile` was about a third of a megabyte on a small volume, which chkdsk wants to
  resize. It is now the size Windows picks: 1% of the volume, 2 MiB to 64 MiB.
- A volume formatted by NT 3.51 fills its partition and keeps its backup boot sector in the
  middle, where its `$Boot` lists it. fsck reported that as `BackupBootMismatch`, and a
  repair, `ensure_backup_boot_sector` or a hidden-sectors patch wrote the copy one sector
  past the volume, onto the next partition.
- Growing the MFT set the bits of `$MFT:$BITMAP` past its last record. No Windows does, and
  NT 4.0 then calls `$MFT` corrupt at the next new file. They stay clear, fsck reports them
  (`MftBitmapPastEnd`) and repairs them, and a new file never takes a record past the end.
- The formatter rounds `$MFT:$BITMAP` up to 8 bytes; NT 4.0's chkdsk corrects other lengths,
  and fsck warns of them (`MftBitmapSize`).
- fsck reads the `$LogFile` pages `chkdsk /f` writes (signature `CHKD`) as clean, where it
  warned `LogFileUnreadable`.
- Data past a file's initialized size reads as zeros, not as what the clusters last held, and
  reading an encrypted (EFS) file is an error instead of its ciphertext.
- The defragmenting clone's size counts compressed and sparse files in full, as it writes them.
- A directory whose index sits in another MFT record, behind an `$ATTRIBUTE_LIST`, listed as
  empty: browsing, extraction and the clone all missed its files. It lists in full now, and a
  directory with no index at all is an error. fsck no longer counts such records twice.
- A file's size comes from its own record, not its directory entry, which Windows updates
  lazily: a 202 KB `setuplog.txt` used to extract as its first 4 KB.
- fsck reads past the `$SDS` entries Windows 7's chkdsk blanks, where it reported `SdsBad`,
  `SiiEntryBad` and `SdhEntryBad` on a sound volume.
- Files added to an NTFS 3.0 volume get the record header Windows 2000 writes, not 3.1's. fsck's
  file count includes records 16-23, which hold files on a volume upgraded from 1.2.
- The formatter gave `$Bitmap` a length that was not whole quadwords on volumes whose size is not
  a multiple of 64 clusters; chkdsk called it incorrect.
- A named stream is no longer read as a file's contents when it comes before them, and files
  kept by Windows 10's `compact.exe` or Server's deduplication are refused instead of reading as
  zeros.
- Deleting a file frees every MFT record and cluster it has, not only its base record's.
  Adding to or renaming in a directory spread over several records, and renaming or unlinking
  one of many hard links in a file that is, are refused before anything is written; unlinking
  one used to free the file under its other names.

## 0.2.7

### Fixed
- NTFS edits order directory index entries through the volume's `$UpCase`, as Windows
  collates them, instead of Rust's `to_uppercase()`. The two differ for names such as
  `ßa.txt` (Rust folds `ß` to `SS`, `$UpCase` leaves it), which landed before
  `st.txt` where Windows looks for it after. Found by the 0.2.6 index check.

## 0.2.6

### Added
- NTFS fsck checks directory indexes (Phase 3 of `docs/ntfs_fsck_plan.md`): each
  `$I30` B-tree's INDX blocks, balance and `$BITMAP`, entry order under the volume's
  `$UpCase`, each entry against the record it names, every `$FILE_NAME` indexed
  once, and link counts. All report-only. Files with an `$ATTRIBUTE_LIST` whose link
  count is above their names are a warning (`LinkCountAboveNames`), not an error:
  Windows 10 leaves that on volumes chkdsk has not yet judged.

## 0.2.5

### Fixed
- The NTFS 3.1 formatter lays out the reserved MFT records as Windows Server 2003
  does: 12-15 in use, unnamed and unlinked, and 16-23 free, with `$MFT:$BITMAP`
  marking exactly the records in use. It used to mark 12-23 in the bitmap and flag
  none in use.
- NTFS fsck recognises extension records of `$MFT` itself: their base reference names
  record 0 with a non-zero sequence, which the cross-check took for "no base" and so
  reported `$MFT`'s attribute list as dangling on every volume whose `$MFT` fragments.
- NTFS fsck reads only the MFT records `$MFT`'s run list maps. It used to assume at least
  64 and abort on a volume caught mid-format, whose `$MFT` maps 16.
- NTFS fsck checks records 12-23 like any other. A volume from an older formatter
  reports `MftBitmapLeaked` for them, and a repair clears the bits.

## 0.2.4

### Added
- NTFS fsck checks every MFT record (`ntfs_fsck_record`): the update sequence (torn
  writes), `BAAD` records, header fields (allocated size, bytes in use against the end
  marker, attribute offset, the 3.1 record number), attribute headers (bounds, type
  order, names, resident values, unique instance ids below the next-instance counter),
  run lists (decoding, coverage of the VCN range) and non-resident sizes. A run at LCN -1
  is sparse: NT 4.0 writes `$BadClus:$Bad` that way.
- Extension records are checked against their base records' `$ATTRIBUTE_LIST`, both ways.
- `$MFT:$BITMAP` is reconciled with the records' in-use flags and rebuilt on repair.
  (0.2.4 left records 12 up to the first user record alone; 0.2.5 checks them.)
- A record that is in use but unreadable, or whose run list is damaged, blocks both
  bitmap rebuilds, since its clusters are unknown.

## 0.2.3

### Fixed
- NTFS fsck offers bitmap repair on volumes with `$ATTRIBUTE_LIST`, which is every real
  Windows volume: extension records were always walked, so the `AttributeListNotTraced`
  gate only hid a complete result. The warning is gone.
- NTFS fsck memory is bounded by `$Bitmap`: the cluster walk is a bitset, not a map with
  an entry per used cluster (221 MB on a Windows 10 volume, now 2 MB).
- The reader follows `$MFT`'s own `$ATTRIBUTE_LIST`, so records past a heavily
  fragmented MFT's first run list are reachable; fsck reports `MftNotFullyTraced` and
  withholds bitmap repair when the list cannot be followed.
- A bitmap rebuild keeps the bits past the volume's last cluster.

### Added
- NTFS fsck reads `$LogFile`'s restart area and `hiberfil.sys`. A volume with
  transactions to replay (`LogFileNotClean`) or a hibernation image (`VolumeHibernated`)
  gets a warning and no repairs, since its metadata is not final until Windows mounts it.
- Error messages name example clusters and the records claiming them; stats carry
  `logfile`, `logfile_restart` and `hibernated`.

## 0.2.2

### Added
- `fat::recount_fat32_free` (rewrite a resized FAT32's FSInfo free count from
  the FAT) and `fat::fat_declared_bytes` (the size a FAT boot sector declares).
- `exfat_clone::grow_exfat_past_its_fat`: rebuild an exFAT whose FAT caps an
  in-place grow at the new size by cloning its files, writing only the used
  clusters, and putting the old volume back if the write fails.

These moved here from rusty-backup's app glue, which keeps calling them.
