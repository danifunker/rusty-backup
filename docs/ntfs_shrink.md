# Shrinking NTFS in place

`fs_pc::ntfs::resize_ntfs_in_place` shrinks an NTFS volume past its last used cluster by moving
what lies beyond the new end (`crates/fs-pc/src/ntfs_shrink.rs`), as `ntfsresize` does. Every
version our writer handles shrinks: NT 4.0's 1.2, Windows 2000's 3.0 and 3.1.

## What moves

Every in-use MFT record, base and extension alike, is read. Each non-resident attribute whose
runs reach past the new end (file data, directory indexes, `$MFTMirr`, `$LogFile`, `$Bitmap`,
`$Secure`, attribute lists, everything) gets those clusters a new home below it: the tightest
free extent that holds the run whole, or the largest free extents in turn when none does. The
run list is re-encoded and the attribute is resized inside its record; nothing else in the
record changes, so the attribute's VCN range, sizes and every reference to the record stay as
they were. Sparse runs keep their form: a missing LCN field, or NT 4.0's LCN of -1 (how its
format marks `$Bad` sparse). Run lengths are written with a sign byte to spare, since a length
with its top bit set reads as negative.

`$BadClus:$Bad` is not moved: it spans the volume, so after the shrink (and after a grow, which
used to leave it at the old size) its run list, highest VCN and sizes are set to the new cluster
count, any bad cluster kept, and its initialised size held inside the new end.

After the records, `$MFTMirr` gets the first records of `$MFT` exactly as they are on disk at
its new place, the boot sector points at it, and the volume bitmap is written through
`$Bitmap`'s runs, which may have moved too. Then the old path finishes: the boot sector's
sector count, the backup boot sector after the new end, `$Bitmap`'s size.

## Order

Everything is planned first, against an in-memory copy of the bitmap and of each record it
changes: a shrink that does not fit is refused untouched. Then the data is copied into what was
free space, a megabyte at a time, the records are written, and the mirror, the bitmap and the
boot sector follow.

## Refused

- A `$LogFile` with transactions to replay (or that cannot be read): Windows would replay them
  against the old cluster numbers. Start Windows and shut it down cleanly first.
- An `$MFT` whose own data reaches past the new end.
- A run list that would no longer fit in its record.
- A bad cluster past the new end.

## The floor

`ntfs_shrink_floor` is the clusters in use plus one in fifty and a megabyte, never short of the
end of `$MFT`, plus the backup boot sector's sector. Resize Image takes it through
`crate::fs::shrink_floor_for`; backup and convert keep the last used cluster, since they copy a
volume without moving anything in it.

## Checked

Tests format NTFS 1.2 (512-byte clusters), 3.0 and 3.1 volumes, fill the far end, shrink them,
and check every file reads back the same, our `fsck` is clean and the volume grows back. On real
disks (2026-12-30) NT 4.0 TSE for Alpha (2 GB to 806 MB, `$MFTMirr` moved from the middle), NT
4.0 for PowerPC (2 GB to 347 MB) and Windows 2000 RC2 for Alpha (4 GB to 894 MB) shrank with
every file byte-identical.
