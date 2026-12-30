# Shrinking UFS1 in place

`fs_unix::ufs_resize::resize_ufs_in_place` shrinks a UFS1 volume when the new size is smaller
than the volume (`crates/fs-unix/src/ufs_shrink.rs`). The grower's flavours all shrink: 4.3BSD
static groups (SunOS 4.0, NeXTSTEP, HP-UX HFS), Tahoe dynamic groups (SunOS 4.1, Solaris SPARC,
x86 and PowerPC) and 4.4BSD UFS1 (NetBSD, OpenBSD, FreeBSD's UFS1), in either byte order. The
model is NetBSD's `resize_ffs`.

## What moves

The new size is rounded the way the grower rounds a grow: down to a whole cylinder on Sun-shaped
volumes, and a last group too short for its own metadata and one block is dropped. Everything at
or past the new end then has to find a home in the groups that stay.

- **Blocks.** Every inode that addresses blocks (regular files, directories, slow symlinks,
  Solaris shadow and attribute inodes) is walked through its direct pointers and its single,
  double and triple indirect blocks. A run past the end (a whole block, or the fragment run a
  short file ends in) is copied to a free run of the same length in a kept group, and the
  pointer that named it is rewritten: in the dinode, or in the indirect block, which itself
  moves when it lies past the end. Whole blocks come from the kept groups' free maps; fragment
  runs are packed into blocks broken for them, tightest fit first, and a broken block's unused
  tail stays free.
- **Inodes.** Every allocated inode in a group that goes is copied into a free slot of a kept
  group (never 0, 1 or 2), with its group's `cs_nifree` and `cs_ndir` kept in step. Inode
  numbers change, so every directory's entries are rewritten through the old-to-new map:
  hard links, `.` and `..` included, since all of them are directory entries.
- **Metadata.** The new last group's free map ends at the new size (`cg_ndblk`, `cg_ncyl`, its
  rotors reset); the cylinder summary is cut to the groups kept and the fragments it gives up
  are freed (HP-UX's roomier summary keeps its size); every changed group is recounted with the
  same rules the grower checks against `fsck` (`Cg::recount`); and the superblock gets the new
  `fs_size`, `fs_dsize`, `fs_ncg`, `fs_ncyl`, `fs_cssize`, totals summed from the kept groups,
  and an `fs_cgrotor` inside the volume, in every kept copy and the primary.

## NetBSD's WAPBL journal

A NetBSD volume mounted with `-o log` keeps a WAPBL journal, which its superblock records at
`fs_journal_version` (byte 864): at the end of the partition, or inside the volume as an inode
no directory names (`fs_journallocs[3]`). The journal must be contiguous and is found by its
block address, so moving it piecemeal would break it. On a clean volume it holds nothing, so a
shrink drops it instead: the journal inode and its blocks are freed and the superblock record
is cleared, and NetBSD makes a new journal at the next mount with `-o log` (checked on NetBSD 11
for SPARC). `fsck` counts that inode as reached from the superblock, not as an orphan.

## Order and memory

Nothing is written until the whole shrink is planned: the copies, the rewritten indirect and
directory blocks, and the new inode slots are worked out against in-memory copies of the kept
groups' headers and inode tables. A shrink that does not fit, or meets something below, is
refused with the volume untouched. Then the writes go so that live data is never overwritten:
the copies into what was free space, the rewritten blocks, the inode tables, the group headers,
the summary, the superblock copies and the primary last. A directory or indirect block that
moved is read from its old place until its copy lands.

Memory is the kept groups' headers and inode tables (about 37 MB for a 1.4 GB Solaris root),
the rewritten blocks, and one block of data at a time.

## Refused

- UFS2 (64-bit pointers, 256-byte inodes, external attribute blocks, lazily initialised tables).
- A Solaris volume with an embedded UFS log (`fs_logbno`): mount it once without logging.
- An ACL shadow inode or attribute directory in a group that goes: they are named by inode
  number from other inodes, not from directories.
- A cylinder summary past the new end (a 4.4BSD volume whose `growfs` moved it there).
- More to move than the kept groups have free blocks or inodes for.

## The floor

`ufs_shrink_floor` gives the smallest size a shrink reaches, from the cylinder summary and one
group header, without walking inodes. Whole groups are dropped while the free blocks and inodes
left can take in what they hold, then the last kept group is cut a block at a time from its end.
A margin of one fragment in fifty, plus two blocks, covers fragment runs that need a block of
their own. Resize Image takes it through `crate::fs::shrink_floor_for`. The backup, convert and
inspect minimums stay at the last used fragment (`last_data_byte`), since they copy a volume
without moving anything in it.

## Checked

`crates/fs-unix/src/ufs_resize_tests.rs` shrinks every flavour in both byte orders with blocks,
fragments, indirect blocks, symlinks and whole directories in the groups that go; the contents
read back the same, our `fsck` is clean, every group's derived tables match its free map, and
the shrunk volume grows back. On real disks (2026-12-30) HP-UX 9 (82 to 49 groups), Solaris 8
SPARC (90 to 75), NetBSD 11 SPARC (10 to 5), NeXTSTEP 3.3 SPARC (1000 to 170) and Solaris 2.5.1
PowerPC (242 to 76) shrank with every file byte-identical and the same owners, modes and times.
