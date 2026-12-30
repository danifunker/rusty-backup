# Growing disks: what grows, what DiskDB can call, and what is left

Written 2026-12-25, for DiskDB (`DiskDB_MiSTer`), which installs hard-disk images on a MiSTer and
can make a disk bigger as it does. DiskDB links this repository's MIT crates from crates.io, never
the AGPL app, so everything it needs is in `crates/`.

## 1. What landed

| Part | Crate (version) | Public API | Covers |
|---|---|---|---|
| Logical partitions | `part-tables` 0.4.0 | `mbr_logical::resize_logical_partition(file, partition_offset, new_size_bytes, disk_size_bytes, log_cb)`, `plan_logical_resize` | The last logical partition of an MBR extended partition: its EBR, the link in the EBR before it, the extended entry. Boot code and disk signature untouched; CHS ends move only when the old ones fit a common geometry. Refused before any write when another logical or a primary follows. |
| UFS | `fs-unix` 0.3.8 (0.3.9 adds UFS2) | `ufs_resize::resize_ufs_in_place(file, partition_offset, new_size_bytes, log_cb)`, `plan_ufs_grow`, `ufs_grow_blocker`, `ufs_size_limit`, `ufs_superblock_is_stale` | UFS1 in three shapes and both byte orders: 4.3BSD static groups (SunOS 4.0, NeXTSTEP), Tahoe dynamic groups (SunOS 4.1, Solaris SPARC / x86 / PowerPC), 4.4BSD (NetBSD, OpenBSD, FreeBSD UFS1); and UFS2 (FreeBSD), check-hashes included. |
| Labels for UFS | `part-tables` 0.4.0 | `sun::resize_label`, `bsd::resize_label`, `solaris_x86::resize_geometry`, `mbr_logical::resize_primary_entry`, `next::grow_geometry`; NeXT slots through the existing `next::set_partition_extent` / `write_copies` | The label's slices, its whole-disk slice (`c`, slot 2, backup), its geometry (Sun `ncyl` / `pcyl` and the ASCII `cyl N`; BSD `d_secperunit` / `d_ncylinders`; NeXT `d_ncylinders`, which NeXTSTEP's driver bounds I/O by; Solaris x86 `pcyl` / `ncyl` and the MBR entry that hosts it). |
| OpenVMS | `fs-dec` 0.1.3 | `ods::resize::resize_ods_in_place(file, partition_offset, new_size_bytes, log_cb)`, `ods_grow_blocker`, `ods::shrink::ods_shrink_floor`; `OdsFilesystem::check` (also through `Filesystem::fsck`) | ODS-2. A read-only check first, then the grow or the shrink (which moves data). |
| UFS check | `fs-unix` 0.3.8 | `ufs_fsck::fsck_ufs` | Now reserves the cylinder summary where a 4.3BSD-family fsck does, and reports a swap slice over an old file system as one finding. |

`rb-cli resize-image` and the Resize Image wizard offer all of it; `rb-cli resize IMG@N` does the
file system alone. In the app, Sun and BSD labels are now editable for moves and resizes (the
editor used to refuse them), a swap slice of a Sun, BSD or Solaris label moves in the label
without its contents being copied, and `--part N` takes the `idx` `rb-cli inspect` prints.

Every function writes nothing until every refusal has been decided, holds only metadata in memory
(a group header, a summary area, a bitmap block), and never writes the new free space, so a
sparse image stays sparse.

## 2. How DiskDB grows each disk

The order is always: grow the image file (sparse), rewrite the table, grow the file system.

| Disk shape | Calls |
|---|---|
| NT on ARC (FAT system partition, NTFS in the last logical) | `mbr_logical::resize_logical_partition`, then `fs_pc::ntfs::resize_ntfs_in_place` and `ntfs::ensure_backup_boot_sector` |
| Sun label, UFS slice last | `sun::resize_label` (slot, start, sectors; the slot's start stays on its cylinder), then `resize_ufs_in_place` at the slice's offset |
| NetBSD/sparc (Sun label with a NetBSD label at 128 in the same sector) | `bsd::resize_label` on sector 0, then `sun::resize_label` on the same buffer (it restamps the Sun checksum last), then `resize_ufs_in_place` |
| BSD label (hp300 behind LIF at 1024) | `bsd::resize_label` on the head bytes, then `resize_ufs_in_place` |
| NeXT label | `next::set_partition_extent` and `next::grow_geometry` on the label buffer, `NextDiskLabel::stamp_checksum`, `next::write_copies`, then `resize_ufs_in_place` |
| Solaris x86 VTOC in an MBR | `mbr_logical::resize_primary_entry` (the Solaris partition, when last), `solaris_x86::resize_geometry` and `set_slice` on the label sector, `stamp_checksum`, `write_label`, then `resize_ufs_in_place` |
| OpenVMS (no table) | `resize_ods_in_place(file, 0, new_size, ..)` |
| ProDOS `.2mg` (Apple IIgs) | `dsk_apple::twomg::resize_twomg_container(file, new_len)` (it moves the comment and creator chunks), then `fs_apple2::prodos::resize_prodos_in_place` at the header's `data_offset`; shrink in the other order |
| FAT on MBR, AHDI or bare (MSX Nextor, ao486, ZX Next, Atari ST) | offer sizes up to `fs_pc::fat::fat_grow_limit(file, offset, cap)`, `cap` = `Some(32766)` on an AHDI disk (TOS reads no more clusters); the table, then `resize_fat_in_place` |
| Human68k on an X68000 SASI / SCSI disk | offer sizes up to `fs_pc::human68k::human68k_grow_limit`; the X68k table, then `resize_human68k_in_place` |

Swap that follows the grown slice: move its slot to start right after the new end, keeping its
size; nothing in it needs copying (Sun, BSD and Solaris swap has no header). Linux swap (MBR type
0x82) is the exception: it keeps a signature page.

## 3. The DiskDB disks

Checked here: our own fsck before and after, every file and symlink byte-identical (`rb-cli tar` of
the volume before and after), a byte comparison of each UFS volume showing only superblocks, group
headers and the summary changed, and the real operating system where we have it in an emulator.

| Disk | Grown | Our fsck | Real OS check | Ready for a MiSTer boot test |
|---|---|---|---|---|
| `mister-decalpha/Windows/AlphaNT4_2GB.zip` | 2 GB to 4 GB, NTFS in logical 5 | clean (the source was not shut down cleanly: `$LogFile` has transactions to replay, before and after) | none (no NT emulator here) | Yes. Let NT run chkdsk once. |
| `rs6000_mister/NT4_ppc_arc.img.zip` | 2 GB to 4 GB, NTFS in logical 6 | clean | none | Yes |
| `MiSTer_Sun/.../Sun-2-1g-SunOS_4.img.zip` | 1 GB to 2 GB, `/usr` (slot 6); two `/usr` symlinks moved for the summary | clean | Solaris 9 cannot read SunOS 4.0's static-group format (its fsck rejects the original too) | **No.** A Sun-2 addresses 1 GiB at most (its SCSI drivers send six-byte commands, 21-bit block numbers), and this disk is already 1 GiB. DiskDB should cap Sun-2 disks at 1 GiB. |
| `MiSTer_Sun/.../Sun3-SunOS4_11_with-Bash.img.zip` | 1 GB to 2 GB, slot 6 (`/usr`); two symlinks (`/usr/boot`, `/usr/ucbinclude`) moved for the summary | clean | Solaris 9: every phase clean, but see the last-group note | Yes; run SunOS's own `fsck -n` first |
| `MiSTer_Sun/.../sol8-ss20.zip` | 2.8 GB to 4 GB, slot 7 (`/home`) | clean | Solaris 9: fsck clean, a 64 MB write into the new space, fsck clean again | Yes |
| `MiSTer_Sun/.../NeXTSTEP3-3-SPARC_Sun_FIrmware.zip` | 2,097,152,000 bytes to 2 GiB at most, the only partition (`/`), 1000 to 1024 groups | clean | NeXTSTEP 3.3 (68k, in Previous): fsck clean at 2 GiB; at 4 GiB it stops with CANNOT SEEK (see the 2 GiB note) | Yes, but it gains only about 50 MB |
| `MiSTer_Sun/.../netbsd11.zip` | 2 GB to 4 GB, `a`, swap `b` moved | the one orphan inode the source already has, no more | none (no NetBSD emulator here) | Yes |
| `hp9k715-mister-images/385-NetBSD92.zip` | 640 MB to 2 GB, `a`, swap `b` moved | clean | none | Yes |
| `rs6000_mister/Solaris_ppc.zip` | 2 GB to 4 GB, `s0`, swap `s1` moved, Solaris MBR partition and VTOC geometry grown; seven small files moved for the summary | clean | none (little-endian UFS; the Solaris 9 oracle is SPARC) | Yes |
| `mister-decalpha/VMS62_2GB_20261108.zip` | 2 GB to 4 GB, storage bitmap moved into the new space | clean (new checker) | none (no Alpha emulator here) | Yes, see section 4 |
| `mister-decalpha/VMS73_2GB_20261108.zip` (also offered) | 2 GB to 4 GB, storage bitmap moved | clean | none | Yes, see section 4 |
| `mister-decalpha/VMS84_4GB_20261108.zip` (also offered) | 4 GB to 8 GB, inside the preallocated bitmap | clean | none | Yes, see section 4 |

Growing is not finished until each system has checked and booted its disk on a MiSTer:
`chkdsk` on NT, `fsck -n` on SunOS / Solaris / NetBSD / NeXTSTEP, `ANALYZE/DISK_STRUCTURE` on
OpenVMS.

**The Sun-3 swap slice.** Its second partition reported 1993 errors because it is swap written
over a small UFS: the superblock survives (a 7 MB file system in a 63.5 MB slice, which is what a
SunOS install leaves behind after running its miniroot from the swap slice), but group 0 and
the root directory are gone. The checker now reports it as one finding (`Cg0Missing`), Resize Image
treats such a slice as raw, and the grower refuses it.

**2 GiB.** NeXTSTEP 3.3 and SunOS 4.x seek their raw disks with a 32-bit signed `off_t`. On the
NeXTSTEP disk grown to 4 GiB, NeXTSTEP mounted the volume but its fsck stopped at the last
group's superblock with "CANNOT SEEK". The grower now refuses to take a 4.3BSD-static or SunOS
4.1 volume past 2 GiB (`ufs_size_limit` says so up front), which leaves the NeXTSTEP disk about 50
MB of room and the Sun-2 and Sun-3 `/usr` slices at 1.9 GiB on 2 GiB disks; a bigger SunOS disk
needs its new space as a new slice.

**The last group's cylinder count.** SunOS 4.1's `newfs`, like 4.3BSD's, gives the last group
`cg_ncyl = ncyl % cpg`, which is 0 when the cylinders divide evenly; Solaris's fsck calls that
impossible (it refuses the untouched Sun-3 `/usr` for that reason alone, and says "file system
state in superblock is wrong" of every SunOS 4 volume). The grower writes the rule the volume
already uses, read off its last group, so the grown Sun-3 `/usr` again ends on a group with 0
cylinders, as SunOS's own fsck expects. Solaris 9 checked a build that wrote Solaris's rule
instead: every phase clean, no duplicates, the summary and maps right.

**The summary rule.** SunOS, Solaris and NeXTSTEP's fsck reserve the cylinder summary at group 0's
data start, whatever `fs_csaddr` says; only 4.4BSD fsck follows `fs_csaddr`. A first version moved
the summary on every flavour and Solaris 9 found duplicate blocks; now the summary stays and the
few direct-block runs in its way move instead (`/boot` as a regular file is refused, since a
SunOS boot block lists its blocks), and our own fsck checks the rule. NeXTSTEP 3.3's fsck also passed a NeXT volume grown from 8 to 200 groups, which moved three
directories out of the summary's way; Solaris 9's passed the grown Sun-3 `/usr`, which moved two
symlinks.

## 4. OpenVMS: what is verified and what is not

Read off the three disks (6.2, 7.3, 8.4):

- The volume size is in one place, `scb$l_volsize`. The home block (and its alternates at LBN
  1..9 and 1030..1034) holds the cluster factor, the index-file bitmap and the file limit, none of
  them derived from the size. `INDEXF.SYS` holds nothing size-derived except `BITMAP.SYS`'s header.
- 6.2 and 7.3 size `BITMAP.SYS` to the disk (210 blocks, room for 2.04 GB at 5-block clusters), so
  a grow past that moves it; 8.4 preallocates 65,040 blocks (room for 2 TB at 16-block clusters),
  which is what `SET VOLUME/SIZE` grows into, and there the grow only flips bits.
- `INIT` writes `BITMAP.SYS` contiguous (the contiguous flag is set) and gives the partial last
  cluster to `BADBLK.SYS`. The grower keeps the bitmap contiguous, rounds the new size down to
  whole clusters (so there is no new partial cluster), and leaves the old partial cluster with
  `BADBLK.SYS`.
- The control block's geometry (`scb$l_cylinders`) follows the new device size, as `INIT` would
  write it.

Not verified, because no OpenVMS runs here: whether 6.2's `MOUNT` accepts a volume size smaller
than the device (it should: `BACKUP/IMAGE/NOINITIALIZE` onto a bigger disk makes exactly that
volume), and whether any version checks the control block's geometry against the drive's. The
MiSTer boot test answers both; run `ANALYZE/DISK_STRUCTURE DKA0:` after the first boot.

**Shrink** (`ods::shrink`, for exported copies). Block numbers live outside file headers in four
places, all rewritten: the home block copies (`ibmaplbn`, `altidxlbn`, `alhomelbn`, both
checksums), the alternate index-file header's map (a stale copy of `INDEXF.SYS`'s header, so only
its map is copied over), the storage control block and bitmap, and the Alpha boot block's
`APB.EXE` LBN (offset 488, quadword checksum at 504). `INIT` puts `INDEXF.SYS`'s bitmap, first
headers and alternate header in the middle of the disk (about 1025 MiB on the 2 GB disks, 2155
MiB on 8.4), so any shrink below the middle moves them. Measured floors, which are the used
space: 6.2 520 MiB, 7.3 620 MiB, 8.4 950 MiB. Offline, the 7.3 disk shrunk to 1 GB keeps all
13,024 directory entries byte-identical (only `INDEXF.SYS`, `BITMAP.SYS` and `BADBLK.SYS`
change) and checks clean; booting it is the remaining check.

## 5. Survey: every format we read, and whether it grows

### Partition tables

| Table | Grow a partition | Notes |
|---|---|---|
| MBR | Yes | Primaries move and resize; logicals resize, and the ones after a resized logical move with their EBRs (new). OS/2 LVM's DLAT follows every change (`part_tables::os2_lvm`) |
| GPT | Yes | |
| APM | Yes | |
| Sun | Yes (new) | Moves and resizes; `ncyl` / `pcyl` follow the disk |
| BSD | Yes (new) | Including NetBSD/sparc's inside a Sun label, and hp300's behind LIF |
| NeXT | Yes | |
| Solaris x86 | Yes | The hosting MBR entry and the label's geometry now follow the disk (new) |
| SGI volume header, SGI DkLabel | Yes | |
| Amiga RDB | Yes (new) | Moves and resizes go through the restore-time patcher, on the PART blocks' cylinders; the RDSK's counts follow the disk. The byte work is the crate's `rdb::Rdb::patch_for_restore`, so DiskDB can call it. Checked: a Workbench 1.3 hard file grown from 3 MB to 64 MB, AFFS clean after. PFS3 still refuses to grow past what its existing bitmap blocks cover (the cd32saves fixture by more than about 2 MB). |
| Atari AHDI, X68000 | Yes (new) | The same, through `part_tables::relabel`'s `patch_ahdi` / `patch_x68k`. Checked: an AHDI disk's BGM partition grown from 16 to 56 MiB, FAT clean after. |
| IDEDOS | Yes (new) | `part_tables::idedos::plan_resize`: +3DOS partitions grow and shrink in whole tracks, the XDPB's DSM following (capped where the directory's pointers change width), a free-space entry giving way |
| HP-UX LVM, AIX LVM | Whole PV (new) | Resize Image grows or shrinks the disk as one volume group, moving extents below a new end first; see section 9 |
| Old Apple TS map, PC-98, overlays (OnTrack, EZ-Drive), Xbox, MD | No | Xbox partitions are fixed by the console. |

### File systems

Grow in place today: **HPFS (new)**, **OS-9 RBF (new)**, +3DOS on IDEDOS (new), FAT12/16/32, NTFS, exFAT, HFS (up to its block size's limit; rebuilt past
it), HFS+, ext2/3/4, btrfs, SGI EFS and EFS v1, AFFS, PFS3, SFS, ProDOS, Human68k, QDOS (QXL.WIN),
**UFS1 and UFS2 (new)**, **ODS-2 (new)**. FreeBSD 15.1's `fsck_ffs` passed a FreeBSD UFS1 volume grown from 4 to 32 groups and a check-hashed UFS2 one from 4 to 16.

Three fixes found by growing the MiSTer hard-disk formats with files on them:

- **ProDOS** wrote the extra bitmap blocks a grow needs over whatever followed the bitmap, and left
  them marked free. The bitmap now extends into free blocks or moves to a free run.
- **`.2mg`** was grown as a raw file: the header kept its old size and the volume was never found.
  Resize Image now resizes the container and the volume together.
- **FAT** keeps its cluster size in place, so FAT12 and FAT16 stop at 4,084 and 65,524 clusters,
  and an Atari partition at the 32,766 TOS reads. The grower capped silently while the partition
  took the whole size; Resize Image now refuses past the limit and names it. A big-endian Human68k
  volume was not capped at all and is now refused past 65,524 clusters.

Could grow, roughly in order of value for effort:

| File system | What a grow needs | Effort |
|---|---|---|
| QNX 4 | Extend `/.bitmap` and the root's size fields | small |
| RT-11 | Grow the volume size; directory segments are fixed, so only up to its 65,535-block limit | small |
| Minix | Free up to what its existing zone-bitmap blocks cover; past that the inode table would have to move | small / hard |
| HP-UX HFS | The 4.3BSD static-group grower with HP's superblock; only useful outside LVM | medium |
| XFS | `growfs`: new allocation groups with their headers and B+trees, v4 and v5 (CRCs) | hard. Meanwhile Resize Image grows the partition and says to run `xfs_growfs` in IRIX / Linux (`fs::grown_by_its_os`) |
| JFS2 | `extendfs`: the block map grows and the inline log moves | hard |
| AdvFS, VxFS, APFS | Domain / volume managers of their own | hard |

Do not grow (fixed by design): every floppy format (Apple DOS 3.3, CBM, Atari DOS, TR-DOS, TI-99,
Oric, DragonDOS, RS-DOS, Acorn DFS, UCSD, CP/M, MFS, Lisa, Alto, LIF), read-only images
(SquashFS, cramfs, EROFS, romfs, ISO 9660 and friends), tapes (`dump`, Sun QIC), flash file systems
(JFFS2, UBIFS), cluster and log-structured ones (OCFS2, GFS2, F2FS, NILFS2), and the rest we only
read (ReiserFS, System V / Xenix, extfs, xiafs, UnixWare BFS, OMFS, FATX).

## 6. Could `src/partition/resize.rs` and `editor.rs` move to an MIT crate?

By authorship, yes. Every commit to `resize.rs`, `editor.rs` and `restore_patch.rs` is Dani
Sarfati's (as "Dani Sarfati" and "Dani S"), with Claude as co-author; no one else has touched
them, and the licence audit (`docs/license_audit.md`) lists nothing in them derived from GPL code.
You can relicense them as MIT.

What has to change first is their dependencies, not their licence:

- `editor.rs` edits `PartitionTable`, the app's enum over the crate's labels. The per-scheme
  functions (`apply_mbr_edits`, `apply_gpt_edits`, `apply_apm_edits`, `apply_next_edits`,
  `apply_sun_edits`, `apply_bsd_edits`, `apply_solaris_x86_edits`, `apply_sgi_edits`) only touch
  bytes and `part_tables` types, so they can move as they are; the dispatcher would move with an
  enum of its own in `part-tables` or stay in the app.
- `resize.rs`'s `compute_resize_plan` is pure and moves as is. `apply_resize` calls
  `crate::fs::resize_filesystem_for` and `patch_hidden_sectors_for` (every file system the app
  knows) and `dsk_vm` for VHD footers; in a crate it would take the file-system step as a
  callback, so DiskDB passes the resizers it links.
- `restore_patch.rs`'s patchers (Sun, NeXT, SGI, RDB, AHDI, X68k, APM-TS) are byte-level and would
  move the same way; they are also what the RDB, AHDI and X68k editors above need.

DiskDB's own small Apple-map resizer could then be replaced by `apply_apm_edits`.

## 7. What moved into crates, and the second round of growers (2026-12-26)

- `part_tables::edit` is the table editor (`apply_edits` over an `EditTarget` the caller maps its
  parsed table to); `part_tables::relabel` is the label patcher set (Sun, NeXT, SGI, RDB, AHDI, X68k,
  APM-TS). `src/partition/editor.rs` keeps only the validation and the mapping.
- `part_tables::mbr_logical::plan_logical_relayout` rebuilds the EBR chain from a layout, read
  before any data moves; a moved EBR carries the rest of its track (OS/2's DLAT) along.
- `part_tables::os2_lvm`: OS/2 LVM keeps each partition's start and size, and the disk's cylinders,
  in a CRC'd DLAT sector at the end of each table track. A Warp 4.5 disk whose MBR changed and DLAT
  did not stops at boot with "OS/2 is unable to operate your hard disk".
- `fs_hpfs::resize::resize_hpfs_in_place`, `fs_8bit::os9::resize_os9_in_place`, and PFS3's bitmap
  extension (`pfs3_extend_bitmap`, new BM / MI blocks from free reserved blocks). PFS3's
  `rblkcluster` counts 512-byte sectors, not reserved blocks (the cd32saves volume shows it); the
  formatter wrote 1 and now writes `resblksize / 512`.
- `fs_pc::fat::patch_bpb_hidden_sectors` no longer touches NTFS: it rewrote the boot sector first, so
  the NTFS patcher skipped the backup copy, and a moved and resized NTFS partition failed its check.
- Not grown, and why: ADFS hard discs (adding zones moves the map to the new middle zone, which
  holds data, and RISC OS 3.10 on the Archie core reads at most 512 MB), Atari 8-bit hard disks
  (no APT table reader, and SpartaDOS / MyDOS are read-only here), ANDOS (detected only).

## 8. Systems whose own OS finishes the grow, and the MiSTer core review (2026-12-26)

Resize Image grows the partition around a filesystem we cannot grow when the filesystem's own OS
can (`fs::grown_by_its_os`), and names the command: XFS (`xfs_growfs`, IRIX 5.3 and later) and
AdvFS (`mount -u -o extend`, Tru64 5.1B). It never shrinks them.

Hard-disk cores on the MiSTer wiki's computer list, and where each stands:

| Core | Disks | Grow |
|---|---|---|
| SGI Indy | IRIX 5.3 EFS; XFS on 5.3 / 6.x | EFS in place; XFS by `xfs_growfs` after the partition grows |
| IBM RS/6000 7248 | AIX 4.3.3 / 5.1 rootvg (JFS in AIX LVM); NT 4, Solaris, OS/2 for PowerPC | rootvg's PV grows and shrinks offline (new, section 9), since `chvg -g` is 5.2+; the filesystems then grow with `chfs` in AIX. The others grow |
| HP 9000/715, /385 | HP-UX 10.20 / 11.11 (LVM + VxFS, `/stand` HFS); NetBSD | vg00's PV grows and shrinks offline (new, section 9), up to the extents `vgcreate -e` allowed (2500 on the 11.11 disk, 5120 on 10.20's); then `lvextend` and `extendfs` in HP-UX. NetBSD grows |
| DEC AlphaStation 200 | OpenVMS, NT 4, FreeBSD, Tru64 UFS / AdvFS | All but AdvFS in place; AdvFS by Tru64 itself |
| Symbolics XL1200 | FEP | In place (new) |
| Sun-2 | SunOS 4.0 | No: the Sun-2 addresses 1 GiB and the disks are already that size |
| Archie, Atari 800, BK0011M, 3B1, Apple III, Lisa, BBC, SAM, TI-99, UKNC, Soyuz-Neon | small disks | Skipped: 512 MB or less |

## 9. AIX and HP-UX volume groups (2026-12-26)

Resize Image treats a disk holding one AIX or HP-UX volume group as one volume: the wizard shows a
single row for the volume group, whose smallest size is every extent in use plus the metadata, and
the engine (`part_tables::lvm::{aix,hpux}::resize_pv`) does the rest.

- **Shrink.** Extents past the new end move into free ones below it, in (LV, logical extent)
  order, each landing after its LV's previous extent when that slot is free, else in the first hole
  that takes the rest of the LV. Data is copied before any metadata changes, so a stop part-way
  leaves the old map in force. AIX's boot image (`hd5`, found by the IPL record and the PReP
  entries by its sector) and HP-UX's contiguous LVs (boot, root, swap, dump) never move.
- **Grow.** The new extents are free: `chfs -a size=+N /fs` in AIX (it extends the LV too), or
  `lvextend` then `extendfs` in HP-UX. AIX caps a disk at 1016 partitions times the `chvg -t`
  factor (7.9 GiB with rootvg's 8 MiB partitions); HP-UX at the extents per disk `vgcreate -e` set.
- **AIX on disk.** Both VGDA copies (header and trailer stamp bumped together), the partition count
  in the PV header, the bad-block pool at the end of the disk (`reloc_psn` in the LVM record moves
  with it). A stale partition (VGSA bit) or a relocated bad block refuses the resize.
- **HP-UX on disk.** Both LVM records (8 KiB and 72 KiB): last PSN, data length, bad-block pool
  start and length, and the defect-directory size (one entry per 8 MiB, less one); both VGDA copies
  with the PV entry's extent count and pool length, and 11.x's trailer checksum (the 32-bit words of
  the copy sum to zero; 10.20 keeps none). pvcreate's rule, read off three disks: as many extents as
  fit with a pool at least the defect directory's size.
- **Verified** on HP-UX 11.11 under QEMU (B160L): a data VG grown from 1000 MiB to 1.5 GiB, then
  `lvextend` + `extendfs -F vxfs` into it; shrunk to its floor with every extent moved, `fsck` clean
  on the HFS and VxFS LVs and their files unchanged; and the 8 GiB `vg00` boot disk grown to 9.5 GiB,
  `lvol3` (root, contiguous) extended into the new space, rebooting cleanly. And on AIX 5.1 on the
  MiSTer RS/6000 7248 core: a 4 GB rootvg shrunk to 991 MB (floor + 100 MiB, 176 partitions moved)
  boots to CDE with `lsvg` showing no stale partitions, `fsck` clean and every file under
  `/usr/bin` and `/usr/lib` readable; grown to 2 GB, `chfs -a size=+400M /usr` takes the new space.
  AIX 4.3.3 on the same core: its 4 GB rootvg shrunk to 3,727 MiB (floor + 100 MiB) boots, `lsvg`
  shows 465 partitions with none stale, every file under `/usr/bin` and `/usr/lib` reads, and
  `chfs` grows `/var` into the free partitions. HP-UX 10.20 on the MiSTer HP 715 core (its VGDA
  carries no checksum): `vg00` grown from 4 to 6 GB boots to HP VUE, `vgdisplay` shows 1535
  extents with 512 free, and a 1.5 GB HFS LV made in them takes `/usr/bin` and checks clean.
- AIX 5.1's LVM record carries version 8 where 4.3.3's carries 1, over the same layout; the detector
  took only 1, so AIX 5.1 disks read as their PReP MBR until now.

ODS-2 shrink, a later fix: VMS 6.2's ANALYZE flagged a shrunk volume whose size was not a whole
number of clusters (CHKSCB, ALLOCCLR, FREESPADRIFT); 7.3 and 8.4 check neither. The volume now
ends the way INIT ends it: `volsize` is the device's block count, the last partial cluster belongs
to BADBLK.SYS, and the control block's cylinders cover the whole volume. A 6.2 disk shrunk to
622.7 MiB checks clean.

AIX LVs shrink too (2026-12-26, later). The volume groups were stuck near their LVs' size: AIX
4.3.3's rootvg holds 720 MB of data in 3.6 GB of LVs. When a shrink cannot reach its size with
free partitions alone, each JFS LV is trimmed first (`fs_unix::jfs1_trim`): every allocation group
after the last one holding data or an in-use inode is dropped, at a whole map page, rewriting only
the superblock size (both copies) and the global header of `.inodemap` and `.diskmap`. Then the LV
loses its tail partitions (`part_tables::lvm::aix::shrink_lv`: both VGDA copies and the LV control
block's size at byte 208), and paging space goes to 64 MiB. AIX 4.3.3: `/` 1016 -> 128 MiB, `/usr`
2344 -> 784 MiB, disk 4 GB -> 1,119 MB; checked on the RS/6000 core with `fsck -n`, a read of every
file, and `chfs` growing the trimmed `/usr`. AIX 5.1 (its LVs already tight): 831 MB, paging cut.
A JFS that holds data in its last groups (no relocation yet) keeps its size.

HP-UX LVs shrink too (2026-12-27). VxFS spreads files over the whole volume, so its tail is never
empty: `fs_unix::vxfs_edit::trim::shrink` moves every run past the new end into free runs below it
(largest first, each whole), rewrites the pointers where each record or indirect block now sits,
then the maps, AU states, superblock and its backups, and device record (facts in
`docs/vxfs-layout4-write-notes.md`). Each VxFS LV keeps 10% of what it holds (16 MiB at least),
since HP-UX 11.11 cannot grow a mounted VxFS without OnlineJFS. The MiSTer HP 715's 8 GB 11.11 disk
(3 GB of data) goes to 4.4 GB: `/opt` 2924 -> 2104 MiB with 19,349 runs moved, `/usr` 2224 -> 1220,
`/var` 756 -> 276, `/` 200 -> 104. HP-UX 11.11's `fsck -F vxfs -o full -n` passes on all of them,
they mount, and every file reads back identical. Swap and the HFS `/stand` keep their size. The
disk itself does not boot under QEMU (its boot data names the 715's SCSI path), shrunk or not, but
on the MiSTer HP 715 core the 4.4 GB disk boots to the CDE login, its boot-time VxFS checks clean.

### Each logical volume on its own (2026-12-27)

Resize Image lists a volume group's LVs under the group's row, each with Keep, Fill, Minimum or
Custom, in every front end (they are ordinary wizard rows), and `rb-cli resize-image --lv
NAME=SIZE` takes them by name or mount point (`--lv hd2=1500M --lv /var=fill`). Shrinks run before
the physical volume's resize and grows after it, so a grow can use extents the bigger disk adds.

- **Extents** (`part_tables::lvm::pv_resize::plan_grow`): a grow takes free extents right after the
  LV's last one, then the first hole that holds the rest. HP-UX's contiguous LVs (boot, root, swap,
  dump) take the extents right after their last: other LVs' extents there move to free ones, and a
  contiguous LV in the way (swap, dump, or `/` with its data) moves whole to a free run, copied
  first, with the LIF `LABEL` taking its new start; only `LABEL`'s boot LV never moves.
  `LABEL` holds the boot, root, swap and dump LVs' start and size (KiB, words 5, 9, 13, 17), which
  `lvlnboot` writes; every resize now keeps the sizes in step (`hpux::relabel`). AIX raises an
  LV's maximum (`chlv -x`, the LVD word at 4) and the control block's size with it.
- **AIX JFS grow** (`fs_unix::jfs1_trim::grow`): new allocation groups with zeroed inode tables,
  reserved in the disk map. Each map page's header keeps per-group free counts and a 4-ary max-tree
  over its bitmap (leaves of 64 bits: version 0 the longest free run inside one byte in unary,
  version 1 the longest run as a count). AIX 4.3.3's own `chfs` on the same volume writes the same
  86 map pages byte for byte. A map file past eight pages goes through one indirect page that
  lists every page (the direct words stay filled), and takes the first free slot of `.indirect`'s
  table (its second page, from word 65) as `0x80000000 | address`, the slot number stored in the
  inode before that address: what AIX's own `chfs` wrote when it took `/var`'s disk map from 8 to
  15 pages. (AIX's `vind` word is otherwise a stale cache index; files share values.)
- **HP-UX VxFS grow** (`fs_unix::vxfs_edit::trim::grow`): new allocation units marked wholly free
  in `IFEAU`, the extent map (both copies) and AU summary extended with a new extent, then the same
  size commit as a shrink. The free-extent vector counts a run of free AUs as its aligned
  power-of-two pieces, buddy-style (HP-UX's `fsck` says "free extent vector incorrect" otherwise;
  the shrink had only passed because its runs happened to align).
- **HP-UX HFS grow**: the UFS grower's 4.3BSD static-group path under HP's magic. HP's `mkfs`
  sizes the cylinder summary for many more groups than it makes, so it grows in place.
- **Verified.** HP-UX 11.11 (QEMU, the disk `vgimport`ed): the MiSTer's 4.4 GB disk to 6 GB with
  `/stand` 300 -> 500 MiB (swap moved out of its way), swap 256 -> 512, `/` 104 -> 400 (contiguous,
  74 extents moved aside), `/home` 20 -> 964 MiB: `fsck -F vxfs -o full` and `fsck -F hfs` clean on
  every LV, `/` still strict/contiguous, 800 MB written to the new `/home`. AIX 4.3.3 on the
  RS/6000 core: 1.1 to 2 GB with `/` 128 -> 200 MiB, `/usr` 784 -> 1504, paging 64 -> 128, `/var`
  8 -> 56: boots to CDE, `df` and `lsvg -l` show the new sizes, paging active at 128 MB.
- **On the hardware cores (2026-12-27, later).** HP-UX 11.11 on the MiSTer HP 715: the 7 GB disk
  (`/stand` 1000 MiB, `/` moved whole, swap moved, `/var` 776, `/home` 964) boots; `bdf`, `swapinfo`
  and `lvlnboot -v` show every new size and the moved root and swap; 500 MB into the new `/var` and
  700 MB into the new `/stand`; after a reboot every boot-time check reads OK. (The first boot
  replayed the VxFS logs of five LVs, including untouched ones whose contents are byte-identical
  to the 4.4 GB disk that booted clean, and never again.) AIX 5.1 on the RS/6000 core: 831 MB to
  2 GB with `/` 16 -> 400 MiB and `/var` (512-byte fragments) 16 -> 200 MiB, both of whose maps
  went indirect, `/usr` and `/opt` grown too: `df` shows them, both fill to 96% and `fsck` is
  clean. HP-UX 10.20 (QEMU `fsck`, then the HP 715): `/stand` 48 -> 200 MiB with swap moved and
  grown to 768 MiB, boots; `bdf`, `swapinfo` and `lvlnboot -v` show both, 130 MB fills `/stand`
  to 97%, and it shuts down clean. Its `/` is VxFS layout 3, which section 11 now resizes too.

## 10. BeOS BFS (2026-12-28)

BFS keeps its block bitmap at blocks 1 onward with the journal straight after it, and every inode
has to sit past the journal's end (Haiku's `Volume::IsValidInodeBlock`; the journal must also stay
in allocation group 0). `fs_unix::bfs_resize` therefore leaves the journal's end where it is: a
grow hands the head of the journal to the bitmap, a shrink gives the bitmap's tail back to the
journal. No file, inode or directory moves. The volume must be cleanly unmounted (`CLEN` and an
empty journal), since the journal's old contents are overwritten. A shrink stops at the last used
block. Haiku's own resizer (`ResizeVisitor.cpp`) moves files out of the way to keep a full
journal; that is the route past this limit, and it was not needed for the BeBox.

**The limit is the journal BeOS needs, not BFS.** On the MiSTer BeBox core (BeOS 5.0.3 PPC, a
bare big-endian volume with 1 KiB blocks and the stock 2,048-block journal):

| Volume | Bitmap / journal blocks | Boots |
|---|---|---|
| 2,048 MiB | 256 / 1,824 | yes, and takes 300 MB of new files (Tracker duplicate of the whole disk); fsck clean after, BeOS kept the journal where we put it |
| 4,096 / 4,352 / 6,144 MiB | 512 / 1,568, 544 / 1,536, 768 / 1,312 | yes (4,352: a 90 MB duplicate too) |
| 8,160 / 8,200 MiB | 1,020 / 1,060, 1,025 / 1,055 | yes |
| 8,320 / 8,424 / 8,448 MiB | 1,040 / 1,040, 1,053 / 1,027, 1,056 / 1,024 | no: boot logo, then a blank desktop, nothing written |
| 8,200 MiB, journal cut to 1,030 | 1,025 / 1,030 | no |

The last row separates the two: same size, shorter journal, hangs. So the resize keeps at least
1,536 journal blocks (`MIN_LOG_BLOCKS`, three quarters of BeOS's stock journal), which puts a stock
1 KiB-block volume's ceiling at 4,352 MiB. A volume whose journal is already shorter than that keeps
its own length (it booted with it), so it resizes only within its last allocation group or down.
A restore to a bigger disk stops the volume at the ceiling and leaves the rest of the partition
unused; Resize Image and `rb-cli resize` refuse a size past it. A volume that was not unmounted
cleanly is not resized, and its backup is not trimmed, since its bitmap may lag its journal. A 2 GiB filesystem inside an 8,448 MiB disk image boots,
so the core's SCSI disk and BeOS's driver handle the bigger device.

The BeOS Deskbar freezes when its Applications submenu opens, on the original 256 MiB disk as
well as the grown ones; that is the core or BeOS, not the resize. `shutdown` from Terminal (with
Kill Application for the Deskbar) still unmounts cleanly.

## 11. HP-UX 10.20's VxFS layout 3 (2026-12-29)

HP-UX 10.20 roots are VxFS disk layout 3. Its superblock, structural inodes (fileset headers,
IAU, inode lists, CUT, OLT, device record, log, typed-extent map, the `IFEAU` free-AU map,
label and AU summary, with their replicas) and primary fileset sit where layout 4's do, so the
layout-4 grow and shrink (`fs_unix::vxfs_edit::trim`) take it unchanged:
`VxfsEditor::open_for_resize` accepts layouts 3 and 4. File edits stay layout 4 only, since no
layout-3 edit has been checked against HP-UX.

**Every saved copy of the 10.20 disk had a dirty `/`** (`fs_clean` 0x3c, not 0x5a): they were
imaged from systems that were never shut down, and HP-UX 11.11's `fsck -F vxfs` finds no log it
can replay on them, so a full check reports orphans and stale directory entries. One clean
`shutdown -h` on the HP 715 core marks it clean, and the same full check then passes. Shut a disk
down before resizing it.

Checked: a 64 MiB layout-3 volume HP-UX 11.11's `mkfs -o version=3` made
(`tests/fixtures/vxfs/hpux1111_lab3_1k.img.zst`) grown to 160 MiB and shrunk to its 34 MiB
minimum passes `fsck -F vxfs -o full -n`, mounts, and reads back the same files. The 10.20 disk,
4 GB with `/` 3.4 GiB (1.4 GB used), shrunk to 2.1 GiB with `/` at 1,600 MiB (7,531 runs moved,
swap and `/stand` kept), passes the same check under QEMU, then boots on the HP 715 core: `bdf`
and `lvdisplay` show the new `/`, 150 MB written fills it to 97% and reads back, and it shuts down
clean.

## 12. UFS shrinks, and a Solaris x86 partition that follows the disk down (2026-12-30)

`resize_ufs_in_place` now shrinks UFS1 too, moving blocks and inodes out of the groups that go
(`docs/ufs_shrink.md`); `ufs_shrink_floor` is its smallest size. `part_tables::edit` fits the
Solaris MBR partition and its VTOC geometry to the disk's end in both directions now, so a shrunk
Solaris x86 or PowerPC disk no longer keeps a partition that runs past it, and Resize Image
rewrites that label once the disk has its new size. An SGI volume header's swap slot and VOLUME
slot follow a new disk size too (`part_tables::sgi::fit_to_disk`).

NTFS shrinks in place the same way (`docs/ntfs_shrink.md`): `resize_ntfs_in_place` moves the
clusters past the new end below it, and `$BadClus:$Bad` now follows the volume's size on both
a grow and a shrink. `ntfs_shrink_floor` is its smallest size.

## 13. Domain/OS disks (2026-12-30)

An Apollo Domain/OS disk with one logical volume now grows and shrinks as a whole, in Resize
Image's volume-group row: the PV label, the volume and the reserved tail (diagnostic area and
badspot list) move together, in whole cylinders, up to 2 GiB. A shrink moves the volume's
files and its mid-volume structures (VTOC buckets, VTOCE blocks, the BAT) below the new end;
the zones are rebuilt for the new size. See `docs/domain_os_editing.md` § Resizing.
