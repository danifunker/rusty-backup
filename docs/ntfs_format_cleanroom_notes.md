# Clean-room NTFS formatter — provenance & geometry notes

This document records where every structure the NTFS formatter
(`src/fs/ntfs_format.rs`) writes was derived from, so the clean-room
provenance is auditable, and documents the supported geometry and the
cluster-size-by-volume-size defaults.

## License discipline

`mkntfs` (ntfsprogs / ntfs-3g) is GPL-2-only and is **not** license-compatible
with this project's AGPL-3.0. Therefore **no `mkntfs.c` / `ntfs-3g` source was
read or translated**. The formatter was written from:

- The public NTFS on-disk format documentation (the Linux-NTFS project /
  flatcap.org "NTFS Documentation" by Richard Russon & Yuval Fledel) — a spec,
  not GPL code: BPB layout, `FILE` record header, attribute headers, the
  mapping-pairs (runlist) encoding, `$STANDARD_INFORMATION`, `$FILE_NAME`,
  `$DATA`, `$BITMAP`, `$INDEX_ROOT` / `$INDEX_ALLOCATION`,
  `$SECURITY_DESCRIPTOR`, `$VOLUME_NAME` / `$VOLUME_INFORMATION`.
- Microsoft's published NTFS boot-sector / BPB field documentation.
- **Black-box observation of `mkntfs` *output*** (not its source): images were
  formatted at many `-s`/`-c` geometries and their on-disk *result* inspected
  with `ntfsinfo` / `hexdump`. Observing output is not deriving from source.

The geometry-dependent backbone (boot sector / BPB, `FILE` record headers,
runlists, update-sequence/fixup arrays, the cluster and MFT bitmaps, `$MFTMirr`,
the root directory index) is **synthesised parametrically** from the geometry.
No raw bytes are lifted from a `mkntfs`-produced image for any of it.

## Data tables (geometry-independent) — `src/fs/ntfs_tables.rs`

These are *data*, not code, and do not change with sector/cluster size. They are
reproduced verbatim from observed `mkntfs` output and the published tables:

| Table | Source / provenance | Why it is geometry-independent |
|-------|---------------------|--------------------------------|
| `ATTRDEF` (`attrdef.bin`, 2560 B) | The fixed Microsoft `$AttrDef` attribute-definition table. | Same on every NTFS volume regardless of geometry. |
| `UPCASE` (`upcase.bin`, 131072 B) | The standard Unicode uppercase mapping (`$UpCase`), 65536 UTF-16 code units. | Unicode case folding does not depend on disk geometry. |
| `SECURE_SDS` (`secure_sds.bin`, 262396 B) | The standard `$Secure:$SDS` security-descriptor stream mkntfs writes. | Byte offsets/ids within the stream, not clusters. |
| `ROOT_SECDESC` (`root_secdesc.bin`, 4140 B) | Root directory `$SECURITY_DESCRIPTOR` value. | A self-relative SD; contains no cluster references. |
| `SEC_DESC_100` | Standard 100-byte resident `$SECURITY_DESCRIPTOR` for the metafiles that carry their own descriptor. | A self-relative SD. |
| `SECURE_SDH_IDXROOT` / `SECURE_SII_IDXROOT` | `$Secure` `$SDH`/`$SII` `$INDEX_ROOT` values. | Index over security ids/hashes → `$SDS` byte offsets. |
| `UPCASE_INFO` | `$UpCase:$Info` (a CRC of the `$UpCase` table). | A checksum of `UPCASE`, geometry-independent. |
| `EXTEND_I30_IDXROOT` | `$Extend` directory `$I30` `$INDEX_ROOT`. | MFT-reference index, no cluster references. |
| `$Quota`, `$ObjId`, `$Reparse` | Records 24-26 and their view indexes, built in code. | Observed on volumes Windows 11 formatted; only the dates are ours. |

The three **geometry-dependent** blobs that previously backed the formatter —
`boot.bin`, `mft_records.bin`, `root_index.bin` — have been **deleted**; the
formatter now synthesises the boot sector, the 16 system MFT records, and the
root index parametrically.

## Geometry observations (black-box, from `mkntfs` output)

Verified by formatting at sector ∈ {512, 4096} and cluster ∈
{512 … 131072} and decoding the boot sector:

- **`total_sectors` @0x28** = `volume_bytes / bytes_per_sector − 1`. The final
  sector holds the backup boot sector.
- **MFT-record size** defaults to `max(1024, bytes_per_sector)`. With 4096-byte
  sectors `mkntfs` uses 4096-byte MFT records (a record must contain whole
  sectors for its fixups). Index-record size defaults to a fixed **4096 bytes**
  (`max(4096, bytes_per_sector)`), even at 64 KiB clusters.
- **`sectors_per_cluster` @0x0D** is a plain unsigned byte when
  `spc ≤ 128`; for `spc ≥ 256` (clusters where `cluster/sector ≥ 256`, e.g.
  128 KiB clusters on 512-byte sectors) it switches to the *signed negative
  power* encoding `byte = −log2(spc)` (so `0xF8 = −8 → 2^8 = 256`).
- **clusters-per-MFT-record @0x40 and clusters-per-index-record @0x44** use the
  signed power-of-two encoding: a positive cluster count when the structure is
  ≥ one cluster, else the signed `−log2(size_in_bytes)` (e.g. a 1024-byte record
  on 4096-byte clusters → `0xF6 = −10 → 2^10 = 1024`).
- **`$MFTMirr` LCN @0x38**: `mkntfs` places it at `total_clusters/2 − 1`. This
  formatter instead uses a simple **contiguous** metadata layout (mirror placed
  right after `$MFT`); both are valid — the mirror's location is read from the
  BPB. The reserved MFT-growth "zone" `mkntfs` keeps is **not** replicated: for a
  clone/format target a contiguous pack is the goal (see "no silent caps"
  below — this is a documented, deliberate choice, not a hidden one).
- The boot **code** region (offset 0x54…0x1FD) is not validated by
  `ntfs-3g`/`ntfsfix`; this formatter writes a minimal VBR (jump + `"NTFS    "`
  + BPB + extended BPB + `0x55AA`) with the boot-code area **zeroed**, so no
  `mkntfs` bootstrap code is copied. Verified: `ntfsfix -n` accepts a VBR with
  the boot code fully zeroed.

## Default cluster size by volume size (`NtfsGeometry::for_volume_size`)

Replicates the classic `mkntfs` default-cluster table (values cited as facts):

| Volume size | Default cluster |
|-------------|-----------------|
| ≤ 512 MiB | 512 B |
| ≤ 1 GiB | 1024 B |
| ≤ 2 GiB | 2048 B |
| > 2 GiB | 4096 B |

4096 B is the modern NTFS default and covers volumes up to 16 TiB; larger
clusters are available explicitly via `with_cluster_size`.

## Supported / unsupported geometry

- **bytes_per_sector** ∈ {512, 1024, 2048, 4096} (power of two).
- **cluster_size** = `bytes_per_sector × sectors_per_cluster`, power of two,
  `≥ bytes_per_sector`, NTFS limits 512 B … 2 MiB.
- **mft_record_size** / **index_record_size**: power-of-two multiples of the
  sector size; defaults `max(1024, sector)` and `max(4096, sector)`.

## Validation

The `#[cfg(test)]` harness in `ntfs_format.rs` and `ntfs_clone.rs` formats
every supported geometry and round-trips files back through our own reader;
these run in the normal `cargo test` suite (and therefore in the existing
release CI).

`scripts/ntfs-oracle.sh` is a **manual** developer tool — not wired into CI —
that cross-checks our output against the real, independent NTFS tooling
(`ntfsfix -n`, `ntfsinfo`, `mkntfs`). It needs `ntfs-3g` installed but the
read-only checks run unprivileged on a plain image file. Run
`scripts/ntfs-oracle.sh matrix` after any change to the formatter (e.g. before
a release) to confirm the output still mounts under ntfs-3g across the geometry
matrix.

## Geometry surface (CLI + clone)

- `rb-cli new --fs ntfs` formats a blank NTFS superfloppy. `--cluster-size`
  (e.g. `4K`, `64K`) and `--sector-size` (512/1024/2048/4096) select the
  geometry; both default automatically (`NtfsGeometry::for_volume_size`, then
  floored to the sector size). The requested size is rounded down to a whole
  cluster.
- The defragmenting clone `ntfs_clone::stream_defragmented_ntfs` **inherits the
  source volume's sector and cluster size** (via `NtfsGeometry::with_cluster_size`)
  rather than forcing a fixed 4 KiB/512 geometry, so a repacked volume stays
  geometry-compatible with the original. `defragmented_minimum_size` already
  sizes the target as a multiple of that inherited cluster.

## NTFS 1.2 (Windows NT 3.5 / 3.51 / 4.0)

`create_ntfs_version(.., NtfsVersion::V1_2)` writes the on-disk version NT 3.5 to 4.0 (before SP4)
mount; they refuse major version 3 with STATUS_WRONG_VOLUME. `rb-cli new volume ntfs
--ntfs-version 1.2`, `rb-cli build --ntfs-version 1.2` and Build Disk (whose filesystem list has an
"NTFS 1.2 (Windows NT 3.5 to 4.0)" entry) reach it, and the defragmenting clone keeps a source volume's version. Default output is
still 3.1, byte for byte as before.

### License discipline

As for 3.1, plus: no Microsoft NT source code was read (leaked trees exist; their license allows
nothing). Everything below is from the public NTFS documentation and black-box observation of
volumes NT 4.0 itself wrote.

### References observed

Three 2 GB disks with an NTFS logical partition written by NT 4.0: Terminal Server (Alpha),
Workstation (Alpha) and Workstation (PowerPC). All three report version 1.2. All three were
converted from FAT by NT setup rather than formatted (512-byte clusters at 2 GB, the MFT in the
middle of the volume, the mirror at `total/2 - 1`), so they settle the structures, not `format`'s
layout choices; the contiguous layout of the 3.1 formatter is kept.

### Observed and reproduced (all three agree unless noted)

| Item | NTFS 1.2 as NT 4.0 writes it |
|---|---|
| `FILE` header | update sequence array at 0x2A, first attribute at 0x30; no record-number field (3.1 has it at 0x2C) |
| `$STANDARD_INFORMATION` | 48 bytes: four times and the attribute flags; no owner, security id, quota or USN |
| Security | no `$Secure`. Each metafile carries a resident 104-byte `$SECURITY_DESCRIPTOR`: one granting SYSTEM and Administrators read on 0, 1, 2, 4, 6, 7, 8, 10, one granting read/write on 3, 9, 11-15. The root's is an 80-byte one granting Everyone full control (Terminal Server's setup replaces it) |
| Record 9 | `$Quota`: SI, `$FILE_NAME`, descriptor, empty `$DATA` |
| Records 11-15 | reserved: in use, no `$FILE_NAME`, link count 0, SI + descriptor + empty `$DATA` |
| `$Extend` | absent, so no `$ObjId`, `$Quota`, `$Reparse` or `$UsnJrnl` under it |
| `$UpCase` | no `$Info` stream |
| `$AttrDef` | 36000 bytes, identical on all three (`nt4_attrdef.bin`) |
| `$UpCase` table | NT writes the running build's table: Terminal Server and PowerPC agree, Workstation differs in 39 code points (Georgian, final sigma); the majority table is `nt4_upcase.bin` |
| `$FILE_NAME` sizes | allocated and real sizes filled in for the metafiles (3.1 leaves them 0) |
| User files | from record 16 (the MFT bitmap reserves 0-15). 3.x puts them from 24 but, as Server 2003 formats it, marks only 0-15 in use: 12-15 like NT's 11-15, 16-23 free (zeroed) and kept for `$MFT`'s own extension records |
| Boot sector | same BPB as 3.1; media 0xF8; drive 0x80 with the 0x80 signature; MFT and index records 1024 / 4096 bytes. NT wrote 32 sectors/track, 64 heads and the partition's offset as hidden sectors; we write zeros there, as for 3.1 (they only matter to boot code, and the volume does not boot) |
| `$LogFile` | NT 4.0 wrote restart areas of log version 1.1 (page size = the CPU's: 8 KiB on Alpha, 4 KiB on PowerPC). We write the log 0xFF-filled, as for 3.1: no restart area is better than one naming log records that do not exist. NT 4.0 and 3.51 both initialise such a log |
| Version flags | `$VOLUME_INFORMATION` 1.2, flags 0 (clean) |

Our formatter's records 0-15 were compared field by field with Workstation's: flags, link counts,
sequence numbers, header offsets, attribute types / names / residency, SI size and flags,
`$FILE_NAME` names, flags and namespace, every security descriptor byte for byte, and the version:
no differences.

### Geometry

512-byte sectors only (the formatter refuses others). The default cluster follows the same table
as 3.1, which is also NT 4.0's (512 B to 512 MiB, 1 KiB to 1 GiB, 2 KiB to 2 GiB, 4 KiB above).
A larger cluster asked for explicitly is allowed with a note: NT 4.0 cannot compress on clusters
over 4 KiB.

### Writing to a 1.2 volume

The writer (`ntfs.rs`) now builds records with the 1.2 header on a 1.2 volume (it used the 3.1
header, and put the update sequence number where a 1.2 record keeps its first attribute) and
hands out user records from 16. This also applies to volumes NT 4.0 formatted.

### Validated

- `cargo test`: 1.2 at 512 B / 1 KiB / 2 KiB / 4 KiB clusters, 16 MiB to a sparse 4 GiB; files and a
  directory written and read back; every record keeps the 1.2 header and a 48-byte SI; the clone
  keeps 1.2 (and 3.1); `resize_ntfs_in_place` grows a 1.2 volume, which then takes 30 MiB of new
  data; our fsck finds each clean.
- `scripts/ntfs-oracle.sh matrix12`: `ntfsfix -n` passes and `ntfsinfo` reports 1.2 for every cluster
  size at 8, 100 and 1024 MiB; `matrix` (3.1) still passes.
- The Terminal Server volume cloned with the defragmenting clone (4590 files, 373 directories)
  comes out 1.2; our fsck and ntfs-3g find it clean, and system files compare byte for byte.

### On real Windows NT (2026-12-18)

NT 4.0 Workstation (build 1381, SP1) and NT 3.51 Workstation, x86 in VMware. Each had five of our
1.2 volumes attached: empty 64 MB, 8 MB, 400 MB at 4 KiB clusters, 300 MB, and 64 MB grown to
512 MB with `rb-cli resize`; three held 605 files. NT compared our files with the originals, then
copied in 260 DLLs and a 9 MB file, deleted 100, renamed, appended, compressed, added a named
stream and changed an ACL.

- **NT 4.0: `chkdsk` finds all five clean** before and after the writes, and our fsck agrees.
- **NT 3.51 mounts and writes them all.** Its `chkdsk` corrects the boot file, the uppercase
  table and the volume bitmap, as it does (with more besides) on a genuine NT 4.0 disk: 3.51
  expects its own table and the backup boot sector in the middle of the volume.
- Both initialise a 0xFF-filled `$LogFile`. `chkdsk /f` leaves restart pages signed `CHKD`.
- An NT 3.51 system volume trimmed to its minimum on restore mounts in both. NT 4.0 says of it
  what it says of the untouched original.
- Found and fixed on the way (fs-pc 0.2.8): bits set in `$MFT:$BITMAP` past the last record,
  which made NT 4.0 call `$MFT` corrupt; a bitmap length that was not a multiple of 8; NT 3.51's
  backup boot sector; and minimum-size restores that kept the old volume size.

A second round (2026-12-19) started NT from restored disks and tested the defragmenting clone:

- **Both NTs start from a disk we restored**: at original size from zstd, at minimum size from
  zstd and from CHD. NT 4.0's `chkdsk` finds its C: clean each time.
- **The clone**, grown to 800 MB in place, holds every file of the source byte for byte; NT 4.0
  finds it clean before and after copying 260 DLLs in and compressing three files. It was then
  a data copy that did not start; it has since kept the boot code, ACLs, dates, streams and 8.3
  names too ([below](#converting-between-versions)).
- A folder of 2000 small files is clean too. Files NT compressed read back identical.
- NT's first look at the clone, "inserting data attribute", exposed a writer that dropped a
  small file's contents when the record had no room for them (fs-pc 0.2.8).

Not tried: NT 3.5 itself. 3.51 added compression; Microsoft's Q130795 describes 3.5 (SP2) and
3.51 sharing an NTFS volume, with only the compressed files out of 3.5's reach.

## NTFS 3.0 and 3.1 by Windows version

Windows 2000 Advanced Server and Server 2003 (volumes they made, and volumes of ours they
upgraded, 2026-12-19):

| | 2000 (`3.0`) | XP / Server 2003 (`xp`) | Windows 7 to 11 (`3.1`) |
|---|---|---|---|
| `$VOLUME_INFORMATION` | 3.0 | 3.1 | 3.1 |
| Record header | 1.2's: update sequence at 0x2A, no record number | 0x30, record number at 0x2C | as 2003 |
| `$UpCase` | NT 4.0's, but U+03C2 folds to U+03A3 and Georgian U+10D0-10F5 does not fold | as 2000 | its own, 390 bytes apart |
| `$UpCase:$Info` | none | none | a checksum (Windows 8 and later) |
| `$AttrDef`, `$Extend`, records 12-23 | the same in all three | | |

- 2000 writes the older header even on a 3.1 volume and leaves the version alone. 2003 upgrades
  1.2 and 3.0 to 3.1 on mount and gives new records the newer header, so a volume can hold both.
- A volume upgraded from 1.2 keeps its files in records 16-23, which 3.x otherwise leaves free.
- **Each `chkdsk` rejects another Windows' `$UpCase`** and replaces it with `/f`. That was 2000's
  and 2003's only complaint about our `3.1` volumes, hence a version to pick per Windows.

Tested on both systems: `3.0` and `xp` volumes at 512 B and 4 KiB clusters (605 files, 2000 files,
empty) are clean before and after they copied, compressed, renamed, deleted and changed ACLs;
so are volumes they upgraded that we then edited. The files they compressed read back the same.
Both start from their system disk restored at its minimum size (50 to 29 GB, 20 to 10 GB).
Their `chkdsk` prints no closing line while a descriptor in `$Secure` is unused, whoever deleted
its last file. Windows 7 (build 7601) holds exactly the `$UpCase` of our `3.1`, and finds all
four versions clean; it replaces another Windows' table with its own without a word. XP itself
was not run.

**Windows 7 against 11.** One entry covers both. Volumes each made hold the same version number,
`$UpCase`, `$AttrDef`, record header and boot layout, and Windows 11 leaves its log in the old
format (1.1) when it dismounts cleanly. It adds `$UpCase:$Info`, an `$Extend\$Deleted` folder and
volume flag 0x80. Windows 7 finds four Windows 11 volumes clean before and after writing to them,
one of them not cleanly dismounted. The other way, Windows 11's `chkdsk` wants the `$Info` that
Windows 7 never writes; our `3.1` has it.

## Converting between versions

`rb-cli convert-ntfs`, and "NTFS Version..." on Inspect's partition row, remake a volume as
another Windows makes it (`fs_pc::ntfs::convert`).

- **Between 3.0, XP's 3.1 and 3.1: in place.** They differ in `$UpCase`, `$UpCase:$Info`, the
  version number and the `$LogFile` format of Windows 8 and later. A folder whose order changes
  under the new table is rebuilt. Two names in one folder that the new table makes one refuse the
  conversion, before anything is written.
- **To or from 1.2: by copying** into a new volume of the same size, written back over the old.
  Names (8.3 too), hard links, dates, attributes, permissions, named streams, the boot code and
  the serial number come along. Links and mount points do not; each is named in the log. Object
  ids, quotas and the change journal are dropped silently. Encrypted files refuse the conversion.
  Compressed and sparse files are written out in full, so they need the room.
- An MFT record holds only so many names, and 1.2's permissions sit there too: past four or five
  hard links to a file, the further ones become copies of it, each named in the log.
- A damaged volume, or one not shut down cleanly, is left alone.
- Windows 2000 and later upgrade a 1.2 volume when they mount it, and Server 2003 a 3.0 one. After
  that it needs converting again. NT 4.0 mounts 3.x only from SP4 on.
- The partition table is not touched: NT 4.0 and 2000 cannot read a GPT disk.

Tested 2026-12-19, each with that system's own `chkdsk` before and after it wrote to the volume:

| Converted | Read by | Result |
|---|---|---|
| Three Windows 11 volumes (8000 files in a folder, 300 hard links, streams and odd names) to 1.2 | NT 4.0 | clean |
| The same to `xp`, and one 3.1 to 1.2 to `xp` | Server 2003 | no complaints |
| The same, 3.1 to 1.2 to 3.1 and `xp` to 3.1 | Windows 7 | clean |
| NT 4.0's system disk, 1.2 to 3.0 to 1.2 | NT 4.0 | starts from it; clean |
| Server 2003's system disk, cloned to its smallest size, then `xp` to 3.0 | Server 2003 | starts from it; no complaints |
| Windows 2000's system disk (14,475 files, shared with Macs once), cloned to 4.2 GB | 2000 | starts from it; no complaints |
| The same, 3.0 to 1.2 to 3.0 | 2000 | starts from it |
| The three Windows 11 volumes to `3.0`, and one 3.1 to 1.2 to 3.0 | 2000 | no complaints |

"No complaints" is a `chkdsk` that reports nothing wrong but omits its closing line, as above.
Found on the way, and fixed: a `$Bitmap` not whole quadwords long on volumes of an odd size, a
long name left marked as having an 8.3 one, a `$Secure` too big for one record, and folders whose
named stream took the room their index grows into.