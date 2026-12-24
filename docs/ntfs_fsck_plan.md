# NTFS fsck: plan and fixtures

`crates/fs-pc/src/ntfs_fsck.rs` is a working v1: it reconciles `$Bitmap` against
an MFT walk, resyncs `$MFTMirr` and the backup boot sector, and clears the
VolumeDirty flag. This plan takes it from "clean on volumes we formatted" to
"trustworthy on a disk real Windows wrote". Windows `chkdsk` is the arbiter
throughout; `docs/fsck.md` has the shared fsck architecture.

## Phases

| Phase | Scope | Repairs |
|---|---|---|
| 0 | Oracle and fixtures: `scripts/ntfs-chkdsk.ps1` (host `chkdsk`, read-only mount), `scripts/ntfs-fixtures.ps1` (Windows-written volumes), the crate's `chkdsk` test made to run and to fail loudly | none |
| 1 | Fix v1: cluster ownership in two bitsets instead of a per-cluster `HashMap`; lift the `$ATTRIBUTE_LIST` gate (the walk already visits extension records); follow `$MFT`'s own attribute list; read the `$LogFile` restart area and refuse to clear VolumeDirty unless the log is clean and the volume is not hibernated | existing four, made safe |
| 2 | Per-record checks: fixups / USA, `FILE` vs `BAAD`, bytes-in-use, attribute bounds and end marker, unique instance ids, non-resident size invariants, run-list length vs allocated size, extension records' base reference, `$MFT:$BITMAP` vs IN_USE | `$MFT:$BITMAP` rebuild |
| 3 | Index checks: every `$I30` entry names a live record with a matching sequence number and `$FILE_NAME`; collation order (via `$UpCase`); INDX fixups; index `$BITMAP`; orphans; hard-link counts | report-only first; dangling entries later through edit mode's B-tree code |
| 4 | Optional: `$Secure` (`$SDS` / `$SII` / `$SDH`), `$UpCase` sanity, `$Extend` indexes (`$ObjId`, `$Reparse`, `$Quota`), each system record's name and flags | report-only |

### Phase 1 status (2026-12-17)

Done: the bitset walk (Windows 10, 4.3M used clusters: 2 MB of bitmaps where the
`HashMap` peaked at 221 MB), the attribute-list gate lifted, `$MFT`'s own
attribute list followed by the reader, and the `$LogFile` / hibernation guard.
Error messages name example clusters and records. On the real disks:

| Volume | Log restart area | Result |
|---|---|---|
| Win2000 AS, Server 2003 | no client in use / clean flag | clean; bitmap matches the walk exactly |
| NT 4.0 TSE, NT 4.0 PowerPC | no client in use | clean |
| Win2000 Server (NTFS 1.2) | client 0, flags 0x0001 | `LogFileNotClean`; the 37 used-but-free clusters are all `\WINNT\system32\config\system`, a hive written at power-off |
| NT 4.0 Alpha | client 0, flags 0 | `LogFileNotClean` |
| Windows 10 (log 2.0) | client 0, flags 0 | `LogFileNotClean`; plausible (a VMware lock sits beside the disk) |

Open (both settled by the Windows 11 fixtures below): no log-2.0 volume known to be clean had been read (`win11-dirty`
settles it), and the `$MFT` attribute-list path waits for `win11-mftfrag`.
chkdsk has not yet judged the NTFS 1.2 disk.

### Phase 2 status (2026-12-17)

Done (fs-pc 0.2.4): every rule in the Phase 2 row, plus extension records both
ways. On the real disks (Windows 2000 x2, Server 2003, Windows 10: about 220,000
records) and the NT 4.0 corpus volumes it reports nothing new, so the rules raise
no false positives on Windows' own output. NT 4.0 writes the sparse `$BadClus:$Bad`
run as LCN -1 rather than with no offset; the run-list rule accepts both. It also found where our formatter differed from Windows: Windows
leaves reserved records 12-15 in use and 16-23 free in `$MFT:$BITMAP`, while
`ntfs_format` marked 12-23 in the bitmap and flagged none of them in use.

fs-pc 0.2.5 formats them as Server 2003 does (12-15 in use, unnamed, unlinked, with
the NT 4.0 read/write descriptor that 2003 also writes; 16-23 free), and the checker
no longer exempts the range. A volume made by an older formatter now reports
`MftBitmapLeaked` for records 12-23, which a repair clears. chkdsk accepts the new layout.

### First Windows 11 fixtures (2026-12-17)

Set A and `win11-dirty` built by `ntfs-fixtures.ps1`: chkdsk calls all eight clean,
and so does our fsck, apart from the expected `VolumeDirty` warning. chkdsk read-only
does not count the dirty bit as a problem. That settles both items left open above:
Windows 11's clean log 2.0 reads as clean, and `$MFT`'s attribute list is followed
(`win11-mftfrag`: 41,164 files).

`win11-mftfrag` also caught a false positive: Windows put `$MFT`'s extension records
at 15 and 16 (reusing a reserved record), and their base reference names record 0. The
cross-check masked the sequence off and took that for "no base", so `$MFT`'s attribute
list looked dangling. Fixed in 0.2.5.

The unclean fixtures caught Windows before its lazy writer had flushed even the
format: `$MFT` maps 16 records, `$UpCase` is unwritten and the root is empty. chkdsk
read-only calls both "problems" (`$UpCase` on one, system file names on the other).
Our fsck aborted on the first, assuming at least 64 MFT records; it now checks what
`$MFT` maps, reports `LogFileNotClean` on both and refuses to repair either. The
fixtures test a crash before the first flush, not a volume whose metadata is final
but whose log is not; `win11-unclean-flushed` (2026-12-18) covers that: it flushes
the volume cache before the raw read. chkdsk calls it clean, and our fsck reports only
`LogFileNotClean` (no metadata finding, so nothing to repair and the image is untouched).

### Phase 3 status (2026-12-18)

Done (fs-pc 0.2.6, report-only): `crates/fs-pc/src/ntfs_fsck_index.rs` walks every
`$I30` B-tree in order and checks the rules in the Phase 3 row. The MFT pass keeps a
64-bit hash per `$FILE_NAME` (about 450,000 on the Windows 10 disk), so an entry is
matched to its name without a second record read. Unit tests damage one thing each:
a link count, a sequence number, an entry naming a free record, a key differing from
its `$FILE_NAME`, two entries out of order, a name pointing at the wrong parent, a torn
INDX block, an INDX header with the wrong VCN, and a clear `$BITMAP` bit.

Results: all ten Windows 11 fixtures, Server 2003, both Windows 2000 disks and the
regression corpus check as before. The Windows 10 disk has exactly 452,434 names and
452,434 index entries, none misplaced. Two findings:

- **Link counts.** Windows counts every `$FILE_NAME`, a Win32 name and its 8.3 alias
  as two; that holds on every volume for every file without an attribute list. On
  the Windows 10 disk, 1717 of its 7434 files with an `$ATTRIBUTE_LIST` (all in the
  component store) count more links than names, 3341 in all, though no entry is
  missing. Neither `$TXF_DATA` nor the namespaces explain it, and the log is not
  clean. chkdsk accepts a count unlike the names (set D), so this is only the warning
  `LinkCount`.
- **Our edit code's collation.** Inserting `ßa.txt` beside `st.txt` put them in
  Rust's `to_uppercase()` order, not `$UpCase` order, so the check reported
  `IndexOrder` on our own output. Fixed in fs-pc 0.2.7: edits collate through the
  volume's `$UpCase`, a 400-name multi-level test checks clean, and chkdsk finds a
  Windows-formatted copy with both names added clean (2026-12-18).

The index walk reads each directory record again and its INDX blocks at random:
the whole check of the Windows 10 disk takes 41 s over the network share (26 s
before Phase 3), though the first, cold run took 436 s.

`win11-dirty-unclean`'s chkdsk complaint (record 9 named `$Quota` where 3.x expects
`$Secure`) is a check on which name each system record carries, not an index fault;
it joins Phase 4.

### Phase 4 status (2026-12-18)

Done (fs-pc 0.2.8, report-only): `crates/fs-pc/src/ntfs_fsck_system.rs` checks the
Phase 4 row. Security id 0 counts as none assigned: Windows 2000 writes it on
ordinary files with no `$SECURITY_DESCRIPTOR` of their own, and so did our early
formatter on `$MFT` (the repo's `test_ntfs.img`).

Results: all Windows 11 fixtures, Server 2003, both Windows 2000 disks, the
Windows 10 disk and the three NT 4.0 volumes report nothing new. `win11-dirty-unclean`
now reports record 9 named `$Quota` and record 11 not yet `$Extend`, which is
chkdsk's complaint. Damaging copies of `win11-features` one thing at a time (a
descriptor byte, a security id, an object id, a reparse tag, an owner id) raises
exactly the matching finding, so the `$SDS` hash and the `$R` / `$Q` orders agree
with Windows' own output. Those copies are now fixtures (set D below).

### chkdsk on the damaged volumes (2026-12-18)

Windows 11's chkdsk ran on set D and on two volumes of our own. What it changed (fs-pc
0.2.8):

- **Our formatter was wrong.** Every fresh 3.x volume failed with "Security descriptor for
  file 5 is missing or invalid": the root had both security id 0x100 and its own
  `$SECURITY_DESCRIPTOR`. Windows never writes both, so the root now has id 0, and fsck
  reports the pair as `SecurityIdBeside` (chkdsk agrees, `bad-secid-beside`). With that
  fixed, chkdsk got as far as `$SII` and `$SDH`: their roots said one cluster per index
  block at any cluster size, where Windows writes 8 at 512 B and 64 KiB. Fixed, and checked
  in every index root. Next it stopped
  at "The object id file is missing": `$Extend` was empty. The formatter now writes
  `$Quota`, `$ObjId` and `$Reparse` (records 24-26) as Windows 11 does on a fresh volume.
  With those, chkdsk finishes all three stages and objects only to the size of `$LogFile`
  (328 KB on 64 MB). The formatter now uses Windows' sizes: 1% of the volume, 2 to 64 MiB.
  **chkdsk calls the result clean** at 512 B, 4 KiB and 64 KiB clusters, empty and with
  files, at 512 MB, and grown from 64 to 512 MB (the log keeps its size). It also accepts a
  log of 0xFF bytes, as a formatter leaves it. A 1 MB log on 8 MB failed, so 2 MiB is the
  floor from 4 MiB up; 4 and 8 MB volumes then came back clean. So did 128 MB
  volumes with 605 files at 512 B and 4 KiB clusters, whose `$MFT` grew from 512 to 640
  records, and 256 MB ones with 2605 files, a 240-character name, a rename and a delete, whose
  3125 and 3128 records leave bits past the end (2026-12-19).
- **Our NTFS 1.2 volumes fail on two tables only**, `$UpCase` and `$AttrDef`. Both are byte
  for byte what NT 4.0 wrote on two of our three reference disks, so they stay. The
  control, the genuine NT 4.0 volume from `nt4-ppc`, draws the same two complaints and no
  others: Windows 11's chkdsk does not accept NT 4.0's tables. NT 4.0's own chkdsk finds our
  1.2 volumes clean ([results](ntfs_format_cleanroom_notes.md#on-real-windows-nt-2026-12-18)).
- **`$UpCase:$Info`.** chkdsk rejects a missing stream and a wrong checksum, which also
  explains its complaint on `win11-unclean`. Our built-in table and checksum equal Windows
  11's, so a volume with that table is checked without knowing the algorithm: a wrong
  checksum is `UpCaseBad`, a missing stream the warning `UpCaseInfoMissing` (Windows 7 and
  older write none).
- **Accepted by chkdsk, so warnings for us:** a link count above or below the names
  (`LinkCount`), and an owner id `$Quota` lacks (`QuotaOwnerUnknown`).
- It reports every other image in set D, as we do.

Out of scope: `$LogFile` replay, rebuilding lost MFT records, bad-cluster scans
(`chkdsk /r`).

## Fixtures

Every fixture carries its `chkdsk` verdict, recorded once by
`scripts/ntfs-chkdsk.ps1` and stored beside it, so a test compares our verdict
with Windows' without needing Windows. Corpus fixtures go through the catalogue
(`regression-tests/FIXTURES.md`); only tiny ones are committed under `tests/fixtures/`.

### Have

| Id | What | Used by |
|---|---|---|
| `test_ntfs.img.zst` (repo) | Our formatter, NTFS 3.1, tiny | crate unit tests |
| `fs.ntfs.base.hd` | Same volume, corpus copy | Win7 `chkdsk` oracle |
| `fs.ntfs.nt4-alpha-wks.hd`, `fs.ntfs.nt4-ppc.hd`, `fs.ntfs.nt4-tse-wtsrv.hd` | Real NT 4.0, NTFS 1.2 | 1.2 regression in every phase |
| `fmt.gho.ntfs-compressed.hd` | NTFS inside a Ghost image | not usable for fsck (no raw volume) |

### Installed-system disks on hand (local corpus only: full Windows installs, not redistributable)

Checked read-only with v1 fsck on 2026-12-17. Every one carries `$ATTRIBUTE_LIST`,
so v1 refuses to offer bitmap repair on all of them.

| Proposed id | Volume | v1 fsck | Covers |
|---|---|---|---|
| `fs.ntfs.w2k-as.hd` | Windows 2000 Advanced Server, NTFS 3.0, 50 GB, 3.1 GB used | clean | C `w2k-basic` |
| `fs.ntfs.w2k-srv-ntfs12.hd` | Windows 2000 Server, but the volume is NTFS 1.2, 10 GB | 37 clusters `BitmapUsedButFree` | Phase 1: real damage or our false positive; chkdsk decides |
| `fs.ntfs.w2k3-std.hd` | Server 2003 (NT 5.2), NTFS 3.1, `$LogFile` 1.1, 20 GB | clean | C `xp-basic` (same NTFS and log versions as XP) |
| `fs.ntfs.win10-x86.hd` | Windows 10, NTFS 3.1, `$LogFile` 2.0, 60 GB, 181k files | clean, 20 s, 221 MB peak | real 2.0 log; memory evidence for Phase 1. Not hibernated (no `hiberfil.sys`) |
| (Win7 VM disk) | qcow2 overlay; rb-cli cannot open it alone | - | C `win7-*` once its base is unpacked |

### A. Windows-written clean volumes (`scripts/ntfs-fixtures.ps1`, Windows 11)

| Id | Content | Phase |
|---|---|---|
| `fs.ntfs.win11-basic.hd` | 64 MB, 4 KiB clusters, a small tree | 0 (baseline), all |
| `fs.ntfs.win11-c512.hd` | 512 B clusters | 1, 2 |
| `fs.ntfs.win11-c64k.hd` | 64 KiB clusters | 1, 2 |
| `fs.ntfs.win11-attrlist.hd` | A file with 300 hard links and two interleaved, heavily fragmented files: both force `$ATTRIBUTE_LIST` | 1, 2, 3 |
| `fs.ntfs.win11-mftfrag.hd` | `$MFT` grown into hundreds of 64 KiB holes, best effort at an `$MFT` with its own attribute list | 1 |
| `fs.ntfs.win11-features.hd` | Compressed and sparse files, alternate streams, junction, symlink, hard links, object ids, `$UsnJrnl`, quota tracking, 8.3 names, Unicode names, resident / non-resident / empty files | 2, 3, 4 |
| `fs.ntfs.win11-bigdir.hd` | 8000 entries in one directory (a multi-level `$I30` B-tree) | 3 |

### B. Volume states (same script)

| Id | State | Phase |
|---|---|---|
| `fs.ntfs.win11-dirty.hd` | `fsutil dirty set`, then a clean detach: dirty bit set, `$LogFile` clean | 1 (safe to clear) |
| `fs.ntfs.win11-unclean.hd` | Raw disk read while still mounted, with a write open: `$LogFile` not clean | 1 (must refuse) |
| `fs.ntfs.win11-dirty-unclean.hd` | Both | 1 (must refuse) |
| `fs.ntfs.win11-unclean-flushed.hd` | As unclean, but the volume cache is flushed first: final metadata, `$LogFile` not clean | 1 (must refuse; otherwise clean) |

### C. Older Windows (a VM; Windows 11 cannot write these)

Windows 8 and later write `$LogFile` 2.0; Windows 2000, XP and 7 write 1.1. The
Phase 1 log check must read both.

| Id | Source | Phase |
|---|---|---|
| `fs.ntfs.win7-features.hd` | The Win7 emulator (`regression-tests/oracles/win7`): a populated volume, clean shutdown | 1, 2, 3 |
| `fs.ntfs.win7-unclean.hd` | The same, VM reset mid-write | 1 |
| `fs.ntfs.xp-basic.hd` | Windows XP in 86Box or QEMU: NTFS 3.1 as XP leaves it | 1, 2 |
| `fs.ntfs.w2k-basic.hd` | Windows 2000: NTFS 3.0 | 1, 2 (optional) |
| `fs.ntfs.win10-hibernated.hd` | A data disk left by Fast Startup | 1 (optional, must refuse) |

### D. Damaged volumes (`scripts/ntfs-damage.py`, from A, one per check)

chkdsk rejects the `bad-` ones and accepts the `odd-` ones. Each is a deterministic
mutation of a clean fixture, made in Python so that our own
NTFS code has no part in it. `scripts/ntfs-chkdsk-all.ps1` (elevated) records their
`chkdsk` verdicts, and `regression-tests/cases/tier2/fsck-ntfs-windows.toml` pins what
our fsck says of each. Phases 1-3 have crate tests for the list below but no images yet.

| Id | Damage | Our finding |
|---|---|---|
| `fs.ntfs.bad-sds.hd` | a descriptor byte in `$SDS`, first copy only | `SdsBad` |
| `fs.ntfs.bad-sds-both.hd` | the same byte in both copies | `SdsBad` |
| `fs.ntfs.bad-sii.hd`, `fs.ntfs.bad-sdh.hd` | an index entry with a wrong `$SDS` offset | `SiiEntryBad`, `SdhEntryBad` |
| `fs.ntfs.bad-secid.hd` | a security id `$Secure` lacks | `SecurityIdUnknown` |
| `fs.ntfs.odd-owner.hd` | an owner id `$Quota` lacks | `QuotaOwnerUnknown` (warning) |
| `fs.ntfs.bad-objid.hd` | an object id unlike its `$ObjId` entry | `ObjIdEntryBad`, `ObjIdNotIndexed` |
| `fs.ntfs.bad-reparse.hd` | a reparse tag unlike its `$Reparse` entry | `ReparseEntryBad`, `ReparseNotIndexed` |
| `fs.ntfs.bad-upcase.hd` | `$UpCase` maps `a` to itself | `UpCaseBad` |
| `fs.ntfs.bad-upcase-noinfo.hd` | no `$UpCase:$Info` | `UpCaseInfoMissing` (warning) |
| `fs.ntfs.bad-upcase-badinfo.hd` | a byte of `$UpCase:$Info` | `UpCaseBad` |
| `fs.ntfs.bad-sysname.hd` | record 7 named `$Bopt` | `SystemRecordName` |
| `fs.ntfs.bad-sysflag.hd` | `$Extend` without its directory flag | `SystemRecordFlags` |
| `fs.ntfs.odd-links.hd` | a link count one too high | `LinkCount` (warning) |
| `fs.ntfs.odd-links-low.hd` | a link count one too low | `LinkCount` (warning) |
| `fs.ntfs.bad-secid-beside.hd` | a security id beside a descriptor | `SecurityIdBeside` |
| `fs.ntfs.odd-links-attrlist.hd` | the same on a file with an `$ATTRIBUTE_LIST` | `LinkCount` (warning) |

- **Phase 1:** leaked cluster; used-but-free cluster; two files sharing a run;
  a run past the volume end; `$MFTMirr` mismatch; backup boot mismatch.
- **Phase 2:** bad USA / fixup; `BAAD` record; bytes-in-use past the record;
  attribute overrunning the record; duplicate instance id; `$MFT:$BITMAP` bit
  clear for a used record and set for a free one; extension record with a wrong
  base reference; data size above allocated size; initialized size above data
  size; run list shorter than the allocated size.
- **Phase 3:** index entry naming a free record; sequence-number mismatch;
  index key differing from the record's `$FILE_NAME`; entries out of order; INDX
  block with a bad fixup; index `$BITMAP` off by one block; file missing from its
  parent's index; wrong link count.
- **Phase 4:** security id with no `$SDS` entry; `$SII` / `$SDH` disagreeing;
  altered `$UpCase`. All in the table above, and in crate tests.

### E. Scale (generated on demand, never stored)

A 100 GB+ volume from `rb-cli new volume ntfs` on a sparse target (Linux; Windows
files are not sparse by default), to prove the Phase 1 memory bound.

## Running the Phase 0 tools

The `.ps1` scripts need an elevated PowerShell 7 prompt (VHD attach requires it).

    pwsh -File scripts/ntfs-chkdsk.ps1 -Image vol.img           # 0 clean, 1 problems, 2 harness error
    python scripts/ntfs-damage.py                               # set D, not elevated
    pwsh -File scripts/ntfs-chkdsk-all.ps1                      # set D's verdicts
    pwsh -File scripts/ntfs-fixtures.ps1 -OutDir C:\Temp\ntfs-fx   # sets A and B, with verdicts

The crate test `oracle_chkdsk_agrees_after_repair` and its control run only with
`RB_CHKDSK_ORACLE=1`; with it set, a harness that cannot run is a failure, not a
skip. `chkdsk` output is matched in English, so run them on an English Windows.
