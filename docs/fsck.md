# Filesystem Check & Repair (fsck)

## Architecture

Fsck is split into two layers:

### Shared types (`src/fs/fsck.rs`)

Filesystem-agnostic result types used by the `Filesystem` / `EditableFilesystem`
traits and the GUI. Any filesystem's checker produces these:

| Type | Purpose |
|------|---------|
| `FsckResult` | Errors, warnings, stats, orphaned entries, and `repairable` flag |
| `FsckIssue` | Single issue: `code` (string), `message`, and `repairable` bool |
| `FsckStats` | Files/dirs checked + `extra` key-value pairs for fs-specific stats |
| `OrphanedEntry` | File/dir whose parent directory is missing (id, name, type, parent id) |
| `RepairReport` | Applied fixes, failed fixes, and unrepairable count |

The `code` field is a short string like `"BadSignature"` or `"MissingParent"`.
Each filesystem defines its own internal code enum and converts to string via
`Debug` formatting. The `repairable` bool is set per-issue by the filesystem's
checker, so the GUI never needs filesystem-specific knowledge to decide what
can be repaired.

### Per-filesystem checker (e.g. `src/fs/hfs_fsck.rs`)

Contains the actual check and repair logic. Internally uses a private enum
(`HfsFsckCode`) for pattern matching during repair classification, but only
produces shared `FsckIssue` values via a helper:

```rust
fn hfs_issue(code: HfsFsckCode, message: impl Into<String>) -> FsckIssue {
    FsckIssue {
        code: format!("{:?}", code),
        message: message.into(),
        repairable: is_repairable(code),
    }
}
```

## Trait integration

The `Filesystem` trait has:
```rust
fn fsck(&mut self) -> Option<Result<FsckResult, FilesystemError>>;
```

The `EditableFilesystem` trait has:
```rust
fn repair(&mut self) -> Result<RepairReport, FilesystemError>;
```

Both return `None` / `Err(Unsupported)` by default. Each filesystem opts in by
overriding these methods.

## Adding fsck for a new filesystem

1. Create `src/fs/<name>_fsck.rs` (e.g. `hfsplus_fsck.rs`, `ext_fsck.rs`).
2. Define an internal issue code enum (e.g. `ExtFsckCode`) with `#[derive(Debug)]`.
3. Write an `is_repairable(code) -> bool` function for your codes.
4. Write a helper like `ext_issue(code, message) -> FsckIssue` using the shared type.
5. Implement `check_<name>_integrity(...)` returning `FsckResult`.
6. Implement `repair_<name>(...)` returning `RepairReport` (if any repairs are possible).
7. Override `fsck()` and `repair()` on your filesystem's `Filesystem` / `EditableFilesystem` impl.
8. Add `pub mod <name>_fsck;` to `src/fs/mod.rs`.
9. Wire the filesystem into the GUI Check-button **gate** so the button appears
   (`rb-cli fsck` needs no gate — it calls `fsck()` directly):
   - identifiable by partition-type byte / APM string -> extend `is_checkable_type`;
   - identifiable only by a content-probed `type_name` -> extend `is_checkable_fs_name`;
   - a retro superfloppy / dispatch-string filesystem (CBM, DragonDOS, RS-DOS,
     Acorn DFS, Human68k) -> extend `is_checkable_retro_fs`
   (all three in `src/fs/mod.rs`; the Inspect grid ORs them together). A
   container-only filesystem that opens outside the block factory (Alto packs,
   via `open_pack`) instead gates the **browse-view** button on `fs_type`.

Once the gate passes, the GUI (both browse_view and inspect_tab) automatically
handles display of errors, warnings, orphaned entries, stats, and repair
reports using the shared types -- no GUI changes needed for the results view.

## Check phases (HFS example)

The HFS checker runs four phases:

| Phase | What it checks |
|-------|---------------|
| 1 - MDB | Signature (0x4244), block size (multiple of 512) |
| 2 - B-tree | Header/root node kinds, offset tables, leaf chain integrity |
| 3 - Catalog | Thread/record consistency, parent existence, file/folder counts, valence |
| 4 - Extents | Out-of-range extents, overlapping extents, bitmap vs catalog cross-check |

## Unrepairable issues

Some errors cannot be automatically fixed:

- **MissingParent**: A file or directory references a parent CNID that no longer
  exists in the catalog. The parent was deleted or corrupted. These entries are
  collected in `FsckResult.orphaned_entries` and displayed grouped by missing
  parent in the GUI. Real Mac tools would move these to a "lost+found" directory,
  but that requires creating synthetic directory records which risks further
  corruption on vintage volumes.

- **BadBlockSize**, **OffsetTableNotMonotonic**, **OffsetTableOutOfBounds**:
  Fundamental structural damage that makes the B-tree unreadable.

The GUI shows a warning after repair listing how many issues remain unrepairable.

## Check phases (FAT example)

`src/fs/fat_fsck.rs` is an allocation-level checker rather than a B-tree one. It
reads the primary FAT once into memory, enumerates the directory tree through the
public `Filesystem` interface, and traces every file/dir cluster chain into an
ownership map:

| Pass | What it checks |
|------|---------------|
| 0 - Geometry | FAT large enough to hold an entry per data cluster (`FatTooSmallForClusters`) |
| 1 - Header | FAT[0] media identifier; FAT[1] clean-shutdown / hard-error flags (warnings) |
| 2 - Chains | Loops, links into free/bad/reserved/out-of-range clusters, cross-links, size-vs-chain |
| 3 - Lost clusters | Allocated clusters no chain references, grouped into chains |
| 4 - FAT mirrors | Secondary FAT copies vs. the primary |

A single `analyze()` pass produces both the `FsckResult` (for `fsck_fat`) and a
concrete fix list (for `repair_fat`), so check and repair never diverge. Repair
touches **only the FAT table** — free lost chains, truncate over-long / looped /
broken chains, resync mirrors, rewrite FAT[0]. Faults needing a directory-entry
rewrite (cross-links, size-exceeds-chain, a start pointer into free/bad space)
are surfaced for diagnosis but not auto-repaired. Detection and repair are
byte-verified against the system `fsck_msdos` on real fixtures.

FAT does not use the `<name>_issue` helper / internal-enum pattern above; it
builds `FsckIssue` values directly and pairs each repairable one with its fix in
the shared `analyze()` pass.

## Check phases (exFAT example)

`src/fs/exfat_fsck.rs` follows the same `analyze()`-shared-by-check-and-repair
shape as FAT, but the central structure is exFAT's **allocation bitmap** rather
than a FAT:

| Pass | What it checks |
|------|---------------|
| Boot region | Main boot checksum (sector 11), backup region (sectors 12-23) vs main, VolumeDirty flag |
| Allocation | Directory tree walked; each file/dir traced contiguously or through the FAT per its NoFatChain flag; plus the root chain, bitmap file, and up-case table |
| Bitmap | Traced allocation reconciled against the on-disk bitmap (`BitmapUsedButFree`, `BitmapLeaked`); cross-links / out-of-range refs surfaced |
| Up-case | Table checksum vs its directory entry (surfaced) |

Repair rebuilds the allocation bitmap from the traced allocation (the exFAT
analogue of CBM VALIDATE's BAM rewrite), then leaves the boot regions fully
consistent — recompute PercentInUse, clear VolumeDirty, recompute the main
checksum, and copy the main region over the backup. Verified against the system
`fsck_exfat` (which needs a loopback device, so the oracle test attaches the
image with `hdiutil`).

## Check phases (ext2/3/4 example)

`src/fs/ext_fsck.rs` is an e2fsck Pass-5-style reconciliation. It computes the
in-use set independently of the on-disk bitmaps:

| Source | Blocks / inodes marked in use |
|--------|------------------------------|
| Metadata (from the group descriptors) | superblock + primary GDT per `sparse_super` backup group; every group's block bitmap, inode bitmap, inode table |
| Inode walk | every in-use inode (`< s_first_ino` reserved, or `mode != 0`), traced through extents / indirect blocks — data **and** the metadata blocks describing them; the resize inode covers reserved-GDT, the journal inode its blocks |

It then flags block-bitmap / inode-bitmap divergence, wrong free-block /
free-inode counts (superblock + per group), and multiply-claimed blocks. Repair
rewrites the bitmaps + free counts from the computed state.

**Repair is withheld on `metadata_csum` / `uninit_bg` volumes** — their bitmaps
and descriptors carry crc checksums this pass doesn't yet recompute, so it
reports the issues but declines to rewrite (run `e2fsck`). Verified against
`e2fsck -fn` from e2fsprogs (`brew install e2fsprogs`).

## Check phases (NTFS example)

`crates/fs-pc/src/ntfs_fsck.rs` reconciles NTFS's **allocation bitmap** (`$Bitmap`, MFT
record 6) against the actual allocation walked from the MFT — the NTFS analogue
of exFAT's directory-tree bitmap reconciliation, but simpler in shape: on NTFS
every metadata file (`$MFT`, `$LogFile`, `$Boot`, `$Bitmap` itself, index
allocations) is a normal MFT record whose non-resident `$DATA` /
`$INDEX_ALLOCATION` runs describe its clusters, so a straight walk of every
in-use record produces the complete allocation with no special-casing of a
fixed on-disk layout.

The in-use cluster set is computed from:

| Source | Clusters marked in use |
|--------|-----------------------|
| MFT walk (records `0..mft_record_capacity()`) | every non-resident data-run cluster on every record whose header IN_USE flag is set, into a bitset laid out like `$Bitmap` (memory bounded by the bitmap, not by used space); sparse runs are skipped. Extension records are in-use records too, so `$ATTRIBUTE_LIST` files are traced in full. A cluster claimed twice is `CrossLinkedClusters`, a run past the end `OutOfRangeCluster` |

Compared against `$Bitmap`, divergence flags `BitmapUsedButFree` (record claims
a cluster the bitmap marks free) and `BitmapLeaked` (bitmap marks a cluster
allocated that nothing references). Alongside the bitmap the checker also
verifies:

- **$MFTMirr** — the mirror of the first 4 MFT records at `mft_mirror_cluster`;
  divergence → `MftMirrorMismatch`.
- **Backup boot sector** — the last sector of the volume must match the VBR;
  divergence → `BackupBootMismatch`.
- **VolumeDirty flag** — bit 0 of `$Volume`'s `$VOLUME_INFORMATION.flags`;
  warned when set (the bit `chkdsk` sets/reads).
- **Every MFT record** (`crates/fs-pc/src/ntfs_fsck_record.rs`) — the update
  sequence, `BAAD`, the header, attribute headers, run lists and sizes, and
  extension records against their base's `$ATTRIBUTE_LIST`. `$MFT:$BITMAP` is
  reconciled with the records' in-use flags and rebuilt on repair. A record in use but unreadable
  blocks both bitmap rebuilds.
- **Directory indexes** (`crates/fs-pc/src/ntfs_fsck_index.rs`) — every
  `$I30` B-tree is walked in order: INDX fixups, VCNs, node headers, balanced
  leaves, the index `$BITMAP`, collation order through the volume's `$UpCase`,
  and each entry against a live record with the same sequence and a matching
  `$FILE_NAME`. Every name must be indexed once, and a link count below
  the names (DOS names included) is an error, one above them a warning. Report-only.
- **System files** (`crates/fs-pc/src/ntfs_fsck_system.rs`) — records 0-11
  carry the names, parent and directory flag their numbers require; `$UpCase`
  is sane and matches its `$Info` checksum; `$Secure`'s `$SDS` entries match their headers, hashes and mirror,
  `$SII` and `$SDH` index the same descriptors, and every security id a record
  names is held, never beside a descriptor of the record's own; `$Extend`'s `$ObjId`, `$Reparse` and `$Quota` indexes agree with
  the records' object ids, reparse tags and owner ids. Report-only.
- **`$LogFile` and hibernation** — the restart area with the newest LSN must
  mark the volume clean (no client in use, as Windows 2000 and NT 4.0 leave it,
  or the clean flag, as Server 2003 does), and `hiberfil.sys` must not start
  with `hibr`. Otherwise `LogFileNotClean` / `VolumeHibernated` are warned
  (pending, not damage) and every repair is refused: the metadata is not final
  until Windows replays the log or resumes.

Repair rebuilds `$Bitmap` from the walked allocation, resyncs `$MFTMirr` from
the current first-4 MFT records, rewrites the backup boot sector from sector 0,
and clears VolumeDirty. All are non-destructive metadata rewrites — no MFT
record rewrites, no cross-link resolution (those are surfaced-only). Verified
against Windows `chkdsk` through `scripts/ntfs-chkdsk.ps1` (the oracle tests
run with `RB_CHKDSK_ORACLE=1` from an elevated prompt). The plan for the next
checks is `docs/ntfs_fsck_plan.md`.

## Check phases (QNX 2 example)

`fsck_qnx2` in `src/fs/qnx2.rs` (an adapter over `qnx2fs::Volume::check`) is check-only (every issue is
`repairable: false`; there is no `repair()`). It walks the tree from the root
entry, claiming each directory's and file's extent chain into a block-owner map,
then reconciles that map with the root's bitmap file:

| Pass | What it checks |
|------|---------------|
| Tree walk | Unreadable directories (`UnreadableDir`), nesting past 64 levels (`DirTooDeep`), deleted entries counted (and how many are still recoverable) but not claimed |
| Extent chains | Chains that cannot be followed (`BrokenChain`), back links that do not name the previous extent (`ExtentLink`, warning), blocks past the volume end (`BlockOutOfRange`) |
| Cross-links | A block held by two files or directories (`CrossLinked`) |
| Block counts | The entry's block count vs the blocks its extents hold (`BlockCount`, warning) |
| Bitmap | Blocks files hold that the bitmap marks free (`UnmarkedBlocks`, error); blocks marked in use that no file holds (`OrphanedBlocks`, warning). Block 1, the boot-loader blocks before the root, and the volume's last block (which the 3.00 formatter marks in use) are excluded. A volume with no readable bitmap file gets `NoBitmap` |

Stats add the volume's block / free-block counts and the deleted-entry count.
Clean on all 31 readable Unisys ICON disks; on the damaged Watcom BASIC disk it
names the two files whose headers sit in bad sectors and their lost blocks.
The write path was checked separately with the real QNX 4.10.01 `chkfsys` in
icon-emu (see `docs/PLAN-qnx.md`).
