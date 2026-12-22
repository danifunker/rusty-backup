# Rusty Backup — Filesystem & Format Coverage Audit

The **single source of truth** for what Rusty Backup can do with every
filesystem, container, and partition table today — a living support checklist
(Browse / Create / Edit / Shrink-Grow / fsck per filesystem in §1) plus the
notable formats it **cannot** yet handle (§6). First generated 2026-07-07 by
reading the `src/fs/mod.rs` dispatch hub, `src/partition/`, `src/rbformats/`,
`src/model/file_types.rs`, and every driver's trait impls directly (not the
prose docs, which had drifted — see [§7](#7-known-code-gaps--drift-fixed-in-this-sweep));
kept current as capabilities land (last: 2026-10-29 — QNX 2 read + edit + fsck,
QNX 4 real-media read, Sun QIC tape editing, SCP / HFE / `.emu` flux captures).

Companion docs: [`full_MiSTer_support_status.md`](full_MiSTer_support_status.md)
grades each MiSTer computer core; [`../README.md`](../README.md) is the
user-facing feature list; [`filesystem_completion_plan.md`](filesystem_completion_plan.md)
turns the gaps in §6 into a sequenced work-list. This file is the exhaustive
engine-level view.

## How to read the support columns

| Column | Meaning |
|---|---|
| **Detect** | `Auto` = recognized from on-disk signature/geometry; `String` = caller must declare the format (no on-disk signature); `via X` = reached only through another path |
| **Browse** | Read + list + extract files (Inspect tab, `rb-cli ls` / `get`) |
| **Edit** | Create / delete / write files (Edit Mode, `rb-cli put` / `rm` / `mkdir`) — implements `EditableFilesystem` **and** is wired into the edit dispatch |
| **Create** | Format a blank volume (`rb-cli new --fs`) |
| **Shrink/Grow** | Compact to minimum for backup and/or re-expand on restore. `compaction` = backup-side size reduction only; `in-place` = true volume resize |
| **fsck** | `check+repair` = detects and fixes; `check` = detects/reports only; `validate` = restore-time integrity gate, no interactive check |

**GUI Check/Repair access.** Every filesystem whose driver implements `fsck()` is reachable from `rb-cli fsck` (+ `--repair`). In the GUI there are two Check buttons: the **Inspect-grid** one (gated by `is_checkable_type` / `is_checkable_fs_name` / `is_checkable_retro_fs`, runs fsck async through `fsck_runner` over the block factory) covers everything factory-reachable — the big FS, Amiga OFS/FFS/PFS3/SFS, and the retro superfloppies (CBM, DragonDOS, RS-DOS, Acorn DFS, Human68k). The **browse-view** one covers HFS and Alto BFS/TFS (Alto packs open through the `open_pack` container path, not the factory).

Everything below is a **disk image or physical disk**; backup/restore itself
works on *any* filesystem at the raw sector level — these columns describe the
filesystem-*aware* value-adds (browse, edit, shrink, fsck) on top of that.

---

## 1. Supported filesystems

### PC / DOS / Windows

| Filesystem | Detect | Browse | Edit | Create | Shrink/Grow | fsck | Systems / era |
|---|---|---|---|---|---|---|---|
| FAT12 / FAT16 / FAT32 | Auto | Yes | Yes | Yes | Yes (in-place + defrag) | Yes (check + repair) | DOS, Windows 3.x/9x, MSX, universal |
| exFAT | Auto | Yes | Yes | Yes | Yes (in-place + defrag clone) | Yes (check + repair) | Modern removable media, large SD/CF |
| NTFS | Auto | Yes | Yes | Yes | Yes (in-place + defrag clone) | Yes (check + repair) | Windows NT / 2000 / XP+ |

### Classic Mac & Apple

| Filesystem | Detect | Browse | Edit | Create | Shrink/Grow | fsck | Systems / era |
|---|---|---|---|---|---|---|---|
| MFS (Macintosh File System) | Auto | Yes | Yes | Yes (`--fs mfs`) | N/A (fixed floppy) | check+repair | Mac 128K / 512K / Plus, 400 / 800 KB floppies (1984–86) |
| HFS (Mac OS Standard) | Auto | Yes | Yes | Yes | Yes (block-size clone) | check+repair | Classic Mac OS (System 7–9), 68k / early PPC |
| HFS+ / HFSX | Auto | Yes | Yes | Yes | Yes (defrag clone) | check+repair | Mac OS 8.1 → macOS; embedded + wrapped variants |
| HFV (flat HFS) | via HFS | Yes | Yes | Yes (`--fs hfv`) | Yes | check+repair | BasiliskII / SheepShaver — flat classic HFS ≤ 2047 MB, no APM wrapper |
| ProDOS | Auto / MBR 0xA8 / APM | Yes | Yes | Yes (`--fs prodos`) | Yes (in-place) | check+repair | Apple II / IIgs |
| Apple DOS 3.3 | Auto (140 KB only) | Yes | Yes | Yes (`--fs apple-dos`) | No | check+repair | Apple II 5.25" (`.dsk` / `.do` / `.po`, sector-order auto) |
| UCSD p-System | Auto | Yes | Yes | Yes (`--fs ucsd`) | — | check+repair | UCSD Pascal — Apple II/III, PC (contiguous flat FS); full quartet, clean-room-oracle-validated |
| Apple Lisa FS | Auto (tag-bearing DC42/DART) | Yes | No | No | No | No | Apple Lisa — reconstructed from 12-byte sector tags |

> **HFV** is the *write* side of classic HFS for BasiliskII / SheepShaver: a
> flat HFS volume with no APM wrapper, created via `rb-cli new --fs hfv`.
> Reads/edits/fscks flow through the HFS path; only creation is HFV-specific,
> capped at classic HFS ≤ 2047 MB.

### Linux / Unix / BSD

| Filesystem | Detect | Browse | Edit | Create | Shrink/Grow | fsck | Systems / era |
|---|---|---|---|---|---|---|---|
| ext2 / ext3 / ext4 | Auto | Yes | Yes | Yes | Yes (in-place) | Yes (check + repair, incl. ext4 metadata_csum crc32c) | Linux |
| btrfs | Auto | Yes | **No** (read-only) | No | Yes (volume resize) | validate | Modern Linux |
| XFS (v4 / v5) | Auto | Yes (v4 edit) | Yes (v4) | No | Grow only (disk-layout + `xfs_growfs`) | check+repair | SGI IRIX 6.x, Linux |
| JFS (JFS2) | Auto | Yes | **No** (read-only) | No | compaction | check+repair | IBM OS/2 Warp Server, AIX 5+, Linux JFS2 |
| ReiserFS (v3.5 / v3.6) | Auto | Yes | **No** (read-only) | No | compaction | No | Linux, late-1990s → mid-2000s |
| UnixWare BFS | Auto | Yes | No (read-only) | No | No | No | UnixWare, SCO OpenServer 5 `/stand` |
| OCFS2 | Auto | Yes | No (read-only) | No | No | No | Oracle cluster storage |
| ZFS | Auto | Yes | No (read-only) | No | No | No | One disk or one side of a mirror; no snapshots |
| OMFS | Auto | Yes | No (read-only) | No | No | No | Rio Karma, ReplayTV |
| Minix (V1 / V2 / V3) | Auto | Yes | Yes | Yes | — | check+repair | Minix, early Linux (pre-ext); full quartet, fsck.minix-validated |
| UFS / FFS (UFS1 / UFS2) | Auto | Yes | Yes | No | compaction | check+repair | 4.2/4.4BSD, FreeBSD, SunOS / Solaris, NeXTSTEP |

> UFS is browse + edit (create / delete / rename) + fsck with repair (replica
> superblock, block bitmap, orphan → `lost+found`). Its edit path was wired
> into the dispatch as part of this sweep — see [§7](#7-known-code-gaps--drift-fixed-in-this-sweep).

### SGI

| Filesystem | Detect | Browse | Edit | Create | Shrink/Grow | fsck | Systems / era |
|---|---|---|---|---|---|---|---|
| SGI EFS | Auto | Yes | Yes | Yes | Yes (in-place + aggressive shrink) | check+repair | SGI IRIX < 6.0 |
| SGI XFS | *(see Linux/Unix row above — same driver)* ||||||

### Amiga

| Filesystem | Detect | Browse | Edit | Create | Shrink/Grow | fsck | Systems / era |
|---|---|---|---|---|---|---|---|
| AFFS (OFS / FFS, Intl, DirCache) | Auto `DOS\0`..`DOS\7` | Yes | Yes | Yes | Yes (in-place) | check+repair (Disk Validator) | Commodore Amiga |
| PFS3 / PDS3 / muFS | String | Yes | Yes | Yes | Yes (in-place + defrag clone) | Yes | Amiga Professional File System 3 |
| SFS (Smart File System) | String | Yes | Yes (single-leaf btree) | Yes | Yes (in-place) | Yes | Amiga `SFS\0` / `SFS\2` |

### 8-bit & home micros

| Filesystem | Detect | Browse | Edit | Create | Shrink/Grow | fsck | Systems / era |
|---|---|---|---|---|---|---|---|
| CBM DOS (1541 / 1571 / 1581 / 8050 / 8250) | Auto | Yes | Yes | Yes | — (fixed geometry) | Yes | Commodore C64 / 128 / VIC-20 / C16 / PET. fsck = VALIDATE (BAM reconciliation), rewrite byte-verified vs `c1541 validate` |
| Atari DOS 2 (2.0S / 2.5) | Auto | Yes | Yes | Yes (`--fs atari`, SD) | — (fixed geometry) | check+repair | Atari 8-bit (400/800/XL/XE) |
| SpartaDOS, MyDOS, double-density DOS 2 | Auto | Yes | No (read-only) | No | No | No | Atari 8-bit |
| TRSDOS 2 / 6, LDOS, LS-DOS, NEWDOS/80 | Auto | Yes | No (read-only) | No | No | No | TRS-80 Model I / III / 4 |
| Oric Sedoric | Auto | Yes | No (read-only) | No | No | No | Oric Atmos / Telestrat |
| SAMDOS / MasterDOS, +D | Auto | Yes | No (read-only) | No | No | No | SAM Coupe, ZX Spectrum |
| N88-BASIC | Auto | Yes | No (read-only) | No | No | No | NEC PC-8801 / PC-9801 |
| Adam EOS | Auto | Yes | No (read-only) | No | No | No | Coleco Adam |
| ZX Microdrive (`.mdr`) | Auto | Yes | No (read-only) | No | No | No | ZX Spectrum Interface 1 |
| Opus Discovery | Auto | Yes | No (read-only) | No | No | No | ZX Spectrum |
| TR-DOS SCL archive | Auto | Yes | No (read-only) | No | No | No | ZX Spectrum |
| Thomson DOS | Auto | Yes | No (read-only) | No | No | No | Thomson TO / MO |
| MicroDOS / MKDOS / NORD | Auto | Yes | No (read-only) | No | No | No | Elektronika BK |
| Sharp MZ Disk BASIC | Auto | Yes | No (read-only) | No | No | No | MZ-80B / 700 / 800 / 2000 |
| VZ-DOS | Auto | Yes | No (read-only) | No | No | No | VTech Laser 200 / 310, VZ-200 / 300 |
| ISIS-II | Auto | Yes | No (read-only) | No | No | No | Intel MDS / Intellec |
| RS-DOS / Disk BASIC | Auto | Yes | Yes | Yes | — (fixed geometry) | Yes | Tandy CoCo 1 / 2 / 3. fsck = granule-table reconciliation vs the directory file chains (VALIDATE model): reclaims leaked granules, surfaces cross-links / broken chains |
| OS-9 / NitrOS-9 RBF | Auto | Yes | Yes | Yes (`--fs os9`) | — (fixed geometry) | check+repair | Tandy CoCo, Dragon, 6809 systems |
| DragonDOS | Auto | Yes | Yes | Yes | — (fixed geometry) | Yes | Dragon 32 / 64. fsck = bitmap reconciliation vs the directory extent chains (VALIDATE model), rewrites both dir-track copies |
| Acorn DFS | Auto | Yes | Yes | Yes | — (fixed geometry) | Yes | BBC Micro / Master, Acorn Electron. fsck = contiguous-file consistency (overlap + out-of-bounds detection; canonical descending-catalogue reorder as the repair) |
| TR-DOS | Auto | Yes | Yes | Yes (`--fs trdos`) | — (fixed geometry) | check+repair | ZX Spectrum Beta Disk (`.trd`, 80-/40-track SS/DS). Flat 128-entry catalogue of contiguous files, append at a first-free high-water mark. fsck = catalogue-packing check + disk-info-counter reconciliation (repair withheld on structural damage); full quartet, clean-room-oracle-validated |
| TI-99/4A | Auto | Yes | Yes | Yes (`--fs ti99`) | — (fixed geometry) | check+repair | TI-99/4A (flat V9T9 `.dsk`, SSSD/DSSD/DSDD). VIB allocation bitmap + sorted FDIR of extent-based FDRs, big-endian. fsck = VIB-bitmap-vs-directory-walk reconciliation + cross-link detection (repair withheld on structural damage); full quartet, validated against BOTH MAME's `imgtool` and a clean-room oracle |
| Acorn ADFS / FileCore | Auto / String | Yes | Yes (new-map E/F/HD + old-map D) | Yes (`--fs adfs`, E-format) | N/A (fixed floppy) | check+repair (new-map) | Acorn Archimedes, BBC Master, RISC OS. Old-map D-format read+write validated vs real Repton 3 / Lemmings |
| CP/M (2.2 / 3 / Plus) | **String** | Yes | Yes | Yes (`--fs cpm --cpm-preset`) | No | check+repair | Amstrad CPC/PCW, Einstein, SV-328, Altair, MultiComp, ZX +3 (9 DPBs — see §2) |
| Human68k (FAT12 / FAT16) | Auto / String | Yes | Yes | Yes | Yes (HDD in-place + defrag repack) | Yes | Sharp X68000 (big-endian FAT dialect). fsck = FAT allocation reconciliation vs the directory tree (VALIDATE model): reclaims lost clusters, resyncs the backup FAT copy, surfaces cross-links / broken chains |
| QDOS (QXL.WIN) | Auto / String | Yes | Yes | No | Yes (in-place resize) | No | Sinclair QL hard-disk container |

### Xerox research systems

| Filesystem | Detect | Browse | Edit | Create | Shrink/Grow | fsck | Systems / era |
|---|---|---|---|---|---|---|---|
| Alto BFS / TFS | Auto | Yes | Yes | Yes | Yes (resize) | Yes (CLI) | Xerox Alto (Diablo 31/44), Trident T-80/T-300. fsck = label/bitmap reconciliation vs the file page-chains (VALIDATE model): flags overlaps / broken chains read-only, rebuilds the DiskDescriptor free-page bitmap + count as the repair. Reached via `rb-cli fsck` — which has its own Alto branch because packs open through the `open_pack` container path, not the block-reader factory. `--repair` is allowed in place only for a `.pdi` input (it rebuilds + writes back as a PARC Disk Image; other containers would have their format changed). In the GUI, Check/Repair is on the **browse-view** toolbar (gated on `fs_type == "Alto BFS"`), since Alto packs open through `BrowseSession`/`open_pack` and repair self-persists as PDI — the block-factory inspect-grid path can't reach them. |
| Pilot / Cedar | Auto | Yes | No (read-only in GUI) | (test infra) | No | No | Xerox D-machines (Dolphin / Dorado / Dandelion) |

### QNX

| Filesystem | Detect | Browse | Edit | Create | Shrink/Grow | fsck | Systems / era |
|---|---|---|---|---|---|---|---|
| QNX 2 | Auto (root entry at byte 68 of block 1); MBR 07 / 08 / 09 on ICON / LEXICON disks | Yes | Yes | No | No | check | Unisys ICON / LEXICON (QNX 2.x): 800 KiB floppies and 10 / 64 MB fileserver hard disks. Owner `group.member`, ICON attribute letters (`rwaem` / `rcbm`) mapped onto Unix modes, dates (4-bit year, 1980-1995), deleted entries on request, RS -> LF on extract. Edit = create (128-block extents), mkdir, rename, delete (as `frel`), chmod, chown; verified with real QNX 4.10.01 `chkfsys` in icon-emu. fsck = extent chains, back links, cross-links, entry block counts, bitmap vs held blocks, orphaned blocks. Padded-head MFM-reader images (ST-251 stored 820 x 8 x 17) read and written with the drive's own geometry, bad-block table remapped. 640 KiB disks not yet seen |
| QNX 4 | Auto (probed before FAT); MBR 0x4D-0x4F | Yes | **No** (read-only) | No | No | No | QNX 4.x, Neutrino 6.0-6.3. Checked on the real `qnxfs1g.img` (its boot block carries a FAT-like `QNX4FS` BPB) |
| QNX 6 Power-Safe | Auto; MBR 0xB1-0xB4 | Yes | **No** (read-only) | No | No | No | QNX Neutrino 6.4+, either byte order. Synthetic volumes only; not yet checked on real QNX 6 media |

### Tape images

| Format | Detect | Browse | Edit | Create | Shrink/Grow | fsck | Systems / era |
|---|---|---|---|---|---|---|---|
| Sun QIC tape (SUN2TAPE `.qic`) | Auto | Yes | Yes (inside tar, `.tar.Z` and UFS miniroot tape files) | No | N/A | No | Sun-2 / Sun-3 (MiSTer cores' format). Every edit rebuilds the whole tape and keeps the original as `<name>.bak` (`.bak.1`, ... never overwritten); untouched members / tape files stay byte-identical, `.Z` sections recompressed by a compress(1)-compatible encoder. Tape files themselves are not added / removed / renamed. **Not yet verified on Sun hardware** |

### Detect-only scaffolds & fallback

| Filesystem | Detect | Browse | Notes |
|---|---|---|---|
| QDOS Microdrive (`.mdv`) | Auto | **Detect only** | Cartridge name surfaced; directory walk not implemented (`Unsupported`) |
| ANDOS | Auto / String | **Detect only** | Signature probe surfaces "ANDOS"; browse returns `Unsupported`. Soviet BK0011M / Elektronika BK |
| Carve (raw recovery) | Fallback | Yes (synthetic) | Last-resort for unmountable / NDOS images: whole-disk blob + carved text/JSON runs + Amiga bootblock |

**Totals:** ~30 filesystem drivers — **27 editable+wired**, **8 with an
interactive fsck** (AFFS, EFS, HFS, HFS+, JFS, Minix, UFS, XFS — all repair;
JFS and Minix repair by adopting orphaned inodes into `/lost+found`),
**18 create-blank**, **2 detect-only scaffolds**, **1 recovery fallback**.

---

## 2. CP/M disk-parameter blocks (DPBs)

CP/M has no on-disk signature, so the format is declared explicitly
(`--fs cpm:<preset>`). 44 presets ship (`crates/fs-cpm/src/cpm_diskdefs.rs`):

| Preset | Machine / format |
|---|---|
| `amstrad_data` | Amstrad CPC 6128 data format (no reserved tracks) |
| `amstrad_sys` | Amstrad CPC 6128 system format (2 boot tracks) |
| `amstrad_pcw` | Amstrad PCW 8256/8512 Format A (3" CF2, 180 KB SS) |
| `einstein` | Tatung Einstein 80T DS 10×512 |
| `svi328_cpm` | Spectravideo SV-328 CP/M (80 KB SS, 40-track) |
| `altair_8in` | MITS Altair 8800 8" SSSD (26×128, 77 track) |
| `ibm_3740` | IBM 3740 8" SSSD, skew 6 |
| `altair_cf` | Altair-Z80 CF / IDE image (8 MB chunks) |
| `multicomp` | Grant Searle MultiComp SD (80×10×512 SS) |
| `zxplus3` | ZX Spectrum +3 / +3DOS (Amstrad-data compatible) |
| `kaypro_ii` | Kaypro II (and 2): 5.25" single-sided |
| `kaypro_4` | Kaypro 4 / IV: 5.25" double-sided |
| `osborne_1` | Osborne 1, double density |
| `osborne_1_sd` | Osborne 1, single density |
| `osborne_4` | Osborne 4 / Vixen |
| `epson_qx10` | Epson QX-10, 400 KB |
| `dec_rx50` | DEC Rainbow and Professional, RX50 |
| `cpm86_160k` | IBM PC CP/M-86, 160 KB |
| `cpm86_320k` | IBM PC CP/M-86, 320 KB |
| `cpm86_720k` | CP/M-86, 720 KB |
| `cpm86_1440k` | CP/M-86, 1.44 MB |
| `pcw_720k` | Amstrad PCW 8512 / 9512 drive B, CF2DD |
| `microbee_40` | Microbee and Dreamdisk, 40-track |
| `dreamdisk_80` | Microbee Dreamdisk, 80-track |
| `northstar_ssdd` | North Star Horizon, single-sided double density |
| `northstar_dsdd` | North Star Horizon, double-sided double density |
| `z100_ssdd` | Zenith Z-100, 160 KB |
| `z100_dsdd` | Zenith Z-100, 320 KB |
| `robotron_1715` | Robotron 1715 |
| `bondwell_12` | Bondwell 12 |
| `bondwell_14` | Bondwell 14 |
| `ampro_400k` | Ampro Little Board, 48 tpi double-sided |
| `ampro_800k` | Ampro Little Board, 96 tpi double-sided |
| `morrow_md3` | Morrow Micro Decision MD3 |
| `visual_1050` | Visual 1050 |
| `memotech_03` | Memotech MTX, type 03 |
| `memotech_07` | Memotech MTX, type 07 |
| `rml_380z` | Research Machines 380Z, single density |
| `svi_707` | Spectravideo SVI-707 drive |
| `nc200` | Amstrad NC200 running cpmish |
| `p112` | P112 single-board computer |
| `timex_fdd3000` | Timex FDD 3000 |
| `intel_mds_dd` | Intel MDS, 8-inch double density |
| `vector_06c` | Vector-06C MicroDOS (parameters from its emulator community, no disk checked) |

The DPB registry is the extension point for **any** other CP/M machine
(TRS-80 CP/M, Televideo, Xerox 820, …) — a new format is a table entry, not
a new driver.

---

## 3. Optical-disc filesystems

Read through the [`opticaldiscs`](https://github.com/danifunker/opticaldiscs-rs)
crate (v0.10, `optical` feature). **Browse + extract only** — no edit / resize /
fsck on the disc filesystem itself. Container formats opened: ISO 9660 (`.iso` /
`.toast`), BIN/CUE, CHD-CD, MDF/MDS, NRG, CCD, MDX, DiscJuggler `.cdi` (raw
2352-byte-sector images auto-detected inside a bare `.iso`). `rb-cli optical
info --format json` reports the volume metadata leniently (PVD identity, RR /
Joliet / UDF flags, El Torito boot catalog, HFS/APM). **El Torito boot images**
are a first-class exception to "read-only": `optical boot extract` pulls a boot
image out as a nested disk image — then the filesystem drivers above browse /
edit / fsck it — and `optical boot replace` writes an edited image back into the
catalog (raw `.iso`).

| Filesystem | Typical discs |
|---|---|
| ISO 9660 (+ Joliet, Rock Ridge) | PC / Unix / mixed data CDs & DVDs |
| High Sierra | Pre-ISO 9660 CD-ROMs (early Microsoft / IBM titles) |
| UDF (1.02–2.01) | DVDs, data discs |
| HFS / HFS+ | Classic Mac & Mac OS X CDs / DVDs, "Mac/PC" hybrids |
| SGI EFS | IRIX install / distribution CDs |
| UFS / FFS | Tru64 / Solaris CDs, NeXT / OpenStep / Rhapsody discs |
| VMS ODS-2 / Files-11 | OpenVMS (VAX / Alpha) discs |

Gap: UDF 2.50+ metadata-partition discs (Blu-ray) are **detected only**.

---

## 4. Container / image formats

**Whole-disk wrappers** (`src/rbformats/`):

| Format | Read | Write | Notes |
|---|:---:|:---:|---|
| Raw (`.img/.raw/.bin/.dd/.hda/.hdv/.hdf/.hds`) | Yes | Yes | Passthrough, sparse zero-skip |
| VHD fixed / dynamic | Yes | Yes | + VHD export |
| QCOW2 v2/v3 | Yes | Yes | + in-place edit; `qemu-img`-clean |
| VMDK flat / sparse | Yes | Yes | Allocate-on-write edit |
| VDI / VHDX / Parallels / QED | Yes | No | `dsk_vm::mapped`; no snapshots or parents |
| MAME CHD (disk + CD-cooked) | Yes | Yes | In-process libchdman-rs; expand |
| 2MG | Yes | Yes | Apple II |
| DiskCopy 4.2 (+ Twiggy) | Yes | Yes | Twiggy read-only |
| WOZ 1 / 2 | Yes | Yes | Apple nibble/bitstream |
| DART | Yes | No | Compressed Apple/Lisa (LZH/RLE) |
| UDIF DMG / NDIF | Yes | No | Compressed Apple images |
| WinImage IMZ | Yes | No | ZIP-wrapped (incl. encrypted) |
| Norton Ghost (`.gho/.ghs`) | Yes | No | File-aware + password + span sets |
| cb-dos (`.cbk`) | Yes | Yes | Native single-file backup; pack / unpack stream (chunk CRCs checked as they pass) |
| gzip (`.gz/.adz/.hdz`), `.zip` disk | Yes | `.adz/.hdz` | Transparent decompress |

**Floppy-container decoders** (`src/rbformats/containers/`):

| Kind | Read | Write | Machines |
|---|:---:|:---:|---|
| MSA | Yes | Yes | Atari ST |
| D88 | Yes | Yes | X68000, PC-88/98, MSX, FM-7 |
| JV1 / JV3 / DMK | Yes | No | TRS-80 |
| Oric `MFM_DISK` | Yes | No | Oric |
| SAM Coupe SAD | Yes | No | SAM Coupe |
| XDF / HDM / DIM | Yes | Yes | X68000 / PC-98 / DiskExplorer |
| ATR | Yes | Yes | Atari 8-bit |
| G64 / G71 | Yes | Yes (from d64) | Commodore GCR |
| EDSK / DSK (CPCEMU) | Yes | **No** | Amstrad CPC/PCW, Einstein, Oric |
| ImageDisk (`.imd`) | Yes | No | Dunfield's per-track sector dumps, all record types; placed by physical side and the sector map (never the head map, which ICON fills with F0h / F2h); unavailable and data-error sectors join the flux fault report |
| TeleDisk (`.td0`) / CopyQM (`.cqm`) | Yes | No | `dsk_floppy::{td0, cqm}`; TeleDisk 1.x compression refused |
| PC-98 `.hdi` / `.nhd` / `.hdd` / `.fdi` | Yes | In place | `dsk_vm::pc98`, a window past the header |
| EnCase `.E01` | Yes | No | `dsk_vm::ewf`; split images too |
| AFF `.aff` | Yes | No | `dsk_vm::aff`; version 3 |
| Apple II `.nib` / `.nb2` | Yes | No | `dsk_apple::nib`, through the WOZ sector decoder |

**Flux / low-level captures** (`src/rbformats/flux/`, all read-only; decoded to
a flat sector image):

| Kind | Read | Write | Notes |
|---|:---:|:---:|---|
| KryoFlux stream set (`NN.S.raw`) | Yes | No | Open any one stream, the whole set opens |
| SCP (`.scp`) | Yes | No | SuperCard Pro / Greaseweazle native capture |
| A2R v2 / v3 (`.a2r`) | Yes | No | Applesauce raw captures (`STRM` / `RWCP`), every timing capture and revolution; IBM-format disks only (no GCR from flux) |
| HFE v1 / v3 (`.hfe`) | Yes | No | HxC; v3 rate / skip-bits / weak-bit opcodes |
| MFM reader capture (`.emu`) | Yes | No | Gesswein MFM reader, ST-506 hard disks; Intel iSBC 214 (ICON / LEXICON) only, other sector formats refused by name |

Floppy flux decodes as IBM MFM, IBM FM (incl. Acorn DFS records from 0) or
AmigaDOS MFM, picked by probing tracks; a phase-tracking PLL follows the bit
cell, and when no copy of a sector passes CRC a byte vote of 3+ copies is kept
only if its CRC holds. Unreadable sectors are zero-filled, named in a CLI
warning and listed in the GUI Inspect tab. Sectors are placed by the ID's
cylinder and record and the side the capture read them from, so ICON (QNX 2)
disks, whose IDs say head F0h / F2h, decode as two sides; Inspect notes the
odd head bytes. SCP / HFE checked byte-identical
against Greaseweazle `gw convert` output of ICON, Amiga ADF and Acorn DFS disks;
the `.emu` ST-251 capture decodes byte-identical to its sector dump. Applesauce
A2R v3 captures of two ICON diskettes (640K and 800K) read every sector, and one
disk's A2R and IMD decode to identical images.

Gaps here: **EDSK write**; **GCR (Apple / Commodore) from flux**; and the
track-container family still unread (TD0, 86F, IPF, NIB) — the
[fluxfox](https://github.com/dbalsom/fluxfox) crate is the candidate
infrastructure (see MiSTer status doc §"Prior art").

---

## 5. Partition tables

| Scheme | Parse | Edit | Build | Notes |
|---|:---:|:---:|:---:|---|
| MBR | Yes | Yes | Yes | Incl. extended/logical, CHS patch |
| GPT | Yes | Yes | Yes | Protective-MBR paired, CRC refresh |
| APM (Apple) | Yes | Yes | Yes | 68k / PowerPC Macs |
| RDB (Amiga) | Yes | Bootable-flag only | — | RDSK + PART chain; carries `DosType` |
| SGI Volume Header | Yes | Yes | Yes | IRIX; 16 slots + volume dir |
| AHDI (Atari ST/TT/Falcon) | Yes | **No** | Yes | Big-endian, XGM chains |
| X68000 / Sharp | Yes | **No** | Yes | 256/512/1024-B sectors |
| None (superfloppy) | Yes (~30 fs hints) | — | — | FS auto-detected at sector 0 |

Gaps: **AHDI and X68000 partition editing** (build works, in-place edit bails);
BSD disklabels and Solaris VTOC slices as first-class partition schemes.

---

## 6. Gap analysis — what is *not* supported

No canonical "every filesystem ever made" list exists, but cross-referencing
[Wikipedia's list of file systems](https://en.wikipedia.org/wiki/List_of_file_systems)
against the mission — **backup / restore / inspect of vintage-computer disk
images, with a MiSTer-FPGA lean** — the gaps sort into four bands.

### High value (retro, disk-image, plausible demand)

| Filesystem | Systems | Why it matters | Prior art |
|---|---|---|---|
| **UCSD p-System** | Apple II/III, IBM PC, many | Cross-platform Pascal environment; common on Apple II archival disks | a2kit has partial p-System |
| **HPFS** | OS/2 | The defining OS/2 filesystem; PC-preservation gap | TotalImage (C#, portable) |
| **Minix FS** | Minix, early Linux | Small, well-documented; the FS Linux booted on in 1991 | Linux kernel `fs/minix` |
| ~~**TR-DOS**~~ (done) | ZX Spectrum (Beta Disk) | MiSTer **ZX-Spectrum** core; native Spectrum disk FS | full quartet shipped — see §1 |
| ~~**TI-99 FS (VIB / FDIR)**~~ (done) | TI-99/4A | MiSTer **TI-99_4A** core | full quartet shipped — see §1 |
| **Atari DOS 3** | Atari 8-bit | SpartaDOS and MyDOS shipped; DOS 3 is another format | — |
| **APFS** (read) | Modern macOS | Rising relevance for later Mac SSD images | Apple spec public |

### Medium value (niche machine or workstation)

- **SquashFS write** (browse / extract shipped — `src/fs/squashfs.rs`) — the
  one modern-Linux filesystem that reaches our users: AppImages (we ship one),
  Raspberry Pi OS / DietPi / Buildroot images, live-media
  `filesystem.squashfs`, OpenWrt, SteamOS. Read landed; the remaining gap is
  edit, which is rebuild-only by construction — read the scoping note below
  before planning it, the caveats are not the usual ones
- **ADFS write completion + double-sided `.dsd`** (upgrade the existing Partial)
-   **Atom DOS** — each a MiSTer core in the floppy long-tail
- **AIX JFS1** — the pre-JFS2 format; currently detected then rejected
- **Veritas VxFS**, **Tru64 AdvFS**, **Solaris QFS** — commercial-Unix
  workstation filesystems (we cover SGI EFS/XFS; the rest are gaps)
- **OpenVMS ODS-2 on a raw disk** — we read ODS-2 on *optical* only
- **Apple SOS** (Apple III), **Apple DOS 3.2** (13-sector), **Apple Pascal**
- **CD-i / Video-CD structure**, **El Torito boot-catalog** emulation-image
  extraction, **UDF 2.50+ metadata partition** (optical extras)

### Low value (Soviet / hobby / research)

- Finish the **ANDOS** and **QL Microdrive** scaffolds; **CSIDOS**,
  **MicroDOS** (Vector-06C), **Specialist-MX**
- **Reiser4**, **NILFS**, **F2FS**, **bcachefs**, **HAMMER/HAMMER2**
  (modern/experimental Linux & BSD — detected-not-read where they collide with
  supported magics)

### Explicitly out of scope

Not disk images of vintage machines — no plan to support:

- **Modern flash translation FS** — YAFFS (JFFS2, UBIFS, F2FS and cramfs are read; see
  `docs/format_gap_audit.md`)
- **SquashFS itself is no longer in this list** — the Buildroot-appliance
  exception it anticipated. Read-only support shipped: see
  `crates/fs-squashfs/src/squashfs.rs` — v4.0, every compressor, browse + read.
  Write is not in-place under any implementation — see the scoping note below.
- **Network / distributed / clustered** — NFS, SMB/CIFS, AFS, Ceph, Lustre,
  GlusterFS, ZFS pools over several disks
- **Pseudo / virtual** — procfs, sysfs, tmpfs, overlayfs, FUSE shims
- **Mainframe** — z/OS VTOC/VSAM, VM/CMS, and other non-sector-image stores
- **Windows Server modern** — ReFS

### Scoping note — SquashFS

SquashFS sat in "explicitly out of scope" until read-only support shipped
(`src/fs/squashfs.rs`). It's the only modern-Linux filesystem our users
routinely hit. But "full support" does **not** decompose the way it does for
every other driver in the tree, so the four README columns are answered
separately here.

**Browse / extract / backup — shipped.** v4.0, stable since 2009 and completely
specified. gzip (`flate2`), zstd, lz4 (`lz4_flex`) and xz/lzma (`lzma-rs`) come
from dependencies; LZO has a small decoder of our own
(`crates/fs-squashfs/src/lzo.rs`). Backup works via the raw whole-partition
path; smart compaction is a no-op win (the image is already compressed).

**Edit — rebuild-only, never in place.** This is inherent to the format, not an
implementation shortcut: there is no free-space bitmap, no allocation metadata,
and everything is densely packed and sorted. `mksquashfs` rewrites the whole
image even to append one file. The pattern already exists here
(`ContainerEditSession` decode-to-temp / re-encode-on-commit, plus
`archive_fs` / `mem_archive` presenting archives as `Filesystem`), so
`EditableFilesystem` is reachable — with caveats that have no analogue
elsewhere in the tree:

- commit is O(image size), not O(edit);
- **a rebuilt image is not byte-identical to the original even with zero
  edits** — block packing, fragment packing, dedup and compressor tuning all
  differ per mksquashfs version. For a tool whose pitch is fidelity that is a
  real behavioural break from every other filesystem here;
- the rebuilt image's *size* is not knowable before the rebuild runs, because
  everything is compressed. That is what forces the size prompt described in
  `docs/squashfs_edit.md` — unlike every other editable filesystem here, we
  cannot answer "will this file fit?" from a free-space counter.

**fsck — a verifier, not a repairer.** There is no upstream squashfs fsck; a
read-only filesystem can't go inconsistent through normal use. And squashfs
carries **no checksums anywhere**, so corruption surfaces only as a
decompression failure and there is no redundancy to repair *from*. What's
buildable is a structural validator ("does every metadata block, inode, dirent
and data block decompress and cross-reference"). Useful; not repair.

**Shrink / expand — not meaningful in the in-place sense.** The image already
*is* its minimum size, so `defragmented_minimum_size` ≈ `total_size`; growing
means rebuilding.

---

## 7. Known code gaps & drift (fixed in this sweep)

Discrepancies between the code and the prose docs, found while auditing. The
doc-side items were corrected in the same commit as this file; the code-side
items are logged for follow-up.

**Doc drift (fixed):**

1. **JFS, ReiserFS, UFS shipped full read drivers but were missing from the
   README Filesystems table** — now listed.
2. README Filesystems table was also missing **MFS, Apple DOS 3.3, CP/M, ADFS,
   QDOS** (all implemented) — now listed.
3. MiSTer status doc understated **QDOS** as "read" — it is read + write +
   in-place resize.

**Code gaps (one fixed here, rest logged for follow-up):**

4. **UFS edit — FIXED in this sweep.** `impl EditableFilesystem for
   UfsFilesystem` was complete and fixture-tested but unreachable — no arm of
   `open_editable_filesystem` routed `"ufs"`. It is now wired into the `0x00`
   and `0x83` arms (mirroring the read dispatch), guarded by a dispatch-level
   regression test. UFS is read + edit + fsck-with-repair.
5. **XFS has no shrink or backup compaction — a known, accepted limitation.**
   It edits (v4) and fscks/repairs, but has no `CompactXfsReader` or in-place
   resize, so XFS backups are written full-size. Grow is disk-layout-level only
   (`xfs_growfs`); clone-into-fresh shrink is the planned path (OPEN-WORK §2.2).
6. **JFS fsck repair — FIXED.** `repair()` now adopts orphaned
   (allocated-but-unreachable) fileset inodes into `/lost+found/ino_<inum>`,
   creating `/lost+found` when absent. This pulled forward the JFS edit
   primitives (inode allocator + inline dtree insert + dinode write-back)
   behind `EditableFilesystem`; general create/delete/rename remain
   `Unsupported`. Every structural write is oracle-verified against real
   `fsck.jfs` (`scripts/jfs-oracle.sh`). Now on par with the other repairing
   fscks: AFFS, EFS, HFS, HFS+, UFS (replica SB / bitmap / orphan), XFS (R1–R8).
7. **AIX JFS1 and Reiser4 are detected then rejected** — magic recognized,
   read not implemented.
8. **fsck reach exceeded the Inspect-tab "Check" button — FIXED.** The button
   gate (`is_checkable_type`) enabled only classic HFS + AmigaDOS, but
   browse-view and `rb-cli fsck` call `fs.fsck()` directly, so AFFS, EFS, HFS,
   HFS+, JFS, UFS, and XFS all actually run. The gate now also consults
   `is_checkable_fs_name(type_name)` — the resolved family the inspect grid
   shows after content-probing — so the Unix filesystems (SGI EFS, UFS/FFS,
   XFS, JFS) and HFS+ get the "Check" button too. The button lives inside the
   `partition_is_browsable` block, and fsck reuses the same `open_filesystem`
   factory as Browse, so routing is guaranteed to match. Guarded by
   `checkable_fs_name_covers_probed_unix_families`.

---

## Maintenance

When you add or change a filesystem / container / partition driver, update this
file alongside the three surfaces in [`../CLAUDE.md`](../CLAUDE.md)'s
"Pre-commit documentation sync" checklist (README tables,
`full_MiSTer_support_status.md`, `DISK_IMAGE_EXTS`). This audit is the
superset view; the others are the user- and core-facing slices of it.
