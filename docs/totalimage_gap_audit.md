# TotalImage gap audit (2026-12-21)

A format-by-format comparison of [TotalImage](https://github.com/TotalImage/TotalImage)
(MIT, C# / .NET, WinForms) at upstream commit `9cc43c0` (2026-11-30) with
Rusty Backup's `main` at `ddd6c98f`. It refreshes the 2026-05-31 survey in
[`full_MiSTer_support_status.md`](full_MiSTer_support_status.md) § Prior art.
Since that survey, TotalImage has added PC-98 containers, PCjs, NTBackup tapes
and a Windows CE flash partition map.

TotalImage is a PC / DOS / Windows tool. Everything it opens is a subset of
the PC world, so every gap below is a PC-side format. MIT lets us port with
attribution. Nothing links across languages, so each item is a Rust port.

## What TotalImage handles

| Kind | TotalImage | Rusty Backup |
|---|---|---|
| FAT12 / 16 / 32 | read + write | read + edit + resize + fsck |
| exFAT | read + write | read + edit + resize + fsck |
| NTFS | read-only | read + edit + resize + fsck |
| ISO 9660 / Joliet / High Sierra | read-only | read (+ Rock Ridge), build |
| UDF | read-only, incl. **metadata partition (2.50+)** and **virtual partition (VAT)** | read 1.02-2.01; 2.50+ detected only; no VAT |
| **MTF** (Microsoft Tape Format, NTBackup) | read-only | **missing** |
| **IMGFS** (Windows CE ROM, with PE module rebuild + Xpress) | read-only | **missing** |
| MBR / GPT | read + write | read + write |
| **Microsoft Flash** (`MSFLSH50` table, Windows CE flash) | read + write | **missing** |
| Raw sector images | `.img .ima .vfd .flp .dsk .hdm .360 .720 .12 .144 .288 .iso` | the same content opens, but **`.vfd .flp .360 .720 .12 .144 .288` are missing from the picker** |
| VHD (fixed / dynamic) | read + write | read + write |
| IMZ / ZIP (WinImage) | read + write | read + write (`dsk-imz`) |
| **Anex86 `.fdi` / `.hdi`** (PC-98) | read + write | **missing** |
| **T98-Next `.nhd`** (PC-98 HDD) | read + write | **missing** |
| **PCjs `.json`** disk images | read + write | **missing** |
| **SIMH `.tap`** carrying NTBackup | read-only | **missing** (tape layer is §3.6 of OPEN-WORK) |
| **BPB-less FAT floppies** (geometry inferred from size + media byte; BPB at 0x04 for Z-100, 0x50 for Apricot) | yes, ~28 floppy geometries | **missing**: `fs-pc/src/fat.rs` needs a BPB at the standard offset |

## Priorities

Ranked by how often our users meet the format (DOS / Win 9x / early-Linux
media first), then by effort.

### P0. Picker extensions for raw floppies. Effort: XS

`.vfd .flp .360 .720 .12 .144 .288` are plain sector images that already
open by content. Add them to `DISK_IMAGE_EXTS` with a regression test. This
is the only change needed.

### P1. BPB-less FAT detection and the floppy geometry table. Effort: S-M

This was item A1 in `mister_filesystem_implementation_plan.md` and is still
open. DOS 1.x 160 / 180 / 320 KB disks carry no BPB, and neither do some
Atari ST and MSX disks. Today they fail to open as FAT.

Port the following:

- `FatFactory.cs`: infer the geometry from image size, media byte and a
  validated pair of FATs (4 rounds). Try the BPB at 0x04 (Zenith Z-100) and
  0x50 (Apricot). Special-case Acorn DOS 800K and Victor 9000.
- `FloppyGeometry.cs`: the geometry table, which also gives `new volume fat`
  its presets. These include DMF 1680 KB (1 KB and 2 KB clusters), 1722 KB,
  2.88 MB, the 8" 86-DOS / MS-DOS formats and Tandy 2000.

The work goes in `crates/fs-pc` (crate bump and publish), with one unit test
per geometry built from synthetic images.

### P2. PC-98 and PCjs containers. Effort: S each

- **Anex86 `.fdi` / `.hdi`**: a small header in front of raw sectors.
  `.fdi` collides with the Spectrum "Formatted Disk Image", so detect it from
  the header, never from the extension alone.
- **T98-Next `.nhd`**: a header with geometry and a comment, then raw sectors.
- **PCjs `.json`**: sectors are stored per track in JSON and the format
  rewrites cleanly. Detect it from the content and don't register `.json`
  for OS file association (it belongs in `NON_ASSOCIATED_EXTS`).

These go in `crates/dsk-floppy` (or a new `dsk-pc98`) and are wired through
`rbformats::containers`.

A PC-98 hard disk inside `.hdi` / `.nhd` uses the **PC-98 IPL partition
table**, which neither tool parses. Without it, the hard-disk images open
only as raw blobs. Doing it properly means adding `part-tables/src/pc98.rs`,
which is beyond TotalImage parity.

### P3. NTBackup: MTF + SIMH `.tap`. Effort: M

An NT 4 / 2000 / XP backup is either a `.bkf` file or a tape. Plan:

- Port `MtfFileSystem.cs` (about 590 lines) as a read-only `Filesystem`
  for browse and extract. The same code serves `.bkf` files, which
  TotalImage doesn't list.
- Add SIMH `.tap` record framing (`TapStream.cs`) to `dsk-tape`. That
  framing is also the first piece of OPEN-WORK §3.6's general tape layer
  (DEC SIMH / AWS / HET).

### P4. UDF VAT and metadata partition. Effort: M

This needs a version bump and publish of the `opticaldiscs-rs` crate.

- **VAT** reads packet-written CD-R / CD-RW (Adaptec DirectCD, Roxio /
  Nero InCD), which were common on Win 98 / ME.
- **Metadata partition** covers UDF 2.50 / 2.60 (DVD+VR, Blu-ray data).

TotalImage's `UdfFileSystem.cs` resolves both kinds of partition map.

### P5. Windows CE IMGFS + Microsoft Flash table. Effort: L. Niche

These are PocketPC / Windows Mobile ROM dumps. The port is large: an IMGFS
parser (about 1200 lines), a PE module rebuilder (about 700 lines), an
Xpress decoder and the `MSFLSH50` partition map. None of it is retro-PC
backup media. Leave it unscheduled unless someone asks. It is a candidate
for OPEN-WORK §9 (excluded).

## Not gaps

TotalImage also has a pending-changes editor, a hash calculator and Windows
shell integration. We already have equivalents (sync-boundary edits,
`.sha256` / `.crc32` sidecars, OS associations), so these are not gaps.
