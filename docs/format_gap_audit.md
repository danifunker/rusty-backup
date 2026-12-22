# Format gap audit: TotalImage and Aaru (2026-12-21)

A format-by-format comparison of Rusty Backup's `main` (`ddd6c98f`) with two
other disk-image tools:

- [TotalImage](https://github.com/TotalImage/TotalImage), commit `9cc43c0`
  (2026-11-30). MIT, C# / WinForms.
- [Aaru](https://github.com/aaru-dps/Aaru) (formerly DiscImageChef), commit
  `9798a85` (2026-12-11). LGPL-2.1-or-later, C#.

The optical side counts what the `opticaldiscs` crate (0.16.3) already reads.

This audit refreshes the 2026-05-31 survey in
[`full_MiSTer_support_status.md`](full_MiSTer_support_status.md) § Prior art.

**Licensing.** TotalImage code can be ported with attribution. Aaru is LGPL,
so a port is a derived work under LGPL; [`license_audit.md`](license_audit.md)
already tracks one such case (`shrinkwrap.rs`). Most of our crates are MIT,
so for Aaru, reimplement from the on-disk layout and cite Aaru as a reference
for facts, the way `partition/x68k.rs` was done. Don't port Aaru code.

**Read vs edit.** Aaru reads filesystems read-only and never writes one. Where
both tools cover a format, we are usually ahead: we edit, resize and fsck.
The gaps below are formats we can't open at all.

## Merged priority list

The ranking puts our users first: DOS / Win 9x / early-Linux media, vintage
Mac, Amiga and 8-bit, and the MiSTer cores. Effort breaks ties.

| # | Gap | Source | Effort | Why |
|---|---|---|---|---|
| ~~P0~~ (shipped) | Picker extensions `.vfd .flp .360 .720 .12 .144 .288` | TotalImage | XS | Plain sector images that already open by content |
| P2 | Lisa **BLU** (Basic Lisa Utility) | Aaru | S | ProFile / Widget dumps; we already read LisaFS and Profile volumes |
| P2 | PCjs `.json` | TotalImage | S | Content-detected; never associate `.json` |
| P3 | Forensic containers **EWF2 `.Ex01`**, **AFF4** | Aaru | M | Archives (e.g. donated vintage drives) are often imaged this way |
| P3 | Other DOS floppy imagers: DiskDupe `.ddi`, SaveDskF, HD-Copy, MaxiDisk, DRI DiskCopy, Apridisk, CrunchDisk, Snatch-It, WinCatch / WCDiskImage, TheDuplicator, RayDIM, QRST, Xpack | Aaru | S each | Long tail; batch them behind the TeleDisk work |
| P3 | NTBackup: **MTF** (`.bkf`) | TotalImage | M | Needs a real backup to check against |
| P3 | UDF **VAT** (packet-written CD-RW) + **metadata partition** (2.50+) | both | M | In `opticaldiscs-rs`; crate bump + publish |
| P3 | Compressed / proprietary ISO wrappers: UltraISO `.isz`, PowerISO `.daa`, MagicISO `.uif`, BlindWrite `.b5t/.b6t`, EasyCD, WinOnCD | Aaru | M each | Early-2000s download archives; `opticaldiscs-rs` |
| P3 | **Xbox**: FATX + the fixed Xbox HDD partition layout | Aaru | M | Xbox HDD backups are a big retro-scene use; GDFX discs already read |
| P3 | **RT-11** filesystem | Aaru | S | Small, flat; PDP-11 RL01/RL02/RX images |
| P4 | Flux: HxC Stream, DiscFerret | Aaru | S-M | We already read KryoFlux / SCP / HFE / A2R / EMU |
| P4 | Partition schemes: DEC / Ultrix, Acorn (RISC iX, Linux-on-FileCore), Apricot, Xenix `divvy`, AIX minidisk, DragonFly `disklabel64`, Plan 9, Rio Karma | Aaru | S each | Niche; add when a real disk turns up |
| P4 | **PS2** APA partitions + Sony PFS | Aaru | L | PS2 HDD backups (OPL); large, own track |
| P4 | Novell **NetWare** NWFS 286 / 386, NSS | Aaru | L | Vintage servers; real but rare |
| P4 | Unix long tail: SCO DTFS / HTFS, Locus, UNICOS, JXFS | Aaru | S-M each | Very rare |
| P4 | Eastern-bloc / 8-bit: AODOS, ECMA-67, MiniDisc MDFS, Solar_OS | Aaru | S each | Add on request |
| P4 | Redumper, SVOD, Wii U `.wux` | Aaru | M | Console preservation, outside our scope so far |
| P5 | Windows CE IMGFS + `MSFLSH50` flash table | TotalImage | L | PocketPC ROMs; candidate for OPEN-WORK §9 |
| P5 | Modern / out of scope: ReFS, Reiser4, HAMMER, cramfs, Fossil, VMFS, AtheOS, HPOFS, AaruFormat `.aaruf` | Aaru | - | Not vintage media. cramfs is the one cheap exception if embedded-Linux dumps come up |

## Shipped from this list

- **BPB-less FAT** (P1) was shipped on 2026-12-21 as `crates/fs-pc/src/fat_nobpb.rs` (fs-pc 0.2.9).
  - It opens DOS 1.x, Z-100, Apricot, Acorn DOS 800K, Victor 9000 and MSX 1DD disks for read and
    edit.
  - It drops TotalImage's 500K 8" row: that row's FAT can't hold the row's own cluster count.
  - The geometry table does **not** feed `new volume fat` presets yet. DMF and 1722K creation
    remain open.

- **cramfs** (P5 list, the cheap exception) was shipped on 2026-12-21 in `fs-squashfs` 0.3.1.
  It is read-only and handles both byte orders, page sizes from 4 to 64 KiB, holes and a boot
  pad. It was checked against util-linux `mkfs.cramfs` images.

- **romfs** was shipped on 2026-12-21 (`fs-unix` 0.3.7). It is in neither tool's list. It is a
  Linux boot-ROM filesystem, checked against `genromfs`.

- **JFFS2** was shipped on 2026-12-21 (`fs-squashfs` 0.3.1). It is in neither tool's list. Checked
  against `mkfs.jffs2` images in both byte orders and with each compressor.

- **UBI / UBIFS** were shipped on 2026-12-22 (`fs-squashfs` 0.3.1), read-only. They are in neither
  tool's list. Checked against `mkfs.ubifs` images with each compressor and `ubinize` images; journal
  replay is checked against a simulated NAND chip dumped while the Linux kernel had it mounted.
  The LZO decoder this needed also opened LZO SquashFS and JFFS2 images.

- **EROFS** was shipped on 2026-12-21 (`fs-squashfs` 0.3.1). It is in neither tool's list.
  Compressed and chunk-based files followed on 2026-12-22, checked against every packing
  `mkfs.erofs` 1.9 offers except 48-bit addresses and the metadata zone.

- **Xbox FATX + the fixed Xbox layouts** (P3) were shipped on 2026-12-21 (`fs-pc` 0.2.9, `part-tables`
  0.3.1). They cover the original Xbox drive (X/Y/Z/C/E/F), the 360 retail drive and the 360 memory
  unit, and are read-only. The tests are synthetic, since no FATX tool runs on the host. A real
  console dump is still wanted.

- **RT-11** (P3) was shipped on 2026-12-21 (`fs-dec` 0.1.2), read-only. Aaru's RT-11 status bits and
  date fields disagree with DEC's manual; this reader follows the manual, which two other
  independent RT-11 tools agree with. The tests are synthetic; a real PDP-11 / UKNC disk is still
  wanted.

- **Original Linux extfs and Xia** (P4) were shipped on 2026-12-22 (`fs-unix` 0.3.7), read-only, from
  the Linux 1.0 headers. The tests are synthetic, since no current host has a mkfs for either. An
  image from a 1992-93 Linux install is still wanted, above all an xiafs one with 2 or 4 KiB zones.

- **F2FS, NILFS2 and GFS2** (P5 for the first two) were shipped on 2026-12-22 (`fs-unix` 0.3.7),
  read-only. Each is checked against a volume the Linux 7.0 driver wrote in a VM
  (`tests/fixtures/vm-tree.md`), including every level of block mapping. Not done: F2FS roll-forward
  of files synced after the last checkpoint, F2FS compression, and GFS2 journal replay.

- **VDI, VHDX, Parallels and QED** (P2) were shipped on 2026-12-22 (`dsk-vm` 0.2.2), read-only
  through one reader. Checked against `qemu-img` output for each. Not done: snapshots and parent
  disks, VHDX log replay, writing, and a Parallels `.hdd` bundle (open the `.hds` inside it).

- **`dump(8)`** (P4) was shipped on 2026-12-22 (`dsk-tape` 0.2.5), read-only. Checked against dumps
  Linux `dump` wrote. The big-endian (SunOS) and UFS2 (FreeBSD) variants follow the header file but
  no real tape has been tried. Not done: the pre-4.3BSD format, bzip2 and LZO, several volumes.

- **TeleDisk and CopyQM** (P1) were shipped on 2026-12-22 (`dsk-floppy` 0.2.2), read-only. Checked
  both ways against libdsk 1.5.9, an independent implementation. TeleDisk 1.x's older compression is
  refused; no sample was at hand.

- **OnTrack Disk Manager and EZ-Drive** (P1) were shipped on 2026-12-22 (`part-tables` 0.3.1).
  Browsing, file edits and whole-disk CHD backup work; resizing and partition editing don't. The
  rules are the ones Linux used, but the test disks are ours: a dump of a real drive is wanted.

- **Apple II `.nib` / `.nb2`** (P2) was shipped on 2026-12-22 (`dsk-apple` 0.2.4), read-only, through
  the WOZ sector decoder. The tests encode their own tracks.

- **PC-98 partition table and emulator images** (P2) were shipped on 2026-12-22 (`part-tables` 0.3.1,
  `dsk-vm` 0.2.2). Written from the documented layouts and tested on disks we built; an image made
  by a real PC-98 or its emulators is wanted. T98's `.thd` has no signature and is not recognised.

- **EnCase `.E01`** (P3) was shipped on 2026-12-22 (`dsk-vm` 0.2.2), read-only, checked against
  images written by libewf. SMART `.s01` uses the same code but had no sample to test.

- **UnixWare BFS** (not on the original list) was shipped on 2026-12-22 (`fs-unix` 0.3.7), read-only,
  checked against a volume the Linux driver wrote.

- **TRS-80 DOSes, Oric Sedoric, SAMDOS / MasterDOS, N88-BASIC, SpartaDOS and MyDOS** were shipped on
  2026-12-22 (`fs-8bit` 0.2.3), read-only, with the JV3, DMK, `MFM_DISK` and SAD containers
  (`dsk-floppy` 0.2.2). The disks used to check them are synthetic, so real ones are still wanted.

- **OCFS2** (not on the original list) was shipped on 2026-12-22 (`fs-unix` 0.3.7), read-only, checked
  against a volume the Linux driver wrote.

- **AFF** (P3) was shipped on 2026-12-22 (`dsk-vm` 0.2.2), read-only, checked against afflib.

- **OMFS** (not on the original list) was shipped on 2026-12-22 (`fs-unix` 0.3.7), read-only, checked
  against the Linux driver.

- **ZFS** (P5) was shipped on 2026-12-22 (`fs-squashfs` 0.3.1), read-only, checked against pools
  OpenZFS made: feature-flag and version 28, every compression method, gang blocks, a mirror.

- **Coleco Adam EOS, ZX Microdrive, Opus Discovery, SCL, Thomson, BK MicroDOS, Sharp MZ, VZ-DOS and
  ISIS-II** were shipped on 2026-12-22 (`fs-8bit` 0.2.3), read-only. Thomson, VZ-DOS and ISIS-II were
  checked against disks MAME's tools wrote; the rest only on synthetic disks.

- **Linux software RAID** members were shipped on 2026-12-22 (`part-tables` 0.3.1). In neither tool's
  list. Mirrors read from one disk, checked against arrays `mdadm` made; striped arrays aren't assembled.

- **SIMH `.tap`** (P3) was shipped on 2026-12-22 (`dsk-tape` 0.2.5), read-only, with tar archives as
  folders and ANSI / IBM labels. The fixtures are framed by our own script (the tar archives in them
  are GNU tar's), so a tape written by SIMH itself is still wanted.

- **CP/M disks of 34 more machines** (Kaypro, Osborne, Epson, DEC, North Star, Zenith, Morrow, Ampro,
  Microbee, CP/M-86 and others) were shipped on 2026-12-22 (`fs-cpm` 0.2.3) with full editing. All but
  the Vector-06C were checked both ways against `cpmtools`: we read its disks and it read ours. For 1.44 MB
  CP/M-86 that took dropping a line from its definitions (`tests/fixtures/cpm/README.md`). None was checked
  on a disk from the real machine.

## Already covered (no action)

**Filesystems.** FAT / exFAT / NTFS, HPFS, ext2/3/4, ReiserFS 3, JFS,
XFS, btrfs, SquashFS, Minix, UFS, System V / Xenix, UNIX BFS, VxFS, EFS,
LIF, ODS-2/5, QNX 4/6, RBF, UCSD, ProDOS, DOS 3.3, MFS / HFS / HFS+ / APFS,
LisaFS, AFFS / PFS3 / SFS, ADFS, CBM, CP/M, BeFS / BeOS OFS.

**Optical.** ISO 9660 / High Sierra / Joliet, UDF 1.02-2.01, Opera,
GameCube / Wii, Xbox GDFX.

**Partition tables.** MBR, GPT, APM, RDB, Atari AHDI, Sun, NeXT, SGI, BSD,
Human68k, Solaris / SysV VTOC.

**Containers.** VHD, VMDK, QCOW / QCOW2, UDIF / NDIF / DC42 / DART, 2MG,
A2R, KryoFlux, SCP, IMD, D88, DIM, CPC DSK, CHD, CUE/BIN, CloneCD, Alcohol
MDS / MDX, Nero NRG, cdrdao TOC, DiscJuggler, GDI, CSO, IMZ / ZIP,
PartClone (Clonezilla).

TotalImage also has a pending-changes editor, a hash calculator and shell
integration. Our equivalents are sync-boundary edits, checksum sidecars and
OS associations.

## TotalImage-specific notes

- **BPB-less FAT.** Shipped (see above).
- **Anex86 `.fdi`.** It shares the extension with the Spectrum UKV `.fdi`.
  Detect it from the header, never from the extension.
