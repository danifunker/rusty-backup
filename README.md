# Rusty Backup

Cross-platform GUI tool for backing up, restoring, and inspecting vintage
computer disk images. The name is a play on words — both referencing the Rust
programming language and the rusty vintage machines we're preserving.

Primary users are retro computing enthusiasts archiving CF/SD cards, IDE/SCSI
drives, and floppy images (including flux-level captures) from DOS, Windows
9x, early Linux, classic Mac OS, and Apple II / IIgs systems.

Licensed under **AGPL-3.0**. See `PROJECT-SPEC.md` for the full design
specification and `docs/` for deep-dive topics.

## Installation

Rusty Backup ships as a single self-contained binary per platform.

1. Grab the latest build for your OS from the
   [GitHub Releases page](https://github.com/danifunker/rusty-backup/releases).
2. Drop the binary where you want it:
   - **Windows** — run `Setup.exe` for the installed experience
     (Start-Menu shortcut, "Add/Remove Programs" entry, optional
     file-association registration, `rb-cli` on `PATH`), or extract the
     portable ZIP and run `rusty-backup.exe` directly. Either install
     can self-update in place from within the **About / Update** UI;
     existing portable-ZIP users can run `Setup.exe` once to gain the
     Start-Menu / ARP integration without re-downloading later updates.
   - **macOS** — open the `.dmg` and drag `Rusty Backup.app` into
     `/Applications` (Macs on 10.7 – 10.12 take the older-Macs `.dmg`). Later updates install from the update banner
     (**Download & Install Update**): the app checks the new DMG's signature
     before it replaces itself, and opens the DMG for you instead when it cannot
     write to its own folder.
   - **Linux** — `chmod +x rusty-backup-*.AppImage` and launch it.
3. Raw physical disks require elevated privileges (admin on Windows, root on
   Linux, an authorisation prompt on macOS). Working with image files on disk
   does not, so the GUI always starts unprivileged. On Windows and Linux the
   shield button in the top bar ("Show Physical Devices" / "Unlock Physical
   Devices") restarts it elevated when you actually need a physical disk.
4. If the window never appears, crashes on start, or draws very slowly, pick
   the renderer by hand with `RUSTY_BACKUP_RENDERER`: `glow` (OpenGL), `wgpu`
   (Vulkan / Metal / DX12) or `software` (Mesa llvmpipe, no GPU), e.g.
   `RUSTY_BACKUP_RENDERER=glow ./rusty-backup`. The setting carries through the
   elevated restart. Linux on ARM and RISC-V already starts on OpenGL: wgpu's
   Vulkan path crashes on the PowerVR driver RISC-V boards ship and is slow on
   the Raspberry Pi 5.

To build from source: `cargo build --release`. See `CLAUDE.md` for the full
build matrix.

### The `rb-cli` headless CLI

The release artifacts also include `rb-cli`, the scriptable counterpart to
the GUI. Same engine, no eframe dependency, designed for shell pipelines
and automated build farms.

```
rb-cli new volume hfs disk.dsk --size 800K --name "My Disk"
rb-cli put disk.dsk ./Finder /System/Finder --type FNDR --creator MACS
rb-cli ls  disk.dsk /System
rb-cli tree disk.img                         # every partition as a tree (disk.img@2: just one; --ids adds IDs)
rb-cli du  disk.dsk "/System Folder" --json   # recursive both-fork (data+resource) size of a path
rb-cli cp  floppy.adf / harddisk.hda@1 /Floppies/d01/ -r   # consolidate an image onto a HD
rb-cli tar irix.img@1 / irix.tar.gz   # archive a case-sensitive volume (keeps case + symlinks)
rb-cli untar disk.hda src.tar.gz /   # import an archive's contents INTO an image (skips ._* + unstorable names)
rb-cli import disk.hda ./stuff /     # copy a whole host folder in; --expand-archives unpacks tarballs, .zip and .sit/.cpt/.hqx it finds
rb-cli get backup.zip /unix ./unix --inside disk.img   # extract from a RAW disk inside a .zip
rb-cli fsck disk.dsk --checkonly
rb-cli convert disk.scp ./out --format raw   # flux capture (.scp / .hfe / .a2r / KryoFlux / .emu) or .imd -> decoded sector image
rb-cli ls  icon.img --deleted                # QNX 2: also list deleted entries as NAME [deleted]
rb-cli get icon.img /user/notes.txt notes.txt --rs-to-lf   # QNX 2: RS line ends -> LF
rb-cli inspect disk.hda
rb-cli backup /dev/disk3 ./backups --format chd --checksum sha256
rb-cli restore ./backups/my-backup ./restored.img
rb-cli batch script.json --dry-run
rb-cli new hd x68k hdd.hdf --size 16M --system-disk human68k.dim
rb-cli new hd x68k c.hdf --size 32M --variant scsi --system-disk human68k.dim \
                          --boot-sector-donor hd0.hds      # zero manual steps, your donor
rb-cli new hd x68k c.hdf --size 32M --variant scsi --system-disk human68k.dim \
                          --builtin-boot-sector            # zero manual steps, no donor needed
rb-cli new hd sgi-efs irix.img --size 50M                     # IRIX SGI dvh + EFS root HDD
rb-cli optical new sgi-efs irix.iso --size 600M                  # IRIX EFS CD-ROM (slot-7 SYSV, mount -t efs)
rb-cli optical new sgi-efs irix.iso --size auto --from-dir ./sgi-stuff  # format + fill in one step
rb-cli optical new sgi-efs irix.iso --size auto --from-dir ./sgi-stuff \
       --expand-archives --flatten-folders   # unpack every .tardist into one inst-ready root
rb-cli optical new mac-hfs mac.iso --size 600M --name "My CD"     # classic Mac CD-ROM (APM + HFS)
rb-cli optical new mac-hfsplus mac.iso --size auto --from-dir ./mac-stuff  # HFS+ (Mac OS 8.1+), filled
rb-cli optical new mac-hfs mac.iso --size auto --from-dir ./mac-stuff \
       --expand-archives     # unstuff every .sit/.cpt/.hqx/.zip onto the disc, forks intact
rb-cli optical new mac-hfs mac.iso --size auto --from-dir ./floppies \
       --expand-images       # copy the files out of every .dsk/.img/.dmg/.hfv onto the disc
rb-cli optical new next-ufs next.iso --size auto --from-dir ./next-stuff  # NeXTSTEP CD (NeXT label + 4.3BSD UFS)
rb-cli optical new next-ufs next.iso --size auto --from-dir ./next-stuff \
       --expand-gunzip       # .tar.gz -> .tar, .gz -> plain file; tars and .pkg left intact
rb-cli put irix.img@1 ./bstoolbox /bstoolbox               # populate its EFS root partition
rb-cli swab16 3130.img 3130-native.img                     # flip 16-bit word order (its own inverse)
rb-cli icon-starts icon.img icon-r410.img                  # ICON disk: copy for the other release (4.10 / 5.00)
rb-cli new hd icon lexicon.img --size 64M --release 4.10   # blank LEXICON (ICON1, MFM) disk, three QNX 2 partitions
rb-cli new hd icon2 icon2.img --size 320M                  # blank ICON2 SCSI disk, release 5.00
rb-cli mac-scsi-bless mac.hda                              # install Apple SCSI driver + DDR
rb-cli mac-scsi-bless mac.hda --driver-from donor.hda      # use a donor disk's driver verbatim
rb-cli make-bootable disk.dsk --boot-from "System 7.0 HD.dsk"  # auto: apply only what's missing to boot
rb-cli make-bootable mac.hda --dry-run                     # preview: detect kind + missing pieces
```

Shell completions for bash / zsh / fish / PowerShell:

```
rb-cli install-completions          # auto-detects $SHELL
rb-cli completions zsh > _rb-cli    # emit-to-stdout for packagers
```

Full verb-by-verb reference: [`docs/cli-reference.md`](docs/cli-reference.md)
(regenerated from `cargo run --example generate_cli_docs`).
Open CLI follow-ups (and everything else still to do) are tracked in
[`docs/OPEN-WORK.md`](docs/OPEN-WORK.md).

#### `rb-cli-mini` for MiSTer FPGA (armv7)

`rb-cli-mini` is the **MiSTer-specific** build of `rb-cli`: a slim
variant cross-compiled for the FPGA's Intel Cyclone V / Cortex-A9 SoC
(`armv7-unknown-linux-gnueabihf`, glibc 2.31 baseline from the
Buildroot rootfs). It excludes the GUI (eframe / egui / rfd) and the
update checker's reqwest client — but **keeps CHD support** via the
upstream `libchdman-rs` armv7 prebuilt (so `.chd` images work inline on
the device) **and the optical-disc stack** (opticaldiscs / cd-da-reader),
so devices with a CD/DVD drive (e.g. the SuperStation One) can rip discs
on-device.

The desktop release builds use the full feature set; only the MiSTer
artifact runs `--no-default-features --features chd,pure-zstd,remote,optical,tui`
(CHD via the C prebuilt; zstd via the pure-Rust bit-exact backend, since a
cross build won't link C libzstd; `remote` for the network daemon — see
[rb-daemon](#run-this-device-as-a-network-daemon-rb-daemon) below; `optical`
for CD/DVD ripping — cd-da-reader links no system libcdio, and
opticaldiscs reuses the same libchdman-rs 0.289.x prebuilt as `chd`; `tui`
for the full-screen `rb-cli tui` — pure-Rust ratatui, so it costs the cross
build nothing and is what `rb-cli menu` opens).

```
# Cross-compile for MiSTer (armv7-unknown-linux-gnueabihf):
cargo install cross --git https://github.com/cross-rs/cross --locked
cross build --bin rb-cli --release \
            --target armv7-unknown-linux-gnueabihf \
            --no-default-features --features chd,pure-zstd,remote,optical,tui

# Strip + deploy. The release tarball ships the binary as `rb-cli-mini`;
# do the local rename here too so the on-MiSTer filename matches the
# downloads-page artifact (and so completion lookups land in the right
# spot — see below).
arm-linux-gnueabihf-strip target/armv7-unknown-linux-gnueabihf/release/rb-cli
scp target/armv7-unknown-linux-gnueabihf/release/rb-cli \
    root@mister.local:/media/fat/Scripts/rb-cli-mini
```

The repo's [`Cross.toml`](Cross.toml) pins the cross-compile Docker
image to `cross-rs`'s Ubuntu 20.04 / GCC 9.4 / glibc 2.31 build (at a
verified SHA digest) so the binary links against the same glibc +
libstdc++ baseline as both the MiSTer Buildroot rootfs and the
upstream libchdman-rs armv7 prebuilt — symbols line up without any
version drift.

CI ships a prebuilt `rb-cli-mini-armv7-linux-<version>.tar.gz` as part
of every release; grab it from the
[Releases page](https://github.com/danifunker/rusty-backup/releases) if
you don't want to set up the cross toolchain locally.

What's in the MiSTer build:
- Every filesystem operation (`ls`, `put`, `get`, `tar`, `untar`, `rm`,
  `mv`, `mkdir`, `fsck`, `resize`, `expand`, `chmeta`, `bless`, …) on FAT, NTFS,
  exFAT, HFS, HFS+, ext, AFFS, PFS3, SFS, ProDOS, Human68k, ADFS, etc.
- `inspect`, `backup`, `restore` for Raw, VHD, QCOW2, VMDK, Zstd, the
  four floppy container formats, **and CHD**.
- `floppy convert` (XDF / HDM / DIM / D88, single-file and bulk) —
  the X68000 workflow runs inline on the device.
- Partition table editing (`partmap`), backup-folder operations.
- `shrink`, `grow .chd`, single-file CHD backups — all work.
- The **rb-daemon** network daemon (`serve`) — host this device's images
  and disks on the LAN so the desktop app can browse/back up/restore them
  over `rb://`. Installs from the Scripts menu; see
  [below](#run-this-device-as-a-network-daemon-rb-daemon).
- **Optical-disc ripping** (`optical drives` to find the drive, then
  `optical rip --device /dev/sr0 --format iso|bincue`), plus `optical
  convert` (ISO ↔ BIN/CUE ↔ CD-CHD) and `optical browse` / `extract`. For
  devices with a CD/DVD drive such as the SuperStation One.
  **Data DVD and Blu-ray discs rip too** — to `iso` only, since the raw
  2352-byte sector formats `bincue` and CD-CHD need are CD-only concepts.
  Console discs (Wii, GameCube, original Xbox) can *not* be ripped from a
  standard drive: their media is proprietary and stock drive firmware will not
  read it. Dump those on the console itself and open the resulting image here —
  Wii/GameCube images (including NKit) and Xbox XDVDFS are fully supported.
- **Machine-readable optical inspection:** `optical browse --format json`
  emits a deterministic, path-sorted file listing (add `--hash sha256` for
  per-file content hashes), and `optical info --format json` reports
  volume-level metadata (ISO 9660 PVD identity + Rock Ridge / Joliet / UDF
  flags, El Torito boot catalog, HFS/APM) leniently — surfacing warnings
  rather than failing on the sloppy 90s mastering that trips strict parsers.
- **Hybrid Mac/PC discs:** `optical info` enumerates *every* filesystem on a
  disc, not just the primary. A hybrid CD (an ISO 9660 volume plus an
  Apple_HFS partition sharing one data track, the way most 90s Mac/PC game
  discs were mastered) lists both sides — so the Mac volume is visible even
  when the PC ISO 9660 tree is what the browser opens by default. Reach the Mac
  side with `optical browse --filesystem hfs` / `optical extract --filesystem
  hfs` / `optical du --filesystem hfs` (the default `auto` keeps opening the PC
  ISO 9660 tree), or pick it from the filesystem dropdown in the optical disc
  browser (the same picker in every GUI: egui, GTK, Win32, macOS, and the TUI).
  A bare HFS volume next to the ISO with no partition map counts too.
- **Every data track:** a disc's later data tracks are listed and browsable
  as well. A BeOS 5 install CD shows its ISO 9660 and HFS track 1 plus its x86
  and PowerPC BFS volumes (tracks 2 and 3) in the picker, in `optical info`
  ("Data tracks"), and through `optical browse` / `extract --filesystem-index N`
  or `--filesystem bfs`.
- **Both-fork disc sizing:** `optical du <disc> <path>... [--filesystem hfs]`
  reports recursive data + resource fork bytes (and allocation-block-rounded
  size) for a path on a disc — the disc counterpart of the top-level `du`, so a
  hybrid Mac disc's app folders size correctly instead of undercounting the
  resource-fork-only apps.
- **El Torito boot images:** `optical info` lists every boot entry (platform,
  bootable, media type, size + sha256) and names the *nested* filesystem inside
  each. `optical boot extract` pulls a boot image out to a file, which is just a
  disk image — so `ls` / `inspect` / `get` / `put` / `fsck` all work on it — and
  `optical boot replace` writes an edited image back into the catalog. (The disc
  layer is handled by the `opticaldiscs` crate; rusty-backup interprets and
  edits the boot image's filesystem.)
- **Remote ripping off-device:** run `rb-daemon` here and drive this drive
  from the desktop app / CLI — the device only issues SCSI reads while the
  desktop does the heavy CHD encoding, so the armv7 CPU isn't taxed.
  `optical rip --device rb://this-device:7341/dev/sr0`, or the desktop
  Optical tab's "Add remote daemon..." button. See
  [`docs/remote_ripping.md`](docs/remote_ripping.md).

What's excluded:
- GUI windows and the update-checker self-replace UI (only meaningful
  for the desktop binary).

Full background and the feature matrix live in
[`docs/mister_cli.md`](docs/mister_cli.md).

#### Install via MiSTer Downloader (custom database)

The easiest way to get Rusty Backup onto a MiSTer is the built-in
**Downloader** (the same tool `update_all` drives). It installs and
**keeps itself updated** from the Scripts menu — no SSH, no tarball, no
cross toolchain. Add this section to `/media/fat/downloader.ini` on the
SD card:

```ini
[danifunker/rusty-backup]
db_url = 'https://github.com/danifunker/rusty-backup/releases/latest/download/rusty-backup.json.zip'
```

Then run **Scripts > update** (or **Downloader**) on the MiSTer. It
drops `rb-cli` and `rb-daemon.sh` into `/media/fat/Scripts`. The
`db_url` points at the `latest` release, so every later Downloader run
picks up new builds automatically.

This is a [MiSTer Downloader *custom database*](https://github.com/MiSTer-devel/Downloader_MiSTer/blob/main/docs/custom-databases.md):
each release's CI publishes the slim armv7 binary and the daemon shim as
standalone assets plus a generated `rusty-backup.json.zip` database that
references them by md5 + size. Because Downloader places individual files
(it doesn't unpack tarballs), the bare `rb-cli` may arrive without its
executable bit — `rb-daemon.sh` re-applies it on first run, so the menu
entry works regardless.

Prefer to install by hand? The `rb-cli-mini-...tar.gz` from the
[Releases page](https://github.com/danifunker/rusty-backup/releases) still
ships its own `install.sh` (see below).

#### Run this device as a network daemon (rb-daemon)

The MiSTer build can run as a small **network daemon** so the desktop
Rusty Backup app reaches into the MiSTer over your LAN — browse the SD
card and the disk images on it, copy files in and out, and back up /
restore whole disks — without pulling the card. It works like mrext's
*Remote*: one entry in the Scripts menu, auto-start on boot once enabled.

Install it from the `rb-cli-mini` release tarball (it now bundles the
daemon shim + installer):

```
# On the MiSTer (or over SSH), from the unpacked tarball:
./install.sh
```

That drops two files onto the SD card:

- `/media/fat/Scripts/rb-cli` — the program (no `.sh`, so it is **not** a
  second Scripts-menu entry).
- `/media/fat/Scripts/rb-daemon.sh` — the **only** menu entry: open it to
  bring up the daemon console.

Then open **rb-daemon** from the MiSTer Scripts menu. The console shows
whether the daemon is running, whether it auto-starts on boot, and the
**IP:port** other machines connect to, with these actions:

- **Start Now** / **Stop Now** — run or stop the daemon immediately.
- **Install Autostart** — start it now *and* launch it on every boot.
- **Uninstall Autostart** — stop launching it on boot (a running daemon
  keeps running).

Everything is scriptable too — no console needed:

```
rb-cli serve service install     # enable on boot + start now
rb-cli serve service status      # ACTIVE/INACTIVE, autostart, IP:port
rb-cli serve service stop        # stop the running daemon
rb-cli serve service uninstall   # remove the boot entry
```

Defaults (editable in `/media/fat/Scripts/rb-daemon.ini`) serve the whole
`/media/fat` card on `0.0.0.0:7341`, writable. From the desktop, connect to
`rb://<mister-ip>:7341/`. Both Commander clients reach a daemon **both ways** —
browse its files and copy *out*, and copy files/folders back *in* (a remote host
folder or an image on it), and delete files and folders inside a remote image: in the **GUI Commander** point a pane at it via "Open"
-> "Connect to Remote...", and in the **`rb-cli tui` Commander** press **`Ctrl+K`** and
enter `host:port`. For a browse-only daemon that refuses every write, start it
with `rb-cli serve --read-only` (or set `writable = no` in `rb-daemon.ini`). The
daemon design lives in [`docs/remote_transfer_plan.md`](docs/remote_transfer_plan.md).

#### Image-files-only builds (app stores)

Building with `--features no-physical-devices` produces a GUI / `rb-cli` that
works on disk image files only. It never lists or opens physical disks or
optical drives and never asks for elevation, which is what sandboxed
channels (Mac App Store, Microsoft Store, Flathub / Snap) require. It behaves
the same on every platform and can be combined with any other feature set, and
it can still reach devices on a remote `rb-cli serve` daemon. See
[`docs/no_physical_devices.md`](docs/no_physical_devices.md).

```
cargo build --release --features no-physical-devices
```

### Bootable backup appliances (boot the metal, no host OS)

For machines too old or too bare to run the desktop app, the same engine ships
as **bootable media you run *on* (or beside) the vintage box**:

- **Linux appliance** — a minimal Buildroot Linux that boots straight into the
  `rb-cli` backup/restore menu (on a VGA monitor *or* a serial console) with the
  static `rb-cli` baked in. One hybrid ISO boots from a CD-ROM **or** a USB
  stick / CF card (`dd` the same file onto the device). The kernel carries a
  broad **vintage-hardware driver set** — ISA / PCI / PC-Card NICs, SCSI HBAs,
  bare-486 / VL-Bus + PCI IDE, Multi-I/O serial & parallel, parallel-port ZIP,
  USB storage — so it sees the disks and cards in a 486/Pentium-class machine
  out of the box. **What's baked in, how to make an unusual card work (ISA
  `modprobe io=/irq=` recipes), and how to rebuild the kernel for more** are in
  [`docs/appliance_hardware_support.md`](docs/appliance_hardware_support.md);
  build/boot overview in [`docs/linux_486_appliance.md`](docs/linux_486_appliance.md).
- **cb-dos** — the DOS-native lane: a FreeDOS floppy / CD that images disks with
  a hand-written C tool over BIOS int 13h, for boxes where even a minimal Linux
  is too heavy. See [`docs/cb_dos.md`](docs/cb_dos.md).

Both build from the repo (`buildroot/`, `crusty-backup/`).

## Usage

The app has seven tabs:

- **Backup** — pick a source (physical device or image file), choose a
  destination folder, pick an output format and checksum type, and start.
  Each backup is written as a folder containing `metadata.json`, the partition
  table sidecar (`mbr.json` / `gpt.json` / `apm.json` / RDB / SGI), and
  either one compressed file per partition (Zstd / Raw / per-partition VHD)
  or a single `<backup-name>.chd` disk image that `chdman info` opens and
  MAME loads directly (CHD output). The single-file CHD also serves as the
  unit edit mode operates on, so changes flow back into a CHD that any
  CHD-aware tool can still read.
- **Restore** — pick a backup folder and a target device or image file.
  Partition sizes can be left at original, shrunk to the filesystem minimum,
  or set to a custom value; the filesystem is expanded in place when the
  restored partition is larger than the minimum. A classic HFS volume too big
  for its block size is rebuilt with bigger blocks, up to 4063 MB. The form
  lists what each volume asks of the machine reading it, such as "FAT32 needs
  Windows 95 OSR2 or later" and where a volume stops growing
  ([docs/fs_limits.md](docs/fs_limits.md)). A Mac disk keeps its driver
  partition; a backup from an older version that lost it gets the bundled
  Apple SCSI driver 7.3.5 (`--no-mac-driver` leaves it out). Alignment (DOS/cylinder,
  1 MB, or custom) is preserved from the source by default. A top-level
  "Add free space for in-OS expansion" toggle pads the target image so
  the guest OS can extend partitions there after boot — see the *Disk
  expansion workflow* section below. A **Write Image File** mode pours a
  plain disk image onto a device, or into one of its partitions, leaving
  the partition table and the rest of the disk untouched; any format
  Rusty Backup can read works (raw, DMG, CHD, VHD, 2MG, GHO, IMZ, and
  gzip-, xz- or zip-wrapped images are decoded on the way to the disk; an
  `.img.xz` streams straight onto the card with no temp copy). The
  CLI equivalent is `rb-cli write IMAGE DEVICE [--partition N] --yes`.
  To resize while flashing, **Adjust Partitions...** (or **Disk Image...** in
  Full Disk Restore) opens the image as if it were a backup: each partition
  keeps its size, shrinks to its filesystem's last used byte, takes a custom
  size, or (the last one) grows to fill the card, with the same preview and
  confirmation as a restore. `rb-cli restore card.img.xz /dev/sdX --device --yes
  --size fill` is the same from the CLI. MBR, GPT and APM disks; an exFAT whose
  FAT is too small to grow is rebuilt at the new size (file dates are reset).
  A Windows swap file (`PAGEFILE.SYS`, `HIBERFIL.SYS`, `WIN386.SWP`, ...) near
  the end of a volume pins its minimum there; **Drop Swap Files...** (or
  `--drop-swap-files`) deletes it, after asking, from a temporary copy so the
  partition can shrink. Windows recreates it at boot; the image is not changed.
- **Build Disk** — a wizard that makes a new disk from nothing. **Easy** mode
  asks only for the system and a size and lays out one partition across the
  disk: a classic Mac (HFS or HFS+ on APM, with the driver), MS-DOS (FAT16),
  Windows 9x (FAT32), NT / 2000 / XP (NTFS), an Amiga (FFS on RDB) or Linux
  (ext2); `rb-cli build disk.img --preset mac-hfs --size 500M` is the same.
  Advanced mode builds a partitioned
  disk (MBR / GPT / APM / RDB / SGI volume header / SGI disk label / Sun /
  NeXT / Solaris x86 / X68000 / Atari AHDI), one bare volume, or a bootable
  preset (a Sharp X68000 Human68k disk, an SGI IRIX EFS disk), saved as an
  image file or written straight to a physical disk such as an SD or CF card.
  Each partition is formatted blank with any of the 39 filesystems Rusty
  Backup can create, filled from a source image, or left empty; its type
  follows the filesystem. A formatted partition can also take a host folder's
  files ("Folder...", `rb-cli build --folder N=DIR`), copied in with no mount,
  so building a ready-to-boot card image needs no root: `rb-cli build card.img
  --size 205M --table mbr --partition 200M:0c --partition rest:07 --format
  1=fat32:bootfs --format 2=exfat:IMGSTORE --bootable 1 --folder 1=dist/`. A build can also start from an existing disk image's
  layout at a new size, for example a bigger SGI disk from a small one: its
  table, volume header or boot blocks and partitions come along (each copied,
  formatted afresh or left empty), and the label is rewritten for the new
  size. A partition can be marked bootable (MBR active,
  RDB bootable). An Amiga RDB disk can carry its filesystem handlers (`L:PFS3`,
  `L:SmartFilesystem`) so the ROM mounts PFS3 / SFS unaided. The wizard checks each filesystem's size limits and
  label rules before it lets you go on, and a device build asks you to type
  the device path first. An image file can be saved raw or encoded into VHD,
  QCOW2, VMDK, CHD, 2MG, DiskCopy 4.2, WOZ or MOOF; the file name's extension
  picks one. On a device every byte of a formatted partition is
  written, so old data on a used card cannot show through. The CLI
  equivalent is `rb-cli build`, for example
  `rb-cli build disk.img --size 2G --table mbr --partition 512M --partition rest --format 1=fat:DOS --format 2=ext4`,
  or `rb-cli build /dev/sdX --table rdb --partition 500M --partition rest --format 1=pfs3:Work --format 2=sfs --yes`
  for an SD card. Build Disk also makes CD-ROM images (`.iso`) in a
  platform's own layout: an IRIX EFS disc, a classic Mac HFS or HFS+ disc,
  or a NeXTSTEP UFS disc, blank or filled from a folder (archives and disk
  images optionally unpacked on the way), sized by hand or to the folder.
  There is no ISO 9660 side; the CLI equivalent is `rb-cli optical new`.
- **Inspect** — pick any supported source and browse the partition table,
  filesystem info, and file listings. Several actions live here:
  - **Browse** filesystem contents read-only (per partition). A checkbox
    column (Space to mark in the TUI) multi-selects files and folders; pick a
    format from the **Export as** pulldown and click **Export** to bundle the
    whole selection into a single archive — Mac Archive (`.mar`), StuffIt
    (`.sit`), Zip, or tar (gzip / zstd). Available in the Inspect tab, the
    Optical disc browser, Commander, and the `rb-cli tui` Explorer; all four
    run the same `export_selection` engine. **Export Volume** archives the
    whole volume the same way, in the format picked beside it: tar.gz for a
    Unix filesystem (it keeps permissions and symlinks), Mac Archive for HFS
    and MFS, Zip for the rest; Zip and every tar flavour are always offered (Cmd/Ctrl+Shift+E in the
    browse view, Alt+E in the `rb-cli tui`, `rb-cli export` from a script).
    The browse view is the same file browser as Commander's panes: its
    **View** menu switches between one expandable tree (the default), a flat
    folder list and a folder tree beside the list, archives and disk images
    inside the volume expand in place, the File Info panel follows the cursor,
    and the file-manager keys (arrows, Space, F2, F8, Ctrl+N, F9) work once the
    tree has been clicked.
    On QNX 2 volumes a **Show deleted** checkbox lists deleted entries as
    `NAME [deleted]`, and the **Text: RS to LF** extract option turns the
    ICON's RS (0x1E) line ends into LF (the preview converts too).
  - **Unreadable sectors** on flux, ImageDisk and MFM-reader images (KryoFlux,
    `.scp`, `.hfe`, `.a2r`, `.imd`, `.emu`): sectors no revolution could read are zero-filled, and the
    Inspect tab shows the count with an expandable list of their LBAs (the CLI
    names them in a warning).
  - **Open as Disk Image** on a file inside a browsed volume: copies it to a
    temporary folder (streamed, with a free-space check) and inspects it as its
    own disk, e.g. a ShapeShifter Mac hardfile stored on an Amiga PFS
    partition. Commander's descend into a nested image streams the same way.
  - **Edit Partition Table…** to add / resize / delete / retype
    partition entries on raw disks, image files, and devices. Writers
    cover MBR, GPT, APM, SGI, and RDB-bootable-flag.
  - **Resize Partitions…** for in-place partition data moves with
    filesystem-side patching. Its **Disk size** field enlarges the image
    file itself, so a partition can be grown past the end of the current
    container without dropping to `rb-cli grow` first (a physical device's
    size is fixed, and a compressed container can't be extended in place).
  - **Expand Image…** opens the **Resize Image** wizard: a new disk size, each
    partition kept, filled, shrunk to its minimum or typed, with its
    filesystem resized and free space left where you want it; the
    volumes are checked before and after, and a copy is written unless
    you choose in place. A classic HFS volume past its block-size limit
    is rebuilt with larger blocks; a CHD is unpacked, resized and packed
    again (the free space it needs is shown first). A bare volume (no
    partition table, an `.hfv`) grows or shrinks with its disk. Also
    `rb-cli resize-image`.
  - **Add Partition…** as a streamlined entry into the editor when
    trailing free space exists, pre-filled per partition-table type.
  - **Export Disk Image…** to write VHD (fixed or dynamic), QCOW2,
    VMDK, Raw, 2MG, WOZ, MOOF, DC42, HFV, or CHD (whole-disk or
    per-partition) — see `docs/vhd-export.md`.
  - **Convert…** hands the open image to the **Convert** tab.
  - **Check** (`fsck`) + **Repair** on every filesystem whose driver
    implements it. From the Inspect grid: HFS / HFS+, FAT / exFAT / NTFS / HPFS,
    ext2/3/4, SGI EFS, UFS, XFS, JFS, AmigaDOS OFS/FFS (Disk Validator) /
    PFS3 / SFS, QNX 2, and the retro floppies CBM DOS / DragonDOS / RS-DOS /
    Acorn DFS / Human68k. From the browse view: Alto BFS/TFS (their packs
    open through the container path, not the block factory). Repair uses
    replica superblocks, lost+found, FAT-mirror resync, or allocation-bitmap
    rebuild depending on the filesystem. Everything here is also scriptable
    via `rb-cli fsck` (+ `--repair`).
  - **Defragment…** on Human68k (X68000) partitions: repack the volume so
    files are stored contiguously, reclaiming holes left by deleted files
    (also `rb-cli repack`).
  - **NTFS Version…** on NTFS partitions of an image file: make the volume
    one for NT 4.0, 2000, XP / Server 2003, or Windows 7 and later, in place
    (also `rb-cli convert-ntfs`, which writes a copy by default).
  - **Build a Sharp X68000 HDD from scratch** via the shell:
    `rb-cli new hd x68k out.hdf --size 16M --system-disk donor.dim`
    (SASI default, `--variant scsi` available) — emits a self-bootable
    HDD with the Sharp IPL signature, X68K partition table, and a full
    Human68k system clone from a donor `.dim` / `.D88` / `.xdf` /
    `.hdm` floppy. Boots clean in MAME `x68000 -sasi` / `x68030 -hard`.
    Add `--boot-sector-donor hd0.hds` (the well-known 100 MB
    Sharp/Keisoku Giken SCSI HDD image, file size 104,857,600 bytes,
    widely mirrored on retro-archive sites under that exact filename)
    plus `--variant scsi` to overlay the donor's Sharp partition boot
    sector — the HDD then self-boots straight to `C:>` on every
    power-on with no manual `SWITCH.X` step. Any `--size` from 1 MiB
    to ~512 MiB works: the builder patches the donor's embedded BPB
    with the output partition's actual FAT geometry, so the donor
    boots from your sized HDD regardless of how the donor itself was
    sized.
  - **Make a classic-Mac SCSI disk bootable** via the shell:
    `rb-cli mac-scsi-bless mac.hda` installs an Apple SCSI driver and a
    valid Driver Descriptor Record into an APM disk so a Macintosh ROM
    (e.g. Quadra 800) registers the drive over SCSI. Uses a bundled
    known-good driver by default, or `--driver-from donor.hda` to copy a
    donor disk's driver verbatim. Operates in place; partition data never
    moves, and it is idempotent. (This registers the *driver* so the ROM
    can read the disk — it does not change HFS boot-block behavior.)
    Verified against the real Quadra 800 ROM in QEMU `-M q800`.
  - **Make a Mac disk bootable** — `rb-cli make-bootable disk.img
    [--boot-from "System 7.5.3 HD.dsk"]` (or the Inspect tab's
    **Make Bootable...** button) auto-detects what the disk is and applies only
    what it's missing:
    - a **flat `.hfv`/`.dsk`** (BasiliskII / SheepShaver / Mini vMac, e.g. a
      customized [infinite-mac](https://infinitemac.org) disk) — boot blocks +
      blessed System Folder, kept flat (no APM wrapper added);
    - a **full APM disk** (an infinite-mac "device image" with DDR + map +
      drivers, or any Mac SCSI disk image) — a SCSI driver + DDR (bundled, or
      `--driver-from donor`) if absent, then boot blocks on the `Apple_HFS`
      partition + bless, leaving the DDR / map / drivers untouched.

    Boot blocks are never synthesized — they're copied verbatim from a
    `--boot-from` donor that already boots that System, so they stay
    version-matched. The operation is idempotent (`--dry-run` previews it). The
    lower-level pieces are also available on their own: `rb-cli put IMG[@N]
    --boot-from DONOR`, `rb-cli bless set`, and the browse-view
    **Boot Blocks...** / **Bless Folder** buttons.
  - **Edit mode** on FAT, NTFS, exFAT, HPFS, ext, HFS, HFS+, AFFS, PFS3, SFS,
    ProDOS, Apple DOS 3.3, MacPlus MFS, EFS, UFS, CP/M (multi-DPB),
    Human68k, QNX 2, and XFS (v4 + v5): stage create-file / new-folder /
    drag-and-drop / delete edits, then Apply atomically with snapshot
    rollback on error. Sun QIC tapes (`.qic`) are editable too, but a tape
    has no free space, so every apply rebuilds the whole tape and keeps the
    original as `<name>.bak`.
- **Convert** — change the format of one disk image, or of every image in a
  folder (optionally its subfolders too, mirrored in the output folder). Each
  file is read as a hard disk, a floppy or a disc from its contents (its
  extension only breaks a tie, and a mismatch is pointed out), and each kind
  has its own format and extension: hard disks to raw, VHD (fixed or dynamic),
  QCOW2, VMDK, 2MG or CHD; floppies to raw, 2MG, WOZ, MOOF, DiskCopy 4.2, XDF,
  HDM, DIM or D88; discs to CD CHD, DVD CHD, BIN/CUE or ISO. A format a file
  can't take (a 1.44 MB disk as WOZ) is shown with the reason and skipped, and
  a format this copy was built without is greyed out. Hard disks can shrink to
  their minimum, or the minimum plus an amount on every partition (MB or a
  percentage); filesystems that need a full read to measure (HFS, ext, UFS,
  EFS) keep their size unless "Measure slow filesystems too" is on. Floppies
  can be refitted to another standard size (a 1.44 MB DOS disk to 720K, an
  Amiga DD to HD): a blank disk of the same filesystem with the real drive
  geometry, every file copied across, and the boot code kept; a disk whose
  files don't fit is skipped. **Verify** reads each output back and compares
  it (sectors when the size was kept; files and a filesystem check when it
  changed). The Inspect and Optical tabs' **Convert…** buttons open an image
  here. The CLI equivalent is `rb-cli convert IN OUT`, for example
  `rb-cli convert floppies/ out/ --format dc42 --recursive --floppy-size 720k --verify`.
- **Optical** — browse and extract files from CD/DVD/BD images and physical
  optical drives. Reads ISO 9660 (with Joliet and Rock Ridge extensions),
  High Sierra (pre-ISO 9660), UDF, HFS and HFS+ (Mac hybrid / data discs),
  SGI EFS (IRIX), UFS/FFS (Tru64 / Solaris / NeXT), VMS ODS-2 (OpenVMS), and
  the video-game console filesystems — Nintendo GameCube & Wii (Wii decrypted
  internally, no key file needed), Sega Dreamcast GD-ROM (`.gdi` + CHD),
  Philips CD-i, and 3DO Opera — discs. Also identifies the console, game
  serial, title, and region for PlayStation, Saturn, Mega-CD, Neo Geo CD,
  PC-FX, CD32, and the browsable consoles. See the *Optical disc filesystems*
  table below. Re-opens automatically when the underlying disc changes.
- **Archives** — browse and extract classic Macintosh archives. Auto-detects
  StuffIt 1-5 (`.sit`, `.sea` self-extracting), Compact Pro (`.cpt`), MAR
  (`.mar`, read + write), MacBinary I/II/III (`.bin`), MacZip (Info-ZIP's
  Macintosh port — a `.zip` carrying `Mac3` Finder metadata and `XtraStuf.mac/`
  resource forks), and BinHex (`.hqx`) wrappers around any of them. `.bin` and
  `.zip` are content-detected, so a raw `.bin` disk image or a plain
  disk-image-in-a-zip still opens as a disk image. Apple Installer Tomes
  (type `idcp`, the archives on System 7.5 to Mac OS 9 install discs; stored,
  InstaCompOne and text-coded forks) are content-detected too, so a Tome on
  a mounted HFS CD or floppy opens straight from the browse view. A MacBinary
  or BinHex whose data fork is itself a StuffIt/Compact Pro archive or a Tome
  is peeled through to the inner entries.
  Pick an archive, browse the entry tree (name / type / creator / size /
  codec), tick the entries to keep, and extract to a folder in your choice
  of fork-preserving container — BinHex, MacBinary, AppleDouble, or raw
  data + `.rsrc` sidecar. Export a file or folder back out as `.sit`,
  `.sit.hqx`, `.hqx`, or `.mar`. Single-entry archives whose payload is
  itself a disk image (DiskCopy 4.2, raw HFS, raw HFS+) get a one-click
  "Mount in new Inspect tab" handoff. `rb-cli archive list` / `archive
  extract` / `archive create` (formerly `sit`, still accepted) is the
  scriptable counterpart. The same decoders back `--expand-archives` on
  `rb-cli import` and `optical new`, which unstuffs a folder's archives
  straight into the image — forks and Finder type/creator intact — instead
  of copying them in packed; a macOS-made `.zip` lands with the forks its
  `__MACOSX` sidecars carry. `--expand-gunzip` is the lighter option: it
  strips only a gzip layer (`x.tar.gz` lands as `x.tar`). `--expand-images`
  copies the files out of disk images (`.dsk`, `.img`, DiskCopy, `.dmg`,
  `.hfv`, ...) instead of the image, one folder per image (a subfolder per
  partition). MacBinary and AppleSingle files always land as real forked
  files on an HFS / HFS+ target.

Most popups (Resize Partitions, Edit Partition Table, Export Disk Image,
restore-tab partition list) use a shared **Size Mode** radio set
(Original / Minimum / Custom / Fill) and a **Current → After** disk-layout
bar pair so the planned outcome is always visible before you commit.

VHD export is available from the Inspect tab: produce either a whole-disk
`.vhd` (partition table plus all partitions with their gaps) or per-partition
`.vhd` files, ready to mount in VirtualBox, Hyper-V, or QEMU. See
`docs/vhd-export.md`.

### Disk expansion workflow

Rusty Backup can grow an existing image so its guest OS sees a bigger
disk. This is useful for any filesystem the OS can expand at runtime —
XFS being the motivating case (`xfs_growfs` can only ever grow up to the
partition boundary, never the disk boundary), but the same workflow
works for ext, NTFS, FAT, HFS+, exFAT, btrfs, etc.

**Open an existing image and add trailing free space:**

1. Open the image in the **Inspect** tab. A raw disk image, VHD, or
   CHD works.
2. Click **Expand Image…** in the toolbar. In the Resize Image wizard,
   type the new disk size, then on the Partitions page either give a
   partition the new space (**Fill free space**, with its filesystem
   grown too) or keep the sizes and leave it free. A CHD is unpacked,
   resized and packed again (the free space that needs is shown first).
3. The partition list is read again when the wizard writes in place (or
   open the copy with **Open in Inspect**). Free space appears as a gray
   "Free" segment in the **Disk layout** bar.
4. To use space you left free, either:
   - Click **Add Partition…** to allocate the free space as a new
     partition (defaults are pre-filled per partition-table type — XFS
     for SGI, `0x83` for MBR, Linux Filesystem GUID for GPT,
     `Apple_HFS` for APM), or
   - Click **Edit Partition Table…** and bump the last partition's size
     via the *Size Mode* radios.
5. Boot the guest OS and run the filesystem's native grow tool
   (`xfs_growfs /mountpoint`, `resize2fs`, Disk Management's Extend
   Volume, IRIX `fx` + `xfs_growfs`, …).

**Same workflow during a restore** (useful when the target physical
disk is larger than the source):

1. **Restore** tab → pick the backup and an image-file target. (The
   feature is disabled for device targets — physical disk size is
   fixed.)
2. Tick **Add free space for in-OS expansion** and enter MiB.
3. Pick a mode:
   - **Leave as unpartitioned free space** *(recommended)* — partition
     table stays unchanged; the guest OS uses its native partitioner
     plus `xfs_growfs` (or equivalent). Works for any filesystem on
     any OS.
   - **Extend last partition automatically** — the last partition is
     sized to absorb the new free space during restore. After restore,
     only the filesystem-side grow tool is needed.
4. The **Current** / **After** disk-layout bar pair shows the planned
   result before you commit.

**Note on visualisations:** the Disk layout bar appears in five places
(Inspect, Restore, Resize Partitions, Edit Partition Table, Export Disk
Image) so what you see is always what'll be written. Partition colours
cycle through a stable palette; tiny partitions (≤ ~1 MiB) get a
minimum-width pip so GPT/APM disks with many small partitions stay
readable.

## Compatibility

### Image / backup formats

| Format         | Extension       | Read as source | Write as backup | Notes |
|----------------|-----------------|----------------|-----------------|-------|
| Raw            | `.img`, `.raw`, `.hda`; floppies also `.ima`, `.vfd`, `.flp`, `.360`, `.720`, `.12`, `.144`, `.288` | Yes     | Yes             | Sparse zero-skipping; optional splitting |
| Fixed VHD      | `.vhd`          | Yes            | Yes             | 512-byte footer; also used for VHD export |
| Dynamic VHD    | `.vhd`          | Yes            | Yes             | Sparse, allocate-on-write |
| QCOW2 (QEMU)   | `.qcow2`, `.qcow` | Yes          | Yes (create / edit) | v2 + v3, including UTM's classic-Mac disks. An image carrying **internal snapshots** opens read-only — UTM parks its VM suspend state in one, so this is the common case; flatten it (`qemu-img snapshot -d <name>`) to edit. Backing files, compressed clusters, external data files, extended L2 (subclusters) and encryption are refused at open with a message naming the reason |
| VDI, VHDX, Parallels, QED | `.vdi`, `.vhdx`, `.hds` / `.hdd`, `.qed` | Yes | No | VirtualBox, Hyper-V, Parallels and QEMU disks, dynamic and fixed. Snapshots and other disks that depend on a parent file are refused, and so is a VHDX or Parallels disk that wasn't closed cleanly. A Parallels snapshot is noticed from the `DiskDescriptor.xml` beside the image. |
| `dump(8)` tape | any             | Yes (browse)   | No              | Backups made by BSD, SunOS and Linux `dump`, shown as the filesystem they hold. Either byte order; Linux's zlib compression is read, its bzip2 and LZO are not. Files a directory names but the tape lacks (an incremental dump, or the first of several tapes) are listed as *not on this tape*. |
| SIMH tape      | `.tap`          | Yes (browse)   | No              | Magnetic tapes as SIMH and most tape archives store them. Each tape file is listed; tar archives open as folders, and ANSI or IBM labels name the files. |
| VMDK (VMware)  | `.vmdk`         | Yes            | Yes (create / edit) | Flat, monolithic-sparse and split-sparse (`twoGbMaxExtentSparse`, VMware Workstation / Fusion's default). Open the descriptor or any `-sNNN.vmdk` piece: the whole disk opens either way, and edits write through every extent (both grain directories kept). Snapshot deltas (`parentCID` set) are refused: consolidate the snapshots first |
| Zstd stream    | `.zst`          | Yes            | Yes             | Good general compression, splittable |
| Gzip stream    | `.gz`           | Yes            | Yes             | DEFLATE per-partition member; the codec shared with crusty-backup (`cb-dos`) so DOS-side backups restore + resize here unchanged. `--format gzip` |
| LZ4 stream     | `.lz4`          | Yes            | Yes             | LZ4 frame per-partition member; the other codec shared with crusty-backup (`cb-dos` `/CODEC:LZ4`) — faster than gzip on a slow CPU at a lower ratio. Restored + resized exactly like a `.gz` member. `--format lz4` |
| cb-dos container | `.cbk`        | Yes (native)   | Yes (`cbk pack`) | Single-file form of a backup folder (chunked gzip members + index). Opens like any disk image — `inspect`, `ls`/`get` (browse + extract), `fsck`, GUI Inspect, and `restore` all work directly, no extract step. Large partitions are split into ~4 MiB source-span gzip members (via the `partition-N.gz.idx` seek layout), so the lazy reader seeks per-chunk instead of decompressing from the start. `rb-cli cbk pack/unpack` convert to/from a folder. Frozen v1; the eventual cb-dos network transport's on-disk artifact |
| CHD (MAME)     | `.chd`          | Yes            | Yes             | Native (MAME's CHD core is bundled — no external `chdman` needed). `backup --format chd` always writes one whole-disk `.chd`; a partitionless volume (floppy, `.hfv`, bare `.hdf`) becomes one disk image sized to the source, so `chdman info` and MAME see the full volume. A differencing (child) CHD opens through its parent, found beside it by the SHA-1 its header records |
| AppImage       | `.AppImage`     | Yes            | No              | A type-2 AppImage is an ELF runtime stub with a **SquashFS appended**, so the payload opens in place — browse, extract, and **edit** the application's filesystem without unpacking anything. Because the payload is the tail of the file, a rebuild is free to grow it and the stub in front is left byte-for-byte alone. Detected by content (the `AI\x02` marker in the ELF header), not by name, since AppImages are routinely shipped without an extension. Type-1 AppImages wrap an ISO 9660 instead and are recognised but not opened |
| Norton Ghost   | `.gho`, `.ghs`  | Yes            | No              | File-aware FAT/NTFS browse, sector + spanned sets, Ghost 7.5, password-protected images decrypted automatically. An NTFS-compressed image's MFT is parsed as it streams in, not gathered into memory |
| WinImage       | `.imz`          | Yes            | No              | Including password-protected archives |
| ZIP (raw disk) | `.zip`          | Yes            | No              | A RAW disk image inside a plain ZIP. Auto-picks the disk entry (`--inside NAME` to choose one of several); inflated sparsely to a temp file at open, so a mostly-empty multi-GB image only uses its real content. Picker-visible but not OS-associated |
| xz (raw disk) | `.img.xz`, `.xz` | Yes | No | A raw disk image in an xz stream (the Raspberry Pi / usbode release shape). Its size comes from the xz index; a write to a device streams it, while browsing decodes it to a temp file first. Builds without `native-xz` (the vintage ones) decode blocks of up to 256 MiB, so an image from a single-threaded `xz` needs `xz -T0` there. Picker-visible but not OS-associated |
| BasiliskII HFV | `.hfv`          | Yes            | Yes             | Flat classic-HFS volume (≤ 4063 MB; past 2 GB needs System 7.5 or later) for 68k Mac emulators |
| Apple 2MG      | `.2mg`          | Yes            | No              | Apple II / IIgs disk images |
| Apple II DSK   | `.dsk`, `.do`, `.po` | Yes       | No              | DOS-order, ProDOS-order, and auto-detect sector orderings |
| Disk Copy 4.2  | `.dc42`, `.image` | Yes          | No              | Classic Mac floppy images. Apple Twiggy / FileWare 871 KB prototype images (the recovered MacPaint 0.5 / early Finder disks, disk-format byte `0x54`) are auto-detected and de-interleaved into their MFS/HFS volume — the two sides are stored sequentially, so the volume is recovered by rotating the sector array onto its Master Directory Block. |
| Apple DMG      | `.dmg`          | Yes (UDIF)     | No              | UDIF read-only images: raw/UDRW plus zlib (UDZO), bzip2 (UDBZ), ADC (UDCO), LZFSE (ULFO), and LZMA/xz (ULMO) compression. GPT/APM/MBR-partitioned and superfloppy layouts; a GPT-wrapped HFS/HFS+ volume (`hdiutil create` output) browses/inspects/extracts directly. **Encrypted** images (`encrcdsa` v2, AES-128/256 — `hdiutil -encryption`) decrypt with `--password`: PBKDF2-HMAC-SHA1 key unwrap + per-block AES-CBC with an HMAC-SHA1 IV, fully offline. `cdsaencr` v1 recognized but not yet decoded |
| Self-mounting / NDIF | `.smi`, `.img`, `.smi.bin` | Yes | No | Classic-Mac **self-mounting images** and pre-UDIF **NDIF** disk images (Disk Copy 6, Mac OS 8/9). The disk chunks live in the file's data fork, described by a `bcem` block map in the resource fork — delivered as a MacBinary (`.smi.bin`), AppleDouble (`._name`) pair, or native resource fork. Zero / raw / ADC chunks and ShrinkWrap 3's StuffIt chunks (type 0xF0) decoded, and the image CRC in `bcem` checked; RLE / LZH / KenCode chunks are recognized and reported (await sample images) |
| Apple sparse image | `.sparseimage` | Yes (UDSP) | No          | Apple growable sparse image (`sprs` band map, Mac OS X 10.3+). Stores only written 1 MiB bands; unallocated bands read as zeros. Browses/inspects/extracts like any disk image. Up to ~1 GiB of *written* data (single-header band map); larger images not yet supported |
| WOZ            | `.woz`          | Yes            | Yes (export)    | Apple II 5.25" and 3.5"; WOZ2 writer regenerates a clean image |
| KryoFlux stream set | `<name>NN.S.raw` | Yes | No | Flux-level floppy capture, one file per cylinder and side: open any one stream and the whole set opens. Decoded read-only to a flat sector image through a flux layer (`rbformats::flux`) with an IBM MFM decoder: the bit cell is measured from the flux and a phase-tracking PLL follows it, with a few fallback cells; every revolution is tried, sectors are placed by their own ID fields (so 40-track disks captured on 80-track drives work), and a copy whose CRC holds wins; when none does, a byte-wise vote of three or more copies is kept only if its CRC holds. Unreadable sectors are zero-filled, named in a warning (CLI) and listed under the image in the Inspect tab (GUI). On the Unisys ICON archive it recovers a boot disk whose sector dump lost its root. The encoding is picked by probing a few tracks: IBM MFM, IBM FM (single density, including Acorn DFS's records from 0) or AmigaDOS MFM. Apple / Commodore GCR are not decoded from flux yet. |
| SCP flux image | `.scp` | Yes | No | SuperCard Pro format, the native capture format of Greaseweazle: all revolutions, 25 ns ticks (any resolution), legacy single-sided numbering. Decoded through the same flux layer as KryoFlux (IBM MFM, IBM FM or AmigaDOS MFM), with the same fault report. Checked on Greaseweazle-written images of ICON (MFM), Amiga (AmigaDOS) and Acorn DFS (FM) disks: byte-identical to the sector dumps. |
| Applesauce flux capture | `.a2r` | Yes | No | A2R v3 (`RWCP` raw captures, any tick resolution) and v2 (`STRM`, 125 ns). Every timing capture and revolution of a track goes to the same flux layer as KryoFlux, so the best copy of each sector wins; `SLVD` / `META` are skipped. Apple 5.25" quarter-track locations are mapped, but GCR is not decoded from flux. Checked on Applesauce captures of two Unisys ICON (QNX 2) diskettes: every sector reads. |
| ImageDisk | `.imd` | Yes | No | Dave Dunfield's ImageDisk sector dumps (as ImageDisk and Applesauce write them): FM / MFM tracks, compressed, deleted and data-error records, cylinder / head maps and per-sector sizes. Sectors are placed by physical side and the sector-number map, so interleaved tracks and ICON's F0h / F2h head bytes lay out right; unavailable and data-error sectors are listed like a flux image's unreadable sectors. Read-only. |
| TeleDisk, CopyQM | `.td0`, `.cqm` | Yes | No | The Sydex archives much of the old PC and CP/M floppy software is kept in. TeleDisk's plain and "advanced compression" files both open, whatever they are named; the method TeleDisk 1.x used does not. Sectors recorded with an error are listed as they are for ImageDisk. |
| PC-98 emulator disks | `.hdi`, `.nhd`, `.hdd`, `.fdi` | Yes | Edit in place | Anex86, T98-Next and Virtual98 images, as Neko Project and DOSBox-X also use them: a header and then plain sectors, recognised by content. |
| EnCase / EWF | `.E01`, `.s01` | Yes | No | Forensic images from EnCase, FTK Imager and `ewfacquire`, compressed or not, in one file or split (open the first segment). EnCase 7's `.Ex01` is not read. |
| AFF | `.aff` | Yes | No | Forensic images in the Advanced Forensic Format, version 3: uncompressed, zlib or LZMA. Encrypted, bzip2, `.afd` / `.afm` and AFF4 images are not read. |
| Apple II nibble | `.nib`, `.nb2` | Yes | No | Raw 5.25" track bytes, 35 or 40 tracks, decoded like a WOZ. DOS 3.2 (13-sector) disks are not supported. |
| HFE bitstream image | `.hfe` | Yes | No | HxC Floppy Emulator format, v1 (`HXCPICFE`) and v3 (`HXCHFEV3`, with its bit-rate / skip-bits / weak-bit opcodes), as Greaseweazle and HxC write it. The cells become flux intervals and go through the same MFM decoder. Checked on Greaseweazle-written v1 and v3 images of the ICON disks: byte-identical to the sector dumps. |
| MFM reader capture | `.emu` | Yes | No | David Gesswein's MFM reader/emulator format: the raw MFM cells of an ST-506 hard disk, track by track, with the capture's command line. Decoded with the format it names; `Intel_iSBC_214` (ICON / LEXICON drives) is supported: CRC-checked IDs whose mark byte carries the cylinder's high bits, and 512-byte data fields with a 32-bit ECC. Decoded one track at a time into a temp file; unreadable sectors are zero-filled and listed like a KryoFlux set's. A real LEXICON ST-251 capture decodes byte-identical to its sector dump. Other sector formats are refused by name. |
| MOOF           | `.moof`         | Yes            | Yes (export)    | Applesauce Macintosh 3.5" GCR bitstream (400K single-sided / 800K double-sided) — the Mac sibling of WOZ, loadable by Snow / MAME / Applesauce. Read decodes the GCR bitstream to logical sectors (shared 3.5" decoder); `rb-cli convert IN OUT --format moof` regenerates a clean image, encoding the same Sony GCR tracks (zoned 12/11/10/9/8 sectors, 6-and-2) in a Mac-flavoured container. Ideal for handing a formatted MFS/HFS floppy to a classic-Mac emulator. |
| DART           | `.dart`, `.image`, extensionless | Yes (decode) | No | Apple's Disk Archive/Retrieval Tool — the compressed disk image contemporary with DiskCopy 4.2. Content-detected (no magic number). Fast (word-RLE), best (LZHUF), and uncompressed chunks all handled; LZHUF validated byte-exact against a real Apple image. Preserves the 12-byte sector tags, so **Lisa** DART disks open as Lisa volumes; Mac / Apple II / MS-DOS DART disks decode to their block data and route to the normal filesystem detection. |
| Amiga ADF / HDF | `.adf`, `.hdf` | Yes            | Yes (raw)       | Floppy + hard-disk images. RDB partition tables parsed. Arculator-wrapped `.hdf` (Acorn) auto-detected. |
| Gzip-wrapped    | `.adz`, `.hdz`, `.gz` | Yes      | `.adz`/`.hdz` only | Any gzip-wrapped disk image, transparently decompressed at open. `.adz`/`.hdz` are the editable Amiga floppy/HDD wrappers; a bare `.gz` (e.g. a `.pdi.gz` Alto/Pilot pack or a gzipped raw image) is read-only. |
| Atari MSA      | `.msa`          | Yes            | No              | Magic Shadow Archiver — Atari ST 720K / 800K / 1.44MB floppy |
| CPCEMU DSK / EDSK | `.dsk`       | Yes            | No              | Amstrad CPC / PCW / Einstein / Oric CP/M floppies |
| Commodore disk | `.d64`, `.d71`, `.d81`, `.d80`, `.d82` | Yes  | Yes (in-place edit) | 1541 / 1571 / 1581 + PET 8050 / 8250 (IEEE-488) flat sector dumps for the C64 / C128 / C16 / VIC-20 / PET cores. Read/browse/extract + add/delete persist back into the image (bidirectionally cross-validated against the `c1541` / Python `d64` reference). |
| Commodore GCR  | `.g64`, `.g71`  | Yes (decode) | No        | Raw 1541 / 1571 GCR track images (preservation-grade). Decoded to flat sectors so the CBM engine can read them; the `.g71` side-1 mapping is validated against a real VICE `c1541` image. |
| Atari disk     | `.atr`, `.xfd`  | Yes            | Yes (in-place edit) | 8-bit Atari (400/800/XL/XE) disk images for the Atari800 core. `.atr` = 16-byte header + sector body; `.xfd` headerless. Read/browse/extract + add/delete on the Atari DOS 2 volume. |
| CoCo disk      | `.dsk`, `.jvc`, `.vdk` | Yes     | Yes (in-place edit) | Tandy Color Computer (CoCo2 / CoCo3 cores) raw 35- / 40-track sector dumps. Headerless flat body (length a multiple of 256). Auto-detects the volume's filesystem: RS-DOS / Disk BASIC (flat granule FS) or OS-9 / NitrOS-9 RBF (hierarchical). Read/browse/extract + add/delete on both. |
| Acorn DFS disk | `.ssd`, `.dsd`  | Yes            | Yes (in-place edit) | BBC Micro / BBC Master / Acorn Electron (MiSTer BBCMicro / AcornElectron cores) floppy. Flat 40-track (100K) / 80-track (200K) sector dump in logical order. Read/browse/extract + add/delete on the Acorn DFS catalogue. Single-sided `.ssd` opens as one volume; **double-sided `.dsd`** (the two sides stored track-interleaved) is de-interleaved and presented as **two** Acorn DFS partitions (`IMG@1` = side 0, `IMG@2` = side 1) — edits to either side re-interleave back into the `.dsd` on save. `backup` of a `.dsd` is refused, since no restore could re-interleave the sides; copy the file instead. |
| ZX Spectrum TR-DOS | `.trd`      | Yes            | Yes (in-place edit) | ZX Spectrum Beta Disk (MiSTer ZX-Spectrum core). Flat raw sector dump in logical track order (80-/40-track, single-/double-sided; 16 × 256-byte sectors). Read/browse/extract + add/delete/rename on the TR-DOS catalogue; geometry auto-detected from the disk-info sector. |
| TI-99/4A disk  | `.dsk`          | Yes            | Yes (in-place edit) | TI-99/4A (MiSTer TI-99_4A core) flat V9T9 sector image (SSSD 90K / DSSD / SSDD 180K / DSDD 360K). Read/browse/extract + add/delete/rename on the TI disk filesystem (VIB + FDIR + extent-based FDR files, big-endian); geometry read from the VIB. Content-detected via the "DSK" volume marker. |
| Sharp D88      | `.d88`          | Yes            | Yes (convert + in-place edit) | X68000 / PC-88 / PC-98 / MSX / FM-7 sparse track-table container. Add/delete/mkdir on the contained Human68k FAT volume persist back into the container (decode -> edit -> re-encode). |
| TRS-80 JV1 / JV3 / DMK | `.jv1`, `.jv3`, `.dmk`, `.dsk` | Yes | No | TRS-80 floppies. JV1 is plain sectors; JV3 and DMK keep density and marks, and damaged sectors are reported. |
| Oric `MFM_DISK` | `.dsk` | Yes | No | Oric emulator floppies (Oricutron, Euphoric), one or two sides. |
| SAM Coupe MGT / SAD | `.mgt`, `.img`, `.sad` | Yes | No | 800 KB SAM Coupe and +D floppies in either side order. Gzipped SAD files are not read. |
| X68000 XDF     | `.xdf`          | Yes            | Yes (convert + in-place edit) | Raw headerless X68000 floppy dump; geometry inferred from size. In-place file add/delete/edit supported. |
| X68000 HDD     | `.hda`, `.hdf`, `.hds`, `.ima` | Yes | Yes (in-place edit + resize + defrag repack) | Sharp SASI/SCSI hard-disk images; X68k partition table + Human68k FAT12/16. Read/browse/extract + add/delete/mkdir + in-place FS grow/shrink + contiguous repack (SHARP/KG big-endian BPB & FAT). Geometry auto-detected: SCSI `X68SCSI1` (table @ 0x800, 1024-byte sectors) and SASI (table @ 0x400, 256-byte sectors, incl. custom-IPL game disks). |
| PC-98 HDM      | `.hdm`          | Yes            | Yes (convert + in-place edit) | DiskExplorer raw headerless floppy dump (byte-identical to XDF). In-place file add/delete/edit supported. |
| DiskExplorer DIM | `.dim`        | Yes            | Yes (convert + in-place edit, DIFC) | DIFC 256-byte header + payload; generic 256-byte-header fallback for IBM XDF DIM on read. Add/delete/edit persist back into the container. |
| Xerox Alto pack | `.pdi`, `.bfs`, `.copydisk`, `.altodisk` | Yes | Yes | Diablo 31/44 disk packs for the Xerox Alto. `.pdi` = **PARC Disk Image** (a flat, self-describing, label-inclusive container designed as the recommended emulator format); `.bfs` / `.copydisk` / `.altodisk` = period CopyDisk streams, imported transparently. Detected by magic, surfaced as a single browsable `Alto BFS` volume. Browse + extract + add/delete + resize; edits save as PDI. |
| Salto disk | `.dsk` | Yes | Yes | Salto Alto-II emulator "cooked" Diablo-31 image (`[pageno][header][label][data]` per sector). Byte order auto-detected (Salto-native little-endian or big-endian); export writes Salto-native little-endian so the result loads in the emulator. Same `Alto BFS` content as the other Alto packs. |
| ContrAlto2 Diablo | `.dsk` | Yes | No | ContrAlto2 / Bitsavers Diablo-31 pack (`[dummy][header][label][data]`, little-endian, sector-interleaved) — same size as a Salto `.dsk` but distinguished by content; sectors placed by their header disk address. Read as an `Alto BFS` volume. |
| Trident pack | — (raw, size-detected) | Yes | Yes | Trident T-80 / T-300 pack image (ContrAlto2 / dorado layout: `[dummy][header][label 10w][data 1024w]` per sector, little-endian, 2048-byte pages, physical sector interleave). The same Alto file system (TFS) on Trident hardware; recognized by the exact T-80 (~76 MB) / T-300 (~285 MB) size, surfaced as an `Alto BFS` volume. Validated against ContrAlto2's real Spruce print-server T-300 pack. |
| Xerox Pilot/Cedar volume | `.pdi` (`fsFamily=2`) | Yes | Yes (create / add file) | D-machine Pilot/Cedar filesystem in a PARC Disk Image. Physical/logical volume roots, subvolume table, VAM, run-table files; both file-ID generations (32-bit Cedar nucleus / 80-bit original Pilot via `flags` bit 2). Surfaced as a read-only `Pilot/Cedar` volume in the GUI; blank-volume + add-file via `pilot_probe`. See `docs/` PARC specs. |
| Dwarf 6085 disk | `.zdisk`, `.zdelta` | Yes | No | Dwarf "Draco" 6085/Daybreak emulator rigid-disk image — a zlib stream of label-inclusive Pilot sectors (10-word label + 256-word data; the 6085/IOP stores labels byte-swapped, normalized on read). Opens as a read-only `Pilot/Cedar` volume; lists and extracts files. The disks shipped with Dwarf (ViewPoint 2.0, XDE 5.0) are the real Pilot volumes our reader was validated against. |
| NeXT magneto-optical | `.od`     | Yes (decode)   | Yes (in-place edit) | The 256 MB Canon MO cartridge of the NeXT Computer, as Previous stores it — the **raw media**, not the drive's user data. Each 1296-byte physical sector is a 36 x 36 array carrying 1024 data bytes plus a cross-interleaved Reed-Solomon(36,32) code, so the user data is `raw[i*36 .. i*36+32]` for `i` in 0..32. Two more things stand between the file and a NeXT disk label: the image begins at the drive's track 4096 while the kernel's logical block 0 is 848 sectors in, and the `od` **driver** (not the drive) does the bad-block sparing — the data area past the front porch is cut into `d_ag_size` groups whose `d_ag_alts` sectors at `d_ag_off` are spares that logical addressing skips. Read linearly and every cylinder group past the first drifts 8 sectors, which still lists a directory tree and still fails `fsck` by tens of thousands of orphans. Decode + de-sparing are transparent, so the NeXT label parser and the big-endian UFS reader see an ordinary image; the ECC encoder is verified byte-for-byte against real media, so `put` / `rm` / `mkdir` / `fsck --repair` edit the volume **in place inside the `.od`** — each touched sector is re-encoded through both ECC passes the way the drive expects. |
| Sun QIC tape   | `.qic`          | Yes (browse)   | Yes (edit; not yet checked on Sun hardware) | The `SUN2TAPE` tape images the Sun-2 / Sun-3 MiSTer cores read (a block-0 table of volumes and file start blocks). Opens as one filesystem in Inspect, Commander and `rb-cli ls/get`: tape files listed in order (under `vol1/`, `vol2/` on a multi-volume set) and named from the tape's own SunOS XDR table of contents, with tar archives, `compress(1)`-ed tars and UFS miniroots browsable as directories. Pre-POSIX tar's hard links that record a size but store no data are handled. **Editing** (add, mkdir, rename, delete, chmod, chown inside tar, tar.Z and UFS tape files) rebuilds the whole tape: untouched tar members and tape files are kept byte for byte, new members get V7 headers in the archive's own `./` style, `.Z` sections are recompressed with a `compress(1)`-compatible encoder (checked with host `gzip -d`), and the tape-file table is rewritten. The original is kept as `<name>.bak` (`.bak.1`, ... — never overwritten); each `rb-cli` edit command is its own session, so each makes a backup. Host `tar`/`gzip` read the rebuilt sections; booting an edited tape on a Sun-2 / Sun-3 MiSTer core is still to do. |
| Raw physical disk | —            | Yes            | Yes (restore target) | CF/SD/USB/HDD/SSD — see below |

"Yes (convert)" means the format isn't a backup wrapper but is fully
round-trippable via the **Convert** tab, `rb-cli convert` and
`rb-cli floppy convert` — useful for moving images between MiSTer cores,
real hardware utilities, and emulators that each prefer a different
floppy container.

### Filesystems

All listed filesystems support browsing in the **Inspect** tab and are
preserved intact on backup/restore. "Shrink" means the filesystem can be
safely compacted to its minimum size during backup and re-expanded during
restore or VHD export. "Edit" means create / delete / drag-and-drop via the
inspect-tab Edit Mode.

| Filesystem     | Browse | Edit | Shrink / expand | fsck | Notes |
|----------------|:------:|:----:|:---------------:|:----:|-------|
| FAT12          | Yes    | Yes  | Yes             | Yes (check + repair) | Apple II SuperDrive, DOS floppies, including BPB-less ones: DOS 1.x, Zenith Z-100, Apricot, Acorn DOS 800K, Victor 9000 (geometry inferred from size + FAT heads; the boot sector is never rewritten). `rb-cli backup --defrag` repacks files contiguously (boot-aware). fsck reconciles FAT chains (loops, bad/lost/cross-linked clusters, size vs. chain) and FAT-mirror consistency; repair is FAT-only (frees lost chains, truncates, resyncs mirrors), validated against `fsck_msdos`. |
| FAT16          | Yes    | Yes  | Yes             | Yes (check + repair) | DOS / Windows 3.x / 9x. `rb-cli backup --defrag` repacks files contiguously (boot-aware). fsck reconciles FAT chains + mirror copies; see FAT12. |
| FAT32          | Yes    | Yes  | Yes             | Yes (check + repair) | Windows 95 OSR2+ through XP, vintage Linux. `rb-cli backup --defrag` repacks files contiguously (boot-aware). fsck reconciles FAT chains + mirror copies; see FAT12. |
| exFAT          | Yes    | Yes  | Yes (in-place + defragmenting clone) | Yes (check + repair) | Modern removable media (e.g. MiSTer SD cards). In-place resize trims trailing free space; the defragmenting clone (Compact Space toggle / shrink-to-minimum) repacks allocated clusters into a fresh, smaller volume, so a fragmented card backs up to ~its real data size. fsck reconciles the allocation bitmap against the directory tree (lost / cross-linked clusters), checks the boot-region checksum + backup, and clears the VolumeDirty flag; repair rebuilds the bitmap and resyncs the boot regions, validated against `fsck_exfat`. |
| NTFS           | Yes    | Yes  | Yes (in-place + defragmenting clone) | Yes (check + repair) | Windows NT / 2000 / XP and later; new volumes are made as NT 4.0 (1.2), 2000 (3.0), XP / Server 2003 or Windows 7 and later (3.1) make them. NTFS-compressed files read decompressed; encrypted (EFS) ones are refused. In-place resize grows, and shrinks by moving every cluster past the new end below it as `ntfsresize` does (`$MFTMirr` and `$LogFile` included; the log must be clean; see `docs/ntfs_shrink.md`); the defragmenting clone (Compact Space toggle / shrink-to-minimum) repacks into a fresh, smaller NTFS volume (from-scratch clean-room formatter, validated to mount under ntfs-3g). Create blank volumes with `rb-cli new volume ntfs` (selectable `--cluster-size` / `--sector-size`, 512 B–2 MiB clusters) and choose the on-disk version with `--ntfs-version`: **3.1** (the default) for Windows 2000 and later (Windows 2000 itself formats 3.0 but mounts 3.1), **1.2** for Windows NT 3.5 / 3.51 / 4.0, which mount only major version 1 (Windows 2000 and later read 1.2 too, and upgrade it on first mount). Build Disk lists NTFS once per version, so picking the entry is the whole choice, and `rb-cli build --ntfs-version` sets it. 1.2 volumes take NT 4.0's own `$AttrDef`, `$UpCase` and security descriptors, matched field by field against volumes NT 4.0 wrote. The defragmenting clone inherits the source volume's version, cluster and sector size, so an NT 4.0 disk stays mountable on NT 4.0, and keeps permissions, dates, hard links, streams and the boot code, so a system disk still starts. `rb-cli convert-ntfs --to 1.2\|3.0\|xp\|3.1` converts a volume to another Windows' version, tested on NT 4.0, 2000, Server 2003 and Windows 7. fsck checks every MFT record (torn writes, headers, attributes, run lists, extension records), reconciles `$Bitmap` and `$MFT:$BITMAP` against the MFT walk (cross-links and runs past the volume end reported), resyncs `$MFTMirr` and the backup boot sector, and clears the VolumeDirty flag; repair rewrites these metadata structures, validated against Windows `chkdsk`, and is refused while `$LogFile` still holds transactions or the volume is hibernated (Fast Startup). Edit mode maintains real directory B-trees (a full resident `$INDEX_ROOT` is promoted to an `$INDEX_ALLOCATION` index and full nodes split), so directories take arbitrarily many entries, and created files inherit the parent's ACL. Verified on Windows 7: a volume we format and populate mounts clean, `chkdsk` reports no problems, an executable we wrote runs from it, and Windows itself adds files to directories we built. |
| Domain/OS (Apollo) | Yes | Yes | Yes (the whole disk) | — | Apollo Domain/OS SR10 logical volumes (Aegis / Domain/OS on Apollo workstations and HP 9000/400), browse + extract streamed page by page, and editing: create / delete / rename files, directories and soft links (new files are `unstruct`; dates are the volume's last recorded time, as the Apollo clock ends in 2015). Edits checked by SR10.4's offline SALVOL and by Domain/OS reading and changing them, on MAME's DSP5500 (see `docs/domain_os_editing.md`). Directories are walked as their B-tree of pages; soft links (including `$(SYSTYPE)` and `` `node_data `` ones) show as links, devices and process entries as special files; `uasc` text files lose their 32-byte stream header on extraction, so they come out as plain text. The object type (`uasc`, `coff`, `unstruct`, …) shows in File Info. Direct and single-indirect file maps checked on a real 4 KB-block SR10.4 volume; double-indirect maps (objects over ~4 MB on 4 KB volumes) follow the same layout but no fixture has one. Objects on other nodes, and entries whose VTOC hint names another object, are listed but not read. Resize Image shrinks and grows the whole disk, moving the files and the volume's structures below a new end (checked by file-for-file comparison and a block census; Domain/OS has not booted a resized disk yet). |
| AdvFS (Tru64 / Digital UNIX) | Yes | Yes | Partition grows; Tru64 5.1B grows the domain (`mount -u -o extend`) | — | DEC's journaled filesystem for OSF/1, Digital UNIX and Tru64 UNIX, on-disk versions 3 (4.x) and 4 (5.x): browse + extract of a single-volume domain. The root lists the domain's filesets as folders; files stream from their extent maps, with each file's 1-7 KB tail read from the fileset's frag file, sparse holes as zeros, and short symlinks from their inline record. Found by its magic (`0x11081953` at byte 9564) on the BSD-label slot Tru64 marks *AdvFS*. Checked on a 5.1B-4 disk holding a version-3 and a version-4 domain (2,326 files, including 13-15 MB multi-extent kernels, byte-compared with their UFS originals). Multi-volume domains and striped files are refused; clone filesets read as their own data; the log is not replayed. **Writable** offline on a cleanly dismounted domain (the log's last record must be the dismount checkpoint, so the next mount replays nothing over the edit): create / delete / rename files and directories, permissions and ownership, with mcells, tags and storage allocated the way the kernel does, frags freed when a file with a tail is deleted, and quota usage kept. Checked with Tru64 5.1B's own `verify` on both a v3 and a v4 domain, before and after Tru64 itself wrote to them, and files read back byte-identical both ways. Indexed directories, clone filesets and growing the BMT or a tag directory are refused. Written from the on-disk layout (MIT); HP's GPL release was read for facts only, no code taken. |
| RT-11 | Yes | — | — | — | DEC's PDP-11 filesystem, also on the UKNC and other PDP-11 clones. It has no magic number, so it is recognised last, from a sane directory segment chain. The directory chain is read and files are listed with dates (age bits included) and the protected flag. Files extract as whole 512-byte blocks, since RT-11 records no byte length. Disks must be in logical block order (SIMH `.dsk`). |
| Files-11 ODS-2 / ODS-5 | Yes | ODS-2 | Grow + shrink (ODS-2) | Yes (check) | OpenVMS hard disks (VAX, Alpha, Itanium): the whole disk is one volume with no partition table, found by its checksummed home block (`DECFILE11B`) at LBN 1. Browse + extract, streamed extent by extent, following extension headers; the newest version of a file lists as `NAME.EXT` and older ones as `NAME.EXT;N`, directories drop `.DIR`, and the owner UIC and protection show in File Info. Files extract as stored, so variable-length / VFC record files keep their record-length words. Volume sets and ODS-5 symbolic links are not followed. Whole-disk backup / restore round-trips byte-exact (checked on OpenVMS 7.3 and 8.4 Alpha system disks). **ODS-2 is writable**: create / delete / rename files and directories, protection and owner UIC, through the index-file and storage bitmaps and sorted directory files (names in ODS-2's `A-Z 0-9 $ _ -`, upper-cased; new files are Stream_LF). Checked on an OpenVMS 7.3 system disk: VMS lists, TYPEs and runs the files, `ANALYZE/DISK_STRUCTURE` finds nothing wrong, and files VMS writes back read byte-identical. ODS-5 stays read-only; editing doesn't extend INDEXF.SYS or update disk quotas. Dates are VMS local time, converted with this computer's time zone. VMS ODS-2 CDs open through the optical path. **Grow** (Resize Image, `rb-cli resize-image` / `resize`) raises the volume size in the storage control block and marks the new clusters free; when `BITMAP.SYS` has no room for them (VMS 6.2 / 7.3 size it to the disk; 8.x preallocates it) a new contiguous bitmap is written at the start of the new space and its header pointed there. **Shrink** (Resize Image's minimum, or any size above it) moves whatever lies past the new end into free space below it, a contiguous piece at a time, then rewrites each moved file's retrieval pointers, the home block copies (`ibmaplbn`, `altidxlbn`), the alternate index-file header, the storage bitmap and control block, and the Alpha boot block's pointer to `APB.EXE`; file IDs stay, so directories don't change. `BADBLK.SYS`'s ranges past the end are dropped, never moved. The minimum is the used space, since the pieces pack with no gaps. **Check**: the home block and its alternate, the storage control block, every in-use file header (checksum, number, extents inside the volume), no cluster owned twice, the storage bitmap against the owners, and every directory entry naming a header in use. |
| System V / Xenix | Yes | Yes | — | — | The V7 family: System V (SVR2 / SVR3, magic `0xFD187E20`) and Microsoft Xenix (magic `0x002B5544`), 512-byte to 2 KB blocks, 68000 (big-endian) and x86 (little-endian) System V, 68000 Xenix. Browse + extract (direct, single, double and triple indirect blocks; devices as special files). **Writable**: create / delete / rename files and directories, permissions and ownership, through the kernel's own free-block chain and free-inode cache (names up to 14 bytes). Checked on Xenix 3.0 and UniSoft UniPlus System V on Lisa ProFiles, whose own `fsck -n` passes after rusty-backup's edits and whose `sum` matches every file written, double-indirect included. x86 System V edits follow the SVR4 `struct filsys` layout and keep its `s_state` clean mark, checked by unit tests only (no real x86 volume yet). Bare volumes are detected by their superblock at byte 512. x86 Xenix and PDP-11 middle-endian volumes aren't recognised. |
| Symbolics FEP | Yes | Yes | Grow / shrink (in place, whole cylinders) | Yes | The FEP file system of Ivory Lisp Machines (the MiSTer **XL1200** core, MacIvory): the `LABL` disk label and its two copies, versioned files (`NAME.TYPE.N`) and directories, the `FREE-PAGES.FEP` bitmap. Images are SCSI2SD dumps (each 1280-byte block in 1536 bytes, `boot0.vhd`); plain 1280-byte dumps read too. Browse + extract (worlds, paging files and LMFS partitions as their raw blocks) + edit (create / delete files and directories, a new version beside the old) + `rb-cli new volume fep` for a blank data disk (no FEP kernel). fsck walks the tree from the root and reconciles the free map. Grows and shrinks in place: the label's cylinder count and, on a grow past it, a larger free map written to a new run. Written from the layout the core's `docs/NOTES.md` gives (MIT); every disk it writes and grows reads back the same through the core's own `tools/fepfs.py`. Not yet checked on a real Genera disk. |
| HPFS           | Yes    | Yes  | Grow (in place) | Yes (check) | OS/2 High Performance File System (OS/2 1.2 → Warp 4, eComStation, ArcaOS) — the defining OS/2 filesystem, shares MBR type `0x07` with NTFS/exFAT and is told apart by the super/spare-block magics. Browse + backup + edit (create / delete files and directories, including the B-tree dnode split + delete-rebalance) + create blank volumes with `rb-cli new volume hpfs`. fsck walks the dnode B-tree and fnode/anode allocation trees, detects cross-links, and reconciles the per-band free-space bitmaps + the directory-band dnode bitmap. Cross-validated against a clean-room reference (`scripts/hpfs-oracle.py`) modeled on the Linux kernel `fs/hpfs` on-disk structures. Grows in place: new 8 MiB bands with their bitmaps, and a longer bitmap list (moved when it outgrows its blocks), up to the 64 GiB OS/2 mounts; OS/2 Warp 4.5's CHKDSK passed a Warp disk grown from 4 to 6 GiB. Does not shrink. |
| ext2 / ext3 / ext4 | Yes | Yes | Yes (backup-compaction group shrink) | Yes (check + repair, incl. ext4 `metadata_csum`) | Early Linux installs onward. Create blank volumes with `rb-cli new volume ext` (plain ext2), `volume ext3` (adds a jbd2 journal), or `volume ext4` (extents + `metadata_csum` + journal); all `e2fsck`-clean. fsck reconciles the block + inode bitmaps and free counts (Pass-5 style) and repairs them, validated against `e2fsck`. A volume that wasn't unmounted cleanly is recovered first, as Linux would: the journal is replayed and files deleted while open are freed (fast commits and external journals are left to Linux); until then it opens read-only. On `metadata_csum` (ext4) volumes the crc32c on the superblock, descriptors, bitmaps, inodes, and directory blocks is verified and recomputed — so fsck-repair and in-place edits (create/delete/rename) keep the volume `e2fsck`-clean. The backup compactor packs a volume into fewer block groups (`resize2fs`-grade: flex_bg metadata migration, dropping the resize inode, and relocating the journal + multi-block files as contiguous runs), so a lightly-used real-world ext4 backs up to ~its real data size. Restoring at original size grows it back by adding block groups (the mirror `resize2fs`-grade grow) to fill the partition; both directions verify `e2fsck`-clean. (A grow whose GDT would need more blocks — e.g. a 1 KiB-block sub-512 MiB volume gaining groups — is left for `resize2fs`; 4 KiB-block ext4 up to 8 TB grows in place.) |
| ISO 9660 (in a partition) | Yes | — | — | — | A USB stick written from an isohybrid ISO (Clonezilla, Debian and Ubuntu live media) keeps its ISO 9660 volume in an MBR partition, usually typed `0x17` (formally hidden NTFS) and starting past LBA 0. The volume is found by content at the partition's own sector 16, whatever the type byte, and named **ISO 9660** in Inspect, Commander, `rb-cli inspect` and the backup metadata. It browses and extracts read-only through the same reader as the Optical tab (Rock Ridge and Joliet names), in every front end, from a disk, a disk image or a backup folder. Backup and restore copy the whole volume; it is never shrunk. Builds without `optical` name it and refuse to open it. A live image file still opens its `filesystem.squashfs` directly, as below, but `rb-cli backup` of an isohybrid image keeps the whole disk. |
| SquashFS (v4.0) | Yes | Yes (whole-image rebuild) | — | — | The read-only compressed filesystem Linux appliance and live images are built from — Buildroot roots, and `casper/filesystem.squashfs` inside practically every live-CD ISO. Browse + read files and symlinks, including multi-block files and fragment-packed tails. **Edit** (create / delete / mkdir / rename / symlink) works by rebuilding the whole image, exactly as `mksquashfs` does — the format has no in-place write. Unchanged files keep their exact bytes, permissions, ownership, timestamps and extended attributes (e.g. `security.capability`); new files get their POSIX attributes from the shared resolver (`--mode` / `--uid` / `--gid`, else inherited), and a file you *replace* keeps the extended attributes of the one it displaced — so overwriting a capability-bearing binary doesn't silently strip its `security.capability`. Extended attributes are scriptable with `rb-cli xattr list|set|rm`, not just editable in the GUI. Rebuilds within ~0.4% of `mksquashfs`'s size on a real rootfs and are accepted by `unsquashfs`. Compressors read: gzip, XZ, LZMA, LZO, LZ4, zstd; **write: gzip / XZ / zstd** (an LZMA / LZ4 / **LZO** image is refused for edit by name rather than silently re-compressed). Auto-detected by its `hsqs` magic as a superfloppy, inside an MBR type-0x83 partition, **appended to an AppImage's ELF stub**, or as a **file inside a live-CD ISO** (`casper/filesystem.squashfs` and friends, found by content wherever the distribution puts it) — and editable in the first three. The ISO form is browse + extract only, since its payload sits between other files on the disc and cannot grow; an edit is refused up front with that explanation rather than part-way through a rebuild. Because a rebuild's size can only be bounded and never predicted, an edit declares a **size budget** first — `rb-cli squashfs plan` shows the numbers to choose from, `rb-cli squashfs put` / `rm` take `--size` / `--grow`, and the GUI asks before entering Edit Mode. A rebuild that overruns is refused with the original untouched, and a partition-hosted image can never outgrow its partition. A bare `.squashfs` is replaced atomically (temp + fsync + rename), so a crash mid-save cannot destroy the only copy. **Create** a new image from a host directory with `rb-cli squashfs create DIR IMG` (like `mksquashfs`; gzip / XZ / zstd), and **structurally verify** one with `rb-cli squashfs verify` — a full traversal that decompresses every metadata block, inode, dirent and data block and cross-references them. That is *not* an fsck: SquashFS carries no checksums, so corruption shows up as a decompression or reference failure and there is nothing to repair from. |
| cramfs | Yes | — | — | — | The compressed read-only filesystem older Linux initrds, embedded boards and router firmware use. Either byte order (`mkfs.cramfs -N big`), any page size from 4 to 64 KiB, holes, and a 512-byte boot pad. Images with the kernel's XIP block pointers are refused. |
| JFFS2 | Yes | — | — | — | The log-structured flash filesystem in router and embedded-board dumps (`mkfs.jffs2`). Either byte order. Reads zlib, LZO, rtime, uncompressed and hole nodes; newest node versions win and deleted names stay hidden. LZMA and rubin data are refused per file. |
| UBI / UBIFS | Yes | — | — | — | The NAND flash filesystem that followed JFFS2 in routers, NAS boxes and handhelds, as a UBI image or a bare UBIFS volume (`ubinize`, `mkfs.ubifs`). Reads LZO, zlib, zstd and uncompressed data, and replays the journal of a device that was not unmounted. A UBI image with several volumes lists them at the root: UBIFS ones as folders, the rest (kernel, SquashFS root) as files. Encrypted files are listed but not read. |
| EROFS | Yes | — | — | — | The read-only Linux filesystem of Android system images and container layers (`mkfs.erofs`). Plain, chunk-based and compressed files (LZ4, LZMA, Deflate, Zstandard), including shared tails and deduplicated data. Images split over several devices or using 48-bit addresses are refused. |
| F2FS | Yes | — | — | — | Samsung's flash filesystem from Android phones and SD cards. Shows the last checkpoint; compressed and encrypted files are listed but not read. |
| NILFS2 | Yes | — | — | — | The log-structured Linux filesystem, at its newest checkpoint. |
| GFS2 | Yes | — | — | — | Red Hat's cluster filesystem. The journals are not replayed. |
| OCFS2 | Yes | — | — | — | Oracle's shared-disk cluster filesystem. The journal isn't replayed. The older OCFS is a different format. |
| ZFS | Yes | — | — | — | Solaris, illumos, FreeBSD and OpenZFS pools on one disk, or one side of a mirror. Child datasets appear as folders and volumes as files. Snapshots, encrypted datasets and RAID-Z or multi-disk pools are not read. |
| OMFS | Yes | — | — | — | The Rio Karma music player and ReplayTV recorders. Checked against the Linux driver, not a real unit's disk; byte-swapped ReplayTV disks are not recognised. |
| extfs / Xia | Yes | — | — | — | The two Linux filesystems between Minix and ext2: the original extfs (1992) and Q. Frank Xia's xiafs (1993), also in a Minix (0x81) partition. |
| romfs | Yes | — | — | — | Linux romfs (`-rom1fs-`), the tiny uncompressed read-only filesystem of boot ROMs and small initrds (`genromfs`). Hard links resolve; `.` and `..` entries are hidden. |
| UnixWare BFS | Yes | — | — | — | The small boot filesystem UnixWare and SCO OpenServer keep `/stand` on (not the BeOS one). |
| FATX (Xbox / Xbox 360) | Yes | — | — | — | The FAT derivative of the original Xbox (`FATX`, little-endian) and the Xbox 360 (`XTAF`, big-endian), as a bare partition dump or inside a whole Xbox drive (see the Xbox partition layout). FAT16 / FAT32-width tables chosen from the partition size, cluster chains, 42-character names, and timestamps with each console's year base. |
| HFS (Mac OS Standard) | Yes | Yes | Yes         | Yes (check + repair: replica copy, bitmap fixup, lost+found for orphans) | Classic Mac OS 68k / early PowerPC. Includes block-size expansion via clone (`Expand HFS Volume…`). Volumes written by rusty-backup are `fsck_hfs`-clean and mountable on real Mac OS (verified on Mac OS X 10.4). |
| HFS+ / HFSX    | Yes    | Yes  | Yes (defrag clone) | Yes (check + repair) | Mac OS Extended; hardlink resolution. Create blank volumes with `rb-cli new volume hfsplus` (`--case-sensitive` for HFSX). The catalog / extents-overflow / attributes B-trees grow their backing fork on demand, so an under-sized or foreign catalog fills in place without a spurious "disk full"; all written volumes are `fsck_hfs`-clean and mountable on macOS. **POSIX permissions** (`HFSPlusBSDInfo` — how OS X carries mode / uid / gid on HFS+) are read and written: they show in the browse views and are editable with `rb-cli chmod` / `chown`. A record whose `fileMode` is 0 has no POSIX info recorded (a Classic Mac OS volume, say) and reads as "no permissions" rather than mode 0000; setting either one populates the block. |
| MacPlus MFS    | Yes    | Yes  | — (fixed floppy geometry) | Yes (check + repair) | Macintosh File System — the original flat Mac filesystem for 128K / 512K / Plus 400 KB single-sided floppies (pre-HFS, 1984-86). Read + edit + create blank volumes with `rb-cli new floppy mfs` (400 KB / 800 KB, geometry solved under the 12-bit-map 4094-block ceiling). fsck reconciles the volume allocation-block map against every file's data + resource fork chains (broken / cross-linked chains, leaked blocks, free + file counts); repair reclaims unreachable blocks and resyncs the MDB counters, withheld on structural damage. **Resource forks** round-trip both ways, like HFS: extracted (`get-binhex`, MacBinary / AppleDouble export, `cp`, remote) *and* written (`put-binhex`, `put-macbinary`, `setrsrc`, fork-carrying `cp` into MFS) — each fork stored as its own allocation-block chain. Applies to Twiggy / FileWare `.dc42` disks too (they de-interleave to a flat MFS volume). |
| APFS           | Yes    | No   | —               | —    | Apple File System (macOS 10.13+). **Read-only browse + extract**, including **FileVault-encrypted** volumes. Walks the container (NXSB) → object map → volume superblock (APSB) → catalog B-tree, resolving virtual objects through the omap and verifying the Fletcher-64 block checksums; file data is streamed from its extents (sparse holes read as zeros) and symlink targets come from the `com.apple.fs.symlink` xattr. Classic-Mac **resource forks** (from the `com.apple.ResourceFork` xattr, both inline and stream-backed) and **type/creator/Finder flags** (from `com.apple.FinderInfo`) are read too, so `rb-cli du` counts both forks and `get-binhex` / MacBinary / AppleDouble export a faithful fork + metadata. **Encryption:** supply the volume password or personal recovery key (`--password` in the CLI); the driver walks the container/volume keybags (AES-XTS), unwraps the KEK via PBKDF2 and the VEK via RFC-3394, and AES-XTS-decrypts the catalog and data (no Apple ID / Secure-Enclave path — decryption is fully offline and cross-machine). Browses the container's first volume (GPT `Apple_APFS` partition or a raw container image). **Snapshots** and any edit / shrink / fsck are out of scope (see `docs/apfs_support_plan.md`). |
| btrfs          | Yes    | No   | Yes (volume resize) | —    | Modern Linux; read-only browse (no file-level edit). |
| JFS (JFS2)     | Yes    | Metadata only | Yes (compaction) | Yes (check + repair) | IBM OS/2 Warp Server, AIX 5+, Linux JFS2. Browse + backup compaction + integrity check, plus permission / ownership editing; creating, deleting and renaming entries is not implemented. fsck repair reconnects orphaned (allocated-but-unreachable) inodes into `/lost+found`, verified against Linux `fsck.jfs`. Legacy AIX JFS1 is detected but not read. |
| ReiserFS (v3)  | Yes    | No   | Yes (compaction) | —    | Linux, late-1990s to mid-2000s. v3.5 / v3.6 read-only browse + backup compaction. Reiser4 is detected but not supported. |
| Minix (V1/V2/V3) | Yes  | Yes  | —               | Yes (check + repair) | Minix, and Linux's original filesystem (pre-ext). Browse + edit (create / delete / rename / **symlink**) of all three on-disk generations: V1 (magic 0x137F/0x138F, 14/30-char names), V2 (0x2468/0x2478), V3 (0x4D5A, 60-char names). Symlink targets are bounded by one block, as `minix_symlink` bounds them. Create blank volumes with `rb-cli new floppy minix` (V1), `volume minix2`, or `volume minix3` — geometry matches `mkfs.minix`. fsck reconciles the inode + zone bitmaps and link counts against the directory-tree walk and adopts orphaned inodes into `/lost+found`. Auto-detected as a raw floppy / hard-disk superfloppy or MBR type 0x81. Every write is validated against Linux `fsck.minix`. |
| UFS / FFS (UFS1 / UFS2) | Yes | Yes | Grow and shrink (UFS1); compaction | Yes (check + repair) | BSD Fast File System — 4.2/4.4BSD, FreeBSD, SunOS / Solaris, NeXTSTEP, MIPS RISC/os. Read + edit (create / delete / rename / **symlink**, fixture-validated), backup compaction, and fsck with replica-superblock / bitmap / orphan repair. Both byte orders, HP-UX HFS (HP's `0x095014` / `0x195612` magic: read + edit, with uid / gid in HP's 16-bit inode slots, slow symlinks only, and directories whose size stops short of their chunk; edits pass HP-UX 11.11's own `fsck -F hfs` and mount there), and both generations of `struct cg` and `struct direct`: 4.4BSD's `d_type` byte plus the 16-bit `d_namlen` that Solaris, SunOS and NeXTSTEP still use (chosen by `fs_maxsymlinklen <= 0`, the kernel's own test), and the 4.3BSD cylinder-group header whose magic sits at byte 980 with the bitmaps at compile-time offsets rather than the ones a 4.4BSD header stores. Fast symlinks are recognised by `di_blocks == 0` rather than by `fs_maxsymlinklen`, which a 4.3BSD superblock never set. Symlinks are written in whichever form the target's length calls for — inline in the dinode when it fits (60 bytes on UFS1, 120 on UFS2), in data blocks when it doesn't. File creation builds the single- and double-indirect levels as needed (triple indirection, which starts around 32 GiB at 8 KiB blocks, is refused). `rb-cli new volume ufs` formats a blank **UFS1** volume in either byte order, following `newfs(8)`'s own `initcg` sequence: 8 KiB blocks over 1 KiB fragments (`--block-size` moves both), one inode per 4 fragments (`--bytes-per-inode`), and the largest cylinder group whose header, bitmaps and cluster maps still fit in one block. **Both `struct cg` generations are written**: `new volume ufs-43bsd` produces the pre-4.4BSD (NeXTSTEP / OPENSTEP) shape — 4.3BSD `struct cg`, 16-bit `d_namlen` directory entries with no `d_type`, device blocks the size of a fragment, cylinder groups staggered across tracks by `fs_cgoffset`, and live `fs_postbl` / `fs_rotbl` / `cg_btot` / `cg_b` rotational tables. That is what a `new hd next` partition needs: a 4.4BSD volume parses there but puts `d_type` where a NeXTSTEP kernel reads the high byte of a name length, so its root directory comes back claiming a 1025-character name. Every field of the 4.3BSD form is pinned against the NeXTSTEP 3.3 reference disks — for a same-sized volume our superblock matches all 45 checked fields plus `fs_postbl` and `fs_rotbl` byte for byte — and the result is **validated against a real NeXTSTEP 3.3** under the Previous emulator, which parses our disk label and boots from a volume our writer has modified. `new volume ufs-solaris` writes the third shape, Solaris / SunOS 5's: the dynamic `struct cg` with real 16 x 63 drive geometry, cylinder groups staggered across tracks, live rotational tables at the Tahoe dynamic offsets, 16-bit `d_namlen` entries and Sun's `fs_state` stamp, which is what a `new hd sun` slice needs (Solaris's `fsck` rejects a 4.4BSD volume outright on its zero `fs_ntrak`). It is **validated against Solaris 9's own `fsck -F ufs`** under QEMU, before and after edits, and so are rb-cli's edits of a slice Solaris itself `newfs`ed. Directory chunking follows the volume's own `DEV_BSIZE` (`fs_fsize >> fs_fsbtodb`) — 512 on BSD but **1024 on NeXTSTEP**, including a NeXT CD whose device block is 2048 (NeXT's `DIRBLKSIZ` is a compile-time 1024) — and the allocator gives a short last block only the fragments it needs, keeps whole blocks block-aligned and fragment runs inside one block, moves a directory's tail to a larger run when it outgrows it (`realloccg`), refreshes `cg_frsum`, the 4.3BSD `cg_btot` / `cg_b` tables and the 4.4BSD cluster maps on every change, restamps FreeBSD's CRC32C check-hashes (superblock, cylinder groups, UFS2 inodes; fsck verifies them too), initialises UFS2 inode blocks past `cg_initediblk`, sets `di_dirdepth` on new UFS2 directories (edits of FreeBSD 15.1 volumes pass its `fsck_ffs`), and keeps FFS's block-versus-fragment accounting (`cs_nbfree` for wholly free blocks, `cs_nffree` only for loose fragments), propagating every change to the cylinder-summary area at `fs_csaddr` and to `fs_cstotal`, which is what a real `fsck` cross-checks. **Grow** (4.3BSD static groups as SunOS 4.0 and NeXTSTEP write them, Tahoe dynamic groups as SunOS 4.1 and Solaris do, 4.4BSD, and FreeBSD's UFS2 with its check-hashes; either byte order) works like BSD `growfs`: the last group is extended, new groups are appended, the cylinder summary grows or moves into the first new group, and every superblock copy gets the new size; nothing in the volume moves, so hard links and device nodes are kept. Sun, BSD (including NetBSD/sparc's inside a Sun label), NeXT and Solaris x86 labels grow with it, and a swap slice after the volume moves in the label without copying. **Shrink** (UFS1, every flavour above) moves the blocks and inodes past the new end into the groups kept and rewrites the directory entries of the inodes that moved, like NetBSD's `resize_ffs` (see `docs/ufs_shrink.md`); UFS2, journals and a Solaris UFS log are refused. A swap slice that still has the superblock of an old file system (a SunOS install miniroot) checks as one finding, not thousands. |
| VxFS (Veritas, HP-UX "JFS") | Yes | Yes (layout 4) | Grow + shrink (layouts 3 and 4, inside HP-UX LVM) | No | Disk layouts 2-4 in either byte order (HP-UX keeps the superblock big-endian at 8 KiB; Linux/Solaris little-endian at 1 KiB). Walks the object location table to the fileset headers and inode lists; direct, immediate and typed (including indirect) extents; hashed directory blocks; symlinks. Files stream to disk on extract. Layout 4 edits: create, delete and rename files and directories, chmod / chown (immediate and hashed directories, inode-list growth, buddy extent map); checked with HP-UX 11.11's `fsck -F vxfs -o full` on 1 KiB and 8 KiB volumes. Files needing indirect or typed extents, layouts 5+ and fsck are not implemented (`docs/stubs.md`). Checked against the root filesystem of an HP-UX 11.11 install. A layout-4 volume shrinks when its HP-UX volume group does: extents past the new end move into free runs below it, the maps, allocation-unit states, superblock (and its backup copies) and device record follow, and HP-UX 11.11's `fsck -F vxfs -o full` passes. |
| AIX JFS (JFS1) | Yes | No | Grow + trim (inside AIX LVM) | No | The original AIX journaled filesystem (AIX 3.x-5.x), not the Linux JFS2 above: fsv3 and fsv3p, 512-4096-byte fragments, direct / single / double indirect page maps, inline symlinks. Read-only, with no fsck; compressed volumes are refused (`docs/stubs.md`). A volume shrinks by trimming the empty allocation groups off its end when its AIX volume group shrinks. The format is from IBM's `filsys.h` / `inode.h` and was worked out from an AIX 4.3.3 rootvg. |
| HP LIF | Yes | Yes | No | No | The HP 9000 boot volume at the start of HP-UX and NetBSD/hp300 / hppa disks (`ISL`, `HPUX`, `AUTO`, `SYS_UBOOT`, ...), listed as the disk's *LIF boot area* row. Add, replace, delete and rename files and set the volume label. New files go on 2 KiB boundaries between the existing files and the volume end, never below them, so the HP-UX LVM records and a BSD label are left alone; the volume grows only within its row. A replaced file keeps its LIF type and implementation word (NetBSD's load address), and the PA-RISC IPL pointer follows `ISL` when it moves. Verified on HP-UX 11.11 under QEMU: an edited disk with a relocated `ISL` boots, and `lifls` / `lifcp` read every entry. |
| ProDOS         | Yes    | Yes  | Yes             | Yes  | Apple II / IIgs (`.po` / `.hdv` / `.2mg`, 8 KiB–32 MiB). Create blank volumes with `rb-cli new volume prodos` (boot + 4-block volume directory + bitmap). fsck reconciles the volume bitmap against the directory-tree + file-index walk (seedling / sapling / tree files + subdirectories, the CBM VALIDATE model): reclaims leaked blocks and flags blocks in use but marked free; repair rebuilds the bitmap, withheld on cross-links / past-end blocks / directory-chain cycles. |
| Apple DOS 3.3  | Yes    | Yes  | —               | Yes  | Apple II. 140 KB 5.25" disks (`.dsk` / `.do` / `.po`, sector-order auto-detected). Gated to the exact 140 KB geometry. Create blank (non-bootable) data disks with `rb-cli new floppy apple-dos`. fsck reconciles the VTOC free map (bit-set-is-free) against the catalog + file T/S-list chains (the CBM VALIDATE model): reclaims leaked sectors, flags sectors in use but marked free, surfaces cross-links / broken chains read-only; the DOS-image region on tracks 0-2 is reported as a benign warning, never reclaimed. |
| UCSD p-System  | Yes    | Yes  | —               | Yes (check + repair) | UCSD Pascal (Apple II/III, PC, and many late-1970s/80s machines). A flat single directory of up to 77 **contiguous** files (no subdirectories, no allocation bitmap). Browse + edit (create / delete / rename — contiguous first-fit allocation; a create that won't fit any single free run is refused rather than fragmenting). Create blank volumes with `rb-cli new floppy ucsd` (alias `pascal`). fsck validates the directory self-consistency (volume label, in-bounds non-overlapping runs, file count); repair re-sorts entries, corrects the count, and drops invalid entries, while overlaps / past-end runs are surfaced read-only. Auto-detected via the block-2 volume label, with byte order recovered from the label's `DLASTBLK`. Every write is validated against an independent clean-room oracle (`scripts/ucsd-oracle.py`). |
| QNX 2 | Yes | Yes | — | Yes | QNX 2.x volumes: the Unisys ICON's System Software and QDOS floppies (800 KiB; the ICON "QDOS" is QNX, not Sinclair QL QDOS) and LEXICON fileserver hard disks (10 MB and 64 MB: the ICON header at +0x10 marks partition types 07 / 08 / 09 as QNX 2 partitions 1-3, whose starts are stored 1-based on release 4.10 disks and 0-based on release 5.00 disks; each release reads only its own, and Rusty Backup reads both, deciding per disk from where its QNX 2 roots sit). Inspect's *Convert ICON Disk...* (and the TUI's `n`, and `rb-cli icon-starts IN OUT`) writes a copy for the other release, leaving the original alone. **Create**: `rb-cli new volume qnx2` / `new floppy qnx2` write an empty volume exactly as QNX's `dinit` does (a 640K diskette matches byte for byte), and `rb-cli new hd icon` / `new hd icon2 --size N` blank ICON1 (LEXICON MFM; `--release 4.10` or 5.00) and ICON2 (SCSI, release 5.00) hard disks laid out as the real drives are, with empty QNX 2 partitions; `--loader-from IMG` copies the boot loader from a disk of the same release, since a blank one has none. Browse with owner `group.member`, the ICON attribute letters (`rwaem` / `rcbm`) mapped onto Unix modes, and dates (checked against QNX's own `files`). Edit: create files (split into 128-block extents as QNX does), mkdir, rename, delete (as `frel`), chmod, chown; directories grow past their first block like QNX's. Every operation was checked with the real QNX 4.10.01 `chkfsys` in the icon-emu emulator on floppies, the 10 MB disk and both partitions of a 64 MB disk, and files RB wrote were copied by QNX and came back byte-identical. **Dates** are the ICON's local wall clock with no time zone, so Rusty Backup reads and writes them in the host's local time (like classic HFS): a file the ICON dated 23:41 extracts as 23:41 on your machine. QNX 2 stores only the years 1980-1995: a date outside that range (including "now") is written as the same month, day and time of day in 1994, and 29 February in 1992, the rule the `qnx2fs` crate and icon-emu share; every write that moves a date says how many entries it moved. Dates already in range, `tar` / `untar` round trips and `cp` between QNX 2 images keep dates exactly, folders included. `cp` and Commander between QNX 2 images also copy the ICON attribute letters (execute included) and `group.member` owners exactly (Commander's "Keep original dates" decides only the dates); from other filesystems the Unix mode and owner are mapped onto them. Because the year is lost, check the date an ICON shows on its login screen at start-up: everything it writes gets that date. `rb-cli ls -t` shows the dates. Deleted entries list on request (`ls --deleted` / `get --deleted`, GUI "Show deleted"); RS (0x1E) line ends convert to LF on request in files that look like text (`get --rs-to-lf`, GUI "Text: RS to LF"; files over 16 MiB stream out unchanged). fsck checks extent chains, back links, cross-links and entry block counts, compares the bitmap with the blocks files hold, and reports orphaned blocks. A QDOS DOS disk stored inside QNX (`/dos/work.ph`) opens as FAT. Images from an MFM reader that pads every cylinder to 8 heads (a 6-head Seagate ST-251 stored as 820 x 8 x 17) are read and written with the drive's own geometry, and bad-block-table entries are remapped; checked on a real LEXICON ST-251, where QNX in icon-emu accepted RB's writes to the padded image. A never-formatted partition is reported as such. Files written with the ICON clock unset (QNX shows `0-----80`) date as 1 January 1980. 640 KiB disks wait for samples (`docs/PLAN-qnx.md`). The QNX 2 code lives in the MIT-licensed [`qnx2fs`](https://crates.io/crates/qnx2fs) crate, shared with the icon-emu emulator. |
| QNX 4 | Yes | No | — | No | QNX 4.x and QNX Neutrino 6.0-6.3 (`fs-qnx4`): root at block 1, inodes in place or via link entries (48-character names), extent blocks; MBR types 0x4D-0x4F. Read-only, built from the on-disk structures in Linux's `qnx4_fs.h`; checked on the real `qnxfs1g.img` from the Linux qnx4fs driver's site, whose boot block carries a FAT-like BPB (it is probed before FAT) and whose root holds busy and unused entries that are hidden as Linux does (`docs/PLAN-qnx.md`). |
| QNX 6 Power-Safe | Yes | No | — | No | QNX Neutrino 6.4+ (`fs-qnx6`), either byte order: both superblocks' CRC and serial, pointer trees of any depth, long names; MBR types 0xB1-0xB4. Read-only, built from Linux's `qnx6_fs.h` and unit-tested on synthetic volumes; **not yet checked against real QNX 6 media**. |
| Apple Lisa File System | Yes | 0x0f / 0x11 | — | — | Apple Lisa (Office System 1.0 / 2.0 / 3.x, Workshop), browse + extract, on floppies and **ProFile** hard disks. Opened from tag-bearing DiskCopy 4.2 (`.dc42` / `.image`, 12-byte floppy or 20-byte ProFile tags, as LisaEm writes them), DART, and raw ProFile dumps (`.image`: 532-byte blocks, tag-first as from Cameo/Aphid or the Selector, or data-first as from BLU). Files are reconstructed from the sector tags (file ID + file-relative block), independent of the three catalog formats; names and dates come from each file's header block, so B-tree volumes (`0x11`, Office System 3.x) list real names, and `/` in a name (`tmp/x.text`) shows as a folder. Deleted files (no name, blocks free in the allocation bitmap) are hidden, or listed as `file-XXXX [deleted]` with show-deleted. Sizes are block-granular. Raw ProFile images of other systems open too, their volume found inside the data (and edit through it, every tag left as it was): **Xenix** and **UniPlus** (System V / Xenix filesystems, drive order), **MacWorks** XL / Plus (MFS / HFS, behind the Lisa 5:1 interleave), and **GEMDOS** (FAT12 whose missing boot sector is synthesized). Boot-only disks (BLU, the Selector) open as a carve view. Backups copy the `.image` whole, tags included. Mirrors Ray Arachelian's `lisafsh-tool`. When the volume's MDDF, s-list and catalog parse, files list with exact sizes and B-tree folders show as folders. **Writable** on 0x0f (flat) and 0x11 (B-tree) volumes, written the way Lisa OS writes (layouts from Apple's released Lisa OS source; no code taken): create / delete / rename files, and folders on 0x11. Checked on the MiSTer Apple-Lisa core with Office System 3.0 + Workshop 3.0: Lisa mounts the edited ProFile, the Workshop lists and finds the new files and folder, and deletes and renames them itself without complaint. 0x0e (Lisa OS 1.0) stays read-only. |
| CBM DOS (1541 / 1571 / 1581 / 8050 / 8250) | Yes | Yes | — (floppy, fixed geometry) | Yes | Commodore C64 / C128 / C16 / VIC-20 / PET. PETSCII names, bit-set-is-free BAM, linked-sector files. `.d64` / `.d71` / `.d81` / `.d80` / `.d82`; `.g64` GCR decoded to sectors. fsck = CBM DOS VALIDATE (BAM reconciliation: leaked / used-but-free blocks, free-count fixes), rewrite cross-validated byte-for-byte against `c1541 validate`. |
| Atari DOS 2 (2.0S / 2.5) | Yes | Yes | — (floppy, fixed geometry) | Yes | Atari 8-bit (Atari800 core). VTOC@360 (bit-set-is-free), 64-file directory, linked-sector files. Single + enhanced density `.atr` / `.xfd`. Create blank single-density disks with `rb-cli new floppy atari`. fsck reconciles the VTOC bitmap + free-sector count against the directory's linked-sector chains (the CBM VALIDATE model): reclaims leaked sectors, flags sectors in use but marked free, surfaces cross-links / broken chains read-only; repair rewrites the bitmap + count (single density — the DOS 2.5 VTOC2 upper region is left unchecked). |
| RS-DOS (CoCo Disk BASIC) | Yes | Yes | — (floppy, fixed geometry) | Yes | Tandy Color Computer (CoCo2 / CoCo3 cores). Granule allocation table on track 17, 72-file directory, granule-chain files. Raw 35- / 40-track `.dsk` / `.jvc`. Read/extract + add/delete bidirectionally cross-validated against an independent clean-room reader/writer derived from the toolshed `libdecb` semantics. fsck reconciles the granule table against the directory file chains (the CBM VALIDATE model): reclaims leaked granules into the free list, surfaces cross-linked granules and broken chains read-only. |
| OS-9 / NitrOS-9 RBF | Yes | Yes | Grow / shrink (in place) | Yes | Tandy Color Computer (CoCo2 / CoCo3 cores) and Dragon. Hierarchical Unix-like FS: LSN-0 identification sector, per-file/dir 256-byte file descriptors, segment-list extents, allocation bitmap (set-bit = allocated). Raw `.dsk` / `.vdk`. Read/extract + add/delete (incl. subdirectories) cross-validated byte-exact against an independent clean-room RBF reader on real NitrOS-9 toolshed disks. Create blank 35-track floppies with `rb-cli new floppy os9`. fsck walks the directory tree from the root FD (FDs + segment-list runs, recursing into subdirectories) and reconciles it against the cluster bitmap: a referenced cluster marked free is a repairable error; allocated-but-unreferenced clusters (the boot area or a reserved track — a real NitrOS-9 disk reserves its last track) are surfaced as a benign warning, never freed; cross-links / past-end segments are read-only. A hard-disk volume grows and shrinks in place: `DD.TOT` and the bitmap follow the size, and a grow that needs more bitmap sectors first moves the files and descriptors in their way (the root included). The cluster size stays, so a volume reaches 524,280 clusters. |
| DragonDOS | Yes | Yes | — (floppy, fixed geometry) | Yes | Dragon Data Dragon 32/64 (and CoCo running DragonDOS), MiSTer Dragon core. Directory track 20 (backup on 16), one's-complement geometry signature, sector bitmap (set-bit = free), 25-byte directory entries with header + continuation extent blocks. Raw single- / double-sided 40-track `.dsk`. Read/extract + add/delete cross-validated byte-exact against an independent clean-room reader/writer and against real third-party DragonDOS disks (empty + a populated 9-file disk). fsck reconciles the sector bitmap against the directory extent chains (the CBM VALIDATE model — leaked / used-but-free sectors), rewriting both the main and backup directory-track copies. |
| Acorn DFS | Yes | Yes | — (floppy, fixed geometry) | Yes | BBC Micro / BBC Master / Acorn Electron (MiSTer BBCMicro / AcornElectron cores). Flat-catalogue FS in sectors 0–1: 12-char disc title, up to 31 contiguous files in descending start-sector order, single-character directory namespaces, 18-bit load/exec/length. Single-sided `.ssd` (40-/80-track) opens as one volume; double-sided `.dsd` de-interleaves its two track-interleaved sides into two Acorn DFS partitions (`IMG@1` / `IMG@2`), edits re-interleaving on save. Read/extract + add/delete bidirectionally cross-validated byte-exact against an independent clean-room DFS reader/writer (locked files, non-`$` directories, real load/exec addresses all round-trip). fsck verifies the contiguous-file catalogue is self-consistent — flags overlapping and out-of-bounds files read-only, and reorders a scrambled catalogue back into canonical descending start-sector order as the one safe repair. |
| Acorn ADFS / FileCore | Yes | Yes | — (fixed floppy geometry) | Yes (new-map) | Acorn Archimedes, BBC Master, RISC OS. Read + browse + edit (create / delete / rename) on **both** the **new-map** layouts (E / F / HD) and the **old-map D-format** — the latter validated against real Repton 3 / Lemmings floppies, with writes leaving the old-map checksums valid so RISC OS still mounts the disc. `.adf` floppy and bare / Arculator-wrapped `.hdf` HDD. Create blank E-format floppies with `rb-cli new floppy adfs` (800 KB, single-zone new-map FSM + empty Hugo root). fsck (new-map) verifies the FSM zone checksums + cross-check and reconciles the allocated fragments against the directory-tree walk (dangling references, leaked fragments); repair re-stamps the zone checksums (a full FileCore map rebuild — RISC OS `*CheckMap` — is left for leaked-fragment reclamation). |
| TI-99 | Yes | Yes | — (floppy, fixed geometry) | Yes (check + repair) | TI-99/4A (MiSTer TI-99_4A core). A proper little filesystem (unlike the contiguous CoCo/ZX floppies): a Volume Information Block with an allocation bitmap (bit set = used), a sorted File Descriptor Index of File Descriptor Records, and **extent-based** files (a packed 3-byte-per-cluster chain). All fields big-endian (TMS9900). Flat V9T9 `.dsk` (SSSD 90K / DSSD / SSDD 180K / DSDD 360K); geometry read from the VIB. Browse + edit (create / delete / rename): create allocates from the bitmap, writes an FDR + cluster chain, and inserts a sorted FDIR pointer; delete frees the bitmap bits (files are stored as PROGRAM files). Create blank volumes with `rb-cli new floppy ti99` (alias `ti99_4a`); the geometry follows `--size` (smallest of 90 KB SSSD / 180 KB DSSD / 360 KB DSDD that covers it, DSDD default). fsck reconciles the VIB bitmap against the directory walk (FDIR -> FDR -> cluster chain): structural checks (in-range FDR/data sectors, chain-length agreement, FDIR sort order, cross-linked sectors) then the bitmap comparison; repair rebuilds the bitmap and is withheld on structural damage. Content-detected via the "DSK" volume marker. Every write is cross-validated against both MAME's `imgtool` reader and an independent clean-room oracle (`scripts/ti99-oracle.py`). |
| TR-DOS | Yes | Yes | — (floppy, fixed geometry) | Yes (check + repair) | ZX Spectrum Beta Disk (MiSTer ZX-Spectrum core). A flat single directory of up to 128 **contiguous** files (no subdirectories, no allocation bitmap); files pack from the first data sector and a first-free high-water mark advances on save, never retreating on erase (space is reclaimed only by TR-DOS's MOVE). Raw `.trd` — geometry (80-/40-track, single-/double-sided) comes from the disk-info sector's type byte; addressing is a flat logical-track sector array. Browse + edit (create / delete / rename): create appends at the high-water mark, delete tombstones the entry (name byte 0x01, deleted-count bumped, sectors kept — authentic TR-DOS). A file addresses its type via a `NAME.T` suffix (e.g. `LOADER.B`, `SCREEN.C`). Create blank volumes with `rb-cli new floppy trdos` (alias `beta`); the geometry follows `--size` (smallest of 160 KB / 320 KB / 640 KB that covers it, 640 KB default). fsck verifies the disk-info signature and the contiguous catalogue packing, then reconciles the disk-info counters (file / deleted counts, first-free pointer, free-sector count) against a catalogue walk; repair recomputes those counters, and is withheld when the packing itself is damaged (non-contiguous / past-end entries are surfaced read-only). Auto-detected via the disk-info sector's id byte (0x10). Every write is cross-validated against an independent clean-room oracle (`scripts/trdos-oracle.py`). |
| Oric Jasmin | Yes | Yes | — (floppy, fixed geometry) | Yes (check) | Oric-1 / Atmos / Telestrat (MiSTer Oric core), the Jasmin floppy controller's filesystem. Flat 256-byte-sector `.dsk` (single-sided 178 KB / 697 blocks, or double-sided 356 KB). A free map (3 bytes per 17-sector track, set-bit-is-free) at block 340, a chained directory of 18-byte entries from block 341, and sector-list "inode" files (an inode block lists its data sectors, chaining to more inode blocks past 125 sectors). Browse + edit (create / delete files) + create blank volumes with `rb-cli new floppy oric` (alias `jasmin`). fsck walks the directory chain + each file's inode/data sectors, detects cross-links, and reconciles the free map. Modeled on MAME's `fs_oric_jasmin` and cross-validated against `floptool` (byte-identical formatter; `floptool flopdir` independently confirms every file's name + length). Sedoric — the more common Oric DOS — is a separate future target. |
| Oric Sedoric | Yes | — | — | — | The Oric's main DOS, from flat images or `MFM_DISK` `.dsk`. Merged files come out joined; sequential and direct files in whole sectors. Checked on synthetic disks only. |
| TRSDOS / LDOS / NEWDOS/80 | Yes | — | — | — | TRS-80 Model I / III / 4: TRSDOS 2.x and 6, LDOS 5, LS-DOS 6, NEWDOS/80 v2, single and double density. File dates on LDOS and later. Model III TRSDOS 1.3 is a different format and isn't read. Checked on synthetic disks only. |
| SAMDOS / MasterDOS | Yes | — | — | — | SAM Coupe, with MasterDOS subdirectories, and ZX Spectrum +D / DISCiPLE disks. The 9-byte file header is left off. Checked on synthetic disks only. |
| N88-BASIC | Yes | — | — | — | NEC PC-8801 / PC-9801 BASIC disks, 2D, 2DD and 2HD, usually `.d88`. The disk stores no exact lengths, so files are whole sectors. Checked on synthetic disks only. |
| Coleco Adam EOS | Yes | — | — | — | Disks (`.dsk`) and digital data packs (`.ddp`). Checked on synthetic disks only. |
| ZX Microdrive / Opus Discovery | Yes | — | — | — | Sinclair Interface 1 cartridges (`.mdr`, not the QL's `.mdv`) and Opus Discovery disks (`.opd` / `.opu`). Checked on synthetic disks only. |
| TR-DOS SCL | Yes | — | — | — | `.scl` archives of TR-DOS files. Checked on synthetic disks only. |
| Thomson DOS | Yes | — | — | — | Thomson TO / MO disks (`.fd`), 128- and 256-byte sectors. Each side of a two-sided image is a folder. Checked against disks MAME's `imgtool` wrote. |
| BK MicroDOS | Yes | — | — | — | Elektronika BK-0010 / BK-0011M MicroDOS, MKDOS and NORD, with folders and Cyrillic names. Checked on synthetic disks only. |
| Sharp MZ | Yes | — | — | — | Disk BASIC on the MZ-80B, 700, 800 and 2000. Checked on synthetic disks only. |
| VTech VZ-DOS | Yes | — | — | — | Laser 200 / 310 and VZ-200 / VZ-300 raw-track disks (`.dsk` / `.dvz`). Checked against disks MAME wrote. |
| Intel ISIS-II | Yes | — | — | — | MDS / Intellec 8-inch disks, single and double density. Checked against disks MAME's `floptool` wrote. |
| SpartaDOS, MyDOS | Yes | — | — | — | Atari 8-bit, with subdirectories, 128, 256 and 512-byte sectors and disks up to 16 MB; also plain double-density DOS 2 disks. Checked on synthetic disks only. |
| Human68k (FAT12 / FAT16) | Yes | Yes | Yes (HDD in-place grow + shrink, plus defragmenting repack) | Yes | Sharp X68000. SASI/SCSI hard disks use a Sharp/KG big-endian BPB + big-endian FAT; floppies use standard little-endian FAT. Shift-JIS 18.3 filenames. Shrink stays above the FAT16 floor. `rb-cli repack` / the Inspect-tab "Defragment…" button repack the volume contiguously, reclaiming holes left by deleted files. fsck reconciles the FAT against the directory tree (the CBM VALIDATE model): reclaims lost clusters, resyncs the backup FAT copy from the primary, and surfaces cross-linked clusters and broken chains read-only. |
| CP/M (2.2 / 3 / Plus) | Yes | Yes | — | Yes | Amstrad CPC / PCW, Tatung Einstein, Spectravideo SV-328, MITS Altair, Grant Searle MultiComp, ZX Spectrum +3, Kaypro, Osborne, Epson QX-10, DEC RX50, CP/M-86, North Star, Zenith Z-100, Morrow, Ampro, Microbee and more. The double-sided CP/M-86 formats (`cpm86_320k`, `cpm86_720k`, `cpm86_1440k`) are read-only: sources disagree on their layout and no real disk has settled it. 44 built-in disk-parameter blocks (DPBs, listed by `rb-cli new floppy --help`); CP/M has no on-disk signature, so the format is chosen explicitly (`--fs-type cpm:<preset>`, or `rb-cli new floppy cpm --cpm-preset <name>` to format a blank disk). fsck is a directory self-consistency check (CP/M keeps no on-disk free map): it flags cross-linked blocks, out-of-range block pointers, and invalid directory entries (CP/M 3 disk-label / timestamp entries are recognized as valid); repair reclaims invalid entries — cross-links have no redundant metadata to recover from, so they are surfaced read-only. |
| QDOS (QXL.WIN) | Yes | Yes | Yes (in-place resize) | — | Sinclair QL hard-disk container. Read + write + resize; the per-file 64-byte QDOS header is preserved. Microdrive `.mdv` is detect-only. |
| AFFS (OFS / FFS)  | Yes | Yes | Yes (in-place) | Yes (Amiga Disk Validator) | Amiga `DOS\0`..`DOS\7`. Volumes we write mount **Read/Write under a real Kickstart 3.1** (FS-UAE, `oracles/fsuae/affs_mount.py`) and are accepted by amitools' `xdftool`. In-place resize relocates root + bitmap pages and writes `bm_ext` chains, so it has no size limit of its own; it refuses only when the new root block is in use. |
| PFS3 / PDS3 / muFS | Yes | Yes | Yes (in-place + defragmenting clone) | Yes (validate + repair) | Amiga PFS3 family. Create blank volumes with `rb-cli new volume pfs3`; a bare (RDB-less) PFS3 image is detected at sector 0 by its boot magic and routed to the driver by DosType. Shrink refuses to truncate live data; clone path packs the volume for genuinely smaller targets. A grow past what the bitmap blocks cover takes new BM (and MI) blocks from the free reserved blocks. fsck walks the directory tree + anode chains and reconciles both the data and reserved allocation bitmaps (plus the free-block counters) against the walk, rebuilding them when the structure is intact — the classic "validation needed" after an unclean unmount. PFS3 has no block checksums, so structural damage is surfaced read-only rather than silently rewritten. |
| SFS (Smart File System) | Yes | Yes (single-leaf btree) | Yes (in-place trim/grow) | Yes (validate + repair) | Amiga `SFS\0` / `SFS\2`. Create blank volumes with `rb-cli new volume sfs`. fsck validates every metadata-block checksum, walks the AdminSpaceContainer chain + object tree, and reconciles the single block bitmap against the walk, rebuilding it when the structure is intact. Repair touches only bitmap blocks, so it is safe regardless of btree depth. |
| SGI EFS        | Yes    | Yes  | Yes (in-place grow + conservative + aggressive shrink) | Yes (check + repair: replica copy, bitmap fixup, lost+found) | IRIX < 6.0. Volumes we write pass **IRIX 6.5's own `fsck`** on all five phases, and IRIX mounts them and writes into them (R-039). Symbolic links are read **and written**, so `untar` restores an archive's links instead of dropping them. Aggressive shrink renumbers inodes into low CGs. Resizes move in whole cylinder groups (`fs_size == firstcg + ncg * cgfsize`, as `mkfs_efs` lays it out), so a target size rounds down to a group boundary. Files are read **and written** through indirect extents, up to EFS's 2 GiB per-file limit. |
| SGI EFS v1     | Yes    | Yes  | Yes (in-place grow + conservative shrink) | Yes (check + repair) | The **original** Extent File System, on IRIS 2000 / 3000 series disks (1986-1988) — the ancestor of IRIX EFS above, not a dialect of it. Different magic (`0x041755` vs `0x072959`), a shorter superblock packed for the 68020's 2-byte alignment, and System V directories (a 16-bit inode plus a 14-byte name) instead of EFS's `0xBEEF` slotted directory blocks; only the inode and extent layout is shared. Reads regular files, directories, symlinks, device nodes, sparse holes, and indirect extents. **Auto-detects byte-swapped images**, which is how disks off period SGI controllers dump; `inspect` and `ls` report which orientation an image is in, and `rb-cli swab16` converts between them. Arrives through the SGI disk label (`SGI-DkLabel`) or by probing a bare partition image. **Writable**: create / delete / rename files and directories, symlinks, permissions and ownership, with indirect extents for large files. Grows and shrinks in place (whole cylinder groups; a shrink that would cut live data is refused), and `rb-cli fsck` checks and repairs — bitmap rebuild, counter and checksum drift, and orphan adoption into `lost+found`, with repair refusing to touch a structurally damaged volume. Writes are byte-order symmetric, so a byte-swapped volume stays internally consistent. Create blank volumes with `rb-cli new volume efs-v1` (written in native order). Verified file-for-file against a real IRIS 3130 `Priam V170` disk — 2,982 entries, every SHA-256 matching an independent decoder, and writing into that disk leaves every pre-existing file byte-identical with a valid superblock checksum — and **validated by IRIX 3.7 itself**: `scripts/sgi-efs-v1-oracle.sh prove` has rb-cli rewrite-and-grow `/etc/rc.s0`, create a file, create a directory and allocate a 256 KiB file, then boots that disk under the Motion IRIS 3130 emulator, where `init` runs the rewritten script, `cat` reads the new file and directory, System V `sum` agrees to the byte, and `/etc/mount` mounts the second EFS v1 filesystem off `md0c`. The layout is taken from SGI's own `<sys/efs_sb.h>` / `<sys/efs_ino.h>` / `<sys/dir.h>`, recovered from that disk. See [`docs/SGI_EFS_v1.md`](docs/SGI_EFS_v1.md). |
| SGI XFS (v4 / v5) | Yes | Yes (v4 + v5; directories grow through leaf and node form) | Grow only — disk-layout "Add free space" + in-OS `xfs_growfs`. **Known limitation: no backup compaction or in-place shrink** (XFS backups are written full-size); clone-into-fresh shrink is planned (see [`docs/OPEN-WORK.md`](docs/OPEN-WORK.md) §2.2) | Yes (R1-R8 repair pipeline; v4 oracle-validated; a dirty log is replayed first, matching the kernel's recovery) | IRIX 6.x and Linux. `xfs_repair`-clean writes. Create blank volumes with `rb-cli new volume xfs` — a v5/CRC filesystem (4 KiB blocks, 512-byte inodes, internal log, `ftype` on and the optional btrees off), minimum 32 MiB. Validated against xfsprogs 6.6 `xfs_repair -n` from 32 MiB to 16 GiB (`scripts/xfs-oracle.sh sweep`), which reaches well below the 300 MB floor `mkfs.xfs` itself imposes. |
| Alto BFS / TFS | Yes | Yes | Yes (resize) | Yes | Xerox Alto Basic File System on Diablo 31/44 packs **and the same file system on Trident T-80/T-300 (TFS)** — one codec parameterized by page size (512 vs 2048 B), label shape (8- vs 10-word), and disk-address width (1- vs 2-word). Flat SysDir namespace, leader pages, page-chain files, and **out-of-band sector labels** (the file structure lives in the labels, not the data area). Browse + extract + add/delete + resize; opened from `.pdi` / `.bfs` / `.copydisk` / `.altodisk` / Salto `.dsk` / Trident pack images (edits save as PDI). Diablo validated against every CopyDisk pack in the CHM Xerox PARC archive + the Salto/dorado disks; Trident validated against ContrAlto2's real Spruce print-server T-300 pack (plus synthetic round-trip for the write path). fsck reconciles the DiskDescriptor free-page bitmap + count against the file page-chains (VALIDATE model), flagging overlaps / broken chains read-only and rebuilding the bitmap as the repair; `rb-cli fsck --repair` writes the fix back as a PDI (in place for a `.pdi` input). |
| Pilot / Cedar | Yes | No (read-only in GUI) | — | — | Xerox D-machine Pilot/Cedar nucleus filesystem (Dolphin/Dorado/Dandelion), structurally unrelated to BFS: physical/logical volume roots (seals `121212`₈ / `131313`₈), a subvolume table, the VAM free bitmap, and extent-based files behind **out-of-band sector labels**. Both file-ID generations (32-bit Cedar nucleus / 80-bit original Pilot) and both label schemes (Cedar-nucleus + classic Pilot 12.3). Browse + extract files in the GUI (enumerated by page-label scan across all subvolumes; the nucleus has no name directory, so real names come from the Cedar **client name directory** — the FS name->FileID B-tree in `rootFile[client]`, decoded when present — then from each file's leader page (XDE volumes name ~90% of files this way, ViewPoint names its boot/system files), and otherwise are synthesized from the file ID); blank-volume creation + add/delete files + **installing a client name directory** (`pilot_probe set-dir`) via `pilot_probe`. Validated against real ViewPoint 2.0 / XDE 5.0 volumes from the Dwarf 6085 emulator (`.zdisk`) as well as round-trip. (ViewPoint *client* files have no on-disk name — no leader name and no Pilot central directory; their names live in the desktop / NS-Filing layer, not on the local disk — so they surface by ID.) See the PARC specs under `docs/`. |
| BFS (BeOS / Haiku) | Yes | Yes | Yes (grow and shrink in place) | Yes (check + repair) | The Be File System, from BeOS DR9 / PR / R3-R5 through Haiku. Create blank volumes with `rb-cli new volume bfs` (`--big-endian` for the BeOS/PPC byte order, `--block-size` for the block size; minimum 72 MiB, because the root directory lives in allocation group 8). 64-bit extent filesystem with B+tree directories and inline `small_data` attributes. **Both byte orders**: BeOS/Intel is little-endian with the superblock at byte 512, BeOS/PPC is big-endian with it at byte 0 (which is also where a bare, partition-less BFS volume keeps it). Opened from MBR type `0xEB`, APM `Be_BFS`, or a bare volume. Edit covers create / delete / mkdir / rename / symlink / chmod / chown, with leaf splits that promote a separator and grow a new B+tree root. **Editing is refused on a volume whose journal is non-empty or whose flags say `DIRT`** — we do not maintain the log, and BeOS would replay it over our changes; unmount cleanly or run `chkbfs` first. Index directories and out-of-line attributes are read through as ordinary files, not surfaced as attributes. fsck reconciles every block the tree owns — including per-file attribute directories, which hang off the inode rather than off a path — against the allocation bitmap, and repairs the two things the volume proves: leaked bitmap bits and a wrong `used_blocks`. Structural findings are reported and left alone; BeOS ships `chkbfs`. Validated clean against the BeOS R5 (13,301 files) and both BeOS/PPC volumes, one of which had 3 genuinely leaked blocks. **Resize** grows the bitmap into the head of the journal, whose end (and every inode past it) stays put, so no file moves: a stock 1 KiB-block volume reaches 4,352 MiB with 1,536 journal blocks left (BeOS R5 hangs at boot once its journal is down to about 1,040 blocks), and shrinks to its last used block; a volume whose journal is already shorter keeps its own length. Needs a cleanly unmounted volume. A restore to a bigger disk grows it up to that ceiling and leaves the rest of the partition unused. A BeOS 5 BeBox disk grown 256 MiB -> 2 GiB boots in the MiSTer BeBox core and takes 300 MB of new files. |
| BeOS OFS | Yes | Yes | — | Yes (check + repair) | Create blank volumes with `rb-cli new volume ofs`. The *old* Be filesystem, from the 1993-94 Hobbit BeBox prototypes and the early PowerPC Developer Releases — everything before BFS arrived in DR9. No inodes: a file's metadata is entirely its parent directory entry, and directories are chains of 63-slot blocks. Files are stored contiguously where a free run allows and through an extent-list sector otherwise. Early BeOS typed files exactly the way the Mac Finder did, so type/creator codes appear in the same columns HFS uses. Big-endian throughout, 512-byte sectors, bare volume (no partition table). Edit covers create / delete / mkdir / rename. fsck reconciles the sector bitmap against the directory tree and repairs leaked sectors and a wrong `used_sectors` — the Hobbit image has 546 leaked sectors from files BeOS deleted without freeing. Version 1 is validated against the Hobbit image; versions 2 and 3 are implemented from the published `ofs-extractor` but untested. |
| Carve (raw recovery) | Yes (read-only) | No | — | — | Fallback for disks with **no mountable filesystem**: custom bootblock Amiga disks (demos / intros / diagnostics that boot from the boot block and write raw sectors — AmigaDOS labels these "NDOS"), and any superfloppy whose filesystem isn't recognized. Surfaces `whole-disk.img`, `bootblock.bin` (Amiga), and `carved-blkNNNNNN.{jsonl,json,txt}` for each recoverable run of contiguous text. Browse + extract only (`rb-cli ls` / `get`). Scans the first 10 MB by default; the browse-view **Full scan** toggle (CLI `--carve-full`) scans the whole image. |

Two more filesystems are **detect-only scaffolds** — Rusty Backup recognizes
them but cannot yet browse their contents: **ANDOS** (Soviet BK0011M /
Elektronika BK) and the Sinclair QL **Microdrive** (`.mdv`). The complete
engine-level matrix — every filesystem's detect / browse / edit / create /
shrink / fsck level, plus the filesystems *not* yet supported and why — lives
in [`docs/filesystem_coverage_audit.md`](docs/filesystem_coverage_audit.md).

### Optical disc filesystems

Optical discs are read through the
[`opticaldiscs`](https://github.com/danifunker/opticaldiscs-rs) engine and
surfaced in the **Optical** tab (and `rb-cli optical browse` / `extract`).
These are **browse + extract only** — no edit, resize, or fsck — and are read
from `.iso` / `.toast`, `.bin` + `.cue`, and CD/DVD `.chd` containers (a raw
2352-byte-sector image inside a bare `.iso` is auto-detected), plus the
Dreamcast `.gdi` track descriptor and the Nintendo GameCube / Wii container
family (`.gcm .rvz .wbfs .ciso .gcz .wia .tgc .nfs`; a raw GameCube/Wii dump in
a bare `.iso` is auto-detected by magic).

| Filesystem | Typical discs |
|------------|---------------|
| ISO 9660 (+ Joliet, Rock Ridge) | PC / Unix / mixed data CDs and DVDs. Joliet = Unicode long names; Rock Ridge = POSIX names, permissions, and symlinks. |
| High Sierra | Pre-ISO 9660 CD-ROMs (early Microsoft / IBM titles). |
| UDF | DVDs and data discs (UDF 1.02–2.01). UDF 2.50+ metadata-partition discs (Blu-ray) are detected only. |
| HFS / HFS+ | Classic Mac and Mac OS X CDs / DVDs, including "Mac/PC" hybrids — resource forks and type/creator preserved. |
| SGI EFS | IRIX install / distribution CDs (read via the SGI Volume Header). |
| UFS / FFS | Digital UNIX / Tru64 and SunOS / Solaris CDs, plus NeXT / OpenStep / Rhapsody discs. |
| VMS ODS-2 / Files-11 | OpenVMS (VAX / Alpha) discs. |
| GameCube / Wii | Nintendo GameCube (GCM/FST) and Wii discs. Wii encrypted partitions are decrypted internally — no key file required. Read via the `nod` crate, including the compressed `.rvz` / `.wbfs` / `.ciso` / `.gcz` / `.wia` containers. |
| CD-i | Philips CD-i (Green Book) discs — big-endian ISO 9660 variant. |
| 3DO Opera | Panasonic / 3DO game discs (big-endian block tree). |
| HP LIF boot area | HP-UX and NetBSD/hppa install CDs / DVDs: the LIF volume before the ISO (`ISL`, `HPUX`, `CDBOOT`, ...), offered as an extra filesystem (`--filesystem lif`, the Optical tab's picker, Commander). Plain `.iso` only. |
| BFS (BeOS) | BeOS / Haiku volumes in either byte order, on any data track: a BeOS 5 CD's x86 and PowerPC install tracks (`--filesystem bfs`, `--filesystem-index N`, the Optical tab's picker). Read with Rusty Backup's own BFS driver over the track. |
| PReP boot partition | PowerPC CDs (AIX CHRP diagnostics, OS/2 Warp for PowerPC): the MBR's type-`0x41` boot image as one file (`--filesystem prep`). Plain `.iso` only. |

Game discs also carry a **console / serial / title / region** identity line
(shown in the Optical tab, the browse header, and `rb-cli optical browse`),
recognized for PlayStation 1/2, Saturn, Mega-CD, Dreamcast, Neo Geo CD, PC-FX,
PC Engine CD, CD32, GameCube, Wii, CD-i, and 3DO.

### Partition tables

| Scheme | Parse | Edit (resize / add / delete / retype) | Notes |
|--------|:-----:|:-------------------------------------:|-------|
| MBR    | Yes   | Yes  | PC standard. Type `0x17` is listed as hidden NTFS / ISO 9660, since isohybrid sticks use it for their ISO partition, and either is opened by what the partition holds. Logical partitions inside an extended container are surfaced and resize (Resize Image, `rb-cli resize-image --part`): the logicals after a resized one move with their EBRs, which keep their distance before their partitions, and the extended entry follows; only a primary past the extended partition blocks it. OS/2 LVM's drive letter table (DLAT) in each table's track is kept in step, or OS/2 refuses the disk. On Unisys ICON / LEXICON hard disks the ICON header at +0x10 marks types 07 / 08 / 09 as QNX 2 partitions 1-3, whose starts are 1-based (read one sector earlier); inspect names them QNX 2 rather than NTFS, a never-formatted one shows as "QNX 2 (not formatted)", and restore leaves the on-disk entries as written. |
| GPT    | Yes   | Yes  | Primary + backup header rewritten with refreshed CRCs on every edit. |
| APM    | Yes   | Yes  | Apple Partition Map (68k / PowerPC Macs). `rb-cli optical new mac-hfs` / `mac-hfsplus` synthesizes a classic-Mac CD-ROM image from scratch — DDR + map + one `Apple_HFS` partition holding a blank HFS or HFS+ volume (Mac-only; no ISO 9660 side). An `Apple_Rhapsody_UFS` slice — Mac OS X Server 1.x / Rhapsody — nests a **NeXT disk label** in its own first sectors, so the UFS begins past that label's front porch rather than at the slice's first byte; the label is probed on open and the filesystem addressed where it says. Backup compacts it too: the head region rides verbatim at the front of the layout-preserving UFS stream, so free blocks become zeros without the label going with them, and every partition-level size the tool reports adds those bytes back — the filesystem's own minimum is 160 KiB short of the slice, and shrinking to it would cut the last 160 KiB off the end. |
| APM-TS | Yes   | No (browse); backed up whole | The **pre-1986 Apple SCSI partition map**, which the `PM` map replaced: an `ER` Driver Descriptor Record at block 0, then block 1 holds the signature `TS` and a list of 12-byte `{start, size, file-system ID}` entries in 512-byte blocks, ended by an all-zero entry. Written by early HD SC Setup versions and found on some early Mac CD-ROMs (The Manhole). A `TFS1` entry is HFS and opens everywhere an `Apple_HFS` partition does (Inspect, Commander, `ls` / `get`, `optical browse`). Backup is single-file CHD only: the DDR, the map and the SCSI driver blocks ride verbatim, and a resize on restore rewrites the entries and the DDR's block count. |
| RDB    | Yes   | Bootable flag; move / resize (Resize Image), on its cylinders; writes whole tables from scratch | Amiga `RDSK`. `rb-cli new hd rdb` lays down an RDSK plus a `PART` chain with the DosType tags you name (`DOS\3`, `PFS\3`, `SFS\0`, …), cylinder-aligned from `--heads` / `--sectors`; the output is read back cleanly by `amitools`' `rdbtool`. Editing an *existing* RDB is still bootable-flag-only, deferred until the DosEnv geometry story is settled. **Full-disk backup works through the single-file-CHD layout.** The reserved area ahead of the first partition — RDSK, the `PART` chain, and the `FSHD` / `LSEG` filesystem-driver blocks — rides verbatim, which is the whole point: re-serializing a parsed `rdb.json` would lose the driver chain and the `BADB` list, and that is why a per-partition RDB backup was never restorable. An as-is restore is a byte copy; `restore --size minimum` (or any non-Original size in the GUI) rewrites the RDSK and `PART` blocks on cylinder boundaries inside that verbatim head and leaves the driver chain untouched. A resize at backup or export time runs the same rewrite before the bodies are staged. The per-partition layouts (zstd / gzip / raw / VHD) are refused — they previously *succeeded* and then produced a backup `restore` turned away. An RDB that claims reserved blocks past its first partition is refused with that reason rather than silently losing them. |
| SGI    | Yes   | Yes  | SGI Volume Header (IRIX). 16 fixed slots; checksum recomputed on every write; geometry (`vh_dp`) preserved across edits. `rb-cli new hd sgi-efs` synthesizes a dvh + EFS-root hard disk from scratch (IRIX 5.3-6.5). **Full-disk backup works through the single-file-CHD layout**, with the volume header and its standalone binaries copied verbatim ahead of slot 0 and an as-is restore a byte copy; a resize on restore rewrites the header's slots and recomputes its checksum, and a resize at backup or export time runs the same rewrite before staging. An `fx` disk describes several *alternative* layouts at once, so its slots overlap by design — when they do, there is no per-slot split to make and the drive is imaged as one body with the slot table in `sgi.json`. |
| SGI-DkLabel | Yes | Yes; also writes whole labels from scratch | The pre-IRIX SGI disk label, on IRIS 2000 / 3000 series disks. One `struct disk_label` at block 0: drive geometry, the alternate-block region, and 8 `{base, size}` slots with no type field — roles come from `d_bootfs` / `d_swapfs` / `d_rootfs`, and the whole-disk wrapper slots are excluded from the list. Big-endian, packed for the 68020's 2-byte alignment, and **auto-detects the byte-swapped images** period SGI disk controllers produce. The detected orientation is reported by `inspect` / `ls` and on the GUI's Inspect tab, which also offers a *Swap Word Order...* button; `rb-cli swab16` is the scriptable equivalent. Surfaces its slots to the SGI EFS v1 driver (browse / inspect / extract, and editing the volumes). The eight `{d_base, d_size}` slots are editable — resize / move / add / delete, plus moving `d_bootfs` — with edits written back in the image's own word order and partial slot overlap refused (whole-disk wrapper slots are allowed, since containment is how the label spells "the whole drive"). There is no per-slot type field, so `set-type` is refused with that reason. `rb-cli new hd sgi-dklabel` writes a fresh label with the slots you size and give a role (`root` / `swap` / `boot` / `slice`), cylinder-aligned from `--heads` / `--sectors`, plus the whole-disk wrapper slot every label of the era carries; on the reference geometry (987c/7h/17s) the slots land on the same blocks a real IRIS 3130 uses. Fill them with `rb-cli new volume efs-v1` and `--fill N=PATH`, then `rb-cli swab16` if the target machine wants the controller's reversed-word order. **Full-disk backup works through the single-file-CHD layout**: the label and boot area ahead of the first slot ride verbatim, each slot lands at its declared offset, and an as-is restore is a byte copy — the word order is preserved because those bytes are never interpreted. A resize on restore rewrites the eight slots in the label's own word order. A resize at backup or export time runs the same rewrite before staging; the per-partition layouts (zstd / gzip / raw / VHD) are refused, since restoring one would have to rewrite the label. |
| AHDI   | Yes   | Move / resize of the four primaries (Resize Image); writes whole tables from scratch | Atari ST / TT / Falcon hard disks. Four primary entries at 0x1C6 plus XGM extended chains, big-endian, no magic number — detection keys off the 0x1234 word-sum and plausible geometry. `rb-cli new hd atari` writes a fresh root sector with the tags you name (GEM / BGM / RAW); a GEM partition over 16 MiB is promoted to BGM, which is what TOS needs. Creating an XGM chain, and grafting in a bootable bootstrap, are future work.. **Full-disk backup works through the single-file-CHD layout**: the root sector rides verbatim ahead of the first partition, an as-is restore is a byte copy, and a resize on restore, at backup time or on export rewrites the entries and the 0x1234 word-sum in place. A per-partition backup previously *succeeded* and then failed at restore with "no MBR data available"; it is refused up front now. A disk with an **XGM extended chain** is imaged as one body instead of per-partition — MBR gets away with that shape only because `build_ebr_chain` rebuilds its EBRs on restore, and nothing rebuilds an XGM chain |
| Sun    | Yes   | Move / resize slices on their cylinders, with the data cylinders and whole-disk slice following the disk; writes whole labels from scratch | Sun disk label / SMI VTOC (SPARC Solaris / SunOS). 8 big-endian slices (magic `0xDABE`), geometry-derived offsets; the whole-disk "backup" slice is excluded from the list. **SunOS 4.x wrote no VTOC at all** — `sanity`, `version` and `nparts` are zero, so every tag reads 0 and the tag-5 test can't find that alias; there it is identified by geometry instead (a slice from cylinder 0 spanning the label's whole data area), and the slices are shown as `untagged` rather than claiming an `unassigned` tag we never read. Surfaces the UFS slices to the existing big-endian-SPARC UFS reader (browse / inspect / extract). `rb-cli new hd sun` writes a fresh label with the slice tags you name (`root`, `usr`, `swap`, … or a bare tag number), cylinder-aligned from `--heads` / `--sectors`, with slice 2 reserved for the whole-disk alias. Parser and writer both cross-validated against `fdisk` / `sfdisk`; editing an existing label is future work. **Full-disk backup works through the single-file-CHD layout**: the head region — here nothing, because a SunOS root slice starts at cylinder 0 and carries the label in its own first sector — plus every slice at its declared offset, restored as-is by a byte copy, or with the slices rewritten on cylinder boundaries and the checksum restamped when a size changes on restore. The per-partition layouts (zstd / gzip / raw / VHD) are refused with that reason, since restoring one would have to rewrite the label. The same rewrite runs before staging when a size changes at backup or export time. |
| NeXT   | Yes   | Yes  | NeXT disk label (NeXTSTEP / OPENSTEP, black m68k hardware **and** NeXTSTEP/Intel). Up to 8 partitions, big-endian on both architectures, written as four checksummed copies at 512-byte blocks 0/15/30/45 — all four share one checksum, because it is computed with `dl_label_blkno` read as zero. Partition offsets are counted in the label's own `d_secsize` (1024 bytes on every disk we have) and measured from the end of a front porch, so `PartitionInfo` carries an explicit byte offset for them. Probed ahead of MBR because a NeXTSTEP/Intel disk also carries a valid `0xAA55` boot sector with an empty partition table. It is probed ahead of a Sun label too: CDs that also boot on SPARC (the NeXTSTEP 3.3 RISC disc and the OPENSTEP 4.2 Install CD) keep one at block 0 and their NeXT copies at blocks 16 / 30 / 48 instead, which is where a rewrite updates them. Surfaces its partitions to the existing big-endian UFS reader (browse / inspect / extract / edit). `rb-cli new hd next` writes a fresh `dlV3` label with the partitions you name (`4.3BSD`, `swap`, or any 8-byte type string), a 160-sector front porch, and the entry's optional NAME field as the partition's `p_mountpt`; `--heads` / `--sectors` set the recorded geometry and are counted in the label's own 1024-byte sectors. Fill it with `rb-cli new volume ufs-43bsd`, which writes the pre-4.4BSD UFS1 NeXTSTEP actually reads. **`rb-cli optical new next-ufs`** builds a NeXTSTEP CD-ROM image the same way — NeXT CDs are not ISO 9660 but this label in **2048-byte** sectors (32 x 64, an 80-sector porch) around one `4.3BSD` UFS with 2 KiB fragments, and for a disc the size of NeXT's own `NeXTTIME` CD every superblock word and the label's slot 0 come out identical to it. `--from-dir` fills it in one step; `--expand-archives` unpacks tarballs (pre-POSIX tars included) and `--expand-gunzip` only strips the gzip layer, leaving `.pkg` bundles and their `.tar.Z` for NeXT's Installer. Data discs only: no boot blocks. The 8 slots are editable — resize / move / add / delete, `set-type` on the `p_type` name, and `set-bootable` moving `d_rootpartition` — with every edit converted out of 512-byte LBAs into porch-relative label sectors, overlap refused, and **only the copies the disk actually has** rewritten, so a NeXTSTEP/Intel disk keeps the PC boot sector that stands where its block-0 copy would be. **Full-disk backup works through the single-file-CHD layout**: the front porch — label copies, boot blocks and all — is copied verbatim, each partition lands at its declared offset, and an as-is restore is a byte copy; a resize on restore rewrites all four label copies. The per-partition layouts (zstd / gzip / raw / VHD) are refused with that reason, since restoring one would have to rewrite the label. The same rewrite runs before staging when a size changes at backup or export time. |
| Apollo Domain/OS | Yes | No (the volumes inside edit) | The Domain/OS physical-volume label at block 0 (`APOLLO` at byte 2): one row per logical volume from its `lv_list`, each from its LV label through its alternate label, then a *badspot / diagnostic area* row for the blocks after the last volume. Blocks are 1024 bytes (SCSI) or 4096 (HP 9000/400); the size is found by following the LV label to its root VTOCE block. Whole-disk backup through the single-file CHD layout restores byte-exact (checked on an SR10.4 HP 9000/433 disk). Resize Image grows and shrinks a disk with one logical volume as one row: the volume, its reserved tail and the label move together, in whole cylinders, up to 2 GiB (`docs/domain_os_editing.md` § Resizing). Disks whose controller keeps a 32-byte header in front of every 1024-byte sector (ESDI / ANSI Winchesters, MAME's `.awd` for the DN3500 / DN5500) are read with the headers skipped and copied with them; checked on an SR10.4 disk made by invol on MAME's DSP5500. |
| BSD disklabel | Yes | Move / resize slots, with `d_secperunit` and the raw slot following the disk (NetBSD/sparc's label inside a Sun label moves with it); writes FreeBSD/Alpha labels from scratch | NetBSD / OpenBSD / 4.4BSD `struct disklabel` on a dedicated disk, either byte order, found at byte 1024 (hp300, behind a LIF boot volume), 512, 64 (vax, FreeBSD/alpha, where slot *a* starts at sector 0 around it) or 128 and checked by its XOR checksum; a valid label wins over the filesystem at sector 0. The raw whole-disk slot is hidden; a LIF boot volume ahead of it lists as its own *LIF boot area* row (browse and edit its boot programs). `rb-cli new hd bsd-alpha` (and Build Disk's BSD-Alpha table) writes a FreeBSD/Alpha disk from scratch: the little-endian label at byte 64 of sector 0 with its XOR checksum and the Alpha SRM checksum at byte 504, `--format` for UFS1 slices (16 KiB / 2 KiB, as FreeBSD's `newfs`) and `--bootblock` for `/boot/boot1` with the SRM boot descriptor; checked against FreeBSD 4.6 and 5.2.1 disks (`docs/bsd_alpha_disks.md`). **Tru64 UNIX / Digital UNIX** system disks use the same little-endian label at byte 64 and their UFS slices browse, extract and fsck (checked on Digital UNIX 4.0G and Tru64 5.1B AlphaStation 200 disks); on an Alpha label `p_fstype` 16 lists as *AdvFS*, and those slots open with the AdvFS reader. Whole-disk backup through the single-file CHD layout; editing an existing label and resize-on-restore are not implemented (`docs/stubs.md`). |
| HP-UX LVM | Yes | Resize Image grows and shrinks the PV and each LV with its filesystem | HP-UX 10.x / 11.x volume groups (`LVMREC01` + VGDA), **single-disk groups only**. The LIF boot area lists as row 0 (editable, ending where the VGDA starts), then each `lvolN`; `/stand` (HP-HFS) browses. An LV split into several runs opens through a stitching reader; one with extents on another disk is listed but refused with the reason. Whole-disk backup through the single-file CHD layout; Resize Image grows or shrinks the disk as one volume group: a shrink first moves the extents past the new end below it (never a contiguous boot, root, swap or dump LV), then both LVM records, both VGDA copies (with 11.x's checksum) and the bad-block pool follow. A grow stops at the extents per disk `vgcreate -e` allowed, and the new extents are free for `lvextend` and `extendfs`. Verified on HP-UX 11.11 under QEMU: `vgdisplay`, `fsck` of HFS and VxFS LVs whose extents moved, `lvextend` + `extendfs` into a grown group, and a grown `vg00` that boots; and on HP-UX 10.20 on the MiSTer HP 715 core, whose VGDA carries no checksum, `vg00` grown from 4 to 6 GB boots and takes a new 1.5 GB LV. A shrink past the free extents also shrinks each VxFS LV to what it holds plus 10% (16 MiB at least, since 11.11 cannot grow a mounted VxFS), moving its extents first: the MiSTer's 8 GB 11.11 disk (3 GB of data) goes to 4.4 GB, HP-UX's full `fsck` passes on every VxFS LV, and it boots to the CDE login on the MiSTer HP 715 core. LV resize and table editing are not implemented (`docs/stubs.md`). |
| Linux LVM2 | Yes | No (table); LVs edit in place | A Linux physical volume, in a GPT / MBR partition (found by its `LABELONE` label, whatever the partition's type) or on the whole disk, **single-disk volume groups only**. The PV keeps its own row, and each visible LV lists after the table's partitions (`@4` on a stock Ubuntu install), so browse, `ls` / `get` / `put`, fsck and `tree` reach the filesystem inside. A linear LV split into several segments opens through a stitching reader, for reading and editing; thin, RAID, mirror, snapshot, cache, multi-stripe and other-PV LVs are listed with the reason they cannot open. Backup, restore and resize treat the PV as one partition (`docs/stubs.md`). Checked against Ubuntu 26.04 (`ubuntu-vg/ubuntu-lv`) with `e2fsck` and `debugfs`. |
| Linux software RAID (`md`) | Yes | No | One disk of an `mdadm` array, in a partition or on the whole disk, superblock 0.90, 1.0, 1.1 or 1.2. A mirror (RAID-1, or RAID-10 with a copy on every disk) opens read-only from a single disk, with any LVM2 volumes inside it. RAID-0, 4, 5 and 6 members list with the array's name and which of its disks this is (*disk 2 of 3*), but don't open. No member can be edited, since that would leave the array's disks different. |
| AIX LVM | Yes | Resize Image grows and shrinks the PV and each LV with its filesystem | Every AIX disk (AIX 3.x-7.x): IBM IPL record, LVM record at sector 7, VGDA with named LVs (`hd4`, `hd2`, `hd9var`, ...), **single-disk volume groups only**. AIX routinely fragments `/` and `/usr` as they grow; those LVs open through a reader that stitches their physical partitions back together. Whole-disk backup through the single-file CHD layout; Resize Image grows or shrinks the disk as one volume group, which AIX 4.3 and 5.1 cannot do themselves (`chvg -g` is 5.2+): a shrink first moves the partitions past the new end below it (never the boot image `hd5`, which the IPL record and the PReP entries find by its sector), then both VGDA copies and the bad-block pool at the end of the disk follow. A grow stops at 1016 partitions per disk (times the `chvg -t` factor), and the new partitions are free for `chfs -a size=+N` in AIX. Verified on AIX 5.1 on the MiSTer RS/6000 7248 core: a 4 GB rootvg shrunk to 991 MB with 176 partitions moved boots to CDE, `lsvg` shows no stale partitions, `fsck` is clean and every file under `/usr/bin` and `/usr/lib` reads back; grown to 2 GB, `chfs` takes `/usr` into the new partitions. A shrink past the free partitions also cuts the LVs: each JFS loses its empty tail allocation groups (`fs_unix::jfs1_trim`; AIX itself cannot shrink JFS) and paging space goes to 64 MiB, so AIX 4.3.3's 4 GB rootvg (720 MB of data) goes to 1,119 MB and AIX 5.1's to 831 MB; both boot, `fsck` clean, every file reads back, and `chfs` grows a trimmed `/usr` again. AIX 5.1's LVM record (version 8) is read too; it used to show as its PReP MBR. LV resize and table editing are not implemented (`docs/stubs.md`). |
| Solaris-x86 | Yes | Yes  | Solaris x86 nests a 16-slice VTOC in **sector 1 of an MBR partition** (type `0x82` on Solaris 2.x-9, `0xBF` on 10+) rather than replacing the MBR the way SPARC's Sun label does. Little-endian, slice offsets relative to the Solaris partition. Type `0x82` is shared with Linux swap, so detection requires the `0x600DDEEE` sanity word, `v_version == 1`, and slices that fit inside the partition. Surfaces the UFS slices to the existing reader; the disk's other MBR primaries and EBR logicals list after them, since a Solaris disk is still an MBR disk. `rb-cli new hd solaris-x86` writes both halves at once: an MBR with one bootable `0x82` entry starting at cylinder 1, and a full `struct dk_label` in its second sector — VTOC, geometry tail, `0xDABE` magic and the XOR checksum Solaris validates. Slices are cylinder-aligned; slice 2 is the whole-partition backup alias, slice 8 the boot cylinder and slice 9 the two alternates cylinders, so user slices start at the disk's fourth cylinder. The 16 slices are editable — resize / move / add / delete, and `set-type` on the VTOC tag by name or number — with absolute LBAs translated into partition-relative sectors, slices bounded by the label's own `dkl_ncyl` data area, partial overlap refused (the backup alias containing everything is not), and the checksum re-stamped so Solaris still accepts the label. `set-bootable` is refused with the reason: the boot bit is on the MBR entry hosting the label, not on the slices inside it. Backup treats the disk as the MBR it is (the Solaris partition rides as one body) and records the VTOC in `solaris_x86.json`. |
| X68k   | Yes   | Move / resize (Resize Image); writes whole tables from scratch | Sharp X68000 SASI/SCSI hard disks — Human68k's native scheme. 16-byte header plus 8 entries at byte 2048, big-endian, no magic number. Both geometries are auto-detected: SCSI (`X68SCSI1`, table at 0x800, 1024-byte sectors) and SASI (table at 0x400, 256-byte sectors), including custom-IPL game disks. `rb-cli new hd x68k` synthesizes a bootable disk with the Sharp IPL signature and a Human68k FAT volume. |
| Xbox   | Yes   | No (fixed by the console) | Original Xbox and Xbox 360 hard disks and 360 memory units keep **no table on disk**: the console knows the offsets. The layout is recognised by the FATX headers where it expects them. The original Xbox has X / Y / Z caches, C (system), E (data), and on modded drives F past 8 GB and G past 137 GB. The 360 has its system cache, game cache, Xbox 1 compatibility and data volumes. A memory unit has its data volume at 0x7FF000. Each partition opens with the FATX reader. Whole-disk backup goes through the single-file CHD layout with the head region verbatim and `xbox.json` beside it. |
| OnTrack Disk Manager, EZ-Drive | Yes | No (yet) | Disks set up with a drive overlay so an old BIOS could use more than 504 MB or 8 GB. The real partition table is behind a decoy; its partitions list and open, files on them can be edited, and the disk backs up whole to CHD. |
| IDEDOS | Yes   | Resize +3DOS partitions | The ZX Spectrum +3e hard-disk scheme: the `PLUSIDEDOS` system partition at C0/H0/S1 (or C0/H1/S1 beside an MBR) and its 64-byte entries. +3DOS partitions open as CP/M with the XDPB in their entry (browse, edit, fsck), and grow or shrink in whole tracks: the XDPB's block count follows, capped where the directory's block pointers would change width, a free-space entry gives way and the system partition's cylinders follow the disk. Other types list. Disks from 8-bit interfaces (256 bytes a sector) are not read. Whole-disk backup through the single-file CHD layout. |
| PC-98  | Yes   | No (yet) | NEC's table gives cylinders but not the drive's geometry, so it is worked out from where the FAT volumes start; a disk with no formatted FAT partition is not recognised. Partitions list and open, and the disk backs up whole to CHD. |
| DSD    | Yes   | — (fixed floppy geometry) | Double-sided Acorn DFS (`.dsd`). Not a table on the disk: the two sides are stored track-interleaved, so the reader de-interleaves them and this scheme presents them as **two** Acorn DFS partitions — side 0 at byte 0, side 1 at half the image. Edits to either side re-interleave on save. |
| None (superfloppy) | Yes — auto-detects the filesystem at sector 0 (FAT / NTFS / exFAT / HPFS / ext / XFS / JFS / UFS / ReiserFS / btrfs / SquashFS / HFS / HFS+ / APFS / Amiga SFS / Amiga PFS3 / Apple DOS 3.3 / CBM DOS / Atari DOS / RS-DOS / OS-9 RBF / DragonDOS / Acorn DFS / ADFS / TR-DOS / TI-99 / QDOS / Human68k / Alto BFS / Pilot/Cedar / Apple Lisa FS / …) | — | Standard floppy / disk sizes are recognised even without a partition table. Xerox Alto packs (`.pdi` / `.bfs` / CopyDisk / Salto `.dsk`), Pilot/Cedar PDIs (`fsFamily=2`), Dwarf 6085 `.zdisk` images, tag-bearing Apple Lisa DiskCopy 4.2 / DART disks and raw Lisa ProFile dumps are detected by content and presented as a single browsable volume. |

The Clonezilla image format is also parsed as a source (MBR, GPT, partclone
images, partition table sidecars) for inspect and restore. Point it at the image
directory (the one holding `clonezilla-img`) or at a folder that contains exactly
one. Partclone files may be uncompressed (`.uncomp`) or zstd / gzip (pigz) /
bzip2 / xz / lz4 compressed, split (`.aa`, `.ab`, ...) or not; lzop is refused.
On restore the EBR chain for logical partitions is rebuilt, like Clonezilla's own
`sfdisk` step, and swap partitions are re-created with the UUID and label from
`swappt-<dev>.info`, so an `fstab` that mounts swap by UUID still finds it.

### What works well vs. what to watch out for

- **FAT12 / FAT16 / FAT32 → VHD** is the best-exercised path. Whole-disk and
  per-partition export, shrink, grow, and in-place FAT table patching are all
  covered by tests.
- **exFAT / NTFS / HFS / HFS+ / ext / btrfs → VHD** will write a correctly
  sized VHD with the filesystem patched in place, but less of this path is
  test-covered; verify the exported image by mounting it before trusting a
  restore from it. Some docs in `docs/` predate full coverage — the code
  now wires resize for every filesystem in the table.
- **HFS classic block-size expansion** ("Expand HFS Volume…") clones a
  source volume into a freshly formatted target with a larger allocation
  block size and a verified-bootable APM layout (DDR + APM map + driver
  partitions + alt MDB). Useful when a classic-HFS volume runs out of
  16-bit block addresses. Classic HFS reaches 4063 MB here; past 2 GB it needs
  System 7.5 or later. A full-size volume passes Disk First Aid on System 7.5.5
  and Mac OS 8.1 on a Quadra 800 and on Mac OS 9.2.2, all under QEMU.
- **SGI EFS / XFS**: EFS is fully read/write/resize. XFS gained a full
  edit + repair surface (R1-R8 repair pipeline; oracle-validated against
  `xfs_repair`) on the v4 format. Open XFS holes (multi-block leaf/node
  directories, bmap-btree forks, v5/CRC write side) and the planned
  shrink-via-clone path are tracked in
  [`docs/OPEN-WORK.md`](docs/OPEN-WORK.md) §2.1 and §2.2. XFS grow is
  still done at the disk-layout level ("Add free space" + in-OS
  `xfs_growfs`).
- **ProDOS → VHD** is not implemented yet; restore to raw / CHD / Zstd /
  physical disk works.
- **Raw → raw** restore always works regardless of filesystem; only the
  shrink/expand paths depend on filesystem-specific code.
- **Write-back to source formats**: WOZ2 export is supported (the writer
  regenerates a clean WOZ from the decoded sector buffer). 2MG, DC42, and
  DMG are still read-only as sources — to round-trip those, restore to raw /
  VHD / CHD / Zstd or a physical disk.
- **CHD as both source and edit target**: rusty-backup uses MAME's native
  CHD core, so `.chd` files are first-class — no external `chdman` required
  for read, write, browse, or in-place expand (Phase 6c of the disk-expansion
  workflow re-encodes the CHD with a new logical size).
- **Optical CD-DA preview** (desktop GUI only): the Optical tab plays audio
  tracks straight from a CHD or BIN/CUE image — select the disc, open "Audio
  Tracks", and play/stop any track with a live position readout. Playback is
  desktop-only (rodio, linking ALSA on Linux / WASAPI on Windows / CoreAudio on
  macOS); the slim `rb-cli-mini` MiSTer build still rips and converts optical
  images but ships no player.
- **Flux captures** (KryoFlux, `.scp`, `.hfe`, `.a2r`), ImageDisk `.imd` and MFM-reader `.emu` hard
  disks are read-only: browse, extract, or `rb-cli convert` them to a plain
  image (convert exports the decoded sectors, not the capture's bytes).
  IBM MFM, IBM FM and AmigaDOS MFM decode; Apple / Commodore GCR from flux does
  not yet, so capture those as `.woz` / `.g64`. Check the unreadable-sector
  list before trusting a damaged disk's files.
- **Large files stay out of RAM**: extraction, defrag / clone copies, `.cbk`
  pack / unpack and large ZIP / tar archives all stream, and blank volumes from
  `rb-cli new` are written sparse. `rb-cli edit` refuses files over 64 MiB.
- **Browsing compressed backups**: native `.zst` backups stream-decompress
  lazily on open, so browsing a multi-gigabyte zstd backup is fast. `.chd`
  backups currently require building a full seekable cache on open, which
  can be slow for large partitions — plan to work around this in a future
  release.

### MiSTer FPGA cores

Rusty Backup can build, browse, and convert images that drop straight
into [MiSTer FPGA](https://misterfpga.org/) computer cores. The list
below is the subset where the full filesystem + container + partition
pipeline works end to end. Full per-core status (including outstanding
cores) lives in [`docs/full_MiSTer_support_status.md`](docs/full_MiSTer_support_status.md).

| MiSTer core | Filesystem(s) | Media path |
|---|---|---|
| **ao486** (486 PC)             | FAT12 / FAT16 / FAT32 (MBR), HPFS (OS/2), ISO9660 | Floppy, HDD, CD |
| **PCXT**                       | FAT12 / FAT16 (MBR) | Floppy, HDD |
| **MSX / MSX1 / TurboR**        | FAT12 / FAT16 (Nextor VHD) | Floppy, HDD |
| **ZXNext** (ZX Spectrum Next)  | FAT32 / FAT16 / FAT12 | SD / HDD (VHD) |
| **TSConf** (ZX-Evolution)      | FAT32 (non-MBR) | SD / HDD (VHD) |
| **Minimig-AGA** (Amiga)        | AFFS (OFS/FFS), PFS3, SFS on RDB, ISO9660 | Floppy (`.adf`/`.adz`, or flux `.scp`/`.hfe`/KryoFlux read-only), HDD (`.hdf`/`.hdz`), CD |
| **MacPlus**                    | HFS, MFS (read + edit + create + fsck) | HDD (.hda / .hfv), 400K / 800K MFS floppy |
| **AtariST**                    | GEMDOS (FAT12 / FAT16), MSA containers | Floppy (`.st` / `.msa`); HDD pending AHDI write-side |
| **Apple-II**                   | ProDOS + Apple DOS 3.3 | `.dsk` / `.do` / `.po` / `.2mg` / `.woz` (sector-order auto-detect) |
| **Atari800**                   | Atari DOS 2 (2.0S / 2.5, read + write); SpartaDOS, MyDOS and double-density DOS 2 (read) | Floppy `.atr` / `.xfd` |
| **TRS-80**                     | TRSDOS, LDOS, NEWDOS/80 (read) | Floppy `.jv1` / `.jv3` / `.dmk` / `.dsk` |
| **Oric**                       | Jasmin (read + write), Sedoric (read) | Floppy `.dsk` |
| **SAM-Coupe**                  | SAMDOS / MasterDOS (read) | Floppy `.mgt` / `.img` / `.sad` |
| **PC88** (NEC PC-8801)         | N88-BASIC (read) | Floppy `.d88` |
| **ColecoAdam**                 | EOS (read) | Floppy `.dsk`, data pack `.ddp` |
| **SharpMZ**                    | Disk BASIC (read) | Floppy `.dsk` |
| **BK0011M** (Elektronika BK)   | MicroDOS / MKDOS (read) | Floppy `.dsk` / `.img` / `.bkd` |
| **ZX-Spectrum**                | TR-DOS (read + write + create + fsck), esxDOS FAT | TR-DOS floppy (`.trd`), DivMMC / esxDOS SD; +3DOS via CP/M (`zxplus3`) and on IDEDOS hard disks (read + write + grow), G+DOS (MGT) pending |
| **X68000** (Sharp)             | Human68k (FAT-derived) | Floppy (`.d88` / `.xdf` / `.hdm` / `.dim` — any-to-any conversion + in-place add/delete/mkdir), SASI/SCSI HDD (`.hda` / `.hdf` / `.hds` — read/browse/extract + add/delete/mkdir + in-place grow/shrink + defragmenting repack, incl. real BlueSCSI `X68SCSI1` 1024-byte-sector images). `rb-cli new hd x68k` builds self-bootable HDDs from scratch (`--system-disk donor.dim` clones a Human68k system floppy into the partition; one `SWITCH.X /HD` on first FDD0 boot installs the partition boot sector and the HDD self-boots to C: thereafter). For users with the well-known `hd0.hds` donor (100 MB Sharp/Keisoku Giken SCSI HDD image, 104,857,600 bytes), `--boot-sector-donor hd0.hds --size 100M --variant scsi` overlays the donor's Sharp partition boot sector at build time — zero manual steps, self-boots to C:> on first power-on. MAME-verified on x68000 SASI + x68030 SCSI. |
| **Archie** (Acorn Archimedes)  | ADFS / FileCore (read + edit on new-map E/F/HD **and** old-map D-format; E-format create; new-map fsck) | `.adf` floppy, bare + Arculator-wrapped `.hdf` HDD |
| **QL** (Sinclair)              | QDOS (QXL.WIN, read + write) | HDD (.win) |
| **Amstrad CPC**                | AMSDOS + CP/M 2.2 / Plus (`amstrad_data` + `amstrad_sys` DPBs) | Floppy `.dsk` |
| **AmstradPCW**                 | CP/M Plus (`amstrad_pcw` DPB) | Floppy `.dsk` |
| **TatungEinstein**             | Xtal-DOS / CP/M (`einstein` DPB) | Floppy `.dsk` |
| **Altair8800**                 | CP/M (`altair_8in` and `ibm_3740` (skewed) 8-inch floppy + `altair_cf` CF/HDD DPBs) | Floppy + IDE/CF |
| **MultiComp**                  | CP/M (`multicomp` DPB) | Floppy `.dsk` |
| **C64 / C128**                 | CBM DOS (1541 / 1571 / 1581, read + write) | Floppy `.d64` / `.d71` / `.d81` |
| **VIC20 / C16 / Plus-4**       | CBM DOS (1541, read + write) | Floppy `.d64` |
| **PET / CBM-II**               | CBM DOS (1541 + 8050/8250 IEEE-488, read + write) | Floppy `.d64` / `.d80` / `.d82` |
| **CoCo2 / CoCo3** (Tandy)      | RS-DOS / Disk BASIC + OS-9 / NitrOS-9 RBF (both read + write) | Floppy `.dsk` / `.jvc` / `.vdk` (35- / 40-track) |
| **Dragon** (Dragon 32/64)      | DragonDOS + OS-9 / NitrOS-9 RBF (both read + write) | Floppy `.dsk` (single- / double-sided 40-track) |
| **XL1200** (Symbolics)         | Symbolics FEP file system (read + write + create + grow / shrink) | SCSI2SD HDD (`boot0.vhd`) |
| **BeBox** (Be)                 | BeOS BFS, big-endian (read + write + create + fsck + grow / shrink) | SCSI / IDE HDD (`.vhd`, `.img`), CD (`.iso`, `.cue`/`.bin`, `.chd`) |
| **Sun-2 / Sun-3**              | Sun disk label + SunOS UFS; `SUN2TAPE` tapes (tar, `.Z` tar, UFS miniroot) | SCSI HDD (`.img`), QIC tape (`.qic`, browse + edit; edited tapes not yet booted on the cores) |
| **BBCMicro / AcornElectron**   | Acorn DFS (read + write) | Floppy `.ssd` (single-sided) + `.dsd` (double-sided, two partitions); FM flux `.scp`/`.hfe`/KryoFlux read-only |

For X68000 specifically, the floppy converter lets you take an image
in any of the four formats Sharp tooling and MiSTer cores expect — XDF
(headerless raw), HDM (PC-98 raw), DIM (DiskExplorer DIFC), or D88
(sparse track-table) — and produce any of the others, single-file or
in bulk. Geometry inference covers the X68000 + PC-98 set: 1.2 MB 2HD,
1.44 MB 2HD, 720 KB 2DD, and 640 KB 2DD.

Floppies captured at flux level (KryoFlux stream sets, Greaseweazle `.scp`,
HxC `.hfe`, Applesauce `.a2r`) or as ImageDisk `.imd` open read-only when the disk uses IBM MFM, IBM FM or AmigaDOS
MFM (checked on ICON, Amiga and Acorn DFS disks); `rb-cli convert` turns them
into the flat image the core loads.

### Physical drive compatibility

Rusty Backup talks to whatever the OS exposes as a raw block device. Anything
that shows up via the platform enumerator (Disk Management / `diskutil` /
`/sys/block`) is a candidate.

| Media                                   | Backup from physical | Restore to physical | Notes |
|-----------------------------------------|:--------------------:|:-------------------:|-------|
| CompactFlash (via USB/PCMCIA reader)    | Yes                  | Yes                 | Primary use case |
| SD / microSD / MMC                      | Yes                  | Yes                 |       |
| USB flash drives                        | Yes                  | Yes                 |       |
| USB-attached IDE / SATA (HDD, SSD)      | Yes                  | Yes                 | Docks, toasters, bridges |
| Internal SATA / NVMe drives             | Yes                  | Yes                 | Requires elevation; verify target |
| USB floppy drives (1.44 MB, 720 KB)     | Yes (as block device)| Yes                 | Treated as a regular block device; no copy-protection support |
| 5.25" / 3.5" floppies via Kryoflux / Greaseweazle / Applesauce | No (use their tools) | No | Capture with their tools, then open the KryoFlux stream set, `.scp`, `.hfe`, `.a2r`, `.imd`, `.woz`, `.dc42` or `.2mg` |
| Optical media (CD/DVD/BD)               | Yes*                 | No                  | Needs additional testing, many/most filesystems support for CD and DVD, I don't think it supports any form of copy protection |
| Tape drives                             | No                   | No                  |       |

Physical floppies are supported only through the OS block-device layer, which
covers standard MFM formats (PC 1.44 MB, 720 KB). Other floppies must be
dumped with a flux-level tool first: IBM MFM / FM and Amiga disks can be
opened straight from the KryoFlux stream set, `.scp`, `.hfe`, `.a2r` or `.imd`, while
copy-protected or GCR-encoded Apple floppies go in as a `.woz` / `.dc42` /
`.2mg` image.

## Further reading

- `PROJECT-SPEC.md` — full design document.
- `CONTRIBUTING.md` — contributor guide.
- `docs/` — per-feature deep dives (VHD export, alignment, code signing,
  Apple II floppy formats, …).
- `src/fs/README.md` / `src/rbformats/README.md` — per-driver and per-format
  notes (flux layer, QNX 2, Sun tape editing).
- [`docs/PLAN-qnx.md`](docs/PLAN-qnx.md) — QNX 2 / 4 / 6 on-disk facts, the
  Unisys ICON / LEXICON disks, and how the writes were checked with real QNX.
- [`docs/linux_486_appliance.md`](docs/linux_486_appliance.md) /
  [`docs/appliance_hardware_support.md`](docs/appliance_hardware_support.md) —
  the bootable Linux backup appliance and its vintage-hardware driver support
  (which cards work, and how to add more in Buildroot).
- [`docs/build-ppc-mrustc.md`](docs/build-ppc-mrustc.md) — building `rb-cli` for
  PowerPC Mac OS X 10.4/10.5 through the mrustc fork (`scripts/build-ppc.sh`).
- [`docs/build-sol9-mrustc.md`](docs/build-sol9-mrustc.md) — building `rb-cli`
  for **Solaris 9 on SPARC** (`scripts/build-sol9.sh`), also via mrustc. Unlike
  the PowerPC build this one cross-compiles end to end on Linux, so it needs no
  second machine. Verified on a Sun Blade 2500: both parity gates agree with the
  desktop build, byte for byte.

## Donations

Support me on ko-fi!  
(https://ko-fi.com/danifunker)


## License

AGPL-3.0 — see `LICENSE`. The format code lives in MIT-licensed crates under `crates/` (two are GPL-2.0-only: `fs-hpfs` and `fs-adfs`), published on crates.io; [`rb-detection`](crates/rb-detection) tells another program what is on a disk image.
