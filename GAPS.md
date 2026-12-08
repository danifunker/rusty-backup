# Known gaps

Work that is deferred because it needs something the review could not supply:
a test machine, a fixture disc, or a feature that is its own project. Each
entry names its finding in [docs/review/findings.md](docs/review/findings.md),
which keeps the details.

## Needs test hardware

| Finding | What | What is needed |
|---|---|---|
| OSL-008 | Solaris on SPARC: the whole disk is slice `s2`, EFI-labelled disks are skipped, and the size kstat reports can exceed `s2`. | A SPARC machine running Solaris, with an SMI-labelled and an EFI-labelled disk. |
| OSL-007 | Solaris: a ZFS or SVM root never flags its boot disk. Display only, because Solaris writes are refused. | A Solaris machine booted from ZFS and one from SVM. |
| OSL-009 | Solaris: `is_removable` opens every disk while listing them, though the listing is meant not to open devices. | A Solaris machine with removable and fixed disks. |
| OSD-008 | PowerPC / Mac OS X 10.5 builds read a mounted volume through `/dev/diskN` without unmounting it first, so a backup images a live volume. | A PowerPC Mac on 10.5 (the G5 at 192.168.99.114 can boot 10.5.8). |
| OSD-009 | PowerPC / 10.5 builds skip nested slices (`disk2s2s1`) when unmounting. | The same PowerPC Mac, with a disk that has nested slices. |
| FSG-008, FSG-010 | Unaligned reads and writes on a raw device during detection and FAT32 resizing. | A spare USB stick or SD card that can be wiped, on macOS and again on Windows: both refuse unaligned raw I/O. Linux block devices accept it, so there is nothing to see there. |
| OSC-010 | A device write that fails part way through a flush. | A device that fails writes, which a healthy card does not; Linux's `dm-error` / `dm-flakey` can fake one. The macOS / Linux writer is shared, Windows has its own. |

## Needs a failing case, not hardware

Both are layout logic on the bytes of a disk image, the same on every platform.

| Finding | What | What is needed |
|---|---|---|
| FSG-005 | Exporting a moved NTFS partition leaves its backup boot sector with the old start. Restore rewrites it. | An NTFS image exported to a new offset. |
| PAR-011 | A restore with a resize can lay a partition over a slot that was not restored (Sun, SGI, AHDI). | An image whose label has such a slot, restored with a resize. |

## Needs fixture discs

| Finding | What | What is needed |
|---|---|---|
| OPT-004 | Every data track is ripped as Mode 1, so Mode 2 discs (PSX, Video CD, CD-i) cannot be ripped. Also a feature (below). | Mode 2 Form 1 and Form 2 discs in a drive, plus their reference BIN/CUE. |
| OPT-015 | Enhanced CD (audio first, data in a second session). Parked. | Akumajou Dracula on the NAS (`USBODE-backup`) is the fixture. |
| OPT-020 | Any TOC read failure sends a CD down the DVD path. | A CD whose TOC read fails, such as a scratched or copy-protected disc. |
| BKP-009 | A staged `.zst` shorter than its partition is zero-padded, but its hash covers fewer bytes, with no warning. | A backup that reproduces it. |

## Deferred features

| Finding | Feature |
|---|---|
| OPT-004 | Mode 2 ripping: detect each track's format (cd-da-reader `detect_track_format`) and read Mode 2 tracks raw (`Mode2Raw`). |
| OPT-011 | Retries for DVD and Blu-ray reads, with the shrinking read size the CD path already uses. |
| OPT-014 | Real EDC/ECC for MODE1/2352 frames built from a 2048-byte image; today they carry zeros. |
| RBF-019 | Flattening a CHD diff into its parent keeps custom geometry and ident metadata (GDDD/IDNT), and its codecs and hunk size when none are given. Needs `compress_chd` to take source metadata from libchdman. |
| PAR-010 | Editing a GPT keeps each partition in its original slot instead of renumbering after a gap. Needs `part_tables::gpt` to keep empty slots. |
| FSX-006 | Seeking in a `.zst` partition without keeping every decompressed byte. Needs a seekable-zstd index. |
| (sample) | Apollo Domain/OS cartridge tapes: ANSI-labelled images (`VOL1` / `HDR1` / `UHL1`, owner `apollo`, 512-byte blocks) whose payload is a Domain/OS `wbak` backup (file ID `BACKUP`). Nothing reads ANSI tape labels or `wbak` yet. Samples on the NAS in `HP9000-400/hp9000433` (`019594-00{1,2,3}.CRTG_STD_SFW_*.ct.gz`, the SR10.4 standard software set). |
