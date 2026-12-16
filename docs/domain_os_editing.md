# Editing Apollo Domain/OS volumes

`crates/fs-apollo/src/domain/write.rs` creates, deletes and renames files,
directories and soft links on an SR10 logical volume. This page has the layout
rules it follows. They come from the volumes the SR10.4 kernel writes, and
match the apollofs notes (project-phoebus/apollofs, BSD) for 1 KB volumes.
Every multi-byte field is big-endian; block numbers are relative to the LV
label (LV block 0) unless they say *physical*.

## Block geometry

| | 1 KB volumes (SCSI) | 4 KB volumes (HP 9000/400, DN5500) |
|---|---|---|
| VTOCE | 0x150 bytes, 3 a block | 0x1D0 bytes, 8 a block |
| direct page pointers | 32 | 64 |
| pointers per map block | 256 | 1024 |
| hash buckets per bucket block | 4 | 16 |
| BAT bits per block | 8192 | 32768 |
| directory page | 1024 bytes | 4096 bytes |

Every structural block ends with a magic word at B-8 and its own LV block
number at B-4: VTOCE blocks `FEDCA984`, bucket blocks `FEDCA985`.

## Block headers

On disks behind a header-keeping controller (ESDI and ANSI Winchesters;
MAME's `.awd`) every 1024-byte sector sits behind a 32-byte header, and every
sector of a block carries the same one:

| Offset | Field |
|---|---|
| 0x00 | owner UID (8 bytes) |
| 0x08 | page within the owner |
| 0x0C | clockh when written |
| 0x10 | system-type word |
| 0x1C | physical block number |

| Block | Owner | Page | System type |
|---|---|---|---|
| file data | object UID | page index | 0 |
| directory page | directory UID | B-tree page number | `systype << 16` (1, or 2 for `/`) |
| file map, level 1 | object UID | first page it maps (32 / 64) | `1 << 24` |
| file map, level 2 root | object UID | direct + one map's worth | `2 << 24` |
| VTOCE block | `0x202.0` | its LV block number | 0 |
| bucket block | `0x204.0` | its LV block number | 0 |
| BAT block | `0x203.0` | its LV block number | 0 |
| LV label | `0x201.0` | 0 (the alternate: its LV block number) | 0 |

## LV label and BAT

- BAT header: blocks represented 0x2C, free count 0x30, first BAT block 0x34,
  first block it covers 0x38 (11: the label and sysboot sit before it).
- A **set** BAT bit is a **free** block, counted from the least significant
  bit of each big-endian longword.
- Partitions (zones): count 0xFC, start 0xFE, size 0x100; entry i at
  0x108 + 8i holds the zone's free count, then a status byte and the zone's
  chain of VTOCE blocks with free slots (24 bits). A block before `start` is in
  zone 0, otherwise in zone `(b - start) / size`.
- Every allocation and free moves the label's free count and its zone's.
- The label is copied to the alternate in the LV's last block
  (`first + represented - 1`) when that block holds a copy already.
- The editor refuses a volume whose salvage flag (0xCE) is set, whose label
  version is not 1, or whose VTOC hash type is not 2.

## VTOC

- Hash type 2: `x = hi << 1 | lo >> 31`, bucket `((x >> 16) ^ (x & 0xFFFF)) %
  size` (size at 0x4E); bucket blocks come from the extents at 0x64.
- A bucket is 0xF8 bytes: next block and bucket index, then 20 slots of
  `{UID, VTOCX}`; VTOCX 0 is an empty slot. A full chain links an overflow
  bucket from the label's current overflow block (0xA0, index 0xA4); 0x50
  counts the overflow blocks.
- A VTOCE block starts with the next block of its zone's chain and its count
  of entries in use. A new entry comes from the hint's zone when that zone
  has an eighth of its blocks free, else from the first zone (searched outward
  from the middle) marked for VTOCEs, else the emptiest. A block that fills up
  leaves the chain; one that gets a free slot back joins it. VTOCE blocks are
  never returned to the BAT.

## VTOCE

New objects: byte 0 = 1, system type 0 (file) or 1 (directory), flags
`0x9000`, a fresh UID, type `unstruct` (0x321) for files and nil for
directories, the four times, the parent's UID at 0x3C, user.none.none with
rights `1F 1F 1F 0F` at 0x48, reference count 1. Blocks used (0x18) counts
data pages and map blocks.

A directory's reference count is 1 plus its subdirectories, so a new or
deleted subdirectory moves its parent's count. SALVOL checks this.

## Directories

A changed directory is written again from its sorted entry list:

- everything fits beside the `"\0"` sentinel: one leaf root page;
- otherwise leaves filled to 7/8, chained by their next-page word, under an
  interior root (`0x4005`) whose first entry is named `"\0"`, with more
  interior levels when the root overflows (8 at most). Every page of a
  multi-page directory carries the same fresh stamp UID.

Page 0 keeps its root area (the default protections). A new subdirectory
copies its parent's. Entries are 4-byte aligned and packed down from the end
of the page; the index table lists them in name order (unsigned bytes).

## When an edit fails

- **Running out of space:** the blocks an edit needs are counted before
  anything is written, so the edit stops with the volume untouched.
- **Other failures before the parent is rewritten:** a later failure (a source
  that ends early, say) gives back the VTOCE slot and puts the label and BAT
  back as they were.
- **Delete:** the name goes first and the blocks are freed after it. A failure
  in between can only leak the object (SALVOL finds it); it can never leave a
  name for freed blocks. Every block is checked before any is freed.
- **Unreadable directories:** a directory with pages or entries that can't be
  read isn't rewritten, as that would drop what couldn't be read.

## Times

The Apollo clock counts 4 µs ticks from 1980 in 48 bits, so it ends in
September 2015. New objects are stamped with the volume's last recorded time
(the newest of the label's times), and UIDs start after the newest UID this
node has on the volume.

## Not done

- `uasc` (Unix text) files are not created: the meaning of one word of their
  32-byte stream header is unknown. New files are `unstruct`.
- Hard-link entries (type 3) are kept but can't be removed; a file whose
  reference count is above 1 is not deleted.
- Names are stored as given and compared byte for byte; `.` and `..` are
  refused. All the checks used lower-case names, so how Domain/OS treats a
  name differing only in case from an existing one hasn't been tested.
- Objects that would need a third file-map level (over about 64 MiB on 1 KB
  volumes, 4 GiB on 4 KB ones) are refused.

## How it was checked

On an SR10.4 volume made by invol on MAME's DSP5500 (4 KB blocks, block
headers), three rounds of edits were checked:

1. rusty-backup made a directory tree with files of 43 bytes, 300 KB and
   5.5 MB, deleted one file and renamed another. Then:
   - Offline SALVOL (`-v -a`) found the expected object, directory and
     file-map counts, and adjusted no reference counts.
   - Domain/OS listed and read the files.
2. Domain/OS copied, created, renamed and deleted files. rusty-backup read
   its copies back byte-identical, then edited the volume again, including a
   300-entry directory that splits into 5 pages. SALVOL was clean again.
3. Domain/OS inserted into and deleted from that directory, and rusty-backup
   edited it once more. SALVOL was clean again.

SALVOL also reports 5 to 7 blocks marked in use that no object owns, on the
unedited volume as well: they come from the install.
