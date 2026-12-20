# Output Formats Module (`src/rbformats/`)

Compress/decompress handlers for backup output formats, plus disk reconstruction for restore and VHD export.

**Where the code lives (crate split, `docs/crate_split_plan.md`):** the container formats have moved into crates: `dsk-apple` (DC42, 2IMG, WOZ, MOOF, DART), `dsk-dmg` (DMG, NDIF, sparseimage), `dsk-floppy` (the `containers/` decoders), `dsk-flux` (`flux/`), `dsk-vm` (VMDK, QCOW2, the VHD format half, `sparse`) and `dsk-ghost` (GHO). The app imports them by crate path. `rbformats/vhd.rs` keeps the VHD *export*, and `containers/mod.rs` keeps detection and dispatch. Backup output, reconstruction, CHD, IMZ, `zip_disk`, NeXT MO, ICON HD and `cbk` stay in the app.

## Architecture

- **`mod.rs`** — Orchestration functions (`compress_partition`, `decompress_to_writer`, `reconstruct_disk_from_backup`) and shared utilities (`SplitWriter`, `write_zeros`, `is_all_zeros`, `output_path`, `file_name`, `CHUNK_SIZE`).
- **`vhd.rs`** — VHD format: Fixed (`build_vhd_footer`, `export_whole_disk_vhd`, `export_partition_vhd`) and Dynamic/sparse (`DynamicVhdReader`, `export_whole_disk_vhd_dynamic`). Shared: `vhd_chs_geometry`, `vhd_checksum`, `VHD_COOKIE`.
- **`sparse.rs`** — Shared sparse-allocation bookkeeping (`SparseAllocator`, `is_zero_unit`) reused by dynamic VHD (and later QCOW2, VMDK sparse).
- **`qcow2.rs`** — QCOW2: `Qcow2Reader` (v2/v3, read + in-place allocate-on-write edit) and `export_qcow2` (writes v3 with `refcount_order = 4`, single-file, uncompressed clusters). Self-referential refcount-block sizing keeps `qemu-img check` clean; the editor grows L2 tables + refcount blocks on demand and reuses free host clusters before extending the file.
- **`vmdk.rs`** — VMDK descriptor disks: `VmdkFlatReader` (parses the ASCII descriptor, concatenates `FLAT`/`ZERO` extents from `monolithicFlat` / `twoGbMaxExtentFlat` and hosted `SPARSE` extents from `twoGbMaxExtentSparse`, each at its own size; `open_rw` writes through them for in-place edits; refuses snapshot deltas), `descriptor_for_extent` (a `-sNNN.vmdk` piece opens as its whole disk), `export_vmdk_flat` (writes a single-extent `monolithicFlat`: `<base>.vmdk` descriptor + `<base>-flat.vmdk` raw extent). Sparse VMDKs (`KDMV` magic) detected by the flat reader are rejected with a precise message.
- **`vmdk_sparse.rs`** — VMDK sparse (`monolithicSparse`): `VmdkSparseReader` parses the binary `KDMV` `SparseExtentHeader`, loads the grain directory into RAM, lazily reads grain tables with a single-entry LRU (mirrors `Qcow2Reader`'s L2 cache and `ChdReader`'s hunk cache), and serves `Read + Seek` over the virtual disk; unallocated grains read as zeros. Also implements `Read + Write + Seek` allocate-on-write — writes into an unallocated grain append a fresh grain at EOF, set the GT entry on disk + in RAM, bump `host_end`. `export_vmdk_sparse` streams a whole-disk source into a single self-contained `monolithicSparse` file: header @ sector 0, embedded descriptor, GD, GTs, grain data; non-zero grains allocated on demand via `SparseAllocator`, zero grains omitted. Compressed / marker (`streamOptimized`) variants are detected and rejected — they're not seekable.
- **`chd.rs`** — CHD (MAME) format via the in-process `libchdman-rs` crate: `compress_chd`, `compress_chd_dvd`, `ChdReader`, `CdCookedReader`.
- **`zstd.rs`** — Zstd streaming compression: `compress_zstd`.
- **`raw.rs`** — Raw streaming with optional file splitting and sparse zero-skipping: `stream_with_split`.
- **`imz.rs`** — WinImage IMZ (`.imz`) read-only convert-from. `materialize_imz_to_temp` unwraps the ZIP-wrapped floppy image (`.ima` / `.img`) into a fresh `tempfile::TempDir` and returns the temp path + guard. Password-protected entries (legacy ZipCrypto) are detected via `ZipFile::encrypted()` and rejected with a precise error. Wired through `gui::prepare_disk_image_path` so the GUI file-pick flow handles `.imz` uniformly with `.adz`/`.hdz`; downstream detection treats the materialized file as Raw.
- **`gho.rs`** — Norton Ghost (`.gho` / `.ghs`) read-only convert-from. `materialize_gho_to_temp` decodes **SECTOR-mode** (raw sector-by-sector) backups — including multi-file span sets — to a raw disk image in a tempdir (None / zlib / Fast-LZ compression), wired through `gui::prepare_disk_image_path` alongside `.imz`/`.adz`/`.hdz`. `discover_gho_span_set` + `SpanReader` handle three corpus naming patterns: stem-prefix `.GHS` siblings (with 8.3 truncation), hyphenated stem-prefix, and `.GHO.NNN` numeric suffix; the user can pick the primary OR any span sibling and the whole chain decodes as one continuous stream. The container header, record-stream parser, and Fast-LZ decoder are clean-room ports from the MIT-licensed `nyarime/gho`. **File-aware** ("truncated full backup") mode is supported via `GhoReader` (FAT record-stream + NTFS GHPR reconstruction). **Password-protected** backups decrypt transparently — pass a password to `GhoReader::open_with_password` / `materialize_gho_to_temp_with_password`; the cipher was reverse-engineered from `ghostexp.exe` (see `docs/gho_password.md`). File-aware and uncompressed-SECTOR images are encrypted and decrypt on read; compressed-SECTOR images are stored unencrypted by Ghost 11.5 (the password is still verified).

- **`export.rs`** - Whole-image export (`rb-cli convert`, GUI export). A source the image detector sees as raw but the read layer decodes (flux captures, floppy containers, a padded ICON disk) is exported as what `model::source_reader::open_read` presents, not as the file's own bytes; before this, `convert` copied such files byte-for-byte.
- **`icon_hd.rs`** - Unisys ICON / LEXICON hard-disk images. `IconHd` presents the drive's own geometry when the header block's heads / total blocks and the file length say the image is head-padded (an MFM reader that writes 8 heads per cylinder, e.g. a 6-head ST-251 stored as 820 x 8 x 17), and remaps bad-block-table entries `{bad, replacement}` (a bad block of 0 is unused). It sits in the plain-image read path (CLI, GUI browse) and in `open_container_rw`, so edits land on the real heads too. Header and BBT offsets are in the module's `//!` header.
- **`flux/`** - Flux-level and raw-cell disk captures, decoded **read-only** to a flat sector image. Layers are kept apart so capture formats and encodings slot in independently (see `flux/mod.rs`):
  - capture formats, each producing `FluxTrack`s: `kryoflux.rs` (KryoFlux stream sets), `scp.rs` (SuperCard Pro, Greaseweazle's native format), `hfe.rs` (HxC HFE v1 and v3, cells turned into intervals), `a2r.rs` (Applesauce A2R v2 `STRM` / v3 `RWCP`, every timing capture of a track joined), `mfm_emu.rs` (David Gesswein's MFM reader/emulator `.emu` captures of ST-506 hard disks; only the Intel iSBC 214 sector format used by ICON / LEXICON drives is decoded, others are refused by name; tracks are decoded one at a time into a temp file);
  - encodings: `mfm.rs` (IBM MFM, with a phase-tracking PLL), `fm.rs` (IBM FM, including Acorn DFS records numbered from 0) and `amiga.rs` (AmigaDOS MFM), picked automatically by probing a few tracks for the most clean sectors;
  - `decode_disk` lays sectors out by their ID's cylinder and record and the side the capture read them from (ICON IDs say head F0h / F2h; the decode records a note Inspect shows). When no copy of a sector passes CRC, a byte vote of three or more copies is kept only if its CRC holds; otherwise the sector is zero-filled, named in a CLI warning and listed in the GUI Inspect tab ("Unreadable sectors (N)" with LBAs).
  - Checked against Greaseweazle `gw convert` output (ICON, Amiga ADF, Acorn DFS: byte-identical to the originals) and a real ST-251 `.emu` (byte-identical to its sector dump). GCR (Apple / Commodore) from flux is not implemented.

## Available Formats

| Format | Extension | Compression | Splitting | Notes |
|--------|-----------|-------------|-----------|-------|
| Raw    | `.raw`    | None        | Yes       | Supports sparse zero-skipping |
| VHD (Fixed)   | `.vhd` | None  | No        | Raw data + 512-byte footer |
| VHD (Dynamic) | `.vhd` | None  | No        | Sparse: BAT + per-block bitmap; all-zero blocks omitted |
| QCOW2         | `.qcow2` | None | No       | Read (v2 + v3) + write (v3 uncompressed). Sparse: zero clusters omitted. `qemu-img check` clean. |
| VMDK (Flat)   | `.vmdk` | None | No       | Read (`monolithicFlat` / `twoGbMaxExtentFlat`, FLAT + ZERO extents). Write: `monolithicFlat` — descriptor + sibling `-flat.vmdk` raw extent. |
| VMDK (Sparse) | `.vmdk` | None | No       | Read + write + in-place edit (`monolithicSparse`, `KDMV` magic). Two-level grain map; zero grains omitted on write, allocate-on-write for edits. |
| WinImage IMZ  | `.imz` | ZIP/Deflate | No  | Read-only convert-from (decode-to-temp). Password-protected archives rejected with a clear error. |
| Norton Ghost  | `.gho` / `.ghs` | None / zlib / Fast-LZ | Yes (auto-discover) | Read-only convert-from (decode-to-temp). SECTOR-mode (raw) only; file-aware reconstruction + password not yet supported. Multi-file span sets auto-discovered + concatenated. |
| Zstd   | `.zst`    | Zstd level 3 | Yes (post-hoc) | Good compression ratio |
| CHD    | `.chd`    | MAME CHD    | Yes (post-hoc) | Native via `libchdman-rs` (no external tool) |

## DMG (UDIF) reader — big-endian caveat

`dmg.rs` is a read-only source-container reader (not a backup output). It
decodes UDIF blocks of type raw/UDRW, zlib (UDZO), bzip2 (UDBZ), ADC (UDCO),
LZFSE (ULFO), and LZMA/xz (ULMO) into a `Read + Seek` virtual disk.

The two newest codecs differ in big-endian safety, which matters only if
rusty-backup is ever *run on* a big-endian host (e.g. a PowerPC G5 on Debian's
`powerpc`/`ppc64` big-endian port — not the little-endian `ppc64el`). The
decode always runs on the machine executing rusty-backup, never on the vintage
box being imaged.

- **ULMO / LZMA (`lzma-rs`)** — big-endian safe. The crate declares
  `#![forbid(unsafe_code)]` and reads every field through explicit
  `byteorder` little/big tags, so decode is correct on any host endianness.
- **ULFO / LZFSE (`lzfse_rust`)** — big-endian **unverified**. The crate uses
  `unsafe` native-endian reads (`read_unaligned::<u32>()`,
  `usize::from_ne_bytes`) whose big-endian correctness is unproven and almost
  certainly untested upstream; ULFO decode could silently produce wrong bytes
  there. Verified only on little-endian (x86 / arm64 / ppc64el).

Both crates are left ungated today (every CI target is little-endian). If we
target a big-endian host, gate `lzfse_rust` behind a Cargo feature (so a
big-endian build can drop just that crate while keeping ULMO and the other DMG
codecs) and round-trip-test ULFO on that host against an `hdiutil`-produced
fixture before trusting it.

## Other Apple source-container readers

These are read-only source-container readers (like `dmg.rs`), not backup
outputs. They decode a wrapped image into a `Read + Seek` flat disk that flows
through the normal partition / filesystem detection.

- **`dmg_crypto.rs` — encrypted disk images (`encrcdsa` v2).** AES-128/256
  per-image encryption (Apple "FileVault 1", 10.5+ and still produced by
  `hdiutil create -encryption`). Passphrase → `PBKDF2-HMAC-SHA1` → CBC unwrap of
  the volume-key blob (AES-192 on modern macOS, 3DES on older images; strip
  PKCS#7 + `CKIE\0`) → per-512-byte-block `AES-CBC` with an `HMAC-SHA1(be32(n))`
  IV. Verified end-to-end (payload round-trip) against `hdiutil` AES-128 and
  AES-256 images. Wired into the password-carrying source path
  (`source_reader::open_peeled_read_with_entry`); password-less paths get a
  clear "provide the password" error instead of a cryptic MBR failure.

  > **Note — vintage relevance.** Per-image encryption is uncommon in classic
  > Mac preservation (it's a modern security feature; its heaviest real use is
  > iOS firmware and personal vaults). It's supported here so an old encrypted
  > `.dmg` a user still holds the passphrase for can be opened offline and
  > cross-machine, with no Apple ID / Secure-Enclave dependency. The 3DES
  > key-wrap path (the truly old images) is wired but has **not** been verified
  > against a real vintage sample — modern `hdiutil` wraps with AES-192 even for
  > AES-128 volumes, so we have no 3DES fixture yet.

- **`sparseimage.rs` — Apple sparse images (`.sparseimage`, UDSP).** A growable
  single file (Mac OS X 10.3+) storing only written 1 MiB bands via a `sprs`
  band map; unallocated bands read as zeros. Verified byte-exact against
  `hdiutil` images. Handles up to ~1 GiB of *written* data (the in-header band
  map addresses ≤ 1008 physical bands); larger images use a band-index
  continuation scheme that returns a clear error rather than a misread.

- **`ndif.rs` — NDIF / self-mounting images (`.smi`).** The pre-UDIF Disk Copy 6
  format (Mac OS 8/9): data-fork chunks described by a `bcem` block map in the
  resource fork. Delivered through a fork carrier (MacBinary `.smi.bin`,
  AppleDouble, or a native resource fork); `model/source_reader` decodes the
  carrier and reconstructs the flat image (gated on `bcem`, so a plain `.bin`
  raw image is never touched). Zero / raw / ADC chunks are decoded (verified
  against a real Disk First Aid 8.6.1 SMI); the RLE (0x81), LZH (0x82), KenCode
  (0x80), and StuffIt (0xF0) chunk codecs are recognized and reported with a
  clear per-codec error — they await real sample images that use them (KenCode
  is undocumented and needs reverse-engineering).

- **`next_mo.rs` — NeXT magneto-optical media (`.od`).** The 256 MB Canon MO
  cartridge of the NeXT Computer, as Previous stores it: the **raw media**, not
  the drive's user data. Each 1296-byte physical sector is a 36 x 36 byte array
  — rows 0..31 carry 32 data bytes each in columns 0..31, columns 32..35 hold
  each row's cross-interleaved Reed-Solomon(36,32) code and rows 32..35 hold
  each column's — so the user data is `raw[i*36 .. i*36+32]` for `i` in 0..32.
  Two further offsets separate the file from a NeXT disk label:

  - **Origin.** The image begins at the drive's track 4096; the kernel's
    logical block 0 is at track 4149, 848 sectors in. Everything before that is
    erased media (`0xFF`).
  - **Alternate groups.** The `od` *driver*, not the drive, does the bad-block
    sparing, from the label's own `d_ag_size` / `d_ag_alts` / `d_ag_off`: the
    data area past the front porch is cut into `d_ag_size`-sector groups and
    the `d_ag_alts` sectors at `d_ag_off` into each are spares that logical
    addressing skips. This one is a trap — read the image linearly and the
    label, the primary superblock and the root directory are all still correct,
    so the volume *lists*; only the cylinder groups past the first drift by 8
    sectors, and `fsck` reports tens of thousands of orphan inodes.

  Writing regenerates both ECC passes; the encoder is verified byte-for-byte
  against real NeXTSTEP 0.8 media (473 of 473 ECC-bearing sectors in a random
  sample; the rest were erased). Media written with the controller's ECC
  disabled carries `0xFF` in the ECC bytes and is read back unchanged, since
  reads never consult the code.

## How to Add a New Output Format

1. Create `src/rbformats/myformat.rs` with a compression function:
   ```rust
   pub(crate) fn compress_myformat(
       reader: &mut impl Read,
       output_base: &Path,
       split_size: Option<u64>,
       progress_cb: &mut impl FnMut(u64),
       cancel_check: &impl Fn() -> bool,
   ) -> Result<Vec<String>>
   ```

2. Add a decompression path in `decompress_to_writer()` in `mod.rs` (match on `compression_type` string from metadata).

3. Add a variant to the `CompressionType` enum in `backup/mod.rs` with `as_str()` and `file_extension()` methods.

4. Add routing case in `compress_partition()` in `mod.rs`.

5. Add `pub mod myformat;` to `rbformats/mod.rs`.

## Conventions

- All compression functions return `Vec<String>` of output filenames (relative to the backup folder).
- All functions accept `progress_cb` (called with bytes read from source) and `cancel_check` (returns `true` to abort).
- Shared utilities: `SplitWriter` for file splitting, `write_zeros` for gap filling, `output_path` for consistent naming, `CHUNK_SIZE` (256 KB) for I/O buffers.
