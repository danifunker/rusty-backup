# fs-squashfs

SquashFS 4.0 (the Linux kernel's read-only compressed filesystem, found in live CDs, AppImages and router firmware):

- **read:** files, directories, symlinks, devices, extended attributes, fragments
- **build:** write a complete image from an in-memory tree, the way `mksquashfs` does
- **edit:** create, delete and rename through the `disk-core` editing trait; the image is rebuilt on sync, keeping unchanged files byte for byte
- **verify:** a full structural traversal (SquashFS has no checksums, so this is not an fsck)

Also **EROFS**, the read-only filesystem of Android system images and container layers: read only, uncompressed data (inline tails and whole blocks); compressed and chunk-based files are refused per file.

Also **ZFS**, whose blocks use the same compressors: read only, from a pool on one disk or one side of a mirror. Snapshots, encrypted datasets and RAID-Z are not read.

Also **JFFS2**, the flash filesystem of routers and embedded boards: read only, in either byte order, with zlib, LZO, rtime and uncompressed nodes (LZMA and rubin are refused per file).

Also **UBIFS**, its successor on NAND, bare or inside a **UBI** image: read only, with LZO, zlib, zstd and uncompressed data and journal replay (encrypted files are refused).

Also **cramfs**, the older compressed read-only Linux filesystem (initrds, embedded and router firmware): read only, in either byte order, at any page size from 4 to 64 KiB, with holes and a 512-byte boot pad.

Compressors: gzip, xz, lzma and lz4, plus zstd through either the C libzstd (`native-zstd`, default) or a pure-Rust, bit-exact port (`pure-zstd`). LZO images are read, not written.

Implements the `disk-core` filesystem traits. Builds on Rust 1.73 and later. Part of [rusty-backup](https://github.com/danifunker/rusty-backup).

MIT licensed.
