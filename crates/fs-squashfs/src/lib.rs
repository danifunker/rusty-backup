//! SquashFS: read ([`squashfs`]), build ([`squashfs_write`]), edit by rebuilding
//! ([`squashfs_edit`]) and verify ([`squashfs_verify`]). Compressors: gzip, xz,
//! lzma, lzo (read only), lz4 and zstd (backend chosen by the `native-zstd` / `pure-zstd` feature). Also cramfs,
//! the older compressed read-only Linux filesystem: read ([`cramfs`]); and JFFS2, the flash
//! filesystem of routers and embedded boards: read ([`jffs2`]); its
//! successor UBIFS, bare or in a UBI image: read ([`ubifs`]); and EROFS: read ([`erofs`]).
//! Also ZFS, whose blocks use the same compressors: read, from one disk or one side of a mirror ([`zfs`]).

// `is_multiple_of` & co. come from disk-core's rust173 polyfill on 1.73; the real floor check is a 1.73 build.
#![allow(clippy::incompatible_msrv)]

pub mod cramfs;
pub mod erofs;
pub mod jffs2;
mod lzo;
pub mod squashfs;
pub mod squashfs_edit;
pub mod squashfs_verify;
pub mod squashfs_write;
mod ubi;
pub mod ubifs;
pub mod zfs;
mod zstd_compat;
