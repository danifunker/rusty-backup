//! Unix-family filesystems, each behind its own Cargo feature.
//!
//! | Feature | Modules | Filesystem |
//! |---|---|---|
//! | `ext` | [`ext`], [`ext_csum`], [`ext_format`], [`ext_fsck`] | ext2 / ext3 / ext4: read, edit, create, check |
//! | `ufs` | [`ufs`], [`ufs_format`], [`ufs_fsck`], [`ufs_resize`] | UFS1 / UFS2 / 4.3BSD FFS, either endianness: read, edit, create, check, grow |
//! | `efs` | [`efs`], [`efs_fsck`], [`efs_resize`], [`efs_v1`], [`efs_v1_fsck`], [`efs_v1_resize`] | SGI EFS (IRIX) and the IRIS 3000 EFS v1: read, edit, check, resize |
//! | `jfs` | [`jfs`], [`jfs_fsck`], [`jfs1`] | JFS2 (Linux / OS/2 / AIX 5): read, edit, check; AIX JFS1, read-only |
//! | `btrfs` | [`btrfs`] | btrfs, read-only |
//! | `reiserfs` | [`reiserfs`] | ReiserFS 3.5 / 3.6, read-only |
//! | `vxfs` | [`vxfs`], [`vxfs_edit`] | Veritas VxFS (HP-UX, UnixWare): read, edit |
//! | `minix` | [`minix`], [`minix_fsck`] | Minix V1 / V2 / V3: read, edit, create, check |
//! | `early-linux` | [`early_linux`] | the original Linux extfs (1992) and xiafs (1993): read-only |
//! | `f2fs` | [`f2fs`] | F2FS: read-only |
//! | `nilfs2` | [`nilfs2`] | NILFS2, newest checkpoint: read-only |
//! | `ocfs2` | [`ocfs2`] | OCFS2 (Oracle cluster filesystem): read-only |
//! | `omfs` | [`omfs`] | OMFS (Rio Karma, ReplayTV): read-only |
//! | `gfs2` | [`gfs2`] | GFS2: read-only |
//! | `romfs` | [`romfs`] | Linux romfs (`-rom1fs-`): read-only |
//! | `uwbfs` | [`uwbfs`] | UnixWare / SCO boot filesystem: read-only |
//! | `sysv` | [`sysv`] | System V (68000, x86) and 68000 Xenix (UniPlus, Lisa Xenix): read-only |
//! | `bfs` | [`bfs`], [`bfs_fsck`], [`bfs_write`], [`bfs_resize`] | BeOS / Haiku BFS: read, edit, create, check, resize |
//! | `ofs` | [`ofs`], [`ofs_fsck`], [`ofs_write`] | the old BeOS fs (BeBox prototypes, DR8 and earlier): read, edit, check. Off by default; pulls in `fs-mac` with no features, for the Mac type / creator codes |

// `is_multiple_of` & co. come from disk-core's rust173 polyfill on 1.73; the real floor check is a 1.73 build.
#![allow(clippy::incompatible_msrv)]

#[cfg(feature = "bfs")]
pub mod bfs;
#[cfg(feature = "bfs")]
pub mod bfs_fsck;
#[cfg(feature = "bfs")]
pub mod bfs_resize;
#[cfg(feature = "bfs")]
pub mod bfs_write;
#[cfg(feature = "btrfs")]
pub mod btrfs;
#[cfg(feature = "early-linux")]
pub mod early_linux;
#[cfg(feature = "efs")]
pub mod efs;
#[cfg(feature = "efs")]
pub mod efs_fsck;
#[cfg(feature = "efs")]
pub mod efs_resize;
#[cfg(feature = "efs")]
pub mod efs_v1;
#[cfg(feature = "efs")]
pub mod efs_v1_fsck;
#[cfg(feature = "efs")]
pub mod efs_v1_resize;
#[cfg(feature = "ext")]
pub mod ext;
#[cfg(feature = "ext")]
pub mod ext_csum;
#[cfg(feature = "ext")]
pub mod ext_format;
#[cfg(feature = "ext")]
pub mod ext_fsck;
#[cfg(feature = "ext")]
mod ext_journal;
#[cfg(feature = "f2fs")]
pub mod f2fs;
#[cfg(feature = "gfs2")]
pub mod gfs2;
#[cfg(feature = "jfs")]
pub mod jfs;
#[cfg(feature = "jfs")]
pub mod jfs1;
#[cfg(feature = "jfs")]
pub mod jfs1_trim;
#[cfg(feature = "jfs")]
pub mod jfs_fsck;
#[cfg(feature = "minix")]
pub mod minix;
#[cfg(feature = "minix")]
pub mod minix_fsck;
#[cfg(feature = "nilfs2")]
pub mod nilfs2;
#[cfg(feature = "ocfs2")]
pub mod ocfs2;
#[cfg(feature = "ofs")]
pub mod ofs;
#[cfg(feature = "ofs")]
pub mod ofs_fsck;
#[cfg(feature = "ofs")]
pub mod ofs_write;
#[cfg(feature = "omfs")]
pub mod omfs;
#[cfg(feature = "reiserfs")]
pub mod reiserfs;
#[cfg(feature = "romfs")]
pub mod romfs;
#[cfg(feature = "sysv")]
pub mod sysv;
#[cfg(feature = "ufs")]
pub mod ufs;
#[cfg(feature = "ufs")]
pub mod ufs_format;
#[cfg(feature = "ufs")]
pub mod ufs_fsck;
#[cfg(feature = "ufs")]
pub mod ufs_resize;
pub mod unix_common;
#[cfg(feature = "uwbfs")]
pub mod uwbfs;
#[cfg(feature = "vxfs")]
pub mod vxfs;
#[cfg(feature = "vxfs")]
pub mod vxfs_edit;
