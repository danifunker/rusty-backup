//! Typed names for what [`crate::fs::detect_filesystem_type`] finds: each kind keeps the token
//! the app has always used, a name for people, and the family crate that reads it.

/// The crate family that reads a filesystem, so a caller can tell which one it needs.
#[derive(Debug, Clone, Copy, PartialEq, Eq, Hash)]
pub enum Family {
    /// `fs-pc`: FAT, exFAT, NTFS, FATX, Human68k.
    Pc,
    /// `fs-hpfs` (GPL-2.0-only) reads it; this crate only recognises it.
    Hpfs,
    /// `fs-unix`: ext, UFS, EFS, JFS, VxFS, BFS and the other Unix filesystems.
    Unix,
    /// `fs-xfs`.
    Xfs,
    /// `fs-mac`: MFS, HFS, HFS+, Lisa.
    Mac,
    /// `fs-apfs`.
    Apfs,
    /// `fs-amiga`: AFFS, PFS3, SFS (the last two named by the RDB DosType, not found by probing).
    Amiga,
    /// `fs-apple2`: ProDOS, Apple DOS 3.3, UCSD p-System.
    Apple2,
    /// `fs-8bit`: the 8-bit and home-computer floppy formats.
    EightBit,
    /// `fs-adfs` (GPL-2.0-only) reads it; this crate only recognises it.
    Adfs,
    /// `fs-qnx` and `qnx2fs`.
    Qnx,
    /// `fs-squashfs`: SquashFS, cramfs, EROFS, JFFS2, UBIFS, ZFS.
    Squashfs,
    /// `fs-dec`: Files-11 ODS, AdvFS, RT-11.
    Dec,
    /// `fs-fep`: the Symbolics FEP file system.
    Fep,
    /// `dsk-tape`: Sun QIC, SIMH and dump(8) tapes.
    Tape,
}

impl Family {
    /// The crate that reads this family.
    pub fn crate_name(self) -> &'static str {
        match self {
            Family::Pc => "fs-pc",
            Family::Hpfs => "fs-hpfs",
            Family::Unix => "fs-unix",
            Family::Xfs => "fs-xfs",
            Family::Mac => "fs-mac",
            Family::Apfs => "fs-apfs",
            Family::Amiga => "fs-amiga",
            Family::Apple2 => "fs-apple2",
            Family::EightBit => "fs-8bit",
            Family::Adfs => "fs-adfs",
            Family::Qnx => "fs-qnx",
            Family::Squashfs => "fs-squashfs",
            Family::Dec => "fs-dec",
            Family::Fep => "fs-fep",
            Family::Tape => "dsk-tape",
        }
    }
}

macro_rules! kinds {
    ($($v:ident, $tok:literal, $name:literal, $fam:ident;)*) => {
        /// A filesystem detection can name. [`FsKind::Unknown`] is anything it cannot.
        #[derive(Debug, Clone, Copy, PartialEq, Eq, Hash)]
        pub enum FsKind {
            $(#[doc = $name] $v,)*
            /// Nothing detection recognises.
            Unknown,
        }

        impl FsKind {
            /// Every kind, `Unknown` last.
            pub const ALL: &'static [FsKind] = &[$(FsKind::$v,)* FsKind::Unknown];

            /// The token the app's routing matches on, as `detect_filesystem_type` returns it.
            pub fn token(self) -> &'static str {
                match self {
                    $(FsKind::$v => $tok,)*
                    FsKind::Unknown => "unknown",
                }
            }

            /// The kind a token names; [`FsKind::Unknown`] for one this crate does not know.
            pub fn from_token(token: &str) -> FsKind {
                match token {
                    $($tok => FsKind::$v,)*
                    _ => FsKind::Unknown,
                }
            }

            /// A name for people, as the app's messages use it.
            pub fn display_name(self) -> &'static str {
                match self {
                    $(FsKind::$v => $name,)*
                    FsKind::Unknown => "an unsupported filesystem",
                }
            }

            /// The family crate that reads it; `None` for [`FsKind::Unknown`].
            pub fn family(self) -> Option<Family> {
                match self {
                    $(FsKind::$v => Some(Family::$fam),)*
                    FsKind::Unknown => None,
                }
            }
        }
    };
}

kinds! {
    Fat, "fat", "FAT", Pc;
    Ntfs, "ntfs", "NTFS", Pc;
    Exfat, "exfat", "exFAT", Pc;
    Fatx, "fatx", "FATX", Pc;
    Human68k, "human68k", "Human68k", Pc;
    Hpfs, "hpfs", "HPFS", Hpfs;
    Ext, "ext", "ext2/3/4", Unix;
    Extfs, "extfs", "extfs (1992 Linux)", Unix;
    Xiafs, "xiafs", "Xia (1993 Linux)", Unix;
    Minix, "minix", "Minix", Unix;
    Btrfs, "btrfs", "btrfs", Unix;
    Reiserfs, "reiserfs", "ReiserFS", Unix;
    Ufs, "ufs", "UFS", Unix;
    Efs, "efs", "SGI EFS", Unix;
    EfsV1, "efs_v1", "SGI EFS v1", Unix;
    Jfs, "jfs", "JFS", Unix;
    Jfs1, "jfs1", "AIX JFS", Unix;
    Vxfs, "vxfs", "VxFS", Unix;
    Bfs, "bfs", "BFS (BeOS)", Unix;
    Ofs, "ofs", "BeOS OFS", Unix;
    Sysv, "sysv", "System V / Xenix", Unix;
    Uwbfs, "uwbfs", "UnixWare BFS", Unix;
    Omfs, "omfs", "OMFS", Unix;
    Ocfs2, "ocfs2", "OCFS2", Unix;
    F2fs, "f2fs", "F2FS", Unix;
    Nilfs2, "nilfs2", "NILFS2", Unix;
    Gfs2, "gfs2", "GFS2", Unix;
    Romfs, "romfs", "romfs", Unix;
    Xfs, "xfs", "XFS", Xfs;
    Mfs, "mfs", "MFS", Mac;
    Hfs, "hfs", "HFS", Mac;
    Hfsplus, "hfsplus", "HFS+", Mac;
    Profile, "profile", "Lisa ProFile", Mac;
    Apfs, "apfs", "APFS", Apfs;
    Affs, "affs", "AFFS", Amiga;
    Pfs3, "pfs3", "PFS3", Amiga;
    Sfs, "sfs", "SFS", Amiga;
    Prodos, "prodos", "ProDOS", Apple2;
    AppleDos33, "applesdos33", "Apple DOS 3.3", Apple2;
    Ucsd, "ucsd", "UCSD p-System", Apple2;
    CbmDos, "cbmdos", "CBM DOS", EightBit;
    AtariDos, "ataridos", "Atari DOS", EightBit;
    DragonDos, "dragondos", "DragonDOS", EightBit;
    AcornDfs, "acorndfs", "Acorn DFS", EightBit;
    Os9, "os9", "OS-9 RBF", EightBit;
    RsDos, "rsdos", "RS-DOS", EightBit;
    TrDos, "trdos", "TR-DOS", EightBit;
    TrDosScl, "TR-DOS SCL", "TR-DOS SCL", EightBit;
    Ti99, "ti99", "TI-99/4A", EightBit;
    Qdos, "qdos", "QDOS", EightBit;
    QdosMdv, "qdos_mdv", "QDOS microdrive", EightBit;
    ZxMicrodrive, "ZX Microdrive", "ZX Microdrive", EightBit;
    Andos, "andos", "ANDOS", EightBit;
    OricJasmin, "oric_jasmin", "Oric Jasmin", EightBit;
    Sedoric, "Sedoric", "Sedoric", EightBit;
    IsisII, "ISIS-II", "ISIS-II", EightBit;
    VzDos, "VZ-DOS", "VZ-DOS", EightBit;
    SharpMz, "Sharp MZ", "Sharp MZ", EightBit;
    BkMicroDos, "BK MicroDOS", "BK MicroDOS", EightBit;
    ThomsonDos, "Thomson DOS", "Thomson DOS", EightBit;
    OpusDiscovery, "Opus Discovery", "Opus Discovery", EightBit;
    AdamEos, "Adam EOS", "Adam EOS", EightBit;
    Trsdos, "TRSDOS", "TRSDOS", EightBit;
    Samdos, "SAMDOS", "SAMDOS", EightBit;
    N88Basic, "N88-BASIC", "N88-BASIC", EightBit;
    SpartaDos, "SpartaDOS", "SpartaDOS", EightBit;
    MyDos, "MyDOS", "MyDOS", EightBit;
    Adfs, "adfs", "ADFS", Adfs;
    Qnx2, "qnx2", "QNX 2", Qnx;
    Qnx4, "qnx4", "QNX 4", Qnx;
    Qnx6, "qnx6", "QNX 6", Qnx;
    Squashfs, "squashfs", "SquashFS", Squashfs;
    Cramfs, "cramfs", "cramfs", Squashfs;
    Erofs, "erofs", "EROFS", Squashfs;
    Jffs2, "jffs2", "JFFS2", Squashfs;
    Ubifs, "ubifs", "UBI / UBIFS", Squashfs;
    Zfs, "ZFS", "ZFS", Squashfs;
    Ods, "ods", "Files-11 ODS", Dec;
    Advfs, "advfs", "AdvFS", Dec;
    Rt11, "rt11", "RT-11", Dec;
    Fep, "fep", "Symbolics FEP", Fep;
    Sun2Tape, "sun2tape", "Sun QIC tape", Tape;
    SimhTape, "SIMH tape", "SIMH tape", Tape;
    Dump, "dump", "dump(8) tape", Tape;
}

/// True for AmigaDOS Fast/Original File System DosType tags (`DOS\0`..`DOS\7`).
/// PFS / SFS share the DosType-string convention but route to different
/// modules and are intentionally excluded here.
pub fn is_amiga_dos_type(s: &str) -> bool {
    let bytes = s.as_bytes();
    bytes.len() == 5 && &bytes[0..4] == b"DOS\\" && matches!(bytes[4], b'0'..=b'7')
}

/// True for Professional File System 3 (PFS3) DosType tags. The on-disk
/// format is identical for all three: `PFS\3` (classic), `PDS\3` (modern
/// pfs3-aio), and `muFS` (multi-user PFS3, RDB type `muAF` / `muPF`).
pub fn is_amiga_pfs3_type(s: &str) -> bool {
    matches!(s, "PFS\\3" | "PDS\\3" | "muFS")
}

/// True for Smart File System (SFS) DosType tags: `SFS\0` (original) and
/// `SFS\2` (newer journal format). Both share the same on-disk
/// structures for read.
pub fn is_amiga_sfs_type(s: &str) -> bool {
    matches!(s, "SFS\\0" | "SFS\\2")
}

impl FsKind {
    /// The kind an Amiga RDB partition's DosType names: `DOS\0`..`DOS\7`, PFS3 or SFS.
    pub fn from_amiga_dos_type(s: &str) -> Option<FsKind> {
        if is_amiga_dos_type(s) {
            Some(FsKind::Affs)
        } else if is_amiga_pfs3_type(s) {
            Some(FsKind::Pfs3)
        } else if is_amiga_sfs_type(s) {
            Some(FsKind::Sfs)
        } else {
            None
        }
    }
}

#[cfg(test)]
mod tests {
    use super::*;

    #[test]
    fn every_token_round_trips_and_is_unique() {
        let mut seen = std::collections::HashSet::new();
        for &k in FsKind::ALL {
            assert_eq!(FsKind::from_token(k.token()), k, "{k:?}");
            assert!(seen.insert(k.token()), "{} twice", k.token());
        }
        assert_eq!(FsKind::from_token("no such thing"), FsKind::Unknown);
    }

    #[test]
    fn every_token_detection_returns_has_a_kind() {
        let src = include_str!("fs.rs");
        for piece in src.split("return \"").skip(1) {
            let tok = &piece[..piece.find('"').unwrap()];
            assert!(
                tok == "unknown" || FsKind::from_token(tok) != FsKind::Unknown,
                "{tok}"
            );
        }
    }

    #[test]
    fn every_kind_but_unknown_has_a_family() {
        for &k in FsKind::ALL {
            assert_eq!(k.family().is_none(), k == FsKind::Unknown, "{k:?}");
        }
    }
}
