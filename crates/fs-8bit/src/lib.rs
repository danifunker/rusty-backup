//! Filesystems of 8-bit home computers, each behind its own Cargo feature.
//!
//! Every filesystem implements [`disk_core::filesystem::Filesystem`] (and
//! [`disk_core::filesystem::EditableFilesystem`] where writing is supported).
//!
//! | Feature | Module | Filesystem |
//! |---|---|---|
//! | `acorn` | [`dfs`], [`adfs_oldmap`] | Acorn DFS (BBC Micro); the ADFS old map (S/M/L/D) |
//! | `adam` | [`adam`] | Coleco Adam EOS: read-only |
//! | `andos` | [`andos`] | ANDOS (Elektronika BK) |
//! | `atari-dos` | [`atari_dos`], [`sparta`] | Atari DOS 2.0S / 2.5; SpartaDOS, MyDOS and double-density DOS 2 (read-only) |
//! | `bk` | [`bkdos`] | Elektronika BK MicroDOS / MKDOS / NORD: read-only |
//! | `cbm` | [`cbm`] | Commodore DOS (1541 / 1571 / 1581 / 8050 / 8250) |
//! | `coco` | [`rsdos`], [`dragondos`] | Color Computer RS-DOS, DragonDOS |
//! | `isis` | [`isis`] | Intel ISIS-II (MDS / Intellec): read-only |
//! | `n88` | [`n88`] | NEC N88-BASIC (PC-8801 / PC-9801): read-only |
//! | `lif` | [`lif`] | HP LIF (Logical Interchange Format): HP-UX / PA-RISC boot areas, HP 9000 media |
//! | `oric` | [`oric`], [`sedoric`] | Oric Jasmin; Sedoric (read-only) |
//! | `os9` | [`os9`] | OS-9 / NitrOS-9 RBF (pulls in `coco`) |
//! | `qdos` | [`qdos`], [`qdos_mdv`] | Sinclair QL: QXL.WIN hard-disk volumes; Microdrive `.mdv` detection |
//! | `ti99` | [`ti99`] | TI-99/4A |
//! | `sam` | [`samdos`] | SAM Coupe SAMDOS / MasterDOS and +D disks: read-only |
//! | `sharpmz` | [`sharpmz`] | Sharp MZ-80B / 700 / 800 / 2000 Disk BASIC: read-only |
//! | `spectrum` | [`microdrive`], [`opus`] | ZX Microdrive `.mdr`; Opus Discovery: read-only |
//! | `thomson` | [`thomson`] | Thomson TO / MO: read-only |
//! | `trdos` | [`trdos`], [`scl`] | TR-DOS (ZX Spectrum Beta Disk); `.scl` archives (read-only) |
//! | `trsdos` | [`trsdos`] | TRS-80 TRSDOS 2 / 6, LDOS, NEWDOS/80: read-only |
//! | `vtech` | [`vzdos`] | VTech Laser 200 / 310 (VZ-200 / VZ-300): read-only |

// `is_multiple_of` & co. come from disk-core's rust173 polyfill on 1.73; the real floor check is a 1.73 build.
#![allow(clippy::incompatible_msrv)]

#[cfg(feature = "adam")]
pub mod adam;
#[cfg(feature = "acorn")]
pub mod adfs_oldmap;
#[cfg(feature = "andos")]
pub mod andos;
#[cfg(feature = "atari-dos")]
pub mod atari_dos;
#[cfg(feature = "bk")]
pub mod bkdos;
#[cfg(any(
    feature = "adam",
    feature = "atari-dos",
    feature = "bk",
    feature = "isis",
    feature = "n88",
    feature = "oric",
    feature = "sam",
    feature = "sharpmz",
    feature = "spectrum",
    feature = "thomson",
    feature = "trdos",
    feature = "trsdos",
    feature = "vtech"
))]
mod catalog;
#[cfg(feature = "cbm")]
pub mod cbm;
#[cfg(any(feature = "coco", feature = "atari-dos", feature = "trdos"))]
mod common;
#[cfg(feature = "acorn")]
pub mod dfs;
#[cfg(feature = "coco")]
pub mod dragondos;
#[cfg(feature = "isis")]
pub mod isis;
#[cfg(feature = "lif")]
pub mod lif;
#[cfg(feature = "spectrum")]
pub mod microdrive;
#[cfg(feature = "n88")]
pub mod n88;
#[cfg(feature = "spectrum")]
pub mod opus;
#[cfg(feature = "oric")]
pub mod oric;
#[cfg(feature = "os9")]
pub mod os9;
#[cfg(feature = "qdos")]
pub mod qdos;
#[cfg(feature = "qdos")]
pub mod qdos_mdv;
#[cfg(feature = "coco")]
pub mod rsdos;
#[cfg(feature = "sam")]
pub mod samdos;
#[cfg(feature = "trdos")]
pub mod scl;
#[cfg(feature = "oric")]
pub mod sedoric;
#[cfg(feature = "sharpmz")]
pub mod sharpmz;
#[cfg(feature = "atari-dos")]
pub mod sparta;
#[cfg(feature = "thomson")]
pub mod thomson;
#[cfg(feature = "ti99")]
pub mod ti99;
#[cfg(feature = "trdos")]
pub mod trdos;
#[cfg(feature = "trsdos")]
pub mod trsdos;
#[cfg(feature = "vtech")]
pub mod vzdos;
