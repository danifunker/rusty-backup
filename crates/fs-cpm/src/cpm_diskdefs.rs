//! CP/M Disk Parameter Block (DPB) presets: MiSTer cores first, then other machines.
//!
//! Every CP/M filesystem implementation needs a DPB describing the
//! disk's geometry — without one, the directory location and allocation-
//! block size are unguessable. Real CP/M boots ship a DPB in their BIOS
//! and never expose it to the filesystem layer; we have to carry our
//! own registry (the cpmtools project does the same thing, calling it
//! `diskdefs`).
//!
//! The presets for other machines (Kaypro, Osborne, CP/M-86 and so on)
//! take their numbers from cpmtools' definitions and were checked against
//! disks cpmtools wrote, not against the real machines. Those whose layout
//! other sources dispute are read-only ([`Dpb::read_only_reason`]).
//!
//! Each MiSTer preset below is the DPB that the matching core's BIOS
//! uses, with provenance noted inline. The plan
//! ([`docs/mister_filesystem_implementation_plan.md`] §3.4 / §2.3)
//! mandates seeding these per-machine; if a new core surfaces, add a
//! preset here rather than passing magic numbers from a call site.
//!
//! Field semantics are the standard CP/M BIOS Disk Parameter Block:
//!
//! ```text
//! spt   records per track (128-B records)
//! bsh   block shift — block size = 128 << bsh
//! blm   block mask  = (block_size / 128) - 1
//! exm   extent mask — how many physical extents share one dir entry
//! dsm   number of allocation blocks - 1 (so total blocks = dsm + 1)
//! drm   number of directory entries - 1
//! al0   bitmap byte: blocks holding the directory (MSB = block 0)
//! al1   bitmap byte 2 (covers blocks 8..15)
//! cks   directory checksum size (for removable media tracking)
//! off   reserved track count at the start of the disk
//! psh   physical sector shift (1 byte; CP/M 3 only, optional)
//! phm   physical sector mask (1 byte; CP/M 3 only, optional)
//! ```

/// Parsed Disk Parameter Block — the on-DPB-record field shapes plus
/// derived fields the FS uses every-where.
#[derive(Debug, Clone, Copy)]
pub struct Dpb {
    pub name: &'static str,
    pub spt: u16,
    pub bsh: u8,
    pub blm: u8,
    pub exm: u8,
    pub dsm: u16,
    pub drm: u16,
    pub al0: u8,
    pub al1: u8,
    pub cks: u16,
    pub off: u16,
    pub psh: u8,
    pub phm: u8,
    /// Logical sector size in bytes (almost always 128 in CP/M 2.2
    /// images; some 3.0 disks have a non-128 phys sector layout that
    /// CP/M maps down to 128-B records via `psh`/`phm`).
    pub sector_size: u16,
    /// Tracks on the disk, for display; 0 where a preset spans several. Nothing checks against it.
    pub tracks: u16,
}

impl Dpb {
    pub const fn block_size(&self) -> usize {
        128usize << (self.bsh as usize)
    }

    /// Total addressable allocation blocks.
    pub const fn total_blocks(&self) -> u32 {
        self.dsm as u32 + 1
    }

    /// Why this preset is only read: no disk from a real machine has confirmed how its two sides are ordered.
    pub fn read_only_reason(&self) -> Option<&'static str> {
        matches!(self.name, "cpm86_320k" | "cpm86_720k" | "cpm86_1440k").then_some(
            "double-sided CP/M-86 disks are read-only: their track order is not confirmed",
        )
    }

    /// Maximum number of directory entries.
    pub const fn max_dir_entries(&self) -> u32 {
        self.drm as u32 + 1
    }

    /// Number of 128-B records per allocation block.
    pub const fn records_per_block(&self) -> u32 {
        self.blm as u32 + 1
    }

    /// Total disk capacity in bytes (data area only, excluding reserved
    /// tracks).
    pub const fn data_bytes(&self) -> u64 {
        self.total_blocks() as u64 * self.block_size() as u64
    }

    /// True if directory entries use 16-bit allocation block pointers
    /// (i.e. there are > 256 blocks). For ≤ 256 blocks, pointers are
    /// 8-bit. This drives how `parse_dir_entry` reads bytes 16..31.
    pub const fn uses_word_pointers(&self) -> bool {
        self.dsm >= 256
    }
}

/// Amstrad CPC 6128 system-format disk (CP/M Plus side, 9 sectors per
/// track of 512 B, single-sided 80-track but laid out double-density;
/// the BIOS skips the first 2 tracks for the boot sector). Default
/// for `.dsk` files dropped into `/media/fat/games/Amstrad/`.
pub const AMSTRAD_SYS: Dpb = Dpb {
    name: "amstrad_sys",
    spt: 36, // 9 phys × 512 / 128
    bsh: 3,
    blm: 7,
    exm: 0,
    dsm: 170,
    drm: 63,
    al0: 0xC0,
    al1: 0x00,
    cks: 16,
    off: 2,
    psh: 2,
    phm: 3,
    sector_size: 512,
    tracks: 40,
};

/// Amstrad CPC 6128 data-format disk (same geometry, no reserved
/// tracks — used for blank user disks).
pub const AMSTRAD_DATA: Dpb = Dpb {
    name: "amstrad_data",
    spt: 36,
    bsh: 3,
    blm: 7,
    exm: 0,
    dsm: 179,
    drm: 63,
    al0: 0xC0,
    al1: 0x00,
    cks: 16,
    off: 0,
    psh: 2,
    phm: 3,
    sector_size: 512,
    tracks: 40,
};

/// Amstrad PCW Format A — the dominant PCW floppy in TOSEC: single-sided
/// 40-track, 9 × 512 B sectors, 1 reserved (boot) track. Matches cpmtools'
/// `pcw` diskdef and libdsk `pcw180`. Used for app and system disks on the
/// original PCW 8256/8512 (the "CF2" 3" media). Format B (706 KB 80-track
/// double-sided) would be a separate preset once a fixture surfaces.
pub const AMSTRAD_PCW: Dpb = Dpb {
    name: "amstrad_pcw",
    spt: 36,
    bsh: 3,
    blm: 7,
    exm: 0,
    dsm: 174,
    drm: 63,
    al0: 0xC0,
    al1: 0x00,
    cks: 16,
    off: 1,
    psh: 2,
    phm: 3,
    sector_size: 512,
    tracks: 40,
};

/// Tatung Einstein 80T DS 10×512 — the canonical Einstein floppy.
pub const EINSTEIN: Dpb = Dpb {
    name: "einstein",
    spt: 40,
    bsh: 4,
    blm: 15,
    exm: 1,
    dsm: 199,
    drm: 127,
    al0: 0xC0,
    al1: 0x00,
    cks: 32,
    off: 2,
    psh: 2,
    phm: 3,
    sector_size: 512,
    tracks: 80,
};

/// Spectravideo SV-328 CP/M 80 KB SS 40-track (17 phys × 256 B).
pub const SVI328_CPM: Dpb = Dpb {
    name: "svi328_cpm",
    spt: 34,
    bsh: 4,
    blm: 15,
    exm: 1,
    dsm: 153,
    drm: 63,
    al0: 0xC0,
    al1: 0x00,
    cks: 16,
    off: 2,
    psh: 1,
    phm: 1,
    sector_size: 256,
    tracks: 40,
};

/// MITS Altair 8800 8" SSSD floppy — the original CP/M target. 26
/// sectors of 128 B, 77 tracks, first 2 reserved.
pub const ALTAIR_8IN: Dpb = Dpb {
    name: "altair_8in",
    spt: 26,
    bsh: 3,
    blm: 7,
    exm: 0,
    dsm: 242,
    drm: 63,
    al0: 0xC0,
    al1: 0x00,
    cks: 16,
    off: 2,
    psh: 0,
    phm: 0,
    sector_size: 128,
    tracks: 77,
};

/// IBM 3740 8" SSSD, the standard CP/M interchange floppy (cpmtools `ibm-3740`): the
/// `altair_8in` geometry with the BIOS's sector skew of 6 (see [`skew_table`]).
pub const IBM_3740: Dpb = Dpb {
    name: "ibm_3740",
    spt: 26,
    bsh: 3,
    blm: 7,
    exm: 0,
    dsm: 242,
    drm: 63,
    al0: 0xC0,
    al1: 0x00,
    cks: 16,
    off: 2,
    psh: 0,
    phm: 0,
    sector_size: 128,
    tracks: 77,
};

/// IBM 3740's sector skew: logical record `r` of a track is physical sector `TABLE[r]` (1-based).
const IBM_3740_SKEW: [u8; 26] = [
    1, 7, 13, 19, 25, 5, 11, 17, 23, 3, 9, 15, 21, 2, 8, 14, 20, 26, 6, 12, 18, 24, 4, 10, 16, 22,
];

/// The other skewed presets: the physical sector (1-based) that holds each logical one.
const SKEWS: &[(&str, &[u8])] = &[
    ("osborne_1_sd", &[1, 3, 5, 7, 9, 2, 4, 6, 8, 10]),
    ("osborne_4", &[1, 3, 5, 2, 4]),
    ("dec_rx50", &[1, 3, 5, 7, 9, 2, 4, 6, 8, 10]),
    ("microbee_40", &[2, 5, 8, 1, 4, 7, 10, 3, 6, 9]),
    ("dreamdisk_80", &[2, 5, 8, 1, 4, 7, 10, 3, 6, 9]),
    ("northstar_ssdd", &[1, 6, 2, 7, 3, 8, 4, 9, 5, 10]),
    ("northstar_dsdd", &[1, 6, 2, 7, 3, 8, 4, 9, 5, 10]),
    ("morrow_md3", &[1, 4, 2, 5, 3]),
    (
        "rml_380z",
        &[1, 4, 7, 10, 13, 16, 3, 6, 9, 12, 15, 2, 5, 8, 11, 14],
    ),
    (
        "timex_fdd3000",
        &[1, 6, 11, 16, 5, 10, 15, 4, 9, 14, 3, 8, 13, 2, 7, 12],
    ),
];

/// The sector translation a preset's BIOS applies to data tracks, in sectors of
/// [`Dpb::sector_size`] bytes, or `None` when they lie in order. Kept beside [`Dpb`] rather than in it so the struct stays as published.
pub fn skew_table(dpb: &Dpb) -> Option<&'static [u8]> {
    let table = if dpb.name == IBM_3740.name {
        &IBM_3740_SKEW[..]
    } else {
        SKEWS.iter().find(|s| s.0 == dpb.name)?.1
    };
    let sectors = usize::from(dpb.spt) * 128 / usize::from(dpb.sector_size);
    (table.len() == sectors).then_some(table)
}

/// Altair 8800 CF disk (Altair-Z80 era). Sectorized as 512 B in 8 MB
/// chunks; the MiSTer Altair8800 core supports IDE-style CF images.
pub const ALTAIR_CF: Dpb = Dpb {
    name: "altair_cf",
    spt: 64, // 8 phys × 512 / 128 — adjust per the CF size you boot with
    bsh: 4,
    blm: 15,
    exm: 0,
    dsm: 2047,
    drm: 1023,
    al0: 0xFF,
    al1: 0x00,
    cks: 0,
    off: 0,
    psh: 2,
    phm: 3,
    sector_size: 512,
    tracks: 0,
};

/// MultiComp standard SD card image (Grant Searle's project; MiSTer
/// MultiComp core defaults). 80 trk × 10 spt × 512 B, SS.
pub const MULTICOMP: Dpb = Dpb {
    name: "multicomp",
    spt: 40,
    bsh: 4,
    blm: 15,
    exm: 1,
    dsm: 199,
    drm: 127,
    al0: 0xC0,
    al1: 0x00,
    cks: 32,
    off: 2,
    psh: 2,
    phm: 3,
    sector_size: 512,
    tracks: 80,
};

/// ZX-Spectrum +3 / +3DOS — Amstrad data-format-compatible.
pub const ZX_PLUS3: Dpb = Dpb {
    name: "zxplus3",
    spt: 36,
    bsh: 3,
    blm: 7,
    exm: 0,
    dsm: 179,
    drm: 63,
    al0: 0xC0,
    al1: 0x00,
    cks: 16,
    off: 1,
    psh: 2,
    phm: 3,
    sector_size: 512,
    tracks: 40,
};

// The presets below take their numbers from cpmtools' `diskdefs` (which gathered them from each BIOS).

/// Kaypro II (and 2): 5.25" single-sided.
pub const KAYPRO_II: Dpb = Dpb {
    name: "kaypro_ii",
    spt: 40,
    bsh: 3,
    blm: 7,
    exm: 0,
    dsm: 194,
    drm: 63,
    al0: 0xF0,
    al1: 0x00,
    cks: 16,
    off: 1,
    psh: 2,
    phm: 3,
    sector_size: 512,
    tracks: 40,
};

/// Kaypro 4 / IV: 5.25" double-sided.
pub const KAYPRO_4: Dpb = Dpb {
    name: "kaypro_4",
    spt: 40,
    bsh: 4,
    blm: 15,
    exm: 1,
    dsm: 196,
    drm: 63,
    al0: 0xC0,
    al1: 0x00,
    cks: 16,
    off: 1,
    psh: 2,
    phm: 3,
    sector_size: 512,
    tracks: 80,
};

/// Osborne 1, double density.
pub const OSBORNE_1: Dpb = Dpb {
    name: "osborne_1",
    spt: 40,
    bsh: 3,
    blm: 7,
    exm: 0,
    dsm: 184,
    drm: 63,
    al0: 0xC0,
    al1: 0x00,
    cks: 16,
    off: 3,
    psh: 3,
    phm: 7,
    sector_size: 1024,
    tracks: 40,
};

/// Osborne 1, single density.
pub const OSBORNE_1_SD: Dpb = Dpb {
    name: "osborne_1_sd",
    spt: 20,
    bsh: 4,
    blm: 15,
    exm: 1,
    dsm: 45,
    drm: 63,
    al0: 0x80,
    al1: 0x00,
    cks: 16,
    off: 3,
    psh: 1,
    phm: 1,
    sector_size: 256,
    tracks: 40,
};

/// Osborne 4 / Vixen.
pub const OSBORNE_4: Dpb = Dpb {
    name: "osborne_4",
    spt: 40,
    bsh: 4,
    blm: 15,
    exm: 1,
    dsm: 194,
    drm: 127,
    al0: 0xC0,
    al1: 0x00,
    cks: 32,
    off: 2,
    psh: 3,
    phm: 7,
    sector_size: 1024,
    tracks: 80,
};

/// Epson QX-10, 400 KB.
pub const EPSON_QX10: Dpb = Dpb {
    name: "epson_qx10",
    spt: 80,
    bsh: 4,
    blm: 15,
    exm: 1,
    dsm: 189,
    drm: 127,
    al0: 0xC0,
    al1: 0x00,
    cks: 32,
    off: 2,
    psh: 2,
    phm: 3,
    sector_size: 512,
    tracks: 40,
};

/// DEC Rainbow and Professional, RX50.
pub const DEC_RX50: Dpb = Dpb {
    name: "dec_rx50",
    spt: 40,
    bsh: 4,
    blm: 15,
    exm: 1,
    dsm: 194,
    drm: 127,
    al0: 0xC0,
    al1: 0x00,
    cks: 32,
    off: 2,
    psh: 2,
    phm: 3,
    sector_size: 512,
    tracks: 80,
};

/// IBM PC CP/M-86, 160 KB.
pub const CPM86_160K: Dpb = Dpb {
    name: "cpm86_160k",
    spt: 32,
    bsh: 3,
    blm: 7,
    exm: 0,
    dsm: 155,
    drm: 63,
    al0: 0xC0,
    al1: 0x00,
    cks: 16,
    off: 1,
    psh: 2,
    phm: 3,
    sector_size: 512,
    tracks: 40,
};

/// IBM PC CP/M-86, 320 KB.
pub const CPM86_320K: Dpb = Dpb {
    name: "cpm86_320k",
    spt: 32,
    bsh: 4,
    blm: 15,
    exm: 1,
    dsm: 155,
    drm: 63,
    al0: 0x80,
    al1: 0x00,
    cks: 16,
    off: 2,
    psh: 2,
    phm: 3,
    sector_size: 512,
    tracks: 80,
};

/// CP/M-86, 720 KB.
pub const CPM86_720K: Dpb = Dpb {
    name: "cpm86_720k",
    spt: 36,
    bsh: 4,
    blm: 15,
    exm: 0,
    dsm: 354,
    drm: 255,
    al0: 0xF0,
    al1: 0x00,
    cks: 64,
    off: 2,
    psh: 2,
    phm: 3,
    sector_size: 512,
    tracks: 160,
};

/// CP/M-86, 1.44 MB.
pub const CPM86_1440K: Dpb = Dpb {
    name: "cpm86_1440k",
    spt: 72,
    bsh: 5,
    blm: 31,
    exm: 1,
    dsm: 354,
    drm: 255,
    al0: 0xC0,
    al1: 0x00,
    cks: 64,
    off: 2,
    psh: 2,
    phm: 3,
    sector_size: 512,
    tracks: 160,
};

/// Amstrad PCW 8512 / 9512 drive B, CF2DD.
pub const PCW_720K: Dpb = Dpb {
    name: "pcw_720k",
    spt: 36,
    bsh: 4,
    blm: 15,
    exm: 0,
    dsm: 356,
    drm: 255,
    al0: 0xF0,
    al1: 0x00,
    cks: 64,
    off: 1,
    psh: 2,
    phm: 3,
    sector_size: 512,
    tracks: 160,
};

/// Microbee and Dreamdisk, 40-track.
pub const MICROBEE_40: Dpb = Dpb {
    name: "microbee_40",
    spt: 40,
    bsh: 4,
    blm: 15,
    exm: 1,
    dsm: 194,
    drm: 127,
    al0: 0xC0,
    al1: 0x00,
    cks: 32,
    off: 2,
    psh: 2,
    phm: 3,
    sector_size: 512,
    tracks: 80,
};

/// Microbee Dreamdisk, 80-track.
pub const DREAMDISK_80: Dpb = Dpb {
    name: "dreamdisk_80",
    spt: 40,
    bsh: 4,
    blm: 15,
    exm: 0,
    dsm: 394,
    drm: 255,
    al0: 0xF0,
    al1: 0x00,
    cks: 64,
    off: 2,
    psh: 2,
    phm: 3,
    sector_size: 512,
    tracks: 160,
};

/// North Star Horizon, single-sided double density.
pub const NORTHSTAR_SSDD: Dpb = Dpb {
    name: "northstar_ssdd",
    spt: 40,
    bsh: 3,
    blm: 7,
    exm: 0,
    dsm: 164,
    drm: 63,
    al0: 0xC0,
    al1: 0x00,
    cks: 16,
    off: 2,
    psh: 2,
    phm: 3,
    sector_size: 512,
    tracks: 35,
};

/// North Star Horizon, double-sided double density.
pub const NORTHSTAR_DSDD: Dpb = Dpb {
    name: "northstar_dsdd",
    spt: 40,
    bsh: 4,
    blm: 15,
    exm: 1,
    dsm: 169,
    drm: 63,
    al0: 0x80,
    al1: 0x00,
    cks: 16,
    off: 2,
    psh: 2,
    phm: 3,
    sector_size: 512,
    tracks: 70,
};

/// Zenith Z-100, 160 KB.
pub const Z100_SSDD: Dpb = Dpb {
    name: "z100_ssdd",
    spt: 32,
    bsh: 3,
    blm: 7,
    exm: 0,
    dsm: 151,
    drm: 127,
    al0: 0xF0,
    al1: 0x00,
    cks: 32,
    off: 2,
    psh: 2,
    phm: 3,
    sector_size: 512,
    tracks: 40,
};

/// Zenith Z-100, 320 KB.
pub const Z100_DSDD: Dpb = Dpb {
    name: "z100_dsdd",
    spt: 32,
    bsh: 4,
    blm: 15,
    exm: 1,
    dsm: 155,
    drm: 255,
    al0: 0xF0,
    al1: 0x00,
    cks: 64,
    off: 2,
    psh: 2,
    phm: 3,
    sector_size: 512,
    tracks: 80,
};

/// Robotron 1715.
pub const ROBOTRON_1715: Dpb = Dpb {
    name: "robotron_1715",
    spt: 40,
    bsh: 3,
    blm: 7,
    exm: 0,
    dsm: 184,
    drm: 63,
    al0: 0xC0,
    al1: 0x00,
    cks: 16,
    off: 3,
    psh: 3,
    phm: 7,
    sector_size: 1024,
    tracks: 40,
};

/// Bondwell 12.
pub const BONDWELL_12: Dpb = Dpb {
    name: "bondwell_12",
    spt: 36,
    bsh: 4,
    blm: 15,
    exm: 1,
    dsm: 84,
    drm: 63,
    al0: 0x80,
    al1: 0x00,
    cks: 16,
    off: 2,
    psh: 1,
    phm: 1,
    sector_size: 256,
    tracks: 40,
};

/// Bondwell 14.
pub const BONDWELL_14: Dpb = Dpb {
    name: "bondwell_14",
    spt: 36,
    bsh: 4,
    blm: 15,
    exm: 1,
    dsm: 174,
    drm: 63,
    al0: 0x80,
    al1: 0x00,
    cks: 16,
    off: 2,
    psh: 1,
    phm: 1,
    sector_size: 256,
    tracks: 80,
};

/// Ampro Little Board, 48 tpi double-sided.
pub const AMPRO_400K: Dpb = Dpb {
    name: "ampro_400k",
    spt: 40,
    bsh: 4,
    blm: 15,
    exm: 1,
    dsm: 194,
    drm: 127,
    al0: 0xC0,
    al1: 0x00,
    cks: 32,
    off: 2,
    psh: 2,
    phm: 3,
    sector_size: 512,
    tracks: 80,
};

/// Ampro Little Board, 96 tpi double-sided.
pub const AMPRO_800K: Dpb = Dpb {
    name: "ampro_800k",
    spt: 40,
    bsh: 4,
    blm: 15,
    exm: 0,
    dsm: 394,
    drm: 255,
    al0: 0xF0,
    al1: 0x00,
    cks: 64,
    off: 2,
    psh: 3,
    phm: 7,
    sector_size: 1024,
    tracks: 160,
};

/// Morrow Micro Decision MD3.
pub const MORROW_MD3: Dpb = Dpb {
    name: "morrow_md3",
    spt: 40,
    bsh: 4,
    blm: 15,
    exm: 1,
    dsm: 194,
    drm: 127,
    al0: 0xC0,
    al1: 0x00,
    cks: 32,
    off: 2,
    psh: 3,
    phm: 7,
    sector_size: 1024,
    tracks: 80,
};

/// Visual 1050.
pub const VISUAL_1050: Dpb = Dpb {
    name: "visual_1050",
    spt: 40,
    bsh: 4,
    blm: 15,
    exm: 1,
    dsm: 194,
    drm: 127,
    al0: 0xC0,
    al1: 0x00,
    cks: 32,
    off: 2,
    psh: 2,
    phm: 3,
    sector_size: 512,
    tracks: 80,
};

/// Memotech MTX, type 03.
pub const MEMOTECH_03: Dpb = Dpb {
    name: "memotech_03",
    spt: 26,
    bsh: 4,
    blm: 15,
    exm: 1,
    dsm: 155,
    drm: 63,
    al0: 0x80,
    al1: 0x00,
    cks: 16,
    off: 2,
    psh: 0,
    phm: 0,
    sector_size: 128,
    tracks: 98,
};

/// Memotech MTX, type 07.
pub const MEMOTECH_07: Dpb = Dpb {
    name: "memotech_07",
    spt: 26,
    bsh: 4,
    blm: 15,
    exm: 0,
    dsm: 314,
    drm: 127,
    al0: 0xC0,
    al1: 0x00,
    cks: 32,
    off: 2,
    psh: 0,
    phm: 0,
    sector_size: 128,
    tracks: 196,
};

/// Research Machines 380Z, single density.
pub const RML_380Z: Dpb = Dpb {
    name: "rml_380z",
    spt: 16,
    bsh: 3,
    blm: 7,
    exm: 0,
    dsm: 73,
    drm: 63,
    al0: 0xC0,
    al1: 0x00,
    cks: 16,
    off: 3,
    psh: 0,
    phm: 0,
    sector_size: 128,
    tracks: 40,
};

/// Spectravideo SVI-707 drive.
pub const SVI_707: Dpb = Dpb {
    name: "svi_707",
    spt: 34,
    bsh: 4,
    blm: 15,
    exm: 1,
    dsm: 77,
    drm: 63,
    al0: 0x80,
    al1: 0x00,
    cks: 16,
    off: 3,
    psh: 1,
    phm: 1,
    sector_size: 256,
    tracks: 40,
};

/// Amstrad NC200 running cpmish.
pub const NC200: Dpb = Dpb {
    name: "nc200",
    spt: 72,
    bsh: 4,
    blm: 15,
    exm: 0,
    dsm: 350,
    drm: 127,
    al0: 0xC0,
    al1: 0x00,
    cks: 32,
    off: 2,
    psh: 2,
    phm: 3,
    sector_size: 512,
    tracks: 80,
};

/// P112 single-board computer.
pub const P112: Dpb = Dpb {
    name: "p112",
    spt: 72,
    bsh: 4,
    blm: 15,
    exm: 0,
    dsm: 710,
    drm: 255,
    al0: 0xF0,
    al1: 0x00,
    cks: 64,
    off: 2,
    psh: 2,
    phm: 3,
    sector_size: 512,
    tracks: 160,
};

/// Timex FDD 3000.
pub const TIMEX_FDD3000: Dpb = Dpb {
    name: "timex_fdd3000",
    spt: 32,
    bsh: 3,
    blm: 7,
    exm: 0,
    dsm: 151,
    drm: 127,
    al0: 0xF0,
    al1: 0x00,
    cks: 32,
    off: 2,
    psh: 1,
    phm: 1,
    sector_size: 256,
    tracks: 40,
};

/// Intel MDS, 8-inch double density.
pub const INTEL_MDS_DD: Dpb = Dpb {
    name: "intel_mds_dd",
    spt: 52,
    bsh: 4,
    blm: 15,
    exm: 1,
    dsm: 242,
    drm: 127,
    al0: 0xC0,
    al1: 0x00,
    cks: 32,
    off: 2,
    psh: 0,
    phm: 0,
    sector_size: 128,
    tracks: 77,
};

/// Vector-06C (and 06C.02) MicroDOS, a CP/M 2.2 relative: 5 sectors of 1 KB, up to 82 tracks.
/// From the disk tools of its emulator community; no disk written by the real system was checked.
pub const VECTOR_06C: Dpb = Dpb {
    name: "vector_06c",
    spt: 40,
    bsh: 4,
    blm: 15,
    exm: 0,
    dsm: 389,
    drm: 127,
    al0: 0xC0,
    al1: 0x00,
    cks: 32,
    off: 8,
    psh: 3,
    phm: 7,
    sector_size: 1024,
    tracks: 164,
};

/// All shipped presets, in the order a heuristic detector should try.
pub const ALL_PRESETS: &[Dpb] = &[
    AMSTRAD_DATA,
    AMSTRAD_SYS,
    AMSTRAD_PCW,
    EINSTEIN,
    SVI328_CPM,
    ALTAIR_8IN,
    IBM_3740,
    ALTAIR_CF,
    MULTICOMP,
    ZX_PLUS3,
    KAYPRO_II,
    KAYPRO_4,
    OSBORNE_1,
    OSBORNE_1_SD,
    OSBORNE_4,
    EPSON_QX10,
    DEC_RX50,
    CPM86_160K,
    CPM86_320K,
    CPM86_720K,
    CPM86_1440K,
    PCW_720K,
    MICROBEE_40,
    DREAMDISK_80,
    NORTHSTAR_SSDD,
    NORTHSTAR_DSDD,
    Z100_SSDD,
    Z100_DSDD,
    ROBOTRON_1715,
    BONDWELL_12,
    BONDWELL_14,
    AMPRO_400K,
    AMPRO_800K,
    MORROW_MD3,
    VISUAL_1050,
    MEMOTECH_03,
    MEMOTECH_07,
    RML_380Z,
    SVI_707,
    NC200,
    P112,
    TIMEX_FDD3000,
    INTEL_MDS_DD,
    VECTOR_06C,
];

/// Look up a preset by name. Returns `None` if the name is unknown.
pub fn preset_by_name(name: &str) -> Option<&'static Dpb> {
    ALL_PRESETS
        .iter()
        .find(|d| d.name.eq_ignore_ascii_case(name))
}

#[cfg(test)]
mod tests {
    use super::*;

    #[test]
    fn all_presets_have_sane_field_relationships() {
        for d in ALL_PRESETS {
            // blm = (block_size / 128) - 1
            assert_eq!(
                d.blm as u32 + 1,
                d.block_size() as u32 / 128,
                "preset {} BLM mismatches BSH",
                d.name
            );
            // block size must be a power of two between 128 and 16384.
            let bs = d.block_size();
            assert!(
                (128..=16384).contains(&bs) && bs.is_power_of_two(),
                "preset {} has weird block size {bs}",
                d.name
            );
            // dsm + 1 must be > 0.
            assert!(d.total_blocks() > 0, "preset {} has 0 total blocks", d.name);
        }
    }

    #[test]
    fn preset_lookup_round_trip() {
        for d in ALL_PRESETS {
            let looked = preset_by_name(d.name).expect("lookup");
            assert_eq!(looked.name, d.name);
        }
        assert!(preset_by_name("nonexistent").is_none());
    }
}
