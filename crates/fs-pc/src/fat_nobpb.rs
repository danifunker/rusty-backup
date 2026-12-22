//! FAT floppies with no usable BPB: infer the geometry and synthesize a boot sector to open them with.
//!
//! DOS 1.x disks carry no BPB at all. Their geometry is inferred in three rounds: the image size and
//! the media byte at the head of both FATs pick the candidates, identical FAT copies narrow them,
//! then the root-directory area tells apart geometries that differ only in root size: a bigger root
//! wins when its extra entries are all unused, otherwise the smallest root does (table order on ties). Zenith Z-100 disks keep a partial BPB at 0x04 and Apricot disks one
//! at 0x50; Acorn DOS 800K (BBC Master 512) and Victor 9000 disks have none and are recognised by
//! their FAT signatures.
//!
//! The detection order and the geometry table follow TotalImage's `FatFactory.cs` and
//! `FloppyGeometry.cs` (MIT; see `THIRD_PARTY_NOTICES.md`), with four changes: the 180K entry uses
//! two FAT sectors (one cannot hold its 351 clusters), the 500K 8" entry is dropped (its 6-sector
//! FAT cannot hold 992 clusters, and no real disk was at hand to settle it), MSX 1DD (single-sided
//! 360K) is added, and a
//! root whose extra entries are in use falls back to the smaller root instead of to table order, so
//! an 86-DOS 1232K disk with files is not read with the PC-98 root size.
//! Every candidate also has to show a FAT signature (media byte, `FF FF`) before it is accepted,
//! because this probe also runs as the last step of superfloppy detection.
//!
//! The synthesized boot sector lives only in memory: nothing here writes it to the disk.

use std::io::{Read, Seek, SeekFrom};

/// One known floppy FAT format: physical geometry plus the FAT layout DOS gives it.
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub struct FloppyFatGeometry {
    pub name: &'static str,
    pub sides: u8,
    pub tracks: u8,
    pub sectors_per_track: u8,
    pub bytes_per_sector: u16,
    pub media: u8,
    pub sectors_per_cluster: u8,
    pub num_fats: u8,
    pub sectors_per_fat: u16,
    pub root_entries: u16,
    pub reserved_sectors: u16,
}

impl FloppyFatGeometry {
    pub fn total_sectors(&self) -> u32 {
        u32::from(self.sides) * u32::from(self.tracks) * u32::from(self.sectors_per_track)
    }

    pub fn image_bytes(&self) -> u64 {
        u64::from(self.total_sectors()) * u64::from(self.bytes_per_sector)
    }

    fn bps(&self) -> u64 {
        u64::from(self.bytes_per_sector)
    }

    fn fat_start(&self) -> u64 {
        u64::from(self.reserved_sectors) * self.bps()
    }

    fn fat_bytes(&self) -> u64 {
        u64::from(self.sectors_per_fat) * self.bps()
    }

    fn root_start(&self) -> u64 {
        self.fat_start() + u64::from(self.num_fats) * self.fat_bytes()
    }
}

#[allow(clippy::too_many_arguments)]
const fn geom(
    name: &'static str,
    sides: u8,
    tracks: u8,
    sectors_per_track: u8,
    bytes_per_sector: u16,
    media: u8,
    sectors_per_cluster: u8,
    num_fats: u8,
    sectors_per_fat: u16,
    root_entries: u16,
    reserved_sectors: u16,
) -> FloppyFatGeometry {
    FloppyFatGeometry {
        name,
        sides,
        tracks,
        sectors_per_track,
        bytes_per_sector,
        media,
        sectors_per_cluster,
        num_fats,
        sectors_per_fat,
        root_entries,
        reserved_sectors,
    }
}

/// Fixed-geometry floppy formats, in tie-break order (the last round picks the first match).
pub const KNOWN_FLOPPY_GEOMETRIES: &[FloppyFatGeometry] = &[
    geom(
        "87.5 KiB 8\" (86-DOS NorthStar)",
        1,
        35,
        10,
        256,
        0xFE,
        1,
        2,
        2,
        64,
        30,
    ),
    geom(
        "90 KiB 8\" (86-DOS Cromemco)",
        1,
        40,
        18,
        128,
        0xFE,
        2,
        2,
        4,
        64,
        54,
    ),
    geom(
        "160 KiB 5.25\" (DOS 1.0)",
        1,
        40,
        8,
        512,
        0xFE,
        1,
        2,
        1,
        64,
        1,
    ),
    geom("180 KiB 5.25\"", 1, 40, 9, 512, 0xFC, 1, 2, 2, 64, 1),
    geom("250 KiB 8\" (MS-DOS)", 1, 77, 26, 128, 0xFE, 4, 2, 6, 68, 1),
    geom(
        "250 KiB 8\" (86-DOS)",
        1,
        77,
        26,
        128,
        0xFE,
        4,
        2,
        6,
        64,
        52,
    ),
    geom(
        "280 KiB 3.5\" (CDI DOT)",
        1,
        70,
        8,
        512,
        0xF8,
        2,
        2,
        1,
        64,
        1,
    ),
    geom(
        "320 KiB 5.25\" (DOS 1.1)",
        2,
        40,
        8,
        512,
        0xFF,
        2,
        2,
        1,
        112,
        1,
    ),
    geom("360 KiB 5.25\"", 2, 40, 9, 512, 0xFD, 2, 2, 2, 112, 1),
    geom(
        "360 KiB 3.5\" (MSX 1DD)",
        1,
        80,
        9,
        512,
        0xF8,
        2,
        2,
        2,
        112,
        1,
    ),
    geom(
        "400 KiB 5.25\" (Alphatronic PC-16)",
        2,
        40,
        5,
        1024,
        0xFF,
        2,
        2,
        1,
        128,
        1,
    ),
    geom("640 KiB", 2, 80, 8, 512, 0xFB, 2, 2, 2, 112, 1),
    geom("616 KiB 8\"", 1, 77, 8, 1024, 0xFE, 1, 2, 1, 96, 1),
    geom(
        "720 KiB 5.25\" (Tandy 2000)",
        2,
        80,
        9,
        512,
        0xFD,
        4,
        2,
        2,
        112,
        1,
    ),
    geom(
        "720 KiB 5.25\" (Siemens PC-D)",
        2,
        80,
        9,
        512,
        0xF9,
        4,
        2,
        2,
        144,
        1,
    ),
    geom("720 KiB 3.5\"", 2, 80, 9, 512, 0xF9, 2, 2, 3, 112, 1),
    geom(
        "800 KiB 5.25\" (Eagle 1600)",
        2,
        80,
        5,
        1024,
        0xFD,
        1,
        2,
        2,
        320,
        1,
    ),
    geom("1200 KiB 5.25\"", 2, 80, 15, 512, 0xF9, 1, 2, 7, 224, 1),
    geom("1232 KiB (PC-98)", 2, 77, 8, 1024, 0xFE, 1, 2, 2, 192, 1),
    geom(
        "1232 KiB 8\" (86-DOS)",
        2,
        77,
        8,
        1024,
        0xFE,
        1,
        2,
        2,
        128,
        1,
    ),
    geom("1440 KiB 3.5\"", 2, 80, 18, 512, 0xF0, 1, 2, 9, 224, 1),
    geom(
        "1680 KiB 3.5\" (DMF, 1 KiB clusters)",
        2,
        80,
        21,
        512,
        0xF0,
        2,
        2,
        5,
        16,
        1,
    ),
    geom(
        "1680 KiB 3.5\" (DMF, 2 KiB clusters)",
        2,
        80,
        21,
        512,
        0xF0,
        4,
        2,
        3,
        16,
        1,
    ),
    geom("1722 KiB 3.5\"", 2, 82, 21, 512, 0xF0, 1, 2, 10, 224, 1),
    geom("2880 KiB 3.5\"", 2, 80, 36, 512, 0xF0, 2, 2, 9, 240, 1),
];

const ACORN_800K_BYTES: u64 = 819_200;
const VICTOR_SS_BYTES: u64 = 626_688;
const VICTOR_DS_BYTES: u64 = 1_224_192;

/// A boot sector synthesized for a volume whose own BPB is missing or off the standard offset.
#[derive(Debug, Clone)]
pub struct InferredBpb {
    /// What the volume was recognised as, e.g. `"160 KiB 5.25\" (DOS 1.0)"`.
    pub source: &'static str,
    /// A 512-byte boot sector with a standard BPB at 0x0B, for `FatFilesystem` to parse.
    pub boot_sector: [u8; 512],
    /// Another layout fits as well, so writing could land in the wrong place.
    pub ambiguous: bool,
}

/// Fields of a DOS 2.0 BPB, enough to lay out a FAT12 volume.
#[derive(Debug, Clone, Copy)]
struct Bpb {
    bytes_per_sector: u16,
    sectors_per_cluster: u8,
    reserved_sectors: u16,
    num_fats: u8,
    root_entries: u16,
    total_sectors: u16,
    media: u8,
    sectors_per_fat: u16,
    sectors_per_track: u16,
    heads: u16,
}

impl Bpb {
    fn from_geometry(g: &FloppyFatGeometry) -> Self {
        Self {
            bytes_per_sector: g.bytes_per_sector,
            sectors_per_cluster: g.sectors_per_cluster,
            reserved_sectors: g.reserved_sectors,
            num_fats: g.num_fats,
            root_entries: g.root_entries,
            total_sectors: g.total_sectors() as u16,
            media: g.media,
            sectors_per_fat: g.sectors_per_fat,
            sectors_per_track: u16::from(g.sectors_per_track),
            heads: u16::from(g.sides),
        }
    }

    /// The 13 bytes every BPB variant shares, starting at `at`.
    fn parse_common(sector: &[u8], at: usize) -> Self {
        let u16_at = |o: usize| u16::from_le_bytes([sector[at + o], sector[at + o + 1]]);
        Self {
            bytes_per_sector: u16_at(0),
            sectors_per_cluster: sector[at + 2],
            reserved_sectors: u16_at(3),
            num_fats: sector[at + 5],
            root_entries: u16_at(6),
            total_sectors: u16_at(8),
            media: sector[at + 10],
            sectors_per_fat: u16_at(11),
            sectors_per_track: 0,
            heads: 0,
        }
    }

    fn plausible(&self, image_len: u64) -> bool {
        matches!(self.bytes_per_sector, 128 | 256 | 512 | 1024)
            && self.sectors_per_cluster != 0
            && self.sectors_per_cluster.is_power_of_two()
            && matches!(self.num_fats, 1 | 2)
            && self.root_entries != 0
            && self.total_sectors != 0
            && self.sectors_per_fat != 0
            && (self.media == 0xF0 || self.media >= 0xF8)
            && u64::from(self.total_sectors) * u64::from(self.bytes_per_sector) <= image_len
    }

    fn boot_sector(&self) -> [u8; 512] {
        let mut s = [0u8; 512];
        // A JMP keeps `has_fat_boot_start` happy; the label field reads as "no label".
        s[0..3].copy_from_slice(&[0xEB, 0xFE, 0x90]);
        s[3..11].copy_from_slice(b"NOBPB   ");
        s[11..13].copy_from_slice(&self.bytes_per_sector.to_le_bytes());
        s[13] = self.sectors_per_cluster;
        s[14..16].copy_from_slice(&self.reserved_sectors.to_le_bytes());
        s[16] = self.num_fats;
        s[17..19].copy_from_slice(&self.root_entries.to_le_bytes());
        s[19..21].copy_from_slice(&self.total_sectors.to_le_bytes());
        s[21] = self.media;
        s[22..24].copy_from_slice(&self.sectors_per_fat.to_le_bytes());
        s[24..26].copy_from_slice(&self.sectors_per_track.to_le_bytes());
        s[26..28].copy_from_slice(&self.heads.to_le_bytes());
        s[43..54].copy_from_slice(b"NO NAME    ");
        s[510] = 0x55;
        s[511] = 0xAA;
        s
    }
}

/// Infer a BPB for the FAT volume at `partition_offset`, or `None` if nothing here looks like one.
pub fn infer_bpb<R: Read + Seek>(reader: &mut R, partition_offset: u64) -> Option<InferredBpb> {
    let result = infer_inner(reader, partition_offset);
    let _ = reader.seek(SeekFrom::Start(partition_offset));
    result
}

fn infer_inner<R: Read + Seek>(reader: &mut R, base: u64) -> Option<InferredBpb> {
    let end = reader.seek(SeekFrom::End(0)).ok()?;
    let image_len = end.checked_sub(base)?;
    if image_len < 512 {
        return None;
    }
    let sector0 = read_at(reader, base, 512)?;

    // Acorn DOS 800K: no boot sector, the single FAT starts at byte 0.
    if image_len == ACORN_800K_BYTES && sector0[0..3] == [0xFD, 0xFF, 0xFF] {
        let bpb = Bpb {
            bytes_per_sector: 1024,
            sectors_per_cluster: 1,
            reserved_sectors: 0,
            num_fats: 1,
            root_entries: 192,
            total_sectors: 800,
            media: 0xFD,
            sectors_per_fat: 2,
            sectors_per_track: 5,
            heads: 2,
        };
        return Some(inferred("800 KiB (Acorn DOS, BBC Master 512)", &bpb));
    }

    if let Some(found) = victor_9000(reader, base, image_len) {
        return Some(found);
    }

    // Zenith Z-100 keeps a partial BPB at 0x04 with no media byte or FAT size for its two formats.
    let mut z100 = Bpb::parse_common(&sector0, 0x04);
    z100.heads = 2;
    match z100.total_sectors {
        640 => {
            z100.media = 0xFF;
            z100.sectors_per_fat = 1;
            z100.sectors_per_track = 8;
        }
        720 => {
            z100.media = 0xFD;
            z100.sectors_per_fat = 2;
            z100.sectors_per_track = 9;
        }
        _ => {}
    }
    if z100.plausible(image_len) && fat_signature_ok(reader, base, &z100) {
        return Some(inferred("Zenith Z-100", &z100));
    }

    let apricot = Bpb::parse_common(&sector0, 0x50);
    if apricot.plausible(image_len) && fat_signature_ok(reader, base, &apricot) {
        return Some(inferred("Apricot", &apricot));
    }

    let (g, sure) = dos1_geometry(reader, base, image_len)?;
    let mut found = inferred(g.name, &Bpb::from_geometry(g));
    found.ambiguous = !sure;
    Some(found)
}

fn inferred(source: &'static str, bpb: &Bpb) -> InferredBpb {
    InferredBpb {
        source,
        boot_sector: bpb.boot_sector(),
        ambiguous: false,
    }
}

fn read_at<R: Read + Seek>(reader: &mut R, at: u64, len: usize) -> Option<Vec<u8>> {
    reader.seek(SeekFrom::Start(at)).ok()?;
    let mut buf = vec![0u8; len];
    reader.read_exact(&mut buf).ok()?;
    Some(buf)
}

/// The first three FAT bytes: the media byte, then `FF FF` (cluster 1's end marker).
fn fat_head<R: Read + Seek>(reader: &mut R, at: u64) -> Option<[u8; 3]> {
    let b = read_at(reader, at, 3)?;
    Some([b[0], b[1], b[2]])
}

fn fat_signature_ok<R: Read + Seek>(reader: &mut R, base: u64, bpb: &Bpb) -> bool {
    let bps = u64::from(bpb.bytes_per_sector);
    let fat1 = base + u64::from(bpb.reserved_sectors) * bps;
    let Some(head) = fat_head(reader, fat1) else {
        return false;
    };
    if head != [bpb.media, 0xFF, 0xFF] {
        return false;
    }
    bpb.num_fats < 2 || fat_head(reader, fat1 + u64::from(bpb.sectors_per_fat) * bps) == Some(head)
}

/// Victor 9000 / Sirius 1: zoned tracks, no BPB, FATs at sector 1 headed `F8 FF FF`.
fn victor_9000<R: Read + Seek>(reader: &mut R, base: u64, image_len: u64) -> Option<InferredBpb> {
    let sig = [0xF8, 0xFF, 0xFF];
    if fat_head(reader, base + 0x200)? != sig {
        return None;
    }
    let (source, heads, spf, total) =
        if image_len == VICTOR_SS_BYTES && fat_head(reader, base + 0x400) == Some(sig) {
            ("612 KiB (Victor 9000, single-sided)", 1, 1, 1224)
        } else if image_len == VICTOR_DS_BYTES && fat_head(reader, base + 0x600) == Some(sig) {
            ("1195 KiB (Victor 9000, double-sided)", 2, 2, 2391)
        } else {
            return None;
        };
    let bpb = Bpb {
        bytes_per_sector: 512,
        sectors_per_cluster: 4,
        reserved_sectors: 1,
        num_fats: 2,
        root_entries: 128,
        total_sectors: total,
        media: 0xF8,
        sectors_per_fat: spf,
        sectors_per_track: 0,
        heads,
    };
    Some(inferred(source, &bpb))
}

/// The DOS 1.x rounds over [`KNOWN_FLOPPY_GEOMETRIES`]; see the module header.
/// Also whether the disk itself settled it.
fn dos1_geometry<R: Read + Seek>(
    reader: &mut R,
    base: u64,
    image_len: u64,
) -> Option<(&'static FloppyFatGeometry, bool)> {
    // Round 1: exact image size, and both FATs open with the geometry's media byte and FF FF.
    let mut candidates: Vec<&'static FloppyFatGeometry> = Vec::new();
    for g in KNOWN_FLOPPY_GEOMETRIES {
        if g.image_bytes() != image_len {
            continue;
        }
        let fat1 = base + g.fat_start();
        let Some(head) = fat_head(reader, fat1) else {
            continue;
        };
        if head != [g.media, 0xFF, 0xFF] {
            continue;
        }
        if fat_head(reader, fat1 + g.fat_bytes()) != Some(head) {
            continue;
        }
        candidates.push(g);
    }
    match candidates.len() {
        0 => return None,
        1 => return Some((candidates[0], true)),
        _ => {}
    }

    // Round 2: the right geometry sees two identical FAT copies.
    let identical: Vec<&'static FloppyFatGeometry> = candidates
        .iter()
        .copied()
        .filter(|g| {
            let len = g.fat_bytes() as usize;
            let fat1 = read_at(reader, base + g.fat_start(), len);
            let fat2 = read_at(reader, base + g.fat_start() + g.fat_bytes(), len);
            fat1.is_some() && fat1 == fat2
        })
        .collect();
    if identical.len() == 1 {
        return Some((identical[0], true));
    }
    let mut working = if identical.is_empty() {
        candidates
    } else {
        identical
    };

    // Round 3: a bigger root is right if the extra entries past the smallest root look unused.
    working.sort_by_key(|g| g.root_entries);
    let smallest = working[0].root_entries;
    for g in &working {
        if g.root_entries == smallest {
            continue;
        }
        let start = g.root_start() + u64::from(smallest) * 32;
        let end = g.root_start() + u64::from(g.root_entries) * 32;
        if end > image_len {
            continue;
        }
        if let Some(region) = read_at(reader, base + start, (end - start) as usize) {
            if region_is_unused_dir_entries(&region) {
                // To the smaller root this is clusters 2 and up: in use, it would not look blank.
                let fat = read_at(reader, base + g.fat_start() + 3, 2)?;
                return Some((g, fat[0] != 0 || fat[1] & 0x0F != 0));
            }
            // A root with every entry before these taken may go on into them.
            let len = usize::from(smallest) * 32;
            let first = read_at(reader, base + g.root_start(), len)?;
            if first.chunks(32).all(|e| e[0] != 0) && region.chunks(32).all(looks_like_entry) {
                return Some((g, false));
            }
        }
    }

    // The stable sort kept table order among equal roots.
    let one_root = working[working.len() - 1].root_entries == smallest;
    Some((working[0], !one_root))
}

/// A directory entry that is unused, or has a printable name and defined attributes.
fn looks_like_entry(e: &[u8]) -> bool {
    e[11] & 0xC0 == 0
        && (matches!(e[0], 0x00 | 0xE5)
            || e[..11]
                .iter()
                .all(|&b| b >= 0x20 && !b.is_ascii_lowercase()))
}

/// Every 32-byte entry is never-used (0x00) or deleted (0xE5), with no undefined attribute bits.
fn region_is_unused_dir_entries(region: &[u8]) -> bool {
    region.len() % 32 == 0
        && region
            .chunks(32)
            .all(|e| matches!(e[0], 0x00 | 0xE5) && e[11] & 0xC0 == 0)
}

#[cfg(test)]
mod tests {
    use super::*;
    use std::io::Cursor;

    /// A blank FAT12 image of geometry `g` with no BPB: boot sector left as `boot`.
    fn blank_image(g: &FloppyFatGeometry, boot: &[u8]) -> Vec<u8> {
        let mut img = vec![0u8; g.image_bytes() as usize];
        img[..boot.len()].copy_from_slice(boot);
        for i in 0..g.num_fats as u64 {
            let at = (g.fat_start() + i * g.fat_bytes()) as usize;
            img[at..at + 3].copy_from_slice(&[g.media, 0xFF, 0xFF]);
        }
        img
    }

    /// An x86 JMP followed by bytes that are no BPB, as on a DOS 1.x boot sector.
    const DOS1_BOOT: [u8; 16] = [
        0xEB, 0x2F, 0x14, 0x00, 0x00, 0x00, 0x60, 0x00, 0x20, 0x37, 0x2D, 0x00, 0x00, 0x00, 0x00,
        0x00,
    ];

    #[test]
    fn every_table_fat_holds_its_clusters() {
        for g in KNOWN_FLOPPY_GEOMETRIES {
            let data_start = g.root_start() / g.bps() + u64::from(g.root_entries) * 32 / g.bps();
            let clusters =
                (u64::from(g.total_sectors()) - data_start) / u64::from(g.sectors_per_cluster);
            assert!(clusters < 4085, "{} is not FAT12", g.name);
            let fat12_bytes = ((clusters + 2) * 3).div_ceil(2);
            assert!(fat12_bytes <= g.fat_bytes(), "{}: FAT too small", g.name);
        }
    }

    #[test]
    fn every_table_geometry_is_inferred() {
        for g in KNOWN_FLOPPY_GEOMETRIES {
            let got = infer_bpb(&mut Cursor::new(blank_image(g, &DOS1_BOOT)), 0).expect(g.name);
            // A blank 86-DOS 1232K disk is indistinguishable from a blank PC-98 one.
            let want = if g.name == "1232 KiB 8\" (86-DOS)" {
                "1232 KiB (PC-98)"
            } else {
                g.name
            };
            assert_eq!(got.source, want);
            if got.source == g.name {
                let bpb = Bpb::from_geometry(g).boot_sector();
                assert_eq!(got.boot_sector[11..28], bpb[11..28], "{}", g.name);
            }
        }
    }

    #[test]
    fn dos_1_disks_resolve_to_their_own_entry() {
        for name in [
            "160 KiB 5.25\" (DOS 1.0)",
            "320 KiB 5.25\" (DOS 1.1)",
            "180 KiB 5.25\"",
            "360 KiB 5.25\"",
        ] {
            let g = KNOWN_FLOPPY_GEOMETRIES
                .iter()
                .find(|g| g.name == name)
                .unwrap();
            let got = infer_bpb(&mut Cursor::new(blank_image(g, &DOS1_BOOT)), 0).unwrap();
            assert_eq!(got.source, name);
        }
    }

    #[test]
    fn media_byte_splits_same_size_formats() {
        let msx = KNOWN_FLOPPY_GEOMETRIES
            .iter()
            .find(|g| g.name.contains("MSX"))
            .unwrap();
        let got = infer_bpb(&mut Cursor::new(blank_image(msx, &DOS1_BOOT)), 0).unwrap();
        assert_eq!(got.source, msx.name);
    }

    #[test]
    fn root_directory_round_separates_the_1232k_twins() {
        // PC-98 1232K (192 entries) vs 86-DOS 1232K (128 entries): same size, FATs, media byte.
        let pc98 = KNOWN_FLOPPY_GEOMETRIES
            .iter()
            .find(|g| g.name == "1232 KiB (PC-98)")
            .unwrap();
        let mut img = blank_image(pc98, &DOS1_BOOT);
        let got = infer_bpb(&mut Cursor::new(img.clone()), 0).unwrap();
        assert_eq!(got.source, pc98.name);
        // A live entry past the 128th is file data to 86-DOS, so the smaller root wins.
        let at = (pc98.root_start() + 130 * 32) as usize;
        img[at..at + 11].copy_from_slice(b"FILE    TXT");
        let got = infer_bpb(&mut Cursor::new(img), 0).unwrap();
        assert_eq!(got.source, "1232 KiB 8\" (86-DOS)");
    }

    #[test]
    fn a_1232k_disk_that_fits_both_twins_is_not_edited() {
        use crate::fat::FatFilesystem;
        let g = KNOWN_FLOPPY_GEOMETRIES
            .iter()
            .find(|g| g.name == "1232 KiB (PC-98)")
            .unwrap();
        // Blank: either root size fits.
        let mut img = blank_image(g, &DOS1_BOOT);
        let got = infer_bpb(&mut Cursor::new(&img), 0).unwrap();
        assert!(got.ambiguous);
        assert!(FatFilesystem::open(Cursor::new(&mut img), 0).is_ok());
        assert!(FatFilesystem::open_editable(Cursor::new(&mut img), 0).is_err());
        // Cluster 2 in use, and blank where 86-DOS would keep it.
        for i in 0..2 {
            let at = (g.fat_start() + i * g.fat_bytes()) as usize;
            img[at + 3..at + 5].copy_from_slice(&[0xFF, 0x0F]);
        }
        let got = infer_bpb(&mut Cursor::new(&img), 0).unwrap();
        assert_eq!((got.source, got.ambiguous), (g.name, false));
        assert!(FatFilesystem::open_editable(Cursor::new(&mut img), 0).is_ok());
        // More than 128 files: the rest of the root is not 86-DOS file data.
        let root = g.root_start() as usize;
        for i in 0..150 {
            let name = format!("FILE{i:04}TXT");
            img[root + i * 32..][..11].copy_from_slice(name.as_bytes());
        }
        let got = infer_bpb(&mut Cursor::new(&img), 0).unwrap();
        assert_eq!((got.source, got.ambiguous), (g.name, true));
    }

    #[test]
    fn acorn_800k_has_its_fat_at_byte_0() {
        let mut img = vec![0u8; ACORN_800K_BYTES as usize];
        img[0..3].copy_from_slice(&[0xFD, 0xFF, 0xFF]);
        let got = infer_bpb(&mut Cursor::new(img), 0).unwrap();
        assert!(got.source.contains("Acorn"));
        assert_eq!(&got.boot_sector[14..16], &[0, 0], "no reserved sectors");
    }

    #[test]
    fn victor_9000_single_and_double_sided() {
        let mut ss = vec![0u8; VICTOR_SS_BYTES as usize];
        ss[0x200..0x203].copy_from_slice(&[0xF8, 0xFF, 0xFF]);
        ss[0x400..0x403].copy_from_slice(&[0xF8, 0xFF, 0xFF]);
        assert!(infer_bpb(&mut Cursor::new(ss), 0)
            .unwrap()
            .source
            .contains("single"));
        let mut ds = vec![0u8; VICTOR_DS_BYTES as usize];
        ds[0x200..0x203].copy_from_slice(&[0xF8, 0xFF, 0xFF]);
        ds[0x600..0x603].copy_from_slice(&[0xF8, 0xFF, 0xFF]);
        assert!(infer_bpb(&mut Cursor::new(ds), 0)
            .unwrap()
            .source
            .contains("double"));
    }

    #[test]
    fn z100_partial_bpb_at_offset_4() {
        let g = KNOWN_FLOPPY_GEOMETRIES
            .iter()
            .find(|g| g.name == "320 KiB 5.25\" (DOS 1.1)")
            .unwrap();
        // bps 512, spc 2, reserved 1, 2 FATs, 112 root entries, 640 sectors.
        let mut boot = [0u8; 16];
        boot[0] = 0xEB;
        boot[4..14].copy_from_slice(&[0x00, 0x02, 0x02, 0x01, 0x00, 0x02, 0x70, 0x00, 0x80, 0x02]);
        let got = infer_bpb(&mut Cursor::new(blank_image(g, &boot)), 0).unwrap();
        assert_eq!(got.source, "Zenith Z-100");
        assert_eq!(got.boot_sector[21], 0xFF);
    }

    #[test]
    fn apricot_bpb_at_offset_0x50() {
        let g = KNOWN_FLOPPY_GEOMETRIES
            .iter()
            .find(|g| g.name == "720 KiB 3.5\"")
            .unwrap();
        let mut boot = [0u8; 0x60];
        let common: [u8; 13] = [0x00, 0x02, 2, 1, 0, 2, 112, 0, 0xA0, 0x05, 0xF9, 3, 0];
        boot[0x50..0x5D].copy_from_slice(&common);
        let got = infer_bpb(&mut Cursor::new(blank_image(g, &boot)), 0).unwrap();
        assert_eq!(got.source, "Apricot");
    }

    #[test]
    fn rejects_wrong_size_and_missing_fat_signature() {
        let g = &KNOWN_FLOPPY_GEOMETRIES[2];
        let mut img = blank_image(g, &DOS1_BOOT);
        img.push(0);
        assert!(infer_bpb(&mut Cursor::new(img), 0).is_none());
        let mut img = blank_image(g, &DOS1_BOOT);
        let at = (g.fat_start() + g.fat_bytes()) as usize;
        img[at] = 0x00;
        assert!(infer_bpb(&mut Cursor::new(img), 0).is_none());
        assert!(infer_bpb(&mut Cursor::new(vec![0u8; 368_640]), 0).is_none());
    }

    #[test]
    fn honours_partition_offset() {
        let g = &KNOWN_FLOPPY_GEOMETRIES[2];
        let mut img = vec![0xAAu8; 4096];
        img.extend(blank_image(g, &DOS1_BOOT));
        let got = infer_bpb(&mut Cursor::new(img), 4096).unwrap();
        assert_eq!(got.source, g.name);
    }

    /// A DOS 1.0 160K disk holding HELLO.TXT ("hello") in cluster 2.
    fn dos1_disk_with_file() -> Vec<u8> {
        let g = KNOWN_FLOPPY_GEOMETRIES
            .iter()
            .find(|g| g.name.contains("DOS 1.0"))
            .unwrap();
        let mut img = blank_image(g, &DOS1_BOOT);
        for i in 0..2u64 {
            let at = (g.fat_start() + i * g.fat_bytes()) as usize;
            img[at + 3] = 0xFF;
            img[at + 4] = 0x0F;
        }
        let dir = g.root_start() as usize;
        img[dir..dir + 11].copy_from_slice(b"HELLO   TXT");
        img[dir + 11] = 0x20;
        img[dir + 26] = 2;
        img[dir + 28] = 5;
        let data = (g.root_start() + u64::from(g.root_entries) * 32) as usize;
        img[data..data + 5].copy_from_slice(b"hello");
        img
    }

    #[test]
    fn fat_filesystem_reads_and_edits_a_dos1_disk_without_touching_sector_0() {
        use crate::fat::FatFilesystem;
        use disk_core::filesystem::{CreateFileOptions, EditableFilesystem, Filesystem};

        let mut img = Cursor::new(dos1_disk_with_file());
        {
            let mut fs = FatFilesystem::open(&mut img, 0).unwrap();
            assert_eq!(fs.inferred_geometry(), Some("160 KiB 5.25\" (DOS 1.0)"));
            assert_eq!(fs.fs_type(), "FAT12");
            let root = fs.root().unwrap();
            let files = fs.list_directory(&root).unwrap();
            let hello = files.iter().find(|e| e.name == "HELLO.TXT").unwrap();
            assert_eq!(fs.read_file(hello, 64).unwrap(), b"hello");
            let mut data: &[u8] = b"second";
            fs.create_file(
                &root,
                "TWO.TXT",
                &mut data,
                6,
                &CreateFileOptions::default(),
            )
            .unwrap();
            fs.sync_metadata().unwrap();
        }
        assert_eq!(img.get_ref()[..16], DOS1_BOOT, "boot sector rewritten");
        let mut fs = FatFilesystem::open(&mut img, 0).unwrap();
        let root = fs.root().unwrap();
        let two = fs
            .list_directory(&root)
            .unwrap()
            .into_iter()
            .find(|e| e.name == "TWO.TXT")
            .unwrap();
        assert_eq!(fs.read_file(&two, 64).unwrap(), b"second");
        let report = fs.fsck().unwrap().unwrap();
        assert!(report.errors.is_empty(), "{:?}", report.errors);
        // No BPB to resize after a trimmed restore, so backups take the whole disk.
        assert_eq!(fs.last_data_byte().unwrap(), 163_840);
        assert_eq!(fs.defragmented_minimum_size().unwrap(), 163_840);
    }

    #[test]
    fn a_disk_with_its_own_bpb_is_not_reinterpreted() {
        let mut img = crate::fat::create_dos_floppy(368_640, None).unwrap();
        let fs = crate::fat::FatFilesystem::open(Cursor::new(&mut img), 0).unwrap();
        assert_eq!(fs.inferred_geometry(), None);
    }

    #[test]
    fn restore_post_processing_leaves_the_boot_code_alone() {
        let mut img = dos1_disk_with_file();
        // Boot code whose bytes happen to read as 512 bytes per sector, the worst case.
        img[11..13].copy_from_slice(&512u16.to_le_bytes());
        let before = img[..512].to_vec();
        let mut cur = Cursor::new(img);
        crate::fat::patch_bpb_hidden_sectors(&mut cur, 0, 2048, &mut |_| {}).unwrap();
        let grown = crate::fat::resize_fat_in_place(&mut cur, 0, 640, &mut |_| {}).unwrap();
        crate::fat::set_fat_clean_flags(&mut cur, 0, &mut |_| {}).unwrap();
        assert!(!grown);
        assert_eq!(cur.get_ref()[..512], before[..]);
        assert!(crate::fat::lacks_bpb(&mut cur, 0));
        // On a bigger target the length no longer names a format; the boot code is still code.
        let mut big = cur.into_inner();
        big.resize(1_474_560, 0);
        let mut cur = Cursor::new(big);
        crate::fat::patch_bpb_hidden_sectors(&mut cur, 0, 0, &mut |_| {}).unwrap();
        assert_eq!(cur.get_ref()[..512], before[..]);
    }
}
