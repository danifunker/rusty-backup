//! Sun disk label (SMI VTOC) — the partition scheme SPARC Solaris / SunOS
//! disks use instead of MBR/GPT.
//!
//! A single 512-byte label at sector 0 describes disk geometry and up to **8
//! slices** (`{start_cylinder, num_sectors}`). All multi-byte fields are
//! big-endian. This unlocks reading real Sun SPARC disk images — the UFS
//! driver (`src/fs/ufs.rs`, big-endian SPARC variant included) is already in
//! place; this is the missing piece that tells it where the slices live.
//!
//! Layout (from the Linux kernel `block/partitions/sun.c`, the reference this
//! is modeled on and — via `fdisk`/`sfdisk` — validated against):
//! - `info[128]` @0, VTOC block @128 (`version` be32, `volume[8]`, `nparts`
//!   be16, then 8 × `{id, flags}` be16 pairs, `sanity` be32 = `0x600DDEEE`),
//! - geometry: `ntrks` (heads) be16 @436, `nsect` (sectors/track) be16 @438;
//!   sectors-per-cylinder = `ntrks * nsect`,
//! - `partitions[8]` @444: each `{start_cylinder be32, num_sectors be32}`; a
//!   slice's start sector = `start_cylinder * spc`,
//! - `magic` be16 @508 = `0xDABE`, `csum` be16 @510 (XOR of all 256 words = 0).
//!
//! Slice **tag 5** (`SUN_WHOLE_DISK`, conventionally slice 2 "backup") spans
//! the entire disk and overlaps the real slices, so it is skipped from the
//! browse list — exactly like the SGI VOLHDR/VOLUME disk-wide wrappers.

use byteorder::{BigEndian, ByteOrder};
use serde::{Deserialize, Serialize};

use crate::PartitionError;

/// Magic at byte 508 of the 512-byte label (big-endian).
pub const SUN_LABEL_MAGIC: u16 = 0xDABE;
/// VTOC sanity value at offset 188 (big-endian) when the tag table is valid.
pub const SUN_VTOC_SANITY: u32 = 0x600D_DEEE;
/// Partition tag for the whole-disk "backup" slice (overlaps everything).
pub const SUN_TAG_WHOLE_DISK: u16 = 5;

const LABEL_SIZE: usize = 512;
const N_SLICES: usize = 8;

/// One Sun slice, resolved to absolute sectors.
#[derive(Debug, Clone, Copy, Serialize, Deserialize)]
pub struct SunSlice {
    /// Cylinder-relative start (as stored on disk).
    pub start_cylinder: u32,
    /// Absolute start sector = `start_cylinder * sectors_per_cylinder`.
    pub start_sector: u64,
    /// Length in 512-byte sectors.
    pub num_sectors: u32,
    /// VTOC partition tag (`id`), when the VTOC is valid; else 0.
    pub tag: u16,
    /// VTOC flags (bit 0 = unmountable, bit 1 = read-only), when valid.
    pub flags: u16,
}

impl SunSlice {
    pub fn is_empty(&self) -> bool {
        self.num_sectors == 0
    }
    pub fn is_whole_disk(&self) -> bool {
        self.tag == SUN_TAG_WHOLE_DISK
    }
    pub fn size_bytes(&self) -> u64 {
        self.num_sectors as u64 * 512
    }
    pub fn start_offset(&self) -> u64 {
        self.start_sector * 512
    }
    /// Plain-ASCII name for the VTOC tag (no Unicode glyphs).
    pub fn tag_name(&self) -> &'static str {
        tag_name(self.tag)
    }
}

/// Plain-ASCII name for a VTOC partition tag. Shared with the Solaris x86
/// VTOC (`src/partition/solaris_x86.rs`), which uses the same vocabulary.
pub fn tag_name(tag: u16) -> &'static str {
    match tag {
        0 => "unassigned",
        1 => "boot",
        2 => "root",
        3 => "swap",
        4 => "usr",
        5 => "backup",
        6 => "stand",
        7 => "var",
        8 => "home",
        9 => "altsctr",
        10 => "cache",
        11 => "reserved",
        _ => "slice",
    }
}

/// Resolve a slice-tag spelling — a name as [`SunSlice::tag_name`] prints it,
/// or a bare decimal number — to its VTOC tag.
pub fn tag_from_text(text: &str) -> Option<u16> {
    let t = text.trim();
    if let Ok(n) = t.parse::<u16>() {
        return Some(n);
    }
    let lower = t.to_ascii_lowercase();
    (0..=11u16).find(|&tag| {
        SunSlice {
            start_cylinder: 0,
            start_sector: 0,
            num_sectors: 0,
            tag,
            flags: 0,
        }
        .tag_name()
            == lower
    })
}

/// A parsed Sun disk label.
#[derive(Debug, Clone, Serialize, Deserialize)]
pub struct SunDiskLabel {
    pub volume: String,
    /// Data cylinder count.
    pub ncyl: u16,
    /// Alternate cylinders past the data ones, which no slice may use.
    #[serde(default)]
    pub acyl: u16,
    /// Tracks (heads) per cylinder.
    pub ntrks: u16,
    /// Sectors per track.
    pub nsect: u16,
    /// Sectors per cylinder = `ntrks * nsect`.
    pub sectors_per_cylinder: u64,
    /// True when the VTOC tag table validated (sanity + version + nparts).
    pub vtoc_valid: bool,
    pub slices: [SunSlice; N_SLICES],
}

impl SunDiskLabel {
    /// Structural detector: magic `0xDABE` at offset 508 plus a valid label
    /// checksum (XOR of all 256 big-endian words is zero).
    pub fn detect(buf: &[u8]) -> bool {
        if buf.len() < LABEL_SIZE {
            return false;
        }
        if BigEndian::read_u16(&buf[508..510]) != SUN_LABEL_MAGIC {
            return false;
        }
        checksum_ok(&buf[..LABEL_SIZE])
    }

    pub fn parse(buf: &[u8]) -> Result<Self, PartitionError> {
        if buf.len() < LABEL_SIZE {
            return Err(PartitionError::InvalidMbr(
                "Sun label: buffer smaller than 512 bytes".into(),
            ));
        }
        if BigEndian::read_u16(&buf[508..510]) != SUN_LABEL_MAGIC {
            return Err(PartitionError::InvalidMbr(
                "Sun label: bad magic (expected 0xDABE)".into(),
            ));
        }
        if !checksum_ok(&buf[..LABEL_SIZE]) {
            return Err(PartitionError::InvalidMbr(
                "Sun label: checksum mismatch".into(),
            ));
        }

        let version = BigEndian::read_u32(&buf[128..132]);
        let volume = {
            let raw = &buf[132..140];
            let end = raw.iter().position(|&c| c == 0).unwrap_or(raw.len());
            String::from_utf8_lossy(&raw[..end]).trim().to_string()
        };
        let nparts = BigEndian::read_u16(&buf[140..142]);
        let sanity = BigEndian::read_u32(&buf[188..192]);

        // Mirror the kernel's `use_vtoc` gate: either a fully sane VTOC, or the
        // old-Linux-Sun convention where sanity/version/nparts are all zero.
        let vtoc_valid = (sanity == SUN_VTOC_SANITY && version == 1 && nparts <= 8)
            || (sanity == 0 && version == 0 && nparts == 0);

        let ntrks = BigEndian::read_u16(&buf[436..438]);
        let nsect = BigEndian::read_u16(&buf[438..440]);
        let ncyl = BigEndian::read_u16(&buf[432..434]);
        let spc = ntrks as u64 * nsect as u64;

        let mut slices = [SunSlice {
            start_cylinder: 0,
            start_sector: 0,
            num_sectors: 0,
            tag: 0,
            flags: 0,
        }; N_SLICES];
        for (i, slice) in slices.iter_mut().enumerate() {
            let base = 444 + i * 8;
            let start_cylinder = BigEndian::read_u32(&buf[base..base + 4]);
            let num_sectors = BigEndian::read_u32(&buf[base + 4..base + 8]);
            let (tag, flags) = if vtoc_valid {
                let ib = 142 + i * 4;
                (
                    BigEndian::read_u16(&buf[ib..ib + 2]),
                    BigEndian::read_u16(&buf[ib + 2..ib + 4]),
                )
            } else {
                (0, 0)
            };
            *slice = SunSlice {
                start_cylinder,
                start_sector: start_cylinder as u64 * spc,
                num_sectors,
                tag,
                flags,
            };
        }

        Ok(SunDiskLabel {
            volume,
            ncyl,
            acyl: BigEndian::read_u16(&buf[434..436]),
            ntrks,
            nsect,
            sectors_per_cylinder: spc,
            vtoc_valid,
            slices,
        })
    }

    /// Non-empty slices in slice order, skipping the whole-disk "backup"
    /// alias, which overlaps the real slices.
    pub fn browsable_slices(&self) -> impl Iterator<Item = (usize, &SunSlice)> {
        let tagged = self.has_tags();
        let data_sectors = self.data_sectors();
        self.slices
            .iter()
            .enumerate()
            .filter(move |(_, s)| !s.is_empty() && !whole_disk(s, tagged, data_sectors))
    }

    /// True when any slice carries a VTOC tag. SunOS 4.x wrote no VTOC at all,
    /// so its labels come back all-zero and the tag cannot name anything.
    pub fn has_tags(&self) -> bool {
        self.slices.iter().any(|s| s.tag != 0)
    }

    /// Sectors the label's own geometry says the data area holds.
    pub fn data_sectors(&self) -> u64 {
        self.ncyl as u64 * self.sectors_per_cylinder
    }

    /// Whether slice `i` is the whole-disk "backup" alias.
    pub fn is_whole_disk_slice(&self, i: usize) -> bool {
        self.slices
            .get(i)
            .is_some_and(|s| whole_disk(s, self.has_tags(), self.data_sectors()))
    }

    /// Type name for slice `i`. An untagged label has no VTOC to read, so
    /// naming its slices "unassigned" would claim a tag we never saw.
    pub fn slice_type_name(&self, i: usize) -> &'static str {
        if self.has_tags() {
            self.slices.get(i).map_or("slice", |s| s.tag_name())
        } else {
            "untagged"
        }
    }
}

/// Tag 5 is the alias when the label has a VTOC. Without one the geometry is
/// the only evidence: a slice from cylinder 0 spanning the whole data area.
fn whole_disk(s: &SunSlice, tagged: bool, data_sectors: u64) -> bool {
    if tagged {
        return s.is_whole_disk();
    }
    s.start_cylinder == 0 && data_sectors > 0 && s.num_sectors as u64 >= data_sectors
}

/// The label checksum is a 16-bit XOR of all 256 big-endian words in the
/// 512-byte label; a correct label (with its stored `csum`) XORs to zero.
fn checksum_ok(label: &[u8]) -> bool {
    let mut csum: u16 = 0;
    for w in label.chunks_exact(2) {
        csum ^= BigEndian::read_u16(w);
    }
    csum == 0
}

/// One slice's new extent, in 512-byte sectors from the start of the disk.
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub struct SliceExtent {
    pub slot: usize,
    pub start_sector: u64,
    pub num_sectors: u64,
}

/// Rewrite a Sun label in `buf` (sector 0) for a disk of `disk_sectors` and the slices in
/// `changes`. The data cylinders become what the disk holds less the alternates, the
/// whole-disk slice follows them, the ASCII label's `cyl N` follows too, and the checksum is
/// restamped. Nothing else in the sector changes, so a NetBSD label kept at 128 survives.
pub fn resize_label(
    buf: &mut [u8],
    disk_sectors: u64,
    changes: &[SliceExtent],
) -> Result<(), PartitionError> {
    // All or nothing: a refusal leaves the caller's sector as it was.
    let mut work = buf[..LABEL_SIZE].to_vec();
    resize_label_into(&mut work, disk_sectors, changes)?;
    buf[..LABEL_SIZE].copy_from_slice(&work);
    Ok(())
}

fn resize_label_into(
    buf: &mut [u8],
    disk_sectors: u64,
    changes: &[SliceExtent],
) -> Result<(), PartitionError> {
    let bad = |m: String| PartitionError::InvalidMbr(format!("Sun label: {m}"));
    let label = SunDiskLabel::parse(buf)?;
    let spc = label.sectors_per_cylinder;
    if spc == 0 {
        return Err(bad("zero sectors per cylinder".into()));
    }
    let acyl = u64::from(BigEndian::read_u16(&buf[434..436]));
    let ncyl = (disk_sectors / spc).saturating_sub(acyl);
    if ncyl > u64::from(u16::MAX) || ncyl + acyl > u64::from(u16::MAX) {
        return Err(bad(format!(
            "{ncyl} data cylinders of {spc} sectors are more than the label's 16-bit count holds"
        )));
    }
    let mut ends: Vec<(usize, u64, u64)> = Vec::new();
    for (i, sl) in label.slices.iter().enumerate() {
        if label.is_whole_disk_slice(i) || sl.is_empty() {
            continue;
        }
        ends.push((i, sl.start_sector, u64::from(sl.num_sectors)));
    }
    for c in changes {
        if c.slot >= N_SLICES {
            return Err(bad(format!("there is no slice {}", c.slot)));
        }
        if label.is_whole_disk_slice(c.slot) {
            return Err(bad(format!("slice {} is the whole-disk alias", c.slot)));
        }
        if c.start_sector % spc != 0 {
            return Err(bad(format!(
                "slice {} would start at sector {}, which is not on a {spc}-sector cylinder",
                c.slot, c.start_sector
            )));
        }
        let n = u32::try_from(c.num_sectors)
            .map_err(|_| bad(format!("slice {} is past 2 TiB", c.slot)))?;
        let start_cyl = u32::try_from(c.start_sector / spc)
            .map_err(|_| bad(format!("slice {} starts past cylinder 2^32", c.slot)))?;
        let at = 444 + c.slot * 8;
        BigEndian::write_u32(&mut buf[at..at + 4], start_cyl);
        BigEndian::write_u32(&mut buf[at + 4..at + 8], n);
        ends.retain(|e| e.0 != c.slot);
        ends.push((c.slot, c.start_sector, u64::from(n)));
    }
    for &(i, start, n) in &ends {
        if start + n > ncyl * spc {
            return Err(bad(format!(
                "slice {i} would end at sector {}, past the {} data cylinders",
                start + n,
                ncyl
            )));
        }
        if let Some(o) = ends
            .iter()
            .find(|o| o.0 != i && n > 0 && o.2 > 0 && start < o.1 + o.2 && o.1 < start + n)
        {
            return Err(bad(format!("slices {i} and {} would overlap", o.0)));
        }
    }
    for i in (0..N_SLICES).filter(|i| label.is_whole_disk_slice(*i)) {
        let at = 444 + i * 8;
        BigEndian::write_u32(&mut buf[at..at + 4], 0);
        BigEndian::write_u32(&mut buf[at + 4..at + 8], (ncyl * spc) as u32);
    }
    let old_ncyl = label.ncyl;
    BigEndian::write_u16(&mut buf[432..434], ncyl as u16);
    BigEndian::write_u16(&mut buf[422..424], (ncyl + acyl) as u16);
    set_ascii_cyl(&mut buf[..128], old_ncyl, ncyl as u16);
    stamp_checksum(buf);
    Ok(())
}

/// `format` writes "<name> cyl N alt A hd H sec S" into the ASCII label; keep N in step.
fn set_ascii_cyl(ascii: &mut [u8], old: u16, new: u16) {
    let end = ascii.iter().position(|b| *b == 0).unwrap_or(ascii.len());
    let Ok(text) = std::str::from_utf8(&ascii[..end]) else {
        return;
    };
    let from = format!(" cyl {old} ");
    let Some(at) = text.find(&from) else {
        return;
    };
    let updated = format!(
        "{}{}{}",
        &text[..at],
        format_args!(" cyl {new} "),
        &text[at + from.len()..]
    );
    if updated.len() < ascii.len() {
        ascii[..updated.len()].copy_from_slice(updated.as_bytes());
        ascii[updated.len()..].fill(0);
    }
}

/// Make the 256 big-endian words of the label XOR to zero.
pub fn stamp_checksum(buf: &mut [u8]) {
    let mut csum: u16 = 0;
    for w in buf[..510].chunks_exact(2) {
        csum ^= BigEndian::read_u16(w);
    }
    BigEndian::write_u16(&mut buf[510..512], csum);
}

#[cfg(test)]
mod tests {
    use super::*;
    use std::process::Command;

    /// A SunOS 4 style label: 16 x 64 geometry, 2 alternates, slices 0, 1, 2 (whole) and 6.
    fn label(ncyl: u16) -> Vec<u8> {
        let mut b = vec![0u8; 512];
        let ascii = format!("MiSTer cyl {ncyl} alt 2 hd 16 sec 64");
        b[..ascii.len()].copy_from_slice(ascii.as_bytes());
        BigEndian::write_u16(&mut b[422..424], ncyl + 2);
        BigEndian::write_u16(&mut b[432..434], ncyl);
        BigEndian::write_u16(&mut b[434..436], 2);
        BigEndian::write_u16(&mut b[436..438], 16);
        BigEndian::write_u16(&mut b[438..440], 64);
        for (slot, cyl, n) in [
            (0, 0u32, 63u32 * 1024),
            (1, 63, 63 * 1024),
            (2, 0, u32::from(ncyl) * 1024),
            (6, 126, (u32::from(ncyl) - 126) * 1024),
        ] {
            BigEndian::write_u32(&mut b[444 + slot * 8..448 + slot * 8], cyl);
            BigEndian::write_u32(&mut b[448 + slot * 8..452 + slot * 8], n);
        }
        BigEndian::write_u16(&mut b[508..510], SUN_LABEL_MAGIC);
        stamp_checksum(&mut b);
        b
    }

    #[test]
    fn resize_label_grows_the_last_slice_and_the_whole_disk_one() {
        let mut b = label(1000);
        let disk = 2002 * 1024;
        let change = SliceExtent {
            slot: 6,
            start_sector: 126 * 1024,
            num_sectors: (2000 - 126) * 1024,
        };
        resize_label(&mut b, disk, &[change]).unwrap();
        let l = SunDiskLabel::parse(&b).unwrap();
        assert_eq!(l.ncyl, 2000);
        assert_eq!(l.slices[6].num_sectors, (2000 - 126) * 1024);
        assert_eq!(l.slices[2].num_sectors, 2000 * 1024);
        assert_eq!(BigEndian::read_u16(&b[422..424]), 2002);
        assert!(b.starts_with(b"MiSTer cyl 2000 alt 2 hd 16 sec 64\0"));
    }

    #[test]
    fn resize_label_refuses_overlap_and_off_cylinder_starts() {
        let mut b = label(1000);
        let before = b.clone();
        let over = SliceExtent {
            slot: 1,
            start_sector: 63 * 1024,
            num_sectors: 100 * 1024,
        };
        assert!(resize_label(&mut b, 2002 * 1024, &[over]).is_err());
        let skew = SliceExtent {
            slot: 6,
            start_sector: 126 * 1024 + 1,
            num_sectors: 1024,
        };
        assert!(resize_label(&mut b, 2002 * 1024, &[skew]).is_err());
        let past = SliceExtent {
            slot: 6,
            start_sector: 126 * 1024,
            num_sectors: 5000 * 1024,
        };
        assert!(resize_label(&mut b, 2002 * 1024, &[past]).is_err());
        assert_eq!(b, before, "a refusal writes nothing");
    }

    fn have(tool: &str) -> bool {
        Command::new(tool).arg("--help").output().is_ok()
    }

    /// Image bytes + `fdisk -l`'s `(start_sector, num_sectors)` per slice.
    type SunFixture = (Vec<u8>, Vec<(u64, u64)>);

    /// A SunOS 4.1.3 label: `sanity`, `version` and `nparts` are all zero, so
    /// every tag reads 0 and the backup alias has to be found by geometry.
    fn untagged_label(ncyl: u16, ntrks: u16, nsect: u16, slices: &[(u32, u32)]) -> SunDiskLabel {
        let mut buf = vec![0u8; LABEL_SIZE];
        BigEndian::write_u16(&mut buf[432..434], ncyl);
        BigEndian::write_u16(&mut buf[436..438], ntrks);
        BigEndian::write_u16(&mut buf[438..440], nsect);
        for (i, (cyl, sectors)) in slices.iter().enumerate() {
            let base = 444 + i * 8;
            BigEndian::write_u32(&mut buf[base..base + 4], *cyl);
            BigEndian::write_u32(&mut buf[base + 4..base + 8], *sectors);
        }
        BigEndian::write_u16(&mut buf[508..510], SUN_LABEL_MAGIC);
        let mut csum: u16 = 0;
        for w in buf.chunks_exact(2) {
            csum ^= BigEndian::read_u16(w);
        }
        BigEndian::write_u16(&mut buf[510..512], csum);
        SunDiskLabel::parse(&buf).expect("untagged label parses")
    }

    /// The `sunos.chd` fixture's geometry: 2733 cylinders, 19 heads, 80
    /// sectors, slice 2 covering all 4154160 of them.
    #[test]
    fn an_untagged_backup_slice_is_found_by_geometry() {
        let label = untagged_label(
            2733,
            19,
            80,
            &[(0, 62320), (41, 197600), (0, 4154160), (171, 1174960)],
        );
        assert!(!label.has_tags(), "SunOS 4.x writes no VTOC");
        assert!(label.is_whole_disk_slice(2));
        assert!(
            !label.is_whole_disk_slice(0),
            "slice 0 starts at 0 but is small"
        );
        let browsable: Vec<usize> = label.browsable_slices().map(|(i, _)| i).collect();
        assert_eq!(browsable, vec![0, 1, 3], "the backup alias is excluded");
    }

    /// Without a VTOC there is no tag to read, so the slices must not claim one.
    #[test]
    fn untagged_slices_are_not_called_unassigned() {
        let label = untagged_label(100, 2, 32, &[(0, 640), (10, 1024)]);
        assert_eq!(label.slice_type_name(0), "untagged");
    }

    /// Build a Sun-labeled disk image with `sfdisk` (non-sudo, on a file) with
    /// a known slice layout, and return its bytes + the parsed `fdisk -l`
    /// (start_sector, num_sectors) per line for cross-checking.
    fn sfdisk_sun_image() -> Option<SunFixture> {
        if !have("sfdisk") || !have("fdisk") {
            return None;
        }
        let dir = std::env::temp_dir();
        let img = dir.join(format!("rb_sun_{}.img", std::process::id()));
        // 100 MiB.
        std::fs::write(&img, vec![0u8; 100 * 1024 * 1024]).ok()?;
        // slice 1 (root), slice 2 (whole-disk backup), slice 3 (usr).
        let script = "label: sun\n\
             1 : start=0, size=40000, type=2\n\
             2 : start=0, size=204800, type=5\n\
             3 : start=40000, size=100000, type=4\n";
        let ok = Command::new("sfdisk")
            .arg(&img)
            .stdin(std::process::Stdio::piped())
            .stdout(std::process::Stdio::null())
            .stderr(std::process::Stdio::null())
            .spawn()
            .and_then(|mut c| {
                use std::io::Write;
                c.stdin.take().unwrap().write_all(script.as_bytes())?;
                c.wait()
            })
            .map(|s| s.success())
            .unwrap_or(false);
        if !ok {
            let _ = std::fs::remove_file(&img);
            return None;
        }
        // Parse `fdisk -l` for the authoritative Start/Sectors of each slice.
        let out = Command::new("fdisk").arg("-l").arg(&img).output().ok()?;
        let text = String::from_utf8_lossy(&out.stdout);
        let mut rows = Vec::new();
        for line in text.lines() {
            if line.contains(&*img.to_string_lossy()) {
                let cols: Vec<&str> = line.split_whitespace().collect();
                // Device Start End Sectors Size Id Type...
                if cols.len() >= 4 {
                    if let (Ok(start), Ok(sectors)) =
                        (cols[1].parse::<u64>(), cols[3].parse::<u64>())
                    {
                        rows.push((start, sectors));
                    }
                }
            }
        }
        let bytes = std::fs::read(&img).ok();
        let _ = std::fs::remove_file(&img);
        bytes.map(|b| (b, rows))
    }

    #[test]
    fn parses_sfdisk_sun_label_matching_fdisk() {
        let Some((img, fdisk_rows)) = sfdisk_sun_image() else {
            eprintln!("skipping: sfdisk/fdisk unavailable");
            return;
        };
        assert!(SunDiskLabel::detect(&img[..512]), "detect failed");
        let label = SunDiskLabel::parse(&img[..512]).expect("parse");

        // Our non-empty slices, in order, must match fdisk's Start/Sectors.
        let ours: Vec<(u64, u64)> = label
            .slices
            .iter()
            .filter(|s| !s.is_empty())
            .map(|s| (s.start_sector, s.num_sectors as u64))
            .collect();
        assert_eq!(
            ours, fdisk_rows,
            "slice geometry disagrees with fdisk -l (ours vs fdisk)"
        );

        // The whole-disk backup slice (tag 5) is present but excluded from browse.
        assert!(label.slices.iter().any(|s| s.is_whole_disk()));
        let browsable: Vec<u16> = label.browsable_slices().map(|(_, s)| s.tag).collect();
        assert_eq!(browsable, vec![2, 4], "root + usr, backup excluded");
    }

    /// Wrap the real `test_ufs1.img` fixture in a Sun label (slice 0 at
    /// cylinder 0, exactly how a Sun UFS root disk is laid out) and confirm the
    /// parsed slice 0 lands the UFS super block where the driver expects it —
    /// i.e. the label + slice offset correctly locate the filesystem.
    #[test]
    fn locates_ufs_filesystem_in_slice() {
        if !have("sfdisk") || !have("zstd") {
            eprintln!("skipping: sfdisk/zstd unavailable");
            return;
        }
        let dir = std::env::temp_dir();
        let ufs = dir.join(format!("rb_sunufs_ufs_{}.img", std::process::id()));
        let disk = dir.join(format!("rb_sunufs_{}.img", std::process::id()));
        let fixture = concat!(
            env!("CARGO_MANIFEST_DIR"),
            "/../../tests/fixtures/test_ufs1.img.zst"
        );
        let ok = Command::new("zstd")
            .args(["-dfq", fixture, "-o"])
            .arg(&ufs)
            .output()
            .map(|o| o.status.success())
            .unwrap_or(false);
        if !ok {
            eprintln!("skipping: could not decompress fixture");
            return;
        }
        let ufs_bytes = std::fs::read(&ufs).unwrap();
        let spc: u64 = 16065; // sfdisk's default Sun geometry (255 * 63)
        let cyls = ufs_bytes.len() as u64 / 512 / spc + 2;
        std::fs::write(&disk, vec![0u8; (cyls * spc * 512) as usize]).unwrap();
        // Place the UFS filesystem at offset 0.
        {
            use std::io::Write;
            let mut f = std::fs::OpenOptions::new().write(true).open(&disk).unwrap();
            f.write_all(&ufs_bytes).unwrap();
        }
        let slice_secs = ufs_bytes.len() as u64 / 512;
        let slice_cyls = slice_secs.div_ceil(spc);
        let script = format!(
            "label: sun\n1 : start=0, size={}, type=2\n",
            slice_cyls * spc
        );
        let applied = Command::new("sfdisk")
            .arg(&disk)
            .stdin(std::process::Stdio::piped())
            .stdout(std::process::Stdio::null())
            .stderr(std::process::Stdio::null())
            .spawn()
            .and_then(|mut c| {
                use std::io::Write;
                c.stdin.take().unwrap().write_all(script.as_bytes())?;
                c.wait()
            })
            .map(|s| s.success())
            .unwrap_or(false);

        let result = (|| {
            if !applied {
                return None;
            }
            let img = std::fs::read(&disk).ok()?;
            assert!(SunDiskLabel::detect(&img[..512]), "not detected as Sun");
            let label = SunDiskLabel::parse(&img[..512]).ok()?;
            let s0 = label.slices.iter().find(|s| !s.is_empty())?;
            assert_eq!(s0.start_sector, 0, "slice 0 should start at cylinder 0");
            // UFS1 super block is at slice_offset + 8192; its magic (0x00011954)
            // sits at +1372 within the super block.
            let magic_off = (s0.start_offset() + 8192 + 1372) as usize;
            let magic = u32::from_le_bytes([
                img[magic_off],
                img[magic_off + 1],
                img[magic_off + 2],
                img[magic_off + 3],
            ]);
            assert_eq!(
                magic, 0x0001_1954,
                "UFS1 super block not where the slice points"
            );
            Some(())
        })();

        let _ = std::fs::remove_file(&ufs);
        let _ = std::fs::remove_file(&disk);
        if result.is_none() {
            eprintln!("skipping: sfdisk could not apply the Sun label");
        }
    }

    #[test]
    fn rejects_non_sun() {
        assert!(!SunDiskLabel::detect(&[0u8; 512]));
        // Right magic, bad checksum.
        let mut buf = [0u8; 512];
        buf[508] = 0xDA;
        buf[509] = 0xBE;
        buf[0] = 0x01; // perturb so XOR != 0
        assert!(!SunDiskLabel::detect(&buf));
    }
}
