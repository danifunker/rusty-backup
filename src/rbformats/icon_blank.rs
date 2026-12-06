//! Blank Unisys ICON hard disks, as the real drives lay them out.
//!
//! Two kinds of drive, each written for a system release ([`StartBase`]: 4.10 stores a QNX 2
//! partition's start 1-based, 5.00 0-based):
//!
//! - [`IconKind::Mfm`], the ICON1 / LEXICON fileserver drive on a WD1002 controller (first sector
//!   on a track 0). Release 5.00 is the layout verified with QNX 5.00.02 in icon-emu: 8 heads x
//!   32 sectors, one partition from sector 2048. Release 4.10 follows the LEXICON 10 MB and 64 MB
//!   disks made by the real `hdformat` / `fdisk`: 17 sectors per track, 4 heads up to 1,024
//!   cylinders and 8 beyond, a bad-block table and spare blocks after the boot loader, then up to
//!   three partitions (types 07 / 08 / 09) of at most 65,535 blocks each.
//! - [`IconKind::Scsi`], the ICON2 SCSI drive, release 5.00 only: 64 heads x 32 sectors with a PC
//!   BIOS's sector numbering (first sector 1), a 5-block bad-block table and one partition from
//!   cylinder 1, as on two real 5.00 drives.
//!
//! The boot loader is QNX's own code, so a blank disk has none; [`Loader`] copies one from an
//! existing disk of the same release. See `docs/PLAN-qnx.md`.

use std::io::{self, Read, Seek, SeekFrom, Write};
use std::path::Path;

use super::icon_hd::{layout_for_path, start_base, IconHd, StartBase};

const SECTOR: u64 = 512;
/// Entries of 8 bytes in a 512-byte bad-block table block.
const BBT_PER_BLOCK: u64 = 64;
/// The largest QNX 2 partition release 4.10 makes.
const R410_MAX_PART: u64 = 65_535;

/// Which ICON drive a blank disk is for.
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub enum IconKind {
    /// ICON1 / LEXICON fileserver MFM drive (WD1002 controller).
    Mfm,
    /// ICON2 SCSI drive.
    Scsi,
}

/// One QNX 2 partition of a blank disk: where its volume starts (0-based), its blocks, its type.
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub struct BlankPart {
    pub first: u64,
    pub blocks: u32,
    pub kind: u8,
}

/// A blank disk's plan: sector 0, the bad-block table blocks after it, and the partitions.
#[derive(Debug, Clone)]
pub struct BlankDisk {
    pub header: [u8; 512],
    pub bbt: Vec<u8>,
    pub parts: Vec<BlankPart>,
    /// Sectors the disk spans (the release 4.10 layout rounds down to whole cylinders).
    pub total: u64,
}

fn bad(m: String) -> io::Error {
    io::Error::new(io::ErrorKind::InvalidInput, m)
}

/// An MBR CHS triple for `lba` on `heads` x `spt`, clamped at cylinder 1023.
fn chs(lba: u64, heads: u64, spt: u64) -> [u8; 3] {
    let cyl = lba / (heads * spt);
    if cyl > 1023 {
        return [0xFE, 0xFF, 0xFF];
    }
    let head = (lba / spt) % heads;
    let sector = lba % spt + 1;
    [
        head as u8,
        (sector as u8) | (((cyl >> 2) & 0xC0) as u8),
        cyl as u8,
    ]
}

fn put16(s: &mut [u8], at: usize, v: u64) {
    s[at..at + 2].copy_from_slice(&(v as u16).to_le_bytes());
}

fn put32(s: &mut [u8], at: usize, v: u64) {
    s[at..at + 4].copy_from_slice(&(v as u32).to_le_bytes());
}

/// The drive record: geometry at +0x10, the bad-block record at +0x30.
struct Record {
    heads: u64,
    spt: u64,
    first_sector: u64,
    tasks: u8,
    spares: u64,
    bbt_blocks: u64,
    /// The fields release 5.00's verified blank leaves zero: +0x11, +0x12, +0x34, +0x3F.
    full: bool,
    flag34: u8,
}

fn header(r: &Record, total: u64, parts: &[(u64, u64, u8)]) -> io::Result<[u8; 512]> {
    let total32 = u32::try_from(total).map_err(|_| bad("an ICON disk tops out at 2 TiB".into()))?;
    let mut s = [0u8; 512];
    s[0x10] = 0x02;
    s[0x13] = r.heads as u8;
    put32(&mut s, 0x14, u64::from(total32));
    put16(&mut s, 0x18, r.heads * r.spt);
    s[0x1C] = r.spt as u8;
    s[0x1E] = r.first_sector as u8;
    // Release 5.00 cannot start its system tasks without +0x2A = 3; 4.10 disks hold 0.
    s[0x2A] = r.tasks;
    s[0x2F] = 0x03;
    s[0x30] = 0x02;
    s[0x33] = r.spares as u8;
    put16(&mut s, 0x35, 2);
    put16(&mut s, 0x39, r.bbt_blocks);
    if r.full {
        s[0x11] = 0x01;
        s[0x12] = parts.len() as u8;
        s[0x34] = r.flag34;
        s[0x3F] = 0x03;
    }
    for (i, &(stored, count, kind)) in parts.iter().enumerate() {
        let e = &mut s[0x1BE + 16 * i..0x1CE + 16 * i];
        e[0] = if i == 0 { 0x80 } else { 0 };
        e[1..4].copy_from_slice(&chs(stored, r.heads, r.spt));
        e[4] = kind;
        e[5..8].copy_from_slice(&chs(stored + count - 1, r.heads, r.spt));
        put32(e, 8, stored);
        put32(e, 12, count);
    }
    s[510] = 0x55;
    s[511] = 0xAA;
    Ok(s)
}

/// A bad-block table of `blocks` blocks: `used` unused entries naming spares from `first`.
fn bbt(blocks: u64, used: u64, first: u64) -> Vec<u8> {
    let mut t = vec![0u8; (blocks * SECTOR) as usize];
    for i in 0..used {
        put32(&mut t, (i * 8 + 4) as usize, first + i);
    }
    t
}

/// Plan a blank `kind` disk for `release` of `total` sectors.
pub fn plan(kind: IconKind, release: StartBase, total: u64) -> io::Result<BlankDisk> {
    match (kind, release) {
        (IconKind::Mfm, StartBase::Zero) => plan_mfm_500(total),
        (IconKind::Mfm, StartBase::One) => plan_mfm_410(total),
        (IconKind::Scsi, StartBase::Zero) => plan_scsi_500(total),
        (IconKind::Scsi, StartBase::One) => Err(bad(
            "an ICON2 SCSI disk is release 5.00 only: no release 4.10 SCSI disk is known".into(),
        )),
    }
}

/// Release 5.00 on the MFM drive: the layout verified with QNX 5.00.02 in icon-emu.
fn plan_mfm_500(total: u64) -> io::Result<BlankDisk> {
    const FIRST: u64 = 2048;
    if total < FIRST + 16 {
        return Err(bad(format!(
            "{total} sectors is too small for an ICON disk"
        )));
    }
    let count = total - FIRST;
    let blocks = u32::try_from(count).map_err(|_| bad("the partition is too large".into()))?;
    let r = Record {
        heads: 8,
        spt: 32,
        first_sector: 0,
        tasks: 3,
        spares: 64,
        bbt_blocks: 5,
        full: false,
        flag34: 0,
    };
    Ok(BlankDisk {
        header: header(&r, total, &[(FIRST, count, 0x07)])?,
        bbt: vec![0u8; (5 * SECTOR) as usize],
        parts: vec![BlankPart {
            first: FIRST,
            blocks,
            kind: 0x07,
        }],
        total,
    })
}

/// Release 4.10 on the MFM drive, as the LEXICON 10 MB and 64 MB disks are laid out.
fn plan_mfm_410(size: u64) -> io::Result<BlankDisk> {
    const SPT: u64 = 17;
    let heads = if size <= 4 * SPT * 1024 { 4 } else { 8 };
    let cyl = (size / (heads * SPT)).min(1024);
    let total = cyl * heads * SPT;
    if size > 8 * SPT * 1024 {
        return Err(bad(format!(
            "a release 4.10 MFM disk holds at most {} sectors (68 MB: 1,024 cylinders x 8 heads x 17)",
            8 * SPT * 1024
        )));
    }
    // 11 spares on the 10 MB disk, 69 on the 64 MB one: about one per 2,000 sectors.
    let spares = ((total * 69 + 139_264 / 2) / 139_264).max(11);
    let bbt_blocks = spares.div_ceil(BBT_PER_BLOCK);
    // Table from block 2, the loader (14 blocks) after it, the spares from block 20 + table.
    let spare_first = 20 + bbt_blocks;
    let stored_first = spare_first + spares - 2;
    let mut parts = Vec::new();
    let mut stored = stored_first;
    for kind in [0x07u8, 0x08, 0x09] {
        let left = total.saturating_sub(stored - 1);
        if left < 8 {
            break;
        }
        let count = left.min(R410_MAX_PART);
        parts.push((stored, count, kind));
        stored += count;
    }
    if parts.is_empty() {
        return Err(bad(format!("{size} sectors is too small for an ICON disk")));
    }
    if total.saturating_sub(stored - 1) >= 8 {
        return Err(bad(format!(
            "release 4.10 makes at most three partitions of {R410_MAX_PART} blocks; \
             {size} sectors needs more"
        )));
    }
    let r = Record {
        heads,
        spt: SPT,
        first_sector: 0,
        tasks: 0,
        spares,
        bbt_blocks,
        full: true,
        flag34: 0,
    };
    Ok(BlankDisk {
        header: header(&r, total, &parts)?,
        bbt: bbt(bbt_blocks, spares, spare_first),
        parts: parts
            .iter()
            .map(|&(stored, count, kind)| BlankPart {
                first: stored - 1,
                blocks: count as u32,
                kind,
            })
            .collect(),
        total,
    })
}

/// Release 5.00 on the ICON2 SCSI drive, as two real 5.00 drives are laid out.
fn plan_scsi_500(total: u64) -> io::Result<BlankDisk> {
    const SPC: u64 = 64 * 32;
    let cylinders = total / SPC;
    if cylinders < 2 {
        return Err(bad(format!(
            "{total} sectors is too small for an ICON2 disk (two 1 MB cylinders at least)"
        )));
    }
    let count = (cylinders - 1) * SPC;
    let blocks = u32::try_from(count).map_err(|_| bad("the partition is too large".into()))?;
    let r = Record {
        heads: 64,
        spt: 32,
        first_sector: 1,
        tasks: 3,
        spares: 64,
        bbt_blocks: 5,
        full: true,
        flag34: 1,
    };
    Ok(BlankDisk {
        header: header(&r, total, &[(SPC, count, 0x07)])?,
        // Every entry of the 5-block table names a spare, from block 39.
        bbt: bbt(5, 5 * BBT_PER_BLOCK, 39),
        parts: vec![BlankPart {
            first: SPC,
            blocks,
            kind: 0x07,
        }],
        total,
    })
}

/// A boot loader taken from an existing ICON disk: the drive-record fields that describe it
/// (+0x02 / +0x04 / +0x06 for the ICON ROM, +0x24 / +0x28 for the PC netcard ROM) and its blocks.
#[derive(Debug, Clone)]
pub struct Loader {
    fields: [(usize, u16); 5],
    /// (1-based block, its 512 bytes)
    blocks: Vec<(u64, Vec<u8>)>,
    /// The release the donor disk's partitions are stored for, when it has a formatted one.
    pub release: Option<StartBase>,
}

impl Loader {
    /// Read the loader of the ICON disk image at `path`.
    pub fn read(path: &Path) -> io::Result<Self> {
        let file = std::io::BufReader::new(std::fs::File::open(path)?);
        match layout_for_path(path) {
            Some(layout) => Self::read_from(&mut IconHd::new(file, layout)),
            None => {
                let mut file = file;
                Self::read_from(&mut file)
            }
        }
    }

    fn read_from<R: Read + Seek>(r: &mut R) -> io::Result<Self> {
        let mut s0 = [0u8; 512];
        r.seek(SeekFrom::Start(0))?;
        r.read_exact(&mut s0)?;
        if !super::icon_hd::is_icon_header(&s0) {
            return Err(bad("the loader donor is not an ICON hard disk".into()));
        }
        let u16_at = |at: usize| u16::from_le_bytes([s0[at], s0[at + 1]]);
        let fields = [0x02, 0x04, 0x06, 0x24, 0x28].map(|at| (at, u16_at(at)));
        let mut wanted: Vec<u64> = Vec::new();
        for (start, len) in [(0x02, 0x04), (0x24, 0x28)] {
            let (start, len) = (u64::from(u16_at(start)), u64::from(u16_at(len)));
            if start >= 2 && len > 0 {
                wanted.extend(start..start + len);
            }
        }
        wanted.sort_unstable();
        wanted.dedup();
        if wanted.is_empty() {
            return Err(bad(
                "the loader donor's drive record names no boot loader".into()
            ));
        }
        let mut blocks = Vec::new();
        for b in wanted {
            let mut buf = vec![0u8; SECTOR as usize];
            r.seek(SeekFrom::Start((b - 1) * SECTOR))?;
            r.read_exact(&mut buf)?;
            blocks.push((b, buf));
        }
        let release = start_base(r);
        Ok(Self {
            fields,
            blocks,
            release,
        })
    }
}

/// Write `disk` to `w` (zeros where nothing is written): sector 0, the bad-block table, the boot
/// loader when one is given, and an empty QNX 2 volume in every partition.
pub fn write<W: Write + Seek>(
    w: &mut W,
    disk: &BlankDisk,
    release: StartBase,
    loader: Option<&Loader>,
) -> io::Result<()> {
    let mut s0 = disk.header;
    if let Some(l) = loader {
        if l.release.is_some_and(|r| r != release) {
            return Err(bad(format!(
                "the loader donor is a release {} disk; this one is release {}",
                l.release.map_or("?", |r| r.release()),
                release.release()
            )));
        }
        let table_end = 1 + disk.bbt.len() as u64 / SECTOR;
        let volumes = disk
            .parts
            .iter()
            .map(|p| p.first)
            .min()
            .unwrap_or(disk.total);
        for &(block, _) in &l.blocks {
            let sector = block - 1;
            if sector < table_end || sector >= volumes {
                return Err(bad(format!(
                    "the donor's loader block {block} falls on this disk's bad-block table or a \
                     partition"
                )));
            }
        }
        for (at, v) in l.fields {
            put16(&mut s0, at, u64::from(v));
        }
    }
    w.seek(SeekFrom::Start(0))?;
    w.write_all(&s0)?;
    w.write_all(&disk.bbt)?;
    if let Some(l) = loader {
        for (block, data) in &l.blocks {
            w.seek(SeekFrom::Start((block - 1) * SECTOR))?;
            w.write_all(data)?;
        }
    }
    for p in &disk.parts {
        qnx2fs::format(w, p.first * SECTOR, p.blocks)
            .map_err(|e| crate::compat::io_other(e.to_string()))?;
    }
    w.flush()
}

#[cfg(test)]
mod tests {
    use super::*;
    use std::io::Cursor;

    fn written(kind: IconKind, release: StartBase, total: u64) -> (BlankDisk, Cursor<Vec<u8>>) {
        let disk = plan(kind, release, total).unwrap();
        let mut img = Cursor::new(vec![0u8; disk.total as usize * 512]);
        write(&mut img, &disk, release, None).unwrap();
        (disk, img)
    }

    fn check_volumes(disk: &BlankDisk, img: &Cursor<Vec<u8>>) {
        for p in &disk.parts {
            let len = Some(u64::from(p.blocks) * 512);
            let mut vol = qnx2fs::Volume::open_sized(img.clone(), p.first * 512, len).unwrap();
            assert_eq!(vol.total_blocks(), u64::from(p.blocks));
            assert!(vol.check().unwrap().is_clean());
        }
    }

    #[test]
    fn a_410_mfm_disk_is_laid_out_as_the_lexicon_10mb_disk() {
        // The LEXICON 10 MB disk: 306 x 4 x 17, its drive record and table as `hdformat` wrote them.
        let (disk, mut img) = written(IconKind::Mfm, StartBase::One, 20_808);
        let s = &disk.header;
        let lexicon: [u8; 0x30] = [
            0, 0, 0, 0, 0, 0, 0, 0, 0, 0, 0, 0, 0, 0, 0, 0, //
            0x02, 0x01, 0x01, 0x04, 0x48, 0x51, 0, 0, 0x44, 0, 0, 0, 0x11, 0, 0, 0, //
            0, 0, 0, 0, 0, 0, 0, 0, 0, 0, 0, 0, 0, 0, 0, 0x03,
        ];
        assert_eq!(&s[..0x30], &lexicon[..]);
        assert_eq!(
            &s[0x30..0x40],
            &[2, 0, 0, 0x0B, 0, 2, 0, 0, 0, 1, 0, 0, 0, 0, 0, 3]
        );
        assert_eq!(&s[0x1BE + 8..0x1BE + 16], &[30, 0, 0, 0, 0x2B, 0x51, 0, 0]);
        assert_eq!(
            &disk.bbt[..16],
            &[0, 0, 0, 0, 21, 0, 0, 0, 0, 0, 0, 0, 22, 0, 0, 0]
        );
        assert_eq!(start_base(&mut img), Some(StartBase::One));
        check_volumes(&disk, &img);
    }

    #[test]
    fn a_410_mfm_64mb_disk_has_three_partitions_as_the_lexicon_64mb_disk() {
        let disk = plan(IconKind::Mfm, StartBase::One, 139_264).unwrap();
        let stored: Vec<(u32, u32, u8)> = (0..3)
            .map(|i| {
                let e = &disk.header[0x1BE + 16 * i..0x1CE + 16 * i];
                let w = |at: usize| u32::from_le_bytes([e[at], e[at + 1], e[at + 2], e[at + 3]]);
                (w(8), w(12), e[4])
            })
            .collect();
        assert_eq!(
            stored,
            [(89, 65_535, 7), (65_624, 65_535, 8), (131_159, 8_106, 9)]
        );
        assert_eq!(
            (disk.header[0x13], disk.header[0x33], disk.header[0x39]),
            (8, 69, 2)
        );
        assert!(plan(IconKind::Mfm, StartBase::One, 139_265).is_err());
    }

    #[test]
    fn a_scsi_disk_is_laid_out_as_the_real_500_drives() {
        // The two real drives: 656,365 sectors, one QNX 2 partition from cylinder 1.
        let (disk, mut img) = written(IconKind::Scsi, StartBase::Zero, 656_365);
        let s = &disk.header;
        assert_eq!(
            &s[0x10..0x20],
            &[2, 1, 1, 0x40, 0xED, 0x03, 0x0A, 0, 0, 0x08, 0, 0, 0x20, 0, 1, 0]
        );
        assert_eq!(s[0x2A], 3);
        assert_eq!(
            &s[0x30..0x40],
            &[2, 0, 0, 0x40, 1, 2, 0, 0, 0, 5, 0, 0, 0, 0, 0, 3]
        );
        assert_eq!(&s[0x1BE + 8..0x1BE + 16], &[0, 8, 0, 0, 0, 0xF8, 9, 0]);
        // The last of 320 entries names spare block 358.
        assert_eq!(&disk.bbt[319 * 8..320 * 8], &[0, 0, 0, 0, 0x66, 1, 0, 0]);
        assert_eq!(start_base(&mut img), Some(StartBase::Zero));
        check_volumes(&disk, &img);
        assert!(plan(IconKind::Scsi, StartBase::One, 656_365).is_err());
    }

    #[test]
    fn a_loader_is_copied_only_from_a_disk_of_the_same_release() {
        let (_, donor) = written(IconKind::Mfm, StartBase::One, 20_808);
        let mut donor = donor.into_inner();
        donor[0x02] = 3;
        donor[0x04] = 14;
        for b in 3..17 {
            donor[(b - 1) * 512] = b as u8;
        }
        let loader = Loader::read_from(&mut Cursor::new(donor)).unwrap();
        assert_eq!(loader.release, Some(StartBase::One));
        let disk = plan(IconKind::Mfm, StartBase::One, 20_808).unwrap();
        let mut img = Cursor::new(vec![0u8; disk.total as usize * 512]);
        write(&mut img, &disk, StartBase::One, Some(&loader)).unwrap();
        let out = img.into_inner();
        assert_eq!((out[0x02], out[0x04]), (3, 14));
        assert_eq!(out[15 * 512], 16);
        let other = plan(IconKind::Scsi, StartBase::Zero, 656_365).unwrap();
        let mut img = Cursor::new(vec![0u8; 512]);
        assert!(write(&mut img, &other, StartBase::Zero, Some(&loader)).is_err());
    }
}
