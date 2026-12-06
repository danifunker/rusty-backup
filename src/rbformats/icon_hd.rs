//! ICON / LEXICON hard-disk images: undo head padding and apply the bad-block table.
//!
//! An ICON hard disk starts with a header block (block 1): a geometry record at +0x10
//! (`02`, heads at +0x13, u32 total blocks at +0x14, sectors per cylinder at +0x18, sectors
//! per track at +0x1C, the first sector number on a track at +0x1E (1 for a PC BIOS, 0 for
//! the WD1002), `03` at +0x2F) and a bad-block-table record at +0x30 (spares +0x33, u16 BBT
//! start block +0x35, u16 BBT length +0x39). The boot loader's block and length are at +0x02 /
//! +0x04 for the ICON ROM and at +0x24 / +0x28 for the PC netcard ROM. The BBT holds 8-byte
//! entries `{u32 bad, u32 replacement}` (1-based blocks); a bad block of 0 marks an unused
//! entry, so on a healthy drive nothing is remapped.
//!
//! The MBR table in the same block stores a QNX 2 partition's start 1-based on release 4.10
//! (LEXICON) disks and 0-based on release 5.00 disks; [`start_base`] tells them apart and
//! [`rebase_starts`] moves a disk between releases. `icon_blank` makes blank disks.
//!
//! The MFM reader that images these drives can write 8 heads per cylinder whatever
//! the drive has; a 6-head ST-251 then carries two zero heads in every cylinder. Such
//! a file is exactly `cylinders x 8 x 17` blocks for the header's `T / (h x 17)`
//! cylinders. [`IconHd`] presents the drive's own geometry: the first `h x 17` blocks
//! of every `8 x 17`, with bad blocks read from (and written to) their replacements.

use std::collections::HashMap;
use std::io::{self, Read, Seek, SeekFrom, Write};
use std::path::Path;

const SECTOR: u64 = 512;
const SPT: u64 = 17;
const PADDED_HEADS: u64 = 8;

/// The geometry and remap table read from an ICON header.
#[derive(Debug, Clone, Default, PartialEq, Eq)]
pub struct IconLayout {
    /// Heads of the real drive; `Some` only when the file pads every cylinder to 8 heads.
    pub padded_heads: Option<u64>,
    /// Logical blocks of the drive (`T` from the header).
    pub total_blocks: u64,
    /// Bad block -> replacement block, both 0-based sectors.
    pub remap: HashMap<u64, u64>,
}

impl IconLayout {
    /// Whether presenting the drive needs anything beyond the plain file.
    pub fn needs_mapping(&self) -> bool {
        self.padded_heads.is_some() || !self.remap.is_empty()
    }
}

/// Whether a partition's first two blocks show it was never formatted: all zero apart from the
/// 16-byte stamp the ICON's `fdisk` leaves at the end of block 1 (seen on a real ST-251).
pub fn looks_unformatted(head: &[u8; 1024]) -> bool {
    head[..496].iter().all(|&b| b == 0) && head[512..].iter().all(|&b| b == 0)
}

/// Whether `sector0` is an ICON hard-disk header.
pub fn is_icon_header(sector0: &[u8]) -> bool {
    sector0.len() >= 512
        && sector0[0x10] == 0x02
        && sector0[0x2F] == 0x03
        && sector0[0x1FE..0x200] == [0x55, 0xAA]
}

/// Read the layout of an ICON hard-disk image of `file_len` bytes; `None` when it isn't one.
pub fn read_layout<R: Read + Seek>(r: &mut R, file_len: u64) -> Option<IconLayout> {
    let mut s0 = [0u8; 512];
    r.seek(SeekFrom::Start(0)).ok()?;
    r.read_exact(&mut s0).ok()?;
    if !is_icon_header(&s0) {
        return None;
    }
    let heads = u64::from(s0[0x13]);
    let total = u64::from(u32::from_le_bytes([s0[0x14], s0[0x15], s0[0x16], s0[0x17]]));
    if heads == 0 || total == 0 {
        return None;
    }
    let padded = (heads < PADDED_HEADS
        && total % (heads * SPT) == 0
        && file_len == total / (heads * SPT) * PADDED_HEADS * SPT * SECTOR)
        .then_some(heads);
    let mut layout = IconLayout {
        padded_heads: padded,
        total_blocks: total,
        remap: HashMap::new(),
    };
    // The BBT sits in the first cylinder, which head padding does not move.
    let start = u64::from(u16::from_le_bytes([s0[0x35], s0[0x36]]));
    let len = u64::from(u16::from_le_bytes([s0[0x39], s0[0x3A]]));
    if start >= 1 && len > 0 && start + len <= heads * SPT {
        let mut bbt = vec![0u8; (len * SECTOR) as usize];
        r.seek(SeekFrom::Start((start - 1) * SECTOR)).ok()?;
        r.read_exact(&mut bbt).ok()?;
        for e in bbt.chunks_exact(8) {
            let bad = u64::from(u32::from_le_bytes([e[0], e[1], e[2], e[3]]));
            let good = u64::from(u32::from_le_bytes([e[4], e[5], e[6], e[7]]));
            if bad != 0 && good != 0 && bad <= total && good <= total {
                layout.remap.insert(bad - 1, good - 1);
            }
        }
    }
    let _ = r.seek(SeekFrom::Start(0));
    Some(layout)
}

/// The layout of the ICON hard-disk image at `path`, when it needs mapping.
pub fn layout_for_path(path: &Path) -> Option<IconLayout> {
    let mut f = std::fs::File::open(path).ok()?;
    let len = f.metadata().ok()?.len();
    read_layout(&mut f, len).filter(IconLayout::needs_mapping)
}

/// An ICON hard-disk image seen with the drive's own geometry and its bad blocks remapped.
pub struct IconHd<T> {
    inner: T,
    layout: IconLayout,
    pos: u64,
}

impl<T: Seek> IconHd<T> {
    pub fn new(inner: T, layout: IconLayout) -> Self {
        Self {
            inner,
            layout,
            pos: 0,
        }
    }

    fn len(&self) -> u64 {
        self.layout.total_blocks * SECTOR
    }

    /// File offset of logical sector `s`.
    fn physical(&self, s: u64) -> u64 {
        let s = *self.layout.remap.get(&s).unwrap_or(&s);
        let sector = match self.layout.padded_heads {
            Some(h) => {
                let per = h * SPT;
                s / per * PADDED_HEADS * SPT + s % per
            }
            None => s,
        };
        sector * SECTOR
    }

    /// The contiguous file run for the logical position: (file offset, bytes until a sector end).
    fn run(&self) -> (u64, u64) {
        let s = self.pos / SECTOR;
        let within = self.pos % SECTOR;
        (self.physical(s) + within, SECTOR - within)
    }
}

impl<T: Read + Seek> Read for IconHd<T> {
    fn read(&mut self, buf: &mut [u8]) -> io::Result<usize> {
        if self.pos >= self.len() || buf.is_empty() {
            return Ok(0);
        }
        let (at, room) = self.run();
        let n = (buf.len() as u64).min(room).min(self.len() - self.pos) as usize;
        self.inner.seek(SeekFrom::Start(at))?;
        let got = self.inner.read(&mut buf[..n])?;
        self.pos += got as u64;
        Ok(got)
    }
}

impl<T: Write + Seek> Write for IconHd<T> {
    fn write(&mut self, buf: &[u8]) -> io::Result<usize> {
        if self.pos >= self.len() {
            return Err(io::Error::new(
                io::ErrorKind::UnexpectedEof,
                "write past the end of the ICON drive",
            ));
        }
        let (at, room) = self.run();
        let n = (buf.len() as u64).min(room).min(self.len() - self.pos) as usize;
        self.inner.seek(SeekFrom::Start(at))?;
        let put = self.inner.write(&buf[..n])?;
        self.pos += put as u64;
        Ok(put)
    }

    fn flush(&mut self) -> io::Result<()> {
        self.inner.flush()
    }
}

impl<T: Seek> Seek for IconHd<T> {
    fn seek(&mut self, to: SeekFrom) -> io::Result<u64> {
        let next = match to {
            SeekFrom::Start(n) => n as i128,
            SeekFrom::End(d) => self.len() as i128 + d as i128,
            SeekFrom::Current(d) => self.pos as i128 + d as i128,
        };
        if next < 0 {
            return Err(io::Error::new(
                io::ErrorKind::InvalidInput,
                "seek before start",
            ));
        }
        self.pos = next as u64;
        Ok(self.pos)
    }
}

// ---- Resizing a disk

/// Cylinders a WD1002 (the ICON1 / LEXICON MFM controller) can address.
const WD1002_CYLINDERS: u64 = 1024;
/// Heads a WD1002 can select.
const WD1002_HEADS: u64 = 8;

/// Whether an ICON drive record is for the WD1002 MFM controller: it numbers sectors from 0.
fn is_wd1002(s0: &[u8]) -> bool {
    s0[0x1E] == 0
}

/// The most sectors an ICON disk can grow to on its controller: 1,024 cylinders x 8 heads on a
/// WD1002 (68 MiB at 17 sectors per track); `None` for a SCSI drive, which has no such limit.
pub fn max_sectors(s0: &[u8]) -> Option<u64> {
    is_wd1002(s0).then(|| WD1002_CYLINDERS * WD1002_HEADS * u64::from(s0[0x1C].max(1)))
}

/// A drive record's geometry: (cylinders, heads, sectors per track).
pub fn geometry(s0: &[u8]) -> (u64, u64, u64) {
    let heads = u64::from(s0[0x13].max(1));
    let spt = u64::from(s0[0x1C].max(1));
    let total = u64::from(u32::from_le_bytes([s0[0x14], s0[0x15], s0[0x16], s0[0x17]]));
    (total / (heads * spt), heads, spt)
}

/// Restate an ICON drive record for a disk of `total` sectors: the total, in whole cylinders,
/// and on a WD1002 up to 8 heads so the cylinders stay within 1,024. Sectors per track stay.
pub fn resize_record(s0: &mut [u8; 512], total: u64) -> Result<(), String> {
    if let Some(max) = max_sectors(s0) {
        if total > max {
            return Err(format!(
                "an ICON1 / LEXICON disk (WD1002 MFM controller) holds at most {max} sectors ({}: \
                 1,024 cylinders x 8 heads x {} sectors)",
                disk_core::display::format_size(max * SECTOR),
                s0[0x1C]
            ));
        }
    }
    let (_, mut heads, spt) = geometry(s0);
    if is_wd1002(s0) && total / (heads * spt) > WD1002_CYLINDERS {
        heads = WD1002_HEADS;
    }
    let whole = total / (heads * spt) * heads * spt;
    let total32 = u32::try_from(whole).map_err(|_| "an ICON disk tops out at 2 TiB".to_string())?;
    s0[0x13] = heads as u8;
    s0[0x14..0x18].copy_from_slice(&total32.to_le_bytes());
    s0[0x18..0x1A].copy_from_slice(&((heads * spt) as u16).to_le_bytes());
    Ok(())
}

// ---- Partition-start convention

/// How an ICON disk's QNX 2 entries (types 07-09) count their starts; the system release sets it.
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub enum StartBase {
    /// The entry names the QNX 2 volume's first sector: release 5.00.
    Zero,
    /// The entry names the sector after it: release 4.10 (LEXICON).
    One,
}

impl StartBase {
    pub fn other(self) -> Self {
        match self {
            StartBase::Zero => StartBase::One,
            StartBase::One => StartBase::Zero,
        }
    }

    pub fn label(self) -> &'static str {
        match self {
            StartBase::Zero => "0-based",
            StartBase::One => "1-based",
        }
    }

    /// The ICON system release that stores starts this way.
    pub fn release(self) -> &'static str {
        match self {
            StartBase::Zero => "5.00",
            StartBase::One => "4.10",
        }
    }

    /// The CLI spelling: `zero-based` / `one-based`.
    pub fn parse(s: &str) -> Option<Self> {
        match s.to_ascii_lowercase().as_str() {
            "zero-based" | "0-based" | "zero" | "0" => Some(StartBase::Zero),
            "one-based" | "1-based" | "one" | "1" => Some(StartBase::One),
            _ => None,
        }
    }
}

/// An ICON table's QNX 2 entries: (slot, stored start).
fn qnx2_entries(sector0: &[u8]) -> Vec<(usize, u32)> {
    (0..4)
        .filter_map(|i| {
            let e = &sector0[0x1BE + 16 * i..0x1BE + 16 * (i + 1)];
            let start = u32::from_le_bytes([e[8], e[9], e[10], e[11]]);
            (matches!(e[4], 0x07..=0x09) && start >= 1).then_some((i, start))
        })
        .collect()
}

/// Which convention an ICON disk's QNX 2 entries use, judged by where their roots are.
/// `None` for a disk that isn't ICON, has no formatted QNX 2 partition, or mixes the two.
pub fn start_base<R: Read + Seek>(r: &mut R) -> Option<StartBase> {
    let mut s0 = [0u8; 512];
    r.seek(SeekFrom::Start(0)).ok()?;
    r.read_exact(&mut s0).ok()?;
    if !is_icon_header(&s0) {
        return None;
    }
    let mut found = None;
    for (_, start) in qnx2_entries(&s0) {
        let at = u64::from(start) * SECTOR;
        let base = if crate::fs::qnx2::looks_like_qnx2(r, at) {
            StartBase::Zero
        } else if crate::fs::qnx2::looks_like_qnx2(r, at - SECTOR) {
            StartBase::One
        } else {
            continue;
        };
        if found.is_some_and(|f| f != base) {
            return None;
        }
        found = Some(base);
    }
    let _ = r.seek(SeekFrom::Start(0));
    found
}

/// [`start_base`] of the image file at `path`, read through its drive geometry.
pub fn start_base_of_path(path: &Path) -> Option<StartBase> {
    let mut f = std::io::BufReader::new(std::fs::File::open(path).ok()?);
    match layout_for_path(path) {
        Some(layout) => start_base(&mut IconHd::new(f, layout)),
        None => start_base(&mut f),
    }
}

/// One rewritten entry: its slot (0-based) and stored start before and after.
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub struct Rebased {
    pub slot: usize,
    pub from: u32,
    pub to: u32,
}

/// Copy the ICON disk at `src` to `dest` with its QNX 2 entries stored `to` the other
/// convention; every other byte is copied as is. `progress(done, total)` returning false cancels.
pub fn rebase_starts(
    src: &Path,
    dest: &Path,
    to: StartBase,
    mut progress: impl FnMut(u64, u64) -> bool,
) -> io::Result<Vec<Rebased>> {
    let bad = |m: String| io::Error::new(io::ErrorKind::InvalidInput, m);
    // Creating the output would truncate the input it names.
    if crate::model::same_file(src, dest) {
        return Err(bad("the output is the input; pick another file".into()));
    }
    let from = start_base_of_path(src)
        .ok_or_else(|| bad("not an ICON hard disk with a QNX 2 partition".into()))?;
    if from == to {
        return Err(bad(format!(
            "its partition starts are already {}",
            to.label()
        )));
    }
    let mut input = std::fs::File::open(src)?;
    let total = input.metadata()?.len();
    let mut s0 = [0u8; 512];
    input.read_exact(&mut s0)?;
    let mut rebased = Vec::new();
    for (slot, start) in qnx2_entries(&s0) {
        let moved = match to {
            StartBase::One => start.checked_add(1),
            StartBase::Zero => start.checked_sub(1),
        };
        let Some(moved) = moved else {
            return Err(bad(format!("partition {} has no room to move", slot + 1)));
        };
        rebased.push(Rebased {
            slot,
            from: start,
            to: moved,
        });
    }
    for r in &rebased {
        let at = 0x1BE + 16 * r.slot + 8;
        s0[at..at + 4].copy_from_slice(&r.to.to_le_bytes());
    }
    // A failed or cancelled copy leaves no partial image behind.
    let copied = copy_after_header(&mut input, dest, &s0, total, &mut progress);
    if copied.is_err() {
        let _ = std::fs::remove_file(dest);
    }
    copied.map(|_| rebased)
}

/// Write `s0` then the rest of `input` (positioned just past its first sector) to `dest`.
fn copy_after_header(
    input: &mut std::fs::File,
    dest: &Path,
    s0: &[u8; 512],
    total: u64,
    progress: &mut impl FnMut(u64, u64) -> bool,
) -> io::Result<()> {
    let mut out = std::fs::File::create(dest)?;
    out.write_all(s0)?;
    let mut buf = vec![0u8; 1 << 20];
    let mut done = SECTOR;
    loop {
        let n = input.read(&mut buf)?;
        if n == 0 {
            break;
        }
        out.write_all(&buf[..n])?;
        done += n as u64;
        if !progress(done, total) {
            return Err(io::Error::new(io::ErrorKind::Interrupted, "cancelled"));
        }
    }
    out.sync_all()
}

#[cfg(test)]
mod tests {
    use super::*;
    use std::io::Cursor;

    /// A 6-head, 2-cylinder drive stored with 8 heads per cylinder, each sector filled with its LBA.
    fn padded(remap: &[(u32, u32)]) -> (Vec<u8>, u64) {
        let total = 2 * 6 * SPT;
        let mut img = vec![0u8; (2 * 8 * SPT * SECTOR) as usize];
        for s in 0..total {
            let phys = s / (6 * SPT) * 8 * SPT + s % (6 * SPT);
            let at = (phys * SECTOR) as usize;
            img[at..at + SECTOR as usize].fill(s as u8);
        }
        let h = &mut img[..512];
        h[0x10] = 0x02;
        h[0x13] = 6;
        h[0x14..0x18].copy_from_slice(&(total as u32).to_le_bytes());
        h[0x2F] = 0x03;
        h[0x35] = 2;
        h[0x39] = 1;
        h[0x1FE] = 0x55;
        h[0x1FF] = 0xAA;
        for (k, &(bad, good)) in remap.iter().enumerate() {
            let at = 512 + k * 8;
            img[at..at + 4].copy_from_slice(&bad.to_le_bytes());
            img[at + 4..at + 8].copy_from_slice(&good.to_le_bytes());
        }
        (img, total)
    }

    #[test]
    fn padding_heads_are_skipped() {
        let (img, total) = padded(&[]);
        let layout = read_layout(&mut Cursor::new(&img), img.len() as u64).unwrap();
        assert_eq!(layout.padded_heads, Some(6));
        let mut hd = IconHd::new(Cursor::new(img), layout);
        let mut all = Vec::new();
        hd.read_to_end(&mut all).unwrap();
        assert_eq!(all.len() as u64, total * SECTOR);
        // Logical sector 102 (cylinder 1, head 0) comes from file sector 136, past the padding.
        assert_eq!(all[(102 * SECTOR + 7) as usize], 102);
        assert_eq!(all[(203 * SECTOR) as usize], 203);
    }

    #[test]
    fn bad_blocks_read_and_write_their_replacements() {
        // Block 50 (sector 49) is bad, replaced by block 200 (sector 199); an unused entry has bad 0.
        let (img, _) = padded(&[(0, 21), (50, 200)]);
        let layout = read_layout(&mut Cursor::new(&img), img.len() as u64).unwrap();
        assert_eq!(layout.remap.len(), 1);
        let mut hd = IconHd::new(Cursor::new(img), layout);
        let mut b = [0u8; 4];
        hd.seek(SeekFrom::Start(49 * SECTOR)).unwrap();
        hd.read_exact(&mut b).unwrap();
        assert_eq!(b, [199; 4]);
        hd.seek(SeekFrom::Start(49 * SECTOR)).unwrap();
        hd.write_all(b"BAD!").unwrap();
        let img = hd.inner.into_inner();
        let phys = (199 / (6 * SPT) * 8 * SPT + 199 % (6 * SPT)) * SECTOR;
        assert_eq!(&img[phys as usize..phys as usize + 4], b"BAD!");
    }

    #[test]
    fn an_unpadded_healthy_disk_needs_no_mapping() {
        let mut img = vec![0u8; 102 * 512];
        img[0x10] = 0x02;
        img[0x13] = 6;
        img[0x14..0x18].copy_from_slice(&102u32.to_le_bytes());
        img[0x2F] = 0x03;
        img[0x1FE] = 0x55;
        img[0x1FF] = 0xAA;
        let layout = read_layout(&mut Cursor::new(&img), img.len() as u64).unwrap();
        assert!(!layout.needs_mapping());
    }

    /// An ICON disk (no padding) whose one QNX 2 entry stores `stored` and whose root is at `root`.
    fn icon_disk(stored: u32, root: usize) -> Vec<u8> {
        let mut img = vec![0u8; 64 * 512];
        img[0x10] = 0x02;
        img[0x2F] = 0x03;
        img[0x1BE + 4] = 0x07;
        img[0x1BE + 8..0x1BE + 12].copy_from_slice(&stored.to_le_bytes());
        img[0x1BE + 12..0x1BE + 16].copy_from_slice(&34u32.to_le_bytes());
        img[510] = 0x55;
        img[511] = 0xAA;
        let b1 = root * 512;
        img[b1 + 68] = 0x40;
        img[b1 + 68 + 1..b1 + 68 + 5].copy_from_slice(&3u32.to_le_bytes());
        img[b1 + 68 + 26] = 0x25;
        let ext = (root + 2) * 512;
        img[ext + 8..ext + 12].copy_from_slice(&4u32.to_le_bytes());
        img
    }

    #[test]
    fn start_base_reads_where_the_root_is() {
        assert_eq!(
            start_base(&mut Cursor::new(icon_disk(30, 30))),
            Some(StartBase::Zero)
        );
        assert_eq!(
            start_base(&mut Cursor::new(icon_disk(30, 29))),
            Some(StartBase::One)
        );
        let mut plain = icon_disk(30, 30);
        plain[0x10] = 0;
        assert_eq!(start_base(&mut Cursor::new(plain)), None);
    }

    #[test]
    fn rebasing_moves_only_the_qnx2_starts_and_round_trips() {
        let dir = tempfile::tempdir().unwrap();
        let (src, one, back) = (
            dir.path().join("zero.img"),
            dir.path().join("one.img"),
            dir.path().join("back.img"),
        );
        let original = icon_disk(30, 30);
        std::fs::write(&src, &original).unwrap();
        let got = rebase_starts(&src, &one, StartBase::One, |_, _| true).unwrap();
        assert_eq!(
            got,
            vec![Rebased {
                slot: 0,
                from: 30,
                to: 31
            }]
        );
        let written = std::fs::read(&one).unwrap();
        assert_eq!(&written[0x1BE + 8..0x1BE + 12], &31u32.to_le_bytes());
        assert_eq!(written[512..], original[512..]);
        assert_eq!(start_base_of_path(&one), Some(StartBase::One));
        // Already 1-based, and writing over the input, are both refused.
        assert!(rebase_starts(&one, &back, StartBase::One, |_, _| true).is_err());
        assert!(rebase_starts(&src, &src, StartBase::One, |_, _| true).is_err());
        rebase_starts(&one, &back, StartBase::Zero, |_, _| true).unwrap();
        assert_eq!(std::fs::read(&back).unwrap(), original);
    }

    #[test]
    fn a_resized_lexicon_record_stays_within_the_wd1002() {
        // The LEXICON 10 MB disk's record: 4 heads x 17, 20,808 sectors.
        let mut s0 = [0u8; 512];
        s0[0x10] = 2;
        s0[0x13] = 4;
        s0[0x14..0x18].copy_from_slice(&20_808u32.to_le_bytes());
        s0[0x18] = 68;
        s0[0x1C] = 17;
        s0[0x2F] = 3;
        assert_eq!(max_sectors(&s0), Some(139_264));
        // 34 MB still fits 4 heads; 40 MB needs 8; 340 MB is past the controller.
        let mut a = s0;
        resize_record(&mut a, 69_632).unwrap();
        assert_eq!(geometry(&a), (1024, 4, 17));
        let mut b = s0;
        resize_record(&mut b, 81_920).unwrap();
        assert_eq!(geometry(&b), (602, 8, 17));
        assert_eq!(&b[0x18..0x1A], &136u16.to_le_bytes());
        assert!(resize_record(&mut s0.clone(), 696_320).is_err());
        // A SCSI record (first sector 1) has no controller limit.
        let mut scsi = s0;
        scsi[0x1E] = 1;
        assert_eq!(max_sectors(&scsi), None);
    }
}
