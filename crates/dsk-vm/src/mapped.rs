//! Four growing-disk formats that are one idea, a table from disk block to file offset: read-only.
//!
//! - **VDI** (VirtualBox): a header at 0, a table of 32-bit block numbers, then the blocks. Fixed
//!   disks use the same table.
//! - **VHDX** (Hyper-V): two region tables at 192 and 256 KiB name the block table and the metadata.
//!   Table entries hold a state and an offset in MiB; every so often one is for a sector bitmap.
//! - **Parallels** (`.hds`, or a flat `.hdd`): a 64-byte header, then a table of 32-bit offsets, in
//!   sectors or in blocks depending on the magic.
//! - **QED** (QEMU's short-lived QCOW2 successor): two table levels of 64-bit offsets.
//!
//! The tables are read through one cached page, so memory stays the same for any disk size.
//!
//! Disks that depend on another file (differencing, snapshots, backing files) are refused, and so is
//! a VHDX whose log still holds changes: it would read as an older, possibly torn, state. A Parallels
//! disk that is in use, or whose `DiskDescriptor.xml` lists snapshots or parts, is refused for the same
//! reasons ([`check_parallels_bundle`]).

use std::io::{self, Read, Seek, SeekFrom};

use std::path::Path;

use anyhow::{bail, Result};

const VDI_SIGNATURE: u32 = 0xBEDA_107F;
/// Parallels sets this while a disk is open (`Yont`).
const PARALLELS_IN_USE: u32 = 0x746F_6E59;
const PAGE: u64 = 64 * 1024;
const MIB: u64 = 1 << 20;
const VHDX_BAT: [u8; 16] = guid(0x2DC2_7766, 0xF623, 0x4200, 0x9D64_115E_9BFD_4A08);
const VHDX_METADATA: [u8; 16] = guid(0x8B7C_A206, 0x4790, 0x4B9A, 0xB8FE_575F_050F_886E);
const VHDX_FILE_PARAMS: [u8; 16] = guid(0xCAA1_6737, 0xFA36, 0x4D43, 0xB3B6_33F0_AA44_E76B);
const VHDX_DISK_SIZE: [u8; 16] = guid(0x2FA5_4224, 0xCD1B, 0x4876, 0xB211_5DBE_D83B_F4B8);
const VHDX_SECTOR_SIZE: [u8; 16] = guid(0x8141_BF1D, 0xA96F, 0x4709, 0xBA47_F233_A8FA_AB5F);

/// A GUID's on-disk bytes: three little-endian fields, then eight bytes in order.
const fn guid(a: u32, b: u16, c: u16, d: u64) -> [u8; 16] {
    let (a, b, c, d) = (
        a.to_le_bytes(),
        b.to_le_bytes(),
        c.to_le_bytes(),
        d.to_be_bytes(),
    );
    [
        a[0], a[1], a[2], a[3], b[0], b[1], c[0], c[1], d[0], d[1], d[2], d[3], d[4], d[5], d[6],
        d[7],
    ]
}

fn le16(b: &[u8], o: usize) -> u16 {
    u16::from_le_bytes([b[o], b[o + 1]])
}

fn le32(b: &[u8], o: usize) -> u32 {
    u32::from_le_bytes([b[o], b[o + 1], b[o + 2], b[o + 3]])
}

fn le64(b: &[u8], o: usize) -> u64 {
    u64::from(le32(b, o)) | u64::from(le32(b, o + 4)) << 32
}

#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub enum MappedKind {
    Vdi,
    Vhdx,
    Parallels,
    Qed,
}

impl MappedKind {
    /// The format `head`, the file's first 512 bytes, belongs to.
    pub fn detect(head: &[u8]) -> Option<Self> {
        if head.len() < 512 {
            return None;
        }
        if le32(head, 64) == VDI_SIGNATURE && le16(head, 70) == 1 {
            Some(Self::Vdi)
        } else if head.starts_with(b"vhdxfile") {
            Some(Self::Vhdx)
        } else if head.starts_with(b"WithoutFreeSpace") || head.starts_with(b"WithouFreSpacExt") {
            Some(Self::Parallels)
        } else if head.starts_with(b"QED\0") {
            Some(Self::Qed)
        } else {
            None
        }
    }

    pub fn name(self) -> &'static str {
        match self {
            Self::Vdi => "VirtualBox VDI",
            Self::Vhdx => "Hyper-V VHDX",
            Self::Parallels => "Parallels disk",
            Self::Qed => "QED",
        }
    }
}

/// How a block number becomes a file offset.
#[derive(Debug, Clone, Copy)]
enum Table {
    /// 32-bit block numbers at `at`; data starts at `data`, `stride` bytes apart.
    Vdi { at: u64, data: u64, stride: u64 },
    /// 64-bit entries at `at`, with a bitmap entry after every `ratio`.
    Vhdx { at: u64, ratio: u64 },
    /// 32-bit offsets at byte 64, in units of `unit` bytes.
    Parallels { unit: u64 },
    /// Two levels of 64-bit offsets, `entries` to a table.
    Qed { l1: u64, entries: u64 },
}

/// Any [`MappedKind`] image as the flat disk it holds.
pub struct MappedReader<R> {
    inner: R,
    kind: MappedKind,
    table: Table,
    size: u64,
    block: u64,
    file_len: u64,
    /// Table entries that exist, for formats that say so.
    entries: u64,
    page: Option<(u64, Vec<u8>)>,
    pos: u64,
}

impl<R: Read + Seek> MappedReader<R> {
    pub fn open(mut inner: R) -> Result<Self> {
        let file_len = inner.seek(SeekFrom::End(0))?;
        let mut head = [0u8; 512];
        inner.seek(SeekFrom::Start(0))?;
        inner.read_exact(&mut head)?;
        let Some(kind) = MappedKind::detect(&head) else {
            bail!("not a VDI, VHDX, Parallels or QED disk image");
        };
        let (table, size, block, entries) = match kind {
            MappedKind::Vdi => open_vdi(&head)?,
            MappedKind::Vhdx => open_vhdx(&mut inner)?,
            MappedKind::Parallels => open_parallels(&head)?,
            MappedKind::Qed => open_qed(&head)?,
        };
        if size.div_ceil(block) > entries {
            bail!("{}: the block table is too short for the disk", kind.name());
        }
        Ok(Self {
            inner,
            kind,
            table,
            size,
            block,
            file_len,
            entries,
            page: None,
            pos: 0,
        })
    }

    pub fn kind(&self) -> MappedKind {
        self.kind
    }

    /// Size of the disk the image holds.
    pub fn len(&self) -> u64 {
        self.size
    }

    pub fn is_empty(&self) -> bool {
        self.size == 0
    }

    /// `N` bytes of a table. Entries are aligned to their size, so they never straddle two pages.
    fn entry<const N: usize>(&mut self, at: u64) -> io::Result<[u8; N]> {
        let start = at / PAGE * PAGE;
        if self.page.as_ref().map(|p| p.0) != Some(start) {
            let mut page = Vec::new();
            self.inner.seek(SeekFrom::Start(start))?;
            self.inner.by_ref().take(PAGE).read_to_end(&mut page)?;
            self.page = Some((start, page));
        }
        let page = &self.page.as_ref().expect("just loaded").1;
        let from = (at - start) as usize;
        let mut out = [0u8; N];
        match page.get(from..from + N) {
            Some(bytes) => out.copy_from_slice(bytes),
            None => return Err(damaged(self.kind, "its block table is cut short")),
        }
        Ok(out)
    }

    fn entry32(&mut self, at: u64) -> io::Result<u64> {
        Ok(u32::from_le_bytes(self.entry(at)?).into())
    }

    fn entry64(&mut self, at: u64) -> io::Result<u64> {
        Ok(u64::from_le_bytes(self.entry(at)?))
    }

    /// Where a block's data is in the file; `None` reads as zeros.
    fn locate(&mut self, block: u64) -> io::Result<Option<u64>> {
        debug_assert!(block < self.entries);
        let at = match self.table {
            Table::Vdi { at, data, stride } => match self.entry32(at + block * 4)? {
                // Never written, or discarded since.
                0xFFFF_FFFF | 0xFFFF_FFFE => None,
                n => Some(data + n * stride),
            },
            Table::Vhdx { at, ratio } => {
                let e = self.entry64(at + (block + block / ratio) * 8)?;
                match e & 7 {
                    6 => Some(e >> 20 << 20),
                    0..=3 => None,
                    _ => return Err(damaged(self.kind, "a block has an unknown state")),
                }
            }
            Table::Parallels { unit } => match self.entry32(64 + block * 4)? {
                0 => None,
                n => Some(n * unit),
            },
            Table::Qed { l1, entries } => match self.entry64(l1 + block / entries * 8)? {
                0 => None,
                l2 if l2 % 8 != 0 => return Err(damaged(self.kind, "a table is misplaced")),
                l2 => match self.entry64(l2.saturating_add(block % entries * 8))? {
                    0 | 1 => None,
                    n => Some(n),
                },
            },
        };
        match at {
            Some(at) if at >= self.file_len => {
                Err(damaged(self.kind, "a block lies past the end of the file"))
            }
            at => Ok(at),
        }
    }
}

fn damaged(kind: MappedKind, what: &str) -> io::Error {
    let text = format!("{}: {what}", kind.name());
    io::Error::new(io::ErrorKind::InvalidData, text)
}

/// The table, the disk size, the block size and how many blocks the table covers.
type Opened = (Table, u64, u64, u64);

fn open_vdi(h: &[u8; 512]) -> Result<Opened> {
    match le32(h, 76) {
        1 | 2 => {}
        3 | 4 => bail!(
            "this VDI only holds the changes against a parent disk (a snapshot). \
             Merge it in VirtualBox first, or clone the machine"
        ),
        other => bail!("VirtualBox VDI: unknown image type {other}"),
    }
    let (block, extra) = (u64::from(le32(h, 376)), u64::from(le32(h, 380)));
    if !block.is_power_of_two() || !(512..=1 << 30).contains(&block) {
        bail!("VirtualBox VDI: bad block size {block}");
    }
    let at = u64::from(le32(h, 340));
    if at % 4 != 0 {
        bail!("VirtualBox VDI: the block table is misplaced");
    }
    let table = Table::Vdi {
        at,
        data: u64::from(le32(h, 344)) + extra,
        stride: block + extra,
    };
    Ok((table, le64(h, 368), block, le32(h, 384).into()))
}

fn open_parallels(h: &[u8; 512]) -> Result<Opened> {
    if le32(h, 16) != 2 {
        bail!("Parallels disk: unknown version {}", le32(h, 16));
    }
    if le32(h, 44) == PARALLELS_IN_USE {
        bail!(
            "this Parallels disk is in use or was not closed cleanly, so its block table may be out \
             of date. Start the virtual machine and shut it down, then retry"
        );
    }
    let extended = h.starts_with(b"WithouFreSpacExt");
    let sectors = if extended {
        le64(h, 36)
    } else {
        le32(h, 36).into()
    };
    let block = u64::from(le32(h, 28)) * 512;
    if !(512..=1 << 30).contains(&block) {
        bail!("Parallels disk: bad block size {block}");
    }
    let unit = if extended { block } else { 512 };
    let size = sectors.checked_mul(512).filter(|&s| s < 1 << 62);
    let Some(size) = size else {
        bail!("Parallels disk: bad disk size");
    };
    Ok((Table::Parallels { unit }, size, block, le32(h, 32).into()))
}

/// Refuse a Parallels image that its bundle's descriptor says is only part of a disk.
pub fn check_parallels_bundle(image: &Path) -> Result<()> {
    let Some(file) = image.parent().map(|p| p.join("DiskDescriptor.xml")) else {
        return Ok(());
    };
    let Ok(file) = std::fs::File::open(file) else {
        return Ok(());
    };
    let mut raw = Vec::new();
    file.take(MIB).read_to_end(&mut raw)?;
    let text = String::from_utf8_lossy(&raw);
    let name = image.file_name().unwrap_or_default().to_string_lossy();
    if !text.contains(&format!("<File>{name}</File>")) {
        return Ok(());
    }
    // One <Storage> is one stretch of the disk; each <Image> in it is a layer.
    let (parts, layers) = (
        text.matches("<Storage>").count(),
        text.matches("<Image>").count(),
    );
    if parts > 1 {
        bail!("this Parallels disk is split into {parts} files, and this is only one of them");
    }
    if layers > 1 {
        bail!(
            "this Parallels disk has snapshots, so one file does not hold all of it. \
             Delete the snapshots in Parallels (which merges them), then retry"
        );
    }
    Ok(())
}

fn open_qed(h: &[u8; 512]) -> Result<Opened> {
    let (block, tables, features) = (u64::from(le32(h, 4)), u64::from(le32(h, 8)), le64(h, 16));
    if features & 1 != 0 {
        bail!("this QED image depends on a backing file, which is not supported");
    }
    if features & !0b111 != 0 {
        bail!("QED: unknown feature bits {features:#x}");
    }
    if !block.is_power_of_two() || !(4096..=64 << 20).contains(&block) {
        bail!("QED: bad cluster size {block}");
    }
    if !tables.is_power_of_two() || tables > 16 {
        bail!("QED: bad table size {tables}");
    }
    let (l1, entries) = (le64(h, 40), block * tables / 8);
    if l1 % 8 != 0 {
        bail!("QED: the block table is misplaced");
    }
    Ok((
        Table::Qed { l1, entries },
        le64(h, 48),
        block,
        entries * entries,
    ))
}

fn read_at<R: Read + Seek>(inner: &mut R, at: u64, len: usize) -> Result<Vec<u8>> {
    let mut buf = vec![0u8; len];
    inner.seek(SeekFrom::Start(at))?;
    inner.read_exact(&mut buf)?;
    Ok(buf)
}

fn open_vhdx<R: Read + Seek>(inner: &mut R) -> Result<Opened> {
    // The valid header with the higher sequence number is current.
    let mut current = None;
    for at in [64 * 1024, 128 * 1024] {
        let h = read_at(inner, at, 4096)?;
        if h.starts_with(b"head") && crc32c(&h) == le32(&h, 4) {
            let newer = current.as_ref().map_or(true, |(seq, _)| le64(&h, 8) > *seq);
            if newer {
                current = Some((le64(&h, 8), h[48..64].iter().any(|&b| b != 0)));
            }
        }
    }
    let Some((_, log_in_use)) = current else {
        bail!("Hyper-V VHDX: neither header is intact");
    };
    if log_in_use {
        bail!(
            "this VHDX was not closed cleanly and still has changes in its log. \
             Attach it once in Windows (or run `qemu-img check -r all`), then retry"
        );
    }

    let mut regions = None;
    for at in [192 * 1024, 256 * 1024] {
        let t = read_at(inner, at, 64 * 1024)?;
        if t.starts_with(b"regi") && crc32c(&t) == le32(&t, 4) {
            regions = Some(t);
            break;
        }
    }
    let Some(regions) = regions else {
        bail!("Hyper-V VHDX: neither region table is intact");
    };
    let count = (le32(&regions, 8) as usize).min(2047);
    let region = |id: &[u8; 16]| {
        let mut all = regions[16..].chunks_exact(32).take(count);
        let hit = all.find(|e| e[..16] == id[..])?;
        Some((le64(hit, 16), u64::from(le32(hit, 24))))
    };
    let (Some((bat, bat_len)), Some((meta, _))) = (region(&VHDX_BAT), region(&VHDX_METADATA))
    else {
        bail!("Hyper-V VHDX: the block table or the metadata is missing");
    };

    let table = read_at(inner, meta, 64 * 1024)?;
    if !table.starts_with(b"metadata") {
        bail!("Hyper-V VHDX: the metadata table is damaged");
    }
    let count = usize::from(le16(&table, 10)).min(2047);
    let mut item = |id: &[u8; 16], len: usize| -> Result<Vec<u8>> {
        let mut all = table[32..].chunks_exact(32).take(count);
        match all.find(|e| e[..16] == id[..]) {
            Some(e) => read_at(inner, meta.saturating_add(le32(e, 16).into()), len),
            None => bail!("Hyper-V VHDX: a required metadata item is missing"),
        }
    };
    let params = item(&VHDX_FILE_PARAMS, 8)?;
    let size = le64(&item(&VHDX_DISK_SIZE, 8)?, 0);
    let sector = u64::from(le32(&item(&VHDX_SECTOR_SIZE, 4)?, 0));
    if le32(&params, 4) & 2 != 0 {
        bail!(
            "this VHDX only holds the changes against a parent disk (a checkpoint). \
             Merge it in Hyper-V first"
        );
    }
    let block = u64::from(le32(&params, 0));
    if !block.is_power_of_two() || !(MIB..=256 * MIB).contains(&block) {
        bail!("Hyper-V VHDX: bad block size {block}");
    }
    if sector != 512 && sector != 4096 {
        bail!("Hyper-V VHDX: bad sector size {sector}");
    }
    let ratio = (sector << 23) / block;
    let slots = bat_len / 8;
    let entries = slots - slots / (ratio + 1);
    if bat % 8 != 0 {
        bail!("Hyper-V VHDX: the block table is misplaced");
    }
    Ok((Table::Vhdx { at: bat, ratio }, size, block, entries))
}

/// CRC-32C of a VHDX structure, with its own checksum field (bytes 4 to 8) taken as zero.
fn crc32c(data: &[u8]) -> u32 {
    let mut crc = u32::MAX;
    for (i, &b) in data.iter().enumerate() {
        crc ^= u32::from(if (4..8).contains(&i) { 0 } else { b });
        for _ in 0..8 {
            crc = (crc >> 1) ^ (0x82F6_3B78 & (crc & 1).wrapping_neg());
        }
    }
    !crc
}

impl<R: Read + Seek> Read for MappedReader<R> {
    fn read(&mut self, buf: &mut [u8]) -> io::Result<usize> {
        if self.pos >= self.size || buf.is_empty() {
            return Ok(0);
        }
        let intra = self.pos % self.block;
        let n = (buf.len() as u64)
            .min(self.block - intra)
            .min(self.size - self.pos) as usize;
        let buf = &mut buf[..n];
        buf.fill(0);
        if let Some(at) = self.locate(self.pos / self.block)? {
            self.inner.seek(SeekFrom::Start(at + intra))?;
            // A QED file may end inside its last cluster, the rest never written; the others write whole blocks.
            let mut got = 0;
            while got < n {
                match self.inner.read(&mut buf[got..]) {
                    Ok(0) if self.kind == MappedKind::Qed => break,
                    Ok(0) => return Err(damaged(self.kind, "the file is cut short")),
                    Ok(k) => got += k,
                    Err(e) if e.kind() == io::ErrorKind::Interrupted => {}
                    Err(e) => return Err(e),
                }
            }
        }
        self.pos += n as u64;
        Ok(n)
    }
}

impl<R: Read + Seek> Seek for MappedReader<R> {
    fn seek(&mut self, pos: SeekFrom) -> io::Result<u64> {
        let to = match pos {
            SeekFrom::Start(n) => Some(n),
            SeekFrom::End(n) => self.size.checked_add_signed(n),
            SeekFrom::Current(n) => self.pos.checked_add_signed(n),
        };
        self.pos = to.ok_or_else(|| {
            io::Error::new(
                io::ErrorKind::InvalidInput,
                "seek before the start of the disk",
            )
        })?;
        Ok(self.pos)
    }
}

#[cfg(test)]
mod tests {
    use super::*;
    use std::io::Cursor;

    /// 40 MiB disks `qemu-img convert` made from one raw file (tests/fixtures/vm-disks/README.md).
    const ALL: [(&str, MappedKind); 9] = [
        ("vdi.vdi", MappedKind::Vdi),
        ("static.vdi", MappedKind::Vdi),
        ("dynamic.vhdx", MappedKind::Vhdx),
        ("fixed.vhdx", MappedKind::Vhdx),
        ("small-blocks.vhdx", MappedKind::Vhdx),
        ("parallels.hds", MappedKind::Parallels),
        ("parallels-64k.hds", MappedKind::Parallels),
        ("qed.qed", MappedKind::Qed),
        ("qed-8k.qed", MappedKind::Qed),
    ];

    fn fixture(name: &str) -> Vec<u8> {
        let path = format!(
            "{}/../../tests/fixtures/vm-disks/{name}.zst",
            env!("CARGO_MANIFEST_DIR")
        );
        zstd::decode_all(&std::fs::read(path).unwrap()[..]).unwrap()
    }

    /// The disk every fixture holds: each marked sector starts with its own number.
    fn check(img: Vec<u8>, name: &str) {
        let mut r = MappedReader::open(Cursor::new(img)).unwrap();
        assert_eq!(r.len(), 40 * MIB + 512, "{name}");
        let marked = [
            0u64, 1, 127, 128, 2047, 2048, 40_000, 65_535, 65_536, 81_920,
        ];
        let mut disk = vec![0u8; (40 * MIB + 512) as usize];
        for s in marked {
            let text = format!("sector {s:08}\n");
            disk[s as usize * 512..][..text.len()].copy_from_slice(text.as_bytes());
        }
        let mut got = Vec::new();
        r.read_to_end(&mut got).unwrap();
        assert!(got == disk, "{name}");
        // A read that starts and ends inside blocks.
        r.seek(SeekFrom::End(-600)).unwrap();
        let mut tail = Vec::new();
        r.read_to_end(&mut tail).unwrap();
        assert!(tail == disk[disk.len() - 600..], "{name}");
    }

    #[test]
    fn every_format_reads_the_same_disk() {
        for (name, kind) in ALL {
            let img = fixture(name);
            assert_eq!(MappedKind::detect(&img), Some(kind), "{name}");
            check(img, name);
        }
    }

    #[test]
    fn dependent_and_dirty_disks_are_refused() {
        let refusal = |img: Vec<u8>| match MappedReader::open(Cursor::new(img)) {
            Ok(_) => panic!("opened"),
            Err(e) => e.to_string(),
        };
        let mut vdi = fixture("vdi.vdi");
        vdi[76] = 4;
        assert!(refusal(vdi).contains("snapshot"));
        let mut qed = fixture("qed.qed");
        qed[16] |= 1;
        assert!(refusal(qed).contains("backing file"));

        let mut vhdx = fixture("dynamic.vhdx");
        for at in [64 * 1024, 128 * 1024] {
            vhdx[at + 48] = 1;
            let sum = crc32c(&vhdx[at..at + 4096]);
            vhdx[at + 4..at + 8].copy_from_slice(&sum.to_le_bytes());
        }
        assert!(refusal(vhdx.clone()).contains("log"));
        vhdx[64 * 1024 + 100] ^= 1;
        vhdx[128 * 1024 + 100] ^= 1;
        assert!(refusal(vhdx).contains("neither header"));
    }

    #[test]
    fn a_cut_file_is_an_error_where_it_was_cut() {
        for name in ["vdi.vdi", "static.vdi", "dynamic.vhdx", "parallels.hds"] {
            let mut img = fixture(name);
            let mut whole = MappedReader::open(Cursor::new(&img)).unwrap();
            let blocks = whole.len().div_ceil(whole.block);
            let last = (0..blocks).filter_map(|b| whole.locate(b).unwrap()).max();
            img.truncate(last.unwrap() as usize + 100);
            let mut r = MappedReader::open(Cursor::new(img)).unwrap();
            let err = r.read_to_end(&mut Vec::new()).unwrap_err();
            assert!(err.to_string().contains("cut short"), "{name}: {err}");
        }
    }

    #[test]
    fn parallels_disks_in_use_or_in_parts_are_refused() {
        let mut img = fixture("parallels.hds");
        img[44..48].copy_from_slice(&PARALLELS_IN_USE.to_le_bytes());
        let err = MappedReader::open(Cursor::new(img)).err().unwrap();
        assert!(err.to_string().contains("in use"), "{err}");

        let dir = tempfile::tempdir().unwrap();
        let disk = dir.path().join("a.hds");
        let part = |files: &[&str]| {
            let images = files
                .iter()
                .map(|f| format!("<Image><Type>Compressed</Type><File>{f}</File></Image>"));
            format!("<Storage>{}</Storage>", images.collect::<String>())
        };
        let verdict = |parts: &[String]| {
            let xml = format!("<StorageData>{}</StorageData>", parts.concat());
            std::fs::write(dir.path().join("DiskDescriptor.xml"), xml).unwrap();
            check_parallels_bundle(&disk).map_err(|e| e.to_string())
        };
        assert!(check_parallels_bundle(&disk).is_ok());
        assert!(verdict(&[part(&["a.hds"])]).is_ok());
        // Another disk's descriptor says nothing about this file.
        assert!(verdict(&[part(&["b.hds", "c.hds"])]).is_ok());
        assert!(verdict(&[part(&["a.hds", "b.hds"])])
            .unwrap_err()
            .contains("snapshots"));
        assert!(verdict(&[part(&["a.hds"]), part(&["b.hds"])])
            .unwrap_err()
            .contains("split"));
    }

    #[test]
    fn one_damaged_vhdx_copy_is_not_fatal() {
        let mut img = fixture("dynamic.vhdx");
        img[192 * 1024 + 20] ^= 1;
        check(img, "region table");
    }
}
