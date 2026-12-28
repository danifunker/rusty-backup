//! IDEDOS, the ZX Spectrum +3e hard-disk partition scheme (also used by ZXMMC / DivIDE +3e
//! ROMs). The system partition starts at C0/H0/S1 (or C0/H1/S1 beside an MBR) and holds the
//! table: 64-byte entries, the first describing the system partition itself, named
//! `PLUSIDEDOS` and six spaces. An entry: name (0..16), type (16), start cylinder (17, LE16)
//! and head (19), end cylinder (20, LE16) and head (22), largest logical sector (23, LE32),
//! type-specific data from 27. The system entry's data: cylinders (32, LE16), heads (34),
//! sectors per track (35), sectors per cylinder (36, LE16), most partitions (38, LE16). A
//! +3DOS partition (type 3) carries its CP/M XDPB from byte 32 (SPT, BSH, BLM, EXM, DSM,
//! DRM, AL0, AL1, CKS, OFF, PSH, PHM). Free space is a type 0xFF entry. Logical sectors are
//! 512 bytes; images from 8-bit interfaces, which keep 256 bytes a sector, are not read.
//! Layout per the Sinclair Wiki's IDEDOS page.

use std::io::{Read, Seek, SeekFrom};

use crate::PartitionError;

pub const SIGNATURE: &[u8; 16] = b"PLUSIDEDOS      ";
pub const ENTRY_LEN: usize = 64;
pub const TYPE_SYSTEM: u8 = 0x01;
pub const TYPE_PLUS3DOS: u8 = 0x03;
pub const TYPE_FREE: u8 = 0xFF;

fn bad(msg: String) -> PartitionError {
    PartitionError::Layout(format!("IDEDOS: {msg}"))
}

fn le16(b: &[u8], o: usize) -> u32 {
    u32::from(u16::from_le_bytes([b[o], b[o + 1]]))
}

fn le32(b: &[u8], o: usize) -> u32 {
    u32::from_le_bytes([b[o], b[o + 1], b[o + 2], b[o + 3]])
}

/// One IDEDOS table entry.
#[derive(Debug, Clone, PartialEq, Eq, serde::Serialize, serde::Deserialize)]
pub struct IdedosEntry {
    /// Its slot in the table; 0 is the system partition.
    pub slot: usize,
    pub name: String,
    pub kind: u8,
    pub start_cyl: u32,
    pub start_head: u32,
    pub end_cyl: u32,
    pub end_head: u32,
    pub largest_sector: u32,
    pub raw: Vec<u8>,
}

impl IdedosEntry {
    fn parse(slot: usize, e: &[u8]) -> Self {
        IdedosEntry {
            slot,
            name: String::from_utf8_lossy(&e[..16]).trim_end().to_string(),
            kind: e[16],
            start_cyl: le16(e, 17),
            start_head: u32::from(e[19]),
            end_cyl: le16(e, 20),
            end_head: u32::from(e[22]),
            largest_sector: le32(e, 23),
            raw: e.to_vec(),
        }
    }

    pub fn type_name(&self) -> &'static str {
        match self.kind {
            0x01 => "IDEDOS system",
            0x02 => "IDEDOS swap",
            0x03 => "+3DOS",
            0x04 => "CP/M",
            0x05 => "IDEDOS boot",
            0x0F => "IDEDOS movie",
            0x10 => "FAT16",
            0x20 => "UZIX",
            0x30 => "TR-DOS image",
            0x31 => "+D/SAMDOS image",
            0x32 => "MB-02 image",
            0x33 => "TOS A.2 image",
            0x40..=0x49 => "CP/M disk image",
            0xFE => "bad space",
            0xFF => "free space",
            _ => "IDEDOS partition",
        }
    }

    /// Sectors from the start of its first track.
    pub fn sectors(&self) -> u64 {
        u64::from(self.largest_sector) + 1
    }
}

/// A parsed IDEDOS table.
#[derive(Debug, Clone, PartialEq, Eq, serde::Serialize, serde::Deserialize)]
pub struct IdedosTable {
    /// The system partition's first sector (0, or one track in beside an MBR).
    pub table_lba: u64,
    pub cylinders: u32,
    pub heads: u32,
    pub sectors_per_track: u32,
    pub max_partitions: u32,
    pub entries: Vec<IdedosEntry>,
}

impl IdedosTable {
    /// The LBA where cylinder `c`, head `h` starts.
    pub fn lba(&self, c: u32, h: u32) -> u64 {
        (u64::from(c) * u64::from(self.heads) + u64::from(h)) * u64::from(self.sectors_per_track)
    }

    /// The table at LBA 0, or at the start of the second track when an MBR is at 0.
    pub fn detect<R: Read + Seek>(r: &mut R) -> Option<Self> {
        let mut s = [0u8; 512];
        r.seek(SeekFrom::Start(0)).ok()?;
        r.read_exact(&mut s).ok()?;
        if &s[..16] == SIGNATURE {
            return Self::parse(r, 0).ok();
        }
        if s[510..] != [0x55, 0xAA] {
            return None;
        }
        // Beside an MBR the table is at C0/H1/S1: try the common track lengths.
        for spt in [63u64, 32, 17, 16] {
            r.seek(SeekFrom::Start(spt * 512)).ok()?;
            if r.read_exact(&mut s).is_ok() && &s[..16] == SIGNATURE {
                return Self::parse(r, spt).ok();
            }
        }
        None
    }

    pub fn parse<R: Read + Seek>(r: &mut R, table_lba: u64) -> Result<Self, PartitionError> {
        let mut first = [0u8; 512];
        r.seek(SeekFrom::Start(table_lba * 512))?;
        r.read_exact(&mut first)?;
        if &first[..16] != SIGNATURE || first[16] != TYPE_SYSTEM {
            return Err(bad("no PLUSIDEDOS system partition".into()));
        }
        let sys = IdedosEntry::parse(0, &first[..ENTRY_LEN]);
        let (cylinders, heads, spt) =
            (le16(&first, 32), u32::from(first[34]), u32::from(first[35]));
        let max_partitions = le16(&first, 38).max(1);
        if heads == 0 || spt == 0 || cylinders == 0 {
            return Err(bad("the system partition gives no geometry".into()));
        }
        let bytes = (max_partitions as usize * ENTRY_LEN).min(sys.sectors() as usize * 512);
        let mut table = vec![0u8; bytes];
        r.seek(SeekFrom::Start(table_lba * 512))?;
        r.read_exact(&mut table)?;
        let entries = table
            .chunks_exact(ENTRY_LEN)
            .enumerate()
            .map(|(i, e)| IdedosEntry::parse(i, e))
            .filter(|e| e.kind != 0)
            .collect();
        Ok(IdedosTable {
            table_lba,
            cylinders,
            heads,
            sectors_per_track: spt,
            max_partitions,
            entries,
        })
    }

    /// The partitions to list: everything but the system partition, free and bad space.
    pub fn partitions(&self) -> impl Iterator<Item = &IdedosEntry> {
        self.entries
            .iter()
            .filter(|e| !matches!(e.kind, TYPE_SYSTEM | TYPE_FREE | 0xFE))
    }

    pub fn start_lba(&self, e: &IdedosEntry) -> u64 {
        self.lba(e.start_cyl, e.start_head)
    }
}

/// A +3DOS partition's CP/M parameters, from its XDPB.
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub struct Plus3Dpb {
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
}

impl Plus3Dpb {
    pub fn parse(raw: &[u8]) -> Self {
        let w = |o: usize| u16::from_le_bytes([raw[32 + o], raw[33 + o]]);
        Plus3Dpb {
            spt: w(0),
            bsh: raw[34],
            blm: raw[35],
            exm: raw[36],
            dsm: w(5),
            drm: w(7),
            al0: raw[41],
            al1: raw[42],
            cks: w(11),
            off: w(13),
            psh: raw[47],
            phm: raw[48],
        }
    }

    /// The most blocks this partition can hold without changing the directory's pointer width.
    pub fn max_dsm(&self) -> u16 {
        match self.dsm < 256 {
            true => 255,
            false => u16::MAX,
        }
    }

    /// Bytes from the partition's start the data area reaches with `dsm`.
    pub fn bytes_for(&self, dsm: u16) -> u64 {
        u64::from(self.off) * u64::from(self.spt) * 128
            + (u64::from(dsm) + 1) * (128u64 << self.bsh)
    }
}

/// The 512-byte sectors (starting at `table_lba`) an edit writes.
pub type Writes = Vec<(u64, [u8; 512])>;

/// Plan growing or shrinking entry `slot` to `new_sectors` (whole tracks are kept: the size
/// rounds down to one), on a disk of `disk_sectors`. A +3DOS partition's XDPB takes the block
/// count the new size holds, capped where its directory's pointers would change width. A free
/// entry the partition grows into shrinks or goes; the system entry's cylinders follow the disk.
pub fn plan_resize<R: Read + Seek>(
    r: &mut R,
    table: &IdedosTable,
    slot: usize,
    new_sectors: u64,
    disk_sectors: u64,
) -> Result<Writes, PartitionError> {
    let spt = u64::from(table.sectors_per_track);
    let heads = u64::from(table.heads);
    let e = table
        .entries
        .iter()
        .find(|e| e.slot == slot)
        .ok_or_else(|| bad(format!("there is no partition in slot {slot}")))?;
    let start = table.start_lba(e);
    let tracks = new_sectors / spt;
    if tracks == 0 {
        return Err(bad("a partition is at least one track".into()));
    }
    let mut sectors = tracks * spt;
    let mut raw = e.raw.clone();
    if e.kind == TYPE_PLUS3DOS {
        let dpb = Plus3Dpb::parse(&raw);
        let records = sectors * 4;
        let data = records.saturating_sub(u64::from(dpb.off) * u64::from(dpb.spt));
        let blocks = data / (u64::from(dpb.blm) + 1);
        if blocks <= u64::from(dpb.drm) / 32 + 1 {
            return Err(bad("the partition would not hold its directory".into()));
        }
        let dsm = (blocks - 1).min(u64::from(dpb.max_dsm())) as u16;
        // Past the most blocks its pointers address, the rest of the partition holds nothing.
        let tracks = dpb.bytes_for(dsm).div_ceil(spt * 512);
        sectors = tracks * spt;
        raw[37..39].copy_from_slice(&dsm.to_le_bytes());
    }
    let end = start + sectors;
    if end > disk_sectors {
        return Err(bad(format!(
            "the partition would end past the disk, at sector {end}"
        )));
    }
    let disk_cyls = disk_sectors / (spt * heads);
    if end > disk_cyls * spt * heads {
        return Err(bad(
            "the partition would run past the disk's last whole cylinder".into(),
        ));
    }
    let last_track = start / spt + tracks - 1;
    let (ec, eh) = (last_track / heads, last_track % heads);
    raw[20..22].copy_from_slice(&(ec as u16).to_le_bytes());
    raw[22] = eh as u8;
    raw[23..27].copy_from_slice(&((sectors - 1) as u32).to_le_bytes());
    let mut changed: Vec<(usize, Vec<u8>)> = vec![(slot, raw)];
    // Whatever starts inside the new extent must be free space, which gives way.
    for o in table
        .entries
        .iter()
        .filter(|o| o.slot != slot && o.slot != 0)
    {
        let (os, oe) = (table.start_lba(o), table.start_lba(o) + o.sectors());
        if os < end && oe > start {
            if o.kind != TYPE_FREE {
                return Err(bad(format!(
                    "partition {} ({}) is in the way",
                    o.slot, o.name
                )));
            }
            let mut f = o.raw.clone();
            if oe <= end {
                f.iter_mut().for_each(|b| *b = 0);
            } else {
                let c = end / (spt * heads);
                let h = (end / spt) % heads;
                f[17..19].copy_from_slice(&(c as u16).to_le_bytes());
                f[19] = h as u8;
                f[23..27].copy_from_slice(&((oe - end - 1) as u32).to_le_bytes());
            }
            changed.push((o.slot, f));
        }
    }
    if disk_cyls as u32 > table.cylinders {
        let mut s = table.entries[0].raw.clone();
        s[32..34].copy_from_slice(&(disk_cyls.min(0xFFFF) as u16).to_le_bytes());
        changed.push((0, s));
    }
    let mut writes: Writes = Vec::new();
    for (slot, bytes) in changed {
        let at = table.table_lba * 512 + (slot * ENTRY_LEN) as u64;
        let lba = at / 512;
        let mut sector = match writes.iter().position(|w| w.0 == lba) {
            Some(i) => writes.remove(i).1,
            None => {
                let mut s = [0u8; 512];
                r.seek(SeekFrom::Start(lba * 512))?;
                r.read_exact(&mut s)?;
                s
            }
        };
        let o = (at % 512) as usize;
        sector[o..o + ENTRY_LEN].copy_from_slice(&bytes);
        writes.push((lba, sector));
    }
    Ok(writes)
}

#[cfg(test)]
mod tests {
    use super::*;
    use std::io::Cursor;

    const SPT: u32 = 32;
    const HEADS: u32 = 4;

    fn entry(t: &mut [u8], slot: usize, name: &str, kind: u8, (sc, sh): (u32, u32), tracks: u32) {
        let e = &mut t[slot * 64..slot * 64 + 64];
        e[..16].fill(b' ');
        e[..name.len()].copy_from_slice(name.as_bytes());
        e[16] = kind;
        e[17..19].copy_from_slice(&(sc as u16).to_le_bytes());
        e[19] = sh as u8;
        let last = sc * HEADS + sh + tracks - 1;
        e[20..22].copy_from_slice(&((last / HEADS) as u16).to_le_bytes());
        e[22] = (last % HEADS) as u8;
        e[23..27].copy_from_slice(&(tracks * SPT - 1).to_le_bytes());
    }

    /// 64 cylinders of 4 x 32: the system partition on track 0, a +3DOS partition of 64
    /// tracks (1 MiB, 2 KiB blocks), then free space to the end.
    fn disk() -> Vec<u8> {
        let mut d = vec![0u8; 64 * 4 * 32 * 512];
        let t = &mut d[..];
        entry(t, 0, "PLUSIDEDOS", TYPE_SYSTEM, (0, 0), 1);
        t[32..34].copy_from_slice(&64u16.to_le_bytes());
        t[34] = HEADS as u8;
        t[35] = SPT as u8;
        t[36..38].copy_from_slice(&((HEADS * SPT) as u16).to_le_bytes());
        t[38..40].copy_from_slice(&8u16.to_le_bytes());
        entry(t, 1, "GAMES", TYPE_PLUS3DOS, (0, 1), 64);
        let x = &mut t[64 + 32..64 + 64];
        x[0..2].copy_from_slice(&128u16.to_le_bytes()); // SPT: 32 x 512 / 128
        x[2] = 4; // BSH: 2 KiB blocks
        x[3] = 15;
        x[4] = 0; // EXM for DSM >= 256
        x[5..7].copy_from_slice(&511u16.to_le_bytes());
        x[7..9].copy_from_slice(&511u16.to_le_bytes());
        x[9] = 0xFF;
        x[10] = 0xFF;
        entry(t, 2, "", TYPE_FREE, (16, 1), 64 * 4 - 65);
        d
    }

    #[test]
    fn reads_the_table() {
        let t = IdedosTable::detect(&mut Cursor::new(disk())).unwrap();
        let p: Vec<_> = t.partitions().collect();
        assert_eq!(p.len(), 1);
        assert_eq!((t.start_lba(p[0]), p[0].sectors()), (32, 2048));
        assert_eq!(Plus3Dpb::parse(&p[0].raw).dsm, 511);
    }

    #[test]
    fn a_grow_takes_the_free_space_and_the_xdpb_follows() {
        let mut d = disk();
        let t = IdedosTable::detect(&mut Cursor::new(&d)).unwrap();
        let w = plan_resize(&mut Cursor::new(&d), &t, 1, 4096, 64 * 128).unwrap();
        for (lba, s) in w {
            d[lba as usize * 512..lba as usize * 512 + 512].copy_from_slice(&s);
        }
        let t = IdedosTable::detect(&mut Cursor::new(&d)).unwrap();
        let p = t.entries.iter().find(|e| e.slot == 1).unwrap();
        assert_eq!(p.sectors(), 4096);
        assert_eq!(Plus3Dpb::parse(&p.raw).dsm, 1023);
        let f = t.entries.iter().find(|e| e.slot == 2).unwrap();
        assert_eq!(
            (t.start_lba(f), t.start_lba(f) + f.sectors()),
            (32 + 4096, 64 * 128)
        );
    }

    #[test]
    fn a_grow_stops_where_the_pointers_change_width_and_refuses_a_neighbour() {
        let mut d = disk();
        // An 8-bit-pointer partition: 255 blocks at most.
        d[64 + 32 + 5..64 + 32 + 7].copy_from_slice(&127u16.to_le_bytes());
        let t = IdedosTable::detect(&mut Cursor::new(&d)).unwrap();
        let w = plan_resize(&mut Cursor::new(&d), &t, 1, 8000, 64 * 128).unwrap();
        let s = &w[0].1;
        assert_eq!(u16::from_le_bytes([s[64 + 37], s[64 + 38]]), 255);
        let mut d = disk();
        entry(&mut d, 2, "OTHER", TYPE_PLUS3DOS, (16, 1), 8);
        let t = IdedosTable::detect(&mut Cursor::new(&d)).unwrap();
        assert!(plan_resize(&mut Cursor::new(&d), &t, 1, 4096, 64 * 128).is_err());
    }
}
