//! AIX LVM (AIX 3.x-7.x volume groups), single physical volume: read, and resize the PV.
//!
//! Every AIX disk is an LVM physical volume. Sector 0 holds the IBM IPL record
//! (EBCDIC `IBMA`, `0xC9C2D4C1`); PowerPC machines also put a PReP-style MBR there.
//! Sector 7 holds the LVM record. Everything is big-endian and counted in 512-byte
//! sectors. Layout facts come from Linux's `block/partitions/aix.c` (format
//! documentation only) and were checked against an AIX 4.3.3 rootvg.
//!
//! LVM record (sector 7, magic `_LVM`): VGDA length at 24, the two VGDA copies'
//! sectors at 28 and 32, `log2` of the physical-partition size at 46, version at 60
//! (1 from AIX 4.x, 8 from AIX 5.1, same layout).
//!
//! VGDA (at its first sector): timestamp (`u32` seconds, `u32` microseconds) at 0,
//! `u16` LV count at 24, `u16` maximum LVs at 26, `u16` PV count at 30. The LV
//! descriptors follow at sector +1, 32 bytes each, one per possible LV: `u16`
//! logical-partition count at 14 (`0` = unused). LV names are 64-byte strings
//! starting 33 sectors before the VGDA's end. The PV descriptor is at sector +17:
//! `u16` PP count at 16, sector of PP 0 at 20, then one 32-byte entry per
//! physical partition from 32: `u16` LV index (1-based) at 0, `u16` logical
//! partition (1-based, `0` = free) at 6. A mirrored LP shows up more than once;
//! the first copy is used.
//!
//! Resizing ([`resize_pv`]) also reads the VGSA (stale-partition bits from 12, 127
//! bytes per PV slot; the `chvg -t` factor at 4076), the bad-block pool AIX keeps
//! at the end of the disk (`reloc_psn` at 36, length at 40) and the defect
//! directory at sector 8. See `docs/grow_survey.md` section 9.

use std::io::{self, Read, Seek, SeekFrom, Write};

use serde::{Deserialize, Serialize};

use super::pv_resize::{
    copy_bytes, floor_extents, invalid, plan_grow, plan_moves, read_at, write_at, ExtentMap,
    PvBounds, PvGeometry,
};
use super::LogicalVolume;

/// IBM IPL record magic at sector 0: `IBMA` in EBCDIC.
pub const IPL_MAGIC: [u8; 4] = [0xC9, 0xC2, 0xD4, 0xC1];
const SECTOR: u64 = 512;
const LVM_RECORD_SECTOR: u64 = 7;
const LVD_BYTES: usize = 32;
const PPE_BYTES: usize = 32;
/// `struct pvd` holds at most this many partition entries.
const MAX_PPS: usize = 1016;
/// 32 MiB: far above any VGDA AIX writes.
const MAX_VGDA_SECTORS: u64 = 65_536;

/// A single-PV AIX volume group as seen from this disk.
#[derive(Debug, Clone, PartialEq, Eq, Serialize, Deserialize)]
pub struct AixLvm {
    /// Byte offset of physical partition 0.
    pub pp_start: u64,
    pub pp_size: u64,
    pub pp_count: u32,
    /// Physical volumes the VGDA lists; more than one means a multi-disk group.
    pub pv_count: u32,
    /// `(LV number, volume)` for every LV in use, named from the VGDA (`hd4`, `hd2`, ...).
    pub volumes: Vec<(u32, LogicalVolume)>,
    /// Sector 0 carries the IBM IPL record.
    pub has_ipl: bool,
}

impl AixLvm {
    /// Parse the LVM record and the newer VGDA copy, or `None` when the disk has none.
    pub fn detect<R: Read + Seek>(reader: &mut R) -> Option<Self> {
        let mut s0 = [0u8; 4];
        reader.seek(SeekFrom::Start(0)).ok()?;
        reader.read_exact(&mut s0).ok()?;
        let mut rec = [0u8; 512];
        reader
            .seek(SeekFrom::Start(LVM_RECORD_SECTOR * SECTOR))
            .ok()?;
        reader.read_exact(&mut rec).ok()?;
        if &rec[0..4] != b"_LVM" || !known_version(&rec) {
            return None;
        }
        let vgda_len = be32(&rec, 24) as u64;
        let shift = be16(&rec, 46) as u32;
        // Real VGDAs are a few thousand sectors; a corrupt length must not size a huge buffer.
        if !(20..=30).contains(&shift) || !(64..=MAX_VGDA_SECTORS).contains(&vgda_len) {
            return None;
        }
        let pp_size = 1u64 << shift;
        let vgda_sector = [be32(&rec, 28), be32(&rec, 32)]
            .iter()
            .filter(|&&s| s != 0)
            .filter_map(|&s| {
                let mut h = [0u8; 8];
                reader.seek(SeekFrom::Start(s as u64 * SECTOR)).ok()?;
                reader.read_exact(&mut h).ok()?;
                Some(((be32(&h, 0), be32(&h, 4)), s as u64))
            })
            .max()?
            .1;
        let mut vgda = vec![0u8; (vgda_len * SECTOR) as usize];
        reader.seek(SeekFrom::Start(vgda_sector * SECTOR)).ok()?;
        reader.read_exact(&mut vgda).ok()?;
        Self::from_vgda(&vgda, pp_size, s0 == IPL_MAGIC)
    }

    fn from_vgda(vgda: &[u8], pp_size: u64, has_ipl: bool) -> Option<Self> {
        let max_lvs = be16(vgda, 26) as usize;
        let pv_count = be16(vgda, 30) as u32;
        let names_at = vgda.len().checked_sub(33 * SECTOR as usize)?;
        let pvd = 17 * SECTOR as usize;
        if max_lvs == 0 || pvd + 32 > vgda.len() || names_at + max_lvs * 64 > vgda.len() {
            return None;
        }
        let pp_count = (be16(vgda, pvd + 16) as usize).min(MAX_PPS);
        let pp_start = be32(vgda, pvd + 20) as u64 * SECTOR;
        if pvd + 32 + pp_count * PPE_BYTES > vgda.len() {
            return None;
        }
        let mut found: Vec<Vec<(u64, u64)>> = vec![Vec::new(); max_lvs + 1];
        for pp in 0..pp_count {
            let e = pvd + 32 + pp * PPE_BYTES;
            let (lv, lp) = (be16(vgda, e) as usize, be16(vgda, e + 6) as u64);
            if lp != 0 && (1..=max_lvs).contains(&lv) {
                found[lv].push((lp - 1, pp_start + pp as u64 * pp_size));
            }
        }
        let volumes = (1..=max_lvs)
            .filter_map(|lv| {
                let lps = be16(vgda, SECTOR as usize + (lv - 1) * LVD_BYTES + 14) as u64;
                (lps != 0).then(|| {
                    let raw = &vgda[names_at + (lv - 1) * 64..names_at + lv * 64];
                    let name =
                        String::from_utf8_lossy(raw.split(|&b| b == 0).next().unwrap_or(&[]))
                            .trim()
                            .to_string();
                    let name = if name.is_empty() {
                        format!("lv{lv}")
                    } else {
                        name
                    };
                    let vol = LogicalVolume::from_extents(
                        name,
                        lps,
                        pp_size,
                        std::mem::take(&mut found[lv]),
                    );
                    (lv as u32, vol)
                })
            })
            .collect();
        Some(Self {
            pp_start,
            pp_size,
            pp_count: pp_count as u32,
            pv_count,
            volumes,
            has_ipl,
        })
    }
}

/// IPL record words holding the boot and service images' first sector.
const IPL_BOOT_LV_START: usize = 44;
const IPL_SER_LV_START: usize = 108;
/// Byte offset in a VGSA of the factor `chvg -t` sets (one PV slot holds 1016 x factor PPs).
const VGSA_FACTOR: usize = 4076;
/// Where a VGSA's stale-partition bitmaps start, 127 bytes per PV slot.
const VGSA_STALE: usize = 12;

/// Everything a PV resize reads, and what it rewrites.
struct PvLayout {
    rec: Vec<u8>,
    vgda: Vec<u8>,
    vgda_psn: [u64; 2],
    pp_count: usize,
    psn1: u64,
    pp_sectors: u64,
    max_pps: usize,
    /// The bad-block relocation pool: `(sector, length)`, and the sectors after it to the disk end.
    reloc: (u64, u64),
    tail: u64,
    map: ExtentMap,
    pinned: Vec<u16>,
    names: Vec<String>,
}

impl PvLayout {
    fn read<F: Read + Seek>(f: &mut F, disk_bytes: u64) -> io::Result<Self> {
        let disk = disk_bytes / SECTOR;
        let ipl = read_at(f, 0, 512)?;
        let rec = read_at(f, LVM_RECORD_SECTOR * SECTOR, 512)?;
        if &rec[0..4] != b"_LVM" || !known_version(&rec) {
            return Err(invalid("no AIX LVM record at sector 7".into()));
        }
        let vgda_len = be32(&rec, 24) as u64;
        let shift = be16(&rec, 46) as u32;
        if !(20..=30).contains(&shift) || !(64..=MAX_VGDA_SECTORS).contains(&vgda_len) {
            return Err(invalid("the AIX LVM record is damaged".into()));
        }
        let vgda_psn = [be32(&rec, 28) as u64, be32(&rec, 32) as u64];
        let mut copies = Vec::new();
        for &psn in vgda_psn.iter().filter(|&&p| p != 0) {
            let v = read_at(f, psn * SECTOR, (vgda_len * SECTOR) as usize)?;
            // A copy whose trailer stamp differs from its header was cut off mid-write.
            if v[0..8] == v[v.len() - 512..v.len() - 504] {
                copies.push(((be32(&v, 0), be32(&v, 4)), v));
            }
        }
        let vgda = copies
            .into_iter()
            .max_by_key(|c| c.0)
            .ok_or_else(|| invalid("neither VGDA copy is whole".into()))?
            .1;
        if vgda_psn.contains(&0) {
            return Err(invalid(
                "this disk holds one VGDA copy; AIX writes two on a single-disk group".into(),
            ));
        }
        let numpvs = be16(&vgda, 30);
        if numpvs != 1 {
            return Err(invalid(format!("the volume group spans {numpvs} disks")));
        }
        if be16(&vgda, 36) != 0 {
            return Err(invalid(
                "a big volume group (mkvg -B) is not resized here".into(),
            ));
        }
        let vgsa_len = be32(&rec, 48) as usize * SECTOR as usize;
        let mut factor = 1usize;
        for psn in [be32(&rec, 52), be32(&rec, 56)].iter().filter(|&&p| p != 0) {
            let sa = read_at(f, *psn as u64 * SECTOR, vgsa_len)?;
            if sa.len() < VGSA_FACTOR + 2 {
                return Err(invalid("the VGSA is shorter than AIX writes".into()));
            }
            factor = (be16(&sa, VGSA_FACTOR) as usize).max(1);
            if sa[VGSA_STALE..VGSA_STALE + 127 * factor]
                .iter()
                .any(|&b| b != 0)
            {
                return Err(invalid(
                    "the volume group has stale partitions: run syncvg -v in AIX first".into(),
                ));
            }
        }
        let max_lvs = be16(&vgda, 26) as usize;
        let pvd = 17 * SECTOR as usize;
        let names_at = vgda.len() - 33 * SECTOR as usize;
        let max_pps = MAX_PPS * factor;
        if max_lvs == 0 || pvd + 32 + max_pps * PPE_BYTES > names_at {
            return Err(invalid("the VGDA has no room for its partition map".into()));
        }
        let pp_count = be16(&vgda, pvd + 16) as usize;
        let psn1 = be32(&vgda, pvd + 20) as u64;
        let pp_sectors = (1u64 << shift) / SECTOR;
        if pp_count > max_pps {
            return Err(invalid(
                "the PV lists more partitions than its VGDA holds".into(),
            ));
        }
        let map: ExtentMap = (0..pp_count)
            .map(|pp| {
                let e = pvd + 32 + pp * PPE_BYTES;
                let (lv, lp) = (be16(&vgda, e), be32(&vgda, e + 4));
                (lv != 0 && lp != 0).then_some((lv, lp))
            })
            .collect();
        let names = (1..=max_lvs)
            .map(|lv| {
                let raw = &vgda[names_at + (lv - 1) * 64..names_at + lv * 64];
                let n = String::from_utf8_lossy(raw.split(|&b| b == 0).next().unwrap_or(&[]));
                match n.trim() {
                    "" => format!("lv{lv}"),
                    n => n.to_string(),
                }
            })
            .collect();
        // The firmware and the PReP entries find the boot image by its sector, so it stays.
        let mut pinned = Vec::new();
        for at in [IPL_BOOT_LV_START, IPL_SER_LV_START] {
            let psn = be32(&ipl, at) as u64;
            if ipl[0..4] == IPL_MAGIC && psn >= psn1 {
                let pp = ((psn - psn1) / pp_sectors) as usize;
                if let Some(Some((lv, _))) = map.get(pp) {
                    pinned.push(*lv);
                }
            }
        }
        let reloc = (be32(&rec, 36) as u64, be32(&rec, 40) as u64);
        let pp_end = psn1 + pp_count as u64 * pp_sectors;
        if reloc.0 < pp_end || reloc.0 + reloc.1 > disk {
            return Err(invalid(
                "the bad-block pool is not at the end of the disk, where AIX puts it".into(),
            ));
        }
        let defects = read_at(f, 8 * SECTOR, 512)?;
        if defects[8..].iter().any(|&b| b != 0) {
            return Err(invalid(
                "the disk has relocated bad blocks, whose pool would have to move".into(),
            ));
        }
        Ok(Self {
            tail: disk - reloc.0 - reloc.1,
            rec,
            vgda,
            vgda_psn,
            pp_count,
            psn1,
            pp_sectors,
            max_pps,
            reloc,
            map,
            pinned,
            names,
        })
    }

    /// The disk size, in sectors, that holds `pps` partitions with the pool after them.
    fn disk_for(&self, pps: usize) -> u64 {
        self.psn1 + pps as u64 * self.pp_sectors + self.reloc.1 + self.tail
    }

    fn pps_for(&self, disk: u64) -> usize {
        let room = disk.saturating_sub(self.psn1 + self.reloc.1 + self.tail);
        ((room / self.pp_sectors) as usize).min(self.max_pps)
    }

    fn floor(&self) -> usize {
        let pinned = |lv: u16| self.pinned.contains(&lv);
        floor_extents(&self.map, &pinned)
    }
}

/// The smallest and largest disk sizes the single-disk volume group on `f` can be resized to.
pub fn pv_bounds<F: Read + Seek>(f: &mut F, disk_bytes: u64) -> io::Result<PvBounds> {
    pv_bounds_with(f, disk_bytes, &[])
}

/// [`pv_bounds`] once each `(LV, partitions)` in `shrunk` has been cut to that many.
pub fn pv_bounds_with<F: Read + Seek>(
    f: &mut F,
    disk_bytes: u64,
    shrunk: &[(u32, u32)],
) -> io::Result<PvBounds> {
    let mut l = PvLayout::read(f, disk_bytes)?;
    for e in l.map.iter_mut() {
        if let Some((lv, lp)) = *e {
            if shrunk.iter().any(|&(s, n)| s == lv as u32 && lp > n) {
                *e = None;
            }
        }
    }
    Ok(PvBounds {
        floor: l.disk_for(l.floor()) * SECTOR,
        ceiling: l.disk_for(l.max_pps) * SECTOR,
    })
}

/// Resize the PV on `f` from `old_bytes` to `new_bytes`, moving partitions past a new end below
/// it; a grow leaves the new partitions free for `chfs` in AIX.
pub fn resize_pv<F: Read + Write + Seek>(
    f: &mut F,
    old_bytes: u64,
    new_bytes: u64,
    log: &mut dyn FnMut(&str),
) -> io::Result<()> {
    let mut l = PvLayout::read(f, old_bytes)?;
    let new_disk = new_bytes / SECTOR;
    if new_disk > l.disk_for(l.max_pps) {
        return Err(invalid(format!(
            "an AIX volume group holds {} partitions on one disk, {} MiB at most here",
            l.max_pps,
            (l.disk_for(l.max_pps) * SECTOR) >> 20
        )));
    }
    let new_count = l.pps_for(new_disk);
    let floor = l.floor();
    if new_count < floor {
        return Err(invalid(format!(
            "the volume group needs {floor} partitions, {} MiB at the least",
            (l.disk_for(floor) * SECTOR) >> 20
        )));
    }
    let pinned = |lv: u16| l.pinned.contains(&lv);
    let name = |lv: u16| l.names.get(lv as usize - 1).cloned().unwrap_or_default();
    let moves = plan_moves(&l.map, new_count, &pinned, &name)?;
    let pp_bytes = l.pp_sectors * SECTOR;
    for &(from, to) in &moves {
        let at = |pp: usize| (l.psn1 + pp as u64 * l.pp_sectors) * SECTOR;
        copy_bytes(f, at(from), at(to), pp_bytes)?;
    }
    if !moves.is_empty() {
        log(&format!(
            "Moved {} partitions from past the new end",
            moves.len()
        ));
    }
    let pvd = 17 * SECTOR as usize;
    let entry = |pp: usize| pvd + 32 + pp * PPE_BYTES;
    for &(from, to) in &moves {
        let e = l.vgda[entry(from)..entry(from) + PPE_BYTES].to_vec();
        l.vgda[entry(to)..entry(to) + PPE_BYTES].copy_from_slice(&e);
    }
    let (lo, hi) = (new_count.min(l.pp_count), new_count.max(l.pp_count));
    l.vgda[entry(lo)..entry(hi)].fill(0);
    l.vgda[pvd + 16..pvd + 18].copy_from_slice(&(new_count as u16).to_be_bytes());
    // A newer stamp, in the header and the trailer alike, marks the copies as the current ones.
    let secs = be32(&l.vgda, 0).wrapping_add(1).to_be_bytes();
    let end = l.vgda.len();
    l.vgda[0..4].copy_from_slice(&secs);
    l.vgda[end - 512..end - 508].copy_from_slice(&secs);
    for psn in l.vgda_psn {
        write_at(f, psn * SECTOR, &l.vgda)?;
    }
    let new_reloc = new_disk - l.tail - l.reloc.1;
    if new_reloc != l.reloc.0 {
        let pool = read_at(f, l.reloc.0 * SECTOR, (l.reloc.1 * SECTOR) as usize)?;
        write_at(f, new_reloc * SECTOR, &pool)?;
        l.rec[36..40].copy_from_slice(&(new_reloc as u32).to_be_bytes());
        write_at(f, LVM_RECORD_SECTOR * SECTOR, &l.rec)?;
    }
    f.flush()?;
    log(&format!(
        "AIX volume group: {} partitions of {} MiB (was {})",
        new_count,
        pp_bytes >> 20,
        l.pp_count
    ));
    Ok(())
}

/// Byte offset in an LV's control block (its first sector) of the LV's size in partitions.
const LVCB_LPS: usize = 208;

/// The kind an LV's control block records (`jfs`, `paging`, `jfslog`, `boot`), if it has one.
pub fn lv_kind<R: Read + Seek>(f: &mut R, vol: &LogicalVolume) -> Option<String> {
    let (start, _) = *vol.runs.first()?;
    let head = read_at(f, start, 32).ok()?;
    if &head[0..8] != b"AIX LVCB" {
        return None;
    }
    let kind = head[10..20].split(|&b| b == 0).next()?;
    Some(String::from_utf8_lossy(kind).into_owned())
}

/// Shrink LV `lv` (its 1-based number) to `new_lps` partitions: the ones past it become free in
/// both VGDA copies, and the LV's control block takes the new size. Its data must already fit.
pub fn shrink_lv<F: Read + Write + Seek>(f: &mut F, lv: u32, new_lps: u32) -> io::Result<()> {
    let rec = read_at(f, LVM_RECORD_SECTOR * SECTOR, 512)?;
    if &rec[0..4] != b"_LVM" || !known_version(&rec) {
        return Err(invalid("no AIX LVM record at sector 7".into()));
    }
    let vgda_len = (be32(&rec, 24) as u64).min(MAX_VGDA_SECTORS);
    let psns = [be32(&rec, 28) as u64, be32(&rec, 32) as u64];
    let mut copies = Vec::new();
    for &psn in psns.iter().filter(|&&p| p != 0) {
        let v = read_at(f, psn * SECTOR, (vgda_len * SECTOR) as usize)?;
        copies.push(((be32(&v, 0), be32(&v, 4)), v));
    }
    let mut v = copies
        .into_iter()
        .max_by_key(|c| c.0)
        .ok_or_else(|| invalid("no VGDA copy".into()))?
        .1;
    let shift = be16(&rec, 46) as u32;
    let lvd = SECTOR as usize + (lv as usize - 1) * LVD_BYTES;
    let old = be32(&v, lvd + 12);
    if lv == 0 || lv as usize > be16(&v, 26) as usize || old == 0 || new_lps == 0 || new_lps > old {
        return Err(invalid(format!(
            "LV {lv} cannot go from {old} to {new_lps} partitions"
        )));
    }
    let pvd = 17 * SECTOR as usize;
    let pp_count = be16(&v, pvd + 16) as usize;
    let psn1 = be32(&v, pvd + 20) as u64;
    let mut first = None;
    for pp in 0..pp_count {
        let e = pvd + 32 + pp * PPE_BYTES;
        if be16(&v, e) as u32 == lv {
            let lp = be32(&v, e + 4);
            if lp == 1 {
                first = Some(pp as u64);
            }
            if lp > new_lps {
                v[e..e + PPE_BYTES].fill(0);
            }
        }
    }
    v[lvd + 12..lvd + 16].copy_from_slice(&new_lps.to_be_bytes());
    let secs = be32(&v, 0).wrapping_add(1).to_be_bytes();
    let end = v.len();
    v[0..4].copy_from_slice(&secs);
    v[end - 512..end - 508].copy_from_slice(&secs);
    for psn in psns.iter().filter(|&&p| p != 0) {
        write_at(f, psn * SECTOR, &v)?;
    }
    if let Some(pp) = first {
        let at = psn1 * SECTOR + (pp << shift);
        let mut lvcb = read_at(f, at, 512)?;
        if &lvcb[0..8] == b"AIX LVCB" && be16(&lvcb, LVCB_LPS) as u32 == old {
            lvcb[LVCB_LPS..LVCB_LPS + 2].copy_from_slice(&(new_lps as u16).to_be_bytes());
            write_at(f, at, &lvcb)?;
        }
    }
    f.flush()
}

impl PvLayout {
    /// Both VGDA copies, with a newer stamp in the header and the trailer alike.
    fn write_vgda<F: Write + Seek>(&mut self, f: &mut F) -> io::Result<()> {
        let secs = be32(&self.vgda, 0).wrapping_add(1).to_be_bytes();
        let end = self.vgda.len();
        self.vgda[0..4].copy_from_slice(&secs);
        self.vgda[end - 512..end - 508].copy_from_slice(&secs);
        for psn in self.vgda_psn {
            write_at(f, psn * SECTOR, &self.vgda)?;
        }
        f.flush()
    }
}

/// How the single-disk volume group on `f` (a disk of `disk_bytes`) sizes its physical volume.
pub fn geometry<F: Read + Seek>(f: &mut F, disk_bytes: u64) -> io::Result<PvGeometry> {
    let l = PvLayout::read(f, disk_bytes)?;
    Ok(PvGeometry {
        extent_bytes: l.pp_sectors * SECTOR,
        head_bytes: l.psn1 * SECTOR,
        tail_bytes: (l.reloc.1 + l.tail) * SECTOR,
        max_extents: l.max_pps,
        hpux: false,
    })
}

/// The LVs the firmware finds by their sector (the boot image), which never grow or move.
pub fn pinned_lvs<F: Read + Seek>(f: &mut F, disk_bytes: u64) -> io::Result<Vec<u32>> {
    Ok(PvLayout::read(f, disk_bytes)?
        .pinned
        .iter()
        .map(|&lv| lv as u32)
        .collect())
}

/// The LVs with an LP on more than one PP (mirrored), which only AIX can grow.
pub fn mirrored_lvs<F: Read + Seek>(f: &mut F, disk_bytes: u64) -> io::Result<Vec<u32>> {
    let l = PvLayout::read(f, disk_bytes)?;
    let mut seen: Vec<(u16, u32)> = l.map.iter().flatten().copied().collect();
    seen.sort_unstable();
    let mut out: Vec<u32> = seen
        .windows(2)
        .filter(|w| w[0] == w[1])
        .map(|w| w[0].0 as u32)
        .collect();
    out.dedup();
    Ok(out)
}

/// Grow LV `lv` to `new_lps` partitions from the free ones, after its last where they are free;
/// its maximum (`chlv -x`) and its control block's size follow.
pub fn grow_lv<F: Read + Write + Seek>(
    f: &mut F,
    disk_bytes: u64,
    lv: u32,
    new_lps: u32,
) -> io::Result<()> {
    let mut l = PvLayout::read(f, disk_bytes)?;
    let max_lvs = be16(&l.vgda, 26) as u32;
    let lvd = SECTOR as usize + (lv.max(1) as usize - 1) * LVD_BYTES;
    let old = if lv == 0 || lv > max_lvs {
        0
    } else {
        be32(&l.vgda, lvd + 12)
    };
    if old == 0 || new_lps < old {
        return Err(invalid(format!(
            "LV {lv} cannot grow from {old} to {new_lps} partitions"
        )));
    }
    if l.pinned.contains(&(lv as u16)) {
        return Err(invalid(format!(
            "{} is the boot image, which the firmware finds by its place",
            l.names[lv as usize - 1]
        )));
    }
    // A mirrored LP sits on more than one PP; a grow here would give its new LPs one copy only.
    let mut lps: Vec<u32> = l
        .map
        .iter()
        .filter_map(|e| e.filter(|e| e.0 as u32 == lv).map(|e| e.1))
        .collect();
    let count = lps.len();
    lps.sort_unstable();
    lps.dedup();
    if lps.len() != count {
        return Err(invalid(format!(
            "{} is mirrored; grow it with extendlv in AIX",
            l.names[lv as usize - 1]
        )));
    }
    let map0: ExtentMap = l
        .map
        .iter()
        .map(|e| e.map(|(n, lp)| (n, lp.saturating_sub(1))))
        .collect();
    let name = |n: u16| l.names.get(n as usize - 1).cloned().unwrap_or_default();
    let none = |_: u16| false;
    let plan = plan_grow(&map0, lv as u16, old, new_lps, false, &none, &none, &name)?;
    let pvd = 17 * SECTOR as usize;
    let entry = |pp: usize| pvd + 32 + pp * PPE_BYTES;
    let template = (0..l.pp_count)
        .find(|&pp| be16(&l.vgda, entry(pp)) as u32 == lv)
        .map(|pp| l.vgda[entry(pp)..entry(pp) + PPE_BYTES].to_vec());
    let mut first_pp = None;
    for pp in 0..l.pp_count {
        if l.map[pp] == Some((lv as u16, 1)) {
            first_pp = Some(pp as u64);
        }
    }
    for (k, &pp) in plan.added.iter().enumerate() {
        let mut e = template.clone().unwrap_or_else(|| {
            let mut e = vec![0u8; PPE_BYTES];
            e[0..2].copy_from_slice(&(lv as u16).to_be_bytes());
            e[8..10].copy_from_slice(&1u16.to_be_bytes());
            e
        });
        e[4..8].copy_from_slice(&(old + 1 + k as u32).to_be_bytes());
        l.vgda[entry(pp)..entry(pp) + PPE_BYTES].copy_from_slice(&e);
    }
    l.vgda[lvd + 12..lvd + 16].copy_from_slice(&new_lps.to_be_bytes());
    if be32(&l.vgda, lvd + 4) < new_lps {
        l.vgda[lvd + 4..lvd + 8].copy_from_slice(&new_lps.to_be_bytes());
    }
    l.write_vgda(f)?;
    if let Some(pp) = first_pp {
        let at = (l.psn1 + pp * l.pp_sectors) * SECTOR;
        let mut lvcb = read_at(f, at, 512)?;
        if &lvcb[0..8] == b"AIX LVCB" && be16(&lvcb, LVCB_LPS) as u32 == old {
            lvcb[LVCB_LPS..LVCB_LPS + 2].copy_from_slice(&(new_lps as u16).to_be_bytes());
            write_at(f, at, &lvcb)?;
        }
    }
    f.flush()
}

/// AIX 4.x writes version 1 and 5.1 writes 8 over the same layout; a scalable group (vg_type) differs.
fn known_version(rec: &[u8]) -> bool {
    matches!(be16(rec, 60), 1 | 8) && be16(rec, 62) == 0
}

fn be16(b: &[u8], o: usize) -> u16 {
    u16::from_be_bytes([b[o], b[o + 1]])
}

fn be32(b: &[u8], o: usize) -> u32 {
    u32::from_be_bytes([b[o], b[o + 1], b[o + 2], b[o + 3]])
}

#[cfg(test)]
mod tests {
    use super::*;
    use std::io::Cursor;

    /// A small rootvg: 1 MiB PPs from sector 2048, `hd4` split across PPs 0 and 2, `hd5` on PP 1.
    fn sample_disk() -> Vec<u8> {
        let mut d = vec![0u8; 8 << 20];
        d[0..4].copy_from_slice(&IPL_MAGIC);
        let r = 7 * 512;
        d[r..r + 4].copy_from_slice(b"_LVM");
        let vgda_len = 100u32;
        d[r + 24..r + 28].copy_from_slice(&vgda_len.to_be_bytes());
        d[r + 28..r + 32].copy_from_slice(&200u32.to_be_bytes());
        d[r + 46..r + 48].copy_from_slice(&20u16.to_be_bytes());
        d[r + 60..r + 62].copy_from_slice(&1u16.to_be_bytes());
        let v = 200 * 512;
        d[v + 26..v + 28].copy_from_slice(&4u16.to_be_bytes()); // max LVs
        d[v + 30..v + 32].copy_from_slice(&1u16.to_be_bytes()); // one PV
        let lvd = |d: &mut Vec<u8>, lv: usize, lps: u16| {
            let o = v + 512 + (lv - 1) * 32 + 14;
            d[o..o + 2].copy_from_slice(&lps.to_be_bytes());
        };
        lvd(&mut d, 1, 1);
        lvd(&mut d, 2, 2);
        let names = v + (vgda_len as usize - 33) * 512;
        d[names..names + 3].copy_from_slice(b"hd5");
        d[names + 64..names + 67].copy_from_slice(b"hd4");
        let pvd = v + 17 * 512;
        d[pvd + 16..pvd + 18].copy_from_slice(&3u16.to_be_bytes());
        d[pvd + 20..pvd + 24].copy_from_slice(&2048u32.to_be_bytes());
        for (pp, (lv, lp)) in [(2u16, 1u16), (1, 1), (2, 2)].iter().enumerate() {
            let e = pvd + 32 + pp * 32;
            d[e..e + 2].copy_from_slice(&lv.to_be_bytes());
            d[e + 6..e + 8].copy_from_slice(&lp.to_be_bytes());
        }
        d
    }

    #[test]
    fn maps_named_lvs_including_a_fragmented_one() {
        let lvm = AixLvm::detect(&mut Cursor::new(sample_disk())).expect("aix lvm");
        assert!(lvm.has_ipl);
        assert_eq!(
            (lvm.pp_start, lvm.pp_size, lvm.pp_count),
            (1 << 20, 1 << 20, 3)
        );
        let hd5 = &lvm.volumes[0].1;
        assert_eq!(
            (hd5.name.as_str(), hd5.contiguous_start()),
            ("hd5", Some(2 << 20))
        );
        let hd4 = &lvm.volumes[1].1;
        assert_eq!(hd4.name, "hd4");
        assert!(hd4.complete);
        assert_eq!(hd4.runs, vec![(1 << 20, 1 << 20), (3 << 20, 1 << 20)]);
    }

    /// A whole single-disk rootvg as AIX lays it out, with 1 MiB PPs: `map[pp] = (lv, lp)`.
    fn full_pv(map: &[(u16, u32)], pps: u16) -> Vec<u8> {
        let (psn1, pps_s) = (4352usize, 2048usize);
        let reloc = psn1 + pps as usize * pps_s;
        let mut d = vec![0u8; (reloc + 257) * 512];
        d[0..4].copy_from_slice(&IPL_MAGIC);
        d[IPL_BOOT_LV_START..IPL_BOOT_LV_START + 4].copy_from_slice(&(psn1 as u32).to_be_bytes());
        let put = |d: &mut Vec<u8>, o: usize, v: u32| d[o..o + 4].copy_from_slice(&v.to_be_bytes());
        let r = 7 * 512;
        d[r..r + 4].copy_from_slice(b"_LVM");
        for (o, v) in [
            (24, 2098u32),
            (28, 136),
            (32, 2242),
            (36, reloc as u32),
            (40, 256),
            (48, 8),
            (52, 128),
            (56, 2234),
        ] {
            put(&mut d, r + o, v);
        }
        d[r + 46..r + 48].copy_from_slice(&20u16.to_be_bytes());
        d[r + 60..r + 62].copy_from_slice(&1u16.to_be_bytes());
        d[8 * 512..8 * 512 + 6].copy_from_slice(b"DEFECT");
        for sa in [128usize, 2234] {
            d[sa * 512 + VGSA_FACTOR + 1] = 1;
        }
        let mut v = vec![0u8; 2098 * 512];
        put(&mut v, 0, 1000);
        put(&mut v, 4, 7);
        v[26..28].copy_from_slice(&256u16.to_be_bytes());
        v[30..32].copy_from_slice(&1u16.to_be_bytes());
        let names = (2098 - 33) * 512;
        for lv in 1..=3u16 {
            let lps = map.iter().filter(|m| m.0 == lv).count() as u32;
            put(&mut v, 512 + (lv as usize - 1) * 32 + 12, lps);
            let n = format!("hd{lv}");
            v[names + (lv as usize - 1) * 64..][..n.len()].copy_from_slice(n.as_bytes());
        }
        let pvd = 17 * 512;
        v[pvd + 16..pvd + 18].copy_from_slice(&pps.to_be_bytes());
        put(&mut v, pvd + 20, psn1 as u32);
        for (pp, &(lv, lp)) in map.iter().enumerate() {
            v[pvd + 32 + pp * 32..][..2].copy_from_slice(&lv.to_be_bytes());
            put(&mut v, pvd + 32 + pp * 32 + 4, lp);
        }
        let t = v.len() - 512;
        let stamp = v[0..8].to_vec();
        v[t..t + 8].copy_from_slice(&stamp);
        for at in [136usize, 2242] {
            d[at * 512..at * 512 + v.len()].copy_from_slice(&v);
        }
        // Each PP holds its own number, so a move shows where its data went.
        for pp in 0..pps as usize {
            d[(psn1 + pp * pps_s) * 512..][..4]
                .copy_from_slice(&(0xA000 + pp as u32).to_be_bytes());
        }
        d
    }

    fn first_word(d: &[u8], at: u64) -> u32 {
        be32(d, at as usize)
    }

    #[test]
    fn a_shrink_moves_partitions_below_the_new_end_and_the_pool_after_them() {
        let map = [
            (1, 1),
            (0, 0),
            (2, 1),
            (0, 0),
            (0, 0),
            (2, 2),
            (3, 1),
            (0, 0),
        ];
        let d = full_pv(&map, 8);
        let old = d.len() as u64;
        let mut c = Cursor::new(d);
        let b = pv_bounds(&mut c, old).unwrap();
        assert_eq!(b.floor, (4352 + 4 * 2048 + 257) * 512, "four PPs in use");
        assert_eq!(b.ceiling, (4352 + 1016 * 2048 + 257) * 512);
        resize_pv(&mut c, old, b.floor, &mut |_| {}).unwrap();
        let mut d = c.into_inner();
        d.truncate(b.floor as usize);
        let lvm = AixLvm::detect(&mut Cursor::new(d.clone())).unwrap();
        assert_eq!(lvm.pp_count, 4);
        let runs: Vec<_> = lvm.volumes.iter().map(|(_, v)| v.runs.clone()).collect();
        let mib = 1u64 << 20;
        let pp = |n: u64| (4352 * 512) + n * mib;
        assert_eq!(
            runs,
            vec![
                vec![(pp(0), mib)],
                vec![(pp(2), 2 * mib)],
                vec![(pp(1), mib)]
            ]
        );
        assert_eq!(
            first_word(&d, pp(3)),
            0xA005,
            "hd2 LP 2 lands right after LP 1"
        );
        assert_eq!(first_word(&d, pp(1)), 0xA006, "hd3 takes the first hole");
        let r = 7 * 512;
        assert_eq!(
            be32(&d, r + 36) as u64,
            4352 + 4 * 2048,
            "the pool follows the last PP"
        );
        let (v0, v1) = (
            &d[136 * 512..][..2098 * 512],
            &d[2242 * 512..][..2098 * 512],
        );
        assert_eq!(v0, v1, "both VGDA copies written");
        assert_eq!((be32(v0, 0), be32(v0, v0.len() - 512)), (1001, 1001));
    }

    #[test]
    fn a_grow_adds_free_partitions_and_stops_at_the_vgda_limit() {
        let map = [(1, 1), (2, 1)];
        let d = full_pv(&map, 2);
        let old = d.len() as u64;
        let mut c = Cursor::new(d);
        let new = old + 3 * 2048 * 512;
        c.get_mut().resize(new as usize, 0);
        resize_pv(&mut c, old, new, &mut |_| {}).unwrap();
        let lvm = AixLvm::detect(&mut c).unwrap();
        assert_eq!(lvm.pp_count, 5);
        let too_big = (4352 + 1017 * 2048 + 257) * 512;
        let err = resize_pv(&mut c, new, too_big, &mut |_| {}).unwrap_err();
        assert!(err.to_string().contains("1016"), "{err}");
    }

    #[test]
    fn refuses_stale_partitions_and_a_boot_image_past_the_end() {
        let map = [(0, 0), (2, 1), (1, 1)];
        let mut d = full_pv(&map, 3);
        // The boot image lives in PP 2 here, so a shrink to one PP would strand it.
        d[IPL_BOOT_LV_START..IPL_BOOT_LV_START + 4]
            .copy_from_slice(&((4352 + 2 * 2048) as u32).to_be_bytes());
        let old = d.len() as u64;
        let b = pv_bounds(&mut Cursor::new(d.clone()), old).unwrap();
        assert_eq!(
            b.floor,
            (4352 + 3 * 2048 + 257) * 512,
            "the pinned hd1 holds the floor"
        );
        d[128 * 512 + VGSA_STALE] = 0x80;
        let err = pv_bounds(&mut Cursor::new(d), old).unwrap_err();
        assert!(err.to_string().contains("syncvg"), "{err}");
    }

    #[test]
    fn shrink_lv_frees_its_tail_and_rewrites_its_control_block() {
        let map = [(1, 1), (2, 1), (2, 2), (2, 3), (3, 1)];
        let mut d = full_pv(&map, 5);
        let lvcb = (4352 + 2048) * 512;
        d[lvcb..lvcb + 8].copy_from_slice(b"AIX LVCB");
        d[lvcb + 10..lvcb + 13].copy_from_slice(b"jfs");
        d[lvcb + LVCB_LPS..lvcb + LVCB_LPS + 2].copy_from_slice(&3u16.to_be_bytes());
        let old = d.len() as u64;
        let mut c = Cursor::new(d);
        let before = pv_bounds(&mut c, old).unwrap().floor;
        let after = pv_bounds_with(&mut c, old, &[(2, 1)]).unwrap().floor;
        assert_eq!(before - after, 2 * 2048 * 512, "two partitions fewer");
        shrink_lv(&mut c, 2, 1).unwrap();
        let lvm = AixLvm::detect(&mut c).unwrap();
        let hd2 = &lvm.volumes[1].1;
        assert_eq!((hd2.size_bytes, hd2.complete), (1 << 20, true));
        assert_eq!(lv_kind(&mut c, hd2).as_deref(), Some("jfs"));
        let d = c.into_inner();
        assert_eq!(be16(&d, lvcb + LVCB_LPS), 1);
        assert!(shrink_lv(&mut Cursor::new(d), 2, 2).is_err(), "never grows");
    }

    #[test]
    fn grow_lv_takes_free_partitions_after_its_last_and_raises_its_maximum() {
        let map = [(1, 1), (2, 1), (2, 2), (2, 3), (3, 1)];
        let mut d = full_pv(&map, 5);
        let lvcb = (4352 + 2048) * 512;
        d[lvcb..lvcb + 8].copy_from_slice(b"AIX LVCB");
        d[lvcb + LVCB_LPS..lvcb + LVCB_LPS + 2].copy_from_slice(&3u16.to_be_bytes());
        let disk = d.len() as u64;
        let mut c = Cursor::new(d);
        shrink_lv(&mut c, 2, 1).unwrap();
        grow_lv(&mut c, disk, 2, 3).unwrap();
        let lvm = AixLvm::detect(&mut c).unwrap();
        let hd2 = &lvm.volumes[1].1;
        assert_eq!((hd2.size_bytes, hd2.complete), (3 << 20, true));
        assert_eq!(hd2.runs.len(), 1, "the new partitions follow its first");
        assert!(grow_lv(&mut c, disk, 2, 4).is_err(), "no partition is free");
        let d = c.into_inner();
        assert_eq!(be16(&d, lvcb + LVCB_LPS), 3);
    }

    #[test]
    fn a_mirrored_lv_never_grows_here() {
        let map = [(1, 1), (2, 1), (2, 1), (3, 1)];
        let d = full_pv(&map, 6);
        let disk = d.len() as u64;
        let mut c = Cursor::new(d);
        assert_eq!(mirrored_lvs(&mut c, disk).unwrap(), vec![2]);
        assert!(
            grow_lv(&mut c, disk, 2, 2).is_err(),
            "one copy for the new LP"
        );
        grow_lv(&mut c, disk, 3, 2).unwrap();
    }

    #[test]
    fn no_lvm_record_is_none() {
        assert!(AixLvm::detect(&mut Cursor::new(vec![0u8; 1 << 20])).is_none());
    }

    /// PT-007: a corrupt VGDA length is refused instead of sizing a huge buffer.
    #[test]
    fn a_huge_vgda_length_is_refused() {
        let mut d = sample_disk();
        let r = 7 * 512;
        d[r + 24..r + 28].copy_from_slice(&u32::MAX.to_be_bytes());
        assert!(AixLvm::detect(&mut Cursor::new(d)).is_none());
    }
}
