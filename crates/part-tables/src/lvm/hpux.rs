//! HP-UX LVM (HP-UX 10.x / 11.x volume groups), single physical volume: read, and resize the PV.
//!
//! An HP-UX boot disk is a LIF boot volume at sector 0 (`ISL`, `HPUX`, `AUTO`)
//! followed by LVM metadata; the logical volumes live in physical extents after
//! that. Everything is big-endian and, apart from the extent size, counted in
//! 1 KiB sectors ("PSN"s). No public spec was used. The layout was worked out
//! from an HP-UX 11.11 PA-RISC disk and checked against the filesystems found in
//! its extents (the `/stand` HFS and the root VxFS).
//!
//! LVM record (byte 8192, magic `LVMREC01`): PV id at 8 and VG id at 16 (two
//! `u32` each), last PSN at 24, VGDA length (KiB) at 40, the two VGDA copies' PSNs
//! at 48 and 52, first physical extent PSN at 72, extent size as a power of two
//! (bytes) at 76 and in KiB at 80.
//!
//! VGDA (each copy): timestamp (`u32` seconds, `u32` microseconds) at 0, VG id at
//! 8, `u16` maximum LVs at 16, `u16` maximum extents per PV at 20. The newer of the
//! two valid copies wins. LV entries start at +1 KiB, 16 bytes each, one per
//! possible LV: `u16` logical-extent count at 0 (`0` = unused). The LV number is
//! its 1-based slot, named `lvolN`. PV entries follow, starting on the next KiB:
//! PV id (8 bytes), `u16` extent count at 8, then a map of `u16` LV number and
//! `u16` logical extent per physical extent from +16 (`0` = free).
//!
//! Resizing ([`resize_pv`]) also uses the LVM record's data length at 68, bad-block
//! pool length and start at 84 and 88 and defect-directory size at 92, its copy at
//! 72 KiB, the PV entry's pool length at +14, and 11.x's VGDA checksum (trailer +20:
//! the copy's 32-bit words sum to zero). See `docs/grow_survey.md` section 9.

use std::io::{self, Read, Seek, SeekFrom, Write};

use serde::{Deserialize, Serialize};

use super::pv_resize::{
    copy_bytes, floor_extents, invalid, plan_grow, plan_moves, read_at, write_at, ExtentMap,
    PvBounds, PvGeometry,
};
use super::LogicalVolume;

const LVMREC_OFFSET: u64 = 8192;
const LVMREC_MAGIC: &[u8; 8] = b"LVMREC01";
const KIB: u64 = 1024;
/// HP-UX caps a VGDA well under this; guards the read against a corrupt length.
const MAX_VGDA_KIB: u64 = 8192;

/// A single-PV HP-UX volume group as seen from this disk.
#[derive(Debug, Clone, PartialEq, Eq, Serialize, Deserialize)]
pub struct HpuxLvm {
    pub pv_id: [u32; 2],
    pub vg_id: [u32; 2],
    /// Byte offset of physical extent 0.
    pub pe_start: u64,
    pub pe_size: u64,
    /// Physical extents on this disk.
    pub pe_count: u32,
    /// `(LV number, volume)` for every LV slot in use.
    pub volumes: Vec<(u32, LogicalVolume)>,
    /// Physical volumes the VGDA lists; more than one means a multi-disk group.
    pub pv_count: u32,
    /// The disk starts with an HP LIF boot volume.
    pub has_lif: bool,
    /// Byte offset of the first VGDA copy: the LIF boot volume must end before it.
    #[serde(default)]
    pub lif_end: u64,
}

impl HpuxLvm {
    /// Parse the LVM record and the newest VGDA copy, or `None` when the disk has none.
    pub fn detect<R: Read + Seek>(reader: &mut R) -> Option<Self> {
        let mut head = [0u8; 256];
        reader.seek(SeekFrom::Start(0)).ok()?;
        reader.read_exact(&mut head).ok()?;
        let has_lif = crate::lif::looks_like_lif(&head);

        let mut rec = [0u8; 128];
        reader.seek(SeekFrom::Start(LVMREC_OFFSET)).ok()?;
        reader.read_exact(&mut rec).ok()?;
        if &rec[0..8] != LVMREC_MAGIC {
            return None;
        }
        let w = |o: usize| u32::from_be_bytes([rec[o], rec[o + 1], rec[o + 2], rec[o + 3]]);
        let pv_id = [w(8), w(12)];
        let vg_id = [w(16), w(20)];
        let vgda_len = w(40) as u64 * KIB;
        let pe_start = w(72) as u64 * KIB;
        let pe_size = w(80) as u64 * KIB;
        let shift = w(76);
        if pe_size == 0 || shift >= 64 || pe_size != 1u64 << shift || vgda_len == 0 {
            return None;
        }
        if vgda_len > MAX_VGDA_KIB * KIB {
            return None;
        }

        let vgda = [w(48), w(52)]
            .iter()
            .filter(|&&psn| psn != 0)
            .filter_map(|&psn| read_vgda(reader, psn as u64 * KIB, vgda_len, vg_id))
            .max_by_key(|v| (v.0, v.1))?
            .2;
        let mut lvm = Self::from_vgda(&vgda, pv_id, vg_id, pe_start, pe_size, has_lif)?;
        lvm.lif_end = [w(48), w(52)]
            .iter()
            .filter(|&&psn| psn != 0)
            .map(|&psn| psn as u64 * KIB)
            .min()
            .unwrap_or(pe_start)
            .min(pe_start);
        Some(lvm)
    }

    fn from_vgda(
        vgda: &[u8],
        pv_id: [u32; 2],
        vg_id: [u32; 2],
        pe_start: u64,
        pe_size: u64,
        has_lif: bool,
    ) -> Option<Self> {
        let h16 = |o: usize| u16::from_be_bytes([vgda[o], vgda[o + 1]]);
        let max_lvs = h16(16) as usize;
        let max_pe = h16(20) as usize;
        let lv_end = KIB as usize + max_lvs * 16;
        let pv_base = lv_end.div_ceil(KIB as usize) * KIB as usize;
        let pv_stride = (16 + max_pe * 4).div_ceil(KIB as usize) * KIB as usize;
        if max_lvs == 0 || max_pe == 0 || vgda.len() < pv_base + 16 {
            return None;
        }

        let mut pv_count = 0u32;
        let mut ours: Option<usize> = None;
        let mut at = pv_base;
        while at + 16 <= vgda.len() {
            let id = [
                u32::from_be_bytes([vgda[at], vgda[at + 1], vgda[at + 2], vgda[at + 3]]),
                u32::from_be_bytes([vgda[at + 4], vgda[at + 5], vgda[at + 6], vgda[at + 7]]),
            ];
            if id == [0, 0] {
                break;
            }
            pv_count += 1;
            if id == pv_id {
                ours = Some(at);
            }
            at += pv_stride;
        }
        let pv = ours?;
        let pe_count = h16(pv + 8) as u32;
        let map_end = pv + 16 + pe_count as usize * 4;
        if pe_count as usize > max_pe || map_end > vgda.len() {
            return None;
        }

        let mut found: Vec<Vec<(u64, u64)>> = vec![Vec::new(); max_lvs + 1];
        for pe in 0..pe_count as usize {
            let e = pv + 16 + pe * 4;
            let (lv, le) = (h16(e) as usize, h16(e + 2) as u64);
            if (1..=max_lvs).contains(&lv) {
                found[lv].push((le, pe_start + pe as u64 * pe_size));
            }
        }
        let volumes = (1..=max_lvs)
            .filter_map(|lv| {
                let extents = h16(KIB as usize + (lv - 1) * 16) as u64;
                (extents != 0).then(|| {
                    let vol = LogicalVolume::from_extents(
                        format!("lvol{lv}"),
                        extents,
                        pe_size,
                        std::mem::take(&mut found[lv]),
                    );
                    (lv as u32, vol)
                })
            })
            .collect();
        Some(Self {
            pv_id,
            vg_id,
            pe_start,
            pe_size,
            pe_count,
            volumes,
            pv_count,
            has_lif,
            lif_end: pe_start,
        })
    }
}

/// The LVM record's second copy, which HP-UX keeps in step with the first.
const LVMREC_COPY: u64 = 72 * 1024;
/// LV flags HP-UX sets on a contiguous LV (`lvchange -C y`, every boot, root, swap and dump LV).
const LV_CONTIGUOUS: u16 = 0x0408;

/// Everything a PV resize reads, and what it rewrites.
struct PvLayout {
    rec: Vec<u8>,
    /// The newest VGDA copy and where both copies go.
    vgda: Vec<u8>,
    vgda_kib: [u64; 2],
    /// The PV entry's byte offset in the VGDA.
    pv: usize,
    pe_count: usize,
    max_pe: usize,
    data_kib: u64,
    pe_kib: u64,
    /// The copy summed to zero over 32-bit words: 11.x keeps a checksum in the trailer.
    summed: bool,
    map: ExtentMap,
    pinned: Vec<u16>,
}

impl PvLayout {
    fn read<F: Read + Seek>(f: &mut F) -> io::Result<Self> {
        let rec = read_at(f, LVMREC_OFFSET, 1024)?;
        if &rec[0..8] != LVMREC_MAGIC {
            return Err(invalid("no HP-UX LVM record at 8 KiB".into()));
        }
        if read_at(f, LVMREC_COPY, 1024)? != rec {
            return Err(invalid("the two LVM record copies differ".into()));
        }
        let w = |o: usize| u32::from_be_bytes([rec[o], rec[o + 1], rec[o + 2], rec[o + 3]]) as u64;
        let (vgda_len, pe_kib, data_kib) = (w(40) * KIB, w(80), w(72));
        if pe_kib == 0
            || pe_kib != 1 << w(76) >> 10
            || vgda_len == 0
            || vgda_len > MAX_VGDA_KIB * KIB
        {
            return Err(invalid("the HP-UX LVM record is damaged".into()));
        }
        let vg_id = [w(16) as u32, w(20) as u32];
        let vgda_kib = [w(48), w(52)];
        if vgda_kib.contains(&0) {
            return Err(invalid(
                "this disk holds one VGDA copy; HP-UX writes two".into(),
            ));
        }
        let mut copies = Vec::new();
        for &kib in &vgda_kib {
            if let Some(c) = read_vgda(f, kib * KIB, vgda_len, vg_id) {
                let t = c.2.len() - KIB as usize;
                // A copy whose trailer stamp differs from its header was cut off mid-write.
                if c.2[t..t + 8] == c.2[0..8] {
                    copies.push(c);
                }
            }
        }
        let vgda = copies
            .into_iter()
            .max_by_key(|c| (c.0, c.1))
            .ok_or_else(|| invalid("neither VGDA copy is whole".into()))?
            .2;
        let h16 = |o: usize| u16::from_be_bytes([vgda[o], vgda[o + 1]]);
        let max_lvs = h16(16) as usize;
        let max_pe = h16(20) as usize;
        let pv = (KIB as usize + max_lvs * 16).div_ceil(KIB as usize) * KIB as usize;
        let pv_stride = (16 + max_pe * 4).div_ceil(KIB as usize) * KIB as usize;
        let pv_id = [w(8) as u32, w(12) as u32];
        let id_at = |at: usize| {
            [
                u32::from_be_bytes([vgda[at], vgda[at + 1], vgda[at + 2], vgda[at + 3]]),
                u32::from_be_bytes([vgda[at + 4], vgda[at + 5], vgda[at + 6], vgda[at + 7]]),
            ]
        };
        if max_lvs == 0 || max_pe == 0 || pv + pv_stride > vgda.len() || id_at(pv) != pv_id {
            return Err(invalid(
                "this disk is not the first PV its VGDA lists".into(),
            ));
        }
        if pv + 2 * pv_stride <= vgda.len() && id_at(pv + pv_stride) != [0, 0] {
            return Err(invalid("the volume group spans more than one disk".into()));
        }
        let pe_count = h16(pv + 8) as usize;
        if pe_count > max_pe {
            return Err(invalid(
                "the PV lists more extents than its VGDA holds".into(),
            ));
        }
        let map: ExtentMap = (0..pe_count)
            .map(|pe| {
                let (lv, le) = (h16(pv + 16 + pe * 4), h16(pv + 18 + pe * 4));
                (lv != 0).then_some((lv, le as u32))
            })
            .collect();
        let pinned = (1..=max_lvs as u16)
            .filter(|&lv| {
                let e = KIB as usize + (lv as usize - 1) * 16;
                h16(e) != 0 && h16(e + 2) & LV_CONTIGUOUS != 0
            })
            .collect();
        let summed = word_sum(&vgda) == 0;
        let vgsa_len = w(44) * KIB;
        for kib in vgda_kib {
            let sa = read_at(f, (kib + w(40)) * KIB, vgsa_len as usize)?;
            // Past the header and the missing-PV words come the stale-extent bits.
            if sa.len() > 48 && sa[32..sa.len() - 16].iter().any(|&b| b != 0) {
                return Err(invalid(
                    "the volume group has stale extents: run vgsync in HP-UX first".into(),
                ));
            }
        }
        let defects = read_at(f, LVMREC_OFFSET + KIB, 1024)?;
        if defects[8..].iter().any(|&b| b != 0) {
            return Err(invalid(
                "the disk has relocated bad blocks, whose pool would have to move".into(),
            ));
        }
        Ok(Self {
            rec,
            vgda,
            vgda_kib,
            pv,
            pe_count,
            max_pe,
            data_kib,
            pe_kib,
            summed,
            map,
            pinned,
        })
    }

    /// Extents a disk of `kib` holds: pvcreate leaves a bad-block pool of at least `defects`.
    fn pes_for(&self, kib: u64) -> usize {
        let room = kib.saturating_sub(1 + self.data_kib + defects_for(kib));
        ((room / self.pe_kib) as usize).min(self.max_pe)
    }

    /// The smallest disk, in KiB, that holds `pes` extents.
    fn disk_for(&self, pes: usize) -> u64 {
        let mut kib = self.data_kib + pes as u64 * self.pe_kib + 1;
        while self.pes_for(kib) < pes {
            kib += 1 + (kib >> 13);
        }
        kib
    }

    fn floor(&self) -> usize {
        let pinned = |lv: u16| self.pinned.contains(&lv);
        floor_extents(&self.map, &pinned)
    }
}

/// Shrink LV `lv` (its 1-based number, `lvolN`) to `new_extents`: the extents past it become free
/// in both VGDA copies. Its data must already fit.
pub fn shrink_lv<F: Read + Write + Seek>(f: &mut F, lv: u32, new_extents: u32) -> io::Result<()> {
    let mut l = PvLayout::read(f)?;
    let h16 = |v: &[u8], o: usize| u16::from_be_bytes([v[o], v[o + 1]]);
    let max_lvs = h16(&l.vgda, 16) as u32;
    let e = KIB as usize + (lv.max(1) as usize - 1) * 16;
    let old = h16(&l.vgda, e) as u32;
    if lv == 0 || lv > max_lvs || old == 0 || new_extents == 0 || new_extents > old {
        return Err(invalid(format!(
            "lvol{lv} cannot go from {old} to {new_extents} extents"
        )));
    }
    for pe in 0..l.pe_count {
        let at = l.pv + 16 + pe * 4;
        if h16(&l.vgda, at) as u32 == lv && h16(&l.vgda, at + 2) as u32 >= new_extents {
            l.vgda[at..at + 4].fill(0);
        }
    }
    l.vgda[e..e + 2].copy_from_slice(&(new_extents as u16).to_be_bytes());
    l.write_vgda(f)?;
    relabel(f)
}

impl PvLayout {
    /// Both VGDA copies, with a newer stamp and, on 11.x, the checksum balanced again.
    fn write_vgda<F: Write + Seek>(&mut self, f: &mut F) -> io::Result<()> {
        let secs = u32::from_be_bytes([self.vgda[0], self.vgda[1], self.vgda[2], self.vgda[3]])
            .wrapping_add(1);
        let t = self.vgda.len() - KIB as usize;
        self.vgda[0..4].copy_from_slice(&secs.to_be_bytes());
        self.vgda[t..t + 4].copy_from_slice(&secs.to_be_bytes());
        if self.summed {
            self.vgda[t + 20..t + 24].fill(0);
            let fix = 0u32.wrapping_sub(word_sum(&self.vgda));
            self.vgda[t + 20..t + 24].copy_from_slice(&fix.to_be_bytes());
        }
        for kib in self.vgda_kib {
            write_at(f, kib * KIB, &self.vgda)?;
        }
        f.flush()
    }
}

/// How the single-disk volume group on `f` sizes its physical volume.
pub fn geometry<F: Read + Seek>(f: &mut F) -> io::Result<PvGeometry> {
    let l = PvLayout::read(f)?;
    Ok(PvGeometry {
        extent_bytes: l.pe_kib * KIB,
        head_bytes: (1 + l.data_kib) * KIB,
        tail_bytes: 0,
        max_extents: l.max_pe,
        hpux: true,
    })
}

/// The contiguous LVs (boot, root, swap, dump): each grows only into the extents right after it.
pub fn contiguous_lvs<F: Read + Seek>(f: &mut F) -> io::Result<Vec<u32>> {
    Ok(PvLayout::read(f)?
        .pinned
        .iter()
        .map(|&lv| lv as u32)
        .collect())
}

/// Grow LV `lv` (`lvolN`) to `new_extents` from the free ones; a contiguous LV takes the extents
/// right after it, moving another LV's extents out of the way first.
pub fn grow_lv<F: Read + Write + Seek>(
    f: &mut F,
    lv: u32,
    new_extents: u32,
    log: &mut dyn FnMut(&str),
) -> io::Result<()> {
    let mut l = PvLayout::read(f)?;
    let h16 = |v: &[u8], o: usize| u16::from_be_bytes([v[o], v[o + 1]]);
    let max_lvs = h16(&l.vgda, 16) as u32;
    let e = KIB as usize + (lv.max(1) as usize - 1) * 16;
    let old = match lv == 0 || lv > max_lvs {
        true => 0,
        false => h16(&l.vgda, e) as u32,
    };
    if old == 0 || new_extents < old || new_extents > u16::MAX as u32 {
        return Err(invalid(format!(
            "lvol{lv} cannot grow from {old} to {new_extents} extents"
        )));
    }
    let contiguous = l.pinned.contains(&(lv as u16));
    let swaps = movable_lvs(f, &l)?;
    let pinned = |n: u16| l.pinned.contains(&n);
    let movable = |n: u16| swaps.contains(&n);
    let name = |n: u16| format!("lvol{n}");
    let plan = plan_grow(
        &l.map,
        lv as u16,
        old,
        new_extents,
        contiguous,
        &pinned,
        &movable,
        &name,
    )?;
    // A contiguous LV moved whole starts somewhere new, which `LABEL` must say.
    let kib = |pe: usize| l.data_kib + pe as u64 * l.pe_kib;
    let starts: Vec<(u64, u64)> = plan
        .moves
        .iter()
        .filter(|&&(from, _)| matches!(l.map[from], Some((n, 0)) if movable(n)))
        .map(|&(from, to)| (kib(from), kib(to)))
        .collect();
    let at = |pe: usize| (l.data_kib + pe as u64 * l.pe_kib) * KIB;
    for &(from, to) in &plan.moves {
        copy_bytes(f, at(from), at(to), l.pe_kib * KIB)?;
    }
    if !plan.moves.is_empty() {
        log(&format!(
            "Moved {} extents out of lvol{lv}'s way",
            plan.moves.len()
        ));
    }
    let entry = |pe: usize| l.pv + 16 + pe * 4;
    for &(from, to) in &plan.moves {
        let v = l.vgda[entry(from)..entry(from) + 4].to_vec();
        l.vgda[entry(to)..entry(to) + 4].copy_from_slice(&v);
        l.vgda[entry(from)..entry(from) + 4].fill(0);
    }
    for (k, &pe) in plan.added.iter().enumerate() {
        l.vgda[entry(pe)..entry(pe) + 2].copy_from_slice(&(lv as u16).to_be_bytes());
        l.vgda[entry(pe) + 2..entry(pe) + 4]
            .copy_from_slice(&((old as usize + k) as u16).to_be_bytes());
    }
    l.vgda[e..e + 2].copy_from_slice(&(new_extents as u16).to_be_bytes());
    l.write_vgda(f)?;
    if let (false, Some((at, mut lab))) = (starts.is_empty(), label_entries(f)?) {
        for o in [20usize, 36, 52, 68] {
            let s = u32::from_be_bytes([lab[o], lab[o + 1], lab[o + 2], lab[o + 3]]) as u64;
            if let Some(&(_, to)) = starts.iter().find(|m| m.0 == s) {
                lab[o..o + 4].copy_from_slice(&(to as u32).to_be_bytes());
            }
        }
        write_at(f, at, &lab)?;
    }
    relabel(f)
}

/// Whether the LVs in `sizes` (`(LV, extents)`) can take those sizes on a disk of `new_bytes`:
/// shrinks first, then the disk, then each grow in turn, as the resize runs them.
pub fn check_lv_sizes<F: Read + Seek>(
    f: &mut F,
    new_bytes: u64,
    sizes: &[(u32, u32)],
) -> io::Result<()> {
    let l = PvLayout::read(f)?;
    let h16 = |o: usize| u16::from_be_bytes([l.vgda[o], l.vgda[o + 1]]);
    let count = |lv: u32| h16(KIB as usize + (lv.max(1) as usize - 1) * 16) as u32;
    let mut map = l.map.clone();
    for &(lv, n) in sizes.iter().filter(|s| s.1 < count(s.0)) {
        for e in map.iter_mut() {
            if matches!(*e, Some((x, le)) if x as u32 == lv && le >= n) {
                *e = None;
            }
        }
    }
    let new_count = l.pes_for(new_bytes / KIB);
    let swaps = movable_lvs(f, &l)?;
    let pinned = |lv: u16| l.pinned.contains(&lv);
    let movable = |lv: u16| swaps.contains(&lv);
    let name = |lv: u16| format!("lvol{lv}");
    for (from, to) in plan_moves(&map, new_count, &pinned, &name)? {
        map[to] = map[from].take();
    }
    map.resize(new_count, None);
    for &(lv, n) in sizes.iter().filter(|s| s.1 > count(s.0)) {
        let old = count(lv);
        let g = plan_grow(
            &map,
            lv as u16,
            old,
            n,
            pinned(lv as u16),
            &pinned,
            &movable,
            &name,
        )?;
        for &(from, to) in &g.moves {
            map[to] = map[from].take();
        }
        for (k, &pe) in g.added.iter().enumerate() {
            map[pe] = Some((lv as u16, old + k as u32));
        }
    }
    Ok(())
}

/// The LIF `LABEL` file's byte offset and its first 256 bytes, which hold the boot entries.
fn label_entries<F: Read + Seek>(f: &mut F) -> io::Result<Option<(u64, Vec<u8>)>> {
    let head = read_at(f, 0, 256)?;
    if !crate::lif::looks_like_lif(&head) {
        return Ok(None);
    }
    let be = |b: &[u8], o: usize| u32::from_be_bytes([b[o], b[o + 1], b[o + 2], b[o + 3]]) as u64;
    let entries = read_at(f, be(&head, 8) * 256, 2048)?;
    let Some(at) = entries
        .chunks_exact(32)
        .find(|e| &e[0..10] == b"LABEL     ")
        .map(|e| be(e, 12) * 256)
    else {
        return Ok(None);
    };
    Ok(Some((at, read_at(f, at, 256)?)))
}

/// The contiguous LVs a grow may move whole: every one but the boot LV `LABEL` names first, which
/// the boot loader reaches before LVM is up. A moved LV's `LABEL` entry takes its new start.
fn movable_lvs<F: Read + Seek>(f: &mut F, l: &PvLayout) -> io::Result<Vec<u16>> {
    let boot = match label_entries(f)? {
        Some((_, lab)) => {
            let start = u32::from_be_bytes([lab[20], lab[21], lab[22], lab[23]]) as u64;
            match start >= l.data_kib && (start - l.data_kib) % l.pe_kib == 0 {
                true => l
                    .map
                    .get(((start - l.data_kib) / l.pe_kib) as usize)
                    .copied()
                    .flatten(),
                false => None,
            }
        }
        None => None,
    };
    // A boot disk whose boot LV cannot be told apart moves none of them whole.
    if boot.is_none() && crate::lif::looks_like_lif(&read_at(f, 0, 256)?) {
        return Ok(Vec::new());
    }
    Ok(l.pinned
        .iter()
        .copied()
        .filter(|&lv| boot.map_or(true, |(b, _)| b != lv))
        .collect())
}

/// The boot LVs' sizes in the LIF `LABEL` file (what `lvlnboot` writes), set to their LVs' sizes.
pub fn relabel<F: Read + Write + Seek>(f: &mut F) -> io::Result<()> {
    let Some(lvm) = HpuxLvm::detect(f) else {
        return Ok(());
    };
    let head = read_at(f, 0, 256)?;
    if !lvm.has_lif {
        return Ok(());
    }
    let be = |b: &[u8], o: usize| u32::from_be_bytes([b[o], b[o + 1], b[o + 2], b[o + 3]]) as u64;
    let dir = be(&head, 8) * 256;
    let entries = read_at(f, dir, 2048)?;
    let Some(label) = entries
        .chunks_exact(32)
        .find(|e| &e[0..10] == b"LABEL     ")
        .map(|e| be(e, 12) * 256)
    else {
        return Ok(());
    };
    let mut lab = read_at(f, label, 256)?;
    let mut changed = false;
    // `(start KiB, size KiB)` at words 5, 9, 13, 17: boot, root, swap, dump.
    for k in 0..4 {
        let o = 20 + k * 16;
        let start = be(&lab, o) * KIB;
        let Some(vol) = lvm
            .volumes
            .iter()
            .map(|(_, v)| v)
            .find(|v| start != 0 && v.runs.first().map(|r| r.0) == Some(start))
        else {
            continue;
        };
        let kib = (vol.size_bytes / KIB) as u32;
        if be(&lab, o + 4) as u32 != kib {
            lab[o + 4..o + 8].copy_from_slice(&kib.to_be_bytes());
            changed = true;
        }
    }
    if changed {
        write_at(f, label, &lab)?;
        f.flush()?;
    }
    Ok(())
}

/// The bad-block directory's size pvcreate gives a disk of `kib`, one entry per 8 MiB less one.
fn defects_for(kib: u64) -> u64 {
    (kib >> 13).saturating_sub(1)
}

fn word_sum(b: &[u8]) -> u32 {
    b.chunks_exact(4).fold(0u32, |s, c| {
        s.wrapping_add(u32::from_be_bytes([c[0], c[1], c[2], c[3]]))
    })
}

/// The smallest and largest disk sizes the single-disk volume group on `f` can be resized to.
pub fn pv_bounds<F: Read + Seek>(f: &mut F) -> io::Result<PvBounds> {
    pv_bounds_with(f, &[])
}

/// [`pv_bounds`] once each `(LV, extents)` in `shrunk` has been cut to that many.
pub fn pv_bounds_with<F: Read + Seek>(f: &mut F, shrunk: &[(u32, u32)]) -> io::Result<PvBounds> {
    let mut l = PvLayout::read(f)?;
    for e in l.map.iter_mut() {
        if let Some((lv, le)) = *e {
            if shrunk.iter().any(|&(s, n)| s == lv as u32 && le >= n) {
                *e = None;
            }
        }
    }
    Ok(PvBounds {
        floor: l.disk_for(l.floor()) * KIB,
        ceiling: l.disk_for(l.max_pe) * KIB,
    })
}

/// Resize the PV on `f` to `new_bytes`, moving extents past a new end below it; a grow leaves the
/// new extents free for `lvextend` in HP-UX.
pub fn resize_pv<F: Read + Write + Seek>(
    f: &mut F,
    new_bytes: u64,
    log: &mut dyn FnMut(&str),
) -> io::Result<()> {
    let mut l = PvLayout::read(f)?;
    let new_kib = new_bytes / KIB;
    let ceiling = l.disk_for(l.max_pe);
    if new_kib > ceiling {
        return Err(invalid(format!(
            "the volume group was made for {} extents per disk (vgcreate -e), {} MiB at most here",
            l.max_pe,
            ceiling >> 10
        )));
    }
    let new_count = l.pes_for(new_kib);
    let floor = l.floor();
    if new_count < floor {
        return Err(invalid(format!(
            "the volume group needs {floor} extents, {} MiB at the least",
            l.disk_for(floor) >> 10
        )));
    }
    let pinned = |lv: u16| l.pinned.contains(&lv);
    let name = |lv: u16| format!("lvol{lv} (contiguous)");
    let moves = plan_moves(&l.map, new_count, &pinned, &name)?;
    let at = |pe: usize| (l.data_kib + pe as u64 * l.pe_kib) * KIB;
    for &(from, to) in &moves {
        copy_bytes(f, at(from), at(to), l.pe_kib * KIB)?;
    }
    if !moves.is_empty() {
        log(&format!(
            "Moved {} extents from past the new end",
            moves.len()
        ));
    }
    let entry = |pe: usize| l.pv + 16 + pe * 4;
    for &(from, to) in &moves {
        let e = l.vgda[entry(from)..entry(from) + 4].to_vec();
        l.vgda[entry(to)..entry(to) + 4].copy_from_slice(&e);
    }
    let (lo, hi) = (new_count.min(l.pe_count), new_count.max(l.pe_count));
    l.vgda[entry(lo)..entry(hi)].fill(0);
    let last = new_kib - 1;
    let data_len = new_count as u64 * l.pe_kib;
    let pool = last - l.data_kib - data_len;
    let pool16 = u16::try_from(pool).map_err(|_| {
        invalid(format!(
            "a {pool} KiB bad-block pool does not fit the PV entry"
        ))
    })?;
    let pv = l.pv;
    l.vgda[pv + 8..pv + 10].copy_from_slice(&(new_count as u16).to_be_bytes());
    l.vgda[pv + 14..pv + 16].copy_from_slice(&pool16.to_be_bytes());
    // A newer stamp, in the header and the trailer alike, marks the copies as the current ones.
    let secs = u32::from_be_bytes([l.vgda[0], l.vgda[1], l.vgda[2], l.vgda[3]]).wrapping_add(1);
    let t = l.vgda.len() - KIB as usize;
    l.vgda[0..4].copy_from_slice(&secs.to_be_bytes());
    l.vgda[t..t + 4].copy_from_slice(&secs.to_be_bytes());
    if l.summed {
        l.vgda[t + 20..t + 24].fill(0);
        let fix = 0u32.wrapping_sub(word_sum(&l.vgda));
        l.vgda[t + 20..t + 24].copy_from_slice(&fix.to_be_bytes());
    }
    for kib in l.vgda_kib {
        write_at(f, kib * KIB, &l.vgda)?;
    }
    let put = |rec: &mut Vec<u8>, o: usize, v: u64| {
        rec[o..o + 4].copy_from_slice(&(v as u32).to_be_bytes())
    };
    put(&mut l.rec, 24, last);
    put(&mut l.rec, 68, data_len);
    put(&mut l.rec, 84, pool);
    put(&mut l.rec, 88, l.data_kib + data_len);
    put(&mut l.rec, 92, defects_for(new_kib));
    write_at(f, LVMREC_OFFSET, &l.rec)?;
    write_at(f, LVMREC_COPY, &l.rec)?;
    f.flush()?;
    log(&format!(
        "HP-UX volume group: {} extents of {} MiB (was {})",
        new_count,
        l.pe_kib >> 10,
        l.pe_count
    ));
    Ok(())
}

/// One VGDA copy whose VG id matches, as `(seconds, microseconds, bytes)`.
fn read_vgda<R: Read + Seek>(
    reader: &mut R,
    at: u64,
    len: u64,
    vg_id: [u32; 2],
) -> Option<(u32, u32, Vec<u8>)> {
    let mut buf = vec![0u8; len as usize];
    reader.seek(SeekFrom::Start(at)).ok()?;
    reader.read_exact(&mut buf).ok()?;
    let w = |o: usize| u32::from_be_bytes([buf[o], buf[o + 1], buf[o + 2], buf[o + 3]]);
    let (id, sec, usec) = ([w(8), w(12)], w(0), w(4));
    (id == vg_id).then_some((sec, usec, buf))
}

#[cfg(test)]
mod tests {
    use super::*;
    use std::io::Cursor;

    /// A disk shaped like the HP-UX 11.11 one, scaled down: 64 KiB extents, two LVs, one PV.
    fn sample_disk() -> Vec<u8> {
        let mut d = vec![0u8; 4 << 20];
        let put = |d: &mut Vec<u8>, o: usize, v: u32| d[o..o + 4].copy_from_slice(&v.to_be_bytes());
        d[8192..8200].copy_from_slice(LVMREC_MAGIC);
        put(&mut d, 8192 + 8, 0xAAAA_0001);
        put(&mut d, 8192 + 12, 0x0000_0002);
        put(&mut d, 8192 + 16, 0xBBBB_0001);
        put(&mut d, 8192 + 20, 0x0000_0003);
        put(&mut d, 8192 + 40, 20); // VGDA length, KiB
        put(&mut d, 8192 + 48, 64); // VGDA copy 1 at 64 KiB
        put(&mut d, 8192 + 52, 96); // VGDA copy 2 at 96 KiB (older)
        put(&mut d, 8192 + 72, 128); // first PE at 128 KiB
        put(&mut d, 8192 + 76, 16); // 64 KiB extents
        put(&mut d, 8192 + 80, 64);
        for (copy, stamp) in [(64usize, 10u32), (96, 5)] {
            let v = copy * 1024;
            put(&mut d, v, stamp);
            put(&mut d, v + 8, 0xBBBB_0001);
            put(&mut d, v + 12, 0x0000_0003);
            d[v + 16..v + 18].copy_from_slice(&4u16.to_be_bytes()); // max LVs
            d[v + 20..v + 22].copy_from_slice(&8u16.to_be_bytes()); // max PE per PV
                                                                    // lvol1 = 2 extents, lvol3 = 1 extent; the newer copy maps lvol1 to PEs 0, 1.
            d[v + 1024..v + 1026].copy_from_slice(&2u16.to_be_bytes());
            d[v + 1024 + 32..v + 1024 + 34].copy_from_slice(&1u16.to_be_bytes());
            let pv = v + 2048;
            put(&mut d, pv, 0xAAAA_0001);
            put(&mut d, pv + 4, 0x0000_0002);
            d[pv + 8..pv + 10].copy_from_slice(&3u16.to_be_bytes());
            let map: [(u16, u16); 3] = if stamp == 10 {
                [(1, 0), (1, 1), (3, 0)]
            } else {
                [(3, 0), (1, 0), (1, 1)]
            };
            for (i, (lv, le)) in map.iter().enumerate() {
                d[pv + 16 + i * 4..pv + 18 + i * 4].copy_from_slice(&lv.to_be_bytes());
                d[pv + 18 + i * 4..pv + 20 + i * 4].copy_from_slice(&le.to_be_bytes());
            }
        }
        d
    }

    #[test]
    fn maps_lvs_from_the_newest_vgda() {
        let lvm = HpuxLvm::detect(&mut Cursor::new(sample_disk())).expect("lvm");
        assert_eq!(
            (lvm.pe_start, lvm.pe_size, lvm.pe_count),
            (128 * 1024, 64 * 1024, 3)
        );
        assert_eq!(lvm.pv_count, 1);
        let names: Vec<&str> = lvm.volumes.iter().map(|(_, v)| v.name.as_str()).collect();
        assert_eq!(names, vec!["lvol1", "lvol3"]);
        assert_eq!(
            lvm.volumes[0].1.contiguous_start(),
            Some(128 * 1024),
            "newest copy wins"
        );
        assert_eq!(lvm.volumes[1].1.contiguous_start(), Some(256 * 1024));
    }

    /// A data disk as HP-UX 11.11's pvcreate + vgcreate -e 400 -s 4 leave it, with 64 KiB extents.
    fn full_pv(map: &[(u16, u16)], pes: usize, summed: bool) -> Vec<u8> {
        let (data, pe) = (1024usize, 64usize);
        let kib = data + pes * pe + 40;
        let mut d = vec![0u8; kib * 1024];
        let put = |d: &mut Vec<u8>, o: usize, v: u32| d[o..o + 4].copy_from_slice(&v.to_be_bytes());
        let r = 8192;
        d[r..r + 8].copy_from_slice(LVMREC_MAGIC);
        for (o, v) in [
            (8, 0x7772_9da0u32),
            (12, 0x6b30_12cc),
            (16, 0x7772_9da0),
            (20, 0x6b30_12cd),
            (24, kib as u32 - 1),
            (32, 96),
            (36, 128),
            (40, 38),
            (44, 2),
            (48, 128),
            (52, 176),
            (56, 8),
            (60, 168),
            (64, 216),
            (68, (pes * pe) as u32),
            (72, data as u32),
            (76, 16),
            (80, pe as u32),
            (84, 39),
            (88, (data + pes * pe) as u32),
            (92, 0),
        ] {
            put(&mut d, r + o, v);
        }
        d[9 * 1024..9 * 1024 + 8].copy_from_slice(b"DEFECT01");
        let rec = d[r..r + 1024].to_vec();
        d[72 * 1024..73 * 1024].copy_from_slice(&rec);
        let mut v = vec![0u8; 38 * 1024];
        put(&mut v, 0, 0x6b30_12ce);
        put(&mut v, 8, 0x7772_9da0);
        put(&mut v, 12, 0x6b30_12cd);
        v[16..18].copy_from_slice(&255u16.to_be_bytes());
        v[20..22].copy_from_slice(&400u16.to_be_bytes());
        for lv in 1..=3u16 {
            let n = map.iter().filter(|m| m.0 == lv).count() as u16;
            v[1024 + (lv as usize - 1) * 16..][..4].copy_from_slice(&[
                (n >> 8) as u8,
                n as u8,
                3,
                0x21,
            ]);
        }
        let pv = 5 * 1024;
        put(&mut v, pv, 0x7772_9da0);
        put(&mut v, pv + 4, 0x6b30_12cc);
        v[pv + 8..pv + 10].copy_from_slice(&(pes as u16).to_be_bytes());
        v[pv + 12..pv + 16].copy_from_slice(&[0x01, 0x90, 0, 39]);
        for (i, &(lv, le)) in map.iter().enumerate() {
            v[pv + 16 + i * 4..][..2].copy_from_slice(&lv.to_be_bytes());
            v[pv + 18 + i * 4..][..2].copy_from_slice(&le.to_be_bytes());
        }
        let t = v.len() - 1024;
        let stamp = v[0..8].to_vec();
        v[t..t + 8].copy_from_slice(&stamp);
        v[t + 24..t + 32].copy_from_slice(b"VGDA0001");
        if summed {
            let fix = 0u32.wrapping_sub(word_sum(&v));
            put(&mut v, t + 20, fix);
        }
        for at in [128usize, 176] {
            d[at * 1024..][..v.len()].copy_from_slice(&v);
        }
        for i in 0..pes {
            put(&mut d, (data + i * pe) * 1024, 0xB000 + i as u32);
        }
        d
    }

    #[test]
    fn a_shrink_moves_extents_down_and_rewrites_both_records() {
        let map = [
            (0, 0),
            (1, 0),
            (0, 0),
            (0, 0),
            (2, 0),
            (2, 1),
            (3, 0),
            (0, 0),
        ];
        let d = full_pv(&map, 8, true);
        let mut c = Cursor::new(d);
        let b = pv_bounds(&mut c).unwrap();
        assert_eq!(b.floor, (1024 + 4 * 64 + 1) * 1024);
        resize_pv(&mut c, b.floor, &mut |_| {}).unwrap();
        let mut d = c.into_inner();
        d.truncate(b.floor as usize);
        let lvm = HpuxLvm::detect(&mut Cursor::new(d.clone())).unwrap();
        assert_eq!(lvm.pe_count, 4);
        let pe = |n: u64| (1024 + n * 64) * 1024;
        let runs: Vec<_> = lvm.volumes.iter().map(|(_, v)| v.runs.clone()).collect();
        assert_eq!(
            runs,
            vec![
                vec![(pe(1), 65536)],
                vec![(pe(2), 131072)],
                vec![(pe(0), 65536)]
            ]
        );
        let w = |o: usize| u32::from_be_bytes([d[o], d[o + 1], d[o + 2], d[o + 3]]);
        assert_eq!(
            (w(pe(2) as usize), w(pe(3) as usize), w(pe(0) as usize)),
            (0xB004, 0xB005, 0xB006)
        );
        assert_eq!(
            &d[8192..9216],
            &d[72 * 1024..73 * 1024],
            "both LVM records match"
        );
        assert_eq!(w(8192 + 24), (1024 + 4 * 64 + 1) - 1, "last PSN");
        assert_eq!(w(8192 + 68), 4 * 64);
        let v = &d[128 * 1024..166 * 1024];
        assert_eq!(word_sum(v), 0, "the 11.x checksum still balances");
        assert_eq!(v, &d[176 * 1024..214 * 1024]);
    }

    #[test]
    fn a_grow_stops_at_the_extents_vgcreate_allowed_and_keeps_a_10_20_vgda_unsummed() {
        let map = [(1, 0), (2, 0)];
        let d = full_pv(&map, 2, false);
        let mut c = Cursor::new(d);
        let new = 20 << 20;
        c.get_mut().resize(new, 0);
        resize_pv(&mut c, new as u64, &mut |_| {}).unwrap();
        let lvm = HpuxLvm::detect(&mut c).unwrap();
        let want = ((new as u64 / 1024 - 1 - 1024 - 1) / 64) as u32;
        assert_eq!(lvm.pe_count, want);
        let d = c.get_ref();
        let t = 128 * 1024 + 37 * 1024;
        assert_eq!(
            &d[t + 20..t + 24],
            &[0, 0, 0, 0],
            "no checksum where 10.20 keeps none"
        );
        let err = resize_pv(&mut c, 400 << 20, &mut |_| {}).unwrap_err();
        assert!(err.to_string().contains("400 extents"), "{err}");
    }

    #[test]
    fn a_contiguous_lv_past_the_end_refuses_the_shrink() {
        let map = [(0, 0), (0, 0), (1, 0)];
        let mut d = full_pv(&map, 3, true);
        for at in [128usize, 176] {
            let e = at * 1024 + 1024 + 2;
            d[e..e + 2].copy_from_slice(&0x0729u16.to_be_bytes());
        }
        let floor = pv_bounds(&mut Cursor::new(d.clone())).unwrap().floor;
        assert_eq!(floor, (1024 + 3 * 64 + 1) * 1024, "lvol1 stays where it is");
    }

    #[test]
    fn shrink_lv_frees_its_tail_extents_and_keeps_the_checksum() {
        let map = [(1, 0), (2, 0), (2, 1), (2, 2), (3, 0)];
        let d = full_pv(&map, 5, true);
        let mut c = Cursor::new(d);
        let before = pv_bounds(&mut c).unwrap().floor;
        let after = pv_bounds_with(&mut c, &[(2, 1)]).unwrap().floor;
        assert_eq!(before - after, 2 * 64 * 1024);
        shrink_lv(&mut c, 2, 1).unwrap();
        let lvm = HpuxLvm::detect(&mut c).unwrap();
        let lvol2 = &lvm.volumes[1].1;
        assert_eq!((lvol2.size_bytes, lvol2.complete), (64 * 1024, true));
        let d = c.into_inner();
        assert_eq!(word_sum(&d[128 * 1024..166 * 1024]), 0);
        assert_eq!(&d[128 * 1024..166 * 1024], &d[176 * 1024..214 * 1024]);
        assert!(shrink_lv(&mut Cursor::new(d), 2, 2).is_err(), "never grows");
    }

    #[test]
    fn grow_lv_takes_the_freed_extents_back_and_keeps_the_checksum() {
        let map = [(1, 0), (2, 0), (2, 1), (2, 2), (3, 0)];
        let mut c = Cursor::new(full_pv(&map, 5, true));
        shrink_lv(&mut c, 2, 1).unwrap();
        grow_lv(&mut c, 2, 3, &mut |_| {}).unwrap();
        let lvm = HpuxLvm::detect(&mut c).unwrap();
        let lvol2 = &lvm.volumes[1].1;
        assert_eq!((lvol2.size_bytes, lvol2.complete), (3 * 64 * 1024, true));
        assert!(
            grow_lv(&mut c, 2, 4, &mut |_| {}).is_err(),
            "no extent is free"
        );
        let d = c.into_inner();
        assert_eq!(word_sum(&d[128 * 1024..166 * 1024]), 0);
        assert_eq!(&d[128 * 1024..166 * 1024], &d[176 * 1024..214 * 1024]);
    }

    #[test]
    fn no_lvm_record_is_none() {
        assert!(HpuxLvm::detect(&mut Cursor::new(vec![0u8; 65536])).is_none());
    }
}
