//! Grow and shrink a whole Domain/OS disk: its PV label, its one logical volume and the reserved
//! tail (diagnostic area and badspot list) the PV label keeps after the volume.
//!
//! A shrink moves every block past the new end below it (data pages, file maps, directory pages,
//! VTOCE blocks, VTOC bucket blocks, the BAT) and rewrites every reference: file maps, bucket
//! slots and chains, directory entries' VTOCX hints, the label's well-known VTOCXes. Then the
//! BAT, the zones (free counts, VTOCE chains) and both label copies are rebuilt for the new size,
//! the tail moves to the new end of the disk, and the PV label (and its copies in the badspot
//! area) gets the new addresses. A grow does the same without the moves. The layout rules are in
//! `docs/domain_os_editing.md` § Resizing.

use super::*;
use std::collections::BTreeMap;

const PV_TOTAL: usize = 0x34;
const PV_BPT: usize = 0x38;
const PV_TPC: usize = 0x3A;
const PV_LV_LIST: usize = 0x3C;
const PV_ALT_LIST: usize = 0x64;
const PV_BADSPOT: usize = 0x8C;
const PV_DIAG: usize = 0x90;
const PV_ADDR_END: usize = 0xA0;
const L_EXTENSION: usize = 0x104;
/// The label's well-known VTOCXes: network root, root, paging file, sysboot.
const L_ROOTS: [usize; 4] = [0x54, 0x58, 0x5C, 0x60];
const BADSPOT_MAGIC: u32 = 0xFFDF_C625;
const MAX_ZONES: u64 = 64;
/// The largest disk a resize makes: Domain/OS has not been tried on anything bigger.
pub const DOMAIN_MAX_DISK_BYTES: u64 = 2 << 30;

/// The smallest and largest disk a Domain/OS disk can be resized to, in bytes, and the unit
/// (one cylinder) a new size is rounded down to.
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub struct DomainDiskBounds {
    pub floor: u64,
    pub ceiling: u64,
    pub cylinder: u64,
}

/// A Domain/OS disk's PV label and the addresses a resize changes.
struct Disk {
    bs: u64,
    pv: Vec<u8>,
    /// Physical block of the LV label.
    lv0: u64,
    /// `TotalBlocksInVolume`: the blocks before the reserved tail.
    total: u64,
    /// `addr_end + 1`.
    end: u64,
    /// Blocks per cylinder.
    bpc: u64,
}

impl Disk {
    fn tail(&self) -> u64 {
        self.end - self.total
    }
}

fn read_disk<F: Read + Seek>(f: &mut F) -> Result<Disk, FilesystemError> {
    let mut pv = vec![0u8; 4096];
    f.seek(SeekFrom::Start(0)).map_err(FilesystemError::Io)?;
    f.read_exact(&mut pv).map_err(FilesystemError::Io)?;
    if be16(&pv, 0) != 1 || &pv[2..8] != b"APOLLO" {
        let headered = pv.len() > 40 && &pv[34..40] == b"APOLLO";
        return Err(FilesystemError::Unsupported(if headered {
            "Domain/OS: disks with block headers are not resized".into()
        } else {
            "no Domain/OS PV label".into()
        }));
    }
    if (1..10).any(|i| be32(&pv, PV_LV_LIST + 4 * i) != 0) {
        return Err(FilesystemError::Unsupported(
            "Domain/OS: only a disk with one logical volume is resized".into(),
        ));
    }
    let lv0 = be32(&pv, PV_LV_LIST) as u64;
    let bs = [4096u64, 1024]
        .into_iter()
        .find(|&bs| lv0 != 0 && probe_layout(&mut *f, lv0 * bs) == Some((bs, 0)))
        .ok_or_else(|| FilesystemError::Parse("Domain/OS: no readable LV label".into()))?;
    pv.truncate(bs as usize);
    let total = be32(&pv, PV_TOTAL) as u64;
    let end = be32(&pv, PV_ADDR_END) as u64 + 1;
    let (badspot, diag) = (be32(&pv, PV_BADSPOT) as u64, be32(&pv, PV_DIAG) as u64);
    let alt = be32(&pv, PV_ALT_LIST) as u64;
    if end <= 1 || total <= lv0 || end < total || alt + 1 != total {
        return Err(edit_err(format!(
            "Domain/OS PV label: volume ends at {total}, disk at {end}, alternate LV label at \
             {alt}; only the layout invol makes is resized"
        )));
    }
    if [badspot, diag]
        .iter()
        .any(|&b| b != 0 && !(total..end).contains(&b))
    {
        return Err(edit_err(
            "Domain/OS PV label: badspot or diagnostic area inside the volume",
        ));
    }
    let bpc = (be16(&pv, PV_BPT) as u64 * be16(&pv, PV_TPC) as u64).max(1);
    Ok(Disk {
        bs,
        pv,
        lv0,
        total,
        end,
        bpc,
    })
}

/// Every block the volume's structures hold, found from the label, the VTOC and the objects.
#[derive(Default)]
struct Census {
    /// Primary bucket blocks, in hash order, as the label's extents list them.
    primary: Vec<u64>,
    overflow: BTreeSet<u64>,
    vtoce_blocks: BTreeSet<u64>,
    /// File-map blocks (every pointer in them is a block).
    maps: BTreeSet<u64>,
    data: BTreeSet<u64>,
    /// VTOCXes of the directories, whose pages carry VTOCX hints.
    dirs: Vec<u32>,
}

impl Census {
    fn owned(&self) -> BTreeSet<u64> {
        let mut all: BTreeSet<u64> = self.primary.iter().copied().collect();
        all.extend(&self.overflow);
        all.extend(&self.vtoce_blocks);
        all.extend(&self.maps);
        all.extend(&self.data);
        all
    }
}

fn ptr(p: u32) -> u64 {
    (p & 0x7FFF_FFFF) as u64
}

impl<R: Read + Write + Seek + Send> DomainFilesystem<R> {
    fn census(&mut self) -> Result<Census, FilesystemError> {
        let label = self.st().label.clone();
        let (esize, per_block) = vtoce_geometry(self.block).expect("probed block size");
        let mut c = Census {
            primary: self.bucket_blocks(&label),
            ..Census::default()
        };
        let per_bucket = self.block as usize / 256;
        let mut todo = c.primary.clone();
        let mut seen: BTreeSet<u64> = todo.iter().copied().collect();
        let mut vtocxes = Vec::new();
        while let Some(b) = todo.pop() {
            let d = self.block_vec(b)?;
            if be32(&d, d.len() - 8) != MAGIC_BUCKET {
                return Err(edit_err(format!(
                    "bucket block {b} has no bucket magic; run salvol"
                )));
            }
            for k in 0..per_bucket {
                let o = k * BUCKET_BYTES;
                let next = be32(&d, o) as u64;
                if next != 0 && seen.insert(next) {
                    c.overflow.insert(next);
                    todo.push(next);
                }
                for s in 0..BUCKET_SLOTS {
                    vtocxes.push(be32(&d, o + 8 + 12 * s + 8));
                }
            }
        }
        vtocxes.extend(L_ROOTS.iter().map(|&o| be32(&label, o)));
        for vx in vtocxes {
            if vx != 0 && vx & 0x8000_0000 == 0 {
                c.vtoce_blocks.insert((vx >> 4) as u64);
            }
        }
        for p in 0..be16(&label, L_NPART) as usize {
            let mut b = (be32(&label, L_PARTS + 8 * p + 4) & 0xFF_FFFF) as u64;
            let mut hops = 0;
            while b != 0 && hops < 1 << 20 {
                c.vtoce_blocks.insert(b);
                b = be32(&self.block_vec(b)?, 0) as u64;
                hops += 1;
            }
        }
        for vb in c.vtoce_blocks.clone() {
            let d = self.block_vec(vb)?;
            if be32(&d, d.len() - 8) != VTOCE_BLOCK_MAGIC || be32(&d, d.len() - 4) as u64 != vb {
                return Err(edit_err(format!(
                    "VTOCE block {vb} has no VTOCE magic; run salvol"
                )));
            }
            for i in 0..per_block {
                let e = &d[8 + i * esize..8 + (i + 1) * esize];
                if be16(e, E_FLAGS) & FLAG_IN_USE == 0 {
                    continue;
                }
                let vx = (vb as u32) << 4 | i as u32;
                self.census_object(e, &mut c)?;
                if self.vtoce(vx)?.is_dir() {
                    c.dirs.push(vx);
                }
            }
        }
        Ok(c)
    }

    /// An object's map blocks and data pages, sorted into the census.
    fn census_object(&mut self, e: &[u8], c: &mut Census) -> Result<(), FilesystemError> {
        if be32(e, E_FILEMAP3) != 0 {
            return Err(FilesystemError::Unsupported(
                "Domain/OS: an object with a third file-map level".into(),
            ));
        }
        c.data.extend(
            (E_DIRECT..e.len())
                .step_by(4)
                .map(|o| ptr(be32(e, o)))
                .filter(|&p| p != 0),
        );
        let mut l1 = Vec::new();
        if ptr(be32(e, E_FILEMAP1)) != 0 {
            l1.push(ptr(be32(e, E_FILEMAP1)));
        }
        let l2 = ptr(be32(e, E_FILEMAP2));
        if l2 != 0 {
            c.maps.insert(l2);
            let m = self.block_vec(l2)?;
            l1.extend(
                (0..m.len() / 4)
                    .map(|i| ptr(be32(&m, i * 4)))
                    .filter(|&p| p != 0),
            );
        }
        for m in l1 {
            c.maps.insert(m);
            let b = self.block_vec(m)?;
            c.data.extend(
                (0..b.len() / 4)
                    .map(|i| ptr(be32(&b, i * 4)))
                    .filter(|&p| p != 0),
            );
        }
        Ok(())
    }
}

/// The LV blocks a volume of `lv_blocks` needs below its alternate label for what it holds now.
fn needed_blocks(first_bit: u64, held: u64, bs: u64, lv_blocks: u64) -> u64 {
    let rep = lv_blocks.saturating_sub(first_bit);
    first_bit + held + rep.div_ceil(bs * 8) + 1
}

/// How small and how big the Domain/OS disk in `f` can be made.
pub fn domain_disk_bounds<F: Read + Seek>(f: &mut F) -> Result<DomainDiskBounds, FilesystemError> {
    let d = read_disk(f)?;
    let mut label = vec![0u8; d.bs as usize];
    f.seek(SeekFrom::Start(d.lv0 * d.bs))
        .map_err(FilesystemError::Io)?;
    f.read_exact(&mut label).map_err(FilesystemError::Io)?;
    let first_bit = be32(&label, L_FIRST_BIT) as u64;
    let rep = be32(&label, L_REPRESENTED) as u64;
    let allocated = rep.saturating_sub(be32(&label, L_FREE) as u64);
    // What the BAT says is in use, less its own blocks and the alternate label, plus 1% for runs.
    let held = allocated.saturating_sub(rep.div_ceil(d.bs * 8) + 1);
    let held = held + held / 100 + 16;
    let mut lv = first_bit + held + 2;
    while needed_blocks(first_bit, held, d.bs, lv) > lv {
        lv = needed_blocks(first_bit, held, d.bs, lv);
    }
    let cyl = d.bpc * d.bs;
    let ceiling = (DOMAIN_MAX_DISK_BYTES / cyl * cyl).max(d.end * d.bs);
    let floor = ((d.lv0 + lv + d.tail()) * d.bs).div_ceil(cyl) * cyl;
    Ok(DomainDiskBounds {
        floor: floor.min(ceiling),
        ceiling,
        cylinder: cyl,
    })
}

/// Free map of the resized volume's BAT range, with a first-fit allocator.
struct FreeMap {
    first_bit: u64,
    free: Vec<bool>,
}

impl FreeMap {
    fn is_free(&self, b: u64) -> bool {
        b >= self.first_bit && self.free.get((b - self.first_bit) as usize) == Some(&true)
    }

    fn set(&mut self, b: u64, free: bool) {
        if b < self.first_bit {
            return;
        }
        if let Some(x) = self.free.get_mut((b - self.first_bit) as usize) {
            *x = free;
        }
    }

    /// `n` contiguous free blocks, the first run at or after `hint`, else the first run below it.
    fn run(&mut self, n: u64, hint: u64) -> Option<u64> {
        let (lo, hi) = (self.first_bit, self.first_bit + self.free.len() as u64);
        let hint = hint.clamp(lo, hi.saturating_sub(1).max(lo));
        for (from, to) in [(hint, hi), (lo, hint)] {
            let mut run = 0;
            for b in from..to {
                run = if self.is_free(b) { run + 1 } else { 0 };
                if run == n {
                    let start = b + 1 - n;
                    (start..=b).for_each(|x| self.set(x, false));
                    return Some(start);
                }
            }
        }
        None
    }

    fn one(&mut self, hint: u64) -> Result<u64, FilesystemError> {
        self.run(1, hint)
            .ok_or_else(|| FilesystemError::DiskFull("Domain/OS: no room to move a block".into()))
    }
}

/// Zone layout for a volume of `lv_blocks`: `(start, size, count)`, the size doubled past 64 zones.
fn zones_for(start: u64, size: u64, lv_blocks: u64) -> (u64, u64, u64) {
    let span = lv_blocks.saturating_sub(start).max(1);
    let mut size = size.max(1);
    while span.div_ceil(size) > MAX_ZONES {
        size *= 2;
    }
    (start, size, span.div_ceil(size))
}

/// Resize the Domain/OS disk in `f` to `new_bytes` (rounded down to whole cylinders) and return
/// the disk's new size in bytes; the caller sets the file's length to it.
pub fn resize_domain_disk<F: Read + Write + Seek + Send>(
    f: &mut F,
    new_bytes: u64,
    log: &mut dyn FnMut(&str),
) -> Result<u64, FilesystemError> {
    let d = read_disk(f)?;
    let new_end = new_bytes / d.bs / d.bpc * d.bpc;
    if new_end == d.end {
        return Ok(d.end * d.bs);
    }
    let bounds = domain_disk_bounds(f)?;
    if new_end * d.bs < bounds.floor || new_end * d.bs > bounds.ceiling {
        return Err(edit_err(format!(
            "Domain/OS: the disk can be {} to {} bytes",
            bounds.floor, bounds.ceiling
        )));
    }
    let bs = d.bs;
    let tail_len = d.tail();
    let mut tail = Vec::with_capacity((tail_len * bs) as usize);
    f.seek(SeekFrom::Start(d.total * bs))
        .map_err(FilesystemError::Io)?;
    tail.resize((tail_len * bs) as usize, 0);
    f.read_exact(&mut tail).map_err(FilesystemError::Io)?;
    let delta = new_end as i64 - d.end as i64;
    check_tail(&tail, bs)?;
    let new_total = new_end - tail_len;
    let lv_blocks = d.total - d.lv0;
    let new_lv = new_total - d.lv0;
    let lv_off = d.lv0 * bs;

    let mut fs = DomainFilesystem::open_editable(&mut *f, lv_off)?;
    let (fb, rp) = (fs.st().first_bit(), fs.st().represented());
    if fb + rp != lv_blocks {
        return Err(edit_err(format!(
            "Domain/OS: the BAT covers {fb}..{} but the volume has {lv_blocks} blocks",
            fb + rp
        )));
    }
    if fs.hdr != 0 {
        return Err(FilesystemError::Unsupported(
            "Domain/OS: disks with block headers are not resized".into(),
        ));
    }
    if be32(&fs.st().label, L_EXTENSION) != 0 {
        return Err(FilesystemError::Unsupported(
            "Domain/OS: a volume with a zone extension block".into(),
        ));
    }
    let c = fs.census()?;
    let owned = c.owned();
    let st = fs.st().clone();
    let first_bit = st.first_bit();
    let rep = st.represented();
    let new_rep = new_lv - first_bit;
    let alt = new_lv - 1;
    let bits = bs * 8;
    let old_first_bat = be32(&st.label, L_BAT_FIRST) as u64;
    let old_nbat = rep.div_ceil(bits);
    let nbat = new_rep.div_ceil(bits);
    let hint = first_bit + new_rep / 2;

    let mut map = FreeMap {
        first_bit,
        free: (first_bit..new_lv)
            .map(|b| match b < first_bit + rep && b != lv_blocks - 1 {
                true => st.is_free(b) && b < alt,
                false => b != alt,
            })
            .collect(),
    };
    let unowned = (first_bit..first_bit + rep)
        .filter(|&b| !st.is_free(b) && b != lv_blocks - 1 && !owned.contains(&b))
        .filter(|&b| !(old_first_bat..old_first_bat + old_nbat).contains(&b))
        .count();
    for b in old_first_bat..old_first_bat + old_nbat {
        map.set(b, true);
    }
    // The BAT stays where it is when its blocks fit, else it takes a run near the middle.
    let in_place = (old_first_bat..old_first_bat + nbat).all(|b| b < alt && (map.is_free(b)));
    let bat_first = match in_place {
        true => {
            (old_first_bat..old_first_bat + nbat).for_each(|b| map.set(b, false));
            old_first_bat
        }
        false => map
            .run(nbat, hint)
            .ok_or_else(|| FilesystemError::DiskFull("Domain/OS: no run for the BAT".into()))?,
    };
    let mut moved: BTreeMap<u64, u64> = BTreeMap::new();
    // Primary bucket blocks keep their hash order, so each extent past the end moves as runs.
    let mut extents: Vec<(u64, u64)> = Vec::new();
    let label = st.label.clone();
    for i in 0..10 {
        let n = be16(&label, L_VTOC_MAP + 6 * i) as u64;
        let s = be32(&label, L_VTOC_MAP + 6 * i + 2) as u64;
        if n == 0 {
            continue;
        }
        if s + n <= alt {
            extents.push((s, n));
            continue;
        }
        let mut left = n;
        let mut from = s;
        while left > 0 {
            let mut take = left;
            let start = loop {
                if let Some(r) = map.run(take, hint) {
                    break r;
                }
                if take == 1 {
                    return Err(FilesystemError::DiskFull(
                        "Domain/OS: no room for the VTOC".into(),
                    ));
                }
                take = take.div_ceil(2);
            };
            for k in 0..take {
                moved.insert(from + k, start + k);
            }
            extents.push((start, take));
            from += take;
            left -= take;
        }
    }
    if extents.len() > 10 {
        return Err(FilesystemError::DiskFull(
            "Domain/OS: the VTOC's bucket blocks need more than ten runs".into(),
        ));
    }
    // Structures go near the middle, as invol puts them; data from the start. Each cursor moves on.
    let (mut near_mid, mut near_start) = (hint, first_bit);
    for &b in c.overflow.iter().chain(&c.vtoce_blocks) {
        if b >= alt && !moved.contains_key(&b) {
            let to = map.one(near_mid)?;
            near_mid = to + 1;
            moved.insert(b, to);
        }
    }
    for &b in c.maps.iter().chain(&c.data) {
        if b >= alt && !moved.contains_key(&b) {
            let to = map.one(near_start)?;
            near_start = to + 1;
            moved.insert(b, to);
        }
    }

    // Nothing is written before here. A grow moves the tail first: the volume takes its place.
    if delta > 0 {
        write_tail(&mut fs.reader, &mut tail, bs, &d, new_end, new_total, delta)?;
        zero_blocks(&mut fs.reader, bs, d.total..d.end.min(new_total))?;
    }
    // Copy, then rewrite every reference through the map.
    for (&from, &to) in &moved {
        let blk = fs.block_vec(from)?;
        fs.write_block(to, &blk, Owner::system(0, to))?;
    }
    let m = |b: u64| *moved.get(&b).unwrap_or(&b);
    let mvx = |vx: u32| -> u32 {
        match vx == 0 || vx & 0x8000_0000 != 0 {
            true => vx,
            false => (m((vx >> 4) as u64) as u32) << 4 | (vx & 0xF),
        }
    };
    let mp = |p: u32| -> u32 {
        match ptr(p) {
            0 => p,
            b => (p & 0x8000_0000) | m(b) as u32,
        }
    };
    let (esize, per_block) = vtoce_geometry(bs).expect("probed block size");
    for &vb in &c.vtoce_blocks {
        let nb = m(vb);
        let mut d = fs.block_vec(nb)?;
        for i in 0..per_block {
            let e = 8 + i * esize;
            if be16(&d, e + E_FLAGS) & FLAG_IN_USE == 0 {
                continue;
            }
            for o in (E_FILEMAP1..=E_FILEMAP2)
                .step_by(4)
                .chain((E_DIRECT..esize).step_by(4))
            {
                let p = be32(&d, e + o);
                put32(&mut d, e + o, mp(p));
            }
        }
        let len = d.len();
        put32(&mut d, len - 4, nb as u32);
        fs.write_block(nb, &d, Owner::system(UID_VTOC, nb))?;
    }
    for &mb in &c.maps {
        let nb = m(mb);
        let mut d = fs.block_vec(nb)?;
        for i in 0..d.len() / 4 {
            let p = be32(&d, i * 4);
            put32(&mut d, i * 4, mp(p));
        }
        fs.write_block(nb, &d, Owner::system(0, nb))?;
    }
    let per_bucket = bs as usize / 256;
    for &bb in c.primary.iter().chain(&c.overflow) {
        let nb = m(bb);
        let mut d = fs.block_vec(nb)?;
        for k in 0..per_bucket {
            let o = k * BUCKET_BYTES;
            let next = be32(&d, o) as u64;
            if next != 0 {
                put32(&mut d, o, m(next) as u32);
            }
            for s in 0..BUCKET_SLOTS {
                let at = o + 8 + 12 * s + 8;
                let vx = be32(&d, at);
                put32(&mut d, at, mvx(vx));
            }
        }
        let len = d.len();
        put32(&mut d, len - 4, nb as u32);
        fs.write_block(nb, &d, Owner::system(UID_BUCKET, nb))?;
    }
    let mut hints = 0;
    for &vx in &c.dirs {
        let v = fs.vtoce(mvx(vx))?;
        for p in 0..v.length.div_ceil(bs) {
            let Some(pb) = fs.page_block(&v, p)? else {
                continue;
            };
            let mut page = fs.block_vec(pb)?;
            if patch_dir_hints(&mut page, p == 0, &mvx) {
                hints += 1;
                fs.write_block(pb, &page, Owner::system(0, pb))?;
            }
        }
    }

    // The label, the BAT and the zones for the new size.
    let mut label = st.label.clone();
    for &o in &L_ROOTS {
        let vx = be32(&label, o);
        put32(&mut label, o, mvx(vx));
    }
    let cur = be32(&label, L_CUR_BKT) as u64;
    if cur != 0 {
        put32(&mut label, L_CUR_BKT, m(cur) as u32);
    }
    for i in 0..10 {
        let (s, n) = extents.get(i).copied().unwrap_or((0, 0));
        put16(&mut label, L_VTOC_MAP + 6 * i, n as u16);
        put32(&mut label, L_VTOC_MAP + 6 * i + 2, s as u32);
    }
    // Blocks the old BAT marked in use that nothing owns stay so, unless they are past the end.
    for b in first_bit..alt.min(first_bit + rep) {
        if !st.is_free(b) && !owned.contains(&b) && b != lv_blocks - 1 {
            let old_bat = (old_first_bat..old_first_bat + old_nbat).contains(&b);
            if !old_bat || (bat_first..bat_first + nbat).contains(&b) {
                map.set(b, false);
            }
        }
    }
    let (zstart, zsize, nz) = zones_for(
        be16(&label, L_PART_START) as u64,
        be32(&label, L_PART_SIZE) as u64,
        new_lv,
    );
    let zone = |b: u64| -> usize {
        match b < zstart {
            true => 0,
            false => ((b - zstart) / zsize).min(nz - 1) as usize,
        }
    };
    let old_n = be16(&label, L_NPART) as usize;
    let vtoce_zones = (0..old_n)
        .filter(|&p| label[L_PARTS + 8 * p + 4] == 2)
        .count() as u64;
    let marked = match old_n {
        0 => 0,
        _ => ((vtoce_zones * nz + old_n as u64 / 2) / old_n as u64).clamp(1, nz),
    };
    let mark_from = (nz - marked) / 2;
    // As Domain/OS leaves them: blocks with two or more free slots, highest first, empty ones at the head.
    let mut heads = vec![0u64; nz as usize];
    let mut blocks = Vec::new();
    for &b in &c.vtoce_blocks {
        let nb = m(b);
        blocks.push((be16(&fs.block_vec(nb)?, 4) as usize, nb));
    }
    blocks.sort_unstable_by_key(|&(n, b)| (n == 0, b));
    for (n, nb) in blocks {
        let mut d = fs.block_vec(nb)?;
        let next = match n + 2 <= per_block {
            true => std::mem::replace(&mut heads[zone(nb)], nb),
            false => 0,
        };
        put32(&mut d, 0, next as u32);
        fs.write_block(nb, &d, Owner::system(UID_VTOC, nb))?;
    }
    let mut bat = vec![0u8; (nbat * bs) as usize];
    let mut free_total = 0u32;
    let mut zone_free = vec![0u32; nz as usize];
    for b in first_bit..new_lv {
        if map.is_free(b) {
            let rel = b - first_bit;
            let at = (rel as usize >> 5) * 4;
            let w = be32(&bat, at) | 1 << (rel & 31);
            put32(&mut bat, at, w);
            free_total += 1;
            zone_free[zone(b)] += 1;
        }
    }
    put32(&mut label, L_REPRESENTED, new_rep as u32);
    put32(&mut label, L_FREE, free_total);
    put32(&mut label, L_BAT_FIRST, bat_first as u32);
    put16(&mut label, L_NPART, nz as u16);
    put16(&mut label, L_PART_START, zstart as u16);
    put32(&mut label, L_PART_SIZE, zsize as u32);
    for p in 0..MAX_ZONES as usize {
        let (fr, status) = match (p as u64) < nz {
            true => {
                let vt = (mark_from..mark_from + marked).contains(&(p as u64));
                (
                    zone_free[p],
                    (if vt { 2u32 } else { 1 }) << 24 | heads[p] as u32,
                )
            }
            false => (0, 0),
        };
        put32(&mut label, L_PARTS + 8 * p, fr);
        put32(&mut label, L_PARTS + 8 * p + 4, status);
    }
    for (i, chunk) in bat.chunks(bs as usize).enumerate() {
        let n = bat_first + i as u64;
        fs.write_block(n, chunk, Owner::system(UID_BAT, n))?;
    }
    for b in old_first_bat..old_first_bat + old_nbat {
        if b < alt && map.is_free(b) {
            fs.write_block(b, &vec![0u8; bs as usize], Owner::system(0, b))?;
        }
    }
    fs.write_block(0, &label, Owner::system(UID_LV_LABEL, 0))?;
    fs.write_block(alt, &label, Owner::system(UID_LV_LABEL, alt))?;
    if lv_blocks - 1 < alt {
        let z = vec![0u8; bs as usize];
        fs.write_block(lv_blocks - 1, &z, Owner::system(0, lv_blocks - 1))?;
    }
    fs.reader.flush().map_err(FilesystemError::Io)?;
    drop(fs);

    if delta < 0 {
        write_tail(f, &mut tail, bs, &d, new_end, new_total, delta)?;
    }
    let mut pv = d.pv.clone();
    patch_pv(&mut pv, new_end, new_total, delta);
    f.seek(SeekFrom::Start(0)).map_err(FilesystemError::Io)?;
    f.write_all(&pv).map_err(FilesystemError::Io)?;
    f.flush().map_err(FilesystemError::Io)?;
    log(&format!(
        "Domain/OS: {} -> {} blocks of {} bytes; moved {} blocks, rewrote {} directory pages, \
         {} zones of {} blocks, BAT at {}{}",
        d.end,
        new_end,
        bs,
        moved.len(),
        hints,
        nz,
        zsize,
        bat_first,
        match unowned {
            0 => String::new(),
            n => format!(" ({n} blocks marked in use that no object owns)"),
        }
    ));
    Ok(new_end * bs)
}

/// A reader that refuses writes, so the editor's read paths can run on a read-only file.
struct ReadOnly<R>(R);

impl<R: Read> Read for ReadOnly<R> {
    fn read(&mut self, buf: &mut [u8]) -> std::io::Result<usize> {
        self.0.read(buf)
    }
}

impl<R: Seek> Seek for ReadOnly<R> {
    fn seek(&mut self, pos: SeekFrom) -> std::io::Result<u64> {
        self.0.seek(pos)
    }
}

impl<R> Write for ReadOnly<R> {
    fn write(&mut self, _: &[u8]) -> std::io::Result<usize> {
        Err(std::io::Error::new(
            std::io::ErrorKind::PermissionDenied,
            "read-only",
        ))
    }
    fn flush(&mut self) -> std::io::Result<()> {
        Ok(())
    }
}

/// What is wrong with a Domain/OS disk's blocks: a block owned twice, an owned block the BAT
/// calls free, free counts or the alternate label that disagree. Empty when it is consistent.
pub fn check_domain_disk<F: Read + Seek + Send>(f: &mut F) -> Result<Vec<String>, FilesystemError> {
    let d = read_disk(f)?;
    let mut fs = DomainFilesystem::open_editable(ReadOnly(&mut *f), d.lv0 * d.bs)?;
    let c = fs.census()?;
    let st = fs.st().clone();
    let mut problems = Vec::new();
    let (first_bit, rep) = (st.first_bit(), st.represented());
    let mut count = BTreeMap::<u64, usize>::new();
    let sets: [&BTreeSet<u64>; 4] = [&c.overflow, &c.vtoce_blocks, &c.maps, &c.data];
    for b in c.primary.iter().chain(sets.iter().flat_map(|s| s.iter())) {
        *count.entry(*b).or_default() += 1;
    }
    let bat_first = be32(&st.label, L_BAT_FIRST) as u64;
    for b in bat_first..bat_first + rep.div_ceil(d.bs * 8) {
        *count.entry(b).or_default() += 1;
    }
    for (&b, &n) in &count {
        if n > 1 {
            problems.push(format!("block {b} is owned {n} times"));
        } else if b < first_bit {
            // sysboot's pages sit between the label and the first block the BAT covers.
        } else if !st.in_bat(b) {
            problems.push(format!("block {b} is outside the BAT"));
        } else if st.is_free(b) {
            problems.push(format!("block {b} is in use but the BAT calls it free"));
        }
    }
    let nz = be16(&st.label, L_NPART) as usize;
    let mut free = 0u64;
    let mut zone = vec![0u64; nz];
    for b in first_bit..first_bit + rep {
        if st.is_free(b) {
            free += 1;
            if let Some(z) = st.partition(b) {
                zone[z] += 1;
            }
        }
    }
    if be32(&st.label, L_FREE) as u64 != free {
        problems.push(format!(
            "the label counts {} free blocks, the BAT {free}",
            be32(&st.label, L_FREE)
        ));
    }
    for (z, n) in zone.iter().enumerate() {
        let said = be32(&st.label, L_PARTS + 8 * z) as u64;
        if said != *n {
            problems.push(format!("zone {z} counts {said} free blocks, the BAT {n}"));
        }
    }
    let alt = first_bit + rep - 1;
    if fs.block_vec(alt)?[..0x2C] != st.label[..0x2C] {
        problems.push(format!(
            "the alternate label at block {alt} differs from the label"
        ));
    }
    Ok(problems)
}

/// Rewrite the VTOCX hints of a directory page's object and hard-link entries; true if any moved.
fn patch_dir_hints(p: &mut [u8], page0: bool, mvx: &dyn Fn(u32) -> u32) -> bool {
    if p.len() < 0x16 {
        return false;
    }
    let base = match page0 {
        true => 0x12 + be16(p, 0x14) as usize,
        false => 0x12,
    };
    let end = (be16(p, 0x0E) as usize).min(p.len());
    let mut changed = false;
    let mut i = base;
    while i + 2 <= end {
        let off = be16(p, i) as usize;
        i += 2;
        if off + 0x10 > p.len() || p[off] & 0x80 != 0 || !matches!(p[off] & 7, 2 | 3) {
            continue;
        }
        let vx = be32(p, off + 0x0C);
        let nv = mvx(vx);
        if nv != vx {
            put32(p, off + 0x0C, nv);
            changed = true;
        }
    }
    changed
}

/// Refuse a tail whose badspot list records bad spots: their addresses would point at the old disk.
fn check_tail(tail: &[u8], bs: u64) -> Result<(), FilesystemError> {
    for blk in tail.chunks(bs as usize) {
        if be32(blk, 0) == BADSPOT_MAGIC && be32(blk, 8) != 0 {
            return Err(FilesystemError::Unsupported(
                "Domain/OS: the badspot list records bad spots".into(),
            ));
        }
    }
    Ok(())
}

/// The new addresses in a PV label (block 0, or one of its copies in the badspot area).
fn patch_pv(pv: &mut [u8], new_end: u64, new_total: u64, delta: i64) {
    let shift = |v: u32| (v as i64 + delta) as u32;
    put32(pv, PV_TOTAL, new_total as u32);
    put32(pv, PV_ALT_LIST, (new_total - 1) as u32);
    for o in [PV_BADSPOT, PV_DIAG] {
        let v = be32(pv, o);
        if v != 0 {
            put32(pv, o, shift(v));
        }
    }
    put32(pv, PV_ADDR_END, (new_end - 1) as u32);
}

/// Write the reserved tail at the disk's new end, its badspot run starts and PV copies updated.
fn write_tail<F: Write + Seek>(
    f: &mut F,
    tail: &mut [u8],
    bs: u64,
    d: &Disk,
    new_end: u64,
    new_total: u64,
    delta: i64,
) -> Result<(), FilesystemError> {
    let pv_head = d.pv[..0x100].to_vec();
    for blk in tail.chunks_mut(bs as usize) {
        if be32(blk, 0) == BADSPOT_MAGIC {
            let runs = (be32(blk, 4) as usize).min((blk.len() - 12) / 4);
            for r in 0..runs {
                let v = be32(blk, 12 + 4 * r);
                put32(blk, 12 + 4 * r, (v as i64 + delta) as u32);
            }
        } else if blk[..0x100] == pv_head[..] {
            patch_pv(blk, new_end, new_total, delta);
        }
    }
    f.seek(SeekFrom::Start(new_total * bs))
        .map_err(FilesystemError::Io)?;
    f.write_all(tail).map_err(FilesystemError::Io)
}

fn zero_blocks<F: Write + Seek>(
    f: &mut F,
    bs: u64,
    blocks: std::ops::Range<u64>,
) -> Result<(), FilesystemError> {
    let z = vec![0u8; bs as usize];
    for b in blocks {
        f.seek(SeekFrom::Start(b * bs))
            .map_err(FilesystemError::Io)?;
        f.write_all(&z).map_err(FilesystemError::Io)?;
    }
    Ok(())
}

#[cfg(test)]
#[path = "tests_resize.rs"]
mod tests_resize;
