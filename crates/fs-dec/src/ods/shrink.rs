//! Shrink an ODS-2 volume in place, moving whatever lies past the new end into free space below
//! it. Meant for an exported copy: the caller cuts the image to the new size afterwards.
//!
//! Every in-use file header is read (the index-file bitmap says which), and the clusters its map
//! names are grouped into pieces: extents that share a cluster move together. A piece reaching
//! past the new end moves whole, so a contiguous file stays contiguous; pieces are placed largest
//! first, each at the lowest free run that holds it. `BADBLK.SYS`'s extents never move: one past
//! the new end is dropped (it is the device tail, or bad blocks that are gone with it).
//!
//! After the data is copied, each changed header's retrieval pointers are rewritten (in their own
//! formats when the new LBN fits, else the map is encoded again), and so are the block numbers the
//! volume keeps outside headers: the home block copies' `ibmaplbn`, `altidxlbn` and `alhomelbn`
//! (both checksums sealed again), the alternate index-file header's map, the storage control
//! block (`volsize`, and `cylinders` when it records the device), a storage bitmap rebuilt from
//! the headers, and the Alpha boot block's pointer to the primary bootstrap (`APB.EXE`), whose
//! quadword checksum is summed again. File IDs do not change, so directories are untouched.
//!
//! [`ods_shrink_floor`] is the smallest size the plan fits in, found by bisection.

use super::resize::*;
use super::*;

/// The Alpha boot block: bootstrap block count, its LBN, then the checksum of the 63 quadwords.
const BOOT_COUNT: usize = 480;
const BOOT_LBN: usize = 488;
const BOOT_CHECKSUM: usize = 504;
const FID_BADBLK: u32 = 3;
/// `hm2$w_checksum1` sums the first 29 words of a home block.
const HOME_CHECKSUM1: usize = 0x3A;
/// Blocks copied per read.
const COPY_BLOCKS: u64 = 128;

/// One in-use header and what its own map holds.
struct Hdr {
    fid: u32,
    ext_fid: u32,
    extents: Vec<Extent>,
}

/// Clusters `[start, end)` owned by these `(header, extent)` pairs.
struct Piece {
    start: u64,
    end: u64,
    members: Vec<(usize, usize)>,
}

/// Everything a plan needs, read once.
struct Layout {
    cluster: u64,
    old_n: u64,
    hdrs: Vec<Hdr>,
    pieces: Vec<Piece>,
    /// One bit per cluster, set = free, as `BITMAP.SYS` holds it.
    free: Vec<u8>,
}

impl Layout {
    fn is_free(&self, cl: u64) -> bool {
        self.free
            .get((cl / 8) as usize)
            .is_some_and(|b| b & (1 << (cl % 8)) != 0)
    }

    fn is_badblk(&self, p: &Piece) -> bool {
        p.members
            .iter()
            .all(|&(h, _)| self.hdrs[h].fid == FID_BADBLK)
    }

    /// Where each moving piece goes (its new first cluster) for a volume of `new_n` clusters.
    fn plan(&self, new_n: u64) -> Result<Vec<(usize, u64)>, FilesystemError> {
        let mut moving = Vec::new();
        for (i, p) in self.pieces.iter().enumerate() {
            if p.end <= new_n {
                continue;
            }
            if self.is_badblk(p) {
                if p.start < new_n {
                    return Err(unsupported(
                        "a BADBLK.SYS range crosses the new end of the volume",
                    ));
                }
                continue;
            }
            if p.members
                .iter()
                .any(|&(h, _)| self.hdrs[h].fid == FID_BADBLK)
            {
                return Err(unsupported(
                    "a bad block shares a cluster with a file past the new end",
                ));
            }
            moving.push(i);
        }
        let mut runs = Vec::new();
        let mut cl = 0u64;
        while cl < new_n {
            if !self.is_free(cl) {
                cl += 1;
                continue;
            }
            let from = cl;
            while cl < new_n && self.is_free(cl) {
                cl += 1;
            }
            runs.push((from, cl - from));
        }
        let len = |i: &usize| self.pieces[*i].end - self.pieces[*i].start;
        moving.sort_by(|a, b| len(b).cmp(&len(a)).then(a.cmp(b)));
        let mut out = Vec::with_capacity(moving.len());
        for i in moving {
            let need = len(&i);
            let Some(r) = runs.iter_mut().find(|r| r.1 >= need) else {
                return Err(unsupported(format!(
                    "no free run of {need} clusters below the new end for a piece of file {}",
                    self.hdrs[self.pieces[i].members[0].0].fid
                )));
            };
            out.push((i, r.0));
            r.0 += need;
            r.1 -= need;
        }
        Ok(out)
    }

    /// The smallest cluster count a plan fits in.
    fn floor(&self) -> u64 {
        let used = (0..self.old_n).filter(|&c| !self.is_free(c)).count() as u64;
        let (mut lo, mut hi) = (used.max(1), self.old_n);
        while lo < hi {
            let mid = lo + (hi - lo) / 2;
            match self.plan(mid) {
                Ok(_) => hi = mid,
                Err(_) => lo = mid + 1,
            }
        }
        hi
    }
}

fn read_layout<R: Read + Seek>(
    fs: &mut OdsFilesystem<R>,
    bm: &Bitmap,
) -> Result<Layout, FilesystemError> {
    let c = fs.home.cluster as u64;
    let volsize = u32le(&bm.scb, SCB_VOLSIZE) as u64;
    let old_n = volsize.div_ceil(c);
    let mut ibmap = vec![0u8; fs.home.ibmapsize as usize * BLOCK];
    for i in 0..fs.home.ibmapsize as u64 {
        let at = i as usize * BLOCK;
        fs.read_lbn(fs.home.ibmaplbn as u64 + i, &mut ibmap[at..at + BLOCK])?;
    }
    let mut hdrs = Vec::new();
    let mut raw = [0u8; BLOCK];
    for fid in 1..=fs.home.maxfiles {
        let i = (fid - 1) as usize;
        if ibmap.get(i / 8).map_or(true, |b| b & (1 << (i % 8)) == 0) {
            continue;
        }
        let vbn = fs.home.ibmapvbn as u64 + fs.home.ibmapsize as u64 + fid as u64 - 1;
        let Some(lbn) = OdsFilesystem::<R>::vbn_to_lbn(&fs.indexf, vbn) else {
            continue;
        };
        fs.read_lbn(lbn, &mut raw)?;
        let h = parse_header(&raw)
            .ok_or_else(|| bad(format!("file {fid}: bad header at LBN {lbn}")))?;
        hdrs.push(Hdr {
            fid,
            ext_fid: h.ext_fid,
            extents: h.extents,
        });
    }
    let mut spans: Vec<(u64, u64, usize, usize)> = Vec::new();
    for (h, hdr) in hdrs.iter().enumerate() {
        for (e, x) in hdr.extents.iter().enumerate() {
            spans.push((x.lbn / c, (x.lbn + x.count).div_ceil(c), h, e));
        }
    }
    spans.sort();
    let mut pieces: Vec<Piece> = Vec::new();
    for (start, end, h, e) in spans {
        match pieces.last_mut() {
            Some(p) if start < p.end => {
                p.end = p.end.max(end);
                p.members.push((h, e));
            }
            _ => pieces.push(Piece {
                start,
                end,
                members: vec![(h, e)],
            }),
        }
    }
    let mut free = vec![0u8; old_n.div_ceil(8) as usize];
    let mut blk = [0u8; BLOCK];
    for vb in 0..old_n.div_ceil(BITS_PER_BLOCK) {
        fs.read_lbn(bm.lbn + 1 + vb, &mut blk)?;
        let at = (vb * BLOCK64) as usize;
        let n = (free.len() - at).min(BLOCK);
        free[at..at + n].copy_from_slice(&blk[..n]);
    }
    Ok(Layout {
        cluster: c,
        old_n,
        hdrs,
        pieces,
        free,
    })
}

/// The smallest size, in bytes, the Files-11 volume at `partition_offset` can shrink to; `None`
/// when it is not one or cannot be shrunk.
pub fn ods_shrink_floor<R: Read + Seek>(reader: &mut R, partition_offset: u64) -> Option<u64> {
    if !looks_like_ods(reader, partition_offset) {
        return None;
    }
    let mut fs = OdsFilesystem::open(&mut *reader, partition_offset).ok()?;
    let bm = preflight(&mut fs).ok()?;
    let layout = read_layout(&mut fs, &bm).ok()?;
    Some(layout.floor() * layout.cluster * BLOCK64)
}

/// Rewrite the retrieval pointers of a header's map: in place where each new LBN fits its format.
fn rewrite_map(b: &mut [u8; BLOCK], extents: &[Extent]) -> Result<(), FilesystemError> {
    let (mp, ac) = super::write::map_area(b)?;
    let words = b[FH2_MAP_INUSE] as usize;
    let end = (mp + words * 2).min(ac);
    let mut fits = true;
    let mut i = mp;
    let mut k = 0usize;
    while i + 2 <= end {
        let w0 = u16le(b, i);
        let size = match w0 >> 14 {
            0 => 2,
            1 => 4,
            2 => 6,
            _ => 8,
        };
        if w0 >> 14 != 0 && i + size <= end {
            let count = match w0 >> 14 {
                1 => (w0 & 0xFF) as u64 + 1,
                2 => (w0 & 0x3FFF) as u64 + 1,
                _ => (((w0 & 0x3FFF) as u64) << 16 | u16le(b, i + 2) as u64) + 1,
            };
            match extents.get(k) {
                Some(x) if x.count != count => fits = false,
                Some(x) if w0 >> 14 == 1 && x.lbn >= 1 << 22 => fits = false,
                Some(_) => {}
                None => fits = false,
            }
            k += 1;
        }
        i += size;
    }
    if fits && k == extents.len() {
        let (mut i, mut k) = (mp, 0usize);
        while i + 2 <= end {
            let w0 = u16le(b, i);
            match w0 >> 14 {
                0 => i += 2,
                1 => {
                    let l = extents[k].lbn;
                    put16(b, i, (w0 & 0xC0FF) | (((l >> 16) as u16) & 0x3F) << 8);
                    put16(b, i + 2, l as u16);
                    i += 4;
                    k += 1;
                }
                2 => {
                    put32(b, i + 2, extents[k].lbn as u32);
                    i += 6;
                    k += 1;
                }
                _ => {
                    put32(b, i + 4, extents[k].lbn as u32);
                    i += 8;
                    k += 1;
                }
            }
        }
        return Ok(());
    }
    let mut map = Vec::new();
    for x in extents {
        map.extend(retrieval_pointer(x.lbn, x.count));
    }
    if mp + map.len() > ac {
        return Err(unsupported(
            "a file's map area has no room for its moved retrieval pointers",
        ));
    }
    b[mp..ac].fill(0);
    b[mp..mp + map.len()].copy_from_slice(&map);
    b[FH2_MAP_INUSE] = (map.len() / 2) as u8;
    Ok(())
}

/// A home block with its LBN fields moved, both checksums sealed again.
fn patch_home(b: &mut [u8; BLOCK], moved: &dyn Fn(u64) -> u64) {
    for off in [0usize, 4, 8, 0x18] {
        let v = u32le(b, off) as u64;
        put32(b, off, moved(v) as u32);
    }
    let sum = word_sum(b, 29);
    put16(b, HOME_CHECKSUM1, sum);
    seal(b);
}

/// The 64-bit sum of the boot block's first 63 quadwords.
fn boot_sum(b: &[u8]) -> u64 {
    (0..63).fold(0u64, |acc, i| acc.wrapping_add(u64le(b, i * 8)))
}

pub(super) fn shrink<R: Read + Write + Seek>(
    fs: &mut OdsFilesystem<R>,
    dev_blocks: u64,
    log_cb: &mut impl FnMut(&str),
) -> Result<Option<OdsGrowPlan>, FilesystemError> {
    let bm = preflight(fs)?;
    let mut layout = read_layout(fs, &bm)?;
    let c = layout.cluster;
    let volsize = u32le(&bm.scb, SCB_VOLSIZE) as u64;
    // Like INIT: the volume is the device, and a last partial cluster belongs to BADBLK.SYS.
    let new_n = dev_blocks / c;
    let partial = dev_blocks % c != 0;
    let bits_n = new_n + partial as u64;
    if new_n == 0 {
        return Err(unsupported("a Files-11 volume needs at least one cluster"));
    }
    let plan = layout.plan(new_n).map_err(|e| {
        let floor = layout.floor() * c * BLOCK64;
        unsupported(format!(
            "{e}; this volume shrinks to {floor} bytes at the least"
        ))
    })?;
    let new_blocks = dev_blocks;
    let data_end = new_n * c;

    // Copy each moving piece, whole clusters at a time.
    let mut buf = vec![0u8; (COPY_BLOCKS as usize) * BLOCK];
    let device_blocks = fs.device_bytes / BLOCK64;
    let mut moves: Vec<(u64, u64, i64)> = Vec::new();
    for &(pi, to) in &plan {
        let p = &layout.pieces[pi];
        let (from, blocks) = (p.start * c, (p.end - p.start) * c);
        let mut done = 0u64;
        while done < blocks {
            let n = (blocks - done).min(COPY_BLOCKS);
            let chunk = &mut buf[..(n * BLOCK64) as usize];
            let have = device_blocks.saturating_sub(from + done).min(n);
            chunk.fill(0);
            if have > 0 {
                fs.read_lbn(from + done, &mut chunk[..(have * BLOCK64) as usize])?;
            }
            fs.write_raw(to * c + done, chunk)?;
            done += n;
        }
        moves.push((from, from + blocks, (to as i64 - p.start as i64) * c as i64));
    }
    let moved = |lbn: u64| -> u64 {
        moves
            .iter()
            .find(|m| lbn >= m.0 && lbn < m.1)
            .map_or(lbn, |m| (lbn as i64 + m.2) as u64)
    };

    // Each header's extents in their new places; BADBLK.SYS loses what is past the end.
    let mut changed = vec![false; layout.hdrs.len()];
    for (h, hdr) in layout.hdrs.iter_mut().enumerate() {
        let before = hdr.extents.clone();
        if hdr.fid == FID_BADBLK {
            hdr.extents.retain(|x| x.lbn + x.count <= data_end);
        }
        for x in hdr.extents.iter_mut() {
            x.lbn = moved(x.lbn);
        }
        if hdr.fid == FID_BADBLK && partial {
            hdr.extents.push(super::Extent {
                lbn: data_end,
                count: c,
            });
        }
        // VMS 7.3's ANALYZE wants BITMAP.SYS exactly as big as INIT makes it; 8.x preallocates.
        if hdr.fid == FID_BITMAP && hdr.extents.len() == 1 {
            let exact = |n: u64| (1 + n.div_ceil(BITS_PER_BLOCK)).div_ceil(c) * c;
            if hdr.extents[0].count == exact(layout.old_n) {
                hdr.extents[0].count = exact(bits_n);
            }
        }
        changed[h] = hdr.extents != before;
    }
    let by_fid = |fid: u32| layout.hdrs.iter().position(|h| h.fid == fid);
    let mut indexf = Vec::new();
    let mut next = Some(FID_INDEXF);
    let mut seen = 0usize;
    while let Some(fid) = next.filter(|&f| f != 0 && seen < MAX_EXTENSION_HEADERS) {
        let h = by_fid(fid).ok_or_else(|| bad("INDEXF.SYS's extension header is not in use"))?;
        indexf.extend_from_slice(&layout.hdrs[h].extents);
        next = Some(layout.hdrs[h].ext_fid);
        seen += 1;
    }
    let ibase = fs.home.ibmapvbn as u64 + fs.home.ibmapsize as u64 - 1;
    let header_lbn = |fid: u32| OdsFilesystem::<R>::vbn_to_lbn(&indexf, ibase + fid as u64);

    // The storage bitmap, rebuilt from what every header owns now.
    let mut bits = vec![0u8; bits_n.div_ceil(BITS_PER_BLOCK) as usize * BLOCK];
    for cl in 0..new_n {
        bits[(cl / 8) as usize] |= 1 << (cl % 8);
    }
    for hdr in &layout.hdrs {
        for x in &hdr.extents {
            for cl in x.lbn / c..(x.lbn + x.count).div_ceil(c).min(new_n) {
                bits[(cl / 8) as usize] &= !(1 << (cl % 8));
            }
        }
    }
    let bitmap = by_fid(FID_BITMAP).ok_or_else(|| bad("BITMAP.SYS is not in use"))?;
    let bitmap_at = layout.hdrs[bitmap].extents[0].lbn;
    let needed = 1 + bits_n.div_ceil(BITS_PER_BLOCK);
    let mut scb = bm.scb;
    put32(&mut scb, SCB_VOLSIZE, new_blocks as u32);
    let spc = u32le(&scb, SCB_SECTORS) as u64 * u32le(&scb, SCB_TRACKS) as u64;
    let cyl = u32le(&scb, SCB_CYLINDERS) as u64;
    // VMS 6.2's ANALYZE wants the geometry to hold the whole volume (CHKSCB otherwise).
    if spc > 0 && (cyl == volsize / spc || cyl == volsize.div_ceil(spc)) {
        put32(&mut scb, SCB_CYLINDERS, new_blocks.div_ceil(spc) as u32);
    }
    seal(&mut scb);
    fs.write_raw(bitmap_at, &scb)?;
    for (i, blk) in bits.chunks(BLOCK).enumerate() {
        fs.write_raw(bitmap_at + 1 + i as u64, blk)?;
    }

    // Headers whose maps changed, read where their header block lives now.
    let mut raw = [0u8; BLOCK];
    for (h, hdr) in layout.hdrs.iter().enumerate() {
        if !changed[h] && hdr.fid != FID_BITMAP {
            continue;
        }
        let at = header_lbn(hdr.fid)
            .ok_or_else(|| bad(format!("file {}'s header is past INDEXF.SYS", hdr.fid)))?;
        fs.read_lbn(at, &mut raw)?;
        if changed[h] {
            rewrite_map(&mut raw, &hdr.extents)?;
        }
        if hdr.fid == FID_BADBLK && changed[h] {
            let blocks = hdr.extents.iter().map(|x| x.count).sum::<u64>() as u32;
            put_swapped(&mut raw, FH2_HIBLK, blocks);
            put_swapped(&mut raw, FH2_EFBLK, blocks + 1);
            put16(&mut raw, FH2_FFBYTE, 0);
        }
        if hdr.fid == FID_BITMAP {
            let alloc = hdr.extents.iter().map(|x| x.count).sum::<u64>() as u32;
            put_swapped(&mut raw, FH2_HIBLK, alloc);
            put_swapped(&mut raw, FH2_EFBLK, needed as u32 + 1);
            put16(&mut raw, FH2_FFBYTE, 0);
        }
        seal(&mut raw);
        fs.write_raw(at, &raw)?;
    }

    // The alternate index-file header takes INDEXF.SYS's new map.
    let altidx = OdsFilesystem::<R>::vbn_to_lbn(&indexf, u16le(&home_of(fs)?, 0x14) as u64);
    if let (Some(alt), Some(primary)) = (altidx, header_lbn(FID_INDEXF)) {
        let mut p = [0u8; BLOCK];
        fs.read_lbn(primary, &mut p)?;
        fs.read_lbn(alt, &mut raw)?;
        if raw[1] == p[1] && raw[2] == p[2] && parse_header(&raw).is_some() {
            let (mp, ac) = super::write::map_area(&p)?;
            raw[mp..ac].copy_from_slice(&p[mp..ac]);
            raw[FH2_MAP_INUSE] = p[FH2_MAP_INUSE];
            seal(&mut raw);
            fs.write_raw(alt, &raw)?;
        }
    }

    // Every home block copy, in INDEXF.SYS's blocks before the index-file bitmap.
    for vbn in 2..fs.home.ibmapvbn as u64 {
        let Some(at) = OdsFilesystem::<R>::vbn_to_lbn(&indexf, vbn) else {
            continue;
        };
        fs.read_lbn(at, &mut raw)?;
        if HomeBlock::parse(&raw).is_none() {
            continue;
        }
        patch_home(&mut raw, &moved);
        fs.write_raw(at, &raw)?;
    }

    // The Alpha boot block names the primary bootstrap by LBN.
    fs.read_lbn(0, &mut raw)?;
    let boot = u64le(&raw, BOOT_LBN);
    if u64le(&raw, BOOT_COUNT) > 0 && boot_sum(&raw) == u64le(&raw, BOOT_CHECKSUM) {
        let to = moved(boot);
        if to != boot {
            raw[BOOT_LBN..BOOT_LBN + 8].copy_from_slice(&to.to_le_bytes());
            let sum = boot_sum(&raw);
            raw[BOOT_CHECKSUM..BOOT_CHECKSUM + 8].copy_from_slice(&sum.to_le_bytes());
            fs.write_raw(0, &raw)?;
        }
    }
    fs.reader.flush()?;
    log_cb(&format!(
        "ODS-2: {volsize} -> {new_blocks} blocks ({c}-block clusters), {} piece(s) moved below the new end",
        plan.len()
    ));
    Ok(Some(OdsGrowPlan {
        old_blocks: volsize,
        new_blocks,
        cluster: c,
        bitmap_moved: bitmap_at != bm.lbn,
    }))
}

/// The primary home block as it is on disk now.
fn home_of<R: Read + Seek>(fs: &mut OdsFilesystem<R>) -> Result<[u8; BLOCK], FilesystemError> {
    let mut b = [0u8; BLOCK];
    fs.read_lbn(HOME_LBN, &mut b)?;
    Ok(b)
}

#[cfg(test)]
#[path = "shrink_tests.rs"]
mod tests;
