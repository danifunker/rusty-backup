//! Grow an ODS-2 volume in place: a larger volume size and a storage bitmap that maps it. A
//! smaller size is `shrink.rs`'s.
//!
//! A volume's size lives in one place, `scb$l_volsize` in the storage control block (block 1 of
//! `BITMAP.SYS`); the home block, `INDEXF.SYS` and the cluster factor and file limit `INIT`
//! fixed do not change. The new clusters are marked free in the bitmap (set bit = free). When
//! `BITMAP.SYS` has no room for the bits (VMS 6.2 and 7.3 allocate it just big enough; 8.x
//! preallocates it for `SET VOLUME/SIZE`), a new contiguous one is written at the start of the
//! new space, `BITMAP.SYS`'s header is pointed at it (its map, `hiblk`, `efblk`, high-water
//! mark and checksum), and the old bitmap's clusters are freed. The new size is rounded down to
//! whole clusters, so no part cluster is left to hide; the drive geometry recorded in the
//! control block (`scb$l_cylinders`) follows the new device size.
//!
//! The volume must check clean first ([`OdsFilesystem::check`]), `BITMAP.SYS` must be one
//! contiguous extent with no extension header, and ODS-5 is refused (read-only here). Nothing is
//! written before every refusal has been decided, and the new space is never written beyond the
//! moved bitmap itself.

use super::*;

pub(super) const FH2_HIBLK: usize = 0x18;
pub(super) const FH2_EFBLK: usize = 0x1C;
pub(super) const FH2_FFBYTE: usize = 0x20;
pub(super) const FH2_MAP_INUSE: usize = 0x3A;
const FH2_HIGHWATER: usize = 0x4C;
pub(super) const SCB_VOLSIZE: usize = 4;
pub(super) const SCB_SECTORS: usize = 12;
pub(super) const SCB_TRACKS: usize = 16;
pub(super) const SCB_CYLINDERS: usize = 20;
pub(super) const BITS_PER_BLOCK: u64 = 4096;

/// What a grow did (or would do).
#[derive(Debug, Clone, PartialEq, Eq)]
pub struct OdsGrowPlan {
    pub old_blocks: u64,
    pub new_blocks: u64,
    pub cluster: u64,
    /// `BITMAP.SYS` was rewritten at the start of the new space.
    pub bitmap_moved: bool,
}

pub(super) fn bad(m: impl Into<String>) -> FilesystemError {
    FilesystemError::InvalidData(m.into())
}

pub(super) fn unsupported(m: impl Into<String>) -> FilesystemError {
    FilesystemError::Unsupported(m.into())
}

pub(super) fn put16(b: &mut [u8], o: usize, v: u16) {
    b[o..o + 2].copy_from_slice(&v.to_le_bytes());
}

pub(super) fn put32(b: &mut [u8], o: usize, v: u32) {
    b[o..o + 4].copy_from_slice(&v.to_le_bytes());
}

/// `fat$l_hiblk` / `fat$l_efblk` keep their high word first.
pub(super) fn put_swapped(b: &mut [u8], o: usize, v: u32) {
    put16(b, o, (v >> 16) as u16);
    put16(b, o + 2, v as u16);
}

pub(super) fn get_swapped(b: &[u8], o: usize) -> u32 {
    (u16le(b, o) as u32) << 16 | u16le(b, o + 2) as u32
}

pub(super) fn seal(b: &mut [u8]) {
    let sum = word_sum(b, 255);
    put16(b, 0x1FE, sum);
}

/// One retrieval pointer, in the smallest of the three formats that holds it.
pub(super) fn retrieval_pointer(lbn: u64, count: u64) -> Vec<u8> {
    let n = count - 1;
    let mut out = Vec::new();
    if n < 256 && lbn < 1 << 22 {
        out.extend_from_slice(&((1u16 << 14) | ((lbn >> 16) as u16) << 8 | n as u16).to_le_bytes());
        out.extend_from_slice(&(lbn as u16).to_le_bytes());
    } else if n < 1 << 14 {
        out.extend_from_slice(&((2u16 << 14) | n as u16).to_le_bytes());
        out.extend_from_slice(&(lbn as u32).to_le_bytes());
    } else {
        out.extend_from_slice(&((3u16 << 14) | (n >> 16) as u16).to_le_bytes());
        out.extend_from_slice(&(n as u16).to_le_bytes());
        out.extend_from_slice(&(lbn as u32).to_le_bytes());
    }
    out
}

/// Grow the ODS-2 volume whose LBN 0 is at `partition_offset` to fill `new_size_bytes`. A
/// no-op (`Ok(None)`) when no Files-11 volume is there. See the module docs.
pub fn resize_ods_in_place<F: Read + Write + Seek>(
    file: &mut F,
    partition_offset: u64,
    new_size_bytes: u64,
    log_cb: &mut impl FnMut(&str),
) -> Result<Option<OdsGrowPlan>, FilesystemError> {
    if !looks_like_ods(file, partition_offset) {
        return Ok(None);
    }
    // Measured on the device as it will be: a caller grows the file first.
    let mut fs = OdsFilesystem::open(&mut *file, partition_offset)?;
    fs.device_bytes = fs.device_bytes.max(new_size_bytes);
    let plan = grow(&mut fs, new_size_bytes, log_cb)?;
    Ok(plan)
}

/// Why the Files-11 volume at `partition_offset` cannot grow, or `None` when it can (or is not one).
pub fn ods_grow_blocker<R: Read + Seek>(reader: &mut R, partition_offset: u64) -> Option<String> {
    if !looks_like_ods(reader, partition_offset) {
        return None;
    }
    let mut fs = match OdsFilesystem::open(&mut *reader, partition_offset) {
        Ok(f) => f,
        Err(e) => return Some(e.to_string()),
    };
    preflight(&mut fs).err().map(|e| e.to_string())
}

pub(super) struct Bitmap {
    pub(super) header_lbn: u64,
    pub(super) header: [u8; BLOCK],
    pub(super) lbn: u64,
    pub(super) blocks: u64,
    pub(super) scb: [u8; BLOCK],
}

pub(super) fn preflight<R: Read + Seek>(
    fs: &mut OdsFilesystem<R>,
) -> Result<Bitmap, FilesystemError> {
    if fs.home.level != 2 {
        return Err(unsupported(
            "ODS-5 volumes are read-only here, so they cannot grow",
        ));
    }
    let report = fs.check()?;
    if let Some(e) = report.errors.first() {
        return Err(unsupported(format!(
            "the volume does not check clean ({} error(s), first: {}); repair it in VMS with \
             ANALYZE/DISK_STRUCTURE/REPAIR first",
            report.errors.len(),
            e.message
        )));
    }
    let vbn = fs.home.ibmapvbn as u64 + fs.home.ibmapsize as u64 + FID_BITMAP as u64 - 1;
    let header_lbn = OdsFilesystem::<R>::vbn_to_lbn(&fs.indexf, vbn)
        .ok_or_else(|| bad("BITMAP.SYS's header is past INDEXF.SYS"))?;
    let mut header = [0u8; BLOCK];
    fs.read_lbn(header_lbn, &mut header)?;
    let h = parse_header(&header).ok_or_else(|| bad("BITMAP.SYS's header is not valid"))?;
    if h.ext_fid != 0 || h.extents.len() != 1 {
        return Err(unsupported("BITMAP.SYS is in more than one piece"));
    }
    let (scb, _) = fs.storage_control()?;
    if u16le(&scb, 2) as u32 != fs.home.cluster {
        return Err(bad(
            "the storage control block's cluster factor is not the home block's",
        ));
    }
    Ok(Bitmap {
        header_lbn,
        header,
        lbn: h.extents[0].lbn,
        blocks: h.extents[0].count,
        scb,
    })
}

fn grow<R: Read + Write + Seek>(
    fs: &mut OdsFilesystem<R>,
    new_size_bytes: u64,
    log_cb: &mut impl FnMut(&str),
) -> Result<Option<OdsGrowPlan>, FilesystemError> {
    let mut bm = preflight(fs)?;
    let c = fs.home.cluster as u64;
    let volsize = u32le(&bm.scb, SCB_VOLSIZE) as u64;
    let new_blocks = (new_size_bytes / BLOCK64) / c * c;
    if new_blocks < volsize {
        if new_size_bytes / BLOCK64 >= volsize {
            return Ok(None);
        }
        return super::shrink::shrink(fs, new_size_bytes / BLOCK64, log_cb);
    }
    if new_blocks == volsize {
        log_cb("ODS-2: already this size");
        return Ok(None);
    }
    if new_blocks > u32::MAX as u64 {
        return Err(unsupported(
            "ODS-2 counts blocks in 32 bits; the new size is past that",
        ));
    }
    let old_n = volsize.div_ceil(c);
    let new_n = new_blocks / c;
    let needed = 1 + new_n.div_ceil(BITS_PER_BLOCK);
    let moved = needed > bm.blocks;
    let (new_lbn, new_alloc) = match moved {
        false => (bm.lbn, bm.blocks),
        true => {
            let alloc = needed.div_ceil(c) * c;
            if old_n + alloc / c > new_n {
                return Err(unsupported(
                    "the new space is too small to hold the larger storage bitmap",
                ));
            }
            (old_n * c, alloc)
        }
    };
    let own = (new_lbn / c, new_alloc / c);
    let old_own = (bm.lbn / c, bm.blocks.div_ceil(c));
    let old_used = old_n.div_ceil(BITS_PER_BLOCK);

    // The storage control block.
    let mut scb = bm.scb;
    put32(&mut scb, SCB_VOLSIZE, new_blocks as u32);
    let spc = u32le(&scb, SCB_SECTORS) as u64 * u32le(&scb, SCB_TRACKS) as u64;
    // INIT records the drive's geometry, which is the device's size, not the cluster-rounded one.
    if spc > 0 && u32le(&scb, SCB_CYLINDERS) as u64 == volsize / spc {
        put32(
            &mut scb,
            SCB_CYLINDERS,
            (new_size_bytes / BLOCK64 / spc) as u32,
        );
    }
    seal(&mut scb);

    // The bitmap, a block at a time: new clusters free, the bitmap's own clusters taken.
    let mut blk = [0u8; BLOCK];
    for vb in 0..new_n.div_ceil(BITS_PER_BLOCK) {
        let lo = vb * BITS_PER_BLOCK;
        let hi = lo + BITS_PER_BLOCK;
        let touched = moved || (hi > old_n && lo < new_n);
        if !touched {
            continue;
        }
        match vb < old_used {
            true => fs.read_lbn(bm.lbn + 1 + vb, &mut blk)?,
            false => blk = [0u8; BLOCK],
        }
        for cl in lo.max(old_n)..hi.min(new_n) {
            blk[((cl - lo) / 8) as usize] |= 1 << ((cl - lo) % 8);
        }
        let mut set = |from: u64, n: u64, free: bool| {
            for cl in from.max(lo)..(from + n).min(hi) {
                let (byte, bit) = (((cl - lo) / 8) as usize, 1u8 << ((cl - lo) % 8));
                match free {
                    true => blk[byte] |= bit,
                    false => blk[byte] &= !bit,
                }
            }
        };
        if moved {
            set(old_own.0, old_own.1, true);
            set(own.0, own.1, false);
        }
        // Bits past the last cluster stay clear.
        for cl in new_n.max(lo)..hi {
            blk[((cl - lo) / 8) as usize] &= !(1u8 << ((cl - lo) % 8));
        }
        fs.write_raw(new_lbn + 1 + vb, &blk)?;
    }
    fs.write_raw(new_lbn, &scb)?;

    // BITMAP.SYS's header.
    let h = &mut bm.header;
    let efblk = (needed + 1) as u32;
    if moved {
        let mp = h[1] as usize * 2;
        let words = h[FH2_MAP_INUSE] as usize;
        h[mp..mp + words * 2].fill(0);
        let ptr = retrieval_pointer(new_lbn, new_alloc);
        h[mp..mp + ptr.len()].copy_from_slice(&ptr);
        h[FH2_MAP_INUSE] = (ptr.len() / 2) as u8;
        put_swapped(h, FH2_HIBLK, new_alloc as u32);
    }
    if efblk > get_swapped(h, FH2_EFBLK) {
        put_swapped(h, FH2_EFBLK, efblk);
        put16(h, FH2_FFBYTE, 0);
        if u32le(h, FH2_HIGHWATER) != 0 {
            put32(h, FH2_HIGHWATER, efblk);
        }
    }
    seal(h);
    let header = bm.header;
    fs.write_raw(bm.header_lbn, &header)?;
    fs.reader.flush()?;
    log_cb(&format!(
        "ODS-2: {volsize} -> {new_blocks} blocks ({c}-block clusters){}",
        match moved {
            true => format!(", storage bitmap moved to LBN {new_lbn} ({new_alloc} blocks)"),
            false => String::new(),
        }
    ));
    Ok(Some(OdsGrowPlan {
        old_blocks: volsize,
        new_blocks,
        cluster: c,
        bitmap_moved: moved,
    }))
}

impl<R: Read + Write + Seek> OdsFilesystem<R> {
    pub(super) fn write_raw(&mut self, lbn: u64, buf: &[u8]) -> Result<(), FilesystemError> {
        self.reader
            .seek(SeekFrom::Start(self.offset + lbn * BLOCK64))?;
        self.reader.write_all(buf)?;
        Ok(())
    }
}

#[cfg(test)]
#[path = "resize_tests.rs"]
pub(super) mod tests;
