//! Grow an HPFS volume in place. Here rather than in the GPL `fs-hpfs` crate, which re-exports it.
//!
//! HPFS tracks free space in 8 MiB bands, each with a 4-sector bitmap (set bit = free) that
//! the bitmap directory lists. A grow frees the old last band's tail, gives each new band a
//! bitmap in its own first four sectors (marked used there), and writes the longer list; a
//! list that outgrows its 4-sector blocks moves to the start of the new space. The volume size
//! is the super block's `n_sectors` and the boot sector's BPB count. The volume never shrinks
//! here, and stays under 64 GiB, the most OS/2 mounts.

use std::io::{Read, Seek, SeekFrom, Write};

use disk_core::filesystem::FilesystemError;

use crate::hpfs_probe::looks_like_hpfs;

const SECTOR: u64 = 512;
const BAND: u32 = 0x4000;
/// OS/2 mounts HPFS volumes up to 64 GiB.
pub const HPFS_MAX_SECTORS: u32 = 64 * 1024 * 1024 * 2;

fn rd<R: Read + Seek>(r: &mut R, off: u64, s: u32, n: u32) -> Result<Vec<u8>, FilesystemError> {
    let mut b = vec![0u8; (n as u64 * SECTOR) as usize];
    r.seek(SeekFrom::Start(off + u64::from(s) * SECTOR))?;
    r.read_exact(&mut b)?;
    Ok(b)
}

fn wr<W: Write + Seek>(w: &mut W, off: u64, s: u32, b: &[u8]) -> Result<(), FilesystemError> {
    w.seek(SeekFrom::Start(off + u64::from(s) * SECTOR))?;
    w.write_all(b)?;
    Ok(())
}

fn u32le(b: &[u8], o: usize) -> u32 {
    u32::from_le_bytes([b[o], b[o + 1], b[o + 2], b[o + 3]])
}

/// Set band-relative sector `s` free or used in a 2048-byte band bitmap.
fn set_free(bm: &mut [u8], s: u32, free: bool) {
    let (byte, bit) = ((s / 8) as usize, s % 8);
    match free {
        true => bm[byte] |= 1 << bit,
        false => bm[byte] &= !(1 << bit),
    }
}

/// Sectors the bitmap directory takes for `bands`: whole 4-sector blocks of 512 entries.
fn dir_sectors(bands: u32) -> u32 {
    (bands * 4).div_ceil(4 * SECTOR as u32) * 4
}

/// Grow the HPFS volume at `offset` to `new_size_bytes`. Not HPFS: `Ok(false)`.
pub fn resize_hpfs_in_place<F: Read + Write + Seek>(
    f: &mut F,
    offset: u64,
    new_size_bytes: u64,
    log: &mut dyn FnMut(&str),
) -> Result<bool, FilesystemError> {
    if !looks_like_hpfs(f, offset) {
        return Ok(false);
    }
    let mut sb = rd(f, offset, 16, 1)?;
    let old = u32le(&sb, 16);
    let new = u32::try_from(new_size_bytes / SECTOR).unwrap_or(u32::MAX);
    if new == old {
        return Ok(true);
    }
    if new < old {
        return Err(FilesystemError::Unsupported(
            "HPFS volumes grow in place but do not shrink".into(),
        ));
    }
    if new > HPFS_MAX_SECTORS {
        return Err(FilesystemError::InvalidData(format!(
            "OS/2 mounts HPFS volumes up to 64 GiB, not {} bytes",
            u64::from(new) * SECTOR
        )));
    }
    let (old_bands, new_bands) = (old.div_ceil(BAND), new.div_ceil(BAND));
    let dir_at = u32le(&sb, 24);
    let dir = rd(f, offset, dir_at, dir_sectors(old_bands))?;
    let mut list: Vec<u32> = (0..old_bands as usize)
        .map(|i| u32le(&dir, i * 4))
        .collect();
    // The old last band's sectors past the old end become free.
    let last = old_bands - 1;
    let mut bm = rd(f, offset, list[last as usize], 4)?;
    for s in old..new.min((last + 1) * BAND) {
        set_free(&mut bm, s - last * BAND, true);
    }
    wr(f, offset, list[last as usize], &bm)?;
    // A list that outgrows its blocks moves just past the first new band's bitmap.
    let moved_dir = dir_sectors(new_bands) > dir_sectors(old_bands);
    let new_dir_at = old_bands * BAND + 4;
    if moved_dir && new_bands == old_bands {
        return Err(FilesystemError::InvalidData(
            "HPFS: the bitmap list needs room the grow does not give".into(),
        ));
    }
    for k in old_bands..new_bands {
        let base = k * BAND;
        let mut bm = vec![0u8; 4 * SECTOR as usize];
        for s in base..new.min(base + BAND) {
            set_free(&mut bm, s - base, true);
        }
        for s in 0..4 {
            set_free(&mut bm, s, false);
        }
        if moved_dir && k == old_bands {
            for s in 4..4 + dir_sectors(new_bands) {
                set_free(&mut bm, s, false);
            }
        }
        wr(f, offset, base, &bm)?;
        list.push(base);
    }
    let mut dir = vec![0u8; (dir_sectors(new_bands) as u64 * SECTOR) as usize];
    for (i, b) in list.iter().enumerate() {
        dir[i * 4..i * 4 + 4].copy_from_slice(&b.to_le_bytes());
    }
    let at = if moved_dir { new_dir_at } else { dir_at };
    wr(f, offset, at, &dir)?;
    if moved_dir {
        sb[24..28].copy_from_slice(&at.to_le_bytes());
        // The old list's sectors are free again, in whichever band holds them.
        for s in dir_at..dir_at + dir_sectors(old_bands) {
            let band = s / BAND;
            let mut bm = rd(f, offset, list[band as usize], 4)?;
            set_free(&mut bm, s - band * BAND, true);
            wr(f, offset, list[band as usize], &bm)?;
        }
    }
    let mut boot = rd(f, offset, 0, 1)?;
    if new < 0x10000 && u16::from_le_bytes([boot[19], boot[20]]) != 0 {
        boot[19..21].copy_from_slice(&(new as u16).to_le_bytes());
    } else {
        boot[19..21].copy_from_slice(&[0, 0]);
        boot[32..36].copy_from_slice(&new.to_le_bytes());
    }
    wr(f, offset, 0, &boot)?;
    sb[16..20].copy_from_slice(&new.to_le_bytes());
    wr(f, offset, 16, &sb)?;
    f.flush()?;
    log(&format!(
        "HPFS: {old} -> {new} sectors, {old_bands} -> {new_bands} band(s){}",
        if moved_dir {
            format!("; bitmap list moved to sector {at}")
        } else {
            String::new()
        }
    ));
    Ok(true)
}
