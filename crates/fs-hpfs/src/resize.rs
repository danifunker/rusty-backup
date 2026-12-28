//! Grow an HPFS volume in place.
//!
//! HPFS tracks free space in 8 MiB bands, each with a 4-sector bitmap (set bit = free) that
//! the bitmap directory lists. A grow frees the old last band's tail, gives each new band a
//! bitmap in its own first four sectors (marked used there), and writes the longer list; a
//! list that outgrows its 4-sector blocks moves to the start of the new space. The volume size
//! is the super block's `n_sectors` and the boot sector's BPB count. The volume never shrinks
//! here, and stays under 64 GiB, the most OS/2 mounts.

use std::io::{Read, Seek, SeekFrom, Write};

use disk_core::filesystem::FilesystemError;

use crate::hpfs::looks_like_hpfs;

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

#[cfg(test)]
mod tests {
    use super::*;
    use crate::hpfs::{create_blank_hpfs, HpfsFilesystem};
    use disk_core::filesystem::{CreateFileOptions, EditableFilesystem, Filesystem};
    use std::io::Cursor;

    fn with_files(size: u64) -> (Vec<u8>, Vec<(String, Vec<u8>)>) {
        let img = create_blank_hpfs(size, "GROW").unwrap();
        let mut fs = HpfsFilesystem::open(Cursor::new(img), 0).unwrap();
        let root = fs.root().unwrap();
        let mut files = Vec::new();
        for i in 0..5usize {
            let data: Vec<u8> = (0..(5000 + i * 70_000))
                .map(|b| (b * 13 + i) as u8)
                .collect();
            let name = format!("file{i}.dat");
            fs.create_file(
                &root,
                &name,
                &mut Cursor::new(data.clone()),
                data.len() as u64,
                &CreateFileOptions::default(),
            )
            .unwrap();
            files.push((name, data));
        }
        fs.sync_metadata().unwrap();
        (fs.into_inner().into_inner(), files)
    }

    fn check(img: Vec<u8>, files: &[(String, Vec<u8>)]) -> HpfsFilesystem<Cursor<Vec<u8>>> {
        let mut fs = HpfsFilesystem::open(Cursor::new(img), 0).unwrap();
        let r = fs.fsck().unwrap().unwrap();
        assert!(r.errors.is_empty(), "{:?}", r.errors);
        let root = fs.root().unwrap();
        let list = fs.list_directory(&root).unwrap();
        for (name, data) in files {
            let e = list.iter().find(|e| &e.name == name).expect("listed");
            assert_eq!(&fs.read_file(e, usize::MAX).unwrap(), data, "{name}");
        }
        fs
    }

    fn grow(img: &mut Vec<u8>, to: u64) {
        img.resize(to as usize, 0);
        let mut cur = Cursor::new(std::mem::take(img));
        assert!(resize_hpfs_in_place(&mut cur, 0, to, &mut |_| {}).unwrap());
        *img = cur.into_inner();
    }

    #[test]
    fn a_grow_inside_the_last_band_frees_its_tail() {
        let (mut img, files) = with_files(5 << 20);
        let free = HpfsFilesystem::open(Cursor::new(img.clone()), 0)
            .unwrap()
            .free_space()
            .unwrap();
        grow(&mut img, 8 << 20);
        let mut fs = check(img, &files);
        assert_eq!(fs.free_space().unwrap(), free + (3 << 20));
    }

    #[test]
    fn a_grow_adds_bands_and_the_new_space_takes_a_file() {
        let (mut img, files) = with_files(12 << 20);
        grow(&mut img, 40 << 20);
        let mut fs = check(img, &files);
        assert!(fs.free_space().unwrap() > 30 << 20);
        let root = fs.root().unwrap();
        let big = vec![0x6Bu8; 24 << 20];
        fs.create_file(
            &root,
            "big.bin",
            &mut Cursor::new(big.clone()),
            big.len() as u64,
            &CreateFileOptions::default(),
        )
        .unwrap();
        fs.sync_metadata().unwrap();
        let mut all = files.clone();
        all.push(("big.bin".into(), big));
        check(fs.into_inner().into_inner(), &all);
    }

    #[test]
    fn a_grow_past_1024_bands_moves_the_bitmap_list() {
        // Only the metadata matters; the file is sparse.
        let mut f = tempfile::tempfile().unwrap();
        let old = 8180u64 << 20;
        let len = crate::hpfs::write_blank_hpfs_into(&mut f, 0, old, "BIG").unwrap();
        let new = 8300u64 << 20;
        f.set_len(new).unwrap();
        let mut logged = String::new();
        resize_hpfs_in_place(&mut f, 0, new, &mut |m| logged.push_str(m)).unwrap();
        assert!(
            len == old && logged.contains("bitmap list moved"),
            "{logged}"
        );
        let mut fs = HpfsFilesystem::open(f, 0).unwrap();
        let r = fs.fsck().unwrap().unwrap();
        assert!(r.errors.is_empty(), "{:?}", r.errors);
        assert!(fs.free_space().unwrap() > 8200 << 20);
    }

    #[test]
    fn a_shrink_is_refused_and_another_filesystem_left_alone() {
        let (img, _) = with_files(12 << 20);
        let mut cur = Cursor::new(img);
        assert!(resize_hpfs_in_place(&mut cur, 0, 8 << 20, &mut |_| {}).is_err());
        let mut cur = Cursor::new(vec![0u8; 1 << 20]);
        assert!(!resize_hpfs_in_place(&mut cur, 0, 2 << 20, &mut |_| {}).unwrap());
    }
}
