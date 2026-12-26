//! Grow or shrink an OS-9 RBF volume in place.
//!
//! The size is `DD.TOT` and the allocation bitmap's length `DD.MAP` in LSN 0; the bitmap
//! follows at LSN 1 and gets a bit per new cluster. When the new bits need more bitmap
//! sectors than the volume has, whatever sits in those sectors moves first: file data
//! segments are copied to free clusters (a segment split in two if it straddles the range),
//! and a file descriptor that moves has every directory entry naming it rewritten (its
//! parent's, its own `.`, its children's `..`, and `DD.DIR` for the root). The cluster size
//! never changes, so a volume grows to at most 524,280 clusters (`DD.MAP` is 16 bits) and
//! 16,777,215 sectors (`DD.TOT` is 24).

use std::collections::HashMap;
use std::io::{Read, Seek, SeekFrom, Write};

use super::*;

/// The most sectors `DD.TOT` holds.
const MAX_TOTAL: u64 = 0xFF_FFFF;
/// The most clusters a 16-bit `DD.MAP` covers.
const MAX_CLUSTERS: u64 = 0xFFFF * 8;

/// An RBF volume's identification sector and sector size, without checking the image length,
/// which a container grown ahead of its volume no longer matches.
pub fn probe_os9_volume<R: Read + Seek>(r: &mut R, offset: u64) -> Option<(Os9Ident, u64)> {
    r.seek(SeekFrom::Start(offset)).ok()?;
    let mut lsn0 = [0u8; 256];
    r.read_exact(&mut lsn0).ok()?;
    let id = Os9Ident::parse(&lsn0)?;
    let clusters = id.total_sectors.div_ceil(id.sectors_per_cluster);
    if id.total_sectors == 0 || id.bitmap_bytes == 0 || id.bitmap_bytes * 8 < clusters {
        return None;
    }
    if id.root_dir_lsn == 0 || id.root_dir_lsn >= id.total_sectors {
        return None;
    }
    for sector in [256u64, 512] {
        let mut fd = vec![0u8; sector as usize];
        if r.seek(SeekFrom::Start(offset + id.root_dir_lsn * sector))
            .is_err()
            || r.read_exact(&mut fd).is_err()
        {
            continue;
        }
        let fd = FileDescriptor::parse(&fd);
        let fits = fd
            .segments
            .first()
            .is_some_and(|&(l, c)| l + c <= id.total_sectors);
        if fd.is_dir() && fits && fd.size > 0 && fd.size % DIR_ENTRY_LEN as u64 == 0 {
            return Some((id, sector));
        }
    }
    None
}

/// The largest volume, in bytes, this cluster size reaches.
pub fn os9_grow_limit<R: Read + Seek>(r: &mut R, offset: u64) -> Option<u64> {
    let (id, sector) = probe_os9_volume(r, offset)?;
    Some(MAX_TOTAL.min(MAX_CLUSTERS * id.sectors_per_cluster) * sector)
}

/// Grow or shrink the RBF volume at `offset` to `new_size_bytes` (rounded down to whole
/// sectors). Not an RBF volume: `Ok(false)`, nothing written.
pub fn resize_os9_in_place<F: Read + Write + Seek>(
    file: &mut F,
    offset: u64,
    new_size_bytes: u64,
    log: &mut dyn FnMut(&str),
) -> Result<bool, FilesystemError> {
    let Some((ident, sector)) = probe_os9_volume(file, offset) else {
        return Ok(false);
    };
    let spc = ident.sectors_per_cluster;
    let old_total = ident.total_sectors;
    let new_total = new_size_bytes / sector;
    if new_total == old_total {
        return Ok(true);
    }
    let limit = MAX_TOTAL.min(MAX_CLUSTERS * spc);
    if new_total > limit {
        return Err(FilesystemError::InvalidData(format!(
            "an OS-9 volume with {spc}-sector clusters holds at most {} bytes",
            limit * sector
        )));
    }
    let mut fs = Os9Filesystem {
        reader: file,
        partition_offset: offset,
        sector,
        ident,
        bitmap: Vec::new(),
    };
    fs.reload_bitmap()?;
    let old_clusters = old_total.div_ceil(spc);
    let new_clusters = new_total.div_ceil(spc);
    let old_span = fs.ident.bitmap_bytes.div_ceil(sector);
    let new_map = new_clusters.div_ceil(8);
    let new_span = new_map.div_ceil(sector).max(1);
    if new_clusters < old_clusters {
        // The partial last cluster and the phantom bits past it are marked used: skip them.
        let end = old_clusters - u64::from(old_total % spc != 0);
        let in_use = (new_clusters..end).find(|&c| fs.bit_is_set(c));
        if let Some(c) = in_use {
            return Err(FilesystemError::InvalidData(format!(
                "cannot shrink: cluster {c} (LSN {}) is in use",
                c * spc
            )));
        }
    }
    if 1 + new_span > new_total {
        return Err(FilesystemError::InvalidData(
            "the new bitmap would not fit the volume".into(),
        ));
    }
    fs.grow_bitmap_vec(new_map, old_clusters, new_clusters);
    // Allocate into the new space while moving things out of the bitmap's way.
    fs.ident.total_sectors = new_total.max(old_total);
    // The bitmap's sectors are LSN 1..=span, in clusters 0..=span / spc.
    let (first, last) = (old_span / spc + 1, new_span / spc);
    if first <= last {
        evacuate(&mut fs, first, last, log)?;
    }
    // Every cluster the bitmap's sectors cover is the system's.
    for c in 0..=(new_span / spc) {
        fs.set_bit(c, true);
    }
    let freed = (1 + new_span)..(1 + old_span);
    fs.ident.total_sectors = new_total;
    fs.ident.bitmap_bytes = new_map;
    let mut raw = vec![0u8; (new_span * sector) as usize];
    raw[..fs.bitmap.len()].copy_from_slice(&fs.bitmap);
    fs.write_sectors(1, &raw)?;
    if !freed.is_empty() {
        log(&format!(
            "OS-9: {} bitmap sector(s) past LSN {} left allocated",
            freed.end - freed.start,
            freed.start - 1
        ));
    }
    let mut lsn0 = fs.read_sectors(0, 1)?;
    lsn0[0..3].copy_from_slice(&put_u24_be(new_total));
    lsn0[4..6].copy_from_slice(&(new_map as u16).to_be_bytes());
    fs.write_sectors(0, &lsn0)?;
    fs.reader.flush()?;
    log(&format!(
        "OS-9: {old_total} -> {new_total} sectors, bitmap {old_span} -> {new_span} sector(s)"
    ));
    Ok(true)
}

impl<R: Read + Write + Seek> Os9Filesystem<R> {
    /// Resize the in-memory bitmap to `new_map` bytes: new clusters free, phantom bits set.
    fn grow_bitmap_vec(&mut self, new_map: u64, old_clusters: u64, new_clusters: u64) {
        self.bitmap.resize(new_map as usize, 0);
        for c in old_clusters..new_clusters {
            self.set_bit(c, false);
        }
        for c in new_clusters..new_map * 8 {
            self.set_bit(c, true);
        }
    }
}

/// One FD found by the walk: where it is and its segments.
struct Found {
    fd_lsn: u64,
    segments: Vec<(u64, u64)>,
    is_dir: bool,
}

fn walk<R: Read + Write + Seek>(fs: &mut Os9Filesystem<R>) -> Result<Vec<Found>, FilesystemError> {
    let mut out = Vec::new();
    let mut stack = vec![fs.ident.root_dir_lsn];
    let mut seen = std::collections::HashSet::new();
    while let Some(lsn) = stack.pop() {
        if !seen.insert(lsn) {
            continue;
        }
        let fd = fs.read_fd(lsn)?;
        if fd.is_dir() {
            for (_, child) in fs.read_dir_entries(&fd)? {
                stack.push(child);
            }
        }
        out.push(Found {
            fd_lsn: lsn,
            segments: fd.segments.clone(),
            is_dir: fd.is_dir(),
        });
    }
    Ok(out)
}

/// Move everything in clusters `first..=last` out of the way; they end up allocated.
fn evacuate<R: Read + Write + Seek>(
    fs: &mut Os9Filesystem<R>,
    first: u64,
    last: u64,
    log: &mut dyn FnMut(&str),
) -> Result<(), FilesystemError> {
    let spc = fs.ident.sectors_per_cluster;
    let (lo, hi) = (first * spc, (last + 1) * spc);
    let inside = |lsn: u64| lsn >= lo && lsn < hi;
    let used: Vec<u64> = (first..=last).filter(|&c| fs.bit_is_set(c)).collect();
    // Reserve the range so nothing moves into it.
    for c in first..=last {
        fs.set_bit(c, true);
    }
    if used.is_empty() {
        return Ok(());
    }
    let found = walk(fs)?;
    let mut moved_data = 0u64;
    for f in &found {
        if !f.segments.iter().any(|&(l, c)| l < hi && l + c > lo) {
            continue;
        }
        let mut segs: Vec<(u64, u64)> = Vec::new();
        for &(l, c) in &f.segments {
            let mut pieces = Vec::new();
            let (a, b) = (l, l + c);
            if a < lo {
                pieces.push((a, b.min(lo), false));
            }
            if b > lo && a < hi {
                pieces.push((a.max(lo), b.min(hi), true));
            }
            if b > hi {
                pieces.push((a.max(hi), b, false));
            }
            for (pa, pb, mv) in pieces {
                if !mv {
                    merge_segments(&mut segs, vec![(pa, pb - pa)]);
                    continue;
                }
                let dest = fs.allocate_segments(pb - pa)?;
                let mut src = pa;
                for &(dl, dc) in &dest {
                    let n = dc.min(pb - src);
                    let data = fs.read_sectors(src, n)?;
                    fs.write_sectors(dl, &data)?;
                    merge_segments(&mut segs, vec![(dl, n)]);
                    src += n;
                }
                moved_data += pb - pa;
            }
        }
        if segs.len() > MAX_SEGMENTS {
            return Err(FilesystemError::DiskFull(format!(
                "the file at FD {} would need more than {MAX_SEGMENTS} segments to move",
                f.fd_lsn
            )));
        }
        let mut fd = fs.read_sectors(f.fd_lsn, 1)?;
        fd[SEG_LIST_OFFSET..256].fill(0);
        for (k, &(l, c)) in segs.iter().enumerate() {
            let o = SEG_LIST_OFFSET + k * SEG_ENTRY_LEN;
            fd[o..o + 3].copy_from_slice(&put_u24_be(l));
            fd[o + 3..o + 5].copy_from_slice(&(c as u16).to_be_bytes());
        }
        fs.write_sectors(f.fd_lsn, &fd)?;
        fs.flush_bitmap_grown()?;
    }
    // Descriptors in the range move to a free cluster each, and every reference follows.
    let mut map: HashMap<u64, u64> = HashMap::new();
    for f in walk(fs)?.iter().filter(|f| inside(f.fd_lsn)) {
        let dest = fs.allocate_segments(1)?[0].0;
        let data = fs.read_sectors(f.fd_lsn, 1)?;
        fs.write_sectors(dest, &data)?;
        map.insert(f.fd_lsn, dest);
    }
    if !map.is_empty() {
        for f in walk(fs)?.iter().filter(|f| f.is_dir) {
            let lsn = map.get(&f.fd_lsn).copied().unwrap_or(f.fd_lsn);
            let fd = fs.read_fd(lsn)?;
            let data = fs.read_fd_data(&fd)?;
            for slot in 0..data.len() / DIR_ENTRY_LEN {
                let e = &data[slot * DIR_ENTRY_LEN..(slot + 1) * DIR_ENTRY_LEN];
                if e[0] == 0 {
                    continue;
                }
                let to = u24_be(&e[NAME_LEN..NAME_LEN + 3]);
                if let Some(&n) = map.get(&to) {
                    let mut entry = [0u8; DIR_ENTRY_LEN];
                    entry.copy_from_slice(e);
                    entry[NAME_LEN..NAME_LEN + 3].copy_from_slice(&put_u24_be(n));
                    fs.write_dir_slot(&fd, slot, &entry)?;
                }
            }
        }
        if let Some(&root) = map.get(&fs.ident.root_dir_lsn) {
            let mut lsn0 = fs.read_sectors(0, 1)?;
            lsn0[8..11].copy_from_slice(&put_u24_be(root));
            fs.write_sectors(0, &lsn0)?;
            fs.ident.root_dir_lsn = root;
        }
        fs.flush_bitmap_grown()?;
    }
    log(&format!(
        "OS-9: moved {moved_data} data sector(s) and {} descriptor(s) out of the bitmap's way",
        map.len()
    ));
    Ok(())
}

impl<R: Read + Write + Seek> Os9Filesystem<R> {
    /// Write the in-memory bitmap's first `DD.MAP` bytes, as the volume still reads them.
    fn flush_bitmap_grown(&mut self) -> Result<(), FilesystemError> {
        let span = self.ident.bitmap_bytes.div_ceil(self.sector);
        let mut raw = self.read_sectors(1, span)?;
        let n = (self.ident.bitmap_bytes as usize).min(self.bitmap.len());
        raw[..n].copy_from_slice(&self.bitmap[..n]);
        self.write_sectors(1, &raw)
    }
}

#[cfg(test)]
mod tests {
    use super::*;
    use disk_core::filesystem::{CreateFileOptions, EditableFilesystem, Filesystem};
    use std::io::Cursor;

    fn volume_with_files() -> (Vec<u8>, Vec<(String, Vec<u8>)>) {
        let img = create_blank_os9("GROW").unwrap();
        let mut fs = Os9Filesystem::open(Cursor::new(img), 0).unwrap();
        let root = fs.root().unwrap();
        let mut files = Vec::new();
        for i in 0..6 {
            let data: Vec<u8> = (0..(700 + i * 900)).map(|b| (b * 7 + i) as u8).collect();
            let name = format!("FILE{i}");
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
        let sub = fs
            .create_directory(&root, "SUB", &Default::default())
            .unwrap();
        let data = vec![0x5A; 3000];
        fs.create_file(
            &sub,
            "INNER",
            &mut Cursor::new(data.clone()),
            3000,
            &CreateFileOptions::default(),
        )
        .unwrap();
        files.push(("SUB/INNER".into(), data));
        (fs.into_inner().into_inner(), files)
    }

    fn check(img: Vec<u8>, files: &[(String, Vec<u8>)]) -> Os9Filesystem<Cursor<Vec<u8>>> {
        let mut fs = Os9Filesystem::open(Cursor::new(img), 0).expect("opens at its new size");
        let r = fs.fsck().unwrap().unwrap();
        assert!(r.errors.is_empty(), "{:?}", r.errors);
        for (path, data) in files {
            let mut dir = fs.root().unwrap();
            let parts: Vec<&str> = path.split('/').collect();
            for p in &parts[..parts.len() - 1] {
                dir = fs
                    .list_directory(&dir)
                    .unwrap()
                    .into_iter()
                    .find(|e| e.name == *p)
                    .unwrap();
            }
            let e = fs
                .list_directory(&dir)
                .unwrap()
                .into_iter()
                .find(|e| e.name == parts[parts.len() - 1])
                .unwrap_or_else(|| panic!("{path} is listed"));
            assert_eq!(&fs.read_file(&e, usize::MAX).unwrap(), data, "{path}");
        }
        fs
    }

    #[test]
    fn a_grow_past_the_bitmap_sector_moves_the_root_and_the_files_after_it() {
        let (mut img, files) = volume_with_files();
        let new_size = 8192 * 256;
        img.resize(new_size, 0);
        let mut cur = Cursor::new(img);
        assert!(resize_os9_in_place(&mut cur, 0, new_size as u64, &mut |_| {}).unwrap());
        let img = cur.into_inner();
        assert_eq!(u24_be(&img[0..3]), 8192);
        assert_eq!(u16::from_be_bytes([img[4], img[5]]), 1024);
        assert!(
            u24_be(&img[8..11]) > 4,
            "the root FD left the bitmap's sectors"
        );
        let mut fs = check(img, &files);
        let free = fs.free_space().unwrap();
        assert!(free > 7000 * 256, "the new space is free: {free}");
        let root = fs.root().unwrap();
        let big = vec![0xC3u8; 1_500_000];
        fs.create_file(
            &root,
            "BIG",
            &mut Cursor::new(big.clone()),
            big.len() as u64,
            &CreateFileOptions::default(),
        )
        .unwrap();
        let img = fs.into_inner().into_inner();
        let mut all = files.clone();
        all.push(("BIG".into(), big));
        check(img, &all);
    }

    #[test]
    fn a_grow_inside_the_bitmap_sector_moves_nothing_and_a_shrink_back_works() {
        let (mut img, files) = volume_with_files();
        let root_before = u24_be(&img[8..11]);
        img.resize(1500 * 256, 0);
        let mut cur = Cursor::new(img);
        resize_os9_in_place(&mut cur, 0, 1500 * 256, &mut |_| {}).unwrap();
        let mut img = cur.into_inner();
        assert_eq!(u24_be(&img[8..11]), root_before);
        img = check(img, &files).into_inner().into_inner();
        let mut cur = Cursor::new(img);
        resize_os9_in_place(&mut cur, 0, 700 * 256, &mut |_| {}).unwrap();
        let mut img = cur.into_inner();
        img.truncate(700 * 256);
        check(img, &files);
    }

    #[test]
    fn a_shrink_into_files_is_refused_and_past_the_limit_too() {
        let (img, _) = volume_with_files();
        let mut cur = Cursor::new(img.clone());
        assert!(resize_os9_in_place(&mut cur, 0, 40 * 256, &mut |_| {}).is_err());
        assert!(cur.into_inner() == img);
        let mut cur = Cursor::new(img);
        let e = resize_os9_in_place(&mut cur, 0, 600_000 * 256, &mut |_| {}).unwrap_err();
        assert!(e.to_string().contains("at most"), "{e}");
    }

    #[test]
    fn something_else_is_left_alone() {
        let mut cur = Cursor::new(vec![0u8; 65536]);
        assert!(!resize_os9_in_place(&mut cur, 0, 131072, &mut |_| {}).unwrap());
    }
}
