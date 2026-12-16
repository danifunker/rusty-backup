//! Editing a Lisa volume (versions 0x0f and 0x11; 0x0e has no sample to check against and stays
//! read-only). Each operation writes what Lisa OS itself writes, in an order that leaves at worst
//! something the Scavenger rebuilds: data and leader pages first, then the s-list and bitmap, the
//! MDDF, and the catalog last. A B-tree change rebuilds the tree into newly allocated nodes before
//! the old ones are freed.

use std::io::{Read, Seek, SeekFrom, Write};

use disk_core::entry::FileEntry;
use disk_core::filesystem::{
    CreateDirectoryOptions, CreateFileOptions, EditableFilesystem, Filesystem, FilesystemError,
};

use super::vol::{self, m, CatFile, Label, SEntry, KEY_LEN, NODE_BYTES};
use super::{be16, LisaContainer, LisaFilesystem, LISA_EPOCH_TO_UNIX, SECTOR_SIZE, VOL_FILE_BASE};

/// hentry fields.
const H_NAME: usize = 0x00;
const H_UID: usize = 0x22;
const H_VERSION: usize = 0x2A;
const H_FTYPE: usize = 0x2C;
const H_DTC: usize = 0x2E;
const H_DTM: usize = 0x36;
const H_SAFETY: usize = 0x47;
const H_PASSWORD: usize = 0x62;
const H_PARENT: usize = 0x6C;
const H_OVERHEAD: usize = 0x6E;
const SMALLMAP: usize = 128;
const MAP_EXTENTS: usize = 10;
const FTYPE_USERFILE: u8 = 14;
const CUR_FILE_VERSION: u16 = 21;
const FLAT_ENTRY: usize = 54;
const CE_FILE: u8 = 3;
const CE_REMOVED: u8 = 7;
const REC_FILE: u8 = 3;
const REC_DIR: u8 = 1;
const REC_THREAD: u8 = 8;
const FID_TREE: i16 = 4;
/// Leaves are packed to this many bytes, leaving Lisa room to insert without splitting.
const NODE_FILL: usize = 1600;
const RETIRED_VERSION: u16 = 32766;

fn put16(b: &mut [u8], o: usize, v: u16) {
    b[o..o + 2].copy_from_slice(&v.to_be_bytes());
}

fn put32(b: &mut [u8], o: usize, v: u32) {
    b[o..o + 4].copy_from_slice(&v.to_be_bytes());
}

fn put_str(b: &mut [u8], o: usize, max: usize, s: &str) {
    b[o..o + 1 + max].fill(0);
    let n = s.len().min(max);
    b[o] = n as u8;
    b[o + 1..o + 1 + n].copy_from_slice(&s.as_bytes()[..n]);
}

fn lisa_now() -> u32 {
    (disk_core::times::now() + LISA_EPOCH_TO_UNIX) as u32
}

/// A Lisa name: 1 to 32 printable bytes, no `-` or `+`, and not one the Scavenger deletes.
fn check_name(name: &str) -> Result<(), FilesystemError> {
    let bad = name.is_empty()
        || name.len() > 32
        || !name
            .bytes()
            .all(|c| (0x20..0x7F).contains(&c) && c != b'-' && c != b'+')
        || name
            .bytes()
            .map(vol::upshift)
            .take(11)
            .eq(b"SYSTEM.TEMP".iter().copied());
    if bad {
        return Err(FilesystemError::InvalidData(format!(
            "'{name}': Lisa names are 1 to 32 printable characters, without '-' or '+'"
        )));
    }
    Ok(())
}

fn node_used(nk: usize, recs: &[Vec<u8>]) -> usize {
    recs.iter().map(Vec::len).sum::<usize>() + 12 + (nk + 2) * 2
}

/// A 2 KB node holding `recs`.
fn build_node(recs: &[Vec<u8>], leaf: bool, prior: i32, next: i32) -> Vec<u8> {
    let mut n = vec![0u8; NODE_BYTES];
    let mut o = 0usize;
    for (i, r) in recs.iter().enumerate() {
        put16(&mut n, 2034 - 2 * i, o as u16);
        n[o..o + r.len()].copy_from_slice(r);
        o += r.len();
    }
    put16(&mut n, 2034 - 2 * recs.len(), o as u16);
    put16(&mut n, 2036, recs.len() as u16);
    put32(&mut n, 2038, prior as u32);
    put32(&mut n, 2042, next as u32);
    n[2046] = if leaf { 0 } else { 1 };
    n[2047] = 0xFF;
    n
}

/// Split records into groups that each fit one node.
fn pack(recs: &[Vec<u8>]) -> Vec<Vec<Vec<u8>>> {
    let mut groups: Vec<Vec<Vec<u8>>> = vec![Vec::new()];
    for r in recs {
        let cur = groups.last_mut().expect("one group");
        if !cur.is_empty() && node_used(cur.len() + 1, cur) + r.len() > NODE_FILL {
            groups.push(vec![r.clone()]);
        } else {
            cur.push(r.clone());
        }
    }
    groups
}

impl LisaFilesystem {
    fn editable_vol(&self) -> Result<(), FilesystemError> {
        if !self.writable {
            return Err(FilesystemError::Unsupported("opened read-only".into()));
        }
        let v = self.vol.as_ref().ok_or_else(|| {
            FilesystemError::Unsupported(
                "this Lisa volume's structures don't add up; only its tags can be read".into(),
            )
        })?;
        match v.version() {
            0x0f | 0x11 => {}
            _ => {
                return Err(FilesystemError::Unsupported(
                    "Lisa OS 1.0 (0x0e) volumes stay read-only".into(),
                ))
            }
        }
        Ok(())
    }

    /// Write a page's data and label (the 20-byte labels' checksum covers both).
    fn write_page(
        &mut self,
        p: i32,
        data: &[u8; SECTOR_SIZE],
        label: &Label,
    ) -> Result<(), FilesystemError> {
        let b = self.page_block(p).ok_or_else(|| {
            FilesystemError::InvalidData(format!("page {p} is outside the volume"))
        })?;
        let fmt = self.vol.as_ref().expect("structural mode").fmt;
        let ts = self.geo.tag_size;
        let mut tag = vec![0u8; ts];
        fmt.encode(label, data, &mut tag);
        let (data_at, tag_at) = match self.geo.container {
            LisaContainer::Dc42 => (
                self.geo.data_offset(b),
                Some(self.geo.data_base + (self.geo.numblocks * SECTOR_SIZE + b * ts) as u64),
            ),
            LisaContainer::ProfileTagFirst => (
                self.geo.data_offset(b),
                Some(b as u64 * self.geo.data_stride),
            ),
            LisaContainer::ProfileDataFirst => (
                self.geo.data_offset(b),
                Some(self.geo.data_offset(b) + SECTOR_SIZE as u64),
            ),
            LisaContainer::Parts => (self.geo.data_offset(b), None),
        };
        self.reader
            .seek(SeekFrom::Start(data_at))
            .map_err(FilesystemError::Io)?;
        self.reader.write_all(data).map_err(FilesystemError::Io)?;
        if let Some(t) = tag_at {
            self.reader
                .seek(SeekFrom::Start(t))
                .map_err(FilesystemError::Io)?;
            self.reader.write_all(&tag).map_err(FilesystemError::Io)?;
        }
        self.tags[b * ts..(b + 1) * ts].copy_from_slice(&tag);
        if self.geo.container == LisaContainer::Dc42 {
            self.dirty_dc42 = true;
        }
        Ok(())
    }

    /// Rewrite a page's data under its existing label.
    fn rewrite_data(&mut self, p: i32, data: &[u8; SECTOR_SIZE]) -> Result<(), FilesystemError> {
        let (_, l) = self.read_page(p)?;
        self.write_page(p, data, &l)
    }

    fn mddf_snapshot(&self) -> Option<Vec<u8>> {
        self.vol.as_ref().map(|v| v.mddf.clone())
    }

    /// Put back the MDDF an edit started from when it failed, so its counts don't drift.
    fn restore_mddf(&mut self, snap: Option<Vec<u8>>, failed: bool) {
        if let (true, Some(m), Some(v)) = (failed, snap, self.vol.as_mut()) {
            v.mddf = m;
        }
    }

    fn flush_mddf(&mut self) -> Result<(), FilesystemError> {
        let mut d = [0u8; SECTOR_SIZE];
        d.copy_from_slice(&self.vol.as_ref().expect("structural mode").mddf[..SECTOR_SIZE]);
        self.rewrite_data(0, &d)
    }

    fn mddf_add(&mut self, o: usize, by: i32, wide: bool) {
        let v = self.vol.as_mut().expect("structural mode");
        if wide {
            let x = v.i32(o);
            v.set32(o, x + by);
        } else {
            let x = v.i16(o);
            v.set16(o, x + by as i16);
        }
    }

    fn bitmap(&mut self) -> Result<Vec<u8>, FilesystemError> {
        let (addr, pages, bytes) = {
            let v = self.vol.as_ref().expect("structural mode");
            (
                v.i32(m::BITMAP_ADDR),
                v.i16(m::BITMAP_PAGES) as i32,
                v.i16(m::BITMAP_BYTES) as u16 as usize,
            )
        };
        let mut out = Vec::with_capacity(pages as usize * SECTOR_SIZE);
        for i in 0..pages {
            out.extend_from_slice(&self.read_page(addr + i)?.0);
        }
        out.truncate(bytes);
        Ok(out)
    }

    fn store_bitmap(&mut self, bm: &[u8]) -> Result<(), FilesystemError> {
        let addr = self
            .vol
            .as_ref()
            .expect("structural mode")
            .i32(m::BITMAP_ADDR);
        for (i, chunk) in bm.chunks(SECTOR_SIZE).enumerate() {
            let (mut d, l) = self.read_page(addr + i as i32)?;
            if d[..chunk.len()] != *chunk {
                d[..chunk.len()].copy_from_slice(chunk);
                self.write_page(addr + i as i32, &d, &l)?;
            }
        }
        Ok(())
    }

    /// `n` free pages as at most ten runs, searching from `from` and wrapping (one run if possible).
    fn find_pages(
        &self,
        bm: &[u8],
        n: usize,
        from: i32,
        runs_max: usize,
    ) -> Result<Vec<(i32, i32)>, FilesystemError> {
        let last = self
            .vol
            .as_ref()
            .expect("structural mode")
            .i32(m::LASTFSPAGE);
        let free = |p: i32| {
            bm.get(p as usize / 8)
                .is_some_and(|b| b & (1 << (p % 8)) == 0)
        };
        let order: Vec<i32> = (from..=last).chain(0..from).collect();
        // One run if one exists, else the first runs in search order.
        let mut runs: Vec<(i32, i32)> = Vec::new();
        let mut cur: Option<(i32, i32)> = None;
        for &p in &order {
            let contiguous = cur.is_some_and(|(s, c)| s + c == p);
            if free(p) {
                match cur {
                    Some((s, c)) if contiguous => cur = Some((s, c + 1)),
                    _ => {
                        if let Some(r) = cur.take() {
                            runs.push(r);
                        }
                        cur = Some((p, 1));
                    }
                }
                if cur.map_or(0, |c| c.1) as usize >= n {
                    return Ok(vec![(cur.expect("set").0, n as i32)]);
                }
            } else if let Some(r) = cur.take() {
                runs.push(r);
            }
        }
        if let Some(r) = cur {
            runs.push(r);
        }
        let mut got = 0usize;
        let mut out = Vec::new();
        for (s, c) in runs {
            if got >= n || out.len() >= runs_max {
                break;
            }
            let take = (c as usize).min(n - got) as i32;
            out.push((s, take));
            got += take as usize;
        }
        if got < n {
            return Err(FilesystemError::DiskFull(if out.len() >= runs_max {
                "the free space is too fragmented for one Lisa file map".into()
            } else {
                "the Lisa volume is full".into()
            }));
        }
        Ok(out)
    }

    fn mark(
        &mut self,
        bm: &mut [u8],
        runs: &[(i32, i32)],
        used: bool,
    ) -> Result<(), FilesystemError> {
        if let Some(&(s, c)) = runs
            .iter()
            .find(|&&(s, c)| s < 0 || c < 0 || (s as usize + c as usize).div_ceil(8) > bm.len())
        {
            return Err(FilesystemError::InvalidData(format!(
                "file map extent {s}+{c} runs past the volume bitmap"
            )));
        }
        let mut count = 0;
        for &(s, c) in runs {
            for p in s..s + c {
                let (i, b) = (p as usize / 8, 1u8 << (p % 8));
                if used {
                    bm[i] |= b;
                } else {
                    bm[i] &= !b;
                }
                count += 1;
            }
        }
        self.mddf_add(m::FREECOUNT, if used { -count } else { count }, true);
        Ok(())
    }

    fn set_sentry(&mut self, s: u16, e: &SEntry) -> Result<(), FilesystemError> {
        let (addr, pack) = {
            let v = self.vol.as_ref().expect("structural mode");
            (v.i32(m::SLIST_ADDR), v.i16(m::SLIST_PACKING).max(1) as i32)
        };
        let p = addr + s as i32 / pack;
        let (mut d, l) = self.read_page(p)?;
        let o = (s as i32 % pack) as usize * 14;
        put32(&mut d, o, e.hint as u32);
        put32(&mut d, o + 4, e.fileaddr as u32);
        put32(&mut d, o + 8, e.size as u32);
        put16(&mut d, o + 12, e.version);
        self.write_page(p, &d, &l)
    }

    /// The first free s-file slot from `empty_file`.
    fn free_sfile(&mut self) -> Result<(u16, SEntry), FilesystemError> {
        let (from, max, root) = {
            let v = self.vol.as_ref().expect("structural mode");
            (
                v.i16(m::EMPTY_FILE).max(5) as u16,
                v.i16(m::MAXFILES) as u16,
                v.i16(m::ROOTSNUM) as u16,
            )
        };
        for s in from..=max {
            if s == root {
                continue;
            }
            let e = self.sentry(s)?;
            if e.hint == 0 {
                return Ok((s, e));
            }
        }
        Err(FilesystemError::DiskFull(
            "the s-list has no free entries".into(),
        ))
    }

    /// The `hentry.version` new files get: 21 on 0x11, else what the volume's files carry.
    fn file_format_version(&mut self) -> Result<u16, FilesystemError> {
        let v = self.vol.as_ref().expect("structural mode");
        if !v.flat() {
            return Ok(CUR_FILE_VERSION);
        }
        let first = v.files.first().map(|f| f.sfile);
        match first {
            Some(s) => {
                let e = self.sentry(s)?;
                Ok(match be16(&self.read_page(e.hint)?.0, H_VERSION) {
                    0 => CUR_FILE_VERSION,
                    x => x,
                })
            }
            None => Ok(CUR_FILE_VERSION),
        }
    }

    fn name_taken(&self, parent: u16, name: &str, except: Option<u16>) -> bool {
        let v = self.vol.as_ref().expect("structural mode");
        v.files
            .iter()
            .any(|f| f.parent == parent && vol::same_name(&f.name, name) && Some(f.sfile) != except)
            || v.dirs
                .iter()
                .any(|d| d.parent == parent && vol::same_name(&d.name, name) && d.id != parent)
    }

    /// Write the DiskCopy header's data and tag checksums again after edits.
    fn fix_dc42(&mut self) -> Result<(), FilesystemError> {
        if !self.dirty_dc42 {
            return Ok(());
        }
        // The word sum runs over even-sized chunks as over the whole, so stream it.
        let mut left = self.geo.numblocks * SECTOR_SIZE;
        let mut chunk = vec![0u8; 64 * 1024];
        let mut dsum = 0u32;
        self.reader
            .seek(SeekFrom::Start(self.geo.data_base))
            .map_err(FilesystemError::Io)?;
        while left > 0 {
            let take = left.min(chunk.len());
            self.reader
                .read_exact(&mut chunk[..take])
                .map_err(FilesystemError::Io)?;
            for w in chunk[..take].chunks_exact(2) {
                dsum = dsum.wrapping_add(u16::from_be_bytes([w[0], w[1]]) as u32);
                dsum = dsum.rotate_right(1);
            }
            left -= take;
        }
        let tsum = dsk_apple::dc42::dc42_checksum(self.tags.get(12..).unwrap_or(&[]));
        let mut h = [0u8; 8];
        h[..4].copy_from_slice(&dsum.to_be_bytes());
        h[4..].copy_from_slice(&tsum.to_be_bytes());
        self.reader
            .seek(SeekFrom::Start(72))
            .map_err(FilesystemError::Io)?;
        self.reader.write_all(&h).map_err(FilesystemError::Io)?;
        self.dirty_dc42 = false;
        Ok(())
    }

    // ---- flat catalog ----

    /// The flat catalog's entry index for `name`: `(found, insertion slot)`.
    fn flat_lookup(
        &mut self,
        name: &str,
    ) -> Result<(Option<usize>, Option<usize>), FilesystemError> {
        let (_, _, bytes) = self.flat_catalog()?;
        let entries = self
            .vol
            .as_ref()
            .expect("structural mode")
            .i16(m::ROOTMAXENTRIES)
            .max(0) as usize;
        let entries = entries.min(bytes.len() / FLAT_ENTRY);
        let h = vol::flat_hash(name, entries);
        let mut removed = None;
        for k in 0..entries {
            let i = (h + k) % entries;
            let e = &bytes[i * FLAT_ENTRY..(i + 1) * FLAT_ENTRY];
            let len = (e[0] as usize).min(32);
            let n = String::from_utf8_lossy(&e[1..1 + len]).into_owned();
            match e[34] {
                0 => return Ok((None, removed.or(Some(i)))),
                CE_REMOVED => {
                    removed.get_or_insert(i);
                }
                _ if vol::same_name(&n, name) => return Ok((Some(i), removed)),
                _ => {}
            }
        }
        Ok((None, removed))
    }

    /// Write one 54-byte flat entry (it may straddle two pages).
    fn flat_put(&mut self, slot: usize, entry: &[u8; FLAT_ENTRY]) -> Result<(), FilesystemError> {
        let (_, pages, _) = self.flat_catalog()?;
        let start = slot * FLAT_ENTRY;
        for (k, &b) in entry.iter().enumerate() {
            let at = start + k;
            let p = pages[at / SECTOR_SIZE];
            let (mut d, l) = self.read_page(p)?;
            if d[at % SECTOR_SIZE] != b {
                d[at % SECTOR_SIZE] = b;
                self.write_page(p, &d, &l)?;
            }
        }
        Ok(())
    }

    fn flat_entry(name: &str, sfile: u16) -> [u8; FLAT_ENTRY] {
        let mut e = [0u8; FLAT_ENTRY];
        put_str(&mut e, 0, 32, name);
        e[34] = CE_FILE;
        put16(&mut e, 36, sfile);
        e
    }

    fn flat_removed() -> [u8; FLAT_ENTRY] {
        let mut e = [0u8; FLAT_ENTRY];
        e[34] = CE_REMOVED;
        e
    }

    // ---- B-tree catalog ----

    /// Replace the whole tree with `recs`, written to new nodes before the old ones are freed.
    fn store_tree(&mut self, mut recs: Vec<Vec<u8>>) -> Result<(), FilesystemError> {
        recs.sort_by(|a, b| vol::key_cmp(a, b));
        let (_, old_nodes) = self.tree_records()?;
        let mut bm = self.bitmap()?;
        let freestart = self
            .vol
            .as_ref()
            .expect("structural mode")
            .i32(m::FREESTART);
        let mut level: Vec<(i32, Vec<u8>)> = Vec::new();
        let mut depth = 0i16;
        let mut items = recs;
        let mut leaf = true;
        let mut new_nodes: Vec<i32> = Vec::new();
        loop {
            let groups = pack(&items);
            let mut pages = Vec::new();
            for _ in &groups {
                let run = match self.find_pages(&bm, 4, freestart, 1) {
                    Ok(r) => r,
                    Err(e) => {
                        // Nothing is live yet: free the labels of the nodes already written.
                        for &p in &new_nodes {
                            for k in 0..4 {
                                let q = p + k;
                                let _ =
                                    self.write_page(q, &[0u8; SECTOR_SIZE], &vol::free_label(q));
                            }
                        }
                        return Err(e);
                    }
                };
                self.mark(&mut bm, &run, true)?;
                pages.push(run[0].0);
            }
            level.clear();
            for (i, g) in groups.iter().enumerate() {
                let prior = if leaf && i > 0 { pages[i - 1] } else { -1 };
                let next = if leaf && i + 1 < pages.len() {
                    pages[i + 1]
                } else {
                    -1
                };
                let node = build_node(g, leaf, prior, next);
                for k in 0..4 {
                    let mut d = [0u8; SECTOR_SIZE];
                    d.copy_from_slice(&node[k * SECTOR_SIZE..(k + 1) * SECTOR_SIZE]);
                    let p = pages[i] + k as i32;
                    let l = Label {
                        fileid: FID_TREE,
                        used: SECTOR_SIZE as u16,
                        abs: p,
                        rel: k as i32,
                        fwd: if k < 3 { p + 1 } else { -1 },
                        bkwd: if k > 0 { p - 1 } else { -1 },
                        ..Label::default()
                    };
                    self.write_page(p, &d, &l)?;
                }
                let first_key = g
                    .first()
                    .map(|r| {
                        if leaf {
                            r[..KEY_LEN].to_vec()
                        } else {
                            r[4..4 + KEY_LEN].to_vec()
                        }
                    })
                    .unwrap_or_else(|| vec![0u8; KEY_LEN]);
                level.push((pages[i], first_key));
                new_nodes.push(pages[i]);
            }
            depth += 1;
            if level.len() == 1 {
                break;
            }
            items = level
                .iter()
                .map(|(p, k)| {
                    let mut r = vec![0u8; 4 + KEY_LEN];
                    put32(&mut r, 0, *p as u32);
                    r[4..].copy_from_slice(k);
                    r
                })
                .collect();
            leaf = false;
        }
        let root = level[0].0;
        {
            let v = self.vol.as_mut().expect("structural mode");
            v.set32(m::ROOT_PAGE, root);
            v.set16(m::TREE_DEPTH, depth);
        }
        self.mddf_add(m::FS_OVERHEAD, 4 * new_nodes.len() as i32, false);
        // The new tree goes live with the MDDF; only then are the old nodes freed.
        self.store_bitmap(&bm)?;
        self.flush_mddf()?;
        let runs: Vec<(i32, i32)> = old_nodes.iter().map(|&p| (p, 4)).collect();
        self.mark(&mut bm, &runs, false)?;
        for &(p, _) in &runs {
            for k in 0..4 {
                self.write_page(p + k, &[0u8; SECTOR_SIZE], &vol::free_label(p + k))?;
            }
        }
        self.mddf_add(m::FS_OVERHEAD, -4 * old_nodes.len() as i32, false);
        self.store_bitmap(&bm)?;
        self.flush_mddf()
    }

    fn file_record(
        parent: u16,
        name: &str,
        sfile: u16,
        size: u32,
        pages: u32,
        now: u32,
    ) -> Vec<u8> {
        let mut r = vec![0u8; 64];
        r[..KEY_LEN].copy_from_slice(&vol::make_key(parent, name));
        r[36] = REC_FILE;
        put16(&mut r, 38, sfile);
        put32(&mut r, 40, now);
        put32(&mut r, 44, now);
        put32(&mut r, 48, size);
        put32(&mut r, 52, pages * SECTOR_SIZE as u32);
        put16(&mut r, 56, 1);
        r
    }

    /// Reload the catalog after a change so the listing follows it.
    fn reload(&mut self) -> Result<(), FilesystemError> {
        let mddf = self.vol.as_ref().expect("structural mode").mddf.clone();
        if let Some(mut v) = self.load_vol() {
            v.mddf = mddf;
            self.vol = Some(v);
            Ok(())
        } else {
            Err(FilesystemError::InvalidData(
                "the Lisa volume no longer parses after the edit".into(),
            ))
        }
    }

    fn located_file(&self, entry: &FileEntry) -> Result<CatFile, FilesystemError> {
        let s = entry
            .location
            .checked_sub(VOL_FILE_BASE)
            .ok_or_else(|| FilesystemError::NotFound(entry.path.clone()))? as u16;
        self.vol
            .as_ref()
            .expect("structural mode")
            .files
            .iter()
            .find(|f| f.sfile == s)
            .cloned()
            .ok_or_else(|| FilesystemError::NotFound(entry.path.clone()))
    }

    fn create_lisa_file(
        &mut self,
        parent: &FileEntry,
        name: &str,
        data: &mut dyn Read,
        len: u64,
    ) -> Result<FileEntry, FilesystemError> {
        self.editable_vol()?;
        if name.contains('/') {
            return Err(FilesystemError::InvalidData(
                "'/' marks a folder in Lisa names; create the file inside it".into(),
            ));
        }
        let (real, prefix) = self.vdir_of(parent)?;
        let full = format!("{prefix}{name}");
        check_name(&full)?;
        if self.name_taken(real, &full, None) {
            return Err(FilesystemError::AlreadyExists(full));
        }
        if len > i32::MAX as u64 {
            return Err(FilesystemError::Unsupported(
                "file is too large for the Lisa".into(),
            ));
        }
        let flat = self.vol.as_ref().expect("structural mode").flat();
        let flat_slot = if flat {
            match self.flat_lookup(&full)? {
                (Some(_), _) => return Err(FilesystemError::AlreadyExists(full)),
                (None, Some(slot)) => Some(slot),
                (None, None) => {
                    return Err(FilesystemError::DiskFull("the Lisa catalog is full".into()))
                }
            }
        } else {
            None
        };
        let (s, mut se) = self.free_sfile()?;
        let version = se.version;
        let fversion = self.file_format_version()?;
        let n = len.div_ceil(SECTOR_SIZE as u64) as usize;
        let (freestart, last) = {
            let v = self.vol.as_ref().expect("structural mode");
            (v.i32(m::FREESTART), v.i32(m::LASTFSPAGE))
        };
        let mut bm = self.bitmap()?;
        let leader = self.find_pages(&bm, 1, freestart, 1)?;
        self.mark(&mut bm, &leader, true)?;
        let runs = if n == 0 {
            Vec::new()
        } else {
            self.find_pages(&bm, n, (last / 10).max(freestart), MAP_EXTENTS)?
        };
        self.mark(&mut bm, &runs, true)?;
        let pages: Vec<i32> = runs.iter().flat_map(|&(st, c)| st..st + c).collect();

        let mut buf = [0u8; SECTOR_SIZE];
        for (i, &p) in pages.iter().enumerate() {
            let take = (len - i as u64 * SECTOR_SIZE as u64).min(SECTOR_SIZE as u64) as usize;
            buf.fill(0);
            if let Err(e) = data.read_exact(&mut buf[..take]) {
                // The pages written so far are still free in the bitmap: don't leave live labels.
                for &q in &pages[..i] {
                    let _ = self.write_page(q, &[0u8; SECTOR_SIZE], &vol::free_label(q));
                }
                return Err(FilesystemError::Io(e));
            }
            let l = Label {
                version,
                fileid: s as i16,
                used: take as u16,
                abs: p,
                rel: i as i32,
                fwd: pages.get(i + 1).copied().unwrap_or(-1),
                bkwd: if i > 0 { pages[i - 1] } else { -1 },
                ..Label::default()
            };
            self.write_page(p, &buf, &l)?;
        }
        let now = lisa_now();
        let mut lead = [0u8; SECTOR_SIZE];
        put_str(&mut lead, H_NAME, 32, &full);
        put32(&mut lead, H_UID, now);
        put32(&mut lead, H_UID + 4, 0x0100_0000 | s as u32);
        put16(&mut lead, H_VERSION, fversion);
        lead[H_FTYPE] = FTYPE_USERFILE;
        put32(&mut lead, H_DTC, now);
        put32(&mut lead, H_DTM, now);
        put16(&mut lead, H_PARENT, real);
        put16(&mut lead, H_OVERHEAD, 1);
        put32(&mut lead, SMALLMAP, n as u32);
        put16(&mut lead, SMALLMAP + 4, (MAP_EXTENTS - 1) as u16);
        put16(&mut lead, SMALLMAP + 6, runs.len() as u16);
        for (i, &(st, c)) in runs.iter().enumerate() {
            put32(&mut lead, SMALLMAP + 8 + 6 * i, st as u32);
            put16(&mut lead, SMALLMAP + 12 + 6 * i, c as u16);
        }
        let lp = leader[0].0;
        self.write_page(
            lp,
            &lead,
            &Label {
                version,
                fileid: -(s as i16),
                abs: lp,
                fwd: -1,
                bkwd: -1,
                ..Label::default()
            },
        )?;
        se.hint = lp;
        se.fileaddr = pages.first().copied().unwrap_or(0);
        se.size = len as i32;
        self.set_sentry(s, &se)?;
        self.store_bitmap(&bm)?;
        {
            let v = self.vol.as_mut().expect("structural mode");
            let max = v.i16(m::MAXFILES) as u16;
            if s < max {
                v.set16(m::EMPTY_FILE, s as i16 + 1);
            }
        }
        self.mddf_add(m::FILECOUNT, 1, false);
        self.flush_mddf()?;
        let named = if let Some(slot) = flat_slot {
            self.flat_put(slot, &Self::flat_entry(&full, s))
        } else {
            self.tree_records().and_then(|(mut recs, _)| {
                recs.push(Self::file_record(real, &full, s, len as u32, n as u32, now));
                self.store_tree(recs)
            })
        };
        if let Err(e) = named {
            // No name for it (the catalog is full): take the file back out.
            let _ = self.free_file_body(s, &se);
            return Err(e);
        }
        self.fix_dc42()?;
        self.reload()?;
        let list = self.list_directory(parent)?;
        list.into_iter()
            .find(|e| e.location == VOL_FILE_BASE + s as u64)
            .ok_or(FilesystemError::NotFound(full))
    }

    fn delete_lisa_file(&mut self, f: &CatFile) -> Result<(), FilesystemError> {
        let se = self.sentry(f.sfile)?;
        let (lead, _) = self.read_page(se.hint)?;
        if lead[H_SAFETY] != 0 {
            return Err(FilesystemError::Unsupported(format!(
                "{} has its safety on",
                f.name
            )));
        }
        if lead[H_PASSWORD] != 0 {
            return Err(FilesystemError::Unsupported(format!(
                "{} has a password",
                f.name
            )));
        }
        // The name goes first: an unnamed file is one the Scavenger re-catalogs, not a dangling name.
        let flat = self.vol.as_ref().expect("structural mode").flat();
        if flat {
            if let (Some(slot), _) = self.flat_lookup(&f.name)? {
                self.flat_put(slot, &Self::flat_removed())?;
            }
        } else {
            let (recs, _) = self.tree_records()?;
            let key = vol::make_key(f.parent, &f.name);
            let keep: Vec<Vec<u8>> = recs
                .into_iter()
                .filter(|r| !(r[36] == REC_FILE && vol::key_cmp(r, &key).is_eq()))
                .collect();
            self.store_tree(keep)?;
        }
        self.free_file_body(f.sfile, &se)
    }

    /// Free a file's pages and leader and retire its s-list entry (its name is already gone).
    fn free_file_body(&mut self, sfile: u16, se: &SEntry) -> Result<(), FilesystemError> {
        let mut freed = self.file_pages(se)?;
        let mut lp = se.hint;
        let mut guard = 0;
        while lp >= 0 && guard < 64 {
            let (_, l) = self.read_page(lp)?;
            freed.push(lp);
            lp = l.fwd;
            guard += 1;
        }
        let mut bm = self.bitmap()?;
        let runs: Vec<(i32, i32)> = freed.iter().map(|&p| (p, 1)).collect();
        self.mark(&mut bm, &runs, false)?;
        for &p in &freed {
            let (d, _) = self.read_page(p)?;
            self.write_page(p, &d, &vol::free_label(p))?;
        }
        let version = se.version.saturating_add(1);
        let retired = version >= RETIRED_VERSION;
        self.set_sentry(
            sfile,
            &SEntry {
                hint: if retired { -1 } else { 0 },
                fileaddr: 0,
                size: 0,
                version,
            },
        )?;
        self.store_bitmap(&bm)?;
        {
            let v = self.vol.as_mut().expect("structural mode");
            if (sfile as i16) < v.i16(m::EMPTY_FILE) && !retired {
                v.set16(m::EMPTY_FILE, sfile as i16);
            }
        }
        self.mddf_add(m::FILECOUNT, -1, false);
        self.flush_mddf()
    }
}

impl EditableFilesystem for LisaFilesystem {
    fn as_filesystem(&self) -> &dyn Filesystem {
        self
    }

    fn as_filesystem_mut(&mut self) -> &mut dyn Filesystem {
        self
    }

    fn create_file(
        &mut self,
        parent: &FileEntry,
        name: &str,
        data: &mut dyn Read,
        data_len: u64,
        _options: &CreateFileOptions,
    ) -> Result<FileEntry, FilesystemError> {
        self.editable_vol()?;
        let snap = self.mddf_snapshot();
        let r = self.create_lisa_file(parent, name, data, data_len);
        self.restore_mddf(snap, r.is_err());
        r
    }

    fn create_directory(
        &mut self,
        parent: &FileEntry,
        name: &str,
        _options: &CreateDirectoryOptions,
    ) -> Result<FileEntry, FilesystemError> {
        self.editable_vol()?;
        let snap = self.mddf_snapshot();
        let r = (|| {
            self.editable_vol()?;
            let (real, prefix) = self.vdir_of(parent)?;
            if self.vol.as_ref().expect("structural mode").flat() {
                return Err(FilesystemError::Unsupported(
                    "this Lisa volume has a flat catalog, with no folders".into(),
                ));
            }
            if !prefix.is_empty() {
                return Err(FilesystemError::Unsupported(
                    "a folder made by a '/' in file names can't hold a real folder".into(),
                ));
            }
            check_name(name)?;
            if name.contains('/') || self.name_taken(real, name, None) {
                return Err(FilesystemError::AlreadyExists(name.into()));
            }
            let id = self.vol.as_ref().expect("structural mode").i16(m::NODE_ID) as u16 + 1;
            let now = lisa_now();
            let mut dir = vec![0u8; 48];
            dir[..KEY_LEN].copy_from_slice(&vol::make_key(real, name));
            dir[36] = REC_DIR;
            put16(&mut dir, 38, id);
            put32(&mut dir, 40, now);
            let mut thread = vec![0u8; 78];
            thread[..KEY_LEN].copy_from_slice(&vol::make_key(id, ""));
            thread[36] = REC_THREAD;
            put16(&mut thread, 38, real);
            put_str(&mut thread, 40, 32, name);
            self.vol
                .as_mut()
                .expect("structural mode")
                .set16(m::NODE_ID, id as i16);
            let (mut recs, _) = self.tree_records()?;
            recs.push(dir);
            recs.push(thread);
            self.store_tree(recs)?;
            self.fix_dc42()?;
            self.reload()?;
            let list = self.list_directory(parent)?;
            list.into_iter()
                .find(|e| e.is_directory() && e.name == name)
                .ok_or_else(|| FilesystemError::NotFound(name.into()))
        })();
        self.restore_mddf(snap, r.is_err());
        r
    }

    fn delete_entry(
        &mut self,
        _parent: &FileEntry,
        entry: &FileEntry,
    ) -> Result<(), FilesystemError> {
        self.editable_vol()?;
        let snap = self.mddf_snapshot();
        let r = (|| {
            self.editable_vol()?;
            if !entry.is_directory() {
                let f = self.located_file(entry)?;
                self.delete_lisa_file(&f)?;
                self.fix_dc42()?;
                return self.reload();
            }
            let (real, prefix) = self.vdir_of(entry)?;
            let v = self.vol.as_ref().expect("structural mode");
            let busy = v
                .files
                .iter()
                .any(|f| f.parent == real && f.name.starts_with(prefix.as_str()))
                || (prefix.is_empty() && v.dirs.iter().any(|d| d.parent == real && d.id != real));
            if busy {
                return Err(FilesystemError::InvalidData(format!(
                    "{} is not empty",
                    entry.path
                )));
            }
            if !prefix.is_empty() {
                return Ok(());
            }
            if real == 0 {
                return Err(FilesystemError::Unsupported("the root folder stays".into()));
            }
            let (recs, _) = self.tree_records()?;
            let keep: Vec<Vec<u8>> = recs
                .into_iter()
                .filter(|r| {
                    !((r[36] == REC_DIR && be16(r, 38) == real)
                        || (r[36] == REC_THREAD && be16(r, 1) == real))
                })
                .collect();
            self.store_tree(keep)?;
            self.fix_dc42()?;
            self.reload()
        })();
        self.restore_mddf(snap, r.is_err());
        r
    }

    fn rename(
        &mut self,
        parent: &FileEntry,
        entry: &FileEntry,
        new_name: &str,
    ) -> Result<(), FilesystemError> {
        self.editable_vol()?;
        let snap = self.mddf_snapshot();
        let r = (|| {
            self.editable_vol()?;
            if new_name.contains('/') {
                return Err(FilesystemError::InvalidData(
                    "'/' marks a folder in Lisa names".into(),
                ));
            }
            let (real, prefix) = self.vdir_of(parent)?;
            if entry.is_directory() {
                let (id, p) = self.vdir_of(entry)?;
                if !p.is_empty() {
                    return Err(FilesystemError::Unsupported(
                        "renaming a '/' name-prefix folder isn't supported".into(),
                    ));
                }
                check_name(new_name)?;
                if self.name_taken(real, new_name, None) {
                    return Err(FilesystemError::AlreadyExists(new_name.into()));
                }
                let (recs, _) = self.tree_records()?;
                let recs = recs
                    .into_iter()
                    .map(|mut r| {
                        if r[36] == REC_DIR && be16(&r, 38) == id {
                            r[..KEY_LEN].copy_from_slice(&vol::make_key(real, new_name));
                        } else if r[36] == REC_THREAD && be16(&r, 1) == id {
                            put_str(&mut r, 40, 32, new_name);
                        }
                        r
                    })
                    .collect();
                self.store_tree(recs)?;
                self.fix_dc42()?;
                return self.reload();
            }
            let f = self.located_file(entry)?;
            let full = format!("{prefix}{new_name}");
            check_name(&full)?;
            if self.name_taken(real, &full, Some(f.sfile)) && !vol::same_name(&full, &f.name) {
                return Err(FilesystemError::AlreadyExists(full));
            }
            let se = self.sentry(f.sfile)?;
            let (mut lead, _) = self.read_page(se.hint)?;
            put_str(&mut lead, H_NAME, 32, &full);
            if self.vol.as_ref().expect("structural mode").flat() {
                let old = self.flat_lookup(&f.name)?.0;
                let slot = match self.flat_lookup(&full)? {
                    (Some(i), _) if Some(i) == old => i,
                    (Some(_), _) => return Err(FilesystemError::AlreadyExists(full)),
                    (None, Some(i)) => i,
                    (None, None) => {
                        return Err(FilesystemError::DiskFull("the Lisa catalog is full".into()))
                    }
                };
                self.flat_put(slot, &Self::flat_entry(&full, f.sfile))?;
                if let Some(o) = old.filter(|&o| o != slot) {
                    self.flat_put(o, &Self::flat_removed())?;
                }
            } else {
                let (recs, _) = self.tree_records()?;
                let key = vol::make_key(f.parent, &f.name);
                let recs = recs
                    .into_iter()
                    .map(|mut r| {
                        if r[36] == REC_FILE && vol::key_cmp(&r, &key).is_eq() {
                            r[..KEY_LEN].copy_from_slice(&vol::make_key(real, &full));
                        }
                        r
                    })
                    .collect();
                self.store_tree(recs)?;
            }
            self.rewrite_data(se.hint, &lead)?;
            self.fix_dc42()?;
            self.reload()
        })();
        self.restore_mddf(snap, r.is_err());
        r
    }

    /// Every change is written as it is made, the DiskCopy checksums with it.
    fn sync_metadata(&mut self) -> Result<(), FilesystemError> {
        self.fix_dc42()?;
        self.reader.flush().map_err(FilesystemError::Io)
    }

    fn free_space(&mut self) -> Result<u64, FilesystemError> {
        let v = self
            .vol
            .as_ref()
            .ok_or_else(|| FilesystemError::Unsupported("no structural view".into()))?;
        Ok(v.i32(m::FREECOUNT).max(0) as u64 * SECTOR_SIZE as u64)
    }
}
