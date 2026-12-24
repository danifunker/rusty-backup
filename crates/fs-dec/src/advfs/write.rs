//! Editing an AdvFS domain offline: mcell, tag and storage allocation, extent records, directory
//! entries and quota usage. The rules and the safety gate are in the module docs of `advfs.rs`.

use super::*;
use disk_core::filesystem::{CreateDirectoryOptions, CreateFileOptions, EditableFilesystem};

const BSR_ATTR: u8 = 2;
const BSR_MCELL_FREE_LIST: u8 = 7;
const BSR_DEF_DEL_MCELL_LIST: u8 = 14;
const BSR_BF_INHERIT_ATTR: u8 = 16;
const BMTR_FS_DIR_INDEX_FILE: u8 = 249;
const ATTR_LEN: usize = 88;
const XTNTS_LEN: usize = 76;
const STAT_LEN: usize = 88;
const INHERIT_LEN: usize = 60;
const XTRA_LEN: usize = 260;
const SHADOW_LEN: usize = 256;
const XTRA_DESCS: usize = 32;
const SHADOW_DESCS: usize = 31;
const SBM_WORDS: usize = 2046;
const SBM_BITS: u64 = (SBM_WORDS * 32) as u64;
const TD_IN_USE: u16 = 0x8000;
const TD_DEAD: u16 = 0x7FFF;
const DIR_TRAILER: usize = PAGE - 12;
const DIR_MIN_FREE: usize = 20;
const MAX_NAME: usize = 255;
/// Frag groups: 128 1 KB slots in 16 pages, list ends and the bad-group mark.
const FRAG_GRP_SLOTS: u32 = 128;
const FRAG_GRP_PAGES: u32 = 16;
const FRAG_EOG: u32 = 0xFFFF_FFFF;
const FRAG_BAD_GROUP: u32 = 1;
/// `fragGrps[8]` in `bsBfSetAttrT`.
const FRAG_GRPS_OFF: usize = 152;
/// `BSR_VD_ATTR.state` of a cleanly dismounted volume.
const VD_DISMOUNTED: u32 = 2;
/// Log page header and record header sizes, and the safe-format trailer.
const LOG_HDR: usize = 32;
const LOG_REC_HDR: usize = 48;
const LOG_TRAILER: usize = PAGE - 72;

/// What editing needs that reading doesn't, gathered and checked once.
pub(crate) struct EditState {
    stg_cluster: u64,
    vd_clusters: u64,
    sbm: ExtentMap,
    /// BMT page holding the mcell free-list record (cell 0).
    list_page: u32,
}

/// One extent descriptor: file page and disk block (or a terminator).
type Desc = (u32, u32);

/// A run of `pages` 8 KB pages at disk block `blk`, mapped from file page `at`.
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
struct Run {
    at: u32,
    blk: u32,
    pages: u32,
}

fn put16(b: &mut [u8], o: usize, v: u16) {
    b[o..o + 2].copy_from_slice(&v.to_le_bytes());
}

fn put32(b: &mut [u8], o: usize, v: u32) {
    b[o..o + 4].copy_from_slice(&v.to_le_bytes());
}

fn raw_id(id: McellId) -> u32 {
    id.page << 5 | id.cell
}

/// Seconds and nanoseconds now.
fn now() -> (u32, u32) {
    let d = std::time::SystemTime::now()
        .duration_since(std::time::UNIX_EPOCH)
        .unwrap_or_default();
    (d.as_secs() as u32, d.subsec_micros() * 1000)
}

/// A file's runs from its extent map (holes skipped).
fn runs_of(map: &ExtentMap) -> Vec<Run> {
    map.windows(2)
        .filter(|w| w[0].1 != XTNT_TERM && w[0].1 != PERM_HOLE)
        .map(|w| Run {
            at: w[0].0,
            blk: w[0].1,
            pages: w[1].0 - w[0].0,
        })
        .collect()
}

/// Descriptor pairs for runs laid end to end, closed by a terminator.
fn descriptors(runs: &[Run]) -> Vec<(u32, u32)> {
    let mut d: Vec<(u32, u32)> = Vec::new();
    for r in runs {
        if let Some(last) = d.last_mut() {
            if last.0 == r.at && last.1 == XTNT_TERM {
                *last = (r.at, r.blk);
                d.push((r.at + r.pages, XTNT_TERM));
                continue;
            }
        }
        d.push((r.at, r.blk));
        d.push((r.at + r.pages, XTNT_TERM));
    }
    d
}

fn check_name(name: &str) -> Result<(), FilesystemError> {
    if name.is_empty()
        || name.len() > MAX_NAME
        || name == "."
        || name == ".."
        || name.bytes().any(|c| c == b'/' || c == 0)
    {
        return Err(FilesystemError::InvalidData(format!(
            "'{name}': names are 1 to 255 bytes, without '/' or NUL"
        )));
    }
    Ok(())
}

/// A 292-byte mcell with these records and a closing NIL.
fn build_cell(
    next: Option<McellId>,
    link: u16,
    tag: (u32, u32),
    set: (u32, u32),
    recs: &[(u8, &[u8])],
) -> Vec<u8> {
    let mut c = vec![0u8; MCELL];
    if let Some(n) = next {
        put32(&mut c, 0, raw_id(n));
        put16(&mut c, 4, 1);
    }
    put16(&mut c, 6, link);
    put32(&mut c, 8, tag.0);
    put32(&mut c, 12, tag.1);
    put32(&mut c, 16, set.0);
    put32(&mut c, 20, set.1);
    let mut o = MCELL_RECORDS;
    for (ty, data) in recs {
        let n = 4 + data.len();
        put16(&mut c, o, n as u16);
        c[o + 2] = *ty;
        c[o + 4..o + n].copy_from_slice(data);
        o += (n + 3) & !3;
    }
    put16(&mut c, o, 4);
    c
}

/// Where a record sits in an mcell: offset of its data, and its length.
fn find_rec(cell: &[u8], ty: u8) -> Option<(usize, usize)> {
    let mut o = MCELL_RECORDS;
    while o + 4 <= MCELL {
        let h = u32le(cell, o);
        let n = (h & 0xFFFF) as usize;
        let t = (h >> 16) as u8;
        if t == 0 || n < 4 || o + n > MCELL {
            return None;
        }
        if t == ty {
            return Some((o + 4, n - 4));
        }
        o += (n + 3) & !3;
    }
    None
}

/// One directory entry: tag, name and full tag, padded to a multiple of 4.
fn dir_entry(tag: (u32, u32), name: &str, size: usize) -> Vec<u8> {
    let n = name.len();
    let mut e = vec![0u8; size];
    put32(&mut e, 0, tag.0);
    put16(&mut e, 4, size as u16);
    put16(&mut e, 6, n as u16);
    e[8..8 + n].copy_from_slice(name.as_bytes());
    let t = 8 + n + (4 - n % 4);
    put32(&mut e, t, tag.0);
    put32(&mut e, t + 4, tag.1);
    e
}

fn entry_len(name: &str) -> usize {
    8 + name.len() + (4 - name.len() % 4) + 8
}

/// A fresh directory page: free 512-byte entries and the trailer.
fn empty_dir_page() -> Vec<u8> {
    let mut p = vec![0u8; PAGE];
    for b in (0..PAGE).step_by(DIR_BLOCK) {
        put16(&mut p, b + 4, DIR_BLOCK as u16);
    }
    put32(&mut p, DIR_TRAILER, (PAGE - DIR_BLOCK) as u32);
    put32(&mut p, DIR_TRAILER + 8, 1);
    p
}

impl<R: Read + Write + Seek + Send> AdvfsFilesystem<R> {
    fn write_page(&mut self, blk: u64, data: &[u8]) -> Result<(), FilesystemError> {
        if blk < FIRST_PAGE_BLK {
            return Err(FilesystemError::InvalidData(format!(
                "refusing to write block {blk}"
            )));
        }
        self.reader
            .seek(SeekFrom::Start(self.offset + blk * BLK))
            .map_err(FilesystemError::Io)?;
        self.reader.write_all(data).map_err(FilesystemError::Io)?;
        self.cache.insert(blk, data.to_vec());
        Ok(())
    }

    /// The editing state, after checking the domain is safe to change offline.
    fn edit_state(&mut self) -> Result<&EditState, FilesystemError> {
        if self.edit.is_none() {
            let st = self.prepare_edit()?;
            self.edit = Some(st);
        }
        Ok(self.edit.as_ref().expect("set above"))
    }

    fn prepare_edit(&mut self) -> Result<EditState, FilesystemError> {
        let reserved = if self.version >= 4 {
            Table::Rbmt
        } else {
            Table::Bmt
        };
        let attr_cell = if self.version >= 4 { 6 } else { 4 };
        let attrs = self.chain_records(
            reserved,
            0,
            McellId {
                page: 0,
                cell: attr_cell,
            },
        )?;
        let vd = attrs
            .iter()
            .find(|(t, d)| *t == BSR_VD_ATTR && d.len() >= 24)
            .map(|(_, d)| d.clone())
            .ok_or_else(|| FilesystemError::InvalidData("no volume attributes".into()))?;
        if u32le(&vd, 8) != VD_DISMOUNTED {
            return Err(FilesystemError::Unsupported(
                "the AdvFS domain was not cleanly dismounted; mount and unmount it on Tru64 first"
                    .into(),
            ));
        }
        let stg_cluster = u32le(&vd, 20) as u64;
        if stg_cluster == 0 || BLKS_PER_PAGE % stg_cluster != 0 {
            return Err(FilesystemError::Unsupported(format!(
                "storage cluster of {stg_cluster} blocks"
            )));
        }
        let vd_blocks = u32le(&vd, 16) as u64 / BLKS_PER_PAGE * BLKS_PER_PAGE;
        self.check_log(reserved)?;
        let sbm = self.reserved_map(reserved, McellId { page: 0, cell: 1 })?;
        let list_page = if self.version >= 4 { 0 } else { 1 };
        let cell = self.mcell(
            Table::Bmt,
            McellId {
                page: list_page,
                cell: 0,
            },
        )?;
        if find_rec(&cell, BSR_MCELL_FREE_LIST).is_none() {
            return Err(FilesystemError::InvalidData(
                "no mcell free-list record".into(),
            ));
        }
        if let Some((o, n)) = find_rec(&cell, BSR_DEF_DEL_MCELL_LIST) {
            if n >= 4 && u32le(&cell, o) != 0 {
                return Err(FilesystemError::Unsupported(
                    "the domain has deletions pending; mount and unmount it on Tru64 first".into(),
                ));
            }
        }
        Ok(EditState {
            stg_cluster,
            vd_clusters: vd_blocks / stg_cluster,
            sbm,
            list_page,
        })
    }

    /// The log's last record must be the dismount checkpoint: its crash-redo start is itself and it
    /// redoes nothing, so recovery has nothing to replay over an offline change.
    fn check_log(&mut self, reserved: Table) -> Result<(), FilesystemError> {
        let map = self.reserved_map(reserved, McellId { page: 0, cell: 3 })?;
        let pages = map.last().map_or(0, |e| e.0);
        let mut best: Option<(u32, u32)> = None;
        for p in 0..pages {
            let Some(b) = map_page(&map, p as u64) else {
                continue;
            };
            let pg = self.page_at(b)?;
            let lsn = u32le(&pg, 0);
            if u32le(&pg, 4) != 3 || lsn == 0 {
                continue;
            }
            if best.map_or(true, |(_, l)| lsn != l && lsn.wrapping_sub(l) < 0x8000_0000) {
                best = Some((p, lsn));
            }
        }
        let refuse = || {
            FilesystemError::Unsupported(
                "the AdvFS log has work to replay; mount and unmount the domain on Tru64 first"
                    .into(),
            )
        };
        let (p, _) = best.ok_or_else(refuse)?;
        let mut pg = self.page_at(map_page(&map, p as u64).ok_or_else(refuse)?)?;
        if u16le(&pg, 16) != 0 {
            // A page in safe format keeps each block's first word in the trailer.
            for i in 1..BLKS_PER_PAGE as usize {
                let saved = pg[LOG_TRAILER + 4 * (i - 1)..LOG_TRAILER + 4 * i].to_vec();
                pg[i * DIR_BLOCK..i * DIR_BLOCK + 4].copy_from_slice(&saved);
            }
        }
        let cur = i16::from_le_bytes([pg[20], pg[21]]);
        if cur < 0 {
            return Err(refuse());
        }
        let o = LOG_HDR + cur as usize * 4;
        if o + LOG_REC_HDR + 44 > PAGE {
            return Err(refuse());
        }
        let lsn = u32le(&pg, o + 40);
        let d = o + LOG_REC_HDR;
        let redo_page = u16le(&pg, d + 20) as u32;
        let redo_off = u16le(&pg, d + 22) as i16;
        let redo_lsn = u32le(&pg, d + 24);
        let quiet = u32le(&pg, d) == 1 && u32le(&pg, d + 36) == 0 && u32le(&pg, d + 40) == 0;
        if !quiet || redo_page != p || redo_off != cur || redo_lsn != lsn {
            return Err(refuse());
        }
        Ok(())
    }

    fn fileset(&self, set: usize) -> Result<Fileset, FilesystemError> {
        let fs = self
            .sets
            .get(set)
            .ok_or_else(|| FilesystemError::NotFound(format!("fileset {set}")))?
            .clone();
        if fs.clone_id != 0 || fs.num_clones != 0 {
            return Err(FilesystemError::Unsupported(format!(
                "fileset {} has clones; editing it is not supported",
                fs.name
            )));
        }
        Ok(fs)
    }

    fn bmt_blk(&self, page: u32) -> Result<u64, FilesystemError> {
        map_page(&self.bmt, page as u64)
            .ok_or_else(|| FilesystemError::InvalidData(format!("BMT page {page} not mapped")))
    }

    fn put_mcell(&mut self, id: McellId, cell: &[u8]) -> Result<(), FilesystemError> {
        let blk = self.bmt_blk(id.page)?;
        let mut pg = self.page_at(blk)?;
        let o = 16 + id.cell as usize * MCELL;
        pg[o..o + MCELL].copy_from_slice(cell);
        self.write_page(blk, &pg)
    }

    fn list_head(&mut self) -> Result<(u32, u32), FilesystemError> {
        let lp = self.edit_state()?.list_page;
        let c = self.mcell(Table::Bmt, McellId { page: lp, cell: 0 })?;
        let (o, _) = find_rec(&c, BSR_MCELL_FREE_LIST).expect("checked when editing began");
        Ok((lp, u32le(&c, o)))
    }

    fn set_list_head(&mut self, head: u32) -> Result<(), FilesystemError> {
        let lp = self.edit_state()?.list_page;
        let id = McellId { page: lp, cell: 0 };
        let mut c = self.mcell(Table::Bmt, id)?;
        let (o, _) = find_rec(&c, BSR_MCELL_FREE_LIST).expect("checked when editing began");
        put32(&mut c, o, head);
        self.put_mcell(id, &c)
    }

    fn list_end(&self) -> u32 {
        if self.version >= 4 {
            u32::MAX
        } else {
            0
        }
    }

    /// Take the first free mcell of the BMT's page free list.
    fn alloc_mcell(&mut self) -> Result<McellId, FilesystemError> {
        let (_, head) = self.list_head()?;
        if head == self.list_end() {
            return Err(FilesystemError::DiskFull(
                "the BMT has no free mcells and extending it is not supported".into(),
            ));
        }
        let blk = self.bmt_blk(head)?;
        let mut pg = self.page_at(blk)?;
        let count = u32le(&pg, 8);
        let id = McellId::from_raw(u32le(&pg, 0));
        if count == 0 || id.page != head || id.cell as usize >= MCELLS_PER_PAGE {
            return Err(FilesystemError::InvalidData(format!(
                "BMT page {head}: free list is corrupt"
            )));
        }
        let o = 16 + id.cell as usize * MCELL;
        if pg[o + 8..o + 24].iter().any(|&b| b != 0) {
            return Err(FilesystemError::InvalidData(format!(
                "BMT page {head}: a listed free mcell is in use"
            )));
        }
        let v = u32le(&pg, o);
        put32(&mut pg, 0, v);
        put32(&mut pg, 8, count - 1);
        pg[o..o + MCELL].fill(0);
        put16(&mut pg, o + MCELL_RECORDS, 4);
        let next_page = u32le(&pg, 4);
        if count == 1 {
            put32(&mut pg, 4, self.list_end());
        }
        self.write_page(blk, &pg)?;
        if count == 1 {
            self.set_list_head(next_page)?;
        }
        Ok(id)
    }

    fn free_mcell(&mut self, id: McellId) -> Result<(), FilesystemError> {
        let blk = self.bmt_blk(id.page)?;
        let mut pg = self.page_at(blk)?;
        let o = 16 + id.cell as usize * MCELL;
        let count = u32le(&pg, 8) + 1;
        pg[o..o + MCELL].fill(0);
        let v = u32le(&pg, 0);
        put32(&mut pg, o, v);
        put16(&mut pg, o + MCELL_RECORDS, 4);
        put32(&mut pg, 0, raw_id(id));
        put32(&mut pg, 8, count);
        if count == 1 {
            let (_, head) = self.list_head()?;
            put32(&mut pg, 4, head);
            self.write_page(blk, &pg)?;
            return self.set_list_head(id.page);
        }
        self.write_page(blk, &pg)
    }

    /// Set or clear `n` clusters from `first`, keeping each SBM page's XOR word.
    fn sbm_mark(&mut self, first: u64, n: u64, used: bool) -> Result<(), FilesystemError> {
        let sbm = self.edit_state()?.sbm.clone();
        // Check the whole run first, so a bad bit stops the change before any page is written.
        let mut c = first;
        while c < first + n {
            let pno = c / SBM_BITS;
            let blk = map_page(&sbm, pno).ok_or_else(|| {
                FilesystemError::InvalidData(format!("SBM page {pno} not mapped"))
            })?;
            let pg = self.page_at(blk)?;
            while c < first + n && c / SBM_BITS == pno {
                let bit = c % SBM_BITS;
                let v = u32le(&pg, 8 + (bit / 32) as usize * 4);
                if (v & 1 << (bit % 32) != 0) == used {
                    return Err(FilesystemError::InvalidData(format!(
                        "storage cluster {c} is already {}",
                        if used { "allocated" } else { "free" }
                    )));
                }
                c += 1;
            }
        }
        let mut c = first;
        while c < first + n {
            let pno = c / SBM_BITS;
            let blk = map_page(&sbm, pno).ok_or_else(|| {
                FilesystemError::InvalidData(format!("SBM page {pno} not mapped"))
            })?;
            let mut pg = self.page_at(blk)?;
            while c < first + n && c / SBM_BITS == pno {
                let bit = c % SBM_BITS;
                let w = 8 + (bit / 32) as usize * 4;
                let mask = 1u32 << (bit % 32);
                let v = u32le(&pg, w);
                if (v & mask != 0) == used {
                    return Err(FilesystemError::InvalidData(format!(
                        "storage cluster {c} is already {}",
                        if used { "allocated" } else { "free" }
                    )));
                }
                put32(&mut pg, w, v ^ mask);
                c += 1;
            }
            let x = (0..SBM_WORDS).fold(0u32, |a, i| a ^ u32le(&pg, 8 + 4 * i));
            put32(&mut pg, 4, x);
            self.write_page(blk, &pg)?;
        }
        Ok(())
    }

    /// Free whole pages, in runs from the first page-aligned gap that fits (one run if possible).
    fn alloc_pages(&mut self, pages: u32, contiguous: bool) -> Result<Vec<Run>, FilesystemError> {
        if pages == 0 {
            return Ok(Vec::new());
        }
        let (cpp, total) = {
            let st = self.edit_state()?;
            (BLKS_PER_PAGE / st.stg_cluster, st.vd_clusters)
        };
        let sbm = self.edit_state()?.sbm.clone();
        let mut found = self.scan_free(&sbm, cpp, total, pages, true)?;
        if found.is_empty() && !contiguous {
            found = self.scan_free(&sbm, cpp, total, pages, false)?;
        }
        if found.is_empty() {
            return Err(FilesystemError::DiskFull(if contiguous {
                "no free run of pages is long enough".into()
            } else {
                "the domain is full".into()
            }));
        }
        let stg = self.edit_state()?.stg_cluster;
        let mut at = 0u32;
        let mut out = Vec::new();
        for (cl, n) in found {
            self.sbm_mark(cl, n as u64 * cpp, true)?;
            out.push(Run {
                at,
                blk: (cl * stg) as u32,
                pages: n,
            });
            at += n;
        }
        Ok(out)
    }

    /// Page-aligned free runs as `(first cluster, pages)`; empty if they don't add up to `want`.
    fn scan_free(
        &mut self,
        sbm: &ExtentMap,
        cpp: u64,
        total: u64,
        want: u32,
        one_run: bool,
    ) -> Result<Vec<(u64, u32)>, FilesystemError> {
        let mut out = Vec::new();
        let mut got = 0u32;
        let mut run: Option<(u64, u32)> = None;
        let mut cur: Option<(u64, Vec<u8>)> = None;
        let mut c = 0u64;
        while c + cpp <= total {
            let mut free = true;
            for k in c..c + cpp {
                let pno = k / SBM_BITS;
                if cur.as_ref().map_or(true, |(p, _)| *p != pno) {
                    let blk = map_page(sbm, pno).ok_or_else(|| {
                        FilesystemError::InvalidData("SBM shorter than the volume".into())
                    })?;
                    cur = Some((pno, self.page_at(blk)?));
                }
                let pg = &cur.as_ref().expect("loaded").1;
                let bit = k % SBM_BITS;
                if u32le(pg, 8 + (bit / 32) as usize * 4) & 1 << (bit % 32) != 0 {
                    free = false;
                    break;
                }
            }
            if free {
                let r = run.get_or_insert((c, 0));
                r.1 += 1;
                if got + r.1 == want {
                    out.push(*r);
                    return Ok(out);
                }
            } else if let Some(r) = run.take() {
                if !one_run {
                    got += r.1;
                    out.push(r);
                }
            }
            c += cpp;
        }
        Ok(Vec::new())
    }

    fn free_runs(&mut self, runs: &[Run]) -> Result<(), FilesystemError> {
        let stg = self.edit_state()?.stg_cluster;
        for r in runs {
            self.sbm_mark(
                r.blk as u64 / stg,
                r.pages as u64 * BLKS_PER_PAGE / stg,
                false,
            )?;
        }
        Ok(())
    }

    /// A tag for a file whose primary mcell is `primary`: `(number, sequence with the in-use bit)`.
    fn alloc_tag(&mut self, set: usize, primary: McellId) -> Result<(u32, u32), FilesystemError> {
        let fsx = self.fileset(set)?;
        let td = fsx.tagdir.clone();
        let blk0 = map_page(&td, 0)
            .ok_or_else(|| FilesystemError::InvalidData("tag directory has no page 0".into()))?;
        let mut p0 = self.page_at(blk0)?;
        let mut head = u32le(&p0, 16);
        if head == 0 {
            let pg = u32le(&p0, 20);
            let blk = map_page(&td, pg as u64).ok_or_else(|| {
                FilesystemError::DiskFull(
                    "the tag directory is full and growing it is not supported".into(),
                )
            })?;
            let mut np = vec![0u8; PAGE];
            put32(&mut np, 0, pg);
            put32(&mut np, 4, head);
            for i in 0..TAG_ENTRIES {
                let o = 16 + i * 8;
                put16(&mut np, o, 1);
                put32(
                    &mut np,
                    o + 4,
                    if i + 1 < TAG_ENTRIES { i as u32 + 2 } else { 0 },
                );
            }
            put16(&mut np, 8, if pg == 0 { 2 } else { 1 });
            self.write_page(blk, &np)?;
            p0 = self.page_at(blk0)?;
            put32(&mut p0, 16, pg + 1);
            put32(&mut p0, 20, pg + 1);
            self.write_page(blk0, &p0)?;
            head = pg + 1;
        }
        let pg = head - 1;
        let blk = map_page(&td, pg as u64)
            .ok_or_else(|| FilesystemError::InvalidData(format!("tag page {pg} not mapped")))?;
        let mut tp = self.page_at(blk)?;
        let slot = u16le(&tp, 8) as usize;
        if slot == 0 || slot > TAG_ENTRIES {
            return Err(FilesystemError::InvalidData(format!(
                "tag page {pg}: bad free slot {slot}"
            )));
        }
        let o = 16 + (slot - 1) * 8;
        let seq = u16le(&tp, o);
        if seq & TD_IN_USE != 0 || seq >= TD_DEAD {
            return Err(FilesystemError::InvalidData(format!(
                "tag page {pg}: free list names a used slot"
            )));
        }
        let next = u32le(&tp, o + 4);
        put16(&mut tp, o, seq | TD_IN_USE);
        put16(&mut tp, o + 2, self.vd_index);
        put32(&mut tp, o + 4, raw_id(primary));
        put16(&mut tp, 8, next as u16);
        let v = u16le(&tp, 10) + 1;
        put16(&mut tp, 10, v);
        let page_next = u32le(&tp, 4);
        self.write_page(blk, &tp)?;
        if next == 0 {
            let mut p0 = self.page_at(blk0)?;
            put32(&mut p0, 16, page_next);
            self.write_page(blk0, &p0)?;
        }
        let num = pg * TAG_ENTRIES as u32 + (slot - 1) as u32;
        Ok((num, (seq | TD_IN_USE) as u32))
    }

    fn free_tag(&mut self, set: usize, num: u32) -> Result<(), FilesystemError> {
        let td = self.fileset(set)?.tagdir;
        let pg = num / TAG_ENTRIES as u32;
        let slot = (num % TAG_ENTRIES as u32) as usize;
        let blk = map_page(&td, pg as u64)
            .ok_or_else(|| FilesystemError::InvalidData(format!("tag page {pg} not mapped")))?;
        let mut tp = self.page_at(blk)?;
        let o = 16 + slot * 8;
        let seq = (u16le(&tp, o) & !TD_IN_USE) + 1;
        let v = u16le(&tp, 10).saturating_sub(1);
        put16(&mut tp, 10, v);
        if seq >= TD_DEAD {
            put16(&mut tp, o, TD_DEAD);
            put16(&mut tp, o + 2, 0);
            put32(&mut tp, o + 4, 0);
            let v = u16le(&tp, 12) + 1;
            put16(&mut tp, 12, v);
            return self.write_page(blk, &tp);
        }
        let was = u16le(&tp, 8);
        put16(&mut tp, o, seq);
        put16(&mut tp, o + 2, 0);
        put32(&mut tp, o + 4, was as u32);
        put16(&mut tp, 8, slot as u16 + 1);
        if was != 0 {
            return self.write_page(blk, &tp);
        }
        // The page was full, so it joins the front of the page list.
        let blk0 = map_page(&td, 0).expect("page 0 mapped");
        if blk0 == blk {
            let v = u32le(&tp, 16);
            put32(&mut tp, 4, v);
            put32(&mut tp, 16, pg + 1);
            return self.write_page(blk, &tp);
        }
        let p0 = self.page_at(blk0)?;
        put32(&mut tp, 4, u32le(&p0, 16));
        self.write_page(blk, &tp)?;
        let mut p0 = self.page_at(blk0)?;
        put32(&mut p0, 16, pg + 1);
        self.write_page(blk0, &p0)
    }

    /// Every mcell of a file: the "next" chain from the primary, then the extent chain.
    fn file_mcells(
        &mut self,
        primary: McellId,
    ) -> Result<(Vec<McellId>, Vec<McellId>), FilesystemError> {
        let mut next = Vec::new();
        let mut id = primary;
        let mut seen = BTreeSet::new();
        loop {
            if !seen.insert(raw_id(id)) {
                break;
            }
            next.push(id);
            let c = self.mcell(Table::Bmt, id)?;
            if u16le(&c, 4) == 0 {
                break;
            }
            id = McellId::from_raw(u32le(&c, 0));
        }
        let mut chain = Vec::new();
        let c = self.mcell(Table::Bmt, primary)?;
        if let Some((o, _)) = find_rec(&c, BSR_XTNTS) {
            if u32le(&c, o + 4) != 0 {
                let mut id = McellId::from_raw(u32le(&c, o + 8));
                loop {
                    if !seen.insert(raw_id(id)) {
                        break;
                    }
                    chain.push(id);
                    let x = self.mcell(Table::Bmt, id)?;
                    if u16le(&x, 4) == 0 {
                        break;
                    }
                    id = McellId::from_raw(u32le(&x, 0));
                }
            }
        }
        Ok((next, chain))
    }

    /// Write a file's extent records for `runs`, replacing any extent chain it had.
    fn set_extents(
        &mut self,
        primary: McellId,
        tag: (u32, u32),
        set_tag: (u32, u32),
        runs: &[Run],
    ) -> Result<(), FilesystemError> {
        let (_, old_chain) = self.file_mcells(primary)?;
        let desc = descriptors(runs);
        let v4 = self.version >= 4;
        let (first, rest): (Vec<Desc>, Vec<Desc>) = if !v4 {
            (Vec::new(), desc)
        } else if desc.len() <= 2 {
            (
                if desc.is_empty() {
                    vec![(0, XTNT_TERM)]
                } else {
                    desc
                },
                Vec::new(),
            )
        } else {
            (vec![desc[0], (desc[1].0, XTNT_TERM)], desc[1..].to_vec())
        };
        // V3 always has a shadow mcell (an empty map is one terminator); V4 only when needed.
        let rest = if !v4 && rest.is_empty() {
            vec![(0, XTNT_TERM)]
        } else {
            rest
        };
        let mut groups: Vec<Vec<(u32, u32)>> = Vec::new();
        let mut i = 0;
        let mut cap = if v4 { XTRA_DESCS } else { SHADOW_DESCS };
        while i + 1 < rest.len() || (i == 0 && !rest.is_empty()) {
            let end = (i + cap).min(rest.len());
            let mut g = rest[i..end].to_vec();
            if end < rest.len() {
                // A sub-map ends in a terminator at the page where the next one starts.
                let last = g.len() - 1;
                g[last].1 = XTNT_TERM;
            }
            groups.push(g);
            if end == rest.len() {
                break;
            }
            // The next group repeats this one's last boundary as its first page.
            i = end - 1;
            cap = XTRA_DESCS;
        }
        let mut ids: Vec<McellId> = Vec::with_capacity(groups.len());
        for _ in &groups {
            match self.alloc_mcell() {
                Ok(id) => ids.push(id),
                Err(e) => {
                    for id in ids {
                        let _ = self.free_mcell(id);
                    }
                    return Err(e);
                }
            }
        }
        for (k, g) in groups.iter().enumerate() {
            let next = ids.get(k + 1).copied();
            let mut d = vec![0u8; if !v4 && k == 0 { SHADOW_LEN } else { XTRA_LEN }];
            let at = if !v4 && k == 0 {
                put16(&mut d, 0, self.vd_index);
                put16(&mut d, 2, groups.len() as u16);
                put16(&mut d, 4, BLKS_PER_PAGE as u16);
                put16(&mut d, 6, g.len() as u16);
                8
            } else {
                put16(&mut d, 0, BLKS_PER_PAGE as u16);
                put16(&mut d, 2, g.len() as u16);
                4
            };
            for (j, &(pg, blk)) in g.iter().enumerate() {
                put32(&mut d, at + 8 * j, pg);
                put32(&mut d, at + 8 * j + 4, blk);
            }
            let ty = if !v4 && k == 0 {
                BSR_SHADOW_XTNTS
            } else {
                BSR_XTRA_XTNTS
            };
            let cell = build_cell(next, 0, tag, set_tag, &[(ty, &d)]);
            self.put_mcell(ids[k], &cell)?;
        }
        let mut c = self.mcell(Table::Bmt, primary)?;
        let (o, _) = find_rec(&c, BSR_XTNTS).ok_or_else(|| {
            FilesystemError::InvalidData("primary mcell has no extent record".into())
        })?;
        if let Some(head) = ids.first() {
            put32(&mut c, o + 4, self.vd_index as u32);
            put32(&mut c, o + 8, raw_id(*head));
        } else {
            put32(&mut c, o + 4, 0);
            put32(&mut c, o + 8, 0);
        }
        if v4 {
            put16(&mut c, o + 56, 1 + ids.len() as u16);
            put16(&mut c, o + 58, first.len() as u16);
            c[o + 60..o + 76].fill(0);
            for (j, &(pg, blk)) in first.iter().enumerate() {
                put32(&mut c, o + 60 + 8 * j, pg);
                put32(&mut c, o + 64 + 8 * j, blk);
            }
        } else {
            put16(&mut c, o + 56, 0xFFFF);
            put16(&mut c, o + 58, 0xFFFF);
            put32(&mut c, o + 60, XTNT_TERM);
            put32(&mut c, o + 64, XTNT_TERM);
            c[o + 68..o + 76].fill(0);
        }
        self.put_mcell(primary, &c)?;
        for id in old_chain {
            self.free_mcell(id)?;
        }
        Ok(())
    }

    /// The mcell holding a file's `ty` record, and the record's data offset in it.
    fn locate_rec(
        &mut self,
        primary: McellId,
        ty: u8,
    ) -> Result<Option<(McellId, usize)>, FilesystemError> {
        let (next, _) = self.file_mcells(primary)?;
        for id in next {
            let c = self.mcell(Table::Bmt, id)?;
            if let Some((o, _)) = find_rec(&c, ty) {
                return Ok(Some((id, o)));
            }
        }
        Ok(None)
    }

    fn edit_stat(
        &mut self,
        primary: McellId,
        f: impl FnOnce(&mut [u8]),
    ) -> Result<(), FilesystemError> {
        let (id, o) = self
            .locate_rec(primary, BMTR_FS_STAT)?
            .ok_or_else(|| FilesystemError::InvalidData("no stat record".into()))?;
        let mut c = self.mcell(Table::Bmt, id)?;
        f(&mut c[o..o + STAT_LEN]);
        self.put_mcell(id, &c)
    }

    fn touch(st: &mut [u8], mtime: bool) {
        let (s, ns) = now();
        if mtime {
            put32(st, 40, s);
            put32(st, 44, ns);
        }
        put32(st, 48, s);
        put32(st, 52, ns);
    }

    /// Charge (or refund) quota usage to `uid` and `gid`, where their records' pages exist.
    fn quota(
        &mut self,
        set: usize,
        uid: u32,
        gid: u32,
        blocks: i64,
        files: i64,
    ) -> Result<(), FilesystemError> {
        for (qtag, id) in [(4u32, uid), (5, gid)] {
            let Ok(ino) = self.inode(set, qtag) else {
                continue;
            };
            let (len, b_off, b_wide, f_off) = if self.version >= 4 {
                (64u64, 16, true, 32)
            } else {
                (32, 8, false, 20)
            };
            let at = id as u64 * len;
            if at + len > ino.size {
                continue;
            }
            let Some(blk) = map_page(&ino.map, at / PAGE64) else {
                continue;
            };
            let mut pg = self.page_at(blk)?;
            let o = (at % PAGE64) as usize;
            if b_wide {
                let v = (u32le(&pg, o + b_off) as u64 | (u32le(&pg, o + b_off + 4) as u64) << 32)
                    as i64;
                let n = (v + blocks).max(0) as u64;
                put32(&mut pg, o + b_off, n as u32);
                put32(&mut pg, o + b_off + 4, (n >> 32) as u32);
            } else {
                let v = (u32le(&pg, o + b_off) as i64 + blocks).max(0) as u32;
                put32(&mut pg, o + b_off, v);
            }
            let v = (u32le(&pg, o + f_off) as i64 + files).max(0) as u32;
            put32(&mut pg, o + f_off, v);
            self.write_page(blk, &pg)?;
        }
        Ok(())
    }

    /// A directory's pages and primary mcell, refusing indexed ones.
    fn dir_info(&mut self, set: usize, tag: u32) -> Result<(McellId, Inode), FilesystemError> {
        let id = self.lookup(set, tag)?;
        let ino = self.inode(set, tag)?;
        if ino.mode & S_IFMT != S_IFDIR {
            return Err(FilesystemError::NotADirectory(format!("tag {tag}")));
        }
        if self.locate_rec(id, BMTR_FS_DIR_INDEX_FILE)?.is_some() {
            return Err(FilesystemError::Unsupported(
                "indexed AdvFS directories can't be edited yet".into(),
            ));
        }
        Ok((id, ino))
    }

    /// Every entry of a directory: (page, offset, tag number, name).
    fn dir_entries(
        &mut self,
        ino: &Inode,
    ) -> Result<Vec<(u32, usize, u32, String)>, FilesystemError> {
        let mut out = Vec::new();
        let pages = (ino.size / PAGE64) as u32;
        for p in 0..pages {
            let Some(blk) = map_page(&ino.map, p as u64) else {
                continue;
            };
            let pg = self.page_at(blk)?;
            let mut o = 0usize;
            let last = u32le(&pg, DIR_TRAILER) as usize;
            while o <= last && o + 12 <= PAGE {
                let size = u16le(&pg, o + 4) as usize;
                if size < 12 || size % 4 != 0 {
                    break;
                }
                let t = u32le(&pg, o);
                let n = u16le(&pg, o + 6) as usize;
                if t != 0 && 8 + n <= size {
                    out.push((
                        p,
                        o,
                        t,
                        String::from_utf8_lossy(&pg[o + 8..o + 8 + n]).into_owned(),
                    ));
                }
                o += size;
            }
        }
        Ok(out)
    }

    /// Insert `name` -> `tag` into a directory, growing it by a page when no free entry fits.
    fn dir_insert(
        &mut self,
        set: usize,
        dir: u32,
        name: &str,
        tag: (u32, u32),
    ) -> Result<(), FilesystemError> {
        let (did, ino) = self.dir_info(set, dir)?;
        let need = entry_len(name);
        let pages = (ino.size / PAGE64) as u32;
        for p in 0..pages {
            let Some(blk) = map_page(&ino.map, p as u64) else {
                continue;
            };
            let mut pg = self.page_at(blk)?;
            let last = u32le(&pg, DIR_TRAILER) as usize;
            if last >= DIR_TRAILER {
                return Err(FilesystemError::InvalidData(format!(
                    "directory page {p}: last entry offset {last:#x}"
                )));
            }
            let mut o = 0usize;
            while o <= last {
                let size = u16le(&pg, o + 4) as usize;
                if size < 12 || o + size > PAGE || (o == last) != (o + size == PAGE) {
                    return Err(FilesystemError::InvalidData(format!(
                        "directory page {p}: malformed entry at {o:#x}"
                    )));
                }
                let room = if o == last { size - 12 } else { size };
                if u32le(&pg, o) == 0 && room >= need {
                    let rest = room - need;
                    let mine = if rest >= DIR_MIN_FREE { need } else { size };
                    // The last entry's size covers the page trailer, which must stay.
                    pg[o..o + mine.min(room)].fill(0);
                    let e = dir_entry(tag, name, mine);
                    pg[o..o + need].copy_from_slice(&e[..need]);
                    put16(&mut pg, o + 4, mine as u16);
                    if rest >= DIR_MIN_FREE {
                        let f = o + need;
                        put32(&mut pg, f, 0);
                        put16(&mut pg, f + 4, (size - need) as u16);
                        put16(&mut pg, f + 6, 0);
                        if o == last {
                            put32(&mut pg, DIR_TRAILER, f as u32);
                        }
                    }
                    self.write_page(blk, &pg)?;
                    return self.edit_stat(did, |st| Self::touch(st, true));
                }
                o += size;
            }
        }
        // No room: a new page at the end, the entry first in it.
        let mut runs = runs_of(&ino.map);
        let new = self.alloc_pages(1, true)?;
        let at = pages;
        let mut pg = empty_dir_page();
        let e = dir_entry(tag, name, need);
        pg[..need].copy_from_slice(&e);
        put32(&mut pg, need, 0);
        put16(&mut pg, need + 4, (DIR_BLOCK - need) as u16);
        put16(&mut pg, need + 6, 0);
        self.write_page(new[0].blk as u64, &pg)?;
        match runs.last_mut() {
            Some(r)
                if r.at + r.pages == at
                    && r.blk as u64 + r.pages as u64 * BLKS_PER_PAGE == new[0].blk as u64 =>
            {
                r.pages += 1
            }
            _ => runs.push(Run {
                at,
                blk: new[0].blk,
                pages: 1,
            }),
        }
        let c = self.mcell(Table::Bmt, did)?;
        let (dtag, stag) = (
            (u32le(&c, 8), u32le(&c, 12)),
            (u32le(&c, 16), u32le(&c, 20)),
        );
        self.set_extents(did, dtag, stag, &runs)?;
        let mut owner = (0, 0);
        self.edit_stat(did, |st| {
            put32(st, 24, (at + 1) * PAGE as u32);
            put32(st, 28, 0);
            Self::touch(st, true);
            owner = (u32le(st, 12), u32le(st, 16));
        })?;
        self.quota(set, owner.0, owner.1, BLKS_PER_PAGE as i64, 0)
    }

    /// Remove the entry at `(page, offset)`, merging it with free neighbours in its 512-byte block.
    fn dir_remove(
        &mut self,
        set: usize,
        dir: u32,
        page: u32,
        at: usize,
    ) -> Result<(), FilesystemError> {
        let (did, ino) = self.dir_info(set, dir)?;
        let blk = map_page(&ino.map, page as u64)
            .ok_or_else(|| FilesystemError::InvalidData("directory page not mapped".into()))?;
        let mut pg = self.page_at(blk)?;
        let last = u32le(&pg, DIR_TRAILER) as usize;
        let size = u16le(&pg, at + 4) as usize;
        if last >= DIR_TRAILER || at > last || size < 12 || at + size > PAGE {
            return Err(FilesystemError::InvalidData(format!(
                "directory page {page}: malformed entry at {at:#x}"
            )));
        }
        put32(&mut pg, at, 0);
        let start = at - at % DIR_BLOCK;
        let mut prev = None;
        let mut o = start;
        while o < at {
            let s = u16le(&pg, o + 4) as usize;
            if s < 12 || o + s > at {
                prev = None;
                break;
            }
            prev = Some(o);
            o += s;
        }
        let mut keep = at;
        if let Some(p) = prev.filter(|&p| u32le(&pg, p) == 0) {
            let merged = u16le(&pg, p + 4) as usize + u16le(&pg, at + 4) as usize;
            put16(&mut pg, p + 4, merged as u16);
            keep = p;
        }
        let end = keep + u16le(&pg, keep + 4) as usize;
        if at != last && end % DIR_BLOCK != 0 && u32le(&pg, end) == 0 {
            let was_last = end == last;
            let merged = u16le(&pg, keep + 4) as usize + u16le(&pg, end + 4) as usize;
            put16(&mut pg, keep + 4, merged as u16);
            if was_last {
                put32(&mut pg, DIR_TRAILER, keep as u32);
            }
        }
        if at == last && keep != at {
            put32(&mut pg, DIR_TRAILER, keep as u32);
        }
        self.write_page(blk, &pg)?;
        self.edit_stat(did, |st| Self::touch(st, true))
    }

    fn find_entry(
        &mut self,
        set: usize,
        dir: u32,
        name: &str,
    ) -> Result<Option<(u32, usize, u32)>, FilesystemError> {
        let (_, ino) = self.dir_info(set, dir)?;
        Ok(self
            .dir_entries(&ino)?
            .into_iter()
            .find(|e| e.3 == name)
            .map(|e| (e.0, e.1, e.2)))
    }

    /// The block of a frag group's header page, after checking it holds this frag's type.
    fn check_frag(
        &mut self,
        set: usize,
        frag: u32,
        ty: u32,
    ) -> Result<(u64, Vec<u8>), FilesystemError> {
        if !(1..=7).contains(&ty) {
            return Err(FilesystemError::InvalidData(format!("frag of type {ty}")));
        }
        let fmap = self.map_of(set, self.sets[set].frag_tag)?;
        let g = frag / FRAG_GRP_SLOTS * FRAG_GRP_PAGES;
        let blk = map_page(&fmap, g as u64)
            .ok_or_else(|| FilesystemError::InvalidData(format!("frag group {g} is not mapped")))?;
        let pg = self.page_at(blk)?;
        if u32le(&pg, 12) != g || u32le(&pg, 16) != ty {
            return Err(FilesystemError::InvalidData(format!(
                "frag group {g} doesn't hold type-{ty} frags"
            )));
        }
        if u32le(&pg, 40) != 1 {
            return Err(FilesystemError::Unsupported(
                "version-0 frag groups (pre-AdvFS 3.0) can't be edited".into(),
            ));
        }
        Ok((blk, pg))
    }

    /// Return a frag's slots to its group, and the group to its type list if it was full.
    fn free_frag(&mut self, set: usize, frag: u32, ty: u32) -> Result<(), FilesystemError> {
        let (blk, mut pg) = self.check_frag(set, frag, ty)?;
        if u32le(&pg, 4) == FRAG_BAD_GROUP {
            // The kernel leaks a frag in a group it marked bad; so do we.
            return Ok(());
        }
        let s = (frag % FRAG_GRP_SLOTS) as usize;
        let head = u16le(&pg, 48);
        put16(&mut pg, 48 + 2 * s, head);
        put16(&mut pg, 48, s as u16);
        let free = u32le(&pg, 20) + 1;
        put32(&mut pg, 20, free);
        let g = frag / FRAG_GRP_SLOTS * FRAG_GRP_PAGES;
        if free == 1 {
            put32(&mut pg, 8, FRAG_EOG);
        }
        self.write_page(blk, &pg)?;
        if free != 1 {
            return Ok(());
        }
        let attr_id = self.sets[set].attr_mcell;
        let (id, o) = self
            .locate_rec(attr_id, BSR_BFS_ATTR)?
            .ok_or_else(|| FilesystemError::InvalidData("fileset has no attributes".into()))?;
        let mut c = self.mcell(Table::Bmt, id)?;
        let at = o + FRAG_GRPS_OFF + 8 * ty as usize;
        let (first, last) = (u32le(&c, at), u32le(&c, at + 4));
        if last != FRAG_EOG {
            let fmap = self.map_of(set, self.sets[set].frag_tag)?;
            let tb = map_page(&fmap, last as u64).ok_or_else(|| {
                FilesystemError::InvalidData(format!("frag group {last} is not mapped"))
            })?;
            let mut tp = self.page_at(tb)?;
            put32(&mut tp, 8, g);
            self.write_page(tb, &tp)?;
        }
        put32(&mut c, at + 4, g);
        if first == FRAG_EOG {
            put32(&mut c, at, g);
        }
        self.put_mcell(id, &c)
    }

    fn tag_of(&mut self, set: usize, num: u32) -> Result<(u32, u32), FilesystemError> {
        let id = self.lookup(set, num)?;
        let c = self.mcell(Table::Bmt, id)?;
        Ok((u32le(&c, 8), u32le(&c, 12)))
    }

    /// Make a file or directory: storage, mcells, tag, then its name.
    fn create(
        &mut self,
        parent: &FileEntry,
        name: &str,
        mode: u32,
        owner: (Option<u32>, Option<u32>),
        data: Option<(&mut dyn Read, u64)>,
    ) -> Result<FileEntry, FilesystemError> {
        if parent.location == ROOT_LOCATION {
            return Err(FilesystemError::Unsupported(
                "filesets are made with mkfset on Tru64".into(),
            ));
        }
        check_name(name)?;
        self.edit_state()?;
        let set = (parent.location >> 32) as usize;
        let dir = parent.location as u32;
        let fsx = self.fileset(set)?;
        let set_tag = (fsx.tag, fsx.seq);
        let (pid, pino) = self.dir_info(set, dir)?;
        if self.find_entry(set, dir, name)?.is_some() {
            return Err(FilesystemError::AlreadyExists(name.into()));
        }
        let is_dir = mode & S_IFMT == S_IFDIR;
        let len = data.as_ref().map_or(0, |d| d.1);
        let pages = if is_dir { 1 } else { len.div_ceil(PAGE64) };
        if pages > u32::MAX as u64 / 2 {
            return Err(FilesystemError::Unsupported("file is too large".into()));
        }
        let inherit = match self.locate_rec(pid, BSR_BF_INHERIT_ATTR)? {
            Some((id, o)) => self.mcell(Table::Bmt, id)?[o..o + INHERIT_LEN].to_vec(),
            None => {
                return Err(FilesystemError::InvalidData(
                    "parent directory has no inheritable attributes".into(),
                ))
            }
        };
        let parent_tag = self.tag_of(set, dir)?;
        let runs = self.alloc_pages(pages as u32, is_dir)?;
        let mut cells = Vec::new();
        let mut tag = None;
        let made = (|| {
            cells.push(self.alloc_mcell()?);
            if is_dir {
                cells.push(self.alloc_mcell()?);
            }
            tag = Some(self.alloc_tag(set, cells[0])?);
            self.fill_new(
                set,
                dir,
                name,
                mode,
                &fsx,
                set_tag,
                &inherit,
                parent_tag,
                owner,
                &pino,
                data,
                &runs,
                &cells,
                tag.expect("set above"),
                len,
            )
        })();
        if let Err(e) = made {
            // Give back everything the create took, newest first; a failure here is reported as e.
            if let Some(t) = tag {
                if let Ok((next, chain)) = self.file_mcells(cells[0]) {
                    for id in next.into_iter().chain(chain) {
                        if !cells.contains(&id) {
                            let _ = self.free_mcell(id);
                        }
                    }
                }
                let _ = self.free_tag(set, t.0);
            }
            for id in cells.into_iter().rev() {
                let _ = self.free_mcell(id);
            }
            let _ = self.free_runs(&runs);
            self.cache.clear();
            return Err(e);
        }
        let (uid, gid) = made.expect("checked above");
        if is_dir {
            self.edit_stat(pid, |st| put32(st, 76, u32le(st, 76) + 1))?;
        }
        self.quota(set, uid, gid, pages as i64 * BLKS_PER_PAGE as i64, 1)?;
        self.cache.clear();
        let list = self.list_directory(parent)?;
        list.into_iter()
            .find(|e| e.name == name)
            .ok_or_else(|| FilesystemError::NotFound(name.into()))
    }

    /// Write a new object's mcells, extents and pages, then name it in `dir`: `(uid, gid)`.
    #[allow(clippy::too_many_arguments)]
    fn fill_new(
        &mut self,
        set: usize,
        dir: u32,
        name: &str,
        mode: u32,
        fsx: &Fileset,
        set_tag: (u32, u32),
        inherit: &[u8],
        parent_tag: (u32, u32),
        owner: (Option<u32>, Option<u32>),
        pino: &Inode,
        data: Option<(&mut dyn Read, u64)>,
        runs: &[Run],
        cells: &[McellId],
        tag: (u32, u32),
        len: u64,
    ) -> Result<(u32, u32), FilesystemError> {
        let is_dir = mode & S_IFMT == S_IFDIR;
        let (primary, second) = (cells[0], cells.get(1).copied());

        let mut attr = vec![0u8; ATTR_LEN];
        put32(&mut attr, 0, 3);
        put32(&mut attr, 4, BLKS_PER_PAGE as u32);
        put32(&mut attr, 16, fsx.clone_cnt);
        if is_dir {
            put32(&mut attr, 28, 2);
            put32(&mut attr, 32, 1);
        } else {
            attr[28..28 + INHERIT_LEN].copy_from_slice(inherit);
        }
        let mut xt = vec![0u8; XTNTS_LEN];
        put32(&mut xt, 20, BLKS_PER_PAGE as u32);
        let mut st = vec![0u8; STAT_LEN];
        let (s, ns) = now();
        put32(&mut st, 0, tag.0);
        put32(&mut st, 4, tag.1);
        put32(&mut st, 8, mode);
        let uid = owner.0.unwrap_or(0);
        let gid = owner.1.unwrap_or(pino.gid);
        put32(&mut st, 12, uid);
        put32(&mut st, 16, gid);
        let size = if is_dir { PAGE64 } else { len };
        put32(&mut st, 24, size as u32);
        put32(&mut st, 28, (size >> 32) as u32);
        for k in 0..3 {
            put32(&mut st, 32 + 8 * k, s);
            put32(&mut st, 36 + 8 * k, ns);
        }
        put32(&mut st, 60, parent_tag.0);
        put32(&mut st, 64, parent_tag.1);
        put32(&mut st, 76, if is_dir { 2 } else { 1 });
        let cell = build_cell(
            second,
            0,
            tag,
            set_tag,
            &[(BSR_ATTR, &attr), (BSR_XTNTS, &xt), (BMTR_FS_STAT, &st)],
        );
        self.put_mcell(primary, &cell)?;
        if let Some(sid) = second {
            let c = build_cell(None, 1, tag, set_tag, &[(BSR_BF_INHERIT_ATTR, inherit)]);
            self.put_mcell(sid, &c)?;
        }
        self.set_extents(primary, tag, set_tag, runs)?;

        if is_dir {
            let mut pg = empty_dir_page();
            let dot = dir_entry(tag, ".", 20);
            let dotdot = dir_entry(parent_tag, "..", 20);
            pg[..20].copy_from_slice(&dot);
            pg[20..40].copy_from_slice(&dotdot);
            put32(&mut pg, 40, 0);
            put16(&mut pg, 44, (DIR_BLOCK - 40) as u16);
            put16(&mut pg, 46, 0);
            self.write_page(runs[0].blk as u64, &pg)?;
        } else if let Some((src, n)) = data {
            let mut buf = vec![0u8; PAGE];
            let mut left = n;
            for r in runs {
                for k in 0..r.pages {
                    let take = left.min(PAGE64) as usize;
                    buf.fill(0);
                    src.read_exact(&mut buf[..take])
                        .map_err(FilesystemError::Io)?;
                    self.write_page(r.blk as u64 + k as u64 * BLKS_PER_PAGE, &buf)?;
                    left -= take as u64;
                }
            }
        }
        self.dir_insert(set, dir, name, tag)?;
        Ok((uid, gid))
    }
}

impl<R: Read + Write + Seek + Send> EditableFilesystem for AdvfsFilesystem<R> {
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
        options: &CreateFileOptions,
    ) -> Result<FileEntry, FilesystemError> {
        let mode = S_IFREG | options.mode.unwrap_or(0o644) & 0o7777;
        self.create(
            parent,
            name,
            mode,
            (options.uid, options.gid),
            Some((data, data_len)),
        )
    }

    fn create_directory(
        &mut self,
        parent: &FileEntry,
        name: &str,
        options: &CreateDirectoryOptions,
    ) -> Result<FileEntry, FilesystemError> {
        let mode = S_IFDIR | options.mode.unwrap_or(0o755) & 0o7777;
        self.create(parent, name, mode, (options.uid, options.gid), None)
    }

    fn delete_entry(
        &mut self,
        parent: &FileEntry,
        entry: &FileEntry,
    ) -> Result<(), FilesystemError> {
        if parent.location == ROOT_LOCATION {
            return Err(FilesystemError::Unsupported(
                "filesets are removed with rmfset on Tru64".into(),
            ));
        }
        self.edit_state()?;
        let set = (parent.location >> 32) as usize;
        let dir = parent.location as u32;
        let num = entry.location as u32;
        if num <= 5 {
            return Err(FilesystemError::Unsupported(format!(
                "{} is part of the fileset structure",
                entry.path
            )));
        }
        self.fileset(set)?;
        let ino = self.inode(set, num)?;
        let is_dir = ino.mode & S_IFMT == S_IFDIR;
        if is_dir {
            let (_, dino) = self.dir_info(set, num)?;
            if self
                .dir_entries(&dino)?
                .iter()
                .any(|e| e.3 != "." && e.3 != "..")
            {
                return Err(FilesystemError::InvalidData(format!(
                    "{} is not empty",
                    entry.path
                )));
            }
        }
        let frees_frag = ino.frag_kb != 0 && (is_dir || ino.nlink <= 1);
        if frees_frag {
            self.check_frag(set, ino.frag_slot, ino.frag_kb)?;
        }
        let (page, at, _) = self
            .find_entry(set, dir, &entry.name)?
            .ok_or_else(|| FilesystemError::NotFound(entry.path.clone()))?;
        // The name goes first: a crash leaves at worst an unnamed file for verify to report.
        self.dir_remove(set, dir, page, at)?;
        let primary = self.lookup(set, num)?;
        if !is_dir && ino.nlink > 1 {
            return self.edit_stat(primary, |st| {
                put32(st, 76, u32le(st, 76) - 1);
                Self::touch(st, false);
            });
        }
        if is_dir {
            let pid = self.lookup(set, dir)?;
            self.edit_stat(pid, |st| put32(st, 76, u32le(st, 76).saturating_sub(1)))?;
        }
        let runs = runs_of(&ino.map);
        let pages: u32 = runs.iter().map(|r| r.pages).sum();
        let (next, chain) = self.file_mcells(primary)?;
        self.free_runs(&runs)?;
        for id in next.into_iter().chain(chain) {
            self.free_mcell(id)?;
        }
        self.free_tag(set, num)?;
        let mut blocks = pages as i64 * BLKS_PER_PAGE as i64;
        if frees_frag {
            self.free_frag(set, ino.frag_slot, ino.frag_kb)?;
            blocks += ino.frag_kb as i64 * 2;
        }
        self.quota(set, ino.uid, ino.gid, -blocks, -1)?;
        self.cache.clear();
        Ok(())
    }

    fn rename(
        &mut self,
        parent: &FileEntry,
        entry: &FileEntry,
        new_name: &str,
    ) -> Result<(), FilesystemError> {
        if parent.location == ROOT_LOCATION {
            return Err(FilesystemError::Unsupported(
                "filesets are renamed with renamefset on Tru64".into(),
            ));
        }
        check_name(new_name)?;
        self.edit_state()?;
        let set = (parent.location >> 32) as usize;
        let dir = parent.location as u32;
        self.fileset(set)?;
        if self.find_entry(set, dir, new_name)?.is_some() {
            return Err(FilesystemError::AlreadyExists(new_name.into()));
        }
        let num = entry.location as u32;
        let tag = self.tag_of(set, num)?;
        self.dir_insert(set, dir, new_name, tag)?;
        let (page, at, _) = self
            .find_entry(set, dir, &entry.name)?
            .ok_or_else(|| FilesystemError::NotFound(entry.path.clone()))?;
        self.dir_remove(set, dir, page, at)?;
        let id = self.lookup(set, num)?;
        self.edit_stat(id, |st| Self::touch(st, false))?;
        self.cache.clear();
        Ok(())
    }

    fn set_permissions(&mut self, entry: &FileEntry, mode: u32) -> Result<(), FilesystemError> {
        self.edit_state()?;
        let set = (entry.location >> 32) as usize;
        self.fileset(set)?;
        let id = self.lookup(set, entry.location as u32)?;
        self.edit_stat(id, |st| {
            put32(st, 8, (u32le(st, 8) & S_IFMT) | (mode & 0o7777));
            Self::touch(st, false);
        })?;
        self.cache.clear();
        Ok(())
    }

    fn set_owner(&mut self, entry: &FileEntry, uid: u32, gid: u32) -> Result<(), FilesystemError> {
        self.edit_state()?;
        let set = (entry.location >> 32) as usize;
        self.fileset(set)?;
        let num = entry.location as u32;
        let ino = self.inode(set, num)?;
        let id = self.lookup(set, num)?;
        self.edit_stat(id, |st| {
            put32(st, 12, uid);
            put32(st, 16, gid);
            Self::touch(st, false);
        })?;
        let mut blocks = runs_of(&ino.map)
            .iter()
            .map(|r| r.pages as i64)
            .sum::<i64>()
            * BLKS_PER_PAGE as i64;
        // Delete refunds the frag with the pages, so the owner change moves it too.
        blocks += ino.frag_kb as i64 * 2;
        self.quota(set, ino.uid, ino.gid, -blocks, -1)?;
        self.quota(set, uid, gid, blocks, 1)?;
        self.cache.clear();
        Ok(())
    }

    /// Every change is written as it is made.
    fn sync_metadata(&mut self) -> Result<(), FilesystemError> {
        self.reader.flush().map_err(FilesystemError::Io)
    }

    fn free_space(&mut self) -> Result<u64, FilesystemError> {
        let (sbm, total, stg) = {
            let st = self.edit_state()?;
            (st.sbm.clone(), st.vd_clusters, st.stg_cluster)
        };
        let mut used = 0u64;
        let pages = total.div_ceil(SBM_BITS);
        for p in 0..pages {
            let blk = map_page(&sbm, p).ok_or_else(|| {
                FilesystemError::InvalidData("SBM shorter than the volume".into())
            })?;
            let pg = self.page_at(blk)?;
            used += (0..SBM_WORDS)
                .map(|i| u32le(&pg, 8 + 4 * i).count_ones() as u64)
                .sum::<u64>();
        }
        Ok(total.saturating_sub(used) * stg * BLK)
    }
}

#[cfg(test)]
mod tests;
