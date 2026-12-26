//! Editing an ODS-2 volume: the index-file and storage bitmaps, new file headers, and sorted
//! directory files. See the module docs in `ods.rs` for the rules these follow.

use super::*;
use disk_core::filesystem::{CreateDirectoryOptions, CreateFileOptions, EditableFilesystem};

/// `fch$m_contig`: the file's blocks are one run (directories always are).
const FCH_CONTIG: u32 = 0x80;
/// Set on every directory VMS 7.3 creates; copied so new ones match.
const FCH_DIR_EXTRA: u32 = 0x0020_0000;
/// Record formats and attributes (`fat$b_rtype`, `fat$b_rattrib`).
const FAT_VARIABLE: u8 = 2;
const FAT_STREAMLF: u8 = 5;
const FAT_IMPLIEDCC: u8 = 0x02;
const FAT_NOSPAN: u8 = 0x08;
/// Header layout: ident area at word 40 (0x50), map area at word 100 (0xC8), no ACL.
const IDENT_OFF: usize = 0x50;
const MAP_OFF: usize = 0xC8;
const MAP_END: usize = 0x1FE;

/// Where a header's ident area starts (`fh2$b_idoffset`, in words).
fn ident_off(h: &[u8]) -> usize {
    h[0] as usize * 2
}

/// A header's map area: `fh2$b_mpoffset` up to `fh2$b_acoffset` (the ACL), in bytes.
pub(super) fn map_area(h: &[u8]) -> Result<(usize, usize), FilesystemError> {
    let start = h[1] as usize * 2;
    // An ACL offset before the map means no ACL area.
    let end = match (h[2] as usize * 2).min(MAP_END) {
        e if e < start => MAP_END,
        e => e,
    };
    if !(0x50..=MAP_END).contains(&start) {
        return Err(FilesystemError::InvalidData(format!(
            "file header map area {start:#x}..{end:#x} is malformed"
        )));
    }
    Ok((start, end))
}
/// The default file protection, (S:RWED,O:RWED,G:RE,W:); a set bit denies.
const DEFAULT_PROT: u16 = 0xFA00;
/// Files 1 to 9 are the volume's own (INDEXF.SYS to BADLOG.SYS).
const MIN_RESERVED: u32 = 9;
const DEFAULT_VERLIMIT: u16 = 32767;

/// A file ID as stored: number, sequence, relative volume.
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
struct Fid {
    num: u32,
    seq: u16,
    rvn: u8,
}

impl Fid {
    fn read(b: &[u8], o: usize) -> Fid {
        Fid {
            num: fid_number(b, o),
            seq: u16le(b, o + 2),
            rvn: b[o + 4],
        }
    }

    fn bytes(self) -> [u8; 6] {
        let n = self.num.to_le_bytes();
        let s = self.seq.to_le_bytes();
        [n[0], n[1], s[0], s[1], self.rvn, n[2]]
    }
}

/// One directory record as stored, ready to be packed back.
#[derive(Debug, Clone)]
struct RawRecord {
    name: Vec<u8>,
    verlimit: u16,
    flags: u8,
    versions: Vec<(u16, [u8; 6])>,
}

impl RawRecord {
    fn fid_num(v: &[u8; 6]) -> u32 {
        u16::from_le_bytes([v[0], v[1]]) as u32 | (v[5] as u32) << 16
    }
}

fn put16(b: &mut [u8], o: usize, v: u16) {
    b[o..o + 2].copy_from_slice(&v.to_le_bytes());
}

fn put32(b: &mut [u8], o: usize, v: u32) {
    b[o..o + 4].copy_from_slice(&v.to_le_bytes());
}

/// A FAT longword is stored high word first.
fn put_swapped(b: &mut [u8], o: usize, v: u32) {
    put16(b, o, (v >> 16) as u16);
    put16(b, o + 2, v as u16);
}

fn seal(b: &mut [u8]) {
    let sum = word_sum(b, 255);
    put16(b, 0x1FE, sum);
}

/// VMS keeps local time with no zone, so a Unix time goes in as this host's wall clock.
fn vms_time(unix: u64) -> u64 {
    let local = (unix as i64 + disk_core::times::utc_offset_at(unix)).max(0) as u64;
    (local + VMS_EPOCH_TO_UNIX_SECS) * 10_000_000
}

/// Unix permission bits as a VMS protection word; the system field follows the owner's.
fn unix_to_prot(mode: u32) -> u16 {
    let field = |rwx: u32| -> u16 {
        let mut allow = 0u16;
        if rwx & 4 != 0 {
            allow |= 1;
        }
        if rwx & 2 != 0 {
            allow |= 2 | 8;
        }
        if rwx & 1 != 0 {
            allow |= 4;
        }
        !allow & 0xF
    };
    let o = field((mode >> 6) & 7);
    o | o << 4 | field((mode >> 3) & 7) << 8 | field(mode & 7) << 12
}

/// Encode extents as retrieval pointers, the smallest format each one fits.
fn encode_map(extents: &[Extent]) -> Vec<u8> {
    let mut m = Vec::new();
    for e in extents {
        let c = e.count - 1;
        if e.count <= 256 && e.lbn < 1 << 22 {
            m.extend_from_slice(
                &(0x4000 | ((e.lbn >> 16) as u16 & 0x3F) << 8 | c as u16).to_le_bytes(),
            );
            m.extend_from_slice(&(e.lbn as u16).to_le_bytes());
        } else if e.count <= 1 << 14 {
            m.extend_from_slice(&(0x8000 | c as u16).to_le_bytes());
            m.extend_from_slice(&(e.lbn as u32).to_le_bytes());
        } else {
            m.extend_from_slice(&(0xC000 | (c >> 16) as u16).to_le_bytes());
            m.extend_from_slice(&(c as u16).to_le_bytes());
            m.extend_from_slice(&(e.lbn as u32).to_le_bytes());
        }
    }
    m
}

/// `NAME.TYP` in ODS-2's alphabet, upper-cased: 39 + 39 characters of `A-Z 0-9 $ _ -`.
pub(crate) fn ods2_name(name: &str) -> Result<String, FilesystemError> {
    let up = name.to_ascii_uppercase();
    let (stem, ty) = match up.rfind('.') {
        Some(i) => (&up[..i], &up[i + 1..]),
        None => (up.as_str(), ""),
    };
    let ok = |s: &str| {
        s.len() <= 39
            && s.bytes()
                .all(|c| c.is_ascii_alphanumeric() || b"$_-".contains(&c))
    };
    if stem.is_empty() || !ok(stem) || !ok(ty) {
        return Err(FilesystemError::InvalidData(format!(
            "'{name}': ODS-2 names are up to 39 characters, a dot, and a type of up to 39, from A-Z 0-9 $ _ -"
        )));
    }
    Ok(format!("{stem}.{ty}"))
}

impl<R: Read + Write + Seek + Send> OdsFilesystem<R> {
    fn ensure_writable(&self) -> Result<(), FilesystemError> {
        if self.home.level != 2 {
            return Err(FilesystemError::Unsupported(
                "editing ODS-5 volumes is not supported yet".into(),
            ));
        }
        Ok(())
    }

    fn write_lbn(&mut self, lbn: u64, buf: &[u8]) -> Result<(), FilesystemError> {
        if lbn <= HOME_LBN {
            return Err(FilesystemError::InvalidData(format!(
                "refusing to write LBN {lbn}"
            )));
        }
        self.reader
            .seek(SeekFrom::Start(self.offset + lbn * BLOCK64))
            .map_err(FilesystemError::Io)?;
        self.reader.write_all(buf).map_err(FilesystemError::Io)
    }

    fn header_lbn(&self, fid: u32) -> Result<u64, FilesystemError> {
        let vbn = self.home.ibmapvbn as u64 + self.home.ibmapsize as u64 + fid as u64 - 1;
        Self::vbn_to_lbn(&self.indexf, vbn).ok_or_else(|| {
            FilesystemError::DiskFull("the index file has no room for another header".into())
        })
    }

    fn raw_header(&mut self, fid: u32) -> Result<[u8; BLOCK], FilesystemError> {
        self.read_header_block(fid)?;
        let lbn = self.header_lbn(fid)?;
        let mut b = [0u8; BLOCK];
        self.read_lbn(lbn, &mut b)?;
        Ok(b)
    }

    fn put_header(&mut self, fid: u32, b: &mut [u8; BLOCK]) -> Result<(), FilesystemError> {
        seal(b);
        let lbn = self.header_lbn(fid)?;
        self.write_lbn(lbn, b)
    }

    fn reserved_files(&self) -> u32 {
        MIN_RESERVED.max(self.home.resfiles)
    }

    /// Set or clear file `fid`'s bit in the index-file bitmap.
    fn ibmap_set(&mut self, fid: u32, used: bool) -> Result<(), FilesystemError> {
        let bit = fid as u64 - 1;
        let lbn = self.home.ibmaplbn as u64 + bit / 4096;
        let mut b = [0u8; BLOCK];
        self.read_lbn(lbn, &mut b)?;
        let (byte, mask) = ((bit % 4096 / 8) as usize, 1u8 << (bit % 8));
        if used {
            b[byte] |= mask;
        } else {
            b[byte] &= !mask;
        }
        self.write_lbn(lbn, &b)
    }

    /// A free header slot inside INDEXF.SYS's allocation, with the sequence number it gets next.
    fn alloc_header(&mut self) -> Result<Fid, FilesystemError> {
        let alloc_blocks: u64 = self.indexf.iter().map(|e| e.count).sum();
        let first_hdr_vbn = self.home.ibmapvbn as u64 + self.home.ibmapsize as u64;
        let cap = (alloc_blocks + 1)
            .saturating_sub(first_hdr_vbn)
            .min(self.home.maxfiles as u64) as u32;
        let reserved = self.reserved_files();
        let mut b = [0u8; BLOCK];
        for blk in 0..self.home.ibmapsize as u64 {
            if blk * 4096 >= cap as u64 {
                break;
            }
            self.read_lbn(self.home.ibmaplbn as u64 + blk, &mut b)?;
            for (i, &byte) in b.iter().enumerate() {
                if byte == 0xFF {
                    continue;
                }
                for bit in 0..8 {
                    let fid = (blk * 4096 + i as u64 * 8 + bit) as u32 + 1;
                    if fid > cap {
                        return Err(FilesystemError::DiskFull(
                            "the index file has no free headers".into(),
                        ));
                    }
                    if byte & (1 << bit) != 0 || fid <= reserved {
                        continue;
                    }
                    let mut old = [0u8; BLOCK];
                    self.read_lbn(self.header_lbn(fid)?, &mut old)?;
                    // A deleted header keeps its sequence number; the next file there takes the one after.
                    let seq = if matches!(old[7], 2 | 5) {
                        u16le(&old, 10).wrapping_add(1).max(1)
                    } else {
                        1
                    };
                    self.grow_indexf_eof(first_hdr_vbn + fid as u64 - 1)?;
                    return Ok(Fid {
                        num: fid,
                        seq,
                        rvn: 0,
                    });
                }
            }
        }
        Err(FilesystemError::DiskFull(
            "the index file has no free headers".into(),
        ))
    }

    /// Move INDEXF.SYS's end of file past virtual block `last_vbn`.
    fn grow_indexf_eof(&mut self, last_vbn: u64) -> Result<(), FilesystemError> {
        let mut h = self.raw_header(FID_INDEXF)?;
        let efblk = (u16le(&h, 0x1C) as u64) << 16 | u16le(&h, 0x1E) as u64;
        if last_vbn < efblk {
            return Ok(());
        }
        put_swapped(&mut h, 0x1C, last_vbn as u32 + 1);
        put16(&mut h, 0x20, 0);
        self.put_header(FID_INDEXF, &mut h)
    }

    /// BITMAP.SYS's extents and the number of whole clusters the bitmap may hand out.
    fn storage_map(&mut self) -> Result<(Vec<Extent>, u64), FilesystemError> {
        let info = self.file_info(FID_BITMAP)?;
        let lbn = Self::vbn_to_lbn(&info.extents, 1)
            .ok_or_else(|| FilesystemError::InvalidData("BITMAP.SYS is empty".into()))?;
        let mut scb = [0u8; BLOCK];
        self.read_lbn(lbn, &mut scb)?;
        let volsize = u32le(&scb, 4) as u64;
        Ok((info.extents, volsize / self.home.cluster as u64))
    }

    /// Mark `n` clusters from `first` free or in use, a bitmap block at a time.
    fn set_clusters(
        &mut self,
        map: &[Extent],
        first: u64,
        n: u64,
        free: bool,
    ) -> Result<(), FilesystemError> {
        let mut c = first;
        let end = first + n;
        let mut b = [0u8; BLOCK];
        while c < end {
            let vbn = 2 + c / 4096;
            let lbn = Self::vbn_to_lbn(map, vbn).ok_or_else(|| {
                FilesystemError::InvalidData(format!("cluster {c} is past BITMAP.SYS"))
            })?;
            self.read_lbn(lbn, &mut b)?;
            while c < end && 2 + c / 4096 == vbn {
                let (byte, mask) = ((c % 4096 / 8) as usize, 1u8 << (c % 8));
                if free {
                    b[byte] |= mask;
                } else {
                    b[byte] &= !mask;
                }
                c += 1;
            }
            self.write_lbn(lbn, &b)?;
        }
        let bytes = n * self.home.cluster as u64 * BLOCK64;
        self.free_bytes = self.free_bytes.map(|f| {
            if free {
                f + bytes
            } else {
                f.saturating_sub(bytes)
            }
        });
        Ok(())
    }

    /// Free runs of the storage bitmap in order, stopping once `want` clusters are found
    /// (only a run of `want` or more counts when `contiguous`).
    fn find_runs(
        &mut self,
        map: &[Extent],
        clusters: u64,
        want: u64,
        contiguous: bool,
    ) -> Result<Vec<(u64, u64)>, FilesystemError> {
        let mut runs = Vec::new();
        let mut got = 0u64;
        let mut run: Option<(u64, u64)> = None;
        let mut b = [0u8; BLOCK];
        let mut c = 0u64;
        while c < clusters {
            if c % 4096 == 0 {
                let lbn = Self::vbn_to_lbn(map, 2 + c / 4096).ok_or_else(|| {
                    FilesystemError::InvalidData("BITMAP.SYS is shorter than the volume".into())
                })?;
                self.read_lbn(lbn, &mut b)?;
            }
            let byte = b[(c % 4096 / 8) as usize];
            // Skip a whole byte of used clusters at once.
            if c % 8 == 0 && byte == 0 && run.is_none() {
                c += 8;
                continue;
            }
            if byte & (1 << (c % 8)) != 0 {
                let r = run.get_or_insert((c, 0));
                r.1 += 1;
                let need = want - got;
                if r.1 == need {
                    runs.push(*r);
                    return Ok(runs);
                }
            } else if let Some(r) = run.take() {
                if !contiguous {
                    got += r.1;
                    runs.push(r);
                }
            }
            c += 1;
        }
        Err(FilesystemError::DiskFull(if contiguous {
            "no free run of blocks is long enough".into()
        } else {
            "the volume is full".into()
        }))
    }

    /// Allocate at least `blocks` blocks in whole clusters, one run if there is one.
    fn alloc_blocks(
        &mut self,
        blocks: u64,
        contiguous: bool,
    ) -> Result<Vec<Extent>, FilesystemError> {
        if blocks == 0 {
            return Ok(Vec::new());
        }
        let cl = self.home.cluster as u64;
        let want = blocks.div_ceil(cl);
        let (map, clusters) = self.storage_map()?;
        let runs = match self.find_runs(&map, clusters, want, true) {
            Ok(r) => r,
            Err(_) if !contiguous => self.find_runs(&map, clusters, want, false)?,
            Err(e) => return Err(e),
        };
        for &(first, n) in &runs {
            self.set_clusters(&map, first, n, false)?;
        }
        Ok(runs
            .iter()
            .map(|&(first, n)| Extent {
                lbn: first * cl,
                count: n * cl,
            })
            .collect())
    }

    fn free_extents(&mut self, extents: &[Extent]) -> Result<(), FilesystemError> {
        if extents.is_empty() {
            return Ok(());
        }
        let cl = self.home.cluster as u64;
        let (map, clusters) = self.storage_map()?;
        for e in extents {
            let first = e.lbn / cl;
            let end = (e.lbn + e.count).div_ceil(cl).min(clusters);
            if end > first {
                self.set_clusters(&map, first, end - first, true)?;
            }
        }
        Ok(())
    }

    /// Write a file's data from `data`, zero-filling the rest of its allocation.
    fn write_extents(
        &mut self,
        extents: &[Extent],
        data: &mut dyn Read,
        len: u64,
    ) -> Result<(), FilesystemError> {
        let mut buf = vec![0u8; 64 * BLOCK];
        let mut done = 0u64;
        for e in extents {
            let (mut lbn, mut left) = (e.lbn, e.count);
            while left > 0 {
                let n = left.min(64);
                let chunk = &mut buf[..n as usize * BLOCK];
                let take = (chunk.len() as u64).min(len - done) as usize;
                data.read_exact(&mut chunk[..take])
                    .map_err(FilesystemError::Io)?;
                chunk[take..].fill(0);
                self.write_lbn(lbn, chunk)?;
                done += take as u64;
                lbn += n;
                left -= n;
            }
        }
        Ok(())
    }

    /// Set a header's allocation, end of file and map; fails if the map area is full.
    fn set_header_map(
        &self,
        h: &mut [u8; BLOCK],
        extents: &[Extent],
        size: u64,
    ) -> Result<(), FilesystemError> {
        let map = encode_map(extents);
        let (start, end) = map_area(h)?;
        if start + map.len() > end {
            return Err(FilesystemError::DiskFull(
                "the free space is too fragmented for one file header".into(),
            ));
        }
        let hiblk: u64 = extents.iter().map(|e| e.count).sum();
        put_swapped(h, 0x18, hiblk as u32);
        put_swapped(h, 0x1C, (size / BLOCK64 + 1) as u32);
        put16(h, 0x20, (size % BLOCK64) as u16);
        h[start..end].fill(0);
        h[start..start + map.len()].copy_from_slice(&map);
        h[0x3A] = (map.len() / 2) as u8;
        put32(h, 0x4C, hiblk as u32 + 1);
        Ok(())
    }

    /// A fresh ODS-2 header for file `fid` named `name;version`.
    #[allow(clippy::too_many_arguments)]
    fn new_header(
        &self,
        fid: Fid,
        name: &str,
        version: u16,
        parent: Fid,
        owner: (u16, u16),
        prot: u16,
        dir: bool,
        unix_time: u64,
    ) -> [u8; BLOCK] {
        let mut h = [0u8; BLOCK];
        h[0] = (IDENT_OFF / 2) as u8;
        h[1] = (MAP_OFF / 2) as u8;
        h[2] = 0xFF;
        h[3] = 0xFF;
        h[6] = 1;
        h[7] = 2;
        h[8..14].copy_from_slice(&fid.bytes());
        if dir {
            h[0x14] = FAT_VARIABLE;
            h[0x15] = FAT_NOSPAN;
            put16(&mut h, 0x16, BLOCK as u16);
            put16(&mut h, 0x24, BLOCK as u16);
            put32(&mut h, 0x34, FCH_DIRECTORY | FCH_CONTIG | FCH_DIR_EXTRA);
        } else {
            h[0x14] = FAT_STREAMLF;
            h[0x15] = FAT_IMPLIEDCC;
            put16(&mut h, 0x32, DEFAULT_VERLIMIT);
        }
        put16(&mut h, 0x3C, owner.1);
        put16(&mut h, 0x3E, owner.0);
        put16(&mut h, 0x40, prot);
        h[0x42..0x48].copy_from_slice(&parent.bytes());
        Self::set_ident_name(&mut h, name, version);
        put16(&mut h, IDENT_OFF + 20, 1);
        let t = vms_time(unix_time).to_le_bytes();
        h[IDENT_OFF + 22..IDENT_OFF + 30].copy_from_slice(&t);
        h[IDENT_OFF + 30..IDENT_OFF + 38].copy_from_slice(&t);
        h
    }

    /// `fi2$t_filename` (20 bytes) continuing into `fi2$t_filenamext` (66), space-padded.
    fn set_ident_name(h: &mut [u8; BLOCK], name: &str, version: u16) {
        let full = format!("{name};{version}");
        let mut field = [b' '; 86];
        let n = full.len().min(86);
        field[..n].copy_from_slice(&full.as_bytes()[..n]);
        let id = ident_off(h);
        h[id..id + 20].copy_from_slice(&field[..20]);
        h[id + 54..id + 120].copy_from_slice(&field[20..]);
    }

    fn fid_of(&mut self, num: u32) -> Result<Fid, FilesystemError> {
        let h = self.raw_header(num)?;
        Ok(Fid::read(&h, 8))
    }

    /// A directory's records, in order, as stored.
    fn dir_load(&mut self, fid: u32) -> Result<Vec<RawRecord>, FilesystemError> {
        let info = self.file_info(fid)?;
        if !info.is_dir {
            return Err(FilesystemError::NotADirectory(format!("file {fid}")));
        }
        let blocks = info.size.div_ceil(BLOCK64).min(info.allocated() / BLOCK64);
        let mut out = Vec::new();
        let mut b = [0u8; BLOCK];
        for vbn in 1..=blocks {
            let lbn = Self::vbn_to_lbn(&info.extents, vbn).ok_or_else(|| {
                FilesystemError::InvalidData(format!(
                    "directory {fid} is shorter than its end of file"
                ))
            })?;
            self.read_lbn(lbn, &mut b)?;
            let mut pos = 0usize;
            while pos + 6 <= BLOCK {
                let reclen = u16le(&b, pos);
                if reclen == DIR_END {
                    break;
                }
                let end = pos + 2 + reclen as usize;
                let namelen = b[pos + 5] as usize;
                let v0 = pos + 6 + namelen + (namelen & 1);
                if reclen < 4 || end > BLOCK || v0 > end || (end - v0) % 8 != 0 {
                    return Err(FilesystemError::InvalidData(format!(
                        "directory {fid}: bad record in VBN {vbn}"
                    )));
                }
                let mut rec = RawRecord {
                    name: b[pos + 6..pos + 6 + namelen].to_vec(),
                    verlimit: u16le(&b, pos + 2),
                    flags: b[pos + 4],
                    versions: Vec::new(),
                };
                for v in (v0..end).step_by(8) {
                    let mut fidb = [0u8; 6];
                    fidb.copy_from_slice(&b[v + 2..v + 8]);
                    rec.versions.push((u16le(&b, v), fidb));
                }
                // A name whose versions overflowed a block continues in the next record.
                match out.last_mut() {
                    Some(RawRecord { name, versions, .. }) if *name == rec.name => {
                        versions.extend(rec.versions)
                    }
                    _ => out.push(rec),
                }
                pos = end;
            }
        }
        Ok(out)
    }

    /// Pack records into directory blocks, moving the directory to a bigger run if it must grow.
    fn dir_store(&mut self, fid: u32, recs: &[RawRecord]) -> Result<(), FilesystemError> {
        // Its map is rewritten from all its extents, which would map the extension's twice.
        if fid_number(&self.raw_header(fid)?, 14) != 0 {
            return Err(FilesystemError::Unsupported(
                "a directory with extension headers can't be edited".into(),
            ));
        }
        let mut blocks: Vec<[u8; BLOCK]> = Vec::new();
        let mut cur = [0u8; BLOCK];
        let mut pos = 0usize;
        for r in recs {
            let head = 6 + r.name.len() + (r.name.len() & 1);
            let per = (BLOCK - 2 - head) / 8;
            for chunk in r.versions.chunks(per.max(1)) {
                let len = head + 8 * chunk.len();
                if pos + len + 2 > BLOCK {
                    put16(&mut cur, pos, DIR_END);
                    blocks.push(cur);
                    cur = [0u8; BLOCK];
                    pos = 0;
                }
                put16(&mut cur, pos, (len - 2) as u16);
                put16(&mut cur, pos + 2, r.verlimit);
                cur[pos + 4] = r.flags;
                cur[pos + 5] = r.name.len() as u8;
                cur[pos + 6..pos + 6 + r.name.len()].copy_from_slice(&r.name);
                let mut v = pos + head;
                for (ver, fidb) in chunk {
                    put16(&mut cur, v, *ver);
                    cur[v + 2..v + 8].copy_from_slice(fidb);
                    v += 8;
                }
                pos += len;
            }
        }
        put16(&mut cur, pos, DIR_END);
        blocks.push(cur);

        let mut h = self.raw_header(fid)?;
        let info = self.file_info(fid)?;
        let have = info.allocated() / BLOCK64;
        let mut extents = info.extents.clone();
        if blocks.len() as u64 > have {
            // Room to grow: twice what is needed now.
            extents = self.alloc_blocks(blocks.len() as u64 * 2, true)?;
        }
        for (vbn, blk) in (1u64..).zip(blocks.iter()) {
            let lbn = Self::vbn_to_lbn(&extents, vbn).expect("allocated above");
            self.write_lbn(lbn, blk)?;
        }
        self.set_header_map(&mut h, &extents, blocks.len() as u64 * BLOCK64)?;
        let t = vms_time(disk_core::times::resolve_or_now(None).mtime_or_now()).to_le_bytes();
        let id = ident_off(&h);
        h[id + 30..id + 38].copy_from_slice(&t);
        self.put_header(fid, &mut h)?;
        if extents != info.extents {
            self.free_extents(&info.extents)?;
        }
        Ok(())
    }

    /// Where file `num` is named in `recs`: (record, version slot).
    fn dir_position(recs: &[RawRecord], num: u32) -> Option<(usize, usize)> {
        recs.iter().enumerate().find_map(|(i, r)| {
            r.versions
                .iter()
                .position(|(_, f)| RawRecord::fid_num(f) == num)
                .map(|j| (i, j))
        })
    }

    /// Add `name;version` -> `fid` to directory `dir`, keeping names and versions sorted.
    fn dir_insert(
        &mut self,
        dir: u32,
        name: &str,
        version: u16,
        fid: Fid,
    ) -> Result<(), FilesystemError> {
        let mut recs = self.dir_load(dir)?;
        let key = name.as_bytes();
        let at = recs.partition_point(|r| r.name.as_slice() < key);
        if recs.get(at).is_some_and(|r| r.name == key) {
            return Err(FilesystemError::AlreadyExists(name.into()));
        }
        recs.insert(
            at,
            RawRecord {
                name: key.to_vec(),
                verlimit: DEFAULT_VERLIMIT,
                flags: 0,
                versions: vec![(version, fid.bytes())],
            },
        );
        self.dir_store(dir, &recs)
    }

    fn dir_has(&mut self, dir: u32, name: &str) -> Result<bool, FilesystemError> {
        Ok(self
            .dir_load(dir)?
            .iter()
            .any(|r| r.name == name.as_bytes()))
    }

    /// Free a file's blocks, then its header and every extension header.
    fn release_file(&mut self, num: u32) -> Result<(), FilesystemError> {
        let info = self.file_info(num)?;
        self.free_extents(&info.extents)?;
        let mut next = num;
        let mut seen = BTreeSet::new();
        while next != 0 && seen.insert(next) {
            let mut h = self.raw_header(next)?;
            let ext = fid_number(&h, 14);
            // Number and checksum cleared: no longer a valid header, sequence kept for the next file.
            put16(&mut h, 8, 0);
            h[13] = 0;
            put16(&mut h, 0x1FE, 0);
            let lbn = self.header_lbn(next)?;
            self.write_lbn(lbn, &h)?;
            self.ibmap_set(next, false)?;
            next = ext;
        }
        Ok(())
    }

    fn entry_dir_name(&mut self, entry: &FileEntry) -> Result<(String, bool), FilesystemError> {
        let is_dir = self.file_info(entry.location as u32)?.is_dir;
        Ok((entry.name.clone(), is_dir))
    }

    fn created(&mut self, parent: &FileEntry, display: &str, fid: u32) -> FileEntry {
        self.entry_for(&parent.path, display.to_string(), fid)
    }
}

impl<R: Read + Write + Seek + Send> EditableFilesystem for OdsFilesystem<R> {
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
        self.ensure_writable()?;
        let name = ods2_name(name)?;
        let dir = parent.location as u32;
        if self.dir_has(dir, &name)? {
            return Err(FilesystemError::AlreadyExists(name));
        }
        if data_len / BLOCK64 >= u32::MAX as u64 {
            return Err(FilesystemError::Unsupported(
                "file is too large for ODS-2".into(),
            ));
        }
        let parent_fid = self.fid_of(dir)?;
        let ph = self.raw_header(dir)?;
        let owner = match (options.uid, options.gid) {
            (None, None) => (u16le(&ph, 0x3E), u16le(&ph, 0x3C)),
            (u, g) => (g.unwrap_or(1) as u16, u.unwrap_or(4) as u16),
        };
        let prot = options
            .mode
            .map(unix_to_prot)
            .unwrap_or(self.default_prot());
        let fid = self.alloc_header()?;
        let extents = self.alloc_blocks(data_len.div_ceil(BLOCK64), false)?;
        let mut h = self.new_header(
            fid,
            &name,
            1,
            parent_fid,
            owner,
            prot,
            false,
            disk_core::times::resolve_or_now(options.unix_times).mtime_or_now(),
        );
        let made = (|| {
            self.set_header_map(&mut h, &extents, data_len)?;
            if !options.skip_data_write {
                self.write_extents(&extents, data, data_len)?;
            }
            self.put_header(fid.num, &mut h)?;
            self.ibmap_set(fid.num, true)?;
            self.dir_insert(dir, &name, 1, fid)
        })();
        if let Err(e) = made {
            let _ = self.free_extents(&extents);
            let _ = self.ibmap_set(fid.num, false);
            return Err(e);
        }
        Ok(self.created(parent, &display_name(&name), fid.num))
    }

    fn create_directory(
        &mut self,
        parent: &FileEntry,
        name: &str,
        options: &CreateDirectoryOptions,
    ) -> Result<FileEntry, FilesystemError> {
        self.ensure_writable()?;
        let stem = ods2_name(name)?;
        let stem = stem.trim_end_matches('.').to_string();
        if stem.contains('.') {
            return Err(FilesystemError::InvalidData(format!(
                "'{name}': a directory name has no type"
            )));
        }
        let name = format!("{stem}.DIR");
        let dir = parent.location as u32;
        if self.dir_has(dir, &name)? {
            return Err(FilesystemError::AlreadyExists(stem));
        }
        let parent_fid = self.fid_of(dir)?;
        let ph = self.raw_header(dir)?;
        let owner = match (options.uid, options.gid) {
            (None, None) => (u16le(&ph, 0x3E), u16le(&ph, 0x3C)),
            (u, g) => (g.unwrap_or(1) as u16, u.unwrap_or(4) as u16),
        };
        // Directories carry no delete access for system and owner.
        let prot = options
            .mode
            .map(unix_to_prot)
            .unwrap_or(self.default_prot())
            | 0x0088;
        let fid = self.alloc_header()?;
        let extents = self.alloc_blocks(1, true)?;
        let mut h = self.new_header(
            fid,
            &name,
            1,
            parent_fid,
            owner,
            prot,
            true,
            disk_core::times::resolve_or_now(options.unix_times).mtime_or_now(),
        );
        let made = (|| {
            let mut empty = [0u8; BLOCK];
            put16(&mut empty, 0, DIR_END);
            self.write_extents(&extents, &mut &empty[..], BLOCK64)?;
            self.set_header_map(&mut h, &extents, BLOCK64)?;
            self.put_header(fid.num, &mut h)?;
            self.ibmap_set(fid.num, true)?;
            self.dir_insert(dir, &name, 1, fid)
        })();
        if let Err(e) = made {
            let _ = self.free_extents(&extents);
            let _ = self.ibmap_set(fid.num, false);
            return Err(e);
        }
        Ok(self.created(parent, &stem, fid.num))
    }

    fn delete_entry(
        &mut self,
        parent: &FileEntry,
        entry: &FileEntry,
    ) -> Result<(), FilesystemError> {
        self.ensure_writable()?;
        let num = entry.location as u32;
        if num <= self.reserved_files() {
            return Err(FilesystemError::Unsupported(format!(
                "{} is part of the volume structure",
                entry.path
            )));
        }
        let dir = parent.location as u32;
        let (_, is_dir) = self.entry_dir_name(entry)?;
        if is_dir && !self.dir_load(num)?.is_empty() {
            return Err(FilesystemError::InvalidData(format!(
                "{} is not empty",
                entry.path
            )));
        }
        let mut recs = self.dir_load(dir)?;
        let (r, v) = Self::dir_position(&recs, num)
            .ok_or_else(|| FilesystemError::NotFound(entry.path.clone()))?;
        recs[r].versions.remove(v);
        if recs[r].versions.is_empty() {
            recs.remove(r);
        }
        // The name goes first: a crash leaves at worst a lost file for ANALYZE/DISK to recover.
        self.dir_store(dir, &recs)?;
        self.release_file(num)
    }

    fn rename(
        &mut self,
        parent: &FileEntry,
        entry: &FileEntry,
        new_name: &str,
    ) -> Result<(), FilesystemError> {
        self.ensure_writable()?;
        let num = entry.location as u32;
        if num <= self.reserved_files() {
            return Err(FilesystemError::Unsupported(format!(
                "{} is part of the volume structure",
                entry.path
            )));
        }
        let dir = parent.location as u32;
        let (_, is_dir) = self.entry_dir_name(entry)?;
        let new = if is_dir {
            let stem = ods2_name(new_name)?.trim_end_matches('.').to_string();
            if stem.contains('.') {
                return Err(FilesystemError::InvalidData(format!(
                    "'{new_name}': a directory name has no type"
                )));
            }
            format!("{stem}.DIR")
        } else {
            ods2_name(new_name)?
        };
        let mut recs = self.dir_load(dir)?;
        if recs.iter().any(|r| r.name == new.as_bytes()) {
            return Err(FilesystemError::AlreadyExists(new_name.into()));
        }
        let (r, v) = Self::dir_position(&recs, num)
            .ok_or_else(|| FilesystemError::NotFound(entry.path.clone()))?;
        let (version, fidb) = recs[r].versions.remove(v);
        let verlimit = recs[r].verlimit;
        if recs[r].versions.is_empty() {
            recs.remove(r);
        }
        let at = recs.partition_point(|x| x.name.as_slice() < new.as_bytes());
        recs.insert(
            at,
            RawRecord {
                name: new.as_bytes().to_vec(),
                verlimit,
                flags: 0,
                versions: vec![(version, fidb)],
            },
        );
        self.dir_store(dir, &recs)?;
        let mut h = self.raw_header(num)?;
        Self::set_ident_name(&mut h, &new, version);
        self.put_header(num, &mut h)
    }

    fn set_permissions(&mut self, entry: &FileEntry, mode: u32) -> Result<(), FilesystemError> {
        self.ensure_writable()?;
        let num = entry.location as u32;
        let mut h = self.raw_header(num)?;
        put16(&mut h, 0x40, unix_to_prot(mode));
        self.put_header(num, &mut h)
    }

    fn set_owner(&mut self, entry: &FileEntry, uid: u32, gid: u32) -> Result<(), FilesystemError> {
        self.ensure_writable()?;
        let num = entry.location as u32;
        let mut h = self.raw_header(num)?;
        put16(&mut h, 0x3C, uid as u16);
        put16(&mut h, 0x3E, gid as u16);
        self.put_header(num, &mut h)
    }

    /// Every change is written as it is made; nothing is cached.
    fn sync_metadata(&mut self) -> Result<(), FilesystemError> {
        self.reader.flush().map_err(FilesystemError::Io)
    }

    fn free_space(&mut self) -> Result<u64, FilesystemError> {
        Ok(self.free_bytes.unwrap_or(0))
    }
}

impl<R> OdsFilesystem<R> {
    /// The volume's default file protection (`hm2$w_fileprot`), or VMS's own default.
    fn default_prot(&self) -> u16 {
        match self.home.fileprot {
            0 => DEFAULT_PROT,
            p => p,
        }
    }
}

#[cfg(test)]
mod tests;
