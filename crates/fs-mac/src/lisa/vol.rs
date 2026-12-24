//! The Lisa File System's own structures: page labels in the three tag formats, the MDDF, the
//! allocation bitmap, the s-list, file leaders and maps, and the flat and B-tree catalogs.
//!
//! **Pages.** A file-system page is a disk block counted from the volume's first page (the block
//! holding the MDDF). DiskCopy images store blocks in page order; a raw ProFile dump stores them in
//! drive order behind the Lisa driver's 5:1 interleave. The mapping is checked against the absolute
//! page every ProFile / Widget label carries before anything is trusted.
//!
//! **Labels** (all big-endian; the logical 24-byte `pagelabel` squeezed per device):
//! - Sony / Twiggy, 12 bytes: version, status byte, volume, file ID, 16-bit relative page, then two
//!   words each carrying 5 bits of `dataused` above an 11-bit forward / backward link (0x7FF = none);
//!   the absolute page is not stored.
//! - ProFile, 20 bytes: version, status, volume, file ID, `dataused` (bit 15 = checksum present),
//!   24-bit absolute page, checksum byte, 16-bit relative page, 24-bit forward and backward links.
//! - Widget, 20 bytes: status and version high nibble, version low byte, file ID, `dataused`, then
//!   24-bit absolute, relative, forward and backward pages, volume, checksum.
//!
//! On both 20-byte formats the checksum makes the XOR of all 532 bytes zero. A file's data pages
//! carry its s-file number, its leader (and any map continuation) pages the negated number; every
//! page of a file carries the s-list entry's version.
//!
//! **Files.** The s-list (s-file 3) holds 14-byte entries `{leader page, first data page, LEOF,
//! version}`, 36 a page. The leader page holds the `hentry` (name, UID, dates, flags, parent
//! directory) at 0, the small map (`{pages, max index 9, extent count, 10 x {page, count}}`) at 128,
//! and the application label at 384. Extents are runs of physically consecutive pages.
//!
//! **Catalogs.** Versions 0x0e / 0x0f keep one flat, hashed table of 54-byte entries in s-file
//! `rootsnum`; 0x11 keeps a B+-tree of 2 KB nodes (four consecutive pages, file ID 4) keyed by
//! `(parent directory ID, upper-cased name)`, with file, folder and folder-thread records in the
//! leaves. Names are up to 32 bytes, matched without case.

use disk_core::filesystem::FilesystemError;

use super::{be16, be32, LisaFilesystem, SECTOR_SIZE};

/// The Lisa driver's 5:1 interleave within each group of 16 drive blocks.
const INTERLEAVE: [usize; 16] = [0, 5, 10, 15, 4, 9, 14, 3, 8, 13, 2, 7, 12, 1, 6, 11];
pub(crate) const NODE_BYTES: usize = 2048;
pub(crate) const KEY_LEN: usize = 36;
/// MDDF field offsets.
pub(crate) mod m {
    pub const FSVERSION: usize = 0x000;
    pub const LASTFSPAGE: usize = 0x074;
    pub const BITMAP_ADDR: usize = 0x088;
    pub const BITMAP_BYTES: usize = 0x090;
    pub const BITMAP_PAGES: usize = 0x092;
    pub const SLIST_ADDR: usize = 0x094;
    pub const SLIST_PACKING: usize = 0x098;
    pub const EMPTY_FILE: usize = 0x09E;
    pub const MAXFILES: usize = 0x0A0;
    pub const FILECOUNT: usize = 0x0B0;
    pub const FREESTART: usize = 0x0B2;
    pub const FREECOUNT: usize = 0x0BA;
    pub const ROOTSNUM: usize = 0x0BE;
    pub const ROOTMAXENTRIES: usize = 0x0C0;
    pub const FS_OVERHEAD: usize = 0x122;
    pub const ROOT_PAGE: usize = 0x12E;
    pub const TREE_DEPTH: usize = 0x132;
    pub const NODE_ID: usize = 0x134;
}

/// How a volume's blocks carry their 24-byte page label.
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub(crate) enum TagFmt {
    Sony,
    Profile,
    Widget,
}

/// The logical page label.
#[derive(Debug, Clone, Copy, Default, PartialEq, Eq)]
pub(crate) struct Label {
    pub version: u16,
    pub status: u8,
    pub volume: u8,
    pub fileid: i16,
    pub used: u16,
    pub abs: i32,
    pub rel: i32,
    pub fwd: i32,
    pub bkwd: i32,
}

fn s24(t: &[u8], o: usize) -> i32 {
    let v = (t[o] as i32) << 16 | (t[o + 1] as i32) << 8 | t[o + 2] as i32;
    if v & 0x80_0000 != 0 {
        v - 0x100_0000
    } else {
        v
    }
}

fn put24(t: &mut [u8], o: usize, v: i32) {
    let v = v as u32 & 0xFF_FFFF;
    t[o] = (v >> 16) as u8;
    t[o + 1] = (v >> 8) as u8;
    t[o + 2] = v as u8;
}

fn link11(w: u16) -> i32 {
    match w & 0x7FF {
        0x7FF => -1,
        v => v as i32,
    }
}

impl TagFmt {
    pub fn decode(self, t: &[u8], page: i32) -> Label {
        match self {
            TagFmt::Sony => {
                let (w8, w10) = (be16(t, 8), be16(t, 10));
                Label {
                    version: be16(t, 0),
                    status: t[2],
                    volume: t[3],
                    fileid: be16(t, 4) as i16,
                    used: (w8 >> 11) << 5 | w10 >> 11,
                    abs: page,
                    rel: be16(t, 6) as i16 as i32,
                    fwd: link11(w8),
                    bkwd: link11(w10),
                }
            }
            TagFmt::Profile => Label {
                version: be16(t, 0),
                status: t[2],
                volume: t[3],
                fileid: be16(t, 4) as i16,
                used: be16(t, 6) & 0x7FFF,
                abs: s24(t, 8),
                rel: be16(t, 12) as i32,
                fwd: s24(t, 14),
                bkwd: s24(t, 17),
            },
            TagFmt::Widget => Label {
                version: ((t[0] & 0x0F) as u16) << 8 | t[1] as u16,
                status: t[0] & 0xF0,
                volume: t[18],
                fileid: be16(t, 2) as i16,
                used: be16(t, 4) & 0x7FFF,
                abs: s24(t, 6),
                rel: s24(t, 9),
                fwd: s24(t, 12),
                bkwd: s24(t, 15),
            },
        }
    }

    /// A label for `data`, with the checksum the 20-byte formats carry.
    pub fn encode(self, l: &Label, data: &[u8], out: &mut [u8]) {
        out.fill(0);
        let link = |v: i32| if v < 0 { 0x7FF } else { v as u16 & 0x7FF };
        match self {
            TagFmt::Sony => {
                out[0..2].copy_from_slice(&l.version.to_be_bytes());
                out[2] = l.status;
                out[3] = l.volume;
                out[4..6].copy_from_slice(&(l.fileid as u16).to_be_bytes());
                out[6..8].copy_from_slice(&(l.rel as u16).to_be_bytes());
                let w8 = (l.used >> 5) << 11 | link(l.fwd);
                let w10 = (l.used & 0x1F) << 11 | link(l.bkwd);
                out[8..10].copy_from_slice(&w8.to_be_bytes());
                out[10..12].copy_from_slice(&w10.to_be_bytes());
                return;
            }
            TagFmt::Profile => {
                out[0..2].copy_from_slice(&l.version.to_be_bytes());
                out[2] = l.status;
                out[3] = l.volume;
                out[4..6].copy_from_slice(&(l.fileid as u16).to_be_bytes());
                out[6..8].copy_from_slice(&(l.used | 0x8000).to_be_bytes());
                put24(out, 8, l.abs);
                out[12..14].copy_from_slice(&(l.rel as u16).to_be_bytes());
                put24(out, 14, l.fwd);
                put24(out, 17, l.bkwd);
            }
            TagFmt::Widget => {
                out[0] = (l.status & 0xF0) | ((l.version >> 8) as u8 & 0x0F);
                out[1] = l.version as u8;
                out[2..4].copy_from_slice(&(l.fileid as u16).to_be_bytes());
                out[4..6].copy_from_slice(&(l.used | 0x8000).to_be_bytes());
                put24(out, 6, l.abs);
                put24(out, 9, l.rel);
                put24(out, 12, l.fwd);
                put24(out, 15, l.bkwd);
                out[18] = l.volume;
            }
        }
        let ck = if self == TagFmt::Profile { 11 } else { 19 };
        let x = data.iter().chain(out.iter()).fold(0u8, |a, &b| a ^ b);
        out[ck] = x;
    }
}

/// A free page's label.
pub(crate) fn free_label(page: i32) -> Label {
    Label {
        abs: page,
        fwd: -1,
        bkwd: -1,
        ..Label::default()
    }
}

/// Upper-case only `a`..`z`, as the Lisa does.
pub(crate) fn upshift(b: u8) -> u8 {
    if b.is_ascii_lowercase() {
        b - 32
    } else {
        b
    }
}

pub(crate) fn same_name(a: &str, b: &str) -> bool {
    a.len() == b.len()
        && a.bytes()
            .zip(b.bytes())
            .all(|(x, y)| upshift(x) == upshift(y))
}

/// A B-tree key: length byte, parent ID, name zero-padded to 32 bytes, terminator.
pub(crate) fn make_key(parent: u16, name: &str) -> [u8; KEY_LEN] {
    let mut k = [0u8; KEY_LEN];
    k[0] = KEY_LEN as u8;
    k[1..3].copy_from_slice(&parent.to_be_bytes());
    let n = name.len().min(32);
    k[3..3 + n].copy_from_slice(&name.as_bytes()[..n]);
    k
}

/// Key order: parent unsigned, then the name bytes upper-cased.
pub(crate) fn key_cmp(a: &[u8], b: &[u8]) -> std::cmp::Ordering {
    be16(a, 1).cmp(&be16(b, 1)).then_with(|| {
        a[3..KEY_LEN]
            .iter()
            .map(|&c| upshift(c))
            .cmp(b[3..KEY_LEN].iter().map(|&c| upshift(c)))
    })
}

/// The flat catalog's hash of a name, from 0 to `entries - 1`.
pub(crate) fn flat_hash(name: &str, entries: usize) -> usize {
    let u: Vec<i32> = name.bytes().map(|c| upshift(c) as i32).collect();
    let l = u.len();
    if l == 0 || entries == 0 {
        return 0;
    }
    let mut t = u[0] * (u[l - 1] + 1);
    if l > 2 {
        for m in (1..=l - 2).rev() {
            t += u[m] * (u[m + 1] + 1);
        }
    }
    (t.unsigned_abs() as usize) % entries
}

/// A file as its catalog and s-list see it.
#[derive(Debug, Clone)]
pub(crate) struct CatFile {
    pub parent: u16,
    pub name: String,
    pub sfile: u16,
    pub size: u64,
    pub dtm: u32,
}

/// A folder (0x11 only).
#[derive(Debug, Clone)]
pub(crate) struct CatDir {
    pub id: u16,
    pub parent: u16,
    pub name: String,
}

/// One s-list entry.
#[derive(Debug, Clone, Copy, Default)]
pub(crate) struct SEntry {
    pub hint: i32,
    pub fileaddr: i32,
    pub size: i32,
    pub version: u16,
}

/// What is known about the volume beyond its tags.
pub(crate) struct Vol {
    pub fmt: TagFmt,
    /// Logical block of page 0.
    pub start: usize,
    pub interleaved: bool,
    pub mddf: Vec<u8>,
    pub files: Vec<CatFile>,
    pub dirs: Vec<CatDir>,
}

impl Vol {
    pub fn version(&self) -> u16 {
        be16(&self.mddf, m::FSVERSION)
    }

    pub fn i32(&self, o: usize) -> i32 {
        be32(&self.mddf, o) as i32
    }

    pub fn i16(&self, o: usize) -> i16 {
        be16(&self.mddf, o) as i16
    }

    pub fn set32(&mut self, o: usize, v: i32) {
        self.mddf[o..o + 4].copy_from_slice(&v.to_be_bytes());
    }

    pub fn set16(&mut self, o: usize, v: i16) {
        self.mddf[o..o + 2].copy_from_slice(&v.to_be_bytes());
    }

    pub fn flat(&self) -> bool {
        self.version() <= 0x0f
    }
}

impl LisaFilesystem {
    /// Image block of file-system page `p`.
    pub(crate) fn page_block(&self, p: i32) -> Option<usize> {
        let v = self.vol.as_ref()?;
        map_block(v.start, v.interleaved, self.geo.numblocks, p)
    }

    pub(crate) fn read_page(
        &mut self,
        p: i32,
    ) -> Result<([u8; SECTOR_SIZE], Label), FilesystemError> {
        let b = self.page_block(p).ok_or_else(|| {
            FilesystemError::InvalidData(format!("page {p} is outside the volume"))
        })?;
        let mut d = [0u8; SECTOR_SIZE];
        self.read_block(b, &mut d)?;
        let fmt = self.vol.as_ref().expect("mapped above").fmt;
        let ts = self.geo.tag_size;
        Ok((d, fmt.decode(&self.tags[b * ts..(b + 1) * ts], p)))
    }

    /// Parse the volume structurally; `None` when anything doesn't add up (the tag view is kept).
    pub(crate) fn load_vol(&mut self) -> Option<Vol> {
        let ts = self.geo.tag_size;
        let fmt = if ts == super::FLOPPY_TAG {
            TagFmt::Sony
        } else if (0..self.geo.numblocks)
            .any(|n| be16(&self.tags, n * ts + 4) == 1 && be16(&self.tags, n * ts + 12) == 0)
        {
            TagFmt::Profile
        } else {
            TagFmt::Widget
        };
        // Page 0: the lowest block labelled MDDF, relative page 0, with a known version.
        let mut mddf_block = None;
        for n in 0..self.geo.numblocks {
            let l = fmt.decode(&self.tags[n * ts..(n + 1) * ts], 0);
            if l.fileid == 1 && l.rel == 0 && (fmt == TagFmt::Sony || l.abs == 0) {
                let mut d = [0u8; SECTOR_SIZE];
                self.read_block(n, &mut d).ok()?;
                if super::is_valid_fsversion(be16(&d, 0))
                    && be16(&d, 0x7C) == 536
                    && be16(&d, 0x7E) == 512
                {
                    mddf_block = Some((n, d));
                    break;
                }
            }
        }
        let (mb, md) = mddf_block?;
        let raw = matches!(
            self.geo.container,
            super::LisaContainer::ProfileTagFirst | super::LisaContainer::ProfileDataFirst
        );
        let interleaved = raw;
        let start = if interleaved {
            unmap_block(mb, self.geo.numblocks)?
        } else {
            mb
        };
        let vol = Vol {
            fmt,
            start,
            interleaved,
            mddf: md.to_vec(),
            files: Vec::new(),
            dirs: Vec::new(),
        };
        // The 20-byte labels name their own page: the mapping must agree with every one in use.
        if fmt != TagFmt::Sony {
            let last = vol.i32(m::LASTFSPAGE);
            for p in (0..=last).step_by(7) {
                let b = map_block(start, interleaved, self.geo.numblocks, p)?;
                let l = fmt.decode(&self.tags[b * ts..(b + 1) * ts], p);
                if l.fileid != 0 && l.abs != p {
                    return None;
                }
            }
        }
        self.vol = Some(vol);
        let ok = self.load_catalog().ok();
        let mut vol = self.vol.take()?;
        let (files, dirs) = ok?;
        vol.files = files;
        vol.dirs = dirs;
        Some(vol)
    }

    pub(crate) fn sentry(&mut self, s: u16) -> Result<SEntry, FilesystemError> {
        let (addr, pack) = {
            let v = self.vol.as_ref().expect("volume loaded");
            (v.i32(m::SLIST_ADDR), v.i16(m::SLIST_PACKING).max(1) as i32)
        };
        let (d, _) = self.read_page(addr + s as i32 / pack)?;
        let o = (s as i32 % pack) as usize * 14;
        Ok(SEntry {
            hint: be32(&d, o) as i32,
            fileaddr: be32(&d, o + 4) as i32,
            size: be32(&d, o + 8) as i32,
            version: be16(&d, o + 12),
        })
    }

    /// A file's data pages in relative order, from its leader's small map and any map pages.
    pub(crate) fn file_pages(&mut self, e: &SEntry) -> Result<Vec<i32>, FilesystemError> {
        let mut pages = Vec::new();
        let (lead, lab) = self.read_page(e.hint)?;
        let mut maps = vec![(lead, 128usize)];
        let mut next = lab.fwd;
        let mut guard = 0;
        while next >= 0 && guard < 64 {
            let (d, l) = self.read_page(next)?;
            maps.push((d, 0));
            next = l.fwd;
            guard += 1;
        }
        for (d, at) in maps {
            let count = be16(&d, at + 6) as usize;
            for i in 0..count.min(84) {
                let o = at + 8 + i * 6;
                if o + 6 > SECTOR_SIZE {
                    break;
                }
                let first = be32(&d, o) as i32;
                let n = be16(&d, o + 4) as i32;
                pages.extend(first..first + n);
            }
        }
        Ok(pages)
    }

    /// Flat: the root catalog's bytes; B-tree: nothing (see `tree_leaves`).
    pub(crate) fn flat_catalog(&mut self) -> Result<(SEntry, Vec<i32>, Vec<u8>), FilesystemError> {
        let root = self.vol.as_ref().expect("volume loaded").i16(m::ROOTSNUM) as u16;
        let e = self.sentry(root)?;
        let pages = self.file_pages(&e)?;
        let mut bytes = Vec::with_capacity(pages.len() * SECTOR_SIZE);
        for &p in &pages {
            bytes.extend_from_slice(&self.read_page(p)?.0);
        }
        Ok((e, pages, bytes))
    }

    /// A B-tree node's 2 KB.
    pub(crate) fn read_node(&mut self, page: i32) -> Result<Vec<u8>, FilesystemError> {
        let mut n = Vec::with_capacity(NODE_BYTES);
        for i in 0..4 {
            n.extend_from_slice(&self.read_page(page + i)?.0);
        }
        Ok(n)
    }

    /// Every leaf record of the tree in key order, and every node page of the tree.
    pub(crate) fn tree_records(&mut self) -> Result<(Vec<Vec<u8>>, Vec<i32>), FilesystemError> {
        let (root, depth) = {
            let v = self.vol.as_ref().expect("volume loaded");
            (v.i32(m::ROOT_PAGE), v.i16(m::TREE_DEPTH))
        };
        let mut recs = Vec::new();
        let mut nodes = Vec::new();
        if root < 0 || depth <= 0 {
            return Ok((recs, nodes));
        }
        let mut level = vec![root];
        for d in 1..=depth {
            let mut next = Vec::new();
            for &p in &level {
                if nodes.contains(&p) || nodes.len() > 4096 {
                    return Err(FilesystemError::InvalidData("catalog tree loops".into()));
                }
                nodes.push(p);
                let n = self.read_node(p)?;
                let nk = be16(&n, 2036) as usize;
                let kind = n[2046];
                if nk > 400 || (kind == 0) != (d == depth) {
                    return Err(FilesystemError::InvalidData(format!(
                        "catalog node {p} is malformed"
                    )));
                }
                for i in 0..nk {
                    let a = be16(&n, 2034 - 2 * i) as usize;
                    let b = be16(&n, 2034 - 2 * (i + 1)) as usize;
                    if a >= b || b > 2034 - 2 * nk {
                        return Err(FilesystemError::InvalidData(format!(
                            "catalog node {p} has a bad record table"
                        )));
                    }
                    let r = n[a..b].to_vec();
                    if kind == 0 {
                        recs.push(r);
                    } else if r.len() >= 4 + KEY_LEN {
                        next.push(be32(&r, 0) as i32);
                    }
                }
            }
            level = next;
        }
        Ok((recs, nodes))
    }

    fn load_catalog(&mut self) -> Result<(Vec<CatFile>, Vec<CatDir>), FilesystemError> {
        let flat = self.vol.as_ref().expect("volume loaded").flat();
        let mut files = Vec::new();
        let mut dirs = Vec::new();
        if flat {
            let (_, _, bytes) = self.flat_catalog()?;
            let entries = self
                .vol
                .as_ref()
                .expect("loaded")
                .i16(m::ROOTMAXENTRIES)
                .max(0) as usize;
            for i in 0..entries.min(bytes.len() / 54) {
                let e = &bytes[i * 54..i * 54 + 54];
                if e[34] != 3 {
                    continue;
                }
                let len = (e[0] as usize).min(32);
                let name = String::from_utf8_lossy(&e[1..1 + len]).into_owned();
                files.push((0u16, name, be16(e, 36)));
            }
        } else {
            let (recs, _) = self.tree_records()?;
            for r in recs {
                if r.len() < 40 {
                    continue;
                }
                let parent = be16(&r, 1);
                let nlen = r[3..35].iter().position(|&c| c == 0).unwrap_or(32);
                let name = String::from_utf8_lossy(&r[3..3 + nlen]).into_owned();
                match r[36] {
                    3 if r.len() >= 64 => files.push((parent, name, be16(&r, 38))),
                    1 if r.len() >= 48 => dirs.push(CatDir {
                        id: be16(&r, 38),
                        parent,
                        name,
                    }),
                    _ => {}
                }
            }
        }
        let mut out = Vec::new();
        for (parent, name, sfile) in files {
            let e = self.sentry(sfile)?;
            if e.hint <= 0 {
                return Err(FilesystemError::InvalidData(format!(
                    "catalog names s-file {sfile}, which is free"
                )));
            }
            let (lead, _) = self.read_page(e.hint)?;
            out.push(CatFile {
                parent,
                name,
                sfile,
                size: e.size.max(0) as u64,
                dtm: be32(&lead, 0x36),
            });
        }
        Ok((out, dirs))
    }
}

/// Image block of page `p`, through the interleave when the image is in drive order.
pub(crate) fn map_block(
    start: usize,
    interleaved: bool,
    numblocks: usize,
    p: i32,
) -> Option<usize> {
    if p < 0 {
        return None;
    }
    let l = start + p as usize;
    let full = numblocks - numblocks % 16;
    let b = if interleaved && l < full {
        16 * (l / 16) + INTERLEAVE[l % 16]
    } else {
        l
    };
    (b < numblocks).then_some(b)
}

/// The logical block stored at drive block `b`.
fn unmap_block(b: usize, numblocks: usize) -> Option<usize> {
    let full = numblocks - numblocks % 16;
    if b >= full {
        return Some(b);
    }
    let pos = INTERLEAVE.iter().position(|&t| t == b % 16)?;
    Some(16 * (b / 16) + pos)
}
