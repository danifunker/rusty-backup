//! Growing an AIX JFS volume: new allocation groups at its end, as `chfs` adds them.
//!
//! A new group's inode table is zeroed and reserved in the disk map; every other bit of it is
//! free. Each map page's header keeps, per group, its free count (`u16` at 48) and a 4-ary
//! max-tree at 160 (levels of 4, 16, 64 and 256 nodes) whose leaves describe 64 bits each:
//! version 0 stores the longest free run inside any one byte in unary (`0xff00 >> n`), version
//! 1 the longest free run in the 64 bits as a count. Slots past a page's last group are all set.
//! Version 0 pages carry their header first (bitmaps at 512); version 1 keeps a control page of
//! eight 512-byte headers before every eight bitmap pages (bitmaps at 0 and 2048).
//!
//! The maps grow by pages taken right after the first new group's inode table. A map file past
//! eight pages is addressed through one indirect page listing every page (the eight direct words
//! stay filled); going indirect takes the first free slot of `.indirect`'s table (its second page,
//! from word 65) as `0x80000000 | address`, and the inode keeps that slot before the address, as
//! AIX 4.3.3's `chfs` does. Checked against `chfs`: its maps and headers come out the same.

use std::io::{Read, Seek, SeekFrom, Write};

use super::{bad, be32, open, read_at, Map, Volume, ADDR, AG0_INODES, INODE, PAGE};
use super::{MAP_DISK, MAP_INODES, SB, SB_COPY};
use disk_core::filesystem::FilesystemError;

const TREE: usize = 160;
const AGFREE: usize = 48;

/// What a grow can do: groups now, the most this map layout reaches, and bytes a group.
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub struct Jfs1Grow {
    pub ags: u64,
    pub max_ags: u64,
    pub ag_bytes: u64,
}

impl Map {
    fn capacity(&self) -> u64 {
        match self.version {
            0 => (PAGE - 512) * 8 / 2 / self.per_ag,
            _ => PAGE * 8 / 2 / self.per_ag,
        }
    }

    /// File pages that hold `bitmaps` bitmap pages.
    fn file_pages_for(&self, bitmaps: u64) -> u64 {
        match self.version {
            0 => bitmaps,
            _ => bitmaps + bitmaps.div_ceil(8),
        }
    }

    /// `(file page, byte)` of bitmap page `b`'s header, and its file page.
    fn place(&self, b: u64) -> ((usize, usize), usize) {
        match self.version {
            0 => ((b as usize, 0), b as usize),
            _ => (
                ((b / 8 * 9) as usize, (b % 8) as usize * 512),
                (b + b / 8 + 1) as usize,
            ),
        }
    }

    /// Offsets in a bitmap's page of its working and persistent bitmaps.
    fn maps_at(&self) -> (usize, usize) {
        match self.version {
            0 => (512, 512 + (self.capacity() * self.per_ag / 8) as usize),
            _ => (0, (PAGE / 2) as usize),
        }
    }

    /// The most groups this map reaches without changing how its file is addressed.
    fn max_groups(&self) -> u64 {
        // One indirect page addresses 1024 pages; a direct file goes indirect on the way.
        let limit = 1024;
        let mut b = 0;
        while self.file_pages_for(b + 1) <= limit {
            b += 1;
        }
        b * self.capacity()
    }
}

/// The header tree for `bits`, the working bitmap of a page's groups.
fn tree(bits: &[u8], version: u32) -> [u8; 340] {
    let leaves: Vec<u8> = bits
        .chunks(8)
        .map(|c| match version {
            0 => {
                let n = c.iter().map(|b| run_in(&[*b])).max().unwrap_or(0);
                (0xff00u32 >> n) as u8
            }
            _ => run_in(c) as u8,
        })
        .collect();
    let mut levels = vec![leaves];
    while levels.len() < 4 {
        let up: Vec<u8> = levels[levels.len() - 1]
            .chunks(4)
            .map(|c| c.iter().copied().max().unwrap_or(0))
            .collect();
        levels.push(up);
    }
    let mut out = [0u8; 340];
    for (l, at) in levels.iter().zip([84usize, 20, 4, 0]) {
        let n = l.len().min(match at {
            84 => 256,
            20 => 64,
            4 => 16,
            _ => 4,
        });
        out[at..at + n].copy_from_slice(&l[..n]);
    }
    out
}

/// The longest run of clear bits in `bytes`, MSB first.
fn run_in(bytes: &[u8]) -> u32 {
    let (mut best, mut cur) = (0, 0);
    for b in bytes {
        for i in 0..8 {
            if b & (0x80 >> i) == 0 {
                cur += 1;
                best = best.max(cur);
            } else {
                cur = 0;
            }
        }
    }
    best
}

fn get_bit(d: &[u8], at: usize, i: u64) -> bool {
    d[at + (i / 8) as usize] & (0x80 >> (i % 8)) != 0
}

fn set_bit(d: &mut [u8], at: usize, i: u64, v: bool) {
    let m = 0x80u8 >> (i % 8);
    let b = &mut d[at + (i / 8) as usize];
    *b = if v { *b | m } else { *b & !m };
}

impl Volume {
    fn grow_info(&self) -> Jfs1Grow {
        let ags = self.disk.groups;
        Jfs1Grow {
            ags,
            max_ags: self
                .inodes
                .max_groups()
                .min(self.disk.max_groups())
                .max(ags),
            ag_bytes: self.g.ag_frags * self.g.frag,
        }
    }
}

/// How far the JFS volume at `base` can grow in place.
pub fn grow_info<R: Read + Seek>(r: &mut R, base: u64) -> Result<Jfs1Grow, FilesystemError> {
    Ok(open(r, base)?.grow_info())
}

/// Grow the JFS volume at `base` to `new_ags` allocation groups; the space must already be there.
pub fn grow<F: Read + Write + Seek>(
    f: &mut F,
    base: u64,
    new_ags: u64,
) -> Result<(), FilesystemError> {
    let mut v = open(f, base)?;
    let info = v.grow_info();
    if new_ags <= info.ags || new_ags > info.max_ags {
        return Err(FilesystemError::Unsupported(format!(
            "AIX JFS grows from {} to {} groups here (more takes chfs in AIX)",
            info.ags, info.max_ags
        )));
    }
    let g = &v.g;
    let fpp = PAGE / g.frag;
    let table_frags = (g.inodes_per_ag * INODE).div_ceil(g.frag);
    for m in [&v.inodes, &v.disk] {
        check_pages(m)?;
    }
    // New map pages go right after the first new group's inode table.
    let first = info.ags * g.ag_frags + table_frags;
    let mut next = first;
    let mut added: [Vec<u64>; 2] = [Vec::new(), Vec::new()];
    let mut roots: [Option<u64>; 2] = [None, None];
    for (k, m) in [&v.inodes, &v.disk].into_iter().enumerate() {
        let need = m.file_pages_for(new_ags.div_ceil(m.capacity()));
        // A file outgrowing its eight direct pages gets an indirect page, as AIX allocates it.
        if m.pages.len() <= 8 && need > 8 {
            roots[k] = Some(next);
            next += fpp;
        }
        for _ in m.pages.len() as u64..need {
            added[k].push(next);
            next += fpp;
        }
    }
    if next > (info.ags + 1) * g.ag_frags {
        return Err(bad("the new map pages do not fit the first new group"));
    }
    let ag_frags = g.ag_frags;
    for (k, m) in [&mut v.inodes, &mut v.disk].into_iter().enumerate() {
        m.data
            .resize(m.data.len() + added[k].len() * PAGE as usize, 0);
        let disk = k == 1;
        let old_groups = m.groups;
        let cap = m.capacity();
        let (wm, pm) = m.maps_at();
        let template = m.data[0..512].to_vec();
        let mut gained = 0u64;
        for b in (old_groups / cap)..new_ags.div_ceil(cap) {
            let ((hp, ho), bp) = m.place(b);
            let at = bp * PAGE as usize;
            let in_page = (new_ags - b * cap).min(cap);
            for slot in 0..cap {
                let grp = b * cap + slot;
                if grp < old_groups {
                    continue;
                }
                for i in 0..m.per_ag {
                    let used = match (grp < new_ags, disk) {
                        (false, _) => true,
                        (true, false) => false,
                        (true, true) => {
                            let fr = grp * ag_frags + i;
                            i < table_frags || (fr >= first && fr < next)
                        }
                    };
                    if grp < new_ags && !used {
                        gained += 1;
                    }
                    let bit = slot * m.per_ag + i;
                    set_bit(&mut m.data, at + wm, bit, used);
                    set_bit(&mut m.data, at + pm, bit, used);
                }
            }
            let h = hp * PAGE as usize + ho;
            if m.data[h + 8..h + 12] == [0; 4] {
                for r in [8..12usize, 28..40] {
                    m.data[h + r.start..h + r.end].copy_from_slice(&template[r]);
                }
            }
            m.data[h + 12..h + 16].copy_from_slice(&(in_page as u32).to_be_bytes());
            let bits = (in_page * m.per_ag / 8) as usize;
            for slot in 0..cap as usize {
                let free = match (slot as u64) < in_page {
                    true => (0..m.per_ag)
                        .filter(|&i| !get_bit(&m.data, at + wm, slot as u64 * m.per_ag + i))
                        .count() as u16,
                    false => 0,
                };
                m.data[h + AGFREE + slot * 2..h + AGFREE + slot * 2 + 2]
                    .copy_from_slice(&free.to_be_bytes());
            }
            let t = tree(&m.data[at + wm..at + wm + bits], m.version);
            m.data[h + TREE..h + TREE + 340].copy_from_slice(&t);
        }
        let size = (new_ags * m.per_ag) as u32;
        m.data[0..4].copy_from_slice(&size.to_be_bytes());
        m.data[4..8].copy_from_slice(&((m.free + gained) as u32).to_be_bytes());
        m.data[16..20].copy_from_slice(&(new_ags as u32).to_be_bytes());
    }
    // Writes: the new groups' inode tables, the map pages, the map files' addresses, the size.
    let zero = vec![0u8; PAGE as usize];
    for ag in info.ags..new_ags {
        let at = ag * v.g.ag_frags * v.g.frag;
        let len = table_frags * v.g.frag;
        let mut done = 0;
        while done < len {
            let n = (len - done).min(PAGE);
            write_at(f, base + at + done, &zero[..n as usize])?;
            done += n;
        }
    }
    for (k, (m, ino)) in [(&v.inodes, MAP_INODES), (&v.disk, MAP_DISK)]
        .into_iter()
        .enumerate()
    {
        let mut pages = m.pages.clone();
        pages.extend(added[k].iter().map(|fr| fr * v.g.frag));
        for (i, p) in pages.iter().enumerate() {
            let page = &m.data[i * PAGE as usize..(i + 1) * PAGE as usize];
            write_at(f, base + p, page)?;
        }
        if added[k].is_empty() {
            continue;
        }
        let iat = base + AG0_INODES + ino as u64 * INODE;
        let mut raw = [0u8; INODE as usize];
        read_at(f, iat, &mut raw)?;
        raw[20..24].copy_from_slice(&((pages.len() as u64 * PAGE) as u32).to_be_bytes());
        let blocks = be32(&raw, 24) as u64 + added[k].len() as u64 * fpp;
        raw[24..28].copy_from_slice(&(blocks as u32).to_be_bytes());
        let old = m.pages.len();
        if let Some(root) = roots[k] {
            for (i, p) in pages.iter().enumerate().take(8).skip(old) {
                let o = 80 + i * 4;
                raw[o..o + 4].copy_from_slice(&((p / v.g.frag) as u32).to_be_bytes());
            }
            let mut table = vec![0u8; PAGE as usize];
            for (i, p) in pages.iter().enumerate() {
                table[i * 4..i * 4 + 4].copy_from_slice(&((p / v.g.frag) as u32).to_be_bytes());
            }
            write_at(f, base + root * v.g.frag, &table)?;
            let slot = take_indirect_slot(f, base, &v, root)?;
            raw[80 + 32..80 + 36].copy_from_slice(&slot.to_be_bytes());
            raw[80 + 36..80 + 40].copy_from_slice(&(root as u32).to_be_bytes());
        } else if pages.len() <= 8 {
            for (i, fr) in added[k].iter().enumerate() {
                let o = 80 + (old + i) * 4;
                raw[o..o + 4].copy_from_slice(&(*fr as u32).to_be_bytes());
            }
        } else {
            let root = (be32(&raw, 80 + 36) & ADDR) as u64 * v.g.frag;
            for (i, fr) in added[k].iter().enumerate() {
                write_at(
                    f,
                    base + root + ((old + i) * 4) as u64,
                    &(*fr as u32).to_be_bytes(),
                )?;
            }
        }
        write_at(f, iat, &raw)?;
    }
    let sectors = (new_ags * info.ag_bytes / 512) as u32;
    for at in [SB, SB_COPY] {
        write_at(f, base + at + 16, &sectors.to_be_bytes())?;
    }
    f.flush()?;
    Ok(())
}

/// The first free slot of `.indirect`'s table (its second page, from word 65), which now names the
/// indirect page at fragment `root`; AIX stores the slot as the inode's word after the direct ones.
fn take_indirect_slot<F: Read + Write + Seek>(
    f: &mut F,
    base: u64,
    v: &Volume,
    root: u64,
) -> Result<u32, FilesystemError> {
    let pages = super::file_pages(f, base, &v.g, 4)?;
    let at = *pages
        .get(1)
        .ok_or_else(|| bad(".indirect has no slot table"))?;
    let mut table = vec![0u8; PAGE as usize];
    read_at(f, base + at, &mut table)?;
    let slot = (65..1024)
        .find(|&i| be32(&table, i * 4) & 0x8000_0000 == 0)
        .ok_or_else(|| bad(".indirect has no free slot"))?;
    let word = 0x8000_0000 | root as u32;
    write_at(f, base + at + slot as u64 * 4, &word.to_be_bytes())?;
    Ok(slot as u32)
}

/// Every page's tree and free counts must be what its bitmap gives, or the volume is refused.
fn check_pages(m: &Map) -> Result<(), FilesystemError> {
    let cap = m.capacity();
    let (wm, _) = m.maps_at();
    for b in 0..m.groups.div_ceil(cap) {
        let ((hp, ho), bp) = m.place(b);
        let h = hp * PAGE as usize + ho;
        let at = bp * PAGE as usize;
        let in_page = be32(&m.data, h + 12) as u64;
        // Groups sit at `page * cap + slot`, so every page but the last must be full.
        let expect = (m.groups - b * cap).min(cap);
        if in_page != expect || at + PAGE as usize > m.data.len() {
            return Err(bad("a map page's group count is out of range"));
        }
        let bits = (in_page * m.per_ag / 8) as usize;
        if tree(&m.data[at + wm..at + wm + bits], m.version)[..] != m.data[h + TREE..h + TREE + 340]
        {
            return Err(bad(format!(
                "map page {b}'s summary tree is not what its bitmap gives (run fsck in AIX)"
            )));
        }
    }
    Ok(())
}

fn write_at<F: Write + Seek>(f: &mut F, at: u64, data: &[u8]) -> Result<(), FilesystemError> {
    f.seek(SeekFrom::Start(at))?;
    f.write_all(data)?;
    Ok(())
}
