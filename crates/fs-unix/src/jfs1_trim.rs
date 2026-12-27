//! Trimming an AIX JFS volume: whole allocation groups come off its end.
//!
//! AIX cannot shrink a JFS filesystem, but one that was made big and left mostly empty keeps its
//! data and inodes in the first allocation groups: every later group holds only its own inode
//! table, reserved in the disk map whether used or not. Trimming drops those groups without moving
//! anything. It rewrites only the superblock's size (both copies) and the global header of the two
//! maps (`.inodemap`, inode 5, and `.diskmap`, inode 6): map size, free count, group count. The
//! cut lands on a map-page boundary, so no page's own summary changes.
//!
//! A map's first 64 bytes: map size in bits at 0, free bits at 4, bits per group at 8, groups per
//! page at 12, total groups at 16, last allocation at 20, map type at 24, version at 36. Version 0
//! (an extended `/usr`) repeats a 512-byte header on every page, its working bitmap right after;
//! version 1 is a control page then 8 bitmap pages, working bitmap first in each.
//!
//! Checked on AIX 4.3.3 on the MiSTer RS/6000 7248 core: `/` trimmed from 1016 to 128 MiB and
//! `/usr` from 2344 to 784 MiB pass `fsck`, read back every file, and grow again with `chfs`.

use std::io::{Read, Seek, SeekFrom, Write};

use disk_core::filesystem::FilesystemError;

const SB: u64 = 4096;
const SB_COPY: u64 = 31 * 4096;
const PAGE: u64 = 4096;
const AG0_INODES: u64 = 32 * 4096;
const INODE: u64 = 128;
const MAP_INODES: u32 = 5;
const MAP_DISK: u32 = 6;
const ADDR: u32 = 0x0FFF_FFFF;

/// What a trim can do: the groups now, the fewest it can keep, and the step a cut must land on.
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub struct Jfs1Trim {
    pub ags: u64,
    pub min_ags: u64,
    /// A cut keeps a whole number of this many groups: both maps' pages end there.
    pub step: u64,
    pub ag_bytes: u64,
}

struct Geometry {
    frag: u64,
    ag_frags: u64,
    inodes_per_ag: u64,
}

struct Map {
    pages: Vec<u64>,
    data: Vec<u8>,
    size: u64,
    free: u64,
    per_ag: u64,
    ags_per_page: u64,
    groups: u64,
    version: u32,
}

fn bad(m: impl Into<String>) -> FilesystemError {
    FilesystemError::Parse(format!("AIX JFS: {}", m.into()))
}

fn be32(b: &[u8], o: usize) -> u32 {
    u32::from_be_bytes([b[o], b[o + 1], b[o + 2], b[o + 3]])
}

fn read_at<R: Read + Seek>(r: &mut R, at: u64, buf: &mut [u8]) -> Result<(), FilesystemError> {
    r.seek(SeekFrom::Start(at))?;
    r.read_exact(buf)?;
    Ok(())
}

fn geometry<R: Read + Seek>(r: &mut R, base: u64) -> Result<Geometry, FilesystemError> {
    let mut sb = [0u8; 64];
    read_at(r, base + SB, &mut sb)?;
    let ag_frags = be32(&sb, 8) as u64;
    let (frag, inodes_per_ag) = match be32(&sb, 0) {
        crate::jfs1::JFS1_MAGIC_V3P => (be32(&sb, 52) as u64, be32(&sb, 56) as u64),
        crate::jfs1::JFS1_MAGIC_V3 => (4096, ag_frags),
        _ => return Err(bad("no JFS superblock")),
    };
    if !matches!(frag, 512 | 1024 | 2048 | 4096) || ag_frags == 0 || inodes_per_ag == 0 {
        return Err(bad("implausible geometry"));
    }
    Ok(Geometry {
        frag,
        ag_frags,
        inodes_per_ag,
    })
}

/// The byte offsets of a reserved file's pages, in order.
fn file_pages<R: Read + Seek>(
    r: &mut R,
    base: u64,
    g: &Geometry,
    ino: u32,
) -> Result<Vec<u64>, FilesystemError> {
    let mut b = [0u8; INODE as usize];
    read_at(r, base + AG0_INODES + ino as u64 * INODE, &mut b)?;
    let size = be32(&b, 20) as u64;
    let area = &b[80..128];
    let n = size.div_ceil(PAGE);
    let addr = |a: u32| (a & ADDR) as u64 * g.frag;
    let mut out = Vec::with_capacity(n as usize);
    for p in 0..n {
        let a = if n <= 8 {
            be32(area, p as usize * 4)
        } else {
            let mut w = [0u8; 4];
            let root = addr(be32(area, 36));
            if n <= 1024 {
                read_at(r, base + root + p * 4, &mut w)?;
            } else {
                read_at(r, base + root + ((p / 1024) * 2 + 1) * 4, &mut w)?;
                read_at(
                    r,
                    base + addr(u32::from_be_bytes(w)) + (p % 1024) * 4,
                    &mut w,
                )?;
            }
            u32::from_be_bytes(w)
        };
        if a & ADDR == 0 {
            return Err(bad(format!("reserved inode {ino} has a hole")));
        }
        out.push(addr(a));
    }
    Ok(out)
}

impl Map {
    fn read<R: Read + Seek>(
        r: &mut R,
        base: u64,
        g: &Geometry,
        ino: u32,
    ) -> Result<Self, FilesystemError> {
        let pages = file_pages(r, base, g, ino)?;
        let mut data = vec![0u8; pages.len() * PAGE as usize];
        for (i, &p) in pages.iter().enumerate() {
            read_at(
                r,
                base + p,
                &mut data[i * PAGE as usize..(i + 1) * PAGE as usize],
            )?;
        }
        if data.len() < 64 {
            return Err(bad(format!("map inode {ino} is empty")));
        }
        let m = Map {
            size: be32(&data, 0) as u64,
            free: be32(&data, 4) as u64,
            per_ag: be32(&data, 8) as u64,
            ags_per_page: be32(&data, 12) as u64,
            groups: be32(&data, 16) as u64,
            version: be32(&data, 36),
            pages,
            data,
        };
        let bits = m.per_ag * m.ags_per_page;
        let fits = match m.version {
            0 => 512 + bits / 4 <= PAGE,
            1 => bits / 4 <= PAGE,
            _ => false,
        };
        if m.per_ag == 0 || m.ags_per_page == 0 || !fits || m.size != m.per_ag * m.groups {
            return Err(bad(format!(
                "map inode {ino} has a layout this does not know"
            )));
        }
        Ok(m)
    }

    /// Whether item `i` is in use in the working bitmap.
    fn used(&self, i: u64) -> Option<bool> {
        let per = self.per_ag * self.ags_per_page;
        let (page, bit) = (i / per, i % per);
        let (at, start) = match self.version {
            0 => (page, 512),
            _ => (page + page / 8 + 1, 0),
        };
        let byte = (at * PAGE) as usize + start + (bit / 8) as usize;
        self.data.get(byte).map(|b| (b >> (7 - bit % 8)) & 1 == 1)
    }

    /// The last group holding a used item that `skip` does not excuse.
    fn last_group(&self, skip: &dyn Fn(u64) -> bool) -> Result<u64, FilesystemError> {
        let mut last = 0;
        for i in 0..self.size {
            match self.used(i) {
                Some(true) if !skip(i) => last = i / self.per_ag,
                Some(_) => {}
                None => return Err(bad("a map is shorter than its size")),
            }
        }
        Ok(last)
    }
}

fn gcd(a: u64, b: u64) -> u64 {
    if b == 0 {
        a
    } else {
        gcd(b, a % b)
    }
}

struct Volume {
    g: Geometry,
    inodes: Map,
    disk: Map,
}

fn open<R: Read + Seek>(r: &mut R, base: u64) -> Result<Volume, FilesystemError> {
    let g = geometry(r, base)?;
    let inodes = Map::read(r, base, &g, MAP_INODES)?;
    let disk = Map::read(r, base, &g, MAP_DISK)?;
    if inodes.groups != disk.groups || disk.per_ag != g.ag_frags {
        return Err(bad("the inode and disk maps disagree on the groups"));
    }
    Ok(Volume { g, inodes, disk })
}

impl Volume {
    fn info<R: Read + Seek>(&self, r: &mut R, base: u64) -> Result<Jfs1Trim, FilesystemError> {
        let g = &self.g;
        let ag_bytes = g.ag_frags * g.frag;
        let table = g.inodes_per_ag * INODE;
        // Every group reserves its inode table in the disk map, used or not.
        let in_table = |f: u64| {
            let (ag, at) = (f / g.ag_frags, f * g.frag);
            let start = if ag == 0 { AG0_INODES } else { ag * ag_bytes };
            at >= start && at < start + table
        };
        let mut last = self.inodes.last_group(&|_| false)?;
        last = last.max(self.disk.last_group(&in_table)?);
        for ino in [1u32, 4, MAP_INODES, MAP_DISK] {
            for p in file_pages(r, base, g, ino)? {
                last = last.max(p / ag_bytes);
            }
        }
        let (a, b) = (self.inodes.ags_per_page, self.disk.ags_per_page);
        let step = a / gcd(a, b) * b;
        let min_ags = ((last + 1).div_ceil(step) * step).min(self.disk.groups);
        Ok(Jfs1Trim {
            ags: self.disk.groups,
            min_ags,
            step,
            ag_bytes,
        })
    }
}

/// How far the JFS volume at `base` can be trimmed.
pub fn trim_info<R: Read + Seek>(r: &mut R, base: u64) -> Result<Jfs1Trim, FilesystemError> {
    let v = open(r, base)?;
    v.info(r, base)
}

/// Trim the JFS volume at `base` to `new_ags` allocation groups, rewriting only headers.
pub fn trim<F: Read + Write + Seek>(
    f: &mut F,
    base: u64,
    new_ags: u64,
) -> Result<(), FilesystemError> {
    let v = open(f, base)?;
    let t = v.info(f, base)?;
    if new_ags < t.min_ags || new_ags > t.ags || new_ags % t.step != 0 {
        return Err(FilesystemError::Unsupported(format!(
            "AIX JFS keeps {} to {} groups here, in steps of {}",
            t.min_ags, t.ags, t.step
        )));
    }
    for m in [&v.inodes, &v.disk] {
        let new_size = new_ags * m.per_ag;
        let dropped_free = (new_size..m.size)
            .filter(|&i| m.used(i) == Some(false))
            .count() as u64;
        let mut head = m.data[..64].to_vec();
        head[0..4].copy_from_slice(&(new_size as u32).to_be_bytes());
        head[4..8].copy_from_slice(&((m.free - dropped_free) as u32).to_be_bytes());
        head[16..20].copy_from_slice(&(new_ags as u32).to_be_bytes());
        if be32(&head, 20) as u64 >= new_size {
            head[20..24].fill(0);
        }
        f.seek(SeekFrom::Start(base + m.pages[0]))?;
        f.write_all(&head)?;
    }
    let sectors = (new_ags * t.ag_bytes / 512) as u32;
    for at in [SB, SB_COPY] {
        f.seek(SeekFrom::Start(base + at + 16))?;
        f.write_all(&sectors.to_be_bytes())?;
    }
    f.flush()?;
    Ok(())
}

#[path = "jfs1_grow.rs"]
mod grow;
pub use grow::{grow, grow_info, Jfs1Grow};

#[cfg(test)]
#[path = "jfs1_trim_tests.rs"]
mod tests;
