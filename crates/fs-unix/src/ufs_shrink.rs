//! Shrink a UFS1 volume in place, moving what lives past the new end into the groups kept.
//!
//! The model is NetBSD's `resize_ffs`: every block a file or directory owns past the new end
//! (data, fragments, indirect blocks) gets a free home in the groups that stay, every inode in a
//! group that goes gets a free slot in one that stays, and every directory entry naming a moved
//! inode is rewritten. The cylinder summary shrinks to the groups kept, the new last group's
//! free map ends at the new size, and the counters are recounted with the rules the grower
//! checks against `fsck` (`Cg::recount`).
//!
//! Everything is planned before the first write: the moves, the rewritten indirect and
//! directory blocks, and the new inode slots are worked out against an in-memory copy of the
//! kept groups' maps. A shrink that cannot fit, or meets something it does not handle (UFS2, a
//! Solaris UFS log, an ACL shadow or attribute inode in a group that goes), is refused with the
//! volume untouched. The writes then go in an order that never overwrites live data: copies
//! into free space first, then the rewritten blocks, inode tables, group headers, summary and
//! superblocks. Memory is the kept groups' headers and inode tables plus the rewritten blocks;
//! file data is copied a block at a time. See docs/ufs_shrink.md.

use std::collections::HashMap;
use std::io::{Read, Seek, Write};

use super::*;
use crate::ufs::read_u16;

const IFSHAD: u16 = 0o130000;
const IFATTRDIR: u16 = 0o160000;
const NDADDR: usize = 12;
const DI_DB: usize = 40;
const DI_IB: usize = 88;
const DI_BLOCKS: usize = 104;
const DI_SIZE: usize = 8;
/// `fs_cgrotor`: the same offset in 4.3BSD, 4.4BSD, Solaris and HP-UX superblocks.
const FS_CGROTOR: usize = 724;
/// Solaris `fs_logbno`, the block of an embedded UFS log (zero when logging is off).
const FS_LOGBNO_SOLARIS: usize = 1320;

/// One run copied out of the space that goes, in fragments.
struct Move {
    from: u64,
    to: u64,
    len: u64,
}

/// Where the kept space stands while a shrink is planned.
struct Planner<'a, F> {
    f: &'a mut F,
    part: u64,
    v: &'a Vol,
    target: u64,
    cgs: Vec<Cg>,
    /// Each kept group's data end after the shrink (its new `cg_ndblk`).
    nd: Vec<u64>,
    block_hint: Vec<u64>,
    inode_hint: Vec<u64>,
    /// Blocks broken for fragment runs: `(address, free fragments at its end)`.
    partial: Vec<(u64, u64)>,
    tables: Vec<Vec<u8>>,
    dirty_tables: Vec<bool>,
    dirty_cgs: Vec<bool>,
    moves: Vec<Move>,
    /// A moved run's new address, to the old one its data is still read from until the copy.
    moved_from: HashMap<u64, u64>,
    /// Rewritten blocks by address, written after the copies.
    writes: HashMap<u64, Vec<u8>>,
    inode_map: HashMap<u32, u32>,
    cursor: usize,
}

impl<'a, F: Read + Write + Seek> Planner<'a, F> {
    fn bsize(&self) -> u64 {
        self.v.fsize * self.v.frag
    }

    fn doomed(&self, addr: u64, len: u64) -> bool {
        addr + len > self.target
    }

    /// `n` fragments at `addr`, as they will read once the planned moves and rewrites land.
    fn read_frags(&mut self, addr: u64, n: u64) -> Result<Vec<u8>, FilesystemError> {
        if let Some(w) = self.writes.get(&addr) {
            return Ok(w.clone());
        }
        let src = *self.moved_from.get(&addr).unwrap_or(&addr);
        read_at(
            self.f,
            self.part + src * self.v.fsize,
            (n * self.v.fsize) as usize,
        )
    }

    fn alloc_block(&mut self) -> Result<u64, FilesystemError> {
        let frag = self.v.frag;
        let groups = self.cgs.len();
        for k in 0..groups {
            let c = (self.cursor + k) % groups;
            let nblk = self.nd[c] / frag;
            let mut b = self.block_hint[c];
            while b < nblk {
                let base = b * frag;
                if (base..base + frag).all(|f| self.cgs[c].is_free(f)) {
                    for f in base..base + frag {
                        self.cgs[c].set_free(f, false);
                    }
                    self.block_hint[c] = b + 1;
                    self.dirty_cgs[c] = true;
                    self.cursor = c;
                    return Ok(self.v.cgbase(c as u64) + base);
                }
                b += 1;
            }
            self.block_hint[c] = nblk;
        }
        Err(unsupported(
            "the groups this shrink keeps have no room left for what has to move out",
        ))
    }

    /// `n` contiguous fragments inside one block: the tightest broken block first, else a new one.
    fn alloc_frags(&mut self, n: u64) -> Result<u64, FilesystemError> {
        let frag = self.v.frag;
        let best = (0..self.partial.len())
            .filter(|&i| self.partial[i].1 >= n)
            .min_by_key(|&i| self.partial[i].1);
        let (block, left) = match best {
            Some(i) => self.partial.swap_remove(i),
            None => (self.alloc_block()?, frag),
        };
        if left > n {
            self.partial.push((block, left - n));
        }
        Ok(block + (frag - left))
    }

    /// A broken block's unused tail goes back to the free map when nothing more is placed there.
    fn release_tail(&mut self, block: u64, left: u64) {
        let frag = self.v.frag;
        let c = (block / self.v.fpg) as usize;
        for f in block + frag - left..block + frag {
            self.cgs[c].set_free(f - self.v.cgbase(c as u64), true);
        }
    }

    /// The run's new address when it lies past the end, recording the copy.
    fn relocate(&mut self, addr: u64, len: u64) -> Result<u64, FilesystemError> {
        if !self.doomed(addr, len) {
            return Ok(addr);
        }
        let to = match len == self.v.frag {
            true => self.alloc_block()?,
            false => self.alloc_frags(len)?,
        };
        self.moves.push(Move {
            from: addr,
            to,
            len,
        });
        self.moved_from.insert(to, addr);
        Ok(to)
    }

    /// An indirect block of `level` (1 = single): its children moved, then itself if it must.
    fn relocate_indirect(&mut self, addr: u64, level: u32) -> Result<u64, FilesystemError> {
        let (e, frag) = (self.v.endian, self.v.frag);
        let mut blk = self.read_frags(addr, frag)?;
        let mut changed = false;
        for i in 0..(self.bsize() / 4) as usize {
            let p = read_i32(&blk, i * 4, e);
            if p <= 0 {
                continue;
            }
            let p = p as u64;
            let np = match level > 1 {
                true => self.relocate_indirect(p, level - 1)?,
                false => self.relocate(p, frag)?,
            };
            if np != p {
                write_i32(&mut blk, i * 4, np as i32, e);
                changed = true;
            }
        }
        let at = match self.doomed(addr, frag) {
            true => self.alloc_block()?,
            false => addr,
        };
        if changed || at != addr {
            self.writes.insert(at, blk);
        }
        Ok(at)
    }

    /// Move every block `d` (one 128-byte dinode) owns past the end; true when `d` changed.
    fn relocate_inode(&mut self, d: &mut [u8]) -> Result<bool, FilesystemError> {
        let e = self.v.endian;
        let Some(size) = block_bearing(d, e) else {
            return Ok(false);
        };
        let mut changed = false;
        for slot in 0..NDADDR {
            let a = read_i32(d, DI_DB + slot * 4, e);
            if a <= 0 {
                continue;
            }
            let a = a as u64;
            let n = self.relocate(a, self.run_len(size, slot))?;
            if n != a {
                write_i32(d, DI_DB + slot * 4, n as i32, e);
                changed = true;
            }
        }
        for level in 0..3usize {
            let a = read_i32(d, DI_IB + level * 4, e);
            if a <= 0 {
                continue;
            }
            let a = a as u64;
            let n = self.relocate_indirect(a, level as u32 + 1)?;
            if n != a {
                write_i32(d, DI_IB + level * 4, n as i32, e);
                changed = true;
            }
        }
        Ok(changed)
    }

    /// Fragments direct block `slot` takes: a whole block, or the tail of a file that ends in it.
    fn run_len(&self, size: u64, slot: usize) -> u64 {
        let bsize = self.bsize();
        if size.saturating_sub(1) / bsize != slot as u64 {
            return self.v.frag;
        }
        (size - slot as u64 * bsize)
            .div_ceil(self.v.fsize)
            .clamp(1, self.v.frag)
    }

    /// Give back the blocks `d` (a dinode) owns that lie in the kept space.
    fn free_blocks(&mut self, d: &[u8]) -> Result<(), FilesystemError> {
        let e = self.v.endian;
        let Some(size) = block_bearing(d, e) else {
            return Ok(());
        };
        let mut runs: Vec<(u64, u64)> = Vec::new();
        for slot in 0..NDADDR {
            let a = read_i32(d, DI_DB + slot * 4, e);
            if a > 0 {
                runs.push((a as u64, self.run_len(size, slot)));
            }
        }
        let mut todo: Vec<(u64, u32)> = (0..3usize)
            .filter_map(|l| {
                let a = read_i32(d, DI_IB + l * 4, e);
                (a > 0).then_some((a as u64, l as u32 + 1))
            })
            .collect();
        while let Some((addr, level)) = todo.pop() {
            runs.push((addr, self.v.frag));
            let blk = self.read_frags(addr, self.v.frag)?;
            for i in 0..(self.bsize() / 4) as usize {
                let p = read_i32(&blk, i * 4, e);
                if p <= 0 {
                    continue;
                }
                match level > 1 {
                    true => todo.push((p as u64, level - 1)),
                    false => runs.push((p as u64, self.v.frag)),
                }
            }
        }
        for (addr, len) in runs {
            for f in addr..addr + len {
                let c = (f / self.v.fpg) as usize;
                if f < self.target && c < self.cgs.len() {
                    self.cgs[c].set_free(f - self.v.cgbase(c as u64), true);
                    self.dirty_cgs[c] = true;
                }
            }
        }
        Ok(())
    }

    /// A free inode slot in a kept group, marked used; `(group, index)`.
    fn alloc_inode(&mut self, dir: bool) -> Result<(usize, u64), FilesystemError> {
        let e = self.v.endian;
        for c in 0..self.cgs.len() {
            if read_i32(&self.cgs[c].hdr, CG_CS + 8, e) <= 0 {
                continue;
            }
            let iused = self.cgs[c].iused;
            // Inodes 0 and 1 are reserved and 2 is the root, whatever the map says.
            let mut i = self.inode_hint[c].max(if c == 0 { 3 } else { 0 });
            while i < self.v.ipg {
                let byte = &mut self.cgs[c].hdr[iused + (i / 8) as usize];
                if *byte & (1 << (i % 8)) == 0 {
                    *byte |= 1 << (i % 8);
                    self.inode_hint[c] = i + 1;
                    let hdr = &mut self.cgs[c].hdr;
                    let nifree = read_i32(hdr, CG_CS + 8, e);
                    write_i32(hdr, CG_CS + 8, nifree - 1, e);
                    if dir {
                        let ndir = read_i32(hdr, CG_CS, e);
                        write_i32(hdr, CG_CS, ndir + 1, e);
                    }
                    self.dirty_cgs[c] = true;
                    return Ok((c, i));
                }
                i += 1;
            }
            self.inode_hint[c] = self.v.ipg;
        }
        Err(unsupported(
            "the groups this shrink keeps have no free inodes left for the ones that move",
        ))
    }

    /// Every `(lbn, address, fragments)` run of a directory, through its indirect blocks.
    fn dir_runs(&mut self, d: &[u8]) -> Result<Vec<(u64, u64, u64)>, FilesystemError> {
        let e = self.v.endian;
        let Some(size) = block_bearing(d, e) else {
            return Ok(Vec::new());
        };
        let mut out = Vec::new();
        for slot in 0..NDADDR {
            let a = read_i32(d, DI_DB + slot * 4, e);
            if a > 0 {
                out.push((slot as u64, a as u64, self.run_len(size, slot)));
            }
        }
        let per = self.bsize() / 4;
        let mut first = NDADDR as u64;
        let mut span = per;
        for level in 0..3usize {
            let a = read_i32(d, DI_IB + level * 4, e);
            if a > 0 {
                self.indirect_runs(a as u64, level as u32 + 1, first, &mut out)?;
            }
            first += span;
            span *= per;
        }
        Ok(out)
    }

    fn indirect_runs(
        &mut self,
        addr: u64,
        level: u32,
        first: u64,
        out: &mut Vec<(u64, u64, u64)>,
    ) -> Result<(), FilesystemError> {
        let e = self.v.endian;
        let blk = self.read_frags(addr, self.v.frag)?;
        let per = self.bsize() / 4;
        let span = per.pow(level - 1);
        for i in 0..per as usize {
            let p = read_i32(&blk, i * 4, e);
            if p <= 0 {
                continue;
            }
            let lbn = first + i as u64 * span;
            match level > 1 {
                true => self.indirect_runs(p as u64, level - 1, lbn, out)?,
                false => out.push((lbn, p as u64, self.v.frag)),
            }
        }
        Ok(())
    }

    /// Rewrite every entry naming a moved inode in the directory `d` (a dinode).
    fn renumber_entries(&mut self, d: &[u8]) -> Result<(), FilesystemError> {
        let e = self.v.endian;
        let size = read_i64(d, DI_SIZE, e).max(0) as u64;
        for (lbn, addr, len) in self.dir_runs(d)? {
            let mut blk = self.read_frags(addr, len)?;
            let used = size
                .saturating_sub(lbn * self.bsize())
                .min(blk.len() as u64) as usize;
            let mut changed = false;
            let mut o = 0usize;
            while o + 8 <= used {
                let ino = read_u32(&blk, o, e);
                let reclen = read_u16(&blk, o + 4, e) as usize;
                if reclen < 8 || o + reclen > blk.len() {
                    break;
                }
                if let Some(&n) = self.inode_map.get(&ino) {
                    write_u32(&mut blk, o, n, e);
                    changed = true;
                }
                o += reclen;
            }
            if changed {
                self.writes.insert(addr, blk);
            }
        }
        Ok(())
    }
}

/// The file size of an inode whose pointers address blocks, or `None` (devices, fast links).
fn block_bearing(d: &[u8], e: UfsEndian) -> Option<u64> {
    let kind = read_u16(d, 0, e) & IFMT;
    let blocks = read_i32(d, DI_BLOCKS, e);
    let walks =
        matches!(kind, IFREG | IFDIR | IFSHAD | IFATTRDIR) || (kind == IFLNK && blocks != 0);
    walks.then(|| read_i64(d, DI_SIZE, e).max(0) as u64)
}

/// Where a shrink to `new_size_bytes` lands: `(fragments, groups)`, or why it cannot.
fn shrink_target(v: &Vol, new_size_bytes: u64) -> Result<(u64, u64), FilesystemError> {
    let mut target = new_size_bytes / v.fsize;
    // Sun and SunOS volumes end on a cylinder; keep a shrunk one doing so.
    let cyl_frags = v.spc / v.nspf;
    if !v.modern() && v.spc % v.nspf == 0 && v.size % cyl_frags == 0 {
        target -= target % cyl_frags;
    }
    // A last group of exactly `fs_cpg` cylinders reads as 0 to a `ncyl % cpg` fsck and as `cpg` to
    // Solaris's: a cylinder less makes both agree.
    if !v.modern() && !v.last_ncyl_mod && v.spc % v.nspf == 0 {
        if let Some(cyl) = Some(v.spc / v.nspf).filter(|c| *c > 0) {
            if v.ncyl_for(target) % v.cpg == 0 && target > cyl {
                target -= cyl;
            }
        }
    }
    let mut ncg = v.ncg_for(target).max(1);
    // A last group too short for its own metadata and one block goes too, as growfs drops one.
    let last = ncg - 1;
    if target < v.cgdmin(last) + v.frag {
        if last == 0 {
            return Err(unsupported(
                "the new size is smaller than group 0's metadata",
            ));
        }
        target = v.cgbase(last);
        ncg = last;
    }
    if v.ncg_for(target) != ncg {
        return Err(bad(
            "the new size does not divide into whole groups the way FFS counts them",
        ));
    }
    Ok((target, ncg))
}

/// Shrink the UFS1 at `part` to `new_size_bytes`; the caller has opened and checked it.
pub(super) fn shrink_ufs<F: Read + Write + Seek>(
    file: &mut F,
    part: u64,
    v: &Vol,
    new_size_bytes: u64,
    log_cb: &mut impl FnMut(&str),
) -> Result<Option<UfsGrowPlan>, FilesystemError> {
    let e = v.endian;
    if v.flavour == UfsFlavour::Ufs2 {
        return Err(unsupported("UFS2 volumes cannot shrink here yet"));
    }
    if v.flavour == UfsFlavour::Tahoe && read_i32(&v.sb, FS_LOGBNO_SOLARIS, e) != 0 {
        return Err(unsupported(
            "this Solaris volume has a UFS log: mount it without logging once to remove it",
        ));
    }
    let (target, ncg) = shrink_target(v, new_size_bytes)?;
    if target >= v.size {
        log_cb("UFS: already this size");
        return Ok(None);
    }
    let old_csf = v.cs_frags(v.cssize);
    if v.csaddr + old_csf > target {
        return Err(unsupported(
            "the cylinder summary lies in the space this shrink gives back",
        ));
    }
    // HP-UX's mkfs leaves room in the summary; it keeps it. Everything else is sized exactly.
    let exact = v.cssize == (v.ncg * CSUM_SIZE).next_multiple_of(v.fsize);
    let new_cssize = match exact {
        true => (ncg * CSUM_SIZE).next_multiple_of(v.fsize),
        false => v.cssize,
    };
    let new_csf = v.cs_frags(new_cssize);
    let ncyl = match v.flavour {
        UfsFlavour::Bsd44 | UfsFlavour::Ufs2 => ncg,
        _ => v.ncyl_for(target),
    };

    // 1. The kept groups' headers and inode tables, with the new last group's end.
    let mut cgs = Vec::new();
    let mut tables = Vec::new();
    let mut nd = Vec::new();
    for c in 0..ncg {
        let cg = read_cg(file, part, v, c)?;
        nd.push(cg.ndblk(v).min(target - v.cgbase(c)));
        cgs.push(cg);
        tables.push(read_at(
            file,
            part + v.cgimin(c) * v.fsize,
            (v.ipg * DINODE1) as usize,
        )?);
    }
    let kept = ncg as usize;
    let mut p = Planner {
        f: file,
        part,
        v,
        target,
        cgs,
        nd,
        block_hint: vec![0; kept],
        inode_hint: vec![0; kept],
        partial: Vec::new(),
        tables,
        dirty_tables: vec![false; kept],
        dirty_cgs: vec![false; kept],
        moves: Vec::new(),
        moved_from: HashMap::new(),
        writes: HashMap::new(),
        inode_map: HashMap::new(),
        cursor: kept - 1,
    };
    // The new last group's tail is not space any more: nothing may be placed there.
    let last = kept - 1;
    let old_nd = p.cgs[last].ndblk(v);
    let tail_used = (p.nd[last]..old_nd)
        .filter(|&f| !p.cgs[last].is_free(f))
        .count();
    for f in p.nd[last]..old_nd {
        p.cgs[last].set_free(f, false);
    }

    // NetBSD remakes a dropped WAPBL journal at its next `-o log` mount; moving one would scatter it.
    let journal = crate::ufs::wapbl_journal(&v.sb, e, v.modern(), v.ncg * v.ipg);
    let journal_inode = journal.map(|j| j.inode).filter(|i| *i > 0);

    // 2. Every inode's blocks past the end move into the kept groups.
    for c in 0..kept {
        let mut table = std::mem::take(&mut p.tables[c]);
        for i in 0..v.ipg as usize {
            let d = &mut table[i * DINODE1 as usize..(i + 1) * DINODE1 as usize];
            if read_u16(d, 0, e) == 0 {
                continue;
            }
            if journal_inode == Some(c as u64 * v.ipg + i as u64) {
                p.free_blocks(d)?;
                d.fill(0);
                let hdr = &mut p.cgs[c];
                let byte = &mut hdr.hdr[hdr.iused + i / 8];
                *byte &= !(1 << (i % 8));
                let nifree = read_i32(&hdr.hdr, CG_CS + 8, e);
                write_i32(&mut hdr.hdr, CG_CS + 8, nifree + 1, e);
                p.dirty_tables[c] = true;
                p.dirty_cgs[c] = true;
                continue;
            }
            if p.relocate_inode(d)? {
                p.dirty_tables[c] = true;
            }
        }
        p.tables[c] = table;
    }
    // 3. The groups that go: their inodes' blocks move, then the inodes themselves.
    for c in ncg..v.ncg {
        let mut table = read_at(
            p.f,
            part + v.cgimin(c) * v.fsize,
            (v.ipg * DINODE1) as usize,
        )?;
        for i in 0..v.ipg as usize {
            let d = &mut table[i * DINODE1 as usize..(i + 1) * DINODE1 as usize];
            let mode = read_u16(d, 0, e);
            if mode == 0 {
                continue;
            }
            if journal_inode == Some(c * v.ipg + i as u64) {
                p.free_blocks(d)?;
                continue;
            }
            if matches!(mode & IFMT, IFSHAD | IFATTRDIR) {
                return Err(unsupported(format!(
                    "inode {} is an ACL shadow or attribute directory in a group this shrink \
                     drops, and moving one is not supported",
                    c * v.ipg + i as u64
                )));
            }
            p.relocate_inode(d)?;
            let (kc, ki) = p.alloc_inode(mode & IFMT == IFDIR)?;
            let at = (ki * DINODE1) as usize;
            p.tables[kc][at..at + DINODE1 as usize].copy_from_slice(d);
            p.dirty_tables[kc] = true;
            p.inode_map.insert(
                (c * v.ipg + i as u64) as u32,
                (kc as u64 * v.ipg + ki) as u32,
            );
        }
    }
    // 4. Directory entries follow the inodes that moved.
    if !p.inode_map.is_empty() {
        for c in 0..kept {
            let table = std::mem::take(&mut p.tables[c]);
            for i in 0..v.ipg as usize {
                let d = &table[i * DINODE1 as usize..(i + 1) * DINODE1 as usize];
                if matches!(read_u16(d, 0, e) & IFMT, IFDIR | IFATTRDIR) {
                    p.renumber_entries(d)?;
                }
            }
            p.tables[c] = table;
        }
    }
    // Broken blocks keep their unused fragments free.
    for (block, left) in std::mem::take(&mut p.partial) {
        p.release_tail(block, left);
    }
    // 5. The summary shrinks with the group count; what it gave up is free again.
    let cs_group = (v.csaddr / v.fpg) as usize;
    for f in v.csaddr + new_csf..v.csaddr + old_csf {
        p.cgs[cs_group].set_free(f - v.cgbase(cs_group as u64), true);
        p.dirty_cgs[cs_group] = true;
    }
    p.dirty_cgs[last] = true;
    {
        let hdr = &mut p.cgs[last].hdr;
        write_i32(hdr, CG_NDBLK, (target - v.cgbase(last as u64)) as i32, e);
        write_i16(hdr, CG_NCYL, v.cg_ncyl(last as u64, ncg, ncyl) as i16, e);
        // The rotors may point past the new end; the allocator starts over at the front.
        for at in [CG_ROTOR, CG_ROTOR + 4] {
            write_i32(hdr, at, 0, e);
        }
    }
    let mut summary = vec![0u8; new_cssize as usize];
    let mut totals = [0i64; 4];
    for (c, cg) in p.cgs.iter_mut().enumerate() {
        if p.dirty_cgs[c] {
            cg.recount(v, false);
        }
        let at = c * CSUM_SIZE as usize;
        summary[at..at + 16].copy_from_slice(&cg.hdr[CG_CS..CG_CS + 16]);
        totals = add(totals, cg.cs(v), 1);
    }

    // 6. The superblock, every kept copy the same.
    let mut sb = v.sb.clone();
    let old_dsize = i64::from(read_i32(&sb, FS_DSIZE, e));
    let dsize = old_dsize - (v.size - target) as i64
        + ((v.ncg - ncg) * (v.dblkno - v.sblkno)) as i64
        + (old_csf - new_csf) as i64;
    write_i32(&mut sb, FS_SIZE, target as i32, e);
    write_i32(&mut sb, FS_DSIZE, dsize as i32, e);
    write_i32(&mut sb, FS_NCYL, ncyl as i32, e);
    write_i32(&mut sb, FS_NCG, ncg as i32, e);
    write_i32(&mut sb, FS_CSSIZE, new_cssize as i32, e);
    if journal.is_some() {
        sb[crate::ufs::WAPBL_OFF..crate::ufs::WAPBL_OFF + crate::ufs::WAPBL_LEN].fill(0);
    }
    let rotor = read_i32(&sb, FS_CGROTOR, e);
    if rotor < 0 || rotor as u64 >= ncg {
        write_i32(&mut sb, FS_CGROTOR, 0, e);
    }
    if v.wide {
        let old32 = [0, 1, 2, 3].map(|i| i64::from(read_i32(&sb, FS_CSTOTAL + i * 4, e)));
        let old64 = [0, 1, 2, 3].map(|i| read_i64(&sb, FS_CSTOTAL64 + i * 8, e));
        for (i, x) in totals.iter().enumerate() {
            write_i64(&mut sb, FS_CSTOTAL64 + i * 8, *x, e);
        }
        // NetBSD leaves the 32-bit totals from newfs time; they are kept in step only if they were.
        if old32 == old64 {
            write_totals32(&mut sb, totals, e);
        }
        if read_i64(&sb, FS_SIZE64, e) == v.size as i64 {
            write_i64(&mut sb, FS_SIZE64, target as i64, e);
            write_i64(&mut sb, FS_DSIZE64, dsize, e);
        }
    } else {
        write_totals32(&mut sb, totals, e);
    }

    // 7. Writes: copies into free space, rewritten blocks, inodes, groups, summary, superblocks.
    let moved = p.moves.len();
    let renumbered = p.inode_map.len();
    log_cb(&format!(
        "UFS ({}): {} -> {} fragments of {} bytes, {} -> {} cylinder groups; {} runs and {} inodes \
         moved{}",
        v.flavour.name(),
        v.size,
        target,
        v.fsize,
        v.ncg,
        ncg,
        moved,
        renumbered,
        match tail_used {
            0 => String::new(),
            n => format!(" ({n} fragments from the cut end of group {last})"),
        }
    ));
    if journal.is_some() {
        log_cb("UFS: the WAPBL journal was dropped; NetBSD makes a new one at the next mount with -o log");
    }
    for m in std::mem::take(&mut p.moves) {
        let data = read_at(p.f, part + m.from * v.fsize, (m.len * v.fsize) as usize)?;
        write_at(p.f, part + m.to * v.fsize, &data)?;
    }
    for (addr, bytes) in std::mem::take(&mut p.writes) {
        write_at(p.f, part + addr * v.fsize, &bytes)?;
    }
    for c in 0..kept {
        if p.dirty_tables[c] {
            write_at(p.f, part + v.cgimin(c as u64) * v.fsize, &p.tables[c])?;
        }
    }
    for c in 0..kept {
        if p.dirty_cgs[c] {
            let hdr = v.stamped(&p.cgs[c].hdr);
            write_at(p.f, part + v.cgtod(c as u64) * v.fsize, &hdr)?;
        }
    }
    write_at(p.f, part + v.csaddr * v.fsize, &summary)?;
    for c in 0..ncg {
        write_at(p.f, part + v.cgsblock(c) * v.fsize, &sb)?;
    }
    write_at(p.f, part + v.sbo, &sb)?;
    p.f.flush()?;
    Ok(Some(UfsGrowPlan {
        flavour: v.flavour,
        old_frags: v.size,
        new_frags: target,
        fsize: v.fsize,
        old_groups: v.ncg,
        new_groups: ncg,
        summary_moved: false,
        files_moved: moved,
    }))
}

/// The smallest size a shrink reaches, in bytes, from the group summaries and one group header.
/// How it is worked out is in docs/ufs_shrink.md § The floor.
pub fn ufs_shrink_floor<R: Read + Seek>(r: &mut R, part: u64) -> Option<u64> {
    let v = open_vol(r, part).ok()??;
    if v.flavour == UfsFlavour::Ufs2 {
        return None;
    }
    let e = v.endian;
    let summary = read_at(r, part + v.csaddr * v.fsize, (v.ncg * CSUM_SIZE) as usize).ok()?;
    let cs = |c: u64, i: usize| i64::from(read_i32(&summary, (c * CSUM_SIZE) as usize + i * 4, e));
    // A staggered group keeps data before its metadata too, so count it from the group's base.
    let used_frags = |c: u64| {
        let blocks = (v.cgbase(c) + v.fpg).min(v.size) - v.cgbase(c);
        (blocks - (v.dblkno - v.sblkno)) as i64 - cs(c, 1) * v.frag as i64 - cs(c, 3)
    };
    // Fragment runs can each take a block; allow one in fifty and two spare blocks.
    let fits = |moving: i64, room: i64| moving + moving / 50 + 2 * v.frag as i64 <= room;
    let mut keep = v.ncg;
    while keep > 1 {
        let moving: i64 = (keep - 1..v.ncg).map(used_frags).sum();
        let room: i64 = (0..keep - 1).map(|c| cs(c, 1)).sum::<i64>() * v.frag as i64;
        let inodes: i64 = (keep - 1..v.ncg).map(|c| v.ipg as i64 - cs(c, 2)).sum();
        let free_inodes: i64 = (0..keep - 1).map(|c| cs(c, 2)).sum();
        if !fits(moving, room) || inodes > free_inodes {
            break;
        }
        keep -= 1;
    }
    // Then into the last group kept, a block at a time from its end, while what goes still fits.
    let frag = v.frag;
    let last = keep - 1;
    let cg = read_cg(r, part, &v, last).ok()?;
    let nd = cg.ndblk(&v);
    let beyond: i64 = (keep..v.ncg).map(used_frags).sum();
    let before: i64 = (0..last).map(|c| cs(c, 1)).sum::<i64>() * frag as i64;
    let first = (v.cgdmin(last) - v.cgbase(last)).div_ceil(frag) + 1;
    let free_block = |b: u64| (b * frag..b * frag + frag).all(|f| f < nd && cg.is_free(f));
    let used_in = |b: u64| {
        (b * frag..(b * frag + frag).min(nd))
            .filter(|&f| !cg.is_free(f))
            .count() as i64
    };
    let mut free_below = (0..nd / frag).filter(|&b| free_block(b)).count() as i64 * frag as i64;
    let mut tail = used_in(nd / frag);
    let mut floor = v.cgbase(last) + nd;
    for b in (first..nd / frag).rev() {
        match free_block(b) {
            true => free_below -= frag as i64,
            false => tail += used_in(b),
        }
        if !fits(beyond + tail, before + free_below) {
            break;
        }
        floor = v.cgbase(last) + b * frag;
    }
    // Sun and SunOS volumes end on a cylinder.
    let cyl_frags = v.spc / v.nspf;
    if !v.modern() && v.spc % v.nspf == 0 && v.size % cyl_frags == 0 {
        floor = floor.next_multiple_of(cyl_frags).min(v.size);
    }
    Some(floor * v.fsize)
}
