//! Grow a UFS1 volume in place, the way BSD's `growfs` does.
//!
//! The last cylinder group is extended to a full group (or to the new end), new groups are
//! appended in the new space, the cylinder summary is extended, and the superblock and every copy
//! of it get the new size. When the fragments after the summary are taken, a 4.4BSD volume's
//! summary moves into the first new group (its fsck follows `fs_csaddr`); SunOS, Solaris and
//! NeXTSTEP's fsck always reserve the summary at group 0's data start, so there the few file
//! runs in its way (direct blocks only) move into the first new group instead, and `/boot`,
//! whose blocks a SunOS boot block lists, is never one of them. No inode moves, so every hard
//! link and device node is kept.
//!
//! Every new structure is built from what the volume already has rather than from `newfs`
//! defaults: a new group copies the header of an existing full one, and the counters derived
//! from a free map (`cs_nbfree`, `cs_nffree`, `cg_frsum`, the rotational tables, the cluster
//! maps) are recomputed with the same rules `fsck` uses. Before anything is written those rules
//! are run on the groups that will change and compared with what is on disk; a volume whose
//! own tables they do not reproduce is refused rather than guessed at.
//!
//! Handled, in either byte order:
//!
//! * **4.3BSD static groups** (`cg_magic` at 980): SunOS 4.0 and NeXTSTEP.
//! * **Tahoe dynamic groups with rotational tables** (`fs_postblformat` 1, `fs_nrpos` 8):
//!   SunOS 4.1 and Solaris, SPARC and x86 / PowerPC.
//! * **4.4BSD UFS1** with cluster maps: NetBSD, OpenBSD, FreeBSD's UFS1.
//! * **UFS2** (FreeBSD 5 and later): 64-bit sizes, and new groups start with two blocks of
//!   inodes initialised, as `growfs` leaves them. FreeBSD's CRC32C check-hashes on groups and
//!   the superblock are restamped.
//!
//! * **HP-UX HFS**: 4.3BSD static groups under HP's superblock magic.
//!
//! Refused: soft-updates journals, gjournal, WAPBL, snapshots, and shrinking. Memory is one group header, one summary area and one block of zeros; the
//! new groups' data areas are never written, and an inode table that already reads as zeros
//! (the new end of a sparse file) is not written either.

use std::io::{Read, Seek, SeekFrom, Write};

use crate::ufs::{
    read_i16, read_i32, read_i64, read_u32, write_i16, write_i32, write_i64, write_u32, UfsEndian,
    CG43_OFF_FREE, CG43_OFF_IUSED, CG43_OFF_MAGIC, CG_MAGIC, CG_OFF_MAGIC, HPUX_MAGIC_FD,
    HPUX_MAGIC_LFN, MAGIC_OFF, MAGIC_UFS1, MAGIC_UFS2, SB_OFFSET_UFS1,
};
use disk_core::filesystem::FilesystemError;

const SB_OFF_UFS2: u64 = 65536;
const CSUM_SIZE: u64 = 16;
const DINODE1: u64 = 128;
const ZERO_CHUNK: usize = 64 * 1024;

// struct fs
const FS_SBLKNO: usize = 8;
const FS_CBLKNO: usize = 12;
const FS_IBLKNO: usize = 16;
const FS_DBLKNO: usize = 20;
const FS_CGOFFSET: usize = 24;
const FS_CGMASK: usize = 28;
const FS_SIZE: usize = 36;
const FS_DSIZE: usize = 40;
const FS_NCG: usize = 44;
const FS_BSIZE: usize = 48;
const FS_FSIZE: usize = 52;
const FS_FRAG: usize = 56;
const FS_SBSIZE: usize = 104;
const FS_NSPF: usize = 124;
const FS_CSADDR: usize = 152;
const FS_CSSIZE: usize = 156;
const FS_CGSIZE: usize = 160;
const FS_NSECT: usize = 168;
const FS_SPC: usize = 172;
const FS_NCYL: usize = 176;
const FS_CPG: usize = 180;
const FS_IPG: usize = 184;
const FS_FPG: usize = 188;
const FS_CSTOTAL: usize = 192;
const FS_OLD_FLAGS: usize = 211;
const FS_FLAGS_UPDATED: u8 = 0x80;
const FS_CSTOTAL64: usize = 1008;
const FS_SIZE64: usize = 1080;
const FS_DSIZE64: usize = 1088;
const FS_CSADDR64: usize = 1096;
const FS_SNAPINUM: usize = 1116;
const FS_METACKHASH: usize = 1308;
const FS_CKHASH: usize = 1304;
const CK_SUPERBLOCK: u32 = 1;
const CK_CYLGRP: u32 = 2;
const CK_INODE: u32 = 4;
const CK_INDIR: u32 = 8;
const CK_DIR: u32 = 16;
const CG_CKHASH: usize = 132;
const CG_INITEDIBLK: usize = 120;
/// `di_gen` in a UFS2 dinode, which FreeBSD's newfs randomises on every inode it initialises.
const DI2_GEN: usize = 80;
const FS_CONTIGSUMSIZE: usize = 1316;
const FS_POSTBLFORMAT: usize = 1356;
const FS_NRPOS: usize = 1360;
const FS_FLAGS: usize = 1312;
const FS_DYNAMICPOSTBLFMT: i32 = 1;
/// FreeBSD's SU+J (NetBSD's NFSv4 ACLs), gjournal and NetBSD's WAPBL log, which can sit past the end.
const FS_UNHANDLED_FLAGS: i32 = 0x0800 | 0x0040 | 0x0100;

// struct cg
const CG_CGX: usize = 12;
const CG_NCYL: usize = 16;
const CG_NIBLK: usize = 18;
const CG_NDBLK: usize = 20;
const CG_CS: usize = 24;
const CG_ROTOR: usize = 40;
const CG_FRSUM: usize = 52;
const CG_BTOTOFF: usize = 84;
const CG_BOFF: usize = 88;
const CG_IUSEDOFF: usize = 92;
const CG_FREEOFF: usize = 96;
const CG_CLUSTERSUMOFF: usize = 104;
const CG_CLUSTEROFF: usize = 108;
const CG_NCLUSTERBLKS: usize = 112;
// 4.3BSD static `cg_btot[MAXCPG]` and `cg_b[MAXCPG][NRPOS]`.
const CG43_BTOT: usize = 84;
const CG43_B: usize = 212;
const CG43_MAXCPG: u64 = 32;
const CG43_NRPOS: u64 = 8;

/// Which shape of UFS1 this is; see the module docs.
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub enum UfsFlavour {
    Static43,
    Tahoe,
    Bsd44,
    /// FreeBSD 5 and later: 64-bit sizes, lazily initialised inode tables.
    Ufs2,
}

impl UfsFlavour {
    pub fn name(self) -> &'static str {
        match self {
            UfsFlavour::Static43 => "4.3BSD (static cylinder groups: SunOS 4.0, NeXTSTEP)",
            UfsFlavour::Tahoe => "Tahoe dynamic (SunOS 4.1, Solaris)",
            UfsFlavour::Bsd44 => "4.4BSD UFS1",
            UfsFlavour::Ufs2 => "UFS2",
        }
    }
}

fn bad(msg: impl Into<String>) -> FilesystemError {
    FilesystemError::InvalidData(msg.into())
}

fn unsupported(msg: impl Into<String>) -> FilesystemError {
    FilesystemError::Unsupported(msg.into())
}

/// The superblock fields a grow reads and writes, in fragments unless named otherwise.
#[derive(Debug, Clone)]
struct Vol {
    endian: UfsEndian,
    flavour: UfsFlavour,
    sb: Vec<u8>,
    sblkno: u64,
    cblkno: u64,
    iblkno: u64,
    dblkno: u64,
    cgoffset: u64,
    stagger: u64,
    size: u64,
    ncg: u64,
    fsize: u64,
    frag: u64,
    nspf: u64,
    csaddr: u64,
    cssize: u64,
    cgsize: u64,
    nsect: u64,
    spc: u64,
    ncyl: u64,
    cpg: u64,
    ipg: u64,
    fpg: u64,
    nrpos: u64,
    contigsumsize: u64,
    /// The 64-bit size and totals at 1080 / 1008 are live (4.4BSD with `FS_FLAGS_UPDATED`).
    wide: bool,
    /// The last group's `cg_ncyl` is `ncyl % cpg` (4.3BSD and SunOS mkfs, zero when it divides),
    /// not what is left (Solaris, 4.4BSD, which call a zero impossible).
    last_ncyl_mod: bool,
    /// Where the primary superblock sits: 8192, or 65536 on UFS2.
    sbo: u64,
    /// FreeBSD's `fs_metackhash`: CRC32C check-hashes to restamp on what changes.
    metackhash: u32,
    /// 4.4BSD kernels stopped keeping the old rotational tables: NetBSD leaves newfs's counts,
    /// FreeBSD zeros. They are carried as they are, and a new group gets newfs's (or zeros).
    rot_frozen: bool,
    rot_zero: bool,
}

impl Vol {
    /// 4.4BSD-era volumes, whose fsck follows `fs_csaddr` and keeps no rotational tables.
    fn modern(&self) -> bool {
        matches!(self.flavour, UfsFlavour::Bsd44 | UfsFlavour::Ufs2)
    }
    /// A group header with its `cg_ckhash` restamped, when the volume asks for one.
    fn stamped(&self, hdr: &[u8]) -> Vec<u8> {
        let mut h = hdr.to_vec();
        if self.metackhash & CK_CYLGRP != 0 && h.len() >= CG_CKHASH + 4 {
            h[CG_CKHASH..CG_CKHASH + 4].fill(0);
            let sum = !crc32c::crc32c(&h);
            write_u32(&mut h, CG_CKHASH, sum, self.endian);
        }
        h
    }
    /// Inodes a new UFS2 group starts with initialised: two blocks' worth, as newfs and growfs do.
    fn initedi(&self) -> u64 {
        self.ipg.min(2 * self.fsize * self.frag / 256)
    }
    fn inode_size(&self) -> u64 {
        match self.flavour {
            UfsFlavour::Ufs2 => 256,
            _ => DINODE1,
        }
    }
    fn cgbase(&self, c: u64) -> u64 {
        c * self.fpg
    }
    fn cgstart(&self, c: u64) -> u64 {
        self.cgbase(c) + self.cgoffset * (c & self.stagger)
    }
    fn cgtod(&self, c: u64) -> u64 {
        self.cgstart(c) + self.cblkno
    }
    fn cgsblock(&self, c: u64) -> u64 {
        self.cgstart(c) + self.sblkno
    }
    fn cgimin(&self, c: u64) -> u64 {
        self.cgstart(c) + self.iblkno
    }
    fn cgdmin(&self, c: u64) -> u64 {
        self.cgstart(c) + self.dblkno
    }
    fn cs_frags(&self, cssize: u64) -> u64 {
        cssize.div_ceil(self.fsize)
    }
    /// `howmany(size * NSPF, spc)`: what `fs_ncyl` is for a size.
    fn ncyl_for(&self, size: u64) -> u64 {
        (size * self.nspf).div_ceil(self.spc)
    }
    fn ncg_for(&self, size: u64) -> u64 {
        match self.flavour {
            UfsFlavour::Bsd44 | UfsFlavour::Ufs2 => size.div_ceil(self.fpg),
            _ => self.ncyl_for(size).div_ceil(self.cpg),
        }
    }
    fn ndblk(&self, c: u64, size: u64) -> u64 {
        (self.cgbase(c) + self.fpg).min(size) - self.cgbase(c)
    }
    /// `cg_ncyl` of group `c` on a volume of `ncyl` cylinders in `ncg` groups.
    fn cg_ncyl(&self, c: u64, ncg: u64, ncyl: u64) -> u64 {
        if c + 1 < ncg {
            return self.cpg;
        }
        // 4.3BSD mkfs writes `ncyl % cpg`, zero when it divides (R-075); SunOS 4.1 does too.
        match self.last_ncyl_mod {
            true => ncyl % self.cpg,
            false => ncyl - c * self.cpg,
        }
    }
}

fn read_at<R: Read + Seek>(r: &mut R, at: u64, len: usize) -> Result<Vec<u8>, FilesystemError> {
    let mut b = vec![0u8; len];
    r.seek(SeekFrom::Start(at))?;
    r.read_exact(&mut b)?;
    Ok(b)
}

fn write_at<W: Write + Seek>(w: &mut W, at: u64, b: &[u8]) -> Result<(), FilesystemError> {
    w.seek(SeekFrom::Start(at))?;
    w.write_all(b)?;
    Ok(())
}

/// Read the superblock at `partition_offset`; `Ok(None)` when there is no UFS there.
fn open_vol<R: Read + Seek>(r: &mut R, part: u64) -> Result<Option<Vol>, FilesystemError> {
    let mut found = None;
    for sbo in [SB_OFFSET_UFS1, SB_OFF_UFS2] {
        let Ok(sb) = read_at(r, part + sbo, 2048) else {
            continue;
        };
        let magic = [
            sb[MAGIC_OFF],
            sb[MAGIC_OFF + 1],
            sb[MAGIC_OFF + 2],
            sb[MAGIC_OFF + 3],
        ];
        for endian in [UfsEndian::Big, UfsEndian::Little] {
            let m = match endian {
                UfsEndian::Big => u32::from_be_bytes(magic),
                UfsEndian::Little => u32::from_le_bytes(magic),
            };
            let ufs1 = matches!(m, MAGIC_UFS1 | HPUX_MAGIC_LFN | HPUX_MAGIC_FD);
            if m == MAGIC_UFS2 || (ufs1 && sbo == SB_OFFSET_UFS1) {
                found = Some((sb.clone(), endian, sbo, m == MAGIC_UFS2));
            }
        }
        if found.is_some() {
            break;
        }
    }
    let Some((sb, e, sbo, ufs2)) = found else {
        return Ok(None);
    };
    let g = |o: usize| read_i32(&sb, o, e);
    let u = |o: usize| g(o).max(0) as u64;
    let (fsize, frag, sbsize) = (u(FS_FSIZE), u(FS_FRAG), u(FS_SBSIZE));
    if !(512..=65536).contains(&fsize)
        || !fsize.is_power_of_two()
        || !matches!(frag, 1 | 2 | 4 | 8)
        || u(FS_BSIZE) != fsize * frag
        || !(1376..=8192).contains(&sbsize)
    {
        return Err(bad(
            "the UFS superblock's block and fragment sizes are not ones FFS uses",
        ));
    }
    let sb = match sbsize as usize > sb.len() {
        true => read_at(r, part + sbo, sbsize as usize)?,
        false => sb[..sbsize as usize].to_vec(),
    };
    let mut v = Vol {
        endian: e,
        flavour: UfsFlavour::Bsd44,
        sblkno: u(FS_SBLKNO),
        cblkno: u(FS_CBLKNO),
        iblkno: u(FS_IBLKNO),
        dblkno: u(FS_DBLKNO),
        cgoffset: u(FS_CGOFFSET),
        stagger: !(g(FS_CGMASK) as u32) as u64,
        size: u(FS_SIZE),
        ncg: u(FS_NCG),
        fsize,
        frag,
        nspf: u(FS_NSPF),
        csaddr: u(FS_CSADDR),
        cssize: u(FS_CSSIZE),
        cgsize: u(FS_CGSIZE),
        nsect: u(FS_NSECT),
        spc: u(FS_SPC),
        ncyl: u(FS_NCYL),
        cpg: u(FS_CPG),
        ipg: u(FS_IPG),
        fpg: u(FS_FPG),
        nrpos: 0,
        contigsumsize: 0,
        wide: false,
        rot_frozen: false,
        rot_zero: false,
        last_ncyl_mod: false,
        sbo,
        metackhash: 0,
        sb,
    };
    if ufs2 {
        v.size = read_i64(&v.sb, FS_SIZE64, e).max(0) as u64;
        v.csaddr = read_i64(&v.sb, FS_CSADDR64, e).max(0) as u64;
        // No cylinders on UFS2: a group is the unit, as 4.4BSD's synthetic one-cylinder group is.
        (v.cpg, v.spc, v.nspf, v.nsect, v.ncyl) = (1, v.fpg, 1, v.fpg, v.ncg);
    }
    if v.ncg == 0 || v.fpg == 0 || v.ipg == 0 || v.cpg == 0 || v.spc == 0 || v.nspf == 0 {
        return Err(bad(
            "the UFS superblock has a zero group, cylinder or sector count",
        ));
    }
    if v.cgsize == 0 || v.cgsize > fsize * frag * 16 {
        return Err(bad(
            "the UFS superblock's cylinder-group size is out of range",
        ));
    }
    let hdr = read_at(r, part + v.cgtod(0) * fsize, v.cgsize as usize)?;
    v.flavour = if ufs2 {
        if read_u32(&hdr, CG_OFF_MAGIC, e) != CG_MAGIC {
            return Err(bad("UFS2 cylinder group 0 has no magic"));
        }
        UfsFlavour::Ufs2
    } else if v.cgsize as usize > CG43_OFF_MAGIC + 4
        && read_u32(&hdr, CG43_OFF_MAGIC, e) == CG_MAGIC
        && read_u32(&hdr, CG_OFF_MAGIC, e) != CG_MAGIC
    {
        UfsFlavour::Static43
    } else if read_u32(&hdr, CG_OFF_MAGIC, e) != CG_MAGIC {
        return Err(bad(
            "cylinder group 0 has no magic: the superblock is left over from an old \
             file system (swap written over one?)",
        ));
    } else if v.sb[FS_OLD_FLAGS] & FS_FLAGS_UPDATED != 0 || read_u32(&hdr, CG_CLUSTEROFF, e) != 0 {
        UfsFlavour::Bsd44
    } else if g(FS_POSTBLFORMAT) == FS_DYNAMICPOSTBLFMT {
        UfsFlavour::Tahoe
    } else {
        return Err(unsupported(
            "this UFS's cylinder groups are neither 4.3BSD, Tahoe nor 4.4BSD shaped",
        ));
    };
    match v.flavour {
        UfsFlavour::Static43 => v.nrpos = CG43_NRPOS,
        UfsFlavour::Tahoe => v.nrpos = u(FS_NRPOS),
        UfsFlavour::Bsd44 => {
            v.nrpos = u(FS_NRPOS).max(1);
            v.contigsumsize = u(FS_CONTIGSUMSIZE);
            v.wide = v.sb[FS_OLD_FLAGS] & FS_FLAGS_UPDATED != 0;
        }
        UfsFlavour::Ufs2 => {
            v.nrpos = 1;
            v.contigsumsize = u(FS_CONTIGSUMSIZE);
            v.wide = true;
        }
    }
    if v.modern() {
        let cg = cg_layout(&v, 0, hdr)?;
        let n = (cg.rot_cyls * 4) as usize;
        v.rot_frozen = true;
        v.rot_zero = cg.hdr[cg.btot..cg.btot + n].iter().all(|b| *b == 0);
    }
    // Which `cg_ncyl` rule the last group follows: what it says, when the two rules differ there.
    let last = read_at(r, part + v.cgtod(v.ncg - 1) * fsize, 32)?;
    let (by_mod, by_rest) = (v.ncyl % v.cpg, v.ncyl.saturating_sub((v.ncg - 1) * v.cpg));
    let on_disk = read_i16(&last, CG_NCYL, e).max(0) as u64;
    v.last_ncyl_mod = match (on_disk == by_mod, on_disk == by_rest, by_mod == by_rest) {
        (true, false, _) => true,
        (false, true, _) => false,
        // Solaris stamps fs_state; SunOS 4.1, which shares the Tahoe groups, leaves it zero.
        _ => match v.flavour {
            UfsFlavour::Static43 => true,
            UfsFlavour::Tahoe => read_i32(&v.sb, 1336, e) == 0,
            UfsFlavour::Bsd44 | UfsFlavour::Ufs2 => false,
        },
    };
    if v.flavour == UfsFlavour::Static43 && (v.cpg > CG43_MAXCPG || v.ipg > 2048) {
        return Err(bad(
            "a 4.3BSD group holds at most 32 cylinders and 2048 inodes",
        ));
    }
    if v.modern() {
        v.metackhash = read_u32(&v.sb, FS_METACKHASH, e);
        if v.metackhash & !(CK_SUPERBLOCK | CK_CYLGRP | CK_INODE | CK_INDIR | CK_DIR) != 0 {
            return Err(unsupported(
                "this volume asks for check-hashes the grower does not know",
            ));
        }
        if read_i32(&v.sb, FS_FLAGS, e) & FS_UNHANDLED_FLAGS != 0 {
            return Err(unsupported(
                "a journal (SU+J, gjournal or WAPBL) or NFSv4 ACLs are not handled by the grower",
            ));
        }
        if (0..20).any(|i| read_u32(&v.sb, FS_SNAPINUM + i * 4, e) != 0) {
            return Err(unsupported("a volume with snapshots cannot grow here"));
        }
    }
    if !v.modern() && !(1..=8).contains(&v.nrpos) {
        return Err(bad("the rotational-position count is out of range"));
    }
    // The size rules below have to give back what the volume says before they are trusted.
    if v.ncyl_for(v.size) != v.ncyl && !v.modern() {
        return Err(unsupported(format!(
            "fs_ncyl is {} where {} fragments make {} cylinders",
            v.ncyl,
            v.size,
            v.ncyl_for(v.size)
        )));
    }
    if v.ncg_for(v.size) != v.ncg {
        return Err(unsupported(format!(
            "fs_ncg is {} where {} fragments make {} groups",
            v.ncg,
            v.size,
            v.ncg_for(v.size)
        )));
    }
    // HP-UX's mkfs leaves room in the summary for more groups; it must at least hold these.
    let exact = v.cssize == (v.ncg * CSUM_SIZE).next_multiple_of(fsize);
    let roomy = v.flavour == UfsFlavour::Static43
        && v.cssize >= v.ncg * CSUM_SIZE
        && v.cssize % fsize == 0
        && read_u32(&v.sb, MAGIC_OFF, e) != MAGIC_UFS1;
    if !exact && !roomy {
        return Err(unsupported(
            "fs_cssize is not the size this many groups take",
        ));
    }
    Ok(Some(v))
}

/// One cylinder group header, with where its maps live.
#[derive(Clone)]
struct Cg {
    c: u64,
    hdr: Vec<u8>,
    iused: usize,
    free: usize,
    btot: usize,
    b: usize,
    /// Cylinders the rotational tables cover; zero when the volume keeps none.
    rot_cyls: u64,
    clustersum: usize,
    cluster: usize,
}

fn cg_layout(v: &Vol, c: u64, hdr: Vec<u8>) -> Result<Cg, FilesystemError> {
    let e = v.endian;
    let len = hdr.len();
    let off = |o: usize| read_u32(&hdr, o, e) as usize;
    let (iused, free, btot, b, rot_cyls, clustersum, cluster) = match v.flavour {
        UfsFlavour::Static43 => {
            if read_u32(&hdr, CG43_OFF_MAGIC, e) != CG_MAGIC {
                return Err(bad(format!("cylinder group {c} has no magic")));
            }
            let free = CG43_OFF_FREE;
            (CG43_OFF_IUSED, free, CG43_BTOT, CG43_B, v.cpg, 0, 0)
        }
        _ => {
            if read_u32(&hdr, CG_OFF_MAGIC, e) != CG_MAGIC {
                return Err(bad(format!("cylinder group {c} has no magic")));
            }
            let (btot, b) = (off(CG_BTOTOFF), off(CG_BOFF));
            let cyls = match b > btot && btot > 0 {
                true => ((b - btot) / 4) as u64,
                false => 0,
            };
            (
                off(CG_IUSEDOFF),
                off(CG_FREEOFF),
                btot,
                b,
                cyls,
                off(CG_CLUSTERSUMOFF),
                off(CG_CLUSTEROFF),
            )
        }
    };
    let fits = |at: usize, n: u64| at as u64 + n <= len as u64;
    let nblk = v.fpg / v.frag;
    if !fits(iused, v.ipg.div_ceil(8))
        || !fits(free, v.fpg.div_ceil(8))
        || (rot_cyls > 0 && !fits(b, rot_cyls * v.nrpos * 2))
        || (cluster > 0 && !fits(cluster, nblk.div_ceil(8)))
        || (clustersum > 0 && !fits(clustersum, (v.contigsumsize + 1) * 4))
    {
        return Err(bad(format!(
            "cylinder group {c}'s maps run past its {len}-byte header"
        )));
    }
    Ok(Cg {
        c,
        hdr,
        iused,
        free,
        btot,
        b,
        rot_cyls,
        clustersum,
        cluster,
    })
}

fn read_cg<R: Read + Seek>(r: &mut R, part: u64, v: &Vol, c: u64) -> Result<Cg, FilesystemError> {
    let hdr = read_at(r, part + v.cgtod(c) * v.fsize, v.cgsize as usize)?;
    if read_i32(&hdr, CG_CGX, v.endian) as u64 != c {
        return Err(bad(format!(
            "cylinder group {c} names itself group {}",
            read_i32(&hdr, CG_CGX, v.endian)
        )));
    }
    cg_layout(v, c, hdr)
}

impl Cg {
    fn is_free(&self, f: u64) -> bool {
        self.hdr[self.free + (f / 8) as usize] & (1 << (f % 8)) != 0
    }
    fn set_free(&mut self, f: u64, free: bool) {
        let byte = &mut self.hdr[self.free + (f / 8) as usize];
        match free {
            true => *byte |= 1 << (f % 8),
            false => *byte &= !(1 << (f % 8)),
        }
    }
    fn ndblk(&self, v: &Vol) -> u64 {
        read_i32(&self.hdr, CG_NDBLK, v.endian).max(0) as u64
    }
    fn cs(&self, v: &Vol) -> [i64; 4] {
        let e = v.endian;
        [0, 1, 2, 3].map(|i| i64::from(read_i32(&self.hdr, CG_CS + i * 4, e)))
    }

    /// Recompute everything `fsck`'s pass 5 derives from the free map, as `(field, bytes)`.
    fn derived(&self, v: &Vol) -> Vec<(&'static str, usize, Vec<u8>)> {
        let e = v.endian;
        let ndblk = self.ndblk(v);
        let (mut nbfree, mut nffree) = (0i32, 0i32);
        let mut frsum = [0i32; 8];
        let mut btot = vec![0i32; self.rot_cyls as usize];
        let mut bpos = vec![0i16; (self.rot_cyls * v.nrpos) as usize];
        let nblk = v.fpg / v.frag;
        let mut cmap = vec![0u8; nblk.div_ceil(8) as usize];
        let mut runs = vec![0i32; (v.contigsumsize + 1) as usize];
        let mut run = 0u64;
        let mut b = 0u64;
        while b * v.frag < ndblk {
            let base = b * v.frag;
            let free: Vec<bool> = (0..v.frag)
                .map(|i| base + i < ndblk && self.is_free(base + i))
                .collect();
            if free.iter().all(|f| *f) {
                nbfree += 1;
                if self.rot_cyls > 0 {
                    let sector = base * v.nspf;
                    let cyl = sector / v.spc;
                    if cyl < self.rot_cyls {
                        btot[cyl as usize] += 1;
                        let rpos = (sector % v.spc % v.nsect) * v.nrpos / v.nsect;
                        bpos[(cyl * v.nrpos + rpos) as usize] += 1;
                    }
                }
                cmap[(b / 8) as usize] |= 1 << (b % 8);
                run += 1;
            } else {
                if run > 0 && !runs.is_empty() {
                    runs[run.min(v.contigsumsize) as usize] += 1;
                }
                run = 0;
                // ffs_fragacct: every maximal run of free fragments in a partly used block.
                let mut len = 0usize;
                for f in free.iter().chain(std::iter::once(&false)) {
                    match *f {
                        true => len += 1,
                        false if len > 0 => {
                            frsum[len] += 1;
                            nffree += len as i32;
                            len = 0;
                        }
                        false => {}
                    }
                }
            }
            b += 1;
        }
        if run > 0 && !runs.is_empty() {
            runs[run.min(v.contigsumsize) as usize] += 1;
        }
        let mut out = Vec::new();
        let mut i32s = |name, at: usize, vals: &[i32]| {
            let mut buf = vec![0u8; vals.len() * 4];
            for (i, x) in vals.iter().enumerate() {
                write_i32(&mut buf, i * 4, *x, e);
            }
            out.push((name, at, buf));
        };
        i32s("cs_nbfree", CG_CS + 4, &[nbfree]);
        i32s("cs_nffree", CG_CS + 12, &[nffree]);
        i32s("cg_frsum", CG_FRSUM + 4, &frsum[1..v.frag as usize]);
        if self.rot_cyls > 0 {
            i32s("cg_btot", self.btot, &btot);
        }
        if self.cluster > 0 && v.contigsumsize > 0 {
            // Slot 0 is never used, and on 4.4BSD overlaps the free map's last word.
            i32s("cg_clustersum", self.clustersum + 4, &runs[1..]);
        }
        if self.rot_cyls > 0 {
            let mut buf = vec![0u8; bpos.len() * 2];
            for (i, x) in bpos.iter().enumerate() {
                write_i16(&mut buf, i * 2, *x, e);
            }
            out.push(("cg_b", self.b, buf));
        }
        if self.cluster > 0 {
            let n = (ndblk / v.frag).div_ceil(8) as usize;
            out.push(("cg_clusterfree", self.cluster, cmap[..n].to_vec()));
            let mut nc = vec![0u8; 4];
            write_i32(&mut nc, 0, (ndblk / v.frag) as i32, e);
            out.push(("cg_nclusterblks", CG_NCLUSTERBLKS, nc));
        }
        out
    }

    /// Which derived fields on disk differ from what the free map gives.
    fn mismatches(&self, v: &Vol) -> Vec<&'static str> {
        self.derived(v)
            .into_iter()
            .filter(|(name, _, _)| !(v.rot_frozen && is_rot(name)))
            .filter(|(_, at, bytes)| self.hdr[*at..*at + bytes.len()] != bytes[..])
            .map(|(name, _, _)| name)
            .collect()
    }

    /// Rewrite the derived tables from the free map; `fresh` for a group this grow creates.
    fn recount(&mut self, v: &Vol, fresh: bool) {
        let keep_rot = v.rot_frozen && (!fresh || v.rot_zero);
        if self.rot_cyls > 0 && (!v.rot_frozen || fresh) {
            let n = (self.rot_cyls * 4) as usize;
            self.hdr[self.btot..self.btot + n].fill(0);
            let n = (self.rot_cyls * v.nrpos * 2) as usize;
            self.hdr[self.b..self.b + n].fill(0);
        }
        if self.cluster > 0 {
            let n = (v.fpg / v.frag).div_ceil(8) as usize;
            self.hdr[self.cluster..self.cluster + n].fill(0);
        }
        for (name, at, bytes) in self.derived(v) {
            if keep_rot && is_rot(name) {
                continue;
            }
            self.hdr[at..at + bytes.len()].copy_from_slice(&bytes);
        }
    }
}

fn is_rot(name: &str) -> bool {
    matches!(name, "cg_btot" | "cg_b")
}

/// What a grow will do, worked out before any write.
#[derive(Debug, Clone, PartialEq, Eq)]
pub struct UfsGrowPlan {
    pub flavour: UfsFlavour,
    pub old_frags: u64,
    pub new_frags: u64,
    pub fsize: u64,
    pub old_groups: u64,
    pub new_groups: u64,
    /// The cylinder summary had to move into the first new group.
    pub summary_moved: bool,
    /// File runs moved out of the way of a summary that must stay at group 0.
    pub files_moved: usize,
}

/// A UFS1 superblock whose cylinder group 0 is gone: what swap written over an old file system
/// looks like. Nothing there is a live volume.
pub fn ufs_superblock_is_stale<R: Read + Seek>(reader: &mut R, partition_offset: u64) -> bool {
    matches!(open_vol(reader, partition_offset), Err(FilesystemError::InvalidData(m)) if m.contains("left over"))
}

/// Why the UFS at `partition_offset` cannot grow, or `None` when it can (or is not UFS).
pub fn ufs_grow_blocker<R: Read + Seek>(reader: &mut R, partition_offset: u64) -> Option<String> {
    match open_vol(reader, partition_offset) {
        Ok(Some(v)) => check_groups(reader, partition_offset, &v)
            .err()
            .map(|e| e.to_string()),
        Ok(None) => None,
        Err(e) => Some(e.to_string()),
    }
}

/// The groups a grow rewrites must have derived tables this module reproduces exactly.
fn check_groups<R: Read + Seek>(r: &mut R, part: u64, v: &Vol) -> Result<(), FilesystemError> {
    let cs_cg = v.csaddr / v.fpg;
    let mut seen = Vec::new();
    for c in [0, cs_cg, v.ncg.saturating_sub(2), v.ncg - 1] {
        if c >= v.ncg || seen.contains(&c) {
            continue;
        }
        seen.push(c);
        let cg = read_cg(r, part, v, c)?;
        let copy = read_at(r, part + v.cgsblock(c) * v.fsize + MAGIC_OFF as u64, 4)?;
        // Every copy carries the primary's magic: HP-UX HFS keeps its own.
        let magic = read_u32(&v.sb, MAGIC_OFF, v.endian);
        if read_u32(&copy, 0, v.endian) != magic {
            return Err(unsupported(format!(
                "cylinder group {c} keeps no superblock copy where FFS puts one"
            )));
        }
        let off = cg.mismatches(v);
        if !off.is_empty() {
            return Err(unsupported(format!(
                "cylinder group {c}'s {} are not what its free map gives (run fsck, or this \
                 {} volume keeps them some other way)",
                off.join(", "),
                v.flavour.name()
            )));
        }
    }
    Ok(())
}

/// Plan growing the UFS at `partition_offset` to `new_size_bytes`, reading only.
pub fn plan_ufs_grow<R: Read + Seek>(
    reader: &mut R,
    partition_offset: u64,
    new_size_bytes: u64,
) -> Result<Option<UfsGrowPlan>, FilesystemError> {
    let Some(v) = open_vol(reader, partition_offset)? else {
        return Ok(None);
    };
    let (target, ncg) = target_size(&v, new_size_bytes)?;
    check_groups(reader, partition_offset, &v)?;
    let place = summary_place(reader, partition_offset, &v, target, ncg)?;
    let summary_moved = matches!(place, Summary::Moved(_));
    let files_moved = match &place {
        Summary::Evict(runs) => runs.len(),
        _ => 0,
    };
    Ok(Some(UfsGrowPlan {
        flavour: v.flavour,
        old_frags: v.size,
        new_frags: target,
        fsize: v.fsize,
        old_groups: v.ncg,
        new_groups: ncg,
        summary_moved,
        files_moved,
    }))
}

/// SunOS 4 and NeXTSTEP 3 seek their raw disks with a 32-bit signed `off_t`, so their fsck
/// cannot reach a file system past 2 GiB (NeXTSTEP's says "CANNOT SEEK").
const OFF_T_LIMIT: u64 = 1 << 31;

impl Vol {
    /// The largest this volume's own systems can use, in bytes, when they have a limit.
    fn size_limit(&self) -> Option<u64> {
        let sunos41 =
            self.flavour == UfsFlavour::Tahoe && read_i32(&self.sb, 1336, self.endian) == 0;
        (self.flavour == UfsFlavour::Static43 || sunos41).then_some(OFF_T_LIMIT)
    }
}

/// The most the UFS at `partition_offset` can grow to, in bytes, when its systems set a limit.
pub fn ufs_size_limit<R: Read + Seek>(reader: &mut R, partition_offset: u64) -> Option<u64> {
    open_vol(reader, partition_offset)
        .ok()
        .flatten()
        .and_then(|v| v.size_limit())
}

/// The new size in fragments and its group count, refusing a shrink.
fn target_size(v: &Vol, new_size_bytes: u64) -> Result<(u64, u64), FilesystemError> {
    if let Some(limit) = v.size_limit().filter(|l| new_size_bytes > *l) {
        return Err(unsupported(format!(
            "SunOS 4 and NeXTSTEP 3 address a file system with 32-bit offsets, so this {} volume \
             can grow to {} MiB at most",
            v.flavour.name(),
            limit >> 20
        )));
    }
    let mut target = new_size_bytes / v.fsize;
    // Sun and SunOS volumes end on a cylinder; keep a grown one doing so.
    let cyl_frags = v.spc / v.nspf;
    if !v.modern() && v.spc % v.nspf == 0 && v.size % cyl_frags == 0 {
        target -= target % cyl_frags;
    }
    if target < v.size {
        return Err(unsupported(format!(
            "UFS cannot shrink in place ({} to {} fragments)",
            v.size, target
        )));
    }
    let mut ncg = v.ncg_for(target);
    // A last group too short for its own metadata and one block is dropped, as growfs does.
    let last = ncg - 1;
    if ncg > v.ncg && target - v.cgbase(last) < v.cgdmin(last) - v.cgbase(last) + v.frag {
        target = v.cgbase(last);
        ncg = last;
    }
    if target < v.size {
        target = v.size;
        ncg = v.ncg;
    }
    if v.ncg_for(target) != ncg {
        return Err(bad(
            "the new size does not divide into whole groups the way FFS counts them",
        ));
    }
    if ncg > i32::MAX as u64 || target > i32::MAX as u64 {
        return Err(unsupported(
            "UFS1 counts fragments in 32 bits; the new size is past that",
        ));
    }
    Ok((target, ncg))
}

/// One run of a file in the way of the growing summary, and the block it moves to.
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
struct Evict {
    inode: u64,
    regular: bool,
    slot: usize,
    from: u64,
    len: u64,
    to: u64,
}

/// Where the grown summary goes.
#[derive(Debug, Clone, PartialEq, Eq)]
enum Summary {
    /// Extended where it is, into free fragments.
    InPlace,
    /// Moved into the first new group (4.4BSD, whose fsck follows `fs_csaddr`).
    Moved(u64),
    /// Kept at group 0's data start, as a 4.3BSD-family fsck reserves it, with these runs moved
    /// into the first new group to make room.
    Evict(Vec<Evict>),
}

fn summary_place<R: Read + Seek>(
    r: &mut R,
    part: u64,
    v: &Vol,
    target: u64,
    ncg: u64,
) -> Result<Summary, FilesystemError> {
    let old = v.cs_frags(v.cssize);
    let new = v.cs_frags((ncg * CSUM_SIZE).next_multiple_of(v.fsize));
    if new <= old {
        return Ok(Summary::InPlace);
    }
    let old_fsck = !v.modern();
    // SunOS, Solaris and NeXTSTEP's fsck reserve `cgdmin(0)..+cssize` whatever fs_csaddr says.
    if old_fsck && v.csaddr != v.cgdmin(0) {
        return Err(unsupported(
            "the cylinder summary is not at group 0's data start, where this volume's fsck looks",
        ));
    }
    let c = v.csaddr / v.fpg;
    let rel = v.csaddr - v.cgbase(c);
    let cg = read_cg(r, part, v, c)?;
    let ndblk_now = cg.ndblk(v);
    let ndblk_new = match c + 1 == v.ncg {
        true => v.ndblk(c, target),
        false => ndblk_now,
    };
    if (rel + old..rel + new).any(|f| f >= ndblk_new) {
        return Err(unsupported("the cylinder summary would run past its group"));
    }
    let blocked: Vec<u64> = (rel + old..rel + new)
        .filter(|&f| f < ndblk_now && !cg.is_free(f))
        .map(|f| v.cgbase(c) + f)
        .collect();
    if blocked.is_empty() {
        return Ok(Summary::InPlace);
    }
    if ncg == v.ncg {
        return Err(unsupported(
            "the cylinder summary has to grow but has no room",
        ));
    }
    let first = v.ncg;
    if !old_fsck {
        let at = v.cgdmin(first);
        if at + new > v.cgbase(first) + v.ndblk(first, target) {
            return Err(unsupported(
                "the first new group is too small for the cylinder summary",
            ));
        }
        return Ok(Summary::Moved(at));
    }
    let mut runs = find_owners(r, part, v, &blocked)?;
    let mut next = v.cgdmin(first).next_multiple_of(v.frag);
    let limit = v.cgbase(first) + v.ndblk(first, target);
    for run in runs.iter_mut() {
        if next + v.frag > limit {
            return Err(unsupported(
                "the first new group has no room for the files in the summary's way",
            ));
        }
        run.to = next;
        next += v.frag;
    }
    Ok(Summary::Evict(runs))
}

const IFMT: u16 = 0o170000;
const IFDIR: u16 = 0o040000;
const IFREG: u16 = 0o100000;
const IFLNK: u16 = 0o120000;

/// The direct-pointer runs that hold `blocked`; refuses what only an indirect block reaches.
fn find_owners<R: Read + Seek>(
    r: &mut R,
    part: u64,
    v: &Vol,
    blocked: &[u64],
) -> Result<Vec<Evict>, FilesystemError> {
    let e = v.endian;
    let bsize = v.fsize * v.frag;
    let hit = |a: u64, n: u64| blocked.iter().any(|f| (a..a + n).contains(f));
    let mut runs: Vec<Evict> = Vec::new();
    for c in 0..v.ncg {
        let table = read_at(r, part + v.cgimin(c) * v.fsize, (v.ipg * DINODE1) as usize)?;
        for i in 0..v.ipg {
            let d = &table[(i * DINODE1) as usize..((i + 1) * DINODE1) as usize];
            let mode = crate::ufs::read_u16(d, 0, e);
            let kind = mode & IFMT;
            let blocks = read_i32(d, 104, e);
            if !matches!(kind, IFDIR | IFREG | IFLNK) || (kind == IFLNK && blocks == 0) {
                continue;
            }
            let inode = c * v.ipg + i;
            let size = read_i64(d, 8, e).max(0) as u64;
            for slot in 0..12usize {
                let a = read_i32(d, 40 + slot * 4, e).max(0) as u64;
                if a == 0 {
                    continue;
                }
                let last = size.saturating_sub(1) / bsize == slot as u64;
                let len = match last {
                    true => (size - slot as u64 * bsize)
                        .div_ceil(v.fsize)
                        .clamp(1, v.frag),
                    false => v.frag,
                };
                if hit(a, len) {
                    let regular = kind == IFREG;
                    runs.push(Evict {
                        inode,
                        regular,
                        slot,
                        from: a,
                        len,
                        to: 0,
                    });
                }
            }
            for level in 0..3usize {
                let a = read_i32(d, 88 + level * 4, e).max(0) as u64;
                if a != 0 && reaches(r, part, v, a, level, &hit)? {
                    return Err(unsupported(format!(
                        "inode {inode} holds a fragment the cylinder summary needs through an \
                         indirect block, which the grower does not move"
                    )));
                }
            }
        }
    }
    let covered = |f: &u64| runs.iter().any(|x| (x.from..x.from + x.len).contains(f));
    if let Some(f) = blocked.iter().find(|f| !covered(f)) {
        return Err(unsupported(format!(
            "fragment {f}, which the cylinder summary needs, is in use but no file holds it"
        )));
    }
    // A SunOS boot block lists /boot's blocks; a /usr/boot symlink is just a file.
    if let Some(boot) = root_entry(r, part, v, b"boot")? {
        if runs.iter().any(|x| x.inode == boot && x.regular) {
            return Err(unsupported(
                "/boot sits where the cylinder summary has to grow, and the boot block lists its \
                 blocks; moving it would leave the disk unbootable",
            ));
        }
    }
    Ok(runs)
}

/// Whether the indirect block at `a` (of depth `level`) reaches a fragment `hit` names.
fn reaches<R: Read + Seek>(
    r: &mut R,
    part: u64,
    v: &Vol,
    a: u64,
    level: usize,
    hit: &dyn Fn(u64, u64) -> bool,
) -> Result<bool, FilesystemError> {
    if hit(a, v.frag) {
        return Ok(true);
    }
    let bsize = (v.fsize * v.frag) as usize;
    let blk = read_at(r, part + a * v.fsize, bsize)?;
    for k in 0..bsize / 4 {
        let p = read_i32(&blk, k * 4, v.endian).max(0) as u64;
        if p == 0 {
            continue;
        }
        let found = match level {
            0 => hit(p, v.frag),
            _ => reaches(r, part, v, p, level - 1, hit)?,
        };
        if found {
            return Ok(true);
        }
    }
    Ok(false)
}

/// The inode the root directory names `name`, in the 16-bit `d_namlen` form these volumes use.
fn root_entry<R: Read + Seek>(
    r: &mut R,
    part: u64,
    v: &Vol,
    name: &[u8],
) -> Result<Option<u64>, FilesystemError> {
    let e = v.endian;
    let root = read_at(
        r,
        part + v.cgimin(0) * v.fsize + 2 * DINODE1,
        DINODE1 as usize,
    )?;
    let size = read_i64(&root, 8, e).max(0) as u64;
    let bsize = v.fsize * v.frag;
    for slot in 0..12usize {
        if slot as u64 * bsize >= size {
            break;
        }
        let a = read_i32(&root, 40 + slot * 4, e).max(0) as u64;
        if a == 0 {
            continue;
        }
        let n = (size - slot as u64 * bsize).min(bsize) as usize;
        let blk = read_at(r, part + a * v.fsize, n)?;
        let mut o = 0usize;
        while o + 8 <= blk.len() {
            let ino = read_u32(&blk, o, e) as u64;
            let reclen = crate::ufs::read_u16(&blk, o + 4, e) as usize;
            let namlen = crate::ufs::read_u16(&blk, o + 6, e) as usize;
            if reclen < 8 || o + reclen > blk.len() {
                break;
            }
            if ino != 0 && o + 8 + namlen <= blk.len() && &blk[o + 8..o + 8 + namlen] == name {
                return Ok(Some(ino));
            }
            o += reclen;
        }
    }
    Ok(None)
}

/// Grow the UFS at `partition_offset` to fill `new_size_bytes`. A no-op when no UFS1 is there;
/// every refusal comes before the first write. See the module docs.
pub fn resize_ufs_in_place<F: Read + Write + Seek>(
    file: &mut F,
    partition_offset: u64,
    new_size_bytes: u64,
    log_cb: &mut impl FnMut(&str),
) -> Result<Option<UfsGrowPlan>, FilesystemError> {
    let Some(v) = open_vol(file, partition_offset)? else {
        return Ok(None);
    };
    if new_size_bytes / v.fsize < v.size {
        check_groups(file, partition_offset, &v)?;
        return shrink::shrink_ufs(file, partition_offset, &v, new_size_bytes, log_cb);
    }
    let (target, ncg) = target_size(&v, new_size_bytes)?;
    if target == v.size {
        log_cb("UFS: already this size");
        return Ok(None);
    }
    check_groups(file, partition_offset, &v)?;
    let place = summary_place(file, partition_offset, &v, target, ncg)?;
    let (csaddr, moved) = match place {
        Summary::Moved(at) => (at, true),
        _ => (v.csaddr, false),
    };
    let evicted = match place {
        Summary::Evict(runs) => runs,
        _ => Vec::new(),
    };
    let part = partition_offset;
    let e = v.endian;
    let new_cssize = (ncg * CSUM_SIZE).next_multiple_of(v.fsize).max(v.cssize);
    let (old_csf, new_csf) = (v.cs_frags(v.cssize), v.cs_frags(new_cssize));
    let ncyl = match v.flavour {
        UfsFlavour::Bsd44 | UfsFlavour::Ufs2 => ncg,
        _ => v.ncyl_for(target),
    };

    // The summary as it is, for every old group's counters.
    let mut summary = read_at(
        file,
        part + v.csaddr * v.fsize,
        (old_csf * v.fsize) as usize,
    )?;
    summary.resize(new_cssize as usize, 0);
    let mut changed: Vec<Cg> = Vec::new();
    let mut old_cs_sum = [0i64; 4];

    // 1. The old last group grows to a full one, or to the new end.
    let last = v.ncg - 1;
    let mut tail = read_cg(file, part, &v, last)?;
    let (old_nd, new_nd) = (tail.ndblk(&v), v.ndblk(last, target));
    old_cs_sum = add(old_cs_sum, tail.cs(&v), 1);
    for f in old_nd..new_nd {
        tail.set_free(f, true);
    }
    write_i32(&mut tail.hdr, CG_NDBLK, new_nd as i32, e);
    if v.flavour != UfsFlavour::Ufs2 {
        write_i16(&mut tail.hdr, CG_NCYL, v.cg_ncyl(last, ncg, ncyl) as i16, e);
    }
    changed.push(tail);

    // 2. The summary: extended where it is, or moved into the first new group.
    let template = read_cg(file, part, &v, if v.ncg > 1 { v.ncg - 2 } else { 0 })?;
    let mut fresh: Vec<Cg> = Vec::new();
    for c in v.ncg..ncg {
        fresh.push(new_group(&v, &template, c, target, ncg, ncyl));
    }
    let take = |cgs: &mut Vec<Cg>, frag: u64, free: bool| {
        let c = frag / v.fpg;
        if let Some(cg) = cgs.iter_mut().find(|g| g.c == c) {
            cg.set_free(frag - v.cgbase(c), free);
            return true;
        }
        false
    };
    if moved {
        let c_old = v.csaddr / v.fpg;
        if !changed.iter().any(|g| g.c == c_old) {
            let cg = read_cg(file, part, &v, c_old)?;
            old_cs_sum = add(old_cs_sum, cg.cs(&v), 1);
            changed.push(cg);
        }
        for f in v.csaddr..v.csaddr + old_csf {
            take(&mut changed, f, true);
        }
        for f in csaddr..csaddr + new_csf {
            take(&mut fresh, f, false);
        }
    } else {
        // Runs in the summary's way go to the first new group; their old fragments become summary.
        for x in &evicted {
            for f in x.to..x.to + x.len {
                take(&mut fresh, f, false);
            }
            for f in x.from..x.from + x.len {
                let c = f / v.fpg;
                if !changed.iter().any(|g| g.c == c) {
                    let cg = read_cg(file, part, &v, c)?;
                    old_cs_sum = add(old_cs_sum, cg.cs(&v), 1);
                    changed.push(cg);
                }
                take(&mut changed, f, true);
            }
        }
        for f in csaddr + old_csf..csaddr + new_csf {
            let c = f / v.fpg;
            if !changed.iter().any(|g| g.c == c) {
                let cg = read_cg(file, part, &v, c)?;
                old_cs_sum = add(old_cs_sum, cg.cs(&v), 1);
                changed.push(cg);
            }
            take(&mut changed, f, false);
        }
    }
    for (cg, new) in changed
        .iter_mut()
        .map(|g| (g, false))
        .chain(fresh.iter_mut().map(|g| (g, true)))
    {
        cg.recount(&v, new);
        let at = (cg.c * CSUM_SIZE) as usize;
        summary[at..at + 16].copy_from_slice(&cg.hdr[CG_CS..CG_CS + 16]);
    }
    let new_cs_sum = changed
        .iter()
        .chain(fresh.iter())
        .fold([0i64; 4], |acc, g| add(acc, g.cs(&v), 1));
    let delta = add(new_cs_sum, old_cs_sum, -1);

    // 3. The superblock, every copy the same.
    let mut sb = v.sb.clone();
    let ufs2 = v.flavour == UfsFlavour::Ufs2;
    let old_dsize = match ufs2 {
        true => read_i64(&sb, FS_DSIZE64, e),
        false => i64::from(read_i32(&sb, FS_DSIZE, e)),
    };
    let dsize = old_dsize + (target - v.size) as i64
        - ((ncg - v.ncg) * (v.dblkno - v.sblkno)) as i64
        - (new_csf - old_csf) as i64;
    // UFS2 keeps its sizes in the 64-bit fields and leaves the old ones zero.
    if !ufs2 {
        write_i32(&mut sb, FS_SIZE, target as i32, e);
        write_i32(&mut sb, FS_DSIZE, dsize as i32, e);
        write_i32(&mut sb, FS_NCYL, ncyl as i32, e);
        write_i32(&mut sb, FS_CSADDR, csaddr as i32, e);
    }
    write_i32(&mut sb, FS_NCG, ncg as i32, e);
    write_i32(&mut sb, FS_CSSIZE, new_cssize as i32, e);
    let old32 = [0, 1, 2, 3].map(|i| i64::from(read_i32(&sb, FS_CSTOTAL + i * 4, e)));
    if v.wide {
        let old64 = [0, 1, 2, 3].map(|i| read_i64(&sb, FS_CSTOTAL64 + i * 8, e));
        for (i, x) in add(old64, delta, 1).iter().enumerate() {
            write_i64(&mut sb, FS_CSTOTAL64 + i * 8, *x, e);
        }
        // NetBSD leaves the 32-bit totals from newfs time; they are kept in step only if they were.
        if old32 == old64 {
            write_totals32(&mut sb, add(old32, delta, 1), e);
        }
        if read_i64(&sb, FS_SIZE64, e) == v.size as i64 {
            write_i64(&mut sb, FS_SIZE64, target as i64, e);
            write_i64(&mut sb, FS_DSIZE64, dsize, e);
            write_i64(&mut sb, FS_CSADDR64, csaddr as i64, e);
        }
    } else {
        write_totals32(&mut sb, add(old32, delta, 1), e);
    }

    // 4. Writes: new groups, changed groups, the summary, the copies, the primary last.
    log_cb(&format!(
        "UFS ({}): {} -> {} fragments of {} bytes, {} -> {} cylinder groups{}",
        v.flavour.name(),
        v.size,
        target,
        v.fsize,
        v.ncg,
        ncg,
        match moved {
            true => ", cylinder summary moved to the first new group",
            false => "",
        }
    ));
    let zeros = vec![0u8; ZERO_CHUNK];
    for x in &evicted {
        let data = read_at(file, part + x.from * v.fsize, (x.len * v.fsize) as usize)?;
        write_at(file, part + x.to * v.fsize, &data)?;
        let at = v.cgimin(x.inode / v.ipg) * v.fsize
            + (x.inode % v.ipg) * DINODE1
            + 40
            + x.slot as u64 * 4;
        let mut ptr = [0u8; 4];
        write_i32(&mut ptr, 0, x.to as i32, e);
        write_at(file, part + at, &ptr)?;
        log_cb(&format!(
            "UFS: inode {} block {} moved from fragment {} to {} for the cylinder summary",
            x.inode, x.slot, x.from, x.to
        ));
    }
    for cg in &fresh {
        let table = part + v.cgimin(cg.c) * v.fsize;
        match v.flavour {
            // UFS2 initialises its inode tables lazily: only the first blocks, each with a di_gen.
            UfsFlavour::Ufs2 => {
                let mut blk = vec![0u8; (v.initedi() * 256) as usize];
                for i in 0..v.initedi() {
                    let gen = 0x9E37_79B9u32.wrapping_mul((cg.c * v.ipg + i + 1) as u32) | 1;
                    write_u32(&mut blk, (i * 256) as usize + DI2_GEN, gen, e);
                }
                write_at(file, table, &blk)?;
            }
            _ => zero_unless_zero(file, table, v.ipg * v.inode_size(), &zeros)?,
        }
        write_at(file, part + v.cgtod(cg.c) * v.fsize, &v.stamped(&cg.hdr))?;
    }
    for cg in &changed {
        write_at(file, part + v.cgtod(cg.c) * v.fsize, &v.stamped(&cg.hdr))?;
    }
    write_at(file, part + csaddr * v.fsize, &summary)?;
    if v.metackhash & CK_SUPERBLOCK != 0 {
        sb[FS_CKHASH..FS_CKHASH + 4].fill(0);
        let h = !crc32c::crc32c(&sb);
        write_u32(&mut sb, FS_CKHASH, h, e);
    }
    for c in 0..ncg {
        write_at(file, part + v.cgsblock(c) * v.fsize, &sb)?;
    }
    write_at(file, part + v.sbo, &sb)?;
    file.flush()?;
    Ok(Some(UfsGrowPlan {
        flavour: v.flavour,
        old_frags: v.size,
        new_frags: target,
        fsize: v.fsize,
        old_groups: v.ncg,
        new_groups: ncg,
        summary_moved: moved,
        files_moved: evicted.len(),
    }))
}

fn add(a: [i64; 4], b: [i64; 4], sign: i64) -> [i64; 4] {
    [0, 1, 2, 3].map(|i| a[i] + sign * b[i])
}

fn write_totals32(sb: &mut [u8], t: [i64; 4], e: UfsEndian) {
    for (i, x) in t.iter().enumerate() {
        write_i32(sb, FS_CSTOTAL + i * 4, *x as i32, e);
    }
}

/// A new group `c`, its header copied from `template` with its own counts and an empty map.
fn new_group(v: &Vol, template: &Cg, c: u64, size: u64, ncg: u64, ncyl: u64) -> Cg {
    let e = v.endian;
    let mut g = template.clone();
    g.c = c;
    let ndblk = v.ndblk(c, size);
    write_i32(&mut g.hdr, CG_CGX, c as i32, e);
    // UFS2 leaves the old 16-bit counts zero; the template carries each flavour's cg_niblk.
    if v.flavour != UfsFlavour::Ufs2 {
        write_i16(&mut g.hdr, CG_NCYL, v.cg_ncyl(c, ncg, ncyl) as i16, e);
        write_i16(&mut g.hdr, CG_NIBLK, v.ipg as i16, e);
    }
    write_i32(&mut g.hdr, CG_NDBLK, ndblk as i32, e);
    if v.flavour == UfsFlavour::Ufs2 {
        write_i32(&mut g.hdr, CG_INITEDIBLK, v.initedi() as i32, e);
    }
    for i in 0..4 {
        write_i32(&mut g.hdr, CG_CS + i * 4, 0, e);
    }
    for i in 0..3 {
        write_i32(&mut g.hdr, CG_ROTOR + i * 4, 0, e);
    }
    let n = v.ipg.div_ceil(8) as usize;
    g.hdr[g.iused..g.iused + n].fill(0);
    let n = v.fpg.div_ceil(8) as usize;
    g.hdr[g.free..g.free + n].fill(0);
    // Below the superblock copy is free data on every group but the first; then the metadata.
    let (lower, upper) = (v.cgsblock(c) - v.cgbase(c), v.cgdmin(c) - v.cgbase(c));
    for f in (0..lower).chain(upper..ndblk) {
        g.set_free(f, true);
    }
    write_i32(&mut g.hdr, CG_CS + 8, v.ipg as i32, e);
    g
}

/// Zero `len` bytes at `at`, skipping chunks that already read as zero so a sparse end stays so.
fn zero_unless_zero<F: Read + Write + Seek>(
    f: &mut F,
    at: u64,
    len: u64,
    zeros: &[u8],
) -> Result<(), FilesystemError> {
    let mut done = 0u64;
    let mut buf = vec![0u8; zeros.len()];
    while done < len {
        let n = (len - done).min(zeros.len() as u64) as usize;
        f.seek(SeekFrom::Start(at + done))?;
        let got = read_full(f, &mut buf[..n])?;
        if got < n || buf[..n].iter().any(|b| *b != 0) {
            write_at(f, at + done, &zeros[..n])?;
        }
        done += n as u64;
    }
    Ok(())
}

fn read_full<R: Read>(r: &mut R, buf: &mut [u8]) -> Result<usize, FilesystemError> {
    let mut got = 0;
    while got < buf.len() {
        match r.read(&mut buf[got..])? {
            0 => break,
            n => got += n,
        }
    }
    Ok(got)
}

#[cfg(test)]
#[path = "ufs_resize_tests.rs"]
mod tests;

#[path = "ufs_shrink.rs"]
mod shrink;
pub use shrink::ufs_shrink_floor;
