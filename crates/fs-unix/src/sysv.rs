//! System V and Xenix filesystems (the V7 family): browse, extract and edit (`sysv/write.rs`).
//!
//! The superblock is the 512 bytes at byte 512 of the volume: `s_isize` (first block past the
//! inode table) at 0, `s_fsize` (volume size in blocks) at 2, the free-block cache, then the
//! inode cache. Its tail identifies the flavour:
//! - **System V** (SVR2 / SVR3, UniSoft UniPlus): `s_magic` `0xFD187E20` at 504, `s_type` at 508
//!   (1 = 512-byte blocks, 2 = 1 KB, 3 = 2 KB);
//! - **Xenix** (Microsoft Xenix 2 / 3, including Xenix on the Lisa): `s_magic` `0x002B5544` at
//!   496, `s_type` at 500 (1 = 512 bytes, 2 = 1 KB).
//!
//! The magic's byte order gives the volume's. 68000 disks are big-endian and pack the superblock on
//! 2-byte boundaries (`s_fsize` at 2, `s_tfree` at 426 on System V and 418 on Xenix); x86 System V
//! is little-endian and aligns each `daddr_t` / `time_t` to 4 bytes (`s_fsize` at 4, `s_tfree` at 432).
//!
//! Inodes are 64 bytes from block 2: mode, link count, uid, gid, size, thirteen 3-byte block
//! addresses (ten direct, then single, double and triple indirect), and the access / modify /
//! change times. A directory is a file of 16-byte entries: a 16-bit inode number and a 14-byte
//! name. Inode 2 is the root.
//!
//! **Editing** (the `write` module) keeps the kernel's own bookkeeping: blocks come from and go back
//! to the superblock's 50-entry free cache, refilled from (and spilled into) chain blocks whose head
//! is a count (16-bit on Xenix, 32-bit on System V) and 50 block numbers; inodes come from the
//! 100-entry free-inode cache, refilled by scanning the inode table for mode 0. `s_tfree`,
//! `s_tinode` and `s_time` are kept, and the superblock is written at sync with `s_fmod` clear.
//! Data reaches the disk before its inode, and an inode before the directory entry naming it.
//!
//! **Limits.** No symbolic links (the V7 family has none). x86 Xenix (whose superblock differs) and
//! PDP-11 middle-endian volumes are not recognised.

use std::collections::BTreeSet;
use std::io::{Read, Seek, SeekFrom, Write};

use disk_core::entry::FileEntry;
use disk_core::filesystem::{Filesystem, FilesystemError};

const SB_OFFSET: u64 = 512;
const SYSV_MAGIC: u32 = 0xFD18_7E20;
const XENIX_MAGIC: u32 = 0x002B_5544;
const INODE_SIZE: usize = 64;
const ROOT_INO: u32 = 2;
const DIRENT: usize = 16;
const NADDR: usize = 13;
const S_IFMT: u16 = 0o170000;
const S_IFDIR: u16 = 0o040000;
const S_IFREG: u16 = 0o100000;
const S_IFLNK: u16 = 0o120000;
/// Guard against a corrupt size: no V7-family volume held a file this large.
const MAX_FILE: u64 = 1 << 32;
/// A directory of 16-byte entries this large would hold a million names; anything bigger is corrupt.
const MAX_DIR: u64 = 16 << 20;

/// Which member of the family a volume is.
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub enum SysvFlavor {
    SystemV,
    Xenix,
}

/// Where a flavour keeps each superblock field, and how wide a free-list chain block's count is.
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub(crate) struct SbLayout {
    pub fsize: usize,
    pub nfree: usize,
    pub free: usize,
    pub ninode: usize,
    pub inode: usize,
    pub fmod: usize,
    pub time: usize,
    pub tfree: usize,
    pub tinode: usize,
    pub fname: usize,
    /// Bytes of `df_nfree` at the head of a chain block: 2 on Xenix, 4 on System V.
    pub chain_count: usize,
    /// `s_state` (System V only; Xenix keeps `s_type` there).
    pub state: Option<usize>,
}

/// `s_state` of a clean volume is this minus `s_time`.
pub(crate) const FS_OKAY: u32 = 0x7C26_9D38;

/// 68000 System V (UniPlus): fields packed on 2-byte boundaries.
const SYSV_68K: SbLayout = SbLayout {
    fsize: 2,
    nfree: 6,
    free: 8,
    ninode: 208,
    inode: 210,
    fmod: 412,
    time: 414,
    tfree: 426,
    tinode: 430,
    fname: 432,
    chain_count: 4,
    state: Some(500),
};
/// x86 System V (SVR4 `struct filsys`): 32-bit fields aligned to 4, a pad after `s_ninode`.
const SYSV_X86: SbLayout = SbLayout {
    fsize: 4,
    nfree: 8,
    free: 12,
    ninode: 212,
    inode: 216,
    fmod: 418,
    time: 420,
    tfree: 432,
    tinode: 436,
    fname: 440,
    chain_count: 4,
    state: Some(500),
};
/// 68000 Xenix: as 68000 System V up to `s_time`, then `s_tfree` / `s_tinode` with no `s_dinfo`.
const XENIX_68K: SbLayout = SbLayout {
    fsize: 2,
    nfree: 6,
    free: 8,
    ninode: 208,
    inode: 210,
    fmod: 412,
    time: 414,
    tfree: 418,
    tinode: 422,
    fname: 428,
    chain_count: 2,
    state: None,
};
/// Free blocks and free inodes the superblock caches.
pub(crate) const NICFREE: usize = 50;
pub(crate) const NICINOD: usize = 100;

/// What the superblock says.
#[derive(Debug, Clone)]
pub struct SysvSuperblock {
    pub flavor: SysvFlavor,
    pub big_endian: bool,
    pub(crate) layout: SbLayout,
    pub block_size: u64,
    /// First block past the inode table.
    pub isize: u32,
    /// Volume size in blocks.
    pub fsize: u32,
    pub free_blocks: u32,
    pub volume_name: String,
}

fn rd16(b: &[u8], o: usize, be: bool) -> u16 {
    let v = [b[o], b[o + 1]];
    if be {
        u16::from_be_bytes(v)
    } else {
        u16::from_le_bytes(v)
    }
}

fn rd32(b: &[u8], o: usize, be: bool) -> u32 {
    let v = [b[o], b[o + 1], b[o + 2], b[o + 3]];
    if be {
        u32::from_be_bytes(v)
    } else {
        u32::from_le_bytes(v)
    }
}

impl SysvSuperblock {
    /// Parse the 512-byte superblock, trying each flavour in both byte orders.
    pub fn parse(b: &[u8]) -> Option<Self> {
        if b.len() < 512 {
            return None;
        }
        // 68k packs the superblock on 2-byte boundaries; x86 aligns each daddr_t / time_t to 4.
        for (flavor, be, magic_at, magic, layout) in [
            (SysvFlavor::SystemV, true, 504usize, SYSV_MAGIC, SYSV_68K),
            (SysvFlavor::SystemV, false, 504, SYSV_MAGIC, SYSV_X86),
            (SysvFlavor::Xenix, true, 496, XENIX_MAGIC, XENIX_68K),
        ] {
            {
                if rd32(b, magic_at, be) != magic {
                    continue;
                }
                let block_size = match rd32(b, magic_at + 4, be) {
                    1 => 512,
                    2 => 1024,
                    3 if flavor == SysvFlavor::SystemV => 2048,
                    _ => continue,
                };
                let isize = rd16(b, 0, be) as u32;
                let fsize = rd32(b, layout.fsize, be);
                if isize < 3 || fsize <= isize {
                    continue;
                }
                let volume_name = b[layout.fname..layout.fname + 6]
                    .iter()
                    .take_while(|&&c| c != 0)
                    .filter(|c| c.is_ascii_graphic())
                    .map(|&c| c as char)
                    .collect();
                return Some(SysvSuperblock {
                    flavor,
                    big_endian: be,
                    layout,
                    block_size,
                    isize,
                    fsize,
                    free_blocks: rd32(b, layout.tfree, be),
                    volume_name,
                });
            }
        }
        None
    }
}

/// Whether the volume at `offset` has a System V or Xenix superblock.
pub fn looks_like_sysv<R: Read + Seek>(reader: &mut R, offset: u64) -> bool {
    let mut b = [0u8; 512];
    reader.seek(SeekFrom::Start(offset + SB_OFFSET)).is_ok()
        && reader.read_exact(&mut b).is_ok()
        && SysvSuperblock::parse(&b).is_some()
}

#[derive(Debug, Clone, Default)]
struct Inode {
    mode: u16,
    nlink: u16,
    uid: u16,
    gid: u16,
    size: u64,
    addr: [u32; NADDR],
    atime: u32,
    mtime: u32,
    ctime: u32,
}

impl Inode {
    fn kind(&self) -> u16 {
        self.mode & S_IFMT
    }
}

/// A System V / Xenix volume: read-only, or editable over a writable reader (`write` module).
pub struct SysvFilesystem<R> {
    reader: R,
    offset: u64,
    sb: SysvSuperblock,
    /// The superblock's free caches and counts, loaded on the first edit.
    edit: Option<write::FreeState>,
}

impl<R: Read + Seek> SysvFilesystem<R> {
    /// Open the volume whose first block is at byte `offset`.
    pub fn open(mut reader: R, offset: u64) -> Result<Self, FilesystemError> {
        let mut b = [0u8; 512];
        reader
            .seek(SeekFrom::Start(offset + SB_OFFSET))
            .map_err(FilesystemError::Io)?;
        reader.read_exact(&mut b).map_err(FilesystemError::Io)?;
        let sb = SysvSuperblock::parse(&b)
            .ok_or_else(|| FilesystemError::Parse("no System V / Xenix superblock".into()))?;
        let mut fs = SysvFilesystem {
            reader,
            offset,
            sb,
            edit: None,
        };
        let root = fs.inode(ROOT_INO)?;
        if root.kind() != S_IFDIR {
            return Err(FilesystemError::InvalidData(
                "inode 2 is not a directory".into(),
            ));
        }
        Ok(fs)
    }

    /// The parsed superblock.
    pub fn superblock(&self) -> &SysvSuperblock {
        &self.sb
    }

    fn read_block(&mut self, n: u32, buf: &mut [u8]) -> Result<(), FilesystemError> {
        if n >= self.sb.fsize {
            return Err(FilesystemError::InvalidData(format!(
                "block {n} is past the volume"
            )));
        }
        self.reader
            .seek(SeekFrom::Start(self.offset + n as u64 * self.sb.block_size))
            .map_err(FilesystemError::Io)?;
        self.reader.read_exact(buf).map_err(FilesystemError::Io)
    }

    fn inode(&mut self, ino: u32) -> Result<Inode, FilesystemError> {
        let per = self.sb.block_size as usize / INODE_SIZE;
        if ino == 0 {
            return Err(FilesystemError::InvalidData("inode 0".into()));
        }
        let blk = 2 + (ino - 1) / per as u32;
        if blk >= self.sb.isize {
            return Err(FilesystemError::InvalidData(format!(
                "inode {ino} is past the inode table"
            )));
        }
        let mut b = vec![0u8; self.sb.block_size as usize];
        self.read_block(blk, &mut b)?;
        let o = ((ino - 1) as usize % per) * INODE_SIZE;
        let x = &b[o..o + INODE_SIZE];
        let be = self.sb.big_endian;
        let mut addr = [0u32; NADDR];
        for (k, a) in addr.iter_mut().enumerate() {
            let p = &x[12 + 3 * k..15 + 3 * k];
            *a = if be {
                (p[0] as u32) << 16 | (p[1] as u32) << 8 | p[2] as u32
            } else {
                p[0] as u32 | (p[1] as u32) << 8 | (p[2] as u32) << 16
            };
        }
        Ok(Inode {
            mode: rd16(x, 0, be),
            nlink: rd16(x, 2, be),
            uid: rd16(x, 4, be),
            gid: rd16(x, 6, be),
            size: rd32(x, 8, be) as u64,
            addr,
            atime: rd32(x, 52, be),
            mtime: rd32(x, 56, be),
            ctime: rd32(x, 60, be),
        })
    }

    /// Block holding file block `n`, through the indirect chain; `None` is a hole.
    fn bmap(&mut self, ino: &Inode, n: u64) -> Result<Option<u32>, FilesystemError> {
        let per = self.sb.block_size / 4;
        let (mut level, mut idx) = if n < 10 {
            return Ok(Some(ino.addr[n as usize]).filter(|&a| a != 0));
        } else if n - 10 < per {
            (1u32, n - 10)
        } else if n - 10 - per < per * per {
            (2, n - 10 - per)
        } else {
            (3, n - 10 - per - per * per)
        };
        // A corrupt size can claim more blocks than even the triple-indirect tree holds.
        if idx >= per.pow(level) {
            return Err(FilesystemError::InvalidData(format!(
                "block {n} is past the triple-indirect range"
            )));
        }
        let mut ptr = ino.addr[9 + level as usize];
        let mut buf = vec![0u8; self.sb.block_size as usize];
        while level > 0 {
            if ptr == 0 {
                return Ok(None);
            }
            self.read_block(ptr, &mut buf)?;
            let span = per.pow(level - 1);
            ptr = rd32(&buf, (idx / span) as usize * 4, self.sb.big_endian);
            idx %= span;
            level -= 1;
        }
        Ok(Some(ptr).filter(|&a| a != 0))
    }

    fn copy(&mut self, ino: &Inode, max: u64, out: &mut dyn Write) -> Result<u64, FilesystemError> {
        let size = ino.size.min(max).min(MAX_FILE);
        let bs = self.sb.block_size;
        let mut buf = vec![0u8; bs as usize];
        let mut done = 0u64;
        let mut n = 0u64;
        while done < size {
            match self.bmap(ino, n)? {
                Some(b) => self.read_block(b, &mut buf)?,
                None => buf.iter_mut().for_each(|c| *c = 0),
            }
            let take = bs.min(size - done) as usize;
            out.write_all(&buf[..take]).map_err(FilesystemError::Io)?;
            done += take as u64;
            n += 1;
        }
        Ok(done)
    }

    fn read_all(&mut self, ino: &Inode, max: u64) -> Result<Vec<u8>, FilesystemError> {
        let mut out = Vec::new();
        self.copy(ino, max, &mut out)?;
        Ok(out)
    }
}

impl<R: Read + Seek + Send> Filesystem for SysvFilesystem<R> {
    fn root(&mut self) -> Result<FileEntry, FilesystemError> {
        Ok(FileEntry::new_directory(
            "/".into(),
            "/".into(),
            ROOT_INO as u64,
        ))
    }

    fn list_directory(&mut self, entry: &FileEntry) -> Result<Vec<FileEntry>, FilesystemError> {
        let dir_ino = entry.location as u32;
        let dir = self.inode(dir_ino)?;
        if dir.kind() != S_IFDIR {
            return Err(FilesystemError::InvalidData(format!(
                "{} is not a directory",
                entry.path
            )));
        }
        if dir.size > MAX_DIR {
            return Err(FilesystemError::InvalidData(format!(
                "{}: directory claims {} bytes",
                entry.path, dir.size
            )));
        }
        let data = self.read_all(&dir, MAX_DIR)?;
        let base = entry.path.trim_end_matches('/').to_string();
        let mut seen = BTreeSet::new();
        let mut out = Vec::new();
        for rec in data.chunks_exact(DIRENT) {
            let ino = rd16(rec, 0, self.sb.big_endian) as u32;
            let name: String = rec[2..]
                .iter()
                .take_while(|&&c| c != 0)
                .map(|&c| c as char)
                .collect();
            if ino == 0
                || name.is_empty()
                || name == "."
                || name == ".."
                || !seen.insert(name.clone())
            {
                continue;
            }
            let path = format!("{base}/{name}");
            let fe = match self.inode(ino) {
                Ok(i) => {
                    let mut fe = match i.kind() {
                        S_IFDIR => FileEntry::new_directory(name, path, ino as u64),
                        S_IFREG => FileEntry::new_file(name, path, i.size, ino as u64),
                        S_IFLNK => {
                            let target =
                                String::from_utf8_lossy(&self.read_all(&i, 4096)?).into_owned();
                            FileEntry::new_symlink(name, path, i.size, ino as u64, target)
                        }
                        0o020000 => FileEntry::new_special(
                            name,
                            path,
                            ino as u64,
                            "character device".into(),
                        ),
                        0o060000 => {
                            FileEntry::new_special(name, path, ino as u64, "block device".into())
                        }
                        0o010000 => FileEntry::new_special(name, path, ino as u64, "fifo".into()),
                        _ => FileEntry::new_special(name, path, ino as u64, "special file".into()),
                    };
                    fe.mode = Some(i.mode as u32);
                    fe.uid = Some(i.uid as u32);
                    fe.gid = Some(i.gid as u32);
                    if i.mtime != 0 {
                        fe.modified_unix = Some(i.mtime as u64);
                        fe.modified = Some(disk_core::unix_common::inode::format_unix_timestamp(
                            i.mtime as i64,
                        ));
                    }
                    fe
                }
                Err(_) => FileEntry::new_special(name, path, ino as u64, "unreadable inode".into()),
            };
            out.push(fe);
        }
        Ok(out)
    }

    fn read_file(
        &mut self,
        entry: &FileEntry,
        max_bytes: usize,
    ) -> Result<Vec<u8>, FilesystemError> {
        let ino = self.inode(entry.location as u32)?;
        self.read_all(&ino, max_bytes as u64)
    }

    fn write_file_to(
        &mut self,
        entry: &FileEntry,
        writer: &mut dyn Write,
    ) -> Result<u64, FilesystemError> {
        let ino = self.inode(entry.location as u32)?;
        self.copy(&ino, u64::MAX, writer)
    }

    fn volume_label(&self) -> Option<&str> {
        if self.sb.volume_name.is_empty() {
            None
        } else {
            Some(&self.sb.volume_name)
        }
    }

    fn fs_type(&self) -> &str {
        match self.sb.flavor {
            SysvFlavor::SystemV => "System V",
            SysvFlavor::Xenix => "Xenix",
        }
    }

    fn total_size(&self) -> u64 {
        self.sb.fsize as u64 * self.sb.block_size
    }

    fn used_size(&self) -> u64 {
        self.total_size()
            .saturating_sub(self.sb.free_blocks as u64 * self.sb.block_size)
    }

    fn allocation_unit(&self) -> Option<u64> {
        Some(self.sb.block_size)
    }

    fn validate_name(&self, name: &str) -> Result<(), FilesystemError> {
        write::check_name(name)
    }
}

mod write;

#[cfg(test)]
mod tests;
