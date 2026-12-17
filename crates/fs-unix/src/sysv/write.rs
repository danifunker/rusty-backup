//! Editing a System V / Xenix volume: the kernel's free-block and free-inode caches, inode and
//! directory writes, and the [`EditableFilesystem`] operations. See the module docs in `sysv.rs`.

use super::*;
use disk_core::filesystem::{CreateDirectoryOptions, CreateFileOptions, EditableFilesystem};

/// The superblock's allocation state while editing.
pub(crate) struct FreeState {
    nfree: usize,
    free: [u32; NICFREE],
    ninode: usize,
    inode: [u16; NICINOD],
    tfree: u32,
    tinode: u16,
}

fn wr16(b: &mut [u8], o: usize, v: u16, be: bool) {
    b[o..o + 2].copy_from_slice(&if be { v.to_be_bytes() } else { v.to_le_bytes() });
}

fn wr32(b: &mut [u8], o: usize, v: u32, be: bool) {
    b[o..o + 4].copy_from_slice(&if be { v.to_be_bytes() } else { v.to_le_bytes() });
}

fn no_space(what: &str) -> FilesystemError {
    FilesystemError::DiskFull(format!("the volume has no free {what}"))
}

impl<R: Read + Write + Seek + Send> SysvFilesystem<R> {
    fn write_block(&mut self, n: u32, buf: &[u8]) -> Result<(), FilesystemError> {
        if n < 2 || n >= self.sb.fsize {
            return Err(FilesystemError::InvalidData(format!(
                "refusing to write block {n}"
            )));
        }
        self.reader
            .seek(SeekFrom::Start(self.offset + n as u64 * self.sb.block_size))
            .map_err(FilesystemError::Io)?;
        self.reader.write_all(buf).map_err(FilesystemError::Io)
    }

    fn read_superblock(&mut self) -> Result<[u8; 512], FilesystemError> {
        let mut b = [0u8; 512];
        self.reader
            .seek(SeekFrom::Start(self.offset + SB_OFFSET))
            .map_err(FilesystemError::Io)?;
        self.reader
            .read_exact(&mut b)
            .map_err(FilesystemError::Io)?;
        Ok(b)
    }

    /// The allocation state, read from the superblock on first use.
    fn state(&mut self) -> Result<&mut FreeState, FilesystemError> {
        if self.edit.is_none() {
            let b = self.read_superblock()?;
            let (l, be) = (self.sb.layout, self.sb.big_endian);
            let nfree = rd16(&b, l.nfree, be) as usize;
            let ninode = rd16(&b, l.ninode, be) as usize;
            if nfree > NICFREE || ninode > NICINOD {
                return Err(FilesystemError::InvalidData(
                    "superblock free caches are corrupt".into(),
                ));
            }
            let mut st = FreeState {
                nfree,
                free: [0; NICFREE],
                ninode,
                inode: [0; NICINOD],
                tfree: rd32(&b, l.tfree, be),
                tinode: rd16(&b, l.tinode, be),
            };
            for (i, f) in st.free.iter_mut().enumerate() {
                *f = rd32(&b, l.free + 4 * i, be);
            }
            for (i, n) in st.inode.iter_mut().enumerate() {
                *n = rd16(&b, l.inode + 2 * i, be);
            }
            self.edit = Some(st);
        }
        Ok(self.edit.as_mut().expect("loaded above"))
    }

    /// Take a block from the free cache (refilling it from a chain block), zero-filled on disk.
    fn balloc(&mut self) -> Result<u32, FilesystemError> {
        let (isize, fsize) = (self.sb.isize, self.sb.fsize);
        let st = self.state()?;
        if st.nfree == 0 {
            return Err(no_space("blocks"));
        }
        let b = st.free[st.nfree - 1];
        if b == 0 {
            return Err(no_space("blocks"));
        }
        if b < isize || b >= fsize {
            return Err(FilesystemError::InvalidData(format!(
                "free list names block {b}, outside the data area"
            )));
        }
        st.nfree -= 1;
        let refill = st.nfree == 0;
        if refill {
            let mut chain = vec![0u8; self.sb.block_size as usize];
            self.read_block(b, &mut chain)?;
            let (be, cc) = (self.sb.big_endian, self.sb.layout.chain_count);
            let n = if cc == 2 {
                rd16(&chain, 0, be) as usize
            } else {
                rd32(&chain, 0, be) as usize
            };
            if n > NICFREE {
                return Err(FilesystemError::InvalidData(format!(
                    "free-list chain block {b} claims {n} entries"
                )));
            }
            let st = self.state()?;
            st.nfree = n;
            for (i, slot) in st.free[..NICFREE].iter_mut().enumerate() {
                *slot = if i < n {
                    rd32(&chain, cc + 4 * i, be)
                } else {
                    0
                };
            }
        }
        let st = self.state()?;
        st.tfree = st.tfree.saturating_sub(1);
        let zero = vec![0u8; self.sb.block_size as usize];
        self.write_block(b, &zero)?;
        Ok(b)
    }

    /// Give a block back to the free cache, spilling the cache into it when the cache is full.
    fn bfree(&mut self, b: u32) -> Result<(), FilesystemError> {
        if b < self.sb.isize || b >= self.sb.fsize {
            return Err(FilesystemError::InvalidData(format!(
                "refusing to free block {b}"
            )));
        }
        let st = self.state()?;
        if st.nfree == 0 {
            st.nfree = 1;
            st.free[0] = 0;
        }
        if st.nfree >= NICFREE {
            let (be, cc, bs) = (
                self.sb.big_endian,
                self.sb.layout.chain_count,
                self.sb.block_size as usize,
            );
            let mut chain = vec![0u8; bs];
            let st = self.state()?;
            if cc == 2 {
                wr16(&mut chain, 0, st.nfree as u16, be);
            } else {
                wr32(&mut chain, 0, st.nfree as u32, be);
            }
            for (i, &f) in st.free[..NICFREE].iter().enumerate() {
                wr32(&mut chain, cc + 4 * i, f, be);
            }
            st.nfree = 0;
            self.write_block(b, &chain)?;
        }
        let st = self.state()?;
        st.free[st.nfree] = b;
        st.nfree += 1;
        st.tfree += 1;
        Ok(())
    }

    fn inode_count(&self) -> u32 {
        (self.sb.isize - 2) * (self.sb.block_size as u32 / INODE_SIZE as u32)
    }

    /// Take a free inode from the cache, rescanning the inode table when it runs dry.
    fn ialloc(&mut self) -> Result<u32, FilesystemError> {
        loop {
            let st = self.state()?;
            if st.ninode > 0 {
                st.ninode -= 1;
                let ino = st.inode[st.ninode] as u32;
                if ino <= ROOT_INO || ino > self.inode_count() {
                    continue;
                }
                if self.inode(ino)?.mode != 0 {
                    continue;
                }
                let st = self.state()?;
                st.tinode = st.tinode.saturating_sub(1);
                return Ok(ino);
            }
            let mut found = Vec::new();
            for ino in (ROOT_INO + 1)..=self.inode_count() {
                if self.inode(ino)?.mode == 0 {
                    found.push(ino as u16);
                    if found.len() == NICINOD {
                        break;
                    }
                }
            }
            if found.is_empty() {
                return Err(no_space("inodes"));
            }
            let st = self.state()?;
            st.ninode = found.len();
            // Popped from the end, so the lowest-numbered free inode goes first.
            for (i, ino) in found.iter().rev().enumerate() {
                st.inode[i] = *ino;
            }
        }
    }

    /// Clear an inode on disk and offer it back to the cache.
    fn ifree(&mut self, ino: u32) -> Result<(), FilesystemError> {
        self.write_inode(ino, &Inode::default())?;
        let st = self.state()?;
        st.tinode += 1;
        if st.ninode < NICINOD {
            st.inode[st.ninode] = ino as u16;
            st.ninode += 1;
        }
        Ok(())
    }

    fn write_inode(&mut self, ino: u32, i: &Inode) -> Result<(), FilesystemError> {
        let per = self.sb.block_size as usize / INODE_SIZE;
        if ino == 0 || ino > self.inode_count() {
            return Err(FilesystemError::InvalidData(format!(
                "inode {ino} is out of range"
            )));
        }
        let blk = 2 + (ino - 1) / per as u32;
        let mut b = vec![0u8; self.sb.block_size as usize];
        self.read_block(blk, &mut b)?;
        let o = ((ino - 1) as usize % per) * INODE_SIZE;
        let be = self.sb.big_endian;
        let x = &mut b[o..o + INODE_SIZE];
        x.fill(0);
        wr16(x, 0, i.mode, be);
        wr16(x, 2, i.nlink, be);
        wr16(x, 4, i.uid, be);
        wr16(x, 6, i.gid, be);
        wr32(x, 8, i.size as u32, be);
        for (k, a) in i.addr.iter().enumerate() {
            let v = a.to_be_bytes();
            let three = if be {
                [v[1], v[2], v[3]]
            } else {
                [v[3], v[2], v[1]]
            };
            x[12 + 3 * k..15 + 3 * k].copy_from_slice(&three);
        }
        wr32(x, 52, i.atime, be);
        wr32(x, 56, i.mtime, be);
        wr32(x, 60, i.ctime, be);
        self.write_block(blk, &b)
    }

    /// Block of file block `n`, allocating it and any pointer blocks on the way.
    fn bmap_alloc(&mut self, ino: &mut Inode, n: u64) -> Result<u32, FilesystemError> {
        let per = self.sb.block_size / 4;
        if n < 10 {
            if ino.addr[n as usize] == 0 {
                ino.addr[n as usize] = self.balloc()?;
            }
            return Ok(ino.addr[n as usize]);
        }
        let (mut level, mut idx) = if n - 10 < per {
            (1u32, n - 10)
        } else if n - 10 - per < per * per {
            (2, n - 10 - per)
        } else {
            (3, n - 10 - per - per * per)
        };
        if idx >= per.pow(level) {
            return Err(FilesystemError::Unsupported(
                "file is larger than the triple-indirect tree".into(),
            ));
        }
        let slot = 9 + level as usize;
        if ino.addr[slot] == 0 {
            ino.addr[slot] = self.balloc()?;
        }
        let mut ptr = ino.addr[slot];
        let be = self.sb.big_endian;
        let mut buf = vec![0u8; self.sb.block_size as usize];
        while level > 0 {
            self.read_block(ptr, &mut buf)?;
            let span = per.pow(level - 1);
            let at = (idx / span) as usize * 4;
            let mut next = rd32(&buf, at, be);
            if next == 0 {
                next = self.balloc()?;
                wr32(&mut buf, at, next, be);
                self.write_block(ptr, &buf)?;
            }
            ptr = next;
            idx %= span;
            level -= 1;
        }
        Ok(ptr)
    }

    /// Free a pointer tree `level` deep below block `b` (0 = a data block).
    fn free_tree(&mut self, b: u32, level: u32) -> Result<(), FilesystemError> {
        if b == 0 {
            return Ok(());
        }
        if level > 0 {
            let mut buf = vec![0u8; self.sb.block_size as usize];
            self.read_block(b, &mut buf)?;
            let be = self.sb.big_endian;
            for i in 0..(self.sb.block_size as usize / 4) {
                let c = rd32(&buf, i * 4, be);
                self.free_tree(c, level - 1)?;
            }
        }
        self.bfree(b)
    }

    fn free_blocks_of(&mut self, ino: &Inode) -> Result<(), FilesystemError> {
        for &a in &ino.addr[..10] {
            self.free_tree(a, 0)?;
        }
        for level in 1..=3u32 {
            self.free_tree(ino.addr[9 + level as usize], level)?;
        }
        Ok(())
    }

    /// Write `len` bytes from `data` as the inode's contents (the inode starts empty).
    fn write_data(
        &mut self,
        ino: &mut Inode,
        data: &mut dyn Read,
        len: u64,
    ) -> Result<(), FilesystemError> {
        let bs = self.sb.block_size as usize;
        let mut buf = vec![0u8; bs];
        let mut done = 0u64;
        let mut n = 0u64;
        while done < len {
            let take = (bs as u64).min(len - done) as usize;
            buf.fill(0);
            data.read_exact(&mut buf[..take])
                .map_err(FilesystemError::Io)?;
            let b = self.bmap_alloc(ino, n)?;
            self.write_block(b, &buf)?;
            done += take as u64;
            n += 1;
        }
        ino.size = len;
        Ok(())
    }

    fn dir_records(&mut self, dir: &Inode) -> Result<Vec<u8>, FilesystemError> {
        if dir.size > MAX_DIR {
            return Err(FilesystemError::InvalidData(
                "directory is too large".into(),
            ));
        }
        self.read_all(dir, MAX_DIR)
    }

    fn dir_find(
        &mut self,
        dir: &Inode,
        name: &str,
    ) -> Result<Option<(usize, u32)>, FilesystemError> {
        let data = self.dir_records(dir)?;
        let be = self.sb.big_endian;
        for (slot, rec) in data.chunks_exact(DIRENT).enumerate() {
            let ino = rd16(rec, 0, be) as u32;
            let len = rec[2..].iter().position(|&c| c == 0).unwrap_or(14);
            if ino != 0 && &rec[2..2 + len] == name.as_bytes() {
                return Ok(Some((slot, ino)));
            }
        }
        Ok(None)
    }

    /// Write one 16-byte directory record at `slot`, growing the directory when it is past the end.
    fn dir_put(
        &mut self,
        dir_ino: u32,
        dir: &mut Inode,
        slot: usize,
        ino: u32,
        name: &str,
    ) -> Result<(), FilesystemError> {
        let bs = self.sb.block_size as usize;
        let at = slot * DIRENT;
        let block = self.bmap_alloc(dir, (at / bs) as u64)?;
        let mut buf = vec![0u8; bs];
        self.read_block(block, &mut buf)?;
        let o = at % bs;
        buf[o..o + DIRENT].fill(0);
        wr16(&mut buf, o, ino as u16, self.sb.big_endian);
        buf[o + 2..o + 2 + name.len()].copy_from_slice(name.as_bytes());
        self.write_block(block, &buf)?;
        if (at + DIRENT) as u64 > dir.size {
            dir.size = (at + DIRENT) as u64;
        }
        dir.mtime = now();
        dir.ctime = dir.mtime;
        self.write_inode(dir_ino, dir)
    }

    /// Name `ino` in directory `dir_ino`: the first empty slot, else a new one at the end.
    fn dir_add(&mut self, dir_ino: u32, name: &str, ino: u32) -> Result<(), FilesystemError> {
        let mut dir = self.inode(dir_ino)?;
        let data = self.dir_records(&dir)?;
        let be = self.sb.big_endian;
        let slot = data
            .chunks_exact(DIRENT)
            .position(|rec| rd16(rec, 0, be) == 0)
            .unwrap_or(data.len() / DIRENT);
        self.dir_put(dir_ino, &mut dir, slot, ino, name)
    }

    fn dir_clear(&mut self, dir_ino: u32, slot: usize) -> Result<(), FilesystemError> {
        let mut dir = self.inode(dir_ino)?;
        self.dir_put(dir_ino, &mut dir, slot, 0, "")
    }

    fn ensure_dir(&mut self, entry: &FileEntry) -> Result<(u32, Inode), FilesystemError> {
        let ino = entry.location as u32;
        let i = self.inode(ino)?;
        if i.kind() != S_IFDIR {
            return Err(FilesystemError::NotADirectory(entry.path.clone()));
        }
        Ok((ino, i))
    }

    fn new_entry(&mut self, parent: &FileEntry, name: &str) -> Result<FileEntry, FilesystemError> {
        let (pino, _) = self.ensure_dir(parent)?;
        let p = self.inode(pino)?;
        let (_, ino) = self
            .dir_find(&p, name)?
            .ok_or_else(|| FilesystemError::NotFound(name.into()))?;
        let list = self.list_directory(parent)?;
        list.into_iter()
            .find(|e| e.location == ino as u64 && e.name == name)
            .ok_or_else(|| FilesystemError::NotFound(name.into()))
    }
}

fn now() -> u32 {
    disk_core::times::resolve_or_now(None).mtime_or_now() as u32
}

/// Times for a new inode: the copied source's, else now.
fn times(t: Option<disk_core::times::UnixTimes>) -> (u32, u32, u32) {
    let r = disk_core::times::resolve_or_now(t);
    let m = r.mtime_or_now() as u32;
    (m, m, m)
}

/// A V7-family name: 1 to 14 bytes, printable ASCII, no `/`, not `.` or `..`.
pub(crate) fn check_name(name: &str) -> Result<(), FilesystemError> {
    if name.is_empty() || name.len() > 14 {
        return Err(FilesystemError::InvalidData(format!(
            "'{name}': names are 1 to 14 bytes"
        )));
    }
    if name == "." || name == ".." || !name.bytes().all(|c| (0x21..0x7f).contains(&c) && c != b'/')
    {
        return Err(FilesystemError::InvalidData(format!(
            "'{name}': printable ASCII only, no '/' or spaces"
        )));
    }
    Ok(())
}

impl<R: Read + Write + Seek + Send> EditableFilesystem for SysvFilesystem<R> {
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
        check_name(name)?;
        let (pino, p) = self.ensure_dir(parent)?;
        if !options.skip_name_checks && self.dir_find(&p, name)?.is_some() {
            return Err(FilesystemError::AlreadyExists(name.into()));
        }
        if data_len > u32::MAX as u64 {
            return Err(FilesystemError::Unsupported(
                "System V files stop at 4 GiB".into(),
            ));
        }
        let ino = self.ialloc()?;
        let (a, m, c) = times(options.unix_times);
        let mut i = Inode {
            mode: S_IFREG | (options.mode.unwrap_or(0o644) & 0o7777) as u16,
            nlink: 1,
            uid: options.uid.unwrap_or(0) as u16,
            gid: options.gid.unwrap_or(0) as u16,
            atime: a,
            mtime: m,
            ctime: c,
            ..Inode::default()
        };
        let made = (|| {
            // Space is still allocated for a skipped write: the caller fills it in place.
            if options.skip_data_write {
                let mut zeros = std::io::repeat(0).take(data_len);
                self.write_data(&mut i, &mut zeros, data_len)?;
            } else {
                self.write_data(&mut i, data, data_len)?;
            }
            self.write_inode(ino, &i)?;
            self.dir_add(pino, name, ino)
        })();
        if let Err(e) = made {
            let _ = self.free_blocks_of(&i);
            let _ = self.ifree(ino);
            return Err(e);
        }
        self.new_entry(parent, name)
    }

    fn create_directory(
        &mut self,
        parent: &FileEntry,
        name: &str,
        options: &CreateDirectoryOptions,
    ) -> Result<FileEntry, FilesystemError> {
        check_name(name)?;
        let (pino, p) = self.ensure_dir(parent)?;
        if self.dir_find(&p, name)?.is_some() {
            return Err(FilesystemError::AlreadyExists(name.into()));
        }
        let ino = self.ialloc()?;
        let (a, m, c) = times(options.unix_times);
        let mut d = Inode {
            mode: S_IFDIR | (options.mode.unwrap_or(0o755) & 0o7777) as u16,
            nlink: 2,
            uid: options.uid.unwrap_or(0) as u16,
            gid: options.gid.unwrap_or(0) as u16,
            atime: a,
            mtime: m,
            ctime: c,
            ..Inode::default()
        };
        let made = (|| {
            self.write_inode(ino, &d)?;
            self.dir_put(ino, &mut d, 0, ino, ".")?;
            self.dir_put(ino, &mut d, 1, pino, "..")?;
            self.dir_add(pino, name, ino)
        })();
        if let Err(e) = made {
            let _ = self.free_blocks_of(&d);
            let _ = self.ifree(ino);
            return Err(e);
        }
        let mut p = self.inode(pino)?;
        p.nlink += 1;
        self.write_inode(pino, &p)?;
        self.new_entry(parent, name)
    }

    fn delete_entry(
        &mut self,
        parent: &FileEntry,
        entry: &FileEntry,
    ) -> Result<(), FilesystemError> {
        let (pino, p) = self.ensure_dir(parent)?;
        let (slot, ino) = self
            .dir_find(&p, &entry.name)?
            .ok_or_else(|| FilesystemError::NotFound(entry.path.clone()))?;
        let mut i = self.inode(ino)?;
        let is_dir = i.kind() == S_IFDIR;
        if is_dir {
            let data = self.dir_records(&i)?;
            let be = self.sb.big_endian;
            let busy = data.chunks_exact(DIRENT).any(|rec| {
                let len = rec[2..].iter().position(|&c| c == 0).unwrap_or(14);
                rd16(rec, 0, be) != 0 && &rec[2..2 + len] != b"." && &rec[2..2 + len] != b".."
            });
            if busy {
                return Err(FilesystemError::InvalidData(format!(
                    "{} is not empty",
                    entry.path
                )));
            }
        }
        // The name goes first, so a crash leaves at worst an orphan inode for fsck, never a dangling name.
        self.dir_clear(pino, slot)?;
        if is_dir {
            let mut p = self.inode(pino)?;
            p.nlink = p.nlink.saturating_sub(1);
            self.write_inode(pino, &p)?;
            i.nlink = 0;
        } else {
            i.nlink = i.nlink.saturating_sub(1);
        }
        if i.nlink > 0 {
            i.ctime = now();
            return self.write_inode(ino, &i);
        }
        self.free_blocks_of(&i)?;
        self.ifree(ino)
    }

    fn rename(
        &mut self,
        parent: &FileEntry,
        entry: &FileEntry,
        new_name: &str,
    ) -> Result<(), FilesystemError> {
        check_name(new_name)?;
        let (pino, mut p) = self.ensure_dir(parent)?;
        if self.dir_find(&p, new_name)?.is_some() {
            return Err(FilesystemError::AlreadyExists(new_name.into()));
        }
        let (slot, ino) = self
            .dir_find(&p, &entry.name)?
            .ok_or_else(|| FilesystemError::NotFound(entry.path.clone()))?;
        self.dir_put(pino, &mut p, slot, ino, new_name)
    }

    fn set_permissions(&mut self, entry: &FileEntry, mode: u32) -> Result<(), FilesystemError> {
        let ino = entry.location as u32;
        let mut i = self.inode(ino)?;
        i.mode = (i.mode & S_IFMT) | (mode & 0o7777) as u16;
        i.ctime = now();
        self.write_inode(ino, &i)
    }

    fn set_owner(&mut self, entry: &FileEntry, uid: u32, gid: u32) -> Result<(), FilesystemError> {
        let ino = entry.location as u32;
        let mut i = self.inode(ino)?;
        i.uid = uid as u16;
        i.gid = gid as u16;
        i.ctime = now();
        self.write_inode(ino, &i)
    }

    /// Write the superblock's caches and counts, with `s_fmod` clear and `s_time` now.
    fn sync_metadata(&mut self) -> Result<(), FilesystemError> {
        if self.edit.is_none() {
            return Ok(());
        }
        let mut b = self.read_superblock()?;
        let (l, be) = (self.sb.layout, self.sb.big_endian);
        let st = self.edit.as_ref().expect("checked above");
        wr16(&mut b, l.nfree, st.nfree as u16, be);
        for (i, f) in st.free.iter().enumerate() {
            wr32(&mut b, l.free + 4 * i, *f, be);
        }
        wr16(&mut b, l.ninode, st.ninode as u16, be);
        for (i, n) in st.inode.iter().enumerate() {
            wr16(&mut b, l.inode + 2 * i, *n, be);
        }
        wr32(&mut b, l.tfree, st.tfree, be);
        wr16(&mut b, l.tinode, st.tinode, be);
        b[l.fmod] = 0;
        let (old, new) = (rd32(&b, l.time, be), now());
        wr32(&mut b, l.time, new, be);
        // SVR3/SVR4 mark a clean volume with FSOKAY - s_time; keep the mark valid.
        if let Some(at) = l.state {
            if rd32(&b, at, be) == FS_OKAY.wrapping_sub(old) {
                wr32(&mut b, at, FS_OKAY.wrapping_sub(new), be);
            }
        }
        self.sb.free_blocks = st.tfree;
        self.reader
            .seek(SeekFrom::Start(self.offset + SB_OFFSET))
            .map_err(FilesystemError::Io)?;
        self.reader.write_all(&b).map_err(FilesystemError::Io)?;
        self.reader.flush().map_err(FilesystemError::Io)
    }

    fn free_space(&mut self) -> Result<u64, FilesystemError> {
        let bs = self.sb.block_size;
        Ok(self.state()?.tfree as u64 * bs)
    }
}

#[cfg(test)]
mod tests;
