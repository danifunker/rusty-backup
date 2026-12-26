use std::collections::HashSet;
use std::io::{Read, Seek, SeekFrom, Write};

use disk_core::bits::{bitmap_clear_bit_be, bitmap_set_bit_be};
use disk_core::entry::{EntryType, FileEntry};
use disk_core::filesystem::CompactResult;
use disk_core::filesystem::{
    CreateDirectoryOptions, CreateFileOptions, EditableFilesystem, Filesystem, FilesystemError,
};
use disk_core::fsck::{FsckIssue, FsckResult, FsckStats, RepairReport};

const BLOCK_SIZE: u64 = 512;

// ─────────────────────────────── header ──────────────────────────────────────

struct ProDosVolumeHeader {
    name: String,
    total_blocks: u16,
    bitmap_pointer: u16,
    free_blocks: u16,
}

// ─────────────────────────────── filesystem ──────────────────────────────────

/// ProDOS filesystem reader for volume-directory browsing and compaction.
pub struct ProDosFilesystem<R: Read + Seek> {
    reader: R,
    partition_offset: u64,
    header: ProDosVolumeHeader,
    /// Lazy-loaded bitmap for editing operations.
    bitmap: Option<Vec<u8>>,
}

impl<R: Read + Seek + Send> ProDosFilesystem<R> {
    /// Open a ProDOS filesystem at the given partition offset.
    pub fn open(mut reader: R, partition_offset: u64) -> Result<Self, FilesystemError> {
        let header = read_volume_header(&mut reader, partition_offset)?;
        // A volume claiming more blocks than the image holds would allocate past its end.
        let end = reader.seek(SeekFrom::End(0))?;
        if partition_offset + header.total_blocks as u64 * BLOCK_SIZE > end {
            return Err(FilesystemError::InvalidData(format!(
                "ProDOS: the volume claims {} blocks, more than the image holds",
                header.total_blocks
            )));
        }
        Ok(Self {
            reader,
            partition_offset,
            header,
            bitmap: None,
        })
    }
}

impl<R: Read + Seek + Send> Filesystem for ProDosFilesystem<R> {
    fn root(&mut self) -> Result<FileEntry, FilesystemError> {
        Ok(FileEntry {
            ..FileEntry::bare(
                self.header.name.clone(),
                "/".into(),
                EntryType::Directory,
                0,
                2, // Volume Directory Key Block is always at block 2
            )
        })
    }

    fn list_directory(&mut self, entry: &FileEntry) -> Result<Vec<FileEntry>, FilesystemError> {
        list_prodos_directory(&mut self.reader, self.partition_offset, entry)
    }

    fn read_file(
        &mut self,
        entry: &FileEntry,
        max_bytes: usize,
    ) -> Result<Vec<u8>, FilesystemError> {
        if entry.size == 0 || max_bytes == 0 {
            return Ok(Vec::new());
        }
        let key_ptr = entry.location as u16;
        let eof = entry.size as usize;
        // storage_type is stored in entry.mode (set by list_directory).
        // Fall back to inference from eof if mode is absent.
        let storage_type = entry.mode.unwrap_or_else(|| infer_storage_type(eof)) as u8;
        // A forked file's entry points at its extended key block; read the data fork.
        let (storage_type, key_ptr, eof) = self.data_fork(storage_type, key_ptr, eof)?;

        let data = match storage_type {
            1 => read_seedling(&mut self.reader, self.partition_offset, key_ptr, eof)?,
            2 => read_sapling(&mut self.reader, self.partition_offset, key_ptr, eof)?,
            3 => read_tree(&mut self.reader, self.partition_offset, key_ptr, eof)?,
            _ => read_seedling(&mut self.reader, self.partition_offset, key_ptr, eof)?,
        };

        if data.len() > max_bytes {
            Ok(data[..max_bytes].to_vec())
        } else {
            Ok(data)
        }
    }

    fn write_file_to(
        &mut self,
        entry: &FileEntry,
        writer: &mut dyn std::io::Write,
    ) -> Result<u64, FilesystemError> {
        if entry.is_directory() {
            return Err(FilesystemError::NotADirectory(entry.path.clone()));
        }
        if entry.size == 0 {
            return Ok(0);
        }
        let key_ptr = entry.location as u16;
        let eof = entry.size as usize;
        let storage_type = entry.mode.unwrap_or_else(|| infer_storage_type(eof)) as u8;
        let (storage_type, key_ptr, eof) = self.data_fork(storage_type, key_ptr, eof)?;
        match storage_type {
            1 => write_seedling_to(
                &mut self.reader,
                self.partition_offset,
                key_ptr,
                eof,
                writer,
            ),
            2 => write_sapling_to(
                &mut self.reader,
                self.partition_offset,
                key_ptr,
                eof,
                writer,
            ),
            3 => write_tree_to(
                &mut self.reader,
                self.partition_offset,
                key_ptr,
                eof,
                writer,
            ),
            _ => write_seedling_to(
                &mut self.reader,
                self.partition_offset,
                key_ptr,
                eof,
                writer,
            ),
        }
    }

    fn volume_label(&self) -> Option<&str> {
        Some(&self.header.name)
    }

    fn fs_type(&self) -> &str {
        "ProDOS"
    }

    fn validate_name(&self, name: &str) -> Result<(), FilesystemError> {
        validate_prodos_name(name, "filename").map(|_| ())
    }

    fn total_size(&self) -> u64 {
        self.header.total_blocks as u64 * BLOCK_SIZE
    }

    fn used_size(&self) -> u64 {
        (self.header.total_blocks as u64).saturating_sub(self.header.free_blocks as u64)
            * BLOCK_SIZE
    }

    fn last_data_byte(&mut self) -> Result<u64, FilesystemError> {
        let bitmap = read_bitmap(&mut self.reader, self.partition_offset, &self.header)?;
        let total = self.header.total_blocks as u32;
        let mut last_used = 0u32;
        for block in 0..total {
            if is_block_used(&bitmap, block) {
                last_used = block;
            }
        }
        Ok((last_used as u64 + 1) * BLOCK_SIZE)
    }

    fn fsck(&mut self) -> Option<Result<FsckResult, FilesystemError>> {
        Some(self.run_fsck())
    }
}

// ─────────────────────────────── fsck (check) ────────────────────────────────

/// Mark `block` as referenced in `used`, recording structural damage in
/// `broken` when the block is past the end of the volume or already claimed by
/// another structure (a cross-link). Reserved metadata is marked first, so any
/// file/index pointer that lands on it surfaces here.
fn mark_block(used: &mut [bool], broken: &mut Vec<String>, total: usize, block: u16, who: &str) {
    let b = block as usize;
    if b >= total {
        broken.push(format!(
            "{who}: block {block} is past the end of the volume ({total} blocks)"
        ));
    } else if used[b] {
        broken.push(format!(
            "{who}: block {block} is cross-linked (referenced more than once)"
        ));
    } else {
        used[b] = true;
    }
}

impl<R: Read + Seek + Send> ProDosFilesystem<R> {
    /// Read a 512-byte block through the read-only path (fsck needs no write).
    /// For an extended (forked, storage type 5) file, the data fork's storage type, key block
    /// and EOF from the extended key block; other files pass through unchanged.
    fn data_fork(
        &mut self,
        storage_type: u8,
        key: u16,
        eof: usize,
    ) -> Result<(u8, u16, usize), FilesystemError> {
        if storage_type != 5 {
            return Ok((storage_type, key, eof));
        }
        let ek = self.read_block_ro(key)?;
        let st = ek[0];
        if !matches!(st, 1..=3) {
            return Err(FilesystemError::Parse(format!(
                "ProDOS: extended file at block {key} has a data fork of storage type {st}"
            )));
        }
        let kp = u16::from_le_bytes([ek[1], ek[2]]);
        let fork_eof = u32::from_le_bytes([ek[5], ek[6], ek[7], 0]) as usize;
        Ok((st, kp, fork_eof))
    }

    fn read_block_ro(&mut self, block: u16) -> Result<[u8; 512], FilesystemError> {
        let offset = self.partition_offset + block as u64 * BLOCK_SIZE;
        self.reader
            .seek(SeekFrom::Start(offset))
            .map_err(FilesystemError::Io)?;
        let mut buf = [0u8; 512];
        self.reader
            .read_exact(&mut buf)
            .map_err(FilesystemError::Io)?;
        Ok(buf)
    }

    /// Mark every block a file occupies per its storage type. Seedling (1) /
    /// sapling (2) / tree (3) are marked directly; an extended (5) GS/OS forked
    /// file recurses into its two forks. Mirrors `free_file_blocks` plus the
    /// extended case. Sparse pointers (0) are holes and occupy nothing.
    fn mark_file_blocks(
        &mut self,
        used: &mut [bool],
        broken: &mut Vec<String>,
        total: usize,
        key_pointer: u16,
        storage_type: u8,
        who: &str,
    ) -> Result<(), FilesystemError> {
        if key_pointer == 0 {
            return Ok(());
        }
        if storage_type == 5 {
            // Extended (Apple IIgs GS/OS forked) file: the key block is a
            // mini-directory with a data-fork entry at offset 0 and a
            // resource-fork entry at offset 256. Each is an 8-byte record
            // {storage_type (byte), key_block (LE u16), blocks_used, EOF}; a
            // fork is itself a seedling/sapling/tree, never another extended.
            mark_block(used, broken, total, key_pointer, who);
            if (key_pointer as usize) < total {
                for (fork_st, fork_kp) in self.extended_forks(key_pointer)? {
                    self.mark_data_fork(used, broken, total, fork_kp, fork_st, who)?;
                }
            }
            return Ok(());
        }
        self.mark_data_fork(used, broken, total, key_pointer, storage_type, who)
    }

    /// Mark the blocks of a single seedling/sapling/tree data run (the fork
    /// primitive shared by plain files and each fork of an extended file).
    fn mark_data_fork(
        &mut self,
        used: &mut [bool],
        broken: &mut Vec<String>,
        total: usize,
        key_pointer: u16,
        storage_type: u8,
        who: &str,
    ) -> Result<(), FilesystemError> {
        self.walk_fork_blocks(key_pointer, storage_type, total, &mut |b| {
            mark_block(used, broken, total, b, who)
        })
    }

    /// Visit every block of one seedling / sapling / tree fork, index blocks included. Index
    /// blocks at or past `limit` are visited but not read (fsck flags them instead).
    fn walk_fork_blocks(
        &mut self,
        key: u16,
        storage_type: u8,
        limit: usize,
        visit: &mut dyn FnMut(u16),
    ) -> Result<(), FilesystemError> {
        if key == 0 {
            return Ok(());
        }
        visit(key);
        if (key as usize) >= limit {
            return Ok(());
        }
        match storage_type {
            2 => {
                let index = read_index_block(&mut self.reader, self.partition_offset, key)?;
                index.iter().filter(|&&b| b != 0).for_each(|&b| visit(b));
            }
            3 => {
                let master = read_index_block(&mut self.reader, self.partition_offset, key)?;
                for &ib in master[..128].iter().filter(|&&b| b != 0) {
                    visit(ib);
                    if (ib as usize) < limit {
                        let index = read_index_block(&mut self.reader, self.partition_offset, ib)?;
                        index.iter().filter(|&&b| b != 0).for_each(|&b| visit(b));
                    }
                }
            }
            _ => {}
        }
        Ok(())
    }

    /// An extended (storage type 5) file's forks as `(storage_type, key)`: the data fork's
    /// entry sits at offset 0 of the key block, the resource fork's at 256.
    fn extended_forks(&mut self, key: u16) -> Result<Vec<(u8, u16)>, FilesystemError> {
        let ek = self.read_block_ro(key)?;
        Ok([0usize, 256]
            .iter()
            .map(|&base| (ek[base], u16::from_le_bytes([ek[base + 1], ek[base + 2]])))
            .filter(|&(st, _)| matches!(st, 1..=3))
            .collect())
    }

    /// Recompute the allocated-block set by walking the directory tree and every
    /// file's index structure (the CBM/AFFS VALIDATE model). Returns
    /// `(used, files, dirs, broken)`; a non-empty `broken` (out-of-range block,
    /// cross-link, or directory-chain cycle) means the walk is incomplete and a
    /// bitmap rewrite would be unsafe.
    fn collect_used(&mut self) -> Result<(Vec<bool>, u32, u32, Vec<String>), FilesystemError> {
        let total = self.header.total_blocks as usize;
        let mut used = vec![false; total];
        let mut broken = Vec::new();

        // Reserved metadata: the two boot blocks and the volume bitmap.
        mark_block(&mut used, &mut broken, total, 0, "boot");
        mark_block(&mut used, &mut broken, total, 1, "boot");
        let bitmap_blocks = (self.header.total_blocks as u32).div_ceil(4096) as u16;
        for i in 0..bitmap_blocks {
            mark_block(
                &mut used,
                &mut broken,
                total,
                self.header.bitmap_pointer + i,
                "bitmap",
            );
        }

        // Walk directories depth-first from the volume directory (block 2). Each
        // directory's block chain is marked used; files mark their own blocks.
        let mut files = 0u32;
        let mut dirs = 0u32;
        let mut dir_stack = vec![2u16];
        let mut visited_dirs: HashSet<u16> = HashSet::new();
        while let Some(key) = dir_stack.pop() {
            if key == 0 || !visited_dirs.insert(key) {
                continue;
            }
            dirs += 1;
            let mut block_num = key;
            let mut chain_guard: HashSet<u16> = HashSet::new();
            while block_num != 0 {
                if block_num as usize >= total {
                    broken.push(format!(
                        "directory at block {key}: chain block {block_num} is past the end of the volume"
                    ));
                    break;
                }
                if !chain_guard.insert(block_num) {
                    broken.push(format!(
                        "directory at block {key}: block-chain cycle at block {block_num}"
                    ));
                    break;
                }
                mark_block(&mut used, &mut broken, total, block_num, "directory");
                let block = self.read_block_ro(block_num)?;
                let next = u16::from_le_bytes([block[2], block[3]]);
                for i in 0..13usize {
                    let eo = 4 + i * 39;
                    let type_nibble = block[eo] >> 4;
                    let name_len = (block[eo] & 0xF) as usize;
                    // Skip deleted (0), volume-dir header (0xF), subdir header (0xE).
                    if type_nibble == 0 || type_nibble == 0xF || type_nibble == 0xE {
                        continue;
                    }
                    if name_len == 0 || name_len > 15 {
                        continue;
                    }
                    let name: String = block[eo + 1..eo + 1 + name_len]
                        .iter()
                        .map(|&b| b as char)
                        .collect();
                    let key_pointer = u16::from_le_bytes([block[eo + 17], block[eo + 18]]);
                    if type_nibble == 0xD {
                        // Subdirectory: queue its key block for the walk.
                        dir_stack.push(key_pointer);
                    } else {
                        files += 1;
                        self.mark_file_blocks(
                            &mut used,
                            &mut broken,
                            total,
                            key_pointer,
                            type_nibble,
                            &name,
                        )?;
                    }
                }
                block_num = next;
            }
        }

        Ok((used, files, dirs, broken))
    }

    /// ProDOS integrity check: reconcile the on-disk volume bitmap against the
    /// allocation recomputed from the directory tree.
    fn run_fsck(&mut self) -> Result<FsckResult, FilesystemError> {
        let (used, files, dirs, broken) = self.collect_used()?;
        let total = self.header.total_blocks as u32;
        let bitmap = read_bitmap(&mut self.reader, self.partition_offset, &self.header)?;
        let walk_clean = broken.is_empty();

        let mut used_but_free = 0u32;
        let mut leaked = 0u32;
        for block in 0..total {
            match (is_block_used(&bitmap, block), used[block as usize]) {
                (false, true) => used_but_free += 1, // referenced but marked free
                (true, false) => leaked += 1,        // marked used but unreferenced
                _ => {}
            }
        }

        let mut errors = Vec::new();
        if used_but_free > 0 || leaked > 0 {
            errors.push(FsckIssue {
                code: "ProdosBitmapMismatch".into(),
                message: format!(
                    "volume bitmap mismatch: {used_but_free} block(s) in use but marked free, \
                     {leaked} block(s) marked used but unreferenced"
                ),
                // Only trust a rewrite when the tree walk was complete; a broken
                // chain could hide live blocks and cause a bad free.
                repairable: walk_clean,
                debug: false,
            });
        }
        for msg in &broken {
            errors.push(FsckIssue {
                code: "ProdosStructuralDamage".into(),
                message: msg.clone(),
                repairable: false,
                debug: false,
            });
        }

        let free = used.iter().filter(|&&u| !u).count() as u64;
        let repairable = errors.iter().any(|e| e.repairable);
        Ok(FsckResult {
            errors,
            warnings: Vec::new(),
            stats: FsckStats {
                files_checked: files,
                directories_checked: dirs,
                extra: vec![
                    ("free blocks".into(), format!("{free} / {total}")),
                    (
                        "bitmap".into(),
                        if used_but_free == 0 && leaked == 0 {
                            "consistent".into()
                        } else {
                            "needs rebuild".into()
                        },
                    ),
                ],
            },
            repairable,
            orphaned_entries: Vec::new(),
        })
    }
}

// ─────────────────────────────── editing helpers ─────────────────────────────

impl<R: Read + Write + Seek + Send> ProDosFilesystem<R> {
    /// Lazy-load the bitmap into memory if not already loaded.
    fn ensure_bitmap(&mut self) -> Result<(), FilesystemError> {
        if self.bitmap.is_none() {
            let bm = read_bitmap(&mut self.reader, self.partition_offset, &self.header)?;
            self.bitmap = Some(bm);
        }
        Ok(())
    }

    /// Read a single 512-byte block.
    fn read_block(&mut self, block: u16) -> Result<[u8; 512], FilesystemError> {
        let offset = self.partition_offset + block as u64 * BLOCK_SIZE;
        self.reader
            .seek(SeekFrom::Start(offset))
            .map_err(FilesystemError::Io)?;
        let mut buf = [0u8; 512];
        self.reader
            .read_exact(&mut buf)
            .map_err(FilesystemError::Io)?;
        Ok(buf)
    }

    /// Write a single 512-byte block.
    fn write_block(&mut self, block: u16, data: &[u8; 512]) -> Result<(), FilesystemError> {
        let offset = self.partition_offset + block as u64 * BLOCK_SIZE;
        self.reader
            .seek(SeekFrom::Start(offset))
            .map_err(FilesystemError::Io)?;
        self.reader.write_all(data).map_err(FilesystemError::Io)?;
        Ok(())
    }

    /// Allocate a free block: find SET bit (free), CLEAR it (mark used).
    fn allocate_block(&mut self) -> Result<u16, FilesystemError> {
        self.ensure_bitmap()?;
        let total = self.header.total_blocks as u32;
        let bitmap = self.header.bitmap_pointer as u32;
        let bitmap_end = bitmap + total.div_ceil(4096);
        let bm = self.bitmap.as_mut().unwrap();
        // Boot blocks, the volume directory and the bitmap are never data, whatever a corrupt
        // bitmap says (and block 0 would read as "no block").
        let bit = (6..total)
            .filter(|&b| b < bitmap || b >= bitmap_end)
            .find(|&b| {
                bm.get((b / 8) as usize)
                    .is_some_and(|byte| byte & (0x80 >> (b % 8)) != 0)
            })
            .ok_or_else(|| FilesystemError::DiskFull("no free blocks available".into()))?;
        bitmap_clear_bit_be(bm, bit); // mark used
        self.header.free_blocks = self.header.free_blocks.saturating_sub(1);
        Ok(bit as u16)
    }

    /// Free a block: SET the bit (mark free).
    fn free_block(&mut self, block: u16) -> Result<(), FilesystemError> {
        if block >= self.header.total_blocks {
            return Err(FilesystemError::InvalidData(format!(
                "ProDOS: block {block} is past the {}-block volume",
                self.header.total_blocks
            )));
        }
        self.ensure_bitmap()?;
        let bm = self.bitmap.as_mut().unwrap();
        bitmap_set_bit_be(bm, block as u32); // mark free
        self.header.free_blocks = self.header.free_blocks.saturating_add(1);
        Ok(())
    }

    /// Flush the in-memory bitmap to disk.
    fn write_bitmap_to_disk(&mut self) -> Result<(), FilesystemError> {
        if let Some(ref bm) = self.bitmap {
            let bitmap_blocks = (self.header.total_blocks as u32).div_ceil(4096) as usize;
            for i in 0..bitmap_blocks {
                let offset = self.partition_offset
                    + (self.header.bitmap_pointer as u64 + i as u64) * BLOCK_SIZE;
                self.reader
                    .seek(SeekFrom::Start(offset))
                    .map_err(FilesystemError::Io)?;
                let start = i * 512;
                let end = (start + 512).min(bm.len());
                let mut block = [0u8; 512];
                if start < bm.len() {
                    block[..end - start].copy_from_slice(&bm[start..end]);
                }
                self.reader.write_all(&block).map_err(FilesystemError::Io)?;
            }
        }
        Ok(())
    }

    /// Re-read the volume directory key block header, patch total_blocks, and write back.
    /// This keeps the on-disk free_blocks consistent with bitmap changes.
    fn write_volume_header_to_disk(&mut self) -> Result<(), FilesystemError> {
        // We don't have an on-disk free_blocks field in the standard ProDOS volume
        // directory header, but total_blocks is at bytes 33-34. The bitmap IS the
        // source of truth for free/used. We just need to make sure the key block is
        // consistent. Nothing extra to patch beyond the bitmap.
        Ok(())
    }

    /// Flush all metadata: bitmap + volume header + underlying writer.
    fn do_sync_metadata(&mut self) -> Result<(), FilesystemError> {
        self.write_bitmap_to_disk()?;
        self.write_volume_header_to_disk()?;
        self.reader.flush().map_err(FilesystemError::Io)?;
        Ok(())
    }

    // ── Directory helpers ────────────────────────────────────────────────

    /// Walk an absolute ProDOS path (e.g. `/SUB/FILE.TXT`) and return the
    /// directory block + slot of the referenced entry. The path must not
    /// refer to the volume root itself.
    fn locate_dir_entry_by_path(&mut self, path: &str) -> Result<(u16, usize), FilesystemError> {
        let trimmed = path.trim_start_matches('/');
        if trimmed.is_empty() {
            return Err(FilesystemError::NotFound(path.into()));
        }
        let segments: Vec<&str> = trimmed.split('/').collect();
        // Start at the volume directory key block.
        let mut dir_key_block: u16 = 2;
        // Walk parent segments: each must be a subdirectory.
        for seg in &segments[..segments.len() - 1] {
            match self.find_dir_entry(dir_key_block, seg)? {
                Some((block_num, slot)) => {
                    let block = self.read_block(block_num)?;
                    let eo = 4 + slot * 39;
                    let type_nibble = block[eo] >> 4;
                    if type_nibble != 0xD {
                        return Err(FilesystemError::NotADirectory(seg.to_string()));
                    }
                    // Subdir entry: bytes 17-18 hold the key block.
                    dir_key_block = u16::from_le_bytes([block[eo + 17], block[eo + 18]]);
                }
                None => return Err(FilesystemError::NotFound(seg.to_string())),
            }
        }
        let leaf = segments.last().unwrap();
        self.find_dir_entry(dir_key_block, leaf)?
            .ok_or_else(|| FilesystemError::NotFound(leaf.to_string()))
    }

    /// Find a directory entry by name (case-insensitive) in a directory chain.
    /// Returns `(block_num, slot_index)` if found.
    fn find_dir_entry(
        &mut self,
        dir_key_block: u16,
        name: &str,
    ) -> Result<Option<(u16, usize)>, FilesystemError> {
        let upper = name.to_ascii_uppercase();
        let mut block_num = dir_key_block;

        // A directory block linking back into its own chain would loop forever.
        let mut chain_seen: HashSet<u16> = HashSet::new();
        while block_num != 0 {
            if !chain_seen.insert(block_num) {
                return Err(FilesystemError::Parse(format!(
                    "ProDOS: directory chain loops at block {block_num}"
                )));
            }
            let block = self.read_block(block_num)?;
            let next_block = u16::from_le_bytes([block[2], block[3]]);

            for i in 0..13usize {
                let eo = 4 + i * 39;
                if eo + 39 > 512 {
                    break;
                }
                let type_nibble = block[eo] >> 4;
                let name_len = (block[eo] & 0xF) as usize;
                // Skip deleted, volume dir header, subdir header
                if type_nibble == 0 || type_nibble == 0xF || type_nibble == 0xE {
                    continue;
                }
                if name_len == 0 || name_len > 15 {
                    continue;
                }
                let entry_name: String = block[eo + 1..eo + 1 + name_len]
                    .iter()
                    .map(|&b| (b as char).to_ascii_uppercase())
                    .collect();
                if entry_name == upper {
                    return Ok(Some((block_num, i)));
                }
            }
            block_num = next_block;
        }
        Ok(None)
    }

    /// Find a free slot in a directory chain. If no free slot exists, allocate a
    /// new directory block and link it into the chain. Returns `(block_num, slot_index)`.
    fn find_free_dir_slot(&mut self, dir_key_block: u16) -> Result<(u16, usize), FilesystemError> {
        let mut block_num = dir_key_block;
        let mut last_block = dir_key_block;

        // A directory block linking back into its own chain would loop forever.
        let mut chain_seen: HashSet<u16> = HashSet::new();
        while block_num != 0 {
            if !chain_seen.insert(block_num) {
                return Err(FilesystemError::Parse(format!(
                    "ProDOS: directory chain loops at block {block_num}"
                )));
            }
            let block = self.read_block(block_num)?;
            let next_block = u16::from_le_bytes([block[2], block[3]]);

            for i in 0..13usize {
                let eo = 4 + i * 39;
                if eo + 39 > 512 {
                    break;
                }
                let type_nibble = block[eo] >> 4;
                // Skip the header entry (slot 0 on the key block)
                if block_num == dir_key_block && i == 0 {
                    continue;
                }
                // Empty slot: type nibble == 0
                if type_nibble == 0 {
                    return Ok((block_num, i));
                }
            }
            last_block = block_num;
            block_num = next_block;
        }

        // The volume directory is a fixed four blocks; only subdirectories grow.
        if dir_key_block == 2 {
            return Err(FilesystemError::DiskFull(
                "ProDOS: the volume directory is full (51 entries)".into(),
            ));
        }
        // No free slot — allocate a new block and link it to the chain.
        let new_block = self.allocate_block()?;
        let mut new_data = [0u8; 512];
        // prev_block = last_block, next_block = 0
        let prev = last_block.to_le_bytes();
        new_data[0] = prev[0];
        new_data[1] = prev[1];
        self.write_block(new_block, &new_data)?;

        // Update the last block's next pointer.
        let mut last_data = self.read_block(last_block)?;
        let nb = new_block.to_le_bytes();
        last_data[2] = nb[0];
        last_data[3] = nb[1];
        self.write_block(last_block, &last_data)?;

        // The subdirectory's entry in its parent records its size: one more block.
        let key = self.read_block(dir_key_block)?;
        let parent_block = u16::from_le_bytes([key[4 + 35], key[4 + 36]]);
        let parent_slot = key[4 + 37] as usize;
        if parent_block != 0 && (1..=13).contains(&parent_slot) {
            let mut pb = self.read_block(parent_block)?;
            let eo = 4 + (parent_slot - 1) * 39;
            if u16::from_le_bytes([pb[eo + 17], pb[eo + 18]]) == dir_key_block {
                let used = u16::from_le_bytes([pb[eo + 19], pb[eo + 20]]).saturating_add(1);
                pb[eo + 19..eo + 21].copy_from_slice(&used.to_le_bytes());
                let eof = used as u32 * 512;
                pb[eo + 21..eo + 24].copy_from_slice(&eof.to_le_bytes()[..3]);
                self.write_block(parent_block, &pb)?;
            }
        }

        // Slot 0 of the new block is available (it's not a header).
        Ok((new_block, 0))
    }

    /// Write a 39-byte entry at a given block and slot.
    fn write_dir_entry(
        &mut self,
        block_num: u16,
        slot: usize,
        entry: &[u8; 39],
    ) -> Result<(), FilesystemError> {
        let mut block = self.read_block(block_num)?;
        let eo = 4 + slot * 39;
        block[eo..eo + 39].copy_from_slice(entry);
        self.write_block(block_num, &block)
    }

    /// Clear a directory entry (zero out 39 bytes).
    fn clear_dir_entry(&mut self, block_num: u16, slot: usize) -> Result<(), FilesystemError> {
        let zero = [0u8; 39];
        self.write_dir_entry(block_num, slot, &zero)
    }

    /// Update the file_count field in the directory header.
    ///
    /// Slot 0 of the key block holds the header entry (39 bytes, starting at
    /// block offset 4). Within that entry, `file_count` lives at entry offset
    /// 33-34, i.e. absolute block offsets 37-38.
    fn update_dir_file_count(
        &mut self,
        dir_key_block: u16,
        delta: i16,
    ) -> Result<(), FilesystemError> {
        let mut block = self.read_block(dir_key_block)?;
        let fc = u16::from_le_bytes([block[4 + 33], block[4 + 34]]);
        let new_fc = (fc as i16 + delta).max(0) as u16;
        let bytes = new_fc.to_le_bytes();
        block[4 + 33] = bytes[0];
        block[4 + 34] = bytes[1];
        self.write_block(dir_key_block, &block)
    }

    // ── Data write helpers ───────────────────────────────────────────────

    /// Write a seedling file (≤512 bytes): allocate 1 block, write data.
    fn write_seedling(&mut self, data: &[u8]) -> Result<u16, FilesystemError> {
        let block_num = self.allocate_block()?;
        let mut buf = [0u8; 512];
        let len = data.len().min(512);
        buf[..len].copy_from_slice(&data[..len]);
        self.write_block(block_num, &buf)?;
        Ok(block_num)
    }

    /// Write a sapling file (≤128KB): index block + up to 256 data blocks.
    /// Returns `(index_block, blocks_used)`.
    fn write_sapling(&mut self, data: &[u8]) -> Result<(u16, u16), FilesystemError> {
        let data_block_count = data.len().div_ceil(512);
        if data_block_count > 256 {
            return Err(FilesystemError::InvalidData(
                "sapling file too large (>128KB)".into(),
            ));
        }

        let index_block = self.allocate_block()?;
        let mut index_buf = [0u8; 512];
        let mut blocks_used = 1u16; // count the index block itself

        for i in 0..data_block_count {
            let start = i * 512;
            let end = (start + 512).min(data.len());
            let db = self.allocate_block()?;
            let mut buf = [0u8; 512];
            buf[..end - start].copy_from_slice(&data[start..end]);
            self.write_block(db, &buf)?;

            // Index block layout: low bytes at 0-255, high bytes at 256-511.
            index_buf[i] = db as u8;
            index_buf[256 + i] = (db >> 8) as u8;
            blocks_used += 1;
        }

        self.write_block(index_block, &index_buf)?;
        Ok((index_block, blocks_used))
    }

    /// Write a tree file (≤16MB): master index + up to 128 index blocks + data blocks.
    /// Returns `(master_block, blocks_used)`.
    fn write_tree(&mut self, data: &[u8]) -> Result<(u16, u16), FilesystemError> {
        let total_data_blocks = data.len().div_ceil(512);
        let index_block_count = total_data_blocks.div_ceil(256);
        if index_block_count > 128 {
            return Err(FilesystemError::InvalidData(
                "tree file too large (>16MB)".into(),
            ));
        }

        let master_block = self.allocate_block()?;
        let mut master_buf = [0u8; 512];
        let mut blocks_used = 1u16; // master

        for idx_i in 0..index_block_count {
            let index_block = self.allocate_block()?;
            let mut index_buf = [0u8; 512];
            blocks_used += 1;

            let data_start = idx_i * 256;
            let data_end = total_data_blocks.min(data_start + 256);

            for j in 0..(data_end - data_start) {
                let byte_start = (data_start + j) * 512;
                let byte_end = (byte_start + 512).min(data.len());
                let db = self.allocate_block()?;
                let mut buf = [0u8; 512];
                if byte_start < data.len() {
                    buf[..byte_end - byte_start].copy_from_slice(&data[byte_start..byte_end]);
                }
                self.write_block(db, &buf)?;
                index_buf[j] = db as u8;
                index_buf[256 + j] = (db >> 8) as u8;
                blocks_used += 1;
            }

            self.write_block(index_block, &index_buf)?;
            master_buf[idx_i] = index_block as u8;
            master_buf[256 + idx_i] = (index_block >> 8) as u8;
        }

        self.write_block(master_block, &master_buf)?;
        Ok((master_block, blocks_used))
    }

    /// Free all blocks belonging to a file (seedling/sapling/tree).
    fn free_file_blocks(
        &mut self,
        key_pointer: u16,
        storage_type: u8,
    ) -> Result<(), FilesystemError> {
        if key_pointer == 0 {
            return Ok(());
        }
        // Gather every block first and check it: a wild index pointer must not free the volume
        // directory, the bitmap, or something past the end.
        let mut blocks = Vec::new();
        if storage_type == 5 {
            // Extended file: the key block lists a data fork (offset 0) and a resource fork (256).
            for (st, kp) in self.extended_forks(key_pointer)? {
                self.walk_fork_blocks(kp, st, usize::MAX, &mut |b| blocks.push(b))?;
            }
            blocks.push(key_pointer);
        } else {
            self.walk_fork_blocks(key_pointer, storage_type, usize::MAX, &mut |b| {
                blocks.push(b)
            })?;
        }
        let total = self.header.total_blocks;
        let bitmap = self.header.bitmap_pointer;
        let bitmap_end = bitmap as u32 + (total as u32).div_ceil(4096);
        for &b in &blocks {
            let reserved = b < 6 || (b as u32 >= bitmap as u32 && (b as u32) < bitmap_end);
            if reserved || b >= total {
                return Err(FilesystemError::InvalidData(format!(
                    "ProDOS: file at block {key_pointer} points at block {b}, which it can't own"
                )));
            }
        }
        for b in blocks {
            self.free_block(b)?;
        }
        Ok(())
    }

    /// Free all blocks in a directory chain (but NOT the files within it).
    fn free_dir_blocks(&mut self, dir_key_block: u16) -> Result<(), FilesystemError> {
        let mut block_num = dir_key_block;
        // A directory block linking back into its own chain would loop forever.
        let mut chain_seen: HashSet<u16> = HashSet::new();
        while block_num != 0 {
            if !chain_seen.insert(block_num) {
                return Err(FilesystemError::Parse(format!(
                    "ProDOS: directory chain loops at block {block_num}"
                )));
            }
            let block = self.read_block(block_num)?;
            let next = u16::from_le_bytes([block[2], block[3]]);
            self.free_block(block_num)?;
            block_num = next;
        }
        Ok(())
    }

    /// Check if a directory is empty (has no file or subdir entries).
    fn is_directory_empty(&mut self, dir_key_block: u16) -> Result<bool, FilesystemError> {
        let mut block_num = dir_key_block;
        // A directory block linking back into its own chain would loop forever.
        let mut chain_seen: HashSet<u16> = HashSet::new();
        while block_num != 0 {
            if !chain_seen.insert(block_num) {
                return Err(FilesystemError::Parse(format!(
                    "ProDOS: directory chain loops at block {block_num}"
                )));
            }
            let block = self.read_block(block_num)?;
            let next = u16::from_le_bytes([block[2], block[3]]);
            for i in 0..13usize {
                let eo = 4 + i * 39;
                if eo + 39 > 512 {
                    break;
                }
                // Skip header entries
                if block_num == dir_key_block && i == 0 {
                    continue;
                }
                let type_nibble = block[eo] >> 4;
                if type_nibble != 0 && type_nibble != 0xE {
                    return Ok(false);
                }
            }
            block_num = next;
        }
        Ok(true)
    }

    /// Rebuild the volume bitmap from the directory-tree walk, unless the walk
    /// found structural damage that could hide live blocks.
    fn run_repair(&mut self) -> Result<RepairReport, FilesystemError> {
        let (used, _files, _dirs, broken) = self.collect_used()?;
        if !broken.is_empty() {
            return Ok(RepairReport {
                fixes_applied: Vec::new(),
                fixes_failed: Vec::new(),
                unrepairable_count: broken.len(),
            });
        }
        let total = self.header.total_blocks as u32;
        let bitmap = read_bitmap(&mut self.reader, self.partition_offset, &self.header)?;
        let diff = (0..total)
            .filter(|&b| is_block_used(&bitmap, b) != used[b as usize])
            .count();
        if diff == 0 {
            return Ok(RepairReport {
                fixes_applied: Vec::new(),
                fixes_failed: Vec::new(),
                unrepairable_count: 0,
            });
        }

        // Recompute the bitmap: set bit = free (ProDOS convention, MSB-first);
        // blocks beyond `total` stay 0 (unavailable) so they're never allocated.
        let bitmap_blocks = (self.header.total_blocks as u32).div_ceil(4096) as usize;
        let mut new_bitmap = vec![0u8; bitmap_blocks * 512];
        for (block, &is_used) in used.iter().enumerate() {
            if !is_used {
                new_bitmap[block / 8] |= 1 << (7 - (block % 8));
            }
        }
        for i in 0..bitmap_blocks {
            let offset =
                self.partition_offset + (self.header.bitmap_pointer as u64 + i as u64) * BLOCK_SIZE;
            self.reader
                .seek(SeekFrom::Start(offset))
                .map_err(FilesystemError::Io)?;
            self.reader
                .write_all(&new_bitmap[i * 512..i * 512 + 512])
                .map_err(FilesystemError::Io)?;
        }
        self.reader.flush().map_err(FilesystemError::Io)?;
        // Keep the in-memory copy + free count consistent for later edits.
        let free = used.iter().filter(|&&u| !u).count();
        self.header.free_blocks = free.min(u16::MAX as usize) as u16;
        self.bitmap = Some(new_bitmap);
        Ok(RepairReport {
            fixes_applied: vec![format!(
                "rebuilt the ProDOS volume bitmap from the directory tree ({diff} bit(s) corrected)"
            )],
            fixes_failed: Vec::new(),
            unrepairable_count: 0,
        })
    }
}

// ─────────────────────────────── entry builders ─────────────────────────────

/// Build a 39-byte ProDOS file directory entry.
///
/// `mtime_secs = Some(secs)` stamps that Unix time (converted via
/// [`disk_core::times::unix_to_prodos_local`]) into both the creation
/// and modification date/time fields — what a cross-fs copy carrying the
/// source mtime through calls for. `None` stamps `now`.
#[allow(clippy::too_many_arguments)]
fn build_file_entry_bytes(
    name: &str,
    file_type: u8,
    aux_type: u16,
    storage_type: u8,
    key_ptr: u16,
    blocks_used: u16,
    eof: u32,
    mtime_secs: Option<u64>,
) -> [u8; 39] {
    let mut e = [0u8; 39];
    let name_bytes = name.as_bytes();
    let name_len = name_bytes.len().min(15) as u8;
    e[0] = (storage_type << 4) | name_len;
    e[1..1 + name_len as usize].copy_from_slice(&name_bytes[..name_len as usize]);
    e[16] = file_type;
    let kp = key_ptr.to_le_bytes();
    e[17] = kp[0];
    e[18] = kp[1];
    let bu = blocks_used.to_le_bytes();
    e[19] = bu[0];
    e[20] = bu[1];
    e[21] = eof as u8;
    e[22] = (eof >> 8) as u8;
    e[23] = (eof >> 16) as u8;
    let (date, time) = match mtime_secs {
        Some(s) => disk_core::times::unix_to_prodos_local(s),
        None => make_prodos_datetime_now(),
    };
    let cd = date.to_le_bytes();
    e[24] = cd[0];
    e[25] = cd[1];
    let ct = time.to_le_bytes();
    e[26] = ct[0];
    e[27] = ct[1];
    // version = 0, min_version = 0 at bytes 28-29
    // access = 0xC3 (unlocked: read, write, destroy enabled) at byte 30
    e[30] = 0xC3;
    let at = aux_type.to_le_bytes();
    e[31] = at[0];
    e[32] = at[1];
    // Modified date/time = same as creation
    e[33] = cd[0];
    e[34] = cd[1];
    e[35] = ct[0];
    e[36] = ct[1];
    // header_pointer (bytes 37-38) will be set to 0 here; caller can patch if needed.
    e
}

/// Build a 39-byte subdirectory entry (type nibble 0xD) for the parent directory.
/// See [`build_file_entry_bytes`] for the mtime semantics.
fn build_subdir_entry_bytes(name: &str, key_ptr: u16, mtime_secs: Option<u64>) -> [u8; 39] {
    let mut e = [0u8; 39];
    let name_bytes = name.as_bytes();
    let name_len = name_bytes.len().min(15) as u8;
    e[0] = (0xD << 4) | name_len;
    e[1..1 + name_len as usize].copy_from_slice(&name_bytes[..name_len as usize]);
    e[16] = 0x0F; // file_type = DIR
    let kp = key_ptr.to_le_bytes();
    e[17] = kp[0];
    e[18] = kp[1];
    // blocks_used = 1 (the key block itself), EOF = one 512-byte block
    e[19] = 1;
    e[20] = 0;
    e[21..24].copy_from_slice(&[0x00, 0x02, 0x00]);
    let (date, time) = match mtime_secs {
        Some(s) => disk_core::times::unix_to_prodos_local(s),
        None => make_prodos_datetime_now(),
    };
    let cd = date.to_le_bytes();
    e[24] = cd[0];
    e[25] = cd[1];
    let ct = time.to_le_bytes();
    e[26] = ct[0];
    e[27] = ct[1];
    e[30] = 0xC3; // access
    e[33] = cd[0];
    e[34] = cd[1];
    e[35] = ct[0];
    e[36] = ct[1];
    e
}

/// Build a 39-byte subdirectory header entry (type nibble 0xE) for slot 0 of a new dir block.
/// See [`build_file_entry_bytes`] for the mtime semantics.
fn build_subdir_header_bytes(
    name: &str,
    parent_key_block: u16,
    parent_entry_num: u8,
    mtime_secs: Option<u64>,
) -> [u8; 39] {
    let mut e = [0u8; 39];
    let name_bytes = name.as_bytes();
    let name_len = name_bytes.len().min(15) as u8;
    e[0] = (0xE << 4) | name_len;
    e[1..1 + name_len as usize].copy_from_slice(&name_bytes[..name_len as usize]);
    // Byte 16: reserved subdir marker ($75 per ProDOS 8 TRM)
    e[16] = 0x75;
    // Bytes 17-23: reserved
    // Bytes 24-25: creation date, 26-27: creation time
    let (date, time) = match mtime_secs {
        Some(s) => disk_core::times::unix_to_prodos_local(s),
        None => make_prodos_datetime_now(),
    };
    let cd = date.to_le_bytes();
    e[24] = cd[0];
    e[25] = cd[1];
    let ct = time.to_le_bytes();
    e[26] = ct[0];
    e[27] = ct[1];
    // Byte 28: version, 29: min_version, 30: access
    e[30] = 0xC3;
    // Byte 31: entry_length, 32: entries_per_block, 33-34: file_count,
    // 35-36: parent_pointer, 37: parent_entry_number, 38: parent_entry_length.
    // These mirror the same offsets used for the volume directory header.
    e[31] = 39; // entry_length
    e[32] = 13; // entries_per_block
                // file_count stays 0 at bytes 33-34
    let pp = parent_key_block.to_le_bytes();
    e[35] = pp[0];
    e[36] = pp[1];
    e[37] = parent_entry_num;
    e[38] = 39; // parent_entry_length
    e
}

/// Current local date/time as ProDOS `(date_word, time_word)`; tests get a fixed 2024-01-15 12:00.
fn make_prodos_datetime_now() -> (u16, u16) {
    #[cfg(test)]
    {
        let year: u16 = 24; // 2024 (year < 70 → 2000+year)
        let month: u16 = 1;
        let day: u16 = 15;
        let date = (year << 9) | (month << 5) | day;
        // `| 0` here mirrors the bit-packing pattern; minutes are always 0
        // for this synthesized timestamp.
        #[allow(clippy::identity_op)]
        let time = (12u16 << 8) | 0;
        (date, time)
    }
    #[cfg(not(test))]
    {
        disk_core::times::prodos_local_now()
    }
}

/// Validate a ProDOS name: 1-15 chars, A-Z/0-9/period, first char must be a
/// letter. Returns the uppercase name.
///
/// `what` names the thing being validated — "filename" or "volume name". The
/// rules govern both, but every message said "rename the file" even when the
/// offending string was a volume name (R-006).
fn validate_prodos_name(name: &str, what: &str) -> Result<String, FilesystemError> {
    if name.is_empty() {
        return Err(FilesystemError::InvalidData(format!(
            "{what} is empty - pick a non-blank name"
        )));
    }
    let upper = name.to_ascii_uppercase();
    let bytes = upper.as_bytes();
    if bytes.len() > 15 {
        return Err(FilesystemError::InvalidData(format!(
            "{what} is too long ({} chars); ProDOS allows up to 15 - shorten it",
            bytes.len()
        )));
    }
    if !bytes[0].is_ascii_alphabetic() {
        return Err(FilesystemError::InvalidData(format!(
            "{what} starts with '{}' - ProDOS requires the first character to be a letter \
             (A-Z); change it to begin with a letter",
            upper.chars().next().unwrap_or('?')
        )));
    }
    for (i, &b) in bytes.iter().enumerate() {
        if !b.is_ascii_alphanumeric() && b != b'.' {
            let c = upper.chars().nth(i).unwrap_or('?');
            return Err(FilesystemError::InvalidData(format!(
                "{what} contains '{c}' - ProDOS allows only letters (A-Z), digits (0-9), \
                 and '.' (spaces and most punctuation are not allowed)"
            )));
        }
    }
    Ok(upper)
}

/// Parse a file type + aux type for a new ProDOS file.
///
/// Resolution order:
/// 1. Explicit `opts.type_code` / `opts.aux_type` (caller knows what they want)
/// 2. Extension-based lookup via `prodos_types::type_for_filename`
/// 3. Fallback: BIN ($06) with aux_type 0
fn parse_file_type(opts: &CreateFileOptions, name: &str) -> (u8, u16) {
    // Explicit type code, if provided.
    let explicit_type = opts.type_code.as_ref().and_then(|tc| {
        let s = tc.trim().trim_start_matches('$');
        u8::from_str_radix(s, 16).ok()
    });

    // Extension lookup is used either when the type is unknown or when the
    // aux type is unknown (so e.g. `{type_code: Some("$FC"), aux_type: None}`
    // can still pick up the $0801 BAS convention via the name).
    let by_ext = crate::prodos_types::type_for_filename(name);

    let file_type = explicit_type
        .or(by_ext.map(|i| i.type_byte))
        .unwrap_or(0x06); // BIN

    let aux_type = opts.aux_type.or(by_ext.map(|i| i.aux_type)).unwrap_or(0);

    (file_type, aux_type)
}

// ─────────────────────────────── EditableFilesystem ──────────────────────────

impl<R: Read + Write + Seek + Send> EditableFilesystem for ProDosFilesystem<R> {
    fn as_filesystem(&self) -> &dyn disk_core::filesystem::Filesystem {
        self
    }
    fn as_filesystem_mut(&mut self) -> &mut dyn disk_core::filesystem::Filesystem {
        self
    }
    fn create_file(
        &mut self,
        parent: &FileEntry,
        name: &str,
        data: &mut dyn std::io::Read,
        data_len: u64,
        options: &CreateFileOptions,
    ) -> Result<FileEntry, FilesystemError> {
        let validated_name = validate_prodos_name(name, "filename")?;
        let dir_key_block = parent.location as u16;

        // Check for duplicate
        if self
            .find_dir_entry(dir_key_block, &validated_name)?
            .is_some()
        {
            return Err(FilesystemError::AlreadyExists(validated_name));
        }

        // Max ProDOS file size: 16MB
        if data_len > 0xFF_FFFF {
            // EOF is a 3-byte field: 16 MiB itself would be stored as 0 (AP2-003).
            return Err(FilesystemError::InvalidData(
                "ProDOS file size cannot exceed 16MB".into(),
            ));
        }

        // Read all data
        let mut file_data = vec![0u8; data_len as usize];
        data.read_exact(&mut file_data)
            .map_err(FilesystemError::Io)?;

        let eof = file_data.len() as u32;
        let (file_type, aux_type) = parse_file_type(options, &validated_name);

        // Choose storage type and write blocks. A volume that fills part way gets back the blocks
        // this file took: they were free, and nothing points at them yet (LWR-012).
        self.ensure_bitmap()?;
        let saved = (self.bitmap.clone(), self.header.free_blocks);
        let written = if file_data.len() <= 512 {
            self.write_seedling(&file_data).map(|kp| (kp, 1u16, 1u8))
        } else if file_data.len() <= 256 * 512 {
            self.write_sapling(&file_data).map(|(kp, bu)| (kp, bu, 2u8))
        } else {
            self.write_tree(&file_data).map(|(kp, bu)| (kp, bu, 3u8))
        };
        let (key_ptr, blocks_used, storage_type) = match written {
            Ok(w) => w,
            Err(e) => {
                (self.bitmap, self.header.free_blocks) = saved;
                return Err(e);
            }
        };

        // Build directory entry. Cross-fs copy passes source mtime through
        // options.unix_times; a genuinely new file leaves it None and stamps
        // `now`. ProDOS is minute-granular so sub-minute precision is lost.
        let mtime = options.unix_times.map(|t| t.mtime_or_now());
        let entry_bytes = build_file_entry_bytes(
            &validated_name,
            file_type,
            aux_type,
            storage_type,
            key_ptr,
            blocks_used,
            eof,
            mtime,
        );

        // A full directory (the volume root holds 51) gives the file's blocks back too.
        let (block_num, slot) = match self.find_free_dir_slot(dir_key_block) {
            Ok(s) => s,
            // Only a full one: an I/O error may come after a new directory block was linked in.
            Err(e @ FilesystemError::DiskFull(_)) => {
                (self.bitmap, self.header.free_blocks) = saved;
                return Err(e);
            }
            Err(e) => return Err(e),
        };
        self.write_dir_entry(block_num, slot, &entry_bytes)?;
        self.update_dir_file_count(dir_key_block, 1)?;

        let path = if parent.path == "/" {
            format!("/{validated_name}")
        } else {
            format!("{}/{validated_name}", parent.path)
        };

        let mut fe = FileEntry::new_file(validated_name, path, eof as u64, key_ptr as u64);
        fe.prodos_file_type = Some(file_type);
        fe.aux_type = Some(aux_type);
        fe.mode = Some(storage_type as u32);
        fe.modified_unix = mtime.or_else(|| Some(disk_core::times::now()));
        Ok(fe)
    }

    fn create_directory(
        &mut self,
        parent: &FileEntry,
        name: &str,
        options: &CreateDirectoryOptions,
    ) -> Result<FileEntry, FilesystemError> {
        let validated_name = validate_prodos_name(name, "filename")?;
        let parent_key_block = parent.location as u16;

        // Check for duplicate
        if self
            .find_dir_entry(parent_key_block, &validated_name)?
            .is_some()
        {
            return Err(FilesystemError::AlreadyExists(validated_name));
        }

        // Allocate key block for new subdirectory
        let new_key_block = self.allocate_block()?;

        // Find a slot in the parent first so we know the entry number
        let (entry_block, entry_slot) = self.find_free_dir_slot(parent_key_block)?;

        // Build subdirectory key block with header at slot 0
        let mtime = options.unix_times.map(|t| t.mtime_or_now());
        // parent_entry_number counts from 1 within the entry's block.
        let header =
            build_subdir_header_bytes(&validated_name, entry_block, entry_slot as u8 + 1, mtime);
        let mut new_block_data = [0u8; 512];
        // prev_block = 0, next_block = 0 (bytes 0-3)
        // Header at slot 0 (offset 4)
        new_block_data[4..4 + 39].copy_from_slice(&header);
        self.write_block(new_key_block, &new_block_data)?;

        // Build parent directory entry (type 0xD)
        let subdir_entry = build_subdir_entry_bytes(&validated_name, new_key_block, mtime);
        self.write_dir_entry(entry_block, entry_slot, &subdir_entry)?;
        self.update_dir_file_count(parent_key_block, 1)?;

        let path = if parent.path == "/" {
            format!("/{validated_name}")
        } else {
            format!("{}/{validated_name}", parent.path)
        };

        let mut fe = FileEntry::new_directory(validated_name, path, new_key_block as u64);
        fe.modified_unix = mtime.or_else(|| Some(disk_core::times::now()));
        Ok(fe)
    }

    fn delete_entry(
        &mut self,
        parent: &FileEntry,
        entry: &FileEntry,
    ) -> Result<(), FilesystemError> {
        let dir_key_block = parent.location as u16;

        if entry.is_directory() {
            // Check if directory is empty
            let entry_key = entry.location as u16;
            if !self.is_directory_empty(entry_key)? {
                return Err(FilesystemError::InvalidData(format!(
                    "cannot delete non-empty directory '{}'",
                    entry.name
                )));
            }
            // Free directory chain blocks
            self.free_dir_blocks(entry_key)?;
        } else {
            // Free file data blocks
            let key_ptr = entry.location as u16;
            let storage_type = entry
                .mode
                .unwrap_or_else(|| infer_storage_type(entry.size as usize))
                as u8;
            self.free_file_blocks(key_ptr, storage_type)?;
        }

        // Find and clear the directory entry
        if let Some((block_num, slot)) = self.find_dir_entry(dir_key_block, &entry.name)? {
            self.clear_dir_entry(block_num, slot)?;
            self.update_dir_file_count(dir_key_block, -1)?;
        }

        Ok(())
    }

    fn set_prodos_type(
        &mut self,
        entry: &FileEntry,
        type_byte: u8,
        aux_type: u16,
    ) -> Result<(), FilesystemError> {
        if !entry.is_file() {
            return Err(FilesystemError::Unsupported(
                "set_prodos_type only applies to files".into(),
            ));
        }
        let (block_num, slot) = self.locate_dir_entry_by_path(&entry.path)?;

        // Read the entry bytes, patch file_type (byte 16) and aux_type (bytes 31-32),
        // write it back.
        let block = self.read_block(block_num)?;
        let eo = 4 + slot * 39;
        let mut entry_bytes = [0u8; 39];
        entry_bytes.copy_from_slice(&block[eo..eo + 39]);
        entry_bytes[16] = type_byte;
        let at = aux_type.to_le_bytes();
        entry_bytes[31] = at[0];
        entry_bytes[32] = at[1];
        self.write_dir_entry(block_num, slot, &entry_bytes)?;
        Ok(())
    }

    fn set_prodos_access(&mut self, entry: &FileEntry, access: u8) -> Result<(), FilesystemError> {
        // ProDOS allows access bits on both files and subdirectories
        // (the access byte exists in every directory entry layout). The
        // volume-directory header itself doesn't carry a settable access
        // byte the same way, so the root entry isn't valid here.
        if entry.path == "/" {
            return Err(FilesystemError::Unsupported(
                "set_prodos_access cannot be applied to the volume root".into(),
            ));
        }
        let (block_num, slot) = self.locate_dir_entry_by_path(&entry.path)?;

        let block = self.read_block(block_num)?;
        let eo = 4 + slot * 39;
        let mut entry_bytes = [0u8; 39];
        entry_bytes.copy_from_slice(&block[eo..eo + 39]);
        // Access byte at offset 30 within the entry. See `~/repos/CiderPress2`
        // / ProDOS technical reference; helper constants in `prodos_types`
        // also expose the bit-flag layout for the GUI label.
        entry_bytes[30] = access;
        self.write_dir_entry(block_num, slot, &entry_bytes)?;
        Ok(())
    }

    /// Rename an entry in place: only the name field of the parent's pointer
    /// entry changes. The storage_type nibble, key block, blocks_used, EOF,
    /// type/aux, dates, and access byte are all preserved — so the file keeps
    /// its identity and data. (ProDOS subdirectories also carry a self-name in
    /// their own header block; the FST treats the parent's pointer entry as
    /// authoritative, so we leave the header self-name stale, matching real
    /// ProDOS behavior.)
    fn rename(
        &mut self,
        parent: &FileEntry,
        entry: &FileEntry,
        new_name: &str,
    ) -> Result<(), FilesystemError> {
        if new_name == entry.name {
            return Ok(());
        }
        // Uppercases and validates (length / first-letter / allowed chars).
        let validated = validate_prodos_name(new_name, "filename")?;
        let dir_key_block = parent.location as u16;

        // Reject a collision with a *different* entry. ProDOS folds case, so a
        // case-only rename ("file" -> "FILE") resolves to the same entry and is
        // allowed; only error when the name already names some other entry.
        if !validated.eq_ignore_ascii_case(&entry.name)
            && self.find_dir_entry(dir_key_block, &validated)?.is_some()
        {
            return Err(FilesystemError::AlreadyExists(validated));
        }

        let (block_num, slot) = self
            .find_dir_entry(dir_key_block, &entry.name)?
            .ok_or_else(|| FilesystemError::NotFound(entry.name.clone()))?;

        let block = self.read_block(block_num)?;
        let eo = 4 + slot * 39;
        let mut entry_bytes = [0u8; 39];
        entry_bytes.copy_from_slice(&block[eo..eo + 39]);

        // Byte 0 = (storage_type << 4) | name_len. Preserve the high nibble
        // (storage type / identity) and stamp the new length in the low nibble.
        let storage_type = entry_bytes[0] >> 4;
        let name_bytes = validated.as_bytes();
        entry_bytes[0] = (storage_type << 4) | (name_bytes.len() as u8 & 0x0F);
        // Name occupies bytes 1..16 (15 reserved); rewrite and zero the rest.
        entry_bytes[1..16].fill(0);
        entry_bytes[1..1 + name_bytes.len()].copy_from_slice(name_bytes);

        self.write_dir_entry(block_num, slot, &entry_bytes)?;
        Ok(())
    }

    fn sync_metadata(&mut self) -> Result<(), FilesystemError> {
        self.do_sync_metadata()
    }

    fn free_space(&mut self) -> Result<u64, FilesystemError> {
        // If bitmap is loaded, use in-memory count; otherwise use header.
        Ok(self.header.free_blocks as u64 * BLOCK_SIZE)
    }

    fn repair(&mut self) -> Result<RepairReport, FilesystemError> {
        self.run_repair()
    }
}

// ─────────────────────────────── compact reader ──────────────────────────────

/// Compact reader for ProDOS: emits all blocks 0..total_blocks, replacing
/// free blocks (bitmap bit=1) with zeros for better compression.
///
/// The original block layout is preserved (block N always at byte N×512),
/// so a restore from the compact image produces an immediately-usable ProDOS
/// volume with no further patching needed.
pub struct CompactProDosReader<R: Read + Seek> {
    reader: R,
    partition_offset: u64,
    total_blocks: u32,
    bitmap: Vec<u8>,
    current_block: u32,
    block_pos: u64,
}

impl<R: Read + Seek> CompactProDosReader<R> {
    pub fn new(
        mut reader: R,
        partition_offset: u64,
    ) -> Result<(Self, CompactResult), FilesystemError> {
        let header = read_volume_header(&mut reader, partition_offset)?;
        let bitmap = read_bitmap(&mut reader, partition_offset, &header)?;

        let total_blocks = header.total_blocks as u32;
        let used_blocks = total_blocks.saturating_sub(header.free_blocks as u32);
        let size = total_blocks as u64 * BLOCK_SIZE;

        let result = CompactResult {
            original_size: size,
            compacted_size: size,
            data_size: used_blocks as u64 * BLOCK_SIZE,
            clusters_used: used_blocks,
        };

        Ok((
            CompactProDosReader {
                reader,
                partition_offset,
                total_blocks,
                bitmap,
                current_block: 0,
                block_pos: 0,
            },
            result,
        ))
    }
}

impl<R: Read + Seek> Read for CompactProDosReader<R> {
    fn read(&mut self, buf: &mut [u8]) -> std::io::Result<usize> {
        if self.current_block >= self.total_blocks {
            return Ok(0);
        }

        let remaining_in_block = BLOCK_SIZE - self.block_pos;
        let to_read = (remaining_in_block as usize).min(buf.len());

        let n = if is_block_used(&self.bitmap, self.current_block) {
            let offset =
                self.partition_offset + self.current_block as u64 * BLOCK_SIZE + self.block_pos;
            self.reader
                .seek(SeekFrom::Start(offset))
                .map_err(disk_core::io_other)?;
            self.reader.read(&mut buf[..to_read])?
        } else {
            // Free block — zero fill so free space compresses away.
            buf[..to_read].fill(0);
            to_read
        };

        self.block_pos += n as u64;
        if self.block_pos >= BLOCK_SIZE {
            self.block_pos = 0;
            self.current_block += 1;
        }

        Ok(n)
    }
}

// ─────────────────────────────── resize ──────────────────────────────────────

/// Resize a ProDOS filesystem in place.
///
/// Updates `total_blocks` and the volume bitmap. The bitmap must stay contiguous, so a grow
/// that needs more bitmap blocks takes the free ones after it or moves it to a free run.
pub fn resize_prodos_in_place(
    device: &mut (impl Read + Write + Seek),
    partition_offset: u64,
    new_total_bytes: u64,
    log: &mut impl FnMut(&str),
) -> anyhow::Result<()> {
    device.seek(SeekFrom::Start(partition_offset + 1024))?;
    let mut sector = [0u8; 512];
    device.read_exact(&mut sector)?;

    if !validate_volume_key_block(&sector) {
        log("ProDOS: not a ProDOS volume, skipping resize");
        return Ok(());
    }

    let old_total = u16::from_le_bytes([sector[41], sector[42]]) as u32;
    let old_ptr = u16::from_le_bytes([sector[39], sector[40]]) as u32;
    let new_total = ((new_total_bytes / BLOCK_SIZE) as u32).min(65535);
    if new_total == old_total {
        log("ProDOS: no resize needed");
        return Ok(());
    }

    let old_bm = old_total.div_ceil(4096);
    let new_bm = new_total.div_ceil(4096);
    let mut bitmap = vec![0u8; (old_bm.max(new_bm) * 512) as usize];
    for i in 0..old_bm {
        let offset = partition_offset + (old_ptr + i) as u64 * BLOCK_SIZE;
        device.seek(SeekFrom::Start(offset))?;
        let start = (i * 512) as usize;
        // An unreadable bitmap block counts as fully used.
        if device.read_exact(&mut bitmap[start..start + 512]).is_err() {
            bitmap[start..start + 512].fill(0);
        }
    }
    // Bits past the old end are not blocks: count them used until the new size frees them.
    for block in old_total..old_bm * 4096 {
        set_block_free(&mut bitmap, block, false);
    }

    // Files sit anywhere, so a shrink must stay above the highest used block, not the count.
    let in_bitmap = |b: u32| b >= old_ptr && b < old_ptr + old_bm;
    let highest_used = (0..old_total)
        .filter(|&b| is_block_used(&bitmap, b) && !in_bitmap(b))
        .max()
        .map_or(0, |b| b + 1);
    if new_total < highest_used.max(old_ptr + new_bm) {
        anyhow::bail!(
            "ProDOS: cannot shrink to {} blocks; blocks up to {} are in use",
            new_total,
            highest_used.max(old_ptr + new_bm)
        );
    }

    let mut ptr = old_ptr;
    if new_total > old_total {
        for block in old_total..new_total {
            set_block_free(&mut bitmap, block, true);
        }
        if new_bm > old_bm {
            let tail_free = (old_ptr + old_bm..old_ptr + new_bm)
                .all(|b| b < new_total && !is_block_used(&bitmap, b));
            if !tail_free {
                ptr = (0..=new_total - new_bm)
                    .find(|&s| (s..s + new_bm).all(|b| !is_block_used(&bitmap, b)))
                    .ok_or_else(|| {
                        anyhow::anyhow!("ProDOS: no {new_bm} free blocks in a row for the bitmap")
                    })?;
                for b in old_ptr..old_ptr + old_bm {
                    set_block_free(&mut bitmap, b, true);
                }
                log(&format!(
                    "ProDOS: volume bitmap moved from block {old_ptr} to {ptr}"
                ));
            }
            for b in ptr..ptr + new_bm {
                set_block_free(&mut bitmap, b, false);
            }
        }
    } else {
        for b in new_total..old_bm * 4096 {
            set_block_free(&mut bitmap, b, false);
        }
        for b in old_ptr + new_bm..old_ptr + old_bm {
            set_block_free(&mut bitmap, b, true);
        }
    }

    // The bitmap goes down before the key block that points at it.
    for i in 0..new_bm {
        let offset = partition_offset + (ptr + i) as u64 * BLOCK_SIZE;
        device.seek(SeekFrom::Start(offset))?;
        let start = (i * 512) as usize;
        device.write_all(&bitmap[start..start + 512])?;
    }
    sector[39..41].copy_from_slice(&(ptr as u16).to_le_bytes());
    sector[41..43].copy_from_slice(&(new_total as u16).to_le_bytes());
    device.seek(SeekFrom::Start(partition_offset + 1024))?;
    device.write_all(&sector)?;

    log(&format!(
        "ProDOS: resized from {} to {} blocks",
        old_total, new_total
    ));
    Ok(())
}

fn set_block_free(bitmap: &mut [u8], block: u32, free: bool) {
    let byte_idx = (block / 8) as usize;
    let mask = 1u8 << (7 - (block % 8));
    if byte_idx < bitmap.len() {
        if free {
            bitmap[byte_idx] |= mask;
        } else {
            bitmap[byte_idx] &= !mask;
        }
    }
}

/// Validate a ProDOS filesystem structure and return any warnings.
pub fn validate_prodos_integrity(
    device: &mut (impl Read + Seek),
    partition_offset: u64,
    log: &mut impl FnMut(&str),
) -> anyhow::Result<Vec<String>> {
    let mut warnings = Vec::new();

    device.seek(SeekFrom::Start(partition_offset + 1024))?;
    let mut sector = [0u8; 512];
    device.read_exact(&mut sector)?;

    if !validate_volume_key_block(&sector) {
        warnings.push("ProDOS: invalid volume directory key block signature".into());
        return Ok(warnings);
    }

    let entry_length = sector[35];
    let entries_per_block = sector[36];
    let total_blocks = u16::from_le_bytes([sector[41], sector[42]]);

    if entry_length != 39 {
        warnings.push(format!(
            "ProDOS: unexpected entry_length {entry_length} (expected 39)"
        ));
    }
    if entries_per_block != 13 {
        warnings.push(format!(
            "ProDOS: unexpected entries_per_block {entries_per_block} (expected 13)"
        ));
    }
    if total_blocks == 0 {
        warnings.push("ProDOS: total_blocks is zero".into());
    }

    if warnings.is_empty() {
        log("ProDOS: filesystem structure OK");
    }

    Ok(warnings)
}

/// Build a blank, freshly formatted ProDOS volume of `size_bytes`, named `name`.
///
/// Layout follows the canonical ProDOS geometry:
///   - blocks 0-1: boot blocks (zeroed — this is a data volume, not bootable)
///   - blocks 2-5: the 4-block volume directory (key block at 2, chained 2→3→4→5)
///   - block 6..:  the volume bitmap (`ceil(total_blocks / 4096)` blocks)
///   - remainder:  free data area
///
/// The bitmap uses the ProDOS convention (set bit = free, MSB-first); every
/// block below is reserved by clearing its bit. The result round-trips through
/// [`ProDosFilesystem::open`] and passes `fsck` clean.
pub fn create_blank_prodos(size_bytes: u64, name: &str) -> anyhow::Result<Vec<u8>> {
    // `vec!` leaves untouched pages unmapped; filling a grown Vec would make them all resident.
    let mut img = vec![0u8; size_bytes as usize];
    let mut cur = std::io::Cursor::new(img.as_mut_slice());
    let len = write_blank_prodos_into(&mut cur, 0, size_bytes, name)?;
    img.truncate(len as usize);
    Ok(img)
}

/// The streaming form of [`create_blank_prodos`]: writes the boot, directory and bitmap blocks
/// at `at_offset`, and returns the volume's length.
pub fn write_blank_prodos_into<W: Write + Seek>(
    w: &mut W,
    at_offset: u64,
    size_bytes: u64,
    name: &str,
) -> anyhow::Result<u64> {
    let vname = validate_prodos_name(name, "volume name").map_err(|e| anyhow::anyhow!("{e}"))?;

    // total_blocks is a u16 field: ProDOS tops out at 65535 blocks (~32 MiB).
    // Floor at 16 blocks (8 KiB) so boot + directory + bitmap always fit with
    // free space to spare.
    let raw_blocks = size_bytes / BLOCK_SIZE;
    if raw_blocks < 16 {
        anyhow::bail!("ProDOS volume too small: {size_bytes} bytes is under the 8 KiB minimum");
    }
    let total_blocks = raw_blocks.min(65535) as u16;
    let bitmap_blocks = (total_blocks as u32).div_ceil(4096) as u16;
    // Reserved: boot(0,1) + volume directory(2..=5) + bitmap(6..6+bitmap_blocks).
    let bitmap_pointer = 6u16;
    let reserved_end = bitmap_pointer + bitmap_blocks; // first free data block

    // Only the boot, directory and bitmap blocks hold anything; the rest stays zero.
    let mut img = vec![0u8; reserved_end as usize * BLOCK_SIZE as usize];

    // --- Volume directory: 4 blocks, chained 2→3→4→5. ---
    let put_u16 = |img: &mut [u8], off: usize, v: u16| {
        img[off..off + 2].copy_from_slice(&v.to_le_bytes());
    };
    for (blk, prev, next) in [(2u16, 0u16, 3u16), (3, 2, 4), (4, 3, 5), (5, 4, 0)] {
        let base = blk as usize * BLOCK_SIZE as usize;
        put_u16(&mut img, base, prev);
        put_u16(&mut img, base + 2, next);
    }

    // Volume directory header entry (39 bytes) at block 2, offset 4.
    let (date, time) = make_prodos_datetime_now();
    let entry_base = 2 * BLOCK_SIZE as usize + 4;
    let name_bytes = vname.as_bytes();
    let name_len = name_bytes.len() as u8; // validated to 1..=15
    img[entry_base] = (0xF << 4) | name_len; // storage_type=0xF + name_length
    img[entry_base + 1..entry_base + 1 + name_len as usize].copy_from_slice(name_bytes);
    put_u16(&mut img, entry_base + 24, date); // creation date  (entry offset 24)
    put_u16(&mut img, entry_base + 26, time); // creation time  (entry offset 26)
    img[entry_base + 30] = 0xC3; // access (destroy/rename/backup/write/read)
    img[entry_base + 31] = 39; // entry_length
    img[entry_base + 32] = 13; // entries_per_block
                               // file_count (entry offset 33-34) stays 0
    put_u16(&mut img, entry_base + 35, bitmap_pointer); // bit_map_pointer
    put_u16(&mut img, entry_base + 37, total_blocks); // total_blocks

    // --- Volume bitmap at block 6: every block free (bit=1), then reserve the
    // boot/directory/bitmap blocks by clearing their bits. ---
    let bitmap_base = bitmap_pointer as usize * BLOCK_SIZE as usize;
    for block in 0..total_blocks as usize {
        img[bitmap_base + block / 8] |= 1 << (7 - (block % 8)); // free
    }
    for block in 0..reserved_end as usize {
        img[bitmap_base + block / 8] &= !(1 << (7 - (block % 8))); // used
    }

    w.seek(SeekFrom::Start(at_offset))?;
    w.write_all(&img)?;
    Ok(u64::from(total_blocks) * BLOCK_SIZE)
}

// ─────────────────────────────── internal helpers ────────────────────────────

fn read_volume_header<R: Read + Seek>(
    reader: &mut R,
    partition_offset: u64,
) -> Result<ProDosVolumeHeader, FilesystemError> {
    reader
        .seek(SeekFrom::Start(partition_offset + 1024))
        .map_err(FilesystemError::Io)?;
    let mut buf = [0u8; 512];
    reader.read_exact(&mut buf).map_err(FilesystemError::Io)?;

    if !validate_volume_key_block(&buf) {
        return Err(FilesystemError::Parse(
            "not a ProDOS volume (invalid volume directory key block)".into(),
        ));
    }

    let name_len = (buf[4] & 0xF) as usize;
    let name: String = buf[5..5 + name_len.min(15)]
        .iter()
        .map(|&b| b as char)
        .collect();

    // Volume header entry fields live at block offset 4 + N. bit_map_pointer
    // is at entry offset 35 (block 39) and total_blocks at entry offset 37
    // (block 41), both little-endian u16.
    let bitmap_pointer = u16::from_le_bytes([buf[39], buf[40]]);
    let total_blocks = u16::from_le_bytes([buf[41], buf[42]]);

    // Build a temporary header so read_bitmap can iterate correctly.
    let tmp = ProDosVolumeHeader {
        name: name.clone(),
        total_blocks,
        bitmap_pointer,
        free_blocks: 0,
    };
    let bitmap = read_bitmap(reader, partition_offset, &tmp)?;

    let mut free_blocks = 0u32;
    for block in 0..total_blocks as u32 {
        if !is_block_used(&bitmap, block) {
            free_blocks += 1;
        }
    }

    Ok(ProDosVolumeHeader {
        name,
        total_blocks,
        bitmap_pointer,
        free_blocks: free_blocks.min(u16::MAX as u32) as u16,
    })
}

fn read_bitmap<R: Read + Seek>(
    reader: &mut R,
    partition_offset: u64,
    header: &ProDosVolumeHeader,
) -> Result<Vec<u8>, FilesystemError> {
    let total_blocks = header.total_blocks as u32;
    let bitmap_blocks = total_blocks.div_ceil(4096) as usize;
    let mut bitmap = Vec::with_capacity(bitmap_blocks * 512);
    let mut bm_block = [0u8; 512];

    for i in 0..bitmap_blocks {
        let offset = partition_offset + (header.bitmap_pointer as u64 + i as u64) * BLOCK_SIZE;
        reader
            .seek(SeekFrom::Start(offset))
            .map_err(FilesystemError::Io)?;
        reader
            .read_exact(&mut bm_block)
            .map_err(FilesystemError::Io)?;
        bitmap.extend_from_slice(&bm_block);
    }

    Ok(bitmap)
}

/// Returns `true` if the block is used (ProDOS bitmap bit == 0 means used).
fn is_block_used(bitmap: &[u8], block: u32) -> bool {
    let byte_idx = (block / 8) as usize;
    let bit_idx = 7 - (block % 8); // MSB-first ordering
    if byte_idx >= bitmap.len() {
        return false;
    }
    (bitmap[byte_idx] >> bit_idx) & 1 == 0 // 0=used, 1=free
}

/// Infer storage type from EOF when the mode field is absent.
fn infer_storage_type(eof: usize) -> u32 {
    if eof <= 512 {
        1 // seedling
    } else if eof <= 256 * 512 {
        2 // sapling
    } else {
        3 // tree
    }
}

fn validate_volume_key_block(buf: &[u8]) -> bool {
    // The volume directory header entry starts at block offset 4 (after the
    // 4-byte prev_block/next_block pointers). entry_length (offset 31 within
    // the entry) and entries_per_block (offset 32 within the entry) therefore
    // land at block offsets 35 and 36.
    buf.len() >= 43
        && buf[0] == 0
        && buf[1] == 0 // prev_block == 0
        && (buf[4] >> 4) == 0xF // storage_type nibble = volume dir header
        && (buf[4] & 0xF) >= 1 // name_length valid
        && buf[35] == 39 // entry_length
        && buf[36] == 13 // entries_per_block
}

fn list_prodos_directory<R: Read + Seek>(
    reader: &mut R,
    partition_offset: u64,
    entry: &FileEntry,
) -> Result<Vec<FileEntry>, FilesystemError> {
    let mut result = Vec::new();
    let mut block_num = entry.location as u16;

    // A directory block linking back into its own chain would loop forever.
    let mut chain_seen: HashSet<u16> = HashSet::new();
    while block_num != 0 {
        if !chain_seen.insert(block_num) {
            return Err(FilesystemError::Parse(format!(
                "ProDOS: directory chain loops at block {block_num}"
            )));
        }
        let block_offset = partition_offset + block_num as u64 * BLOCK_SIZE;
        reader
            .seek(SeekFrom::Start(block_offset))
            .map_err(FilesystemError::Io)?;
        let mut block = [0u8; 512];
        reader.read_exact(&mut block).map_err(FilesystemError::Io)?;

        // next_block pointer at bytes 2–3 (LE u16)
        let next_block = u16::from_le_bytes([block[2], block[3]]);

        // 13 entries × 39 bytes starting at offset 4
        for i in 0..13usize {
            let eo = 4 + i * 39;
            if eo + 39 > 512 {
                break;
            }
            let e = &block[eo..eo + 39];
            let type_nibble = e[0] >> 4;
            let name_len = (e[0] & 0xF) as usize;

            // Skip deleted (0), volume directory header (0xF), subdir header (0xE).
            if type_nibble == 0 || type_nibble == 0xF || type_nibble == 0xE {
                continue;
            }
            if name_len == 0 || name_len > 15 {
                continue;
            }

            let name: String = e[1..1 + name_len].iter().map(|&b| b as char).collect();
            let path = if entry.path == "/" {
                format!("/{name}")
            } else {
                format!("{}/{name}", entry.path)
            };

            let key_pointer = u16::from_le_bytes([e[17], e[18]]);
            let eof = (e[21] as u32) | ((e[22] as u32) << 8) | ((e[23] as u32) << 16);
            let file_type = e[16];
            let aux_type = u16::from_le_bytes([e[31], e[32]]);
            let creation_date = u16::from_le_bytes([e[24], e[25]]);
            let creation_time = u16::from_le_bytes([e[26], e[27]]);
            let modified_date = u16::from_le_bytes([e[33], e[34]]);
            let modified_time = u16::from_le_bytes([e[35], e[36]]);

            let modified = parse_prodos_datetime(modified_date, modified_time)
                .or_else(|| parse_prodos_datetime(creation_date, creation_time));
            let modified_unix =
                disk_core::times::prodos_local_to_unix(modified_date, modified_time).or_else(
                    || disk_core::times::prodos_local_to_unix(creation_date, creation_time),
                );

            if type_nibble == 0xD {
                // Subdirectory entry: key_pointer is the subdirectory key block.
                let mut fe = FileEntry::new_directory(name, path, key_pointer as u64);
                fe.modified = modified;
                fe.modified_unix = modified_unix;
                result.push(fe);
            } else {
                // A forked file's directory EOF is its 512-byte key block; report the data fork.
                let eof = if type_nibble == 5 {
                    let mut ek = [0u8; 8];
                    reader
                        .seek(SeekFrom::Start(
                            partition_offset + key_pointer as u64 * BLOCK_SIZE,
                        ))
                        .map_err(FilesystemError::Io)?;
                    reader.read_exact(&mut ek).map_err(FilesystemError::Io)?;
                    u32::from_le_bytes([ek[5], ek[6], ek[7], 0])
                } else {
                    eof
                };
                // Regular file: seedling (1), sapling (2), tree (3), or forked (5).
                let mut fe = FileEntry::new_file(name, path, eof as u64, key_pointer as u64);
                fe.modified = modified;
                fe.modified_unix = modified_unix;
                fe.prodos_file_type = Some(file_type);
                fe.aux_type = Some(aux_type);
                // Store storage type in `mode` so read_file can dispatch correctly.
                fe.mode = Some(type_nibble as u32);
                result.push(fe);
            }
        }

        block_num = next_block;
    }

    Ok(result)
}

/// Read the 256 block pointers from an index block.
///
/// Index block layout: low bytes at offsets 0–255, high bytes at offsets 256–511.
/// block_number[i] = buf[256 + i] as u16 * 256 + buf[i] as u16.
/// Block number 0 denotes a sparse (all-zeros) block.
fn read_index_block<R: Read + Seek>(
    reader: &mut R,
    partition_offset: u64,
    block_num: u16,
) -> Result<[u16; 256], FilesystemError> {
    if block_num == 0 {
        return Ok([0u16; 256]);
    }
    let offset = partition_offset + block_num as u64 * BLOCK_SIZE;
    reader
        .seek(SeekFrom::Start(offset))
        .map_err(FilesystemError::Io)?;
    let mut buf = [0u8; 512];
    reader.read_exact(&mut buf).map_err(FilesystemError::Io)?;

    let mut ptrs = [0u16; 256];
    for i in 0..256 {
        ptrs[i] = buf[i] as u16 | ((buf[256 + i] as u16) << 8);
    }
    Ok(ptrs)
}

/// Read a seedling file (single data block, key_ptr → data).
fn write_seedling_to<R: Read + Seek>(
    reader: &mut R,
    partition_offset: u64,
    key_ptr: u16,
    eof: usize,
    writer: &mut dyn std::io::Write,
) -> Result<u64, FilesystemError> {
    let to_emit = eof.min(512);
    if key_ptr == 0 {
        writer.write_all(&vec![0u8; to_emit])?;
        return Ok(to_emit as u64);
    }
    let offset = partition_offset + key_ptr as u64 * BLOCK_SIZE;
    reader
        .seek(SeekFrom::Start(offset))
        .map_err(FilesystemError::Io)?;
    let mut buf = [0u8; 512];
    reader.read_exact(&mut buf).map_err(FilesystemError::Io)?;
    writer.write_all(&buf[..to_emit])?;
    Ok(to_emit as u64)
}

fn write_sapling_to<R: Read + Seek>(
    reader: &mut R,
    partition_offset: u64,
    key_ptr: u16,
    eof: usize,
    writer: &mut dyn std::io::Write,
) -> Result<u64, FilesystemError> {
    let index = read_index_block(reader, partition_offset, key_ptr)?;
    let mut written: u64 = 0;
    let zeros = [0u8; 512];
    for &data_block in index.iter() {
        if written as usize >= eof {
            break;
        }
        let remaining = eof - written as usize;
        let to_take = remaining.min(512);
        if data_block == 0 {
            writer.write_all(&zeros[..to_take])?;
        } else {
            let offset = partition_offset + data_block as u64 * BLOCK_SIZE;
            reader
                .seek(SeekFrom::Start(offset))
                .map_err(FilesystemError::Io)?;
            let mut buf = [0u8; 512];
            reader.read_exact(&mut buf).map_err(FilesystemError::Io)?;
            writer.write_all(&buf[..to_take])?;
        }
        written += to_take as u64;
    }
    Ok(written)
}

fn write_tree_to<R: Read + Seek>(
    reader: &mut R,
    partition_offset: u64,
    key_ptr: u16,
    eof: usize,
    writer: &mut dyn std::io::Write,
) -> Result<u64, FilesystemError> {
    let master = read_index_block(reader, partition_offset, key_ptr)?;
    let mut written: u64 = 0;
    let zeros = [0u8; 512];
    for &index_block_num in master[..128].iter() {
        if written as usize >= eof {
            break;
        }
        let index = if index_block_num == 0 {
            [0u16; 256]
        } else {
            read_index_block(reader, partition_offset, index_block_num)?
        };
        for &data_block in index.iter() {
            if written as usize >= eof {
                break;
            }
            let remaining = eof - written as usize;
            let to_take = remaining.min(512);
            if data_block == 0 {
                writer.write_all(&zeros[..to_take])?;
            } else {
                let offset = partition_offset + data_block as u64 * BLOCK_SIZE;
                reader
                    .seek(SeekFrom::Start(offset))
                    .map_err(FilesystemError::Io)?;
                let mut buf = [0u8; 512];
                reader.read_exact(&mut buf).map_err(FilesystemError::Io)?;
                writer.write_all(&buf[..to_take])?;
            }
            written += to_take as u64;
        }
    }
    Ok(written)
}

/// Read a seedling file into memory; `write_seedling_to` does the work.
fn read_seedling<R: Read + Seek>(
    reader: &mut R,
    partition_offset: u64,
    key_ptr: u16,
    eof: usize,
) -> Result<Vec<u8>, FilesystemError> {
    let mut data = Vec::with_capacity(eof.min(16 << 20));
    write_seedling_to(reader, partition_offset, key_ptr, eof, &mut data)?;
    Ok(data)
}

/// Read a sapling file into memory; `write_sapling_to` does the work.
fn read_sapling<R: Read + Seek>(
    reader: &mut R,
    partition_offset: u64,
    key_ptr: u16,
    eof: usize,
) -> Result<Vec<u8>, FilesystemError> {
    let mut data = Vec::with_capacity(eof.min(16 << 20));
    write_sapling_to(reader, partition_offset, key_ptr, eof, &mut data)?;
    Ok(data)
}

/// Read a tree file into memory; `write_tree_to` does the work.
fn read_tree<R: Read + Seek>(
    reader: &mut R,
    partition_offset: u64,
    key_ptr: u16,
    eof: usize,
) -> Result<Vec<u8>, FilesystemError> {
    let mut data = Vec::with_capacity(eof.min(16 << 20));
    write_tree_to(reader, partition_offset, key_ptr, eof, &mut data)?;
    Ok(data)
}

/// Parse a ProDOS date+time pair into a human-readable string.
///
/// Date format (u16 LE): bits[15:9]=year (7-bit, +1900; <70 → 2000+),
///   bits[8:5]=month (4-bit, 1–12), bits[4:0]=day (5-bit, 1–31).
/// Time format (u16 LE): high byte = hour, low byte = minute.
fn parse_prodos_datetime(date: u16, time: u16) -> Option<String> {
    if date == 0 {
        return None;
    }

    let year_raw = (date >> 9) & 0x7F;
    let month = (date >> 5) & 0xF;
    let day = date & 0x1F;
    let hour = (time >> 8) as u8;
    let minute = (time & 0xFF) as u8;

    if month == 0 || month > 12 || day == 0 || day > 31 {
        return None;
    }

    let year = if year_raw < 70 {
        2000 + year_raw
    } else {
        1900 + year_raw
    };

    Some(format!(
        "{year:04}-{month:02}-{day:02} {hour:02}:{minute:02}"
    ))
}

// ─────────────────────────────── tests ───────────────────────────────────────

#[cfg(test)]
mod tests {

    /// The in-memory formatter the streaming one replaced, kept to prove the bytes match.
    fn old_create_blank_prodos(size_bytes: u64, name: &str) -> anyhow::Result<Vec<u8>> {
        let vname =
            validate_prodos_name(name, "volume name").map_err(|e| anyhow::anyhow!("{e}"))?;

        // total_blocks is a u16 field: ProDOS tops out at 65535 blocks (~32 MiB).
        // Floor at 16 blocks (8 KiB) so boot + directory + bitmap always fit with
        // free space to spare.
        let raw_blocks = size_bytes / BLOCK_SIZE;
        if raw_blocks < 16 {
            anyhow::bail!("ProDOS volume too small: {size_bytes} bytes is under the 8 KiB minimum");
        }
        let total_blocks = raw_blocks.min(65535) as u16;
        let bitmap_blocks = (total_blocks as u32).div_ceil(4096) as u16;
        // Reserved: boot(0,1) + volume directory(2..=5) + bitmap(6..6+bitmap_blocks).
        let bitmap_pointer = 6u16;
        let reserved_end = bitmap_pointer + bitmap_blocks; // first free data block

        let mut img = vec![0u8; total_blocks as usize * BLOCK_SIZE as usize];

        // --- Volume directory: 4 blocks, chained 2→3→4→5. ---
        let put_u16 = |img: &mut [u8], off: usize, v: u16| {
            img[off..off + 2].copy_from_slice(&v.to_le_bytes());
        };
        for (blk, prev, next) in [(2u16, 0u16, 3u16), (3, 2, 4), (4, 3, 5), (5, 4, 0)] {
            let base = blk as usize * BLOCK_SIZE as usize;
            put_u16(&mut img, base, prev);
            put_u16(&mut img, base + 2, next);
        }

        // Volume directory header entry (39 bytes) at block 2, offset 4.
        let (date, time) = make_prodos_datetime_now();
        let entry_base = 2 * BLOCK_SIZE as usize + 4;
        let name_bytes = vname.as_bytes();
        let name_len = name_bytes.len() as u8; // validated to 1..=15
        img[entry_base] = (0xF << 4) | name_len; // storage_type=0xF + name_length
        img[entry_base + 1..entry_base + 1 + name_len as usize].copy_from_slice(name_bytes);
        put_u16(&mut img, entry_base + 24, date); // creation date  (entry offset 24)
        put_u16(&mut img, entry_base + 26, time); // creation time  (entry offset 26)
        img[entry_base + 30] = 0xC3; // access (destroy/rename/backup/write/read)
        img[entry_base + 31] = 39; // entry_length
        img[entry_base + 32] = 13; // entries_per_block
                                   // file_count (entry offset 33-34) stays 0
        put_u16(&mut img, entry_base + 35, bitmap_pointer); // bit_map_pointer
        put_u16(&mut img, entry_base + 37, total_blocks); // total_blocks

        // --- Volume bitmap at block 6: every block free (bit=1), then reserve the
        // boot/directory/bitmap blocks by clearing their bits. ---
        let bitmap_base = bitmap_pointer as usize * BLOCK_SIZE as usize;
        for block in 0..total_blocks as usize {
            img[bitmap_base + block / 8] |= 1 << (7 - (block % 8)); // free
        }
        for block in 0..reserved_end as usize {
            img[bitmap_base + block / 8] &= !(1 << (7 - (block % 8))); // used
        }

        Ok(img)
    }

    #[test]
    fn streaming_format_matches_the_old_in_memory_one() {
        for kib in [8u64, 140, 800, 5_120, 32_000, 40_000] {
            // The directory stamps the clock, so a pair built across a minute is redone.
            let (old, new) = loop {
                let t = make_prodos_datetime_now();
                let old = old_create_blank_prodos(kib * 1024, "VOL").unwrap();
                let new = create_blank_prodos(kib * 1024, "VOL").unwrap();
                if make_prodos_datetime_now() == t {
                    break (old, new);
                }
            };
            assert!(old == new, "{kib} KiB differs");
        }
    }
    use super::*;
    use std::io::Cursor;

    // Build a minimal 512-byte volume directory key block for testing.
    // Volume name "BLANK", total_blocks=280, bitmap at block 6.
    fn make_volume_key_block() -> [u8; 512] {
        let mut block = [0u8; 512];
        // prev_block = 0 (bytes 0-1), next_block = 0 (bytes 2-3)
        // storage_type=0xF, name_length=5
        block[4] = 0xF5;
        block[5] = b'B';
        block[6] = b'L';
        block[7] = b'A';
        block[8] = b'N';
        block[9] = b'K';
        // Volume header entry fields live at block offset 4 + N (entry starts
        // after the 4-byte prev/next block pointers).
        block[35] = 39; // entry_length (entry offset 31)
        block[36] = 13; // entries_per_block (entry offset 32)
        block[39] = 6;
        block[40] = 0; // bitmap_pointer (entry offset 35) = 6
        let tb: u16 = 280;
        block[41] = tb as u8;
        block[42] = (tb >> 8) as u8; // total_blocks (entry offset 37) = 280
        block
    }

    // Build a 280-block disk image with the given key block at block 2
    // and a bitmap at block 6 that marks blocks 0–6 as used.
    fn make_disk_image(volume_key: [u8; 512]) -> Vec<u8> {
        let total = 280usize * 512;
        let mut disk = vec![0u8; total];
        disk[1024..1024 + 512].copy_from_slice(&volume_key);

        // Bitmap at block 6 (offset 3072):
        //   blocks 0-6 used (bit=0), block 7 free (bit=1), rest free (0xFF)
        // Byte 0 = 0b0000_0001: MSB=block0(used)…bit0=block7(free)
        disk[3072] = 0x01;
        for i in 1..512 {
            disk[3072 + i] = 0xFF;
        }
        disk
    }

    #[test]
    fn test_parse_volume_header() {
        let vk = make_volume_key_block();
        let disk = make_disk_image(vk);
        let mut cursor = Cursor::new(disk);
        let header = read_volume_header(&mut cursor, 0).unwrap();
        assert_eq!(header.name, "BLANK");
        assert_eq!(header.total_blocks, 280);
        assert_eq!(header.bitmap_pointer, 6);
        // 7 used blocks → free = 280 − 7 = 273
        assert_eq!(header.free_blocks, 273);
    }

    #[test]
    fn test_validate_volume_key_block() {
        let vk = make_volume_key_block();
        assert!(validate_volume_key_block(&vk));

        let mut bad = vk;
        bad[35] = 40; // wrong entry_length
        assert!(!validate_volume_key_block(&bad));

        let mut bad2 = vk;
        bad2[4] = 0xA5; // storage_type nibble != 0xF
        assert!(!validate_volume_key_block(&bad2));
    }

    #[test]
    fn test_is_block_used() {
        // byte 0 = 0x01 = 0b0000_0001
        // blocks 0–6: used (bit=0), block 7: free (bit=1)
        let bitmap = [0x01u8, 0xFF, 0xFF];
        assert!(is_block_used(&bitmap, 0));
        assert!(is_block_used(&bitmap, 1));
        assert!(is_block_used(&bitmap, 6));
        assert!(!is_block_used(&bitmap, 7));
        assert!(!is_block_used(&bitmap, 8));
    }

    #[test]
    fn test_parse_prodos_datetime() {
        // Year 91 (1991), month 10 (Oct), day 15.
        // Standard ProDOS format: bits[15:9]=year, bits[8:5]=month, bits[4:0]=day.
        let year: u16 = 91;
        let month: u16 = 10;
        let day: u16 = 15;
        let date = (year << 9) | (month << 5) | day;
        // Time: hour=14, minute=30
        let time: u16 = (14 << 8) | 30;
        let result = parse_prodos_datetime(date, time);
        assert_eq!(result, Some("1991-10-15 14:30".to_string()));

        // Y2K: year 3 → 2003
        let date2 = (3u16 << 9) | (month << 5) | day;
        let result2 = parse_prodos_datetime(date2, time);
        assert_eq!(result2, Some("2003-10-15 14:30".to_string()));

        // date == 0 → None
        assert_eq!(parse_prodos_datetime(0, 0), None);

        // month 0 → None
        #[allow(clippy::erasing_op, clippy::identity_op)]
        let bad_date = (year << 9) | (0u16 << 5) | day;
        assert_eq!(parse_prodos_datetime(bad_date, time), None);
    }

    #[test]
    fn test_read_seedling_file() {
        let content = b"Hello, ProDOS!";
        let mut disk = vec![0u8; 512 * 10];
        // File data at block 5 (offset 2560)
        disk[5 * 512..5 * 512 + content.len()].copy_from_slice(content);
        let mut cursor = Cursor::new(disk);
        let data = read_seedling(&mut cursor, 0, 5, content.len()).unwrap();
        assert_eq!(&data, content);
    }

    #[test]
    fn test_read_sapling_file() {
        // Build a sapling: index block at block 3, data at blocks 4 and 5.
        // ProDOS sapling: block 4 holds bytes 0–511, block 5 holds bytes 512–1023.
        let mut disk = vec![0u8; 512 * 10];
        // Index block at block 3: entry[0] = block 4, entry[1] = block 5
        disk[3 * 512] = 4; // lo byte of pointer[0]
        disk[3 * 512 + 256] = 0; // hi byte of pointer[0]
        disk[3 * 512 + 1] = 5; // lo byte of pointer[1]
        disk[3 * 512 + 257] = 0; // hi byte of pointer[1]
                                 // Block 4: fill with 'A' (bytes 0–511 of file)
        for i in 0..512 {
            disk[4 * 512 + i] = b'A';
        }
        // Block 5: first 4 bytes = "EFGH" (bytes 512–515 of file)
        disk[5 * 512..5 * 512 + 4].copy_from_slice(b"EFGH");

        let mut cursor = Cursor::new(disk);
        // eof = 516: 512 bytes from block 4, 4 bytes from block 5
        let data = read_sapling(&mut cursor, 0, 3, 516).unwrap();
        assert_eq!(data.len(), 516);
        assert!(
            data[..512].iter().all(|&b| b == b'A'),
            "block 4 content mismatch"
        );
        assert_eq!(&data[512..516], b"EFGH");
    }

    #[test]
    fn test_compact_reader_size() {
        let vk = make_volume_key_block();
        let disk = make_disk_image(vk);
        let cursor = Cursor::new(disk);

        let (mut reader, info) = CompactProDosReader::new(cursor, 0).unwrap();
        assert_eq!(info.original_size, 280 * 512);
        assert_eq!(info.compacted_size, 280 * 512);
        assert_eq!(info.clusters_used, 7);
        assert_eq!(info.data_size, 7 * 512);

        // Read all output
        let mut output = Vec::new();
        std::io::Read::read_to_end(&mut reader, &mut output).unwrap();
        assert_eq!(output.len(), 280 * 512);
    }

    #[test]
    fn test_resize_grow() {
        let vk = make_volume_key_block();
        let mut disk = make_disk_image(vk);
        // Extend disk to hold more blocks.
        disk.resize(400 * 512, 0);

        let mut cursor = Cursor::new(disk);
        resize_prodos_in_place(&mut cursor, 0, 400 * 512, &mut |_| {}).unwrap();

        // Verify total_blocks was updated.
        cursor.seek(SeekFrom::Start(1024)).unwrap();
        let mut sector = [0u8; 512];
        cursor.read_exact(&mut sector).unwrap();
        let new_total = u16::from_le_bytes([sector[41], sector[42]]);
        assert_eq!(new_total, 400);
    }

    fn grow_fixture(files: usize) -> (Vec<u8>, Vec<Vec<u8>>) {
        let mut disk = create_blank_prodos(4000 * 512, "GROW").unwrap();
        let mut contents = Vec::new();
        {
            let mut fs = ProDosFilesystem::open(Cursor::new(&mut disk), 0).unwrap();
            let root = fs.root().unwrap();
            for i in 0..files {
                let data: Vec<u8> = (0..40_000u32).map(|b| (b * 7 + i as u32) as u8).collect();
                let name = format!("F{i}");
                fs.create_file(
                    &root,
                    &name,
                    &mut &data[..],
                    data.len() as u64,
                    &CreateFileOptions::default(),
                )
                .unwrap();
                contents.push(data);
            }
            fs.sync_metadata().unwrap();
        }
        (disk, contents)
    }

    fn check_grown(disk: Vec<u8>, total: u16, contents: &[Vec<u8>]) -> u16 {
        let mut fs = ProDosFilesystem::open(Cursor::new(disk), 0).unwrap();
        let r = fs.fsck().unwrap().unwrap();
        assert!(r.errors.is_empty(), "{:?}", r.errors);
        let root = fs.root().unwrap();
        let entries = fs.list_directory(&root).unwrap();
        for (i, want) in contents.iter().enumerate() {
            let e = entries.iter().find(|e| e.name == format!("F{i}")).unwrap();
            assert_eq!(&fs.read_file(e, usize::MAX).unwrap(), want);
        }
        let key = &fs.reader.get_ref()[1024..1536];
        assert_eq!(u16::from_le_bytes([key[41], key[42]]), total);
        u16::from_le_bytes([key[39], key[40]])
    }

    #[test]
    fn a_grow_needing_more_bitmap_blocks_extends_it_into_free_blocks() {
        let (mut disk, _) = grow_fixture(0);
        disk.resize(20000 * 512, 0);
        let mut c = Cursor::new(disk);
        resize_prodos_in_place(&mut c, 0, 20000 * 512, &mut |_| {}).unwrap();
        assert_eq!(check_grown(c.into_inner(), 20000, &[]), 6);
    }

    #[test]
    fn a_grow_moves_the_bitmap_when_files_follow_it() {
        let (mut disk, contents) = grow_fixture(3);
        disk.resize(65536 * 512, 0);
        let mut c = Cursor::new(disk);
        resize_prodos_in_place(&mut c, 0, 65536 * 512, &mut |_| {}).unwrap();
        assert_ne!(check_grown(c.into_inner(), 65535, &contents), 6);
    }

    #[test]
    fn a_shrink_into_data_is_refused_and_writes_nothing() {
        let (disk, _) = grow_fixture(3);
        let mut c = Cursor::new(disk.clone());
        assert!(resize_prodos_in_place(&mut c, 0, 100 * 512, &mut |_| {}).is_err());
        assert!(c.into_inner() == disk);
    }

    #[test]
    fn a_shrink_frees_the_bitmap_blocks_it_no_longer_needs() {
        let (mut disk, contents) = grow_fixture(1);
        disk.resize(20000 * 512, 0);
        let mut c = Cursor::new(disk);
        resize_prodos_in_place(&mut c, 0, 20000 * 512, &mut |_| {}).unwrap();
        resize_prodos_in_place(&mut c, 0, 3000 * 512, &mut |_| {}).unwrap();
        let mut disk = c.into_inner();
        disk.truncate(3000 * 512);
        check_grown(disk, 3000, &contents);
    }

    #[test]
    fn test_resize_no_op() {
        let vk = make_volume_key_block();
        let disk = make_disk_image(vk);
        let mut cursor = Cursor::new(disk);
        // Request same size — should be a no-op.
        resize_prodos_in_place(&mut cursor, 0, 280 * 512, &mut |_| {}).unwrap();
        cursor.seek(SeekFrom::Start(1024)).unwrap();
        let mut sector = [0u8; 512];
        cursor.read_exact(&mut sector).unwrap();
        let total = u16::from_le_bytes([sector[41], sector[42]]);
        assert_eq!(total, 280); // unchanged
    }

    #[test]
    fn test_validate_integrity() {
        let vk = make_volume_key_block();
        let disk = make_disk_image(vk);
        let mut cursor = Cursor::new(disk);
        let warnings = validate_prodos_integrity(&mut cursor, 0, &mut |_| {}).unwrap();
        assert!(warnings.is_empty());
    }

    #[test]
    fn test_list_root_directory() {
        let vk = make_volume_key_block();
        let mut disk = make_disk_image(vk);

        // Write two file entries into the volume key block at offsets 43 and 82.
        // Entry 1: seedling (storage_type=1), name="HELLO", type=TXT ($04), eof=14
        {
            let eo = 1024 + 43; // block 2 + skip header entry (slot 0 = 39 bytes)
            disk[eo] = (1 << 4) | 5; // type=1 (seedling), name_len=5
            disk[eo + 1..eo + 6].copy_from_slice(b"HELLO");
            disk[eo + 16] = 0x04; // file_type = TXT
            disk[eo + 17] = 10; // key_pointer = block 10
            disk[eo + 18] = 0;
            disk[eo + 21] = 14; // eof lo byte
            disk[eo + 22] = 0;
            disk[eo + 23] = 0;
        }
        // Entry 2: subdirectory (storage_type=0xD), name="SUBDIR"
        {
            let eo = 1024 + 82; // slot 2
            disk[eo] = (0xD << 4) | 6; // type=0xD (subdir), name_len=6
            disk[eo + 1..eo + 7].copy_from_slice(b"SUBDIR");
            disk[eo + 17] = 20; // key_pointer = block 20
            disk[eo + 18] = 0;
        }

        let cursor = Cursor::new(disk);
        let mut fs = ProDosFilesystem::open(cursor, 0).unwrap();
        let root = fs.root().unwrap();
        let entries = fs.list_directory(&root).unwrap();

        assert_eq!(entries.len(), 2);

        let file_entry = entries.iter().find(|e| e.name == "HELLO").unwrap();
        assert!(file_entry.is_file());
        assert_eq!(file_entry.size, 14);
        assert_eq!(file_entry.location, 10);
        assert_eq!(file_entry.mode, Some(1)); // seedling

        let dir_entry = entries.iter().find(|e| e.name == "SUBDIR").unwrap();
        assert!(dir_entry.is_directory());
        assert_eq!(dir_entry.location, 20);
    }

    // ── Editing tests ────────────────────────────────────────────────────

    fn make_editable_fs() -> ProDosFilesystem<Cursor<Vec<u8>>> {
        let vk = make_volume_key_block();
        let disk = make_disk_image(vk);
        let cursor = Cursor::new(disk);
        ProDosFilesystem::open(cursor, 0).unwrap()
    }

    #[test]
    fn test_allocate_and_free_block() {
        let mut fs = make_editable_fs();
        let initial_free = fs.header.free_blocks;

        // First free block should be 7 (blocks 0-6 are used).
        let block = fs.allocate_block().unwrap();
        assert_eq!(block, 7);
        assert_eq!(fs.header.free_blocks, initial_free - 1);

        // Free it back.
        fs.free_block(block).unwrap();
        assert_eq!(fs.header.free_blocks, initial_free);
    }

    #[test]
    fn a_full_volume_directory_gives_back_the_file_blocks() {
        let mut fs = make_editable_fs();
        let root = fs.root().unwrap();
        let opts = CreateFileOptions::default();
        let data = [7u8; 600];
        let mut n = 0;
        let err = loop {
            let before = fs.header.free_blocks;
            match fs.create_file(&root, &format!("F{n}"), &mut &data[..], 600, &opts) {
                Ok(_) => n += 1,
                Err(e) => {
                    assert_eq!(
                        fs.header.free_blocks, before,
                        "blocks leaked after {n} files"
                    );
                    break e;
                }
            }
            assert!(n < 1000, "the volume directory never filled");
        };
        assert!(matches!(err, FilesystemError::DiskFull(_)), "{err}");
    }

    #[test]
    fn test_create_seedling_file() {
        let mut fs = make_editable_fs();
        let root = fs.root().unwrap();
        let data = b"Hello, ProDOS!";
        let opts = CreateFileOptions {
            type_code: Some("$04".into()),
            ..Default::default()
        };

        let entry = fs
            .create_file(&root, "HELLO", &mut &data[..], data.len() as u64, &opts)
            .unwrap();

        assert_eq!(entry.name, "HELLO");
        assert_eq!(entry.size, 14);
        assert_eq!(entry.prodos_file_type, Some(0x04));

        // Verify we can read it back.
        let read_back = fs.read_file(&entry, usize::MAX).unwrap();
        assert_eq!(&read_back, data);

        // Verify it shows up in directory listing.
        let root = fs.root().unwrap();
        let entries = fs.list_directory(&root).unwrap();
        assert_eq!(entries.len(), 1);
        assert_eq!(entries[0].name, "HELLO");
    }

    #[test]
    fn test_create_sapling_file() {
        let mut fs = make_editable_fs();
        let root = fs.root().unwrap();

        // Create a 1024-byte file (needs sapling: 1 index block + 2 data blocks).
        let data = vec![0xABu8; 1024];
        let opts = CreateFileOptions::default();

        let entry = fs
            .create_file(&root, "BIGFILE", &mut &data[..], data.len() as u64, &opts)
            .unwrap();

        assert_eq!(entry.size, 1024);
        assert_eq!(entry.mode, Some(2)); // sapling

        // Read back and verify.
        let read_back = fs.read_file(&entry, usize::MAX).unwrap();
        assert_eq!(read_back.len(), 1024);
        assert!(read_back.iter().all(|&b| b == 0xAB));
    }

    #[test]
    fn test_create_directory() {
        let mut fs = make_editable_fs();
        let root = fs.root().unwrap();
        let opts = CreateDirectoryOptions::default();

        let dir = fs.create_directory(&root, "MYDIR", &opts).unwrap();
        assert_eq!(dir.name, "MYDIR");
        assert!(dir.is_directory());

        // Should show up in root listing.
        let root = fs.root().unwrap();
        let entries = fs.list_directory(&root).unwrap();
        assert_eq!(entries.len(), 1);
        assert_eq!(entries[0].name, "MYDIR");
        assert!(entries[0].is_directory());

        // New directory should be empty.
        let children = fs.list_directory(&entries[0]).unwrap();
        assert!(children.is_empty());
    }

    #[test]
    fn test_delete_file() {
        let mut fs = make_editable_fs();
        let root = fs.root().unwrap();
        let free_before = fs.free_space().unwrap();

        let data = b"delete me";
        let opts = CreateFileOptions::default();
        let entry = fs
            .create_file(&root, "DELME", &mut &data[..], data.len() as u64, &opts)
            .unwrap();

        let free_after_create = fs.free_space().unwrap();
        assert!(free_after_create < free_before);

        let root = fs.root().unwrap();
        fs.delete_entry(&root, &entry).unwrap();

        // Free space should be restored.
        let free_after_delete = fs.free_space().unwrap();
        assert_eq!(free_after_delete, free_before);

        // Directory should be empty.
        let root = fs.root().unwrap();
        let entries = fs.list_directory(&root).unwrap();
        assert!(entries.is_empty());
    }

    #[test]
    fn test_rename_file_preserves_identity() {
        let mut fs = make_editable_fs();
        let root = fs.root().unwrap();
        let data = b"rename me please";
        let opts = CreateFileOptions {
            type_code: Some("$04".into()),
            ..Default::default()
        };
        let entry = fs
            .create_file(&root, "OLDNAME", &mut &data[..], data.len() as u64, &opts)
            .unwrap();
        let key_ptr = entry.location;
        let size = entry.size;

        let root = fs.root().unwrap();
        fs.rename(&root, &entry, "NEWNAME").unwrap();

        // New name listed, old gone.
        let root = fs.root().unwrap();
        let entries = fs.list_directory(&root).unwrap();
        assert_eq!(entries.len(), 1);
        assert_eq!(entries[0].name, "NEWNAME");
        // Identity preserved: same key block + size.
        assert_eq!(entries[0].location, key_ptr);
        assert_eq!(entries[0].size, size);

        // Content preserved.
        let read_back = fs.read_file(&entries[0], usize::MAX).unwrap();
        assert_eq!(&read_back, data);

        // Renaming to the existing name is a no-op (case-only self-rename ok).
        let cur = entries[0].clone();
        fs.rename(&root, &cur, "newname").unwrap();
        let root = fs.root().unwrap();
        let entries = fs.list_directory(&root).unwrap();
        assert_eq!(entries.len(), 1);
    }

    #[test]
    fn test_delete_empty_directory() {
        let mut fs = make_editable_fs();
        let root = fs.root().unwrap();
        let opts = CreateDirectoryOptions::default();
        let dir = fs.create_directory(&root, "EMPTYDIR", &opts).unwrap();

        let root = fs.root().unwrap();
        fs.delete_entry(&root, &dir).unwrap();

        let root = fs.root().unwrap();
        let entries = fs.list_directory(&root).unwrap();
        assert!(entries.is_empty());
    }

    #[test]
    fn test_delete_nonempty_directory_fails() {
        let mut fs = make_editable_fs();
        let root = fs.root().unwrap();

        let dir = fs
            .create_directory(&root, "FULL", &CreateDirectoryOptions::default())
            .unwrap();

        // Add a file inside the directory.
        let data = b"inside";
        fs.create_file(
            &dir,
            "INNER",
            &mut &data[..],
            data.len() as u64,
            &CreateFileOptions::default(),
        )
        .unwrap();

        // Deleting non-empty dir should fail.
        let root = fs.root().unwrap();
        let result = fs.delete_entry(&root, &dir);
        assert!(result.is_err());
        let err = result.unwrap_err().to_string();
        assert!(err.contains("non-empty"), "got: {err}");
    }

    #[test]
    fn test_delete_recursive() {
        let mut fs = make_editable_fs();
        let root = fs.root().unwrap();

        let dir = fs
            .create_directory(&root, "RDIR", &CreateDirectoryOptions::default())
            .unwrap();

        let data = b"recursive";
        fs.create_file(
            &dir,
            "FILE1",
            &mut &data[..],
            data.len() as u64,
            &CreateFileOptions::default(),
        )
        .unwrap();
        fs.create_file(
            &dir,
            "FILE2",
            &mut &data[..],
            data.len() as u64,
            &CreateFileOptions::default(),
        )
        .unwrap();

        let root = fs.root().unwrap();
        fs.delete_recursive(&root, &dir).unwrap();

        let root = fs.root().unwrap();
        let entries = fs.list_directory(&root).unwrap();
        assert!(entries.is_empty());
    }

    #[test]
    fn test_create_file_duplicate_name() {
        let mut fs = make_editable_fs();
        let root = fs.root().unwrap();
        let data = b"first";
        let opts = CreateFileOptions::default();

        fs.create_file(&root, "DUP", &mut &data[..], data.len() as u64, &opts)
            .unwrap();

        let root = fs.root().unwrap();
        let result = fs.create_file(&root, "DUP", &mut &data[..], data.len() as u64, &opts);
        assert!(result.is_err());
        match result.unwrap_err() {
            FilesystemError::AlreadyExists(_) => {}
            other => panic!("expected AlreadyExists, got: {other}"),
        }
    }

    #[test]
    fn test_free_space() {
        let mut fs = make_editable_fs();
        let initial = fs.free_space().unwrap();
        assert_eq!(initial, 273 * 512); // 280 - 7 used blocks

        let root = fs.root().unwrap();
        let data = b"test";
        fs.create_file(
            &root,
            "F",
            &mut &data[..],
            data.len() as u64,
            &CreateFileOptions::default(),
        )
        .unwrap();

        let after = fs.free_space().unwrap();
        assert!(after < initial);
        // Seedling uses 1 block.
        assert_eq!(after, initial - 512);
    }

    #[test]
    fn test_name_validation() {
        assert!(validate_prodos_name("HELLO", "filename").is_ok());
        assert!(validate_prodos_name("A.FILE", "filename").is_ok());
        assert!(validate_prodos_name("hello", "filename").is_ok()); // lowercased → OK
        assert_eq!(validate_prodos_name("hello", "filename").unwrap(), "HELLO");

        // Invalid: empty
        assert!(validate_prodos_name("", "filename").is_err());
        // Invalid: too long (16 chars)
        assert!(validate_prodos_name("ABCDEFGHIJKLMNOP", "filename").is_err());
        // Invalid: starts with digit
        assert!(validate_prodos_name("1FILE", "filename").is_err());
        // Invalid: contains space
        assert!(validate_prodos_name("MY FILE", "filename").is_err());
        // Invalid: special chars
        assert!(validate_prodos_name("FILE/NAME", "filename").is_err());
    }

    /// Read the access byte for `path` directly from its on-disk directory
    /// entry, bypassing the FS cache so we can verify the write actually
    /// landed.
    fn read_access_byte(fs: &mut ProDosFilesystem<Cursor<Vec<u8>>>, path: &str) -> u8 {
        let (block_num, slot) = fs.locate_dir_entry_by_path(path).unwrap();
        let block = fs.read_block(block_num).unwrap();
        block[4 + slot * 39 + 30]
    }

    #[test]
    fn test_set_prodos_access_locks_file() {
        let mut fs = make_editable_fs();
        let root = fs.root().unwrap();
        let entry = fs
            .create_file(
                &root,
                "DOC",
                &mut &b"hi"[..],
                2,
                &CreateFileOptions::default(),
            )
            .unwrap();

        // Fresh-from-create access byte is the unlocked-canonical $C3.
        assert_eq!(read_access_byte(&mut fs, &entry.path), 0xC3);

        fs.set_prodos_access(&entry, 0x21).unwrap();
        fs.sync_metadata().unwrap();
        assert_eq!(read_access_byte(&mut fs, &entry.path), 0x21);

        // Re-toggle back to unlocked.
        fs.set_prodos_access(&entry, 0xC3).unwrap();
        fs.sync_metadata().unwrap();
        assert_eq!(read_access_byte(&mut fs, &entry.path), 0xC3);
    }

    #[test]
    fn test_set_prodos_access_works_on_directory() {
        // Access bytes exist on subdirectory entries too; the trait
        // accepts both so a future "lock this folder" UX can ride the
        // same code path.
        let mut fs = make_editable_fs();
        let root = fs.root().unwrap();
        let dir = fs
            .create_directory(&root, "SUB", &CreateDirectoryOptions::default())
            .unwrap();

        fs.set_prodos_access(&dir, 0x21).unwrap();
        fs.sync_metadata().unwrap();
        assert_eq!(read_access_byte(&mut fs, &dir.path), 0x21);
    }

    #[test]
    fn test_set_prodos_access_refuses_volume_root() {
        let mut fs = make_editable_fs();
        let root = fs.root().unwrap();
        // The volume directory header doesn't have a writable access byte
        // the same way, so the setter refuses with Unsupported.
        match fs.set_prodos_access(&root, 0x21) {
            Err(FilesystemError::Unsupported(msg)) => assert!(msg.contains("volume root")),
            other => panic!("expected Unsupported, got {other:?}"),
        }
    }

    #[test]
    fn test_set_prodos_access_preserves_other_fields() {
        let mut fs = make_editable_fs();
        let root = fs.root().unwrap();
        let opts = CreateFileOptions {
            type_code: Some("$06".into()),
            aux_type: Some(0x2000),
            ..Default::default()
        };
        let entry = fs
            .create_file(&root, "BIN", &mut &b"x"[..], 1, &opts)
            .unwrap();

        // Confirm type + aux are set before we touch access.
        let (block_num, slot) = fs.locate_dir_entry_by_path(&entry.path).unwrap();
        let block = fs.read_block(block_num).unwrap();
        let eo = 4 + slot * 39;
        assert_eq!(block[eo + 16], 0x06); // file_type byte
        assert_eq!(u16::from_le_bytes([block[eo + 31], block[eo + 32]]), 0x2000);

        fs.set_prodos_access(&entry, 0x21).unwrap();
        fs.sync_metadata().unwrap();

        let block = fs.read_block(block_num).unwrap();
        assert_eq!(block[eo + 30], 0x21); // access updated
        assert_eq!(block[eo + 16], 0x06); // file_type unchanged
        assert_eq!(u16::from_le_bytes([block[eo + 31], block[eo + 32]]), 0x2000);
        // aux_type unchanged
    }

    // ── Create-blank + fsck tests ────────────────────────────────────────

    #[test]
    fn create_blank_prodos_round_trips_through_open() {
        let img = create_blank_prodos(800 * 1024, "MYVOL").unwrap();
        assert_eq!(img.len(), 1600 * 512);
        let mut fs = ProDosFilesystem::open(Cursor::new(img), 0).unwrap();
        assert_eq!(fs.fs_type(), "ProDOS");
        assert_eq!(fs.volume_label(), Some("MYVOL"));
        let root = fs.root().unwrap();
        assert!(fs.list_directory(&root).unwrap().is_empty());
        // 1600 total - 7 reserved (boot 2 + voldir 4 + bitmap 1) = 1593 free.
        assert_eq!(fs.free_space().unwrap(), 1593 * 512);
    }

    #[test]
    fn create_blank_prodos_lowercases_are_rejected_but_size_floor_enforced() {
        // Names normalize to uppercase; a valid short name works.
        assert!(create_blank_prodos(140 * 1024, "disk").is_ok());
        // Under the 8 KiB floor is refused.
        assert!(create_blank_prodos(4 * 1024, "TINY").is_err());
        // A leading digit is not a legal ProDOS name.
        assert!(create_blank_prodos(140 * 1024, "9BAD").is_err());
    }

    #[test]
    fn prodos_fsck_clean_blank() {
        let img = create_blank_prodos(800 * 1024, "BLANK").unwrap();
        let mut fs = ProDosFilesystem::open(Cursor::new(img), 0).unwrap();
        let result = fs.fsck().unwrap().unwrap();
        assert!(
            result.is_clean(),
            "blank volume should fsck clean: {:?}",
            result.errors
        );
        assert_eq!(result.stats.files_checked, 0);
        assert_eq!(result.stats.directories_checked, 1);
    }

    #[test]
    fn prodos_fsck_clean_after_writes() {
        let img = create_blank_prodos(800 * 1024, "DATA").unwrap();
        let mut fs = ProDosFilesystem::open(Cursor::new(img), 0).unwrap();
        let root = fs.root().unwrap();
        let opts = CreateFileOptions::default();
        // A seedling (<=512B), a sapling (multi-block), and a subdirectory.
        fs.create_file(&root, "SMALL", &mut &b"hi"[..], 2, &opts)
            .unwrap();
        let big = vec![0xABu8; 3000];
        fs.create_file(&root, "BIG", &mut &big[..], big.len() as u64, &opts)
            .unwrap();
        fs.create_directory(&root, "SUB", &CreateDirectoryOptions::default())
            .unwrap();
        fs.sync_metadata().unwrap();

        let result = fs.fsck().unwrap().unwrap();
        assert!(
            result.is_clean(),
            "post-write fsck errors: {:?}",
            result.errors
        );
        assert_eq!(result.stats.files_checked, 2);
        assert_eq!(result.stats.directories_checked, 2); // root + SUB
    }

    #[test]
    fn prodos_fsck_detects_and_repairs_bitmap() {
        let img = create_blank_prodos(800 * 1024, "FIXME").unwrap();
        let mut fs = ProDosFilesystem::open(Cursor::new(img), 0).unwrap();
        let root = fs.root().unwrap();
        let opts = CreateFileOptions::default();
        // The first allocation lands on block 7 (blocks 0-6 are reserved).
        fs.create_file(&root, "FILE", &mut &b"content"[..], 7, &opts)
            .unwrap();
        fs.sync_metadata().unwrap();

        // Corrupt: mark the file's data block (7) free in the on-disk bitmap.
        // The bitmap is at block 6 (byte offset 3072); block 7 is byte 0, bit 0
        // (MSB-first, so 0x01). Set bit = free.
        {
            let disk = fs.reader.get_mut();
            disk[3072] |= 0x01;
        }

        let before = fs.fsck().unwrap().unwrap();
        assert!(!before.is_clean());
        assert!(before
            .errors
            .iter()
            .any(|e| e.code == "ProdosBitmapMismatch" && e.repairable));

        let report = fs.repair().unwrap();
        assert_eq!(report.fixes_applied.len(), 1);
        assert_eq!(report.unrepairable_count, 0);

        let after = fs.fsck().unwrap().unwrap();
        assert!(after.is_clean(), "post-repair errors: {:?}", after.errors);
    }

    #[test]
    fn prodos_fsck_detects_crosslink_and_withholds_repair() {
        let img = create_blank_prodos(800 * 1024, "XLINK").unwrap();
        let mut fs = ProDosFilesystem::open(Cursor::new(img), 0).unwrap();
        let root = fs.root().unwrap();
        let opts = CreateFileOptions::default();
        fs.create_file(&root, "A", &mut &b"aaaa"[..], 4, &opts)
            .unwrap();
        fs.create_file(&root, "B", &mut &b"bbbb"[..], 4, &opts)
            .unwrap();
        fs.sync_metadata().unwrap();

        // Point B's key block at A's data block (7) to force a cross-link.
        let (block_num, slot) = fs.locate_dir_entry_by_path("/B").unwrap();
        let mut block = fs.read_block(block_num).unwrap();
        let eo = 4 + slot * 39;
        block[eo + 17] = 7;
        block[eo + 18] = 0;
        fs.write_block(block_num, &block).unwrap();

        let result = fs.fsck().unwrap().unwrap();
        assert!(!result.is_clean());
        assert!(result
            .errors
            .iter()
            .any(|e| e.code == "ProdosStructuralDamage"));

        // Structural damage withholds the bitmap rewrite.
        let report = fs.repair().unwrap();
        assert!(report.fixes_applied.is_empty());
        assert!(report.unrepairable_count > 0);
    }
}
