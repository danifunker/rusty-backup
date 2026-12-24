//! ext3 / ext4 journal recovery: what a mount does to a volume that wasn't unmounted cleanly.
//!
//! Written from the public ext4 / jbd2 on-disk format description, and checked against the
//! recovery the Linux kernel and `e2fsck` make of the same images.
//!
//! The journal is a ring of filesystem blocks owned by an inode (usually 8). Every field in it is
//! **big-endian**, unlike the rest of ext. A transaction is a run of descriptor blocks (each names
//! the home of the data blocks that follow it), revoke blocks (homes an older copy must no longer
//! be written to), and one commit block. All carry the magic, a type and the sequence number.
//!
//! [`recover`] reads the whole journal first and writes nothing until every committed transaction
//! has been checked. A transaction with no commit block is dropped, as a mount drops it. A bad
//! checksum ends the log only if no later commit exists; otherwise the journal is damaged and is
//! refused. Fast commits, external journals and unknown features are refused too.
//!
//! Then the **orphans** are finished: inodes deleted while still open, listed through
//! `s_last_orphan` or in ext4's orphan file. An orphan that still has a name was being truncated;
//! that is left for Linux, and the volume keeps refusing edits until it is done.

use std::collections::{HashMap, HashSet};
use std::io::{Read, Seek, Write};

use disk_core::filesystem::FilesystemError;
use disk_core::fsck::RepairReport;

use crate::ext::ExtFilesystem;
use crate::ext_csum::{ext_crc, inode_seed, stamp_superblock};

const MAGIC: u32 = 0xC03B_3998;
const DESCRIPTOR: u32 = 1;
const COMMIT: u32 = 2;
const REVOKE: u32 = 5;

const J_64BIT: u32 = 0x02;
const J_ASYNC_COMMIT: u32 = 0x04;
const J_CSUM_V2: u32 = 0x08;
const J_CSUM_V3: u32 = 0x10;
const J_KNOWN: u32 = 0x1F;

const TAG_ESCAPED: u32 = 1;
const TAG_SAME_UUID: u32 = 2;
const TAG_LAST: u32 = 8;

const COMPAT_HAS_JOURNAL: u32 = 0x0004;
pub(crate) const COMPAT_ORPHAN_FILE: u32 = 0x1000;
const INCOMPAT_RECOVER: u32 = 0x0004;
const RO_COMPAT_METADATA_CSUM: u32 = 0x0400;
const RO_COMPAT_ORPHAN_PRESENT: u32 = 0x1_0000;
const ORPHAN_BLOCK_MAGIC: u32 = 0x0B10_CA04;

const SB_AT: u64 = 1024;

fn be32(b: &[u8], at: usize) -> u32 {
    u32::from_be_bytes([b[at], b[at + 1], b[at + 2], b[at + 3]])
}

fn le32(b: &[u8], at: usize) -> u32 {
    u32::from_le_bytes([b[at], b[at + 1], b[at + 2], b[at + 3]])
}

fn bad(why: impl std::fmt::Display) -> FilesystemError {
    FilesystemError::InvalidData(format!("ext journal: {why}; run e2fsck on it instead"))
}

fn refused(why: &str) -> FilesystemError {
    FilesystemError::Unsupported(format!("ext journal: {why}; mount it on Linux instead"))
}

/// Whether the superblock says a mount would replay the journal or finish deleting files.
pub(crate) fn recovery_pending(sb: &[u8]) -> bool {
    le32(sb, 0x60) & INCOMPAT_RECOVER != 0
        || (le32(sb, 0x5C) & COMPAT_HAS_JOURNAL != 0
            && (le32(sb, 0xE8) != 0 || le32(sb, 0x64) & RO_COMPAT_ORPHAN_PRESENT != 0))
}

/// One journaled block: where its copy is in the log, and where it belongs.
struct Tag {
    log: u32,
    home: u64,
    flags: u32,
    csum: u32,
}

struct Transaction {
    seq: u32,
    tags: Vec<Tag>,
}

struct Journal {
    /// Filesystem block of each journal block.
    map: Vec<u64>,
    first: u32,
    last: u32,
    start: u32,
    seq: u32,
    features: u32,
    seed: u32,
}

/// What the scan found: the committed transactions, the newest revoke per block, the next sequence.
struct Log {
    transactions: Vec<Transaction>,
    revoked: HashMap<u64, u32>,
    next_seq: u32,
}

impl Journal {
    fn open<R: Read + Seek + Send>(
        fs: &mut ExtFilesystem<R>,
        sb: &[u8],
    ) -> Result<Self, FilesystemError> {
        let inum = le32(sb, 0xE0);
        if inum == 0 || le32(sb, 0xE4) != 0 {
            return Err(refused("it is on another device"));
        }
        let map = fs.inode_block_map(inum)?;
        let block_size = fs.block_len();
        let home = match map.first() {
            Some(&b) if b != 0 => b,
            _ => return Err(bad("its first block is missing")),
        };
        let head = fs.read_volume_block(home)?;
        let kind = be32(&head, 4);
        if be32(&head, 0) != MAGIC || !(kind == 3 || kind == 4) {
            return Err(bad("its superblock is not one"));
        }
        // A version 1 superblock has no feature fields.
        let features = if kind == 4 { be32(&head, 0x28) } else { 0 };
        if features & !J_KNOWN != 0 {
            return Err(refused("it uses fast commits or a newer feature"));
        }
        let checked = features & (J_CSUM_V2 | J_CSUM_V3) != 0;
        if features & J_ASYNC_COMMIT != 0 && !checked {
            return Err(refused("it uses asynchronous commits without checksums"));
        }
        if checked && superblock_csum(&head) != be32(&head, 0xFC) {
            return Err(bad("its superblock checksum is wrong"));
        }
        let journal = Journal {
            first: be32(&head, 0x14),
            last: be32(&head, 0x10),
            start: be32(&head, 0x1C),
            seq: be32(&head, 0x18),
            features,
            seed: ext_crc(!0, &head[0x30..0x40]),
            map,
        };
        let in_ring = |b: u32| b >= journal.first && b < journal.last;
        if be32(&head, 0x0C) as usize != block_size
            || journal.last as usize > journal.map.len()
            || journal.first == 0
            || journal.first >= journal.last
            || (journal.start != 0 && !in_ring(journal.start))
            || journal.map[..journal.last as usize].contains(&0)
        {
            return Err(bad("its geometry doesn't fit the volume"));
        }
        Ok(journal)
    }

    fn checked(&self) -> bool {
        self.features & (J_CSUM_V2 | J_CSUM_V3) != 0
    }

    fn next(&self, block: u32) -> u32 {
        if block + 1 >= self.last {
            self.first
        } else {
            block + 1
        }
    }

    fn read<R: Read + Seek + Send>(
        &self,
        fs: &mut ExtFilesystem<R>,
        block: u32,
    ) -> Result<Vec<u8>, FilesystemError> {
        fs.read_volume_block(self.map[block as usize])
    }

    /// A descriptor or revoke block's checksum is its last 4 bytes, read as zero.
    fn tail_ok(&self, block: &[u8]) -> bool {
        let at = block.len() - 4;
        !self.checked() || csum_with_zero(self.seed, block, at) == be32(block, at)
    }

    /// A commit block's checksum is its first `h_chksum` word, read as zero.
    fn commit_ok(&self, block: &[u8]) -> bool {
        !self.checked() || csum_with_zero(self.seed, block, 0x10) == be32(block, 0x10)
    }

    fn data_ok(&self, seq: u32, tag: &Tag, data: &[u8]) -> bool {
        let sum = ext_crc(ext_crc(self.seed, &seq.to_be_bytes()), data);
        if self.features & J_CSUM_V3 != 0 {
            sum == tag.csum
        } else if self.features & J_CSUM_V2 != 0 {
            sum & 0xFFFF == tag.csum
        } else {
            true
        }
    }

    /// The tags of a descriptor block; `log` fields are filled in by the caller.
    fn tags(&self, block: &[u8]) -> Vec<Tag> {
        let v3 = self.features & J_CSUM_V3 != 0;
        let wide = self.features & J_64BIT != 0;
        let size = match (v3, self.features & J_CSUM_V2 != 0, wide) {
            (true, ..) => 16,
            (false, true, true) => 14,
            (false, true, false) => 10,
            (false, false, true) => 12,
            (false, false, false) => 8,
        };
        let end = block.len() - if self.checked() { 4 } else { 0 };
        let mut out = Vec::new();
        let mut at = 12;
        while at + size <= end {
            let low = u64::from(be32(block, at));
            let half = |o: usize| u32::from(u16::from_be_bytes([block[at + o], block[at + o + 1]]));
            let (flags, csum) = if v3 {
                (be32(block, at + 4), be32(block, at + 12))
            } else {
                (half(6), half(4))
            };
            let high = if wide { be32(block, at + 8) } else { 0 };
            out.push(Tag {
                log: 0,
                home: u64::from(high) << 32 | low,
                flags,
                csum,
            });
            at += size;
            if flags & TAG_SAME_UUID == 0 {
                at += 16;
            }
            if flags & TAG_LAST != 0 {
                break;
            }
        }
        out
    }

    fn revokes(&self, block: &[u8]) -> Result<Vec<u64>, FilesystemError> {
        let end = be32(block, 12) as usize;
        let limit = block.len() - if self.checked() { 4 } else { 0 };
        if end < 16 || end > limit {
            return Err(bad("a revoke block has a bad length"));
        }
        let wide = self.features & J_64BIT != 0;
        let records = block[16..end].chunks_exact(if wide { 8 } else { 4 });
        Ok(records
            .map(|r| match wide {
                true => u64::from(be32(r, 0)) << 32 | u64::from(be32(r, 4)),
                false => u64::from(be32(r, 0)),
            })
            .collect())
    }

    /// Whether a good commit block numbered `seq` or later lies within `left` blocks of `block`.
    fn commit_follows<R: Read + Seek + Send>(
        &self,
        fs: &mut ExtFilesystem<R>,
        mut block: u32,
        seq: u32,
        left: u32,
    ) -> Result<bool, FilesystemError> {
        for _ in 0..left {
            let b = self.read(fs, block)?;
            // Sequence numbers wrap, and at most one ring's worth of them is live.
            let ahead = be32(&b, 8).wrapping_sub(seq) < self.last;
            if be32(&b, 0) == MAGIC && be32(&b, 4) == COMMIT && ahead && self.commit_ok(&b) {
                return Ok(true);
            }
            block = self.next(block);
        }
        Ok(false)
    }

    /// Read every committed transaction, checking all of it. Writes nothing.
    fn scan<R: Read + Seek + Send>(
        &self,
        fs: &mut ExtFilesystem<R>,
    ) -> Result<Log, FilesystemError> {
        let mut log = Log {
            transactions: Vec::new(),
            revoked: HashMap::new(),
            next_seq: self.seq,
        };
        if self.start == 0 {
            return Ok(log);
        }
        let own: HashSet<u64> = self.map.iter().copied().collect();
        let mut left = self.last - self.first;
        let mut block = self.start;
        let mut tags: Vec<Tag> = Vec::new();
        let mut revokes: Vec<u64> = Vec::new();
        while left > 0 {
            let b = self.read(fs, block)?;
            if be32(&b, 0) != MAGIC || be32(&b, 8) != log.next_seq {
                break;
            }
            let seq = log.next_seq;
            block = self.next(block);
            left -= 1;
            match be32(&b, 4) {
                DESCRIPTOR | REVOKE if !self.tail_ok(&b) => {
                    // Torn by the crash if nothing was committed after it, else damage.
                    if self.commit_follows(fs, block, seq, left)? {
                        return Err(bad(format!("transaction {seq} is damaged")));
                    }
                    break;
                }
                DESCRIPTOR => {
                    for mut tag in self.tags(&b) {
                        if left == 0 {
                            return Ok(log);
                        }
                        tag.log = block;
                        tags.push(tag);
                        block = self.next(block);
                        left -= 1;
                    }
                }
                REVOKE => revokes.extend(self.revokes(&b)?),
                COMMIT => {
                    let next = seq.wrapping_add(1);
                    if !self.commit_ok(&b) {
                        if self.commit_follows(fs, block, next, left)? {
                            return Err(bad(format!("transaction {seq} is damaged")));
                        }
                        break;
                    }
                    if !self.data_all_ok(fs, seq, &tags)? {
                        // Only an asynchronous commit can reach the disk before its data.
                        let torn = self.features & J_ASYNC_COMMIT != 0
                            && !self.commit_follows(fs, block, next, left)?;
                        if torn {
                            break;
                        }
                        return Err(bad(format!("transaction {seq} is damaged")));
                    }
                    for t in &tags {
                        if t.home >= fs.block_count() || own.contains(&t.home) {
                            return Err(bad(format!("it names block {}", t.home)));
                        }
                    }
                    for r in revokes.drain(..) {
                        log.revoked.insert(r, seq);
                    }
                    log.transactions.push(Transaction {
                        seq,
                        tags: std::mem::take(&mut tags),
                    });
                    log.next_seq = next;
                }
                _ => break,
            }
        }
        Ok(log)
    }

    fn data_all_ok<R: Read + Seek + Send>(
        &self,
        fs: &mut ExtFilesystem<R>,
        seq: u32,
        tags: &[Tag],
    ) -> Result<bool, FilesystemError> {
        if !self.checked() {
            return Ok(true);
        }
        for t in tags {
            let data = self.read(fs, t.log)?;
            if !self.data_ok(seq, t, &data) {
                return Ok(false);
            }
        }
        Ok(true)
    }

    /// Write each journaled block home, in order, unless a later transaction revoked it.
    fn replay<R: Read + Write + Seek + Send>(
        &self,
        fs: &mut ExtFilesystem<R>,
        log: &Log,
    ) -> Result<usize, FilesystemError> {
        let mut written = 0;
        for tx in &log.transactions {
            for t in &tx.tags {
                let dropped = log.revoked.get(&t.home);
                if dropped.is_some_and(|r| (r.wrapping_sub(tx.seq) as i32) >= 0) {
                    continue;
                }
                let mut data = self.read(fs, t.log)?;
                if t.flags & TAG_ESCAPED != 0 {
                    data[..4].copy_from_slice(&MAGIC.to_be_bytes());
                }
                fs.write_volume_block(t.home, &data)?;
                written += 1;
            }
        }
        Ok(written)
    }

    /// Mark the journal empty. Returns the error number Linux recorded in it, if any.
    fn close<R: Read + Write + Seek + Send>(
        &self,
        fs: &mut ExtFilesystem<R>,
        next_seq: u32,
    ) -> Result<u32, FilesystemError> {
        let mut head = self.read(fs, 0)?;
        let errno = be32(&head, 0x20);
        head[0x18..0x1C].copy_from_slice(&next_seq.wrapping_add(1).to_be_bytes());
        head[0x1C..0x24].fill(0);
        if self.checked() {
            let sum = superblock_csum(&head);
            head[0xFC..0x100].copy_from_slice(&sum.to_be_bytes());
        }
        fs.write_volume_block(self.map[0], &head)?;
        Ok(errno)
    }
}

/// `ext_crc` of `block` with the 4 bytes at `at` read as zero.
fn csum_with_zero(seed: u32, block: &[u8], at: usize) -> u32 {
    let sum = ext_crc(ext_crc(seed, &block[..at]), &[0; 4]);
    ext_crc(sum, &block[at + 4..])
}

fn superblock_csum(head: &[u8]) -> u32 {
    csum_with_zero(!0, &head[..1024], 0xFC)
}

fn read_super<R: Read + Seek + Send>(
    fs: &mut ExtFilesystem<R>,
) -> Result<Vec<u8>, FilesystemError> {
    let at = fs.volume_offset() + SB_AT;
    fs.read_raw(at, 1024)
}

fn write_super<R: Read + Write + Seek + Send>(
    fs: &mut ExtFilesystem<R>,
    sb: &mut [u8],
) -> Result<(), FilesystemError> {
    if le32(sb, 0x64) & RO_COMPAT_METADATA_CSUM != 0 {
        stamp_superblock(sb);
    }
    let at = fs.volume_offset() + SB_AT;
    fs.write_raw(at, sb)
}

/// Replay the journal and finish the deletions it left, as a mount would.
pub(crate) fn recover<R: Read + Write + Seek + Send>(
    fs: &mut ExtFilesystem<R>,
) -> Result<RepairReport, FilesystemError> {
    let mut report = RepairReport {
        fixes_applied: Vec::new(),
        fixes_failed: Vec::new(),
        unrepairable_count: 0,
    };
    let sb = read_super(fs)?;
    if le32(&sb, 0x60) & INCOMPAT_RECOVER != 0 {
        let journal = Journal::open(fs, &sb)?;
        let log = journal.scan(fs)?;
        let blocks = journal.replay(fs, &log)?;
        // The blocks must be home before the journal that holds them is emptied.
        fs.flush_writer()?;
        let errno = journal.close(fs, log.next_seq)?;
        fs.flush_writer()?;
        // The replay may have rewritten the superblock.
        let mut sb = read_super(fs)?;
        let incompat = le32(&sb, 0x60) & !INCOMPAT_RECOVER;
        sb[0x60..0x64].copy_from_slice(&incompat.to_le_bytes());
        if errno != 0 {
            sb[0x3A] |= 2; // EXT2_ERROR_FS
        }
        write_super(fs, &mut sb)?;
        fs.reload()?;
        // Linux keeps the superblock's totals up to date only at unmount.
        fs.write_free_counts()?;
        fs.flush_writer()?;
        report.fixes_applied.push(format!(
            "journal: replayed {} transaction(s), {blocks} block(s)",
            log.transactions.len()
        ));
    }
    finish_orphans(fs, &mut report)?;
    Ok(report)
}

/// The orphan file's blocks, with the inode numbers they hold.
struct OrphanFile {
    seed: u32,
    blocks: Vec<(u64, Vec<u8>)>,
}

impl OrphanFile {
    fn open<R: Read + Seek + Send>(
        fs: &mut ExtFilesystem<R>,
        sb: &[u8],
    ) -> Result<Option<Self>, FilesystemError> {
        if le32(sb, 0x5C) & COMPAT_ORPHAN_FILE == 0
            || le32(sb, 0x64) & RO_COMPAT_ORPHAN_PRESENT == 0
        {
            return Ok(None);
        }
        let inum = le32(sb, 0x280);
        let generation = fs.inode_generation(inum)?;
        let mut file = OrphanFile {
            seed: inode_seed(crate::ext_csum::volume_seed(sb), inum, generation),
            blocks: Vec::new(),
        };
        let checked = le32(sb, 0x64) & RO_COMPAT_METADATA_CSUM != 0;
        for at in fs.inode_block_map(inum)? {
            if at == 0 {
                return Err(bad("the orphan file has a hole"));
            }
            let b = fs.read_volume_block(at)?;
            let tail = b.len() - 8;
            if le32(&b, tail) != ORPHAN_BLOCK_MAGIC
                || (checked && file.csum(at, &b) != le32(&b, tail + 4))
            {
                return Err(bad("the orphan file is damaged"));
            }
            file.blocks.push((at, b));
        }
        Ok(Some(file))
    }

    fn csum(&self, at: u64, block: &[u8]) -> u32 {
        ext_crc(
            ext_crc(self.seed, &at.to_le_bytes()),
            &block[..block.len() - 8],
        )
    }

    fn inodes(&self) -> impl Iterator<Item = u32> + '_ {
        self.blocks
            .iter()
            .flat_map(|(_, b)| b[..b.len() - 8].chunks_exact(4).map(|c| le32(c, 0)))
            .filter(|&i| i != 0)
    }

    /// Take `inum` off the list on disk.
    fn remove<R: Read + Write + Seek + Send>(
        &mut self,
        fs: &mut ExtFilesystem<R>,
        inum: u32,
        checked: bool,
    ) -> Result<(), FilesystemError> {
        for i in 0..self.blocks.len() {
            let (at, mut b) = self.blocks[i].clone();
            let tail = b.len() - 8;
            let mut hit = false;
            for slot in b[..tail].chunks_exact_mut(4) {
                if le32(slot, 0) == inum {
                    slot.fill(0);
                    hit = true;
                }
            }
            if !hit {
                continue;
            }
            if checked {
                let sum = self.csum(at, &b);
                b[tail + 4..].copy_from_slice(&sum.to_le_bytes());
            }
            fs.write_volume_block(at, &b)?;
            self.blocks[i].1 = b;
        }
        Ok(())
    }
}

/// Free the inodes that were deleted while open, or leave them all if one needs a truncate.
fn finish_orphans<R: Read + Write + Seek + Send>(
    fs: &mut ExtFilesystem<R>,
    report: &mut RepairReport,
) -> Result<(), FilesystemError> {
    let sb = read_super(fs)?;
    if !recovery_pending(&sb) {
        return Ok(());
    }
    // Freeing a file writes where its group's descriptor points.
    if let Some(why) = crate::ext_fsck::descriptor_damage(fs)? {
        report.unrepairable_count += 1;
        report.fixes_failed.push(why);
        return Ok(());
    }
    let mut file = OrphanFile::open(fs, &sb)?;
    let checked = le32(&sb, 0x64) & RO_COMPAT_METADATA_CSUM != 0;
    let first = le32(&sb, 0x54).max(11);
    // (inode, the next one on the superblock's list, or None for one from the orphan file)
    let mut orphans: Vec<(u32, Option<u32>)> = Vec::new();
    let mut seen = HashSet::new();
    let mut next = le32(&sb, 0xE8);
    while next != 0 {
        if next < first || !seen.insert(next) {
            return Err(bad("its list of deleted files is damaged"));
        }
        let at = next;
        // On the list, an inode's deletion time holds the next inode number.
        next = fs.fsck_read_inode(at)?.dtime;
        orphans.push((at, Some(next)));
    }
    for i in file.iter().flat_map(|f| f.inodes()) {
        if i < first {
            return Err(bad("its list of deleted files is damaged"));
        }
        if seen.insert(i) {
            orphans.push((i, None));
        }
    }

    // Nothing is touched until every one of them is known to be something we can finish.
    for &(i, _) in &orphans {
        let ino = fs.fsck_read_inode(i)?;
        if ino.links_count != 0 && fs.has_blocks_past_end(&ino)? {
            report.unrepairable_count += 1;
            report.fixes_failed.push(format!(
                "inode {i} was being cut short; mount the volume on Linux to finish it"
            ));
            return Ok(());
        }
    }
    let mut freed = 0;
    for &(i, next) in &orphans {
        // Off its list first: stopped here, it is a leak a check finds, not a file freed twice.
        match (next, file.as_mut()) {
            (Some(next), _) => {
                let mut sb = read_super(fs)?;
                sb[0xE8..0xEC].copy_from_slice(&next.to_le_bytes());
                write_super(fs, &mut sb)?;
            }
            (None, Some(f)) => f.remove(fs, i, checked)?,
            (None, None) => {}
        }
        fs.flush_writer()?;
        let deleted = fs.fsck_read_inode(i)?.links_count == 0;
        if deleted {
            fs.set_inode_dtime(i, disk_core::times::now_u32())?;
        } else if next.is_some() {
            fs.set_inode_dtime(i, 0)?;
        }
        if deleted && fs.inode_in_use(i)? {
            fs.free_unlinked_inode(i)?;
            freed += 1;
        }
    }
    fs.write_free_counts()?;
    fs.flush_writer()?;
    let mut sb = read_super(fs)?;
    let ro = le32(&sb, 0x64) & !RO_COMPAT_ORPHAN_PRESENT;
    sb[0x64..0x68].copy_from_slice(&ro.to_le_bytes());
    write_super(fs, &mut sb)?;
    fs.flush_writer()?;
    fs.reload()?;
    if freed > 0 {
        report.fixes_applied.push(format!(
            "freed {freed} file(s) that were deleted while still open"
        ));
    }
    Ok(())
}

#[cfg(test)]
mod tests {
    use super::*;
    use disk_core::entry::FileEntry;
    use disk_core::filesystem::{EditStatus, EditableFilesystem, Filesystem};
    use std::io::Cursor;

    /// Volumes copied while Linux had them mounted; `scripts/generate-ext-journal-fixtures.sh`.
    const FIXTURES: [&str; 5] = [
        "ext3_1k",
        "ext4_4k",
        "ext4_nocsum",
        "ext4_datajournal",
        "ext4_orphanfile",
    ];

    fn load(name: &str) -> Vec<u8> {
        let path = format!(
            "{}/../../tests/fixtures/ext-journal/{name}.img.zst",
            env!("CARGO_MANIFEST_DIR")
        );
        zstd::stream::decode_all(std::fs::File::open(path).unwrap()).unwrap()
    }

    type Fs = ExtFilesystem<Cursor<Vec<u8>>>;

    fn open(img: Vec<u8>) -> Fs {
        ExtFilesystem::open(Cursor::new(img), 0).unwrap()
    }

    fn bytes(fs: &mut Fs) -> Vec<u8> {
        fs.read_raw(0, 24 << 20).unwrap()
    }

    fn find(fs: &mut Fs, path: &str) -> Option<FileEntry> {
        let mut at = fs.root().unwrap();
        for part in path.split('/') {
            let list = fs.list_directory(&at).unwrap();
            at = list.into_iter().find(|e| e.name == part)?;
        }
        Some(at)
    }

    fn text(fs: &mut Fs, path: &str) -> Vec<u8> {
        let e = find(fs, path).unwrap_or_else(|| panic!("{path} is missing"));
        fs.read_file(&e, 1 << 20).unwrap()
    }

    /// The journal and what it holds, as `recover` will see them.
    fn journal(fs: &mut Fs) -> (Journal, Log) {
        let sb = read_super(fs).unwrap();
        let journal = Journal::open(fs, &sb).unwrap();
        let log = journal.scan(fs).unwrap();
        (journal, log)
    }

    /// What Linux leaves after recovering these same images (`e2fsck` and a mount agree).
    #[test]
    fn a_repair_recovers_what_a_mount_would() {
        for name in FIXTURES {
            let mut fs = open(load(name));
            assert!(matches!(fs.edit_status(), EditStatus::NeedsRepair(_)));
            let check = fs.fsck().unwrap().unwrap();
            assert_eq!(check.errors[0].code, "JournalDirty", "{name}");
            assert!(check.repairable);

            let report = fs.repair().unwrap();
            fs.sync_metadata().unwrap();
            assert!(report.fixes_failed.is_empty(), "{name}: {report:?}");
            assert_eq!(report.fixes_applied.len(), 2, "{name}: {report:?}");
            assert!(report.fixes_applied[1].starts_with("freed 1 file"));

            let mut fs = open(bytes(&mut fs));
            assert_eq!(fs.edit_status(), EditStatus::Ready, "{name}");
            let check = fs.fsck().unwrap().unwrap();
            assert!(check.errors.is_empty(), "{name}: {:?}", check.errors);

            for gone in ["gone", "keep/old.txt", "keep/open.bin", "keep/x0"] {
                assert!(find(&mut fs, gone).is_none(), "{name}: {gone}");
            }
            assert_eq!(text(&mut fs, "keep/hard.txt"), b"data\n");
            assert_eq!(text(&mut fs, "keep/last.txt"), b"last\n");
            // On ext4 Linux had not written these files' contents yet, unless the journal holds data.
            let new = text(&mut fs, "keep/new60");
            let magic = text(&mut fs, "keep/magic.bin");
            if name == "ext4_datajournal" || name == "ext3_1k" {
                assert_eq!(new, b"n60\n");
                // These blocks start with the journal's magic, so a data journal escapes them.
                let mut block = b"\xc0\x3b\x39\x98".to_vec();
                block.resize(1024, b'M');
                assert!(magic == block.repeat(64));
            } else {
                assert!(new.is_empty() && magic.is_empty(), "{name}");
            }
            let big = find(&mut fs, "big").unwrap();
            assert_eq!(fs.list_directory(&big).unwrap().len(), 266, "{name}");
        }
    }

    #[test]
    fn a_revoked_block_is_not_written_back() {
        let mut fs = open(load("ext3_1k"));
        let (_, log) = journal(&mut fs);
        assert!(!log.revoked.is_empty(), "the fixture deletes directories");
    }

    /// Nothing may be written when a transaction with good ones after it is damaged.
    #[test]
    fn a_damaged_journal_is_refused_and_nothing_is_written() {
        for name in ["ext4_4k", "ext4_datajournal"] {
            let mut img = load(name);
            let (journal, log) = journal(&mut open(img.clone()));
            assert!(log.transactions.len() > 1);
            let at = journal.map[log.transactions[0].tags[0].log as usize] as usize;
            let size = open(img.clone()).block_len();
            img[at * size + 100] ^= 0xFF;
            let mut fs = open(img.clone());
            let err = fs.repair().unwrap_err().to_string();
            assert!(err.contains("is damaged"), "{name}: {err}");
            assert!(bytes(&mut fs) == img, "{name}: something was written");
        }
    }

    /// A commit block cut off by the crash means its transaction never happened.
    #[test]
    fn a_torn_last_commit_drops_only_that_transaction() {
        let mut img = load("ext4_4k");
        let (journal, log) = journal(&mut open(img.clone()));
        let last = log.transactions.last().unwrap();
        let commit = journal.next(last.tags.last().unwrap().log);
        let at = journal.map[commit as usize] as usize * 4096;
        assert_eq!(be32(&img, at + 4), COMMIT);
        img[at + 0x30] ^= 0xFF;
        let mut fs = open(img);
        let (_, torn) = self::journal(&mut fs);
        assert_eq!(torn.transactions.len(), log.transactions.len() - 1);
        fs.repair().unwrap();
        assert!(fs.fsck().unwrap().unwrap().errors.is_empty());
    }

    #[test]
    fn a_journal_with_fast_commits_is_left_to_linux() {
        let mut img = load("ext4_nocsum");
        let (journal, _) = journal(&mut open(img.clone()));
        img[journal.map[0] as usize * 1024 + 0x2B] |= 0x20;
        let mut fs = open(img.clone());
        let err = fs.repair().unwrap_err().to_string();
        assert!(err.contains("fast commits"), "{err}");
        assert!(bytes(&mut fs) == img);
    }

    /// Linux refuses to mount a `gdt_csum` volume with one wrong descriptor checksum.
    #[test]
    fn edits_and_repairs_keep_the_older_descriptor_checksums() {
        let mut fs = open(load("ext4_nocsum"));
        fs.repair().unwrap();
        let root = fs.root().unwrap();
        fs.create_directory(&root, "made", &Default::default())
            .unwrap();
        fs.sync_metadata().unwrap();
        let mut img = bytes(&mut fs);
        let uuid = crate::ext_csum::gdt_csum_uuid(&img[1024..2048]).unwrap();
        for group in 0..3usize {
            let desc = img[2048 + group * 32..][..32].to_vec();
            let mut again = desc.clone();
            crate::ext_csum::stamp_group_desc_crc16(&uuid, group as u32, &mut again);
            assert_eq!(desc, again, "group {group}");
        }
        // One left stale by an older version of this editor is found and resealed.
        img[2048 + 0x1E] ^= 0xFF;
        let mut fs = open(img);
        let check = fs.fsck().unwrap().unwrap();
        assert_eq!(check.errors.len(), 1, "{:?}", check.errors);
        assert_eq!(check.errors[0].code, "GroupChecksumWrong");
        fs.repair().unwrap();
        assert!(fs.fsck().unwrap().unwrap().errors.is_empty());
    }

    /// Copy a group of `img`'s on-disk state the way the disk would hold it with one bad descriptor.
    fn with_bad_table_pointer(name: &str, to: u32) -> Vec<u8> {
        let mut fs = open(load(name));
        fs.repair().unwrap();
        fs.sync_metadata().unwrap();
        let mut img = bytes(&mut fs);
        let gdt = if fs.block_len() == 1024 { 2048 } else { 4096 };
        img[gdt + 8..gdt + 12].copy_from_slice(&to.to_le_bytes());
        img
    }

    #[test]
    fn a_damaged_descriptor_stops_the_repair() {
        // Outside the volume, and inside it but not where the backup copy says.
        for (name, to) in [
            ("ext4_nocsum", 0x00FF_FFFF),
            ("ext4_nocsum", 9000),
            // No checksums, so only the backup copy can tell.
            ("ext3_1k", 9000),
            // One group, so no backup copy either.
            ("ext4_4k", 3000),
        ] {
            let img = with_bad_table_pointer(name, to);
            let mut fs = open(img.clone());
            let check = fs.fsck().unwrap().unwrap();
            assert_eq!(check.errors[0].code, "GroupDescriptorBad", "{to}");
            assert!(!check.repairable);
            let report = fs.repair().unwrap();
            assert!(report.fixes_applied.is_empty() && report.unrepairable_count > 0);
            assert!(bytes(&mut fs) == img, "{to}: something was written");
        }
    }

    /// Reads fail in one sector, as on an ageing disk.
    struct BadSector(Cursor<Vec<u8>>, u64);

    impl Read for BadSector {
        fn read(&mut self, buf: &mut [u8]) -> std::io::Result<usize> {
            let at = self.0.position();
            if at < self.1 + 512 && at + buf.len() as u64 > self.1 {
                return Err(std::io::ErrorKind::Other.into());
            }
            self.0.read(buf)
        }
    }
    impl Seek for BadSector {
        fn seek(&mut self, to: std::io::SeekFrom) -> std::io::Result<u64> {
            self.0.seek(to)
        }
    }
    impl Write for BadSector {
        fn write(&mut self, buf: &[u8]) -> std::io::Result<usize> {
            self.0.write(buf)
        }
        fn flush(&mut self) -> std::io::Result<()> {
            Ok(())
        }
    }

    #[test]
    fn an_unreadable_inode_stops_the_repair() {
        let mut fs = open(load("ext4_nocsum"));
        fs.repair().unwrap();
        fs.sync_metadata().unwrap();
        let mut img = bytes(&mut fs);
        // A wrong count that Repair would otherwise fix.
        img[1024 + 0x0C] ^= 1;
        let table = u64::from(le32(&img, 2048 + 8)) * 1024;
        let mut fs =
            ExtFilesystem::open(BadSector(Cursor::new(img.clone()), table + 5120), 0).unwrap();
        let check = fs.fsck().unwrap().unwrap();
        assert!(check.errors.iter().any(|e| e.code == "InodeUnreadable"));
        assert!(!check.repairable);
        assert!(fs.repair().unwrap().fixes_applied.is_empty());
    }

    /// Free blocks are found from the bitmaps, which a pending journal is about to change.
    #[test]
    fn a_backup_or_resize_of_an_unclean_volume_trusts_no_bitmap() {
        for name in FIXTURES {
            let img = load(name);
            let mut fs = open(img.clone());
            assert_eq!(fs.last_data_byte().unwrap(), img.len() as u64, "{name}");
            assert!(crate::ext::CompactExtReader::new(Cursor::new(img.clone()), 0).is_err());
            let mut file = Cursor::new(img.clone());
            let mut quiet = |_: &str| {};
            crate::ext::resize_ext_in_place(&mut file, 0, 48 << 20, &mut quiet).unwrap();
            assert!(crate::ext::resize_ext_in_place(&mut file, 0, 20 << 20, &mut quiet).is_err());
            assert!(file.into_inner() == img, "{name}: something was written");

            let mut fs = open(img);
            fs.repair().unwrap();
            assert!(fs.last_data_byte().unwrap() < 24 << 20, "{name}");
        }
    }

    /// Both kinds of backup give back a sound volume, with its files and their attributes.
    #[test]
    fn a_backup_of_a_recovered_volume_reads_back() {
        use crate::ext::CompactExtReader;
        let mut moved = 0;
        for name in FIXTURES {
            let mut fs = open(load(name));
            fs.repair().unwrap();
            fs.sync_metadata().unwrap();
            let x1 = find(&mut fs, "keep/x1").unwrap().location as u32;
            if fs.block_len() == 1024 {
                // Near the end, which a packed backup cuts off.
                let holders: Vec<u32> = (1..=5)
                    .map(|i| find(&mut fs, &format!("keep/x{i}")).unwrap().location as u32)
                    .collect();
                fs.move_xattr_block(&holders, 24_000);
                assert!(fs.fsck().unwrap().unwrap().errors.is_empty(), "{name}");
            }
            let before = fs.fsck_read_inode(x1).unwrap().xattr_block;
            let img = bytes(&mut fs);
            // Set to a folder to keep the images and look at them with Linux.
            let keep = std::env::var_os("RB_EXT_TEST_OUT").map(std::path::PathBuf::from);
            let whole = CompactExtReader::new_layout_preserving(Cursor::new(img.clone()), 0);
            let packed = CompactExtReader::new(Cursor::new(img.clone()), 0);
            for (kind, made) in [("whole", whole), ("packed", packed)] {
                let mut out = Vec::new();
                made.unwrap().0.read_to_end(&mut out).unwrap();
                if kind == "whole" {
                    assert_eq!(out.len(), img.len(), "{name}");
                    assert!(out[..8192] == img[..8192], "{name}: the start moved");
                }
                if let Some(dir) = &keep {
                    std::fs::write(dir.join(format!("{name}-moved-{kind}.mine")), &out).unwrap();
                }
                let mut fs = open(out);
                let check = fs.fsck().unwrap().unwrap();
                assert!(check.errors.is_empty(), "{name} {kind}: {:?}", check.errors);
                assert_eq!(text(&mut fs, "keep/last.txt"), b"last\n");
                let block = fs.fsck_read_inode(x1).unwrap().xattr_block;
                let b = fs.read_volume_block(block).unwrap();
                assert_eq!(le32(&b, 0), 0xEA02_0000, "{name} {kind}: attributes lost");
                moved += usize::from(block != before);
            }
        }
        assert_eq!(
            moved, 4,
            "each packed 1 KiB-block image moves the attribute block"
        );
    }

    /// The journal can carry a finished `resize2fs`, so the replay changes the volume's size.
    #[test]
    fn a_replay_that_changes_the_size_is_seen() {
        let mut fs = open(load("ext4_nocsum"));
        let groups = fs.fsck_geometry().unwrap().0.group_count;
        let mut sb = read_super(&mut fs).unwrap();
        let smaller = (groups - 1) * 8192 + 1;
        sb[4..8].copy_from_slice(&smaller.to_le_bytes());
        write_super(&mut fs, &mut sb).unwrap();
        fs.reload().unwrap();
        assert_eq!(fs.block_count(), u64::from(smaller));
        assert_eq!(fs.fsck_geometry().unwrap().0.group_count, groups - 1);
    }

    /// Stopped after any number of writes, a second repair still ends with a sound volume.
    #[test]
    fn a_repair_cut_off_anywhere_can_be_run_again() {
        for name in ["ext4_4k", "ext4_nocsum", "ext4_orphanfile"] {
            let img = load(name);
            let (total, free) = {
                let mut fs = ExtFilesystem::open(Cut::new(img.clone(), usize::MAX), 0).unwrap();
                fs.repair().unwrap();
                let free = fs.free_space().unwrap();
                (fs.into_reader().writes, free)
            };
            // Every step of the end, where the lists change, and samples of the replay.
            for stop in (0..total).filter(|s| s % 23 == 0 || total - s < 40) {
                let mut fs = ExtFilesystem::open(Cut::new(img.clone(), stop), 0).unwrap();
                assert!(fs.repair().is_err(), "{name}: {stop} of {total}");
                let mut fs = open(fs.into_reader().image.into_inner());
                fs.repair().unwrap();
                fs.sync_metadata().unwrap();
                let mut fs = open(bytes(&mut fs));
                let check = fs.fsck().unwrap().unwrap();
                assert!(
                    check.errors.is_empty(),
                    "{name}: {stop}: {:?}",
                    check.errors
                );
                // Not a block more or less than an uninterrupted repair gives back.
                assert_eq!(fs.free_space().unwrap(), free, "{name}: {stop} of {total}");
                assert!(find(&mut fs, "keep/open.bin").is_none());
                assert_eq!(text(&mut fs, "keep/last.txt"), b"last\n");
            }
        }
    }

    /// A disk pulled after `left` more writes.
    struct Cut {
        image: Cursor<Vec<u8>>,
        left: usize,
        writes: usize,
    }

    impl Cut {
        fn new(img: Vec<u8>, left: usize) -> Self {
            Cut {
                image: Cursor::new(img),
                left,
                writes: 0,
            }
        }
    }
    impl Read for Cut {
        fn read(&mut self, buf: &mut [u8]) -> std::io::Result<usize> {
            self.image.read(buf)
        }
    }
    impl Seek for Cut {
        fn seek(&mut self, to: std::io::SeekFrom) -> std::io::Result<u64> {
            self.image.seek(to)
        }
    }
    impl Write for Cut {
        fn write(&mut self, buf: &[u8]) -> std::io::Result<usize> {
            if self.left == 0 {
                return Err(std::io::ErrorKind::Other.into());
            }
            self.left -= 1;
            self.writes += 1;
            self.image.write(buf)
        }
        fn flush(&mut self) -> std::io::Result<()> {
            Ok(())
        }
    }

    /// `sparse_super2` puts the superblock copies elsewhere, so nothing here knows its layout.
    #[test]
    fn a_layout_this_does_not_know_is_neither_judged_nor_changed() {
        let mut img = crate::ext_format::create_blank_ext4(16 << 20, "odd").unwrap();
        img[1024 + 0x5D] |= 0x02;
        let mut fs = open(img.clone());
        assert!(matches!(fs.edit_status(), EditStatus::Refused(_)));
        let check = fs.fsck().unwrap().unwrap();
        assert!(check.errors.is_empty() && check.warnings[0].code == "NotChecked");
        assert!(fs.repair().is_err());
        let blocked = crate::ext::resize_blocker(&mut Cursor::new(img), 0);
        assert!(blocked.is_some());
    }

    /// Five files share one attribute block: deleting them must free it once, with the last.
    #[test]
    fn a_shared_attribute_block_is_freed_with_its_last_file() {
        let mut fs = open(load("ext4_4k"));
        fs.repair().unwrap();
        let inum = find(&mut fs, "keep/x1").unwrap().location as u32;
        let block = fs.fsck_read_inode(inum).unwrap().xattr_block;
        assert_ne!(block, 0, "the fixture's attributes don't fit the inode");
        let used = |fs: &mut Fs| {
            let group = (block / 32768) as usize;
            let bit = (block % 32768) as usize;
            fs.read_block_bitmap(group).unwrap()[bit / 8] & (1 << (bit % 8)) != 0
        };
        for i in 1..=5 {
            assert!(used(&mut fs), "freed before x{i} was deleted");
            let ino = find(&mut fs, &format!("keep/x{i}")).unwrap().location as u32;
            fs.free_unlinked_inode(ino).unwrap();
        }
        assert!(!used(&mut fs));
    }
}
