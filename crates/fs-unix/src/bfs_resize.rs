//! Grow or shrink a BFS volume in place.
//!
//! BFS keeps its allocation bitmap at blocks `1 ..= num_ags * blocks_per_ag` with the journal
//! right after it, and every inode must sit past the journal's end (Haiku's
//! `Volume::IsValidInodeBlock`, and the journal must stay in allocation group 0). So a resize
//! never moves the journal's end: the bitmap grows into the journal's head, or a shrink hands
//! its tail back, and the journal keeps whatever lies between. No file, inode or directory moves,
//! and block addresses (`allocation group << ag_shift | start`) do not change.
//!
//! The limit that sets is [`MIN_LOG_BLOCKS`] of journal left: on a 1 KiB-block BeOS volume
//! with the stock 2,048-block journal, 4,352 MiB. BeOS R5 on the MiSTer BeBox core hangs at boot
//! once the journal is down to about 1,040 blocks (8,200 MiB with 1,055 boots, 8,320 MiB with
//! 1,040 does not, and 8,200 MiB cut to 1,030 does not either), so the floor keeps a wide margin.
//! A shrink stops at the last used block.
//! The volume must have been unmounted cleanly, since the journal's contents are overwritten.
//! Haiku's own resizer (`ResizeVisitor.cpp`) moves files out of the way instead, to keep a
//! full-size journal; that is not needed for the sizes the BeBox and BeOS/PPC use.

use std::io::{Read, Seek, SeekFrom, Write};

use disk_core::filesystem::FilesystemError;

use crate::bfs::{BfsEndian, BfsFilesystem, BfsSuperBlock, BlockRun, BFS_CLEAN};

/// The smallest journal a resize leaves, in blocks: BeOS R5 hangs at boot below about 1,050.
/// A volume whose journal is already shorter keeps its own length.
pub const MIN_LOG_BLOCKS: u64 = 1536;

/// Bytes of the superblock that carry fields.
const SUPERBLOCK_SIZE: usize = 164;

/// The superblock at `offset`, where it was found, and its raw bytes.
fn read_superblock<F: Read + Seek>(
    f: &mut F,
    offset: u64,
) -> Option<(u64, [u8; SUPERBLOCK_SIZE], BfsSuperBlock)> {
    // `detect` reads through its argument; the type parameter only names the impl.
    let at = BfsFilesystem::<std::fs::File>::detect(f, offset)?;
    let mut raw = [0u8; SUPERBLOCK_SIZE];
    f.seek(SeekFrom::Start(offset + at)).ok()?;
    f.read_exact(&mut raw).ok()?;
    let sb = BfsSuperBlock::parse(&raw).ok()?;
    Some((at, raw, sb))
}

/// The layout facts a resize relies on.
struct Layout {
    bs: u64,
    ag_blocks: u64,
    bitmap_blocks: u64,
    log_end: u64,
}

fn layout(sb: &BfsSuperBlock) -> Result<Layout, FilesystemError> {
    let bs = sb.block_size as u64;
    let ag_blocks = 1u64 << sb.ag_shift;
    let bitmap_blocks = sb.num_ags as u64 * sb.blocks_per_ag as u64;
    let log_start = sb.log_blocks.to_block(sb.ag_shift);
    let unsupported = |why: &str| Err(FilesystemError::Unsupported(format!("BFS: {why}")));
    // Each group's bitmap blocks then cover exactly that group, so the bitmap is one flat array.
    if sb.blocks_per_ag as u64 * bs * 8 != ag_blocks {
        return unsupported("its allocation groups are not one bitmap's worth of blocks");
    }
    if sb.log_blocks.allocation_group != 0 || log_start != 1 + bitmap_blocks {
        return unsupported("its journal does not follow the bitmap");
    }
    Ok(Layout {
        bs,
        ag_blocks,
        bitmap_blocks,
        log_end: log_start + sb.log_blocks.len as u64,
    })
}

/// The journal a resize leaves: [`MIN_LOG_BLOCKS`], or the volume's own journal if that is shorter.
fn journal_floor(sb: &BfsSuperBlock) -> u64 {
    MIN_LOG_BLOCKS.min(sb.log_blocks.len as u64)
}

/// Why the BFS volume at `offset` cannot be resized in place, or `None` if it can (or is not BFS).
pub fn bfs_resize_blocker<F: Read + Seek>(f: &mut F, offset: u64) -> Option<String> {
    let (_, _, sb) = read_superblock(f, offset)?;
    if let Err(e) = layout(&sb) {
        return Some(e.to_string());
    }
    if sb.flags != BFS_CLEAN || !sb.log_is_empty() {
        return Some(NOT_CLEAN.to_string());
    }
    None
}

const NOT_CLEAN: &str =
    "BFS: the volume was not unmounted cleanly; boot BeOS and shut it down first";

/// The size in bytes the BFS volume at `offset` declares, or `None` if it is not BFS.
pub fn bfs_volume_bytes<F: Read + Seek>(f: &mut F, offset: u64) -> Option<u64> {
    let (_, _, sb) = read_superblock(f, offset)?;
    Some(sb.num_blocks as u64 * sb.block_size as u64)
}

/// The most bytes the BFS volume at `offset` grows to in place, or `None` if it is not BFS.
pub fn bfs_grow_limit<F: Read + Seek>(f: &mut F, offset: u64) -> Option<u64> {
    let (_, _, sb) = read_superblock(f, offset)?;
    let l = layout(&sb).ok()?;
    // The journal's start is a 16-bit block_run field, so the bitmap ends below block 65535.
    let bitmap = (l.log_end - 1 - journal_floor(&sb)).min(u16::MAX as u64 - 1);
    let ags = bitmap / sb.blocks_per_ag as u64;
    // The superblock parser caps a volume at 2^40 blocks.
    Some((ags * l.ag_blocks).min(1 << 40) * l.bs)
}

fn bit(bitmap: &[u8], e: BfsEndian, block: u64) -> bool {
    let word = e.read_u32(bitmap, (block / 32) as usize * 4);
    word & (1 << (block % 32)) != 0
}

fn set_bit(bitmap: &mut [u8], e: BfsEndian, block: u64, on: bool) {
    let at = (block / 32) as usize * 4;
    let mut word = e.read_u32(bitmap, at);
    match on {
        true => word |= 1 << (block % 32),
        false => word &= !(1 << (block % 32)),
    }
    e.put_u32(bitmap, at, word);
}

/// Resize the BFS volume at `offset` to `new_size_bytes`. `Ok(false)` when it is not BFS.
pub fn resize_bfs_in_place<F: Read + Write + Seek>(
    f: &mut F,
    offset: u64,
    new_size_bytes: u64,
    log: &mut dyn FnMut(&str),
) -> Result<bool, FilesystemError> {
    let Some((sb_at, mut raw, sb)) = read_superblock(f, offset) else {
        return Ok(false);
    };
    let l = layout(&sb)?;
    let e = sb.endian;
    let old_blocks = sb.num_blocks as u64;
    let new_blocks = new_size_bytes / l.bs;
    if new_blocks == old_blocks {
        return Ok(true);
    }
    if sb.flags != BFS_CLEAN || !sb.log_is_empty() {
        return Err(FilesystemError::InvalidData(NOT_CLEAN.into()));
    }
    let new_ags = new_blocks.div_ceil(l.ag_blocks);
    let new_bitmap = new_ags * sb.blocks_per_ag as u64;
    let new_log_start = 1 + new_bitmap;
    let limit = bfs_grow_limit(f, offset).unwrap_or(0);
    let keep = journal_floor(&sb);
    let too_big = new_log_start + keep > l.log_end || new_log_start > u16::MAX as u64;
    if too_big || new_blocks > 1 << 40 {
        return Err(FilesystemError::InvalidData(format!(
            "BFS: this volume grows to at most {limit} bytes ({keep} journal blocks left)"
        )));
    }
    let new_log_len = l.log_end - new_log_start;
    if new_log_len > u16::MAX as u64 {
        return Err(FilesystemError::InvalidData(format!(
            "BFS: a journal of {new_log_len} blocks does not fit its block_run"
        )));
    }

    let mut old_map = vec![0u8; (l.bitmap_blocks * l.bs) as usize];
    f.seek(SeekFrom::Start(offset + l.bs))?;
    f.read_exact(&mut old_map)?;
    if let Some(b) = (new_blocks..old_blocks).find(|&b| bit(&old_map, e, b)) {
        return Err(FilesystemError::InvalidData(format!(
            "BFS: block {b} is in use, so the volume shrinks to no fewer than {} blocks",
            last_used_block(&old_map, e, old_blocks) + 1
        )));
    }
    let mut map = vec![0u8; (new_bitmap * l.bs) as usize];
    let keep = map.len().min(old_map.len());
    map[..keep].copy_from_slice(&old_map[..keep]);
    // Past the smaller end every block is free, the bits past the volume's end included.
    for b in old_blocks.min(new_blocks)..new_bitmap * l.bs * 8 {
        set_bit(&mut map, e, b, false);
    }
    for b in 0..l.log_end {
        set_bit(&mut map, e, b, true);
    }
    let used: u64 = map.iter().map(|b| u64::from(b.count_ones())).sum();

    // The bitmap first: a grow writes it over the head of an empty journal.
    f.seek(SeekFrom::Start(offset + l.bs))?;
    f.write_all(&map)?;
    let run = BlockRun {
        allocation_group: 0,
        start: new_log_start as u16,
        len: new_log_len as u16,
    };
    e.put_i64(&mut raw, 48, new_blocks as i64);
    e.put_i64(&mut raw, 56, used as i64);
    e.put_u32(&mut raw, 80, new_ags as u32);
    run.write(e, &mut raw, 88);
    // An empty journal's pointers sit at its start, which reads right as an offset or a block.
    e.put_i64(&mut raw, 96, new_log_start as i64);
    e.put_i64(&mut raw, 104, new_log_start as i64);
    f.seek(SeekFrom::Start(offset + sb_at))?;
    f.write_all(&raw)?;
    f.flush()?;
    log(&format!(
        "BFS: {old_blocks} -> {new_blocks} blocks of {}; bitmap {} -> {new_bitmap} blocks, \
         journal {} -> {new_log_len} blocks",
        l.bs, l.bitmap_blocks, sb.log_blocks.len
    ));
    Ok(true)
}

/// The highest block the bitmap marks used, below `blocks`.
fn last_used_block(bitmap: &[u8], e: BfsEndian, blocks: u64) -> u64 {
    (0..blocks).rev().find(|&b| bit(bitmap, e, b)).unwrap_or(0)
}

/// The smallest size the volume at `offset` shrinks to: its last used block, and the
/// bitmap that still leaves the journal's end where it is.
/// `None` on a volume not unmounted cleanly, whose bitmap may lag allocations in its journal.
pub fn bfs_shrink_floor<F: Read + Seek>(f: &mut F, offset: u64) -> Option<u64> {
    let (_, _, sb) = read_superblock(f, offset)?;
    let l = layout(&sb).ok()?;
    if sb.flags != BFS_CLEAN || !sb.log_is_empty() {
        return None;
    }
    let mut map = vec![0u8; (l.bitmap_blocks * l.bs) as usize];
    f.seek(SeekFrom::Start(offset + l.bs)).ok()?;
    f.read_exact(&mut map).ok()?;
    let last = last_used_block(&map, sb.endian, sb.num_blocks as u64);
    Some((last + 1).max(l.log_end) * l.bs)
}

#[cfg(test)]
#[path = "bfs_resize_tests.rs"]
mod tests;
