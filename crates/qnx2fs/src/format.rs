//! Creating an empty QNX 2 volume, laid out as QNX's `dinit` does it.
//!
//! Block 1 and the root directory are `dinit`'s own (checked byte for byte against a 640K
//! diskette it formatted); the bitmap file starts at block 2 and spans as many blocks as the
//! volume needs, and the root directory follows it. See the crate README.

use std::io::{Read, Seek, SeekFrom, Write};

use crate::{Error, Result, BLOCK, ENTRY, ROOT_AT, XTNT_HDR};

/// Block 1 of a 640K diskette as the ICON's `dinit 2` writes it; the rest of the block is zero.
const BLOCK1: [u8; 100] = [
    0x00, 0x00, 0x00, 0x00, 0x00, 0x00, 0x00, 0x00, 0x64, 0x00, 0x00, 0x00, 0x00, 0x00, 0x00, 0x00,
    0x01, 0x00, 0x01, 0x00, 0x3B, 0xBA, 0x3A, 0x10, 0x00, 0x00, 0x00, 0x00, 0x00, 0x00, 0x00, 0x00,
    0x00, 0x00, 0x00, 0x00, 0x00, 0x00, 0x00, 0x00, 0x00, 0x00, 0x00, 0x00, 0x00, 0x00, 0x00, 0x00,
    0x00, 0x00, 0x00, 0x00, 0x00, 0x00, 0x00, 0x00, 0x00, 0x00, 0x00, 0x00, 0x00, 0x00, 0x00, 0x00,
    0x00, 0x00, 0x00, 0x00, 0x40, 0x03, 0x00, 0x00, 0x00, 0x03, 0x00, 0x00, 0x00, 0x00, 0x00, 0x00,
    0x00, 0x01, 0x00, 0xFF, 0xFF, 0x00, 0x00, 0x00, 0x00, 0x00, 0x00, 0x00, 0x25, 0x25, 0x25, 0x3B,
    0xBA, 0x3A, 0x10, 0x00,
];

/// Its root directory block (block 3), holding the `bitmap` entry; the rest is zero.
const ROOT_DIR: [u8; 67] = [
    0x00, 0x00, 0x00, 0x00, 0x00, 0x00, 0x00, 0x00, 0x34, 0x00, 0x00, 0x00, 0x00, 0x00, 0x00, 0x00,
    0x01, 0x00, 0x01, 0x00, 0x40, 0x02, 0x00, 0x00, 0x00, 0x02, 0x00, 0x00, 0x00, 0x00, 0x00, 0x00,
    0x00, 0x01, 0x00, 0xFF, 0xFF, 0x00, 0x00, 0x00, 0x00, 0x00, 0x00, 0x00, 0x01, 0x01, 0x01, 0x3B,
    0xBA, 0x3A, 0x10, 0x62, 0x69, 0x74, 0x6D, 0x61, 0x70, 0x00, 0x00, 0x00, 0x00, 0x00, 0x00, 0x00,
    0x00, 0x00, 0x00,
];

/// The largest volume [`format`] makes: its root directory must start below block 65536, so
/// the bitmap spans at most 65,533 blocks.
pub const MAX_BLOCKS: u32 = 268_423_040;

/// Where a fresh volume of `blocks` blocks puts things: bitmap bytes, bitmap blocks, root block.
pub(crate) fn layout(blocks: u32) -> Result<(u64, u64, u64)> {
    let blocks = u64::from(blocks);
    let bm_bytes = blocks.div_ceil(8);
    let bm_blocks = (bm_bytes + XTNT_HDR).div_ceil(BLOCK);
    let root = 2 + bm_blocks;
    if blocks < root + 1 {
        return Err(Error::InvalidData(format!(
            "a QNX 2 volume of {blocks} blocks has no room for its root directory"
        )));
    }
    if root >= 65_536 {
        return Err(Error::Unsupported(format!(
            "{blocks} blocks is too large: the root directory must start below block 65536"
        )));
    }
    Ok((bm_bytes, bm_blocks, root))
}

fn put_u32(buf: &mut [u8], at: usize, v: u64) {
    buf[at..at + 4].copy_from_slice(&(v as u32).to_le_bytes());
}

/// Write an empty QNX 2 volume of `blocks` 512-byte blocks at `offset` in `dev`, as `dinit`
/// does. Only blocks 1 to the root directory are written; the rest of the volume is left as is.
pub fn format<D: Write + Seek>(dev: &mut D, offset: u64, blocks: u32) -> Result<()> {
    let (bm_bytes, bm_blocks, root) = layout(blocks)?;
    let mut block = [0u8; BLOCK as usize];
    dev.seek(SeekFrom::Start(offset))?;
    // Block 1: the template, its root entry pointing at the root directory block.
    block[..BLOCK1.len()].copy_from_slice(&BLOCK1);
    put_u32(&mut block, ROOT_AT + 1, root);
    put_u32(&mut block, ROOT_AT + 5, root);
    put_u32(&mut block, ROOT_AT + 9, 0);
    dev.write_all(&block)?;
    // Blocks 2..: the bitmap, one bit per block (LSB first), blocks 1..=root in use.
    for b in 0..bm_blocks {
        block = [0u8; BLOCK as usize];
        for (i, byte) in block.iter_mut().enumerate() {
            let at = b * BLOCK + i as u64;
            if at < XTNT_HDR {
                continue;
            }
            let data = at - XTNT_HDR;
            *byte = if data >= bm_bytes {
                0xFF
            } else if data * 8 + 1 > root {
                0
            } else {
                // Bit k of data byte n is block 8n + k + 1.
                (0..8u64)
                    .filter(|k| data * 8 + k < root)
                    .fold(0u8, |acc, k| acc | (1 << k))
            };
        }
        if b == 0 {
            put_u32(&mut block, 0, 0);
            put_u32(&mut block, 4, 0);
            put_u32(&mut block, 8, bm_bytes);
            put_u32(&mut block, 12, bm_blocks - 1);
        }
        dev.write_all(&block)?;
    }
    // The root directory: the template, its `bitmap` entry covering the bitmap's blocks.
    block = [0u8; BLOCK as usize];
    block[..ROOT_DIR.len()].copy_from_slice(&ROOT_DIR);
    let entry = XTNT_HDR as usize + 4;
    debug_assert_eq!(ROOT_DIR.len(), entry + ENTRY - 1);
    put_u32(&mut block, entry + 1, 2);
    put_u32(&mut block, entry + 5, 2);
    put_u32(&mut block, entry + 9, bm_blocks - 1);
    dev.write_all(&block)?;
    dev.flush()?;
    Ok(())
}

/// Format MBR slot `slot` (0-3) of the disk in `dev` with [`format`]. ICON release 4.10 disks
/// store starts 1-based (`one_based`: the volume is a sector before the stated start).
pub fn format_mbr_partition<D: Read + Write + Seek>(
    dev: &mut D,
    slot: usize,
    one_based: bool,
) -> Result<()> {
    if slot > 3 {
        return Err(Error::InvalidData(format!(
            "MBR slot {slot} does not exist"
        )));
    }
    let mut s0 = [0u8; BLOCK as usize];
    dev.seek(SeekFrom::Start(0))?;
    dev.read_exact(&mut s0)?;
    if s0[510..512] != [0x55, 0xAA] {
        return Err(Error::InvalidData(
            "sector 0 holds no partition table".into(),
        ));
    }
    let e = &s0[0x1BE + 16 * slot..0x1BE + 16 * (slot + 1)];
    let start = u64::from(u32::from_le_bytes([e[8], e[9], e[10], e[11]]));
    let count = u32::from_le_bytes([e[12], e[13], e[14], e[15]]);
    if e[4] == 0 || count == 0 {
        return Err(Error::InvalidData(format!("MBR slot {slot} is empty")));
    }
    let first = if one_based {
        start.checked_sub(1).filter(|&s| s > 0)
    } else {
        Some(start).filter(|&s| s > 0)
    };
    let Some(first) = first else {
        return Err(Error::InvalidData(format!(
            "MBR slot {slot} starts at sector 0, over the table"
        )));
    };
    format(dev, first * BLOCK, count)
}
