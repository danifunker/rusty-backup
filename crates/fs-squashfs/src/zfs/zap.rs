//! ZAP objects, the name/value tables ZFS uses for directories, properties and registries.

use std::collections::HashSet;
use std::io::{Read, Seek};

use disk_core::filesystem::FilesystemError;

use super::dmu::Dnode;
use super::pool::{Block, Pool};
use super::{bad, be16};

const FAT_HEADER: u64 = (1 << 63) + 1;
const LEAF: u64 = 1 << 63;
const MICRO: u64 = (1 << 63) + 3;
const MICRO_ENTRY: usize = 64;
const FAT_MAGIC: u64 = 0x2_F52A_B2AB;
const LEAF_MAGIC: u32 = 0x02AB_1EAF;
const CHUNK: usize = 24;
const ENTRY_CHUNK: u8 = 252;
const ARRAY_CHUNK: u8 = 251;
const ARRAY_BYTES: usize = 21;
const NO_CHUNK: u16 = 0xFFFF;
/// ZFS itself stops at 8 KiB for a value and 1 KiB for a name.
const MAX_ARRAY: usize = 8192;

/// One name and its value: big-endian integers of `width` bytes, back to back.
pub(super) struct Entry {
    pub name: String,
    pub width: usize,
    pub value: Vec<u8>,
}

impl Entry {
    /// The first integer of the value.
    pub fn number(&self) -> u64 {
        let first = self.value.iter().take(self.width);
        first.fold(0, |n, &b| n << 8 | u64::from(b))
    }

    pub fn shorts(&self) -> Vec<u16> {
        self.value.chunks_exact(2).map(|b| be16(b, 0)).collect()
    }
}

/// Call `each` with every entry, a block of the table at a time.
pub(super) fn entries<R: Read + Seek>(
    pool: &mut Pool<R>,
    table: &Dnode,
    each: &mut dyn FnMut(Entry) -> Result<(), FilesystemError>,
) -> Result<(), FilesystemError> {
    let first = table.block(pool, 0)?;
    if first.data.len() < 512 {
        return Err(bad("a name table has no first block"));
    }
    match first.u64(0) {
        MICRO => micro(&first, each),
        FAT_HEADER if first.u64(8) == FAT_MAGIC => fat(pool, table, &first, each),
        _ => Err(bad("a name table has no header")),
    }
}

pub(super) fn all<R: Read + Seek>(
    pool: &mut Pool<R>,
    table: &Dnode,
) -> Result<Vec<Entry>, FilesystemError> {
    let mut out = Vec::new();
    entries(pool, table, &mut |e| {
        out.push(e);
        Ok(())
    })?;
    Ok(out)
}

fn micro(
    block: &Block,
    each: &mut dyn FnMut(Entry) -> Result<(), FilesystemError>,
) -> Result<(), FilesystemError> {
    for at in (MICRO_ENTRY..block.data.len()).step_by(MICRO_ENTRY) {
        let name = &block.data[at + 14..at + MICRO_ENTRY];
        let len = name.iter().position(|&b| b == 0).unwrap_or(name.len());
        if len > 0 {
            each(Entry {
                name: String::from_utf8_lossy(&name[..len]).into_owned(),
                width: 8,
                value: block.u64(at).to_be_bytes().to_vec(),
            })?;
        }
    }
    Ok(())
}

fn fat<R: Read + Seek>(
    pool: &mut Pool<R>,
    table: &Dnode,
    head: &Block,
    each: &mut dyn FnMut(Entry) -> Result<(), FilesystemError>,
) -> Result<(), FilesystemError> {
    let size = head.data.len();
    let (start, count, shift) = (head.u64(16), head.u64(24), head.u64(32));
    // A small table's leaf pointers fill the second half of the header block.
    let embedded = count == 0;
    let per_block = if embedded { size / 16 } else { size / 8 };
    let blocks = if embedded { 1 } else { count };
    if embedded && 1u64.checked_shl(shift as u32) != Some(per_block as u64) {
        return Err(bad("a name table's pointer table has the wrong size"));
    }
    if blocks > table.blocks() {
        return Err(bad("a name table's pointer table is too long"));
    }
    // A leaf with a short prefix has several pointers.
    let mut seen = HashSet::new();
    for i in 0..blocks {
        let (block, from) = if embedded {
            (head.clone(), size / 2)
        } else {
            (table.block(pool, start.saturating_add(i))?, 0)
        };
        for slot in 0..per_block {
            let at = block.u64(from + slot * 8);
            if at != 0 && seen.insert(at) {
                leaf(&table.block(pool, at)?, each)?;
            }
        }
    }
    Ok(())
}

fn leaf(
    block: &Block,
    each: &mut dyn FnMut(Entry) -> Result<(), FilesystemError>,
) -> Result<(), FilesystemError> {
    let size = block.data.len();
    if block.u64(0) != LEAF || block.u32(24) != LEAF_MAGIC {
        return Err(bad("a name table points at a block that is not a leaf"));
    }
    // A 48-byte header and one 16-bit hash slot per 32 bytes of block come first.
    let chunks = &block.data[48 + size / 16..];
    let chunk = |n: u16| chunks.get(usize::from(n) * CHUNK..(usize::from(n) + 1) * CHUNK);
    let array = |first: u16, len: usize| -> Result<Vec<u8>, FilesystemError> {
        if len > MAX_ARRAY {
            return Err(bad("a name table entry is impossibly long"));
        }
        let (mut out, mut next) = (Vec::new(), first);
        while out.len() < len {
            let c = chunk(next).filter(|c| c[0] == ARRAY_CHUNK);
            let c = c.ok_or_else(|| bad("a name table entry has a broken chain"))?;
            let n = (len - out.len()).min(ARRAY_BYTES);
            out.extend_from_slice(&c[1..1 + n]);
            next = if block.little {
                u16::from_le_bytes([c[22], c[23]])
            } else {
                be16(c, 22)
            };
            if next == NO_CHUNK && out.len() < len {
                return Err(bad("a name table entry has a broken chain"));
            }
        }
        Ok(out)
    };
    for c in chunks.chunks_exact(CHUNK).filter(|c| c[0] == ENTRY_CHUNK) {
        let half = |at: usize| {
            let b = [c[at], c[at + 1]];
            if block.little {
                u16::from_le_bytes(b)
            } else {
                u16::from_be_bytes(b)
            }
        };
        let width = usize::from(c[1]);
        let mut name = array(half(4), usize::from(half(6)))?;
        while name.last() == Some(&0) {
            name.pop();
        }
        let value = array(half(8), usize::from(half(10)) * width)?;
        each(Entry {
            name: String::from_utf8_lossy(&name).into_owned(),
            width,
            value,
        })?;
    }
    Ok(())
}
