//! Recognise an OS/2 HPFS volume: the super block and spare block magics at sectors 16 and 17.
//! Kept out of the GPL `fs-hpfs` crate so detection can tell HPFS from FAT under MIT.

use std::io::{Read, Seek, SeekFrom};

const SECTOR: u64 = 512;
/// The super block's first word, at sector 16.
pub const SB_MAGIC: u32 = 0xF995_E849;
/// The spare block's first word, at sector 17.
pub const SP_MAGIC: u32 = 0xF991_1849;

fn u32le(b: &[u8], off: usize) -> u32 {
    u32::from_le_bytes([b[off], b[off + 1], b[off + 2], b[off + 3]])
}

/// True when both HPFS magics sit where the super and spare blocks belong.
pub fn looks_like_hpfs<R: Read + Seek>(reader: &mut R, partition_offset: u64) -> bool {
    let mut buf = [0u8; SECTOR as usize];
    if reader
        .seek(SeekFrom::Start(partition_offset + 16 * SECTOR))
        .is_err()
        || reader.read_exact(&mut buf).is_err()
    {
        return false;
    }
    if u32le(&buf, 0) != SB_MAGIC {
        return false;
    }
    if reader
        .seek(SeekFrom::Start(partition_offset + 17 * SECTOR))
        .is_err()
        || reader.read_exact(&mut buf).is_err()
    {
        return false;
    }
    u32le(&buf, 0) == SP_MAGIC
}
