//! Apollo Domain/OS physical-volume label: the list of a disk's logical volumes, read-only.
//!
//! Block 0 of a Domain/OS disk is the **PV label** (big-endian): version 1 at 0, `"APOLLO"` at 2,
//! the 32-byte volume name at 8, the volume's block count at 0x34, ten **LV label** block numbers
//! (`lv_list`) at 0x3C and their alternates, which sit in each LV's last block, at 0x64. SR10
//! adds the OS revision text (length at 0xC2, text at 0xC4).
//!
//! A block is 1024 bytes on SCSI disks and 4096 on the HP 9000/400 layout; the label doesn't say,
//! so each size is tried and the one whose LV label leads to a valid VTOCE block wins (the block
//! names its own address after the `FEDCA984` magic). Each LV spans its label block to its
//! alternate label. Disks behind a header-keeping controller (ESDI / ANSI Winchesters, MAME's
//! `.awd`) store 1056-byte sectors, a 32-byte header then 1024 data bytes, so `APOLLO` sits at
//! byte 34; a block is one such sector or, on 4 KB volumes, four.

use std::io::{Read, Seek, SeekFrom};

use serde::{Deserialize, Serialize};

const MAGIC: &[u8] = b"APOLLO";
const LV_LIST: usize = 0x3C;
const ALT_LV_LIST: usize = 0x64;
const MAX_LVS: usize = 10;
/// SR10 `addr_end`: the disk's last block.
const ADDR_END: usize = 0xA0;
/// LV label: the root directory's VTOCX.
const LV_ROOT_VTOCX: usize = 0x58;
const VTOCE_BLOCK_MAGIC: u32 = 0xFEDC_A984;
/// Header in front of each 1024-byte sector on header-keeping disks.
const BLOCK_HEADER: u32 = 32;
const SECTOR: u64 = 1024;

/// Byte position of logical byte `x` of block `n` (see [`ApolloDiskLabel::stride`]).
fn block_pos(n: u64, block: u64, hdr: u64, x: u64) -> u64 {
    if hdr == 0 {
        return n * block + x;
    }
    let stride = SECTOR + hdr;
    n * (block / SECTOR) * stride + (x / SECTOR) * stride + hdr + x % SECTOR
}

fn be16(b: &[u8], o: usize) -> u16 {
    u16::from_be_bytes([b[o], b[o + 1]])
}

fn be32(b: &[u8], o: usize) -> u32 {
    u32::from_be_bytes([b[o], b[o + 1], b[o + 2], b[o + 3]])
}

fn text(b: &[u8]) -> String {
    b.iter()
        .take_while(|&&c| c != 0)
        .map(|&c| {
            if (32..127).contains(&c) {
                c as char
            } else {
                '?'
            }
        })
        .collect::<String>()
        .trim()
        .to_string()
}

/// One logical volume of a Domain/OS disk.
#[derive(Debug, Clone, PartialEq, Eq, Serialize, Deserialize)]
pub struct ApolloLogicalVolume {
    /// Position in `lv_list`, from 0.
    pub index: usize,
    /// Name from the LV label.
    pub name: String,
    /// Block of the LV label.
    pub start_block: u32,
    /// Blocks from the label through the alternate label.
    pub blocks: u32,
}

/// A parsed Domain/OS physical-volume label.
#[derive(Debug, Clone, PartialEq, Eq, Serialize, Deserialize)]
pub struct ApolloDiskLabel {
    pub volume_name: String,
    /// `revision 10.4` and the like; empty before SR10.
    pub revision: String,
    /// 1024 or 4096.
    pub block_size: u32,
    pub total_blocks: u32,
    /// Blocks on the whole disk (`addr_end` + 1), including the badspot and diagnostic areas.
    #[serde(default)]
    pub disk_blocks: u32,
    pub volumes: Vec<ApolloLogicalVolume>,
    /// Header bytes stored in front of every 1024-byte sector: 0, or 32.
    #[serde(default)]
    pub header_bytes: u32,
}

impl ApolloDiskLabel {
    /// Find a PV label at block 0 and the logical volumes it lists.
    pub fn detect<R: Read + Seek>(reader: &mut R) -> Option<Self> {
        let mut raw = [0u8; 0x100 + BLOCK_HEADER as usize];
        reader.seek(SeekFrom::Start(0)).ok()?;
        reader.read_exact(&mut raw).ok()?;
        let hdr = [0, BLOCK_HEADER].into_iter().find(|&h| {
            be16(&raw, h as usize) == 1 && &raw[h as usize + 2..h as usize + 8] == MAGIC
        })?;
        let pv = &raw[hdr as usize..hdr as usize + 0x100];
        let lv_list: Vec<u32> = (0..MAX_LVS).map(|i| be32(pv, LV_LIST + i * 4)).collect();
        let alt_list: Vec<u32> = (0..MAX_LVS)
            .map(|i| be32(pv, ALT_LV_LIST + i * 4))
            .collect();
        let total_blocks = be32(pv, 0x34);
        let first = *lv_list.iter().find(|&&b| b != 0)?;
        let block_size = [4096u32, 1024]
            .into_iter()
            .find(|&bs| lv_root_is_valid(reader, first as u64, bs as u64, hdr as u64))?;
        let (bs, h) = (block_size as u64, hdr as u64);
        let rev_len = (be16(pv, 0xC2) as usize).min(32);
        let mut volumes = Vec::new();
        for (index, &start) in lv_list.iter().enumerate() {
            if start == 0 {
                continue;
            }
            let end = match alt_list[index] {
                a if a > start => a,
                _ => lv_list
                    .iter()
                    .copied()
                    .filter(|&b| b > start)
                    .min()
                    .map_or(total_blocks, |b| b - 1),
            };
            let mut label = [0u8; 0x24];
            reader
                .seek(SeekFrom::Start(block_pos(start as u64, bs, h, 0)))
                .ok()?;
            reader.read_exact(&mut label).ok()?;
            volumes.push(ApolloLogicalVolume {
                index,
                name: text(&label[4..0x24]),
                start_block: start,
                blocks: end.saturating_sub(start) + 1,
            });
        }
        Some(ApolloDiskLabel {
            volume_name: text(&pv[8..0x28]),
            revision: text(&pv[0xC4..0xC4 + rev_len]),
            block_size,
            total_blocks,
            disk_blocks: be32(pv, ADDR_END).saturating_add(1),
            volumes,
            header_bytes: hdr,
        })
    }

    /// Byte offset of a logical volume (its label block).
    pub fn start_byte(&self, lv: &ApolloLogicalVolume) -> u64 {
        lv.start_block as u64 * self.stride()
    }

    /// Bytes one block takes on the disk, its sectors' headers included.
    pub fn stride(&self) -> u64 {
        let bs = self.block_size as u64;
        bs + bs / SECTOR * self.header_bytes as u64
    }

    /// Byte length of a logical volume.
    pub fn size_bytes(&self, lv: &ApolloLogicalVolume) -> u64 {
        lv.blocks as u64 * self.stride()
    }

    /// `(start, length)` in bytes of the area after the last logical volume: the badspot list and
    /// diagnostic blocks, which a whole-disk copy must keep.
    pub fn reserved_tail(&self) -> Option<(u64, u64)> {
        let end = self
            .volumes
            .iter()
            .map(|lv| self.start_byte(lv) + self.size_bytes(lv))
            .max()?;
        let disk = self.disk_blocks as u64 * self.stride();
        (disk > end).then(|| (end, disk - end))
    }
}

/// Whether an LV label at block `lv` names a root VTOCE block that carries its own address.
fn lv_root_is_valid<R: Read + Seek>(reader: &mut R, lv: u64, block: u64, hdr: u64) -> bool {
    let mut label = [0u8; 0x60];
    let at = block_pos(lv, block, hdr, 0);
    if reader.seek(SeekFrom::Start(at)).is_err() || reader.read_exact(&mut label).is_err() {
        return false;
    }
    if be16(&label, 0) > 1 || be16(&label, 2) != 0 {
        return false;
    }
    let root = be32(&label, LV_ROOT_VTOCX);
    if root == 0 || root & 0x8000_0000 != 0 {
        return false;
    }
    let blk = (root >> 4) as u64;
    let mut tail = [0u8; 8];
    reader
        .seek(SeekFrom::Start(block_pos(lv + blk, block, hdr, block - 8)))
        .is_ok()
        && reader.read_exact(&mut tail).is_ok()
        && be32(&tail, 0) == VTOCE_BLOCK_MAGIC
        && be32(&tail, 4) as u64 == blk
}

#[cfg(test)]
mod tests {
    use super::*;
    use std::io::Cursor;

    /// A 4 KB-block disk: PV at 0, one LV at block 1 through block 30, root VTOCE block 5.
    fn disk(block: usize) -> Vec<u8> {
        let mut d = vec![0u8; 32 * block];
        d[0..2].copy_from_slice(&1u16.to_be_bytes());
        d[2..8].copy_from_slice(MAGIC);
        d[8..14].copy_from_slice(b"MISTER");
        d[0x34..0x38].copy_from_slice(&31u32.to_be_bytes());
        d[ADDR_END..ADDR_END + 4].copy_from_slice(&31u32.to_be_bytes());
        d[LV_LIST..LV_LIST + 4].copy_from_slice(&1u32.to_be_bytes());
        d[ALT_LV_LIST..ALT_LV_LIST + 4].copy_from_slice(&30u32.to_be_bytes());
        d[0xC2..0xC4].copy_from_slice(&13u16.to_be_bytes());
        d[0xC4..0xC4 + 13].copy_from_slice(b"revision 10.4");
        let lv = block;
        d[lv..lv + 2].copy_from_slice(&1u16.to_be_bytes());
        d[lv + 4..lv + 10].copy_from_slice(b"MISTER");
        d[lv + LV_ROOT_VTOCX..lv + LV_ROOT_VTOCX + 4]
            .copy_from_slice(&(5u32 << 4 | 4).to_be_bytes());
        let tail = lv + 5 * block + block - 8;
        d[tail..tail + 4].copy_from_slice(&VTOCE_BLOCK_MAGIC.to_be_bytes());
        d[tail + 4..tail + 8].copy_from_slice(&5u32.to_be_bytes());
        d
    }

    #[test]
    fn finds_the_logical_volume_and_block_size() {
        for block in [4096usize, 1024] {
            let label = ApolloDiskLabel::detect(&mut Cursor::new(disk(block))).expect("detect");
            assert_eq!(label.block_size as usize, block);
            assert_eq!(label.volume_name, "MISTER");
            assert_eq!(label.revision, "revision 10.4");
            assert_eq!(label.volumes.len(), 1);
            let lv = &label.volumes[0];
            assert_eq!(
                (lv.start_block, lv.blocks, lv.name.as_str()),
                (1, 30, "MISTER")
            );
            assert_eq!(label.start_byte(lv), block as u64);
            assert_eq!(label.size_bytes(lv), 30 * block as u64);
            assert_eq!(
                label.reserved_tail(),
                Some((31 * block as u64, block as u64))
            );
        }
    }

    #[test]
    fn finds_volumes_behind_sector_headers() {
        let flat = disk(4096);
        let mut d = Vec::new();
        for sector in flat.chunks(1024) {
            d.extend_from_slice(&[0u8; 32]);
            d.extend_from_slice(sector);
        }
        let label = ApolloDiskLabel::detect(&mut Cursor::new(d)).expect("detect");
        assert_eq!((label.block_size, label.header_bytes), (4096, 32));
        assert_eq!(label.stride(), 4 * 1056);
        let lv = &label.volumes[0];
        assert_eq!(lv.name, "MISTER");
        assert_eq!(label.start_byte(lv), 4 * 1056);
        assert_eq!(label.size_bytes(lv), 30 * 4 * 1056);
    }

    #[test]
    fn rejects_a_disk_without_the_magic_or_a_root() {
        let mut d = disk(4096);
        d[2] = b'X';
        assert!(ApolloDiskLabel::detect(&mut Cursor::new(d)).is_none());
        let mut d = disk(4096);
        let tail = 4096 + 5 * 4096 + 4096 - 1;
        d[tail] ^= 1;
        assert!(ApolloDiskLabel::detect(&mut Cursor::new(d)).is_none());
    }
}
