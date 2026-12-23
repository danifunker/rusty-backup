// Lint allowances scoped to this file:
//  - identity_op/erasing_op: `+ 0x00`, `1 *` etc. kept for tabular byte-layout
//    readability (matches the `+ 0x04`, `+ 0x08`, ... row that follows).
//  - too_many_arguments: ext2/3/4 ops legitimately need partition_offset,
//    block_size, sb fields, log/progress callbacks, cancel checks, etc.
#![allow(clippy::identity_op, clippy::erasing_op, clippy::too_many_arguments)]

//! ext2/3/4 filesystem browsing and compaction.
//!
//! Implements the `Filesystem` trait for ext2, ext3, and ext4 partitions,
//! supporting superblock parsing, block group descriptors, inode reading,
//! directory parsing (linear and htree), extent trees, indirect block chains,
//! and fast/slow symlinks.
//!
//! Also provides `CompactExtReader` for producing compacted partition images
//! where unallocated blocks are zeroed out (ideal for compression).

use std::io::{Read, Seek, SeekFrom, Write};

use crate::unix_common::bitmap::{
    bitmap_clear_bit, bitmap_find_clear_bit, bitmap_set_bit, BitmapReader,
};
use crate::unix_common::compact::{CompactLayout, CompactSection, CompactStreamReader};
use disk_core::entry::{EntryType, FileEntry};
use disk_core::filesystem::CompactResult;
use disk_core::filesystem::{
    CreateDirectoryOptions, CreateFileOptions, EditStatus, EditableFilesystem, Filesystem,
    FilesystemError,
};
use disk_core::unix_common::inode::{unix_entry_from_inode, unix_file_type, UnixFileType};

// ---- Constants ----

const EXT_MAGIC: u16 = 0xEF53;
const SUPERBLOCK_OFFSET: u64 = 1024;
const SUPERBLOCK_SIZE: usize = 1024;

// Feature flags
const COMPAT_HAS_JOURNAL: u32 = 0x0004;
const INCOMPAT_EXTENTS: u32 = 0x0040;
const INCOMPAT_64BIT: u32 = 0x0080;

// Inode flags
const EXT4_EXTENTS_FL: u32 = 0x0008_0000;

// Extent magic
const EXT4_EXT_MAGIC: u16 = 0xF30A;

// Block group flags
const BG_INODE_UNINIT: u16 = 0x0001;
const BG_BLOCK_UNINIT: u16 = 0x0002;

// Special inodes
const EXT_ROOT_INO: u32 = 2;

// Directory file_type field values
const FT_REG_FILE: u8 = 1;
const FT_DIR: u8 = 2;
const FT_CHRDEV: u8 = 3;
const FT_BLKDEV: u8 = 4;
const FT_FIFO: u8 = 5;
const FT_SOCK: u8 = 6;
const FT_SYMLINK: u8 = 7;

// ---- On-disk structures ----

#[derive(Debug, Clone, Copy, PartialEq)]
pub enum ExtVersion {
    Ext2,
    Ext3,
    Ext4,
}

impl ExtVersion {
    fn name(&self) -> &'static str {
        match self {
            ExtVersion::Ext2 => "ext2",
            ExtVersion::Ext3 => "ext3",
            ExtVersion::Ext4 => "ext4",
        }
    }
}

#[derive(Debug, Clone)]
#[allow(dead_code)] // Fields used in later tasks (compaction, validation)
struct GroupDescriptor {
    block_bitmap: u64,
    inode_bitmap: u64,
    inode_table: u64,
    free_blocks: u32,
    free_inodes: u32,
    flags: u16,
    /// `bg_itable_unused`: count of never-scanned inodes at the end of the group's
    /// inode table (the uninit_bg optimization). The editor must lower this when it
    /// allocates an inode in the unused region, or the new inode is treated as
    /// unused.
    itable_unused: u32,
}

/// Geometry snapshot for the fsck module (`ext_fsck`).
#[derive(Debug, Clone, Copy)]
pub(crate) struct ExtGeom {
    pub(crate) partition_offset: u64,
    pub(crate) block_size: u64,
    pub(crate) total_blocks: u64,
    pub(crate) blocks_per_group: u32,
    pub(crate) first_data_block: u32,
    pub(crate) inodes_count: u32,
    pub(crate) inodes_per_group: u32,
    pub(crate) inode_size: u16,
    pub(crate) first_ino: u32,
    pub(crate) group_count: u32,
    pub(crate) desc_size: u16,
    pub(crate) sparse_super: bool,
    /// True when the volume carries per-metadata checksums (metadata_csum or the
    /// older uninit_bg/GDT_CSUM, which `gdt_csum` below marks).
    pub(crate) checksummed: bool,
    /// True for `metadata_csum` (ro_compat 0x400) specifically — crc32c on the
    /// superblock, descriptors, bitmaps, inodes, and directory blocks.
    pub(crate) metadata_csum: bool,
    /// The UUID, on a volume with the older descriptor-only CRC-16.
    pub(crate) gdt_csum: Option<[u8; 16]>,
    /// crc32c seed derived from the volume UUID (`ext_csum::csum_seed`).
    pub(crate) csum_seed: u32,
    pub(crate) free_blocks: u64,
    pub(crate) free_inodes: u32,
}

/// A block group's descriptor fields the checker needs.
#[derive(Debug, Clone, Copy)]
pub(crate) struct ExtGroup {
    pub(crate) block_bitmap: u64,
    pub(crate) inode_bitmap: u64,
    pub(crate) inode_table: u64,
    pub(crate) free_blocks: u32,
    pub(crate) free_inodes: u32,
}

/// The inode fields the checker needs to decide in-use status and trace blocks.
#[derive(Clone, Copy)]
pub(crate) struct FsckInode {
    pub(crate) mode: u32,
    pub(crate) links_count: u16,
    pub(crate) dtime: u32,
    pub(crate) size: u64,
    pub(crate) flags: u32,
    pub(crate) block: [u8; 60],
    /// Block of extended attributes, which other inodes may share; 0 for none.
    pub(crate) xattr_block: u64,
}

#[derive(Debug, Clone, Copy)]
struct InodeData {
    mode: u32,
    uid: u32,
    gid: u32,
    size: u64,
    mtime: i64,
    links_count: u16,
    dtime: u32,
    flags: u32,
    block: [u8; 60], // raw i_block area (15 * 4 bytes)
    xattr_block: u64,
}

struct DirEntry {
    inode: u32,
    name: String,
    file_type: u8,
}

// ---- ExtFilesystem ----

pub struct ExtFilesystem<R> {
    reader: R,
    partition_offset: u64,
    block_size: u64,
    total_blocks: u64,
    inodes_per_group: u32,
    inode_size: u16,
    group_count: u32,
    /// `s_blocks_per_group`. Only the last group may be shorter, so a group's first block
    /// is `first_data_block + group * blocks_per_group`; never total / group_count.
    blocks_per_group: u64,
    /// `sparse_super` and `s_reserved_gdt_blocks`: where a group keeps a superblock backup,
    /// which a never-initialized block bitmap must still mark used.
    sparse_super: bool,
    reserved_gdt_blocks: u64,
    group_descriptors: Vec<GroupDescriptor>,
    label: Option<String>,
    ext_version: ExtVersion,
    has_extents: bool,
    #[allow(dead_code)] // Used in later tasks (64-bit block number handling)
    is_64bit: bool,
    #[allow(dead_code)] // Used in later tasks (64-bit GDT re-reading)
    desc_size: u16,
    first_data_block: u32,
    free_blocks: u64,
    /// `metadata_csum` (ro_compat 0x400): the editor must recompute crc32c on
    /// every metadata write to keep the volume checksum-consistent.
    #[allow(dead_code)] // consumed by the checksum-aware editor in Phase D
    metadata_csum: bool,
    /// Set on a volume whose descriptors carry the older `gdt_csum` CRC-16 (`ext_csum`).
    gdt_csum: Option<[u8; 16]>,
    /// Why edits are refused on this volume, if they are (features the editor does not
    /// maintain; UNX-004).
    edit_blocker: Option<String>,
    /// Linux left a journal to replay or files to finish deleting; `repair` does both first.
    recovery_pending: bool,
    /// crc32c seed derived from the volume UUID (`ext_csum::csum_seed`).
    #[allow(dead_code)] // consumed by the checksum-aware editor in Phase D
    csum_seed: u32,
}

impl<R: Read + Seek + Send> ExtFilesystem<R> {
    /// Open an ext2/3/4 filesystem at the given partition offset.
    pub fn open(mut reader: R, partition_offset: u64) -> Result<Self, FilesystemError> {
        // Read superblock
        reader.seek(SeekFrom::Start(partition_offset + SUPERBLOCK_OFFSET))?;
        let mut sb = [0u8; SUPERBLOCK_SIZE];
        reader.read_exact(&mut sb)?;

        // Validate magic
        let magic = u16::from_le_bytes([sb[0x38], sb[0x39]]);
        if magic != EXT_MAGIC {
            return Err(FilesystemError::Parse(format!(
                "ext: invalid superblock magic 0x{magic:04X}, expected 0x{EXT_MAGIC:04X}"
            )));
        }

        // Parse superblock fields
        let inodes_count = le32(&sb, 0x00);
        let blocks_count_lo = le32(&sb, 0x04);
        let first_data_block = le32(&sb, 0x14);
        let log_block_size = le32(&sb, 0x18);
        let blocks_per_group = le32(&sb, 0x20);
        let inodes_per_group = le32(&sb, 0x28);
        let inode_size = u16::from_le_bytes([sb[0x58], sb[0x59]]);
        let feature_compat = le32(&sb, 0x5C);
        let feature_incompat = le32(&sb, 0x60);
        let feature_ro_compat = le32(&sb, 0x64);
        let metadata_csum = feature_ro_compat & 0x0400 != 0;
        let csum_seed = crate::ext_csum::volume_seed(&sb);

        // Range-check the log before shifting by it (UNX-025).
        let block_size = if log_block_size <= 6 {
            1024u64 << log_block_size
        } else {
            0
        };
        if !(1024..=65536).contains(&block_size) {
            return Err(FilesystemError::Parse(format!(
                "ext: invalid block size {block_size}"
            )));
        }

        let has_extents = feature_incompat & INCOMPAT_EXTENTS != 0;
        let is_64bit = feature_incompat & INCOMPAT_64BIT != 0;
        let has_journal = feature_compat & COMPAT_HAS_JOURNAL != 0;

        let desc_size = if is_64bit {
            let ds = u16::from_le_bytes([sb[0xFE], sb[0xFF]]);
            if ds >= 64 {
                ds
            } else {
                64
            }
        } else {
            32
        };

        // 64-bit block count
        let total_blocks = if is_64bit {
            let hi = le32(&sb, 0x150) as u64;
            (hi << 32) | blocks_count_lo as u64
        } else {
            blocks_count_lo as u64
        };

        // Volume label
        let label_bytes = &sb[0x78..0x88];
        let label_end = label_bytes.iter().position(|&b| b == 0).unwrap_or(16);
        let label = if label_end > 0 {
            Some(
                String::from_utf8_lossy(&label_bytes[..label_end])
                    .trim()
                    .to_string(),
            )
        } else {
            None
        };
        let label = label.filter(|s| !s.is_empty());

        // Detect ext version
        let ext_version = if has_extents {
            ExtVersion::Ext4
        } else if has_journal {
            ExtVersion::Ext3
        } else {
            ExtVersion::Ext2
        };

        // Group count
        if blocks_per_group == 0 {
            return Err(FilesystemError::Parse("ext: blocks_per_group is 0".into()));
        }
        if total_blocks <= first_data_block as u64 {
            return Err(FilesystemError::Parse(format!(
                "ext: {total_blocks} blocks, first data block {first_data_block}"
            )));
        }
        let groups = (total_blocks - first_data_block as u64).div_ceil(blocks_per_group as u64);
        // The descriptor table is read whole, so its size must be plausible for the volume.
        if groups > u64::from(u32::MAX)
            || groups.saturating_mul(u64::from(desc_size)) > total_blocks.saturating_mul(block_size)
        {
            return Err(FilesystemError::Parse(format!(
                "ext: implausible group count {groups}"
            )));
        }
        let group_count = groups as u32;

        if inodes_count == 0 || inodes_per_group == 0 {
            return Err(FilesystemError::Parse(
                "ext: inodes_count or inodes_per_group is 0".into(),
            ));
        }

        if inode_size < 128 {
            return Err(FilesystemError::Parse(format!(
                "ext: invalid inode size {inode_size}"
            )));
        }

        // Read group descriptors
        // GDT starts at the block after the superblock block.
        // For 1K blocks, superblock is in block 1, GDT starts at block 2.
        // For 2K/4K blocks, superblock is in block 0, GDT starts at block 1.
        let sb_block = if block_size == 1024 { 1 } else { 0 };
        let gdt_block = sb_block + 1;
        let gdt_offset = partition_offset + gdt_block * block_size;
        let gdt_bytes_needed = group_count as usize * desc_size as usize;
        let mut gdt_buf = vec![0u8; gdt_bytes_needed];
        reader.seek(SeekFrom::Start(gdt_offset))?;
        reader.read_exact(&mut gdt_buf)?;

        let mut group_descriptors = Vec::with_capacity(group_count as usize);
        let mut total_free_blocks = 0u64;
        for i in 0..group_count as usize {
            let off = i * desc_size as usize;
            let d = &gdt_buf[off..];

            let block_bitmap_lo = le32(d, 0x00) as u64;
            let inode_bitmap_lo = le32(d, 0x04) as u64;
            let inode_table_lo = le32(d, 0x08) as u64;
            let free_blocks_lo = u16::from_le_bytes([d[0x0C], d[0x0D]]) as u32;
            let free_inodes_lo = u16::from_le_bytes([d[0x0E], d[0x0F]]) as u32;
            let flags = u16::from_le_bytes([d[0x12], d[0x13]]);
            let itable_unused_lo = u16::from_le_bytes([d[0x1C], d[0x1D]]) as u32;
            let itable_unused = if is_64bit && desc_size >= 64 {
                ((u16::from_le_bytes([d[0x32], d[0x33]]) as u32) << 16) | itable_unused_lo
            } else {
                itable_unused_lo
            };

            let (block_bitmap, inode_bitmap, inode_table, free_blocks, free_inodes) =
                if is_64bit && desc_size >= 64 {
                    let bb_hi = le32(d, 0x20) as u64;
                    let ib_hi = le32(d, 0x24) as u64;
                    let it_hi = le32(d, 0x28) as u64;
                    let fb_hi = u16::from_le_bytes([d[0x2C], d[0x2D]]) as u32;
                    let fi_hi = u16::from_le_bytes([d[0x2E], d[0x2F]]) as u32;
                    (
                        (bb_hi << 32) | block_bitmap_lo,
                        (ib_hi << 32) | inode_bitmap_lo,
                        (it_hi << 32) | inode_table_lo,
                        (fb_hi << 16) | free_blocks_lo,
                        (fi_hi << 16) | free_inodes_lo,
                    )
                } else {
                    (
                        block_bitmap_lo,
                        inode_bitmap_lo,
                        inode_table_lo,
                        free_blocks_lo,
                        free_inodes_lo,
                    )
                };

            total_free_blocks += free_blocks as u64;
            group_descriptors.push(GroupDescriptor {
                block_bitmap,
                inode_bitmap,
                inode_table,
                free_blocks,
                free_inodes,
                flags,
                itable_unused,
            });
        }

        Ok(Self {
            edit_blocker: ext_edit_blocker(feature_compat, feature_incompat, feature_ro_compat),
            gdt_csum: crate::ext_csum::gdt_csum_uuid(&sb),
            recovery_pending: crate::ext_journal::recovery_pending(&sb),
            blocks_per_group: blocks_per_group as u64,
            sparse_super: feature_ro_compat & 0x0001 != 0,
            reserved_gdt_blocks: u16::from_le_bytes([sb[0xCE], sb[0xCF]]) as u64,
            reader,
            partition_offset,
            block_size,
            total_blocks,
            inodes_per_group,
            inode_size,
            group_count,
            group_descriptors,
            label,
            ext_version,
            has_extents,
            is_64bit,
            desc_size,
            first_data_block,
            free_blocks: total_free_blocks,
            metadata_csum,
            csum_seed,
        })
    }

    /// Read a block from the partition.
    fn read_block(&mut self, block_num: u64) -> Result<Vec<u8>, FilesystemError> {
        let offset = self.partition_offset + block_num * self.block_size;
        self.reader.seek(SeekFrom::Start(offset))?;
        let mut buf = vec![0u8; self.block_size as usize];
        self.reader.read_exact(&mut buf)?;
        Ok(buf)
    }

    /// Read an inode by number (1-based).
    fn read_inode(&mut self, inode_num: u32) -> Result<InodeData, FilesystemError> {
        if inode_num == 0 {
            return Err(FilesystemError::InvalidData(
                "ext: inode 0 is invalid".into(),
            ));
        }

        let group = (inode_num - 1) / self.inodes_per_group;
        let index = (inode_num - 1) % self.inodes_per_group;

        if group >= self.group_count {
            return Err(FilesystemError::InvalidData(format!(
                "ext: inode {inode_num} is in group {group}, but only {gc} groups exist",
                gc = self.group_count
            )));
        }

        let gd = &self.group_descriptors[group as usize];
        let inode_table_offset = self.partition_offset
            + gd.inode_table * self.block_size
            + index as u64 * self.inode_size as u64;

        self.reader.seek(SeekFrom::Start(inode_table_offset))?;
        let mut buf = vec![0u8; self.inode_size as usize];
        self.reader.read_exact(&mut buf)?;

        let mode = u16::from_le_bytes([buf[0x00], buf[0x01]]) as u32;
        let uid_lo = u16::from_le_bytes([buf[0x02], buf[0x03]]) as u32;
        let size_lo = le32(&buf, 0x04) as u64;
        let mtime = le32(&buf, 0x10) as i64;
        let dtime = le32(&buf, 0x14);
        let links_count = u16::from_le_bytes([buf[0x1A], buf[0x1B]]);
        let flags = le32(&buf, 0x20);
        let gid_lo = u16::from_le_bytes([buf[0x18], buf[0x19]]) as u32;

        // i_block: 60 bytes at offset 0x28
        let mut block = [0u8; 60];
        block.copy_from_slice(&buf[0x28..0x64]);

        // High bits for uid/gid (at 0x78, 0x7A if inode_size >= 128)
        let uid_hi = if buf.len() >= 0x7A {
            u16::from_le_bytes([buf[0x78], buf[0x79]]) as u32
        } else {
            0
        };
        let gid_hi = if buf.len() >= 0x7C {
            u16::from_le_bytes([buf[0x7A], buf[0x7B]]) as u32
        } else {
            0
        };

        let uid = (uid_hi << 16) | uid_lo;
        let gid = (gid_hi << 16) | gid_lo;

        // Size: for regular files, size_hi at 0x6C
        let size_hi = le32(&buf, 0x6C) as u64;
        let xattr_hi = u16::from_le_bytes([buf[0x76], buf[0x77]]) as u64;
        let xattr_block = (xattr_hi << 32) | le32(&buf, 0x68) as u64;
        let ft = unix_file_type(mode);
        let size = if ft == UnixFileType::Regular || ft == UnixFileType::Unknown {
            (size_hi << 32) | size_lo
        } else {
            size_lo
        };

        Ok(InodeData {
            mode,
            uid,
            gid,
            size,
            mtime,
            links_count,
            dtime,
            flags,
            block,
            xattr_block,
        })
    }

    /// Get the list of physical block numbers for an inode's data.
    fn inode_data_blocks(&mut self, inode: &InodeData) -> Result<Vec<u64>, FilesystemError> {
        if inode.flags & EXT4_EXTENTS_FL != 0 || self.has_extents && is_extent_header(&inode.block)
        {
            self.read_extent_tree(&inode.block)
        } else {
            self.read_indirect_blocks(inode)
        }
    }

    /// Physical block of each logical block, in file order; 0 for a hole or an uninitialized extent.
    fn inode_read_map(&mut self, inode: &InodeData) -> Result<Vec<u64>, FilesystemError> {
        if !(inode.flags & EXT4_EXTENTS_FL != 0
            || self.has_extents && is_extent_header(&inode.block))
        {
            return self.read_indirect_blocks(inode);
        }
        let mut leaves = Vec::new();
        self.collect_extent_leaves(&inode.block, &mut leaves, 0)?;
        let mut map = Vec::new();
        for leaf in leaves {
            let (len, uninit) = match leaf.len > 32768 {
                true => (leaf.len - 32768, true),
                false => (leaf.len, false),
            };
            let at = leaf.logical_block as usize;
            if map.len() < at + len as usize {
                map.resize(at + len as usize, 0);
            }
            for j in 0..len as usize {
                map[at + j] = if uninit {
                    0
                } else {
                    leaf.physical_block + j as u64
                };
            }
        }
        Ok(map)
    }

    fn collect_extent_leaves(
        &mut self,
        node: &[u8],
        out: &mut Vec<ExtentLeaf>,
        depth: u32,
    ) -> Result<(), FilesystemError> {
        let header = parse_extent_header(node)?;
        if depth > 8 {
            return Err(FilesystemError::InvalidData(
                "ext: extent tree too deep".into(),
            ));
        }
        if header.depth == 0 {
            for i in 0..header.entries as usize {
                let off = 12 + i * 12;
                if off + 12 > node.len() {
                    break;
                }
                out.push(parse_one_extent_leaf(node, off));
            }
            return Ok(());
        }
        for idx in parse_extent_indices(node, header.entries) {
            let child = self.read_block(idx.child_block)?;
            check_child_depth(&header, &child)?;
            self.collect_extent_leaves(&child, out, depth + 1)?;
        }
        Ok(())
    }

    /// Stream inode data to a writer up to `max_bytes`. Avoids the full-file
    /// allocation in `read_inode_data`; used by `write_file_to`.
    fn write_inode_data_to(
        &mut self,
        inode: &InodeData,
        writer: &mut dyn std::io::Write,
        max_bytes: u64,
    ) -> Result<u64, FilesystemError> {
        let blocks = self.inode_read_map(inode)?;
        let limit = inode.size.min(max_bytes);
        let block_size = self.block_size as usize;
        let zeros = vec![0u8; block_size];
        let mut written: u64 = 0;
        let count = limit.div_ceil(block_size as u64) as usize;

        // Past the last extent is a hole too, up to the size.
        for i in 0..count {
            let block_num = blocks.get(i).copied().unwrap_or(0);
            let remaining = limit - written;
            let to_write = (block_size as u64).min(remaining) as usize;
            if block_num == 0 {
                writer.write_all(&zeros[..to_write])?;
            } else {
                let block_data = self.read_block(block_num)?;
                let n = to_write.min(block_data.len());
                writer.write_all(&block_data[..n])?;
            }
            written += to_write as u64;
        }
        Ok(written)
    }

    /// Read all data for an inode.
    fn read_inode_data(
        &mut self,
        inode: &InodeData,
        max_bytes: usize,
    ) -> Result<Vec<u8>, FilesystemError> {
        let blocks = self.inode_read_map(inode)?;
        let mut data = Vec::new();
        let limit = (inode.size as usize).min(max_bytes);
        let count = limit.div_ceil(self.block_size as usize);

        for i in 0..count {
            let block_num = blocks.get(i).copied().unwrap_or(0);
            if block_num == 0 {
                // Sparse block — fill with zeros
                let chunk = self.block_size as usize;
                let need = (limit - data.len()).min(chunk);
                data.extend(disk_core::repeat_n(0u8, need));
            } else {
                let block_data = self.read_block(block_num)?;
                let need = (limit - data.len()).min(block_data.len());
                data.extend_from_slice(&block_data[..need]);
            }
        }

        data.truncate(limit);
        Ok(data)
    }

    /// Read the symlink target from an inode.
    fn read_symlink_target(&mut self, inode: &InodeData) -> Result<String, FilesystemError> {
        // Fast symlink: target stored in i_block if size < 60 and no extents
        if inode.size < 60 && inode.flags & EXT4_EXTENTS_FL == 0 {
            let len = inode.size as usize;
            let target = &inode.block[..len];
            return Ok(String::from_utf8_lossy(target).to_string());
        }

        // Slow symlink: target stored in data blocks. A target is a path (PATH_MAX 4096); a
        // larger size is corruption and must not size the read.
        let data = self.read_inode_data(inode, (inode.size as usize).min(4096))?;
        // Strip trailing null if present
        let len = data.iter().position(|&b| b == 0).unwrap_or(data.len());
        Ok(String::from_utf8_lossy(&data[..len]).to_string())
    }

    // ---- Extent tree reading ----

    fn read_extent_tree(&mut self, block_field: &[u8]) -> Result<Vec<u64>, FilesystemError> {
        let header = parse_extent_header(block_field)?;
        if header.depth == 0 {
            // Leaf node — parse extents directly from i_block
            Ok(parse_extent_leaves(block_field, header.entries))
        } else {
            // Internal node — recursively read child blocks
            let indices = parse_extent_indices(block_field, header.entries);
            let mut all_blocks = Vec::new();
            for idx in indices {
                let child_data = self.read_block(idx.child_block)?;
                check_child_depth(&header, &child_data)?;
                self.read_extent_node(&child_data, &mut all_blocks)?;
            }
            Ok(all_blocks)
        }
    }

    fn read_extent_node(
        &mut self,
        block_data: &[u8],
        all_blocks: &mut Vec<u64>,
    ) -> Result<(), FilesystemError> {
        let header = parse_extent_header(block_data)?;
        if header.depth == 0 {
            let blocks = parse_extent_leaves(block_data, header.entries);
            all_blocks.extend(blocks);
        } else {
            let indices = parse_extent_indices(block_data, header.entries);
            for idx in indices {
                let child_data = self.read_block(idx.child_block)?;
                check_child_depth(&header, &child_data)?;
                self.read_extent_node(&child_data, all_blocks)?;
            }
        }
        Ok(())
    }

    // ---- Indirect block reading ----

    fn read_indirect_blocks(&mut self, inode: &InodeData) -> Result<Vec<u64>, FilesystemError> {
        let mut blocks = Vec::new();
        let ptrs_per_block = self.block_size as usize / 4;

        // 12 direct blocks
        for i in 0..12 {
            let bnum = le32(&inode.block, i * 4) as u64;
            blocks.push(bnum);
        }

        // Single indirect (block 12)
        let single_ind = le32(&inode.block, 48) as u64;
        if single_ind != 0 {
            let ind_data = self.read_block(single_ind)?;
            for i in 0..ptrs_per_block {
                blocks.push(le32(&ind_data, i * 4) as u64);
            }
        } else {
            blocks.extend(disk_core::repeat_n(0u64, ptrs_per_block));
        }

        // Double indirect (block 13)
        let double_ind = le32(&inode.block, 52) as u64;
        if double_ind != 0 {
            let ind1 = self.read_block(double_ind)?;
            for i in 0..ptrs_per_block {
                let ind2_blk = le32(&ind1, i * 4) as u64;
                if ind2_blk != 0 {
                    let ind2 = self.read_block(ind2_blk)?;
                    for j in 0..ptrs_per_block {
                        blocks.push(le32(&ind2, j * 4) as u64);
                    }
                } else {
                    // Sparse — push zeros for the whole range
                    blocks.extend(disk_core::repeat_n(0u64, ptrs_per_block));
                }
            }
        } else if le32(&inode.block, 56) != 0 {
            blocks.extend(disk_core::repeat_n(0u64, ptrs_per_block * ptrs_per_block));
        }

        // Triple indirect (block 14)
        let triple_ind = le32(&inode.block, 56) as u64;
        if triple_ind != 0 {
            let ind1 = self.read_block(triple_ind)?;
            for i in 0..ptrs_per_block {
                let ind2_blk = le32(&ind1, i * 4) as u64;
                if ind2_blk != 0 {
                    let ind2 = self.read_block(ind2_blk)?;
                    for j in 0..ptrs_per_block {
                        let ind3_blk = le32(&ind2, j * 4) as u64;
                        if ind3_blk != 0 {
                            let ind3 = self.read_block(ind3_blk)?;
                            for k in 0..ptrs_per_block {
                                blocks.push(le32(&ind3, k * 4) as u64);
                            }
                        } else {
                            blocks.extend(disk_core::repeat_n(0u64, ptrs_per_block));
                        }
                    }
                } else {
                    blocks.extend(disk_core::repeat_n(0u64, ptrs_per_block * ptrs_per_block));
                }
            }
        }

        Ok(blocks)
    }

    // ---- Directory parsing ----

    fn parse_directory(&self, data: &[u8]) -> Vec<DirEntry> {
        let mut entries = Vec::new();
        let mut offset = 0;

        while offset + 8 <= data.len() {
            let inode = le32(data, offset);
            let rec_len = u16::from_le_bytes([data[offset + 4], data[offset + 5]]) as usize;
            let name_len = data[offset + 6] as usize;
            let file_type = data[offset + 7];

            if rec_len == 0 || offset + rec_len > data.len() {
                break;
            }

            if inode != 0 && name_len > 0 && offset + 8 + name_len <= data.len() {
                let name =
                    String::from_utf8_lossy(&data[offset + 8..offset + 8 + name_len]).to_string();

                // Skip . and ..
                if name != "." && name != ".." {
                    entries.push(DirEntry {
                        inode,
                        name,
                        file_type,
                    });
                }
            }

            offset += rec_len;
        }

        entries
    }

    /// Build a FileEntry from a directory entry by reading its inode.
    fn dir_entry_to_file_entry(
        &mut self,
        de: &DirEntry,
        parent_path: &str,
    ) -> Result<FileEntry, FilesystemError> {
        let path = if parent_path == "/" {
            format!("/{}", de.name)
        } else {
            format!("{}/{}", parent_path, de.name)
        };

        let inode = self.read_inode(de.inode)?;
        let mut fe = unix_entry_from_inode(
            &de.name,
            &path,
            inode.mode,
            inode.size,
            de.inode as u64,
            inode.mtime,
            inode.uid,
            inode.gid,
        );

        // For symlinks, read the target
        if fe.entry_type == EntryType::Symlink {
            match self.read_symlink_target(&inode) {
                Ok(target) => fe.symlink_target = Some(target),
                Err(_) => fe.symlink_target = Some("(unreadable)".to_string()),
            }
        }

        // Override entry type from directory file_type field if inode mode is 0
        // (some ext implementations may have mode=0 in corrupt inodes)
        if inode.mode == 0 && de.file_type != 0 {
            fe.entry_type = match de.file_type {
                FT_REG_FILE => EntryType::File,
                FT_DIR => EntryType::Directory,
                FT_SYMLINK => EntryType::Symlink,
                FT_CHRDEV | FT_BLKDEV | FT_FIFO | FT_SOCK => EntryType::Special,
                _ => EntryType::File,
            };
        }

        Ok(fe)
    }

    /// Read a block bitmap for a group and find the highest set bit.
    pub fn read_block_bitmap(&mut self, group: usize) -> Result<Vec<u8>, FilesystemError> {
        let gd = &self.group_descriptors[group];
        // A BLOCK_UNINIT bitmap was never written; its on-disk block is not the group's state.
        if gd.flags & 0x0002 != 0 {
            return Ok(self.uninit_block_bitmap(group));
        }
        self.read_block(gd.block_bitmap)
    }

    /// A `BLOCK_UNINIT` group's bitmap as the kernel builds it: only its superblock backup, GDT
    /// and any flex_bg bitmaps / inode tables placed here in use, plus a short last group's padding.
    fn uninit_block_bitmap(&self, group: usize) -> Vec<u8> {
        let bs = self.block_size;
        let mut out = vec![0u8; bs as usize];
        let start = self.first_data_block as u64 + group as u64 * self.blocks_per_group;
        let len = (self.total_blocks - start).min(self.blocks_per_group);
        let mut mark = |b: u64| {
            if (start..start + len).contains(&b) {
                let bit = b - start;
                out[(bit / 8) as usize] |= 1 << (bit % 8);
            }
        };
        if has_superblock_backup(group as u32, self.sparse_super) {
            let gdt = (self.group_count as u64 * self.desc_size as u64).div_ceil(bs);
            for b in start..start + 1 + gdt + self.reserved_gdt_blocks {
                mark(b);
            }
        }
        let table = (self.inodes_per_group as u64 * self.inode_size as u64).div_ceil(bs);
        for gd in &self.group_descriptors {
            mark(gd.block_bitmap);
            mark(gd.inode_bitmap);
            for b in gd.inode_table..gd.inode_table + table {
                mark(b);
            }
        }
        for bit in len..bs * 8 {
            out[(bit / 8) as usize] |= 1 << (bit % 8);
        }
        out
    }

    /// Read a group's inode bitmap block.
    pub(crate) fn read_inode_bitmap(&mut self, group: usize) -> Result<Vec<u8>, FilesystemError> {
        let gd = &self.group_descriptors[group];
        if gd.flags & BG_INODE_UNINIT != 0 {
            // Never written: no inode is used, whatever the disk held there before.
            let mut map = vec![0u8; self.block_size as usize];
            for bit in self.inodes_per_group as usize..map.len() * 8 {
                map[bit / 8] |= 1 << (bit % 8);
            }
            return Ok(map);
        }
        self.read_block(gd.inode_bitmap)
    }

    /// Snapshot the geometry + group descriptors the fsck module needs.
    /// Read `len` bytes from an absolute offset (checksum audit / resealing reads
    /// back the superblock / descriptor / bitmap it is about to verify or stamp).
    pub(crate) fn read_raw(&mut self, offset: u64, len: usize) -> Result<Vec<u8>, FilesystemError> {
        self.reader.seek(SeekFrom::Start(offset))?;
        let mut buf = vec![0u8; len];
        self.reader.read_exact(&mut buf)?;
        Ok(buf)
    }

    pub(crate) fn fsck_geometry(&mut self) -> Result<(ExtGeom, Vec<ExtGroup>), FilesystemError> {
        self.reader
            .seek(SeekFrom::Start(self.partition_offset + SUPERBLOCK_OFFSET))?;
        let mut sb = [0u8; SUPERBLOCK_SIZE];
        self.reader.read_exact(&mut sb)?;

        let inodes_count = le32(&sb, 0x00);
        let free_blocks_lo = le32(&sb, 0x0C) as u64;
        let free_inodes = le32(&sb, 0x10);
        let blocks_per_group = le32(&sb, 0x20);
        let first_ino = match le32(&sb, 0x54) {
            0 => 11,
            v => v,
        };
        let ro_compat = le32(&sb, 0x64);
        let incompat = le32(&sb, 0x60);
        let sparse_super = ro_compat & 0x0001 != 0;
        // metadata_csum (0x400) or the older uninit_bg/GDT_CSUM (0x10).
        let checksummed = ro_compat & 0x0410 != 0;
        let metadata_csum = ro_compat & 0x0400 != 0;
        let csum_seed = crate::ext_csum::volume_seed(&sb);
        let is_64bit = incompat & 0x0080 != 0;
        let free_blocks = if is_64bit {
            ((le32(&sb, 0x158) as u64) << 32) | free_blocks_lo
        } else {
            free_blocks_lo
        };

        let geom = ExtGeom {
            partition_offset: self.partition_offset,
            block_size: self.block_size,
            total_blocks: self.total_blocks,
            blocks_per_group,
            first_data_block: self.first_data_block,
            inodes_count,
            inodes_per_group: self.inodes_per_group,
            inode_size: self.inode_size,
            first_ino,
            group_count: self.group_count,
            desc_size: self.desc_size,
            sparse_super,
            checksummed,
            metadata_csum,
            gdt_csum: self.gdt_csum,
            csum_seed,
            free_blocks,
            free_inodes,
        };
        let groups = self
            .group_descriptors
            .iter()
            .map(|g| ExtGroup {
                block_bitmap: g.block_bitmap,
                inode_bitmap: g.inode_bitmap,
                inode_table: g.inode_table,
                free_blocks: g.free_blocks,
                free_inodes: g.free_inodes,
            })
            .collect();
        Ok((geom, groups))
    }

    /// Read the fsck-relevant fields of inode `inum` (1-based).
    /// True for an inode in lazily initialised space (`INODE_UNINIT`, or past the group's
    /// `itable_unused` mark): never written, so its bytes are whatever the disk held.
    pub(crate) fn fsck_inode_never_used(&self, inum: u32, checksummed: bool) -> bool {
        if !checksummed || inum == 0 || self.inodes_per_group == 0 {
            return false;
        }
        let group = ((inum - 1) / self.inodes_per_group) as usize;
        let idx = (inum - 1) % self.inodes_per_group;
        let Some(gd) = self.group_descriptors.get(group) else {
            return false;
        };
        gd.flags & BG_INODE_UNINIT != 0
            || idx >= self.inodes_per_group.saturating_sub(gd.itable_unused)
    }

    pub(crate) fn fsck_read_inode(&mut self, inum: u32) -> Result<FsckInode, FilesystemError> {
        let ino = self.read_inode(inum)?;
        Ok(FsckInode {
            mode: ino.mode,
            links_count: ino.links_count,
            dtime: ino.dtime,
            size: ino.size,
            flags: ino.flags,
            block: ino.block,
            xattr_block: ino.xattr_block,
        })
    }

    /// Why the bitmaps on disk don't say which blocks are in use, if they don't.
    fn bitmaps_untrusted(&self) -> Option<&str> {
        match &self.edit_blocker {
            Some(why) => Some(why),
            None => self
                .recovery_pending
                .then_some("its journal holds changes not yet made"),
        }
    }

    pub(crate) fn edit_blocker(&self) -> Option<&str> {
        self.edit_blocker.as_deref()
    }

    pub(crate) fn needs_recovery(&self) -> bool {
        self.recovery_pending
    }

    /// Blocks of ext4's orphan file, whether or not it lists anything.
    fn orphan_file_blocks(&mut self) -> Result<Vec<u64>, FilesystemError> {
        let sb = self.read_raw(self.partition_offset + SUPERBLOCK_OFFSET, SUPERBLOCK_SIZE)?;
        if le32(&sb, 0x5C) & crate::ext_journal::COMPAT_ORPHAN_FILE == 0 {
            return Ok(Vec::new());
        }
        self.inode_block_map(le32(&sb, 0x280))
    }

    /// The multi-mount protection block, which no inode owns.
    pub(crate) fn mmp_block(&mut self) -> Result<Option<u64>, FilesystemError> {
        let sb = self.read_raw(self.partition_offset + SUPERBLOCK_OFFSET, SUPERBLOCK_SIZE)?;
        let block = u64::from(le32(&sb, 0x168)) | u64::from(le32(&sb, 0x16C)) << 32;
        Ok((le32(&sb, 0x60) & 0x0100 != 0 && block != 0).then_some(block))
    }

    #[cfg(test)]
    pub(crate) fn into_reader(self) -> R {
        self.reader
    }

    pub(crate) fn volume_offset(&self) -> u64 {
        self.partition_offset
    }

    pub(crate) fn block_len(&self) -> usize {
        self.block_size as usize
    }

    pub(crate) fn block_count(&self) -> u64 {
        self.total_blocks
    }

    /// Read one block, refusing a number past the end of the volume.
    pub(crate) fn read_volume_block(&mut self, block: u64) -> Result<Vec<u8>, FilesystemError> {
        if block >= self.total_blocks {
            return Err(FilesystemError::InvalidData(format!(
                "ext: block {block} is outside the volume"
            )));
        }
        self.read_block(block)
    }

    /// Physical block of each logical block of inode `inum`; 0 for a hole.
    pub(crate) fn inode_block_map(&mut self, inum: u32) -> Result<Vec<u64>, FilesystemError> {
        let ino = self.read_inode(inum)?;
        if ino.flags & EXT4_EXTENTS_FL != 0 {
            // No journal or orphan file is longer than its volume, so a damaged one sizes nothing.
            let mut leaves = Vec::new();
            self.collect_extent_leaves(&ino.block, &mut leaves, 0)?;
            let end = |l: &ExtentLeaf| l.logical_block as u64 + l.len as u64;
            if leaves.iter().any(|l| end(l) > self.total_blocks) {
                return Err(FilesystemError::InvalidData(format!(
                    "ext: inode {inum} is longer than the volume"
                )));
            }
        }
        self.inode_read_map(&ino)
    }

    /// Whether `ino` still has written blocks past its size, as a truncate cut off midway leaves it.
    pub(crate) fn has_blocks_past_end(&mut self, ino: &FsckInode) -> Result<bool, FilesystemError> {
        let extents = ino.flags & EXT4_EXTENTS_FL != 0;
        if ino.mode & 0xF000 == 0xA000 && ino.size < 60 && !extents {
            return Ok(false);
        }
        let keep = ino.size.div_ceil(self.block_size);
        if extents {
            let mut leaves = Vec::new();
            self.collect_extent_leaves(&ino.block, &mut leaves, 0)?;
            // Preallocated (uninitialized) space past the end is legitimate.
            return Ok(leaves
                .iter()
                .any(|l| l.len <= 32768 && l.logical_block as u64 + l.len as u64 > keep));
        }
        let per = self.block_size / 4;
        let mut base = 12;
        for i in 0..12 {
            if i as u64 >= keep && le32(&ino.block, i * 4) != 0 {
                return Ok(true);
            }
        }
        for depth in 0..3u32 {
            let top = le32(&ino.block, 48 + depth as usize * 4) as u64;
            if self.pointers_reach_past(top, depth, base, keep)? {
                return Ok(true);
            }
            base += per.pow(depth + 1);
        }
        Ok(false)
    }

    /// Whether pointer block `block`, covering the logical blocks from `base`, maps any at or past `keep`.
    fn pointers_reach_past(
        &mut self,
        block: u64,
        depth: u32,
        base: u64,
        keep: u64,
    ) -> Result<bool, FilesystemError> {
        if block == 0 {
            return Ok(false);
        }
        let per = self.block_size / 4;
        let step = per.pow(depth);
        let table = self.read_volume_block(block)?;
        for i in 0..per {
            let at = base + i * step;
            let child = le32(&table, i as usize * 4) as u64;
            if child == 0 || at + step <= keep {
                continue;
            }
            if depth == 0 || self.pointers_reach_past(child, depth - 1, at, keep)? {
                return Ok(true);
            }
        }
        // A pointer block kept with nothing past the end in it belongs to the file still.
        Ok(false)
    }

    /// Whether `group` has inodes with links in the part its descriptor says was never used.
    pub(crate) fn unused_inodes_hold_files(
        &mut self,
        group: usize,
    ) -> Result<bool, FilesystemError> {
        let first = group as u32 * self.inodes_per_group + 1;
        for inum in first..first + self.inodes_per_group {
            if inum > 10 && self.fsck_inode_never_used(inum, true) {
                let ino = self.read_inode(inum)?;
                if ino.mode != 0 && ino.links_count != 0 {
                    return Ok(true);
                }
            }
        }
        Ok(false)
    }

    pub(crate) fn inode_in_use(&mut self, inum: u32) -> Result<bool, FilesystemError> {
        let group = ((inum - 1) / self.inodes_per_group) as usize;
        let bit = (inum - 1) % self.inodes_per_group;
        if self.group_descriptors[group].flags & BG_INODE_UNINIT != 0 {
            return Ok(false);
        }
        let map = self.read_inode_bitmap(group)?;
        Ok(map[(bit / 8) as usize] & (1 << (bit % 8)) != 0)
    }

    /// The `i_generation` of inode `inum` (needed to checksum what it owns).
    pub(crate) fn inode_generation(&mut self, inum: u32) -> Result<u32, FilesystemError> {
        let group = inum.wrapping_sub(1) / self.inodes_per_group;
        if group >= self.group_count {
            return Err(FilesystemError::InvalidData(format!(
                "ext: no inode {inum}"
            )));
        }
        let index = (inum - 1) % self.inodes_per_group;
        let inode_table = self.group_descriptors[group as usize].inode_table;
        let offset = self.partition_offset
            + inode_table * self.block_size
            + index as u64 * self.inode_size as u64
            + 0x64;
        self.reader.seek(SeekFrom::Start(offset))?;
        let mut b = [0u8; 4];
        self.reader.read_exact(&mut b)?;
        Ok(u32::from_le_bytes(b))
    }

    /// Read the superblock and descriptors again, after something wrote them behind this struct.
    pub(crate) fn reload(&mut self) -> Result<(), FilesystemError> {
        // Named field by field, so a new one can't be forgotten: a replay may even change the size.
        let ExtFilesystem {
            reader: _,
            partition_offset: _,
            blocks_per_group,
            sparse_super,
            reserved_gdt_blocks,
            block_size,
            total_blocks,
            inodes_per_group,
            inode_size,
            group_count,
            group_descriptors,
            label,
            ext_version,
            has_extents,
            is_64bit,
            desc_size,
            first_data_block,
            free_blocks,
            metadata_csum,
            gdt_csum,
            edit_blocker,
            recovery_pending,
            csum_seed,
        } = ExtFilesystem::open(&mut self.reader, self.partition_offset)?;
        self.blocks_per_group = blocks_per_group;
        self.sparse_super = sparse_super;
        self.reserved_gdt_blocks = reserved_gdt_blocks;
        self.block_size = block_size;
        self.total_blocks = total_blocks;
        self.inodes_per_group = inodes_per_group;
        self.inode_size = inode_size;
        self.group_count = group_count;
        self.group_descriptors = group_descriptors;
        self.label = label;
        self.ext_version = ext_version;
        self.has_extents = has_extents;
        self.is_64bit = is_64bit;
        self.desc_size = desc_size;
        self.first_data_block = first_data_block;
        self.free_blocks = free_blocks;
        self.metadata_csum = metadata_csum;
        self.gdt_csum = gdt_csum;
        self.edit_blocker = edit_blocker;
        self.recovery_pending = recovery_pending;
        self.csum_seed = csum_seed;
        Ok(())
    }

    /// All physical blocks an inode occupies — data blocks *and* the metadata
    /// blocks that describe them (indirect pointer blocks, extent-tree index
    /// nodes). Returns empty for inodes that don't reference blocks (free,
    /// device / fifo / socket, inline data, fast symlinks).
    pub(crate) fn fsck_owned_blocks(
        &mut self,
        ino: &FsckInode,
    ) -> Result<Vec<u64>, FilesystemError> {
        const EXT4_INLINE_DATA_FL: u32 = 0x1000_0000;
        const S_IFMT: u32 = 0xF000;
        const S_IFREG: u32 = 0x8000;
        const S_IFDIR: u32 = 0x4000;
        const S_IFLNK: u32 = 0xA000;

        if ino.flags & EXT4_INLINE_DATA_FL != 0 {
            return Ok(Vec::new());
        }
        match ino.mode & S_IFMT {
            S_IFREG | S_IFDIR => {}
            S_IFLNK => {
                // Fast symlink: target is stored inline in i_block, not blocks.
                if ino.size < 60 && ino.flags & EXT4_EXTENTS_FL == 0 {
                    return Ok(Vec::new());
                }
            }
            _ => return Ok(Vec::new()),
        }

        let mut out = Vec::new();
        let uses_extents =
            ino.flags & EXT4_EXTENTS_FL != 0 || (self.has_extents && is_extent_header(&ino.block));
        if uses_extents {
            self.fsck_extent_blocks(&ino.block, &mut out)?;
        } else {
            self.fsck_indirect_blocks(ino, &mut out)?;
        }
        out.retain(|&b| b >= 1 && b < self.total_blocks);
        Ok(out)
    }

    fn fsck_extent_blocks(
        &mut self,
        node: &[u8],
        out: &mut Vec<u64>,
    ) -> Result<(), FilesystemError> {
        let header = parse_extent_header(node)?;
        if header.depth == 0 {
            out.extend(parse_extent_leaves(node, header.entries));
        } else {
            for idx in parse_extent_indices(node, header.entries) {
                out.push(idx.child_block); // the index node is metadata
                let child = self.read_block(idx.child_block)?;
                check_child_depth(&header, &child)?;
                self.fsck_extent_blocks(&child, out)?;
            }
        }
        Ok(())
    }

    fn fsck_indirect_blocks(
        &mut self,
        ino: &FsckInode,
        out: &mut Vec<u64>,
    ) -> Result<(), FilesystemError> {
        let ppb = self.block_size as usize / 4;
        // 12 direct.
        for i in 0..12 {
            let b = le32(&ino.block, i * 4) as u64;
            if b != 0 {
                out.push(b);
            }
        }
        // Single indirect: the pointer block + its targets.
        let si = le32(&ino.block, 48) as u64;
        if si != 0 {
            out.push(si);
            let d = self.read_block(si)?;
            for i in 0..ppb {
                let b = le32(&d, i * 4) as u64;
                if b != 0 {
                    out.push(b);
                }
            }
        }
        // Double indirect.
        let di = le32(&ino.block, 52) as u64;
        if di != 0 {
            out.push(di);
            let d1 = self.read_block(di)?;
            for i in 0..ppb {
                let b2 = le32(&d1, i * 4) as u64;
                if b2 != 0 {
                    out.push(b2);
                    let d2 = self.read_block(b2)?;
                    for j in 0..ppb {
                        let b = le32(&d2, j * 4) as u64;
                        if b != 0 {
                            out.push(b);
                        }
                    }
                }
            }
        }
        // Triple indirect.
        let ti = le32(&ino.block, 56) as u64;
        if ti != 0 {
            out.push(ti);
            let d1 = self.read_block(ti)?;
            for i in 0..ppb {
                let b2 = le32(&d1, i * 4) as u64;
                if b2 != 0 {
                    out.push(b2);
                    let d2 = self.read_block(b2)?;
                    for j in 0..ppb {
                        let b3 = le32(&d2, j * 4) as u64;
                        if b3 != 0 {
                            out.push(b3);
                            let d3 = self.read_block(b3)?;
                            for k in 0..ppb {
                                let b = le32(&d3, k * 4) as u64;
                                if b != 0 {
                                    out.push(b);
                                }
                            }
                        }
                    }
                }
            }
        }
        Ok(())
    }
}

impl<R: Read + Seek + Send> Filesystem for ExtFilesystem<R> {
    fn root(&mut self) -> Result<FileEntry, FilesystemError> {
        let inode = self.read_inode(EXT_ROOT_INO)?;
        Ok(unix_entry_from_inode(
            "/",
            "/",
            inode.mode,
            0,
            EXT_ROOT_INO as u64,
            inode.mtime,
            inode.uid,
            inode.gid,
        ))
    }

    fn list_directory(&mut self, entry: &FileEntry) -> Result<Vec<FileEntry>, FilesystemError> {
        if !entry.is_directory() {
            return Err(FilesystemError::NotADirectory(entry.path.clone()));
        }

        let inode = self.read_inode(entry.location as u32)?;
        // ext4 directories stop at 2 GiB with large_dir, but a listing over 256 MiB is a
        // corrupt size, not something to allocate.
        if inode.size > 256 << 20 {
            return Err(FilesystemError::Parse(format!(
                "ext: directory inode {} claims {} bytes",
                entry.location, inode.size
            )));
        }
        let data = self.read_inode_data(&inode, inode.size as usize)?;
        let dir_entries = self.parse_directory(&data);

        let mut entries = Vec::with_capacity(dir_entries.len());
        for de in &dir_entries {
            match self.dir_entry_to_file_entry(de, &entry.path) {
                Ok(fe) => entries.push(fe),
                Err(_) => {
                    // Skip entries with unreadable inodes
                    continue;
                }
            }
        }

        // Sort: directories first, then alphabetically (case-insensitive)
        entries.sort_by(|a, b| {
            let a_is_dir = a.is_directory() as u8;
            let b_is_dir = b.is_directory() as u8;
            b_is_dir
                .cmp(&a_is_dir)
                .then_with(|| a.name.to_lowercase().cmp(&b.name.to_lowercase()))
        });

        Ok(entries)
    }

    fn read_file(
        &mut self,
        entry: &FileEntry,
        max_bytes: usize,
    ) -> Result<Vec<u8>, FilesystemError> {
        if entry.is_directory() {
            return Err(FilesystemError::NotADirectory(entry.path.clone()));
        }

        let inode = self.read_inode(entry.location as u32)?;
        self.read_inode_data(&inode, max_bytes)
    }

    fn write_file_to(
        &mut self,
        entry: &FileEntry,
        writer: &mut dyn std::io::Write,
    ) -> Result<u64, FilesystemError> {
        if entry.is_directory() {
            return Err(FilesystemError::NotADirectory(entry.path.clone()));
        }
        let inode = self.read_inode(entry.location as u32)?;
        self.write_inode_data_to(&inode, writer, inode.size)
    }

    fn volume_label(&self) -> Option<&str> {
        self.label.as_deref()
    }

    fn fs_type(&self) -> &str {
        self.ext_version.name()
    }

    fn fsck(&mut self) -> Option<Result<disk_core::fsck::FsckResult, FilesystemError>> {
        Some(crate::ext_fsck::fsck_ext(self))
    }

    fn validate_name(&self, name: &str) -> Result<(), FilesystemError> {
        validate_ext_name(name)
    }

    fn total_size(&self) -> u64 {
        self.total_blocks * self.block_size
    }

    fn used_size(&self) -> u64 {
        (self.total_blocks - self.free_blocks) * self.block_size
    }

    fn last_data_byte(&mut self) -> Result<u64, FilesystemError> {
        if let Some(why) = self.bitmaps_untrusted() {
            log::warn!("ext: {why}; the whole volume counts as used");
            return Ok(self.total_blocks * self.block_size);
        }
        let mut highest_block: u64 = 0;
        let blocks_per_group = self.blocks_per_group;

        // This value is the trim point for a layout-preserving backup - it *is*
        // the imaged size - so getting it wrong silently images the whole
        // partition. On PowerPC it comes back as the entire volume where the
        // desktop returns the used extent, with no error on either side, so the
        // geometry and the per-group scan are logged to find where they diverge.
        log::debug!(
            "ext last_data_byte: block_size={} total_blocks={} group_count={} \
             first_data_block={} blocks_per_group={}",
            self.block_size,
            self.total_blocks,
            self.group_count,
            self.first_data_block,
            blocks_per_group,
        );

        for group in 0..self.group_count as usize {
            let bitmap_block = self.group_descriptors[group].block_bitmap;
            let bitmap_data = self.read_block_bitmap(group)?;

            // Calculate how many blocks are in this group
            let group_start = self.first_data_block as u64 + group as u64 * blocks_per_group;
            let group_blocks = if group as u32 == self.group_count - 1 {
                // Last group may be smaller
                (self.total_blocks - group_start).min(blocks_per_group)
            } else {
                blocks_per_group
            };

            let bm = BitmapReader::new(&bitmap_data, group_blocks);
            let highest = bm.highest_set_bit();
            log::debug!(
                "ext last_data_byte: group {group}: bitmap_block={bitmap_block} \
                 bitmap_len={} group_start={group_start} group_blocks={group_blocks} \
                 set_bits={} highest_set_bit={highest:?} first_bytes={:02x?}",
                bitmap_data.len(),
                bm.count_set_bits(),
                &bitmap_data[..bitmap_data.len().min(8)],
            );
            if let Some(highest_in_group) = highest {
                let absolute_block = group_start + highest_in_group;
                if absolute_block > highest_block {
                    highest_block = absolute_block;
                }
            }
        }

        // Return byte offset of the end of the highest used block
        let end = (highest_block + 1) * self.block_size;
        log::debug!("ext last_data_byte: highest_block={highest_block} -> {end} bytes");
        Ok(end)
    }
}

// ---- ext Editing Support ----

/// Validate a filename for ext2/3/4.
fn validate_ext_name(name: &str) -> Result<(), FilesystemError> {
    if name.is_empty() {
        return Err(FilesystemError::InvalidData(
            "filename is empty — pick a non-blank name".into(),
        ));
    }
    if name == "." || name == ".." {
        return Err(FilesystemError::InvalidData(
            "'.' and '..' are reserved on ext — rename the file".into(),
        ));
    }
    let byte_len = name.len();
    if byte_len > 255 {
        return Err(FilesystemError::InvalidData(format!(
            "filename is too long ({byte_len} bytes); ext allows up to 255 bytes — \
             shorten the name (note: accented and non-ASCII characters take multiple bytes)"
        )));
    }
    if name.contains('/') {
        return Err(FilesystemError::InvalidData(
            "filename contains '/', which ext uses as a path separator — rename the file".into(),
        ));
    }
    if name.contains('\0') {
        return Err(FilesystemError::InvalidData(
            "filename contains a NUL byte — rename the file".into(),
        ));
    }
    Ok(())
}

/// Compute the actual size of a directory entry (header + name, rounded to 4 bytes).
fn dir_entry_actual_len(name_len: usize) -> usize {
    // Header is 8 bytes: inode(4) + rec_len(2) + name_len(1) + file_type(1)
    let raw = 8 + name_len;
    (raw + 3) & !3 // round up to 4-byte boundary
}

impl<R: Read + Write + Seek + Send> ExtFilesystem<R> {
    // ---- fsck repair helpers ----

    /// Write `bytes` at an absolute offset (superblock / GDT free-count patches).
    pub(crate) fn write_raw(&mut self, offset: u64, bytes: &[u8]) -> Result<(), FilesystemError> {
        // Past the end lies another partition.
        let end = self.partition_offset + self.total_blocks * self.block_size;
        if offset < self.partition_offset || offset + bytes.len() as u64 > end {
            return Err(FilesystemError::InvalidData(
                "ext: refusing to write outside the volume; check it first".into(),
            ));
        }
        self.reader.seek(SeekFrom::Start(offset))?;
        self.reader.write_all(bytes)?;
        Ok(())
    }

    /// Overwrite a group's block bitmap block.
    pub(crate) fn write_block_bitmap(
        &mut self,
        group: usize,
        data: &[u8],
    ) -> Result<(), FilesystemError> {
        let bb = self.group_descriptors[group].block_bitmap;
        self.write_block(bb, data)
    }

    /// Overwrite a group's inode bitmap block.
    pub(crate) fn write_inode_bitmap(
        &mut self,
        group: usize,
        data: &[u8],
    ) -> Result<(), FilesystemError> {
        let ib = self.group_descriptors[group].inode_bitmap;
        self.write_block(ib, data)
    }

    /// Flush the underlying writer once at the end of a repair pass.
    pub(crate) fn flush_writer(&mut self) -> Result<(), FilesystemError> {
        self.reader.flush()?;
        Ok(())
    }

    // ---- Low-level write helpers ----

    /// Write a full block to disk.
    fn write_block(&mut self, block_num: u64, data: &[u8]) -> Result<(), FilesystemError> {
        // Past the end lies another partition.
        if block_num >= self.total_blocks {
            return Err(FilesystemError::InvalidData(format!(
                "ext: refusing to write block {block_num}, outside the volume"
            )));
        }
        let offset = self.partition_offset + block_num * self.block_size;
        self.reader.seek(SeekFrom::Start(offset))?;
        self.reader.write_all(data)?;
        Ok(())
    }

    /// Write raw inode bytes to the inode table. On `metadata_csum` volumes the
    /// inode crc32c is stamped for in-use inodes (a freed/zeroed inode keeps a
    /// zero checksum, which is not verified).
    fn write_inode_raw(
        &mut self,
        inode_num: u32,
        inode_bytes: &[u8],
    ) -> Result<(), FilesystemError> {
        let group = (inode_num - 1) / self.inodes_per_group;
        let index = (inode_num - 1) % self.inodes_per_group;
        let inode_table = self.group_descriptors[group as usize].inode_table;
        let offset = self.partition_offset
            + inode_table * self.block_size
            + index as u64 * self.inode_size as u64;
        if self.metadata_csum
            && inode_bytes.len() >= 2
            && (inode_bytes[0] != 0 || inode_bytes[1] != 0)
        {
            let mut buf = inode_bytes.to_vec();
            // ext4 256-byte inodes carry i_extra_isize; set it so the checksum's
            // high half has room (build_inode_bytes leaves it 0).
            if buf.len() > 0x82 && u16::from_le_bytes([buf[0x80], buf[0x81]]) == 0 {
                buf[0x80..0x82].copy_from_slice(&32u16.to_le_bytes());
            }
            crate::ext_csum::stamp_inode(self.csum_seed, &mut buf, inode_num);
            self.write_raw(offset, &buf)?;
        } else {
            self.write_raw(offset, inode_bytes)?;
        }
        Ok(())
    }

    /// Re-stamp inode `inum`'s crc32c after an in-place field patch (`metadata_csum`
    /// only; no-op otherwise).
    fn reseal_inode_csum(&mut self, inum: u32) -> Result<(), FilesystemError> {
        if !self.metadata_csum {
            return Ok(());
        }
        let group = (inum - 1) / self.inodes_per_group;
        let index = (inum - 1) % self.inodes_per_group;
        let inode_table = self.group_descriptors[group as usize].inode_table;
        let offset = self.partition_offset
            + inode_table * self.block_size
            + index as u64 * self.inode_size as u64;
        let mut buf = vec![0u8; self.inode_size as usize];
        self.reader.seek(SeekFrom::Start(offset))?;
        self.reader.read_exact(&mut buf)?;
        if buf[0] != 0 || buf[1] != 0 {
            crate::ext_csum::stamp_inode(self.csum_seed, &mut buf, inum);
            self.write_raw(offset, &buf)?;
        }
        Ok(())
    }

    /// Clear one `bg_flags` bit on disk; the caller reseals the descriptor.
    pub(crate) fn clear_group_flag(
        &mut self,
        group: usize,
        bit: u16,
    ) -> Result<(), FilesystemError> {
        self.group_descriptors[group].flags &= !bit;
        let flags = self.group_descriptors[group].flags;
        let gdt = (self.first_data_block as u64 + 1) * self.block_size;
        let at = self.partition_offset + gdt + group as u64 * self.desc_size as u64;
        self.write_raw(at + 0x12, &flags.to_le_bytes())
    }

    /// Write one whole block of the volume.
    pub(crate) fn write_volume_block(
        &mut self,
        block: u64,
        data: &[u8],
    ) -> Result<(), FilesystemError> {
        self.write_block(block, data)
    }

    pub(crate) fn write_free_counts(&mut self) -> Result<(), FilesystemError> {
        self.write_superblock()
    }

    /// Free an inode no name links to, with everything it owns.
    pub(crate) fn free_unlinked_inode(&mut self, inum: u32) -> Result<(), FilesystemError> {
        let ino = self.fsck_read_inode(inum)?;
        let owned = self.fsck_owned_blocks(&ino)?;
        self.read_xattr_block(ino.xattr_block)?;
        self.free_blocks_list(&owned)?;
        self.release_xattr_block(ino.xattr_block)?;
        if ino.mode & 0xF000 == 0x4000 {
            self.adjust_used_dirs(((inum - 1) / self.inodes_per_group) as usize, -1)?;
        }
        self.free_inode(inum)
    }

    /// An inode's extended-attribute block, `None` when it has none.
    fn read_xattr_block(&mut self, block: u64) -> Result<Option<Vec<u8>>, FilesystemError> {
        const XATTR_MAGIC: u32 = 0xEA02_0000;
        if block == 0 {
            return Ok(None);
        }
        let b = self.read_volume_block(block)?;
        if le32(&b, 0) != XATTR_MAGIC {
            return Err(FilesystemError::InvalidData(format!(
                "ext: block {block} should hold extended attributes; check the volume first"
            )));
        }
        Ok(Some(b))
    }

    /// Set an inode's deletion time.
    pub(crate) fn set_inode_dtime(&mut self, inum: u32, at: u32) -> Result<(), FilesystemError> {
        let group = ((inum - 1) / self.inodes_per_group) as usize;
        let index = (inum - 1) % self.inodes_per_group;
        let offset = self.partition_offset
            + self.group_descriptors[group].inode_table * self.block_size
            + index as u64 * self.inode_size as u64;
        self.write_raw(offset + 0x14, &at.to_le_bytes())?;
        self.reseal_inode_csum(inum)
    }

    /// Move the attribute block `holders` share to block `to`, to test what follows it around.
    #[cfg(test)]
    pub(crate) fn move_xattr_block(&mut self, holders: &[u32], to: u64) {
        let from = self.read_inode(holders[0]).unwrap().xattr_block;
        let mut b = self.read_volume_block(from).unwrap();
        assert!(self.allocate_block_at(to).unwrap(), "block {to} is in use");
        if self.metadata_csum {
            crate::ext_csum::stamp_xattr_block(self.csum_seed, &mut b, to);
        }
        self.write_block(to, &b).unwrap();
        for &inum in holders {
            let group = ((inum - 1) / self.inodes_per_group) as usize;
            let index = u64::from((inum - 1) % self.inodes_per_group);
            let at = self.group_descriptors[group].inode_table * self.block_size
                + index * u64::from(self.inode_size);
            let bytes = (to as u32).to_le_bytes();
            self.write_raw(self.partition_offset + at + 0x68, &bytes)
                .unwrap();
            self.reseal_inode_csum(inum).unwrap();
        }
        self.free_blocks_list(&[from]).unwrap();
        self.write_superblock().unwrap();
    }

    /// Drop one inode's hold on an extended-attribute block; the last one frees it.
    fn release_xattr_block(&mut self, block: u64) -> Result<(), FilesystemError> {
        let Some(mut b) = self.read_xattr_block(block)? else {
            return Ok(());
        };
        let holders = le32(&b, 4);
        if holders <= 1 {
            return self.free_blocks_list(&[block]);
        }
        b[4..8].copy_from_slice(&(holders - 1).to_le_bytes());
        if self.metadata_csum {
            crate::ext_csum::stamp_xattr_block(self.csum_seed, &mut b, block);
        }
        self.write_block(block, &b)
    }

    /// Usable directory-block length: on `metadata_csum` the last 12 bytes hold the
    /// `ext4_dir_entry_tail` checksum, so entries stop short of it.
    fn dir_usable_len(&self, block_len: usize) -> usize {
        if self.metadata_csum {
            block_len - 12
        } else {
            block_len
        }
    }

    /// Write a directory block owned by inode `dir_inum`, stamping its checksum
    /// tail first on `metadata_csum` volumes.
    fn write_dir_block(
        &mut self,
        block_num: u64,
        dir_inum: u32,
        data: &mut [u8],
    ) -> Result<(), FilesystemError> {
        if self.metadata_csum {
            let gen = self.inode_generation(dir_inum)?;
            crate::ext_csum::stamp_dir_block(self.csum_seed, data, dir_inum, gen);
        }
        self.write_block(block_num, data)
    }

    /// Write the superblock with current free counts.
    fn write_superblock(&mut self) -> Result<(), FilesystemError> {
        // Read current superblock
        self.reader
            .seek(SeekFrom::Start(self.partition_offset + SUPERBLOCK_OFFSET))?;
        let mut sb = [0u8; SUPERBLOCK_SIZE];
        self.reader.read_exact(&mut sb)?;

        // Compute total free inodes from group descriptors
        let total_free_inodes: u64 = self
            .group_descriptors
            .iter()
            .map(|gd| gd.free_inodes as u64)
            .sum();

        // Patch s_free_blocks_count (offset 0x0C)
        sb[0x0C..0x10].copy_from_slice(&(self.free_blocks as u32).to_le_bytes());
        if self.is_64bit {
            sb[0x158..0x15C].copy_from_slice(&((self.free_blocks >> 32) as u32).to_le_bytes());
        }

        // Patch s_free_inodes_count (offset 0x10)
        sb[0x10..0x14].copy_from_slice(&(total_free_inodes as u32).to_le_bytes());

        if self.metadata_csum {
            crate::ext_csum::stamp_superblock(&mut sb);
        }

        // Write back
        self.reader
            .seek(SeekFrom::Start(self.partition_offset + SUPERBLOCK_OFFSET))?;
        self.reader.write_all(&sb)?;
        Ok(())
    }

    /// Write a single group descriptor back to the GDT.
    fn write_group_descriptor(
        &mut self,
        group: usize,
        gd: &GroupDescriptor,
    ) -> Result<(), FilesystemError> {
        let sb_block: u64 = if self.block_size == 1024 { 1 } else { 0 };
        let gdt_offset = self.partition_offset
            + (sb_block + 1) * self.block_size
            + group as u64 * self.desc_size as u64;

        let mut buf = vec![0u8; self.desc_size as usize];
        // Read existing to preserve fields we don't modify
        self.reader.seek(SeekFrom::Start(gdt_offset))?;
        self.reader.read_exact(&mut buf)?;

        // Write low fields
        buf[0x00..0x04].copy_from_slice(&(gd.block_bitmap as u32).to_le_bytes());
        buf[0x04..0x08].copy_from_slice(&(gd.inode_bitmap as u32).to_le_bytes());
        buf[0x08..0x0C].copy_from_slice(&(gd.inode_table as u32).to_le_bytes());
        buf[0x0C..0x0E].copy_from_slice(&(gd.free_blocks as u16).to_le_bytes());
        buf[0x0E..0x10].copy_from_slice(&(gd.free_inodes as u16).to_le_bytes());
        buf[0x12..0x14].copy_from_slice(&gd.flags.to_le_bytes());
        buf[0x1C..0x1E].copy_from_slice(&(gd.itable_unused as u16).to_le_bytes());

        // High fields for 64-bit
        if self.is_64bit && self.desc_size >= 64 {
            buf[0x20..0x24].copy_from_slice(&((gd.block_bitmap >> 32) as u32).to_le_bytes());
            buf[0x24..0x28].copy_from_slice(&((gd.inode_bitmap >> 32) as u32).to_le_bytes());
            buf[0x28..0x2C].copy_from_slice(&((gd.inode_table >> 32) as u32).to_le_bytes());
            buf[0x2C..0x2E].copy_from_slice(&((gd.free_blocks >> 16) as u16).to_le_bytes());
            buf[0x2E..0x30].copy_from_slice(&((gd.free_inodes >> 16) as u16).to_le_bytes());
            buf[0x32..0x34].copy_from_slice(&((gd.itable_unused >> 16) as u16).to_le_bytes());
        }

        // metadata_csum: re-stamp the bitmap checksums (over the current on-disk
        // bitmaps, which the alloc/free paths write before calling this) and then
        // bg_checksum, which covers them. Self-heals every descriptor write.
        if self.metadata_csum {
            let (bb, ib) = (gd.block_bitmap, gd.inode_bitmap);
            let ibm_len = (self.inodes_per_group / 8) as usize;
            let block_bitmap = self.read_block(bb)?;
            let inode_bitmap = self.read_block(ib)?;
            // The checksum covers blocks_per_group / 8 bytes, the whole block only by default.
            let bbm_len = (self.blocks_per_group as usize)
                .div_ceil(8)
                .min(block_bitmap.len());
            crate::ext_csum::stamp_block_bitmap_csum(
                self.csum_seed,
                &mut buf,
                &block_bitmap[..bbm_len],
            );
            crate::ext_csum::stamp_inode_bitmap_csum(
                self.csum_seed,
                &mut buf,
                &inode_bitmap[..ibm_len],
            );
            crate::ext_csum::stamp_group_desc(self.csum_seed, group as u32, &mut buf);
        } else if let Some(uuid) = &self.gdt_csum {
            crate::ext_csum::stamp_group_desc_crc16(uuid, group as u32, &mut buf);
        }

        self.reader.seek(SeekFrom::Start(gdt_offset))?;
        self.reader.write_all(&buf)?;
        Ok(())
    }

    /// Adjust group `group`'s `bg_used_dirs_count` by `delta` (and re-stamp
    /// `bg_checksum` for metadata_csum). Directory create/delete must keep this
    /// accurate or the group summary accounting is inconsistent.
    fn adjust_used_dirs(&mut self, group: usize, delta: i32) -> Result<(), FilesystemError> {
        let sb_block: u64 = if self.block_size == 1024 { 1 } else { 0 };
        let desc_off = self.partition_offset
            + (sb_block + 1) * self.block_size
            + group as u64 * self.desc_size as u64;
        let mut buf = vec![0u8; self.desc_size as usize];
        self.reader.seek(SeekFrom::Start(desc_off))?;
        self.reader.read_exact(&mut buf)?;
        let cur = u16::from_le_bytes([buf[0x10], buf[0x11]]) as i32;
        let new = (cur + delta).max(0) as u16;
        buf[0x10..0x12].copy_from_slice(&new.to_le_bytes());
        if self.metadata_csum {
            crate::ext_csum::stamp_group_desc(self.csum_seed, group as u32, &mut buf);
        } else if let Some(uuid) = &self.gdt_csum {
            crate::ext_csum::stamp_group_desc_crc16(uuid, group as u32, &mut buf);
        }
        self.reader.seek(SeekFrom::Start(desc_off))?;
        self.reader.write_all(&buf)?;
        Ok(())
    }

    // ---- Block allocation/deallocation ----

    /// Free runs holding `count` blocks in at most `max_runs` extents (one best-fit run when one
    /// fits, else the longest); `None` when free space is too fragmented. Runs stay in a group.
    fn plan_runs(
        &mut self,
        count: u64,
        max_runs: usize,
        preferred_group: u32,
    ) -> Result<Option<Vec<(u64, u64)>>, FilesystemError> {
        let mut runs: Vec<(u64, u64)> = Vec::new();
        let preferred = preferred_group.min(self.group_count - 1);
        let order =
            std::iter::once(preferred).chain((0..self.group_count).filter(|g| *g != preferred));
        for (n, group) in order.enumerate() {
            if self.group_descriptors[group as usize].free_blocks == 0 {
                continue;
            }
            let start = self.first_data_block as u64 + group as u64 * self.blocks_per_group;
            let len = (self.total_blocks - start).min(self.blocks_per_group);
            let bitmap = self.read_block_bitmap(group as usize)?;
            let mut bit = 0u64;
            while bit < len {
                if bitmap[(bit / 8) as usize] & (1 << (bit % 8)) != 0 {
                    bit += 1;
                    continue;
                }
                let first = bit;
                while bit < len && bitmap[(bit / 8) as usize] & (1 << (bit % 8)) == 0 {
                    bit += 1;
                }
                runs.push((start + first, bit - first));
            }
            // The preferred group alone has room: keep the file near its directory.
            if n == 0 && runs.iter().any(|r| r.1 >= count) {
                break;
            }
        }
        // An extent covers at most 32768 initialized blocks.
        let runs: Vec<(u64, u64)> = runs
            .into_iter()
            .flat_map(|(at, len)| {
                (0..len.div_ceil(32768))
                    .map(move |i| (at + i * 32768, (len - i * 32768).min(32768)))
            })
            .collect();
        if let Some(&(at, _)) = runs.iter().filter(|r| r.1 >= count).min_by_key(|r| r.1) {
            return Ok(Some(vec![(at, count)]));
        }
        let mut longest = runs;
        longest.sort_by(|a, b| b.1.cmp(&a.1).then(a.0.cmp(&b.0)));
        let mut picked = Vec::new();
        let mut left = count;
        for (at, len) in longest {
            if left == 0 || picked.len() == max_runs {
                break;
            }
            let take = len.min(left);
            picked.push((at, take));
            left -= take;
        }
        if left > 0 {
            return Ok(None);
        }
        picked.sort();
        Ok(Some(picked))
    }

    /// Mark every block of `runs` used: one bitmap and descriptor write per group touched.
    fn take_runs(&mut self, runs: &[(u64, u64)]) -> Result<(), FilesystemError> {
        let mut by_group: std::collections::BTreeMap<u32, Vec<u64>> = Default::default();
        for &(at, len) in runs {
            for b in at..at + len {
                let group = ((b - self.first_data_block as u64) / self.blocks_per_group) as u32;
                by_group.entry(group).or_default().push(b);
            }
        }
        for (group, blocks) in by_group {
            let g = group as usize;
            let start = self.first_data_block as u64 + group as u64 * self.blocks_per_group;
            let mut bitmap = self.read_block_bitmap(g)?;
            for b in &blocks {
                let bit = b - start;
                if bitmap[(bit / 8) as usize] & (1 << (bit % 8)) != 0 {
                    return Err(FilesystemError::Parse(format!(
                        "ext: block {b} is already in use"
                    )));
                }
                bitmap_set_bit(&mut bitmap, bit);
            }
            let n = blocks.len() as u32;
            self.group_descriptors[g].free_blocks -= n;
            self.free_blocks -= n as u64;
            self.write_block(self.group_descriptors[g].block_bitmap, &bitmap)?;
            self.group_descriptors[g].flags &= !0x0002; // ~BLOCK_UNINIT
            self.write_group_descriptor(g, &self.group_descriptors[g].clone())?;
        }
        Ok(())
    }

    /// Allocate `count` blocks, preferring `preferred_group`. Returns block numbers.
    fn allocate_blocks(
        &mut self,
        count: usize,
        preferred_group: u32,
    ) -> Result<Vec<u64>, FilesystemError> {
        if count == 0 {
            return Ok(Vec::new());
        }
        if (self.free_blocks as usize) < count {
            return Err(FilesystemError::DiskFull("not enough free blocks".into()));
        }

        let blocks_per_group = self.blocks_per_group;

        let mut allocated = Vec::with_capacity(count);
        let mut remaining = count;

        // Try preferred group first, then scan all groups
        let mut group_order: Vec<u32> = Vec::with_capacity(self.group_count as usize);
        group_order.push(preferred_group.min(self.group_count - 1));
        for g in 0..self.group_count {
            if g != preferred_group.min(self.group_count - 1) {
                group_order.push(g);
            }
        }

        for &group in &group_order {
            if remaining == 0 {
                break;
            }
            if self.group_descriptors[group as usize].free_blocks == 0 {
                continue;
            }

            let group_start = self.first_data_block as u64 + group as u64 * blocks_per_group;
            let group_blocks = if group == self.group_count - 1 {
                (self.total_blocks - group_start).min(blocks_per_group)
            } else {
                blocks_per_group
            };

            let mut bitmap = self.read_block_bitmap(group as usize)?;

            while remaining > 0 {
                if let Some(bit) = bitmap_find_clear_bit(&bitmap, group_blocks) {
                    bitmap_set_bit(&mut bitmap, bit);
                    let abs_block = group_start + bit;
                    allocated.push(abs_block);
                    self.group_descriptors[group as usize].free_blocks -= 1;
                    self.free_blocks -= 1;
                    remaining -= 1;
                } else {
                    break;
                }
            }

            // Write modified bitmap back. uninit_bg: the block bitmap is now
            // materialized, so clear BLOCK_UNINIT.
            self.write_block(self.group_descriptors[group as usize].block_bitmap, &bitmap)?;
            self.group_descriptors[group as usize].flags &= !0x0002; // ~BLOCK_UNINIT
            self.write_group_descriptor(
                group as usize,
                &self.group_descriptors[group as usize].clone(),
            )?;
        }

        if remaining > 0 {
            // Shouldn't happen since we checked free_blocks, but be safe
            return Err(FilesystemError::DiskFull(
                "could not allocate enough blocks".into(),
            ));
        }

        Ok(allocated)
    }

    /// Free a list of blocks back to the filesystem.
    /// Take block `blk` when it is free; false when it is in use or off the volume.
    fn allocate_block_at(&mut self, blk: u64) -> Result<bool, FilesystemError> {
        if blk < self.first_data_block as u64 || blk >= self.total_blocks {
            return Ok(false);
        }
        let blocks_per_group = self.blocks_per_group;
        let group = ((blk - self.first_data_block as u64) / blocks_per_group) as u32;
        if group >= self.group_count || self.group_descriptors[group as usize].free_blocks == 0 {
            return Ok(false);
        }
        let group_start = self.first_data_block as u64 + group as u64 * blocks_per_group;
        let bit = blk - group_start;
        let mut bitmap = self.read_block_bitmap(group as usize)?;
        if bit / 8 >= bitmap.len() as u64 || bitmap[(bit / 8) as usize] & (1 << (bit % 8)) != 0 {
            return Ok(false);
        }
        bitmap_set_bit(&mut bitmap, bit);
        self.group_descriptors[group as usize].free_blocks -= 1;
        self.free_blocks -= 1;
        self.write_block(self.group_descriptors[group as usize].block_bitmap, &bitmap)?;
        self.group_descriptors[group as usize].flags &= !0x0002; // ~BLOCK_UNINIT
        self.write_group_descriptor(
            group as usize,
            &self.group_descriptors[group as usize].clone(),
        )?;
        Ok(true)
    }

    fn free_blocks_list(&mut self, blocks: &[u64]) -> Result<(), FilesystemError> {
        if blocks.is_empty() {
            return Ok(());
        }

        let blocks_per_group = self.blocks_per_group;

        // Group blocks by their group for efficient bitmap updates
        let mut by_group: std::collections::HashMap<u32, Vec<u64>> =
            std::collections::HashMap::new();
        for &blk in blocks {
            if blk == 0 {
                continue; // sparse blocks
            }
            if blk < self.first_data_block as u64 || blk >= self.total_blocks {
                return Err(FilesystemError::InvalidData(format!(
                    "block {blk} is outside the volume; check it first"
                )));
            }
            let group = ((blk - self.first_data_block as u64) / blocks_per_group) as u32;
            by_group.entry(group).or_default().push(blk);
        }

        for (group, blk_list) in &by_group {
            let group_start = self.first_data_block as u64 + *group as u64 * blocks_per_group;
            let mut bitmap = self.read_block_bitmap(*group as usize)?;

            for &blk in blk_list {
                let bit = blk - group_start;
                // Count a block free only once, and only if it was in use (UNX-024).
                let byte = (bit / 8) as usize;
                if byte >= bitmap.len() || bitmap[byte] & (1 << (bit % 8)) == 0 {
                    continue;
                }
                bitmap_clear_bit(&mut bitmap, bit);
                self.group_descriptors[*group as usize].free_blocks += 1;
                self.free_blocks += 1;
            }

            self.write_block(
                self.group_descriptors[*group as usize].block_bitmap,
                &bitmap,
            )?;
            self.write_group_descriptor(
                *group as usize,
                &self.group_descriptors[*group as usize].clone(),
            )?;
        }

        Ok(())
    }

    // ---- Inode allocation/deallocation ----

    /// Allocate a new inode, preferring `preferred_group`. Returns 1-based inode number.
    fn allocate_inode(&mut self, preferred_group: u32) -> Result<u32, FilesystemError> {
        let mut group_order: Vec<u32> = Vec::with_capacity(self.group_count as usize);
        group_order.push(preferred_group.min(self.group_count - 1));
        for g in 0..self.group_count {
            if g != preferred_group.min(self.group_count - 1) {
                group_order.push(g);
            }
        }

        for &group in &group_order {
            if self.group_descriptors[group as usize].free_inodes == 0 {
                continue;
            }

            let gd = &self.group_descriptors[group as usize];
            let bitmap_block = gd.inode_bitmap;
            let mut bitmap = self.read_inode_bitmap(group as usize)?;

            if let Some(bit) = bitmap_find_clear_bit(&bitmap, self.inodes_per_group as u64) {
                bitmap_set_bit(&mut bitmap, bit);
                self.write_block(bitmap_block, &bitmap)?;

                self.group_descriptors[group as usize].free_inodes -= 1;
                // uninit_bg: the inode bitmap is now materialized, and the new
                // inode must fall within the scanned (not itable_unused) region.
                self.group_descriptors[group as usize].flags &= !0x0001; // ~INODE_UNINIT
                let want = self.inodes_per_group - bit as u32 - 1;
                if self.group_descriptors[group as usize].itable_unused > want {
                    self.group_descriptors[group as usize].itable_unused = want;
                }
                self.write_group_descriptor(
                    group as usize,
                    &self.group_descriptors[group as usize].clone(),
                )?;

                let inode_num = group * self.inodes_per_group + bit as u32 + 1;
                return Ok(inode_num);
            }
        }

        Err(FilesystemError::DiskFull("no free inodes".into()))
    }

    /// Free an inode by clearing its bitmap bit and zeroing its inode table entry.
    fn free_inode(&mut self, inode_num: u32) -> Result<(), FilesystemError> {
        let group = (inode_num - 1) / self.inodes_per_group;
        let index = (inode_num - 1) % self.inodes_per_group;

        // Clear inode bitmap
        let gd = &self.group_descriptors[group as usize];
        let bitmap_block = gd.inode_bitmap;
        let mut bitmap = self.read_block(bitmap_block)?;
        bitmap_clear_bit(&mut bitmap, index as u64);
        self.write_block(bitmap_block, &bitmap)?;

        self.group_descriptors[group as usize].free_inodes += 1;
        self.write_group_descriptor(
            group as usize,
            &self.group_descriptors[group as usize].clone(),
        )?;

        // Zero out the inode in the inode table
        let zero_inode = vec![0u8; self.inode_size as usize];
        self.write_inode_raw(inode_num, &zero_inode)?;

        Ok(())
    }

    /// Build an inode byte buffer with the given parameters.
    #[allow(clippy::too_many_arguments)]
    fn build_inode_bytes(
        &self,
        mode: u32,
        uid: u32,
        gid: u32,
        size: u64,
        links: u16,
        flags: u32,
        block_data: &[u8; 60],
        times: Option<disk_core::times::UnixTimes>,
    ) -> Vec<u8> {
        build_inode_bytes(
            self.inode_size,
            mode,
            uid,
            gid,
            size,
            links,
            flags,
            block_data,
            times,
        )
    }

    // ---- Directory entry manipulation ----

    /// Check if a name exists in a directory's data.
    fn name_exists_in_dir(
        &mut self,
        parent_inode: u32,
        name: &str,
    ) -> Result<bool, FilesystemError> {
        let inode = self.read_inode(parent_inode)?;
        let data = self.read_inode_data(&inode, inode.size as usize)?;
        let entries = self.parse_directory(&data);
        Ok(entries.iter().any(|e| e.name == name))
    }

    /// Add a directory entry to a parent directory.
    ///
    /// Finds space in the last entry's rec_len slack, or allocates a new block.
    fn add_dir_entry(
        &mut self,
        parent_inode: u32,
        name: &str,
        child_inode: u32,
        file_type: u8,
    ) -> Result<(), FilesystemError> {
        let parent = self.read_inode(parent_inode)?;
        refuse_hashed_dir(parent.flags)?;
        let data_blocks = self.inode_data_blocks(&parent)?;
        let new_entry_len = dir_entry_actual_len(name.len());

        // Try to find space in existing directory blocks
        for &block_num in &data_blocks {
            if block_num == 0 {
                continue;
            }
            let mut block_data = self.read_block(block_num)?;
            if self.try_insert_dir_entry(
                &mut block_data,
                child_inode,
                name,
                file_type,
                new_entry_len,
            ) {
                self.write_dir_block(block_num, parent_inode, &mut block_data)?;
                return Ok(());
            }
        }

        // No space found — allocate a new block for the directory, next to its
        // last one when that block is free so the directory stays one extent.
        let parent_group = (parent_inode - 1) / self.inodes_per_group;
        let after = data_blocks.iter().rev().find(|&&b| b != 0).map(|&b| b + 1);
        let new_block = match after {
            Some(b) if self.allocate_block_at(b)? => b,
            _ => self.allocate_blocks(1, parent_group)?[0],
        };

        // Initialize new directory block with a single entry spanning the usable
        // area (all but the metadata_csum tail).
        let mut new_block_data = vec![0u8; self.block_size as usize];
        let usable = self.dir_usable_len(self.block_size as usize);
        new_block_data[0..4].copy_from_slice(&child_inode.to_le_bytes());
        new_block_data[4..6].copy_from_slice(&(usable as u16).to_le_bytes()); // rec_len
        new_block_data[6] = name.len() as u8;
        new_block_data[7] = file_type;
        new_block_data[8..8 + name.len()].copy_from_slice(name.as_bytes());
        self.write_dir_block(new_block, parent_inode, &mut new_block_data)?;

        // Update parent inode to include the new block, counted in i_blocks as the kernel does.
        self.add_block_to_inode(parent_inode, new_block, &parent)?;
        self.adjust_inode_sectors(parent_inode, (self.block_size / 512) as i64)?;

        // Update parent inode size
        let new_size = parent.size + self.block_size;
        self.update_inode_size(parent_inode, new_size)?;

        Ok(())
    }

    /// Try to insert a directory entry into a block by splitting the last entry's slack.
    /// Returns true if insertion succeeded.
    fn try_insert_dir_entry(
        &self,
        block_data: &mut [u8],
        child_inode: u32,
        name: &str,
        file_type: u8,
        new_entry_len: usize,
    ) -> bool {
        let block_len = block_data.len();
        // metadata_csum reserves the last 12 bytes for the checksum tail, so the
        // walk never treats it as reusable slack.
        let usable = self.dir_usable_len(block_len);
        let mut offset = 0;
        let mut prev_offset = 0;

        // Walk to find an entry with enough slack space
        while offset + 8 <= usable {
            let inode = le32(block_data, offset);
            let rec_len =
                u16::from_le_bytes([block_data[offset + 4], block_data[offset + 5]]) as usize;
            let name_len = block_data[offset + 6] as usize;

            if rec_len == 0 || offset + rec_len > block_len {
                break;
            }

            let actual_len = if inode == 0 {
                // Deleted entry — can reuse entire rec_len
                0
            } else {
                dir_entry_actual_len(name_len)
            };

            // A record shorter than its own name is corrupt: no slack in it (UNX-022).
            let slack = rec_len.saturating_sub(actual_len);
            if slack >= new_entry_len {
                if inode == 0 {
                    // Reuse this deleted entry slot
                    block_data[offset..offset + 4].copy_from_slice(&child_inode.to_le_bytes());
                    // rec_len stays the same
                    block_data[offset + 6] = name.len() as u8;
                    block_data[offset + 7] = file_type;
                    block_data[offset + 8..offset + 8 + name.len()]
                        .copy_from_slice(name.as_bytes());
                    // Zero out rest of name area
                    let end = offset + 8 + name.len();
                    let entry_end = offset + rec_len;
                    if end < entry_end {
                        block_data[end..entry_end.min(offset + new_entry_len)].fill(0);
                    }
                } else {
                    // Split: shrink current entry's rec_len, add new entry after it
                    let new_rec_len = rec_len - actual_len;
                    block_data[offset + 4..offset + 6]
                        .copy_from_slice(&(actual_len as u16).to_le_bytes());

                    let new_offset = offset + actual_len;
                    block_data[new_offset..new_offset + 4]
                        .copy_from_slice(&child_inode.to_le_bytes());
                    block_data[new_offset + 4..new_offset + 6]
                        .copy_from_slice(&(new_rec_len as u16).to_le_bytes());
                    block_data[new_offset + 6] = name.len() as u8;
                    block_data[new_offset + 7] = file_type;
                    block_data[new_offset + 8..new_offset + 8 + name.len()]
                        .copy_from_slice(name.as_bytes());
                }
                return true;
            }

            prev_offset = offset;
            offset += rec_len;
        }

        let _ = prev_offset; // suppress unused warning
        false
    }

    /// Remove a directory entry by name from the parent directory.
    fn remove_dir_entry(&mut self, parent_inode: u32, name: &str) -> Result<(), FilesystemError> {
        let parent = self.read_inode(parent_inode)?;
        refuse_hashed_dir(parent.flags)?;
        let data_blocks = self.inode_data_blocks(&parent)?;

        for &block_num in &data_blocks {
            if block_num == 0 {
                continue;
            }
            let mut block_data = self.read_block(block_num)?;

            if self.try_remove_dir_entry(&mut block_data, name) {
                self.write_dir_block(block_num, parent_inode, &mut block_data)?;
                return Ok(());
            }
        }

        Err(FilesystemError::InvalidData(format!(
            "ext: directory entry '{name}' not found"
        )))
    }

    /// Try to remove a directory entry from a block. Returns true if found and removed.
    fn try_remove_dir_entry(&self, block_data: &mut [u8], name: &str) -> bool {
        let block_len = block_data.len();
        let usable = self.dir_usable_len(block_len); // exclude the csum tail
        let mut offset = 0;
        let mut prev_offset: Option<usize> = None;

        while offset + 8 <= usable {
            let inode = le32(block_data, offset);
            let rec_len =
                u16::from_le_bytes([block_data[offset + 4], block_data[offset + 5]]) as usize;
            let name_len = block_data[offset + 6] as usize;

            if rec_len == 0 || offset + rec_len > block_len {
                break;
            }

            if inode != 0 && name_len > 0 && offset + 8 + name_len <= block_len {
                let entry_name =
                    String::from_utf8_lossy(&block_data[offset + 8..offset + 8 + name_len]);
                if entry_name == name {
                    if let Some(prev) = prev_offset {
                        // Merge with previous entry: extend prev's rec_len
                        let prev_rec_len =
                            u16::from_le_bytes([block_data[prev + 4], block_data[prev + 5]])
                                as usize;
                        let merged = prev_rec_len + rec_len;
                        block_data[prev + 4..prev + 6]
                            .copy_from_slice(&(merged as u16).to_le_bytes());
                    } else {
                        // First entry in block — just zero the inode
                        block_data[offset..offset + 4].copy_from_slice(&0u32.to_le_bytes());
                    }
                    return true;
                }
            }

            prev_offset = Some(offset);
            offset += rec_len;
        }

        false
    }

    // ---- Block pointer management for inodes ----

    /// Add a data block to an inode (extends the inode's data allocation).
    /// For ext2/3 uses direct/indirect block pointers. For ext4 uses extents.
    fn add_block_to_inode(
        &mut self,
        inode_num: u32,
        new_block: u64,
        inode: &InodeData,
    ) -> Result<(), FilesystemError> {
        if self.has_extents
            && (inode.flags & EXT4_EXTENTS_FL != 0 || is_extent_header(&inode.block))
        {
            self.add_block_to_extent_inode(inode_num, new_block, inode)
        } else {
            self.add_block_to_indirect_inode(inode_num, new_block, inode)
        }
    }

    /// Add a block to an inode using indirect block pointers (ext2/3).
    fn add_block_to_indirect_inode(
        &mut self,
        inode_num: u32,
        new_block: u64,
        inode: &InodeData,
    ) -> Result<(), FilesystemError> {
        // Count how many blocks currently used
        let blocks_used = inode.size.div_ceil(self.block_size);

        if blocks_used < 12 {
            // Direct block — just update i_block[blocks_used]
            let mut new_iblock = inode.block;
            let slot = blocks_used as usize * 4;
            new_iblock[slot..slot + 4].copy_from_slice(&(new_block as u32).to_le_bytes());

            // Read inode, patch i_block, write back
            self.patch_inode_block_field(inode_num, &new_iblock)?;
        } else {
            // Single/double/triple indirect — for now just support single indirect
            let ptrs_per_block = self.block_size as usize / 4;
            if blocks_used < 12 + ptrs_per_block as u64 {
                let index_in_indirect = (blocks_used - 12) as usize;
                let mut single_ind_block = le32(&inode.block, 48) as u64;

                if single_ind_block == 0 {
                    // Allocate the indirect block itself
                    let parent_group = (inode_num - 1) / self.inodes_per_group;
                    let ind_blocks = self.allocate_blocks(1, parent_group)?;
                    single_ind_block = ind_blocks[0];
                    // Zero it out
                    let zeros = vec![0u8; self.block_size as usize];
                    self.write_block(single_ind_block, &zeros)?;
                    // Update inode's i_block[12]
                    let mut new_iblock = inode.block;
                    new_iblock[48..52].copy_from_slice(&(single_ind_block as u32).to_le_bytes());
                    self.patch_inode_block_field(inode_num, &new_iblock)?;
                }

                let mut ind_data = self.read_block(single_ind_block)?;
                let off = index_in_indirect * 4;
                ind_data[off..off + 4].copy_from_slice(&(new_block as u32).to_le_bytes());
                self.write_block(single_ind_block, &ind_data)?;
            } else {
                return Err(FilesystemError::Unsupported(
                    "ext: directory too large (double/triple indirect not yet supported for editing)".into(),
                ));
            }
        }
        Ok(())
    }

    /// Add a block to an inode using extent trees (ext4).
    fn add_block_to_extent_inode(
        &mut self,
        inode_num: u32,
        new_block: u64,
        inode: &InodeData,
    ) -> Result<(), FilesystemError> {
        let header = parse_extent_header(&inode.block)?;
        let logical_block = (inode.size / self.block_size) as u32;

        if header.depth == 0 {
            // Leaf level — try to extend existing extent or add new one
            let max_entries = u16::from_le_bytes([inode.block[4], inode.block[5]]);
            // 60 bytes of i_block hold the header and at most 4 extents (UNX-026).
            if header.entries > 4 || max_entries > 4 {
                return Err(FilesystemError::InvalidData(format!(
                    "inode {inode_num}: in-inode extent header claims {} / {max_entries} entries",
                    header.entries
                )));
            }

            // Check if we can extend the last extent
            if header.entries > 0 {
                let last_idx = (header.entries - 1) as usize;
                let off = 12 + last_idx * 12;
                let ext_logical = le32(&inode.block, off);
                let ext_len = u16::from_le_bytes([inode.block[off + 4], inode.block[off + 5]]);
                let ext_phys = {
                    let lo = le32(&inode.block, off + 8) as u64;
                    let hi =
                        u16::from_le_bytes([inode.block[off + 6], inode.block[off + 7]]) as u64;
                    (hi << 32) | lo
                };

                // If new block is contiguous with last extent
                if ext_logical + ext_len as u32 == logical_block
                    && ext_phys + ext_len as u64 == new_block
                    && ext_len < 32768
                {
                    let mut new_iblock = inode.block;
                    let new_len = ext_len + 1;
                    new_iblock[off + 4..off + 6].copy_from_slice(&new_len.to_le_bytes());
                    self.patch_inode_block_field(inode_num, &new_iblock)?;
                    return Ok(());
                }
            }

            // Add a new extent entry
            if header.entries < max_entries {
                let mut new_iblock = inode.block;
                let new_idx = header.entries as usize;
                let off = 12 + new_idx * 12;

                // logical block
                new_iblock[off..off + 4].copy_from_slice(&logical_block.to_le_bytes());
                // length = 1
                new_iblock[off + 4..off + 6].copy_from_slice(&1u16.to_le_bytes());
                // physical block high 16 bits
                new_iblock[off + 6..off + 8]
                    .copy_from_slice(&((new_block >> 32) as u16).to_le_bytes());
                // physical block low 32 bits
                new_iblock[off + 8..off + 12].copy_from_slice(&(new_block as u32).to_le_bytes());

                // Update entry count in header
                let new_count = header.entries + 1;
                new_iblock[2..4].copy_from_slice(&new_count.to_le_bytes());

                self.patch_inode_block_field(inode_num, &new_iblock)?;
                return Ok(());
            }

            // Inline slots full: the four extents move to a leaf block and the
            // inode keeps one index entry (depth 1), as the kernel does (F-013).
            let group = (inode_num - 1) / self.inodes_per_group;
            let leaf_block = self.allocate_blocks(1, group)?[0];
            let mut leaf = vec![0u8; self.block_size as usize];
            let max = ((self.block_size as usize - 12) / 12) as u16;
            leaf[0..2].copy_from_slice(&EXT4_EXT_MAGIC.to_le_bytes());
            leaf[2..4].copy_from_slice(&header.entries.to_le_bytes());
            leaf[4..6].copy_from_slice(&max.to_le_bytes());
            let used = 12 + header.entries as usize * 12;
            leaf[12..used].copy_from_slice(&inode.block[12..used]);
            self.write_extent_leaf(inode_num, leaf_block, &mut leaf)?;
            let mut new_iblock = [0u8; 60];
            new_iblock[0..2].copy_from_slice(&EXT4_EXT_MAGIC.to_le_bytes());
            new_iblock[2..4].copy_from_slice(&1u16.to_le_bytes());
            new_iblock[4..6].copy_from_slice(&4u16.to_le_bytes());
            new_iblock[6..8].copy_from_slice(&1u16.to_le_bytes());
            new_iblock[12..16].copy_from_slice(&le32(&inode.block, 12).to_le_bytes());
            new_iblock[16..20].copy_from_slice(&(leaf_block as u32).to_le_bytes());
            new_iblock[20..22].copy_from_slice(&((leaf_block >> 32) as u16).to_le_bytes());
            self.patch_inode_block_field(inode_num, &new_iblock)?;
            self.adjust_inode_sectors(inode_num, (self.block_size / 512) as i64)?;
            let moved = InodeData {
                block: new_iblock,
                ..*inode
            };
            return self.add_block_to_extent_inode(inode_num, new_block, &moved);
        }

        if header.depth != 1 {
            return Err(FilesystemError::Unsupported(
                "ext4: deep extent tree editing not yet supported".into(),
            ));
        }
        // Depth 1: the last leaf takes the block, or a new leaf does.
        let indices = parse_extent_indices(&inode.block, header.entries);
        let last = indices.last().ok_or_else(|| {
            FilesystemError::InvalidData("ext4: depth-1 extent tree with no index".into())
        })?;
        let mut leaf = self.read_block(last.child_block)?;
        let lh = parse_extent_header(&leaf)?;
        let max = u16::from_le_bytes([leaf[4], leaf[5]]);
        if lh.entries > 0 {
            let off = 12 + (lh.entries as usize - 1) * 12;
            let ext_logical = le32(&leaf, off);
            let ext_len = u16::from_le_bytes([leaf[off + 4], leaf[off + 5]]);
            let ext_phys = (u16::from_le_bytes([leaf[off + 6], leaf[off + 7]]) as u64) << 32
                | le32(&leaf, off + 8) as u64;
            if ext_logical + ext_len as u32 == logical_block
                && ext_phys + ext_len as u64 == new_block
                && ext_len < 32768
            {
                leaf[off + 4..off + 6].copy_from_slice(&(ext_len + 1).to_le_bytes());
                return self.write_extent_leaf(inode_num, last.child_block, &mut leaf);
            }
        }
        if lh.entries < max {
            let off = 12 + lh.entries as usize * 12;
            write_extent(&mut leaf[off..off + 12], logical_block, new_block);
            leaf[2..4].copy_from_slice(&(lh.entries + 1).to_le_bytes());
            return self.write_extent_leaf(inode_num, last.child_block, &mut leaf);
        }
        // This leaf is full: a fresh one under the next inline index slot.
        if header.entries >= 4 {
            return Err(FilesystemError::Unsupported(
                "ext4: extent tree needs a second index level, which is not yet supported".into(),
            ));
        }
        let group = (inode_num - 1) / self.inodes_per_group;
        let leaf_block = self.allocate_blocks(1, group)?[0];
        let mut fresh = vec![0u8; self.block_size as usize];
        fresh[0..2].copy_from_slice(&EXT4_EXT_MAGIC.to_le_bytes());
        fresh[2..4].copy_from_slice(&1u16.to_le_bytes());
        fresh[4..6].copy_from_slice(&max.to_le_bytes());
        write_extent(&mut fresh[12..24], logical_block, new_block);
        self.write_extent_leaf(inode_num, leaf_block, &mut fresh)?;
        let mut new_iblock = inode.block;
        let off = 12 + header.entries as usize * 12;
        new_iblock[off..off + 4].copy_from_slice(&logical_block.to_le_bytes());
        new_iblock[off + 4..off + 8].copy_from_slice(&(leaf_block as u32).to_le_bytes());
        new_iblock[off + 8..off + 10].copy_from_slice(&((leaf_block >> 32) as u16).to_le_bytes());
        new_iblock[2..4].copy_from_slice(&(header.entries + 1).to_le_bytes());
        self.patch_inode_block_field(inode_num, &new_iblock)?;
        self.adjust_inode_sectors(inode_num, (self.block_size / 512) as i64)
    }

    /// Write an extent leaf / index block, sealing its checksum tail on
    /// metadata_csum volumes.
    fn write_extent_leaf(
        &mut self,
        inode_num: u32,
        block: u64,
        data: &mut [u8],
    ) -> Result<(), FilesystemError> {
        if self.metadata_csum {
            let generation = self.inode_generation(inode_num)?;
            let seed = crate::ext_csum::inode_seed(self.csum_seed, inode_num, generation);
            crate::ext_csum::stamp_extent_block_csum(seed, data);
        }
        self.write_block(block, data)
    }

    /// Add `delta` 512-byte sectors to an inode's `i_blocks` (an index block
    /// counts, the way the kernel counts it).
    fn adjust_inode_sectors(&mut self, inode_num: u32, delta: i64) -> Result<(), FilesystemError> {
        let group = (inode_num - 1) / self.inodes_per_group;
        let index = (inode_num - 1) % self.inodes_per_group;
        let gd = &self.group_descriptors[group as usize];
        let offset = self.partition_offset
            + gd.inode_table * self.block_size
            + index as u64 * self.inode_size as u64
            + 0x1C;
        let mut lo = [0u8; 4];
        self.reader.seek(SeekFrom::Start(offset))?;
        self.reader.read_exact(&mut lo)?;
        let sectors = (u32::from_le_bytes(lo) as i64 + delta).max(0) as u32;
        self.reader.seek(SeekFrom::Start(offset))?;
        self.reader.write_all(&sectors.to_le_bytes())?;
        self.reseal_inode_csum(inode_num)
    }

    /// Patch just the i_block field (60 bytes at offset 0x28) in an on-disk inode.
    fn patch_inode_block_field(
        &mut self,
        inode_num: u32,
        new_iblock: &[u8; 60],
    ) -> Result<(), FilesystemError> {
        let group = (inode_num - 1) / self.inodes_per_group;
        let index = (inode_num - 1) % self.inodes_per_group;
        let gd = &self.group_descriptors[group as usize];
        let offset = self.partition_offset
            + gd.inode_table * self.block_size
            + index as u64 * self.inode_size as u64
            + 0x28;
        self.reader.seek(SeekFrom::Start(offset))?;
        self.reader.write_all(new_iblock)?;
        self.reseal_inode_csum(inode_num)?;
        Ok(())
    }

    /// Update the i_size field of an inode on disk.
    fn update_inode_size(&mut self, inode_num: u32, new_size: u64) -> Result<(), FilesystemError> {
        let group = (inode_num - 1) / self.inodes_per_group;
        let index = (inode_num - 1) % self.inodes_per_group;
        let gd = &self.group_descriptors[group as usize];
        let base = self.partition_offset
            + gd.inode_table * self.block_size
            + index as u64 * self.inode_size as u64;

        // i_size_lo at 0x04
        self.reader.seek(SeekFrom::Start(base + 0x04))?;
        self.reader.write_all(&(new_size as u32).to_le_bytes())?;
        // i_size_hi at 0x6C
        self.reader.seek(SeekFrom::Start(base + 0x6C))?;
        self.reader
            .write_all(&((new_size >> 32) as u32).to_le_bytes())?;
        self.reseal_inode_csum(inode_num)?;
        Ok(())
    }

    /// Update the i_links_count field of an inode on disk.
    fn update_inode_links(&mut self, inode_num: u32, delta: i32) -> Result<(), FilesystemError> {
        let inode = self.read_inode(inode_num)?;
        let new_links = (inode.links_count as i32 + delta).max(0) as u16;

        let group = (inode_num - 1) / self.inodes_per_group;
        let index = (inode_num - 1) % self.inodes_per_group;
        let gd = &self.group_descriptors[group as usize];
        let base = self.partition_offset
            + gd.inode_table * self.block_size
            + index as u64 * self.inode_size as u64;

        self.reader.seek(SeekFrom::Start(base + 0x1A))?;
        self.reader.write_all(&new_links.to_le_bytes())?;
        self.reseal_inode_csum(inode_num)?;
        Ok(())
    }

    /// Set up block pointers for a new file's inode.
    fn set_inode_blocks_for_new_file(
        &mut self,
        _inode_num: u32,
        blocks: &[u64],
    ) -> Result<[u8; 60], FilesystemError> {
        let mut iblock = [0u8; 60];

        if self.has_extents {
            // Extent header: magic(2) + entries(2) + max(2) + depth(2) + generation(4).
            iblock[0..2].copy_from_slice(&EXT4_EXT_MAGIC.to_le_bytes());
            iblock[4..6].copy_from_slice(&4u16.to_le_bytes()); // eh_max = 4 inline leaves
                                                               // eh_depth [6..8] = 0, eh_generation [8..12] = 0

            // Build extents — merge contiguous blocks into single extents.
            let mut ext_idx = 0;
            let mut i = 0;
            while i < blocks.len() && ext_idx < 4 {
                let start = blocks[i];
                let logical_start = i as u32;
                let mut len = 1u16;
                while i + (len as usize) < blocks.len()
                    && blocks[i + (len as usize)] == start + len as u64
                    && len < 32768
                {
                    len += 1;
                }

                let off = 12 + ext_idx * 12;
                iblock[off..off + 4].copy_from_slice(&logical_start.to_le_bytes());
                iblock[off + 4..off + 6].copy_from_slice(&len.to_le_bytes());
                iblock[off + 6..off + 8].copy_from_slice(&((start >> 32) as u16).to_le_bytes());
                iblock[off + 8..off + 12].copy_from_slice(&(start as u32).to_le_bytes());

                i += len as usize;
                ext_idx += 1;
            }

            if i < blocks.len() {
                return Err(FilesystemError::Unsupported(
                    "ext4: file requires more than 4 extents (too fragmented for inline)".into(),
                ));
            }
            // eh_entries = the number of extents actually produced (contiguous runs
            // merge into one), NOT the raw block count.
            iblock[2..4].copy_from_slice(&(ext_idx as u16).to_le_bytes());
        } else {
            // ext2/3: direct block pointers
            for (idx, &blk) in blocks.iter().enumerate() {
                if idx < 12 {
                    let off = idx * 4;
                    iblock[off..off + 4].copy_from_slice(&(blk as u32).to_le_bytes());
                } else {
                    return Err(FilesystemError::Unsupported(
                        "ext2/3: indirect blocks for new files not yet supported (file too large)"
                            .into(),
                    ));
                }
            }
        }

        Ok(iblock)
    }
}

impl<R: Read + Write + Seek + Send> ExtFilesystem<R> {
    /// Write a new file's data into `blocks`, then its inode and its directory entry.
    #[allow(clippy::too_many_arguments)]
    fn fill_new_file(
        &mut self,
        parent: &FileEntry,
        name: &str,
        new_inode: u32,
        data_blocks: &[u64],
        data: &mut dyn std::io::Read,
        data_len: u64,
        options: &CreateFileOptions,
    ) -> Result<FileEntry, FilesystemError> {
        let parent_inode = parent.location as u32;
        let block_size = self.block_size as usize;
        let mut buf = vec![0u8; block_size];
        for &blk in data_blocks {
            buf.fill(0);
            let mut total_read = 0;
            while total_read < block_size {
                match data.read(&mut buf[total_read..]) {
                    Ok(0) => break,
                    Ok(n) => total_read += n,
                    Err(e) => return Err(FilesystemError::Io(e)),
                }
            }
            self.write_block(blk, &buf)?;
        }

        // Build and write inode
        let mode = options.mode.unwrap_or(0o100644);
        let uid = options.uid.unwrap_or(0);
        let gid = options.gid.unwrap_or(0);
        let flags = if self.has_extents { EXT4_EXTENTS_FL } else { 0 };
        let iblock = self.set_inode_blocks_for_new_file(new_inode, data_blocks)?;
        let mut inode_bytes = self.build_inode_bytes(
            mode,
            uid,
            gid,
            data_len,
            1,
            flags,
            &iblock,
            options.unix_times,
        );
        // i_blocks counts ALLOCATED 512-byte sectors (block_size/512 per fs
        // block), not ceil(size/512): the two differ for a partial final block on
        // block sizes above 512, and the block-based count is the correct one. (No
        // indirect blocks to add — new files here are capped at 12 direct blocks.)
        let sectors = data_blocks.len() as u32 * (self.block_size as u32 / 512);
        inode_bytes[0x1C..0x20].copy_from_slice(&sectors.to_le_bytes());
        self.write_inode_raw(new_inode, &inode_bytes)?;

        // Add directory entry
        self.add_dir_entry(parent_inode, name, new_inode, FT_REG_FILE)?;

        let path = if parent.path == "/" {
            format!("/{name}")
        } else {
            format!("{}/{name}", parent.path)
        };

        Ok(FileEntry::new_file(
            name.to_string(),
            path,
            data_len,
            new_inode as u64,
        ))
    }
}

// ---- EditableFilesystem implementation ----

/// A hashed (htree) directory keeps an index the editor does not maintain: refuse to change
/// it rather than overwrite `dx_root` or put names out of hash order (UNX-003).
fn refuse_hashed_dir(flags: u32) -> Result<(), FilesystemError> {
    const EXT2_INDEX_FL: u32 = 0x1000;
    if flags & EXT2_INDEX_FL != 0 {
        return Err(FilesystemError::Unsupported(
            "this ext directory is hashed (dir_index), which the editor does not maintain".into(),
        ));
    }
    Ok(())
}

const NEEDS_RECOVERY: &str =
    "this ext volume wasn't unmounted cleanly, so its journal must be recovered first (run Repair)";

/// Features whose layouts the editor does not maintain (UNX-004): META_BG moves group
/// descriptors, INLINE_DATA keeps file data in the inode,
/// BIGALLOC counts clusters, and any incompat bit we do not know about.
fn ext_edit_blocker(compat: u32, incompat: u32, ro_compat: u32) -> Option<String> {
    // Superblock backups in two groups of its own choosing.
    const SPARSE_SUPER2: u32 = 0x0200;
    const META_BG: u32 = 0x0010;
    const INLINE_DATA: u32 = 0x8000;
    const BIGALLOC: u32 = 0x0200;
    // FILETYPE, JOURNAL_DEV-less journal, EXTENTS, 64BIT, MMP, FLEX_BG, CSUM_SEED, LARGEDIR.
    const KNOWN: u32 =
        0x0002 | 0x0004 | 0x0010 | 0x0040 | 0x0080 | 0x0100 | 0x0200 | 0x2000 | 0x4000 | 0x8000;
    let why = if incompat & META_BG != 0 {
        "it uses meta_bg"
    } else if compat & SPARSE_SUPER2 != 0 {
        "it uses sparse_super2"
    } else if incompat & INLINE_DATA != 0 {
        "it uses inline_data"
    } else if ro_compat & BIGALLOC != 0 {
        "it uses bigalloc"
    } else if incompat & !KNOWN != 0 {
        "it has incompat features this editor does not know"
    } else {
        return None;
    };
    Some(format!("this ext volume is read-only here: {why}"))
}

impl<R: Read + Write + Seek + Send> ExtFilesystem<R> {
    fn ensure_editable(&self) -> Result<(), FilesystemError> {
        match &self.edit_blocker {
            Some(why) => Err(FilesystemError::Unsupported(why.clone())),
            None if self.recovery_pending => {
                Err(FilesystemError::Unsupported(NEEDS_RECOVERY.into()))
            }
            None => Ok(()),
        }
    }
}

impl<R: Read + Write + Seek + Send> EditableFilesystem for ExtFilesystem<R> {
    fn as_filesystem(&self) -> &dyn disk_core::filesystem::Filesystem {
        self
    }
    fn as_filesystem_mut(&mut self) -> &mut dyn disk_core::filesystem::Filesystem {
        self
    }
    fn edit_status(&mut self) -> EditStatus {
        match &self.edit_blocker {
            Some(why) => EditStatus::Refused(why.clone()),
            None if self.recovery_pending => EditStatus::NeedsRepair(NEEDS_RECOVERY.into()),
            None => EditStatus::Ready,
        }
    }
    fn repair(&mut self) -> Result<disk_core::fsck::RepairReport, FilesystemError> {
        if let Some(why) = &self.edit_blocker {
            return Err(FilesystemError::Unsupported(why.clone()));
        }
        let mut done = Vec::new();
        if self.recovery_pending {
            let first = crate::ext_journal::recover(self)?;
            if self.recovery_pending {
                return Ok(first);
            }
            done = first.fixes_applied;
        }
        let mut report = crate::ext_fsck::repair_ext(self)?;
        // `sync_metadata` writes the counts held in memory, so take the repaired ones.
        self.reload()?;
        done.append(&mut report.fixes_applied);
        report.fixes_applied = done;
        Ok(report)
    }

    fn create_file(
        &mut self,
        parent: &FileEntry,
        name: &str,
        data: &mut dyn std::io::Read,
        data_len: u64,
        options: &CreateFileOptions,
    ) -> Result<FileEntry, FilesystemError> {
        self.ensure_editable()?;
        validate_ext_name(name)?;

        let parent_inode = parent.location as u32;
        if self.name_exists_in_dir(parent_inode, name)? {
            return Err(FilesystemError::AlreadyExists(name.to_string()));
        }

        // Check free space (data + 1 block overhead for directory entry growth)
        let needed = data_len + self.block_size;
        if self.free_blocks * self.block_size < needed {
            return Err(FilesystemError::DiskFull("not enough free space".into()));
        }

        let parent_group = (parent_inode - 1) / self.inodes_per_group;
        let block_size = self.block_size as usize;
        let blocks_needed = if data_len == 0 {
            0
        } else {
            (data_len as usize).div_ceil(block_size)
        };

        // Decide where the data goes before taking anything, so a file that cannot be stored
        // is refused with the volume untouched.
        let runs = if !self.has_extents {
            if blocks_needed > 12 {
                return Err(FilesystemError::Unsupported(
                    "ext2/3: indirect blocks for new files not yet supported (file too large)"
                        .into(),
                ));
            }
            None
        } else if blocks_needed == 0 {
            Some(Vec::new())
        } else {
            let plan = self.plan_runs(blocks_needed as u64, 4, parent_group)?;
            Some(plan.ok_or_else(|| {
                FilesystemError::Unsupported(
                    "ext4: free space is too fragmented to hold this file in 4 extents".into(),
                )
            })?)
        };

        let new_inode = self.allocate_inode(parent_group)?;
        let data_blocks = match &runs {
            Some(runs) => match self.take_runs(runs) {
                Ok(()) => runs.iter().flat_map(|&(at, len)| at..at + len).collect(),
                Err(e) => {
                    let _ = self.free_inode(new_inode);
                    return Err(e);
                }
            },
            None => match self.allocate_blocks(blocks_needed, parent_group) {
                Ok(b) => b,
                Err(e) => {
                    let _ = self.free_inode(new_inode);
                    return Err(e);
                }
            },
        };
        let written = self.fill_new_file(
            parent,
            name,
            new_inode,
            &data_blocks,
            data,
            data_len,
            options,
        );
        if written.is_err() {
            // Give back what this file took; the error is the one worth reporting.
            let _ = self.free_blocks_list(&data_blocks);
            let _ = self.free_inode(new_inode);
        }
        written
    }

    fn create_directory(
        &mut self,
        parent: &FileEntry,
        name: &str,
        options: &CreateDirectoryOptions,
    ) -> Result<FileEntry, FilesystemError> {
        self.ensure_editable()?;
        validate_ext_name(name)?;

        let parent_inode = parent.location as u32;
        if self.name_exists_in_dir(parent_inode, name)? {
            return Err(FilesystemError::AlreadyExists(name.to_string()));
        }

        let parent_group = (parent_inode - 1) / self.inodes_per_group;

        // Allocate inode and 1 data block
        let new_inode = self.allocate_inode(parent_group)?;
        let dir_blocks = self.allocate_blocks(1, parent_group)?;
        let dir_block = dir_blocks[0];

        // Initialize directory block with . and .. entries. On metadata_csum the
        // `..` entry stops short of the 12-byte checksum tail.
        let block_size = self.block_size as usize;
        let usable = self.dir_usable_len(block_size);
        let mut dir_data = vec![0u8; block_size];

        // . entry: inode = new_inode, rec_len = 12, name_len = 1, file_type = FT_DIR
        dir_data[0..4].copy_from_slice(&new_inode.to_le_bytes());
        dir_data[4..6].copy_from_slice(&12u16.to_le_bytes());
        dir_data[6] = 1;
        dir_data[7] = FT_DIR;
        dir_data[8] = b'.';

        // .. entry: inode = parent_inode, rec_len = rest of the usable area
        let dotdot_rec_len = (usable - 12) as u16;
        dir_data[12..16].copy_from_slice(&parent_inode.to_le_bytes());
        dir_data[16..18].copy_from_slice(&dotdot_rec_len.to_le_bytes());
        dir_data[18] = 2;
        dir_data[19] = FT_DIR;
        dir_data[20] = b'.';
        dir_data[21] = b'.';

        // Build inode
        let mode = options.mode.unwrap_or(0o40755);
        let uid = options.uid.unwrap_or(0);
        let gid = options.gid.unwrap_or(0);
        let flags = if self.has_extents { EXT4_EXTENTS_FL } else { 0 };
        let iblock = self.set_inode_blocks_for_new_file(new_inode, &dir_blocks)?;
        let inode_bytes = self.build_inode_bytes(
            mode,
            uid,
            gid,
            self.block_size,
            2,
            flags,
            &iblock,
            options.unix_times,
        );
        self.write_inode_raw(new_inode, &inode_bytes)?;

        // Write the directory block now that inode 8's generation is on disk (its
        // checksum tail is stamped by write_dir_block).
        self.write_dir_block(dir_block, new_inode, &mut dir_data)?;

        // Add entry in parent directory
        self.add_dir_entry(parent_inode, name, new_inode, FT_DIR)?;

        // Increment parent's link count (for the .. reference)
        self.update_inode_links(parent_inode, 1)?;

        // Account for the new directory in the group's bg_used_dirs_count.
        let new_group = ((new_inode - 1) / self.inodes_per_group) as usize;
        self.adjust_used_dirs(new_group, 1)?;

        let path = if parent.path == "/" {
            format!("/{name}")
        } else {
            format!("{}/{name}", parent.path)
        };

        Ok(FileEntry::new_directory(
            name.to_string(),
            path,
            new_inode as u64,
        ))
    }

    fn delete_entry(
        &mut self,
        parent: &FileEntry,
        entry: &FileEntry,
    ) -> Result<(), FilesystemError> {
        self.ensure_editable()?;
        if entry.is_directory() {
            let children = self.list_directory(entry)?;
            if !children.is_empty() {
                return Err(FilesystemError::InvalidData(format!(
                    "directory '{}' is not empty",
                    entry.name
                )));
            }
        }

        let parent_inode = parent.location as u32;
        let entry_inode = entry.location as u32;
        let victim = self.fsck_read_inode(entry_inode)?;
        if !entry.is_directory() && victim.links_count > 1 {
            // Another name still links the inode: drop this name and one link only (UNX-001).
            self.remove_dir_entry(parent_inode, &entry.name)?;
            self.update_inode_links(entry_inode, -1)?;
            return Ok(());
        }

        // Every block the inode owns: data plus indirect / extent-index blocks, and none for
        // fast symlinks, devices or inline data, whose i_block is not pointers (UNX-002 / 023).
        let owned = self.fsck_owned_blocks(&victim)?;
        // A damaged attribute block must stop the delete before it changes anything.
        self.read_xattr_block(victim.xattr_block)?;

        // Remove directory entry from parent
        self.remove_dir_entry(parent_inode, &entry.name)?;
        self.free_blocks_list(&owned)?;
        self.release_xattr_block(victim.xattr_block)?;

        // If directory, decrement parent's link count and the group's dir count.
        if entry.is_directory() {
            self.update_inode_links(parent_inode, -1)?;
            let group = ((entry_inode - 1) / self.inodes_per_group) as usize;
            self.adjust_used_dirs(group, -1)?;
        }

        // Free the inode
        self.free_inode(entry_inode)?;

        Ok(())
    }

    fn rename(
        &mut self,
        parent: &FileEntry,
        entry: &FileEntry,
        new_name: &str,
    ) -> Result<(), FilesystemError> {
        self.ensure_editable()?;
        if new_name == entry.name {
            return Ok(());
        }
        validate_ext_name(new_name)?;

        let parent_inode = parent.location as u32;
        // ext names are case-sensitive, so any name that differs from the
        // old one (including a case-only change) is a genuinely distinct
        // dirent — reject only if that exact name already occupies the
        // directory.
        if self.name_exists_in_dir(parent_inode, new_name)? {
            return Err(FilesystemError::AlreadyExists(new_name.to_string()));
        }

        // The name lives only in the dirent; the inode keeps its number
        // and data. Match the file_type create uses for this kind.
        // From the inode's mode, so a symlink, device or fifo keeps its type (UNX-027).
        let mode = self.read_inode(entry.location as u32)?.mode;
        let file_type = match mode & 0xF000 {
            0x4000 => FT_DIR,
            0xA000 => FT_SYMLINK,
            0x2000 => FT_CHRDEV,
            0x6000 => FT_BLKDEV,
            0x1000 => FT_FIFO,
            0xC000 => FT_SOCK,
            _ => FT_REG_FILE,
        };

        // Add the new dirent first (pointing at the same inode), then
        // remove the old one (matched by old name), so a mid-failure
        // never leaves the inode unreferenced. A same-parent rename does
        // not change link counts, so we do not touch update_inode_links.
        self.add_dir_entry(parent_inode, new_name, entry.location as u32, file_type)?;
        self.remove_dir_entry(parent_inode, &entry.name)?;
        Ok(())
    }

    fn set_permissions(&mut self, entry: &FileEntry, mode: u32) -> Result<(), FilesystemError> {
        self.ensure_editable()?;
        let inode_num = entry.location as u32;
        let inode = self.read_inode(inode_num)?;

        // Preserve file type bits (S_IFMT = 0o170000), change only permission bits
        let new_mode = (inode.mode & 0o170000) | (mode & 0o7777);

        let group = (inode_num - 1) / self.inodes_per_group;
        let index = (inode_num - 1) % self.inodes_per_group;
        let gd = &self.group_descriptors[group as usize];
        let base = self.partition_offset
            + gd.inode_table * self.block_size
            + index as u64 * self.inode_size as u64;

        self.reader.seek(SeekFrom::Start(base))?;
        self.reader.write_all(&(new_mode as u16).to_le_bytes())?;
        self.reseal_inode_csum(inode_num)?;

        Ok(())
    }

    fn set_owner(&mut self, entry: &FileEntry, uid: u32, gid: u32) -> Result<(), FilesystemError> {
        self.ensure_editable()?;
        let inode_num = entry.location as u32;

        // ext splits each id into a low half in the classic 128-byte
        // inode and a high half in the extension beyond it. On a
        // 128-byte inode there is nowhere to put the top half, so an id
        // past 16 bits is refused rather than silently truncated — the
        // read path applies the same `buf.len()` bounds.
        let uid_hi_fits = self.inode_size >= 0x7A;
        let gid_hi_fits = self.inode_size >= 0x7C;
        if !uid_hi_fits {
            disk_core::unix_common::inode::check_id_width(uid, 16, "uid")?;
        }
        if !gid_hi_fits {
            disk_core::unix_common::inode::check_id_width(gid, 16, "gid")?;
        }

        let group = (inode_num - 1) / self.inodes_per_group;
        let index = (inode_num - 1) % self.inodes_per_group;
        let gd = &self.group_descriptors[group as usize];
        let base = self.partition_offset
            + gd.inode_table * self.block_size
            + index as u64 * self.inode_size as u64;

        // i_uid_lo (0x02) / i_gid_lo (0x18)
        self.reader.seek(SeekFrom::Start(base + 0x02))?;
        self.reader.write_all(&(uid as u16).to_le_bytes())?;
        self.reader.seek(SeekFrom::Start(base + 0x18))?;
        self.reader.write_all(&(gid as u16).to_le_bytes())?;
        // i_uid_hi (0x78) / i_gid_hi (0x7A)
        if uid_hi_fits {
            self.reader.seek(SeekFrom::Start(base + 0x78))?;
            self.reader.write_all(&((uid >> 16) as u16).to_le_bytes())?;
        }
        if gid_hi_fits {
            self.reader.seek(SeekFrom::Start(base + 0x7A))?;
            self.reader.write_all(&((gid >> 16) as u16).to_le_bytes())?;
        }
        self.reseal_inode_csum(inode_num)?;

        Ok(())
    }

    fn sync_metadata(&mut self) -> Result<(), FilesystemError> {
        self.write_superblock()?;
        // Group descriptors are written immediately when modified,
        // so we just need to flush here.
        self.reader.flush()?;
        Ok(())
    }

    fn free_space(&mut self) -> Result<u64, FilesystemError> {
        Ok(self.free_blocks * self.block_size)
    }
}

// ---- Extent tree helpers ----

struct ExtentHeader {
    entries: u16,
    depth: u16,
}

struct ExtentLeaf {
    logical_block: u32,
    len: u16,
    physical_block: u64,
}

struct ExtentIndex {
    #[allow(dead_code)]
    logical_block: u32,
    child_block: u64,
}

fn is_extent_header(data: &[u8]) -> bool {
    data.len() >= 2 && u16::from_le_bytes([data[0], data[1]]) == EXT4_EXT_MAGIC
}

/// Serialize a single ext inode into an `inode_size`-byte buffer. Free-standing
/// so the blank-volume formatter (`ext_format`) can lay down the reserved root
/// and lost+found inodes before any `ExtFilesystem` exists; the `ExtFilesystem`
/// method of the same name delegates here.
///
/// `times`, when set, replaces the default `now` stamp on atime/mtime/ctime so
/// a cross-fs import (dir_import / tar_import / stage_copy) preserves the
/// source's mtime end-to-end. `None` still stamps `now` — the case for a
/// genuinely new file (rb-cli `put` from stdin, GUI "new blank file").
#[allow(clippy::too_many_arguments)]
pub(crate) fn build_inode_bytes(
    inode_size: u16,
    mode: u32,
    uid: u32,
    gid: u32,
    size: u64,
    links: u16,
    flags: u32,
    block_data: &[u8; 60],
    times: Option<disk_core::times::UnixTimes>,
) -> Vec<u8> {
    let mut buf = vec![0u8; inode_size as usize];
    let resolved = disk_core::times::resolve_or_now(times);
    let atime = resolved.atime_or_now() as u32;
    let mtime = resolved.mtime_or_now() as u32;
    let ctime = resolved.ctime_or_now() as u32;

    // i_mode (0x00)
    buf[0x00..0x02].copy_from_slice(&(mode as u16).to_le_bytes());
    // i_uid_lo (0x02)
    buf[0x02..0x04].copy_from_slice(&(uid as u16).to_le_bytes());
    // i_size_lo (0x04)
    buf[0x04..0x08].copy_from_slice(&(size as u32).to_le_bytes());
    // i_atime (0x08)
    buf[0x08..0x0C].copy_from_slice(&atime.to_le_bytes());
    // i_ctime (0x0C)
    buf[0x0C..0x10].copy_from_slice(&ctime.to_le_bytes());
    // i_mtime (0x10)
    buf[0x10..0x14].copy_from_slice(&mtime.to_le_bytes());
    // i_links_count (0x1A)
    buf[0x1A..0x1C].copy_from_slice(&links.to_le_bytes());
    // i_blocks_lo (0x1C) — number of 512-byte sectors (we compute from size)
    let sectors = size.div_ceil(512) as u32;
    buf[0x1C..0x20].copy_from_slice(&sectors.to_le_bytes());
    // i_flags (0x20)
    buf[0x20..0x24].copy_from_slice(&flags.to_le_bytes());
    // i_gid_lo (0x18)
    buf[0x18..0x1A].copy_from_slice(&(gid as u16).to_le_bytes());
    // i_block (0x28..0x64) — 60 bytes
    buf[0x28..0x64].copy_from_slice(block_data);
    // i_size_hi (0x6C) for large files
    buf[0x6C..0x70].copy_from_slice(&((size >> 32) as u32).to_le_bytes());
    // i_uid_hi (0x78)
    if buf.len() >= 0x7A {
        buf[0x78..0x7A].copy_from_slice(&((uid >> 16) as u16).to_le_bytes());
    }
    // i_gid_hi (0x7A)
    if buf.len() >= 0x7C {
        buf[0x7A..0x7C].copy_from_slice(&((gid >> 16) as u16).to_le_bytes());
    }

    buf
}

fn parse_extent_header(data: &[u8]) -> Result<ExtentHeader, FilesystemError> {
    if data.len() < 12 {
        return Err(FilesystemError::Parse(
            "ext: extent header too short".into(),
        ));
    }
    let magic = u16::from_le_bytes([data[0], data[1]]);
    if magic != EXT4_EXT_MAGIC {
        return Err(FilesystemError::Parse(format!(
            "ext: invalid extent magic 0x{magic:04X}"
        )));
    }
    let entries = u16::from_le_bytes([data[2], data[3]]);
    let depth = u16::from_le_bytes([data[6], data[7]]);
    // ext4 trees are at most 5 deep (EXT4_MAX_EXTENT_DEPTH).
    if depth > 5 {
        return Err(FilesystemError::Parse(format!(
            "ext: extent tree depth {depth} is past ext4's limit of 5"
        )));
    }
    Ok(ExtentHeader { entries, depth })
}

/// A child extent node must sit below its parent, or a node pointing at itself recurses forever.
fn check_child_depth(parent: &ExtentHeader, child: &[u8]) -> Result<(), FilesystemError> {
    let c = parse_extent_header(child)?;
    if c.depth >= parent.depth {
        return Err(FilesystemError::Parse(format!(
            "ext: extent node at depth {} under a depth-{} parent",
            c.depth, parent.depth
        )));
    }
    Ok(())
}

/// Write one `ext4_extent` (12 bytes) describing a single block.
fn write_extent(slot: &mut [u8], logical: u32, physical: u64) {
    slot[0..4].copy_from_slice(&logical.to_le_bytes());
    slot[4..6].copy_from_slice(&1u16.to_le_bytes());
    slot[6..8].copy_from_slice(&((physical >> 32) as u16).to_le_bytes());
    slot[8..12].copy_from_slice(&(physical as u32).to_le_bytes());
}

fn parse_extent_leaves(data: &[u8], count: u16) -> Vec<u64> {
    let mut blocks = Vec::new();
    for i in 0..count as usize {
        let off = 12 + i * 12; // header is 12 bytes, each extent is 12 bytes
        if off + 12 > data.len() {
            break;
        }
        let leaf = parse_one_extent_leaf(data, off);
        let real_len = if leaf.len > 32768 {
            leaf.len - 32768 // uninitialized extent
        } else {
            leaf.len
        };
        for j in 0..real_len as u64 {
            blocks.push(leaf.physical_block + j);
        }
    }
    blocks
}

fn parse_one_extent_leaf(data: &[u8], off: usize) -> ExtentLeaf {
    let logical_block = le32(data, off);
    let len = u16::from_le_bytes([data[off + 4], data[off + 5]]);
    let start_hi = u16::from_le_bytes([data[off + 6], data[off + 7]]) as u64;
    let start_lo = le32(data, off + 8) as u64;
    ExtentLeaf {
        logical_block,
        len,
        physical_block: (start_hi << 32) | start_lo,
    }
}

fn parse_extent_indices(data: &[u8], count: u16) -> Vec<ExtentIndex> {
    let mut indices = Vec::new();
    for i in 0..count as usize {
        let off = 12 + i * 12;
        if off + 12 > data.len() {
            break;
        }
        let logical_block = le32(data, off);
        let leaf_lo = le32(data, off + 4) as u64;
        let leaf_hi = u16::from_le_bytes([data[off + 8], data[off + 9]]) as u64;
        indices.push(ExtentIndex {
            logical_block,
            child_block: (leaf_hi << 32) | leaf_lo,
        });
    }
    indices
}

// ---- Relocation helpers ----

/// Check whether a block group gets a superblock + GDT backup.
///
/// With the sparse_super feature (standard since ext2 rev 1), only groups 0, 1,
/// and groups whose number is a power of 3, 5, or 7 get superblock backups.
/// Without sparse_super every group has a backup.
fn has_superblock_backup(group: u32, sparse_super: bool) -> bool {
    if !sparse_super {
        return true;
    }
    if group <= 1 {
        return true;
    }
    for base in [3u32, 5, 7] {
        let mut p = base;
        while p < group {
            p = match p.checked_mul(base) {
                Some(v) => v,
                None => break,
            };
        }
        if p == group {
            return true;
        }
    }
    false
}

/// Calculate how many blocks at the start of a block group are reserved for
/// metadata (superblock backup, GDT copies, block bitmap, inode bitmap, and
/// inode table).
///
/// Returns a count of metadata blocks. Data blocks in the group start after
/// this many blocks from the group's first block.
fn metadata_blocks_in_group(
    group: u32,
    block_size: u64,
    blocks_per_group: u32,
    desc_size: u16,
    total_groups: u32,
    inodes_per_group: u32,
    inode_size: u16,
    sparse_super: bool,
) -> u64 {
    let mut count: u64 = 0;

    // Superblock backup + GDT copies
    if has_superblock_backup(group, sparse_super) {
        count += 1; // superblock (or boot block + superblock for group 0 with 1K blocks)
                    // GDT: ceil(total_groups * desc_size / block_size)
        let gdt_bytes = total_groups as u64 * desc_size as u64;
        count += gdt_bytes.div_ceil(block_size);
    }

    // Block bitmap: 1 block
    count += 1;
    // Inode bitmap: 1 block
    count += 1;
    // Inode table: ceil(inodes_per_group * inode_size / block_size)
    let inode_table_bytes = inodes_per_group as u64 * inode_size as u64;
    count += inode_table_bytes.div_ceil(block_size);

    // Never exceed blocks_per_group
    count.min(blocks_per_group as u64)
}

/// Relocation plan produced by `build_relocation_map`.
#[derive(Debug)]
pub struct RelocationPlan {
    /// Minimum number of block groups needed to hold all data + metadata.
    pub min_groups: u32,
    /// New total block count (min_groups * blocks_per_group, capped to original).
    pub new_total_blocks: u64,
    /// Mapping from old block number to new block number for relocated blocks.
    pub relocations: std::collections::HashMap<u64, u64>,
    /// Whether any relocation is actually needed (false = data already fits).
    pub needs_relocation: bool,
    /// When true, the packed image drops the `resize_inode` feature: inode 7 is
    /// zeroed, `s_reserved_gdt_blocks` set to 0, and every block below owned by
    /// the resize inode is freed. Dropping the feature is far simpler than
    /// rebuilding the reserved-GDT double-indirect structure for the smaller
    /// geometry, which would be error-prone.
    pub drop_resize_inode: bool,
    /// Blocks that are allocated in the source but freed in the packed image
    /// (the resize inode's reserved-GDT blocks + its own indirect blocks). These
    /// are never relocated; in surviving groups they become free space.
    pub freed_blocks: std::collections::HashSet<u64>,
}

/// Recursively collect every block reachable from an indirect block pointer:
/// `block` is a data block at `depth == 0`, otherwise an indirect block whose
/// entries are followed at `depth - 1`. The pointer blocks themselves are
/// collected too.
fn collect_indirect_owned<R: Read + Seek>(
    reader: &mut R,
    partition_offset: u64,
    block_size: u64,
    block: u64,
    depth: u32,
    out: &mut std::collections::HashSet<u64>,
) -> Result<(), FilesystemError> {
    if block == 0 {
        return Ok(());
    }
    out.insert(block);
    if depth == 0 {
        return Ok(());
    }
    reader.seek(SeekFrom::Start(partition_offset + block * block_size))?;
    let mut buf = vec![0u8; block_size as usize];
    reader.read_exact(&mut buf)?;
    for i in 0..(block_size as usize / 4) {
        let child = le32(&buf, i * 4) as u64;
        if child != 0 {
            collect_indirect_owned(reader, partition_offset, block_size, child, depth - 1, out)?;
        }
    }
    Ok(())
}

/// Collect every block owned by the resize inode (inode 7). It is always
/// indirect-mapped (even on ext4) and reserves GDT-growth blocks through its
/// double-indirect pointer. `inode7` is the raw inode (>= 0x28+60 bytes).
fn collect_resize_inode_blocks<R: Read + Seek>(
    reader: &mut R,
    partition_offset: u64,
    block_size: u64,
    inode7: &[u8],
) -> Result<std::collections::HashSet<u64>, FilesystemError> {
    let mut out = std::collections::HashSet::new();
    if inode7.len() < 0x28 + 60 {
        return Ok(out);
    }
    let ib = &inode7[0x28..0x28 + 60];
    for i in 0..12 {
        let b = le32(ib, i * 4) as u64;
        if b != 0 {
            out.insert(b);
        }
    }
    // i_block[12]=single, [13]=double, [14]=triple indirect.
    collect_indirect_owned(
        reader,
        partition_offset,
        block_size,
        le32(ib, 48) as u64,
        1,
        &mut out,
    )?;
    collect_indirect_owned(
        reader,
        partition_offset,
        block_size,
        le32(ib, 52) as u64,
        2,
        &mut out,
    )?;
    collect_indirect_owned(
        reader,
        partition_offset,
        block_size,
        le32(ib, 56) as u64,
        3,
        &mut out,
    )?;
    Ok(out)
}

/// Analyse an ext2/3/4 filesystem and build a plan to pack it into fewer
/// block groups.
///
/// Scans all block bitmaps to find the highest used block, determines the
/// minimum number of block groups, and — if data extends beyond that
/// boundary — pairs out-of-bounds allocated blocks with free data blocks
/// within the boundary.
// Block-group walks: `group` is both an index into `gd_infos` /
// `allocated_by_group` AND a numeric block-group number used for
// arithmetic (group_start, group_count comparisons). Refactoring to
// `enumerate()` saves little and risks off-by-one in tested fs code.
#[allow(clippy::needless_range_loop)]
pub fn build_relocation_map<R: Read + Seek>(
    reader: &mut R,
    partition_offset: u64,
) -> Result<RelocationPlan, FilesystemError> {
    use std::collections::HashMap;

    // ---- Parse superblock ----
    reader.seek(SeekFrom::Start(partition_offset + SUPERBLOCK_OFFSET))?;
    let mut sb = [0u8; SUPERBLOCK_SIZE];
    reader.read_exact(&mut sb)?;

    let magic = u16::from_le_bytes([sb[0x38], sb[0x39]]);
    if magic != EXT_MAGIC {
        return Err(FilesystemError::Parse(format!(
            "ext relocation: invalid magic 0x{magic:04X}"
        )));
    }

    let blocks_count_lo = le32(&sb, 0x04);
    let first_data_block = le32(&sb, 0x14);
    let log_block_size = le32(&sb, 0x18);
    let blocks_per_group = le32(&sb, 0x20);
    let inodes_per_group = le32(&sb, 0x28);
    let inode_size = u16::from_le_bytes([sb[0x58], sb[0x59]]);
    let feature_incompat = le32(&sb, 0x60);
    let feature_ro_compat = le32(&sb, 0x64);

    let block_size = 1024u64 << log_block_size;
    let is_64bit = feature_incompat & INCOMPAT_64BIT != 0;
    let sparse_super = feature_ro_compat & 0x0001 != 0; // RO_COMPAT_SPARSE_SUPER

    let desc_size: u16 = if is_64bit {
        let ds = u16::from_le_bytes([sb[0xFE], sb[0xFF]]);
        if ds >= 64 {
            ds
        } else {
            64
        }
    } else {
        32
    };

    let total_blocks = if is_64bit {
        let hi = le32(&sb, 0x150) as u64;
        (hi << 32) | blocks_count_lo as u64
    } else {
        blocks_count_lo as u64
    };

    if blocks_per_group == 0 {
        return Err(FilesystemError::Parse(
            "ext relocation: blocks_per_group is 0".into(),
        ));
    }

    let group_count =
        (total_blocks - first_data_block as u64).div_ceil(blocks_per_group as u64) as u32;

    // ---- Read GDT ----
    let sb_block = if block_size == 1024 { 1 } else { 0 };
    let gdt_block = sb_block + 1;
    let gdt_offset = partition_offset + gdt_block * block_size;
    let gdt_bytes_needed = group_count as usize * desc_size as usize;
    let mut gdt_buf = vec![0u8; gdt_bytes_needed];
    reader.seek(SeekFrom::Start(gdt_offset))?;
    reader.read_exact(&mut gdt_buf)?;

    // Parse block bitmap locations and flags
    let mut gd_infos: Vec<(u64, u16)> = Vec::with_capacity(group_count as usize);
    for i in 0..group_count as usize {
        let off = i * desc_size as usize;
        let d = &gdt_buf[off..];
        let block_bitmap_lo = le32(d, 0x00) as u64;
        let flags = u16::from_le_bytes([d[0x12], d[0x13]]);
        let block_bitmap = if is_64bit && desc_size >= 64 {
            let bb_hi = le32(d, 0x20) as u64;
            (bb_hi << 32) | block_bitmap_lo
        } else {
            block_bitmap_lo
        };
        gd_infos.push((block_bitmap, flags));
    }

    // ---- Resize inode (inode 7): drop it in the packed image ----
    // Its reserved-GDT double-indirect blocks are scattered across every
    // superblock-backup group (up to the far end of the disk), which would block
    // any shrink. Rather than rebuild that structure for the smaller geometry we
    // drop the resize_inode feature: collect its blocks so they are never
    // relocated and get freed, and mark the plan to zero inode 7.
    let feature_compat = le32(&sb, 0x5C);
    let drop_resize_inode = feature_compat & 0x0010 != 0; // COMPAT_RESIZE_INODE
    let mut freed_blocks: std::collections::HashSet<u64> = std::collections::HashSet::new();
    if drop_resize_inode {
        let it0_lo = le32(&gdt_buf, 0x08) as u64;
        let it0 = if is_64bit && desc_size >= 64 {
            (le32(&gdt_buf, 0x28) as u64) << 32 | it0_lo
        } else {
            it0_lo
        };
        let ino7_off = partition_offset + it0 * block_size + 6 * inode_size as u64;
        reader.seek(SeekFrom::Start(ino7_off))?;
        let mut ino7 = vec![0u8; inode_size as usize];
        reader.read_exact(&mut ino7)?;
        freed_blocks = collect_resize_inode_blocks(reader, partition_offset, block_size, &ino7)?;
    }

    // ---- Scan bitmaps: collect all allocated blocks per group ----
    // We need to know: (a) total allocated blocks, (b) which are in which group,
    // (c) which blocks in each group are metadata vs data.
    let mut allocated_by_group: Vec<Vec<u64>> = Vec::with_capacity(group_count as usize);

    for group in 0..group_count as usize {
        let group_start = first_data_block as u64 + group as u64 * blocks_per_group as u64;
        let group_block_count = if group as u32 == group_count - 1 {
            total_blocks - group_start
        } else {
            blocks_per_group as u64
        };

        let (_bitmap_block, flags) = gd_infos[group];

        if flags & BG_BLOCK_UNINIT != 0 {
            allocated_by_group.push(Vec::new());
            continue;
        }

        // Read bitmap
        reader.seek(SeekFrom::Start(
            partition_offset + gd_infos[group].0 * block_size,
        ))?;
        let mut bitmap_data = vec![0u8; block_size as usize];
        reader.read_exact(&mut bitmap_data)?;

        let bm = BitmapReader::new(&bitmap_data, group_block_count);
        let allocated: Vec<u64> = bm.iter_set_bits().map(|bit| group_start + bit).collect();
        allocated_by_group.push(allocated);
    }

    // ---- Determine which allocated blocks are data (not metadata) ----
    // Take metadata positions from the ACTUAL group descriptors: flex_bg clusters
    // every group's block/inode bitmap + inode table into the flex-group leader, so
    // they are NOT at a fixed per-group offset. (Reserved-GDT blocks are handled via
    // `freed_blocks`, not here.) Also record each group's (bbm, ibm, itable) for the
    // dropped-metadata free-target calc below.
    let gd_u64 = |d: &[u8], lo: usize, hi: usize| -> u64 {
        let v = le32(d, lo) as u64;
        if is_64bit && desc_size >= 64 {
            (le32(d, hi) as u64) << 32 | v
        } else {
            v
        }
    };
    let gdt_blocks_cnt = (group_count as u64 * desc_size as u64).div_ceil(block_size);
    let itable_blocks = (inodes_per_group as u64 * inode_size as u64).div_ceil(block_size);
    let sb_blk = if block_size == 1024 { 1u64 } else { 0 };
    let mut metadata_blocks_set: std::collections::HashSet<u64> = std::collections::HashSet::new();
    let mut meta_locs: Vec<(u64, u64, u64)> = Vec::with_capacity(group_count as usize);
    metadata_blocks_set.insert(0);
    if block_size == 1024 {
        metadata_blocks_set.insert(1);
    }
    for k in 0..gdt_blocks_cnt {
        metadata_blocks_set.insert(sb_blk + 1 + k);
    }
    for g in 0..group_count as usize {
        let gs = first_data_block as u64 + g as u64 * blocks_per_group as u64;
        if g > 0 && has_superblock_backup(g as u32, sparse_super) {
            metadata_blocks_set.insert(gs);
            for k in 0..gdt_blocks_cnt {
                metadata_blocks_set.insert(gs + 1 + k);
            }
        }
        let d = &gdt_buf[g * desc_size as usize..];
        let (bb, ib, it) = (
            gd_u64(d, 0x00, 0x20),
            gd_u64(d, 0x04, 0x24),
            gd_u64(d, 0x08, 0x28),
        );
        metadata_blocks_set.insert(bb);
        metadata_blocks_set.insert(ib);
        for k in 0..itable_blocks {
            metadata_blocks_set.insert(it + k);
        }
        meta_locs.push((bb, ib, it));
    }

    // Count total allocated data blocks (excluding metadata and blocks we're
    // going to free, i.e. the dropped resize inode's reserved-GDT structure).
    let total_data_blocks: u64 = allocated_by_group
        .iter()
        .flatten()
        .filter(|b| !metadata_blocks_set.contains(b) && !freed_blocks.contains(b))
        .count() as u64;

    // ---- Calculate minimum groups ----
    // Each group provides (blocks_per_group - metadata_blocks) data slots.
    // We need enough groups so sum of data slots >= total_data_blocks.
    let mut min_groups: u32 = 1;
    loop {
        let available: u64 = (0..min_groups)
            .map(|g| {
                let meta = metadata_blocks_in_group(
                    g,
                    block_size,
                    blocks_per_group,
                    desc_size,
                    min_groups, // GDT size depends on group count
                    inodes_per_group,
                    inode_size,
                    sparse_super,
                );
                blocks_per_group as u64 - meta
            })
            .sum();
        if available >= total_data_blocks {
            break;
        }
        min_groups += 1;
        if min_groups > group_count {
            // Can't shrink at all
            min_groups = group_count;
            break;
        }
    }

    // Inode safety: the packed image relocates data *blocks* but never inodes, so
    // a group that still holds an allocated inode must not be dropped — the file it
    // describes would vanish. Raise min_groups to cover the highest group with any
    // allocated inode. (Group 0 always holds the reserved inodes; higher groups on
    // a mostly-empty fs are BG_INODE_UNINIT and hold none.)
    let mut min_inode_groups: u32 = 1;
    for group in 0..group_count as usize {
        let (_bb, flags) = gd_infos[group];
        if flags & BG_INODE_UNINIT != 0 {
            continue;
        }
        let off = group * desc_size as usize;
        let ib_lo = le32(&gdt_buf[off..], 0x04) as u64;
        let inode_bitmap = if is_64bit && desc_size >= 64 {
            ((le32(&gdt_buf[off..], 0x24) as u64) << 32) | ib_lo
        } else {
            ib_lo
        };
        reader.seek(SeekFrom::Start(
            partition_offset + inode_bitmap * block_size,
        ))?;
        let mut ibm = vec![0u8; block_size as usize];
        reader.read_exact(&mut ibm)?;
        if BitmapReader::new(&ibm, inodes_per_group as u64)
            .iter_set_bits()
            .next()
            .is_some()
        {
            min_inode_groups = group as u32 + 1;
        }
    }
    min_groups = min_groups.max(min_inode_groups);

    let no_shrink = |mg: u32| RelocationPlan {
        min_groups: mg,
        new_total_blocks: total_blocks,
        relocations: HashMap::new(),
        needs_relocation: false,
        drop_resize_inode: false,
        freed_blocks: std::collections::HashSet::new(),
    };

    // If min_groups == group_count, no shrinking is possible
    if min_groups >= group_count {
        return Ok(no_shrink(group_count));
    }

    // Blocks that are live in the packed image (allocated, not freed). Freed
    // (resize-inode) blocks become free space and are valid relocation targets.
    let allocated_set: std::collections::HashSet<u64> = allocated_by_group
        .iter()
        .flatten()
        .copied()
        .filter(|b| !freed_blocks.contains(b))
        .collect();

    // Try to pack into exactly `mg` groups: relocate every out-of-bounds
    // contiguous run into an equal-or-longer contiguous free region below the
    // boundary (start shifts, length preserved, so extents stay valid). Returns the
    // new block count + relocations, or None if a run can't be placed without
    // splitting it (it straddles the boundary, or no region is large enough) — the
    // caller then tries a larger `mg`.
    let try_pack = |mg: u32| -> Option<(u64, HashMap<u64, u64>)> {
        let boundary =
            (first_data_block as u64 + mg as u64 * blocks_per_group as u64).min(total_blocks);

        let mut oob: Vec<u64> = allocated_set
            .iter()
            .copied()
            .filter(|&b| b >= boundary && !metadata_blocks_set.contains(&b))
            .collect();
        oob.sort_unstable();
        if oob.is_empty() {
            return Some((boundary, HashMap::new()));
        }
        let mut runs: Vec<(u64, u64)> = Vec::new(); // (start, len)
        for &b in &oob {
            match runs.last_mut() {
                Some((s, l)) if *s + *l == b => *l += 1,
                _ => runs.push((b, 1)),
            }
        }
        // A run beginning exactly at the boundary whose predecessor is allocated is
        // the tail of an extent crossing the boundary — moving only the tail would
        // split it, so this `mg` doesn't work.
        for &(s, _) in &runs {
            if s == boundary && s > 0 && allocated_set.contains(&(s - 1)) {
                return None;
            }
        }

        // Freed blocks below the boundary are valid targets: the resize inode's
        // blocks, plus a dropped group's block/inode bitmap + inode table that
        // flex_bg clustered into a surviving group.
        let mut freed_set = freed_blocks.clone();
        for g in mg as usize..group_count as usize {
            let (bb, ib, it) = meta_locs[g];
            for blk in [bb, ib] {
                if blk < boundary {
                    freed_set.insert(blk);
                }
            }
            for k in 0..itable_blocks {
                if it + k < boundary {
                    freed_set.insert(it + k);
                }
            }
        }
        // Contiguous free regions below the boundary (iterating ascending keeps them
        // sorted).
        let mut regions: Vec<(u64, u64)> = Vec::new();
        for b in first_data_block as u64..boundary {
            let source_free = !metadata_blocks_set.contains(&b) && !allocated_set.contains(&b);
            if freed_set.contains(&b) || source_free {
                match regions.last_mut() {
                    Some((s, l)) if *s + *l == b => *l += 1,
                    _ => regions.push((b, 1)),
                }
            }
        }

        // Largest runs first so they claim big regions before small runs fragment them.
        runs.sort_by_key(|r| std::cmp::Reverse(r.1));
        let mut relocations = HashMap::new();
        for &(rstart, rlen) in &runs {
            let mut placed = false;
            for reg in &mut regions {
                if reg.1 >= rlen {
                    for k in 0..rlen {
                        relocations.insert(rstart + k, reg.0 + k);
                    }
                    reg.0 += rlen;
                    reg.1 -= rlen;
                    placed = true;
                    break;
                }
            }
            if !placed {
                return None;
            }
        }
        Some((boundary, relocations))
    };

    // Smallest group count (at or above the data/inode lower bound) that packs
    // cleanly wins — that is the most we can shrink without splitting a run.
    let mut packed: Option<(u32, u64, HashMap<u64, u64>)> = None;
    for mg in min_groups..group_count {
        if let Some((boundary, relocations)) = try_pack(mg) {
            packed = Some((mg, boundary, relocations));
            break;
        }
    }

    match packed {
        Some((mg, boundary, relocations)) => Ok(RelocationPlan {
            min_groups: mg,
            new_total_blocks: boundary,
            needs_relocation: !relocations.is_empty(),
            relocations,
            drop_resize_inode,
            freed_blocks,
        }),
        None => Ok(no_shrink(group_count)),
    }
}

// ---- Inode block-pointer patching ----

/// Result of scanning and patching inode tables for a set of block groups.
#[derive(Debug)]
pub struct PatchedInodeTables {
    /// Patched inode table bytes for each group (index = group number).
    pub tables: Vec<Vec<u8>>,
    /// Set of block numbers that are indirect or extent-index blocks and whose
    /// contents also need patching when streamed. Maps block_number → patched bytes.
    pub indirect_block_patches: std::collections::HashMap<u64, Vec<u8>>,
}

/// Scan all inode tables and patch block pointers according to the relocation map.
///
/// Reads inode bitmaps to find allocated inodes, reads the inode tables,
/// and rewrites any block pointers that appear in `relocations`. Also reads
/// and patches indirect blocks and extent index blocks whose contents
/// reference relocated blocks.
#[allow(clippy::needless_range_loop)] // see build_relocation_map for rationale
pub fn scan_and_patch_inodes<R: Read + Seek>(
    reader: &mut R,
    partition_offset: u64,
    plan: &RelocationPlan,
) -> Result<PatchedInodeTables, FilesystemError> {
    use std::collections::HashMap;

    if plan.relocations.is_empty() {
        // Nothing to patch — but we still need to read inode tables for the stream
    }

    // ---- Parse superblock (again, since this is a standalone function) ----
    reader.seek(SeekFrom::Start(partition_offset + SUPERBLOCK_OFFSET))?;
    let mut sb = [0u8; SUPERBLOCK_SIZE];
    reader.read_exact(&mut sb)?;

    let magic = u16::from_le_bytes([sb[0x38], sb[0x39]]);
    if magic != EXT_MAGIC {
        return Err(FilesystemError::Parse(format!(
            "ext patch: invalid magic 0x{magic:04X}"
        )));
    }

    let first_data_block = le32(&sb, 0x14);
    let log_block_size = le32(&sb, 0x18);
    let blocks_per_group = le32(&sb, 0x20);
    let inodes_per_group = le32(&sb, 0x28);
    let inode_size = u16::from_le_bytes([sb[0x58], sb[0x59]]);
    let feature_incompat = le32(&sb, 0x60);
    let feature_ro_compat = le32(&sb, 0x64);

    let block_size = 1024u64 << log_block_size;
    let is_64bit = feature_incompat & INCOMPAT_64BIT != 0;
    let has_extents = feature_incompat & INCOMPAT_EXTENTS != 0;

    // metadata_csum: relocating an inode's block pointers changes its bytes, so
    // its crc32c (and any separate extent-tree block's et_checksum) must be
    // recomputed — otherwise the packed backup is unmountable. Seeded from the
    // volume UUID, as everywhere else in ext_csum.
    let metadata_csum = feature_ro_compat & 0x0400 != 0;
    let csum_seed = crate::ext_csum::volume_seed(&sb);

    let desc_size: u16 = if is_64bit {
        let ds = u16::from_le_bytes([sb[0xFE], sb[0xFF]]);
        if ds >= 64 {
            ds
        } else {
            64
        }
    } else {
        32
    };

    let blocks_count_lo = le32(&sb, 0x04);
    let total_blocks = if is_64bit {
        let hi = le32(&sb, 0x150) as u64;
        (hi << 32) | blocks_count_lo as u64
    } else {
        blocks_count_lo as u64
    };

    let group_count =
        (total_blocks - first_data_block as u64).div_ceil(blocks_per_group as u64) as u32;

    // ---- Read GDT ----
    let sb_block = if block_size == 1024 { 1 } else { 0 };
    let gdt_block = sb_block + 1;
    let gdt_offset = partition_offset + gdt_block * block_size;
    let gdt_bytes_needed = group_count as usize * desc_size as usize;
    let mut gdt_buf = vec![0u8; gdt_bytes_needed];
    reader.seek(SeekFrom::Start(gdt_offset))?;
    reader.read_exact(&mut gdt_buf)?;

    // Parse group descriptors for inode bitmap and inode table locations
    struct GdInfo {
        inode_bitmap: u64,
        inode_table: u64,
    }
    let mut gd_infos: Vec<GdInfo> = Vec::with_capacity(group_count as usize);
    for i in 0..group_count as usize {
        let off = i * desc_size as usize;
        let d = &gdt_buf[off..];
        let ib_lo = le32(d, 0x04) as u64;
        let it_lo = le32(d, 0x08) as u64;
        let (inode_bitmap, inode_table) = if is_64bit && desc_size >= 64 {
            let ib_hi = le32(d, 0x24) as u64;
            let it_hi = le32(d, 0x28) as u64;
            ((ib_hi << 32) | ib_lo, (it_hi << 32) | it_lo)
        } else {
            (ib_lo, it_lo)
        };
        gd_infos.push(GdInfo {
            inode_bitmap,
            inode_table,
        });
    }

    let inode_table_size = inodes_per_group as u64 * inode_size as u64;
    let ptrs_per_block = block_size as usize / 4;

    let mut tables: Vec<Vec<u8>> = Vec::with_capacity(group_count as usize);
    let mut indirect_patches: HashMap<u64, Vec<u8>> = HashMap::new();

    for group in 0..group_count as usize {
        // Read inode bitmap
        reader.seek(SeekFrom::Start(
            partition_offset + gd_infos[group].inode_bitmap * block_size,
        ))?;
        let mut ibm_data = vec![0u8; block_size as usize];
        reader.read_exact(&mut ibm_data)?;
        let ibm = BitmapReader::new(&ibm_data, inodes_per_group as u64);

        // Read inode table
        reader.seek(SeekFrom::Start(
            partition_offset + gd_infos[group].inode_table * block_size,
        ))?;
        let mut table = vec![0u8; inode_table_size as usize];
        reader.read_exact(&mut table)?;

        // Patch each allocated inode
        for local_idx in ibm.iter_set_bits() {
            let ioff = local_idx as usize * inode_size as usize;
            if ioff + inode_size as usize > table.len() {
                break;
            }

            let mode = u16::from_le_bytes([table[ioff], table[ioff + 1]]) as u32;
            let flags = le32(&table, ioff + 0x20);
            let inum = group as u32 * inodes_per_group + local_idx as u32 + 1;

            // Any inode, a device included, may point at a block of extended attributes.
            let xattr_hi = u16::from_le_bytes([table[ioff + 0x76], table[ioff + 0x77]]) as u64;
            let xattr = (xattr_hi << 32) | le32(&table, ioff + 0x68) as u64;
            if let Some(&moved) = plan.relocations.get(&xattr).filter(|_| xattr != 0) {
                table[ioff + 0x68..ioff + 0x6C].copy_from_slice(&(moved as u32).to_le_bytes());
                table[ioff + 0x76..ioff + 0x78]
                    .copy_from_slice(&((moved >> 32) as u16).to_le_bytes());
                if metadata_csum {
                    crate::ext_csum::stamp_inode(
                        csum_seed,
                        &mut table[ioff..ioff + inode_size as usize],
                        inum,
                    );
                    // Its own checksum covers its block number.
                    reader.seek(SeekFrom::Start(partition_offset + xattr * block_size))?;
                    let mut block = vec![0u8; block_size as usize];
                    reader.read_exact(&mut block)?;
                    crate::ext_csum::stamp_xattr_block(csum_seed, &mut block, moved);
                    indirect_patches.insert(moved, block);
                }
            }

            // Skip inodes that don't have block pointers:
            // - Socket/FIFO/char/block devices store dev number in i_block, not block ptrs
            let ft = unix_file_type(mode);
            match ft {
                UnixFileType::Socket
                | UnixFileType::Fifo
                | UnixFileType::CharDevice
                | UnixFileType::BlockDevice => continue,
                _ => {}
            }

            // Fast symlinks store the target in i_block — no block pointers
            if ft == UnixFileType::Symlink {
                let size_lo = le32(&table, ioff + 0x04) as u64;
                if size_lo < 60 && flags & EXT4_EXTENTS_FL == 0 {
                    continue;
                }
            }

            // Inode number is 1-based across the whole volume; generation lives at
            // 0x64. Both feed the crc32c re-stamp after we patch block pointers.
            let generation = le32(&table, ioff + 0x64);

            // Dropping resize_inode: zero inode 7 entirely (its reserved-GDT blocks
            // are freed elsewhere). A zeroed reserved inode is the expected state
            // once a stale resize inode has been cleared.
            if inum == 7 && plan.drop_resize_inode {
                table[ioff..ioff + inode_size as usize].fill(0);
                if metadata_csum {
                    crate::ext_csum::stamp_inode(
                        csum_seed,
                        &mut table[ioff..ioff + inode_size as usize],
                        inum,
                    );
                }
                continue;
            }

            let i_block_off = ioff + 0x28;
            let i_block = &table[i_block_off..i_block_off + 60];

            if flags & EXT4_EXTENTS_FL != 0
                || (has_extents && i_block.len() >= 2 && is_extent_header(i_block))
            {
                // ---- Extent-based inode ----
                let iseed = crate::ext_csum::inode_seed(csum_seed, inum, generation);
                patch_extent_tree_in_inode(
                    reader,
                    partition_offset,
                    block_size,
                    &mut table[i_block_off..i_block_off + 60],
                    &plan.relocations,
                    &mut indirect_patches,
                    metadata_csum.then_some(iseed),
                )?;
            } else {
                // ---- Indirect-block inode ----
                // (ext2/3 indirect blocks carry no checksum under metadata_csum,
                // so only the owning inode below needs re-stamping.)
                patch_indirect_in_inode(
                    reader,
                    partition_offset,
                    block_size,
                    ptrs_per_block,
                    &mut table[i_block_off..i_block_off + 60],
                    &plan.relocations,
                    &mut indirect_patches,
                )?;
            }

            // Re-stamp the inode's own crc32c: its block pointers (inline extent
            // root or direct/indirect pointers) may have just changed.
            if metadata_csum {
                crate::ext_csum::stamp_inode(
                    csum_seed,
                    &mut table[ioff..ioff + inode_size as usize],
                    inum,
                );
            }
        }

        tables.push(table);
    }

    Ok(PatchedInodeTables {
        tables,
        indirect_block_patches: indirect_patches,
    })
}

/// Patch extent tree root stored in i_block (60 bytes inline in the inode).
/// Also recursively patches extent index blocks (which are separate data blocks).
///
/// `iseed` is `Some(inode_seed)` on a metadata_csum volume — separate (child)
/// extent blocks then get their `et_checksum` tail re-stamped after patching.
/// The inline root here needs no tail (it is covered by the inode's own csum).
fn patch_extent_tree_in_inode<R: Read + Seek>(
    reader: &mut R,
    partition_offset: u64,
    block_size: u64,
    i_block: &mut [u8],
    relocations: &std::collections::HashMap<u64, u64>,
    indirect_patches: &mut std::collections::HashMap<u64, Vec<u8>>,
    iseed: Option<u32>,
) -> Result<(), FilesystemError> {
    if i_block.len() < 12 {
        return Ok(());
    }
    let header = match parse_extent_header(i_block) {
        Ok(h) => h,
        Err(_) => return Ok(()),
    };

    if header.depth == 0 {
        // Leaf extents — patch ee_start_lo/hi
        for i in 0..header.entries as usize {
            let off = 12 + i * 12;
            if off + 12 > i_block.len() {
                break;
            }
            patch_extent_leaf(i_block, off, relocations);
        }
    } else {
        // Index nodes — patch ei_leaf_lo/hi and recurse into child blocks
        for i in 0..header.entries as usize {
            let off = 12 + i * 12;
            if off + 12 > i_block.len() {
                break;
            }
            let child_lo = le32(i_block, off + 4) as u64;
            let child_hi = u16::from_le_bytes([i_block[off + 8], i_block[off + 9]]) as u64;
            let child_block = (child_hi << 32) | child_lo;

            // Patch the index pointer if the child block itself was relocated
            if let Some(&new_block) = relocations.get(&child_block) {
                i_block[off + 4..off + 8].copy_from_slice(&(new_block as u32).to_le_bytes());
                i_block[off + 8..off + 10]
                    .copy_from_slice(&((new_block >> 32) as u16).to_le_bytes());
            }

            // Read the child block from its ORIGINAL location — the source disk
            // hasn't moved data; relocations only affect the emitted stream.
            reader.seek(SeekFrom::Start(partition_offset + child_block * block_size))?;
            let mut child_data = vec![0u8; block_size as usize];
            reader.read_exact(&mut child_data)?;
            check_child_depth(&header, &child_data)?;

            patch_extent_block(
                reader,
                partition_offset,
                block_size,
                &mut child_data,
                relocations,
                indirect_patches,
                iseed,
            )?;

            // This is a separate on-disk extent block — re-stamp its tail csum.
            if let Some(s) = iseed {
                crate::ext_csum::stamp_extent_block_csum(s, &mut child_data);
            }

            // Store patched child block for later streaming
            let store_at = relocations
                .get(&child_block)
                .copied()
                .unwrap_or(child_block);
            indirect_patches.insert(store_at, child_data);
        }
    }
    Ok(())
}

/// Recursively patch an extent tree block (non-inline, separate data block).
/// `iseed` carries the owning inode's seed so recursively-read child blocks get
/// their `et_checksum` tail re-stamped on a metadata_csum volume.
fn patch_extent_block<R: Read + Seek>(
    reader: &mut R,
    partition_offset: u64,
    block_size: u64,
    block_data: &mut [u8],
    relocations: &std::collections::HashMap<u64, u64>,
    indirect_patches: &mut std::collections::HashMap<u64, Vec<u8>>,
    iseed: Option<u32>,
) -> Result<(), FilesystemError> {
    let header = match parse_extent_header(block_data) {
        Ok(h) => h,
        Err(_) => return Ok(()),
    };

    if header.depth == 0 {
        for i in 0..header.entries as usize {
            let off = 12 + i * 12;
            if off + 12 > block_data.len() {
                break;
            }
            patch_extent_leaf(block_data, off, relocations);
        }
    } else {
        for i in 0..header.entries as usize {
            let off = 12 + i * 12;
            if off + 12 > block_data.len() {
                break;
            }
            let child_lo = le32(block_data, off + 4) as u64;
            let child_hi = u16::from_le_bytes([block_data[off + 8], block_data[off + 9]]) as u64;
            let child_block = (child_hi << 32) | child_lo;

            if let Some(&new_block) = relocations.get(&child_block) {
                block_data[off + 4..off + 8].copy_from_slice(&(new_block as u32).to_le_bytes());
                block_data[off + 8..off + 10]
                    .copy_from_slice(&((new_block >> 32) as u16).to_le_bytes());
            }

            reader.seek(SeekFrom::Start(partition_offset + child_block * block_size))?;
            let mut child_data = vec![0u8; block_size as usize];
            reader.read_exact(&mut child_data)?;
            check_child_depth(&header, &child_data)?;

            patch_extent_block(
                reader,
                partition_offset,
                block_size,
                &mut child_data,
                relocations,
                indirect_patches,
                iseed,
            )?;

            if let Some(s) = iseed {
                crate::ext_csum::stamp_extent_block_csum(s, &mut child_data);
            }

            let store_at = relocations
                .get(&child_block)
                .copied()
                .unwrap_or(child_block);
            indirect_patches.insert(store_at, child_data);
        }
    }
    Ok(())
}

/// Patch a single extent leaf entry's physical block start.
/// An extent may span multiple blocks. If ANY block in the extent's range was
/// relocated, we need to split/handle it. For simplicity, we patch the start
/// block only if it appears in the relocation map — this works when the
/// relocation map relocates contiguous runs together.
fn patch_extent_leaf(
    data: &mut [u8],
    off: usize,
    relocations: &std::collections::HashMap<u64, u64>,
) {
    let start_lo = le32(data, off + 8) as u64;
    let start_hi = u16::from_le_bytes([data[off + 6], data[off + 7]]) as u64;
    let phys_block = (start_hi << 32) | start_lo;

    if let Some(&new_block) = relocations.get(&phys_block) {
        data[off + 8..off + 12].copy_from_slice(&(new_block as u32).to_le_bytes());
        data[off + 6..off + 8].copy_from_slice(&((new_block >> 32) as u16).to_le_bytes());
    }
}

/// Patch indirect block pointers in an ext2/ext3-style inode's i_block area.
fn patch_indirect_in_inode<R: Read + Seek>(
    reader: &mut R,
    partition_offset: u64,
    block_size: u64,
    ptrs_per_block: usize,
    i_block: &mut [u8],
    relocations: &std::collections::HashMap<u64, u64>,
    indirect_patches: &mut std::collections::HashMap<u64, Vec<u8>>,
) -> Result<(), FilesystemError> {
    // Patch 12 direct block pointers
    for i in 0..12 {
        let off = i * 4;
        let blk = le32(i_block, off) as u64;
        if blk != 0 {
            if let Some(&new_blk) = relocations.get(&blk) {
                i_block[off..off + 4].copy_from_slice(&(new_blk as u32).to_le_bytes());
            }
        }
    }

    // Patch single indirect pointer (i_block[12])
    patch_indirect_pointer(
        reader,
        partition_offset,
        block_size,
        ptrs_per_block,
        i_block,
        48,
        1,
        relocations,
        indirect_patches,
    )?;

    // Patch double indirect pointer (i_block[13])
    patch_indirect_pointer(
        reader,
        partition_offset,
        block_size,
        ptrs_per_block,
        i_block,
        52,
        2,
        relocations,
        indirect_patches,
    )?;

    // Patch triple indirect pointer (i_block[14])
    patch_indirect_pointer(
        reader,
        partition_offset,
        block_size,
        ptrs_per_block,
        i_block,
        56,
        3,
        relocations,
        indirect_patches,
    )?;

    Ok(())
}

/// Patch an indirect block pointer at `ptr_offset` within `i_block`, and
/// recursively patch the indirect block's contents.
fn patch_indirect_pointer<R: Read + Seek>(
    reader: &mut R,
    partition_offset: u64,
    block_size: u64,
    ptrs_per_block: usize,
    i_block: &mut [u8],
    ptr_offset: usize,
    depth: u32,
    relocations: &std::collections::HashMap<u64, u64>,
    indirect_patches: &mut std::collections::HashMap<u64, Vec<u8>>,
) -> Result<(), FilesystemError> {
    let blk = le32(i_block, ptr_offset) as u64;
    if blk == 0 {
        return Ok(());
    }

    // Patch the pointer itself if the indirect block was relocated
    if let Some(&new_blk) = relocations.get(&blk) {
        i_block[ptr_offset..ptr_offset + 4].copy_from_slice(&(new_blk as u32).to_le_bytes());
    }

    // Read the indirect block from its ORIGINAL location
    reader.seek(SeekFrom::Start(partition_offset + blk * block_size))?;
    let mut ind_data = vec![0u8; block_size as usize];
    reader.read_exact(&mut ind_data)?;

    if depth == 1 {
        // Leaf indirect block: entries are data block pointers
        for i in 0..ptrs_per_block {
            let off = i * 4;
            let data_blk = le32(&ind_data, off) as u64;
            if data_blk != 0 {
                if let Some(&new_blk) = relocations.get(&data_blk) {
                    ind_data[off..off + 4].copy_from_slice(&(new_blk as u32).to_le_bytes());
                }
            }
        }
    } else {
        // Non-leaf: entries are pointers to deeper indirect blocks
        for i in 0..ptrs_per_block {
            let off = i * 4;
            let child_blk = le32(&ind_data, off) as u64;
            if child_blk != 0 {
                // Patch pointer to child if child was relocated
                if let Some(&new_blk) = relocations.get(&child_blk) {
                    ind_data[off..off + 4].copy_from_slice(&(new_blk as u32).to_le_bytes());
                }

                // Read and recursively patch child
                reader.seek(SeekFrom::Start(partition_offset + child_blk * block_size))?;
                let mut child_data = vec![0u8; block_size as usize];
                reader.read_exact(&mut child_data)?;

                patch_indirect_block_recursive(
                    reader,
                    partition_offset,
                    block_size,
                    ptrs_per_block,
                    &mut child_data,
                    depth - 1,
                    relocations,
                    indirect_patches,
                )?;

                let store_at = relocations.get(&child_blk).copied().unwrap_or(child_blk);
                indirect_patches.insert(store_at, child_data);
            }
        }
    }

    let store_at = relocations.get(&blk).copied().unwrap_or(blk);
    indirect_patches.insert(store_at, ind_data);
    Ok(())
}

/// Recursively patch an indirect block's contents.
fn patch_indirect_block_recursive<R: Read + Seek>(
    reader: &mut R,
    partition_offset: u64,
    block_size: u64,
    ptrs_per_block: usize,
    block_data: &mut [u8],
    depth: u32,
    relocations: &std::collections::HashMap<u64, u64>,
    indirect_patches: &mut std::collections::HashMap<u64, Vec<u8>>,
) -> Result<(), FilesystemError> {
    if depth == 1 {
        for i in 0..ptrs_per_block {
            let off = i * 4;
            let blk = le32(block_data, off) as u64;
            if blk != 0 {
                if let Some(&new_blk) = relocations.get(&blk) {
                    block_data[off..off + 4].copy_from_slice(&(new_blk as u32).to_le_bytes());
                }
            }
        }
    } else {
        for i in 0..ptrs_per_block {
            let off = i * 4;
            let child_blk = le32(block_data, off) as u64;
            if child_blk != 0 {
                if let Some(&new_blk) = relocations.get(&child_blk) {
                    block_data[off..off + 4].copy_from_slice(&(new_blk as u32).to_le_bytes());
                }

                reader.seek(SeekFrom::Start(partition_offset + child_blk * block_size))?;
                let mut child_data = vec![0u8; block_size as usize];
                reader.read_exact(&mut child_data)?;

                patch_indirect_block_recursive(
                    reader,
                    partition_offset,
                    block_size,
                    ptrs_per_block,
                    &mut child_data,
                    depth - 1,
                    relocations,
                    indirect_patches,
                )?;

                let store_at = relocations.get(&child_blk).copied().unwrap_or(child_blk);
                indirect_patches.insert(store_at, child_data);
            }
        }
    }
    Ok(())
}

// ---- Metadata rebuild for shrink ----

/// Rebuilt metadata ready to be assembled into the packed stream.
#[derive(Debug)]
pub struct ShrinkMetadata {
    /// Patched superblock (1024 bytes), with updated block/free counts.
    pub superblock: Vec<u8>,
    /// Patched GDT bytes for the new (smaller) number of groups.
    pub gdt: Vec<u8>,
    /// Rebuilt block bitmaps, one per group in the new layout.
    pub block_bitmaps: Vec<Vec<u8>>,
}

/// Rebuild superblock, GDT, and block bitmaps for a shrunken filesystem.
///
/// Reads the original metadata, applies the relocation plan (clearing bits for
/// blocks moved out, setting bits for blocks moved in), truncates the GDT to
/// `min_groups`, and updates the superblock totals.
// Block-group rebuild loops use `group` as both an index and a numeric
// block-group number; see `build_relocation_map` for the same rationale.
#[allow(clippy::needless_range_loop)]
pub fn rebuild_metadata_for_shrink<R: Read + Seek + Send>(
    reader: &mut R,
    partition_offset: u64,
    plan: &RelocationPlan,
) -> Result<ShrinkMetadata, FilesystemError> {
    // ---- Read superblock ----
    reader.seek(SeekFrom::Start(partition_offset + SUPERBLOCK_OFFSET))?;
    let mut sb = [0u8; SUPERBLOCK_SIZE];
    reader.read_exact(&mut sb)?;

    let magic = u16::from_le_bytes([sb[0x38], sb[0x39]]);
    if magic != EXT_MAGIC {
        return Err(FilesystemError::Parse(format!(
            "ext rebuild: invalid magic 0x{magic:04X}"
        )));
    }

    let first_data_block = le32(&sb, 0x14);
    let log_block_size = le32(&sb, 0x18);
    let blocks_per_group = le32(&sb, 0x20);
    let inodes_per_group = le32(&sb, 0x28);
    let feature_incompat = le32(&sb, 0x60);

    let block_size = 1024u64 << log_block_size;
    let is_64bit = feature_incompat & INCOMPAT_64BIT != 0;

    let desc_size: u16 = if is_64bit {
        let ds = u16::from_le_bytes([sb[0xFE], sb[0xFF]]);
        if ds >= 64 {
            ds
        } else {
            64
        }
    } else {
        32
    };

    let blocks_count_lo = le32(&sb, 0x04);
    let total_blocks = if is_64bit {
        let hi = le32(&sb, 0x150) as u64;
        (hi << 32) | blocks_count_lo as u64
    } else {
        blocks_count_lo as u64
    };

    let group_count =
        (total_blocks - first_data_block as u64).div_ceil(blocks_per_group as u64) as u32;

    let min_groups = plan.min_groups;

    // ---- Read original GDT ----
    let sb_block = if block_size == 1024 { 1 } else { 0 };
    let gdt_block = sb_block + 1;
    let gdt_offset = partition_offset + gdt_block * block_size;
    let gdt_bytes_needed = group_count as usize * desc_size as usize;
    let mut gdt_buf = vec![0u8; gdt_bytes_needed];
    reader.seek(SeekFrom::Start(gdt_offset))?;
    reader.read_exact(&mut gdt_buf)?;

    // Parse per-group metadata locations (block bitmap, inode bitmap, inode
    // table). With flex_bg these cluster into the flex-group leader rather than
    // sitting at each group's own start.
    let inode_size = u16::from_le_bytes([sb[0x58], sb[0x59]]);
    let inode_table_blocks = (inodes_per_group as u64 * inode_size as u64).div_ceil(block_size);
    let gd_u64 = |d: &[u8], lo_off: usize, hi_off: usize| -> u64 {
        let lo = le32(d, lo_off) as u64;
        if is_64bit && desc_size >= 64 {
            (le32(d, hi_off) as u64) << 32 | lo
        } else {
            lo
        }
    };
    let mut bitmap_blocks: Vec<u64> = Vec::with_capacity(group_count as usize);
    let mut meta_locs: Vec<(u64, u64, u64)> = Vec::with_capacity(group_count as usize);
    for i in 0..group_count as usize {
        let d = &gdt_buf[i * desc_size as usize..];
        let bb = gd_u64(d, 0x00, 0x20);
        let ib = gd_u64(d, 0x04, 0x24);
        let it = gd_u64(d, 0x08, 0x28);
        bitmap_blocks.push(bb);
        meta_locs.push((bb, ib, it));
    }

    // Blocks belonging to DROPPED groups that physically live inside a surviving
    // group (flex_bg clusters bitmaps + inode tables into the flex leader). These
    // must be freed in the rebuilt bitmap, else they would be wrongly marked in use.
    let mut dropped_meta: std::collections::HashSet<u64> = std::collections::HashSet::new();
    for d in min_groups as usize..group_count as usize {
        let (bb, ib, it) = meta_locs[d];
        for blk in [bb, ib] {
            if blk < plan.new_total_blocks {
                dropped_meta.insert(blk);
            }
        }
        for k in 0..inode_table_blocks {
            if it + k < plan.new_total_blocks {
                dropped_meta.insert(it + k);
            }
        }
    }

    // The GDT itself shrinks with the group count, so the now-excess GDT blocks
    // after the primary superblock and each surviving backup superblock are freed.
    let sparse_super = le32(&sb, 0x64) & 0x0001 != 0;
    let old_gdt = (group_count as u64 * desc_size as u64).div_ceil(block_size);
    let new_gdt = (min_groups as u64 * desc_size as u64).div_ceil(block_size);
    for g in 0..min_groups as u64 {
        let base = if g == 0 {
            sb_block + 1
        } else if has_superblock_backup(g as u32, sparse_super) {
            first_data_block as u64 + g * blocks_per_group as u64 + 1
        } else {
            continue;
        };
        for blk in base + new_gdt..base + old_gdt {
            if blk < plan.new_total_blocks {
                dropped_meta.insert(blk);
            }
        }
    }

    // ---- Rebuild block bitmaps for groups 0..min_groups ----
    // Build a reverse map: new_block → old_block (to know what was moved IN)
    let reverse: std::collections::HashMap<u64, u64> = plan
        .relocations
        .iter()
        .map(|(&old, &new)| (new, old))
        .collect();

    let mut source = ExtFilesystem::open(&mut *reader, partition_offset)?;
    let mut block_bitmaps: Vec<Vec<u8>> = Vec::with_capacity(min_groups as usize);
    let mut total_free: u64 = 0;
    let mut total_free_inodes: u64 = 0;

    for group in 0..min_groups as usize {
        let group_start = first_data_block as u64 + group as u64 * blocks_per_group as u64;
        let group_block_count = if group as u32 == min_groups - 1 {
            plan.new_total_blocks - group_start
        } else {
            blocks_per_group as u64
        };

        // Read original bitmap (if group existed)
        let mut bitmap = if (group as u32) < group_count {
            // Read through the filesystem, which builds the bitmap of a group that never had one.
            source.read_block_bitmap(group)?
        } else {
            vec![0u8; block_size as usize]
        };

        // Apply relocations: clear bits for blocks moved OUT, set bits for blocks moved IN
        for bit in 0..group_block_count {
            let abs_block = group_start + bit;
            let byte_idx = (bit / 8) as usize;
            let bit_idx = (bit % 8) as u32;

            // Free: metadata blocks of now-dropped groups (flex_bg), the dropped
            // resize inode's reserved-GDT blocks, and blocks moved OUT by relocation.
            if dropped_meta.contains(&abs_block)
                || plan.freed_blocks.contains(&abs_block)
                || plan.relocations.contains_key(&abs_block)
            {
                bitmap[byte_idx] &= !(1u8 << bit_idx);
            }

            // If this block is a relocation TARGET (something was moved here), set it
            if reverse.contains_key(&abs_block) {
                bitmap[byte_idx] |= 1u8 << bit_idx;
            }
        }

        // Every bit past this group's last real block — the runt-group tail and the
        // whole-block padding beyond blocks_per_group — must read as used, per the
        // padding-at-end-of-block-bitmap convention (formerly-uninit groups that just
        // received relocations have an all-zero bitmap block). Set the partial byte
        // bit-wise, then fill the rest of the block with 0xFF.
        let first_pad = group_block_count as usize;
        let byte_boundary = ((first_pad + 7) & !7).min(block_size as usize * 8);
        for bit in first_pad..byte_boundary {
            bitmap[bit / 8] |= 1u8 << (bit % 8);
        }
        for byte in bitmap
            .iter_mut()
            .take(block_size as usize)
            .skip(first_pad.div_ceil(8))
        {
            *byte = 0xFF;
        }
        // Clear BG_BLOCK_UNINIT — every surviving group now ships an explicit bitmap.
        let gdt_off = group * desc_size as usize;
        if gdt_off + 0x14 <= gdt_buf.len() {
            let flags =
                u16::from_le_bytes([gdt_buf[gdt_off + 0x12], gdt_buf[gdt_off + 0x13]]) & !0x0002;
            gdt_buf[gdt_off + 0x12..gdt_off + 0x14].copy_from_slice(&flags.to_le_bytes());
        }

        // Count free blocks in this group
        let bm_reader = BitmapReader::new(&bitmap, group_block_count);
        let used = bm_reader.count_set_bits();
        let free = group_block_count - used;
        total_free += free;

        // Update bg_free_blocks_count in GDT for this group
        if gdt_off + desc_size as usize <= gdt_buf.len() {
            gdt_buf[gdt_off + 0x0C..gdt_off + 0x0E].copy_from_slice(&(free as u16).to_le_bytes());
            if is_64bit && desc_size >= 64 {
                gdt_buf[gdt_off + 0x2C..gdt_off + 0x2E]
                    .copy_from_slice(&((free >> 16) as u16).to_le_bytes());
            }

            // Inodes are untouched by shrink, so this group keeps its original
            // free-inode count — accumulate it for the new s_free_inodes_count.
            let fi_lo =
                u16::from_le_bytes([gdt_buf[gdt_off + 0x0E], gdt_buf[gdt_off + 0x0F]]) as u64;
            let fi_hi = if is_64bit && desc_size >= 64 {
                u16::from_le_bytes([gdt_buf[gdt_off + 0x2E], gdt_buf[gdt_off + 0x2F]]) as u64
            } else {
                0
            };
            total_free_inodes += (fi_hi << 16) | fi_lo;
        }

        block_bitmaps.push(bitmap);
    }

    // Truncate GDT to min_groups
    let new_gdt_len = min_groups as usize * desc_size as usize;
    gdt_buf.truncate(new_gdt_len);

    // ---- Patch superblock ----
    let new_total = plan.new_total_blocks;

    // s_blocks_count
    sb[0x04..0x08].copy_from_slice(&(new_total as u32).to_le_bytes());
    if is_64bit {
        sb[0x150..0x154].copy_from_slice(&((new_total >> 32) as u32).to_le_bytes());
    }

    // s_inodes_count / s_free_inodes_count — the inode tables live at fixed
    // per-group positions, so dropping trailing groups drops their inodes too.
    // a stale s_inodes_count (still counting the removed groups) is fatal superblock
    // corruption, so both must track the new group count.
    let new_inodes_count = min_groups as u64 * inodes_per_group as u64;
    sb[0x00..0x04].copy_from_slice(&(new_inodes_count as u32).to_le_bytes());
    sb[0x10..0x14].copy_from_slice(&(total_free_inodes as u32).to_le_bytes());

    // s_free_blocks_count
    sb[0x0C..0x10].copy_from_slice(&(total_free as u32).to_le_bytes());
    if is_64bit {
        sb[0x158..0x15C].copy_from_slice(&((total_free >> 32) as u32).to_le_bytes());
    }

    // s_r_blocks_count (reserved) — scale proportionally
    let old_reserved_lo = le32(&sb, 0x08) as u64;
    let old_reserved = if is_64bit {
        let hi = le32(&sb, 0x154) as u64;
        (hi << 32) | old_reserved_lo
    } else {
        old_reserved_lo
    };
    let old_total = total_blocks;
    let new_reserved = (old_reserved * new_total)
        .checked_div(old_total)
        .unwrap_or(0);
    sb[0x08..0x0C].copy_from_slice(&(new_reserved as u32).to_le_bytes());
    if is_64bit {
        sb[0x154..0x158].copy_from_slice(&((new_reserved >> 32) as u32).to_le_bytes());
    }

    // ---- Drop the resize inode feature (see build_relocation_map) ----
    if plan.drop_resize_inode {
        let compat = le32(&sb, 0x5C) & !0x0010; // clear COMPAT_RESIZE_INODE
        sb[0x5C..0x60].copy_from_slice(&compat.to_le_bytes());
        sb[0xCE..0xD0].copy_from_slice(&0u16.to_le_bytes()); // s_reserved_gdt_blocks
    }

    // ---- metadata_csum: re-stamp crc32c on everything we rewrote ----
    // The packed image becomes the stored backup, so it must be self-consistently
    // checksummed — rusty-backup never shells out to an external tool to fix it up
    // afterwards. We rewrote each surviving group's block bitmap + GDT free count
    // and the superblock counts, so re-stamp the block-bitmap checksum and
    // bg_checksum on every surviving descriptor (bitmap csum first — it lives
    // inside bg_checksum's coverage), then the superblock last. Inode-bitmap
    // checksums are untouched by shrink, so the source values carried in gdt_buf
    // stay valid.
    let metadata_csum = le32(&sb, 0x64) & 0x0400 != 0;
    if metadata_csum {
        let seed = crate::ext_csum::volume_seed(&sb);
        // The block-bitmap checksum covers exactly blocks_per_group/8 bytes (one
        // bit per block in the group), NOT the whole bitmap block — they only
        // coincide when blocks_per_group == block_size*8 (the default geometry).
        let bbm_len = (blocks_per_group as usize).div_ceil(8);
        for group in 0..min_groups as usize {
            let gdt_off = group * desc_size as usize;
            let bm = &block_bitmaps[group][..bbm_len.min(block_bitmaps[group].len())];
            let bm = bm.to_vec();
            let desc = &mut gdt_buf[gdt_off..gdt_off + desc_size as usize];
            crate::ext_csum::stamp_block_bitmap_csum(seed, desc, &bm);
            crate::ext_csum::stamp_group_desc(seed, group as u32, desc);
        }
        crate::ext_csum::stamp_superblock(&mut sb);
    } else if let Some(uuid) = crate::ext_csum::gdt_csum_uuid(&sb) {
        let descs = gdt_buf.chunks_exact_mut(desc_size as usize);
        for (group, desc) in descs.take(min_groups as usize).enumerate() {
            crate::ext_csum::stamp_group_desc_crc16(&uuid, group as u32, desc);
        }
    }

    Ok(ShrinkMetadata {
        superblock: sb.to_vec(),
        gdt: gdt_buf,
        block_bitmaps,
    })
}

// ---- Byte reading helpers ----

fn le32(data: &[u8], offset: usize) -> u32 {
    u32::from_le_bytes([
        data[offset],
        data[offset + 1],
        data[offset + 2],
        data[offset + 3],
    ])
}

// ---------------------------------------------------------------------------
// Resize
// ---------------------------------------------------------------------------

/// Why the ext volume at `partition_offset` can't be resized, if it can't.
pub fn resize_blocker<R: Read + Seek>(
    reader: &mut R,
    partition_offset: u64,
) -> Option<&'static str> {
    let mut sb = [0u8; SUPERBLOCK_SIZE];
    reader
        .seek(SeekFrom::Start(partition_offset + SUPERBLOCK_OFFSET))
        .ok()?;
    reader.read_exact(&mut sb).ok()?;
    if ext_edit_blocker(le32(&sb, 0x5C), le32(&sb, 0x60), le32(&sb, 0x64)).is_some() {
        Some("ext with a feature this can't resize")
    } else if crate::ext_journal::recovery_pending(&sb) {
        Some("ext that was not unmounted cleanly (run Repair first)")
    } else {
        None
    }
}

/// Resize an ext2/3/4 filesystem in place (grow or shrink).
///
/// Updates the superblock to reflect the new partition size. For growing,
/// newly available blocks are added to the free count. For shrinking (after
/// a packed backup with block relocation), the block count and free count
/// are adjusted downward.
///
/// This performs a minimal metadata-only resize. A full filesystem check/resize
/// is still recommended after restore for production use.
pub fn resize_ext_in_place(
    file: &mut (impl Read + std::io::Write + Seek),
    partition_offset: u64,
    new_total_bytes: u64,
    log_cb: &mut impl FnMut(&str),
) -> anyhow::Result<()> {
    // Read superblock
    file.seek(SeekFrom::Start(partition_offset + SUPERBLOCK_OFFSET))?;
    let mut sb = [0u8; SUPERBLOCK_SIZE];
    file.read_exact(&mut sb)?;

    let magic = u16::from_le_bytes([sb[0x38], sb[0x39]]);
    if magic != EXT_MAGIC {
        log_cb("ext resize: not an ext filesystem, skipping");
        return Ok(());
    }

    let log_block_size = le32(&sb, 0x18);
    let block_size = 1024u64 << log_block_size;
    let feature_incompat = le32(&sb, 0x60);
    let is_64bit = feature_incompat & INCOMPAT_64BIT != 0;

    let old_blocks = if is_64bit {
        let hi = le32(&sb, 0x150) as u64;
        (hi << 32) | le32(&sb, 0x04) as u64
    } else {
        le32(&sb, 0x04) as u64
    };

    let new_blocks = new_total_bytes / block_size;
    if new_blocks == old_blocks {
        log_cb("ext resize: size unchanged, skipping");
        return Ok(());
    }

    let blocker = ext_edit_blocker(le32(&sb, 0x5C), feature_incompat, le32(&sb, 0x64));
    let pending = crate::ext_journal::recovery_pending(&sb);
    if let Some(why) = blocker.or_else(|| pending.then(|| NEEDS_RECOVERY.to_string())) {
        if new_blocks < old_blocks {
            anyhow::bail!("ext resize: {why}");
        }
        log_cb(&format!(
            "ext resize: {why}; leaving the filesystem at {old_blocks} blocks"
        ));
        return Ok(());
    }

    // Growing a packed backup back to a larger partition means adding block groups
    // (new GDT descriptors, bitmaps, inode tables) — a bare count bump would leave a
    // fs whose superblock claims more blocks than its group structure describes.
    // Delegate to the group-adding grow.
    if new_blocks > old_blocks {
        return grow_ext_add_groups(file, partition_offset, new_total_bytes, log_cb);
    }

    let old_free_lo = le32(&sb, 0x0C) as u64;
    let old_free = if is_64bit {
        let hi = le32(&sb, 0x158) as u64;
        (hi << 32) | old_free_lo
    } else {
        old_free_lo
    };

    let old_reserved_lo = le32(&sb, 0x08) as u64;
    let old_reserved = if is_64bit {
        let hi = le32(&sb, 0x154) as u64;
        (hi << 32) | old_reserved_lo
    } else {
        old_reserved_lo
    };

    let (new_free, new_reserved);

    if new_blocks > old_blocks {
        // Growing: add new blocks as free
        let added = new_blocks - old_blocks;
        new_free = old_free + added;
        new_reserved = old_reserved; // keep reserved count unchanged
        log_cb(&format!(
            "ext resize: growing from {old_blocks} to {new_blocks} blocks (+{added})"
        ));
    } else {
        // Shrinking inside the last group: mark the cut tail as padding in its bitmap and take
        // only the free blocks it held off the counts (UNX-031).
        let removed = old_blocks - new_blocks;
        let freed = shrink_last_group(file, partition_offset, &sb, old_blocks, new_blocks)?;
        new_free = old_free.saturating_sub(freed);
        new_reserved = (old_reserved * new_blocks)
            .checked_div(old_blocks)
            .unwrap_or(0);
        log_cb(&format!(
            "ext resize: shrinking from {old_blocks} to {new_blocks} blocks (-{removed})"
        ));
    }

    // Update s_blocks_count
    sb[0x04..0x08].copy_from_slice(&(new_blocks as u32).to_le_bytes());
    if is_64bit {
        sb[0x150..0x154].copy_from_slice(&((new_blocks >> 32) as u32).to_le_bytes());
    }

    // Update s_free_blocks_count
    sb[0x0C..0x10].copy_from_slice(&(new_free as u32).to_le_bytes());
    if is_64bit {
        sb[0x158..0x15C].copy_from_slice(&((new_free >> 32) as u32).to_le_bytes());
    }

    // Update s_r_blocks_count (reserved)
    sb[0x08..0x0C].copy_from_slice(&(new_reserved as u32).to_le_bytes());
    if is_64bit {
        sb[0x154..0x158].copy_from_slice(&((new_reserved >> 32) as u32).to_le_bytes());
    }

    // metadata_csum: recompute the superblock crc32c after patching the counts,
    // or the checksum goes stale.
    if le32(&sb, 0x64) & 0x0400 != 0 {
        crate::ext_csum::stamp_superblock(&mut sb);
    }

    // Write updated superblock
    file.seek(SeekFrom::Start(partition_offset + SUPERBLOCK_OFFSET))?;
    file.write_all(&sb)?;

    log_cb(&format!(
        "ext resize: updated superblock — {new_blocks} total blocks, {new_free} free blocks"
    ));

    Ok(())
}

/// Cut the last block group from `old_blocks` to `new_blocks`: the removed tail becomes bitmap
/// padding (set bits), the group's free count drops by the free blocks it held, and the bitmap
/// and descriptor checksums are restamped, in the primary GDT and every backup copy. Returns the
/// free blocks removed. Dropping whole groups is refused: that needs the descriptor table,
/// inode count and backups rebuilt.
fn shrink_last_group(
    file: &mut (impl Read + std::io::Write + Seek),
    partition_offset: u64,
    sb: &[u8; SUPERBLOCK_SIZE],
    old_blocks: u64,
    new_blocks: u64,
) -> anyhow::Result<u64> {
    let fdb = le32(sb, 0x14) as u64;
    let block_size = 1024u64 << le32(sb, 0x18);
    let bpg = le32(sb, 0x20) as u64;
    let feat_ro = le32(sb, 0x64);
    let is_64bit = le32(sb, 0x60) & INCOMPAT_64BIT != 0;
    let metadata_csum = feat_ro & 0x0400 != 0;
    let sparse = feat_ro & 0x0001 != 0;
    let desc_size: u64 = if is_64bit {
        (u16::from_le_bytes([sb[0xFE], sb[0xFF]]) as u64).max(64)
    } else {
        32
    };
    let old_gc = (old_blocks - fdb).div_ceil(bpg);
    let new_gc = (new_blocks - fdb).div_ceil(bpg);
    if new_gc != old_gc {
        anyhow::bail!(
            "ext resize: shrinking from {old_gc} to {new_gc} block groups in place is not \
             supported; only the last group can be cut"
        );
    }
    let g = old_gc - 1;
    let gs = fdb + g * bpg;
    let sb_blk = if block_size == 1024 { 1u64 } else { 0 };
    let desc_at = partition_offset + (sb_blk + 1) * block_size + g * desc_size;
    let mut desc = vec![0u8; desc_size as usize];
    file.seek(SeekFrom::Start(desc_at))?;
    file.read_exact(&mut desc)?;
    let gd_hi = is_64bit && desc_size >= 64;
    let bbm = le32(&desc, 0) as u64
        | if gd_hi {
            (le32(&desc, 0x20) as u64) << 32
        } else {
            0
        };
    let mut bm = vec![0u8; block_size as usize];
    file.seek(SeekFrom::Start(partition_offset + bbm * block_size))?;
    file.read_exact(&mut bm)?;
    let mut freed = 0u64;
    for bit in (new_blocks - gs)..(old_blocks - gs) {
        let (byte, mask) = ((bit / 8) as usize, 1u8 << (bit % 8));
        if bm[byte] & mask != 0 {
            anyhow::bail!("ext resize: block {} past the new end is in use", gs + bit);
        }
        bm[byte] |= mask;
        freed += 1;
    }
    let free = u16::from_le_bytes([desc[0x0C], desc[0x0D]]) as u64
        | if gd_hi {
            (u16::from_le_bytes([desc[0x2C], desc[0x2D]]) as u64) << 16
        } else {
            0
        };
    let free = free.saturating_sub(freed);
    desc[0x0C..0x0E].copy_from_slice(&(free as u16).to_le_bytes());
    if gd_hi {
        desc[0x2C..0x2E].copy_from_slice(&((free >> 16) as u16).to_le_bytes());
    }
    if metadata_csum {
        let seed = crate::ext_csum::volume_seed(sb);
        let bbm_len = (bpg as usize).div_ceil(8).min(bm.len());
        crate::ext_csum::stamp_block_bitmap_csum(seed, &mut desc, &bm[..bbm_len]);
        crate::ext_csum::stamp_group_desc(seed, g as u32, &mut desc);
    } else if let Some(uuid) = crate::ext_csum::gdt_csum_uuid(sb) {
        crate::ext_csum::stamp_group_desc_crc16(&uuid, g as u32, &mut desc);
    }
    file.seek(SeekFrom::Start(partition_offset + bbm * block_size))?;
    file.write_all(&bm)?;
    // The descriptor in the primary table and in every backup copy.
    for bg in 0..old_gc {
        if bg != 0 && !has_superblock_backup(bg as u32, sparse) {
            continue;
        }
        let table = if bg == 0 {
            (sb_blk + 1) * block_size
        } else {
            (fdb + bg * bpg + 1) * block_size
        };
        file.seek(SeekFrom::Start(partition_offset + table + g * desc_size))?;
        file.write_all(&desc)?;
    }
    Ok(freed)
}

/// Grow an ext2/3/4 filesystem by **adding block groups** — the offline
/// grow, the mirror of the backup compactor's shrink. Lays down each
/// new group's block/inode bitmap + (fresh, already-zero) inode table + group
/// descriptor in the newly-available space, extends the old last group if it was
/// a runt, rewrites the GDT + superblock (primary and every backup), and stamps
/// every touched checksum. Restricted to grows where the GDT block count is
/// unchanged (true for 4 KiB-block ext up to 8 TB); a grow that would enlarge the
/// GDT into occupied space is skipped, leaving the smaller — still valid — fs.
#[allow(clippy::needless_range_loop)] // g is also the block-group number
fn grow_ext_add_groups(
    file: &mut (impl Read + std::io::Write + Seek),
    partition_offset: u64,
    new_total_bytes: u64,
    log_cb: &mut impl FnMut(&str),
) -> anyhow::Result<()> {
    file.seek(SeekFrom::Start(partition_offset + SUPERBLOCK_OFFSET))?;
    let mut sb = [0u8; SUPERBLOCK_SIZE];
    file.read_exact(&mut sb)?;
    if u16::from_le_bytes([sb[0x38], sb[0x39]]) != EXT_MAGIC {
        return Ok(());
    }

    let fdb = le32(&sb, 0x14) as u64;
    let block_size = 1024u64 << le32(&sb, 0x18);
    let bpg = le32(&sb, 0x20) as u64;
    let ipg = le32(&sb, 0x28);
    let inode_size = u16::from_le_bytes([sb[0x58], sb[0x59]]) as u64;
    let feat_incompat = le32(&sb, 0x60);
    let feat_ro = le32(&sb, 0x64);
    let is_64bit = feat_incompat & INCOMPAT_64BIT != 0;
    let metadata_csum = feat_ro & 0x0400 != 0;
    // bg_itable_unused and the UNINIT flags mean something only with a group checksum.
    let checksummed = feat_ro & 0x0410 != 0;
    let sparse = feat_ro & 0x0001 != 0;
    // Each backup group keeps s_reserved_gdt_blocks after its GDT copy; with resize_inode the
    // resize inode (7) lists them all.
    let reserved_gdt = u16::from_le_bytes([sb[0xCE], sb[0xCF]]) as u64;
    let resize_inode = le32(&sb, 0x5C) & 0x0010 != 0 && reserved_gdt > 0;
    let desc_size: u64 = if is_64bit {
        let d = u16::from_le_bytes([sb[0xFE], sb[0xFF]]);
        if d >= 64 {
            d as u64
        } else {
            64
        }
    } else {
        32
    };

    let old_total = if is_64bit {
        ((le32(&sb, 0x150) as u64) << 32) | le32(&sb, 0x04) as u64
    } else {
        le32(&sb, 0x04) as u64
    };
    let new_total = new_total_bytes / block_size;
    let old_gc = (old_total - fdb).div_ceil(bpg);
    let new_gc = (new_total - fdb).div_ceil(bpg);

    let gdt_blocks = (new_gc * desc_size).div_ceil(block_size);
    if gdt_blocks != (old_gc * desc_size).div_ceil(block_size) {
        log_cb(&format!(
            "ext grow: GDT would need {gdt_blocks} blocks (was fewer); leaving fs at {old_total} \
             blocks — expand the filesystem in the OS to fill the partition"
        ));
        return Ok(());
    }
    let itable_blocks = (ipg as u64 * inode_size).div_ceil(block_size);
    let sb_blk = if block_size == 1024 { 1u64 } else { 0 };
    let group_start = |g: u64| fdb + g * bpg;
    let gd_hi = is_64bit && desc_size >= 64;
    let seed = if metadata_csum {
        crate::ext_csum::volume_seed(&sb)
    } else {
        0
    };

    // Read the current GDT and grow the buffer to hold the new descriptors.
    let gdt_start = partition_offset + (sb_blk + 1) * block_size;
    let mut gdt = vec![0u8; gdt_blocks as usize * block_size as usize];
    file.seek(SeekFrom::Start(gdt_start))?;
    file.read_exact(&mut gdt[..old_gc as usize * desc_size as usize])?;

    // A full-block bitmap with `used` leading bits set, the group's real free tail
    // clear, and everything past the group (runt + block padding) set.
    let make_bitmap = |used: u64, count: u64| -> Vec<u8> {
        let mut bm = vec![0u8; block_size as usize];
        for bit in 0..used {
            bm[(bit / 8) as usize] |= 1u8 << (bit % 8);
        }
        for bit in count..block_size * 8 {
            bm[(bit / 8) as usize] |= 1u8 << (bit % 8);
        }
        bm
    };
    let put_desc =
        |gdt: &mut [u8], g: u64, bbm: u64, ibm: u64, it: u64, free_b: u64, free_i: u32| {
            let o = g as usize * desc_size as usize;
            gdt[o..o + 4].copy_from_slice(&(bbm as u32).to_le_bytes());
            gdt[o + 4..o + 8].copy_from_slice(&(ibm as u32).to_le_bytes());
            gdt[o + 8..o + 12].copy_from_slice(&(it as u32).to_le_bytes());
            gdt[o + 0x0C..o + 0x0E].copy_from_slice(&(free_b as u16).to_le_bytes());
            gdt[o + 0x0E..o + 0x10].copy_from_slice(&(free_i as u16).to_le_bytes());
            gdt[o + 0x10..o + 0x12].copy_from_slice(&0u16.to_le_bytes()); // used_dirs
            gdt[o + 0x12..o + 0x14].copy_from_slice(&0u16.to_le_bytes()); // flags (explicit bitmaps)
            let unused = if checksummed { ipg } else { 0 };
            gdt[o + 0x1C..o + 0x1E].copy_from_slice(&(unused as u16).to_le_bytes()); // itable_unused
            if gd_hi {
                gdt[o + 0x20..o + 0x24].copy_from_slice(&((bbm >> 32) as u32).to_le_bytes());
                gdt[o + 0x24..o + 0x28].copy_from_slice(&((ibm >> 32) as u32).to_le_bytes());
                gdt[o + 0x28..o + 0x2C].copy_from_slice(&((it >> 32) as u32).to_le_bytes());
                gdt[o + 0x2C..o + 0x2E].copy_from_slice(&((free_b >> 16) as u16).to_le_bytes());
                gdt[o + 0x2E..o + 0x30].copy_from_slice(&((free_i >> 16) as u16).to_le_bytes());
                gdt[o + 0x32..o + 0x34].copy_from_slice(&((unused >> 16) as u16).to_le_bytes());
            }
        };

    let mut added_free: u64 = 0;
    let mut added_inodes: u64 = 0;

    // ---- New groups old_gc..new_gc ----
    for g in old_gc..new_gc {
        let gs = group_start(g);
        let count = (new_total - gs).min(bpg);
        let has_backup = has_superblock_backup(g as u32, sparse);
        let meta_off = if has_backup {
            1 + gdt_blocks + reserved_gdt
        } else {
            0
        };
        let bbm = gs + meta_off;
        let ibm = bbm + 1;
        let it = ibm + 1;
        let used = meta_off + 2 + itable_blocks;

        // Block bitmap for this group.
        let bm = make_bitmap(used, count);
        file.seek(SeekFrom::Start(partition_offset + bbm * block_size))?;
        file.write_all(&bm)?;
        // Inode bitmap: no inodes used, only padding past ipg set.
        let ibm_data = make_bitmap(0, ipg as u64);
        file.seek(SeekFrom::Start(partition_offset + ibm * block_size))?;
        file.write_all(&ibm_data)?;

        let free_b = count - used;
        put_desc(&mut gdt, g, bbm, ibm, it, free_b, ipg);
        added_free += free_b;
        added_inodes += ipg as u64;
    }

    // ---- Extend the old last group if it grew (was a runt) ----
    let old_last = old_gc - 1;
    let old_last_start = group_start(old_last);
    let old_last_old_count = old_total - old_last_start;
    let old_last_new_count = (new_total - old_last_start).min(bpg);
    if old_last_new_count > old_last_old_count {
        let o = old_last as usize * desc_size as usize;
        let bbm = le32(&gdt, o) as u64
            | if gd_hi {
                (le32(&gdt, o + 0x20) as u64) << 32
            } else {
                0
            };
        file.seek(SeekFrom::Start(partition_offset + bbm * block_size))?;
        let mut bm = vec![0u8; block_size as usize];
        file.read_exact(&mut bm)?;
        for bit in old_last_old_count..old_last_new_count {
            bm[(bit / 8) as usize] &= !(1u8 << (bit % 8));
        }
        let gained = old_last_new_count - old_last_old_count;
        let old_free = u16::from_le_bytes([gdt[o + 0x0C], gdt[o + 0x0D]]) as u64
            | if gd_hi {
                (u16::from_le_bytes([gdt[o + 0x2C], gdt[o + 0x2D]]) as u64) << 16
            } else {
                0
            };
        let nf = old_free + gained;
        gdt[o + 0x0C..o + 0x0E].copy_from_slice(&(nf as u16).to_le_bytes());
        if gd_hi {
            gdt[o + 0x2C..o + 0x2E].copy_from_slice(&((nf >> 16) as u16).to_le_bytes());
        }
        added_free += gained;
        if metadata_csum {
            let bbm_len = (bpg as usize).div_ceil(8);
            crate::ext_csum::stamp_block_bitmap_csum(
                seed,
                &mut gdt[o..o + desc_size as usize],
                &bm[..bbm_len],
            );
        }
        file.seek(SeekFrom::Start(partition_offset + bbm * block_size))?;
        file.write_all(&bm)?;
    }

    // ---- Resize inode: list the new backup groups' reserved GDT blocks ----
    if resize_inode {
        let backups: Vec<u64> = (old_gc..new_gc)
            .filter(|&g| has_superblock_backup(g as u32, sparse))
            .collect();
        if !backups.is_empty() {
            add_resize_inode_backups(
                file,
                partition_offset,
                &gdt,
                ResizeInodeGrow {
                    block_size,
                    inode_size,
                    gd_hi,
                    seed: metadata_csum.then_some(seed),
                    gdt_blocks,
                    reserved_gdt,
                    sparse,
                    bpg,
                    fdb,
                },
                &backups,
            )?;
        }
    }

    // ---- Stamp new groups' checksums (bitmap csums first, then bg_checksum) ----
    if metadata_csum {
        let bbm_len = (bpg as usize).div_ceil(8);
        let ibm_len = (ipg as usize).div_ceil(8);
        for g in old_gc..new_gc {
            let gs = group_start(g);
            let count = (new_total - gs).min(bpg);
            let has_backup = has_superblock_backup(g as u32, sparse);
            let used = if has_backup {
                1 + gdt_blocks + reserved_gdt
            } else {
                0
            } + 2
                + itable_blocks;
            let bm = make_bitmap(used, count);
            let ibm_data = make_bitmap(0, ipg as u64);
            let o = g as usize * desc_size as usize;
            crate::ext_csum::stamp_block_bitmap_csum(
                seed,
                &mut gdt[o..o + desc_size as usize],
                &bm[..bbm_len],
            );
            crate::ext_csum::stamp_inode_bitmap_csum(
                seed,
                &mut gdt[o..o + desc_size as usize],
                &ibm_data[..ibm_len],
            );
        }
        for g in 0..new_gc {
            let o = g as usize * desc_size as usize;
            crate::ext_csum::stamp_group_desc(seed, g as u32, &mut gdt[o..o + desc_size as usize]);
        }
    } else if let Some(uuid) = crate::ext_csum::gdt_csum_uuid(&sb) {
        let descs = gdt.chunks_exact_mut(desc_size as usize);
        for (g, desc) in descs.take(new_gc as usize).enumerate() {
            crate::ext_csum::stamp_group_desc_crc16(&uuid, g as u32, desc);
        }
    }

    // ---- Superblock counts ----
    let new_free_b = {
        let lo = le32(&sb, 0x0C) as u64;
        let hi = if is_64bit { le32(&sb, 0x158) as u64 } else { 0 };
        ((hi << 32) | lo) + added_free
    };
    let new_free_i = le32(&sb, 0x10) as u64 + added_inodes;
    let new_inodes = {
        let old = le32(&sb, 0x00) as u64;
        old + added_inodes
    };
    let old_reserved = {
        let lo = le32(&sb, 0x08) as u64;
        let hi = if is_64bit { le32(&sb, 0x154) as u64 } else { 0 };
        (hi << 32) | lo
    };
    let new_reserved = (old_reserved as u128 * new_total as u128 / old_total.max(1) as u128) as u64;

    sb[0x00..0x04].copy_from_slice(&(new_inodes as u32).to_le_bytes());
    sb[0x04..0x08].copy_from_slice(&(new_total as u32).to_le_bytes());
    sb[0x08..0x0C].copy_from_slice(&(new_reserved as u32).to_le_bytes());
    sb[0x0C..0x10].copy_from_slice(&(new_free_b as u32).to_le_bytes());
    sb[0x10..0x14].copy_from_slice(&(new_free_i as u32).to_le_bytes());
    if is_64bit {
        sb[0x150..0x154].copy_from_slice(&((new_total >> 32) as u32).to_le_bytes());
        sb[0x154..0x158].copy_from_slice(&((new_reserved >> 32) as u32).to_le_bytes());
        sb[0x158..0x15C].copy_from_slice(&((new_free_b >> 32) as u32).to_le_bytes());
    }

    // ---- Write GDT + superblock, to the primary and every backup group ----
    let gdt_padded = gdt.clone();
    for g in 0..new_gc {
        let is_primary = g == 0;
        if !is_primary && !has_superblock_backup(g as u32, sparse) {
            continue;
        }
        let mut sbg = sb;
        if metadata_csum {
            sbg[0x5A..0x5C].copy_from_slice(&(g as u16).to_le_bytes());
            crate::ext_csum::stamp_superblock(&mut sbg);
        }
        let (sb_pos, gdt_pos) = if is_primary {
            (partition_offset + SUPERBLOCK_OFFSET, gdt_start)
        } else {
            let gs = group_start(g);
            (
                partition_offset + gs * block_size,
                partition_offset + (gs + 1) * block_size,
            )
        };
        file.seek(SeekFrom::Start(sb_pos))?;
        file.write_all(&sbg)?;
        file.seek(SeekFrom::Start(gdt_pos))?;
        file.write_all(&gdt_padded)?;
    }

    log_cb(&format!(
        "ext grow: added {} groups ({old_total} -> {new_total} blocks)",
        new_gc - old_gc
    ));
    Ok(())
}

/// Geometry `add_resize_inode_backups` needs.
struct ResizeInodeGrow {
    block_size: u64,
    inode_size: u64,
    gd_hi: bool,
    seed: Option<u32>,
    gdt_blocks: u64,
    reserved_gdt: u64,
    sparse: bool,
    bpg: u64,
    fdb: u64,
}

/// Record the reserved GDT copies of `backups` (new backup groups) in the resize inode: each
/// primary reserved GDT block, listed in inode 7's double-indirect block, holds the block
/// numbers of its copies in backup-group order. e2fsck rejects the inode if one is missing.
fn add_resize_inode_backups(
    file: &mut (impl Read + std::io::Write + Seek),
    partition_offset: u64,
    gdt: &[u8],
    geo: ResizeInodeGrow,
    backups: &[u64],
) -> anyhow::Result<()> {
    let bs = geo.block_size;
    let read_u32_at =
        |b: &[u8], i: usize| u32::from_le_bytes(b[i * 4..i * 4 + 4].try_into().unwrap());
    // Inode 7 sits in group 0's inode table.
    let it = le32(gdt, 8) as u64
        | if geo.gd_hi {
            (le32(gdt, 0x28) as u64) << 32
        } else {
            0
        };
    let ino_pos = partition_offset + it * bs + 6 * geo.inode_size;
    let mut ino = vec![0u8; geo.inode_size as usize];
    file.seek(SeekFrom::Start(ino_pos))?;
    file.read_exact(&mut ino)?;
    let dind = le32(&ino, 0x28 + 13 * 4) as u64;
    if dind == 0 {
        anyhow::bail!("ext grow: resize_inode is set but inode 7 has no double-indirect block");
    }
    let mut dind_blk = vec![0u8; bs as usize];
    file.seek(SeekFrom::Start(partition_offset + dind * bs))?;
    file.read_exact(&mut dind_blk)?;
    let primaries: Vec<u64> = (0..bs as usize / 4)
        .map(|i| read_u32_at(&dind_blk, i) as u64)
        .filter(|&b| b != 0)
        .collect();
    if primaries.len() as u64 != geo.reserved_gdt {
        anyhow::bail!(
            "ext grow: resize inode lists {} reserved GDT blocks, the superblock {}",
            primaries.len(),
            geo.reserved_gdt
        );
    }
    let per = bs / 4;
    let mut added = 0u64;
    for &g in backups {
        // Copies are kept in backup-group order, group 1 first.
        let j = (1..g)
            .filter(|&x| has_superblock_backup(x as u32, geo.sparse))
            .count() as u64;
        if j >= per {
            anyhow::bail!("ext grow: too many backup groups for the resize inode");
        }
        let gs = geo.fdb + g * geo.bpg;
        for (r, &p) in primaries.iter().enumerate() {
            let at = partition_offset + p * bs + j * 4;
            let copy = gs + 1 + geo.gdt_blocks + r as u64;
            file.seek(SeekFrom::Start(at))?;
            file.write_all(&(copy as u32).to_le_bytes())?;
            added += 1;
        }
    }
    // i_blocks counts 512-byte units of every block the inode maps.
    let blocks =
        le32(&ino, 0x1C) as u64 | (u16::from_le_bytes([ino[0x74], ino[0x75]]) as u64) << 32;
    let blocks = blocks + added * (bs / 512);
    ino[0x1C..0x20].copy_from_slice(&(blocks as u32).to_le_bytes());
    ino[0x74..0x76].copy_from_slice(&((blocks >> 32) as u16).to_le_bytes());
    if let Some(seed) = geo.seed {
        crate::ext_csum::stamp_inode(seed, &mut ino, 7);
    }
    file.seek(SeekFrom::Start(ino_pos))?;
    file.write_all(&ino)?;
    Ok(())
}

// ---------------------------------------------------------------------------
// Validate
// ---------------------------------------------------------------------------

/// Validate ext2/3/4 filesystem integrity.
///
/// Performs basic consistency checks and returns a list of warnings.
#[allow(clippy::needless_range_loop)] // see build_relocation_map for rationale
pub fn validate_ext_integrity(
    file: &mut (impl Read + Seek),
    partition_offset: u64,
    log_cb: &mut impl FnMut(&str),
) -> anyhow::Result<Vec<String>> {
    let mut warnings = Vec::new();

    // Read superblock
    file.seek(SeekFrom::Start(partition_offset + SUPERBLOCK_OFFSET))?;
    let mut sb = [0u8; SUPERBLOCK_SIZE];
    file.read_exact(&mut sb)?;

    // Check magic
    let magic = u16::from_le_bytes([sb[0x38], sb[0x39]]);
    if magic != EXT_MAGIC {
        warnings.push(format!(
            "ext: invalid superblock magic 0x{magic:04X} (expected 0xEF53)"
        ));
        return Ok(warnings);
    }
    log_cb("ext validate: superblock magic OK");

    // Check block size
    let log_block_size = le32(&sb, 0x18);
    let block_size = 1024u64 << log_block_size;
    if !matches!(block_size, 1024 | 2048 | 4096) {
        warnings.push(format!("ext: unusual block size {block_size}"));
    }

    // Check blocks_per_group > 0
    let blocks_per_group = le32(&sb, 0x20);
    if blocks_per_group == 0 {
        warnings.push("ext: blocks_per_group is 0".to_string());
        return Ok(warnings);
    }

    // Check group count consistency
    let feature_incompat = le32(&sb, 0x60);
    let is_64bit = feature_incompat & INCOMPAT_64BIT != 0;
    let first_data_block = le32(&sb, 0x14) as u64;
    let total_blocks = if is_64bit {
        let hi = le32(&sb, 0x150) as u64;
        (hi << 32) | le32(&sb, 0x04) as u64
    } else {
        le32(&sb, 0x04) as u64
    };

    let expected_groups =
        (total_blocks - first_data_block).div_ceil(blocks_per_group as u64) as u32;

    // Check inode size
    let inode_size = u16::from_le_bytes([sb[0x58], sb[0x59]]);
    if inode_size < 128 {
        warnings.push(format!("ext: invalid inode size {inode_size}"));
    }

    // Check inodes_per_group > 0
    let inodes_per_group = le32(&sb, 0x28);
    if inodes_per_group == 0 {
        warnings.push("ext: inodes_per_group is 0".to_string());
    }

    let total_inodes = le32(&sb, 0x00);
    let expected_inodes = expected_groups * inodes_per_group;
    if total_inodes != expected_inodes {
        warnings.push(format!(
            "ext: s_inodes_count ({total_inodes}) != groups * inodes_per_group ({expected_inodes})"
        ));
    }

    log_cb(&format!(
        "ext validate: {total_blocks} blocks, {expected_groups} groups, block size {block_size}"
    ));

    if warnings.is_empty() {
        log_cb("ext validate: all checks passed");
    } else {
        for w in &warnings {
            log_cb(&format!("ext validate warning: {w}"));
        }
    }

    Ok(warnings)
}

// ---------------------------------------------------------------------------
// CompactExtReader — streaming compacted ext image
// ---------------------------------------------------------------------------

/// A streaming `Read` that produces a compacted ext2/3/4 partition image.
///
/// Allocated blocks are preserved; unallocated blocks are replaced with zeros.
/// The output image is normally layout-preserving (block pointers remain valid,
/// free space is zeroed for compression). When the filesystem can be shrunk,
/// it instead produces a **packed** image with block relocation — an offline
/// shrink applied during backup.
pub struct CompactExtReader<R: Read + Seek> {
    inner: CompactStreamReader<R>,
}

impl<R: Read + Seek + Send> CompactExtReader<R> {
    /// Create a new compacted ext reader.
    ///
    /// First attempts to build a packed (shrunken) image by relocating blocks.
    /// Falls back to layout-preserving compaction if shrinking isn't possible.
    pub fn new(
        mut reader: R,
        partition_offset: u64,
    ) -> Result<(Self, CompactResult), FilesystemError> {
        let mut fs = ExtFilesystem::open(&mut reader, partition_offset)?;
        if let Some(why) = fs.bitmaps_untrusted() {
            log::warn!("ext: {why}; backing up every block of the volume");
            return Err(FilesystemError::Unsupported(why.to_string()));
        }
        // The superblock names the MMP block by number, so it has to stay where it is.
        let pinned = fs.mmp_block()?.is_some();
        let orphans = fs.orphan_file_blocks()?;
        // Try to build a packed image
        let plan = build_relocation_map(&mut reader, partition_offset)?;
        // The orphan file's checksums cover its block numbers, so it stays put too.
        let pinned = pinned || orphans.iter().any(|b| plan.relocations.contains_key(b));

        if !pinned
            && plan.new_total_blocks < Self::parse_total_blocks(&mut reader, partition_offset)?
        {
            Self::new_packed(reader, partition_offset, &plan)
        } else {
            Self::new_layout_preserving(reader, partition_offset)
        }
    }

    /// Read total_blocks from the superblock.
    fn parse_total_blocks(reader: &mut R, partition_offset: u64) -> Result<u64, FilesystemError> {
        reader.seek(SeekFrom::Start(partition_offset + SUPERBLOCK_OFFSET))?;
        let mut sb = [0u8; SUPERBLOCK_SIZE];
        reader.read_exact(&mut sb)?;
        let feature_incompat = le32(&sb, 0x60);
        let is_64bit = feature_incompat & INCOMPAT_64BIT != 0;
        let lo = le32(&sb, 0x04) as u64;
        Ok(if is_64bit {
            let hi = le32(&sb, 0x150) as u64;
            (hi << 32) | lo
        } else {
            lo
        })
    }

    /// Build a packed (shrunken) image with block relocation.
    fn new_packed(
        mut reader: R,
        partition_offset: u64,
        plan: &RelocationPlan,
    ) -> Result<(Self, CompactResult), FilesystemError> {
        // Get patched inode tables and indirect block patches
        let patched_inodes = scan_and_patch_inodes(&mut reader, partition_offset, plan)?;

        // Get patched superblock, GDT, and block bitmaps
        let shrink_meta = rebuild_metadata_for_shrink(&mut reader, partition_offset, plan)?;

        // Parse key fields from the PATCHED superblock
        let sb = &shrink_meta.superblock;
        let first_data_block = le32(sb, 0x14);
        let log_block_size = le32(sb, 0x18);
        let blocks_per_group = le32(sb, 0x20);
        let inodes_per_group = le32(sb, 0x28);
        let inode_size = u16::from_le_bytes([sb[0x58], sb[0x59]]);
        let feature_incompat = le32(sb, 0x60);
        let feature_ro_compat = le32(sb, 0x64);
        let is_64bit = feature_incompat & INCOMPAT_64BIT != 0;
        let sparse_super = feature_ro_compat & 0x0001 != 0;

        let block_size = 1024u64 << log_block_size;
        let desc_size: u16 = if is_64bit {
            let ds = u16::from_le_bytes([sb[0xFE], sb[0xFF]]);
            if ds >= 64 {
                ds
            } else {
                64
            }
        } else {
            32
        };

        let min_groups = plan.min_groups;
        let new_total_blocks = plan.new_total_blocks;
        let inode_table_blocks = (inodes_per_group as u64 * inode_size as u64).div_ceil(block_size);

        // Parse GDT to find bitmap/inode-table block numbers per group
        struct GroupMeta {
            block_bitmap: u64,
            inode_bitmap: u64,
            inode_table: u64,
        }
        let mut group_meta: Vec<GroupMeta> = Vec::with_capacity(min_groups as usize);
        for i in 0..min_groups as usize {
            let off = i * desc_size as usize;
            let d = &shrink_meta.gdt[off..];
            let bb_lo = le32(d, 0x00) as u64;
            let ib_lo = le32(d, 0x04) as u64;
            let it_lo = le32(d, 0x08) as u64;
            let (bb, ib, it) = if is_64bit && desc_size >= 64 {
                (
                    (le32(d, 0x20) as u64) << 32 | bb_lo,
                    (le32(d, 0x24) as u64) << 32 | ib_lo,
                    (le32(d, 0x28) as u64) << 32 | it_lo,
                )
            } else {
                (bb_lo, ib_lo, it_lo)
            };
            group_meta.push(GroupMeta {
                block_bitmap: bb,
                inode_bitmap: ib,
                inode_table: it,
            });
        }

        // Build a set of blocks that have indirect/extent-index patches
        let indirect_patches = &patched_inodes.indirect_block_patches;

        // Also read original inode bitmaps (not modified by shrink)
        let mut inode_bitmaps: Vec<Vec<u8>> = Vec::with_capacity(min_groups as usize);
        for gm in &group_meta {
            reader.seek(SeekFrom::Start(
                partition_offset + gm.inode_bitmap * block_size,
            ))?;
            let mut ibm = vec![0u8; block_size as usize];
            reader.read_exact(&mut ibm)?;
            inode_bitmaps.push(ibm);
        }

        // Read the original total_blocks for CompactResult
        let original_total = Self::parse_total_blocks(&mut reader, partition_offset)?;
        let original_size = original_total * block_size;

        // ---- Build sections: classify every output block (flex_bg-aware) ----
        // flex_bg lets a group's block/inode bitmap + inode table live anywhere
        // (clustered in the flex leader), so we classify each block by its number
        // rather than assuming per-group locality. `tags` maps every metadata block
        // to what it holds; unTagged blocks are data (mapped or zero-filled).
        let mut sections: Vec<CompactSection> = Vec::new();
        let mut total_data_reads: u64 = 0;

        let gdt_total_blocks = (shrink_meta.gdt.len() as u64).div_ceil(block_size);
        let group_start = |g: u64| first_data_block as u64 + g * blocks_per_group as u64;
        let metadata_csum = feature_ro_compat & 0x0400 != 0;

        // Reusable prebuilt block buffers.
        reader.seek(SeekFrom::Start(partition_offset))?;
        let mut boot0 = vec![0u8; block_size as usize];
        reader.read_exact(&mut boot0)?;
        let primary_sb_block: Vec<u8> = {
            // 1K: block 1 is the bare SB. 4K: block 0 is boot(0..1024) + SB(1024..2048).
            let mut blk = if first_data_block == 1 {
                vec![0u8; block_size as usize]
            } else {
                boot0.clone()
            };
            let at = if first_data_block == 1 { 0 } else { 1024 };
            blk[at..at + 1024].copy_from_slice(&shrink_meta.superblock);
            blk
        };
        let mut gdt_block_bytes: Vec<Vec<u8>> = Vec::with_capacity(gdt_total_blocks as usize);
        for k in 0..gdt_total_blocks as usize {
            let start = k * block_size as usize;
            let end = (start + block_size as usize).min(shrink_meta.gdt.len());
            let mut blk = vec![0u8; block_size as usize];
            blk[..end - start].copy_from_slice(&shrink_meta.gdt[start..end]);
            gdt_block_bytes.push(blk);
        }
        // Backup superblock for group g: the SB with s_block_group_nr set (and, on
        // metadata_csum, its checksum re-stamped) at offset 0 of a full block.
        let seed = if metadata_csum {
            Some(crate::ext_csum::volume_seed(&shrink_meta.superblock))
        } else {
            None
        };
        let backup_sb_block = |g: u32| -> Vec<u8> {
            let mut sb = shrink_meta.superblock.clone();
            sb[0x5A..0x5C].copy_from_slice(&(g as u16).to_le_bytes());
            if seed.is_some() {
                crate::ext_csum::stamp_superblock(&mut sb);
            }
            let mut blk = vec![0u8; block_size as usize];
            blk[..1024].copy_from_slice(&sb);
            blk
        };

        #[derive(Clone, Copy)]
        enum Tag {
            Boot,
            PrimarySb,
            Gdt(usize),
            BackupSb(u32),
            Bbm(usize),
            Ibm(usize),
            Itable(usize, usize),
        }
        let mut tags: std::collections::HashMap<u64, Tag> = std::collections::HashMap::new();
        if first_data_block == 1 {
            tags.insert(0, Tag::Boot);
            tags.insert(1, Tag::PrimarySb);
            for k in 0..gdt_total_blocks {
                tags.insert(2 + k, Tag::Gdt(k as usize));
            }
        } else {
            tags.insert(0, Tag::PrimarySb);
            for k in 0..gdt_total_blocks {
                tags.insert(1 + k, Tag::Gdt(k as usize));
            }
        }
        #[allow(clippy::needless_range_loop)] // g is also the block-group number
        for g in 0..min_groups as usize {
            if g > 0 && has_superblock_backup(g as u32, sparse_super) {
                let gs = group_start(g as u64);
                tags.insert(gs, Tag::BackupSb(g as u32));
                for k in 0..gdt_total_blocks {
                    tags.insert(gs + 1 + k, Tag::Gdt(k as usize));
                }
            }
            tags.insert(group_meta[g].block_bitmap, Tag::Bbm(g));
            tags.insert(group_meta[g].inode_bitmap, Tag::Ibm(g));
            for k in 0..inode_table_blocks {
                tags.insert(group_meta[g].inode_table + k, Tag::Itable(g, k as usize));
            }
        }

        let reverse: std::collections::HashMap<u64, u64> =
            plan.relocations.iter().map(|(&o, &n)| (n, o)).collect();

        // Linear scan, coalescing consecutive data blocks into mapped/zero runs.
        let mut pending_mapped = crate::unix_common::compact::MappedBuilder::new();
        let mut pending_zeros: u64 = 0;
        for b in 0..new_total_blocks {
            // Decide this block's content, flushing pending data runs on any
            // metadata/patch block or when the run kind switches.
            let prebuilt: Option<Vec<u8>> = if let Some(tag) = tags.get(&b) {
                Some(match *tag {
                    Tag::Boot => boot0.clone(),
                    Tag::PrimarySb => primary_sb_block.clone(),
                    Tag::Gdt(k) => gdt_block_bytes[k].clone(),
                    Tag::BackupSb(g) => backup_sb_block(g),
                    Tag::Bbm(g) => shrink_meta.block_bitmaps[g].clone(),
                    Tag::Ibm(g) => inode_bitmaps[g].clone(),
                    Tag::Itable(g, k) => {
                        let tbl = &patched_inodes.tables[g];
                        let start = k * block_size as usize;
                        let mut blk = vec![0u8; block_size as usize];
                        if start < tbl.len() {
                            let end = (start + block_size as usize).min(tbl.len());
                            blk[..end - start].copy_from_slice(&tbl[start..end]);
                        }
                        blk
                    }
                })
            } else {
                indirect_patches.get(&b).cloned()
            };

            if let Some(bytes) = prebuilt {
                pending_mapped.flush(&mut sections);
                if pending_zeros > 0 {
                    sections.push(CompactSection::Zeros(pending_zeros * block_size));
                    pending_zeros = 0;
                }
                if indirect_patches.contains_key(&b) && !tags.contains_key(&b) {
                    total_data_reads += 1;
                }
                sections.push(CompactSection::PreBuilt(bytes));
                continue;
            }

            // Data block: allocated -> mapped (from its source location), else zero.
            let g = ((b - first_data_block as u64) / blocks_per_group as u64) as usize;
            let bit = b - group_start(g as u64);
            let byte = (bit / 8) as usize;
            let alloc = shrink_meta.block_bitmaps[g][byte] & (1u8 << (bit % 8)) != 0;
            if alloc {
                if pending_zeros > 0 {
                    sections.push(CompactSection::Zeros(pending_zeros * block_size));
                    pending_zeros = 0;
                }
                pending_mapped.push(reverse.get(&b).copied().unwrap_or(b), &mut sections);
                total_data_reads += 1;
            } else {
                pending_mapped.flush(&mut sections);
                pending_zeros += 1;
            }
        }
        pending_mapped.flush(&mut sections);
        if pending_zeros > 0 {
            sections.push(CompactSection::Zeros(pending_zeros * block_size));
        }

        let compacted_size = new_total_blocks * block_size;
        let data_size = total_data_reads * block_size;

        let layout = CompactLayout {
            sections,
            block_size: block_size as usize,
            source_data_start: 0,
            source_partition_offset: partition_offset,
        };

        let inner = CompactStreamReader::new(reader, layout);

        Ok((
            Self { inner },
            CompactResult {
                original_size,
                compacted_size,
                data_size,
                clusters_used: total_data_reads as u32,
            },
        ))
    }

    /// Build a layout-preserving compacted image (original behavior).
    #[allow(clippy::needless_range_loop)] // see build_relocation_map for rationale
    pub(crate) fn new_layout_preserving(
        mut reader: R,
        partition_offset: u64,
    ) -> Result<(Self, CompactResult), FilesystemError> {
        // Parse superblock
        reader.seek(SeekFrom::Start(partition_offset + SUPERBLOCK_OFFSET))?;
        let mut sb = [0u8; SUPERBLOCK_SIZE];
        reader.read_exact(&mut sb)?;

        let magic = u16::from_le_bytes([sb[0x38], sb[0x39]]);
        if magic != EXT_MAGIC {
            return Err(FilesystemError::Parse(format!(
                "ext compact: invalid superblock magic 0x{magic:04X}"
            )));
        }

        let blocks_count_lo = le32(&sb, 0x04);
        let first_data_block = le32(&sb, 0x14);
        let log_block_size = le32(&sb, 0x18);
        let blocks_per_group = le32(&sb, 0x20);
        let feature_incompat = le32(&sb, 0x60);

        let block_size = 1024u64 << log_block_size;
        let is_64bit = feature_incompat & INCOMPAT_64BIT != 0;

        let total_blocks = if is_64bit {
            let hi = le32(&sb, 0x150) as u64;
            (hi << 32) | blocks_count_lo as u64
        } else {
            blocks_count_lo as u64
        };

        if blocks_per_group == 0 {
            return Err(FilesystemError::Parse(
                "ext compact: blocks_per_group is 0".into(),
            ));
        }

        let group_count =
            (total_blocks - first_data_block as u64).div_ceil(blocks_per_group as u64) as u32;

        let mut sections: Vec<CompactSection> = Vec::new();
        let mut total_allocated: u64 = 0;
        if first_data_block > 0 {
            // With 1 KiB blocks the boot block comes before group 0, and no bitmap covers it.
            sections.push(CompactSection::MappedRun {
                first: 0,
                count: first_data_block as u64,
            });
        }

        // Read through the filesystem, which builds the bitmap of a group that never had one.
        let mut fs = ExtFilesystem::open(&mut reader, partition_offset)?;
        for group in 0..group_count as usize {
            let group_start_block =
                first_data_block as u64 + group as u64 * blocks_per_group as u64;
            let group_block_count = if group as u32 == group_count - 1 {
                total_blocks - group_start_block
            } else {
                blocks_per_group as u64
            };

            let bitmap_data = fs.read_block_bitmap(group)?;
            let bm = BitmapReader::new(&bitmap_data, group_block_count);

            let mut block_idx: u64 = 0;
            while block_idx < group_block_count {
                let is_set = bm.is_bit_set(block_idx);

                let mut run_end = block_idx + 1;
                while run_end < group_block_count && bm.is_bit_set(run_end) == is_set {
                    run_end += 1;
                }
                let run_len = run_end - block_idx;

                if is_set {
                    total_allocated += run_len;
                    sections.push(CompactSection::MappedRun {
                        first: group_start_block + block_idx,
                        count: run_len,
                    });
                } else {
                    sections.push(CompactSection::Zeros(run_len * block_size));
                }

                block_idx = run_end;
            }
        }

        let original_size = total_blocks * block_size;
        let compacted_size = original_size;
        let data_size = total_allocated * block_size;

        let layout = CompactLayout {
            sections,
            block_size: block_size as usize,
            source_data_start: 0,
            source_partition_offset: partition_offset,
        };

        let inner = CompactStreamReader::new(reader, layout);

        Ok((
            Self { inner },
            CompactResult {
                original_size,
                compacted_size,
                data_size,
                clusters_used: total_allocated as u32,
            },
        ))
    }
}

impl<R: Read + Seek> Read for CompactExtReader<R> {
    fn read(&mut self, buf: &mut [u8]) -> std::io::Result<usize> {
        self.inner.read(buf)
    }
}

// ---- Tests ----

#[cfg(test)]
mod tests {
    use super::*;

    /// F-013: files allocated between a directory's blocks keep it from
    /// staying one extent; past four extents the tree gains a level, the
    /// directory still lists, and emptying it gives every block back.
    #[test]
    fn directory_extent_tree_grows_a_level_and_frees_it() {
        use disk_core::filesystem::{
            CreateDirectoryOptions, CreateFileOptions, EditableFilesystem,
        };
        let img = crate::ext_format::create_blank_ext4(64 * 1024 * 1024, "Churn").unwrap();
        let mut fs = ExtFilesystem::open(Cursor::new(img), 0).unwrap();
        let root = fs.root().unwrap();
        let free0 = fs.free_blocks;
        let dir = fs
            .create_directory(&root, "d", &CreateDirectoryOptions::default())
            .unwrap();
        for i in 0..1000 {
            let name = format!("f{i:04}.txt");
            fs.create_file(
                &dir,
                &name,
                &mut &b"x"[..],
                1,
                &CreateFileOptions::default(),
            )
            .unwrap_or_else(|e| panic!("creating {name}: {e}"));
        }
        let ino = fs.read_inode(dir.location as u32).unwrap();
        let header = parse_extent_header(&ino.block).unwrap();
        assert_eq!(
            header.depth, 1,
            "the directory's extent tree never grew a level"
        );
        let kids = fs.list_directory(&dir).unwrap();
        assert_eq!(kids.len(), 1000);
        for e in &kids {
            fs.delete_entry(&dir, e)
                .unwrap_or_else(|e2| panic!("rm {}: {e2}", e.name));
        }
        assert!(fs.list_directory(&dir).unwrap().is_empty());
        fs.delete_entry(&root, &dir).unwrap();
        fs.sync_metadata().unwrap();
        assert_eq!(
            fs.free_blocks, free0,
            "the directory's blocks and index block came back"
        );
        let report = fs.fsck().expect("ext has fsck").unwrap();
        assert!(report.errors.is_empty(), "{:?}", report.errors);
        e2fsck_clean(fs.reader.get_ref());
    }
    /// A short last group (200 MiB = 32768 + 18432 blocks): a file spilling into group 1 lands on
    /// its free blocks, not 7168 blocks early over live ones (groups were located by total/count).
    #[test]
    fn allocations_in_a_short_last_group_land_in_that_group() {
        use disk_core::filesystem::{CreateFileOptions, EditableFilesystem};
        let img = crate::ext_format::create_blank_ext4(200 * 1024 * 1024, "Short").unwrap();
        let mut fs = ExtFilesystem::open(Cursor::new(img), 0).unwrap();
        assert_eq!((fs.group_count, fs.blocks_per_group), (2, 32768));
        let root = fs.root().unwrap();
        let len = 150usize << 20;
        let data: Vec<u8> = (0..len)
            .map(|i| (i / 4096 % 251) as u8 ^ (i % 7) as u8)
            .collect();
        let file = fs
            .create_file(
                &root,
                "big.bin",
                &mut &data[..],
                len as u64,
                &CreateFileOptions::default(),
            )
            .unwrap();
        fs.sync_metadata().unwrap();
        let mut back = Vec::new();
        fs.write_file_to(&file, &mut back).unwrap();
        assert!(back == data, "the file reads back as written");
        let report = fs.fsck().expect("ext has fsck").unwrap();
        assert!(report.errors.is_empty(), "{:?}", report.errors);
        e2fsck_clean(fs.reader.get_ref());
    }

    /// Holes, uninitialized extents and the tail past the last extent read as zeros in place.
    #[test]
    fn sparse_and_uninit_extents_read_as_zeros_at_their_logical_blocks() {
        use disk_core::filesystem::{CreateFileOptions, EditableFilesystem};
        let img = crate::ext_format::create_blank_ext4(32 * 1024 * 1024, "Holes").unwrap();
        let mut fs = ExtFilesystem::open(Cursor::new(img), 0).unwrap();
        let root = fs.root().unwrap();
        let data: Vec<u8> = (0..3 * 4096).map(|i| (i / 4096 + 1) as u8).collect();
        let opts = CreateFileOptions::default();
        let e = fs
            .create_file(&root, "f", &mut &data[..], data.len() as u64, &opts)
            .unwrap();
        let mut inode = fs.read_inode(e.location as u32).unwrap();
        let first = parse_one_extent_leaf(&inode.block, 12);
        assert_eq!(first.len, 3, "one extent of three blocks to rewrite");
        let set = |inode: &mut InodeData, len1: u16| {
            inode.block[2..4].copy_from_slice(&2u16.to_le_bytes());
            write_extent(&mut inode.block[12..24], 0, first.physical_block);
            inode.block[16..18].copy_from_slice(&1u16.to_le_bytes());
            write_extent(&mut inode.block[24..36], 2, first.physical_block + 2);
            inode.block[28..30].copy_from_slice(&len1.to_le_bytes());
            inode.size = 4 * 4096;
        };
        let block = |n: u8| vec![n; 4096];
        set(&mut inode, 1);
        let want = [block(1), block(0), block(3), block(0)].concat();
        assert_eq!(fs.read_inode_data(&inode, usize::MAX).unwrap(), want);
        let mut streamed = Vec::new();
        fs.write_inode_data_to(&inode, &mut streamed, u64::MAX)
            .unwrap();
        assert_eq!(streamed, want, "the streaming read agrees");
        set(&mut inode, 32768 + 1);
        let want = [block(1), block(0), block(0), block(0)].concat();
        assert_eq!(
            fs.read_inode_data(&inode, usize::MAX).unwrap(),
            want,
            "uninit reads zero"
        );
    }

    /// A file the free space is too fragmented for is refused before anything is taken: the
    /// counts are unchanged and the volume checks clean (it used to leak its blocks and inode).
    #[test]
    fn a_file_too_fragmented_to_store_takes_nothing() {
        use disk_core::filesystem::{CreateFileOptions, EditableFilesystem};
        let img = crate::ext_format::create_blank_ext4(32 * 1024 * 1024, "Frag").unwrap();
        let mut fs = ExtFilesystem::open(Cursor::new(img), 0).unwrap();
        let root = fs.root().unwrap();
        let opts = CreateFileOptions::default();
        // One-block files until the inodes or blocks run out, one file over the free tail (two
        // blocks spare), then every other small file freed: the longest free runs are 2, 1, 1, 1.
        let mut made = Vec::new();
        for i in 0.. {
            match fs.create_file(
                &root,
                &format!("f{i:05}"),
                &mut &[7u8; 4096][..],
                4096,
                &opts,
            ) {
                Ok(e) => made.push(e),
                Err(_) => break,
            }
        }
        let spare = fs.free_blocks.saturating_sub(2) * 4096;
        if spare > 0 {
            let mut zeros = std::io::repeat(0).take(spare);
            fs.delete_entry(&root, &made.pop().unwrap()).unwrap();
            fs.create_file(&root, "tail", &mut zeros, spare, &opts)
                .unwrap();
        }
        for e in made.iter().step_by(2) {
            fs.delete_entry(&root, e).unwrap();
        }
        fs.sync_metadata().unwrap();
        let free_inodes = |fs: &ExtFilesystem<_>| -> u64 {
            fs.group_descriptors
                .iter()
                .map(|g| g.free_inodes as u64)
                .sum()
        };
        let (blocks, inodes) = (fs.free_blocks, free_inodes(&fs));
        let data = vec![1u8; 10 * 4096];
        let err = fs
            .create_file(&root, "ten", &mut &data[..], data.len() as u64, &opts)
            .unwrap_err();
        assert!(matches!(err, FilesystemError::Unsupported(_)), "{err}");
        fs.sync_metadata().unwrap();
        assert_eq!((fs.free_blocks, free_inodes(&fs)), (blocks, inodes));
        let report = fs.fsck().expect("ext has fsck").unwrap();
        assert!(report.errors.is_empty(), "{:?}", report.errors);
        e2fsck_clean(fs.reader.get_ref());
    }

    /// A `BLOCK_UNINIT` group's bitmap is never written, so its on-disk block says nothing; a
    /// file spilling into it must still step around the group's backup superblock and GDT.
    #[test]
    fn a_block_uninit_group_keeps_its_superblock_backup() {
        use disk_core::filesystem::{CreateFileOptions, EditableFilesystem};
        let img = crate::ext_format::create_blank_ext4(200 * 1024 * 1024, "Uninit").unwrap();
        let mut fs = ExtFilesystem::open(Cursor::new(img), 0).unwrap();
        // Group 1 holds a superblock backup; make it uninitialized with a zeroed bitmap block.
        let bitmap_block = fs.group_descriptors[1].block_bitmap;
        let zeros = vec![0u8; fs.block_size as usize];
        fs.write_block(bitmap_block, &zeros).unwrap();
        fs.group_descriptors[1].flags |= 0x0002;
        let gd = fs.group_descriptors[1].clone();
        fs.write_group_descriptor(1, &gd).unwrap();
        let backup = fs.read_block(32768).unwrap();
        let root = fs.root().unwrap();
        let len = 150usize << 20;
        let data = vec![0xA5u8; len];
        fs.create_file(
            &root,
            "big.bin",
            &mut &data[..],
            len as u64,
            &CreateFileOptions::default(),
        )
        .unwrap();
        fs.sync_metadata().unwrap();
        assert!(
            fs.read_block(32768).unwrap() == backup,
            "the backup superblock survived"
        );
        let report = fs.fsck().expect("ext has fsck").unwrap();
        assert!(report.errors.is_empty(), "{:?}", report.errors);
        e2fsck_clean(fs.reader.get_ref());
    }

    /// `e2fsck -fn` passes on `img`, when e2fsprogs is installed (Homebrew keeps it unlinked).
    fn e2fsck_clean(img: &[u8]) {
        let tool = [
            "/opt/homebrew/opt/e2fsprogs/sbin/e2fsck",
            "/usr/sbin/e2fsck",
            "/sbin/e2fsck",
        ]
        .into_iter()
        .find(|p| std::path::Path::new(p).exists());
        let Some(tool) = tool else {
            eprintln!("e2fsck not installed; skipping the oracle check");
            return;
        };
        let file = tempfile::NamedTempFile::new().unwrap();
        std::fs::write(file.path(), img).unwrap();
        let out = std::process::Command::new(tool)
            .arg("-fn")
            .arg(file.path())
            .output()
            .unwrap();
        assert!(
            out.status.success(),
            "e2fsck: {}{}",
            String::from_utf8_lossy(&out.stdout),
            String::from_utf8_lossy(&out.stderr)
        );
    }

    use std::io::Cursor;

    /// Build a minimal ext2 superblock for testing.
    fn make_test_superblock() -> Vec<u8> {
        let mut sb = vec![0u8; SUPERBLOCK_SIZE];

        let block_size_log = 2u32; // 4096 byte blocks
        let blocks_per_group = 32768u32;
        let inodes_per_group = 8192u32;
        let total_blocks = 32768u32; // 1 group
        let total_inodes = 8192u32;
        let inode_size = 256u16;

        // s_inodes_count
        sb[0x00..0x04].copy_from_slice(&total_inodes.to_le_bytes());
        // s_blocks_count_lo
        sb[0x04..0x08].copy_from_slice(&total_blocks.to_le_bytes());
        // s_first_data_block = 0 (4K blocks)
        sb[0x14..0x18].copy_from_slice(&0u32.to_le_bytes());
        // s_log_block_size
        sb[0x18..0x1C].copy_from_slice(&block_size_log.to_le_bytes());
        // s_blocks_per_group
        sb[0x20..0x24].copy_from_slice(&blocks_per_group.to_le_bytes());
        // s_inodes_per_group
        sb[0x28..0x2C].copy_from_slice(&inodes_per_group.to_le_bytes());
        // s_magic
        sb[0x38..0x3A].copy_from_slice(&EXT_MAGIC.to_le_bytes());
        // s_inode_size
        sb[0x58..0x5A].copy_from_slice(&inode_size.to_le_bytes());
        // s_volume_name
        sb[0x78..0x83].copy_from_slice(b"TestVolume\0");

        sb
    }

    /// Build minimal group descriptor table (1 group, 32 bytes).
    fn make_test_gdt(block_bitmap: u32, inode_bitmap: u32, inode_table: u32) -> Vec<u8> {
        let mut gdt = vec![0u8; 32];
        gdt[0x00..0x04].copy_from_slice(&block_bitmap.to_le_bytes());
        gdt[0x04..0x08].copy_from_slice(&inode_bitmap.to_le_bytes());
        gdt[0x08..0x0C].copy_from_slice(&inode_table.to_le_bytes());
        // free_blocks_count = 100
        gdt[0x0C..0x0E].copy_from_slice(&100u16.to_le_bytes());
        // free_inodes_count = 200
        gdt[0x0E..0x10].copy_from_slice(&200u16.to_le_bytes());
        gdt
    }

    /// Create a minimal test image: superblock + GDT + inode table with root inode.
    fn make_test_image() -> Vec<u8> {
        let block_size = 4096usize;
        // Layout:
        // Block 0: boot/reserved (contains superblock at offset 1024)
        // Block 1: GDT
        // Block 2: block bitmap
        // Block 3: inode bitmap
        // Block 4-5: inode table (need at least 2 blocks for 8192 inodes * 256 bytes,
        //            but we only need the root inode at index 1)
        // Block 6: root directory data

        let total_blocks = 32768;
        let _num_blocks_needed = 7; // just enough for the test
        let mut image = vec![0u8; total_blocks * block_size]; // Full size for bitmap scanning

        // Write superblock at offset 1024
        let sb = make_test_superblock();
        image[1024..1024 + SUPERBLOCK_SIZE].copy_from_slice(&sb);

        // Write GDT at block 1
        let gdt = make_test_gdt(2, 3, 4);
        image[block_size..block_size + 32].copy_from_slice(&gdt);

        // Write block bitmap at block 2 (mark blocks 0-6 as used)
        image[2 * block_size] = 0x7F; // bits 0-6 set

        // Write root inode (inode 2, index 1) at block 4 + 1*256
        let inode_offset = 4 * block_size + 1 * 256; // inode 2 = index 1
                                                     // i_mode = directory (0o040755)
        let mode: u16 = 0o040755;
        image[inode_offset..inode_offset + 2].copy_from_slice(&mode.to_le_bytes());
        // i_size_lo = 4096 (one block of directory data)
        image[inode_offset + 0x04..inode_offset + 0x08].copy_from_slice(&4096u32.to_le_bytes());
        // i_mtime
        image[inode_offset + 0x10..inode_offset + 0x14]
            .copy_from_slice(&1700000000u32.to_le_bytes());
        // i_links_count
        image[inode_offset + 0x1A..inode_offset + 0x1C].copy_from_slice(&2u16.to_le_bytes());
        // i_block[0] = block 6 (direct block pointer)
        image[inode_offset + 0x28..inode_offset + 0x2C].copy_from_slice(&6u32.to_le_bytes());

        // Write root directory data at block 6
        let dir_offset = 6 * block_size;
        write_dir_entry(&mut image, dir_offset, 2, ".", FT_DIR);
        let e1_end = dir_offset + 12; // . entry is 12 bytes
        write_dir_entry(&mut image, e1_end, 2, "..", FT_DIR);
        let e2_end = e1_end + 12;

        // Add a regular file entry: inode 12, "hello.txt"
        write_dir_entry(&mut image, e2_end, 12, "hello.txt", FT_REG_FILE);
        let e3_end = e2_end + 8 + 12; // rec_len rounds up

        // Add a subdirectory entry: inode 13, "subdir"
        write_dir_entry(&mut image, e3_end, 13, "subdir", FT_DIR);
        let e4_end = e3_end + 8 + 8;

        // Add a symlink entry: inode 14, "mylink"
        write_dir_entry(&mut image, e4_end, 14, "mylink", FT_SYMLINK);

        // Make last entry fill the rest of the block
        let last_offset = e4_end;
        let remaining = block_size - (last_offset - dir_offset);
        image[last_offset + 4..last_offset + 6].copy_from_slice(&(remaining as u16).to_le_bytes());

        // Write inode for hello.txt (inode 12, index 11) at block 4 + 11*256
        let hello_inode_offset = 4 * block_size + 11 * 256;
        let hello_mode: u16 = 0o100644;
        image[hello_inode_offset..hello_inode_offset + 2]
            .copy_from_slice(&hello_mode.to_le_bytes());
        // size = 13
        image[hello_inode_offset + 0x04..hello_inode_offset + 0x08]
            .copy_from_slice(&13u32.to_le_bytes());
        // mtime
        image[hello_inode_offset + 0x10..hello_inode_offset + 0x14]
            .copy_from_slice(&1700000000u32.to_le_bytes());
        // uid = 1000
        image[hello_inode_offset + 0x02..hello_inode_offset + 0x04]
            .copy_from_slice(&1000u16.to_le_bytes());
        // gid at 0x18
        image[hello_inode_offset + 0x18..hello_inode_offset + 0x1A]
            .copy_from_slice(&1000u16.to_le_bytes());

        // Write inode for subdir (inode 13, index 12)
        let subdir_inode_offset = 4 * block_size + 12 * 256;
        let subdir_mode: u16 = 0o040755;
        image[subdir_inode_offset..subdir_inode_offset + 2]
            .copy_from_slice(&subdir_mode.to_le_bytes());
        image[subdir_inode_offset + 0x04..subdir_inode_offset + 0x08]
            .copy_from_slice(&4096u32.to_le_bytes());

        // Write inode for mylink (inode 14, index 13) — fast symlink
        let link_inode_offset = 4 * block_size + 13 * 256;
        let link_mode: u16 = 0o120777;
        image[link_inode_offset..link_inode_offset + 2].copy_from_slice(&link_mode.to_le_bytes());
        // size = 10 (target length)
        image[link_inode_offset + 0x04..link_inode_offset + 0x08]
            .copy_from_slice(&10u32.to_le_bytes());
        // Fast symlink: target in i_block
        image[link_inode_offset + 0x28..link_inode_offset + 0x28 + 10]
            .copy_from_slice(b"/etc/hosts");

        image
    }

    fn write_dir_entry(image: &mut [u8], offset: usize, inode: u32, name: &str, ft: u8) {
        let name_bytes = name.as_bytes();
        let name_len = name_bytes.len();
        // rec_len: aligned to 4 bytes
        let rec_len = (8 + name_len).next_multiple_of(4);

        image[offset..offset + 4].copy_from_slice(&inode.to_le_bytes());
        image[offset + 4..offset + 6].copy_from_slice(&(rec_len as u16).to_le_bytes());
        image[offset + 6] = name_len as u8;
        image[offset + 7] = ft;
        image[offset + 8..offset + 8 + name_len].copy_from_slice(name_bytes);
    }

    #[test]
    fn test_superblock_parsing() {
        let image = make_test_image();
        let cursor = Cursor::new(image);
        let fs = ExtFilesystem::open(cursor, 0).unwrap();

        assert_eq!(fs.ext_version, ExtVersion::Ext2);
        assert_eq!(fs.block_size, 4096);
        assert_eq!(fs.total_blocks, 32768);
        assert_eq!(fs.inodes_per_group, 8192);
        assert_eq!(fs.inode_size, 256);
        assert_eq!(fs.group_count, 1);
        assert!(!fs.has_extents);
        assert!(!fs.is_64bit);
        assert_eq!(fs.label.as_deref(), Some("TestVolume"));
        assert_eq!(fs.fs_type(), "ext2");
    }

    #[test]
    fn test_root_directory() {
        let image = make_test_image();
        let cursor = Cursor::new(image);
        let mut fs = ExtFilesystem::open(cursor, 0).unwrap();

        let root = fs.root().unwrap();
        assert_eq!(root.entry_type, EntryType::Directory);
        assert_eq!(root.path, "/");
        assert_eq!(root.location, 2);
    }

    #[test]
    fn test_list_root_directory() {
        let image = make_test_image();
        let cursor = Cursor::new(image);
        let mut fs = ExtFilesystem::open(cursor, 0).unwrap();

        let root = fs.root().unwrap();
        let entries = fs.list_directory(&root).unwrap();

        // Should have 3 entries (hello.txt, subdir, mylink) — . and .. are skipped
        assert_eq!(entries.len(), 3);

        // Sorted: directories first, then alpha
        assert_eq!(entries[0].name, "subdir");
        assert_eq!(entries[0].entry_type, EntryType::Directory);

        assert_eq!(entries[1].name, "hello.txt");
        assert_eq!(entries[1].entry_type, EntryType::File);
        assert_eq!(entries[1].size, 13);
        assert_eq!(entries[1].uid, Some(1000));
        assert_eq!(entries[1].gid, Some(1000));
        assert_eq!(entries[1].mode, Some(0o100644));

        assert_eq!(entries[2].name, "mylink");
        assert_eq!(entries[2].entry_type, EntryType::Symlink);
        assert_eq!(entries[2].symlink_target.as_deref(), Some("/etc/hosts"));
    }

    #[test]
    fn test_volume_info() {
        let image = make_test_image();
        let cursor = Cursor::new(image);
        let fs = ExtFilesystem::open(cursor, 0).unwrap();

        assert_eq!(fs.volume_label(), Some("TestVolume"));
        assert_eq!(fs.total_size(), 32768 * 4096);
        // used = total - free (100 free blocks)
        assert_eq!(fs.used_size(), (32768 - 100) * 4096);
    }

    #[test]
    fn test_invalid_magic() {
        let mut image = make_test_image();
        // Corrupt the magic
        image[1024 + 0x38] = 0x00;
        image[1024 + 0x39] = 0x00;
        let cursor = Cursor::new(image);
        assert!(ExtFilesystem::open(cursor, 0).is_err());
    }

    #[test]
    fn test_fast_symlink() {
        let image = make_test_image();
        let cursor = Cursor::new(image);
        let mut fs = ExtFilesystem::open(cursor, 0).unwrap();

        let inode = fs.read_inode(14).unwrap();
        let target = fs.read_symlink_target(&inode).unwrap();
        assert_eq!(target, "/etc/hosts");
    }

    #[test]
    fn test_ext_version_detection_ext3() {
        let mut image = make_test_image();
        // Set COMPAT_HAS_JOURNAL flag
        let feature_compat_offset = 1024 + 0x5C;
        let val = COMPAT_HAS_JOURNAL;
        image[feature_compat_offset..feature_compat_offset + 4].copy_from_slice(&val.to_le_bytes());
        let cursor = Cursor::new(image);
        let fs = ExtFilesystem::open(cursor, 0).unwrap();
        assert_eq!(fs.ext_version, ExtVersion::Ext3);
        assert_eq!(fs.fs_type(), "ext3");
    }

    #[test]
    fn test_ext_version_detection_ext4() {
        let mut image = make_test_image();
        // Set INCOMPAT_EXTENTS flag
        let feature_incompat_offset = 1024 + 0x60;
        let val = INCOMPAT_EXTENTS;
        image[feature_incompat_offset..feature_incompat_offset + 4]
            .copy_from_slice(&val.to_le_bytes());
        let cursor = Cursor::new(image);
        let fs = ExtFilesystem::open(cursor, 0).unwrap();
        assert_eq!(fs.ext_version, ExtVersion::Ext4);
        assert_eq!(fs.fs_type(), "ext4");
    }

    #[test]
    fn test_le32_helper() {
        let data = [0x01, 0x02, 0x03, 0x04];
        assert_eq!(le32(&data, 0), 0x04030201);
    }

    #[test]
    fn test_parse_extent_header() {
        let mut data = [0u8; 12];
        data[0..2].copy_from_slice(&EXT4_EXT_MAGIC.to_le_bytes());
        data[2..4].copy_from_slice(&3u16.to_le_bytes()); // entries
        data[6..8].copy_from_slice(&0u16.to_le_bytes()); // depth
        let header = parse_extent_header(&data).unwrap();
        assert_eq!(header.entries, 3);
        assert_eq!(header.depth, 0);
    }

    #[test]
    fn test_parse_extent_leaves() {
        // Header + 1 extent: logical=0, len=4, physical=100
        let mut data = vec![0u8; 24];
        // Header
        data[0..2].copy_from_slice(&EXT4_EXT_MAGIC.to_le_bytes());
        data[2..4].copy_from_slice(&1u16.to_le_bytes());
        data[6..8].copy_from_slice(&0u16.to_le_bytes());
        // Extent at offset 12
        data[12..16].copy_from_slice(&0u32.to_le_bytes()); // logical
        data[16..18].copy_from_slice(&4u16.to_le_bytes()); // len
        data[18..20].copy_from_slice(&0u16.to_le_bytes()); // start_hi
        data[20..24].copy_from_slice(&100u32.to_le_bytes()); // start_lo

        let blocks = parse_extent_leaves(&data, 1);
        assert_eq!(blocks, vec![100, 101, 102, 103]);
    }

    #[test]
    fn test_directory_parsing() {
        let mut data = vec![0u8; 256];
        // Entry 1: inode=5, name="test.txt", type=regular
        write_dir_entry_buf(&mut data, 0, 5, "test.txt", FT_REG_FILE);
        let e1_len = (8 + 8usize).next_multiple_of(4); // 16
                                                       // Entry 2: inode=6, name="dir", type=directory
        write_dir_entry_buf(&mut data, e1_len, 6, "dir", FT_DIR);
        let e2_len = (8 + 3usize).next_multiple_of(4); // 12
                                                       // Make last entry fill the rest
        let remaining = 256 - e1_len - e2_len;
        data[e1_len + e2_len + 4..e1_len + e2_len + 6]
            .copy_from_slice(&(remaining as u16).to_le_bytes());

        // Use a dummy filesystem just for parse_directory
        let image = make_test_image();
        let cursor = Cursor::new(image);
        let fs = ExtFilesystem::open(cursor, 0).unwrap();

        let entries = fs.parse_directory(&data);
        assert_eq!(entries.len(), 2);
        assert_eq!(entries[0].name, "test.txt");
        assert_eq!(entries[0].file_type, FT_REG_FILE);
        assert_eq!(entries[1].name, "dir");
        assert_eq!(entries[1].file_type, FT_DIR);
    }

    fn write_dir_entry_buf(buf: &mut [u8], offset: usize, inode: u32, name: &str, ft: u8) {
        let name_bytes = name.as_bytes();
        let name_len = name_bytes.len();
        let rec_len = (8 + name_len).next_multiple_of(4);

        buf[offset..offset + 4].copy_from_slice(&inode.to_le_bytes());
        buf[offset + 4..offset + 6].copy_from_slice(&(rec_len as u16).to_le_bytes());
        buf[offset + 6] = name_len as u8;
        buf[offset + 7] = ft;
        buf[offset + 8..offset + 8 + name_len].copy_from_slice(name_bytes);
    }

    #[test]
    fn test_last_data_byte() {
        let image = make_test_image();
        let cursor = Cursor::new(image);
        let mut fs = ExtFilesystem::open(cursor, 0).unwrap();

        let last = fs.last_data_byte().unwrap();
        // Blocks 0-6 are marked used, so highest block is 6
        // last_data_byte = (6 + 1) * 4096 = 28672
        assert_eq!(last, 7 * 4096);
    }

    #[test]
    fn test_partition_offset() {
        // Test that ExtFilesystem works with a non-zero partition offset
        let offset = 1048576u64; // 1 MB offset
        let mut base_image = make_test_image();
        let mut image = vec![0u8; offset as usize];
        image.append(&mut base_image);

        let cursor = Cursor::new(image);
        let mut fs = ExtFilesystem::open(cursor, offset).unwrap();

        assert_eq!(fs.ext_version, ExtVersion::Ext2);
        let root = fs.root().unwrap();
        assert_eq!(root.entry_type, EntryType::Directory);

        let entries = fs.list_directory(&root).unwrap();
        assert_eq!(entries.len(), 3);
    }

    #[test]
    fn test_compact_ext_reader() {
        let image = make_test_image();
        let total_size = image.len();
        let cursor = Cursor::new(image);

        let (mut reader, info) = CompactExtReader::new(cursor, 0).unwrap();

        // Original size should match the image
        assert_eq!(info.original_size, total_size as u64);
        // Blocks 0-6 are allocated (7 blocks)
        assert_eq!(info.clusters_used, 7);

        // Read the entire compacted image
        let mut output = Vec::new();
        reader.read_to_end(&mut output).unwrap();
        assert_eq!(output.len(), total_size);

        // The first 7 blocks should be non-zero (they contain data)
        // Block 0 has the superblock at offset 1024
        assert_eq!(
            u16::from_le_bytes([output[1024 + 0x38], output[1024 + 0x39]]),
            EXT_MAGIC
        );

        // Blocks beyond block 6 should be all zeros
        let block_size = 4096;
        let zero_start = 7 * block_size;
        if zero_start < output.len() {
            assert!(
                output[zero_start..zero_start + block_size]
                    .iter()
                    .all(|&b| b == 0),
                "blocks after the last allocated block should be zeroed"
            );
        }
    }

    #[test]
    fn test_compact_ext_reader_preserves_allocated_data() {
        let image = make_test_image();
        let cursor = Cursor::new(image.clone());

        let (mut reader, _info) = CompactExtReader::new(cursor, 0).unwrap();

        let mut output = Vec::new();
        reader.read_to_end(&mut output).unwrap();

        // Allocated blocks (0-6) should match the original image exactly
        let block_size = 4096;
        for block in 0..7 {
            let start = block * block_size;
            let end = start + block_size;
            assert_eq!(
                &output[start..end],
                &image[start..end],
                "allocated block {block} should match source"
            );
        }
    }

    // ---- Relocation map tests ----

    /// Build a multi-group ext2 test image.
    ///
    /// Layout: 2 groups, blocks_per_group=64, block_size=4096 (tiny for testing).
    /// Group 0: blocks 0-63   (metadata in blocks 0-4: SB+GDT, bitmaps, inode table)
    /// Group 1: blocks 64-127 (metadata in blocks 64-68: SB backup+GDT, bitmaps, inode table)
    ///
    /// Data allocation:
    /// - Group 0: blocks 8-10 allocated (3 data blocks)
    /// - Group 1: blocks 72-73 allocated (2 data blocks in trailing group)
    fn make_two_group_image() -> Vec<u8> {
        let block_size = 4096usize;
        let blocks_per_group = 64u32;
        let total_blocks = 128u32; // 2 groups
        let inodes_per_group = 16u32;
        let inode_size = 256u16;

        let mut image = vec![0u8; total_blocks as usize * block_size];

        // ---- Superblock at offset 1024 ----
        let sb_off = 1024;
        // s_inodes_count
        image[sb_off + 0x00..sb_off + 0x04].copy_from_slice(&(inodes_per_group * 2).to_le_bytes());
        // s_blocks_count_lo
        image[sb_off + 0x04..sb_off + 0x08].copy_from_slice(&total_blocks.to_le_bytes());
        // s_first_data_block = 0 (4K blocks)
        image[sb_off + 0x14..sb_off + 0x18].copy_from_slice(&0u32.to_le_bytes());
        // s_log_block_size = 2 (4096)
        image[sb_off + 0x18..sb_off + 0x1C].copy_from_slice(&2u32.to_le_bytes());
        // s_blocks_per_group
        image[sb_off + 0x20..sb_off + 0x24].copy_from_slice(&blocks_per_group.to_le_bytes());
        // s_inodes_per_group
        image[sb_off + 0x28..sb_off + 0x2C].copy_from_slice(&inodes_per_group.to_le_bytes());
        // s_magic
        image[sb_off + 0x38..sb_off + 0x3A].copy_from_slice(&EXT_MAGIC.to_le_bytes());
        // s_inode_size
        image[sb_off + 0x58..sb_off + 0x5A].copy_from_slice(&inode_size.to_le_bytes());
        // s_feature_ro_compat = SPARSE_SUPER (0x0001)
        image[sb_off + 0x64..sb_off + 0x68].copy_from_slice(&1u32.to_le_bytes());

        // ---- GDT at block 1 (2 group descriptors, 32 bytes each) ----
        let gdt_off = block_size;
        // Group 0: block_bitmap=2, inode_bitmap=3, inode_table=4
        image[gdt_off + 0x00..gdt_off + 0x04].copy_from_slice(&2u32.to_le_bytes());
        image[gdt_off + 0x04..gdt_off + 0x08].copy_from_slice(&3u32.to_le_bytes());
        image[gdt_off + 0x08..gdt_off + 0x0C].copy_from_slice(&4u32.to_le_bytes());
        image[gdt_off + 0x0C..gdt_off + 0x0E].copy_from_slice(&56u16.to_le_bytes());

        // Group 1: SB backup at 64, GDT at 65, block_bitmap=66, inode_bitmap=67, inode_table=68
        let g1_off = gdt_off + 32;
        image[g1_off + 0x00..g1_off + 0x04].copy_from_slice(&66u32.to_le_bytes());
        image[g1_off + 0x04..g1_off + 0x08].copy_from_slice(&67u32.to_le_bytes());
        image[g1_off + 0x08..g1_off + 0x0C].copy_from_slice(&68u32.to_le_bytes());
        image[g1_off + 0x0C..g1_off + 0x0E].copy_from_slice(&56u16.to_le_bytes());

        // ---- Block bitmap for group 0 (at block 2) ----
        // Metadata blocks 0-4 used + data blocks 8-10 used
        let bm0_off = 2 * block_size;
        image[bm0_off] = 0x1F; // bits 0-4
        image[bm0_off + 1] = 0x07; // bits 8-10

        // ---- Block bitmap for group 1 (at block 66) ----
        // Metadata blocks 64-68 (bits 0-4) + data blocks 72-73 (bits 8-9)
        let bm1_off = 66 * block_size;
        image[bm1_off] = 0x1F; // bits 0-4
        image[bm1_off + 1] = 0x03; // bits 8-9

        image
    }

    #[test]
    fn test_has_superblock_backup() {
        // With sparse_super
        assert!(has_superblock_backup(0, true));
        assert!(has_superblock_backup(1, true));
        assert!(has_superblock_backup(3, true)); // 3^1
        assert!(has_superblock_backup(5, true)); // 5^1
        assert!(has_superblock_backup(7, true)); // 7^1
        assert!(has_superblock_backup(9, true)); // 3^2
        assert!(has_superblock_backup(25, true)); // 5^2
        assert!(has_superblock_backup(27, true)); // 3^3
        assert!(has_superblock_backup(49, true)); // 7^2
        assert!(!has_superblock_backup(2, true));
        assert!(!has_superblock_backup(4, true));
        assert!(!has_superblock_backup(6, true));
        assert!(!has_superblock_backup(8, true));
        assert!(!has_superblock_backup(10, true));

        // Without sparse_super — every group gets a backup
        assert!(has_superblock_backup(0, false));
        assert!(has_superblock_backup(2, false));
        assert!(has_superblock_backup(10, false));
    }

    #[test]
    fn test_metadata_blocks_in_group() {
        // Group 0 with sparse_super, 4K blocks, 64 blocks/group, 16 inodes * 256B
        // SB(1) + GDT(ceil(2*32/4096)=1) + bitmap(1) + inode_bitmap(1) + inode_table(1) = 5
        let meta = metadata_blocks_in_group(0, 4096, 64, 32, 2, 16, 256, true);
        assert_eq!(meta, 5);

        // Group 2 with sparse_super — no SB backup
        // bitmap(1) + inode_bitmap(1) + inode_table(1) = 3
        let meta = metadata_blocks_in_group(2, 4096, 64, 32, 3, 16, 256, true);
        assert_eq!(meta, 3);
    }

    #[test]
    fn test_relocation_map_no_trailing_data() {
        // Single-group image: all data in group 0, no relocation needed
        let image = make_test_image();
        let mut cursor = Cursor::new(image);
        let plan = build_relocation_map(&mut cursor, 0).unwrap();
        assert!(!plan.needs_relocation);
        assert!(plan.relocations.is_empty());
    }

    #[test]
    fn test_relocation_map_with_trailing_data() {
        let image = make_two_group_image();
        let mut cursor = Cursor::new(image);
        let plan = build_relocation_map(&mut cursor, 0).unwrap();

        // Data blocks in group 1 (blocks 72-73) should need relocation
        assert!(plan.needs_relocation);
        assert_eq!(plan.min_groups, 1);
        assert_eq!(plan.new_total_blocks, 64);
        assert_eq!(plan.relocations.len(), 2);

        // Blocks 72 and 73 should be relocated
        assert!(plan.relocations.contains_key(&72));
        assert!(plan.relocations.contains_key(&73));

        // Target blocks should be within group 0, after metadata, not conflicting
        for &target in plan.relocations.values() {
            assert!(target < 64, "target block should be in group 0");
            assert!(target >= 5, "target block should be after metadata");
            assert!(
                !(8..=10).contains(&target),
                "target should not conflict with existing data"
            );
        }
    }

    /// Build a two-group image with inodes that have block pointers to group 1.
    /// Adds:
    /// - inode 12 (regular file) with direct block pointer to block 72 (in group 1)
    /// - inode bitmap marks inodes 1 (root) and 11 (inode 12, 0-indexed) as allocated
    fn make_two_group_image_with_inodes() -> Vec<u8> {
        let mut image = make_two_group_image();
        let block_size = 4096;
        let inode_size = 256;

        // Write inode bitmap at block 3 — mark inodes 0,1 (root=inode 2) and 11 (inode 12)
        let ibm_off = 3 * block_size;
        image[ibm_off] = 0x03; // inodes 1,2 (bits 0,1)
        image[ibm_off + 1] = 0x08; // inode 12 (bit 11 = byte 1 bit 3)

        // Write inode for root (inode 2, index 1) at inode table block 4
        let root_off = 4 * block_size + 1 * inode_size;
        let dir_mode: u16 = 0o040755;
        image[root_off..root_off + 2].copy_from_slice(&dir_mode.to_le_bytes());
        image[root_off + 0x04..root_off + 0x08].copy_from_slice(&4096u32.to_le_bytes());
        // root dir data at block 8
        image[root_off + 0x28..root_off + 0x2C].copy_from_slice(&8u32.to_le_bytes());

        // Write inode for file (inode 12, index 11) with direct block pointer to block 72
        let file_off = 4 * block_size + 11 * inode_size;
        let file_mode: u16 = 0o100644;
        image[file_off..file_off + 2].copy_from_slice(&file_mode.to_le_bytes());
        image[file_off + 0x04..file_off + 0x08].copy_from_slice(&4096u32.to_le_bytes());
        // i_block[0] = block 72 (in group 1, needs relocation)
        image[file_off + 0x28..file_off + 0x2C].copy_from_slice(&72u32.to_le_bytes());

        // Also write inode bitmap for group 1 (at block 67) — empty, no inodes
        // (already zeros from make_two_group_image)

        image
    }

    #[test]
    fn test_scan_and_patch_direct_block_pointer() {
        let image = make_two_group_image_with_inodes();
        let mut cursor = Cursor::new(image);

        // First get the relocation plan
        let plan = build_relocation_map(&mut cursor, 0).unwrap();
        assert!(plan.needs_relocation);
        assert!(plan.relocations.contains_key(&72));

        let new_block_for_72 = plan.relocations[&72];

        // Now patch inodes
        let result = scan_and_patch_inodes(&mut cursor, 0, &plan).unwrap();

        // Group 0 inode table should be patched
        assert_eq!(result.tables.len(), 2);
        let table0 = &result.tables[0];

        // Inode 12 (index 11) should have its direct block pointer patched
        let inode_size = 256;
        let file_inode_off = 11 * inode_size;
        let patched_block = le32(table0, file_inode_off + 0x28) as u64;
        assert_eq!(
            patched_block, new_block_for_72,
            "direct block pointer should be relocated from 72 to {new_block_for_72}"
        );
    }

    #[test]
    fn test_scan_and_patch_extent_based_inode() {
        let mut image = make_two_group_image_with_inodes();
        let block_size = 4096;
        let inode_size = 256;

        // Convert inode 12 to extent-based (ext4 style)
        // Set INCOMPAT_EXTENTS flag in superblock
        let feat_off = 1024 + 0x60;
        let feat = le32(&image, feat_off) | INCOMPAT_EXTENTS;
        image[feat_off..feat_off + 4].copy_from_slice(&feat.to_le_bytes());

        // Rewrite inode 12's i_block as an extent tree
        let file_off = 4 * block_size + 11 * inode_size + 0x28;
        // Zero out i_block first
        image[file_off..file_off + 60].fill(0);

        // Extent header: magic=0xF30A, entries=1, max=4, depth=0
        image[file_off..file_off + 2].copy_from_slice(&EXT4_EXT_MAGIC.to_le_bytes());
        image[file_off + 2..file_off + 4].copy_from_slice(&1u16.to_le_bytes()); // entries
        image[file_off + 4..file_off + 6].copy_from_slice(&4u16.to_le_bytes()); // max
        image[file_off + 6..file_off + 8].copy_from_slice(&0u16.to_le_bytes()); // depth

        // Extent leaf at offset 12: logical=0, len=1, start_hi=0, start_lo=72
        let leaf_off = file_off + 12;
        image[leaf_off..leaf_off + 4].copy_from_slice(&0u32.to_le_bytes()); // logical
        image[leaf_off + 4..leaf_off + 6].copy_from_slice(&1u16.to_le_bytes()); // len
        image[leaf_off + 6..leaf_off + 8].copy_from_slice(&0u16.to_le_bytes()); // start_hi
        image[leaf_off + 8..leaf_off + 12].copy_from_slice(&72u32.to_le_bytes()); // start_lo

        // Also set EXT4_EXTENTS_FL on the inode
        let flags_off = 4 * block_size + 11 * inode_size + 0x20;
        let flags = EXT4_EXTENTS_FL;
        image[flags_off..flags_off + 4].copy_from_slice(&flags.to_le_bytes());

        let mut cursor = Cursor::new(image);
        let plan = build_relocation_map(&mut cursor, 0).unwrap();
        assert!(plan.needs_relocation);

        let new_block = plan.relocations[&72];
        let result = scan_and_patch_inodes(&mut cursor, 0, &plan).unwrap();

        // Check that the extent leaf's start_lo was patched
        let table0 = &result.tables[0];
        let i_block_off = 11 * inode_size + 0x28;
        let patched_start_lo = le32(table0, i_block_off + 12 + 8) as u64;
        assert_eq!(
            patched_start_lo, new_block,
            "extent leaf start_lo should be relocated to {new_block}"
        );
    }

    #[test]
    fn test_scan_and_patch_no_relocation_needed() {
        // Single-group image — no relocation needed
        let image = make_test_image();
        let mut cursor = Cursor::new(image);
        let plan = build_relocation_map(&mut cursor, 0).unwrap();
        assert!(!plan.needs_relocation);

        let result = scan_and_patch_inodes(&mut cursor, 0, &plan).unwrap();
        // Should still produce tables (1 group)
        assert_eq!(result.tables.len(), 1);
        assert!(result.indirect_block_patches.is_empty());
    }

    // ---- Metadata rebuild tests ----

    #[test]
    fn test_rebuild_metadata_superblock() {
        let image = make_two_group_image();
        let mut cursor = Cursor::new(image);

        let plan = build_relocation_map(&mut cursor, 0).unwrap();
        assert!(plan.needs_relocation);
        assert_eq!(plan.new_total_blocks, 64);

        let meta = rebuild_metadata_for_shrink(&mut cursor, 0, &plan).unwrap();

        // Superblock should reflect new size
        let sb = &meta.superblock;
        let new_blocks = le32(sb, 0x04) as u64;
        assert_eq!(new_blocks, 64, "s_blocks_count should be 64");

        // Free blocks should be consistent
        let free_blocks = le32(sb, 0x0C) as u64;
        // Group 0 has 64 blocks, 5 metadata + 3 original data + 2 relocated in = 10 used, 54 free
        assert_eq!(free_blocks, 64 - 10, "s_free_blocks_count should be 54");
    }

    #[test]
    fn test_rebuild_metadata_gdt_truncated() {
        let image = make_two_group_image();
        let mut cursor = Cursor::new(image);

        let plan = build_relocation_map(&mut cursor, 0).unwrap();
        let meta = rebuild_metadata_for_shrink(&mut cursor, 0, &plan).unwrap();

        // GDT should only have 1 group (32 bytes for non-64bit)
        assert_eq!(meta.gdt.len(), 32, "GDT should be truncated to 1 group");
    }

    #[test]
    fn test_rebuild_metadata_bitmap() {
        let image = make_two_group_image();
        let mut cursor = Cursor::new(image);

        let plan = build_relocation_map(&mut cursor, 0).unwrap();
        let meta = rebuild_metadata_for_shrink(&mut cursor, 0, &plan).unwrap();

        // Should have 1 bitmap (for the 1 remaining group)
        assert_eq!(meta.block_bitmaps.len(), 1);

        let bm = BitmapReader::new(&meta.block_bitmaps[0], 64);

        // Metadata blocks 0-4 should still be set
        for b in 0..5 {
            assert!(bm.is_bit_set(b), "metadata block {b} should be set");
        }

        // Original data blocks 8-10 should still be set
        for b in 8..=10 {
            assert!(bm.is_bit_set(b), "original data block {b} should be set");
        }

        // Relocated blocks should be set at their new locations
        for &new_block in plan.relocations.values() {
            assert!(
                bm.is_bit_set(new_block),
                "relocated target block {new_block} should be set"
            );
        }

        // Total set bits = 5 metadata + 3 original + 2 relocated = 10
        assert_eq!(bm.count_set_bits(), 10);
    }

    #[test]
    fn test_rebuild_metadata_no_shrink() {
        // Single-group image — no shrink needed
        let image = make_test_image();
        let mut cursor = Cursor::new(image);

        let plan = build_relocation_map(&mut cursor, 0).unwrap();
        assert!(!plan.needs_relocation);

        let meta = rebuild_metadata_for_shrink(&mut cursor, 0, &plan).unwrap();

        // Superblock should keep original block count
        let sb = &meta.superblock;
        let blocks = le32(sb, 0x04) as u64;
        assert_eq!(blocks, 32768);

        // Should have 1 bitmap
        assert_eq!(meta.block_bitmaps.len(), 1);
    }

    // ---- Packed compact reader tests ----

    #[test]
    fn test_packed_reader_produces_smaller_output() {
        let image = make_two_group_image_with_inodes();
        let original_len = image.len();
        let cursor = Cursor::new(image);

        let (mut reader, info) = CompactExtReader::new(cursor, 0).unwrap();

        // Original size should be the full 2-group image
        assert_eq!(info.original_size, original_len as u64);

        // Compacted size should be 1 group (64 blocks * 4096 = 262144)
        assert_eq!(
            info.compacted_size,
            64 * 4096,
            "packed image should be 1 group"
        );
        assert!(
            info.compacted_size < info.original_size,
            "packed image should be smaller than original"
        );

        // Read the full packed output
        let mut output = Vec::new();
        reader.read_to_end(&mut output).unwrap();
        assert_eq!(output.len(), info.compacted_size as usize);
    }

    #[test]
    fn test_packed_reader_has_valid_superblock() {
        let image = make_two_group_image_with_inodes();
        let cursor = Cursor::new(image);

        let (mut reader, _info) = CompactExtReader::new(cursor, 0).unwrap();

        let mut output = Vec::new();
        reader.read_to_end(&mut output).unwrap();

        // Superblock at offset 1024 should have valid magic
        let magic = u16::from_le_bytes([output[1024 + 0x38], output[1024 + 0x39]]);
        assert_eq!(magic, EXT_MAGIC, "superblock should have valid magic");

        // s_blocks_count should reflect shrunken size (64 blocks)
        let blocks = le32(&output, 1024 + 0x04) as u64;
        assert_eq!(blocks, 64, "superblock should show 64 blocks");
    }

    #[test]
    fn test_packed_reader_preserves_inode_data() {
        let image = make_two_group_image_with_inodes();
        let block_size = 4096;
        let inode_size = 256;

        // Remember what block 72 contained (this is what inode 12 points to)
        let original_data_at_72 = image[72 * block_size..(72 + 1) * block_size].to_vec();

        let cursor = Cursor::new(image);
        let (mut reader, _info) = CompactExtReader::new(cursor, 0).unwrap();

        let mut output = Vec::new();
        reader.read_to_end(&mut output).unwrap();

        // Find where inode 12's data was relocated to
        // Inode 12 is at index 11 in the inode table (block 4)
        let inode_table_off = 4 * block_size;
        let file_inode_off = inode_table_off + 11 * inode_size;
        let new_block = le32(&output, file_inode_off + 0x28) as u64;

        // The block pointer should be within group 0 (< 64)
        assert!(
            (5..64).contains(&new_block),
            "inode 12's block should be relocated to group 0, got {new_block}"
        );

        // The data at the new block location should match the original data at block 72
        let new_data_start = new_block as usize * block_size;
        let new_data_end = new_data_start + block_size;
        assert_eq!(
            &output[new_data_start..new_data_end],
            &original_data_at_72,
            "relocated data should match original"
        );
    }

    #[test]
    fn test_single_group_uses_layout_preserving() {
        // Single-group image should use layout-preserving (no shrink possible)
        let image = make_test_image();
        let total_size = image.len();
        let cursor = Cursor::new(image);

        let (_reader, info) = CompactExtReader::new(cursor, 0).unwrap();

        // compacted_size should equal original_size (layout-preserving)
        assert_eq!(info.compacted_size, total_size as u64);
        assert_eq!(info.original_size, total_size as u64);
    }

    // ---- Resize tests ----

    #[test]
    fn test_resize_grow() {
        let image = make_test_image();
        let block_size = 4096u64;
        let mut data = image;

        // Grow from 32768 blocks to 40000 blocks
        let new_size = 40000 * block_size;
        data.resize(new_size as usize, 0);

        let mut cursor = Cursor::new(data);
        let mut logs = Vec::new();
        resize_ext_in_place(&mut cursor, 0, new_size, &mut |msg| {
            logs.push(msg.to_string())
        })
        .unwrap();

        // Verify superblock reflects the larger size. Crossing a group boundary
        // (32768 -> 40000 = 2 groups) now adds a block group rather than a bare
        // count bump.
        let data = cursor.into_inner();
        let new_blocks = le32(&data, 1024 + 0x04) as u64;
        assert_eq!(new_blocks, 40000);
        // The new group's free-block count = its 7232 blocks minus its own metadata.
        let new_free = le32(&data, 1024 + 0x0C) as u64;
        assert!(new_free > 0 && new_free < 7232, "free={new_free}");
        assert!(logs.iter().any(|l| l.contains("added")));
    }

    #[test]
    fn test_resize_shrink() {
        let image = make_test_image();
        let block_size = 4096u64;
        let data = image;

        // Shrink from 32768 blocks to 16384 blocks
        let new_size = 16384 * block_size;

        let mut cursor = Cursor::new(data);
        let mut logs = Vec::new();
        resize_ext_in_place(&mut cursor, 0, new_size, &mut |msg| {
            logs.push(msg.to_string())
        })
        .unwrap();

        let data = cursor.into_inner();
        let new_blocks = le32(&data, 1024 + 0x04) as u64;
        assert_eq!(new_blocks, 16384);

        // Free blocks should decrease: 100 - (32768 - 16384) = 0 (saturating)
        let new_free = le32(&data, 1024 + 0x0C) as u64;
        assert_eq!(new_free, 0); // saturating_sub

        assert!(logs.iter().any(|l| l.contains("shrinking")));
    }

    #[test]
    fn test_resize_no_change() {
        let image = make_test_image();
        let block_size = 4096u64;
        let current_size = 32768 * block_size;

        let mut cursor = Cursor::new(image);
        let mut logs = Vec::new();
        resize_ext_in_place(&mut cursor, 0, current_size, &mut |msg| {
            logs.push(msg.to_string())
        })
        .unwrap();

        assert!(logs.iter().any(|l| l.contains("unchanged")));
    }

    // ---- End-to-end: packed backup → restore to exact size ----

    #[test]
    fn test_packed_backup_restore_round_trip() {
        let image = make_two_group_image_with_inodes();
        let block_size = 4096usize;
        let inode_size = 256;

        // Remember original data at block 72 (will be relocated)
        let original_data_72 = image[72 * block_size..(73) * block_size].to_vec();

        // Step 1: Create packed backup
        let cursor = Cursor::new(image);
        let (mut reader, info) = CompactExtReader::new(cursor, 0).unwrap();
        assert!(info.compacted_size < info.original_size, "should be packed");

        let mut packed = Vec::new();
        reader.read_to_end(&mut packed).unwrap();
        assert_eq!(packed.len(), info.compacted_size as usize);

        // Step 2: "Restore" — write packed image to a target partition
        // Target is exactly the packed size
        let mut target = packed.clone();

        // Step 3: Resize (should be no-op since SB already matches)
        let mut cursor = Cursor::new(&mut target[..]);
        let mut logs = Vec::new();
        resize_ext_in_place(&mut cursor, 0, info.compacted_size, &mut |msg| {
            logs.push(msg.to_string())
        })
        .unwrap();
        assert!(
            logs.iter().any(|l| l.contains("unchanged")),
            "resize should be no-op for exact-fit"
        );

        // Step 4: Verify the restored image
        // Superblock is valid
        let magic = u16::from_le_bytes([target[1024 + 0x38], target[1024 + 0x39]]);
        assert_eq!(magic, EXT_MAGIC);

        // Block count matches packed size
        let blocks = le32(&target, 1024 + 0x04) as u64;
        assert_eq!(blocks * block_size as u64, info.compacted_size);

        // Inode 12's data is accessible at its relocated block
        let file_inode_off = 4 * block_size + 11 * inode_size;
        let data_block = le32(&target, file_inode_off + 0x28) as u64;
        assert!(data_block < 64, "block should be in group 0");

        let data_start = data_block as usize * block_size;
        assert_eq!(
            &target[data_start..data_start + block_size],
            &original_data_72,
            "file data should match original"
        );
    }

    #[test]
    fn test_packed_backup_restore_to_larger_partition() {
        let image = make_two_group_image_with_inodes();
        let block_size = 4096usize;

        // Step 1: Create packed backup
        let cursor = Cursor::new(image);
        let (mut reader, info) = CompactExtReader::new(cursor, 0).unwrap();

        let mut packed = Vec::new();
        reader.read_to_end(&mut packed).unwrap();

        // Step 2: "Restore" to a larger partition (2x size)
        let target_size = info.compacted_size as usize * 2;
        let mut target = packed.clone();
        target.resize(target_size, 0); // zero-fill the rest

        // Step 3: Resize to match larger partition
        let mut cursor = Cursor::new(&mut target[..]);
        let mut logs = Vec::new();
        resize_ext_in_place(&mut cursor, 0, target_size as u64, &mut |msg| {
            logs.push(msg.to_string())
        })
        .unwrap();
        assert!(
            logs.iter().any(|l| l.contains("added")),
            "should grow by adding a block group: {logs:?}"
        );

        // Verify superblock reflects the larger size
        let new_blocks = le32(&target, 1024 + 0x04) as u64;
        assert_eq!(new_blocks, target_size as u64 / block_size as u64);

        // Free blocks should include the additional space
        let free = le32(&target, 1024 + 0x0C) as u64;
        assert!(free > 0, "should have free blocks from the extra space");
    }

    // ---- Editing tests ----

    /// Create a minimal ext2 image suitable for editing tests.
    /// Layout (4096-byte blocks):
    ///   Block 0: boot sector + superblock (at offset 1024)
    ///   Block 1: GDT
    ///   Block 2: block bitmap
    ///   Block 3: inode bitmap
    ///   Block 4-19: inode table (16 blocks for inodes_per_group=256, inode_size=256)
    ///   Block 20: root directory data
    ///   Blocks 21+: free for allocation
    fn make_editable_ext2_image() -> Cursor<Vec<u8>> {
        let block_size = 4096usize;
        let total_blocks = 256u32; // small image
        let blocks_per_group = 256u32;
        let inodes_per_group = 256u32;
        let inode_size = 256u16;
        let total_inodes = 256u32;
        // Metadata blocks: 0(boot+sb), 1(gdt), 2(block_bm), 3(inode_bm),
        //                   4-19(inode table = 256*256/4096 = 16 blocks), 20(root dir) = 21 blocks
        let inode_table_blocks = (inodes_per_group as usize * inode_size as usize) / block_size;
        let metadata_blocks = 4 + inode_table_blocks + 1; // +1 for root dir block
        let free_blocks = total_blocks - metadata_blocks as u32;

        let mut image = vec![0u8; total_blocks as usize * block_size];

        // ---- Superblock at offset 1024 ----
        let sb_off = 1024;
        // s_inodes_count
        image[sb_off + 0x00..sb_off + 0x04].copy_from_slice(&total_inodes.to_le_bytes());
        // s_blocks_count_lo
        image[sb_off + 0x04..sb_off + 0x08].copy_from_slice(&total_blocks.to_le_bytes());
        // s_free_blocks_count
        image[sb_off + 0x0C..sb_off + 0x10].copy_from_slice(&free_blocks.to_le_bytes());
        // s_free_inodes_count (all except inode 1=bad blocks and 2=root = 254 free)
        let free_inodes = total_inodes - 2; // inodes 1,2 used (11 reserved but we only mark 2)
        image[sb_off + 0x10..sb_off + 0x14].copy_from_slice(&free_inodes.to_le_bytes());
        // s_first_data_block = 0 (4K blocks)
        image[sb_off + 0x14..sb_off + 0x18].copy_from_slice(&0u32.to_le_bytes());
        // s_log_block_size = 2 (4096)
        image[sb_off + 0x18..sb_off + 0x1C].copy_from_slice(&2u32.to_le_bytes());
        // s_blocks_per_group
        image[sb_off + 0x20..sb_off + 0x24].copy_from_slice(&blocks_per_group.to_le_bytes());
        // s_inodes_per_group
        image[sb_off + 0x28..sb_off + 0x2C].copy_from_slice(&inodes_per_group.to_le_bytes());
        // s_magic
        image[sb_off + 0x38..sb_off + 0x3A].copy_from_slice(&EXT_MAGIC.to_le_bytes());
        // s_inode_size
        image[sb_off + 0x58..sb_off + 0x5A].copy_from_slice(&inode_size.to_le_bytes());
        // s_volume_name
        image[sb_off + 0x78..sb_off + 0x82].copy_from_slice(b"EditTest\0\0");

        // ---- GDT at block 1 ----
        let gdt_off = block_size;
        image[gdt_off + 0x00..gdt_off + 0x04].copy_from_slice(&2u32.to_le_bytes()); // block_bitmap = 2
        image[gdt_off + 0x04..gdt_off + 0x08].copy_from_slice(&3u32.to_le_bytes()); // inode_bitmap = 3
        image[gdt_off + 0x08..gdt_off + 0x0C].copy_from_slice(&4u32.to_le_bytes()); // inode_table = 4
        image[gdt_off + 0x0C..gdt_off + 0x0E].copy_from_slice(&(free_blocks as u16).to_le_bytes()); // bg_free_blocks_count
        image[gdt_off + 0x0E..gdt_off + 0x10].copy_from_slice(&(free_inodes as u16).to_le_bytes()); // bg_free_inodes_count

        // ---- Block bitmap at block 2 ----
        // Mark blocks 0-20 as used (21 blocks: metadata + root dir)
        let bm_off = 2 * block_size;
        // 21 bits = 2 full bytes (0xFF, 0xFF) + 5 bits in byte 2
        image[bm_off] = 0xFF; // blocks 0-7
        image[bm_off + 1] = 0xFF; // blocks 8-15
        image[bm_off + 2] = 0x1F; // blocks 16-20 (bits 0-4)

        // ---- Inode bitmap at block 3 ----
        // Mark inodes 1 and 2 as used (1-based, so bits 0 and 1)
        let ibm_off = 3 * block_size;
        image[ibm_off] = 0x03; // bits 0,1 set

        // ---- Root inode (inode 2, index 1) at block 4 + 1*256 ----
        let root_off = 4 * block_size + 256;
        // i_mode = 0o040755 (directory)
        image[root_off + 0x00..root_off + 0x02].copy_from_slice(&(0o040755u16).to_le_bytes());
        // i_size = 4096 (one block)
        image[root_off + 0x04..root_off + 0x08].copy_from_slice(&(block_size as u32).to_le_bytes());
        // i_mtime
        image[root_off + 0x10..root_off + 0x14].copy_from_slice(&1700000000u32.to_le_bytes());
        // i_links_count = 2 (self + parent)
        image[root_off + 0x1A..root_off + 0x1C].copy_from_slice(&2u16.to_le_bytes());
        // i_block[0] = block 20 (root dir data)
        image[root_off + 0x28..root_off + 0x2C].copy_from_slice(&20u32.to_le_bytes());

        // ---- Root directory data at block 20 ----
        let dir_off = 20 * block_size;
        // . entry: inode=2, rec_len=12, name_len=1, file_type=FT_DIR
        image[dir_off..dir_off + 4].copy_from_slice(&2u32.to_le_bytes());
        image[dir_off + 4..dir_off + 6].copy_from_slice(&12u16.to_le_bytes());
        image[dir_off + 6] = 1;
        image[dir_off + 7] = FT_DIR;
        image[dir_off + 8] = b'.';

        // .. entry: inode=2, rec_len=rest_of_block, name_len=2, file_type=FT_DIR
        let dotdot_off = dir_off + 12;
        let dotdot_rec_len = (block_size - 12) as u16;
        image[dotdot_off..dotdot_off + 4].copy_from_slice(&2u32.to_le_bytes());
        image[dotdot_off + 4..dotdot_off + 6].copy_from_slice(&dotdot_rec_len.to_le_bytes());
        image[dotdot_off + 6] = 2;
        image[dotdot_off + 7] = FT_DIR;
        image[dotdot_off + 8] = b'.';
        image[dotdot_off + 9] = b'.';

        Cursor::new(image)
    }

    #[test]
    fn test_ext_editable_open() {
        let mut img = make_editable_ext2_image();
        let mut fs = ExtFilesystem::open(&mut img, 0).unwrap();
        let root = fs.root().unwrap();
        assert!(root.is_directory());

        // Root should be empty (only . and ..)
        let entries = fs.list_directory(&root).unwrap();
        assert!(entries.is_empty(), "root should have no user entries");
    }

    #[test]
    fn test_ext_create_file_and_read_back() {
        let mut img = make_editable_ext2_image();
        let mut fs = ExtFilesystem::open(&mut img, 0).unwrap();
        let root = fs.root().unwrap();

        let test_data = b"Hello, ext2 world!";
        let mut reader = Cursor::new(test_data.to_vec());
        let file = fs
            .create_file(
                &root,
                "hello.txt",
                &mut reader,
                test_data.len() as u64,
                &CreateFileOptions::default(),
            )
            .unwrap();

        assert_eq!(file.name, "hello.txt");
        assert_eq!(file.size, test_data.len() as u64);

        // List directory — should have 1 entry
        let entries = fs.list_directory(&root).unwrap();
        assert_eq!(entries.len(), 1);
        assert_eq!(entries[0].name, "hello.txt");

        // Read file back
        let data = fs.read_file(&entries[0], usize::MAX).unwrap();
        assert_eq!(&data[..test_data.len()], test_data);
    }

    #[test]
    fn test_ext_rename_preserves_inode_and_content() {
        let mut img = make_editable_ext2_image();
        let mut fs = ExtFilesystem::open(&mut img, 0).unwrap();
        let root = fs.root().unwrap();

        let test_data = b"rename me on ext2";
        let mut reader = Cursor::new(test_data.to_vec());
        let file = fs
            .create_file(
                &root,
                "before.txt",
                &mut reader,
                test_data.len() as u64,
                &CreateFileOptions::default(),
            )
            .unwrap();
        let original_inode = file.location;

        fs.rename(&root, &file, "after.txt").unwrap();

        let entries = fs.list_directory(&root).unwrap();
        assert!(
            !entries.iter().any(|e| e.name == "before.txt"),
            "old name should be gone"
        );
        let renamed = entries
            .iter()
            .find(|e| e.name == "after.txt")
            .expect("new name should be listed");

        // Identity (inode number) preserved.
        assert_eq!(renamed.location, original_inode);

        // Content preserved.
        let data = fs.read_file(renamed, usize::MAX).unwrap();
        assert_eq!(&data[..test_data.len()], test_data);
    }

    #[test]
    fn test_ext_create_empty_file() {
        let mut img = make_editable_ext2_image();
        let mut fs = ExtFilesystem::open(&mut img, 0).unwrap();
        let root = fs.root().unwrap();

        let mut reader = Cursor::new(Vec::new());
        let file = fs
            .create_file(
                &root,
                "empty.txt",
                &mut reader,
                0,
                &CreateFileOptions::default(),
            )
            .unwrap();

        assert_eq!(file.size, 0);

        let entries = fs.list_directory(&root).unwrap();
        assert_eq!(entries.len(), 1);
    }

    #[test]
    fn test_ext_create_directory() {
        let mut img = make_editable_ext2_image();
        let mut fs = ExtFilesystem::open(&mut img, 0).unwrap();
        let root = fs.root().unwrap();

        let dir = fs
            .create_directory(&root, "subdir", &CreateDirectoryOptions::default())
            .unwrap();

        assert_eq!(dir.name, "subdir");
        assert!(dir.is_directory());

        // List root — should have the directory
        let entries = fs.list_directory(&root).unwrap();
        assert_eq!(entries.len(), 1);
        assert!(entries[0].is_directory());

        // List the new directory — should be empty
        let sub_entries = fs.list_directory(&entries[0]).unwrap();
        assert!(sub_entries.is_empty());
    }

    #[test]
    fn test_ext_delete_file() {
        let mut img = make_editable_ext2_image();
        let mut fs = ExtFilesystem::open(&mut img, 0).unwrap();
        let root = fs.root().unwrap();

        let free_before = fs.free_space().unwrap();

        // Create a file
        let test_data = b"delete me";
        let mut reader = Cursor::new(test_data.to_vec());
        fs.create_file(
            &root,
            "temp.txt",
            &mut reader,
            test_data.len() as u64,
            &CreateFileOptions::default(),
        )
        .unwrap();

        let entries = fs.list_directory(&root).unwrap();
        assert_eq!(entries.len(), 1);

        let free_after_create = fs.free_space().unwrap();
        assert!(free_after_create < free_before);

        // Delete it
        fs.delete_entry(&root, &entries[0]).unwrap();

        let entries = fs.list_directory(&root).unwrap();
        assert!(entries.is_empty());

        let free_after_delete = fs.free_space().unwrap();
        assert!(free_after_delete > free_after_create);
    }

    #[test]
    fn test_ext_delete_empty_directory() {
        let mut img = make_editable_ext2_image();
        let mut fs = ExtFilesystem::open(&mut img, 0).unwrap();
        let root = fs.root().unwrap();

        fs.create_directory(&root, "emptydir", &CreateDirectoryOptions::default())
            .unwrap();

        let entries = fs.list_directory(&root).unwrap();
        assert_eq!(entries.len(), 1);

        fs.delete_entry(&root, &entries[0]).unwrap();

        let entries = fs.list_directory(&root).unwrap();
        assert!(entries.is_empty());
    }

    #[test]
    fn test_ext_delete_nonempty_dir_fails() {
        let mut img = make_editable_ext2_image();
        let mut fs = ExtFilesystem::open(&mut img, 0).unwrap();
        let root = fs.root().unwrap();

        let dir = fs
            .create_directory(&root, "mydir", &CreateDirectoryOptions::default())
            .unwrap();

        // Create a file inside the directory
        let test_data = b"inside";
        let mut reader = Cursor::new(test_data.to_vec());
        fs.create_file(
            &dir,
            "inner.txt",
            &mut reader,
            test_data.len() as u64,
            &CreateFileOptions::default(),
        )
        .unwrap();

        // Trying to delete non-empty dir should fail
        let entries = fs.list_directory(&root).unwrap();
        let result = fs.delete_entry(&root, &entries[0]);
        assert!(result.is_err());
    }

    #[test]
    fn test_ext_delete_recursive() {
        let mut img = make_editable_ext2_image();
        let mut fs = ExtFilesystem::open(&mut img, 0).unwrap();
        let root = fs.root().unwrap();

        let dir = fs
            .create_directory(&root, "mydir", &CreateDirectoryOptions::default())
            .unwrap();

        let test_data = b"inside";
        let mut reader = Cursor::new(test_data.to_vec());
        fs.create_file(
            &dir,
            "inner.txt",
            &mut reader,
            test_data.len() as u64,
            &CreateFileOptions::default(),
        )
        .unwrap();

        // Recursive delete should work
        let entries = fs.list_directory(&root).unwrap();
        fs.delete_recursive(&root, &entries[0]).unwrap();

        let entries = fs.list_directory(&root).unwrap();
        assert!(entries.is_empty());
    }

    #[test]
    fn test_ext_duplicate_name_fails() {
        let mut img = make_editable_ext2_image();
        let mut fs = ExtFilesystem::open(&mut img, 0).unwrap();
        let root = fs.root().unwrap();

        let test_data = b"first";
        let mut reader = Cursor::new(test_data.to_vec());
        fs.create_file(
            &root,
            "dup.txt",
            &mut reader,
            test_data.len() as u64,
            &CreateFileOptions::default(),
        )
        .unwrap();

        // Second file with same name should fail
        let mut reader2 = Cursor::new(b"second".to_vec());
        let result = fs.create_file(
            &root,
            "dup.txt",
            &mut reader2,
            6,
            &CreateFileOptions::default(),
        );
        assert!(result.is_err());
    }

    #[test]
    fn test_ext_name_validation() {
        let mut img = make_editable_ext2_image();
        let mut fs = ExtFilesystem::open(&mut img, 0).unwrap();
        let root = fs.root().unwrap();

        // Empty name
        let result = fs.create_directory(&root, "", &CreateDirectoryOptions::default());
        assert!(result.is_err());

        // Name with /
        let result = fs.create_directory(&root, "a/b", &CreateDirectoryOptions::default());
        assert!(result.is_err());

        // Name with NUL
        let result = fs.create_directory(&root, "a\0b", &CreateDirectoryOptions::default());
        assert!(result.is_err());

        // "." and ".."
        let result = fs.create_directory(&root, ".", &CreateDirectoryOptions::default());
        assert!(result.is_err());
        let result = fs.create_directory(&root, "..", &CreateDirectoryOptions::default());
        assert!(result.is_err());

        // Too long (> 255 bytes)
        let long_name = "x".repeat(256);
        let result = fs.create_directory(&root, &long_name, &CreateDirectoryOptions::default());
        assert!(result.is_err());
    }

    #[test]
    fn test_ext_free_space() {
        let mut img = make_editable_ext2_image();
        let mut fs = ExtFilesystem::open(&mut img, 0).unwrap();

        let free1 = fs.free_space().unwrap();
        assert!(free1 > 0);

        let root = fs.root().unwrap();
        let test_data = b"some data";
        let mut reader = Cursor::new(test_data.to_vec());
        fs.create_file(
            &root,
            "test.txt",
            &mut reader,
            test_data.len() as u64,
            &CreateFileOptions::default(),
        )
        .unwrap();

        let free2 = fs.free_space().unwrap();
        // Should have used at least 1 block (4096) for data + 1 for inode overhead
        assert!(free2 < free1);
        assert!(free1 - free2 >= 4096);
    }

    #[test]
    fn test_ext_set_permissions() {
        let mut img = make_editable_ext2_image();
        let mut fs = ExtFilesystem::open(&mut img, 0).unwrap();
        let root = fs.root().unwrap();

        let test_data = b"perm test";
        let mut reader = Cursor::new(test_data.to_vec());
        fs.create_file(
            &root,
            "perm.txt",
            &mut reader,
            test_data.len() as u64,
            &CreateFileOptions::default(),
        )
        .unwrap();

        let entries = fs.list_directory(&root).unwrap();
        let file = &entries[0];

        // Set permissions to 0o755
        fs.set_permissions(file, 0o755).unwrap();

        // Re-read the inode to verify
        let inode = fs.read_inode(file.location as u32).unwrap();
        assert_eq!(inode.mode & 0o7777, 0o755);
        // File type bits should be preserved
        assert_eq!(inode.mode & 0o170000, 0o100000); // S_IFREG
    }

    #[test]
    fn test_ext_multiple_files() {
        let mut img = make_editable_ext2_image();
        let mut fs = ExtFilesystem::open(&mut img, 0).unwrap();
        let root = fs.root().unwrap();

        // Create multiple files
        for i in 0..5 {
            let name = format!("file{i}.txt");
            let data = format!("content {i}");
            let mut reader = Cursor::new(data.as_bytes().to_vec());
            fs.create_file(
                &root,
                &name,
                &mut reader,
                data.len() as u64,
                &CreateFileOptions::default(),
            )
            .unwrap();
        }

        let entries = fs.list_directory(&root).unwrap();
        assert_eq!(entries.len(), 5);

        // Delete the middle file
        let to_delete = entries
            .iter()
            .find(|e| e.name == "file2.txt")
            .unwrap()
            .clone();
        fs.delete_entry(&root, &to_delete).unwrap();

        let entries = fs.list_directory(&root).unwrap();
        assert_eq!(entries.len(), 4);
        assert!(!entries.iter().any(|e| e.name == "file2.txt"));
    }
}
