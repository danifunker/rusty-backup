use byteorder::{LittleEndian, ReadBytesExt};
use serde::Serialize;
use std::collections::HashSet;
use std::io::{Cursor, Read, Seek, SeekFrom};

use crate::PartitionError;

const MBR_SIGNATURE: u16 = 0xAA55;
const PARTITION_TABLE_OFFSET: usize = 446;
const PARTITION_ENTRY_SIZE: usize = 16;

/// CHS (Cylinder-Head-Sector) address extracted from MBR partition entry.
#[derive(Debug, Clone, Copy, Serialize)]
pub struct ChsAddress {
    pub head: u8,
    pub sector: u8,    // bits 0-5 only (6 bits)
    pub cylinder: u16, // 10 bits: 2 high bits from sector byte + 8 bits from cylinder byte
}

impl ChsAddress {
    fn parse(bytes: &[u8; 3]) -> Self {
        let head = bytes[0];
        let sector = bytes[1] & 0x3F;
        let cylinder = ((bytes[1] as u16 & 0xC0) << 2) | bytes[2] as u16;
        Self {
            head,
            sector,
            cylinder,
        }
    }
}

/// A single MBR partition table entry.
#[derive(Debug, Clone, Serialize)]
pub struct MbrPartitionEntry {
    pub bootable: bool,
    pub partition_type: u8,
    pub start_lba: u32,
    pub total_sectors: u32,
    pub chs_start: ChsAddress,
    pub chs_end: ChsAddress,
}

impl MbrPartitionEntry {
    fn parse(data: &[u8; PARTITION_ENTRY_SIZE]) -> Self {
        let bootable = data[0] == 0x80;
        let chs_start = ChsAddress::parse(&[data[1], data[2], data[3]]);
        let partition_type = data[4];
        let chs_end = ChsAddress::parse(&[data[5], data[6], data[7]]);

        let mut cursor = Cursor::new(&data[8..16]);
        let start_lba = cursor.read_u32::<LittleEndian>().unwrap();
        let total_sectors = cursor.read_u32::<LittleEndian>().unwrap();

        Self {
            bootable,
            partition_type,
            start_lba,
            total_sectors,
            chs_start,
            chs_end,
        }
    }

    pub fn is_empty(&self) -> bool {
        self.partition_type == 0x00 && self.start_lba == 0 && self.total_sectors == 0
    }

    /// Check if this entry is an extended partition container (CHS, LBA, or Linux).
    pub fn is_extended(&self) -> bool {
        matches!(self.partition_type, 0x05 | 0x0F | 0x85)
    }

    pub fn size_bytes(&self) -> u64 {
        self.total_sectors as u64 * 512
    }

    pub fn partition_type_name(&self) -> &'static str {
        match self.partition_type {
            0x00 => "Empty",
            0x01 => "FAT12",
            0x04 => "FAT16 (<32MB)",
            0x05 => "Extended",
            0x06 => "FAT16 (>32MB)",
            0x07 => "NTFS/HPFS/exFAT",
            0x0B => "FAT32 (CHS)",
            0x0C => "FAT32 (LBA)",
            0x0E => "FAT16 (LBA)",
            0x0F => "Extended (LBA)",
            0x11 => "Hidden FAT12",
            0x14 => "Hidden FAT16 (<32MB)",
            0x16 => "Hidden FAT16 (>32MB)",
            // Hidden NTFS by definition; isohybrid images (xorriso) give their ISO 9660 this byte.
            0x17 => "Hidden NTFS / ISO 9660",
            0x1B => "Hidden FAT32 (CHS)",
            0x1C => "Hidden FAT32 (LBA)",
            0x1E => "Hidden FAT16 (LBA)",
            0x27 => "Windows RE",
            0x41 => "PReP boot",
            0x42 => "Dynamic Disk",
            0x4D..=0x4F => "QNX 4",
            0x82 => "Linux swap / Solaris x86",
            0x83 => "Linux",
            0x85 => "Linux Extended",
            0x8E => "Linux LVM",
            0x96 => "CHRP ISO-9660",
            0xA5 => "FreeBSD",
            0xA6 => "OpenBSD",
            0xAF => "HFS/HFS+",
            0xB1..=0xB4 => "QNX 6 Power-Safe",
            0xBF => "Solaris x86",
            0xEB => "BeOS BFS",
            0xEE => "GPT Protective",
            0xEF => "EFI System",
            0xFD => "Linux RAID",
            _ => "Unknown",
        }
    }
}

/// Parsed MBR (Master Boot Record).
#[derive(Debug, Clone, Serialize)]
pub struct Mbr {
    pub disk_signature: u32,
    pub entries: [MbrPartitionEntry; 4],
    /// Logical partitions found by following the EBR chain of any extended
    /// partition entry. Populated after initial parse by `parse_ebr_chain()`.
    /// LBA values are absolute (already adjusted from EBR-relative offsets).
    #[serde(default, skip_serializing_if = "Vec::is_empty")]
    pub logical_partitions: Vec<MbrPartitionEntry>,
    /// An ICON / LEXICON hard disk: types 07 / 08 / 09 are QNX 2 partitions 1-3.
    #[serde(default, skip_serializing_if = "std::ops::Not::not")]
    pub icon_qnx2: bool,
    /// Bit `i` set: entry `i` of an ICON disk has never been formatted (its first sectors are zero).
    #[serde(skip)]
    pub icon_blank: u8,
}

impl Mbr {
    /// Parse an MBR from exactly 512 bytes.
    pub fn parse(data: &[u8; 512]) -> Result<Self, PartitionError> {
        // Validate boot signature at bytes 510-511
        let mut sig_cursor = Cursor::new(&data[510..512]);
        let signature = sig_cursor.read_u16::<LittleEndian>().unwrap();
        if signature != MBR_SIGNATURE {
            return Err(PartitionError::InvalidMbr(format!(
                "invalid boot signature: expected 0xAA55, got {:#06X}",
                signature
            )));
        }

        // Read disk signature at offset 440
        let mut ds_cursor = Cursor::new(&data[440..444]);
        let disk_signature = ds_cursor.read_u32::<LittleEndian>().unwrap();

        // Parse 4 partition entries starting at offset 446
        let entries: [MbrPartitionEntry; 4] = std::array::from_fn(|i| {
            let offset = PARTITION_TABLE_OFFSET + i * PARTITION_ENTRY_SIZE;
            let entry_data: [u8; PARTITION_ENTRY_SIZE] = data
                [offset..offset + PARTITION_ENTRY_SIZE]
                .try_into()
                .unwrap();
            MbrPartitionEntry::parse(&entry_data)
        });

        Ok(Self {
            disk_signature,
            entries,
            logical_partitions: Vec::new(),
            icon_qnx2: false,
            icon_blank: 0,
        })
    }

    /// Check if this MBR is a GPT protective MBR.
    pub fn is_protective_gpt(&self) -> bool {
        let non_empty: Vec<_> = self.entries.iter().filter(|e| !e.is_empty()).collect();
        non_empty.len() == 1 && non_empty[0].partition_type == 0xEE
    }

    /// Return only non-empty partition entries.
    pub fn active_entries(&self) -> Vec<&MbrPartitionEntry> {
        self.entries.iter().filter(|e| !e.is_empty()).collect()
    }
}

/// Maximum number of logical partitions to prevent infinite loops on corrupted data.
const MAX_LOGICAL_PARTITIONS: usize = 64;

/// Parse the Extended Boot Record (EBR) chain starting at `extended_start_lba`.
///
/// Each EBR is a 512-byte MBR-like structure at the start of an extended partition
/// region. It uses only the first two of the four partition table entries:
/// - Entry 0: describes the logical partition (start LBA relative to this EBR)
/// - Entry 1: link to the next EBR (start LBA relative to the extended container)
///
/// The chain ends when the link entry is empty or we revisit an LBA.
/// Returns logical partition entries with absolute LBA addresses.
pub fn parse_ebr_chain(
    reader: &mut (impl Read + Seek),
    extended_start_lba: u32,
) -> Result<Vec<MbrPartitionEntry>, PartitionError> {
    let mut logical_partitions = Vec::new();
    for (ebr_lba, ebr) in ebr_chain_sectors(reader, extended_start_lba)? {
        // Entry 0's start_lba is relative to its EBR; one past 2 TiB ends the chain.
        let mut logical = ebr_entry(&ebr, 0);
        if !logical.is_empty() {
            let Some(start) = logical.start_lba.checked_add(ebr_lba) else {
                break;
            };
            logical.start_lba = start;
            logical_partitions.push(logical);
        }
    }
    Ok(logical_partitions)
}

/// The EBR sectors of an extended partition with their absolute LBAs, in chain order.
pub fn ebr_chain_sectors(
    reader: &mut (impl Read + Seek),
    extended_start_lba: u32,
) -> Result<Vec<(u32, [u8; 512])>, PartitionError> {
    let mut sectors = Vec::new();
    let mut visited = HashSet::new();
    let mut lba = extended_start_lba;
    while sectors.len() < MAX_LOGICAL_PARTITIONS && visited.insert(lba) {
        reader
            .seek(SeekFrom::Start(u64::from(lba) * 512))
            .map_err(PartitionError::Io)?;
        let mut ebr = [0u8; 512];
        // An unreadable or unsigned sector ends the chain.
        if reader.read_exact(&mut ebr).is_err() || ebr[510..] != MBR_SIGNATURE.to_le_bytes() {
            break;
        }
        // Entry 1's start_lba is relative to the extended container.
        let link = ebr_entry(&ebr, 1);
        sectors.push((lba, ebr));
        match extended_start_lba.checked_add(link.start_lba) {
            Some(next) if !link.is_empty() => lba = next,
            _ => break,
        }
    }
    Ok(sectors)
}

fn ebr_entry(ebr: &[u8; 512], slot: usize) -> MbrPartitionEntry {
    let mut raw = [0u8; PARTITION_ENTRY_SIZE];
    let at = PARTITION_TABLE_OFFSET + slot * PARTITION_ENTRY_SIZE;
    raw.copy_from_slice(&ebr[at..at + PARTITION_ENTRY_SIZE]);
    MbrPartitionEntry::parse(&raw)
}

use crate::PartitionSizeOverride;

/// Zero every primary entry that the backup did not carry and that the new
/// layout now runs over, returning their indices. An entry left alone is one
/// the layout does not touch (a subset restored onto its original disk).
pub fn clear_orphan_entries_overlapping(
    mbr: &mut [u8; 512],
    overrides: &[PartitionSizeOverride],
) -> Vec<usize> {
    let placed: Vec<(u64, u64)> = overrides
        .iter()
        .filter(|ps| ps.index <= 3)
        .map(|ps| {
            let start = ps.effective_start_lba();
            (start, start + ps.export_size / 512)
        })
        .collect();
    let mut cleared = Vec::new();
    for index in 0..4 {
        if overrides.iter().any(|ps| ps.index == index) {
            continue;
        }
        let off = PARTITION_TABLE_OFFSET + index * PARTITION_ENTRY_SIZE;
        let entry = &mbr[off..off + PARTITION_ENTRY_SIZE];
        if entry[4] == 0 {
            continue;
        }
        let start = u32::from_le_bytes([entry[8], entry[9], entry[10], entry[11]]) as u64;
        let end = start + u32::from_le_bytes([entry[12], entry[13], entry[14], entry[15]]) as u64;
        if placed.iter().any(|&(s, e)| start < e && s < end) {
            mbr[off..off + PARTITION_ENTRY_SIZE].fill(0);
            cleared.push(index);
        }
    }
    cleared
}

/// Patch MBR partition table entries with new start_lba, total_sectors, and
/// optionally CHS values.
///
/// The MBR has 4 partition entries starting at byte 446, each 16 bytes.
/// This function updates:
///   - Bytes 8-11: start_lba (if `new_start_lba` is set)
///   - Bytes 12-15: total_sectors (always, from `export_size`)
///   - Bytes 1-3, 5-7: CHS start/end (if `heads > 0`)
///
/// Used by: VHD export (size changes only), restore (size + alignment changes).
pub fn patch_mbr_entries(
    mbr: &mut [u8; 512],
    overrides: &[PartitionSizeOverride],
) -> Result<(), PartitionError> {
    // All or nothing: a refused override must not leave the earlier ones half-written.
    let mut work = *mbr;
    patch_entries_into(&mut work, overrides)?;
    *mbr = work;
    Ok(())
}

fn patch_entries_into(
    mbr: &mut [u8; 512],
    overrides: &[PartitionSizeOverride],
) -> Result<(), PartitionError> {
    for ps in overrides {
        // Primary partitions are entries 0-3 in the MBR
        if ps.index > 3 {
            continue; // Logical partitions are in EBRs, not the MBR
        }

        let entry_offset = PARTITION_TABLE_OFFSET + ps.index * PARTITION_ENTRY_SIZE;
        if entry_offset + PARTITION_ENTRY_SIZE > 512 {
            continue;
        }

        // Read current start_lba to verify we're patching the right entry
        let current_start_lba = u32::from_le_bytes([
            mbr[entry_offset + 8],
            mbr[entry_offset + 9],
            mbr[entry_offset + 10],
            mbr[entry_offset + 11],
        ]);

        if current_start_lba as u64 != ps.start_lba {
            continue; // Safety check: don't patch if start LBA doesn't match
        }

        // An MBR entry is two u32 sector counts; refuse rather than wrap past 2 TiB.
        let effective_start = u32::try_from(ps.effective_start_lba()).map_err(|_| {
            PartitionError::InvalidMbr(format!(
                "partition {} would start at sector {}, past what an MBR can address",
                ps.index + 1,
                ps.effective_start_lba()
            ))
        })?;
        let new_sectors = u32::try_from(ps.export_size / 512).map_err(|_| {
            PartitionError::InvalidMbr(format!(
                "partition {} would be {} bytes, more than an MBR entry can hold (2 TiB)",
                ps.index + 1,
                ps.export_size
            ))
        })?;

        // Patch start_lba if changed
        if ps.new_start_lba.is_some() {
            mbr[entry_offset + 8..entry_offset + 12]
                .copy_from_slice(&effective_start.to_le_bytes());
        }

        // Patch total_sectors
        mbr[entry_offset + 12..entry_offset + 16].copy_from_slice(&new_sectors.to_le_bytes());

        // Recompute CHS if geometry is specified
        if ps.heads > 0 && ps.sectors_per_track > 0 {
            let h = ps.heads as u32;
            let s = ps.sectors_per_track as u32;

            // CHS start
            let (sc, sh, ss) = lba_to_chs(effective_start, h, s);
            mbr[entry_offset + 1] = sh as u8;
            mbr[entry_offset + 2] = ((sc >> 2) & 0xC0) as u8 | (ss & 0x3F) as u8;
            mbr[entry_offset + 3] = sc as u8;

            // CHS end
            let end_lba = effective_start.saturating_add(new_sectors.saturating_sub(1));
            let (ec, eh, es) = lba_to_chs(end_lba, h, s);
            mbr[entry_offset + 5] = eh as u8;
            mbr[entry_offset + 6] = ((ec >> 2) & 0xC0) as u8 | (es & 0x3F) as u8;
            mbr[entry_offset + 7] = ec as u8;
        }
    }
    Ok(())
}

/// Convert an LBA address to CHS values using the given geometry.
/// Returns (cylinder, head, sector) where sector is 1-based.
/// For LBAs beyond CHS addressable range, returns (1023, heads-1, spt).
pub fn lba_to_chs(lba: u32, heads: u32, sectors_per_track: u32) -> (u32, u32, u32) {
    if heads == 0 || sectors_per_track == 0 {
        return (0, 0, 0);
    }
    let cylinder = lba / (heads * sectors_per_track);
    let temp = lba % (heads * sectors_per_track);
    let head = temp / sectors_per_track;
    let sector = (temp % sectors_per_track) + 1; // CHS sectors are 1-based

    if cylinder > 1023 {
        (1023, heads - 1, sectors_per_track)
    } else {
        (cylinder, head, sector)
    }
}

/// Info for a single logical partition, used to build an EBR chain.
pub struct LogicalPartitionInfo {
    /// Absolute start LBA of the logical partition data.
    pub start_lba: u32,
    /// Size of the logical partition in sectors.
    pub total_sectors: u32,
    /// MBR partition type byte (e.g. 0x06, 0x0B, 0x07).
    pub partition_type: u8,
}

/// Build an EBR (Extended Boot Record) chain for logical partitions inside
/// an extended container.
///
/// `extended_start_lba`: absolute LBA of the extended container.
/// `logical_partitions`: logical partitions sorted by start_lba.
///
/// Returns a list of `(byte_offset, ebr_sector)` pairs to write to disk.
///
/// EBR layout follows the standard convention:
/// - The first EBR sits at the extended container start.
/// - Each subsequent EBR sits one sector before its logical partition data.
/// - Entry 0 at offset 446: logical partition (start relative to this EBR)
/// - Entry 1 at offset 462: link to next EBR (start relative to extended container)
/// - Entries 2-3: unused (zeros)
/// - Bytes 510-511: 0x55AA signature
pub fn build_ebr_chain(
    extended_start_lba: u32,
    logical_partitions: &[LogicalPartitionInfo],
) -> Result<Vec<(u64, [u8; 512])>, PartitionError> {
    let bad = |what: &str, i: usize| {
        PartitionError::InvalidMbr(format!(
            "logical partition {} {what}, so its EBR cannot be placed",
            i + 5
        ))
    };
    let mut result = Vec::with_capacity(logical_partitions.len());

    for (i, lp) in logical_partitions.iter().enumerate() {
        let mut ebr = [0u8; 512];

        // First EBR is at the extended container start; subsequent EBRs are
        // one sector before their logical partition data.
        let ebr_lba = if i == 0 {
            extended_start_lba
        } else {
            lp.start_lba
                .checked_sub(1)
                .ok_or_else(|| bad("starts at sector 0", i))?
        };

        // Entry 0: the logical partition (start relative to this EBR)
        let e0_off = PARTITION_TABLE_OFFSET;
        ebr[e0_off + 4] = lp.partition_type;
        let rel_start = lp
            .start_lba
            .checked_sub(ebr_lba)
            .ok_or_else(|| bad("starts before the extended partition", i))?;
        ebr[e0_off + 8..e0_off + 12].copy_from_slice(&rel_start.to_le_bytes());
        ebr[e0_off + 12..e0_off + 16].copy_from_slice(&lp.total_sectors.to_le_bytes());

        // Entry 1: link to next EBR (relative to extended container start)
        if i + 1 < logical_partitions.len() {
            let next_lp = &logical_partitions[i + 1];
            let next_ebr_lba = next_lp
                .start_lba
                .checked_sub(1)
                .ok_or_else(|| bad("starts at sector 0", i + 1))?;
            let e1_off = PARTITION_TABLE_OFFSET + PARTITION_ENTRY_SIZE;
            ebr[e1_off + 4] = 0x05; // extended type for the link
            let next_rel = next_ebr_lba
                .checked_sub(extended_start_lba)
                .ok_or_else(|| bad("starts before the extended partition", i + 1))?;
            ebr[e1_off + 8..e1_off + 12].copy_from_slice(&next_rel.to_le_bytes());
            // Size of next EBR region = 1 (EBR sector) + next partition sectors
            let next_region_size = next_lp
                .total_sectors
                .checked_add(1)
                .ok_or_else(|| bad("is too large", i + 1))?;
            ebr[e1_off + 12..e1_off + 16].copy_from_slice(&next_region_size.to_le_bytes());
        }
        // Entry 1 is all zeros for the last partition (already zero-initialized)

        // Boot signature
        ebr[510] = 0x55;
        ebr[511] = 0xAA;

        result.push((ebr_lba as u64 * 512, ebr));
    }

    Ok(result)
}

/// Standard generic MBR bootstrap (84 bytes), occupying the boot-code area
/// (offsets 0..84) of sector 0. It does what every DOS/Windows MBR does:
/// relocate itself from 0000:7C00 to 0000:0600, scan the partition table for
/// the active (0x80) entry, load that partition's first sector (the VBR) to
/// 0000:7C00 via INT 13h LBA extensions (AH=42h), and chainload it with
/// DS:SI -> the active partition entry. On no active partition or a read
/// error it falls through to INT 18h / halt.
///
/// It is OS-independent (the OS-specific boot code lives in the partition's
/// VBR), so it's a faithful substitute for a disk's original MBR boot code.
/// Assembled with `llvm-mc` from this source and verified by disassembly:
///
/// ```text
///     .code16
/// _start:
///     cli
///     xor    %ax, %ax
///     mov    %ax, %ss
///     mov    $0x7c00, %sp
///     mov    %ax, %ds
///     mov    %ax, %es
///     sti
///     cld
///     mov    $0x7c00, %si
///     mov    $0x0600, %di
///     mov    $0x100, %cx          # 256 words = 512 bytes
///     rep movsw
///     ljmp   $0x0000, $0x061e     # -> reloc (0x600 + 0x1e)
/// reloc:
///     mov    $0x07be, %si         # relocated partition table (0x600+0x1be)
///     mov    $4, %cx
/// find_active:
///     cmpb   $0x80, (%si)
///     je     found
///     add    $0x10, %si
///     loop   find_active
///     int    $0x18                # no active partition
/// halt:
///     hlt
///     jmp    halt
/// found:
///     mov    %si, %bp             # bp -> active entry
///     pushl  $0                   # DAP[12]: LBA high = 0
///     pushl  8(%bp)               # DAP[8]:  LBA low (entry start LBA)
///     pushw  $0x0000              # DAP[6]:  dest segment
///     pushw  $0x7c00              # DAP[4]:  dest offset
///     pushw  $1                   # DAP[2]:  sector count
///     pushw  $0x0010              # DAP[0]:  size = 16
///     mov    %sp, %si             # ds:si -> DAP
///     mov    $0x42, %ah
///     int    $0x13                # dl = boot drive (from BIOS)
///     jc     halt
///     mov    %bp, %si             # ds:si -> partition entry
///     ljmp   $0x0000, $0x7c00     # chainload VBR
/// ```
pub const MBR_BOOT_CODE: [u8; 84] = [
    0xfa, 0x31, 0xc0, 0x8e, 0xd0, 0xbc, 0x00, 0x7c, 0x8e, 0xd8, 0x8e, 0xc0, 0xfb, 0xfc, 0xbe, 0x00,
    0x7c, 0xbf, 0x00, 0x06, 0xb9, 0x00, 0x01, 0xf3, 0xa5, 0xea, 0x1e, 0x06, 0x00, 0x00, 0xbe, 0xbe,
    0x07, 0xb9, 0x04, 0x00, 0x80, 0x3c, 0x80, 0x74, 0x0a, 0x83, 0xc6, 0x10, 0xe2, 0xf6, 0xcd, 0x18,
    0xf4, 0xeb, 0xfd, 0x89, 0xf5, 0x66, 0x6a, 0x00, 0x66, 0xff, 0x76, 0x08, 0x6a, 0x00, 0x68, 0x00,
    0x7c, 0x6a, 0x01, 0x6a, 0x10, 0x89, 0xe6, 0xb4, 0x42, 0xcd, 0x13, 0x72, 0xe3, 0x89, 0xee, 0xea,
    0x00, 0x7c, 0x00, 0x00,
];

/// Overlay [`MBR_BOOT_CODE`] into the boot-code area of a 512-byte sector,
/// leaving the disk signature (440..444) and partition table (446..510)
/// intact. Use after [`build_minimal_mbr`] to make the disk BIOS-bootable.
pub fn install_mbr_boot_code(sector: &mut [u8; 512]) {
    sector[..MBR_BOOT_CODE.len()].copy_from_slice(&MBR_BOOT_CODE);
}

/// Build a minimal MBR from scratch with the given partition entries.
///
/// Each entry is `(type_byte, start_lba, total_sectors, bootable)`.
/// Returns a valid 512-byte MBR with 0xAA55 signature and CHS values
/// computed from the given geometry.
pub fn build_minimal_mbr(
    disk_signature: u32,
    entries: &[(u8, u32, u32, bool)],
    heads: u16,
    sectors_per_track: u16,
) -> [u8; 512] {
    let mut mbr = [0u8; 512];

    // Disk signature at offset 440
    mbr[440..444].copy_from_slice(&disk_signature.to_le_bytes());

    // Partition entries (up to 4)
    for (i, &(type_byte, start_lba, total_sectors, bootable)) in entries.iter().take(4).enumerate()
    {
        let offset = PARTITION_TABLE_OFFSET + i * PARTITION_ENTRY_SIZE;

        // Bootable flag
        mbr[offset] = if bootable { 0x80 } else { 0x00 };

        // CHS start
        let (cyl_s, head_s, sec_s) = lba_to_chs(start_lba, heads as u32, sectors_per_track as u32);
        mbr[offset + 1] = head_s as u8;
        mbr[offset + 2] = (sec_s as u8 & 0x3F) | ((cyl_s >> 2) as u8 & 0xC0);
        mbr[offset + 3] = cyl_s as u8;

        // Partition type
        mbr[offset + 4] = type_byte;

        // CHS end
        let end_lba = start_lba.saturating_add(total_sectors).saturating_sub(1);
        let (cyl_e, head_e, sec_e) = lba_to_chs(end_lba, heads as u32, sectors_per_track as u32);
        mbr[offset + 5] = head_e as u8;
        mbr[offset + 6] = (sec_e as u8 & 0x3F) | ((cyl_e >> 2) as u8 & 0xC0);
        mbr[offset + 7] = cyl_e as u8;

        // Start LBA
        mbr[offset + 8..offset + 12].copy_from_slice(&start_lba.to_le_bytes());

        // Total sectors
        mbr[offset + 12..offset + 16].copy_from_slice(&total_sectors.to_le_bytes());
    }

    // MBR signature
    mbr[510] = 0x55;
    mbr[511] = 0xAA;

    mbr
}

/// The MBR type of a PReP boot partition, which RS/6000 and Power Series firmware loads.
pub const PREP_BOOT_TYPE: u8 = 0x41;

/// Sectors a cylinder of the MiSTer RS/6000 7248 core's IDE disk holds: 16 heads x 63.
const PREP_IDE_CYLINDER: u64 = 16 * 63;
/// IDENTIFY's cylinder field tops out here; past it the core's IDE disk is a fixed size.
const PREP_IDE_MAX_CYLINDERS: u64 = 16383;

/// The sectors the RS/6000 7248 core's IDE disk reports for an image of `disk` sectors, or `None`
/// past its 16,383 cylinders. It counts cylinders as `disk >> 10`, so OS/2 sees 1.6% less.
pub fn prep_ide_reported_sectors(disk: u64) -> Option<u64> {
    let cylinders = disk >> 10;
    (cylinders <= PREP_IDE_MAX_CYLINDERS).then_some(cylinders * PREP_IDE_CYLINDER)
}

/// The smallest image whose [`prep_ide_reported_sectors`] reaches `end` sectors, or `None` past
/// the core's 16,383 cylinders.
pub fn prep_ide_disk_sectors(end: u64) -> Option<u64> {
    let cylinders = end.div_ceil(PREP_IDE_CYLINDER);
    (cylinders <= PREP_IDE_MAX_CYLINDERS).then_some(cylinders << 10)
}

#[cfg(test)]
mod tests {
    use super::*;

    #[test]
    fn the_rs6k_cores_ide_disk_reports_whole_short_cylinders() {
        // The OS/2 Warp disk: a 339 MiB partition ending at sector 697,536.
        assert_eq!(prep_ide_reported_sectors(697_536), Some(681 * 1008));
        assert_eq!(prep_ide_disk_sectors(697_536), Some(708_608));
        assert_eq!(prep_ide_reported_sectors(708_608), Some(697_536));
        // 2 GiB, as the OS/2 installer partitioned it on this core.
        assert_eq!(prep_ide_reported_sectors(4_194_304), Some(4_128_768));
        // An image is never smaller than its end, and a smaller one never reaches it.
        for end in [1, 1007, 1008, 1009, 697_535, 4_128_769] {
            let disk = prep_ide_disk_sectors(end).unwrap();
            assert!(disk >= end && prep_ide_reported_sectors(disk).unwrap() >= end);
            assert!(
                prep_ide_reported_sectors(disk - 1024).unwrap_or(0) < end,
                "{end}"
            );
        }
        assert_eq!(prep_ide_reported_sectors(16_384 << 10), None);
        assert_eq!(prep_ide_disk_sectors(16_384 * 1008), None);
    }

    fn make_mbr_bytes(entries: &[(u8, u8, u32, u32)], signature: u16) -> [u8; 512] {
        let mut data = [0u8; 512];

        // Disk signature
        data[440..444].copy_from_slice(&0xDEADBEEFu32.to_le_bytes());

        // Partition entries
        for (i, (status, ptype, start_lba, sectors)) in entries.iter().enumerate() {
            let offset = PARTITION_TABLE_OFFSET + i * PARTITION_ENTRY_SIZE;
            data[offset] = *status; // bootable flag
                                    // CHS start (dummy: head=1, sector=1, cylinder=0)
            data[offset + 1] = 1;
            data[offset + 2] = 1;
            data[offset + 3] = 0;
            data[offset + 4] = *ptype; // partition type
                                       // CHS end (dummy)
            data[offset + 5] = 254;
            data[offset + 6] = 63;
            data[offset + 7] = 100;
            data[offset + 8..offset + 12].copy_from_slice(&start_lba.to_le_bytes());
            data[offset + 12..offset + 16].copy_from_slice(&sectors.to_le_bytes());
        }

        // Boot signature
        data[510..512].copy_from_slice(&signature.to_le_bytes());
        data
    }

    #[test]
    fn test_valid_mbr_single_fat32() {
        let data = make_mbr_bytes(&[(0x80, 0x0C, 2048, 1048576)], 0xAA55);
        let mbr = Mbr::parse(&data).unwrap();

        assert_eq!(mbr.disk_signature, 0xDEADBEEF);
        assert!(mbr.entries[0].bootable);
        assert_eq!(mbr.entries[0].partition_type, 0x0C);
        assert_eq!(mbr.entries[0].partition_type_name(), "FAT32 (LBA)");
        assert_eq!(mbr.entries[0].start_lba, 2048);
        assert_eq!(mbr.entries[0].total_sectors, 1048576);
        assert_eq!(mbr.entries[0].size_bytes(), 1048576 * 512);
        assert!(!mbr.entries[0].is_empty());
        assert!(mbr.entries[1].is_empty());
        assert!(mbr.entries[2].is_empty());
        assert!(mbr.entries[3].is_empty());
        assert!(!mbr.is_protective_gpt());
    }

    #[test]
    fn test_protective_gpt_mbr() {
        let data = make_mbr_bytes(&[(0x00, 0xEE, 1, 0xFFFFFFFF)], 0xAA55);
        let mbr = Mbr::parse(&data).unwrap();

        assert!(mbr.is_protective_gpt());
        assert_eq!(mbr.active_entries().len(), 1);
        assert_eq!(
            mbr.active_entries()[0].partition_type_name(),
            "GPT Protective"
        );
    }

    #[test]
    fn test_invalid_signature() {
        let data = make_mbr_bytes(&[], 0x0000);
        let result = Mbr::parse(&data);
        assert!(result.is_err());
        let err = result.unwrap_err();
        assert!(err.to_string().contains("invalid boot signature"));
    }

    #[test]
    fn test_empty_mbr() {
        let data = make_mbr_bytes(&[], 0xAA55);
        let mbr = Mbr::parse(&data).unwrap();

        assert!(mbr.active_entries().is_empty());
        assert!(!mbr.is_protective_gpt());
    }

    #[test]
    fn test_multiple_partitions() {
        let data = make_mbr_bytes(
            &[
                (0x80, 0x06, 63, 1024000),      // FAT16, DOS alignment
                (0x00, 0x0B, 1024063, 2048000), // FAT32
            ],
            0xAA55,
        );
        let mbr = Mbr::parse(&data).unwrap();

        assert_eq!(mbr.active_entries().len(), 2);
        assert_eq!(mbr.entries[0].partition_type_name(), "FAT16 (>32MB)");
        assert_eq!(mbr.entries[1].partition_type_name(), "FAT32 (CHS)");
        assert_eq!(mbr.entries[0].start_lba, 63);
    }

    #[test]
    fn test_is_extended() {
        let data = make_mbr_bytes(
            &[
                (0x80, 0x06, 63, 1024000),      // FAT16 - not extended
                (0x00, 0x05, 1024063, 4096000), // Extended (CHS)
            ],
            0xAA55,
        );
        let mbr = Mbr::parse(&data).unwrap();
        assert!(!mbr.entries[0].is_extended());
        assert!(mbr.entries[1].is_extended());
    }

    /// Build a disk image with an MBR containing an extended partition and
    /// an EBR chain with the given logical partitions.
    /// Returns a Vec<u8> large enough to hold all EBR sectors.
    fn make_disk_with_ebr(
        primary_entries: &[(u8, u8, u32, u32)],
        extended_start_lba: u32,
        // Each logical: (type, relative_start_from_ebr, sector_count)
        logical_entries: &[(u8, u32, u32)],
    ) -> Vec<u8> {
        // Calculate needed size: enough to hold all EBR sectors
        let max_lba = if logical_entries.is_empty() {
            extended_start_lba + 1
        } else {
            // Each EBR is at extended_start_lba + some offset; we need enough space
            let mut max = extended_start_lba + 1;
            let mut ebr_offset = 0u32;
            for (i, _) in logical_entries.iter().enumerate() {
                let ebr_lba = extended_start_lba + ebr_offset;
                max = max.max(ebr_lba + 1);
                // Next EBR offset: just put them 2048 sectors apart
                if i < logical_entries.len() - 1 {
                    ebr_offset += 2048;
                }
            }
            max + 2048 // extra space
        };

        let size = max_lba as usize * 512;
        let mut disk = vec![0u8; size];

        // Write MBR
        let mbr = make_mbr_bytes(primary_entries, 0xAA55);
        disk[..512].copy_from_slice(&mbr);

        // Write EBR chain
        let mut ebr_offset = 0u32;
        for (i, &(ptype, rel_start, sectors)) in logical_entries.iter().enumerate() {
            let ebr_lba = extended_start_lba + ebr_offset;
            let ebr_byte_offset = ebr_lba as usize * 512;

            // Boot signature
            disk[ebr_byte_offset + 510] = 0x55;
            disk[ebr_byte_offset + 511] = 0xAA;

            // Entry 0: logical partition (relative to this EBR)
            let e0_off = ebr_byte_offset + PARTITION_TABLE_OFFSET;
            disk[e0_off + 4] = ptype;
            disk[e0_off + 8..e0_off + 12].copy_from_slice(&rel_start.to_le_bytes());
            disk[e0_off + 12..e0_off + 16].copy_from_slice(&sectors.to_le_bytes());

            // Entry 1: link to next EBR (relative to extended container start)
            if i + 1 < logical_entries.len() {
                let next_ebr_offset = ebr_offset + 2048;
                let e1_off = ebr_byte_offset + PARTITION_TABLE_OFFSET + PARTITION_ENTRY_SIZE;
                disk[e1_off + 4] = 0x05; // extended type
                disk[e1_off + 8..e1_off + 12].copy_from_slice(&next_ebr_offset.to_le_bytes());
                disk[e1_off + 12..e1_off + 16].copy_from_slice(&2048u32.to_le_bytes());
            }

            ebr_offset += 2048;
        }

        disk
    }

    #[test]
    fn test_ebr_single_logical() {
        let disk = make_disk_with_ebr(
            &[
                (0x80, 0x06, 63, 1024000),      // FAT16
                (0x00, 0x05, 1024063, 4096000), // Extended
            ],
            1024063,
            &[(0x0B, 1, 2048000)], // One FAT32 logical
        );
        let mut cursor = std::io::Cursor::new(disk);
        let result = parse_ebr_chain(&mut cursor, 1024063).unwrap();

        assert_eq!(result.len(), 1);
        assert_eq!(result[0].partition_type, 0x0B);
        // Absolute LBA = EBR LBA (1024063) + relative start (1)
        assert_eq!(result[0].start_lba, 1024064);
        assert_eq!(result[0].total_sectors, 2048000);
    }

    #[test]
    fn test_ebr_three_logicals() {
        let disk = make_disk_with_ebr(
            &[(0x80, 0x06, 63, 1024000), (0x00, 0x05, 1024063, 8192000)],
            1024063,
            &[
                (0x06, 1, 1000000), // FAT16
                (0x0B, 1, 2000000), // FAT32
                (0x83, 1, 3000000), // Linux
            ],
        );
        let mut cursor = std::io::Cursor::new(disk);
        let result = parse_ebr_chain(&mut cursor, 1024063).unwrap();

        assert_eq!(result.len(), 3);
        assert_eq!(result[0].partition_type_name(), "FAT16 (>32MB)");
        assert_eq!(result[0].start_lba, 1024063 + 1); // first EBR + 1
        assert_eq!(result[1].partition_type_name(), "FAT32 (CHS)");
        assert_eq!(result[1].start_lba, 1024063 + 2048 + 1); // second EBR + 1
        assert_eq!(result[2].partition_type_name(), "Linux");
        assert_eq!(result[2].start_lba, 1024063 + 4096 + 1); // third EBR + 1
    }

    #[test]
    fn test_ebr_empty_extended() {
        // Extended partition with no logical partitions (empty EBR)
        let disk = make_disk_with_ebr(
            &[(0x00, 0x05, 1024063, 4096000)],
            1024063,
            &[], // No logicals
        );
        let mut cursor = std::io::Cursor::new(disk);
        let result = parse_ebr_chain(&mut cursor, 1024063).unwrap();
        assert!(result.is_empty());
    }

    #[test]
    fn test_chs_parsing() {
        let mut data = [0u8; 512];
        data[510] = 0x55;
        data[511] = 0xAA;

        // Entry 0: CHS start = head 1, sector 1, cylinder 0
        let offset = PARTITION_TABLE_OFFSET;
        data[offset] = 0x80;
        data[offset + 1] = 1; // head
        data[offset + 2] = 1; // sector (bits 0-5)
        data[offset + 3] = 0; // cylinder low byte
        data[offset + 4] = 0x0C;
        // CHS end = head 254, sector 63, cylinder 1023
        data[offset + 5] = 254;
        data[offset + 6] = 0xFF; // sector=63 (0x3F) + cylinder high bits (0xC0)
        data[offset + 7] = 0xFF; // cylinder low byte = 255
        data[offset + 8..offset + 12].copy_from_slice(&2048u32.to_le_bytes());
        data[offset + 12..offset + 16].copy_from_slice(&1048576u32.to_le_bytes());

        let mbr = Mbr::parse(&data).unwrap();
        assert_eq!(mbr.entries[0].chs_start.head, 1);
        assert_eq!(mbr.entries[0].chs_start.sector, 1);
        assert_eq!(mbr.entries[0].chs_start.cylinder, 0);
        assert_eq!(mbr.entries[0].chs_end.head, 254);
        assert_eq!(mbr.entries[0].chs_end.sector, 63);
        assert_eq!(mbr.entries[0].chs_end.cylinder, 1023);
    }

    #[test]
    fn test_build_ebr_chain_single() {
        // Extended container at LBA 1000, one logical partition at LBA 1002
        // First EBR sits at the extended container start (LBA 1000)
        let chain = build_ebr_chain(
            1000,
            &[LogicalPartitionInfo {
                start_lba: 1002,
                total_sectors: 2000,
                partition_type: 0x06,
            }],
        )
        .unwrap();

        assert_eq!(chain.len(), 1);
        let (offset, ebr) = &chain[0];
        assert_eq!(*offset, 1000 * 512); // First EBR at extended container start

        // Signature
        assert_eq!(ebr[510], 0x55);
        assert_eq!(ebr[511], 0xAA);

        // Entry 0: partition type, relative start=2 (1002-1000), sectors=2000
        assert_eq!(ebr[PARTITION_TABLE_OFFSET + 4], 0x06);
        let rel_start = u32::from_le_bytes(
            ebr[PARTITION_TABLE_OFFSET + 8..PARTITION_TABLE_OFFSET + 12]
                .try_into()
                .unwrap(),
        );
        assert_eq!(rel_start, 2); // 1002 - 1000
        let sectors = u32::from_le_bytes(
            ebr[PARTITION_TABLE_OFFSET + 12..PARTITION_TABLE_OFFSET + 16]
                .try_into()
                .unwrap(),
        );
        assert_eq!(sectors, 2000);

        // Entry 1: should be empty (last partition)
        let e1_off = PARTITION_TABLE_OFFSET + PARTITION_ENTRY_SIZE;
        assert_eq!(ebr[e1_off + 4], 0x00);
    }

    #[test]
    fn test_build_ebr_chain_three() {
        let extended_start = 1000u32;
        let logicals = vec![
            LogicalPartitionInfo {
                start_lba: 1002,
                total_sectors: 2000,
                partition_type: 0x06,
            },
            LogicalPartitionInfo {
                start_lba: 4002,
                total_sectors: 3000,
                partition_type: 0x0B,
            },
            LogicalPartitionInfo {
                start_lba: 8002,
                total_sectors: 1000,
                partition_type: 0x83,
            },
        ];

        let chain = build_ebr_chain(extended_start, &logicals).unwrap();
        assert_eq!(chain.len(), 3);

        // First EBR at extended container start (LBA 1000)
        assert_eq!(chain[0].0, 1000 * 512);
        // Entry 1 links to next EBR at LBA 4001 (relative to extended: 4001 - 1000 = 3001)
        let e1_off = PARTITION_TABLE_OFFSET + PARTITION_ENTRY_SIZE;
        let next_rel = u32::from_le_bytes(chain[0].1[e1_off + 8..e1_off + 12].try_into().unwrap());
        assert_eq!(next_rel, 4001 - 1000);
        assert_eq!(chain[0].1[e1_off + 4], 0x05);

        // Second EBR at LBA 4001
        assert_eq!(chain[1].0, 4001 * 512);
        let next_rel2 = u32::from_le_bytes(chain[1].1[e1_off + 8..e1_off + 12].try_into().unwrap());
        assert_eq!(next_rel2, 8001 - 1000);

        // Third EBR at LBA 8001 - no next link
        assert_eq!(chain[2].0, 8001 * 512);
        assert_eq!(chain[2].1[e1_off + 4], 0x00);
    }

    #[test]
    fn test_build_ebr_chain_roundtrip() {
        // Build EBR chain, write to a buffer, parse it back
        let extended_start = 2048u32;
        let logicals = vec![
            LogicalPartitionInfo {
                start_lba: 2050,
                total_sectors: 4096,
                partition_type: 0x0C,
            },
            LogicalPartitionInfo {
                start_lba: 8194,
                total_sectors: 2048,
                partition_type: 0x83,
            },
        ];

        let chain = build_ebr_chain(extended_start, &logicals).unwrap();

        // Write to disk buffer
        let disk_size = (8194 + 2048 + 1) as usize * 512;
        let mut disk = vec![0u8; disk_size];
        for (offset, ebr) in &chain {
            let off = *offset as usize;
            disk[off..off + 512].copy_from_slice(ebr);
        }

        // Parse back
        let mut cursor = Cursor::new(disk);
        let parsed = parse_ebr_chain(&mut cursor, extended_start).unwrap();
        assert_eq!(parsed.len(), 2);
        assert_eq!(parsed[0].partition_type, 0x0C);
        assert_eq!(parsed[0].start_lba, 2050);
        assert_eq!(parsed[0].total_sectors, 4096);
        assert_eq!(parsed[1].partition_type, 0x83);
        assert_eq!(parsed[1].start_lba, 8194);
        assert_eq!(parsed[1].total_sectors, 2048);
    }

    #[test]
    fn test_build_minimal_mbr_roundtrip() {
        let mbr_bytes = build_minimal_mbr(
            0xCAFEBABE,
            &[(0x0C, 2048, 1048576, true), (0x83, 1050624, 2097152, false)],
            255,
            63,
        );

        let mbr = Mbr::parse(&mbr_bytes).unwrap();
        assert_eq!(mbr.disk_signature, 0xCAFEBABE);

        let non_empty: Vec<_> = mbr.entries.iter().filter(|e| !e.is_empty()).collect();
        assert_eq!(non_empty.len(), 2);

        assert_eq!(non_empty[0].partition_type, 0x0C);
        assert_eq!(non_empty[0].start_lba, 2048);
        assert_eq!(non_empty[0].total_sectors, 1048576);
        assert!(non_empty[0].bootable);

        assert_eq!(non_empty[1].partition_type, 0x83);
        assert_eq!(non_empty[1].start_lba, 1050624);
        assert_eq!(non_empty[1].total_sectors, 2097152);
        assert!(!non_empty[1].bootable);
    }

    #[test]
    fn test_install_mbr_boot_code_preserves_table_and_signature() {
        // Boot code lives in 0..440 and must not touch the disk signature
        // (440..444), partition table (446..510), or boot signature (510..512).
        assert!(MBR_BOOT_CODE.len() < 440);

        let mut mbr = build_minimal_mbr(0xCAFEBABE, &[(0x07, 63, 36869111, true)], 255, 63);
        let table_before = mbr[440..512].to_vec();

        install_mbr_boot_code(&mut mbr);

        assert_eq!(&mbr[..MBR_BOOT_CODE.len()], &MBR_BOOT_CODE);
        assert_eq!(&mbr[440..512], &table_before[..], "table/signature changed");

        // Still parses with the same partition entry.
        let parsed = Mbr::parse(&mbr).unwrap();
        let p = parsed.entries.iter().find(|e| !e.is_empty()).unwrap();
        assert_eq!(p.partition_type, 0x07);
        assert_eq!(p.start_lba, 63);
        assert!(p.bootable);

        // Sanity: the bootstrap ends with the chainload far-jump to 0000:7C00
        // (ljmp $0,$0x7c00 = EA 00 7C 00 00).
        assert_eq!(&MBR_BOOT_CODE[79..84], &[0xEA, 0x00, 0x7C, 0x00, 0x00]);
    }

    fn entry(start: u32, sectors: u32, kind: u8) -> [u8; 16] {
        let mut e = [0u8; 16];
        e[4] = kind;
        e[8..12].copy_from_slice(&start.to_le_bytes());
        e[12..16].copy_from_slice(&sectors.to_le_bytes());
        e
    }

    /// PT-005: an EBR whose offsets overflow u32 ends the chain instead of panicking or wrapping.
    #[test]
    fn an_overflowing_ebr_chain_stops_cleanly() {
        let mut disk = vec![0u8; 4 * 512];
        let ebr = &mut disk[512..1024];
        ebr[446..462].copy_from_slice(&entry(u32::MAX, 10, 0x06));
        ebr[462..478].copy_from_slice(&entry(u32::MAX, 10, 0x05));
        ebr[510] = 0x55;
        ebr[511] = 0xAA;
        let got = parse_ebr_chain(&mut Cursor::new(disk), 1).unwrap();
        assert!(got.is_empty(), "{got:?}");
    }

    /// PT-001: a partition past 2 TiB is refused, never written with a wrapped sector count.
    #[test]
    fn patching_past_two_tib_is_refused() {
        let mut mbr = build_minimal_mbr(1, &[(0x0C, 2048, 1000, false)], 255, 63);
        let before = mbr;
        let big = PartitionSizeOverride::size_only(0, 2048, 1000 * 512, 3 << 40);
        assert!(patch_mbr_entries(&mut mbr, &[big]).is_err());
        assert_eq!(mbr, before, "a refused patch leaves the table alone");
        let ok = PartitionSizeOverride::size_only(0, 2048, 1000 * 512, 1 << 40);
        patch_mbr_entries(&mut mbr, &[ok]).unwrap();
        assert_eq!(
            u32::from_le_bytes(mbr[458..462].try_into().unwrap()),
            1 << 31
        );
    }

    /// An EBR that cannot be placed is an error, not a wrapped sector number.
    #[test]
    fn an_impossible_ebr_chain_is_an_error() {
        let lp = |start_lba| LogicalPartitionInfo {
            start_lba,
            total_sectors: 10,
            partition_type: 0x06,
        };
        assert!(build_ebr_chain(1000, &[lp(1002), lp(0)]).is_err());
        assert!(build_ebr_chain(1000, &[lp(900)]).is_err());
    }
}
