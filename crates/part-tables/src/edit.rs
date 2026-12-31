//! Rewrite a partition table in place for a set of edits: move, resize, add, delete, retype.
//!
//! Each scheme's writer touches only its own table bytes (MBR and EBRs, GPT header and
//! entries, APM map, Sun / BSD / NeXT / SGI / Solaris x86 labels, and through [`crate::relabel`]
//! the RDB, AHDI and X68k head regions). Partition data never moves here: the caller moves
//! bodies first and then points the table at them.

use std::io::{Read, Seek, SeekFrom, Write};

#[cfg(feature = "rust173-polyfill")]
use disk_core::rust173::{IntIsMultipleOf as _, OptionIsNoneOr as _};

use crate::apm::Apm;
use crate::gpt::Gpt;
use crate::mbr::{lba_to_chs, Mbr};
use crate::sgi::{
    SgiPartitionEntry, SgiPartitionType, SgiVolumeHeader, SGI_TYPE_BYTE_EFS, SGI_TYPE_BYTE_XFS,
};
use crate::PartitionError;

type Result<T> = std::result::Result<T, PartitionError>;

macro_rules! anyhow {
    ($($t:tt)*) => {
        PartitionError::Layout(format!($($t)*))
    };
}

macro_rules! bail {
    ($($t:tt)*) => {
        return Err(anyhow!($($t)*))
    };
}

/// A single edit operation on a partition table.
#[derive(Debug, Clone)]
pub enum PartitionTableEdit {
    /// Resize a partition entry (changes total_sectors / end_lba, NOT the data).
    ResizeEntry { index: usize, new_size_bytes: u64 },
    /// Move a partition entry to a new start LBA (does NOT move data).
    MoveEntry { index: usize, new_start_lba: u64 },
    /// Change the partition type byte/GUID.
    ChangeType {
        index: usize,
        /// MBR: new partition type byte. GPT/APM: ignored (use type_string/guid).
        new_type_byte: u8,
        /// GPT: new type GUID string. APM: new type string.
        new_type_string: Option<String>,
    },
    /// Delete a partition entry (zero it out).
    DeleteEntry { index: usize },
    /// Add a new partition entry.
    AddEntry {
        start_lba: u64,
        size_bytes: u64,
        /// MBR type byte.
        partition_type: u8,
        /// GPT/APM type string (GUID string for GPT, type name for APM).
        type_string: Option<String>,
        bootable: bool,
    },
    /// Toggle the bootable flag on an existing partition. Only RDB tables
    /// honor this edit today; other tables either fold the flag into
    /// `AddEntry` (MBR) or don't carry a per-partition bootable bit (GPT,
    /// APM). On RDB it flips bit 0 of the PART block's `flags` field and
    /// recomputes the block checksum.
    SetBootable { index: usize, bootable: bool },
}

/// The table [`apply_edits`] rewrites, as the caller parsed it.
pub enum EditTarget<'a> {
    Mbr(&'a Mbr),
    Gpt(&'a Gpt),
    Apm(&'a Apm),
    /// An RDB: `SetBootable` flips the PART flag; moves and resizes go through the head patcher.
    Rdb(&'a crate::rdb::Rdb, &'a [HeadPart]),
    Ahdi(&'a [HeadPart]),
    X68k(&'a [HeadPart]),
    Sgi(&'a SgiVolumeHeader),
    SgiDkLabel(&'a crate::sgi_dklabel::SgiDiskLabel),
    /// A Sun label at sector 0, with any NetBSD/sparc label inside it.
    Sun,
    Next(&'a crate::next::NextDiskLabel),
    Bsd(&'a crate::bsd::BsdDiskLabel),
    SolarisX86 {
        mbr: &'a Mbr,
        label: &'a crate::solaris_x86::SolarisX86Label,
    },
    /// An IDEDOS table: partitions resize in place (see [`crate::idedos::plan_resize`]).
    Idedos(&'a crate::idedos::IdedosTable),
    /// A table that cannot be edited, with the reason to give.
    Refused(String),
}

/// A partition of a head-patched table (RDB, AHDI, X68k): its row index, start and size.
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub struct HeadPart {
    pub index: usize,
    pub start_lba: u64,
    pub size_bytes: u64,
}

/// Apply validated edits to a device or image file.
///
/// This modifies only the partition table structures (MBR, GPT header/entries, APM map).
/// Partition data is NOT touched.
pub fn apply_edits(
    file: &mut (impl Read + Write + Seek),
    target: EditTarget<'_>,
    edits: &[PartitionTableEdit],
    disk_size_bytes: u64,
    log_cb: &mut impl FnMut(&str),
) -> Result<()> {
    // Under a sector, a GPT entry ends before it starts (PAR-014).
    for edit in edits {
        let size = match edit {
            PartitionTableEdit::ResizeEntry { new_size_bytes, .. } => *new_size_bytes,
            PartitionTableEdit::AddEntry { size_bytes, .. } => *size_bytes,
            _ => continue,
        };
        if size < 512 {
            bail!("a partition must be at least one 512-byte sector, not {size} bytes");
        }
    }
    match target {
        EditTarget::Mbr(mbr) => apply_mbr_edits(file, mbr, edits, disk_size_bytes, log_cb),
        EditTarget::Gpt(gpt) => apply_gpt_edits(file, gpt, edits, disk_size_bytes, log_cb),
        EditTarget::Apm(apm) => apply_apm_edits(file, apm, edits, disk_size_bytes, log_cb),
        EditTarget::Rdb(rdb, _) if edits_only_bootable(edits) => {
            apply_rdb_edits(file, rdb, edits, log_cb)
        }
        EditTarget::Rdb(_, parts) => {
            apply_head_patch(file, parts, "RDB", edits, disk_size_bytes, log_cb)
        }
        EditTarget::Ahdi(parts) => {
            apply_head_patch(file, parts, "AHDI", edits, disk_size_bytes, log_cb)
        }
        EditTarget::X68k(parts) => {
            apply_head_patch(file, parts, "X68k", edits, disk_size_bytes, log_cb)
        }
        EditTarget::Sgi(vh) => apply_sgi_edits(file, vh, edits, log_cb),
        EditTarget::Sun => apply_sun_edits(file, edits, disk_size_bytes, log_cb),
        EditTarget::Next(label) => apply_next_edits(file, label, edits, disk_size_bytes, log_cb),
        EditTarget::Bsd(label) if label.label_offset == 128 && sun_label_at_0(file) => {
            apply_sun_edits(file, edits, disk_size_bytes, log_cb)
        }
        EditTarget::Bsd(label) => apply_bsd_edits(file, label, edits, disk_size_bytes, log_cb),
        EditTarget::SolarisX86 { mbr, label } => {
            apply_solaris_x86_edits(file, mbr, label, edits, disk_size_bytes, log_cb)
        }
        EditTarget::SgiDkLabel(label) => {
            apply_sgi_dklabel_edits(file, label, edits, disk_size_bytes, log_cb)
        }
        EditTarget::Idedos(table) => {
            apply_idedos_edits(file, table, edits, disk_size_bytes, log_cb)
        }
        EditTarget::Refused(why) => Err(PartitionError::Layout(why)),
    }
}

/// The new `(start sector, sectors)` of each slot that `edits` resizes or moves; nothing else.
fn extent_edits(
    edits: &[PartitionTableEdit],
    current: impl Fn(usize) -> Option<(u64, u64)>,
    what: &str,
) -> Result<Vec<(usize, u64, u64)>> {
    let mut out: Vec<(usize, u64, u64)> = Vec::new();
    for edit in edits {
        let (index, start, size) = match edit {
            PartitionTableEdit::ResizeEntry {
                index,
                new_size_bytes,
            } => (*index, None, Some(*new_size_bytes / 512)),
            PartitionTableEdit::MoveEntry {
                index,
                new_start_lba,
            } => (*index, Some(*new_start_lba), None),
            _ => bail!("{what} editing covers moving and resizing slots only"),
        };
        let now = match out.iter().find(|e| e.0 == index) {
            Some(e) => (e.1, e.2),
            None => current(index).ok_or_else(|| anyhow!("{what}: there is no slot {index}"))?,
        };
        out.retain(|e| e.0 != index);
        out.push((index, start.unwrap_or(now.0), size.unwrap_or(now.1)));
    }
    Ok(out)
}

fn sun_label_at_0(file: &mut (impl Read + Seek)) -> bool {
    let mut s = [0u8; 512];
    file.seek(SeekFrom::Start(0)).is_ok()
        && file.read_exact(&mut s).is_ok()
        && crate::sun::SunDiskLabel::detect(&s)
}

/// A Sun label, and the NetBSD/sparc disklabel kept inside its sector at 128 when there is one:
/// both name the same slots, so both move. The disk size sets the data cylinders.
fn apply_sun_edits(
    file: &mut (impl Read + Write + Seek),
    edits: &[PartitionTableEdit],
    disk_size_bytes: u64,
    log_cb: &mut impl FnMut(&str),
) -> Result<()> {
    use crate::bsd::{BsdDiskLabel, SlotExtent};
    use crate::sun::{SliceExtent, SunDiskLabel};
    let mut sector = [0u8; 512];
    file.seek(SeekFrom::Start(0))?;
    file.read_exact(&mut sector)?;
    let label = SunDiskLabel::parse(&sector)?;
    let changes = extent_edits(
        edits,
        |i| {
            label
                .slices
                .get(i)
                .map(|s| (s.start_sector, u64::from(s.num_sectors)))
        },
        "Sun disk label",
    )?;
    if let Some(bsd) = BsdDiskLabel::parse_at(&sector, 128, false) {
        if bsd.sector_size != 512 {
            bail!(
                "a NetBSD label in the Sun sector counts {}-byte sectors",
                bsd.sector_size
            );
        }
        let slots: Vec<SlotExtent> = changes
            .iter()
            .map(|c| SlotExtent {
                slot: c.0,
                offset: c.1,
                size: c.2,
            })
            .collect();
        crate::bsd::resize_label(&mut sector, &bsd, disk_size_bytes / 512, &slots)?;
    }
    let slices: Vec<SliceExtent> = changes
        .iter()
        .map(|c| SliceExtent {
            slot: c.0,
            start_sector: c.1,
            num_sectors: c.2,
        })
        .collect();
    crate::sun::resize_label(&mut sector, disk_size_bytes / 512, &slices)?;
    file.seek(SeekFrom::Start(0))?;
    file.write_all(&sector)?;
    for c in &changes {
        log_cb(&format!(
            "Sun disk label: slice {} at sector {}, {} sectors",
            c.0, c.1, c.2
        ));
    }
    Ok(())
}

/// A BSD disklabel on its own (hp300 behind LIF, an i386 dedicated disk, vax).
fn apply_bsd_edits(
    file: &mut (impl Read + Write + Seek),
    label: &crate::bsd::BsdDiskLabel,
    edits: &[PartitionTableEdit],
    disk_size_bytes: u64,
    log_cb: &mut impl FnMut(&str),
) -> Result<()> {
    use crate::bsd::SlotExtent;
    let ss = u64::from(label.sector_size);
    let changes = extent_edits(
        edits,
        |i| {
            label
                .partitions
                .get(i)
                .map(|p| (u64::from(p.offset) * ss / 512, u64::from(p.size) * ss / 512))
        },
        "BSD disklabel",
    )?;
    let mut slots = Vec::new();
    for c in &changes {
        if (c.1 * 512) % ss != 0 || (c.2 * 512) % ss != 0 {
            bail!("BSD disklabel: slot {} is not whole {ss}-byte sectors", c.0);
        }
        slots.push(SlotExtent {
            slot: c.0,
            offset: c.1 * 512 / ss,
            size: c.2 * 512 / ss,
        });
    }
    let len = label.label_offset as usize + 148 + label.partitions.len() * 16;
    let mut head = vec![0u8; len];
    file.seek(SeekFrom::Start(0))?;
    file.read_exact(&mut head)?;
    crate::bsd::resize_label(&mut head, label, disk_size_bytes / ss, &slots)?;
    file.seek(SeekFrom::Start(0))?;
    file.write_all(&head)?;
    for c in &changes {
        log_cb(&format!(
            "BSD disklabel: slot {} at sector {}, {} sectors",
            (b'a' + c.0 as u8) as char,
            c.1,
            c.2
        ));
    }
    Ok(())
}

/// RDB tables only support `SetBootable` edits for now — full RDB editing
/// (resize / add / delete) is out of scope until we have a clean story for
/// AmigaDOS DosEnv geometry and the PFS/SFS block-size constraints. Any
/// other edit variant produces an error so the caller can surface it.
fn edits_only_bootable(edits: &[PartitionTableEdit]) -> bool {
    edits
        .iter()
        .all(|e| matches!(e, PartitionTableEdit::SetBootable { .. }))
}

/// Move and resize through the restore-time patcher of a table backups carry verbatim (RDB,
/// AHDI, X68k): it rewrites the head region before the first partition, counts and checksums.
fn apply_head_patch(
    file: &mut (impl Read + Write + Seek),
    parts: &[HeadPart],
    kind: &str,
    edits: &[PartitionTableEdit],
    disk_size_bytes: u64,
    log_cb: &mut impl FnMut(&str),
) -> Result<()> {
    let parts: Vec<HeadPart> = parts.iter().copied().filter(|p| p.size_bytes > 0).collect();
    let changes = extent_edits(
        edits,
        |i| {
            parts
                .iter()
                .find(|p| p.index == i)
                .map(|p| (p.start_lba, p.size_bytes / 512))
        },
        kind,
    )?;
    let overrides: Vec<crate::PartitionSizeOverride> = parts
        .iter()
        .map(|p| {
            let (start, sectors) = changes
                .iter()
                .find(|c| c.0 == p.index)
                .map_or((p.start_lba, p.size_bytes / 512), |c| (c.1, c.2));
            let mut o = crate::PartitionSizeOverride::size_only(
                p.index,
                p.start_lba,
                p.size_bytes,
                sectors * 512,
            );
            o.new_start_lba = (start != p.start_lba).then_some(start);
            o
        })
        .collect();
    let head_len = parts.iter().map(|p| p.start_lba * 512).min().unwrap_or(0);
    if head_len == 0 || head_len > 64 << 20 {
        bail!("{kind}: the table's head region before the first partition is {head_len} bytes");
    }
    let mut head = vec![0u8; head_len as usize];
    file.seek(SeekFrom::Start(0))?;
    file.read_exact(&mut head)?;
    let size = match disk_size_bytes {
        0 => file.seek(SeekFrom::End(0))?,
        n => n,
    };
    let patched =
        crate::relabel::patch_head_for_restore(kind, &head, &overrides, size, &mut |m| log_cb(m))?;
    // The patcher lays partitions on its table's grid; a plan off that grid is refused, not bent.
    for (want, got) in overrides.iter().zip(&patched.overrides) {
        if want.export_size != got.export_size
            || want.effective_start_lba() != got.effective_start_lba()
        {
            bail!(
                "{kind}: partition {} would be {} bytes at LBA {}, but the table only holds \
                 {} bytes at LBA {} (its cylinders); pick a size on that grid",
                want.index + 1,
                want.export_size,
                want.effective_start_lba(),
                got.export_size,
                got.effective_start_lba()
            );
        }
    }
    file.seek(SeekFrom::Start(0))?;
    file.write_all(&patched.head)?;
    file.flush()?;
    Ok(())
}

fn apply_rdb_edits(
    file: &mut (impl Read + Write + Seek),
    rdb: &crate::rdb::Rdb,
    edits: &[PartitionTableEdit],
    log_cb: &mut impl FnMut(&str),
) -> Result<()> {
    for edit in edits {
        match edit {
            PartitionTableEdit::SetBootable { index, bootable } => {
                let part = rdb
                    .partitions
                    .get(*index)
                    .ok_or_else(|| anyhow!("RDB partition index {} not found", index))?;
                let now = crate::rdb::set_partition_bootable(file, part.block_num, *bootable)?;
                log_cb(&format!(
                    "Partition {} ({}): bootable -> {}",
                    index,
                    part.drv_name,
                    if now { "Yes" } else { "No" }
                ));
            }
            _ => bail!(
                "RDB partition table only supports toggling the bootable flag in this release"
            ),
        }
    }
    Ok(())
}

fn apply_mbr_edits(
    file: &mut (impl Read + Write + Seek),
    mbr: &Mbr,
    edits: &[PartitionTableEdit],
    disk_size_bytes: u64,
    log_cb: &mut impl FnMut(&str),
) -> Result<()> {
    let mut logical_resizes = Vec::new();
    // Read current MBR
    file.seek(SeekFrom::Start(0))?;
    let mut mbr_bytes = [0u8; 512];
    file.read_exact(&mut mbr_bytes)?;
    let before = mbr_bytes;

    // Extract CHS geometry from existing entries
    let (heads, spt) = {
        let mut max_head: u32 = 0;
        let mut max_sector: u32 = 0;
        for e in &mbr.entries {
            if !e.is_empty() {
                max_head = max_head
                    .max(e.chs_start.head as u32)
                    .max(e.chs_end.head as u32);
                max_sector = max_sector
                    .max(e.chs_start.sector as u32)
                    .max(e.chs_end.sector as u32);
            }
        }
        let h = if max_head > 0 { max_head + 1 } else { 255 };
        let s = if max_sector > 0 { max_sector } else { 63 };
        (h, s)
    };

    for edit in edits {
        match edit {
            PartitionTableEdit::ResizeEntry {
                index,
                new_size_bytes,
            } => {
                // A logical lives in an EBR, rewritten once the MBR sector is (it may touch both).
                if *index >= 4 {
                    let Some(l) = mbr.logical_partitions.get(index - 4) else {
                        bail!("logical partition {} not found", index + 1);
                    };
                    logical_resizes.push((u64::from(l.start_lba) * 512, *new_size_bytes));
                    continue;
                }
                let offset = 446 + index * 16;
                let start_lba =
                    u32::from_le_bytes(mbr_bytes[offset + 8..offset + 12].try_into().unwrap());
                let new_sectors = fit32(*new_size_bytes / 512, "partition size")?;

                // Update total sectors
                mbr_bytes[offset + 12..offset + 16].copy_from_slice(&new_sectors.to_le_bytes());

                // Update CHS end
                let end_lba = start_lba.saturating_add(new_sectors).saturating_sub(1);
                let (cyl, head, sec) = lba_to_chs(end_lba, heads, spt);
                mbr_bytes[offset + 5] = head as u8;
                mbr_bytes[offset + 6] = (sec as u8 & 0x3F) | ((cyl >> 2) as u8 & 0xC0);
                mbr_bytes[offset + 7] = cyl as u8;

                log_cb(&format!(
                    "Resized partition {} to {} sectors",
                    index, new_sectors
                ));
            }
            PartitionTableEdit::MoveEntry {
                index,
                new_start_lba,
            } => {
                // A skipped edit used to return Ok, so the caller believed it applied (PAR-013).
                if *index >= 4 {
                    bail!("cannot move logical partition {index}: EBR editing is not supported");
                }
                let offset = 446 + index * 16;
                let total_sectors =
                    u32::from_le_bytes(mbr_bytes[offset + 12..offset + 16].try_into().unwrap());

                // Update start LBA
                mbr_bytes[offset + 8..offset + 12]
                    .copy_from_slice(&fit32(*new_start_lba, "start LBA")?.to_le_bytes());

                // Update CHS start
                let (cyl, head, sec) = lba_to_chs(fit32(*new_start_lba, "start LBA")?, heads, spt);
                mbr_bytes[offset + 1] = head as u8;
                mbr_bytes[offset + 2] = (sec as u8 & 0x3F) | ((cyl >> 2) as u8 & 0xC0);
                mbr_bytes[offset + 3] = cyl as u8;

                // Update CHS end
                let end_lba = fit32(*new_start_lba, "start LBA")?
                    .saturating_add(total_sectors)
                    .saturating_sub(1);
                let (cyl, head, sec) = lba_to_chs(end_lba, heads, spt);
                mbr_bytes[offset + 5] = head as u8;
                mbr_bytes[offset + 6] = (sec as u8 & 0x3F) | ((cyl >> 2) as u8 & 0xC0);
                mbr_bytes[offset + 7] = cyl as u8;

                log_cb(&format!(
                    "Moved partition {} to LBA {}",
                    index, new_start_lba
                ));
            }
            PartitionTableEdit::ChangeType {
                index,
                new_type_byte,
                ..
            } => {
                // A skipped edit used to return Ok, so the caller believed it applied (LWR-010).
                if *index >= 4 {
                    bail!("cannot change logical partition {index}'s type: EBR editing is not supported");
                }
                // Type 0x00 marks an MBR slot unused, so the partition would drop out (LWR-004).
                if *new_type_byte == 0 {
                    bail!(
                        "an MBR partition needs a non-zero type byte (0x00 marks the slot unused)"
                    );
                }
                let offset = 446 + index * 16;
                mbr_bytes[offset + 4] = *new_type_byte;
                log_cb(&format!(
                    "Changed partition {} type to 0x{:02X}",
                    index, new_type_byte
                ));
            }
            PartitionTableEdit::DeleteEntry { index } => {
                if *index >= 4 {
                    bail!("cannot delete logical partition {index}: EBR editing is not supported");
                }
                let offset = 446 + index * 16;
                mbr_bytes[offset..offset + 16].fill(0);
                log_cb(&format!("Deleted partition {}", index));
            }
            PartitionTableEdit::AddEntry {
                start_lba,
                size_bytes,
                partition_type,
                bootable,
                ..
            } => {
                if *partition_type == 0 {
                    bail!(
                        "an MBR partition needs a non-zero type byte (0x00 marks the slot unused)"
                    );
                }
                // Find first empty slot
                let slot = (0..4).find(|i| {
                    let offset = 446 + i * 16;
                    mbr_bytes[offset + 4] == 0 // type byte = 0 means empty
                });
                let slot = match slot {
                    Some(s) => s,
                    None => bail!("the MBR has no empty slot for a new partition"),
                };
                let offset = 446 + slot * 16;
                let start = fit32(*start_lba, "start LBA")?;
                let sectors = fit32(*size_bytes / 512, "partition size")?;

                mbr_bytes[offset] = if *bootable { 0x80 } else { 0x00 };
                let (cyl, head, sec) = lba_to_chs(start, heads, spt);
                mbr_bytes[offset + 1] = head as u8;
                mbr_bytes[offset + 2] = (sec as u8 & 0x3F) | ((cyl >> 2) as u8 & 0xC0);
                mbr_bytes[offset + 3] = cyl as u8;
                mbr_bytes[offset + 4] = *partition_type;
                let end = start.saturating_add(sectors).saturating_sub(1);
                let (cyl, head, sec) = lba_to_chs(end, heads, spt);
                mbr_bytes[offset + 5] = head as u8;
                mbr_bytes[offset + 6] = (sec as u8 & 0x3F) | ((cyl >> 2) as u8 & 0xC0);
                mbr_bytes[offset + 7] = cyl as u8;
                mbr_bytes[offset + 8..offset + 12].copy_from_slice(&start.to_le_bytes());
                mbr_bytes[offset + 12..offset + 16].copy_from_slice(&sectors.to_le_bytes());

                log_cb(&format!(
                    "Added partition at slot {} (LBA {}, {} sectors, type 0x{:02X})",
                    slot, start_lba, sectors, partition_type
                ));
            }
            PartitionTableEdit::SetBootable { .. } => {
                // MBR carries the bootable bit in the entry itself; the
                // editor folds it into `AddEntry` for new rows, but flipping
                // it on an existing row is not yet wired through this
                // apply path.
                log_cb("SetBootable: not yet supported on MBR partitions");
            }
        }
    }

    // Write back
    file.seek(SeekFrom::Start(0))?;
    file.write_all(&mbr_bytes)?;
    sync_mbr_dlat(file, &before, &mbr_bytes, disk_size_bytes, log_cb)?;
    file.flush()?;

    for (offset, size) in logical_resizes {
        crate::mbr_logical::resize_logical_partition(file, offset, size, disk_size_bytes, log_cb)?;
    }
    Ok(())
}

/// IDEDOS takes resizes only: a partition's start is a cylinder and head its data counts from.
fn apply_idedos_edits(
    file: &mut (impl Read + Write + Seek),
    table: &crate::idedos::IdedosTable,
    edits: &[PartitionTableEdit],
    disk_size_bytes: u64,
    log_cb: &mut impl FnMut(&str),
) -> Result<()> {
    let disk = match disk_size_bytes {
        0 => file.seek(SeekFrom::End(0))? / 512,
        n => n / 512,
    };
    let mut table = table.clone();
    for edit in edits {
        let PartitionTableEdit::ResizeEntry {
            index,
            new_size_bytes,
        } = edit
        else {
            bail!(
                "IDEDOS partitions can be resized, but not moved, added, deleted or retyped here"
            );
        };
        let writes = crate::idedos::plan_resize(file, &table, *index, new_size_bytes / 512, disk)?;
        for (lba, sector) in &writes {
            file.seek(SeekFrom::Start(lba * 512))?;
            file.write_all(sector)?;
        }
        log_cb(&format!("IDEDOS: partition {index} resized"));
        table = crate::idedos::IdedosTable::parse(file, table.table_lba)?;
    }
    file.flush()?;
    Ok(())
}

/// Bring OS/2 LVM's copy of the primary entries along with the MBR (see [`crate::os2_lvm`]).
fn sync_mbr_dlat(
    file: &mut (impl Read + Write + Seek),
    before: &[u8; 512],
    after: &[u8; 512],
    disk_size_bytes: u64,
    log_cb: &mut impl FnMut(&str),
) -> Result<()> {
    let entry = |m: &[u8; 512], i: usize| {
        let o = 446 + i * 16;
        let f = |a: usize| u64::from(u32::from_le_bytes(m[o + a..o + a + 4].try_into().unwrap()));
        (f(8), f(12))
    };
    let mut changes = Vec::new();
    let mut limit = u64::MAX;
    for i in 0..4 {
        let (old, new) = (entry(before, i), entry(after, i));
        if old.1 > 0 {
            limit = limit.min(old.0);
        }
        if old.1 > 0 && new.1 > 0 && old != new {
            changes.push(crate::os2_lvm::DlatChange {
                old_start: old.0,
                new_start: new.0,
                new_sectors: new.1,
            });
        }
    }
    if changes.is_empty() || limit == u64::MAX {
        return Ok(());
    }
    let disk = match disk_size_bytes {
        0 => file.seek(SeekFrom::End(0))? / 512,
        n => n / 512,
    };
    if let Some((lba, sector)) = crate::os2_lvm::plan_dlat(file, 0, limit, &changes, disk)? {
        file.seek(SeekFrom::Start(lba * 512))?;
        file.write_all(&sector)?;
        log_cb(&format!(
            "OS/2 LVM: drive letter table at sector {lba} updated"
        ));
    }
    Ok(())
}

/// A table field that holds 32 bits: past that a cast would wrap onto another place (PAR-004).
fn fit32(v: u64, what: &str) -> Result<u32> {
    u32::try_from(v)
        .map_err(|_| anyhow!("{what} {v} does not fit this partition table's 32-bit field"))
}

fn apply_gpt_edits(
    file: &mut (impl Read + Write + Seek),
    gpt: &Gpt,
    edits: &[PartitionTableEdit],
    disk_size_bytes: u64,
    log_cb: &mut impl FnMut(&str),
) -> Result<()> {
    let disk_sectors = disk_size_bytes / 512;
    let mut patched = gpt.clone();

    // Deletes wait for the loop's end, so later edits still name the partitions they meant (PAR-002).
    let mut doomed: Vec<usize> = Vec::new();
    for edit in edits {
        match edit {
            PartitionTableEdit::ResizeEntry {
                index,
                new_size_bytes,
            } => {
                if let Some(e) = patched.entries.get_mut(*index) {
                    let new_sectors = new_size_bytes / 512;
                    e.last_lba = e.first_lba + new_sectors - 1;
                    log_cb(&format!(
                        "Resized GPT partition {} to {} sectors",
                        index, new_sectors
                    ));
                }
            }
            PartitionTableEdit::MoveEntry {
                index,
                new_start_lba,
            } => {
                if let Some(e) = patched.entries.get_mut(*index) {
                    let size = e.last_lba - e.first_lba + 1;
                    e.first_lba = *new_start_lba;
                    e.last_lba = new_start_lba + size - 1;
                    log_cb(&format!(
                        "Moved GPT partition {} to LBA {}",
                        index, new_start_lba
                    ));
                }
            }
            PartitionTableEdit::ChangeType {
                index,
                new_type_string,
                ..
            } => {
                if let Some(e) = patched.entries.get_mut(*index) {
                    if let Some(guid_str) = new_type_string {
                        match crate::gpt::Guid::from_string(guid_str) {
                            Ok(guid) => {
                                e.type_guid = guid;
                                log_cb(&format!(
                                    "Changed GPT partition {} type to {}",
                                    index, guid_str
                                ));
                            }
                            Err(err) => bail!("invalid GPT type GUID {guid_str}: {err}"),
                        }
                    }
                }
            }
            PartitionTableEdit::DeleteEntry { index } => {
                if *index < patched.entries.len() {
                    doomed.push(*index);
                    log_cb(&format!("Deleted GPT partition {}", index));
                }
            }
            PartitionTableEdit::AddEntry {
                start_lba,
                size_bytes,
                type_string,
                ..
            } => {
                let type_guid = type_string
                    .as_ref()
                    .and_then(|s| crate::gpt::Guid::from_string(s).ok())
                    .unwrap_or_else(|| {
                        crate::gpt::Guid::from_string("EBD0A0A2-B9E5-4433-87C0-68B6B72699C7")
                            .unwrap()
                    });
                let end_lba = start_lba + size_bytes / 512 - 1;

                // Generate a simple unique GUID
                let mut unique = [0u8; 16];
                unique[0..8].copy_from_slice(&start_lba.to_le_bytes());
                unique[8..16].copy_from_slice(&end_lba.to_le_bytes());

                patched.entries.push(crate::gpt::GptPartitionEntry {
                    type_guid,
                    unique_guid: crate::gpt::Guid::from_bytes(unique),
                    first_lba: *start_lba,
                    last_lba: end_lba,
                    attributes: 0,
                    name: format!("Partition {}", patched.entries.len() + 1),
                });
                log_cb(&format!(
                    "Added GPT partition at LBA {}..{}",
                    start_lba, end_lba
                ));
            }
            PartitionTableEdit::SetBootable { .. } => {
                // GPT has no per-partition bootable bit. Boot ordering is
                // handled by the firmware (UEFI BootOrder) outside the
                // partition table, so this edit is a no-op here.
                log_cb("SetBootable: ignored on GPT (use firmware boot order)");
            }
        }
    }
    doomed.sort_unstable();
    doomed.dedup();
    for i in doomed.into_iter().rev() {
        patched.entries.remove(i);
    }
    // The backup entries and header take the last sectors; a partition there would lose them (PAR-003).
    let last_usable = disk_sectors.saturating_sub(1 + patched.array_sectors() + 1);
    if let Some(e) = patched
        .entries
        .iter()
        .find(|e| !e.is_empty() && e.last_lba > last_usable)
    {
        bail!(
            "GPT partition ending at LBA {} runs into the backup table (last usable LBA {last_usable})",
            e.last_lba
        );
    }

    // Write protective MBR
    let pmbr = Gpt::build_protective_mbr(disk_sectors);
    file.seek(SeekFrom::Start(0))?;
    file.write_all(&pmbr)?;

    // Write primary GPT
    let primary = patched.build_primary_gpt(disk_sectors);
    file.seek(SeekFrom::Start(512))?;
    file.write_all(&primary)?;

    // Write backup GPT
    let backup = patched.build_backup_gpt(disk_sectors);
    let backup_offset = disk_sectors * 512 - backup.len() as u64;
    file.seek(SeekFrom::Start(backup_offset))?;
    file.write_all(&backup)?;

    file.flush()?;
    log_cb("GPT partition table updated (primary + backup)");

    Ok(())
}

fn apply_apm_edits(
    file: &mut (impl Read + Write + Seek),
    apm: &Apm,
    edits: &[PartitionTableEdit],
    disk_size_bytes: u64,
    log_cb: &mut impl FnMut(&str),
) -> Result<()> {
    let block_size = apm.ddr.block_size as u64;
    let total_blocks = fit32(disk_size_bytes / block_size, "disk size")?;
    let mut patched = apm.clone();

    // Deletes wait for the loop's end, so later edits still name the partitions they meant (PAR-002).
    let mut doomed: Vec<usize> = Vec::new();
    for edit in edits {
        match edit {
            PartitionTableEdit::ResizeEntry {
                index,
                new_size_bytes,
            } => {
                if let Some(e) = patched.entries.get_mut(*index) {
                    let new_blocks = fit32(*new_size_bytes / block_size, "partition size")?;
                    e.block_count = new_blocks;
                    e.data_count = new_blocks;
                    log_cb(&format!(
                        "Resized APM partition {} to {} blocks",
                        index, new_blocks
                    ));
                }
            }
            PartitionTableEdit::MoveEntry {
                index,
                new_start_lba,
            } => {
                if let Some(e) = patched.entries.get_mut(*index) {
                    // Convert LBA to APM block number
                    let new_block = fit32(*new_start_lba * 512 / block_size, "start block")?;
                    e.start_block = new_block;
                    log_cb(&format!(
                        "Moved APM partition {} to block {}",
                        index, new_block
                    ));
                }
            }
            PartitionTableEdit::ChangeType {
                index,
                new_type_string,
                ..
            } => {
                if let Some(e) = patched.entries.get_mut(*index) {
                    if let Some(ts) = new_type_string {
                        e.partition_type = ts.clone();
                        log_cb(&format!("Changed APM partition {} type to {}", index, ts));
                    }
                }
            }
            PartitionTableEdit::DeleteEntry { index } => {
                if *index < patched.entries.len() {
                    doomed.push(*index);
                    log_cb(&format!("Deleted APM partition {}", index));
                }
            }
            PartitionTableEdit::AddEntry {
                start_lba,
                size_bytes,
                type_string,
                ..
            } => {
                let ts = type_string.as_deref().unwrap_or("Apple_HFS").to_string();
                let start_block = fit32(*start_lba * 512 / block_size, "start block")?;
                let block_count = fit32(*size_bytes / block_size, "partition size")?;

                patched.entries.push(crate::apm::ApmPartitionEntry {
                    signature: 0x504D,
                    map_entries: 0, // will be updated below
                    start_block,
                    block_count,
                    name: format!("Partition {}", patched.entries.len()),
                    partition_type: ts.clone(),
                    data_start: 0,
                    data_count: block_count,
                    status: 0x33,
                    boot_start: 0,
                    boot_size: 0,
                    boot_load: 0,
                    boot_entry: 0,
                    boot_checksum: 0,
                    processor: String::new(),
                    pad: Vec::new(),
                });

                // Update map_entries count
                let count = patched.entries.len() as u32;
                for e in &mut patched.entries {
                    e.map_entries = count;
                }
                patched.map_entry_count = count;

                log_cb(&format!(
                    "Added APM partition at block {} ({} blocks, type {})",
                    start_block, block_count, ts
                ));
            }
            PartitionTableEdit::SetBootable { .. } => {
                // APM bootability is encoded in `status` plus the
                // pmBoot* metadata, not a simple flag we expose. Treat the
                // edit as a no-op until that surface is built out.
                log_cb("SetBootable: not yet supported on APM partitions");
            }
        }
    }
    doomed.sort_unstable();
    doomed.dedup();
    if !doomed.is_empty() {
        for i in doomed.into_iter().rev() {
            patched.entries.remove(i);
        }
        let count = patched.entries.len() as u32;
        for e in &mut patched.entries {
            e.map_entries = count;
        }
        patched.map_entry_count = count;
    }

    // Serialize and write
    let bytes = patched.build_apm_blocks(Some(total_blocks));
    file.seek(SeekFrom::Start(0))?;
    file.write_all(&bytes)?;
    file.flush()?;
    log_cb("APM partition table updated");

    Ok(())
}

/// Edit the eight `{d_base, d_size}` slots. `index` is the raw slot, matching
/// `PartitionInfo::index` and what `validate_edits` matches on.
/// NeXT disk label. Every offset here is in the label's own `d_secsize`
/// sectors measured from the end of the front porch, and every copy the disk
/// carries is rewritten — see the module header of
/// [`crate::next`].
fn apply_next_edits(
    file: &mut (impl Read + Write + Seek),
    label: &crate::next::NextDiskLabel,
    edits: &[PartitionTableEdit],
    disk_size_bytes: u64,
    log_cb: &mut impl FnMut(&str),
) -> Result<()> {
    use crate::next::{
        clear_partition, present_copies, set_partition_extent, set_partition_type, write_copies,
        write_partition, NextDiskLabel, NextPartition, NextPartitionSpec, LABEL_SPAN, N_PARTITIONS,
    };

    let copies = present_copies(file);
    if copies.is_empty() {
        bail!("NeXT disk label: no valid label copy to rewrite");
    }
    file.seek(SeekFrom::Start(label.label_offset))?;
    let mut buf = vec![0u8; LABEL_SPAN];
    file.read_exact(&mut buf)?;

    let secsize = u64::from(label.sector_size);
    let front = u64::from(label.front_porch);
    // Each edit reads its slot from the buffer as edited so far, so a resize
    // then a move of one slot compose and two adds take two slots.
    let live = |buf: &[u8]| -> Result<NextDiskLabel> {
        NextDiskLabel::parse(buf, 0)
            .map_err(|e| anyhow!("NeXT disk label: edited label no longer parses: {e}"))
    };
    // Only slots the label actually lists may be edited; an unused slot is
    // reached with `add`, which picks the first free one itself.
    let resolve = |raw: usize| -> Result<usize> {
        if label.browsable_partitions().any(|(i, _)| i == raw) {
            Ok(raw)
        } else {
            bail!(
                "NeXT disk label: slot {raw} ({}) is not a listed partition",
                NextPartition::letter(raw),
            )
        }
    };
    let to_sectors = |bytes: u64, what: &str| -> Result<i32> {
        if !bytes.is_multiple_of(secsize) {
            bail!(
                "NeXT disk label: {what} of {bytes} bytes is not a whole number of the label's \
                 {secsize}-byte sectors"
            );
        }
        Ok((bytes / secsize) as i32)
    };
    let to_base = |start_lba: u64| -> Result<i32> {
        let byte = start_lba.saturating_mul(512);
        let sector = to_sectors(byte, "start")?;
        (sector as i64 - front as i64)
            .try_into()
            .ok()
            .filter(|_| byte >= front * secsize)
            .ok_or_else(|| {
                anyhow!(
                    "NeXT disk label: LBA {start_lba} is inside the {}-byte front porch the label \
                     copies live in",
                    front * secsize,
                )
            })
    };

    for edit in edits {
        match edit {
            PartitionTableEdit::ResizeEntry {
                index,
                new_size_bytes,
            } => {
                let slot = resolve(*index)?;
                let size = to_sectors(*new_size_bytes, "size")?;
                let base = live(&buf)?.partitions[slot].base;
                set_partition_extent(&mut buf, slot, base, size);
                log_cb(&format!(
                    "NeXT disk label: slot {slot} ({}) resized to {size} sectors of {secsize}",
                    NextPartition::letter(slot),
                ));
            }
            PartitionTableEdit::MoveEntry {
                index,
                new_start_lba,
            } => {
                let slot = resolve(*index)?;
                let base = to_base(*new_start_lba)?;
                let size = live(&buf)?.partitions[slot].size;
                set_partition_extent(&mut buf, slot, base, size);
                log_cb(&format!(
                    "NeXT disk label: slot {slot} ({}) moved to p_base {base}",
                    NextPartition::letter(slot),
                ));
            }
            PartitionTableEdit::DeleteEntry { index } => {
                let slot = resolve(*index)?;
                clear_partition(&mut buf, slot);
                log_cb(&format!(
                    "NeXT disk label: slot {slot} ({}) cleared",
                    NextPartition::letter(slot),
                ));
                if buf[0xBC] == NextPartition::letter(slot) as u8 {
                    log_cb(
                        "NeXT disk label: warning - d_rootpartition still names that slot; \
                         point it at a live one with `partmap set-bootable`",
                    );
                }
            }
            PartitionTableEdit::AddEntry {
                start_lba,
                size_bytes,
                type_string,
                ..
            } => {
                let now = live(&buf)?;
                let free = (0..N_PARTITIONS)
                    .find(|i| now.partitions.get(*i).is_none_or(|p| p.is_empty()))
                    .ok_or_else(|| anyhow!("NeXT disk label: all 8 slots are in use"))?;
                write_partition(
                    &mut buf,
                    free,
                    &NextPartitionSpec {
                        base: to_base(*start_lba)?,
                        size: to_sectors(*size_bytes, "size")?,
                        fs_type: type_string
                            .clone()
                            .filter(|t| !t.trim().is_empty())
                            .unwrap_or_else(|| "4.3BSD".to_string()),
                        ..Default::default()
                    },
                );
                log_cb(&format!(
                    "NeXT disk label: slot {free} ({}) added",
                    NextPartition::letter(free),
                ));
            }
            PartitionTableEdit::ChangeType {
                index,
                new_type_string,
                ..
            } => {
                let slot = resolve(*index)?;
                let text = new_type_string.as_deref().map(str::trim).ok_or_else(|| {
                    anyhow!(
                        "NeXT disk label: p_type is an 8-byte name, not a number -- pass \
                         --type-string (try `partmap types --table next`)"
                    )
                })?;
                if text.len() > 7 {
                    bail!("NeXT disk label: p_type holds 7 characters, '{text}' is longer");
                }
                set_partition_type(&mut buf, slot, text);
                log_cb(&format!("NeXT disk label: slot {slot} typed '{text}'"));
            }
            PartitionTableEdit::SetBootable { index, bootable } => {
                if !*bootable {
                    bail!(
                        "NeXT disk label: d_rootpartition always names one slot, so a root slot \
                         can be moved but not cleared"
                    );
                }
                let slot = resolve(*index)?;
                buf[0xBC] = NextPartition::letter(slot) as u8;
                log_cb(&format!(
                    "NeXT disk label: d_rootpartition set to '{}'",
                    NextPartition::letter(slot),
                ));
            }
        }
    }

    // The driver bounds I/O by the label's cylinders, so a grown disk needs them too.
    if disk_size_bytes > 0 {
        let cyls = crate::next::grow_geometry(&mut buf, disk_size_bytes);
        if cyls != label.ncylinders {
            log_cb(&format!(
                "NeXT disk label: d_ncylinders {} -> {cyls}",
                label.ncylinders
            ));
        }
    }
    check_next_layout(&buf, secsize, front, disk_size_bytes)?;
    // v1/v2 labels keep their checksum after dl_bad; stamping v3's offset
    // there left the real sum stale and every copy unreadable.
    NextDiskLabel::stamp_checksum(&mut buf, label.version);
    write_copies(file, &buf, &copies)?;
    log_cb(&format!(
        "NeXT disk label: rewrote {} copy/copies at block(s) {}",
        copies.len(),
        copies
            .iter()
            .map(|b| b.to_string())
            .collect::<Vec<_>>()
            .join(", "),
    ));
    Ok(())
}

/// Reject overlap or a partition running past the medium, reading the edited
/// buffer back through the parser so the check sees what a reader will.
fn check_next_layout(buf: &[u8], secsize: u64, front: u64, disk_size: u64) -> Result<()> {
    let label = crate::next::NextDiskLabel::parse(buf, 0)
        .map_err(|e| anyhow!("NeXT disk label: edited label no longer parses: {e}"))?;
    let live: Vec<_> = label.browsable_partitions().collect();
    for (i, p) in &live {
        let end = p.start_byte.saturating_add(p.size_bytes);
        if disk_size > 0 && end > disk_size {
            bail!(
                "NeXT disk label: partition {} ends at byte {end}, past the {disk_size}-byte disk",
                crate::next::NextPartition::letter(*i),
            );
        }
        if p.start_byte < front * secsize {
            bail!(
                "NeXT disk label: partition {} starts inside the front porch",
                crate::next::NextPartition::letter(*i),
            );
        }
        for (j, q) in &live {
            if j <= i {
                continue;
            }
            let qend = q.start_byte.saturating_add(q.size_bytes);
            if p.start_byte < qend && q.start_byte < end {
                bail!(
                    "NeXT disk label: partitions {} and {} overlap",
                    crate::next::NextPartition::letter(*i),
                    crate::next::NextPartition::letter(*j),
                );
            }
        }
    }
    Ok(())
}

/// Solaris x86 VTOC. Slice offsets are sectors *relative to the Solaris MBR
/// partition*, so every edit is translated from the absolute LBA the caller
/// speaks and checked against that partition's extent.
fn apply_solaris_x86_edits(
    file: &mut (impl Read + Write + Seek),
    mbr: &Mbr,
    label: &crate::solaris_x86::SolarisX86Label,
    edits: &[PartitionTableEdit],
    disk_size_bytes: u64,
    log_cb: &mut impl FnMut(&str),
) -> Result<()> {
    use crate::solaris_x86::{
        data_area_sectors, get_slice, set_slice, stamp_checksum, write_label, N_SLICES, VTOC_SECTOR,
    };
    use crate::sun::{tag_from_text, tag_name};

    let start = label.partition_start_lba;
    file.seek(SeekFrom::Start((start + VTOC_SECTOR) * 512))?;
    let mut sector = [0u8; 512];
    file.read_exact(&mut sector)?;

    // A Solaris partition last on the disk follows the disk: its MBR entry and the label's geometry.
    let mut mbr0 = [0u8; 512];
    file.seek(SeekFrom::Start(0))?;
    file.read_exact(&mut mbr0)?;
    let grown = fit_solaris_partition(mbr, label, &mut sector, mbr0, disk_size_bytes / 512)?;
    // The label's own `dkl_ncyl` stops short of the alternate cylinders, so it
    // is the tighter bound; fall back to what the MBR entry says.
    let part_sectors = grown.map_or(label.partition_sectors, |g| u64::from(g.0));
    let bound = data_area_sectors(&sector)
        .filter(|n| *n <= part_sectors)
        .unwrap_or(part_sectors);
    let resolve = |raw: usize| -> Result<usize> {
        if label.browsable_slices().any(|(i, _)| i == raw) {
            Ok(raw)
        } else if raw >= crate::solaris_x86::MBR_INDEX_BASE {
            // Indexes past the slices are the disk's other MBR entries.
            bail!(
                "Solaris x86 VTOC: partition {raw} is an MBR entry outside the Solaris \
                 partition, not a slice; only the VTOC slices are editable here"
            )
        } else {
            bail!("Solaris x86 VTOC: slice {raw} is not a listed slice")
        }
    };
    let to_relative = |lba: u64| -> Result<u32> {
        lba.checked_sub(start)
            .and_then(|r| u32::try_from(r).ok())
            .ok_or_else(|| {
                anyhow!(
                    "Solaris x86 VTOC: LBA {lba} is outside the Solaris partition, which starts \
                     at LBA {start}"
                )
            })
    };
    let to_sectors = |bytes: u64| -> Result<u32> {
        u32::try_from(bytes / 512).map_err(|_| {
            anyhow!(
                "Solaris x86 VTOC: {bytes} bytes is more slice than a \
                                          32-bit sector count can hold"
            )
        })
    };
    let tag_of = |string: &Option<String>, byte: u8| -> Result<u16> {
        if let Some(text) = string.as_deref().map(str::trim).filter(|t| !t.is_empty()) {
            return tag_from_text(text).ok_or_else(|| {
                anyhow!(
                    "Solaris x86 VTOC: '{text}' is not a slice tag (try \
                     `partmap types --table solaris-x86`)"
                )
            });
        }
        Ok(u16::from(byte))
    };

    for edit in edits {
        match edit {
            PartitionTableEdit::ResizeEntry {
                index,
                new_size_bytes,
            } => {
                let slot = resolve(*index)?;
                let (tag, flag, rel, _) = get_slice(&sector, slot).unwrap_or_default();
                set_slice(
                    &mut sector,
                    slot,
                    tag,
                    flag,
                    rel,
                    to_sectors(*new_size_bytes)?,
                );
                log_cb(&format!("Solaris x86 VTOC: slice {slot} resized"));
            }
            PartitionTableEdit::MoveEntry {
                index,
                new_start_lba,
            } => {
                let slot = resolve(*index)?;
                let (tag, flag, _, size) = get_slice(&sector, slot).unwrap_or_default();
                let rel = to_relative(*new_start_lba)?;
                set_slice(&mut sector, slot, tag, flag, rel, size);
                log_cb(&format!(
                    "Solaris x86 VTOC: slice {slot} moved to partition-relative sector {rel}"
                ));
            }
            PartitionTableEdit::DeleteEntry { index } => {
                let slot = resolve(*index)?;
                set_slice(&mut sector, slot, 0, 0, 0, 0);
                log_cb(&format!("Solaris x86 VTOC: slice {slot} cleared"));
            }
            PartitionTableEdit::AddEntry {
                start_lba,
                size_bytes,
                partition_type,
                type_string,
                ..
            } => {
                // Slices 2, 8 and 9 are the label's own backup, boot and
                // alternates, so a new slice never lands in one.
                let free = (0..N_SLICES)
                    .filter(|i| !matches!(i, 2 | 8 | 9))
                    .find(|i| get_slice(&sector, *i).is_none_or(|(_, _, _, size)| size == 0))
                    .ok_or_else(|| anyhow!("Solaris x86 VTOC: every slice is in use"))?;
                let tag = tag_of(type_string, *partition_type)?;
                set_slice(
                    &mut sector,
                    free,
                    tag,
                    0,
                    to_relative(*start_lba)?,
                    to_sectors(*size_bytes)?,
                );
                log_cb(&format!(
                    "Solaris x86 VTOC: slice {free} added as {}",
                    tag_name(tag),
                ));
            }
            PartitionTableEdit::ChangeType {
                index,
                new_type_byte,
                new_type_string,
            } => {
                let slot = resolve(*index)?;
                let (_, flag, rel, size) = get_slice(&sector, slot).unwrap_or_default();
                let tag = tag_of(new_type_string, *new_type_byte)?;
                set_slice(&mut sector, slot, tag, flag, rel, size);
                log_cb(&format!(
                    "Solaris x86 VTOC: slice {slot} tagged {}",
                    tag_name(tag),
                ));
            }
            PartitionTableEdit::SetBootable { .. } => {
                bail!(
                    "Solaris x86 VTOC: a slice has no boot flag -- the bootable bit lives on the \
                     MBR entry that hosts the label, not on the slices inside it"
                );
            }
        }
    }

    check_solaris_layout(&sector, bound)?;
    if mbr.entries.get(label.mbr_slot).is_none_or(|e| e.is_empty()) {
        bail!("Solaris x86 VTOC: the MBR entry hosting the label has gone");
    }
    stamp_checksum(&mut sector);
    if let Some((sectors, mbr0)) = grown {
        file.seek(SeekFrom::Start(0))?;
        file.write_all(&mbr0)?;
        log_cb(&format!(
            "MBR: the Solaris partition now holds {sectors} sectors (its label's cylinders follow)"
        ));
    }
    write_label(file, start, &sector)?;
    log_cb(&format!(
        "Solaris x86 VTOC: rewrote the label in sector {} of the Solaris partition",
        VTOC_SECTOR,
    ));
    Ok(())
}

/// The Solaris MBR partition's new size and MBR sector when it should end with the disk (no other
/// MBR entry follows it); the label's geometry in `sector` is updated to match.
fn fit_solaris_partition(
    mbr: &Mbr,
    label: &crate::solaris_x86::SolarisX86Label,
    sector: &mut [u8; 512],
    mut mbr0: [u8; 512],
    disk_sectors: u64,
) -> Result<Option<(u32, [u8; 512])>> {
    use crate::solaris_x86::{resize_geometry, sectors_per_cylinder};
    let start = label.partition_start_lba;
    let end = start + label.partition_sectors;
    let Some(spc) = sectors_per_cylinder(sector) else {
        return Ok(None);
    };
    let follows = mbr
        .entries
        .iter()
        .enumerate()
        .any(|(i, e)| i != label.mbr_slot && !e.is_empty() && u64::from(e.start_lba) >= end);
    let new_sectors = (disk_sectors.saturating_sub(start) / spc) * spc;
    if follows || new_sectors == label.partition_sectors || new_sectors == 0 {
        return Ok(None);
    }
    let new32 = u32::try_from(new_sectors)
        .map_err(|_| anyhow!("the Solaris partition would be past what an MBR entry holds"))?;
    resize_geometry(sector, new_sectors)?;
    crate::mbr_logical::resize_primary_entry(&mut mbr0, label.mbr_slot, new32);
    Ok(Some((new32, mbr0)))
}

/// Reject a slice past the label's data area, or partially overlapping
/// another. Containment is allowed: the backup alias wraps every real slice,
/// which is how the label spells "the whole partition".
fn check_solaris_layout(sector: &[u8; 512], bound: u64) -> Result<()> {
    use crate::solaris_x86::{get_slice, N_SLICES};

    let live: Vec<(usize, u64, u64)> = (0..N_SLICES)
        .filter_map(|i| get_slice(sector, i).map(|s| (i, s)))
        .filter(|(_, (_, _, _, size))| *size > 0)
        .map(|(i, (_, _, start, size))| (i, u64::from(start), u64::from(start) + u64::from(size)))
        .collect();
    for (i, a0, a1) in &live {
        if *a1 > bound {
            bail!(
                "Solaris x86 VTOC: slice {i} ends at partition-relative sector {a1}, past the \
                 {bound}-sector data area"
            );
        }
        for (j, b0, b1) in &live {
            if j <= i {
                continue;
            }
            let contains = (a0 <= b0 && a1 >= b1) || (b0 <= a0 && b1 >= a1);
            if !contains && a0 < b1 && b0 < a1 {
                bail!("Solaris x86 VTOC: slices {i} [{a0}..{a1}) and {j} [{b0}..{b1}) overlap");
            }
        }
    }
    Ok(())
}

fn apply_sgi_dklabel_edits(
    file: &mut (impl Read + Write + Seek),
    label: &crate::sgi_dklabel::SgiDiskLabel,
    edits: &[PartitionTableEdit],
    disk_size_bytes: u64,
    log_cb: &mut impl FnMut(&str),
) -> Result<()> {
    use crate::sgi_dklabel::{apply_byte_order, OFF_BOOTFS, OFF_MAP, SGI_DKLABEL_NFS};
    use byteorder::{BigEndian, ByteOrder};

    file.seek(SeekFrom::Start(0))?;
    let mut sector = [0u8; 512];
    file.read_exact(&mut sector)?;
    apply_byte_order(label.byte_order, &mut sector);

    let mut map = label.map.clone();
    map.resize(
        SGI_DKLABEL_NFS,
        crate::sgi_dklabel::SgiDiskMap { base: 0, size: 0 },
    );
    let mut bootfs = sector[OFF_BOOTFS];
    let total_blocks = fit32(disk_size_bytes / 512, "disk size")?;
    // Only slots the table actually lists may be edited: an empty or
    // whole-disk wrapper slot is not a partition the caller can have meant.
    let resolve = |raw: usize| -> Result<usize> {
        if label.browsable_slots().any(|(i, _)| i == raw) {
            Ok(raw)
        } else {
            bail!(
                "SGI disk label: slot {raw} is not a listed partition (listed: {})",
                label
                    .browsable_slots()
                    .map(|(i, _)| i.to_string())
                    .collect::<Vec<_>>()
                    .join(", ")
            )
        }
    };

    for edit in edits {
        match edit {
            PartitionTableEdit::ResizeEntry {
                index,
                new_size_bytes,
            } => {
                let raw = resolve(*index)?;
                let slot = slot_mut(&mut map, raw)?;
                slot.size = fit32(*new_size_bytes / 512, "partition size")?;
                log_cb(&format!(
                    "SGI disk label: slot {raw} resized to {} blocks",
                    slot.size
                ));
            }
            PartitionTableEdit::MoveEntry {
                index,
                new_start_lba,
            } => {
                let raw = resolve(*index)?;
                let slot = slot_mut(&mut map, raw)?;
                slot.base = fit32(*new_start_lba, "start LBA")?;
                log_cb(&format!(
                    "SGI disk label: slot {raw} moved to block {}",
                    slot.base
                ));
            }
            PartitionTableEdit::DeleteEntry { index } => {
                let raw = resolve(*index)?;
                let slot = slot_mut(&mut map, raw)?;
                slot.base = 0;
                slot.size = 0;
                log_cb(&format!("SGI disk label: slot {raw} cleared"));
            }
            PartitionTableEdit::AddEntry {
                start_lba,
                size_bytes,
                ..
            } => {
                let free = map
                    .iter()
                    .position(|m| m.size == 0)
                    .ok_or_else(|| anyhow!("SGI disk label: all 8 slots are in use"))?;
                map[free].base = fit32(*start_lba, "start LBA")?;
                map[free].size = fit32(*size_bytes / 512, "partition size")?;
                log_cb(&format!(
                    "SGI disk label: slot {free} added at block {} for {} blocks",
                    map[free].base, map[free].size
                ));
            }
            PartitionTableEdit::SetBootable { index, bootable } => {
                if !*bootable {
                    bail!(
                        "SGI disk label: d_bootfs always names one slot, so a boot slot can be \
                         moved but not cleared"
                    );
                }
                let raw = resolve(*index)?;
                bootfs = raw as u8;
                log_cb(&format!("SGI disk label: d_bootfs set to slot {raw}"));
            }
            PartitionTableEdit::ChangeType { .. } => {
                bail!(
                    "SGI disk label: slots have no type field - a slot's role comes from \
                     d_bootfs / d_swapfs / d_rootfs, not from a per-slot type"
                );
            }
        }
    }

    check_dklabel_layout(&map, total_blocks)?;

    for (i, m) in map.iter().enumerate() {
        let o = OFF_MAP + i * 8;
        BigEndian::write_u32(&mut sector[o..o + 4], m.base);
        BigEndian::write_u32(&mut sector[o + 4..o + 8], m.size);
    }
    sector[OFF_BOOTFS] = bootfs;
    // `d_rootnotboot` / `d_rootfs` are left exactly as found, so a disk that
    // boots from its root keeps doing so.

    apply_byte_order(label.byte_order, &mut sector);
    file.seek(SeekFrom::Start(0))?;
    file.write_all(&sector)?;
    file.flush()?;
    Ok(())
}

fn slot_mut(
    map: &mut [crate::sgi_dklabel::SgiDiskMap],
    index: usize,
) -> Result<&mut crate::sgi_dklabel::SgiDiskMap> {
    map.get_mut(index)
        .ok_or_else(|| anyhow!("SGI disk label: slot {index} out of range (0..7)"))
}

/// Reject partial overlap or a slot past the disk. Containment is allowed: a
/// slot wrapping another is how the label spells "the whole drive".
fn check_dklabel_layout(map: &[crate::sgi_dklabel::SgiDiskMap], total_blocks: u32) -> Result<()> {
    for (i, m) in map.iter().enumerate() {
        if m.size == 0 {
            continue;
        }
        let end = m.base as u64 + m.size as u64;
        if total_blocks > 0 && end > total_blocks as u64 {
            bail!(
                "SGI disk label: slot {i} runs to block {end}, past the {total_blocks}-block disk"
            );
        }
        for (j, n) in map.iter().enumerate().skip(i + 1) {
            if n.size == 0 {
                continue;
            }
            let (a0, a1) = (m.base as u64, end);
            let (b0, b1) = (n.base as u64, n.base as u64 + n.size as u64);
            let contains = (a0 <= b0 && a1 >= b1) || (b0 <= a0 && b1 >= a1);
            if !contains && a0 < b1 && b0 < a1 {
                bail!("SGI disk label: slots {i} [{a0}..{a1}) and {j} [{b0}..{b1}) overlap");
            }
        }
    }
    Ok(())
}

/// Map an [`PartitionTableEdit::AddEntry`]/[`PartitionTableEdit::ChangeType`]
/// type byte/string into the SGI partition-type discriminant. The string form
/// is shared with `new hd sgi` via `provision::sgi_type_from_text`, which also
/// takes a raw decimal / hex discriminant; the byte form accepts the synthetic
/// 0xA0 / 0xA1 `PartitionTable::partitions` hands out.
fn parse_sgi_type(byte: u8, type_string: Option<&str>) -> SgiPartitionType {
    if let Some(raw) = type_string.and_then(crate::sgi::type_from_text) {
        return SgiPartitionType::from_raw(raw);
    }
    match byte {
        SGI_TYPE_BYTE_XFS => SgiPartitionType::Xfs,
        SGI_TYPE_BYTE_EFS => SgiPartitionType::Efs,
        _ => SgiPartitionType::Unknown(byte as u32),
    }
}

fn apply_sgi_edits(
    file: &mut (impl Read + Write + Seek),
    vh: &SgiVolumeHeader,
    edits: &[PartitionTableEdit],
    log_cb: &mut impl FnMut(&str),
) -> Result<()> {
    use crate::sgi::SGI_NUM_PARTITIONS;

    // Work on a clone so we can roll the in-memory state forward, then
    // serialize the whole sector once at the end (checksum is recomputed by
    // `SgiVolumeHeader::to_bytes`).
    let mut patched = vh.clone();
    // Ensure the partitions vec has exactly SGI_NUM_PARTITIONS slots so
    // index-based edits don't go out of range on disks whose parser
    // truncated trailing empty entries.
    while patched.partitions.len() < SGI_NUM_PARTITIONS {
        patched.partitions.push(SgiPartitionEntry {
            blocks: 0,
            first: 0,
            partition_type_raw: 0,
        });
    }

    for edit in edits {
        match edit {
            PartitionTableEdit::ResizeEntry {
                index,
                new_size_bytes,
            } => {
                let entry = patched
                    .partitions
                    .get_mut(*index)
                    .ok_or_else(|| anyhow!("SGI partition slot {} out of range (max 15)", index))?;
                let new_blocks = fit32(*new_size_bytes / 512, "partition size")?;
                entry.blocks = new_blocks;
                log_cb(&format!(
                    "Resized SGI partition slot {} to {} sectors",
                    index, new_blocks
                ));
            }
            PartitionTableEdit::MoveEntry {
                index,
                new_start_lba,
            } => {
                let entry = patched
                    .partitions
                    .get_mut(*index)
                    .ok_or_else(|| anyhow!("SGI partition slot {} out of range (max 15)", index))?;
                entry.first = fit32(*new_start_lba, "start LBA")?;
                log_cb(&format!(
                    "Moved SGI partition slot {} to LBA {}",
                    index, new_start_lba
                ));
            }
            PartitionTableEdit::ChangeType {
                index,
                new_type_byte,
                new_type_string,
            } => {
                let entry = patched
                    .partitions
                    .get_mut(*index)
                    .ok_or_else(|| anyhow!("SGI partition slot {} out of range (max 15)", index))?;
                let new_type = parse_sgi_type(*new_type_byte, new_type_string.as_deref()).as_u32();
                entry.partition_type_raw = new_type;
                log_cb(&format!(
                    "Changed SGI partition slot {} type to {}",
                    index,
                    SgiPartitionType::from_raw(new_type).display_name(),
                ));
            }
            PartitionTableEdit::DeleteEntry { index } => {
                // SGI uses fixed 16 slots — clear in place rather than
                // removing, so subsequent edits' indices stay stable.
                let entry = patched
                    .partitions
                    .get_mut(*index)
                    .ok_or_else(|| anyhow!("SGI partition slot {} out of range (max 15)", index))?;
                entry.blocks = 0;
                entry.first = 0;
                entry.partition_type_raw = 0;
                log_cb(&format!("Cleared SGI partition slot {}", index));
            }
            PartitionTableEdit::AddEntry {
                start_lba,
                size_bytes,
                partition_type,
                type_string,
                ..
            } => {
                // SGI has 16 fixed slots. Find the first empty one — but
                // refuse to touch slots 8 (VOLHDR) and 10 (VOLUME) since
                // those are reserved disk-wide wrappers. (They're filtered
                // out of the editor's view by .partitions(), so the user
                // won't see them, but defensive check anyway.)
                let new_type = parse_sgi_type(*partition_type, type_string.as_deref());
                let slot = patched
                    .partitions
                    .iter()
                    .enumerate()
                    .find(|(i, e)| e.is_empty() && *i != 8 && *i != 10)
                    .map(|(i, _)| i)
                    .ok_or_else(|| {
                        anyhow!("no empty SGI partition slot available (all 16 used)")
                    })?;
                patched.partitions[slot] = SgiPartitionEntry {
                    blocks: fit32(*size_bytes / 512, "partition size")?,
                    first: fit32(*start_lba, "start LBA")?,
                    partition_type_raw: new_type.as_u32(),
                };
                log_cb(&format!(
                    "Added SGI partition in slot {} ({}, {} sectors at LBA {})",
                    slot,
                    new_type.display_name(),
                    size_bytes / 512,
                    start_lba,
                ));
            }
            PartitionTableEdit::SetBootable { .. } => {
                // SGI has no per-entry bootable flag. The bootable selection
                // lives in the volume header's `root_part_num` field, which
                // we're not yet exposing through the editor.
                log_cb("SetBootable: ignored on SGI (root partition is set in volume header)");
            }
        }
    }

    // Serialize the patched header (recomputes the sector checksum) and
    // write it back to sector 0.
    let sector = patched.to_bytes();
    file.seek(SeekFrom::Start(0))?;
    file.write_all(&sector)?;
    file.flush()?;
    log_cb("SGI volume header updated (sector 0)");

    Ok(())
}
