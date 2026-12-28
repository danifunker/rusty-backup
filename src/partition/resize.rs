//! In-place partition resizing: physically move partition data within an image
//! file or device, update the partition table, and patch filesystem metadata.

use std::io::{Read, Seek, SeekFrom, Write};

use anyhow::{bail, Context, Result};

use super::editor::{self, PartitionTableEdit};
use super::{PartitionInfo, PartitionTable};

/// Chunk size for data copy operations (256 KiB).
const CHUNK_SIZE: usize = 256 * 1024;

/// Describes one partition's resize/move plan.
#[derive(Debug, Clone, serde::Serialize, serde::Deserialize)]
pub struct PartitionResizePlan {
    pub index: usize,
    pub old_start_lba: u64,
    pub old_size_bytes: u64,
    pub new_start_lba: u64,
    pub new_size_bytes: u64,
    /// True if partition data must be relocated on disk.
    pub needs_data_move: bool,
    /// Byte offset change: positive = moved forward, negative = moved backward.
    pub move_delta_bytes: i64,
}

/// Compute a resize plan for the given partitions.
///
/// `desired_sizes` maps partition index → new size in bytes.
/// Only the listed partitions are resized; others keep their original size.
/// Subsequent partitions are shifted so nothing overlaps.
///
/// Returns one `PartitionResizePlan` entry per primary/extended partition
/// (logical partitions are skipped with an error if someone tries to resize them).
pub fn compute_resize_plan(
    partitions: &[PartitionInfo],
    desired_sizes: &[(usize, u64)],
    alignment_sectors: u64,
    disk_size_bytes: u64,
) -> Result<Vec<PartitionResizePlan>> {
    // Build a size lookup from desired_sizes
    let mut size_map: std::collections::HashMap<usize, u64> =
        desired_sizes.iter().cloned().collect();
    // Logicals change first: the container takes the size they need, and the primaries follow it.
    let (logical_plans, container) = plan_logical_resizes(partitions, &size_map)?;
    if let Some((index, size)) = container {
        size_map.insert(index, size);
    }

    // Work with primary/non-logical partitions sorted by start LBA
    let mut primaries: Vec<&PartitionInfo> = partitions.iter().filter(|p| !p.is_logical).collect();
    primaries.sort_by_key(|p| p.start_lba);

    let mut plans = Vec::new();
    // Track cumulative shift in bytes from all prior partitions' size changes
    let mut cumulative_shift: i64 = 0;

    for p in &primaries {
        let new_size = size_map.get(&p.index).copied().unwrap_or(p.size_bytes);
        let size_delta = new_size as i64 - p.size_bytes as i64;

        // New start = old start + cumulative shift from prior partitions
        let old_start_bytes = p.start_lba * 512;
        let new_start_bytes_raw = (old_start_bytes as i64 + cumulative_shift) as u64;

        // Align a start that moves; one nothing ahead of it shifted stays where it is.
        let new_start_bytes = if alignment_sectors > 0 && cumulative_shift != 0 {
            let align_bytes = alignment_sectors * 512;
            // Round up to alignment boundary, but keep sector 0 partitions at 0
            if new_start_bytes_raw == 0 {
                0
            } else {
                new_start_bytes_raw.div_ceil(align_bytes) * align_bytes
            }
        } else {
            new_start_bytes_raw
        };

        let new_start_lba = new_start_bytes / 512;
        let move_delta = new_start_bytes as i64 - old_start_bytes as i64;
        // A Unix swap slice holds nothing across a boot, so it moves in the label alone.
        let needs_move = move_delta != 0 && !is_label_swap(p);

        // Check it fits on disk
        if new_start_bytes + new_size > disk_size_bytes {
            bail!(
                "Partition {} would end at {} which exceeds disk size {}",
                p.index,
                disk_core::display::format_size(new_start_bytes + new_size),
                disk_core::display::format_size(disk_size_bytes),
            );
        }

        plans.push(PartitionResizePlan {
            index: p.index,
            old_start_lba: p.start_lba,
            old_size_bytes: p.size_bytes,
            new_start_lba,
            new_size_bytes: new_size,
            needs_data_move: needs_move,
            move_delta_bytes: move_delta,
        });

        // The shift that this partition's size change imposes on all subsequent partitions
        cumulative_shift += size_delta;
        // Also account for any alignment padding that was added
        let alignment_padding = new_start_bytes as i64 - new_start_bytes_raw as i64;
        if alignment_padding != 0 {
            cumulative_shift += alignment_padding;
        }
    }

    // Validate no overlaps in the new layout
    for i in 1..plans.len() {
        let prev_end = plans[i - 1].new_start_lba * 512 + plans[i - 1].new_size_bytes;
        let curr_start = plans[i].new_start_lba * 512;
        if prev_end > curr_start {
            bail!(
                "Partitions {} and {} would overlap after resize (end {} > start {})",
                plans[i - 1].index,
                plans[i].index,
                disk_core::display::format_size(prev_end),
                disk_core::display::format_size(curr_start),
            );
        }
    }

    if !logical_plans.is_empty() {
        if let Some(c) = plans
            .iter()
            .find(|c| Some(c.index) == container.map(|c| c.0))
        {
            if c.needs_data_move {
                bail!(
                    "Logical partitions can only be resized when their extended partition \
                     stays where it is"
                );
            }
        }
        for p in &logical_plans {
            if p.new_start_lba * 512 + p.new_size_bytes > disk_size_bytes {
                bail!(
                    "Partition {} would end at {} which exceeds disk size {}",
                    p.index + 1,
                    disk_core::display::format_size(p.new_start_lba * 512 + p.new_size_bytes),
                    disk_core::display::format_size(disk_size_bytes),
                );
            }
        }
    }
    plans.extend(logical_plans);
    Ok(plans)
}

/// A swap slice of a Sun, BSD or Solaris label: no header, so its contents need not travel.
/// MBR type 0x82 is left out: Linux swap keeps its signature in its first page.
pub fn is_label_swap(p: &PartitionInfo) -> bool {
    p.partition_type_byte == 0 && p.type_name.to_ascii_lowercase().contains("swap")
}

/// The logicals' plans, and the extended container's new `(index, size)` when it changes.
type LogicalPlans = (Vec<PartitionResizePlan>, Option<(usize, u64)>);

/// Plans for the logical partitions in `sizes`: each one after a resized logical shifts by the
/// change, keeping its EBR the same distance before it. Also the container's new size, if any.
fn plan_logical_resizes(
    partitions: &[PartitionInfo],
    sizes: &std::collections::HashMap<usize, u64>,
) -> Result<LogicalPlans> {
    let mut logicals: Vec<&PartitionInfo> = partitions.iter().filter(|p| p.is_logical).collect();
    logicals.sort_by_key(|p| p.start_lba);
    if !logicals
        .iter()
        .any(|p| sizes.get(&p.index).is_some_and(|&s| s != p.size_bytes))
    {
        return Ok((Vec::new(), None));
    }
    let Some(container) = partitions.iter().find(|p| p.is_extended_container) else {
        bail!("Logical partitions without an extended partition cannot be resized");
    };
    let mut plans = Vec::new();
    let mut shift: i64 = 0;
    for p in &logicals {
        let new_size = sizes.get(&p.index).copied().unwrap_or(p.size_bytes);
        if new_size % 512 != 0 || new_size == 0 {
            bail!(
                "Logical partition {} must be whole 512-byte sectors, not {new_size} bytes",
                p.index + 1
            );
        }
        let new_start = (p.start_lba as i64 * 512 + shift) as u64 / 512;
        if new_size != p.size_bytes || shift != 0 {
            plans.push(PartitionResizePlan {
                index: p.index,
                old_start_lba: p.start_lba,
                old_size_bytes: p.size_bytes,
                new_start_lba: new_start,
                new_size_bytes: new_size,
                needs_data_move: shift != 0,
                move_delta_bytes: shift,
            });
        }
        shift += new_size as i64 - p.size_bytes as i64;
    }
    let last = logicals.last().expect("at least one logical changes");
    let old_last_end = last.start_lba * 512 + last.size_bytes;
    let new_last_end = (old_last_end as i64 + shift) as u64;
    let ext_end = container.start_lba * 512 + container.size_bytes;
    // A container with room past its last logical keeps it, as part_tables::mbr_logical does.
    let new_ext_end = match ext_end <= old_last_end {
        true => new_last_end,
        false => ext_end.max(new_last_end),
    };
    Ok((
        plans,
        Some((container.index, new_ext_end - container.start_lba * 512)),
    ))
}

/// Name the container when `file`'s bytes are not the disk (dynamic VHD, QCOW2,
/// sparse VMDK, CHD); `None` for raw and for a fixed VHD, whose cookie is the same.
fn unexpandable_container(
    file: &mut (impl Read + Seek),
    size: u64,
) -> std::io::Result<Option<&'static str>> {
    let mut head = [0u8; 8];
    file.seek(SeekFrom::Start(0))?;
    let n = file.read(&mut head)?;
    if n >= 8 && &head == b"MComprHD" {
        return Ok(Some("CHD"));
    }
    if n >= 4 && &head[..4] == dsk_vm::qcow2::QCOW2_MAGIC {
        return Ok(Some("QCOW2"));
    }
    if n >= 4 && &head[..4] == b"KDMV" {
        return Ok(Some("sparse VMDK"));
    }
    if size >= 512 {
        let mut footer = [0u8; 512];
        file.seek(SeekFrom::Start(size - 512))?;
        file.read_exact(&mut footer)?;
        if &footer[..8] == dsk_vm::vhd::VHD_COOKIE {
            let disk_type = u32::from_be_bytes([footer[60], footer[61], footer[62], footer[63]]);
            if disk_type == dsk_vm::vhd::VHD_TYPE_DYNAMIC {
                return Ok(Some("dynamic VHD"));
            }
            if disk_type == dsk_vm::vhd::VHD_TYPE_DIFFERENCING {
                return Ok(Some("differencing VHD"));
            }
        }
    }
    Ok(None)
}

/// Check if a file is a VHD by looking for the "conectix" cookie at end - 512.
pub fn detect_vhd(file: &mut (impl Read + Seek), file_size: u64) -> bool {
    if file_size < 512 {
        return false;
    }
    let mut buf = [0u8; 8];
    if file.seek(SeekFrom::Start(file_size - 512)).is_err() {
        return false;
    }
    if file.read_exact(&mut buf).is_err() {
        return false;
    }
    &buf == b"conectix"
}

/// Shift a region of data within a file by `delta_bytes`.
///
/// - Positive delta: shift data forward (copy backward to avoid clobbering)
/// - Negative delta: shift data backward (copy forward to avoid clobbering)
/// - Zero-fills the vacated gap after the copy
///
/// `progress_cb` receives (bytes_copied, total_bytes).
pub fn shift_region(
    file: &mut (impl Read + Write + Seek),
    src_start: u64,
    src_end: u64,
    delta_bytes: i64,
    progress_cb: &mut impl FnMut(u64, u64),
) -> Result<()> {
    let data_len = src_end.saturating_sub(src_start);
    if data_len == 0 || delta_bytes == 0 {
        return Ok(());
    }

    let mut buf = vec![0u8; CHUNK_SIZE];
    let abs_delta = delta_bytes.unsigned_abs();

    if delta_bytes > 0 {
        // Shift forward: copy backward (from end to start) to avoid clobbering
        let mut remaining = data_len;
        let mut bytes_done: u64 = 0;
        while remaining > 0 {
            let chunk = remaining.min(CHUNK_SIZE as u64);
            let read_pos = src_start + remaining - chunk;

            file.seek(SeekFrom::Start(read_pos))?;
            file.read_exact(&mut buf[..chunk as usize])?;

            file.seek(SeekFrom::Start(read_pos + abs_delta))?;
            file.write_all(&buf[..chunk as usize])?;

            remaining -= chunk;
            bytes_done += chunk;
            progress_cb(bytes_done, data_len);
        }
    } else {
        // Shift backward: copy forward (from start to end) to avoid clobbering
        let mut offset: u64 = 0;
        while offset < data_len {
            let chunk = (data_len - offset).min(CHUNK_SIZE as u64);
            let read_pos = src_start + offset;

            file.seek(SeekFrom::Start(read_pos))?;
            file.read_exact(&mut buf[..chunk as usize])?;

            let write_pos = (read_pos as i64 + delta_bytes) as u64;
            file.seek(SeekFrom::Start(write_pos))?;
            file.write_all(&buf[..chunk as usize])?;

            offset += chunk;
            progress_cb(offset, data_len);
        }
    }

    // Zero-fill the vacated gap
    let zeros = vec![0u8; CHUNK_SIZE];
    let (gap_start, gap_len) = if delta_bytes > 0 {
        // Forward shift: gap is at original start
        (src_start, abs_delta.min(data_len))
    } else {
        // Backward shift: gap is at the end of where data used to be
        let gap_start = (src_end as i64 + delta_bytes) as u64;
        (gap_start, abs_delta.min(data_len))
    };

    file.seek(SeekFrom::Start(gap_start))?;
    let mut remaining = gap_len;
    while remaining > 0 {
        let n = remaining.min(CHUNK_SIZE as u64) as usize;
        file.write_all(&zeros[..n])?;
        remaining -= n as u64;
    }

    Ok(())
}

/// Apply a complete resize operation: move data, update partition table, patch filesystems.
///
/// Steps:
/// 1. Expand file if needed (image files only)
/// 2. Move data — backward moves (front-to-back)
/// 3. Move data — forward moves (back-to-front)
/// 4. Update partition table
/// 5. Patch filesystem metadata for resized/moved partitions
/// 6. Truncate file if needed (image files only)
/// 7. Regenerate VHD footer if applicable
#[allow(clippy::too_many_arguments)]
pub fn apply_resize(
    file: &mut (impl Read + Write + Seek),
    plans: &[PartitionResizePlan],
    table: &PartitionTable,
    is_device: bool,
    is_vhd: bool,
    old_disk_size: u64,
    progress_cb: &mut impl FnMut(u64, u64),
    log_cb: &mut impl FnMut(&str),
) -> Result<()> {
    // Step 0: refuse before writing anything if we can't keep a filesystem's
    // own size in step with its partition entry.
    preflight_resizable(file, plans, table, log_cb)?;

    // For VHD, the "disk size" is the data portion (excluding 512-byte footer)
    let old_data_size = if is_vhd {
        old_disk_size.saturating_sub(512)
    } else {
        old_disk_size
    };
    let new_data_end = resized_data_end(plans, table, old_data_size);

    let new_data_size = new_data_end.max(old_data_size);
    let new_file_size = if is_vhd {
        new_data_size + 512
    } else {
        new_data_size
    };

    // The table edit is rehearsed first: once data has moved, a refused edit strands it (PAR-001).
    let infos = table.partitions();
    let is_logical = |index: usize| infos.iter().any(|p| p.index == index && p.is_logical);
    let mut edits = Vec::new();
    for plan in plans.iter().filter(|p| !is_logical(p.index)) {
        if plan.new_size_bytes != plan.old_size_bytes {
            edits.push(PartitionTableEdit::ResizeEntry {
                index: plan.index,
                new_size_bytes: plan.new_size_bytes,
            });
        }
        if plan.new_start_lba != plan.old_start_lba {
            edits.push(PartitionTableEdit::MoveEntry {
                index: plan.index,
                new_start_lba: plan.new_start_lba,
            });
        }
    }
    // The EBRs are rebuilt from the chain as it is now, before any data moves over it.
    let changes: Vec<part_tables::mbr_logical::LogicalChange> = plans
        .iter()
        .filter(|p| is_logical(p.index))
        .map(|p| part_tables::mbr_logical::LogicalChange {
            old_start_lba: p.old_start_lba,
            new_start_lba: p.new_start_lba,
            new_sectors: p.new_size_bytes / 512,
        })
        .collect();
    let ebr_writes = match changes.is_empty() {
        true => Vec::new(),
        false => part_tables::mbr_logical::plan_logical_relayout(file, &changes, new_data_size)
            .context("The logical partitions can't take this resize; nothing has been written")?,
    };

    if !edits.is_empty() {
        let warnings = editor::validate_edits(table, &edits, new_data_size)
            .context("The partition table can't take this resize; nothing has been written")?;
        for w in warnings {
            log_cb(&format!("Warning: {w}"));
        }
        let mut rehearsal = super::overlay::Overlay::new(&mut *file);
        editor::apply_edits(&mut rehearsal, table, &edits, new_data_size, &mut |_| {})
            .context("The partition table can't take this resize; nothing has been written")?;
    }

    // Calculate total bytes to move for progress reporting
    let total_move_bytes: u64 = plans
        .iter()
        .filter(|p| p.needs_data_move)
        .map(|p| p.old_size_bytes)
        .sum();
    let mut moved_so_far: u64 = 0;

    // Step 1: Expand file if new size > old size (image files only)
    if !is_device && new_file_size > old_disk_size {
        log_cb(&format!(
            "Expanding file from {} to {}",
            disk_core::display::format_size(old_disk_size),
            disk_core::display::format_size(new_file_size),
        ));
        // We need to use set_len but we have a generic impl. We'll write zeros at the end.
        file.seek(SeekFrom::Start(new_file_size - 1))?;
        file.write_all(&[0])?;
        file.flush()?;
    }

    // Step 2: Backward moves (negative delta) — process front-to-back
    let mut backward_plans: Vec<&PartitionResizePlan> = plans
        .iter()
        .filter(|p| p.needs_data_move && p.move_delta_bytes < 0)
        .collect();
    backward_plans.sort_by_key(|p| p.old_start_lba);

    for plan in &backward_plans {
        let src_start = plan.old_start_lba * 512;
        let src_end = src_start + plan.old_size_bytes;
        log_cb(&format!(
            "Moving partition {} backward by {}",
            plan.index,
            disk_core::display::format_size(plan.move_delta_bytes.unsigned_abs()),
        ));

        let base = moved_so_far;
        shift_region(
            file,
            src_start,
            src_end,
            plan.move_delta_bytes,
            &mut |done, _total| {
                progress_cb(base + done, total_move_bytes);
            },
        )?;
        moved_so_far += plan.old_size_bytes;
    }

    // Step 3: Forward moves (positive delta) — process back-to-front
    let mut forward_plans: Vec<&PartitionResizePlan> = plans
        .iter()
        .filter(|p| p.needs_data_move && p.move_delta_bytes > 0)
        .collect();
    forward_plans.sort_by_key(|p| std::cmp::Reverse(p.old_start_lba));

    for plan in &forward_plans {
        let src_start = plan.old_start_lba * 512;
        let src_end = src_start + plan.old_size_bytes;
        log_cb(&format!(
            "Moving partition {} forward by {}",
            plan.index,
            disk_core::display::format_size(plan.move_delta_bytes.unsigned_abs()),
        ));

        let base = moved_so_far;
        shift_region(
            file,
            src_start,
            src_end,
            plan.move_delta_bytes,
            &mut |done, _total| {
                progress_cb(base + done, total_move_bytes);
            },
        )?;
        moved_so_far += plan.old_size_bytes;
    }

    // Step 4: Update partition table entries
    log_cb("Updating partition table...");
    for (at, sector) in &ebr_writes {
        file.seek(SeekFrom::Start(*at))?;
        file.write_all(sector)?;
    }
    if !changes.is_empty() {
        log_cb(&format!(
            "Logical partitions: {} EBR record(s) rewritten",
            ebr_writes.len()
        ));
    }
    if !edits.is_empty() {
        editor::apply_edits(file, table, &edits, new_data_size, log_cb)
            .context("Failed to update partition table")?;
    }

    // Step 5: Patch filesystem metadata for resized/moved partitions
    log_cb("Patching filesystem metadata...");
    for plan in plans {
        let was_resized = plan.new_size_bytes != plan.old_size_bytes;
        let was_moved = plan.new_start_lba != plan.old_start_lba;

        if (!was_resized && !was_moved) || is_container(&infos, plan.index) {
            continue;
        }

        let partition_offset = plan.new_start_lba * 512;

        if was_resized {
            patch_filesystem_size(file, partition_offset, plan.new_size_bytes, log_cb)?;
        }

        if was_moved && is_logical(plan.index) {
            patch_logical_hidden_sectors(file, plan, log_cb)?;
        } else if was_moved {
            // A no-op for every filesystem without a hidden-sectors field, so
            // no type gate is needed here either.
            crate::fs::patch_hidden_sectors_for(
                file,
                partition_offset,
                plan.new_start_lba,
                log_cb,
            )?;
        }
    }

    // Step 6: Truncate file if new size < old size (image files only)
    if !is_device && new_data_end < old_data_size {
        let target_size = if is_vhd {
            new_data_end + 512
        } else {
            new_data_end
        };
        log_cb(&format!(
            "Truncating file to {}",
            disk_core::display::format_size(target_size),
        ));
        // We can't call set_len on a generic. We'll leave the file as-is
        // and document that truncation requires a std::fs::File.
        // The GUI layer will handle truncation after this returns.
    }

    // Step 7: Regenerate VHD footer if applicable
    if is_vhd {
        log_cb("Regenerating VHD footer...");
        let footer = dsk_vm::vhd::build_vhd_footer(new_data_end);
        file.seek(SeekFrom::Start(new_data_end))?;
        file.write_all(&footer)?;
    }

    file.flush()?;
    log_cb("Resize complete.");
    Ok(())
}

fn is_container(infos: &[PartitionInfo], index: usize) -> bool {
    infos
        .iter()
        .any(|p| p.index == index && p.is_extended_container)
}

/// A moved logical's boot sector counts hidden sectors from the disk or from its EBR; only
/// the first follows the move.
fn patch_logical_hidden_sectors(
    file: &mut (impl Read + Write + Seek),
    plan: &PartitionResizePlan,
    log_cb: &mut impl FnMut(&str),
) -> Result<()> {
    let mut boot = [0u8; 512];
    file.seek(SeekFrom::Start(plan.new_start_lba * 512))?;
    file.read_exact(&mut boot)?;
    let bpb = u64::from(u32::from_le_bytes([
        boot[0x1C], boot[0x1D], boot[0x1E], boot[0x1F],
    ]));
    let exfat = u64::from_le_bytes(boot[0x40..0x48].try_into().expect("8 bytes"));
    let absolute = match &boot[3..11] {
        b"EXFAT   " => exfat == plan.old_start_lba,
        _ => bpb == plan.old_start_lba,
    };
    if absolute {
        crate::fs::patch_hidden_sectors_for(
            file,
            plan.new_start_lba * 512,
            plan.new_start_lba,
            log_cb,
        )?;
    }
    Ok(())
}

/// Where the disk's data ends after `plans`. GPT keeps its size: its backup table sits at the end (PAR-006).
pub fn resized_data_end(
    plans: &[PartitionResizePlan],
    table: &PartitionTable,
    old_data_size: u64,
) -> u64 {
    let end = plans
        .iter()
        .map(|p| p.new_start_lba * 512 + p.new_size_bytes)
        .max()
        .unwrap_or(old_data_size);
    match table {
        PartitionTable::Gpt { .. } => end.max(old_data_size),
        _ => end,
    }
}

/// Refuse the whole operation when any partition being resized holds a
/// filesystem [`crate::fs::resize_filesystem_for`] cannot patch.
///
/// Called before a single byte is written. Without it, an unrecognised
/// filesystem used to be *logged and skipped*: the partition entry took the new
/// size, the filesystem kept the old one, and the volume was left with its two
/// halves disagreeing — the one case that could corrupt was the one that said
/// least. A partition with no filesystem at all (raw, swap, a boot blob) is
/// allowed through: there is no metadata to fall out of step.
fn preflight_resizable(
    file: &mut (impl Read + Write + Seek),
    plans: &[PartitionResizePlan],
    table: &PartitionTable,
    log_cb: &mut impl FnMut(&str),
) -> Result<()> {
    use crate::fs::InPlaceResize;

    let infos = table.partitions();
    for plan in plans {
        if plan.new_size_bytes == plan.old_size_bytes || is_container(&infos, plan.index) {
            continue;
        }
        let type_string = infos
            .iter()
            .find(|p| p.index == plan.index)
            .and_then(|p| p.partition_type_string.clone());
        // Probe where the partition is *now* — the data has not moved yet.
        let offset = plan.old_start_lba * 512;
        match crate::fs::in_place_resize_support(file, offset, type_string.as_deref()) {
            InPlaceResize::Supported(name) => {
                log_cb(&format!("Partition {}: {name}, resizable", plan.index));
            }
            InPlaceResize::Unsupported(name)
                if plan.new_size_bytes > plan.old_size_bytes
                    && crate::fs::grown_by_its_os(file, offset).is_some() =>
            {
                let how = crate::fs::grown_by_its_os(file, offset).unwrap_or_default();
                log_cb(&format!(
                    "Partition {}: {name} keeps its size; grow it afterwards with {how}",
                    plan.index
                ));
            }
            InPlaceResize::Unsupported(name) => {
                bail!(
                    "Partition {} holds {name}, which cannot be resized in place. \
                     Resizing the partition around it would leave the filesystem \
                     claiming its old size. Nothing has been written.",
                    plan.index
                );
            }
            InPlaceResize::NoFilesystem => {
                log_cb(&format!(
                    "Partition {}: no filesystem detected; resizing the table entry only",
                    plan.index
                ));
            }
        }
    }
    Ok(())
}

/// Patch filesystem size metadata after a partition resize.
///
/// Delegates to the one list of in-place resizers rather than keeping a second
/// one keyed on `restore::PartitionFsType`. The two had drifted: this path knew
/// ProDOS but not EFS, SFS, PFS3, AFFS, QDOS or Human68k, so the GUI's resize
/// silently skipped six filesystems the CLI's `resize` handled.
fn patch_filesystem_size(
    file: &mut (impl Read + Write + Seek),
    partition_offset: u64,
    new_size_bytes: u64,
    log_cb: &mut impl FnMut(&str),
) -> Result<()> {
    crate::fs::resize_filesystem_for(file, partition_offset, new_size_bytes, log_cb)
}

/// Grow a raw or VHD image file by `add_bytes` of zero-padding at the end.
/// Returns the new total file size in bytes.
///
/// For raw images: `set_len(old + add_bytes)`. The file ends in a zeroed
/// trailing region the user can then partition with the standard editor.
///
/// For VHDs: the 512-byte footer is at the end of the file and encodes
/// the logical disk size. We strip the old footer, grow the data region
/// by `add_bytes`, and append a fresh footer. The reader sees a larger
/// virtual disk.
///
/// This is the Phase 6b path of `docs/disk_expansion.md`: an in-place
/// "make room for more partitions" action on a backed-up image, separate
/// from the restore-time "Add free space" toggle.
pub fn expand_image_file(
    path: &std::path::Path,
    add_bytes: u64,
    log_cb: &mut impl FnMut(&str),
) -> std::io::Result<u64> {
    use std::fs::OpenOptions;

    if add_bytes == 0 {
        return Err(std::io::Error::new(
            std::io::ErrorKind::InvalidInput,
            "add_bytes must be > 0",
        ));
    }

    let mut file = OpenOptions::new().read(true).write(true).open(path)?;
    let old_size = file.seek(SeekFrom::End(0))?;
    if let Some(kind) = unexpandable_container(&mut file, old_size)? {
        return Err(std::io::Error::new(
            std::io::ErrorKind::InvalidInput,
            format!(
                "a {kind} cannot be grown in place: its bytes are not the disk, so \
                 appending zeros would corrupt it. Convert it to a raw or fixed-VHD \
                 image first (rb-cli convert IMG OUT --format raw)"
            ),
        ));
    }
    let is_vhd = detect_vhd(&mut file, old_size);

    if is_vhd {
        // Drop the 512-byte footer, write `add_bytes` of zeros over the
        // formerly-footer region + tail, then append a fresh footer with
        // the new data size.
        let old_data_size = old_size.saturating_sub(512);
        let new_data_size = old_data_size + add_bytes;
        log_cb(&format!(
            "Growing VHD data region: {} -> {} (+{})",
            disk_core::display::format_size(old_data_size),
            disk_core::display::format_size(new_data_size),
            disk_core::display::format_size(add_bytes),
        ));
        // Step 1: extend the file so we can stamp the new footer at the end.
        file.set_len(new_data_size + 512)?;
        // Step 2: zero-fill the old footer location + everything up to the
        // new footer. set_len already zero-pads on POSIX/Windows; do not
        // do an explicit zero-write — keeps this O(1) regardless of size.
        // Step 3: write the new footer.
        let footer = dsk_vm::vhd::build_vhd_footer(new_data_size);
        file.seek(SeekFrom::Start(new_data_size))?;
        file.write_all(&footer)?;
        file.flush()?;
        Ok(new_data_size + 512)
    } else {
        let new_size = old_size + add_bytes;
        log_cb(&format!(
            "Growing raw image: {} -> {} (+{})",
            disk_core::display::format_size(old_size),
            disk_core::display::format_size(new_size),
            disk_core::display::format_size(add_bytes),
        ));
        file.set_len(new_size)?;
        file.flush()?;
        Ok(new_size)
    }
}

#[cfg(test)]
mod tests {
    use super::*;
    use std::io::Cursor;

    /// The GUI's "Resize Partitions..." used to dispatch on its own
    /// `restore::PartitionFsType` enum, which knew ProDOS but not EFS, SFS,
    /// PFS3, AFFS, QDOS or Human68k — six filesystems `rb-cli resize` handled.
    /// An unrecognised one was logged and skipped, so the partition entry took
    /// the new size while the filesystem kept the old one. This pins the
    /// classification both halves now share.
    #[test]
    fn in_place_resize_support_classifies_efs_xfs_and_raw() {
        use crate::fs::InPlaceResize;

        // SGI EFS — the one that prompted the audit.
        let efs = fs_unix::efs::create_blank_efs(8 * 1024 * 1024, "T").expect("format EFS");
        match crate::fs::in_place_resize_support(&mut Cursor::new(efs), 0, None) {
            InPlaceResize::Supported(name) => assert_eq!(name, "SGI EFS"),
            _ => panic!("EFS must be resizable in place"),
        }

        // XFS is recognised but has no in-place resizer: it must be refused,
        // not silently skipped.
        let mut xfs = vec![0u8; 64 * 1024];
        xfs[0..4].copy_from_slice(b"XFSB");
        match crate::fs::in_place_resize_support(&mut Cursor::new(xfs), 0, None) {
            InPlaceResize::Unsupported(name) => assert_eq!(name, "XFS"),
            _ => panic!("XFS has no in-place resizer and must say so"),
        }

        // A raw / swap / boot-blob partition has no metadata to fall out of
        // step, so resizing the table entry around it stays allowed.
        let raw = vec![0u8; 64 * 1024];
        assert!(matches!(
            crate::fs::in_place_resize_support(&mut Cursor::new(raw), 0, None),
            InPlaceResize::NoFilesystem
        ));

        // Amiga filesystems arrive by RDB type string, not by magic here.
        let blank = vec![0u8; 64 * 1024];
        assert!(matches!(
            crate::fs::in_place_resize_support(&mut Cursor::new(blank), 0, Some("PFS\\3")),
            InPlaceResize::Supported("PFS3")
        ));
    }

    /// The delegation itself: the GUI resize path must now patch an EFS
    /// superblock rather than log "unknown filesystem" and move on.
    #[test]
    fn patch_filesystem_size_reaches_efs() {
        let img = fs_unix::efs::create_blank_efs(8 * 1024 * 1024, "T").expect("format EFS");
        let before =
            fs_unix::efs::EfsSuperblock::parse(&img[512..512 + fs_unix::efs::EFS_SUPERBLOCK_SIZE])
                .expect("parse")
                .fs_size;

        // Grow: a shrink has its own conservative floor and cylinder-group
        // rules, which are efs_resize's business, not this path's. The
        // target has to buy at least one whole cylinder group — an 8 MiB
        // EFS is a single group, so 24 MiB (three) is the smallest step
        // that visibly moves `fs_size`.
        const NEW_SIZE: u64 = 24 * 1024 * 1024;
        let mut cur = Cursor::new(img);
        let mut log = |_: &str| {};
        patch_filesystem_size(&mut cur, 0, NEW_SIZE, &mut log).expect("patch");

        let img = cur.into_inner();
        let after =
            fs_unix::efs::EfsSuperblock::parse(&img[512..512 + fs_unix::efs::EFS_SUPERBLOCK_SIZE])
                .expect("parse")
                .fs_size;
        assert!(
            after > before,
            "the EFS superblock was not patched ({before} -> {after}) - \
             the GUI resize path still skips it"
        );
    }

    /// Growing the last partition leaves it where it starts, even off the alignment grid: only a
    /// partition something ahead of it pushed is moved (and then aligned).
    #[test]
    fn an_unshifted_partition_keeps_its_start() {
        let parts = make_partitions(&[(0, 63, 12288 * 512, false), (1, 12411, 20349 * 512, false)]);
        let disk = 98304 * 512;
        let grown = (98304 - 12411) * 512;
        let plan = compute_resize_plan(&parts, &[(1, grown)], 2048, disk).unwrap();
        let p1 = plan.iter().find(|p| p.index == 1).unwrap();
        assert_eq!((p1.new_start_lba, p1.needs_data_move), (12411, false));
        // Growing partition 0 pushes partition 1, which then lands on the grid.
        let plan = compute_resize_plan(&parts, &[(0, 13000 * 512)], 2048, disk).unwrap();
        let p1 = plan.iter().find(|p| p.index == 1).unwrap();
        assert_eq!(p1.new_start_lba % 2048, 0);
        assert!(p1.new_start_lba >= 63 + 13000);
    }

    fn make_partitions(specs: &[(usize, u64, u64, bool)]) -> Vec<PartitionInfo> {
        specs
            .iter()
            .map(
                |&(index, start_lba, size_bytes, is_logical)| PartitionInfo {
                    index,
                    type_name: "FAT32".to_string(),
                    partition_type_byte: 0x0C,
                    start_lba,
                    start_byte: None,
                    size_bytes,
                    bootable: false,
                    is_logical,
                    is_extended_container: false,
                    partition_type_string: None,
                    hfs_block_size: None,
                    rdb_part_block: None,
                    drv_name: None,
                },
            )
            .collect()
    }

    #[test]
    fn test_shift_region_forward() {
        // [AAAA____] → [____AAAA]
        let mut data = vec![0u8; 1024];
        data[0..4].copy_from_slice(b"AAAA");

        let mut cursor = Cursor::new(data);
        shift_region(&mut cursor, 0, 4, 4, &mut |_, _| {}).unwrap();

        let buf = cursor.into_inner();
        assert_eq!(&buf[0..4], &[0, 0, 0, 0]); // gap zeroed
        assert_eq!(&buf[4..8], b"AAAA"); // data moved
    }

    #[test]
    fn test_shift_region_backward() {
        // [____AAAA] → [AAAA____]
        let mut data = vec![0u8; 1024];
        data[4..8].copy_from_slice(b"AAAA");

        let mut cursor = Cursor::new(data);
        shift_region(&mut cursor, 4, 8, -4, &mut |_, _| {}).unwrap();

        let buf = cursor.into_inner();
        assert_eq!(&buf[0..4], b"AAAA"); // data moved
        assert_eq!(&buf[4..8], &[0, 0, 0, 0]); // gap zeroed
    }

    #[test]
    fn test_shift_region_zero_delta() {
        let data = vec![0xAA; 64];
        let mut cursor = Cursor::new(data.clone());
        shift_region(&mut cursor, 0, 64, 0, &mut |_, _| {}).unwrap();
        // No change
        assert_eq!(cursor.into_inner(), data);
    }

    #[test]
    fn test_shift_region_large_forward() {
        // Test with data larger than CHUNK_SIZE
        let size = CHUNK_SIZE * 3;
        let mut data = vec![0u8; size + CHUNK_SIZE];
        for (i, slot) in data[..size].iter_mut().enumerate() {
            *slot = (i % 256) as u8;
        }
        let original = data[..size].to_vec();

        let delta = 512i64;
        let mut cursor = Cursor::new(data);
        shift_region(&mut cursor, 0, size as u64, delta, &mut |_, _| {}).unwrap();

        let buf = cursor.into_inner();
        // First 512 bytes should be zeroed
        assert!(buf[..512].iter().all(|&b| b == 0));
        // Shifted data should match
        assert_eq!(&buf[512..size + 512], &original[..]);
    }

    #[test]
    fn test_compute_plan_grow_first_partition() {
        // Two partitions: p0 at LBA 63 (10 MiB), p1 at LBA 63+20480 (10 MiB)
        let p0_start = 63u64;
        let p0_size = 10 * 1024 * 1024u64; // 10 MiB
        let p1_start = p0_start + p0_size / 512;
        let p1_size = 10 * 1024 * 1024u64;
        let disk_size = (p1_start + p1_size / 512) * 512 + 50 * 1024 * 1024;

        let parts =
            make_partitions(&[(0, p0_start, p0_size, false), (1, p1_start, p1_size, false)]);

        // Grow p0 by 5 MiB
        let new_p0_size = 15 * 1024 * 1024u64;
        let plans = compute_resize_plan(&parts, &[(0, new_p0_size)], 0, disk_size).unwrap();

        assert_eq!(plans.len(), 2);
        // p0: same start, bigger size
        assert_eq!(plans[0].new_start_lba, p0_start);
        assert_eq!(plans[0].new_size_bytes, new_p0_size);
        assert!(!plans[0].needs_data_move);

        // p1: shifted forward by 5 MiB
        let expected_p1_start = p1_start + (5 * 1024 * 1024 / 512);
        assert_eq!(plans[1].new_start_lba, expected_p1_start);
        assert_eq!(plans[1].new_size_bytes, p1_size); // unchanged
        assert!(plans[1].needs_data_move);
        assert_eq!(plans[1].move_delta_bytes, 5 * 1024 * 1024);
    }

    #[test]
    fn test_compute_plan_shrink_first_partition() {
        let p0_start = 63u64;
        let p0_size = 10 * 1024 * 1024u64;
        let p1_start = p0_start + p0_size / 512;
        let p1_size = 10 * 1024 * 1024u64;
        let disk_size = (p1_start + p1_size / 512) * 512;

        let parts =
            make_partitions(&[(0, p0_start, p0_size, false), (1, p1_start, p1_size, false)]);

        // Shrink p0 by 5 MiB
        let new_p0_size = 5 * 1024 * 1024u64;
        let plans = compute_resize_plan(&parts, &[(0, new_p0_size)], 0, disk_size).unwrap();

        assert_eq!(plans.len(), 2);
        assert_eq!(plans[0].new_size_bytes, new_p0_size);
        assert!(!plans[0].needs_data_move);

        // p1: shifted backward by 5 MiB
        assert!(plans[1].needs_data_move);
        assert_eq!(plans[1].move_delta_bytes, -(5 * 1024 * 1024i64));
    }

    #[test]
    fn test_compute_plan_resize_last_only() {
        let p0_start = 63u64;
        let p0_size = 10 * 1024 * 1024u64;
        let disk_size = (p0_start + p0_size / 512) * 512 + 50 * 1024 * 1024;

        let parts = make_partitions(&[(0, p0_start, p0_size, false)]);

        // Grow the only partition
        let new_size = 20 * 1024 * 1024u64;
        let plans = compute_resize_plan(&parts, &[(0, new_size)], 0, disk_size).unwrap();

        assert_eq!(plans.len(), 1);
        assert_eq!(plans[0].new_size_bytes, new_size);
        assert!(!plans[0].needs_data_move); // no move needed, just grow
    }

    #[test]
    fn test_compute_plan_exceeds_disk() {
        let p0_start = 63u64;
        let p0_size = 10 * 1024 * 1024u64;
        let disk_size = (p0_start + p0_size / 512) * 512; // exactly fits

        let parts = make_partitions(&[(0, p0_start, p0_size, false)]);

        // Try to grow beyond disk
        let result = compute_resize_plan(&parts, &[(0, 20 * 1024 * 1024)], 0, disk_size);
        assert!(result.is_err());
    }

    #[test]
    fn test_compute_plan_rejects_logicals_with_no_container() {
        let parts = make_partitions(&[(4, 100, 1024 * 1024, true), (5, 4000, 1024 * 1024, true)]);
        let result = compute_resize_plan(&parts, &[(4, 2 * 1024 * 1024)], 0, 100 * 1024 * 1024);
        assert!(result
            .unwrap_err()
            .to_string()
            .contains("without an extended partition"));
    }

    #[test]
    fn test_detect_vhd_true() {
        let mut data = vec![0u8; 1024];
        data[512..520].copy_from_slice(b"conectix");
        let mut cursor = Cursor::new(data);
        assert!(detect_vhd(&mut cursor, 1024));
    }

    #[test]
    fn test_detect_vhd_false() {
        let data = vec![0u8; 1024];
        let mut cursor = Cursor::new(data);
        assert!(!detect_vhd(&mut cursor, 1024));
    }

    #[test]
    fn expand_image_file_grows_raw() {
        let tmp = tempfile::NamedTempFile::new().unwrap();
        let path = tmp.path().to_path_buf();
        // Seed a 1 MiB raw image.
        std::fs::write(&path, vec![0xAAu8; 1024 * 1024]).unwrap();

        let mut log = Vec::<String>::new();
        let new_total =
            expand_image_file(&path, 2 * 1024 * 1024, &mut |m| log.push(m.into())).unwrap();
        assert_eq!(new_total, 3 * 1024 * 1024);
        let on_disk = std::fs::metadata(&path).unwrap().len();
        assert_eq!(on_disk, 3 * 1024 * 1024);

        // Original bytes preserved.
        let buf = std::fs::read(&path).unwrap();
        assert!(buf[..1024 * 1024].iter().all(|&b| b == 0xAA));
        // Tail is zero-padded.
        assert!(buf[1024 * 1024..].iter().all(|&b| b == 0));
    }

    #[test]
    fn expand_image_file_grows_vhd_and_keeps_footer() {
        let tmp = tempfile::NamedTempFile::new().unwrap();
        let path = tmp.path().to_path_buf();
        // Build a 1 MiB raw region + VHD footer.
        let data_size: u64 = 1024 * 1024;
        let mut buf = vec![0xCDu8; data_size as usize];
        buf.extend_from_slice(&dsk_vm::vhd::build_vhd_footer(data_size));
        std::fs::write(&path, &buf).unwrap();

        let mut log = Vec::<String>::new();
        let new_total = expand_image_file(&path, 512 * 1024, &mut |m| log.push(m.into())).unwrap();
        // New data region = 1 MiB + 512 KiB; total = data + 512-byte footer.
        let expected_data = data_size + 512 * 1024;
        assert_eq!(new_total, expected_data + 512);

        // Reading the file end-512 should now decode as a VHD footer for
        // the new data size.
        let mut file = std::fs::File::open(&path).unwrap();
        let total = std::fs::metadata(&path).unwrap().len();
        assert!(detect_vhd(&mut file, total));
    }

    #[test]
    fn expand_image_file_refuses_containers_whose_bytes_are_not_the_disk() {
        // A dynamic VHD ends in the same cookie as a fixed one; appending zeros
        // in front of its footer used to leave a "fixed" footer on sparse data.
        let dynamic = tempfile::NamedTempFile::new().unwrap();
        let mut buf = vec![0u8; 4096];
        buf.extend_from_slice(&dsk_vm::vhd::build_vhd_footer_with_type(
            1024 * 1024,
            dsk_vm::vhd::VHD_TYPE_DYNAMIC,
            512,
        ));
        std::fs::write(dynamic.path(), &buf).unwrap();
        let before = std::fs::read(dynamic.path()).unwrap();
        let err = expand_image_file(dynamic.path(), 4096, &mut |_| {}).unwrap_err();
        assert!(err.to_string().contains("dynamic VHD"), "{err}");
        assert_eq!(
            std::fs::read(dynamic.path()).unwrap(),
            before,
            "refusal must not write"
        );

        let qcow2 = tempfile::NamedTempFile::new().unwrap();
        let mut head = dsk_vm::qcow2::QCOW2_MAGIC.to_vec();
        head.resize(4096, 0);
        std::fs::write(qcow2.path(), &head).unwrap();
        let err = expand_image_file(qcow2.path(), 4096, &mut |_| {}).unwrap_err();
        assert!(err.to_string().contains("QCOW2"), "{err}");
    }

    /// PAR-001: data used to move before the table editor refused the edit.
    #[test]
    fn a_table_the_editor_refuses_leaves_the_data_unmoved() {
        let disk_size = 8192u64 * 512;
        let mut disk = vec![0u8; disk_size as usize];
        disk[2048 * 512..2048 * 512 + 4].copy_from_slice(b"KEEP");
        let before = disk.clone();
        let table = PartitionTable::None {
            size_bytes: 1 << 20,
            fs_hint: "Unknown".into(),
        };
        let plans = [PartitionResizePlan {
            index: 0,
            old_start_lba: 2048,
            old_size_bytes: 1 << 20,
            new_start_lba: 4096,
            new_size_bytes: 1 << 20,
            needs_data_move: true,
            move_delta_bytes: 1 << 20,
        }];
        let mut cursor = std::io::Cursor::new(&mut disk[..]);
        let err = apply_resize(
            &mut cursor,
            &plans,
            &table,
            true,
            false,
            disk_size,
            &mut |_, _| {},
            &mut |_| {},
        )
        .expect_err("a superfloppy has no table to edit");
        assert!(
            format!("{err:#}").contains("nothing has been written"),
            "{err:#}"
        );
        assert!(disk == before, "no byte moved");
    }

    /// PAR-006: a shrink cut the image at the last partition, taking the backup GPT with it.
    #[test]
    fn a_shrunk_gpt_disk_keeps_its_backup_table() {
        use part_tables::gpt::{build_minimal_gpt, Gpt, Guid};
        let disk = 100_000u64 * 512;
        let guid = Guid::from_string("EBD0A0A2-B9E5-4433-87C0-68B6B72699C7").unwrap();
        let gpt = build_minimal_gpt(&[(guid, 2048, 99_000, "a".into())], disk);
        let pmbr = Gpt::build_protective_mbr(disk / 512);
        let gpt_table = PartitionTable::Gpt {
            protective_mbr: part_tables::mbr::Mbr::parse(&pmbr).unwrap(),
            gpt,
        };
        let plans = [PartitionResizePlan {
            index: 0,
            old_start_lba: 2048,
            old_size_bytes: (99_001 - 2048) * 512,
            new_start_lba: 2048,
            new_size_bytes: 10_000 * 512,
            needs_data_move: false,
            move_delta_bytes: 0,
        }];
        assert_eq!(resized_data_end(&plans, &gpt_table, disk), disk);
        let none = PartitionTable::None {
            size_bytes: disk,
            fs_hint: "Unknown".into(),
        };
        assert_eq!(resized_data_end(&plans, &none, disk), 12_048 * 512);
    }

    /// Review of PAR-001: the rehearsal left logicals at their old LBAs while their container moved.
    #[test]
    fn growing_a_primary_moves_the_extended_container_with_its_logicals() {
        let sectors = 40_000u64;
        let mut disk = vec![0u8; (sectors * 512) as usize];
        let entry = |d: &mut [u8], at: usize, ty: u8, start: u32, len: u32| {
            d[at + 4] = ty;
            d[at + 8..at + 12].copy_from_slice(&start.to_le_bytes());
            d[at + 12..at + 16].copy_from_slice(&len.to_le_bytes());
        };
        entry(&mut disk, 446, 0x06, 63, 1985);
        entry(&mut disk, 462, 0x05, 2048, 8192);
        disk[510] = 0x55;
        disk[511] = 0xAA;
        let ebr = 2048 * 512;
        entry(&mut disk[ebr..], 446, 0x06, 63, 4000);
        disk[ebr + 510] = 0x55;
        disk[ebr + 511] = 0xAA;
        let table = PartitionTable::detect(&mut Cursor::new(&disk[..])).unwrap();
        let parts = table.partitions();
        assert!(parts.iter().any(|p| p.is_logical), "{parts:?}");
        let plans = compute_resize_plan(&parts, &[(0, 4000 * 512)], 0, sectors * 512).unwrap();
        let edits: Vec<_> = plans
            .iter()
            .filter(|p| p.new_start_lba != p.old_start_lba)
            .map(|p| PartitionTableEdit::MoveEntry {
                index: p.index,
                new_start_lba: p.new_start_lba,
            })
            .chain(std::iter::once(PartitionTableEdit::ResizeEntry {
                index: 0,
                new_size_bytes: 4000 * 512,
            }))
            .collect();
        editor::validate_edits(&table, &edits, sectors * 512)
            .expect("the logical moves with its container");
    }

    /// A small MBR disk: a FAT primary at 63, an extended partition at 2048 with `logicals`.
    fn logical_disk(sectors: u64, logicals: &[(u32, u32)]) -> Vec<u8> {
        let mut disk = vec![0u8; (sectors * 512) as usize];
        let entry = |d: &mut [u8], at: usize, ty: u8, start: u32, len: u32| {
            d[at + 4] = ty;
            d[at + 8..at + 12].copy_from_slice(&start.to_le_bytes());
            d[at + 12..at + 16].copy_from_slice(&len.to_le_bytes());
        };
        let end = logicals.last().map_or(2049, |l| l.0 + l.1);
        entry(&mut disk, 446, 0x06, 63, 1985);
        entry(&mut disk, 462, 0x05, 2048, end - 2048);
        disk[510] = 0x55;
        disk[511] = 0xAA;
        for (i, &(start, len)) in logicals.iter().enumerate() {
            let ebr_lba = if i == 0 { 2048 } else { start - 1 };
            let at = ebr_lba as usize * 512;
            entry(&mut disk[at..], 446, 0x07, start - ebr_lba, len);
            if let Some(&(ns, nl)) = logicals.get(i + 1) {
                entry(&mut disk[at..], 462, 0x05, ns - 1 - 2048, nl + 1);
            }
            disk[at + 510] = 0x55;
            disk[at + 511] = 0xAA;
        }
        disk
    }

    #[test]
    fn the_last_logical_grows_through_the_table_editor() {
        let sectors = 40_000u64;
        let mut disk = logical_disk(sectors, &[(2111, 4000), (6112, 3000)]);
        let table = PartitionTable::detect(&mut Cursor::new(&disk[..])).unwrap();
        let parts = table.partitions();
        let plans = compute_resize_plan(&parts, &[(5, 20_000 * 512)], 2048, sectors * 512).unwrap();
        let p = plans.iter().find(|p| p.index == 5).unwrap();
        assert!(!p.needs_data_move);
        let edits = [PartitionTableEdit::ResizeEntry {
            index: 5,
            new_size_bytes: 20_000 * 512,
        }];
        editor::validate_edits(&table, &edits, sectors * 512).unwrap();
        editor::apply_edits(
            &mut Cursor::new(&mut disk[..]),
            &table,
            &edits,
            sectors * 512,
            &mut |_| {},
        )
        .unwrap();
        let after = PartitionTable::detect(&mut Cursor::new(&disk[..])).unwrap();
        let sizes: Vec<_> = after
            .partitions()
            .iter()
            .map(|p| (p.index, p.start_lba, p.size_bytes / 512))
            .collect();
        assert!(sizes.contains(&(5, 6112, 20_000)), "{sizes:?}");
        assert!(sizes.contains(&(1, 2048, 26_112 - 2048)), "{sizes:?}");
    }

    #[test]
    fn growing_a_logical_moves_the_ones_after_it_with_their_data() {
        let sectors = 40_000u64;
        let mut disk = logical_disk(sectors, &[(2111, 4000), (6112, 3000)]);
        let mark = b"second logical's first sector";
        disk[6112 * 512..6112 * 512 + mark.len()].copy_from_slice(mark);
        let table = PartitionTable::detect(&mut Cursor::new(&disk[..])).unwrap();
        let plans =
            compute_resize_plan(&table.partitions(), &[(4, 9000 * 512)], 2048, sectors * 512)
                .unwrap();
        let moved = plans.iter().find(|p| p.index == 5).unwrap();
        assert_eq!(
            (moved.new_start_lba, moved.move_delta_bytes),
            (11_112, 5000 * 512)
        );
        let mut cur = Cursor::new(&mut disk[..]);
        apply_resize(
            &mut cur,
            &plans,
            &table,
            true,
            false,
            sectors * 512,
            &mut |_, _| {},
            &mut |_| {},
        )
        .unwrap();
        assert_eq!(&disk[11_112 * 512..11_112 * 512 + mark.len()], mark);
        let after = PartitionTable::detect(&mut Cursor::new(&disk[..])).unwrap();
        let rows: Vec<_> = after
            .partitions()
            .iter()
            .map(|p| (p.index, p.start_lba, p.size_bytes / 512))
            .collect();
        assert!(rows.contains(&(4, 2111, 9000)), "{rows:?}");
        assert!(rows.contains(&(5, 11_112, 3000)), "{rows:?}");
        assert!(rows.contains(&(1, 2048, 14_112 - 2048)), "{rows:?}");
    }

    #[test]
    fn a_logical_whose_container_moves_is_refused() {
        let sectors = 40_000u64;
        let disk = logical_disk(sectors, &[(2111, 4000)]);
        let table = PartitionTable::detect(&mut Cursor::new(&disk[..])).unwrap();
        let sizes = [(0, 4000 * 512), (4, 8000 * 512)];
        let err = compute_resize_plan(&table.partitions(), &sizes, 0, sectors * 512).unwrap_err();
        assert!(err.to_string().contains("stays where it is"), "{err}");
    }
}
