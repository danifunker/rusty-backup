pub mod single;
pub mod superfloppy_wrap;

use std::collections::VecDeque;
use std::fs::{self, File};
use std::io::{Read, Seek, SeekFrom, Write};
use std::path::{Path, PathBuf};
use std::sync::{Arc, Mutex};

use anyhow::{bail, Context, Result};

use crate::backup::metadata::BackupMetadata;
use crate::backup::LogLevel;
use crate::fs::patch_hidden_sectors_for;
use crate::fs::{
    resize_exfat_in_place, resize_fat_in_place, resize_ntfs_in_place, set_fat_clean_flags,
    validate_btrfs_integrity, validate_exfat_integrity, validate_ext_integrity,
    validate_fat_integrity, validate_hfs_integrity, validate_hfsplus_integrity,
    validate_ntfs_integrity, validate_prodos_integrity,
};
use crate::os::SectorAlignedWriter;
use crate::rbformats::reconstruct_disk_from_backup;
use dsk_clonezilla::metadata::ClonezillaImage;
use dsk_clonezilla::partclone::open_partclone_reader;
use fs_pc::ntfs::ensure_backup_boot_sector;
use part_tables::apm::Apm;
use part_tables::gpt::Gpt;
use part_tables::mbr::{build_ebr_chain, lba_to_chs, patch_mbr_entries, LogicalPartitionInfo, Mbr};
use part_tables::PartitionSizeOverride;

/// Restore configuration.
pub struct RestoreConfig {
    pub backup_folder: PathBuf,
    pub target_path: PathBuf,
    pub target_is_device: bool,
    pub target_size: u64,
    pub alignment: RestoreAlignment,
    pub partition_sizes: Vec<RestorePartitionSize>,
    /// Write zeros to unused filesystem space. Generally not needed for FAT.
    /// Set to true only if you encounter issues with specific filesystem types.
    pub write_zeros_to_unused: bool,
    /// Put the bundled Mac driver on a disk whose backup did not keep its own.
    pub install_mac_driver: bool,
}

/// Alignment choice for the restore.
#[derive(Debug, Clone)]
pub enum RestoreAlignment {
    /// Use alignment from the backup metadata.
    Original,
    /// Modern 1 MB boundaries (LBA 2048).
    Modern1MB,
    /// Custom sector alignment.
    Custom(u64),
}

/// Per-partition size choice.
#[derive(Debug, Clone)]
pub struct RestorePartitionSize {
    pub index: usize,
    pub size_choice: RestoreSizeChoice,
}

/// How to size a partition during restore.
#[derive(Debug, Clone)]
pub enum RestoreSizeChoice {
    /// Use the original partition size from backup.
    Original,
    /// Use the minimum (imaged) size from backup.
    Minimum,
    /// Custom size in bytes.
    Custom(u64),
    /// Last partition fills remaining disk space.
    FillRemaining,
}

/// Shared progress state between restore thread and GUI.
pub struct RestoreProgress {
    pub current_bytes: u64,
    pub total_bytes: u64,
    pub operation: String,
    pub finished: bool,
    pub error: Option<String>,
    pub cancel_requested: bool,
    pub log_messages: VecDeque<LogMessage>,
}

/// A log message from the restore thread.
pub struct LogMessage {
    pub level: LogLevel,
    pub message: String,
}

impl Default for RestoreProgress {
    fn default() -> Self {
        Self::new()
    }
}

impl RestoreProgress {
    pub fn new() -> Self {
        Self {
            current_bytes: 0,
            total_bytes: 0,
            operation: String::new(),
            finished: false,
            error: None,
            cancel_requested: false,
            log_messages: VecDeque::new(),
        }
    }
}

impl crate::backup::WorkProgress for RestoreProgress {
    fn push_log(&mut self, level: LogLevel, message: String) {
        self.log_messages.push_back(LogMessage { level, message });
    }
    fn cancel_requested(&self) -> bool {
        self.cancel_requested
    }
    fn set_operation_label(&mut self, op: String) {
        self.operation = op;
    }
    fn set_bytes(&mut self, current: u64, total: u64) {
        self.current_bytes = current;
        self.total_bytes = total;
    }
}

use crate::backup::{is_cancelled, log, set_operation, set_progress_bytes};

/// Put the bundled Mac driver on `target`; a disk that can't take it still restores.
pub(crate) fn install_bundled_mac_driver(
    target: &mut SectorAlignedWriter,
    disk_len: u64,
    progress: &Arc<Mutex<RestoreProgress>>,
) {
    use crate::fs::mac_scsi_bless::{bless_apm_disk, BlessOptions, MacScsiDriver};
    let driver = MacScsiDriver::builtin();
    match bless_apm_disk(target, disk_len, &driver, &BlessOptions::default()) {
        Ok(_) => log(
            progress,
            LogLevel::Info,
            format!(
                "Installed the {}",
                crate::fs::mac_scsi_bless::BUILTIN_DRIVER_NAME
            ),
        ),
        Err(e) => log(
            progress,
            LogLevel::Warning,
            format!("Could not install a Mac driver, so this disk cannot start up a Mac: {e}"),
        ),
    }
}

/// Rebuild an HFS volume `size` is past the reach of; every restore path runs this before its resize.
pub(crate) fn rebuild_outgrown_hfs(
    target: &mut SectorAlignedWriter,
    offset: u64,
    size: u64,
    target_path: &std::path::Path,
    target_is_device: bool,
    progress: &Arc<Mutex<RestoreProgress>>,
) -> Result<()> {
    let near = target_path
        .parent()
        .filter(|dir| !target_is_device && dir.is_dir());
    crate::fs::hfs_rebuild::rebuild_outgrown_hfs(
        target,
        offset,
        size,
        near,
        &|| is_cancelled(progress),
        &mut |m| log(progress, LogLevel::Info, m),
    )?;
    Ok(())
}

/// Open the restore target for writing: a device through the OS (unmounted and claimed), an
/// image file created read+write (the fixups read boot sectors back), truncated, then `presize`d.
fn open_restore_target(
    path: &Path,
    is_device: bool,
    presize: Option<u64>,
    progress: &Arc<Mutex<RestoreProgress>>,
) -> Result<crate::os::DeviceWriteHandle> {
    if is_device {
        log(
            progress,
            LogLevel::Info,
            format!("Opening device {} for writing...", path.display()),
        );
        return crate::os::open_target_for_writing(path)
            .with_context(|| format!("cannot open {} for writing", path.display()));
    }
    log(
        progress,
        LogLevel::Info,
        format!("Creating image file {}...", path.display()),
    );
    let file = std::fs::OpenOptions::new()
        .read(true)
        .write(true)
        .create(true)
        .truncate(true)
        .open(path)
        .with_context(|| format!("failed to create {}", path.display()))?;
    if let Some(len) = presize {
        file.set_len(len).context("failed to size target image")?;
    }
    Ok(crate::os::DeviceWriteHandle::from_file(file))
}

/// Smallest size a partition may be restored to: the number of bytes that
/// actually have to land inside it.
///
/// For the per-partition layout that is `imaged_size_bytes` — the length of the
/// stream we are about to write, already compacted if compaction ran.
///
/// The single-file CHD layout stores each partition at its **full original**
/// byte range with the tail zero-filled, so there `imaged_size_bytes` equals
/// the original size and says nothing about how little the data could fit into.
/// Flooring on it rejected every shrink of a CHD backup - including the whole
/// point of the CHD re-resize path - so a `--size minimum` restore of a backup
/// in the *default* format always bailed with "smaller than minimum". Use the
/// recorded in-place minimum instead: it is the last-data-byte trim point, so
/// trimming to it never needs data relocation, which is exactly what the copy
/// loop (`to_copy = chd_size.min(export_size)`) and the follow-up
/// `resize_filesystem_for` can deliver.
pub(crate) fn restore_size_floor(
    metadata: &BackupMetadata,
    pm: &crate::backup::metadata::PartitionMetadata,
) -> u64 {
    if matches!(
        metadata.layout,
        crate::backup::metadata::BackupLayout::SingleFileChd
    ) {
        if let Some(min) = pm.minimum_size_bytes.filter(|&m| m > 0) {
            return min;
        }
    }
    if pm.imaged_size_bytes > 0 {
        pm.imaged_size_bytes
    } else {
        pm.original_size_bytes
    }
}

/// Tables whose head region (label copies, RDSK/PART chain, boot blocks) lives
/// in the LBAs a GPT clear would zero; their restore never leaves a GPT behind.
fn is_disk_label_scheme(table_type: &str) -> bool {
    matches!(
        table_type,
        "Sun" | "NeXT" | "SGI" | "SGI-DkLabel" | "RDB" | "AHDI" | "X68k" | "APM-TS"
    )
}

/// Extra guidance for an overrun: Original keeps the backup's grid (and an APM map's
/// absolute starts); the other alignments repack on a new grid, which can reclaim more.
fn repack_hint(alignment: &RestoreAlignment) -> &'static str {
    match alignment {
        RestoreAlignment::Original => {
            " Original alignment keeps the backup's own layout grid (and an APM \
             map's absolute positions). Choose 1 MB or Custom alignment to repack \
             the partitions on a new grid."
        }
        _ => "",
    }
}

/// Calculate the final partition layout given alignment, sizing choices, and
/// target disk size. Returns the computed `PartitionSizeOverride` list.
///
/// When the backup contains logical partitions inside an extended container,
/// this function accounts for EBR overhead (1 sector before each logical
/// partition) and generates a synthetic override for the extended container
/// entry so that `patch_mbr_entries` can resize it in the MBR.
pub fn calculate_restore_layout(
    metadata: &BackupMetadata,
    alignment: &RestoreAlignment,
    partition_sizes: &[RestorePartitionSize],
    target_size: u64,
) -> Result<Vec<PartitionSizeOverride>> {
    // Nothing can rewrite these labels, so a moved or resized partition would orphan them.
    if crate::partition::restore_patch::restores_as_is_only(&metadata.partition_table_type) {
        let resized = partition_sizes
            .iter()
            .any(|p| !matches!(p.size_choice, RestoreSizeChoice::Original));
        if resized || !matches!(alignment, RestoreAlignment::Original) {
            bail!(
                "{} disks restore only at Original sizes and alignment: \
                 nothing here can rewrite their label for a new layout",
                metadata.partition_table_type
            );
        }
    }
    // APM: use dedicated layout logic that preserves absolute positions
    if metadata.partition_table_type == "APM" {
        return calculate_apm_restore_layout(metadata, alignment, partition_sizes, target_size);
    }

    // Superfloppy: single partition at offset 0, no alignment
    if metadata.partition_table_type == "None" {
        if let Some(pm) = metadata.partitions.first() {
            // The volume is the disk, so its size choice still applies (RST-012).
            let choice = partition_sizes
                .iter()
                .find(|s| s.index == pm.index)
                .map(|s| &s.size_choice)
                .unwrap_or(&RestoreSizeChoice::Original);
            let floor = restore_size_floor(metadata, pm);
            let size = compute_partition_size(choice, pm, 0, target_size, floor);
            // The same floor every partitioned layout is held to below (RST-019).
            if size < floor {
                bail!("The volume's size ({size}) is smaller than its minimum ({floor})");
            }
            return Ok(vec![PartitionSizeOverride {
                index: 0,
                start_lba: 0,
                original_size: pm.original_size_bytes,
                export_size: size,
                new_start_lba: None,
                heads: 0,
                sectors_per_track: 0,
            }]);
        }
    }

    // Determine alignment parameters
    // DOS and Win9x boot code read the CHS fields, which a zero geometry left
    // stale after a move; the recorded geometry or the BIOS's 255/63 fills it.
    let (geo_heads, geo_spt) =
        if metadata.alignment.heads > 0 && metadata.alignment.sectors_per_track > 0 {
            (
                metadata.alignment.heads,
                metadata.alignment.sectors_per_track,
            )
        } else {
            (255, 63)
        };
    let (first_partition_lba, alignment_sectors, heads, spt) = match alignment {
        RestoreAlignment::Original => (
            metadata.alignment.first_partition_lba,
            metadata.alignment.alignment_sectors,
            metadata.alignment.heads,
            metadata.alignment.sectors_per_track,
        ),
        RestoreAlignment::Modern1MB => (2048, 2048, geo_heads, geo_spt),
        RestoreAlignment::Custom(n) => (*n, *n, geo_heads, geo_spt),
    };

    // Separate primary and logical partitions
    let has_logical = metadata.partitions.iter().any(|pm| pm.is_logical);

    let is_gpt = metadata.partition_table_type == "GPT";

    let mut overrides = Vec::new();
    let mut current_lba = first_partition_lba;
    // Original keeps every start, off the grid or not, until a partition changes size; a
    // cylinder-aligned disk's first one sits at LBA 63, which the grid would move to 16065.
    let mut in_place = matches!(alignment, RestoreAlignment::Original);

    // GPT: partitions must start at or after LBA 34 (GPT header + entries)
    if is_gpt && current_lba < 34 {
        current_lba = 34;
    }

    // For GPT, reserve 33 sectors at end for backup GPT
    let usable_target_size = if is_gpt {
        target_size.saturating_sub(33 * 512)
    } else {
        target_size
    };

    // Primaries go down in disk order, whatever order the table lists them in, and the extended
    // partition keeps its place among them.
    let place_primary = |pm: &crate::backup::metadata::PartitionMetadata,
                         current_lba: &mut u64,
                         in_place: &mut bool,
                         overrides: &mut Vec<PartitionSizeOverride>| {
        let size_choice = partition_sizes
            .iter()
            .find(|s| s.index == pm.index)
            .map(|s| &s.size_choice)
            .unwrap_or(&RestoreSizeChoice::Original);

        // Align current_lba to boundary
        if *in_place && pm.start_lba >= *current_lba {
            *current_lba = pm.start_lba;
        } else if alignment_sectors > 0 {
            let rem = *current_lba % alignment_sectors;
            if rem != 0 {
                *current_lba += alignment_sectors - rem;
            }
        }

        let partition_size = compute_partition_size(
            size_choice,
            pm,
            *current_lba,
            usable_target_size,
            restore_size_floor(metadata, pm),
        );

        let new_start_lba = if *current_lba != pm.start_lba {
            Some(*current_lba)
        } else {
            None
        };

        overrides.push(PartitionSizeOverride {
            index: pm.index,
            start_lba: pm.start_lba,
            original_size: pm.original_size_bytes,
            export_size: partition_size,
            new_start_lba,
            heads,
            sectors_per_track: spt,
        });

        *in_place &= partition_size == pm.original_size_bytes;
        *current_lba += partition_size / 512;
    };
    let mut primaries: Vec<_> = metadata
        .partitions
        .iter()
        .filter(|pm| !pm.is_logical)
        .collect();
    primaries.sort_by_key(|pm| pm.start_lba);
    let extended = metadata.extended_container.as_ref().filter(|_| has_logical);
    let (before, after): (Vec<_>, Vec<_>) = primaries
        .into_iter()
        .partition(|pm| extended.map_or(true, |e| pm.start_lba < e.start_lba));
    for pm in before {
        place_primary(pm, &mut current_lba, &mut in_place, &mut overrides);
    }

    // Second pass: lay out logical partitions inside the extended container
    if has_logical {
        // Determine extended container start LBA
        let ext_info = metadata.extended_container.as_ref();

        // Align the extended container start
        let container = ext_info.filter(|e| in_place && e.start_lba >= current_lba);
        if let Some(ext) = container {
            current_lba = ext.start_lba;
        } else if alignment_sectors > 0 {
            let rem = current_lba % alignment_sectors;
            if rem != 0 {
                current_lba += alignment_sectors - rem;
            }
        }

        let extended_start_lba = current_lba;

        // Collect logical partitions sorted by original start_lba
        let mut logical_pms: Vec<&crate::backup::metadata::PartitionMetadata> = metadata
            .partitions
            .iter()
            .filter(|pm| pm.is_logical)
            .collect();
        logical_pms.sort_by_key(|pm| pm.start_lba);

        for pm in &logical_pms {
            let size_choice = partition_sizes
                .iter()
                .find(|s| s.index == pm.index)
                .map(|s| &s.size_choice)
                .unwrap_or(&RestoreSizeChoice::Original);

            // Reserve 1 sector for the EBR before each logical partition
            current_lba += 1;

            // Align the partition data (not the EBR) if needed
            if container.is_some() && in_place && pm.start_lba >= current_lba {
                current_lba = pm.start_lba;
            } else if alignment_sectors > 0 {
                let rem = current_lba % alignment_sectors;
                if rem != 0 {
                    current_lba += alignment_sectors - rem;
                }
            }

            let partition_size = compute_partition_size(
                size_choice,
                pm,
                current_lba,
                usable_target_size,
                restore_size_floor(metadata, pm),
            );

            let new_start_lba = if current_lba != pm.start_lba {
                Some(current_lba)
            } else {
                None
            };

            overrides.push(PartitionSizeOverride {
                index: pm.index,
                start_lba: pm.start_lba,
                original_size: pm.original_size_bytes,
                export_size: partition_size,
                new_start_lba,
                heads,
                sectors_per_track: spt,
            });

            in_place &= partition_size == pm.original_size_bytes;
            current_lba += partition_size / 512;
        }

        // Compute the extended container bounds: from extended_start_lba to
        // the end of the last logical partition.
        let extended_end_lba = match container {
            Some(ext) if in_place => current_lba.max(ext.start_lba + ext.size_bytes / 512),
            _ => current_lba,
        };
        let extended_size = (extended_end_lba - extended_start_lba) * 512;
        current_lba = extended_end_lba;

        // Add a synthetic override for the extended container entry in the MBR
        if let Some(ext) = ext_info {
            let new_start = if extended_start_lba != ext.start_lba {
                Some(extended_start_lba)
            } else {
                None
            };
            overrides.push(PartitionSizeOverride {
                index: ext.mbr_index,
                start_lba: ext.start_lba,
                original_size: ext.size_bytes,
                export_size: extended_size,
                new_start_lba: new_start,
                heads,
                sectors_per_track: spt,
            });
        }
    }

    for pm in after {
        place_primary(pm, &mut current_lba, &mut in_place, &mut overrides);
    }

    // Validate: no partition extends past usable area
    let usable_sectors = usable_target_size / 512;
    for ov in &overrides {
        let end_lba = ov.effective_start_lba() + ov.export_size / 512;
        if end_lba > usable_sectors {
            bail!(
                "Partition {} would end at LBA {} which exceeds usable area ({} sectors).{}",
                ov.index,
                end_lba,
                usable_sectors,
                repack_hint(alignment),
            );
        }
    }

    // Validate: all sizes >= minimum (skip the extended container override)
    let ext_index = metadata.extended_container.as_ref().map(|e| e.mbr_index);
    for ov in &overrides {
        if Some(ov.index) == ext_index {
            continue; // extended container size is computed, not user-specified
        }
        let pm = metadata.partitions.iter().find(|p| p.index == ov.index);
        if let Some(pm) = pm {
            let min = restore_size_floor(metadata, pm);
            if ov.export_size < min {
                bail!(
                    "Partition {} size ({}) is smaller than minimum ({})",
                    ov.index,
                    ov.export_size,
                    min,
                );
            }
        }
    }

    Ok(overrides)
}

/// Calculate partition layout for APM (Apple Partition Map) restores.
///
/// APM partitions have fixed absolute positions (not sequential like MBR).
/// With Original alignment, each partition keeps its original `start_lba`.
/// With non-Original alignment, partitions are sorted by `start_lba` and
/// laid out sequentially from the minimum start LBA.
fn calculate_apm_restore_layout(
    metadata: &BackupMetadata,
    alignment: &RestoreAlignment,
    partition_sizes: &[RestorePartitionSize],
    target_size: u64,
) -> Result<Vec<PartitionSizeOverride>> {
    let usable_target_size = target_size;

    // Sort partitions by start_lba for consistent layout
    let mut sorted_parts: Vec<&crate::backup::metadata::PartitionMetadata> =
        metadata.partitions.iter().collect();
    sorted_parts.sort_by_key(|pm| pm.start_lba);

    let mut overrides = Vec::new();

    match alignment {
        RestoreAlignment::Original => {
            // Each partition keeps its original absolute position, so it can grow only to the next.
            for (i, pm) in sorted_parts.iter().enumerate() {
                let size_choice = partition_sizes
                    .iter()
                    .find(|s| s.index == pm.index)
                    .map(|s| &s.size_choice)
                    .unwrap_or(&RestoreSizeChoice::Original);
                let next = sorted_parts.get(i + 1).map(|n| n.start_lba * 512);

                let partition_size = compute_partition_size(
                    size_choice,
                    pm,
                    pm.start_lba,
                    next.unwrap_or(usable_target_size),
                    restore_size_floor(metadata, pm),
                );
                if let Some(next) = next {
                    if pm.start_lba * 512 + partition_size > next {
                        bail!(
                            "partition {} would grow to {} and run into the next partition; \
                             with Original alignment it can be at most {}",
                            pm.index,
                            disk_core::display::format_size(partition_size),
                            disk_core::display::format_size(next - pm.start_lba * 512)
                        );
                    }
                }

                overrides.push(PartitionSizeOverride {
                    index: pm.index,
                    start_lba: pm.start_lba,
                    original_size: pm.original_size_bytes,
                    export_size: partition_size,
                    new_start_lba: None,
                    heads: 0,
                    sectors_per_track: 0,
                });
            }
        }
        RestoreAlignment::Modern1MB | RestoreAlignment::Custom(_) => {
            // Sequential layout from the earliest partition position
            let alignment_sectors = match alignment {
                RestoreAlignment::Modern1MB => 2048,
                RestoreAlignment::Custom(n) => *n,
                _ => unreachable!(),
            };

            let mut current_lba = sorted_parts.first().map(|pm| pm.start_lba).unwrap_or(0);

            // Align the starting LBA
            if alignment_sectors > 0 {
                let rem = current_lba % alignment_sectors;
                if rem != 0 {
                    current_lba += alignment_sectors - rem;
                }
            }

            for pm in &sorted_parts {
                let size_choice = partition_sizes
                    .iter()
                    .find(|s| s.index == pm.index)
                    .map(|s| &s.size_choice)
                    .unwrap_or(&RestoreSizeChoice::Original);

                // Align current_lba
                if alignment_sectors > 0 {
                    let rem = current_lba % alignment_sectors;
                    if rem != 0 {
                        current_lba += alignment_sectors - rem;
                    }
                }

                let partition_size = compute_partition_size(
                    size_choice,
                    pm,
                    current_lba,
                    usable_target_size,
                    restore_size_floor(metadata, pm),
                );

                let new_start_lba = if current_lba != pm.start_lba {
                    Some(current_lba)
                } else {
                    None
                };

                overrides.push(PartitionSizeOverride {
                    index: pm.index,
                    start_lba: pm.start_lba,
                    original_size: pm.original_size_bytes,
                    export_size: partition_size,
                    new_start_lba,
                    heads: 0,
                    sectors_per_track: 0,
                });

                current_lba += partition_size / 512;
            }
        }
    }

    // Validate: no partition extends past usable area
    let usable_sectors = usable_target_size / 512;
    for ov in &overrides {
        let end_lba = ov.effective_start_lba() + ov.export_size / 512;
        if end_lba > usable_sectors {
            bail!(
                "Partition {} would end at LBA {} which exceeds usable area ({} sectors).{}",
                ov.index,
                end_lba,
                usable_sectors,
                repack_hint(alignment),
            );
        }
    }

    // Validate: all sizes >= minimum
    for ov in &overrides {
        let pm = metadata.partitions.iter().find(|p| p.index == ov.index);
        if let Some(pm) = pm {
            let min = restore_size_floor(metadata, pm);
            if ov.export_size < min {
                bail!(
                    "Partition {} size ({}) is smaller than minimum ({})",
                    ov.index,
                    ov.export_size,
                    min,
                );
            }
        }
    }

    Ok(overrides)
}

/// Compute a partition's size in bytes given the user's size choice.
fn compute_partition_size(
    size_choice: &RestoreSizeChoice,
    pm: &crate::backup::metadata::PartitionMetadata,
    current_lba: u64,
    target_size: u64,
    floor: u64,
) -> u64 {
    match size_choice {
        RestoreSizeChoice::Original => pm.original_size_bytes,
        RestoreSizeChoice::Minimum => {
            // The defragmented minimum needs a defragmenting clone, which restore
            // does not do; `restore_size_floor` is what this copy can deliver.
            let min = pm
                .defragmented_min_size_bytes
                .or(pm.minimum_size_bytes)
                .or(if pm.imaged_size_bytes > 0 {
                    Some(pm.imaged_size_bytes)
                } else {
                    None
                })
                .unwrap_or(pm.original_size_bytes)
                .max(floor);
            (min + 511) & !511
        }
        RestoreSizeChoice::Custom(bytes) => (bytes + 511) & !511,
        RestoreSizeChoice::FillRemaining => {
            let used_bytes = current_lba * 512;
            if target_size > used_bytes {
                target_size - used_bytes
            } else {
                pm.original_size_bytes
            }
        }
    }
}

/// Result of building an EBR chain for restore or VHD export.
pub struct EbrChainResult {
    pub extended_start_lba: u32,
    /// (byte_offset, 512-byte EBR sector) pairs to write to the disk image.
    pub ebr_sectors: Vec<(u64, [u8; 512])>,
    /// New start LBA (in sectors) for each logical partition, keyed by
    /// partition metadata index.  Used by the data-write loop to place each
    /// partition at the correct offset after layout recalculation.
    pub logical_starts: Vec<(usize, u64)>,
}

/// Build the EBR chain for a restore or VHD export with logical partitions.
///
/// Returns `None` if there are no logical partitions.
///
/// `mbr_bytes` is used as a fallback for old backups that pre-date the
/// `extended_container` metadata field: the MBR is parsed to locate the
/// extended container's original start LBA.
///
/// When any logical partition is resized, subsequent partitions are packed
/// contiguously (1-sector EBR gap) to avoid large holes in the disk image.
pub fn build_restore_ebr_chain(
    metadata: &BackupMetadata,
    overrides: &[PartitionSizeOverride],
    mbr_bytes: Option<&[u8; 512]>,
) -> anyhow::Result<Option<EbrChainResult>> {
    let Some((extended_start_lba, logical_infos, logical_starts)) =
        plan_restore_ebr_chain(metadata, overrides, mbr_bytes)
    else {
        return Ok(None);
    };
    // A chain that cannot be placed stops the restore; dropping it would lose every logical partition.
    let ebr_sectors = build_ebr_chain(extended_start_lba, &logical_infos)
        .context("rebuilding the EBR chain for the logical partitions")?;
    Ok(Some(EbrChainResult {
        extended_start_lba,
        ebr_sectors,
        logical_starts,
    }))
}

type EbrPlan = (u32, Vec<LogicalPartitionInfo>, Vec<(usize, u64)>);

/// Where each logical partition goes, or `None` when the source has no extended partition.
fn plan_restore_ebr_chain(
    metadata: &BackupMetadata,
    overrides: &[PartitionSizeOverride],
    mbr_bytes: Option<&[u8; 512]>,
) -> Option<EbrPlan> {
    // Determine the extended container start LBA.
    // Priority: metadata field → MBR parse → give up.
    let extended_start_lba: u32 = if let Some(ext) = &metadata.extended_container {
        overrides
            .iter()
            .find(|o| o.index == ext.mbr_index)
            .map(|o| o.effective_start_lba())
            .unwrap_or(ext.start_lba) as u32
    } else {
        let mbr = mbr_bytes?;
        // Old backup format without extended_container: parse the MBR to find
        // the extended partition entry's start LBA.
        let mbr_parsed = Mbr::parse(mbr).ok()?;
        let ext_entry = mbr_parsed
            .entries
            .iter()
            .find(|e| e.is_extended() && !e.is_empty())?;
        ext_entry.start_lba
    };

    // Collect logical partitions sorted by original start_lba.
    // Old metadata may lack is_logical; treat index >= 4 as logical (MBR convention).
    let mut logical_pms: Vec<&crate::backup::metadata::PartitionMetadata> = metadata
        .partitions
        .iter()
        .filter(|pm| pm.is_logical || pm.index >= 4)
        .collect();

    if logical_pms.is_empty() {
        return None;
    }

    logical_pms.sort_by_key(|pm| pm.start_lba);

    let items: Vec<LogicalPlanItem> = logical_pms
        .iter()
        .map(|pm| {
            let ov = overrides.iter().find(|o| o.index == pm.index);
            LogicalPlanItem {
                start_lba: ov.map(|o| o.effective_start_lba()).unwrap_or(pm.start_lba) as u32,
                original_bytes: pm.original_size_bytes,
                new_bytes: ov.map(|o| o.export_size).unwrap_or(pm.original_size_bytes),
                partition_type: if pm.partition_type_byte != 0 {
                    pm.partition_type_byte
                } else {
                    infer_partition_type_byte(&pm.type_name)
                },
            }
        })
        .collect();
    // Starts the layout placed are kept, as the later steps use them (RST-001); size-only or
    // overlapping ones, each needing an EBR sector before it, are repacked instead.
    let laid_out = logical_pms.iter().all(|pm| pm.is_logical)
        && items
            .first()
            .is_some_and(|f| f.start_lba > extended_start_lba)
        && items
            .windows(2)
            .all(|w| w[0].start_lba as u64 + w[0].new_bytes / 512 < w[1].start_lba as u64);
    let logical_infos = if laid_out {
        items
            .iter()
            .map(|it| LogicalPartitionInfo {
                start_lba: it.start_lba,
                total_sectors: (it.new_bytes / 512) as u32,
                partition_type: it.partition_type,
            })
            .collect()
    } else {
        pack_logical_partitions(&items)
    };
    let logical_starts = logical_pms
        .iter()
        .zip(&logical_infos)
        .map(|(pm, info)| (pm.index, info.start_lba as u64))
        .collect();

    Some((extended_start_lba, logical_infos, logical_starts))
}

/// One logical partition to place: where it sits when nothing moves, and its old and new size.
pub(crate) struct LogicalPlanItem {
    pub(crate) start_lba: u32,
    pub(crate) original_bytes: u64,
    pub(crate) new_bytes: u64,
    pub(crate) partition_type: u8,
}

/// Place logical partitions in start order: the first stays (the extended entry points at it);
/// once any resizes, the rest pack one EBR sector apart. Shared by restore and VHD export.
pub(crate) fn pack_logical_partitions(items: &[LogicalPlanItem]) -> Vec<LogicalPartitionInfo> {
    let any_resized = items.iter().any(|it| it.new_bytes != it.original_bytes);
    let mut next_lba: u32 = 0;
    items
        .iter()
        .enumerate()
        .map(|(i, it)| {
            let total_sectors = (it.new_bytes / 512) as u32;
            let start_lba = if i > 0 && any_resized {
                next_lba + 1
            } else {
                it.start_lba
            };
            next_lba = start_lba + total_sectors;
            LogicalPartitionInfo {
                start_lba,
                total_sectors,
                partition_type: it.partition_type,
            }
        })
        .collect()
}

/// Infer MBR partition type byte from a human-readable type name.
/// Used as a fallback for old backup metadata that lacks `partition_type_byte`.
fn infer_partition_type_byte(name: &str) -> u8 {
    let lower = name.to_ascii_lowercase();
    if lower.contains("fat32") {
        0x0C
    } else if lower.contains("fat16") {
        0x06
    } else if lower.contains("fat12") {
        0x01
    } else if lower.contains("fat") {
        0x0C
    } else if lower.contains("ntfs") || lower.contains("exfat") {
        0x07
    } else if lower.contains("linux") || lower.contains("ext") {
        0x83
    } else {
        0x06 // safe default
    }
}

/// Set FAT clean-shutdown flags at each partition offset, through the handle the
/// restore holds — reopening the path is an unprivileged open, so it EACCESes.
pub(crate) fn write_fat_clean_flags(
    target: &mut SectorAlignedWriter,
    partition_offsets: &[u64],
    log_cb: &mut impl FnMut(&str),
) -> Result<()> {
    let device_file = target
        .inner_mut()
        .context("failed to access the target for FAT clean flags")?;
    for &offset in partition_offsets {
        // Best-effort: a partition whose BPB we can't parse is not a reason to
        // fail a restore that has already written every byte.
        let _ = set_fat_clean_flags(device_file, offset, log_cb);
    }
    Ok(())
}

/// Main restore orchestrator. Runs on a background thread.
pub fn run_restore(config: RestoreConfig, progress: Arc<Mutex<RestoreProgress>>) -> Result<()> {
    let device = config.target_is_device.then(|| config.target_path.clone());
    let result = run_restore_inner(config, progress);
    // The cached authopen descriptor kept the disk open, so its new map was never re-probed (OSD-004).
    if let Some(path) = device {
        crate::os::release_elevated_devices(Some(&path.to_string_lossy()));
    }
    result
}

fn run_restore_inner(config: RestoreConfig, progress: Arc<Mutex<RestoreProgress>>) -> Result<()> {
    log(
        &progress,
        LogLevel::Info,
        format!("Starting restore from {}", config.backup_folder.display()),
    );

    // Step 1: Load and validate backup
    set_operation(&progress, "Loading backup metadata...");
    let metadata_path = config.backup_folder.join("metadata.json");
    if !metadata_path.exists() {
        // Check if this is a Clonezilla image
        if let Some(cz_folder) =
            dsk_clonezilla::metadata::resolve_clonezilla_folder(&config.backup_folder)
        {
            let config = RestoreConfig {
                backup_folder: cz_folder,
                ..config
            };
            return run_clonezilla_restore(config, progress);
        }
        bail!(
            "metadata.json not found in {}",
            config.backup_folder.display()
        );
    }

    let metadata_file = File::open(&metadata_path)
        .with_context(|| format!("failed to open {}", metadata_path.display()))?;
    let metadata: BackupMetadata =
        serde_json::from_reader(metadata_file).context("failed to parse metadata.json")?;

    // Single-file-CHD layout: the whole disk image lives inside disk.chd.
    // When the user kept every partition at "Original" we just `io::copy`
    // the CHD's logical bytes onto the target (as-is). Any non-Original
    // choice — including FillRemaining, Custom, or Minimum — drops to the
    // re-resize path: extract each partition from the CHD and re-emit it
    // at its new offset/size, fixing up the partition table + FS
    // metadata along the way.
    if matches!(
        metadata.layout,
        crate::backup::metadata::BackupLayout::SingleFileChd
    ) {
        let any_non_original = config
            .partition_sizes
            .iter()
            .any(|p| !matches!(p.size_choice, RestoreSizeChoice::Original));
        // A backup-time resize moved the partitions, so their original sizes need the layout rebuilt.
        let any_resized = metadata.partitions.iter().any(|p| p.resized);
        crate::backup::single_file_chd::verify_container(
            &config.backup_folder,
            &metadata,
            &mut |m| log(&progress, LogLevel::Info, m),
        )?;
        // A verbatim copy keeps the old starts, so a new alignment needs the rebuild too (RST-007).
        let realigned = !matches!(config.alignment, RestoreAlignment::Original);
        if crate::partition::restore_patch::restores_as_is_only(&metadata.partition_table_type)
            && (any_non_original || any_resized || realigned)
        {
            bail!(
                "{} disks restore only at Original sizes and alignment: \
                 nothing here can rewrite their label for a new layout",
                metadata.partition_table_type
            );
        }
        return if any_non_original || any_resized || realigned {
            run_single_file_chd_restore_resize(&config, progress, &metadata)
        } else {
            run_single_file_chd_restore_as_is(&config, progress, &metadata)
        };
    }

    log(
        &progress,
        LogLevel::Info,
        format!(
            "Backup: {} partition(s), source: {}, compression: {}",
            metadata.partitions.len(),
            metadata.source_device,
            metadata.compression_type,
        ),
    );

    // Step 2: Verify compressed files exist
    for pm in &metadata.partitions {
        for cf in &pm.compressed_files {
            let path = config.backup_folder.join(cf);
            if !path.exists() {
                bail!("Missing data file: {}", path.display());
            }
        }
    }

    // Step 2b: the recorded checksums are the only defence against a damaged
    // backup, and nothing on the target has been touched yet.
    set_operation(&progress, "Verifying backup checksums...");
    crate::backup::verify::verify_partition_files(&config.backup_folder, &metadata, &mut |m| {
        log(&progress, LogLevel::Info, m)
    })?;

    if is_cancelled(&progress) {
        bail!("restore cancelled");
    }

    // Step 3: Read MBR and GPT from backup
    set_operation(&progress, "Reading partition table...");
    let is_gpt = metadata.partition_table_type == "GPT";
    let is_superfloppy = metadata.partition_table_type == "None";

    let mbr_bytes = if is_superfloppy {
        None
    } else {
        let mbr_path = config.backup_folder.join("mbr.bin");
        if mbr_path.exists() {
            let data = fs::read(&mbr_path).context("failed to read mbr.bin")?;
            let mut buf = [0u8; 512];
            let copy_len = data.len().min(512);
            buf[..copy_len].copy_from_slice(&data[..copy_len]);
            Some(buf)
        } else {
            None
        }
    };

    // A GPT or APM backup without its sidecar would land with no table at all (RST-010).
    let (gpt_data, apm_data) = crate::rbformats::load_table_sidecars(
        &config.backup_folder,
        &metadata.partition_table_type,
        &mut |m| log(&progress, LogLevel::Info, m),
    )?;

    // Step 4: Calculate partition layout
    set_operation(&progress, "Calculating partition layout...");
    let overrides = calculate_restore_layout(
        &metadata,
        &config.alignment,
        &config.partition_sizes,
        config.target_size,
    )?;

    // Log the layout
    for ov in &overrides {
        let start = ov.effective_start_lba();
        let size_mib = ov.export_size / (1024 * 1024);
        log(
            &progress,
            LogLevel::Info,
            format!(
                "Partition {}: LBA {} -> {}, size {} MiB",
                ov.index, ov.start_lba, start, size_mib,
            ),
        );
    }

    // Step 5: Pre-flight check. Logical partitions live *inside* the extended
    // container, whose synthetic override (added by calculate_restore_layout)
    // already spans their footprint — summing both double-counts and wrongly
    // rejects valid same-size restores, so exclude logicals here.
    let total_bytes: u64 = overrides
        .iter()
        .filter(|o| {
            !metadata
                .partitions
                .iter()
                .any(|pm| pm.index == o.index && pm.is_logical)
        })
        .map(|o| o.export_size)
        .sum();
    if total_bytes > config.target_size {
        bail!(
            "Total partition size ({} bytes) exceeds target ({} bytes)",
            total_bytes,
            config.target_size,
        );
    }

    // Progress total = end of last partition (includes gaps between partitions)
    let data_extent: u64 = overrides
        .iter()
        .map(|o| (o.effective_start_lba() + o.export_size / 512) * 512)
        .max()
        .unwrap_or(0);
    set_progress_bytes(&progress, 0, data_extent);

    if is_cancelled(&progress) {
        bail!("restore cancelled");
    }

    // Step 6: Open target
    set_operation(&progress, "Opening target...");
    let device_handle = open_restore_target(
        &config.target_path,
        config.target_is_device,
        None,
        &progress,
    )?;

    // Extract the file for I/O. On Windows, device_handle's remaining fields
    // hold volume locks that keep volumes dismounted until this function returns.
    let target_file = device_handle.file;

    // Wrap in SectorAlignedWriter so that raw device writes (/dev/rdiskN on
    // macOS) are always multiples of 512 bytes.  For regular image files the
    // buffering is harmless and adds negligible overhead.
    let mut target = SectorAlignedWriter::new(target_file);
    log(
        &progress,
        LogLevel::Info,
        "SectorAlignedWriter created successfully",
    );

    if is_cancelled(&progress) {
        bail!("restore cancelled");
    }

    // Step 6b: Clear any residual GPT structures from the target disk.
    // Only needed for MBR restores — GPT restores and superfloppies write these areas directly.
    if !is_gpt && !is_superfloppy && !is_disk_label_scheme(&metadata.partition_table_type) {
        clear_gpt_structures(&mut target, config.target_size, &mut |msg| {
            log(&progress, LogLevel::Info, msg);
        })?;
    }

    // Step 7: Reconstruct disk (write all data)
    set_operation(&progress, "Writing disk image...");
    let progress_clone = Arc::clone(&progress);
    let progress_cancel = Arc::clone(&progress);

    let write_result = reconstruct_disk_from_backup(
        &config.backup_folder,
        &metadata,
        mbr_bytes.as_ref(),
        &overrides,
        config.target_size,
        &mut target,
        config.target_is_device,
        config.write_zeros_to_unused,
        gpt_data.as_ref(),
        apm_data.as_ref(),
        &mut |bytes| {
            set_progress_bytes(&progress_clone, bytes, data_extent);
        },
        &|| is_cancelled(&progress_cancel),
        &mut |msg| {
            log(&progress, LogLevel::Info, msg);
        },
    );

    // A stalled write to a raw device (e.g. EIO from macOS I/O arbitration
    // while another process such as VMware probes the disk concurrently) can
    // block in the kernel for several minutes before returning an error.
    // Once the blocked syscall finally returns, treat any I/O error as a
    // clean cancellation if the user already requested it — otherwise surface
    // the original error with a hint.
    let total_written = match write_result {
        Ok(n) => n,
        Err(e) => {
            if is_cancelled(&progress) {
                bail!("restore cancelled");
            }
            // Check whether the error looks like a macOS I/O stall (EIO = os error 5).
            let is_io_stall = e.chain().any(|cause| {
                cause
                    .downcast_ref::<std::io::Error>()
                    .is_some_and(|io_err| {
                        io_err.raw_os_error() == Some(5) // EIO
                            || io_err.kind() == std::io::ErrorKind::BrokenPipe
                    })
            });
            if is_io_stall {
                return Err(e.context(
                    "disk write stalled - if another application (e.g. VMware) is \
                     accessing the target drive, suspend it and retry",
                ));
            }
            return Err(e);
        }
    };

    if let Some(apm) = apm_data.as_ref().filter(|_| config.install_mac_driver) {
        if crate::backup::apm_extras::driver_missing(&config.backup_folder, apm) {
            log(
                &progress,
                LogLevel::Warning,
                "This backup did not keep the disk's Mac driver; using the bundled one",
            );
            install_bundled_mac_driver(&mut target, config.target_size, &progress);
        }
    }

    // Step 8: Filesystem resize operations (using inner File to avoid buffer flush on every seek)
    set_operation(&progress, "Finalizing filesystems...");

    for pm in &metadata.partitions {
        let ov = match overrides.iter().find(|o| o.index == pm.index) {
            Some(o) => o,
            None => continue,
        };
        let part_offset = ov.effective_start_lba() * 512;
        let export_size = ov.export_size;

        if !pm.defragmented_clone {
            rebuild_outgrown_hfs(
                &mut target,
                part_offset,
                export_size,
                &config.target_path,
                config.target_is_device,
                &progress,
            )?;
        }

        // Get direct access to the File for filesystem operations (avoids SectorAlignedWriter overhead)
        let inner_file = target
            .inner_mut()
            .context("failed to access device for filesystem operations")?;

        // The new start LBA went into the NTFS boot sector as it was written; its backup follows.
        ensure_backup_boot_sector(inner_file, part_offset, &mut |m| {
            log(&progress, LogLevel::Info, m)
        })?;

        // Defragmented-clone partitions (Phase-8 / Step 22f-i) hold a
        // *complete* HFS+/HFSX volume image sized exactly at
        // `imaged_size_bytes`. The volume's primary + alt VHs are already
        // correct for that size; running resize_hfsplus_in_place against the
        // partition window would patch the VH to a different size and
        // corrupt the volume. Restore writes the bytes verbatim and
        // zero-pads the tail when the chosen partition window is larger.
        // Volume-grow on restore is a separate feature (out of Phase-8 scope).
        if pm.defragmented_clone {
            log(
                &progress,
                LogLevel::Info,
                format!(
                    "Partition {}: defragmented HFS+ clone - leaving volume bytes verbatim, \
                     skipping in-place resize",
                    pm.index
                ),
            );
            continue;
        }

        // Resize filesystem if the target differs from the filesystem currently on
        // disk. For a compacted (packed) partition the written stream is the *imaged*
        // (smaller) size, so restoring at the original size must grow it back to
        // fill the partition — comparing against original_size_bytes alone would miss
        // that and leave a small filesystem inside a larger partition.
        let current_fs_bytes = if pm.compacted && pm.imaged_size_bytes > 0 {
            pm.imaged_size_bytes
        } else {
            pm.original_size_bytes
        };
        // A trimmed stream can still declare the size it was cut from, as NTFS, exFAT and ext do.
        let declares_original = pm.compacted && export_size < pm.original_size_bytes;
        let needs_resize = export_size != current_fs_bytes || declares_original;
        // For compacted HFS/HFS+ restored to original size: the backup stream was
        // trimmed to the last used block, so the partition tail was zero-filled above.
        // We must still call resize (with the same export_size) to write the correct
        // alternate volume header into that zero-filled tail.  For other filesystem
        // types, no end-of-partition structure needs fixing.
        let compacted_hfs_fixup = pm.compacted && !needs_resize;
        if needs_resize || compacted_hfs_fixup {
            let fs_type = detect_partition_fs_type(inner_file, part_offset);

            if compacted_hfs_fixup
                && matches!(fs_type, PartitionFsType::Hfs | PartitionFsType::HfsPlus)
            {
                log(
                    &progress,
                    LogLevel::Info,
                    format!(
                        "Partition {}: trimmed HFS/HFS+ backup restored to original size - \
                         writing alternate volume header into zero-filled tail",
                        pm.index
                    ),
                );
            }

            // The shared resizer, as export and Clonezilla use (RST-021); it also covers the Amiga,
            // EFS and QDOS volumes this ladder missed. A same-size HFS call rewrites the alternate VH.
            let mac = matches!(fs_type, PartitionFsType::Hfs | PartitionFsType::HfsPlus);
            if needs_resize || mac {
                let mut info = |msg: &str| log(&progress, LogLevel::Info, msg);
                // Measured from what it declares, so one with no resizer is refused, not cut short.
                let declared = if declares_original {
                    pm.original_size_bytes
                } else {
                    current_fs_bytes
                };
                crate::fs::resize_filesystem_from(
                    inner_file,
                    part_offset,
                    pm.partition_type_string.as_deref(),
                    declared,
                    export_size,
                    &mut info,
                )
                .with_context(|| format!("resizing partition-{}", pm.index))?;
            }
        }

        // Validate filesystem integrity after resize
        if export_size != pm.original_size_bytes || pm.compacted {
            let fs_type = detect_partition_fs_type(inner_file, part_offset);
            if let Err(e) = validate_filesystem_for(inner_file, part_offset, fs_type, &mut |msg| {
                log(&progress, LogLevel::Info, msg)
            }) {
                // A failed check used to vanish behind a reported success (RST-011).
                log(
                    &progress,
                    LogLevel::Warning,
                    format!("Warning: the restored filesystem failed its check: {e:#}"),
                );
            }
        }
    }

    // Step 9: FAT clean flags for every FAT partition that was resized or
    // compacted — one entry per partition offset.
    let mut fat_flag_offsets: Vec<u64> = Vec::new();
    if config.target_is_device {
        for pm in &metadata.partitions {
            if !pm.type_name.to_ascii_lowercase().contains("fat") {
                continue;
            }
            let Some(ov) = overrides.iter().find(|o| o.index == pm.index) else {
                continue;
            };
            if ov.export_size != pm.original_size_bytes || pm.compacted {
                fat_flag_offsets.push(ov.effective_start_lba() * 512);
            }
        }
    }

    if !fat_flag_offsets.is_empty() {
        log(
            &progress,
            LogLevel::Info,
            "Setting FAT clean shutdown flags...",
        );
        write_fat_clean_flags(&mut target, &fat_flag_offsets, &mut |msg| {
            log(&progress, LogLevel::Info, msg)
        })?;
    }

    target.flush()?;
    if !config.target_is_device {
        // Space skipped at the end of the last partition is part of the image; the padding that
        // rounds a volume of 256-byte sectors up to 512 is not.
        let file = target.inner_mut()?;
        let len = file.metadata()?.len();
        if len < total_written || is_superfloppy {
            file.set_len(total_written).context("sizing the image")?;
        }
    }
    target.sync_all().context("syncing the target")?;

    // Close the file to ensure all writes are committed
    drop(target);

    // Step 10: Post-restore summary
    log(
        &progress,
        LogLevel::Info,
        format!(
            "Restore complete: {} bytes written to {}",
            total_written,
            config.target_path.display(),
        ),
    );

    if let Ok(mut p) = progress.lock() {
        p.finished = true;
        p.operation = "Restore complete".to_string();
    }

    Ok(())
}

/// As-is restore for `BackupLayout::SingleFileChd` backups.
///
/// The CHD already contains a real disk image (partition table at sector 0,
/// gaps zero-filled, partitions in place), so restore is `io::copy` of the
/// CHD's logical bytes onto the target. Selected when every per-partition
/// size choice is `Original`; non-Original choices route through
/// `run_single_file_chd_restore_resize`.
fn run_single_file_chd_restore_as_is(
    config: &RestoreConfig,
    progress: Arc<Mutex<RestoreProgress>>,
    metadata: &BackupMetadata,
) -> Result<()> {
    let container_name = metadata.container.as_deref().unwrap_or("disk.chd");
    let container_path = config.backup_folder.join(container_name);
    if !container_path.exists() {
        bail!(
            "the backup's disk image is missing: {}",
            container_path.display()
        );
    }

    log(
        &progress,
        LogLevel::Info,
        format!(
            "Restoring the disk image as-is: {} -> {}",
            container_path.display(),
            config.target_path.display(),
        ),
    );

    set_operation(&progress, "Opening the disk image...");
    let (mut reader, decoded_len) =
        crate::model::source_reader::open_disk_container(&container_path)
            .with_context(|| format!("failed to open {}", container_path.display()))?;
    let logical_size = metadata.container_logical_size.unwrap_or(decoded_len);

    if logical_size > config.target_size {
        bail!(
            "target ({} bytes) is smaller than the disk image ({} bytes). \
             Pick a non-Original size for one or more partitions in the size mode \
             column (Minimum / MinPlus20 / Custom) so the restore can re-pack the \
             disk into the smaller target.",
            config.target_size,
            logical_size,
        );
    }

    set_progress_bytes(&progress, 0, logical_size);

    set_operation(&progress, "Opening target...");
    let device_handle = open_restore_target(
        &config.target_path,
        config.target_is_device,
        None,
        &progress,
    )?;
    let target_file = device_handle.file;
    let mut target = SectorAlignedWriter::new(target_file);

    if is_cancelled(&progress) {
        bail!("restore cancelled");
    }

    // The image overwrites LBA 0 onward, but a stale backup GPT at the END of
    // a larger target would survive and still announce a GPT disk.
    if metadata.partition_table_type != "GPT"
        && metadata.partition_table_type != "None"
        && !is_disk_label_scheme(&metadata.partition_table_type)
    {
        clear_gpt_structures(&mut target, config.target_size, &mut |msg| {
            log(&progress, LogLevel::Info, msg);
        })?;
    }

    // Stream the CHD's logical bytes onto the target. 1 MiB chunks per the
    // I/O sizing guidance in CONTRIBUTING.md.
    set_operation(&progress, "Writing disk image...");
    let mut buf = vec![0u8; 1024 * 1024];
    let mut written: u64 = 0;
    let mut remaining = logical_size;
    while remaining > 0 {
        if is_cancelled(&progress) {
            bail!("restore cancelled");
        }
        let want = remaining.min(buf.len() as u64) as usize;
        reader
            .read_exact(&mut buf[..want])
            .with_context(|| format!("failed to read the disk image at offset {written}"))?;
        target
            .write_all(&buf[..want])
            .with_context(|| format!("failed to write to target at offset {written}"))?;
        written += want as u64;
        remaining -= want as u64;
        set_progress_bytes(&progress, written, logical_size);
    }
    target.flush().context("failed to flush target")?;

    if metadata.partition_table_type == "MBR" && metadata.partitions.iter().any(|p| p.is_logical) {
        let inner = target
            .inner_mut()
            .context("failed to access target file for the EBRs")?;
        if restore_missing_ebrs(inner, metadata)? {
            log(
                &progress,
                LogLevel::Info,
                "Rebuilt the links to the logical partitions, which this backup lacks",
            );
        }
    }

    // A packed FAT/NTFS/exFAT body sits shrunk inside its full extent in the
    // CHD; grow it back to the extent, as the per-partition restore does.
    let compacted: Vec<&crate::backup::metadata::PartitionMetadata> = metadata
        .partitions
        .iter()
        .filter(|pm| pm.compacted && !pm.defragmented_clone)
        .collect();
    if !compacted.is_empty() {
        set_operation(&progress, "Finalizing filesystems...");
        let inner_file = target
            .inner_mut()
            .context("failed to access target file for filesystem fixups")?;
        for pm in compacted {
            let offset = pm.start_lba * 512;
            let full_size = pm.imaged_size_bytes.max(pm.original_size_bytes);
            let mut local_log = |m: &str| log(&progress, LogLevel::Info, m);
            match detect_partition_fs_type(inner_file, offset) {
                PartitionFsType::Fat => {
                    let sectors = crate::fs::native_sectors(inner_file, offset, full_size)?.0;
                    resize_fat_in_place(inner_file, offset, sectors, &mut local_log)
                        .with_context(|| format!("grow partition-{} FAT", pm.index))?;
                }
                PartitionFsType::Ntfs => {
                    let sectors = crate::fs::native_sectors(inner_file, offset, full_size)?.1;
                    resize_ntfs_in_place(inner_file, offset, sectors, &mut local_log)
                        .with_context(|| format!("grow partition-{} NTFS", pm.index))?;
                    ensure_backup_boot_sector(inner_file, offset, &mut local_log)?;
                }
                PartitionFsType::Exfat => {
                    let sectors = crate::fs::native_sectors(inner_file, offset, full_size)?.2;
                    resize_exfat_in_place(inner_file, offset, sectors, &mut local_log)
                        .with_context(|| format!("grow partition-{} exFAT", pm.index))?;
                    crate::fs::grow_exfat_past_its_fat(
                        inner_file,
                        offset,
                        full_size,
                        &mut local_log,
                    )
                    .with_context(|| format!("grow partition-{} exFAT", pm.index))?;
                }
                _ => {}
            }
        }
        target.flush().context("failed to flush target")?;
    }
    // The writer rounds a disk of 256-byte sectors up to 512.
    if !config.target_is_device && written % 512 != 0 {
        target.inner_mut()?.set_len(written)?;
    }
    target.sync_all().context("syncing the target")?;

    log(
        &progress,
        LogLevel::Info,
        format!(
            "Restore complete: {} bytes written to {}",
            written,
            config.target_path.display(),
        ),
    );

    if let Ok(mut p) = progress.lock() {
        p.finished = true;
        p.operation = "Restore complete".to_string();
    }
    Ok(())
}

/// Re-resize restore for `BackupLayout::SingleFileChd` backups.
///
/// Extracts each partition body from `disk.chd`, lays it out at the
/// user-chosen new offset/size on the target, patches the partition
/// table accordingly, and runs the standard `resize_*_in_place` +
/// `patch_hidden_sectors_for` fixups so the resulting disk is a
/// self-consistent image.
///
/// "Original" partition sizing in this path means "as-stored in the CHD"
/// (i.e. `imaged_size_bytes`), not the source disk's pre-Stage-4b
/// original — once a backup is committed, its CHD layout is the source
/// of truth.
///
/// Logical partitions get their EBR chain rebuilt for the new layout, as the
/// per-partition restore does.
fn run_single_file_chd_restore_resize(
    config: &RestoreConfig,
    progress: Arc<Mutex<RestoreProgress>>,
    metadata: &BackupMetadata,
) -> Result<()> {
    let container_name = metadata.container.as_deref().unwrap_or("disk.chd");
    let container_path = config.backup_folder.join(container_name);
    if !container_path.exists() {
        bail!(
            "the backup's disk image is missing: {}",
            container_path.display()
        );
    }

    log(
        &progress,
        LogLevel::Info,
        format!(
            "Restoring the disk image with resized partitions: {} -> {}",
            container_path.display(),
            config.target_path.display(),
        ),
    );

    // Treat the CHD's current layout (imaged_size_bytes) as the baseline
    // for "Original". `calculate_restore_layout` keys off
    // `original_size_bytes`, so swap them in a clone before calling.
    // A partition the backup shrank keeps its real original: that is the size "Original" offers.
    let mut adjusted = metadata.clone();
    for pm in adjusted.partitions.iter_mut().filter(|pm| !pm.resized) {
        pm.original_size_bytes = pm.imaged_size_bytes;
    }

    set_operation(&progress, "Calculating new partition layout...");
    let mut overrides = calculate_restore_layout(
        &adjusted,
        &config.alignment,
        &config.partition_sizes,
        config.target_size,
    )?;
    for ov in &overrides {
        log(
            &progress,
            LogLevel::Info,
            format!(
                "Partition {}: LBA {} -> {}, size {} bytes",
                ov.index,
                ov.start_lba,
                ov.effective_start_lba(),
                ov.export_size,
            ),
        );
    }

    // A Custom size below the filesystem's floor was already refused by `calculate_restore_layout` (RST-019).
    set_operation(&progress, "Opening the disk image...");
    let (mut image, _) = crate::model::source_reader::open_disk_container(&container_path)
        .with_context(|| format!("failed to open {}", container_path.display()))?;

    // A disk label rides verbatim in the CHD's head region. Rewrite it for the
    // new layout, and copy the bodies to wherever the label now says they go.
    let patched_head = if crate::partition::restore_patch::can_patch(&metadata.partition_table_type)
    {
        for ov in &overrides {
            let Some(pm) = metadata.partitions.iter().find(|p| p.index == ov.index) else {
                continue;
            };
            if ov.export_size == pm.imaged_size_bytes {
                continue;
            }
            if let crate::fs::InPlaceResize::Unsupported(name) = crate::fs::in_place_resize_support(
                &mut image,
                pm.start_lba * 512,
                pm.partition_type_string.as_deref(),
            ) {
                bail!(
                    "partition-{} holds {name}, which cannot be resized in place; \
                     restore it at Original size",
                    pm.index
                );
            }
        }
        let head_len = metadata
            .partitions
            .iter()
            .map(|pm| pm.start_lba * 512)
            .min()
            .unwrap_or(512)
            .max(512);
        let mut head = vec![0u8; head_len as usize];
        image
            .seek(SeekFrom::Start(0))
            .context("seek the disk image to its head region")?;
        image
            .read_exact(&mut head)
            .context("read the head region from the disk image")?;
        let mut local_log = |m: &str| log(&progress, LogLevel::Info, m);
        let patched = crate::partition::restore_patch::patch_head_for_restore(
            &metadata.partition_table_type,
            &head,
            &overrides,
            config.target_size,
            &mut local_log,
        )?;
        overrides = patched.overrides;
        for ov in &overrides {
            log(
                &progress,
                LogLevel::Info,
                format!(
                    "Partition {}: label places it at LBA {}, {} bytes",
                    ov.index,
                    ov.effective_start_lba(),
                    ov.export_size,
                ),
            );
        }
        Some(patched.head)
    } else {
        None
    };

    set_operation(&progress, "Opening target...");
    // Pre-sized, so the resizers' reads past the copied data (an alt-VH region) find zeros.
    let device_handle = open_restore_target(
        &config.target_path,
        config.target_is_device,
        Some(config.target_size),
        &progress,
    )?;
    let target_file = device_handle.file;
    let mut target = SectorAlignedWriter::new(target_file);

    let target_sectors = config.target_size / 512;
    let is_gpt = metadata.partition_table_type == "GPT";
    let is_apm = metadata.partition_table_type == "APM";
    let is_superfloppy = metadata.partition_table_type == "None";
    // Same as the per-partition restore: an MBR / APM layout must not leave a
    // stale GPT, primary or backup, on the target.
    if !is_gpt && !is_superfloppy && !is_disk_label_scheme(&metadata.partition_table_type) {
        clear_gpt_structures(&mut target, config.target_size, &mut |msg| {
            log(&progress, LogLevel::Info, msg);
        })?;
    }

    // Step 1: write the patched partition table at sector 0 (and APM
    // head / GPT primary as appropriate). The backup GPT goes at the
    // end after partition data is written.
    set_operation(&progress, "Writing partition table...");
    let mut gpt_for_backup_header: Option<Gpt> = None;
    let mut ebr_result: Option<EbrChainResult> = None;
    let mut chd_apm: Option<Apm> = None;
    if is_superfloppy {
        // No table to write.
    } else if patched_head.is_some() {
        // Written after the bodies, so it also covers a label that lives inside
        // the first partition (a SunOS slice 0 at cylinder 0).
    } else if is_gpt {
        let gpt_path = config.backup_folder.join("gpt.json");
        let gpt: Gpt = serde_json::from_reader(
            File::open(&gpt_path)
                .with_context(|| format!("failed to open {}", gpt_path.display()))?,
        )
        .context("failed to parse gpt.json")?;
        let patched = gpt.patch_for_restore(&overrides, target_sectors);
        target
            .write_all(&Gpt::build_protective_mbr(target_sectors))
            .context("failed to write protective MBR")?;
        target
            .write_all(&patched.build_primary_gpt(target_sectors))
            .context("failed to write primary GPT")?;
        gpt_for_backup_header = Some(patched);
    } else if is_apm {
        let apm_path = config.backup_folder.join("apm.json");
        let apm: Apm = serde_json::from_reader(
            File::open(&apm_path)
                .with_context(|| format!("failed to open {}", apm_path.display()))?,
        )
        .context("failed to parse apm.json")?;
        // A zero block size in an apm.json written before part-tables 0.2 means 512, as the parser now reads it.
        let block_size = match apm.ddr.block_size {
            0 => 512,
            n => n as u64,
        };
        let target_blocks = u32::try_from(config.target_size / block_size)
            .context("the target has more APM blocks than a 32-bit count can hold")?;
        let patched = apm
            .patch_for_restore(&overrides, target_blocks)
            .context("patching the APM")?;
        let blocks = patched.build_apm_blocks(Some(target_blocks));
        target
            .write_all(&blocks)
            .context("failed to write APM head")?;
        // Driver bodies are not in `metadata.partitions`; they are copied after the partitions.
        chd_apm = Some(apm);
    } else {
        // MBR: pull sector 0 from the CHD (it already carries any Stage
        // 4b patches from backup time) and re-patch with the new
        // overrides for restore-time changes.
        let mut mbr = [0u8; 512];
        image
            .seek(SeekFrom::Start(0))
            .context("failed to seek the disk image to sector 0")?;
        image
            .read_exact(&mut mbr)
            .context("failed to read the MBR from the disk image")?;
        patch_mbr_entries(&mut mbr, &overrides).context("patching the MBR")?;
        for index in part_tables::mbr::clear_orphan_entries_overlapping(&mut mbr, &overrides) {
            log(
                &progress,
                LogLevel::Warning,
                format!(
                    "MBR entry {index} was not part of this backup and the new layout \
                     overwrites its sectors; the entry has been removed"
                ),
            );
        }

        // If the source had logical partitions, rebuild the EBR chain so
        // it reflects the new sizes/positions. The CHD only carries each
        // logical's body — the EBR sectors between them were zero-filled
        // at backup time (see `single_file_chd::run`'s extended-container
        // skip). We mirror `rbformats::reconstruct_disk_from_backup`'s
        // approach: build the chain, repatch the MBR's extended-container
        // total_sectors to match, then write the EBR sectors after the
        // partition table.
        ebr_result = build_restore_ebr_chain(metadata, &overrides, Some(&mbr))?;
        if let Some(ref result) = ebr_result {
            let extended_start = result.extended_start_lba as u64;
            let last_end_lba = result
                .logical_starts
                .iter()
                .filter_map(|(idx, start_lba)| {
                    let size = overrides
                        .iter()
                        .find(|o| o.index == *idx)
                        .map(|o| o.export_size / 512)
                        .or_else(|| {
                            metadata
                                .partitions
                                .iter()
                                .find(|pm| pm.index == *idx)
                                .map(|pm| pm.imaged_size_bytes / 512)
                        })?;
                    Some(start_lba + size)
                })
                .max();
            if let Some(end_lba) = last_end_lba {
                let new_total_sectors = (end_lba - extended_start) as u32;
                if crate::partition::set_extended_total_sectors(
                    &mut mbr,
                    extended_start,
                    new_total_sectors,
                ) {
                    log(
                        &progress,
                        LogLevel::Info,
                        format!(
                            "Patched MBR extended container: total_sectors = {new_total_sectors}"
                        ),
                    );
                }
            }
        }

        target
            .write_all(&mbr)
            .context("failed to write MBR to target")?;

        // Write the rebuilt EBR sectors. Each lives one sector before its
        // logical partition's start LBA — body writes below land at
        // `start_lba + 1 sector`, so they don't clobber these.
        if let Some(ref result) = ebr_result {
            log(
                &progress,
                LogLevel::Info,
                format!(
                    "Writing {} EBR sector(s) for logical partitions...",
                    result.ebr_sectors.len()
                ),
            );
            for (ebr_offset, ebr_sector) in &result.ebr_sectors {
                target
                    .seek(SeekFrom::Start(*ebr_offset))
                    .context("failed to seek target to EBR offset")?;
                target
                    .write_all(ebr_sector)
                    .context("failed to write EBR sector")?;
            }
        }
    }

    // Pre-flight: a 1 MiB chunk size for the partition copy loop, sized
    // per CONTRIBUTING.md's I/O guidance.
    const CHUNK: usize = 1024 * 1024;
    // The bytes the copy loop below writes: each body, plus the zeroed space a grow needs.
    let mut total_logical_bytes: u64 = 0;
    for pm in &metadata.partitions {
        let Some(ov) = overrides.iter().find(|o| o.index == pm.index) else {
            continue;
        };
        let to_copy = pm.imaged_size_bytes.min(ov.export_size);
        let pad = ov.export_size - to_copy;
        let pad = if pad > 0 && !crate::fs::grow_reads_new_space(&mut image, pm.start_lba * 512) {
            pad.min(CHUNK as u64)
        } else {
            pad
        };
        total_logical_bytes += to_copy + pad;
    }
    set_progress_bytes(&progress, 0, total_logical_bytes.max(1));
    set_operation(&progress, "Copying partitions...");

    // Helper: resolve the *target* LBA for a partition, using the
    // EBR-recalculated positions for logical partitions when present.
    // Mirrors `rbformats::reconstruct_disk_from_backup` so the layouts
    // produced by the two paths agree.
    let get_partition_lba = |pm: &crate::backup::metadata::PartitionMetadata| -> u64 {
        if pm.is_logical {
            if let Some(ref r) = ebr_result {
                if let Some((_, lba)) = r.logical_starts.iter().find(|(i, _)| *i == pm.index) {
                    return *lba;
                }
            }
        }
        overrides
            .iter()
            .find(|o| o.index == pm.index)
            .map(|o| o.effective_start_lba())
            .unwrap_or(pm.start_lba)
    };

    // Step 2: write each partition body into its new home. Sort by new
    // start LBA so we always seek forward — APM driver+data ordering
    // can interleave indices.
    let mut sorted: Vec<&crate::backup::metadata::PartitionMetadata> =
        metadata.partitions.iter().collect();
    sorted.sort_by_key(|pm| get_partition_lba(pm));

    let mut buf = vec![0u8; CHUNK];
    let mut bytes_progressed: u64 = 0;
    for pm in &sorted {
        if is_cancelled(&progress) {
            bail!("restore cancelled");
        }
        let ov = match overrides.iter().find(|o| o.index == pm.index) {
            Some(o) => o,
            None => continue,
        };
        let new_offset = get_partition_lba(pm) * 512;
        let export_size = ov.export_size;

        // Source range inside the CHD: `pm.start_lba` was set by Stage
        // 4b's metadata writer to the partition's in-CHD position.
        let chd_offset = pm.start_lba * 512;
        let chd_size = pm.imaged_size_bytes;
        let to_copy = chd_size.min(export_size);

        log(
            &progress,
            LogLevel::Info,
            format!(
                "Partition {}: copying {} bytes from image offset {} to target offset {}",
                pm.index, to_copy, chd_offset, new_offset
            ),
        );

        target
            .seek(SeekFrom::Start(new_offset))
            .with_context(|| format!("seek target to partition-{} offset", pm.index))?;
        image
            .seek(SeekFrom::Start(chd_offset))
            .with_context(|| format!("seek the disk image to partition-{}", pm.index))?;

        let mut remaining = to_copy;
        while remaining > 0 {
            if is_cancelled(&progress) {
                bail!("restore cancelled");
            }
            let want = remaining.min(buf.len() as u64) as usize;
            image
                .read_exact(&mut buf[..want])
                .with_context(|| format!("read partition-{} from the disk image", pm.index))?;
            target
                .write_all(&buf[..want])
                .with_context(|| format!("write partition-{} body to target", pm.index))?;
            remaining -= want as u64;
            bytes_progressed += want as u64;
            set_progress_bytes(&progress, bytes_progressed, total_logical_bytes);
        }

        // Grow case: zero the space past the copied bytes, which some resizers read back (device
        // junk would not do). FAT and exFAT never read it, so they only get their last MiB.
        if to_copy < export_size {
            let mut pad = export_size - to_copy;
            if !crate::fs::grow_reads_new_space(&mut image, chd_offset) {
                let tail = pad.min(CHUNK as u64);
                target
                    .seek(SeekFrom::Start(new_offset + export_size - tail))
                    .with_context(|| format!("seek to partition-{} tail", pm.index))?;
                pad = tail;
            } else {
                set_operation(
                    &progress,
                    format!("Zeroing partition {}'s new space...", pm.index),
                );
            }
            let zeros = vec![0u8; CHUNK];
            while pad > 0 {
                if is_cancelled(&progress) {
                    bail!("restore cancelled");
                }
                let want = pad.min(zeros.len() as u64) as usize;
                target
                    .write_all(&zeros[..want])
                    .with_context(|| format!("zero-pad partition-{} grow region", pm.index))?;
                pad -= want as u64;
                bytes_progressed += want as u64;
                set_progress_bytes(&progress, bytes_progressed, total_logical_bytes);
            }
        }
    }

    target
        .flush()
        .context("flush target after partition writes")?;
    if let Some(head) = &patched_head {
        target
            .seek(SeekFrom::Start(0))
            .context("seek target to the head region")?;
        target
            .write_all(head)
            .context("write the rewritten head region")?;
        target.flush().context("flush the head region")?;
    }
    if let Some(apm) = &chd_apm {
        crate::backup::apm_extras::copy_from(
            &mut image,
            apm,
            &overrides,
            config.target_size,
            &mut target,
            &mut |m| log(&progress, LogLevel::Info, m),
        )?;
    }

    // Step 3: filesystem resize + hidden-sector patches per partition.
    set_operation(&progress, "Finalizing filesystems...");
    for pm in &metadata.partitions {
        if let Some(ov) = overrides.iter().find(|o| o.index == pm.index) {
            rebuild_outgrown_hfs(
                &mut target,
                get_partition_lba(pm) * 512,
                ov.export_size,
                &config.target_path,
                config.target_is_device,
                &progress,
            )?;
        }
    }
    {
        let inner_file = target
            .inner_mut()
            .context("failed to access target file for filesystem fixups")?;
        for pm in &metadata.partitions {
            let ov = match overrides.iter().find(|o| o.index == pm.index) {
                Some(o) => o,
                None => continue,
            };
            let new_start_lba = get_partition_lba(pm);
            let new_offset = new_start_lba * 512;
            let export_size = ov.export_size;
            // Resize is needed if the partition's size changed compared
            // to what the CHD held.
            if export_size != pm.imaged_size_bytes {
                let mut local_log = |m: &str| log(&progress, LogLevel::Info, m);
                crate::fs::resize_filesystem_from(
                    inner_file,
                    new_offset,
                    pm.partition_type_string.as_deref(),
                    pm.imaged_size_bytes,
                    export_size,
                    &mut local_log,
                )
                .with_context(|| format!("resize partition-{} filesystem", pm.index))?;
            }
            let mut local_log = |m: &str| log(&progress, LogLevel::Info, m);
            patch_hidden_sectors_for(inner_file, new_offset, new_start_lba, &mut local_log)
                .with_context(|| format!("patch hidden sectors for partition-{}", pm.index))?;
            ensure_backup_boot_sector(inner_file, new_offset, &mut local_log)?;
        }
    }

    // Step 4: GPT backup header at the end of the target.
    if let Some(patched) = gpt_for_backup_header {
        let backup = patched.build_backup_gpt(target_sectors);
        let backup_offset = (target_sectors - 33) * 512;
        target
            .seek(SeekFrom::Start(backup_offset))
            .context("seek to backup GPT offset")?;
        target.write_all(&backup).context("write backup GPT")?;
    }

    target.flush().context("final flush")?;
    target.sync_all().context("syncing the target")?;

    log(
        &progress,
        LogLevel::Info,
        format!(
            "Re-resize restore complete: {}",
            config.target_path.display()
        ),
    );
    if let Ok(mut p) = progress.lock() {
        p.finished = true;
        p.operation = "Restore complete".to_string();
    }
    Ok(())
}

/// Calculate the final partition layout for a Clonezilla image restore.
pub fn calculate_clonezilla_restore_layout(
    cz_image: &ClonezillaImage,
    alignment: &RestoreAlignment,
    partition_sizes: &[RestorePartitionSize],
    target_size: u64,
) -> Result<Vec<PartitionSizeOverride>> {
    // Determine alignment parameters
    let (first_partition_lba, alignment_sectors, heads, spt) = match alignment {
        RestoreAlignment::Original => {
            // Use the original alignment from the Clonezilla image
            let first_lba = cz_image
                .partitions
                .iter()
                .filter(|p| !p.is_extended)
                .map(|p| p.start_lba)
                .min()
                .unwrap_or(63);
            // Detect alignment from partition starts
            let alignment_sectors = detect_clonezilla_alignment(cz_image);
            (
                first_lba,
                alignment_sectors,
                cz_image.heads as u16,
                cz_image.sectors_per_track as u16,
            )
        }
        RestoreAlignment::Modern1MB => (2048, 2048, 0, 0),
        RestoreAlignment::Custom(n) => (*n, *n, 0, 0),
    };
    // Zero geometry leaves CHS stale after a move; the image's or the BIOS's 255/63 fills it (RST-013).
    let (heads, spt) = match (heads, spt) {
        (h, s) if h > 0 && s > 0 => (h, s),
        _ if cz_image.heads > 0 && cz_image.sectors_per_track > 0 => {
            (cz_image.heads as u16, cz_image.sectors_per_track as u16)
        }
        _ => (255, 63),
    };

    let mut overrides = Vec::new();
    let mut current_lba = first_partition_lba;

    // GPT: partitions must start at or after LBA 34
    if cz_image.is_gpt && current_lba < 34 {
        current_lba = 34;
    }

    // For GPT, reserve 33 sectors at end for backup GPT
    let usable_target_size = if cz_image.is_gpt {
        target_size.saturating_sub(33 * 512)
    } else {
        target_size
    };

    // Sort partitions by start LBA for layout calculation
    let mut sorted_parts: Vec<&dsk_clonezilla::metadata::ClonezillaPartition> = cz_image
        .partitions
        .iter()
        .filter(|p| !p.is_extended)
        .collect();
    sorted_parts.sort_by_key(|p| p.start_lba);
    let first_logical_lba = sorted_parts
        .iter()
        .find(|p| p.is_logical)
        .map(|p| p.start_lba);

    for cz_part in &sorted_parts {
        let size_choice = partition_sizes
            .iter()
            .find(|s| s.index == cz_part.index)
            .map(|s| &s.size_choice)
            .unwrap_or(&RestoreSizeChoice::Original);

        // Leave room for the EBR (and the first logical's original offset from the container)
        if cz_part.is_logical {
            current_lba += if Some(cz_part.start_lba) == first_logical_lba {
                clonezilla_first_ebr_gap(cz_image)
            } else {
                1
            };
        }

        // Align current_lba to boundary
        if alignment_sectors > 0 {
            let rem = current_lba % alignment_sectors;
            if rem != 0 {
                current_lba += alignment_sectors - rem;
            }
        }

        let partition_size = match size_choice {
            RestoreSizeChoice::Original => cz_part.size_bytes(),
            RestoreSizeChoice::Minimum => {
                let min = cz_part.size_bytes(); // partclone doesn't have a smaller "imaged" size
                (min + 511) & !511
            }
            RestoreSizeChoice::Custom(bytes) => (bytes + 511) & !511,
            RestoreSizeChoice::FillRemaining => {
                let used_bytes = current_lba * 512;
                if usable_target_size > used_bytes {
                    usable_target_size - used_bytes
                } else {
                    cz_part.size_bytes()
                }
            }
        };

        let new_start_lba = if current_lba != cz_part.start_lba {
            Some(current_lba)
        } else {
            None
        };

        overrides.push(PartitionSizeOverride {
            index: cz_part.index,
            start_lba: cz_part.start_lba,
            original_size: cz_part.size_bytes(),
            export_size: partition_size,
            new_start_lba,
            heads,
            sectors_per_track: spt,
        });

        current_lba += partition_size / 512;
    }

    // Validate: no partition extends past usable area
    let usable_sectors = usable_target_size / 512;
    for ov in &overrides {
        let end_lba = ov.effective_start_lba() + ov.export_size / 512;
        if end_lba > usable_sectors {
            bail!(
                "Partition {} would end at LBA {} which exceeds usable area ({} sectors).{}",
                ov.index,
                end_lba,
                usable_sectors,
                repack_hint(alignment),
            );
        }
    }

    Ok(overrides)
}

/// Sectors between the extended container start and its first logical partition.
fn clonezilla_first_ebr_gap(cz_image: &ClonezillaImage) -> u64 {
    let ext = cz_image.partitions.iter().find(|p| p.is_extended);
    let first = cz_image
        .partitions
        .iter()
        .filter(|p| p.is_logical && !p.is_extended)
        .map(|p| p.start_lba)
        .min();
    match (ext, first) {
        (Some(e), Some(f)) if f > e.start_lba => f - e.start_lba,
        _ => 1,
    }
}

/// CHD backups made before BKP-002 was fixed hold the logical partitions but not their EBRs; write
/// them back from the metadata. Does nothing when the chain is there.
fn restore_missing_ebrs(
    target: &mut (impl Read + Write + Seek),
    metadata: &BackupMetadata,
) -> Result<bool> {
    let mut mbr = [0u8; 512];
    target.seek(SeekFrom::Start(0))?;
    target.read_exact(&mut mbr).context("re-read the MBR")?;
    let Some(chain) = build_restore_ebr_chain(metadata, &[], Some(&mbr))? else {
        return Ok(false);
    };
    let found = part_tables::mbr::ebr_chain_sectors(target, chain.extended_start_lba)
        .context("look for the EBRs")?;
    if !found.is_empty() {
        return Ok(false);
    }
    for (offset, sector) in &chain.ebr_sectors {
        target.seek(SeekFrom::Start(*offset))?;
        target.write_all(sector).context("write an EBR")?;
    }
    target.flush()?;
    Ok(true)
}

/// Where the extended container and its EBRs go after a Clonezilla restore layout.
pub(crate) struct ClonezillaEbrLayout {
    pub(crate) ext_start: u32,
    pub(crate) ext_sectors: u32,
    pub(crate) ebr_sectors: Vec<(u64, [u8; 512])>,
}

/// Rebuild the EBR chain; Clonezilla saves only the first EBR and relies on sfdisk to redo the rest.
pub(crate) fn clonezilla_ebr_layout(
    cz_image: &ClonezillaImage,
    overrides: &[PartitionSizeOverride],
) -> Result<Option<ClonezillaEbrLayout>> {
    let Some(ext) = cz_image.partitions.iter().find(|p| p.is_extended) else {
        return Ok(None);
    };
    let mut logicals: Vec<&dsk_clonezilla::metadata::ClonezillaPartition> = cz_image
        .partitions
        .iter()
        .filter(|p| p.is_logical && !p.is_extended)
        .collect();
    if logicals.is_empty() {
        return Ok(None);
    }
    logicals.sort_by_key(|p| p.start_lba);

    let mut unchanged = true;
    let infos: Vec<LogicalPartitionInfo> = logicals
        .iter()
        .map(|p| {
            let ov = overrides.iter().find(|o| o.index == p.index);
            let start = ov.map(|o| o.effective_start_lba()).unwrap_or(p.start_lba);
            let size = ov.map(|o| o.export_size / 512).unwrap_or(p.size_sectors);
            unchanged &= start == p.start_lba && size == p.size_sectors;
            LogicalPartitionInfo {
                start_lba: start as u32,
                total_sectors: size as u32,
                partition_type: p.partition_type_byte,
            }
        })
        .collect();

    let ext_start = infos[0].start_lba - clonezilla_first_ebr_gap(cz_image) as u32;
    let last_end = infos
        .iter()
        .map(|i| i.start_lba + i.total_sectors)
        .max()
        .unwrap_or(ext_start);
    let ext_sectors = if unchanged {
        ext.size_sectors as u32
    } else {
        last_end - ext_start
    };
    // Without a chain the logicals vanish, so a chain that can't be built stops the restore (RST-006).
    let ebr_sectors = build_ebr_chain(ext_start, &infos).context("rebuild the EBR chain")?;
    Ok(Some(ClonezillaEbrLayout {
        ext_start,
        ext_sectors,
        ebr_sectors,
    }))
}

/// Point the MBR's extended-container entry at the rebuilt container.
pub(crate) fn patch_clonezilla_extended_entry(
    mbr: &mut [u8; 512],
    cz_image: &ClonezillaImage,
    layout: &ClonezillaEbrLayout,
) {
    let Some(ext) = cz_image.partitions.iter().find(|p| p.is_extended) else {
        return;
    };
    if let Some(off) = crate::partition::extended_entry_offset(mbr, ext.start_lba) {
        mbr[off + 8..off + 12].copy_from_slice(&layout.ext_start.to_le_bytes());
        mbr[off + 12..off + 16].copy_from_slice(&layout.ext_sectors.to_le_bytes());
        let (h, s) = (cz_image.heads, cz_image.sectors_per_track);
        if h > 0 && s > 0 {
            let end = layout
                .ext_start
                .saturating_add(layout.ext_sectors.saturating_sub(1));
            for (base, lba) in [(off + 1, layout.ext_start), (off + 5, end)] {
                let (c, hh, ss) = lba_to_chs(lba, h, s);
                mbr[base] = hh as u8;
                mbr[base + 1] = ((c >> 2) & 0xC0) as u8 | (ss & 0x3F) as u8;
                mbr[base + 2] = c as u8;
            }
        }
    }
}

/// Detect the alignment pattern from a Clonezilla image's partition table.
fn detect_clonezilla_alignment(cz_image: &ClonezillaImage) -> u64 {
    let starts: Vec<u64> = cz_image
        .partitions
        .iter()
        .filter(|p| !p.is_extended && p.start_lba > 0)
        .map(|p| p.start_lba)
        .collect();

    if starts.is_empty() {
        return 1;
    }

    // Check if all partitions are aligned to a common boundary
    for alignment in [2048u64, 63] {
        if starts.iter().all(|&s| s % alignment == 0 || s == starts[0]) {
            return alignment;
        }
    }

    1 // No alignment detected
}

/// Restore a Clonezilla image to a target device or file.
fn run_clonezilla_restore(
    config: RestoreConfig,
    progress: Arc<Mutex<RestoreProgress>>,
) -> Result<()> {
    log(
        &progress,
        LogLevel::Info,
        format!(
            "Detected Clonezilla image in {}",
            config.backup_folder.display()
        ),
    );

    // Load Clonezilla image metadata
    set_operation(&progress, "Loading Clonezilla image...");
    let cz_image = dsk_clonezilla::metadata::load(&config.backup_folder)
        .context("failed to load Clonezilla image metadata")?;

    log(
        &progress,
        LogLevel::Info,
        format!(
            "Clonezilla image: {} partition(s), source disk: {}",
            cz_image.partitions.len(),
            cz_image.disk_name,
        ),
    );

    // Verify partclone files exist
    for cz_part in &cz_image.partitions {
        if cz_part.is_extended {
            continue;
        }
        for f in &cz_part.partclone_files {
            if !f.exists() {
                bail!("Missing partclone data file: {}", f.display());
            }
        }
    }

    if is_cancelled(&progress) {
        bail!("restore cancelled");
    }

    // Calculate partition layout
    set_operation(&progress, "Calculating partition layout...");
    let overrides = calculate_clonezilla_restore_layout(
        &cz_image,
        &config.alignment,
        &config.partition_sizes,
        config.target_size,
    )?;

    for ov in &overrides {
        let start = ov.effective_start_lba();
        let size_mib = ov.export_size / (1024 * 1024);
        log(
            &progress,
            LogLevel::Info,
            format!(
                "Partition {}: LBA {} -> {}, size {} MiB",
                ov.index, ov.start_lba, start, size_mib,
            ),
        );
    }

    // Pre-flight check
    let total_bytes: u64 = overrides.iter().map(|o| o.export_size).sum();
    if total_bytes > config.target_size {
        bail!(
            "Total partition size ({} bytes) exceeds target ({} bytes)",
            total_bytes,
            config.target_size,
        );
    }

    // Progress total = end of last partition (includes gaps between partitions)
    let data_extent: u64 = overrides
        .iter()
        .map(|o| (o.effective_start_lba() + o.export_size / 512) * 512)
        .max()
        .unwrap_or(0);
    set_progress_bytes(&progress, 0, data_extent);

    if is_cancelled(&progress) {
        bail!("restore cancelled");
    }

    // Open target
    set_operation(&progress, "Opening target...");
    let device_handle = open_restore_target(
        &config.target_path,
        config.target_is_device,
        None,
        &progress,
    )?;

    let target_file = device_handle.file;
    let mut target = SectorAlignedWriter::new(target_file);

    if is_cancelled(&progress) {
        bail!("restore cancelled");
    }

    // Parse GPT from raw sectors if this is a GPT image
    let gpt_data: Option<Gpt> = if cz_image.is_gpt {
        if let Some(ref raw) = cz_image.gpt_primary_raw {
            // gpt_primary_raw contains LBAs 0-33 (or just 1-33); parse GPT from it
            let mut cursor = std::io::Cursor::new(raw);
            match Gpt::parse(&mut cursor) {
                Ok(gpt) => {
                    log(
                        &progress,
                        LogLevel::Info,
                        format!("Parsed GPT from raw sectors: {} entries", gpt.entries.len()),
                    );
                    Some(gpt)
                }
                // Falling back to the MBR branch would write a GPT disk as MBR (RST-010).
                Err(e) => bail!("this Clonezilla image's GPT can't be parsed: {e}"),
            }
        } else {
            bail!("this Clonezilla GPT image has no saved GPT sectors");
        }
    } else {
        None
    };

    // Clear any residual GPT structures from the target disk (MBR restores only)
    if !cz_image.is_gpt {
        clear_gpt_structures(&mut target, config.target_size, &mut |msg| {
            log(&progress, LogLevel::Info, msg);
        })?;
    }

    // Write disk image
    set_operation(&progress, "Writing disk image...");
    let total_written = write_clonezilla_disk(
        &cz_image,
        &overrides,
        &mut target,
        config.target_is_device,
        config.write_zeros_to_unused,
        gpt_data.as_ref(),
        config.target_size,
        &progress,
    )?;

    // Filesystem resize operations
    set_operation(&progress, "Finalizing filesystems...");

    // Sort overrides the same way as partitions
    let mut sorted_parts: Vec<&dsk_clonezilla::metadata::ClonezillaPartition> = cz_image
        .partitions
        .iter()
        .filter(|p| !p.is_extended)
        .collect();
    sorted_parts.sort_by_key(|p| p.start_lba);

    for cz_part in &sorted_parts {
        let ov = match overrides.iter().find(|o| o.index == cz_part.index) {
            Some(o) => o,
            None => continue,
        };

        let part_offset = ov.effective_start_lba() * 512;
        let export_size = ov.export_size;

        rebuild_outgrown_hfs(
            &mut target,
            part_offset,
            export_size,
            &config.target_path,
            config.target_is_device,
            &progress,
        )?;

        let inner_file = target
            .inner_mut()
            .context("failed to access device for filesystem operations")?;

        // One resizer list, as the other restores use (RST-014); it refuses a cut it can't make (RST-002).
        if export_size != cz_part.size_bytes() {
            let fs_type = detect_partition_fs_type(inner_file, part_offset);
            let mut info = |msg: &str| log(&progress, LogLevel::Info, msg);
            crate::fs::resize_filesystem_from(
                inner_file,
                part_offset,
                None,
                cz_part.size_bytes(),
                export_size,
                &mut info,
            )
            .with_context(|| format!("resize {} filesystem", cz_part.device_name))?;
            if matches!(fs_type, PartitionFsType::Ntfs) {
                ensure_backup_boot_sector(inner_file, part_offset, &mut info)?;
            }
        }

        // Validate filesystem integrity
        if export_size != cz_part.size_bytes() || !cz_part.partclone_files.is_empty() {
            let fs_type = detect_partition_fs_type(inner_file, part_offset);
            if let Err(e) = validate_filesystem_for(inner_file, part_offset, fs_type, &mut |msg| {
                log(&progress, LogLevel::Info, msg)
            }) {
                log(
                    &progress,
                    LogLevel::Warning,
                    format!("Warning: the restored filesystem failed its check: {e:#}"),
                );
            }
        }
    }

    // FAT clean flags for every FAT partition that was resized or came from
    // partclone — one entry per partition offset.
    let mut fat_flag_offsets: Vec<u64> = Vec::new();
    if config.target_is_device {
        for cz_part in &sorted_parts {
            let fs = cz_part.filesystem_type.to_ascii_lowercase();
            if !fs.contains("fat") && !fs.contains("vfat") {
                continue;
            }
            let Some(ov) = overrides.iter().find(|o| o.index == cz_part.index) else {
                continue;
            };
            if ov.export_size != cz_part.size_bytes() || !cz_part.partclone_files.is_empty() {
                fat_flag_offsets.push(ov.effective_start_lba() * 512);
            }
        }
    }

    if !fat_flag_offsets.is_empty() {
        log(
            &progress,
            LogLevel::Info,
            "Setting FAT clean shutdown flags...",
        );
        write_fat_clean_flags(&mut target, &fat_flag_offsets, &mut |msg| {
            log(&progress, LogLevel::Info, msg)
        })?;
    }

    target.flush()?;
    target.sync_all().context("syncing the target")?;
    drop(target);

    log(
        &progress,
        LogLevel::Info,
        format!(
            "Restore complete: {} bytes written to {}",
            total_written,
            config.target_path.display(),
        ),
    );

    if let Ok(mut p) = progress.lock() {
        p.finished = true;
        p.operation = "Restore complete".to_string();
    }

    Ok(())
}

/// Write a Clonezilla disk image: MBR/GPT, hidden data, EBR, and partition data.
#[allow(clippy::too_many_arguments)] // Clonezilla restore takes image + overrides + sizes + callbacks
fn write_clonezilla_disk(
    cz_image: &ClonezillaImage,
    overrides: &[PartitionSizeOverride],
    writer: &mut (impl Read + Write + Seek),
    is_device: bool,
    fill_unused_with_zeros: bool,
    gpt: Option<&Gpt>,
    disk_target_size: u64,
    progress: &Arc<Mutex<RestoreProgress>>,
) -> Result<u64> {
    let mut total_written: u64 = 0;
    let target_size = progress.lock().map(|p| p.total_bytes).unwrap_or(0);
    let target_sectors = disk_target_size / 512;
    let ebr_layout = if gpt.is_none() {
        clonezilla_ebr_layout(cz_image, overrides)?
    } else {
        None
    };

    let get_export_size = |index: usize, default: u64| -> u64 {
        overrides
            .iter()
            .find(|ps| ps.index == index)
            .map(|ps| ps.export_size)
            .unwrap_or(default)
    };

    if let Some(gpt_data) = gpt {
        // GPT restore: write protective MBR + primary GPT (LBAs 0-33)
        let patched_gpt = gpt_data.patch_for_restore(overrides, target_sectors);

        let protective_mbr = Gpt::build_protective_mbr(target_sectors);
        writer
            .write_all(&protective_mbr)
            .context("failed to write protective MBR")?;
        total_written += 512;
        log(
            progress,
            LogLevel::Info,
            "Wrote protective MBR for GPT disk",
        );

        let primary_gpt = patched_gpt.build_primary_gpt(target_sectors);
        writer
            .write_all(&primary_gpt)
            .context("failed to write primary GPT")?;
        total_written += primary_gpt.len() as u64;
        log(
            progress,
            LogLevel::Info,
            format!(
                "Wrote primary GPT ({} bytes, {} entries)",
                primary_gpt.len(),
                patched_gpt.entries.len()
            ),
        );
    } else {
        // MBR restore
        let mut mbr_buf = cz_image.mbr_bytes;
        if !overrides.is_empty() {
            patch_mbr_entries(&mut mbr_buf, overrides).context("patching the MBR")?;
            log(progress, LogLevel::Info, "Patched MBR partition table");
        }
        if let Some(ref layout) = ebr_layout {
            patch_clonezilla_extended_entry(&mut mbr_buf, cz_image, layout);
            log(
                progress,
                LogLevel::Info,
                format!(
                    "Extended container: LBA {} ({} sectors)",
                    layout.ext_start, layout.ext_sectors
                ),
            );
        }
        writer.write_all(&mbr_buf).context("failed to write MBR")?;
        total_written += 512;
    }

    // Write hidden data after MBR (MBR restores only — GPT primary occupies LBAs 1-33)
    if gpt.is_none() && !cz_image.hidden_data_after_mbr.is_empty() {
        writer
            .write_all(&cz_image.hidden_data_after_mbr)
            .context("failed to write hidden data after MBR")?;
        total_written += cz_image.hidden_data_after_mbr.len() as u64;
        log(
            progress,
            LogLevel::Info,
            format!(
                "Wrote {} bytes of hidden data after MBR",
                cz_image.hidden_data_after_mbr.len()
            ),
        );
    }

    // Sort partitions by start LBA
    let mut sorted_parts: Vec<&dsk_clonezilla::metadata::ClonezillaPartition> =
        cz_image.partitions.iter().collect();
    sorted_parts.sort_by_key(|p| p.start_lba);

    for cz_part in &sorted_parts {
        if is_cancelled(progress) {
            bail!("restore cancelled");
        }
        // The container has no data of its own; its EBRs are written after the partitions
        if cz_part.is_extended {
            continue;
        }

        let effective_lba = overrides
            .iter()
            .find(|ps| ps.index == cz_part.index)
            .map(|ps| ps.effective_start_lba())
            .unwrap_or(cz_part.start_lba);

        let part_offset = effective_lba * 512;
        let export_size = get_export_size(cz_part.index, cz_part.size_bytes());

        if part_offset < total_written {
            bail!(
                "partition {} would start at byte {part_offset}, inside data already written",
                cz_part.device_name
            );
        }
        if total_written < part_offset {
            let gap = part_offset - total_written;
            fill_gap(writer, gap, is_device, fill_unused_with_zeros)?;
            total_written += gap;
        }

        let is_swap = cz_part.partition_type_byte == 0x82
            || cz_part.filesystem_type.eq_ignore_ascii_case("swap");
        if is_swap && cz_part.partclone_files.is_empty() && export_size >= 40960 {
            let header = dsk_clonezilla::metadata::build_swap_header(
                export_size,
                cz_part.swap_uuid,
                cz_part.swap_label.as_deref(),
            );
            writer.write_all(&header)?;
            crate::rbformats::write_zeros(writer, export_size - header.len() as u64)?;
            total_written += export_size;
            log(
                progress,
                LogLevel::Info,
                format!(
                    "partition-{}: recreated swap area ({}){}",
                    cz_part.index,
                    cz_part.device_name,
                    if cz_part.swap_uuid.is_some() {
                        " with original UUID"
                    } else {
                        ""
                    },
                ),
            );
            continue;
        }

        // Write partition data from partclone
        if cz_part.partclone_files.is_empty() {
            log(
                progress,
                LogLevel::Info,
                format!(
                    "partition-{}: no data files, filling with zeros",
                    cz_part.index
                ),
            );
            crate::rbformats::write_zeros(writer, export_size)?;
            total_written += export_size;
            continue;
        }

        log(
            progress,
            LogLevel::Info,
            format!(
                "partition-{}: decompressing partclone data ({})...",
                cz_part.index, cz_part.device_name
            ),
        );

        let (_header, mut reader) = open_partclone_reader(&cz_part.partclone_files)?;

        let mut buf = vec![0u8; crate::rbformats::CHUNK_SIZE];
        let mut part_written: u64 = 0;
        let copy_limit = export_size.min(cz_part.size_bytes());
        let mut limited = (&mut reader).take(copy_limit);

        loop {
            if is_cancelled(progress) {
                bail!("restore cancelled");
            }
            let n = limited.read(&mut buf)?;
            if n == 0 {
                break;
            }
            writer.write_all(&buf[..n])?;
            part_written += n as u64;
            total_written += n as u64;
            set_progress_bytes(progress, total_written, target_size);
        }

        // Pad if export_size > data written
        if part_written < export_size {
            let pad = export_size - part_written;
            if fill_unused_with_zeros || is_device {
                #[cfg(target_os = "windows")]
                {
                    crate::rbformats::write_zeros(writer, pad)?;
                    total_written += pad;
                }
                #[cfg(not(target_os = "windows"))]
                {
                    if fill_unused_with_zeros {
                        crate::rbformats::write_zeros(writer, pad)?;
                        total_written += pad;
                    } else {
                        match writer.seek(SeekFrom::Current(pad as i64)) {
                            Ok(_) => total_written += pad,
                            Err(e) if e.kind() == std::io::ErrorKind::InvalidInput => {
                                crate::rbformats::write_zeros(writer, pad)?;
                                total_written += pad;
                            }
                            Err(e) => return Err(e.into()),
                        }
                    }
                }
            } else {
                writer.seek(SeekFrom::Current(pad as i64))?;
                total_written += pad;
            }
        }

        // Patch hidden sectors
        {
            writer.flush()?;
            patch_hidden_sectors_for(writer, part_offset, effective_lba, &mut |msg| {
                log(progress, LogLevel::Info, msg)
            })?;
            // The patchers seek to the boot sector; the gap fills after this seek relatively
            writer.seek(SeekFrom::Start(total_written))?;
        }

        log(
            progress,
            LogLevel::Info,
            format!(
                "partition-{}: wrote {} bytes (export size: {})",
                cz_part.index, part_written, export_size,
            ),
        );
    }

    if let Some(ref layout) = ebr_layout {
        for (offset, sector) in &layout.ebr_sectors {
            writer.seek(SeekFrom::Start(*offset))?;
            writer.write_all(sector).context("failed to write EBR")?;
        }
        log(
            progress,
            LogLevel::Info,
            format!(
                "Wrote {} EBR(s) for logical partitions",
                layout.ebr_sectors.len()
            ),
        );
    }

    // Write backup GPT at end of disk for GPT restores
    if let Some(gpt_data) = gpt {
        let patched_gpt = gpt_data.patch_for_restore(overrides, target_sectors);
        let backup_gpt = patched_gpt.build_backup_gpt(target_sectors);
        let backup_offset = (target_sectors - 33) * 512;
        writer.seek(SeekFrom::Start(backup_offset))?;
        writer
            .write_all(&backup_gpt)
            .context("failed to write backup GPT")?;
        log(
            progress,
            LogLevel::Info,
            format!(
                "Wrote backup GPT at LBA {} ({} bytes)",
                target_sectors - 33,
                backup_gpt.len()
            ),
        );
    }

    writer.flush()?;
    Ok(total_written)
}

/// Fill a gap between partitions: write zeros or seek depending on context.
fn fill_gap(
    writer: &mut (impl Write + Seek),
    gap: u64,
    is_device: bool,
    fill_unused_with_zeros: bool,
) -> Result<()> {
    use std::io;

    #[cfg(target_os = "windows")]
    let force_write_zeros = is_device;
    #[cfg(not(target_os = "windows"))]
    let force_write_zeros = false;

    if force_write_zeros || (is_device && fill_unused_with_zeros) {
        crate::rbformats::write_zeros(writer, gap)?;
    } else if is_device {
        match writer.seek(SeekFrom::Current(gap as i64)) {
            Ok(_) => {}
            Err(e) if e.kind() == io::ErrorKind::InvalidInput => {
                crate::rbformats::write_zeros(writer, gap)?;
            }
            Err(e) => return Err(e.into()),
        }
    } else {
        writer.seek(SeekFrom::Current(gap as i64))?;
    }
    Ok(())
}

/// Clear any residual GPT structures from a disk so that an MBR restore is
/// not confused by leftover GPT headers.
///
/// GPT stores a primary header at LBA 1 and a backup header at the last LBA.
/// Both contain the signature "EFI PART" which firmware and OSes use to detect
/// GPT.  If a disk was previously partitioned with GPT and we are now writing
/// an MBR-based image, we must destroy both headers to prevent the old GPT
/// from taking precedence over the new MBR.
fn clear_gpt_structures(
    writer: &mut (impl Write + Seek),
    target_size: u64,
    log_cb: &mut impl FnMut(&str),
) -> Result<()> {
    // Unconditionally zero GPT areas. We are about to write an MBR-based image
    // so any pre-existing GPT must be destroyed. The cost is negligible: 34
    // sectors at the start plus 33 at the end.
    //
    // Note: we do NOT try to detect GPT first via read because macOS raw
    // devices (/dev/rdiskN) require sector-aligned I/O, and reading here would
    // add complexity for no real benefit.
    log_cb("Clearing any existing GPT structures on target...");

    let zeros = [0u8; 512];

    // Zero LBAs 1-33: primary GPT header (LBA 1) + partition entries (LBAs 2-33)
    for lba in 1..34u64 {
        writer.seek(SeekFrom::Start(lba * 512))?;
        writer
            .write_all(&zeros)
            .context("failed to clear primary GPT area")?;
    }

    // Zero backup GPT at the end of the disk: partition entries (32 sectors)
    // followed by the backup header (last sector)
    if target_size >= 34 * 512 {
        let last_lba = target_size / 512 - 1;
        // Backup partition entries occupy 32 sectors before the backup header
        let backup_entries_start_lba = last_lba - 32;
        for lba in backup_entries_start_lba..=last_lba {
            writer.seek(SeekFrom::Start(lba * 512))?;
            writer
                .write_all(&zeros)
                .context("failed to clear backup GPT area")?;
        }
    }

    writer.flush()?;
    log_cb("Cleared GPT structures");

    // Seek back to start for subsequent operations
    writer.seek(SeekFrom::Start(0))?;
    Ok(())
}

/// Detected filesystem type for a partition.
#[derive(Debug)]
pub(crate) enum PartitionFsType {
    Fat,
    Ntfs,
    Exfat,
    Hfs,
    HfsPlus,
    Ext,
    Btrfs,
    ProDos,
    Unknown,
}

/// Validate filesystem integrity for whichever FS lives at `partition_offset`.
/// Per-FS validators have heterogeneous return types — some yield a `Vec`
/// of warnings, some a `bool`, some `()`. Callers in `restore` only care
/// about the side-effect logging, so this helper harmonizes the return
/// type to `()` and discards detailed results. (For diagnostic use cases
/// that need the warnings list, call the per-FS function directly.)
fn validate_filesystem_for(
    file: &mut (impl Read + Write + Seek),
    partition_offset: u64,
    fs_type: PartitionFsType,
    log_cb: &mut impl FnMut(&str),
) -> anyhow::Result<()> {
    match fs_type {
        PartitionFsType::Ntfs => {
            validate_ntfs_integrity(file, partition_offset, log_cb)?;
        }
        PartitionFsType::Exfat => {
            validate_exfat_integrity(file, partition_offset, log_cb)?;
        }
        PartitionFsType::Hfs => {
            validate_hfs_integrity(file, partition_offset, log_cb)?;
        }
        PartitionFsType::HfsPlus => {
            validate_hfsplus_integrity(file, partition_offset, log_cb)?;
        }
        PartitionFsType::Ext => {
            validate_ext_integrity(file, partition_offset, log_cb)?;
        }
        PartitionFsType::Btrfs => {
            validate_btrfs_integrity(file, partition_offset, log_cb)?;
        }
        PartitionFsType::ProDos => {
            validate_prodos_integrity(file, partition_offset, log_cb)?;
        }
        PartitionFsType::Fat | PartitionFsType::Unknown => {
            validate_fat_integrity(file, partition_offset, log_cb)?;
        }
    }
    Ok(())
}

/// Detect the filesystem type of a partition by reading its boot sector magic bytes.
/// All reads are done in sector-aligned 512-byte blocks to work on raw devices
/// (e.g. macOS /dev/rdiskN) which require sector-aligned I/O.
pub(crate) fn detect_partition_fs_type(
    file: &mut (impl Read + Seek),
    partition_offset: u64,
) -> PartitionFsType {
    let mut sector = [0u8; 512];

    // Read first sector (boot sector): FAT/NTFS/exFAT signatures
    if file.seek(SeekFrom::Start(partition_offset)).is_err() {
        return PartitionFsType::Unknown;
    }
    if file.read_exact(&mut sector).is_err() {
        return PartitionFsType::Unknown;
    }
    if &sector[3..11] == b"NTFS    " {
        return PartitionFsType::Ntfs;
    }
    if &sector[3..11] == b"EXFAT   " {
        return PartitionFsType::Exfat;
    }
    if sector[0] == 0xEB || sector[0] == 0xE9 {
        return PartitionFsType::Fat;
    }

    // Read sector at partition_offset + 1024 (sector 2): HFS/HFS+ and ext2/3/4 signatures
    // HFS/HFS+ volume header is at partition_offset + 1024
    // ext superblock magic (0xEF53) is at partition_offset + 1024 + 0x38
    // Both fall within the same 512-byte sector
    if file.seek(SeekFrom::Start(partition_offset + 1024)).is_ok()
        && file.read_exact(&mut sector).is_ok()
    {
        let sig = u16::from_be_bytes([sector[0], sector[1]]);
        match sig {
            0x4244 => {
                // HFS — check for embedded HFS+ at offset 124-125 from MDB start
                let embed_sig = u16::from_be_bytes([sector[124], sector[125]]);
                if embed_sig == 0x482B {
                    return PartitionFsType::HfsPlus;
                }
                return PartitionFsType::Hfs;
            }
            0x482B | 0x4858 => return PartitionFsType::HfsPlus,
            _ => {}
        }

        // ext2/3/4 magic at offset 0x38 within this sector
        if sector[0x38] == 0x53 && sector[0x39] == 0xEF {
            return PartitionFsType::Ext;
        }
        // ProDOS volume directory key block
        if sector[0] == 0
            && sector[1] == 0
            && (sector[4] >> 4) == 0xF
            && (sector[4] & 0xF) >= 1
            && sector[27] == 39
            && sector[28] == 13
        {
            return PartitionFsType::ProDos;
        }
    }

    // Read sector at partition_offset + 0x10000 (sector 128): btrfs superblock
    // btrfs magic "_BHRfS_M" at offset 0x40 within the superblock
    if file
        .seek(SeekFrom::Start(partition_offset + 0x10000))
        .is_ok()
        && file.read_exact(&mut sector).is_ok()
        && &sector[0x40..0x48] == b"_BHRfS_M"
    {
        return PartitionFsType::Btrfs;
    }

    PartitionFsType::Unknown
}

#[cfg(test)]
mod tests {
    use super::*;
    use crate::backup::metadata::{AlignmentMetadata, BackupLayout, PartitionMetadata};
    #[cfg(feature = "chd")]
    use crate::backup::single_file_chd::{self, SingleFileChdInputs};
    use crate::partition::PartitionTable;
    use std::io::BufReader;

    /// One APM partition at an absolute position, sized in bytes.
    fn apm_part(index: usize, start_lba: u64, size: u64, minimum: u64) -> PartitionMetadata {
        PartitionMetadata {
            index,
            type_name: "Apple_HFS".to_string(),
            partition_type_byte: 0xAF,
            start_lba,
            start_byte: None,
            original_size_bytes: size,
            // Compacted at backup time, so the floor is the smaller imaged size
            // — that is what makes Minimum meaningful on restore.
            imaged_size_bytes: minimum,
            compressed_files: vec![],
            checksum: String::new(),
            resized: false,
            compacted: true,
            is_logical: false,
            partition_type_string: Some("Apple_HFS".to_string()),
            minimum_size_bytes: Some(minimum),
            defragmented_min_size_bytes: None,
            hfsplus_signature: None,
            defragmented_clone: false,
        }
    }

    fn apm_metadata(parts: Vec<PartitionMetadata>, source_size: u64) -> BackupMetadata {
        BackupMetadata {
            version: 1,
            created: "2026-08-04T00:00:00Z".to_string(),
            source_device: "/dev/disk8".to_string(),
            source_size_bytes: source_size,
            partition_table_type: "APM".to_string(),
            checksum_type: "none".to_string(),
            compression_type: "none".to_string(),
            split_size_mib: None,
            sector_by_sector: false,
            layout: BackupLayout::PerPartition,
            container: None,
            container_logical_size: None,
            container_sha1: None,
            size_policy: None,
            alignment: AlignmentMetadata {
                detected_type: "Custom".to_string(),
                first_partition_lba: 800,
                alignment_sectors: 16,
                heads: 0,
                sectors_per_track: 0,
            },
            partitions: parts,
            bad_sectors: vec![],
            extended_container: None,
        }
    }

    #[test]
    fn unpatchable_label_disks_restore_only_as_they_were() {
        const MIB: u64 = 1024 * 1024;
        let unpatchable = [
            "Apollo",
            "BSD",
            "HP-UX LVM",
            "AIX LVM",
            "Xbox",
            "OnTrack Disk Manager",
            "EZ-Drive",
            "PC-98",
        ];
        for table in unpatchable {
            let mut metadata = apm_metadata(vec![apm_part(0, 8, 8 * MIB, 4 * MIB)], 16 * MIB);
            metadata.partition_table_type = table.to_string();
            let original = [RestorePartitionSize {
                index: 0,
                size_choice: RestoreSizeChoice::Original,
            }];
            let custom = [RestorePartitionSize {
                index: 0,
                size_choice: RestoreSizeChoice::Custom(6 * MIB),
            }];
            let orig = RestoreAlignment::Original;
            assert!(
                calculate_restore_layout(&metadata, &orig, &original, 64 * MIB).is_ok(),
                "{table}"
            );
            let err = calculate_restore_layout(&metadata, &orig, &custom, 64 * MIB).unwrap_err();
            assert!(
                format!("{err}").contains("Original sizes and alignment"),
                "{table}: {err}"
            );
            assert!(calculate_restore_layout(
                &metadata,
                &RestoreAlignment::Modern1MB,
                &original,
                64 * MIB
            )
            .is_err());
        }
    }

    #[test]
    fn a_superfloppy_custom_size_below_its_floor_is_refused() {
        const MIB: u64 = 1024 * 1024;
        let mut metadata = apm_metadata(vec![apm_part(0, 0, 8 * MIB, 4 * MIB)], 8 * MIB);
        metadata.partition_table_type = "None".to_string();
        let size = |bytes| {
            [RestorePartitionSize {
                index: 0,
                size_choice: RestoreSizeChoice::Custom(bytes),
            }]
        };
        let al = RestoreAlignment::Original;
        assert!(calculate_restore_layout(&metadata, &al, &size(2 * MIB), 64 * MIB).is_err());
        let ok = calculate_restore_layout(&metadata, &al, &size(6 * MIB), 64 * MIB).unwrap();
        assert_eq!(ok[0].export_size, 6 * MIB);
    }

    /// The 2026-08-04 report: a 119.2 GiB APM disk restored onto 111.8 GiB with
    /// partitions set to Minimum. Under Original alignment every partition keeps
    /// its absolute start, so the tail one still runs off the end however small
    /// it is made — repacking is the only thing that reclaims the space.
    #[test]
    fn original_alignment_cannot_shrink_a_disk_but_repacking_can() {
        const GIB: u64 = 1024 * 1024 * 1024;
        let source = 119 * GIB;
        let target = 111 * GIB;
        // Three ~39 GiB partitions laid end to end, each shrinkable to ~34 GiB.
        let parts = vec![
            apm_part(9, 800, 39 * GIB, 34 * GIB),
            apm_part(11, 800 + 39 * GIB / 512, 39 * GIB, 34 * GIB),
            apm_part(13, 800 + 78 * GIB / 512, 39 * GIB, 34 * GIB),
        ];
        let metadata = apm_metadata(parts, source);
        let sizes: Vec<RestorePartitionSize> = [9, 11, 13]
            .iter()
            .map(|i| RestorePartitionSize {
                index: *i,
                size_choice: RestoreSizeChoice::Minimum,
            })
            .collect();

        // Positions frozen: the tail partition still ends past the target.
        let Err(err) =
            calculate_restore_layout(&metadata, &RestoreAlignment::Original, &sizes, target)
        else {
            panic!("Original alignment must not fit");
        };
        let msg = format!("{err:#}");
        assert!(msg.contains("exceeds usable area"), "{msg}");
        assert!(
            msg.contains("repack") || msg.contains("Choose 1 MB"),
            "the error must say how to fix it: {msg}",
        );

        // Repacked at the disk's own 16-sector alignment: 3 x 34 GiB fits in 111.
        let layout =
            calculate_restore_layout(&metadata, &RestoreAlignment::Custom(16), &sizes, target)
                .expect("repacking must fit");
        let end = layout
            .iter()
            .map(|o| o.effective_start_lba() * 512 + o.export_size)
            .max()
            .unwrap();
        assert!(
            end <= target,
            "repacked layout ends at {end}, target {target}"
        );
    }

    #[test]
    fn repack_hint_only_fires_for_original_alignment() {
        assert!(!repack_hint(&RestoreAlignment::Original).is_empty());
        assert!(repack_hint(&RestoreAlignment::Modern1MB).is_empty());
        assert!(repack_hint(&RestoreAlignment::Custom(16)).is_empty());
    }

    /// BR11: a backup of partitions 0 and 2 restored with 1 MB alignment packs
    /// them from LBA 2048, straight across the range entry 1 still describes.
    #[test]
    fn a_repacked_subset_restore_drops_the_orphan_entry_it_runs_over() {
        const MIB: u64 = 1024 * 1024;
        let mut parts = vec![
            apm_part(0, 63, 100 * MIB, 100 * MIB),
            apm_part(2, 63 + 300 * MIB / 512, 100 * MIB, 100 * MIB),
        ];
        for p in &mut parts {
            p.partition_type_byte = 0x0C;
            p.partition_type_string = None;
            p.compacted = false;
        }
        let mut metadata = apm_metadata(parts, 512 * MIB);
        metadata.partition_table_type = "MBR".to_string();
        metadata.alignment.first_partition_lba = 63;
        metadata.alignment.alignment_sectors = 63;
        let overrides =
            calculate_restore_layout(&metadata, &RestoreAlignment::Modern1MB, &[], 512 * MIB)
                .unwrap();
        let mut mbr = [0u8; 512];
        mbr[510] = 0x55;
        mbr[511] = 0xAA;
        for (slot, (start, sectors)) in [
            (63u32, (100 * MIB / 512) as u32),
            (63 + (100 * MIB / 512) as u32, (200 * MIB / 512) as u32),
            (63 + (300 * MIB / 512) as u32, (100 * MIB / 512) as u32),
        ]
        .into_iter()
        .enumerate()
        {
            let off = 446 + slot * 16;
            mbr[off + 4] = 0x0C;
            mbr[off + 8..off + 12].copy_from_slice(&start.to_le_bytes());
            mbr[off + 12..off + 16].copy_from_slice(&sectors.to_le_bytes());
        }
        patch_mbr_entries(&mut mbr, &overrides).unwrap();
        let cleared = part_tables::mbr::clear_orphan_entries_overlapping(&mut mbr, &overrides);
        assert_eq!(cleared, vec![1]);
        let entries: Vec<(u64, u64)> = (0..4)
            .filter(|i| mbr[446 + i * 16 + 4] != 0)
            .map(|i| {
                let off = 446 + i * 16;
                let s = u32::from_le_bytes(mbr[off + 8..off + 12].try_into().unwrap()) as u64;
                let n = u32::from_le_bytes(mbr[off + 12..off + 16].try_into().unwrap()) as u64;
                (s, s + n)
            })
            .collect();
        assert_eq!(entries.len(), 2, "{entries:?}");
        for (i, a) in entries.iter().enumerate() {
            for b in &entries[i + 1..] {
                assert!(a.1 <= b.0 || b.1 <= a.0, "overlap: {entries:?}");
            }
        }
        // An entry the layout never reaches is left alone: the same subset put
        // back on its original disk keeps whatever still lives after it.
        let mut beyond = [0u8; 512];
        beyond[446 + 3 * 16 + 4] = 0x0C;
        beyond[446 + 3 * 16 + 8..446 + 3 * 16 + 12].copy_from_slice(&900_000u32.to_le_bytes());
        beyond[446 + 3 * 16 + 12..446 + 3 * 16 + 16].copy_from_slice(&100_000u32.to_le_bytes());
        assert!(
            part_tables::mbr::clear_orphan_entries_overlapping(&mut beyond, &overrides).is_empty()
        );
        assert_eq!(beyond[446 + 3 * 16 + 4], 0x0C);
    }

    fn build_test_mbr(part_sectors: u32) -> [u8; 512] {
        let mut mbr = [0u8; 512];
        mbr[510] = 0x55;
        mbr[511] = 0xAA;
        mbr[450] = 0x83;
        mbr[454..458].copy_from_slice(&1u32.to_le_bytes());
        mbr[458..462].copy_from_slice(&part_sectors.to_le_bytes());
        mbr
    }

    #[cfg(feature = "chd")]
    #[test]
    fn single_file_chd_as_is_restore_round_trips() {
        // Build a synthetic 4 MiB MBR disk → CHD backup folder → restore to
        // a fresh image file, verify byte-for-byte equality.
        const TOTAL_SECTORS: u32 = 8192;
        const PART_SECTORS: u32 = 4095;
        const SECTOR_SIZE: u64 = 512;
        let total_bytes = (TOTAL_SECTORS as u64) * SECTOR_SIZE;

        let tmp = tempfile::tempdir().unwrap();
        let source_path = tmp.path().join("source.img");
        let mut data = vec![0u8; total_bytes as usize];
        data[..512].copy_from_slice(&build_test_mbr(PART_SECTORS));
        for i in 0..((PART_SECTORS as u64) * SECTOR_SIZE) as usize {
            data[512 + i] = ((i % 251) as u8).wrapping_add(1);
        }
        std::fs::write(&source_path, &data).unwrap();

        let backup_folder = tmp.path().join("backup");
        std::fs::create_dir_all(&backup_folder).unwrap();
        let output_base = backup_folder.join("disk");
        let source_file = File::open(&source_path).unwrap();
        let mut br = BufReader::new(source_file.try_clone().unwrap());
        let table = PartitionTable::detect(&mut br).expect("detect MBR");
        let partitions = table.partitions();
        let mbr_bytes: [u8; 512] = data[..512].try_into().unwrap();

        let mut log_buf: Vec<String> = Vec::new();
        let mut log_cb = |s: &str| log_buf.push(s.to_string());
        let mut progress_cb = |_: u64| {};
        let cancel_check = || false;
        let chd_result = single_file_chd::run_via_staging(
            SingleFileChdInputs {
                keep_swap: true,
                source_file: &source_file,
                source_size: total_bytes,
                source_partition_table_bytes: &mbr_bytes,
                partition_table: &table,
                partitions: &partitions,
                partition_filter: None,
                sector_by_sector: false,
                chd_options: None,
                is_dvd: false,
                output_base: &output_base,
                resize_targets: None,
                hfsplus_clone_targets: None,
                alignment_sectors: 0,
                checksum_type: crate::backup::ChecksumType::Sha256,
            },
            &mut progress_cb,
            &cancel_check,
            &mut log_cb,
            &mut |_, _| {},
            &mut |_| {},
            None,
        )
        .expect("backup");

        // Write metadata.json to mark this as a SingleFileChd backup folder.
        let metadata = BackupMetadata {
            version: 1,
            created: "2026-05-04T00:00:00Z".to_string(),
            source_device: source_path.display().to_string(),
            source_size_bytes: total_bytes,
            partition_table_type: table.type_name().to_string(),
            checksum_type: "sha256".to_string(),
            compression_type: "chd".to_string(),
            split_size_mib: None,
            sector_by_sector: false,
            layout: BackupLayout::SingleFileChd,
            container: Some(chd_result.container_filename.clone()),
            container_logical_size: Some(chd_result.container_logical_size),
            container_sha1: Some(chd_result.container_sha1.clone()),
            size_policy: Some(crate::backup::metadata::SizePolicy::Original),
            alignment: AlignmentMetadata {
                detected_type: "None detected".to_string(),
                first_partition_lba: 1,
                alignment_sectors: 1,
                heads: 0,
                sectors_per_track: 0,
            },
            partitions: chd_result
                .partition_ranges
                .iter()
                .map(|r| PartitionMetadata {
                    index: r.partition_index,
                    type_name: "Linux".to_string(),
                    partition_type_byte: 0x83,
                    start_lba: r.offset_in_disk / 512,
                    start_byte: None,
                    original_size_bytes: r.length,
                    imaged_size_bytes: r.length,
                    compressed_files: vec![],
                    checksum: r.checksum.clone(),
                    resized: false,
                    compacted: true,
                    is_logical: false,
                    partition_type_string: None,
                    minimum_size_bytes: None,
                    defragmented_min_size_bytes: None,
                    hfsplus_signature: None,
                    defragmented_clone: false,
                })
                .collect(),
            bad_sectors: vec![],
            extended_container: None,
        };
        let meta_path = backup_folder.join("metadata.json");
        std::fs::write(&meta_path, serde_json::to_string_pretty(&metadata).unwrap()).unwrap();

        // Restore onto a larger target that still carries a GPT from a previous
        // life: primary at LBA 1, backup header in its last 33 sectors (BR10).
        let target_path = tmp.path().join("restored.img");
        let target_bytes = total_bytes + 64 * 1024;
        let mut stale = vec![0u8; target_bytes as usize];
        stale[512..520].copy_from_slice(b"EFI PART");
        let backup_hdr = (target_bytes - 33 * 512) as usize;
        stale[backup_hdr..backup_hdr + 8].copy_from_slice(b"EFI PART");
        std::fs::write(&target_path, &stale).unwrap();
        let cfg = RestoreConfig {
            backup_folder: backup_folder.clone(),
            target_path: target_path.clone(),
            target_is_device: false,
            target_size: target_bytes,
            alignment: RestoreAlignment::Original,
            partition_sizes: vec![],
            write_zeros_to_unused: false,
            install_mac_driver: true,
        };
        let progress = Arc::new(Mutex::new(RestoreProgress::new()));
        run_restore(cfg, progress.clone()).expect("restore");
        assert!(progress.lock().unwrap().finished);

        let restored = std::fs::read(&target_path).unwrap();
        assert!(restored.len() >= data.len(), "restored length mismatch");
        assert_eq!(
            &restored[..data.len()],
            &data[..],
            "restored bytes must match source"
        );
        assert!(
            restored[backup_hdr..].iter().all(|&b| b == 0),
            "the stale backup GPT at the end of the target must be cleared"
        );
    }

    /// A packed FAT body sits shrunk inside its extent in the CHD; the as-is
    /// restore grows it back, so the disk comes back exactly as it was.
    #[cfg(feature = "chd")]
    #[test]
    fn single_file_chd_as_is_restore_grows_a_compacted_fat_partition() {
        use disk_core::filesystem::{CreateFileOptions, EditableFilesystem, Filesystem};
        const TOTAL_SECTORS: u32 = 16384;
        const PART_SECTORS: u32 = 16383;
        let total_bytes = TOTAL_SECTORS as u64 * 512;
        let part_bytes = PART_SECTORS as u64 * 512;

        let tmp = tempfile::tempdir().unwrap();
        let source_path = tmp.path().join("source.img");
        let mut mbr = build_test_mbr(PART_SECTORS);
        mbr[450] = 0x06;
        let fat = fs_pc::fat::create_blank_fat(part_bytes, Some("GROW")).unwrap();
        assert!(fat.len() as u64 <= part_bytes);
        let mut data = vec![0u8; total_bytes as usize];
        data[..512].copy_from_slice(&mbr);
        data[512..512 + fat.len()].copy_from_slice(&fat);
        std::fs::write(&source_path, &data).unwrap();
        {
            let file = std::fs::OpenOptions::new()
                .read(true)
                .write(true)
                .open(&source_path)
                .unwrap();
            let mut fs = fs_pc::fat::FatFilesystem::open(file, 512).unwrap();
            let root = fs.root().unwrap();
            let payload: Vec<u8> = (0..300_000u32)
                .map(|i| (i.wrapping_mul(7) % 251) as u8)
                .collect();
            let mut src = &payload[..];
            fs.create_file(
                &root,
                "BLOB.BIN",
                &mut src,
                payload.len() as u64,
                &CreateFileOptions::default(),
            )
            .unwrap();
            EditableFilesystem::sync_metadata(&mut fs).unwrap();
        }
        let data = std::fs::read(&source_path).unwrap();
        let original_total = u16::from_le_bytes([data[512 + 19], data[512 + 20]]);
        assert_eq!(original_total as u64, PART_SECTORS as u64);

        let backup_folder = tmp.path().join("backup");
        std::fs::create_dir_all(&backup_folder).unwrap();
        let output_base = backup_folder.join("disk");
        let source_file = File::open(&source_path).unwrap();
        let mut br = BufReader::new(source_file.try_clone().unwrap());
        let table = PartitionTable::detect(&mut br).expect("detect MBR");
        let partitions = table.partitions();
        let mbr_bytes: [u8; 512] = data[..512].try_into().unwrap();
        let mut log_buf: Vec<String> = Vec::new();
        let mut log_cb = |s: &str| log_buf.push(s.to_string());
        let chd_result = single_file_chd::run_via_staging(
            SingleFileChdInputs {
                keep_swap: true,
                source_file: &source_file,
                source_size: total_bytes,
                source_partition_table_bytes: &mbr_bytes,
                partition_table: &table,
                partitions: &partitions,
                partition_filter: None,
                sector_by_sector: false,
                chd_options: None,
                is_dvd: false,
                output_base: &output_base,
                resize_targets: None,
                hfsplus_clone_targets: None,
                alignment_sectors: 0,
                checksum_type: crate::backup::ChecksumType::Sha256,
            },
            &mut |_| {},
            &|| false,
            &mut log_cb,
            &mut |_, _| {},
            &mut |_| {},
            None,
        )
        .expect("backup");
        assert!(
            log_buf.iter().any(|l| l.contains("packed-and-padded")),
            "the FAT partition must go through the packed reader: {log_buf:?}"
        );

        let metadata = BackupMetadata {
            version: 1,
            created: "2026-09-11T00:00:00Z".to_string(),
            source_device: source_path.display().to_string(),
            source_size_bytes: total_bytes,
            partition_table_type: table.type_name().to_string(),
            checksum_type: "sha256".to_string(),
            compression_type: "chd".to_string(),
            split_size_mib: None,
            sector_by_sector: false,
            layout: BackupLayout::SingleFileChd,
            container: Some(chd_result.container_filename.clone()),
            container_logical_size: Some(chd_result.container_logical_size),
            container_sha1: Some(chd_result.container_sha1.clone()),
            size_policy: Some(crate::backup::metadata::SizePolicy::Original),
            alignment: AlignmentMetadata {
                detected_type: "None detected".to_string(),
                first_partition_lba: 1,
                alignment_sectors: 1,
                heads: 0,
                sectors_per_track: 0,
            },
            partitions: chd_result
                .partition_ranges
                .iter()
                .map(|r| PartitionMetadata {
                    index: r.partition_index,
                    type_name: "FAT16".to_string(),
                    partition_type_byte: 0x06,
                    start_lba: r.offset_in_disk / 512,
                    start_byte: None,
                    original_size_bytes: r.length,
                    imaged_size_bytes: r.length,
                    compressed_files: vec![],
                    checksum: r.checksum.clone(),
                    resized: false,
                    compacted: true,
                    is_logical: false,
                    partition_type_string: None,
                    minimum_size_bytes: None,
                    defragmented_min_size_bytes: None,
                    hfsplus_signature: None,
                    defragmented_clone: false,
                })
                .collect(),
            bad_sectors: vec![],
            extended_container: None,
        };
        std::fs::write(
            backup_folder.join("metadata.json"),
            serde_json::to_string_pretty(&metadata).unwrap(),
        )
        .unwrap();

        let target_path = tmp.path().join("restored.img");
        run_restore(
            RestoreConfig {
                backup_folder: backup_folder.clone(),
                target_path: target_path.clone(),
                target_is_device: false,
                target_size: total_bytes,
                alignment: RestoreAlignment::Original,
                partition_sizes: vec![],
                write_zeros_to_unused: false,
                install_mac_driver: true,
            },
            Arc::new(Mutex::new(RestoreProgress::new())),
        )
        .expect("restore");

        let restored = std::fs::read(&target_path).unwrap();
        let restored_total = u16::from_le_bytes([restored[512 + 19], restored[512 + 20]]);
        assert_eq!(
            restored_total, original_total,
            "the FAT must fill its partition again after the as-is restore"
        );
        assert_eq!(
            restored, data,
            "restored disk must match the source byte for byte"
        );
    }

    /// Stage 5b round-trip: build a 4 MiB MBR-disk single-file CHD backup
    /// with one 0x83 (Linux) partition spanning sectors 1..=2047, then
    /// restore with `RestoreSizeChoice::Custom` that GROWS the partition
    /// to 3 MiB. The restore validator forbids shrinking past
    /// `imaged_size_bytes`, since we'd be dropping live partition data;
    /// growth is the in-bounds resize on this path. Verify the resulting
    /// target carries a patched MBR + the partition body's leading half
    /// (matching the CHD) + zero-padded grow region.
    #[cfg(feature = "chd")]
    #[test]
    fn single_file_chd_re_resize_restore_grows_partition() {
        const TOTAL_SECTORS: u32 = 8192;
        const PART_SECTORS: u32 = 2047;
        const NEW_PART_SECTORS: u32 = 6144;
        const SECTOR_SIZE: u64 = 512;
        let total_bytes = (TOTAL_SECTORS as u64) * SECTOR_SIZE;
        let part_bytes = (PART_SECTORS as u64) * SECTOR_SIZE;
        let new_part_bytes = (NEW_PART_SECTORS as u64) * SECTOR_SIZE;

        let tmp = tempfile::tempdir().unwrap();
        let source_path = tmp.path().join("source.img");
        let mut data = vec![0u8; total_bytes as usize];
        data[..512].copy_from_slice(&build_test_mbr(PART_SECTORS));
        for i in 0..(part_bytes as usize) {
            data[512 + i] = ((i % 251) as u8).wrapping_add(1);
        }
        std::fs::write(&source_path, &data).unwrap();

        let backup_folder = tmp.path().join("backup");
        std::fs::create_dir_all(&backup_folder).unwrap();
        let output_base = backup_folder.join("disk");
        let source_file = File::open(&source_path).unwrap();
        let mut br = BufReader::new(source_file.try_clone().unwrap());
        let table = PartitionTable::detect(&mut br).expect("detect MBR");
        let partitions = table.partitions();
        let mbr_bytes: [u8; 512] = data[..512].try_into().unwrap();

        let mut log_buf: Vec<String> = Vec::new();
        let mut log_cb = |s: &str| log_buf.push(s.to_string());
        let mut progress_cb = |_: u64| {};
        let cancel_check = || false;
        let chd_result = single_file_chd::run_via_staging(
            SingleFileChdInputs {
                keep_swap: true,
                source_file: &source_file,
                source_size: total_bytes,
                source_partition_table_bytes: &mbr_bytes,
                partition_table: &table,
                partitions: &partitions,
                partition_filter: None,
                sector_by_sector: false,
                chd_options: None,
                is_dvd: false,
                output_base: &output_base,
                resize_targets: None,
                hfsplus_clone_targets: None,
                alignment_sectors: 0,
                checksum_type: crate::backup::ChecksumType::Sha256,
            },
            &mut progress_cb,
            &cancel_check,
            &mut log_cb,
            &mut |_, _| {},
            &mut |_| {},
            None,
        )
        .expect("backup");

        let metadata = BackupMetadata {
            version: 1,
            created: "2026-05-04T00:00:00Z".to_string(),
            source_device: source_path.display().to_string(),
            source_size_bytes: total_bytes,
            partition_table_type: table.type_name().to_string(),
            checksum_type: "sha256".to_string(),
            compression_type: "chd".to_string(),
            split_size_mib: None,
            sector_by_sector: false,
            layout: BackupLayout::SingleFileChd,
            container: Some(chd_result.container_filename.clone()),
            container_logical_size: Some(chd_result.container_logical_size),
            container_sha1: Some(chd_result.container_sha1.clone()),
            size_policy: Some(crate::backup::metadata::SizePolicy::Original),
            alignment: AlignmentMetadata {
                detected_type: "None detected".to_string(),
                first_partition_lba: 1,
                alignment_sectors: 1,
                heads: 0,
                sectors_per_track: 0,
            },
            partitions: chd_result
                .partition_ranges
                .iter()
                .map(|r| PartitionMetadata {
                    index: r.partition_index,
                    type_name: "Linux".to_string(),
                    partition_type_byte: 0x83,
                    start_lba: r.offset_in_disk / 512,
                    start_byte: None,
                    original_size_bytes: r.length,
                    imaged_size_bytes: r.length,
                    compressed_files: vec![],
                    checksum: r.checksum.clone(),
                    resized: false,
                    compacted: true,
                    is_logical: false,
                    partition_type_string: None,
                    minimum_size_bytes: None,
                    defragmented_min_size_bytes: None,
                    hfsplus_signature: None,
                    defragmented_clone: false,
                })
                .collect(),
            bad_sectors: vec![],
            extended_container: None,
        };
        let meta_path = backup_folder.join("metadata.json");
        std::fs::write(&meta_path, serde_json::to_string_pretty(&metadata).unwrap()).unwrap();

        // Restore with Custom shrink for partition 0.
        let target_path = tmp.path().join("restored.img");
        let cfg = RestoreConfig {
            backup_folder: backup_folder.clone(),
            target_path: target_path.clone(),
            target_is_device: false,
            target_size: total_bytes,
            alignment: RestoreAlignment::Original,
            partition_sizes: vec![RestorePartitionSize {
                index: 0,
                size_choice: RestoreSizeChoice::Custom(new_part_bytes),
            }],
            write_zeros_to_unused: false,
            install_mac_driver: true,
        };
        let progress = Arc::new(Mutex::new(RestoreProgress::new()));
        run_restore(cfg, progress.clone()).expect("restore");
        assert!(progress.lock().unwrap().finished);

        let restored = std::fs::read(&target_path).unwrap();
        // Restored MBR's partition entry must report the new (grown) size.
        let entry_size_lba = u32::from_le_bytes([
            restored[446 + 12],
            restored[446 + 13],
            restored[446 + 14],
            restored[446 + 15],
        ]);
        assert_eq!(
            entry_size_lba, NEW_PART_SECTORS,
            "restored MBR must carry the grown partition size",
        );

        // The first `part_bytes` of the partition (= imaged from CHD)
        // must equal source bytes verbatim.
        assert_eq!(
            &restored[512..512 + part_bytes as usize],
            &data[512..512 + part_bytes as usize],
            "imaged region must match source",
        );

        // The grow region (between source end and new partition end)
        // must be zero-padded by run_single_file_chd_restore_resize.
        let grow = &restored[(512 + part_bytes) as usize..(512 + new_part_bytes) as usize];
        assert!(
            grow.iter().all(|b| *b == 0),
            "grow region must be zero-filled (saw {} non-zero)",
            grow.iter().filter(|b| **b != 0).count(),
        );
        assert_eq!(
            restored.len(),
            total_bytes as usize,
            "target sized correctly"
        );
    }

    /// Stage 10 e2e: sector-by-sector + Original size → CHD backup →
    /// as-is restore → byte-equal target. Also asserts the CHD's logical
    /// stream length equals the source disk size exactly (sector-by-sector
    /// is a verbatim copy by definition).
    #[cfg(feature = "chd")]
    #[test]
    fn single_file_chd_sector_by_sector_round_trips_through_restore() {
        const TOTAL_SECTORS: u32 = 8192;
        const PART_SECTORS: u32 = 4095;
        const SECTOR_SIZE: u64 = 512;
        let total_bytes = (TOTAL_SECTORS as u64) * SECTOR_SIZE;

        let tmp = tempfile::tempdir().unwrap();
        let source_path = tmp.path().join("source.img");
        let part_bytes = (PART_SECTORS as u64) * SECTOR_SIZE;
        let mut data = vec![0u8; total_bytes as usize];
        data[..512].copy_from_slice(&build_test_mbr(PART_SECTORS));
        // Fill the partition body with a distinguishable pattern. Sector-
        // by-sector preserves everything *inside* declared partitions
        // verbatim; the post-partition tail is zero-filled by the disk-
        // image stream composer (gap between segments), so we leave it
        // zero in the source too.
        for i in 0..(part_bytes as usize) {
            data[512 + i] = ((i % 251) as u8).wrapping_add(7);
        }
        std::fs::write(&source_path, &data).unwrap();

        let backup_folder = tmp.path().join("backup");
        std::fs::create_dir_all(&backup_folder).unwrap();
        let output_base = backup_folder.join("disk");
        let source_file = File::open(&source_path).unwrap();
        let mut br = BufReader::new(source_file.try_clone().unwrap());
        let table = PartitionTable::detect(&mut br).expect("detect MBR");
        let partitions = table.partitions();
        let mbr_bytes: [u8; 512] = data[..512].try_into().unwrap();

        let mut log_cb = |_: &str| {};
        let mut progress_cb = |_: u64| {};
        let cancel_check = || false;
        let chd_result = single_file_chd::run_via_staging(
            SingleFileChdInputs {
                keep_swap: true,
                source_file: &source_file,
                source_size: total_bytes,
                source_partition_table_bytes: &mbr_bytes,
                partition_table: &table,
                partitions: &partitions,
                partition_filter: None,
                sector_by_sector: true,
                chd_options: None,
                is_dvd: false,
                output_base: &output_base,
                resize_targets: None,
                hfsplus_clone_targets: None,
                alignment_sectors: 0,
                checksum_type: crate::backup::ChecksumType::Sha256,
            },
            &mut progress_cb,
            &cancel_check,
            &mut log_cb,
            &mut |_, _| {},
            &mut |_| {},
            None,
        )
        .expect("backup");

        // Stage 10 spec: container length must equal source size exactly
        // when sector-by-sector is on.
        assert_eq!(
            chd_result.container_logical_size, total_bytes,
            "sector-by-sector container must be the same size as the source",
        );

        let metadata = BackupMetadata {
            version: 1,
            created: "2026-05-05T00:00:00Z".to_string(),
            source_device: source_path.display().to_string(),
            source_size_bytes: total_bytes,
            partition_table_type: table.type_name().to_string(),
            checksum_type: "sha256".to_string(),
            compression_type: "chd".to_string(),
            split_size_mib: None,
            sector_by_sector: true,
            layout: BackupLayout::SingleFileChd,
            container: Some(chd_result.container_filename.clone()),
            container_logical_size: Some(chd_result.container_logical_size),
            container_sha1: Some(chd_result.container_sha1.clone()),
            size_policy: Some(crate::backup::metadata::SizePolicy::Original),
            alignment: AlignmentMetadata {
                detected_type: "None detected".to_string(),
                first_partition_lba: 1,
                alignment_sectors: 1,
                heads: 0,
                sectors_per_track: 0,
            },
            partitions: chd_result
                .partition_ranges
                .iter()
                .map(|r| PartitionMetadata {
                    index: r.partition_index,
                    type_name: "Linux".to_string(),
                    partition_type_byte: 0x83,
                    start_lba: r.offset_in_disk / 512,
                    start_byte: None,
                    original_size_bytes: r.length,
                    imaged_size_bytes: r.length,
                    compressed_files: vec![],
                    checksum: r.checksum.clone(),
                    resized: false,
                    compacted: false,
                    is_logical: false,
                    partition_type_string: None,
                    minimum_size_bytes: None,
                    defragmented_min_size_bytes: None,
                    hfsplus_signature: None,
                    defragmented_clone: false,
                })
                .collect(),
            bad_sectors: vec![],
            extended_container: None,
        };
        let meta_path = backup_folder.join("metadata.json");
        std::fs::write(&meta_path, serde_json::to_string_pretty(&metadata).unwrap()).unwrap();

        let target_path = tmp.path().join("restored.img");
        let cfg = RestoreConfig {
            backup_folder: backup_folder.clone(),
            target_path: target_path.clone(),
            target_is_device: false,
            target_size: total_bytes,
            alignment: RestoreAlignment::Original,
            partition_sizes: vec![],
            write_zeros_to_unused: false,
            install_mac_driver: true,
        };
        let progress = Arc::new(Mutex::new(RestoreProgress::new()));
        run_restore(cfg, progress.clone()).expect("restore");
        assert!(progress.lock().unwrap().finished);

        let restored = std::fs::read(&target_path).unwrap();
        assert_eq!(restored.len(), data.len(), "restored length mismatch");
        assert_eq!(
            restored, data,
            "sector-by-sector backup must round-trip the source disk byte-for-byte",
        );
    }

    /// A single-file backup whose container is a raw `disk.img`: an MBR disk with one FAT16.
    fn raw_container_backup(dir: &std::path::Path) -> (PathBuf, u64) {
        use crate::backup::metadata::{AlignmentMetadata, BackupLayout, PartitionMetadata};
        const MIB: u64 = 1024 * 1024;
        let (disk, part) = (32 * MIB, 16 * MIB);
        let folder = dir.join("backup");
        std::fs::create_dir_all(&folder).unwrap();
        let mut f = std::fs::File::create(folder.join("disk.img")).unwrap();
        f.set_len(disk).unwrap();
        let mut mbr = [0u8; 512];
        mbr[446 + 4] = 0x06;
        mbr[446 + 8..446 + 12].copy_from_slice(&2048u32.to_le_bytes());
        mbr[446 + 12..446 + 16].copy_from_slice(&((part / 512) as u32).to_le_bytes());
        mbr[510] = 0x55;
        mbr[511] = 0xAA;
        f.write_all(&mbr).unwrap();
        let mut w = crate::model::format::Window::new(&mut f, 2048 * 512, part);
        let kind = crate::model::format::FsKind::Fat;
        let opts = crate::model::disk_builder::RowFormat::new(kind).opts;
        crate::model::format::format_into(&mut w, part, kind, &opts).unwrap();
        drop(f);
        let metadata = BackupMetadata {
            version: 1,
            created: "2026-11-19T00:00:00Z".to_string(),
            source_device: "disk.img".to_string(),
            source_size_bytes: disk,
            partition_table_type: "MBR".to_string(),
            checksum_type: "sha256".to_string(),
            compression_type: "none".to_string(),
            split_size_mib: None,
            sector_by_sector: false,
            layout: BackupLayout::SingleFileChd,
            container: Some("disk.img".to_string()),
            container_logical_size: Some(disk),
            container_sha1: None,
            size_policy: None,
            alignment: AlignmentMetadata {
                detected_type: "Modern1MB".to_string(),
                first_partition_lba: 2048,
                alignment_sectors: 2048,
                heads: 0,
                sectors_per_track: 0,
            },
            partitions: vec![PartitionMetadata {
                index: 0,
                type_name: "FAT16".to_string(),
                partition_type_byte: 0x06,
                start_lba: 2048,
                start_byte: None,
                original_size_bytes: part,
                imaged_size_bytes: part,
                compressed_files: vec![],
                checksum: String::new(),
                resized: false,
                compacted: true,
                is_logical: false,
                partition_type_string: None,
                minimum_size_bytes: None,
                defragmented_min_size_bytes: None,
                hfsplus_signature: None,
                defragmented_clone: false,
            }],
            bad_sectors: vec![],
            extended_container: None,
        };
        let json = serde_json::to_string_pretty(&metadata).unwrap();
        std::fs::write(folder.join("metadata.json"), json).unwrap();
        (folder, disk)
    }

    /// Needs no `chd`: the container is opened by the image readers, not `ChdReader`.
    #[test]
    fn a_raw_single_file_container_restores_as_is_and_grows() {
        let tmp = tempfile::tempdir().unwrap();
        let (folder, disk) = raw_container_backup(tmp.path());
        let source = std::fs::read(folder.join("disk.img")).unwrap();

        let as_is = tmp.path().join("as-is.img");
        let cfg = RestoreConfig {
            backup_folder: folder.clone(),
            target_path: as_is.clone(),
            target_is_device: false,
            target_size: disk,
            alignment: RestoreAlignment::Original,
            partition_sizes: vec![],
            write_zeros_to_unused: false,
            install_mac_driver: true,
        };
        run_restore(cfg, Arc::new(Mutex::new(RestoreProgress::new()))).expect("as-is restore");
        assert_eq!(std::fs::read(&as_is).unwrap(), source);

        let grown = tmp.path().join("grown.img");
        let cfg = RestoreConfig {
            backup_folder: folder,
            target_path: grown.clone(),
            target_is_device: false,
            target_size: 2 * disk,
            alignment: RestoreAlignment::Original,
            partition_sizes: vec![RestorePartitionSize {
                index: 0,
                size_choice: RestoreSizeChoice::FillRemaining,
            }],
            write_zeros_to_unused: false,
            install_mac_driver: true,
        };
        run_restore(cfg, Arc::new(Mutex::new(RestoreProgress::new()))).expect("fill restore");
        let mut f = std::fs::File::open(&grown).unwrap();
        let table = crate::partition::PartitionTable::detect(&mut BufReader::new(&mut f)).unwrap();
        let p = table.partitions()[0].clone();
        assert!(
            p.size_bytes > 16 * 1024 * 1024,
            "partition grew: {}",
            p.size_bytes
        );
        let fs = crate::fs::open_filesystem(f, p.start_lba * 512, 0, None).expect("FAT opens");
        assert!(
            fs.total_size() > 16 * 1024 * 1024,
            "volume grew: {}",
            fs.total_size()
        );
    }

    /// CHD backup with logical partitions in an extended container, then
    /// restore-resize that shrinks the first logical. Asserts:
    ///   - the rebuilt MBR's primary + extended-container entries are right,
    ///   - the EBR chain is rebuilt at the new positions,
    ///   - each logical's body lands at its new offset.
    #[cfg(feature = "chd")]
    #[test]
    fn single_file_chd_re_resize_restore_handles_logical_partitions() {
        use crate::backup::metadata::ExtendedContainerMetadata;
        use part_tables::mbr::{build_ebr_chain, LogicalPartitionInfo};

        // Layout (8 MiB / 16384 sectors):
        //   [0]            MBR
        //   [1..=1023]     primary Linux (1023 sectors)
        //   [1024..=16383] extended container (15360 sectors)
        //     EBR  @ 1024
        //     L0   @ 1025..=3071  (2047 sectors)
        //     EBR  @ 3072
        //     L1   @ 3073..=5119  (2047 sectors)
        //
        // Restore shrinks L0 to 1023 sectors and lets L1 keep its size.
        const TOTAL_SECTORS: u32 = 16384;
        const PRIMARY_LBA: u32 = 1;
        const PRIMARY_SECTORS: u32 = 1023;
        const EXT_LBA: u32 = 1024;
        const EXT_SECTORS: u32 = TOTAL_SECTORS - EXT_LBA;
        const L0_LBA: u32 = 1025;
        const L0_SECTORS: u32 = 2047;
        const L1_LBA: u32 = 3073;
        const L1_SECTORS: u32 = 2047;
        const L0_NEW_SECTORS: u32 = 1023;
        const SECTOR_SIZE: u64 = 512;
        let total_bytes = TOTAL_SECTORS as u64 * SECTOR_SIZE;

        let tmp = tempfile::tempdir().unwrap();
        let source_path = tmp.path().join("source.img");
        let mut data = vec![0u8; total_bytes as usize];

        // Hand-build the source MBR: primary 0x83 + extended 0x05.
        data[510] = 0x55;
        data[511] = 0xAA;
        // Entry 0: primary
        data[446 + 4] = 0x83;
        data[446 + 8..446 + 12].copy_from_slice(&PRIMARY_LBA.to_le_bytes());
        data[446 + 12..446 + 16].copy_from_slice(&PRIMARY_SECTORS.to_le_bytes());
        // Entry 1: extended
        data[462 + 4] = 0x05;
        data[462 + 8..462 + 12].copy_from_slice(&EXT_LBA.to_le_bytes());
        data[462 + 12..462 + 16].copy_from_slice(&EXT_SECTORS.to_le_bytes());

        // EBR chain.
        let ebrs = build_ebr_chain(
            EXT_LBA,
            &[
                LogicalPartitionInfo {
                    start_lba: L0_LBA,
                    total_sectors: L0_SECTORS,
                    partition_type: 0x83,
                },
                LogicalPartitionInfo {
                    start_lba: L1_LBA,
                    total_sectors: L1_SECTORS,
                    partition_type: 0x83,
                },
            ],
        )
        .unwrap();
        for (offset, sector) in &ebrs {
            data[*offset as usize..*offset as usize + 512].copy_from_slice(sector);
        }

        // Distinguishable per-partition fill so the body-copy loop is
        // verifiable post-restore.
        let fill = |buf: &mut [u8], seed: u8| {
            for (i, b) in buf.iter_mut().enumerate() {
                *b = seed.wrapping_add((i % 251) as u8);
            }
        };
        fill(
            &mut data
                [(PRIMARY_LBA as usize * 512)..((PRIMARY_LBA + PRIMARY_SECTORS) as usize * 512)],
            0x10,
        );
        fill(
            &mut data[(L0_LBA as usize * 512)..((L0_LBA + L0_SECTORS) as usize * 512)],
            0x40,
        );
        fill(
            &mut data[(L1_LBA as usize * 512)..((L1_LBA + L1_SECTORS) as usize * 512)],
            0x80,
        );
        std::fs::write(&source_path, &data).unwrap();

        // Run the CHD backup.
        let backup_folder = tmp.path().join("backup");
        std::fs::create_dir_all(&backup_folder).unwrap();
        let output_base = backup_folder.join("disk");
        let source_file = File::open(&source_path).unwrap();
        let mut br = BufReader::new(source_file.try_clone().unwrap());
        let table = PartitionTable::detect(&mut br).expect("detect MBR");
        let partitions = table.partitions();
        let mbr_bytes: [u8; 512] = data[..512].try_into().unwrap();

        let mut log_buf: Vec<String> = Vec::new();
        let mut log_cb = |s: &str| log_buf.push(s.to_string());
        let mut progress_cb = |_: u64| {};
        let cancel_check = || false;
        let chd_result = single_file_chd::run_via_staging(
            SingleFileChdInputs {
                keep_swap: true,
                source_file: &source_file,
                source_size: total_bytes,
                source_partition_table_bytes: &mbr_bytes,
                partition_table: &table,
                partitions: &partitions,
                partition_filter: None,
                sector_by_sector: false,
                chd_options: None,
                is_dvd: false,
                output_base: &output_base,
                resize_targets: None,
                hfsplus_clone_targets: None,
                alignment_sectors: 1,
                checksum_type: crate::backup::ChecksumType::Sha256,
            },
            &mut progress_cb,
            &cancel_check,
            &mut log_cb,
            &mut |_, _| {},
            &mut |_| {},
            None,
        )
        .expect("backup");

        // Build single-file-CHD metadata. Primary (idx 0) + L0 (idx 2) +
        // L1 (idx 3) all came back from `chd_result`; the extended
        // container itself is recorded separately in
        // `extended_container`.
        // `imaged_floor` lets the test simulate a backup that already
        // compacted the partition. The actual CHD body length is still
        // `r.length` (the full source extent); the restore loop reads
        // only `imaged_size_bytes` from it and zero-pads the rest. Setting
        // a smaller imaged_size_bytes on L0 is what unlocks Custom shrink
        // here without a real filesystem behind it.
        let part_meta = |idx: usize, type_byte: u8, is_logical: bool, imaged_floor: Option<u64>| {
            let r = chd_result
                .partition_ranges
                .iter()
                .find(|r| r.partition_index == idx)
                .expect("range");
            PartitionMetadata {
                index: idx,
                type_name: "Linux".to_string(),
                partition_type_byte: type_byte,
                start_lba: r.offset_in_disk / 512,
                start_byte: None,
                original_size_bytes: r.length,
                imaged_size_bytes: imaged_floor.unwrap_or(r.length),
                compressed_files: vec![],
                checksum: r.checksum.clone(),
                resized: false,
                compacted: true,
                is_logical,
                partition_type_string: None,
                minimum_size_bytes: None,
                defragmented_min_size_bytes: None,
                hfsplus_signature: None,
                defragmented_clone: false,
            }
        };
        let metadata = BackupMetadata {
            version: 1,
            created: "2026-05-04T00:00:00Z".to_string(),
            source_device: source_path.display().to_string(),
            source_size_bytes: total_bytes,
            partition_table_type: "MBR".to_string(),
            checksum_type: "sha256".to_string(),
            compression_type: "chd".to_string(),
            split_size_mib: None,
            sector_by_sector: false,
            layout: BackupLayout::SingleFileChd,
            container: Some(chd_result.container_filename.clone()),
            container_logical_size: Some(chd_result.container_logical_size),
            container_sha1: Some(chd_result.container_sha1.clone()),
            size_policy: Some(crate::backup::metadata::SizePolicy::Original),
            alignment: AlignmentMetadata {
                detected_type: "None detected".to_string(),
                first_partition_lba: 1,
                alignment_sectors: 1,
                heads: 0,
                sectors_per_track: 0,
            },
            partitions: vec![
                part_meta(0, 0x83, false, None),
                part_meta(4, 0x83, true, Some(L0_NEW_SECTORS as u64 * SECTOR_SIZE)),
                part_meta(5, 0x83, true, None),
            ],
            bad_sectors: vec![],
            extended_container: Some(ExtendedContainerMetadata {
                mbr_index: 1,
                partition_type_byte: 0x05,
                start_lba: EXT_LBA as u64,
                size_bytes: EXT_SECTORS as u64 * 512,
            }),
        };
        std::fs::write(
            backup_folder.join("metadata.json"),
            serde_json::to_string_pretty(&metadata).unwrap(),
        )
        .unwrap();

        // Restore: shrink L0, leave L1 + primary at Original.
        let target_path = tmp.path().join("restored.img");
        let cfg = RestoreConfig {
            backup_folder: backup_folder.clone(),
            target_path: target_path.clone(),
            target_is_device: false,
            target_size: total_bytes,
            alignment: RestoreAlignment::Custom(1),
            partition_sizes: vec![RestorePartitionSize {
                index: 4,
                size_choice: RestoreSizeChoice::Custom(L0_NEW_SECTORS as u64 * SECTOR_SIZE),
            }],
            write_zeros_to_unused: false,
            install_mac_driver: true,
        };
        let progress = Arc::new(Mutex::new(RestoreProgress::new()));
        run_restore(cfg, progress.clone()).expect("restore");
        assert!(progress.lock().unwrap().finished);

        let restored = std::fs::read(&target_path).unwrap();

        // Primary entry must still report (PRIMARY_LBA, PRIMARY_SECTORS).
        let primary_start = u32::from_le_bytes(restored[446 + 8..446 + 12].try_into().unwrap());
        let primary_size = u32::from_le_bytes(restored[446 + 12..446 + 16].try_into().unwrap());
        assert_eq!(primary_start, PRIMARY_LBA);
        assert_eq!(primary_size, PRIMARY_SECTORS);

        // Extended-container entry: start unchanged, total_sectors must
        // shrink to cover only the new (smaller) logical layout.
        let ext_start = u32::from_le_bytes(restored[462 + 8..462 + 12].try_into().unwrap());
        let ext_size = u32::from_le_bytes(restored[462 + 12..462 + 16].try_into().unwrap());
        assert_eq!(ext_start, EXT_LBA);
        // After shrink: L0 = 1023 sectors, L1 = 2047 sectors,
        // each preceded by a 1-sector EBR.
        // Total = (1 + 1023) + (1 + 2047) = 3072 sectors.
        let expected_ext_size = (1 + L0_NEW_SECTORS) + (1 + L1_SECTORS);
        assert_eq!(
            ext_size, expected_ext_size,
            "extended container total_sectors must reflect repacked logicals",
        );

        // First EBR sits at EXT_LBA.
        let first_ebr_off = (EXT_LBA as usize) * 512;
        assert_eq!(
            restored[first_ebr_off + 510],
            0x55,
            "first EBR must carry boot signature"
        );
        assert_eq!(restored[first_ebr_off + 511], 0xAA);
        // First EBR entry-0: rel_start = 1, total = L0_NEW_SECTORS.
        let l0_rel = u32::from_le_bytes(
            restored[first_ebr_off + 446 + 8..first_ebr_off + 446 + 12]
                .try_into()
                .unwrap(),
        );
        let l0_size = u32::from_le_bytes(
            restored[first_ebr_off + 446 + 12..first_ebr_off + 446 + 16]
                .try_into()
                .unwrap(),
        );
        assert_eq!(l0_rel, 1);
        assert_eq!(l0_size, L0_NEW_SECTORS);

        // Second EBR sits one sector before L1's new start. After shrink
        // L0 ends at EXT_LBA + 1 + L0_NEW_SECTORS, so the next EBR is at
        // that position.
        let l1_new_lba = EXT_LBA + 1 + L0_NEW_SECTORS + 1;
        let second_ebr_off = ((l1_new_lba - 1) as usize) * 512;
        assert_eq!(restored[second_ebr_off + 510], 0x55);
        assert_eq!(restored[second_ebr_off + 511], 0xAA);
        // Second EBR's "next" link must be empty (last logical).
        let next_link = u32::from_le_bytes(
            restored[second_ebr_off + 462 + 8..second_ebr_off + 462 + 12]
                .try_into()
                .unwrap(),
        );
        assert_eq!(next_link, 0, "last EBR must not link to a next EBR");

        // L0 body: imaged region (= L0_NEW_SECTORS * 512) must equal the
        // first L0_NEW_SECTORS sectors of the source.
        let l0_off = (EXT_LBA + 1) as usize * 512;
        let l0_imaged_bytes = L0_NEW_SECTORS as usize * 512;
        let l0_src = &data[(L0_LBA as usize * 512)..(L0_LBA as usize * 512 + l0_imaged_bytes)];
        assert_eq!(
            &restored[l0_off..l0_off + l0_imaged_bytes],
            l0_src,
            "L0 body must match source (imaged region)",
        );

        // L1 body: full bytes must equal source's L1 verbatim, but at
        // the new offset.
        let l1_off = l1_new_lba as usize * 512;
        let l1_src = &data[(L1_LBA as usize * 512)..((L1_LBA + L1_SECTORS) as usize * 512)];
        assert_eq!(
            &restored[l1_off..l1_off + L1_SECTORS as usize * 512],
            l1_src,
            "L1 body must match source verbatim at its new offset",
        );

        // Primary body verbatim at its original location.
        let prim_off = PRIMARY_LBA as usize * 512;
        assert_eq!(
            &restored[prim_off..prim_off + PRIMARY_SECTORS as usize * 512],
            &data[prim_off..prim_off + PRIMARY_SECTORS as usize * 512],
            "primary body must match source verbatim",
        );
    }

    /// Step 22f-ii — restore a defragmented-clone HFS+ partition. Crafts a
    /// backup folder by hand (one MBR + one HFS+ partition file produced by
    /// [`stream_defragmented_hfsplus`]), then runs `run_restore` at the
    /// source's "Original" partition size — exercising the new
    /// `defragmented_clone` skip in the resize loop and the zero-fill
    /// branch in `reconstruct_disk_from_backup`. Verifies the restored
    /// HFS+ volume opens cleanly via `HfsPlusFilesystem::open`, the
    /// catalog round-trips byte-equal, and the volume header still
    /// reports the clone-time `total_blocks` (i.e. resize_hfsplus_in_place
    /// wasn't called against the larger partition window).
    #[test]
    fn defragmented_clone_restore_round_trip() {
        use crate::backup::CompressionType;
        use disk_core::filesystem::{
            CreateDirectoryOptions, CreateFileOptions, EditableFilesystem, Filesystem,
        };
        use fs_mac::hfsplus::{create_blank_hfsplus, HfsPlusFilesystem};
        use fs_mac::hfsplus_defrag::stream_defragmented_hfsplus;
        use std::io::Cursor;

        const SECTOR_SIZE: u64 = 512;
        // Source HFS+ volume: 8 MiB, packed into a 2 MiB clone target.
        const SRC_BYTES: u64 = 8 * 1024 * 1024;
        const CLONE_BYTES: u64 = 2 * 1024 * 1024;
        // Partition window the restore picks ("Original" choice) — twice the
        // clone size so the zero-fill branch has a real tail to flush.
        const PART_BYTES: u64 = 4 * 1024 * 1024;
        const PART_SECTORS: u32 = (PART_BYTES / SECTOR_SIZE) as u32;
        // Disk = MBR sector + partition window.
        const TOTAL_BYTES: u64 = SECTOR_SIZE + PART_BYTES;

        // Build a synthetic HFS+ source with one nested dir and two small
        // files so the cloned target carries verifiable content.
        let mut src_img = create_blank_hfsplus(SRC_BYTES, 4096, "DefragSrc", false);
        {
            let cur = Cursor::new(&mut src_img);
            let mut hfs = HfsPlusFilesystem::open(cur, 0).unwrap();
            hfs.prepare_for_edit().unwrap();
            let root = hfs.root().unwrap();
            let docs = hfs
                .create_directory(&root, "Docs", &CreateDirectoryOptions::default())
                .unwrap();
            let mut a = Cursor::new(b"alpha\n".as_ref());
            hfs.create_file(&docs, "alpha.txt", &mut a, 6, &CreateFileOptions::default())
                .unwrap();
            let mut b = Cursor::new(b"beta\n".as_ref());
            hfs.create_file(&root, "beta.txt", &mut b, 5, &CreateFileOptions::default())
                .unwrap();
            hfs.sync_metadata().unwrap();
        }

        // Stream-clone the source into a Vec<u8> sized at CLONE_BYTES.
        let mut clone_buf: Vec<u8> = Vec::with_capacity(CLONE_BYTES as usize);
        {
            let cur = Cursor::new(&mut src_img);
            let mut hfs = HfsPlusFilesystem::open(cur, 0).unwrap();
            stream_defragmented_hfsplus(&mut hfs, CLONE_BYTES, &mut clone_buf, None)
                .expect("stream_defragmented_hfsplus");
        }
        assert_eq!(clone_buf.len() as u64, CLONE_BYTES);
        // Snapshot the volume-header bytes (offset 1024..1536) so we can
        // confirm restore did not patch them.
        let original_vh: Vec<u8> = clone_buf[1024..1536].to_vec();

        // Lay out the backup folder by hand.
        let tmp = tempfile::tempdir().unwrap();
        let backup_folder = tmp.path().join("backup");
        std::fs::create_dir_all(&backup_folder).unwrap();
        // Single HFS+ partition entry at LBA 1 spanning PART_SECTORS sectors.
        let mut mbr = [0u8; 512];
        mbr[440..444].copy_from_slice(&0xCAFEBABEu32.to_le_bytes());
        let off = 446;
        mbr[off] = 0x00;
        mbr[off + 4] = 0xAF;
        mbr[off + 8..off + 12].copy_from_slice(&1u32.to_le_bytes());
        mbr[off + 12..off + 16].copy_from_slice(&PART_SECTORS.to_le_bytes());
        mbr[510] = 0x55;
        mbr[511] = 0xAA;
        std::fs::write(backup_folder.join("mbr.bin"), mbr).unwrap();
        std::fs::write(backup_folder.join("partition-0.raw"), &clone_buf).unwrap();

        // Compute the SHA256 over the partition file so verify::compute_checksum
        // round-trips cleanly. Restore-side code does not currently re-verify,
        // but populating the field keeps the metadata realistic.
        let part_path = backup_folder.join("partition-0.raw");
        let checksum = crate::backup::verify::compute_checksum(
            &part_path,
            crate::backup::ChecksumType::Sha256,
        )
        .unwrap();
        std::fs::write(
            backup_folder.join("partition-0.raw.sha256"),
            format!("{checksum}  partition-0.raw\n"),
        )
        .unwrap();

        let metadata = BackupMetadata {
            version: 1,
            created: "2026-05-10T00:00:00Z".to_string(),
            source_device: "synthetic".to_string(),
            source_size_bytes: TOTAL_BYTES,
            partition_table_type: "MBR".to_string(),
            checksum_type: "sha256".to_string(),
            compression_type: CompressionType::None.as_str().to_string(),
            split_size_mib: None,
            sector_by_sector: false,
            layout: BackupLayout::PerPartition,
            container: None,
            container_logical_size: None,
            container_sha1: None,
            size_policy: None,
            alignment: AlignmentMetadata {
                detected_type: "None detected".to_string(),
                first_partition_lba: 1,
                alignment_sectors: 1,
                heads: 0,
                sectors_per_track: 0,
            },
            partitions: vec![PartitionMetadata {
                index: 0,
                type_name: "HFS+".to_string(),
                partition_type_byte: 0xAF,
                start_lba: 1,
                start_byte: None,
                original_size_bytes: PART_BYTES,
                imaged_size_bytes: CLONE_BYTES,
                compressed_files: vec!["partition-0.raw".to_string()],
                checksum,
                resized: false,
                compacted: false,
                is_logical: false,
                partition_type_string: None,
                minimum_size_bytes: Some(CLONE_BYTES),
                defragmented_min_size_bytes: Some(CLONE_BYTES),
                hfsplus_signature: Some(0x482B),
                defragmented_clone: true,
            }],
            bad_sectors: vec![],
            extended_container: None,
        };
        std::fs::write(
            backup_folder.join("metadata.json"),
            serde_json::to_string_pretty(&metadata).unwrap(),
        )
        .unwrap();

        // Restore at "Original" — the partition window is PART_BYTES, the
        // clone occupies the first CLONE_BYTES, the rest must zero-fill.
        let target_path = tmp.path().join("restored.img");
        let cfg = RestoreConfig {
            backup_folder: backup_folder.clone(),
            target_path: target_path.clone(),
            target_is_device: false,
            target_size: TOTAL_BYTES,
            alignment: RestoreAlignment::Original,
            partition_sizes: vec![RestorePartitionSize {
                index: 0,
                size_choice: RestoreSizeChoice::Original,
            }],
            write_zeros_to_unused: false,
            install_mac_driver: true,
        };
        let progress = Arc::new(Mutex::new(RestoreProgress::new()));
        run_restore(cfg, progress.clone()).expect("restore");
        assert!(progress.lock().unwrap().finished);

        let restored = std::fs::read(&target_path).unwrap();
        assert_eq!(restored.len() as u64, TOTAL_BYTES, "restored size mismatch");
        // MBR signature.
        assert_eq!(restored[510], 0x55);
        assert_eq!(restored[511], 0xAA);

        // Partition window: first CLONE_BYTES must equal the clone bytes
        // verbatim — proves the resize loop's `defragmented_clone` skip
        // kept resize_hfsplus_in_place from rewriting the volume.
        let part_off = SECTOR_SIZE as usize;
        let clone_end = part_off + CLONE_BYTES as usize;
        assert_eq!(
            &restored[part_off..clone_end],
            clone_buf.as_slice(),
            "cloned HFS+ bytes must restore verbatim",
        );
        // Tail past the clone must be zero-filled (Phase-8 zero-fill branch).
        let tail = &restored[clone_end..(part_off + PART_BYTES as usize)];
        assert!(
            tail.iter().all(|&b| b == 0),
            "partition tail past clone must be zero-filled, got non-zero",
        );

        // Volume-header bytes survive identical (resize would have rewritten
        // total_blocks / alt-VH; clone-skip leaves them untouched).
        assert_eq!(
            &restored[part_off + 1024..part_off + 1536],
            original_vh.as_slice(),
            "volume header bytes must not be patched by restore",
        );

        // Open the restored partition's HFS+ volume and verify content.
        let restored_for_open = restored.clone();
        let cur = Cursor::new(restored_for_open);
        let mut tgt = HfsPlusFilesystem::open(cur, SECTOR_SIZE).expect("open restored HFS+");
        let root = tgt.root().expect("root");
        let kids = tgt.list_directory(&root).expect("list root");
        let names: Vec<&str> = kids.iter().map(|e| e.name.as_str()).collect();
        assert!(names.contains(&"Docs"), "Docs missing: {names:?}");
        assert!(names.contains(&"beta.txt"), "beta missing: {names:?}");
        let beta = kids.iter().find(|e| e.name == "beta.txt").unwrap().clone();
        let beta_bytes = tgt.read_file(&beta, usize::MAX).expect("read beta.txt");
        assert_eq!(beta_bytes, b"beta\n");
    }

    /// Renames the target away first: a Unix fd outlives its directory entry, so
    /// this passes only while the step uses the handle it already holds.
    #[test]
    fn fat_clean_flags_are_written_through_the_open_target_handle() {
        use crate::os::SectorAlignedWriter;
        use fs_pc::fat::create_blank_fat;
        use std::io::{Read, Seek, SeekFrom, Write};

        const PART_OFFSET: u64 = 1024 * 1024;
        // 64 MiB is over the FAT12 cluster cap, so this formats as FAT16 --
        // FAT12 has no clean-shutdown bits to set.
        let img = create_blank_fat(64 * 1024 * 1024, Some("CFCARD")).expect("format FAT16");

        let dir = tempfile::tempdir().expect("tempdir");
        let path = dir.path().join("target.img");
        let mut file = std::fs::OpenOptions::new()
            .read(true)
            .write(true)
            .create(true)
            .truncate(true)
            .open(&path)
            .expect("create target");
        file.seek(SeekFrom::Start(PART_OFFSET)).expect("seek");
        file.write_all(&img).expect("write partition");
        drop(img);

        // Mimic the restore: everything goes through one SectorAlignedWriter.
        file.seek(SeekFrom::Start(PART_OFFSET)).expect("rewind");
        let mut target = SectorAlignedWriter::new(file);

        // Stand in for a device the process cannot open by path. Only the fd
        // inside `target` can reach these bytes now.
        let hidden = dir.path().join("unlinked.img");
        std::fs::rename(&path, &hidden).expect("rename target out from under the path");

        write_fat_clean_flags(&mut target, &[PART_OFFSET], &mut |_| {})
            .expect("clean flags through the open handle");
        target.flush().expect("flush");
        drop(target);

        // FAT[1] lives at byte 2 of the first FAT sector; bits 15 and 14 are
        // "cleanly unmounted" and "no I/O errors".
        let mut check = std::fs::File::open(&hidden).expect("reopen");
        let mut bpb = [0u8; 512];
        check.seek(SeekFrom::Start(PART_OFFSET)).expect("seek bpb");
        check.read_exact(&mut bpb).expect("read bpb");
        let bytes_per_sector = u16::from_le_bytes([bpb[11], bpb[12]]) as u64;
        let reserved = u16::from_le_bytes([bpb[14], bpb[15]]) as u64;

        let mut fat = [0u8; 4];
        check
            .seek(SeekFrom::Start(PART_OFFSET + reserved * bytes_per_sector))
            .expect("seek fat");
        check.read_exact(&mut fat).expect("read fat");
        let entry1 = u16::from_le_bytes([fat[2], fat[3]]);
        assert_eq!(
            entry1 & 0xC000,
            0xC000,
            "FAT[1] clean bits not set: {entry1:#06x}",
        );
    }
}

#[cfg(test)]
mod clonezilla_layout_tests {
    use super::*;
    use dsk_clonezilla::metadata::ClonezillaPartition;

    fn part(dev: &str, index: usize, start: u64, size: u64, ptype: u8) -> ClonezillaPartition {
        ClonezillaPartition {
            index,
            device_name: dev.into(),
            start_lba: start,
            size_sectors: size,
            partition_type_byte: ptype,
            filesystem_type: String::new(),
            is_extended: matches!(ptype, 0x05 | 0x0F | 0x85),
            is_logical: index >= 4,
            bootable: false,
            partclone_files: vec![],
            type_guid: None,
            unique_guid: None,
            partition_name: None,
            swap_uuid: None,
            swap_label: None,
        }
    }

    /// The Ubuntu savedisk layout: sda1, extended sda2 holding sda5 (ext4) and sda6 (swap).
    fn ubuntu_image() -> ClonezillaImage {
        let mut mbr = [0u8; 512];
        for (i, (ptype, start, size)) in [(0x83u8, 2048u32, 997376u32), (0x05, 1001470, 61530114)]
            .iter()
            .enumerate()
        {
            let off = 446 + i * 16;
            mbr[off + 4] = *ptype;
            mbr[off + 8..off + 12].copy_from_slice(&start.to_le_bytes());
            mbr[off + 12..off + 16].copy_from_slice(&size.to_le_bytes());
        }
        mbr[510] = 0x55;
        mbr[511] = 0xAA;
        ClonezillaImage {
            disk_name: "sda".into(),
            cylinders: 3892,
            heads: 255,
            sectors_per_track: 63,
            mbr_bytes: mbr,
            hidden_data_after_mbr: vec![],
            ebr_data: std::collections::HashMap::new(),
            partitions: vec![
                part("sda1", 0, 2048, 997376, 0x83),
                part("sda2", 1, 1001470, 61530114, 0x05),
                part("sda5", 4, 1001472, 59531264, 0x83),
                part("sda6", 5, 60534784, 1996800, 0x82),
            ],
            source_size_bytes: 62531584 * 512,
            image_info: String::new(),
            is_gpt: false,
            gpt_primary_raw: None,
            gpt_backup_raw: None,
            gpt_disk_guid: None,
            gpt_first_lba: None,
            gpt_last_lba: None,
        }
    }

    /// A per-partition MBR backup: one primary, then two logicals in an extended container.
    fn logical_backup_metadata() -> BackupMetadata {
        use crate::backup::metadata::{
            AlignmentMetadata, BackupLayout, ExtendedContainerMetadata, PartitionMetadata,
        };
        let pm = |index: usize, start_lba: u64, sectors: u64, is_logical: bool| PartitionMetadata {
            index,
            type_name: "FAT32".to_string(),
            partition_type_byte: 0x0C,
            start_lba,
            start_byte: None,
            original_size_bytes: sectors * 512,
            imaged_size_bytes: 4096 * 512,
            compressed_files: vec![],
            checksum: String::new(),
            resized: false,
            compacted: false,
            is_logical,
            partition_type_string: None,
            minimum_size_bytes: Some(4096 * 512),
            defragmented_min_size_bytes: None,
            hfsplus_signature: None,
            defragmented_clone: false,
        };
        BackupMetadata {
            version: 1,
            created: "2026-11-25T00:00:00Z".to_string(),
            source_device: "src.img".to_string(),
            source_size_bytes: 200_000 * 512,
            partition_table_type: "MBR".to_string(),
            checksum_type: "sha256".to_string(),
            compression_type: "zstd".to_string(),
            split_size_mib: None,
            sector_by_sector: false,
            layout: BackupLayout::PerPartition,
            container: None,
            container_logical_size: None,
            container_sha1: None,
            size_policy: None,
            alignment: AlignmentMetadata {
                detected_type: "Modern1MB".to_string(),
                first_partition_lba: 2048,
                alignment_sectors: 2048,
                heads: 255,
                sectors_per_track: 63,
            },
            partitions: vec![
                pm(0, 2048, 20480, false),
                pm(4, 24577, 20480, true),
                pm(5, 47105, 20480, true),
            ],
            bad_sectors: vec![],
            extended_container: Some(ExtendedContainerMetadata {
                mbr_index: 1,
                partition_type_byte: 0x0F,
                start_lba: 24576,
                size_bytes: (200_000 - 24576) * 512,
            }),
        }
    }

    /// RST-001: once a logical shrinks, the EBRs and the data must sit where the layout put
    /// them (aligned), since the resize and boot-flag steps use the layout's starts.
    #[test]
    fn logical_partitions_keep_their_laid_out_starts_after_a_shrink() {
        let meta = logical_backup_metadata();
        let sizes = [RestorePartitionSize {
            index: 4,
            size_choice: RestoreSizeChoice::Custom(8192 * 512),
        }];
        let ovs =
            calculate_restore_layout(&meta, &RestoreAlignment::Modern1MB, &sizes, 200_000 * 512)
                .unwrap();
        let ebr = build_restore_ebr_chain(&meta, &ovs, None)
            .unwrap()
            .expect("a chain");
        for (idx, start) in &ebr.logical_starts {
            let ov = ovs.iter().find(|o| o.index == *idx).unwrap();
            assert_eq!(*start, ov.effective_start_lba(), "logical {idx}");
            assert_eq!(start % 2048, 0, "logical {idx} keeps 1 MiB alignment");
        }
    }

    /// A cylinder-aligned disk starts its first partition at LBA 63 and its container off the
    /// grid's rounding; at original sizes nothing moves, and the disk fits where it came from.
    #[test]
    fn original_alignment_moves_nothing_until_a_size_changes() {
        let mut meta = logical_backup_metadata();
        meta.alignment.first_partition_lba = 63;
        meta.alignment.alignment_sectors = 16065;
        let mut at = 63;
        for (pm, sectors) in meta.partitions.iter_mut().zip([16002u64, 16002, 32067]) {
            (pm.start_lba, pm.original_size_bytes) = (at, sectors * 512);
            at += sectors + 63;
        }
        let ext = meta.extended_container.as_mut().unwrap();
        (ext.start_lba, ext.size_bytes) = (16065, 48195 * 512);
        let (index, disk) = (ext.mbr_index, 64260 * 512);

        let lay = |sizes: &[RestorePartitionSize], target| {
            calculate_restore_layout(&meta, &RestoreAlignment::Original, sizes, target)
        };
        let ovs = lay(&[], disk).unwrap();
        assert!(ovs.iter().all(|o| o.new_start_lba.is_none()), "{ovs:?}");
        let container = ovs.iter().find(|o| o.index == index).unwrap();
        assert_eq!(container.export_size, 48195 * 512);

        // Shrinking the first one leaves it in place and packs the rest on the grid.
        let shrunk = [RestorePartitionSize {
            index: 0,
            size_choice: RestoreSizeChoice::Custom(8192 * 512),
        }];
        let ovs = lay(&shrunk, 200_000 * 512).unwrap();
        assert_eq!(ovs[0].effective_start_lba(), 63);
        for o in ovs.iter().filter(|o| o.index == 4 || o.index == 5) {
            assert_eq!(o.effective_start_lba() % 16065, 0, "{o:?}");
        }
    }

    /// Review of RST-001: an export's size-only overrides grow a logical in place, so it is repacked.
    #[test]
    fn a_grown_logical_with_a_size_only_override_is_repacked() {
        let meta = logical_backup_metadata();
        let ovs: Vec<PartitionSizeOverride> = meta
            .partitions
            .iter()
            .map(|pm| {
                let grow = if pm.index == 4 { 2 } else { 1 };
                PartitionSizeOverride::size_only(
                    pm.index,
                    pm.start_lba,
                    pm.original_size_bytes,
                    pm.original_size_bytes * grow,
                )
            })
            .collect();
        let ebr = build_restore_ebr_chain(&meta, &ovs, None)
            .unwrap()
            .expect("a chain");
        let start = |i: usize| ebr.logical_starts.iter().find(|(x, _)| *x == i).unwrap().1;
        assert!(
            start(5) > start(4) + 2 * 20480,
            "partition 5 clears the grown 4"
        );
    }

    #[test]
    fn original_layout_keeps_every_logical_partition_in_place() {
        let cz = ubuntu_image();
        let ovs = calculate_clonezilla_restore_layout(
            &cz,
            &RestoreAlignment::Original,
            &[],
            62533296 * 512,
        )
        .unwrap();
        for p in cz.partitions.iter().filter(|p| !p.is_extended) {
            let ov = ovs.iter().find(|o| o.index == p.index).unwrap();
            assert_eq!(ov.effective_start_lba(), p.start_lba, "{}", p.device_name);
        }
        let layout = clonezilla_ebr_layout(&cz, &ovs).unwrap().unwrap();
        assert_eq!((layout.ext_start, layout.ext_sectors), (1001470, 61530114));
        let offsets: Vec<u64> = layout.ebr_sectors.iter().map(|(o, _)| o / 512).collect();
        assert_eq!(offsets, vec![1001470, 60534783]);
        // First EBR points 2 sectors ahead at sda5, then links to sda6's EBR
        let e = &layout.ebr_sectors[0].1;
        assert_eq!(u32::from_le_bytes(e[454..458].try_into().unwrap()), 2);
        assert_eq!(e[466], 0x05);
    }

    #[test]
    fn grown_logical_partition_stretches_the_container() {
        let cz = ubuntu_image();
        let sizes = [RestorePartitionSize {
            index: 5,
            size_choice: RestoreSizeChoice::FillRemaining,
        }];
        let target = 70_000_000u64 * 512;
        let ovs =
            calculate_clonezilla_restore_layout(&cz, &RestoreAlignment::Original, &sizes, target)
                .unwrap();
        let layout = clonezilla_ebr_layout(&cz, &ovs).unwrap().unwrap();
        assert_eq!(
            layout.ext_start as u64 + layout.ext_sectors as u64,
            70_000_000
        );
        let mut mbr = cz.mbr_bytes;
        patch_clonezilla_extended_entry(&mut mbr, &cz, &layout);
        assert_eq!(
            u32::from_le_bytes(mbr[474..478].try_into().unwrap()),
            layout.ext_sectors
        );
    }

    #[test]
    fn a_clonezilla_vhd_export_puts_each_ebr_at_its_lba() {
        let mut cz = ubuntu_image();
        cz.partitions = vec![
            part("sda1", 0, 2048, 2048, 0x83),
            part("sda2", 1, 4094, 6146, 0x05),
            part("sda5", 4, 4096, 2048, 0x83),
            part("sda6", 5, 8192, 2048, 0x82),
        ];
        let mut mbr = [0u8; 512];
        for (i, (ptype, start, size)) in [(0x83u8, 2048u32, 2048u32), (0x05, 4094, 6146)]
            .iter()
            .enumerate()
        {
            let off = 446 + i * 16;
            mbr[off + 4] = *ptype;
            mbr[off + 8..off + 12].copy_from_slice(&start.to_le_bytes());
            mbr[off + 12..off + 16].copy_from_slice(&size.to_le_bytes());
        }
        mbr[510] = 0x55;
        mbr[511] = 0xAA;
        cz.mbr_bytes = mbr;
        cz.source_size_bytes = 10240 * 512;
        let dir = tempfile::tempdir().unwrap();
        let out = dir.path().join("cz.vhd");
        crate::rbformats::vhd::export_clonezilla_disk_vhd(
            &cz,
            dir.path(),
            &out,
            &[],
            |_| {},
            || false,
            |_| {},
        )
        .unwrap();
        let disk = std::fs::read(&out).unwrap();
        let sector = |lba: usize| &disk[lba * 512..(lba + 1) * 512];
        for lba in [4094, 8191] {
            assert_eq!(&sector(lba)[510..], &[0x55, 0xAA], "EBR at LBA {lba}");
        }
        assert_eq!(
            u32::from_le_bytes(sector(4094)[454..458].try_into().unwrap()),
            2
        );
        assert!(
            sector(4093).iter().all(|&b| b == 0),
            "nothing one sector early"
        );
    }

    /// RST-003: with Original alignment an APM partition keeps its start, so it can't grow over the next.
    #[test]
    fn an_apm_partition_can_grow_only_to_the_next_one() {
        let meta = logical_backup_metadata();
        let target = 200_000u64 * 512;
        let size = |choice| {
            calculate_apm_restore_layout(
                &meta,
                &RestoreAlignment::Original,
                &[RestorePartitionSize {
                    index: 0,
                    size_choice: choice,
                }],
                target,
            )
        };
        let fill = size(RestoreSizeChoice::FillRemaining).unwrap();
        assert_eq!(
            fill[0].export_size,
            (24577 - 2048) * 512,
            "fills up to the next start"
        );
        let err = size(RestoreSizeChoice::Custom(20 << 20)).expect_err("overlaps partition 4");
        assert!(
            err.to_string().contains("run into the next partition"),
            "{err}"
        );
    }
}
