//! Single-file CHD backup orchestrator.
//!
//! Synthesises a whole-disk image from the source's partition table + each
//! partition's data, streams it into a single CHD, and produces the
//! `metadata.json` entries the rest of the backup pipeline expects.
//!
//! Scope of the initial implementation (intentionally bounded):
//!
//! - **MBR / GPT / APM / Sun / NeXT / SGI sources supported.** GPT rebuilds the
//!   primary header at LBA 1 and the backup header at the last 33 LBAs from
//!   the parsed `Gpt` so any tweaks the parser normalises (e.g. CRCs) are
//!   reflected in the synthesised image. APM reads the disk's head region
//!   (DDR, partition map, drivers) verbatim from the source up to the first
//!   real partition. The disk-label schemes — Sun, NeXT, both SGI ones — have
//!   no writer that could patch them for a resize, so their head region goes
//!   out byte for byte and a resize is refused; a SunOS root slice starts at
//!   cylinder 0 and carries the label in its own first sector, so there the
//!   head is empty already. An Amiga RDB rides the same path — its RDSK, PART,
//!   FSHD and LSEG blocks are exactly what a re-serialized table would lose.
//! - **Two-phase staging.** [`run_via_staging`] is the one production path:
//!   each partition is staged into its own zstd file in a temp dir beside the
//!   output (raw / compact-reader passthrough, a defrag clone through a
//!   producer thread, or a per-partition `.raw` resized in place by
//!   `resize_filesystem_from`), then `assemble_from_staging` folds the stages
//!   and the patched table into one `.chd`. A backup-time resize reuses the
//!   restore path's `PartitionResizePlan` + `PartitionSizeOverride` machinery.
//! - **Smart compaction = layout-preserving compact reader where available**
//!   (HFS, HFS+, ext, btrfs, ProDOS), raw passthrough otherwise. Adding
//!   layout-preserving FAT/NTFS/exFAT readers is a future stage.
//! - **Sector-by-sector mode** = raw passthrough for every partition.
//!
//! The output is a real disk image: `chdman info` + MAME load it
//! correctly. Per-partition checksums are hashed as the bytes stream into the
//! CHD; `rehash_partitions_via_decode` re-reads it only after an in-place edit.

use std::fs::File;
use std::io::{Read, Seek, SeekFrom, Write};
use std::path::Path;
use std::sync::{Arc, Mutex};

use anyhow::{anyhow, Context, Result};

use super::disk_image_stream::DiskImageStreamBuilder;
use super::metadata::{BackupLayout, BackupMetadata};
use crate::fs;
use crate::partition::resize::{compute_resize_plan, PartitionResizePlan};
use crate::partition::{PartitionInfo, PartitionTable};
use crate::rbformats::chd::{compress_chd, compress_chd_dvd, ChdReader};
use crate::rbformats::chd_options::ChdOptions;
use part_tables::mbr::patch_mbr_entries;
use part_tables::PartitionSizeOverride;

/// Inputs for a single-file CHD backup. The caller (typically `run_backup`)
/// is responsible for opening the source, parsing the partition table,
/// creating the output folder, and persisting metadata. This function only
/// produces the CHD itself plus the per-partition byte ranges + checksums
/// the caller needs to populate `metadata.json`.
pub struct SingleFileChdInputs<'a> {
    pub source_file: &'a File,
    pub source_size: u64,
    /// First sector(s) of the source disk, captured verbatim. For MBR this
    /// is the 512-byte MBR sector. The caller already read this for the
    /// existing `mbr.bin` export, so we accept it pre-read rather than
    /// re-issuing the I/O.
    pub source_partition_table_bytes: &'a [u8],
    pub partition_table: &'a PartitionTable,
    pub partitions: &'a [PartitionInfo],
    pub partition_filter: Option<&'a [usize]>,
    /// True = read every byte off the source for every partition. False =
    /// use a layout-preserving compact reader where available, raw
    /// otherwise.
    pub sector_by_sector: bool,
    pub chd_options: Option<ChdOptions>,
    /// Whether to use the DVD profile (2048-byte units, `DVD ` metadata
    /// tag) instead of the HD profile.
    pub is_dvd: bool,
    /// Where to write the CHD (e.g. `<backup_folder>/disk`). The `.chd`
    /// extension is appended by `compress_chd`.
    pub output_base: &'a Path,
    /// Optional per-partition target sizes `(index, new_size_bytes)`.
    /// `None` (or an empty slice / all-equal-to-source list) keeps source
    /// sizes and uses the streaming `DiskImageStream` path. Anything else
    /// triggers the temp-file resize path documented in
    /// `docs/whole_disk_chd_backup.md` (Stage 4b, Approach A).
    pub resize_targets: Option<&'a [(usize, u64)]>,
    /// HFS+/HFSX partitions that should be reproduced as a fully repacked
    /// (defragmented) volume via [`fs_mac::hfsplus_defrag::stream_defragmented_hfsplus`]
    /// rather than via raw read + in-place resize. Entries are
    /// `(partition_index, target_size_bytes)`. The new partition size in the
    /// resize plan is taken from `resize_targets`; this list just flags which
    /// entries should be served by the clone pipeline. Set by `run_backup`
    /// when `BackupConfig::shrink_to_minimum` is on. `None` (or empty) keeps
    /// the legacy raw-read + in-place resize behaviour for every partition.
    pub hfsplus_clone_targets: Option<&'a [(usize, u64, crate::fs::DefragCloneShape)]>,
    /// Sectors used to align partition starts when relocating after a
    /// resize. Must match the source disk's detected alignment so that
    /// vintage OSes still accept the layout. Ignored on the no-resize
    /// streaming path.
    pub alignment_sectors: u64,
    /// Checksum algorithm for per-partition byte-range hashes recorded
    /// in metadata.json. Defaults to SHA-256; the caller (`run_backup`)
    /// passes `config.checksum` so backups stay consistent regardless
    /// of layout.
    pub checksum_type: super::ChecksumType,
    /// `false` (default) Level-1 excludes a FAT volume's swap/page files
    /// (zeroes their content, keeps the allocation); `true` (`--keep-swap`)
    /// images them verbatim. Matches `BackupConfig::keep_swap` and the
    /// per-partition formats. Ignored in `sector_by_sector` mode.
    pub keep_swap: bool,
}

/// Per-partition byte range + checksum, returned to the caller for
/// metadata.json population.
#[derive(Debug, Clone)]
pub struct ChdPartitionRange {
    pub partition_index: usize,
    pub offset_in_disk: u64,
    pub length: u64,
    pub checksum: String,
}

/// Result of a successful single-file CHD backup.
#[derive(Debug, Clone)]
pub struct SingleFileChdResult {
    /// Filename written by `compress_chd` (e.g. `disk.chd`). Always exactly
    /// one entry — split CHDs are not produced by this path.
    pub container_filename: String,
    /// Total logical bytes the synthesised disk image covers (= source disk
    /// size when no resize is applied).
    pub container_logical_size: u64,
    /// SHA1 the CHD itself reports (the value `chdman info` prints).
    pub container_sha1: String,
    pub partition_ranges: Vec<ChdPartitionRange>,
}

/// Estimate of the new on-disk usage that a re-export will incur. All
/// values are upper bounds; sparse temp files mean actual scratch usage
/// is typically lower, and CHD compression of zero-grow regions makes the
/// output smaller in practice. Use [`required_total`](Self::required_total)
/// for the free-space check.
#[derive(Debug, Clone, Copy)]
pub struct ExportDiskEstimate {
    /// Bytes the scratch temp file will consume at peak. Only set when a
    /// resize plan is in play; zero otherwise (the no-resize path streams
    /// directly into the encoder with no scratch file).
    pub scratch_bytes: u64,
    /// Bytes the output `.chd` is expected to occupy. Estimated as the
    /// existing source `.chd` file size when re-exporting from a CHD
    /// (compressed grow regions add little), or as the source data size
    /// when re-exporting from a raw image.
    pub output_bytes: u64,
}

impl ExportDiskEstimate {
    /// Total *new* on-disk usage during the export — what the destination
    /// filesystem needs free.
    pub fn required_total(&self) -> u64 {
        self.scratch_bytes.saturating_add(self.output_bytes)
    }
}

/// Estimate the disk usage a re-export will incur.
///
/// - `source_logical_size` — total logical bytes the source disk image
///   covers (== source data size for raw images; == container_logical_size
///   for CHD sources).
/// - `source_chd_file_size` — `Some(bytes)` when re-exporting from a CHD
///   (used as the output upper bound). `None` for raw-image sources, in
///   which case `source_logical_size` is used as the output upper bound.
/// - `partitions` — the parsed source partitions (post-resize sizes are
///   *not* applied here; this estimator works at the disk-image level
///   for the scratch upper bound).
/// - `has_resize` — true if any partition is being resized or moved. The
///   no-resize path uses no scratch file at all.
///
/// The scratch upper bound is the sum of partition `size_bytes` (which
/// covers the actually-written regions; sparse grow regions cost ~0)
/// plus a small head/tail allowance.
pub fn estimate_export_disk_usage(
    source_logical_size: u64,
    source_chd_file_size: Option<u64>,
    partitions: &[PartitionInfo],
    has_resize: bool,
) -> ExportDiskEstimate {
    // 1 MiB head/tail allowance covers MBR (1 sector), GPT (33 sectors at
    // each end), or APM (driver region up to a few hundred KiB). Cheap to
    // be generous here.
    const HEAD_TAIL_ALLOWANCE: u64 = 1024 * 1024;
    let scratch_bytes = if has_resize {
        partitions
            .iter()
            .filter(|p| !p.is_extended_container && p.partition_type_byte != 0xEE)
            .map(|p| p.size_bytes)
            .fold(0u64, u64::saturating_add)
            .saturating_add(HEAD_TAIL_ALLOWANCE)
    } else {
        0
    };
    let output_bytes = source_chd_file_size.unwrap_or(source_logical_size);
    ExportDiskEstimate {
        scratch_bytes,
        output_bytes,
    }
}

/// True if `inputs` describes a source layout the single-file CHD pipeline
/// can assemble. A partitionless volume is one body from byte 0 with no head.
pub fn is_supported(inputs_table: &PartitionTable) -> bool {
    matches!(
        inputs_table,
        PartitionTable::Mbr(_)
            | PartitionTable::Gpt { .. }
            | PartitionTable::Apm(_)
            | PartitionTable::ApmTs(_)
            | PartitionTable::Sun(_)
            | PartitionTable::Next(_)
            | PartitionTable::Bsd(_)
            | PartitionTable::HpuxLvm(_)
            | PartitionTable::AixLvm(_)
            | PartitionTable::Sgi(_)
            | PartitionTable::SgiDkLabel(_)
            | PartitionTable::Rdb(_)
            | PartitionTable::Ahdi(_)
            | PartitionTable::X68k { .. }
            | PartitionTable::None { .. }
    )
}

/// Schemes whose whole head region (label, boot blocks, front porch, SGI
/// volume header, Amiga RDSK/PART/FSHD chain, X68k IPL) is copied through
/// verbatim; a resize is applied on restore by `partition::restore_patch`.
fn is_verbatim_head_scheme(table: &PartitionTable) -> bool {
    matches!(
        table,
        PartitionTable::ApmTs(_)
            | PartitionTable::Sun(_)
            | PartitionTable::Next(_)
            | PartitionTable::Bsd(_)
            | PartitionTable::HpuxLvm(_)
            | PartitionTable::AixLvm(_)
            | PartitionTable::Sgi(_)
            | PartitionTable::SgiDkLabel(_)
            | PartitionTable::Rdb(_)
            | PartitionTable::Ahdi(_)
            | PartitionTable::X68k { .. }
    )
}

/// An RDB's RDSK / PART / FSHD / LSEG chain has to sit inside the head region:
/// a compacted partition body zero-fills free blocks, so anything past it goes.
fn verify_head_covers_label(table: &PartitionTable, head_len: u64) -> Result<()> {
    if let PartitionTable::Rdb(rdb) = table {
        let need = (rdb.header.rdb_blk_hi as u64 + 1) * 512;
        if need > head_len {
            anyhow::bail!(
                "the RDB reserves blocks through {} but the first partition starts at \
                 byte {head_len}; backing this disk up would drop part of the \
                 RDSK/PART/FSHD chain",
                rdb.header.rdb_blk_hi,
            );
        }
    }
    if let PartitionTable::X68k { sector_size, .. } = table {
        use part_tables::x68k::{
            X68K_ENTRY_SIZE, X68K_MAX_PARTITIONS, X68K_TABLE_HEADER_SIZE, X68K_TABLE_OFFSET,
            X68K_TABLE_OFFSET_SASI,
        };
        let table_off = if *sector_size == 256 {
            X68K_TABLE_OFFSET_SASI
        } else {
            X68K_TABLE_OFFSET
        };
        let need =
            table_off + (X68K_TABLE_HEADER_SIZE + X68K_MAX_PARTITIONS * X68K_ENTRY_SIZE) as u64;
        if need > head_len {
            anyhow::bail!(
                "the X68k table ends at byte {need} but the first partition starts at byte {head_len}"
            );
        }
    }
    Ok(())
}

/// Inputs for re-exporting an existing disk image (raw or `.chd`) to a
/// `.chd` via the single-file pipeline. Differs from `SingleFileChdInputs`
/// in two ways:
///
/// - Source is a path (not a pre-opened `&File`): when the source is a
///   `.chd` and a resize plan is requested, [`run_export`] decompresses
///   it to a temp file first because the resize pipeline needs raw
///   `File` semantics. Raw-image sources are opened directly.
/// - The output path is the user's literal destination filename
///   (e.g. `~/Desktop/MyDisk.chd`), not a `<folder>/<stem>` base —
///   `run_export` derives the `compress_chd` base by stripping the
///   trailing extension.
///
/// Used by the inspect-tab "Export Disk Image" popup; not by `run_backup`.
pub struct SingleFileChdExportInputs<'a> {
    /// Source disk image path (raw, VHD, 2MG, or `.chd`).
    pub source_path: &'a Path,
    /// Already-parsed partition table for the source.
    pub partition_table: &'a PartitionTable,
    /// Already-parsed partitions for the source.
    pub partitions: &'a [PartitionInfo],
    /// MBR sector bytes (only consulted when the table is MBR).
    pub source_partition_table_bytes: &'a [u8; 512],
    /// Source-disk alignment (typically copied from the inspect tab).
    pub alignment_sectors: u64,
    /// Final destination `.chd` path. Must end in `.chd`; the encoder
    /// writes `<dest_path with .chd stripped>.chd`.
    pub dest_path: &'a Path,
    /// CHD encoder options (codec / hunk size). `None` = profile defaults.
    pub chd_options: Option<ChdOptions>,
    /// `true` to emit a DVD-profile CHD (2048-byte unit + DVD metadata).
    pub is_dvd: bool,
    /// Per-partition resize targets `(partition_index, new_size_bytes)`.
    /// `None` (or empty / all no-op) routes to the fast streaming path
    /// with no scratch file.
    pub resize_targets: Option<&'a [(usize, u64)]>,
}

/// Re-export an opened disk image to a `.chd` file, optionally applying
/// per-partition resize. Mirrors what the inspect-tab "Export Disk Image"
/// popup needs: caller provides parsed partition info (from the open
/// inspect view) and an optional resize plan; the encoder picks the fast
/// streaming path when no resize is requested.
///
/// CHD-source + resize: the source is decompressed into a temp `.img`
/// next to the destination first, since the resize pipeline needs raw
/// `File` semantics for seek/read. The temp file is removed on return
/// (success or error) — see the RAII guard at the top of the function.
pub fn run_export(
    inputs: SingleFileChdExportInputs<'_>,
    progress_cb: &mut dyn FnMut(u64),
    cancel_check: &dyn Fn() -> bool,
    log_cb: &mut dyn FnMut(&str),
) -> Result<()> {
    if !is_supported(inputs.partition_table) {
        anyhow::bail!(
            "single-file CHD export does not support {} sources yet",
            inputs.partition_table.type_name(),
        );
    }

    // compress_chd writes "<base>.chd" — strip the extension from the
    // user's destination so the final filename matches what they asked
    // for. (e.g. ~/Desktop/MyDisk.chd → output_base = ~/Desktop/MyDisk.)
    let output_base = inputs.dest_path.with_extension("");

    let has_resize = inputs
        .resize_targets
        .map(|t| {
            t.iter().any(|(idx, new)| {
                inputs
                    .partitions
                    .iter()
                    .find(|p| p.index == *idx)
                    .map(|p| p.size_bytes != *new)
                    .unwrap_or(false)
            })
        })
        .unwrap_or(false);

    // No-resize path: stream source -> compress_chd directly. Works for
    // raw images (`wrap_image_reader` returns a BufReader) and for `.chd`
    // sources (`wrap_image_reader` returns a ChdReader-backed stream).
    // No scratch file required.
    if !has_resize {
        log_cb("Re-exporting whole disk to CHD (no resize)...");
        let probe = File::open(inputs.source_path)
            .with_context(|| format!("failed to open {}", inputs.source_path.display()))?;
        let probe_path = inputs.source_path.to_path_buf();
        let fmt = crate::rbformats::detect_image_format_with_path(probe, Some(&probe_path))?;
        let file2 = File::open(inputs.source_path)?;
        let (mut reader, source_data_size) = crate::rbformats::wrap_image_reader(file2, fmt)?;

        let mut p_cb = |n: u64| progress_cb(n);
        let c_cb = || cancel_check();
        let mut l_cb = |s: &str| log_cb(s);
        let _written = if inputs.is_dvd {
            compress_chd_dvd(
                &mut reader,
                &output_base,
                source_data_size,
                inputs.chd_options.clone(),
                &mut p_cb,
                &c_cb,
                &mut l_cb,
            )?
        } else {
            compress_chd(
                &mut reader,
                &output_base,
                source_data_size,
                inputs.chd_options.clone(),
                &mut p_cb,
                &c_cb,
                &mut l_cb,
            )?
        };
        return Ok(());
    }

    // Resize path: build a real `&File` over the source bytes (decompress
    // CHD sources to a temp .img next to the destination first), then
    // hand off to `run_via_staging`.
    log_cb("Re-exporting whole disk to CHD with resize plan...");
    let dest_dir = inputs.dest_path.parent().unwrap_or(Path::new("."));
    // Any container is decoded, not just CHD: sector 0 came through a decoder too (BKP-004).
    let probe = File::open(inputs.source_path)
        .with_context(|| format!("failed to open {}", inputs.source_path.display()))?;
    let fmt = crate::rbformats::detect_image_format_with_path(probe, Some(inputs.source_path))?;
    let temp_decompressed = if !matches!(fmt, crate::rbformats::ImageFormat::Raw) {
        let path = dest_dir.join(format!(".rusty-backup-export-{}.img", std::process::id(),));
        log_cb(&format!("Decoding source image to {}...", path.display()));
        let file = File::open(inputs.source_path)?;
        let (mut reader, _) = crate::rbformats::wrap_image_reader(file, fmt)?;
        decode_to_file(&mut reader, &path, cancel_check)
            .with_context(|| format!("failed to decode the source to {}", path.display()))?;
        Some(path)
    } else {
        None
    };
    // RAII guard so the temp .img is always cleaned up.
    struct TempFileGuard(Option<std::path::PathBuf>);
    impl Drop for TempFileGuard {
        fn drop(&mut self) {
            if let Some(p) = self.0.take() {
                let _ = std::fs::remove_file(&p);
            }
        }
    }
    let _guard = TempFileGuard(temp_decompressed.clone());

    let working_path = temp_decompressed.as_deref().unwrap_or(inputs.source_path);
    let source_file = File::open(working_path)
        .with_context(|| format!("failed to open {}", working_path.display()))?;
    let source_size = source_file.metadata()?.len();

    let run_inputs = SingleFileChdInputs {
        keep_swap: true,
        source_file: &source_file,
        source_size,
        source_partition_table_bytes: inputs.source_partition_table_bytes,
        partition_table: inputs.partition_table,
        partitions: inputs.partitions,
        partition_filter: None,
        sector_by_sector: false,
        chd_options: inputs.chd_options.clone(),
        is_dvd: inputs.is_dvd,
        output_base: &output_base,
        resize_targets: inputs.resize_targets,
        // Re-export path: no shrink-to-minimum clone — partitions are resized
        // in place by `resize_filesystem_for` as before.
        hfsplus_clone_targets: None,
        alignment_sectors: inputs.alignment_sectors,
        // The export path doesn't write metadata.json, so the only effect
        // of `checksum_type` here is the per-partition checksum log line
        // emitted during the post-write pass. SHA-256 is the historical
        // default — keep it.
        checksum_type: super::ChecksumType::Sha256,
    };

    // `run_via_staging` returns post-write metadata; we don't need it
    // here — the caller writes no metadata.json on the export path.
    // No defrag-log sink: the inspect-tab export view doesn't surface
    // catalog-walk ticks separately from its own progress text.
    let _ = run_via_staging(
        run_inputs,
        progress_cb,
        cancel_check,
        log_cb,
        &mut |_, _| {},
        &mut |_| {},
        None,
    )?;
    Ok(())
}

/// Stream a decoded image into a fresh raw `.img` at `dest`, for the resize path's raw `File`.
fn decode_to_file(
    reader: &mut impl Read,
    dest: &Path,
    cancel_check: &dyn Fn() -> bool,
) -> Result<()> {
    let mut out = File::create(dest)?;
    let mut buf = vec![0u8; 1024 * 1024];
    loop {
        if cancel_check() {
            anyhow::bail!("operation cancelled");
        }
        let n = reader.read(&mut buf)?;
        if n == 0 {
            break;
        }
        out.write_all(&buf[..n])?;
    }
    out.flush()?;
    Ok(())
}

/// Build a per-partition resize plan from `inputs.resize_targets`. Returns
/// `Ok(None)` when no resize is requested, or when every requested target
/// matches the source size (i.e. a no-op the streaming path can serve
/// faster). Returns `Ok(Some(plans))` when at least one partition would
/// move or change size.
pub fn build_resize_plans(
    inputs: &SingleFileChdInputs<'_>,
) -> Result<Option<Vec<PartitionResizePlan>>> {
    // Whenever any partition is flagged for HFS+ defrag-clone we MUST take
    // the temp-file branch — the streaming path can't run the clone pipeline
    // — so force a plan even when `resize_targets` is None / a no-op set.
    let has_clone_targets = inputs
        .hfsplus_clone_targets
        .map(|t| !t.is_empty())
        .unwrap_or(false);
    let targets = match inputs.resize_targets {
        Some(t) if !t.is_empty() => t,
        _ if has_clone_targets => &[][..],
        _ => return Ok(None),
    };

    // Filter out no-op entries up front: any target equal to its source
    // size adds no work, and we don't want to drag every partition into
    // the temp-file branch when the user accepted "Original" for all.
    let mut effective: Vec<(usize, u64)> = Vec::new();
    for (idx, new_size) in targets {
        if let Some(part) = inputs.partitions.iter().find(|p| p.index == *idx) {
            if part.size_bytes != *new_size {
                effective.push((*idx, *new_size));
            }
        }
    }
    if effective.is_empty() && !has_clone_targets {
        return Ok(None);
    }
    // The plan covers primaries only, so a staged copy left logicals as zeros (BKP-001).
    if inputs.partitions.iter().any(|p| p.is_logical) {
        anyhow::bail!(
            "a resized single-file CHD can't carry logical partitions yet; \
             back up at the original sizes, or to Zstd per partition, to keep them"
        );
    }

    // Excluded partitions (skipped via filter) keep their original size in
    // the plan: their on-disk region is zero-filled by the temp-file path
    // but the partition table entry must still cover the same LBAs so
    // restore can find them later.
    let plans = compute_resize_plan(
        inputs.partitions,
        &effective,
        inputs.alignment_sectors,
        inputs.source_size,
    )
    .context("failed to compute single-file CHD resize plan")?;

    // If alignment + cumulative shifts collapsed everything back to the
    // original layout, drop to the streaming path.
    let any_change = plans
        .iter()
        .any(|p| p.needs_data_move || p.new_size_bytes != p.old_size_bytes);
    if !any_change && !has_clone_targets {
        return Ok(None);
    }
    Ok(Some(plans))
}

/// Convert a resize plan into the `PartitionSizeOverride` shape expected
/// by `patch_mbr_entries` / `Gpt::patch_for_restore` /
/// `Apm::patch_for_restore`. Heads/sectors-per-track stay at 0 because
/// CHS recalculation is the caller's concern when it matters; the
/// single-file-CHD path doesn't currently emit CHS-sensitive layouts.
fn plans_to_overrides(plans: &[PartitionResizePlan]) -> Vec<PartitionSizeOverride> {
    plans
        .iter()
        .map(|p| PartitionSizeOverride {
            index: p.index,
            start_lba: p.old_start_lba,
            original_size: p.old_size_bytes,
            export_size: p.new_size_bytes,
            new_start_lba: if p.needs_data_move {
                Some(p.new_start_lba)
            } else {
                None
            },
            heads: 0,
            sectors_per_track: 0,
        })
        .collect()
}

/// The plans a patcher's adjusted overrides describe: same partitions, the
/// starts and sizes the label was rewritten with.
fn plans_from_overrides(
    plans: &[PartitionResizePlan],
    overrides: &[PartitionSizeOverride],
) -> Vec<PartitionResizePlan> {
    plans
        .iter()
        .map(|p| {
            let Some(o) = overrides.iter().find(|o| o.index == p.index) else {
                return p.clone();
            };
            let new_start_lba = o.effective_start_lba();
            PartitionResizePlan {
                index: p.index,
                old_start_lba: p.old_start_lba,
                old_size_bytes: p.old_size_bytes,
                new_start_lba,
                new_size_bytes: o.export_size,
                needs_data_move: new_start_lba != p.old_start_lba,
                move_delta_bytes: new_start_lba as i64 * 512 - p.old_start_lba as i64 * 512,
            }
        })
        .collect()
}

/// Compute the shrunken disk envelope for a resize-active backup. The
/// envelope is the byte just past the last partition's new extent, rounded
/// up to the disk's alignment sector (and with a GPT trailer reservation
/// when applicable), capped at the source size. Pure function — shared
/// between `run_via_staging` (sizes the CHD container after assembly)
/// and `run_backup` (sets the GUI progress total before any bytes flow).
/// Returns `source_size` unchanged for no-op plans.
pub fn compute_resized_envelope(
    plans: &[PartitionResizePlan],
    alignment_sectors: u64,
    source_size: u64,
    partition_table: &PartitionTable,
) -> u64 {
    // No-op plan (every partition kept at its source size + offset) →
    // preserve the source disk size byte-for-byte. This matches the
    // legacy direct-stream path's behaviour: a "no resize" backup
    // produces a CHD whose logical size equals the source. Without
    // this short-circuit, a source with trailing post-partition slack
    // would emit a CHD slightly smaller than the source — surprising
    // for round-trip tooling and harder to test.
    let any_resize = plans
        .iter()
        .any(|p| p.new_size_bytes != p.old_size_bytes || p.new_start_lba != p.old_start_lba);
    // A disk label describes the whole drive, so its image keeps the drive's size.
    if !any_resize || is_verbatim_head_scheme(partition_table) {
        return source_size;
    }
    let alignment_bytes = (alignment_sectors.max(1) * 512).max(512);
    let last_partition_end = plans
        .iter()
        .map(|p| p.new_start_lba * 512 + p.new_size_bytes)
        .max()
        .unwrap_or(source_size);
    let trailer_reserve: u64 = match partition_table {
        PartitionTable::Gpt { .. } => 33 * 512,
        _ => 0,
    };
    let raw_target = last_partition_end.saturating_add(trailer_reserve);
    let aligned_target = raw_target.div_ceil(alignment_bytes) * alignment_bytes;
    aligned_target.min(source_size)
}

/// `io::copy`-style helper that caps total bytes copied at `cap` and
/// polls `cancel_check` between chunks.
fn copy_capped(
    reader: &mut dyn Read,
    writer: &mut File,
    cap: u64,
    cancel_check: &dyn Fn() -> bool,
) -> Result<u64> {
    const CHUNK: usize = 1024 * 1024;
    let mut buf = vec![0u8; CHUNK];
    let mut remaining = cap;
    let mut written = 0u64;
    while remaining > 0 {
        if cancel_check() {
            anyhow::bail!("operation cancelled");
        }
        let want = remaining.min(CHUNK as u64) as usize;
        let n = reader.read(&mut buf[..want])?;
        if n == 0 {
            break;
        }
        writer.write_all(&buf[..n])?;
        remaining -= n as u64;
        written += n as u64;
    }
    Ok(written)
}

/// Type alias for a stream segment: `(offset_in_disk, length, reader)`.
type Segment = (u64, u64, Box<dyn Read + Send>);

/// Shared log sink for defrag progress passed across thread boundaries.
type DefragLogSink = Arc<dyn Fn(&str) + Send + Sync>;

/// Build a `Read` covering one partition's full source extent.
fn build_partition_reader(
    source_file: &File,
    part: &PartitionInfo,
    sector_by_sector: bool,
    keep_swap: bool,
    log_cb: &mut dyn FnMut(&str),
) -> Result<Box<dyn Read + Send>> {
    let part_offset = part.start_lba * 512;
    let part_length = part.size_bytes;

    if !sector_by_sector {
        // Smart mode: pack the FS body at the start of the partition
        // extent and zero-fill the trailing slack. For FAT/NTFS/exFAT
        // this defragments the volume in place (BPB shrinks to the new
        // cluster count, FAT tables track the packed clusters); for
        // HFS/HFS+/ext/btrfs/ProDOS the dispatcher returns the existing
        // layout-preserving stream unchanged. Either way, the returned
        // stream length equals `partition.size_bytes`.
        let clone = source_file
            .try_clone()
            .context("failed to clone source for compact reader")?;
        if let Some((reader, info)) = fs::packed_partition_reader_padded(
            clone,
            part_offset,
            part.partition_type_byte,
            part.partition_type_string.as_deref(),
            keep_swap,
        ) {
            // After padding, the stream must be exactly the partition
            // extent's length; an earlier regression let a packed
            // (un-padded) stream leak through and silently truncated the
            // disk image. Crash early instead.
            debug_assert_eq!(
                info.compacted_size, info.original_size,
                "single-file CHD requires streams sized to the partition extent",
            );
            if info.compacted_size == info.original_size {
                let packed_bytes = info.original_size.saturating_sub(
                    // For FAT/NTFS/exFAT the packed footprint is data_size
                    // (logical FS data); for layout-preserving readers
                    // data_size < compacted_size and the rest is verbatim
                    // free-region bytes. Either case: report the live
                    // footprint, with the slack tail counted as zero-fill.
                    0,
                );
                log_cb(&format!(
                    "  partition-{}: packed-and-padded reader (data {} of {} bytes, tail zero-filled)",
                    part.index, info.data_size, packed_bytes,
                ));
                return Ok(reader);
            }
            log_cb(&format!(
                "  partition-{}: dispatcher returned mis-sized stream; \
                 falling back to raw passthrough",
                part.index,
            ));
        } else {
            log_cb(&format!(
                "  partition-{}: no layout-preserving reader for type 0x{:02X}; \
                 using raw passthrough",
                part.index, part.partition_type_byte,
            ));
        }
    } else {
        log_cb(&format!(
            "  partition-{}: sector-by-sector raw passthrough",
            part.index,
        ));
    }

    // Raw passthrough at the partition's source offset, capped to
    // partition length.
    //
    // A naive `clone.seek(part_offset)` + `BufReader<File>` is unsafe
    // here when more than one raw-passthrough segment is in play: on
    // Unix `try_clone()` uses dup(), and dup'd file descriptors share
    // the seek offset. The next call to `build_partition_reader` would
    // re-seek the shared fd to its own partition's offset, retroactively
    // moving the cursor of every previously-built reader. The
    // `DiskImageStream` would then read partition bodies from the wrong
    // disk locations.
    //
    // `PositionedSegmentReader` sidesteps this by tracking its own
    // logical offset and seeking + reading on every `read()`. The seek
    // is cheap on regular files; on raw devices it's amortised by the
    // 256 KiB+ chunks the CHD encoder pulls.
    let clone = source_file
        .try_clone()
        .context("failed to clone source for raw passthrough")?;
    Ok(Box::new(PositionedSegmentReader {
        file: clone,
        pos: part_offset,
        end: part_offset + part_length,
    }))
}

/// Forward-only reader over a fixed `[start, end)` byte range of a
/// `File`. Re-seeks before each read so that other clones of the same
/// underlying file descriptor (which share the kernel-level offset on
/// Unix) can't shift this reader's position out from under it.
struct PositionedSegmentReader {
    file: File,
    pos: u64,
    end: u64,
}

impl Read for PositionedSegmentReader {
    fn read(&mut self, buf: &mut [u8]) -> std::io::Result<usize> {
        if self.pos >= self.end {
            return Ok(0);
        }
        let want = (self.end - self.pos).min(buf.len() as u64) as usize;
        self.file.seek(SeekFrom::Start(self.pos))?;
        let n = self.file.read(&mut buf[..want])?;
        self.pos += n as u64;
        Ok(n)
    }
}

/// Read the CHD container's own SHA-1 from its header (the value
/// `chdman info` prints). Free — libchdman parses it out of the file
/// metadata without decompressing any hunks.
fn read_container_sha1(chd_path: &Path) -> Result<String> {
    let info = libchdman_rs::Chd::open(
        chd_path
            .to_str()
            .ok_or_else(|| anyhow!("CHD path is not valid UTF-8: {}", chd_path.display()))?,
        false,
        None,
    )
    .map_err(|e| anyhow!("failed to reopen CHD for info: {:?}", e))?
    .info()
    .map_err(|e| anyhow!("failed to read CHD info: {:?}", e))?;
    let sha1_bytes = if info.version >= 4 {
        info.raw_sha1
    } else {
        info.sha1
    };
    Ok(hex_lower(&sha1_bytes))
}

/// Compare the container's SHA-1 with the one recorded (BKP-008); a mismatch warns, since an
/// edit whose metadata refresh failed leaves it stale, and decoding checks each hunk's CRC.
pub fn verify_container(
    backup_folder: &Path,
    metadata: &BackupMetadata,
    log_cb: &mut dyn FnMut(&str),
) -> Result<()> {
    let (Some(name), Some(recorded)) = (&metadata.container, &metadata.container_sha1) else {
        return Ok(());
    };
    let path = backup_folder.join(name);
    let actual = read_container_sha1(&path)?;
    if actual.eq_ignore_ascii_case(recorded) {
        log_cb(&format!("{name}: SHA-1 matches the backup's record"));
    } else {
        log_cb(&format!(
            "Warning: {} has SHA-1 {}, not the {} this backup recorded; it was replaced or \
             edited without a metadata refresh",
            path.display(),
            actual.get(..16).unwrap_or(&actual),
            recorded.get(..16).unwrap_or(recorded)
        ));
    }
    Ok(())
}

/// Rehash every partition's logical-byte range and return the
/// container SHA-1. Decompresses the entire CHD via [`ChdReader`] —
/// expensive on multi-GB volumes — so use only when the bytes can't
/// have been teed during write (currently: post-edit metadata
/// refresh, where the CHD's contents have changed since the last
/// backup).
///
/// `progress_cb` receives the cumulative number of bytes hashed.
fn rehash_partitions_via_decode(
    chd_path: &Path,
    ranges: &mut [ChdPartitionRange],
    checksum_type: super::ChecksumType,
    progress_cb: &mut dyn FnMut(u64),
    log_cb: &mut dyn FnMut(&str),
) -> Result<String> {
    let mut cumulative: u64 = 0;
    let mut delta_cb = |n: u64| {
        cumulative += n;
        progress_cb(cumulative);
    };
    let mut reader = ChdReader::open(chd_path)
        .with_context(|| format!("failed to reopen CHD for rehash: {}", chd_path.display()))?;
    let algo = checksum_type.as_str();
    for range in ranges.iter_mut() {
        reader
            .seek(SeekFrom::Start(range.offset_in_disk))
            .with_context(|| {
                format!(
                    "failed to seek CHD to partition-{} offset {}",
                    range.partition_index, range.offset_in_disk
                )
            })?;
        range.checksum = super::verify::hash_reader_range(
            &mut reader,
            range.length,
            checksum_type,
            &mut delta_cb,
        )
        .with_context(|| {
            format!(
                "failed to read CHD partition-{} payload",
                range.partition_index
            )
        })?;
        log_cb(&format!(
            "  partition-{} {}: {}",
            range.partition_index, algo, range.checksum
        ));
    }
    read_container_sha1(chd_path)
}

/// Refresh `metadata.json` after an in-place edit of a single-file-CHD
/// backup's container. Recomputes every partition's SHA-256 over its
/// recorded `[start_lba * 512, +imaged_size_bytes)` byte range and the
/// container's own SHA-1, then writes the updated metadata back.
///
/// Conservative by design: the chd_edit diff carries no easy-to-inspect
/// hunk map at this layer, so every partition is re-hashed regardless of
/// which one(s) the user touched. For typical backups (a handful of
/// partitions, single-digit GiB each) the second pass is fast.
///
/// Errors out (with the metadata untouched) if the layout isn't
/// `SingleFileChd`, the container is missing, or any byte range overflows
/// the container.
pub fn refresh_metadata_after_edit(
    backup_folder: &Path,
    log_cb: &mut dyn FnMut(&str),
) -> Result<()> {
    let metadata_path = backup_folder.join("metadata.json");
    let data = std::fs::read_to_string(&metadata_path)
        .with_context(|| format!("failed to read {}", metadata_path.display()))?;
    let mut metadata: BackupMetadata = serde_json::from_str(&data)
        .with_context(|| format!("failed to parse {}", metadata_path.display()))?;

    if !matches!(metadata.layout, BackupLayout::SingleFileChd) {
        anyhow::bail!(
            "refresh_metadata_after_edit called on non single-file-chd backup at {}",
            backup_folder.display(),
        );
    }

    let container_name = metadata
        .container
        .as_deref()
        .ok_or_else(|| anyhow!("metadata.container missing for single-file-chd backup"))?;
    let chd_path = backup_folder.join(container_name);

    let mut ranges: Vec<ChdPartitionRange> = metadata
        .partitions
        .iter()
        .map(|p| ChdPartitionRange {
            partition_index: p.index,
            offset_in_disk: p.start_lba.saturating_mul(512),
            length: p.imaged_size_bytes,
            checksum: String::new(),
        })
        .collect();

    log_cb(&format!(
        "Recomputing checksums for {} partition(s) in {}",
        ranges.len(),
        chd_path.display(),
    ));
    // Honor the checksum_type recorded in the backup's metadata; a backup
    // taken with CRC32 stays on CRC32 even after edits.
    let checksum_type = match metadata.checksum_type.as_str() {
        "crc32" => super::ChecksumType::Crc32,
        _ => super::ChecksumType::Sha256,
    };
    let new_sha1 =
        rehash_partitions_via_decode(&chd_path, &mut ranges, checksum_type, &mut |_| {}, log_cb)?;

    for range in &ranges {
        if let Some(part) = metadata
            .partitions
            .iter_mut()
            .find(|p| p.index == range.partition_index)
        {
            part.checksum = range.checksum.clone();
        }
    }
    metadata.container_sha1 = Some(new_sha1);

    let json = serde_json::to_string_pretty(&metadata)?;
    std::fs::write(&metadata_path, json)
        .with_context(|| format!("failed to write {}", metadata_path.display()))?;
    log_cb("metadata.json updated.");
    Ok(())
}

fn hex_lower(b: &[u8]) -> String {
    let mut s = String::with_capacity(b.len() * 2);
    for byte in b {
        s.push_str(&format!("{:02x}", byte));
    }
    s
}

/// Inputs for [`assemble_from_staging`]. Mirrors the shape of
/// [`SingleFileChdInputs`] but reads partition bodies from
/// per-partition zstd files in `staging_dir` instead of from a live
/// source disk. The patched partition table is synthesised in-memory
/// from `partition_table` + `plans`, so the source disk does not need
/// to be re-read here.
pub struct AssembleFromStagingInputs<'a> {
    /// Directory containing one `partition-N.zst` file per partition
    /// listed in `plans`. Each file decompresses to exactly
    /// `plan.new_size_bytes` bytes.
    pub staging_dir: &'a Path,
    /// Per-partition resize plan, one entry per partition to embed in
    /// the output CHD. Drives both the patched-table offsets and the
    /// segment placement.
    pub plans: &'a [PartitionResizePlan],
    /// MBR sector (or GPT pMBR sector) captured by the caller before
    /// the staging phase. Used to seed the patched-table emit step;
    /// for GPT the primary header + entries are rebuilt from
    /// `partition_table` so only the 512-byte pMBR portion is consulted.
    pub source_partition_table_bytes: &'a [u8],
    pub partition_table: &'a PartitionTable,
    /// The same subset staging was given; a partition outside it has no
    /// body file and is emitted as a zero-filled gap.
    pub partition_filter: Option<&'a [usize]>,
    pub partitions: &'a [PartitionInfo],
    /// Source disk size in bytes. Used as the upper bound for
    /// [`compute_resized_envelope`].
    pub source_size: u64,
    /// `<folder>/<stem>` base. `compress_chd` appends `.chd`.
    pub output_base: &'a Path,
    pub chd_options: Option<ChdOptions>,
    pub is_dvd: bool,
    pub alignment_sectors: u64,
    pub checksum_type: super::ChecksumType,
    /// APM only: bytes `[0, first_partition_offset)` from the source disk,
    /// covering the DDR + partition map + any Apple_Driver* partition
    /// bodies. The assembly path overlays patched DDR + entries on top
    /// of this region before emitting the head segment. MBR sources pass
    /// the gap after sector 0 (`backup::mbr_gap`), GPT an empty slice; both
    /// rebuild the table from `source_partition_table_bytes` + `partition_table`.
    pub source_head_region: &'a [u8],
    /// The head already describes `plans` (patched before staging); skip the resize check.
    pub head_is_patched: bool,
}

/// Assemble a single-file CHD by streaming per-partition zstd-compressed
/// bodies from a staging directory into the disk-image stream builder,
/// then through `compress_chd` / `compress_chd_dvd`. No scratch disk
/// image required: the patched partition table is synthesised in-memory
/// and each partition's bytes flow through a zstd decoder directly into
/// the CHD encoder under the back-pressure of the encoder's hunk writes.
///
/// **Status:** MBR, GPT, and APM sources supported. APM callers must
/// pre-populate `source_head_region` with the source's pre-first-partition
/// bytes (DDR + partition map + Apple_Driver* bodies); MBR callers pass
/// the gap after sector 0 (or nothing), GPT callers an empty slice.
pub fn assemble_from_staging(
    inputs: AssembleFromStagingInputs<'_>,
    progress_cb: &mut dyn FnMut(u64),
    cancel_check: &dyn Fn() -> bool,
    log_cb: &mut dyn FnMut(&str),
    checksum_phase_cb: &mut dyn FnMut(u64, u64),
) -> Result<SingleFileChdResult> {
    if !is_supported(inputs.partition_table) {
        anyhow::bail!(
            "assemble_from_staging: {} sources not supported",
            inputs.partition_table.type_name(),
        );
    }
    if matches!(inputs.partition_table, PartitionTable::Apm(_))
        && inputs.source_head_region.is_empty()
    {
        anyhow::bail!(
            "assemble_from_staging: APM source requires source_head_region - \
             caller did not populate it"
        );
    }
    // A disk label that stands ahead of the first partition IS the head region;
    // assembling without it would drop it and still produce a plausible CHD.
    if is_verbatim_head_scheme(inputs.partition_table)
        && inputs.source_head_region.is_empty()
        && inputs.partitions.iter().all(|p| p.byte_offset() > 0)
    {
        anyhow::bail!(
            "assemble_from_staging: {} source requires source_head_region - \
             caller did not populate it",
            inputs.partition_table.type_name(),
        );
    }
    if inputs.plans.is_empty() {
        anyhow::bail!("assemble_from_staging: empty resize plan");
    }

    let overrides = plans_to_overrides(inputs.plans);
    let target_size = compute_resized_envelope(
        inputs.plans,
        inputs.alignment_sectors,
        inputs.source_size,
        inputs.partition_table,
    );
    log_cb(&format!(
        "Assembling single-file CHD from staging dir {} (logical {} bytes, {} partition(s))",
        inputs.staging_dir.display(),
        target_size,
        inputs.plans.len(),
    ));

    let (head_segments, backup_tail) = build_patched_head_segments(
        inputs.source_partition_table_bytes,
        inputs.source_head_region,
        inputs.partition_table,
        inputs.partitions,
        &overrides,
        target_size,
        inputs.head_is_patched,
        log_cb,
    )?;

    let mut builder = DiskImageStreamBuilder::new(target_size);
    let mut partition_ranges: Vec<ChdPartitionRange> = Vec::with_capacity(inputs.plans.len());
    // Per-partition checksum handles. Each entry holds an `Arc<Mutex<>>`
    // shared with a `ChecksumReader` wrapping that partition's segment;
    // once `compress_chd` finishes consuming the stream we finalise
    // them in place. Lets us hash the logical-bytes side as they
    // flow into the CHD encoder, instead of re-reading and
    // decompressing the entire CHD after it's written.
    let mut hash_handles: Vec<(usize, Arc<Mutex<Option<super::verify::RunningHasher>>>)> =
        Vec::with_capacity(inputs.plans.len());

    for (offset, length, reader) in head_segments {
        builder
            .add_segment(offset, length, reader)
            .map_err(|e| anyhow!("disk-image stream rejected head segment at {offset}: {e}"))?;
    }

    for plan in inputs.plans {
        if cancel_check() {
            anyhow::bail!("operation cancelled");
        }
        let part = inputs
            .partitions
            .iter()
            .find(|p| p.index == plan.index)
            .ok_or_else(|| {
                anyhow!(
                    "assemble_from_staging: plan references unknown partition index {}",
                    plan.index,
                )
            })?;
        if part.is_extended_container || part.partition_type_byte == 0xEE {
            // Containers and protective-MBR entries don't have a body
            // file in staging; they live inside the patched table.
            continue;
        }
        // Staging honoured the filter; a filtered-out partition has no body
        // file and is left as a zero-filled gap rather than a missing file.
        if let Some(filter) = inputs.partition_filter {
            if !filter.contains(&part.index) {
                continue;
            }
        }
        let part_offset = plan.new_start_lba * 512;
        let part_length = plan.new_size_bytes;
        let staged = inputs
            .staging_dir
            .join(format!("partition-{}.zst", plan.index));
        let file = File::open(&staged).with_context(|| {
            format!(
                "failed to open staging file {} for partition-{}",
                staged.display(),
                plan.index
            )
        })?;
        // zstd::Decoder requires BufRead; wrap with BufReader for
        // efficient chunked reads. Cap to `part_length` so a
        // miscompressed staging file can't overrun its assigned
        // segment.
        let decoder = crate::rbformats::zstd_compat::decoder(file)
            .with_context(|| format!("failed to open zstd decoder on {}", staged.display(),))?;
        // Tee through a ChecksumReader so the encoder's pull of these
        // bytes also feeds the partition's hasher. After the encode
        // finishes we finalise via `finalize_shared_hasher`.
        let hasher = Arc::new(Mutex::new(Some(super::verify::RunningHasher::new(
            inputs.checksum_type,
        ))));
        let hashed: super::verify::ChecksumReader<std::io::Take<Box<dyn Read + Send>>> =
            super::verify::ChecksumReader::new(decoder.take(part_length), hasher.clone());
        let reader: Box<dyn Read + Send> = Box::new(hashed);
        builder
            .add_segment(part_offset, part_length, reader)
            .map_err(|e| {
                anyhow!(
                    "disk-image stream rejected partition-{} segment at {part_offset}: {e}",
                    plan.index,
                )
            })?;
        partition_ranges.push(ChdPartitionRange {
            partition_index: plan.index,
            offset_in_disk: part_offset,
            length: part_length,
            checksum: String::new(),
        });
        hash_handles.push((plan.index, hasher));
    }

    if let Some((offset, length, reader)) = backup_tail {
        builder
            .add_segment(offset, length, reader)
            .map_err(|e| anyhow!("disk-image stream rejected backup-GPT tail segment: {e}"))?;
    }

    let mut stream = builder.build();
    let logical_size = stream.total_length();

    let mut chd_progress_cb = |n: u64| progress_cb(n);
    let mut chd_log_cb = |s: &str| log_cb(s);
    let chd_cancel_check = || cancel_check();

    let written_files = if inputs.is_dvd {
        compress_chd_dvd(
            &mut stream,
            inputs.output_base,
            logical_size,
            inputs.chd_options.clone(),
            &mut chd_progress_cb,
            &chd_cancel_check,
            &mut chd_log_cb,
        )?
    } else {
        compress_chd(
            &mut stream,
            inputs.output_base,
            logical_size,
            inputs.chd_options.clone(),
            &mut chd_progress_cb,
            &chd_cancel_check,
            &mut chd_log_cb,
        )?
    };

    let container_filename = written_files
        .into_iter()
        .next()
        .ok_or_else(|| anyhow!("compress_chd returned no output filename"))?;

    let chd_path = inputs
        .output_base
        .parent()
        .unwrap_or_else(|| Path::new("."))
        .join(&container_filename);

    // Tee-on-input means every partition's bytes were already hashed
    // as the encoder pulled them through the stream. Finalise each
    // shared hasher and record its digest. Two notes:
    //
    //  - We do NOT re-read the CHD here. The previous implementation
    //    decompressed the entire image via ChdReader and rehashed each
    //    partition's range — a ~13 min penalty on a 55 GiB backup.
    //  - The checksum_phase_cb is still fired with (total, total) so
    //    the GUI's progress bar lands at 100% on this phase boundary
    //    instead of hanging at the previous bar's value.
    let checksum_total: u64 = partition_ranges.iter().map(|r| r.length).sum();
    checksum_phase_cb(0, checksum_total);
    let algo_label = inputs.checksum_type.as_str();
    for (idx, hasher) in hash_handles.iter() {
        let digest = super::verify::finalize_shared_hasher(hasher);
        if let Some(range) = partition_ranges
            .iter_mut()
            .find(|r| r.partition_index == *idx)
        {
            range.checksum = digest.clone();
        }
        log_cb(&format!("  partition-{idx} {algo_label}: {digest}"));
    }
    checksum_phase_cb(checksum_total, checksum_total);

    let container_sha1 = read_container_sha1(&chd_path)?;

    Ok(SingleFileChdResult {
        container_filename,
        container_logical_size: logical_size,
        container_sha1,
        partition_ranges,
    })
}

/// Read the APM head region — bytes `[0, first_user_partition_offset)`
/// — from the source disk into a `Vec<u8>`. Eager-read (vs handing the
/// assembler a `File` clone) sidesteps the dup-shared-offset hazard
/// the partition loop's clones would otherwise create.
fn read_apm_head_region(
    source_file: &File,
    partitions: &[PartitionInfo],
    source_size: u64,
) -> Result<Vec<u8>> {
    let head_end = partitions
        .iter()
        .filter(|p| {
            !matches!(
                p.partition_type_string.as_deref(),
                Some("Apple_partition_map")
            )
        })
        .map(|p| p.start_lba * 512)
        .min()
        .unwrap_or(64 * 512)
        .min(source_size);
    if head_end == 0 {
        anyhow::bail!("APM head region computed as 0 bytes - partition table looks empty");
    }
    let mut clone = source_file
        .try_clone()
        .context("clone source for APM head region")?;
    clone
        .seek(SeekFrom::Start(0))
        .context("seek to APM head region")?;
    let mut buf = vec![0u8; head_buffer_len(head_end)?];
    clone.read_exact(&mut buf).context("read APM head region")?;
    Ok(buf)
}

/// A head region is held in memory, so one sized by a far-off first partition is refused (BKP-007).
fn head_buffer_len(head_end: u64) -> Result<usize> {
    const MAX: u64 = 256 << 20;
    if head_end > MAX {
        anyhow::bail!(
            "the first partition starts {} into the disk; a head region past {} MiB is not supported",
            disk_core::display::format_size(head_end),
            MAX >> 20
        );
    }
    Ok(head_end as usize)
}

/// Sun / NeXT: every byte before the first slice, verbatim. That is the disk
/// label plus whatever boot blocks and front porch sit with it. Empty when a
/// slice starts at LBA 0 — a SunOS root slice contains the label itself.
fn read_label_head_region(
    source_file: &File,
    partitions: &[PartitionInfo],
    source_size: u64,
) -> Result<Vec<u8>> {
    let head_end = partitions
        .iter()
        .map(|p| p.byte_offset())
        .min()
        .unwrap_or(0)
        .min(source_size);
    if head_end == 0 {
        return Ok(Vec::new());
    }
    let mut clone = source_file
        .try_clone()
        .context("clone source for disk-label head region")?;
    clone
        .seek(SeekFrom::Start(0))
        .context("seek to disk-label head region")?;
    let mut buf = vec![0u8; head_buffer_len(head_end)?];
    clone
        .read_exact(&mut buf)
        .context("read disk-label head region")?;
    Ok(buf)
}

/// MBR: the sectors after the MBR up to the first partition, so GRUB's
/// core.img or a DDO reach the CHD instead of being zero-filled.
fn read_mbr_gap_region(
    source_file: &File,
    partitions: &[PartitionInfo],
) -> Result<Option<Vec<u8>>> {
    let sectors = crate::backup::mbr_gap::gap_sectors_before_first_partition(partitions);
    let mut clone = source_file
        .try_clone()
        .context("clone source for MBR gap region")?;
    crate::backup::mbr_gap::read_gap(&mut clone, sectors)
}

/// `Read` adapter that produces exactly `target_len` bytes from `inner`,
/// truncating an over-long source or zero-padding a short one. Used by
/// the staging path to make each per-partition zstd file decompress to
/// exactly the partition's plan'd `new_size_bytes`, regardless of
/// whether the underlying compact reader emitted a slightly shorter
/// stream.
struct TakeOrPad<R: Read> {
    inner: R,
    remaining: u64,
    inner_done: bool,
}

impl<R: Read> TakeOrPad<R> {
    fn new(inner: R, target_len: u64) -> Self {
        Self {
            inner,
            remaining: target_len,
            inner_done: false,
        }
    }
}

impl<R: Read> Read for TakeOrPad<R> {
    fn read(&mut self, buf: &mut [u8]) -> std::io::Result<usize> {
        if self.remaining == 0 {
            return Ok(0);
        }
        let cap = self.remaining.min(buf.len() as u64) as usize;
        if !self.inner_done {
            let n = self.inner.read(&mut buf[..cap])?;
            if n > 0 {
                self.remaining -= n as u64;
                return Ok(n);
            }
            self.inner_done = true;
        }
        // Inner finished — zero-pad to target.
        for b in buf[..cap].iter_mut() {
            *b = 0;
        }
        self.remaining -= cap as u64;
        Ok(cap)
    }
}

/// Pre-flight check: returns `None` when [`run_via_staging`] can handle
/// the given inputs, otherwise `Some(reason)` describing why. Today
/// every supported partition-table shape passes (so the function
/// always returns `None`), but it's kept as an extension point: if a
/// future filesystem surfaces a shape the staging path can't handle,
/// add a gate here and the caller can fall back to a per-shape
/// alternative.
///
/// Kept in sync with the bail-outs at the top of [`run_via_staging`] —
/// new staging-path gates land here too.
pub fn staging_path_unsupported_reason(inputs: &SingleFileChdInputs<'_>) -> Option<&'static str> {
    if !is_supported(inputs.partition_table) {
        return Some("partition table type not supported");
    }
    if inputs.is_dvd {
        // DVD-profile CHDs (optical media) are produced by the optical
        // tab's own pipeline. The single-file-CHD staging path is for
        // hard-disk backups only.
        return Some("DVD profile handled by the optical tab");
    }
    // All resize shapes the staging path knows about are now supported:
    //   - No size change: read source bytes at old offset, write at new.
    //   - HFS+ clone target: defrag-clone pipeline emits to target size.
    //   - Non-clone size change: materialise partition to a .raw temp,
    //     run resize_filesystem_for + patch_hidden_sectors_for, zstd-stage.
    // The function is kept so we can re-add a guard if a future
    // filesystem surfaces a shape this path can't handle.
    None
}

/// Two-phase CHD backup: stage each partition into its own zstd file
/// under a temp staging dir, then call [`assemble_from_staging`] to fold
/// the staging files into a single `.chd`. The only CHD backup entry
/// point used in production.
///
/// Handles every supported partition shape: raw / compact-reader
/// passthrough, HFS+ defrag-clone (flat and wrapped) driven by a
/// producer thread, per-partition FS-level resize via a per-partition
/// `.raw` temp file (FAT/NTFS/exFAT). MBR / GPT / APM tables all
/// supported; APM sources eagerly capture the source head region
/// (DDR + partition map + driver bodies) so the assembler can overlay
/// patched DDR + entries on top.
///
/// The staging dir lives next to `inputs.output_base` so it shares a
/// filesystem with the destination; sparse semantics carry over for
/// zstd's zero-block runs. Cleaned up on success and on every error
/// via the RAII guard.
pub fn run_via_staging(
    inputs: SingleFileChdInputs<'_>,
    progress_cb: &mut dyn FnMut(u64),
    cancel_check: &dyn Fn() -> bool,
    log_cb: &mut dyn FnMut(&str),
    checksum_phase_cb: &mut dyn FnMut(u64, u64),
    phase_cb: &mut dyn FnMut(&str),
    defrag_log_sink: Option<DefragLogSink>,
) -> Result<SingleFileChdResult> {
    if !is_supported(inputs.partition_table) {
        anyhow::bail!(
            "run_via_staging: {} sources not supported",
            inputs.partition_table.type_name(),
        );
    }
    let mut plans = match build_resize_plans(&inputs)? {
        Some(p) => p,
        None => synthesize_noop_plans(inputs.partitions),
    };

    // Staging dir lives next to the output. `tempfile::TempDir` removes
    // the directory on drop, so a bail-out mid-staging cleans up.
    let staging_parent = inputs
        .output_base
        .parent()
        .unwrap_or_else(|| Path::new("."))
        .to_path_buf();
    let staging = tempfile::Builder::new()
        .prefix(".rb-chd-staging-")
        .tempdir_in(&staging_parent)
        .with_context(|| {
            format!(
                "failed to create staging dir in {}",
                staging_parent.display()
            )
        })?;
    log_cb(&format!(
        "Staging per-partition zstd bodies in {}",
        staging.path().display()
    ));

    // For APM sources, capture the source head region eagerly before
    // any partition reads touch the source file. The head covers the
    // DDR + partition map + any Apple_Driver* partition bodies and
    // must reach the assembler intact so patched DDR + entries can be
    // overlaid on top of it.
    let mut source_head_region = if matches!(inputs.partition_table, PartitionTable::Apm(_)) {
        Some(read_apm_head_region(
            inputs.source_file,
            inputs.partitions,
            inputs.source_size,
        )?)
    } else if matches!(inputs.partition_table, PartitionTable::Mbr(_)) {
        read_mbr_gap_region(inputs.source_file, inputs.partitions)?
    } else if is_verbatim_head_scheme(inputs.partition_table) {
        let head =
            read_label_head_region(inputs.source_file, inputs.partitions, inputs.source_size)?;
        verify_head_covers_label(inputs.partition_table, head.len() as u64)?;
        Some(head)
    } else {
        None
    };

    // A verbatim head that has to describe a resize is rewritten now, before
    // staging, so the bodies are staged to the layout the label will carry.
    let mut head_is_patched = false;
    let any_resize = plans
        .iter()
        .any(|p| p.needs_data_move || p.new_size_bytes != p.old_size_bytes);
    if any_resize && is_verbatim_head_scheme(inputs.partition_table) {
        for plan in &plans {
            if plan.new_size_bytes == plan.old_size_bytes {
                continue;
            }
            let Some(part) = inputs.partitions.iter().find(|p| p.index == plan.index) else {
                continue;
            };
            let mut probe = inputs
                .source_file
                .try_clone()
                .context("clone source for the resize probe")?;
            if let crate::fs::InPlaceResize::Unsupported(name) = crate::fs::in_place_resize_support(
                &mut probe,
                part.byte_offset(),
                part.partition_type_string.as_deref(),
            ) {
                anyhow::bail!(
                    "partition-{} holds {name}, which cannot be resized in place",
                    part.index
                );
            }
        }
        let head = source_head_region.clone().unwrap_or_default();
        let overrides = plans_to_overrides(&plans);
        let patched = crate::partition::restore_patch::patch_head_for_restore(
            inputs.partition_table.type_name(),
            &head,
            &overrides,
            inputs.source_size,
            log_cb,
        )?;
        plans = plans_from_overrides(&plans, &patched.overrides);
        source_head_region = Some(patched.head);
        head_is_patched = true;
    }

    // Phase 1: stage each partition's body as zstd.
    stage_partitions_to_zst(
        &inputs,
        &plans,
        staging.path(),
        progress_cb,
        cancel_check,
        log_cb,
        phase_cb,
        defrag_log_sink.as_ref(),
    )?;

    // Phase 2: assemble the staged files into the final CHD.
    let head_region_slice: &[u8] = source_head_region.as_deref().unwrap_or(&[]);
    let assemble_inputs = AssembleFromStagingInputs {
        staging_dir: staging.path(),
        plans: &plans,
        source_partition_table_bytes: inputs.source_partition_table_bytes,
        partition_table: inputs.partition_table,
        partition_filter: inputs.partition_filter,
        partitions: inputs.partitions,
        source_size: inputs.source_size,
        output_base: inputs.output_base,
        chd_options: inputs.chd_options.clone(),
        is_dvd: inputs.is_dvd,
        alignment_sectors: inputs.alignment_sectors,
        checksum_type: inputs.checksum_type,
        source_head_region: head_region_slice,
        head_is_patched,
    };
    phase_cb("Assembling CHD container from staged partitions");
    let result = assemble_from_staging(
        assemble_inputs,
        progress_cb,
        cancel_check,
        log_cb,
        checksum_phase_cb,
    )?;

    // staging.drop() removes the staging dir + all partition-N.zst files
    drop(staging);
    Ok(result)
}

/// Build a "no resize" plan that mirrors each partition's current
/// offset and size. Used by [`run_via_staging`] when the caller passes
/// no `resize_targets`.
fn synthesize_noop_plans(partitions: &[PartitionInfo]) -> Vec<PartitionResizePlan> {
    partitions
        .iter()
        .filter(|p| !p.is_extended_container && p.partition_type_byte != 0xEE)
        .map(|p| PartitionResizePlan {
            index: p.index,
            old_start_lba: p.start_lba,
            old_size_bytes: p.size_bytes,
            new_start_lba: p.start_lba,
            new_size_bytes: p.size_bytes,
            needs_data_move: false,
            move_delta_bytes: 0,
        })
        .collect()
}

/// Phase 1 of the staging path: write one `partition-N.zst` per
/// partition into `staging_dir`. Each file decompresses to exactly
/// `plan.new_size_bytes` bytes (truncated or zero-padded as needed)
/// so [`assemble_from_staging`] can wire them up as fixed-length
/// segments.
#[allow(clippy::too_many_arguments)] // staging needs reader, partitions, sizes, callbacks
fn stage_partitions_to_zst(
    inputs: &SingleFileChdInputs<'_>,
    plans: &[PartitionResizePlan],
    staging_dir: &Path,
    progress_cb: &mut dyn FnMut(u64),
    cancel_check: &dyn Fn() -> bool,
    log_cb: &mut dyn FnMut(&str),
    phase_cb: &mut dyn FnMut(&str),
    defrag_log_sink: Option<&DefragLogSink>,
) -> Result<()> {
    let total_target: u64 = plans.iter().map(|p| p.new_size_bytes).sum();
    let mut bytes_done: u64 = 0;
    let staged_count = plans
        .iter()
        .filter(|p| {
            inputs
                .partitions
                .iter()
                .find(|x| x.index == p.index)
                .map(|x| !x.is_extended_container && x.partition_type_byte != 0xEE)
                .unwrap_or(false)
                && inputs
                    .partition_filter
                    .map(|f| f.contains(&p.index))
                    .unwrap_or(true)
        })
        .count();
    let mut stage_idx: usize = 0;

    for plan in plans {
        if cancel_check() {
            anyhow::bail!("operation cancelled");
        }
        let part = inputs
            .partitions
            .iter()
            .find(|p| p.index == plan.index)
            .ok_or_else(|| {
                anyhow!(
                    "stage_partitions: plan references unknown partition index {}",
                    plan.index,
                )
            })?;
        if part.is_extended_container || part.partition_type_byte == 0xEE {
            continue;
        }
        if let Some(filter) = inputs.partition_filter {
            if !filter.contains(&part.index) {
                continue;
            }
        }

        let target_len = plan.new_size_bytes;
        let stage_base = staging_dir.join(format!("partition-{}", plan.index));

        // HFS+ defrag-clone branch: drive the source's defragmenter on
        // a producer thread, pipe its bytes into compress_partition
        // (zstd). The clone pipeline is sized to `target_len`, so the
        // resulting staging file decompresses to exactly that length
        // and TakeOrPad is unnecessary. Otherwise: raw / compact reader
        // via build_partition_reader + TakeOrPad to guarantee length.
        let clone_entry = inputs
            .hfsplus_clone_targets
            .and_then(|t| t.iter().find(|(idx, _, _)| *idx == plan.index).copied());

        let base_for_progress = bytes_done;
        stage_idx += 1;
        if let Some((_, clone_target, shape)) = clone_entry {
            if clone_target != target_len {
                anyhow::bail!(
                    "stage_partitions: HFS+ clone target {} != plan new_size {} \
                     for partition-{}",
                    clone_target,
                    target_len,
                    plan.index,
                );
            }
            let shape_label = match shape {
                fs::DefragCloneShape::Flat => "flat HFS+",
                fs::DefragCloneShape::Wrapped => "wrapped HFS+",
                fs::DefragCloneShape::Pfs3 => "PFS3 (Amiga)",
                fs::DefragCloneShape::Exfat => "exFAT",
                fs::DefragCloneShape::Ntfs => "NTFS",
            };
            phase_cb(&format!(
                "Staging partition-{} ({} of {}): analyzing {} catalog (may take minutes)...",
                plan.index, stage_idx, staged_count, shape_label,
            ));
            log_cb(&format!(
                "  staging partition-{} (HFS+ defrag-clone, {}) -> {}.zst ({} bytes)",
                plan.index,
                shape_label,
                stage_base.display(),
                target_len,
            ));

            let part_offset = part.start_lba * 512;
            let part_size = part.size_bytes;
            let plan_index: usize = plan.index;
            let producer_clone = inputs
                .source_file
                .try_clone()
                .context("clone source for HFS+ defrag-clone producer")?;
            let (mut writer, mut reader) = super::channel_pipe();

            // Install the same [defrag-build] progress sink the main
            // backup thread has — without it the catalog-walk ticks
            // only reach stderr and the GUI log goes silent for
            // minutes during build_target_metadata.
            let producer_sink: Option<DefragLogSink> = defrag_log_sink.cloned();
            let producer =
                std::thread::spawn(move || -> Result<fs_mac::hfsplus_defrag::DefragReport> {
                    // Defensive: clear the thread-local on the way out
                    // regardless of how this thread exits, so a future
                    // OS-thread reuse can't inherit our sink.
                    struct ClearSinkOnDrop;
                    impl Drop for ClearSinkOnDrop {
                        fn drop(&mut self) {
                            fs_mac::hfsplus_defrag::set_progress_sink(None);
                        }
                    }
                    let _sink_guard = ClearSinkOnDrop;
                    let sink_for_clone = producer_sink.clone();
                    if let Some(sink) = producer_sink {
                        let sink_for_install = sink.clone();
                        fs_mac::hfsplus_defrag::set_progress_sink(Some(Box::new(
                            move |msg: &str| sink_for_install(msg),
                        )));
                    }
                    match shape {
                        fs::DefragCloneShape::Pfs3 => {
                            let br = std::io::BufReader::new(producer_clone);
                            let mut pfs = fs_amiga::pfs3::Pfs3Filesystem::open(br, part_offset)
                                .context("open source PFS3 for defrag-clone")?;
                            let sink_for_log = sink_for_clone.clone();
                            let mut clone_log = |s: &str| {
                                if let Some(sink) = &sink_for_log {
                                    sink(s);
                                }
                            };
                            let mut clone_progress = |_emitted: u64| {};
                            let pr = fs_amiga::pfs3_clone::stream_defragmented_pfs3(
                                &mut pfs,
                                target_len,
                                &mut writer,
                                &mut clone_log,
                                &mut clone_progress,
                            )
                            .context("stream_defragmented_pfs3")?;
                            for w in &pr.warnings {
                                clone_log(&format!("Warning: PFS3 clone: {w}"));
                            }
                            Ok(fs_mac::hfsplus_defrag::DefragReport {
                                files_copied: pr.files_copied,
                                dirs_copied: pr.dirs_copied,
                                data_bytes_copied: pr.bytes_copied,
                                rsrc_bytes_copied: 0,
                                xattrs_copied: 0,
                                hardlinks_copied: pr.hardlinks_copied,
                                dir_hardlinks_copied: 0,
                                bytes_emitted: target_len,
                            })
                        }
                        fs::DefragCloneShape::Exfat => {
                            let br = std::io::BufReader::new(producer_clone);
                            let mut ex = fs_pc::exfat::ExfatFilesystem::open(br, part_offset)
                                .context("open source exFAT for defrag-clone")?;
                            let sink_for_log = sink_for_clone.clone();
                            let mut clone_log = |s: &str| {
                                if let Some(sink) = &sink_for_log {
                                    sink(s);
                                }
                            };
                            let mut clone_progress = |_emitted: u64| {};
                            let pr = fs_pc::exfat_clone::stream_defragmented_exfat(
                                &mut ex,
                                target_len,
                                &mut writer,
                                &mut clone_log,
                                &mut clone_progress,
                            )
                            .context("stream_defragmented_exfat")?;
                            for w in &pr.warnings {
                                clone_log(&format!("Warning: exFAT clone: {w}"));
                            }
                            Ok(fs_mac::hfsplus_defrag::DefragReport {
                                files_copied: pr.files_copied,
                                dirs_copied: pr.dirs_copied,
                                data_bytes_copied: pr.bytes_copied,
                                rsrc_bytes_copied: 0,
                                xattrs_copied: 0,
                                hardlinks_copied: 0,
                                dir_hardlinks_copied: 0,
                                bytes_emitted: target_len,
                            })
                        }
                        fs::DefragCloneShape::Ntfs => {
                            let br = std::io::BufReader::new(producer_clone);
                            let mut nt = fs_pc::ntfs::NtfsFilesystem::open(br, part_offset)
                                .context("open source NTFS for defrag-clone")?;
                            let sink_for_log = sink_for_clone.clone();
                            let mut clone_log = |s: &str| {
                                if let Some(sink) = &sink_for_log {
                                    sink(s);
                                }
                            };
                            let mut clone_progress = |_emitted: u64| {};
                            let pr = fs_pc::ntfs_clone::stream_defragmented_ntfs(
                                &mut nt,
                                target_len,
                                &mut writer,
                                &mut clone_log,
                                &mut clone_progress,
                            )
                            .context("stream_defragmented_ntfs")?;
                            for w in &pr.warnings {
                                clone_log(&format!("Warning: NTFS clone: {w}"));
                            }
                            Ok(fs_mac::hfsplus_defrag::DefragReport {
                                files_copied: pr.files_copied,
                                dirs_copied: pr.dirs_copied,
                                data_bytes_copied: pr.bytes_copied,
                                rsrc_bytes_copied: 0,
                                xattrs_copied: 0,
                                hardlinks_copied: 0,
                                dir_hardlinks_copied: 0,
                                bytes_emitted: target_len,
                            })
                        }
                        fs::DefragCloneShape::Flat => {
                            let br = std::io::BufReader::new(producer_clone);
                            let mut hfs = fs_mac::hfsplus::HfsPlusFilesystem::open(br, part_offset)
                                .context("open source HFS+ for defrag-clone")?;
                            fs_mac::hfsplus_defrag::stream_defragmented_hfsplus(
                                &mut hfs,
                                target_len,
                                &mut writer,
                                None,
                            )
                            .context("stream_defragmented_hfsplus")
                        }
                        fs::DefragCloneShape::Wrapped => {
                            // Detect the wrapper via positioned I/O so the
                            // shared-fd offset on this thread's dup'd
                            // source clone can't be clobbered by another
                            // partition's producer thread mid-detect.
                            let info = fs_mac::hfsplus_wrapper_clone::detect_wrapped_hfsplus_at(
                                &producer_clone,
                                part_offset,
                                part_size,
                            )
                            .ok_or_else(|| {
                                anyhow!(
                                    "wrapped HFS+ detection failed for partition-{}",
                                    plan_index,
                                )
                            })?;
                            let mut br = std::io::BufReader::new(producer_clone);
                            let outer_overhead = (info.al_block_start_sector as u64) * 512
                                + (info.embed_start_block as u64) * (info.al_block_size as u64)
                                + 1024;
                            let inner_target = target_len.saturating_sub(outer_overhead);
                            let cplan = fs_mac::hfsplus_wrapper_clone::plan_wrapped_clone(
                                &info,
                                inner_target,
                            )
                            .map_err(|e| anyhow!("{e}"))?;
                            if cplan.new_partition_size != target_len {
                                anyhow::bail!(
                                    "wrapped HFS+ partition-{}: planned size {} \
                                     disagrees with target {} \
                                     (info: al_block_size={}, al_block_start_sector={}, \
                                     embed_start_block={}, embed_block_count={}, \
                                     inner_size={})",
                                    plan_index,
                                    cplan.new_partition_size,
                                    target_len,
                                    info.al_block_size,
                                    info.al_block_start_sector,
                                    info.embed_start_block,
                                    info.embed_block_count,
                                    info.inner_size,
                                );
                            }
                            fs_mac::hfsplus_wrapper_clone::stream_wrapped_defragmented_hfsplus(
                                &mut br,
                                &cplan,
                                &mut writer,
                                None,
                            )
                            .map_err(|e| anyhow!("{e}"))
                        }
                    }
                });

            // Once the producer starts emitting bytes, swap the phase
            // label so the user knows the catalog walk finished and
            // bytes are flowing.
            let mut emit_label_set = false;
            let compress_result = crate::rbformats::compress_partition(
                &mut reader,
                &stage_base,
                super::CompressionType::Zstd,
                target_len,
                None,
                false,
                None,
                |n_read| {
                    if !emit_label_set && n_read > 0 {
                        phase_cb(&format!(
                            "Staging partition-{} ({} of {}): writing defragmented HFS+ body...",
                            plan.index, stage_idx, staged_count,
                        ));
                        emit_label_set = true;
                    }
                    progress_cb(base_for_progress.saturating_add(n_read).min(total_target))
                },
                cancel_check,
                |msg| log_cb(msg),
            );

            // A consumer that stopped early leaves the producer blocked on a full pipe (BKP-005).
            drop(reader);
            // Always join the producer so its errors surface even when
            // the consumer succeeded (and vice-versa). Mirrors the
            // pattern in `run_backup`'s zstd path.
            let producer_result = producer.join().map_err(|_| {
                anyhow!(
                    "HFS+ defrag-clone producer thread panicked for partition-{}",
                    plan.index
                )
            })?;
            compress_result.with_context(|| {
                format!(
                    "failed to zstd-stage defrag-cloned partition-{}",
                    plan.index
                )
            })?;
            let report = producer_result.with_context(|| {
                format!("HFS+ defrag-clone failed for partition-{}", plan.index)
            })?;
            log_cb(&format!(
                "  partition-{} defrag emit: {} files / {} folders / {} bytes / \
                 {} hardlinks / {} xattrs",
                plan.index,
                report.files_copied,
                report.dirs_copied,
                report.data_bytes_copied,
                report.hardlinks_copied + report.dir_hardlinks_copied,
                report.xattrs_copied,
            ));
        } else if plan.new_size_bytes != plan.old_size_bytes {
            // Non-clone partition with a size change (FAT/NTFS/exFAT
            // shrink, etc.). The compact reader packs allocated data
            // at the start of the extent; we need to follow up with
            // resize_filesystem_for to actually patch the BPB/MFT/VBR
            // for the new partition size, which requires Read+Write+Seek.
            // Materialise the partition's bytes to a per-partition .raw
            // temp file, resize in place there, then zstd-stage the
            // result. Temp file lives in the same staging dir so it
            // shares a filesystem with the eventual .zst and gets the
            // same sparse semantics for zero-filled grow regions.
            phase_cb(&format!(
                "Staging partition-{} ({} of {}): packing + resizing partition body...",
                plan.index, stage_idx, staged_count,
            ));
            let raw_path = staging_dir.join(format!("partition-{}.raw", plan.index));
            log_cb(&format!(
                "  partition-{}: materialising {} bytes to {} for in-place resize",
                plan.index,
                target_len,
                raw_path.display(),
            ));

            // RAII guard so the .raw temp is always cleaned up, even on
            // a mid-resize bail or panic.
            struct RawGuard(std::path::PathBuf);
            impl Drop for RawGuard {
                fn drop(&mut self) {
                    let _ = std::fs::remove_file(&self.0);
                }
            }
            let _raw_guard = RawGuard(raw_path.clone());

            {
                let mut tf = std::fs::OpenOptions::new()
                    .read(true)
                    .write(true)
                    .create(true)
                    .truncate(true)
                    .open(&raw_path)
                    .with_context(|| {
                        format!("failed to create staging .raw for partition-{}", plan.index)
                    })?;
                tf.set_len(target_len).with_context(|| {
                    format!("failed to size staging .raw for partition-{}", plan.index)
                })?;
                let body_reader = build_partition_reader(
                    inputs.source_file,
                    part,
                    inputs.sector_by_sector,
                    inputs.keep_swap,
                    log_cb,
                )?;
                // Body is exactly `min(part.size_bytes, target_len)` bytes
                // for shrink; for grow it's part.size_bytes, with zeros
                // beyond. The build_partition_reader for packed FS already
                // emits a stream sized to `part.size_bytes`.
                let to_copy = part.size_bytes.min(target_len);
                copy_capped(
                    &mut std::io::BufReader::new(body_reader),
                    &mut tf,
                    to_copy,
                    cancel_check,
                )
                .with_context(|| format!("write partition-{} body to staging .raw", plan.index))?;
                // Resize the FS in place. partition_offset=0 because the
                // .raw file holds only this one partition's bytes.
                let mut local_log = |s: &str| log_cb(s);
                fs::resize_filesystem_from(
                    &mut tf,
                    0,
                    part.partition_type_string.as_deref(),
                    part.size_bytes,
                    target_len,
                    &mut local_log,
                )
                .with_context(|| format!("resize filesystem in partition-{}", plan.index))?;
                // Patch BPB / VBR hidden_sectors for the partition's new
                // start LBA on the eventual disk. No-op on filesystems
                // that don't carry a hidden_sectors field.
                fs::patch_hidden_sectors_for(&mut tf, 0, plan.new_start_lba, &mut local_log)
                    .with_context(|| {
                        format!("patch hidden sectors for partition-{}", plan.index)
                    })?;
                tf.flush()
                    .with_context(|| format!("flush staging .raw for partition-{}", plan.index))?;
            }

            // Zstd-stage the resized .raw into partition-N.zst.
            phase_cb(&format!(
                "Staging partition-{} ({} of {}): zstd-compressing resized body...",
                plan.index, stage_idx, staged_count,
            ));
            let raw_in = std::fs::File::open(&raw_path).with_context(|| {
                format!(
                    "reopen staging .raw for partition-{} compression",
                    plan.index
                )
            })?;
            let mut raw_reader = std::io::BufReader::new(raw_in).take(target_len);
            let _files = crate::rbformats::compress_partition(
                &mut raw_reader,
                &stage_base,
                super::CompressionType::Zstd,
                target_len,
                None,
                false,
                None,
                |n_read| progress_cb(base_for_progress.saturating_add(n_read).min(total_target)),
                cancel_check,
                |msg| log_cb(msg),
            )
            .with_context(|| format!("failed to zstd-stage resized partition-{}", plan.index))?;
            // RAII drop removes the .raw now that the .zst is closed.
        } else {
            phase_cb(&format!(
                "Staging partition-{} ({} of {}): zstd-compressing partition body...",
                plan.index, stage_idx, staged_count,
            ));
            let body_reader = build_partition_reader(
                inputs.source_file,
                part,
                inputs.sector_by_sector,
                inputs.keep_swap,
                log_cb,
            )?;
            let mut padded = TakeOrPad::new(body_reader, target_len);
            log_cb(&format!(
                "  staging partition-{} -> {}.zst ({} bytes)",
                plan.index,
                stage_base.display(),
                target_len,
            ));
            let _files = crate::rbformats::compress_partition(
                &mut padded,
                &stage_base,
                super::CompressionType::Zstd,
                target_len,
                None,
                false,
                None,
                |n_read| progress_cb(base_for_progress.saturating_add(n_read).min(total_target)),
                cancel_check,
                |msg| log_cb(msg),
            )
            .with_context(|| format!("failed to zstd-stage partition-{}", plan.index))?;
        }

        bytes_done = bytes_done.saturating_add(target_len);
        progress_cb(bytes_done.min(total_target));
    }
    Ok(())
}

/// Synthesise the patched-table bytes (and, for GPT, the backup-GPT
/// tail) as `DiskImageStreamBuilder` segments. Used by
/// [`assemble_from_staging`]
/// to avoid materialising a scratch disk image just to host the table.
#[allow(clippy::too_many_arguments)] // the head, the table, the plan and the flag are all needed
fn build_patched_head_segments(
    source_partition_table_bytes: &[u8],
    source_head_region: &[u8],
    table: &PartitionTable,
    partitions: &[PartitionInfo],
    overrides: &[PartitionSizeOverride],
    target_size: u64,
    head_is_patched: bool,
    log_cb: &mut dyn FnMut(&str),
) -> Result<(Vec<Segment>, Option<Segment>)> {
    match table {
        PartitionTable::Mbr(_) => {
            let mut mbr_buf = [0u8; 512];
            let copy_len = source_partition_table_bytes.len().min(512);
            mbr_buf[..copy_len].copy_from_slice(&source_partition_table_bytes[..copy_len]);
            patch_mbr_entries(&mut mbr_buf, overrides).context("patching the MBR")?;
            log_cb("  table: MBR (patched with new partition sizes/offsets)");
            let head: Segment = (
                0,
                mbr_buf.len() as u64,
                Box::new(std::io::Cursor::new(mbr_buf.to_vec())),
            );
            let mut segments = vec![head];
            // The gap after sector 0 rides along, cut to what still fits
            // below the first partition's patched start.
            let first_lba = partitions
                .iter()
                .filter(|p| !p.is_logical)
                .map(|p| {
                    overrides
                        .iter()
                        .find(|o| o.index == p.index)
                        .map(|o| o.effective_start_lba())
                        .unwrap_or(p.start_lba)
                })
                .filter(|&lba| lba > 0)
                .min()
                .unwrap_or(0);
            let gap =
                crate::backup::mbr_gap::clamp_to_first_partition(source_head_region, first_lba);
            if !gap.is_empty() {
                log_cb(&format!(
                    "  head: {} byte(s) between the MBR and the first partition kept",
                    gap.len()
                ));
                segments.push((
                    512,
                    gap.len() as u64,
                    Box::new(std::io::Cursor::new(gap.to_vec())),
                ));
            }
            Ok((segments, None))
        }
        PartitionTable::Gpt { gpt, .. } => {
            let total_sectors = target_size / 512;
            let mut head_bytes: Vec<u8> = Vec::with_capacity(34 * 512);
            head_bytes
                .extend_from_slice(&part_tables::gpt::Gpt::build_protective_mbr(total_sectors));
            let patched = gpt.patch_for_restore(overrides, total_sectors);
            head_bytes.extend(patched.build_primary_gpt(total_sectors));

            let backup = patched.build_backup_gpt(total_sectors);
            let backup_offset = target_size
                .checked_sub(backup.len() as u64)
                .ok_or_else(|| anyhow!("target size smaller than backup GPT region"))?;
            log_cb(&format!(
                "  table: GPT (patched primary at LBA 1, backup at offset {backup_offset})"
            ));
            let backup_len = backup.len() as u64;
            let head: Segment = (
                0,
                head_bytes.len() as u64,
                Box::new(std::io::Cursor::new(head_bytes)),
            );
            let tail: Segment = (
                backup_offset,
                backup_len,
                Box::new(std::io::Cursor::new(backup)),
            );
            Ok((vec![head], Some(tail)))
        }
        PartitionTable::Apm(apm) => {
            // Take the source head bytes verbatim (DDR + map + drivers +
            // any verbatim driver bodies) and overlay patched DDR +
            // entry blocks on top.
            if source_head_region.is_empty() {
                anyhow::bail!("build_patched_head_segments: APM requires source_head_region");
            }
            let head_end = source_head_region.len() as u64;
            let mut head_buf = source_head_region.to_vec();

            let block_size = apm.ddr.block_size as u64;
            if block_size == 0 {
                anyhow::bail!("APM DDR block_size is 0 - corrupt partition table");
            }
            let target_blocks = u32::try_from(target_size / block_size)
                .context("the target has more APM blocks than a 32-bit count can hold")?;
            let patched = apm
                .patch_for_restore(overrides, target_blocks)
                .context("patching the APM")?;
            let blocks = patched.build_apm_blocks(Some(target_blocks));
            let to_overlay = (blocks.len() as u64).min(head_end);
            head_buf[..to_overlay as usize].copy_from_slice(&blocks[..to_overlay as usize]);
            log_cb(&format!(
                "  table: APM ({} bytes head verbatim, {} bytes of patched DDR+entries overlaid)",
                head_end, to_overlay,
            ));
            let head: Segment = (0, head_end, Box::new(std::io::Cursor::new(head_buf)));
            Ok((vec![head], None))
        }
        PartitionTable::ApmTs(_)
        | PartitionTable::Sun(_)
        | PartitionTable::Next(_)
        | PartitionTable::Bsd(_)
        | PartitionTable::HpuxLvm(_)
        | PartitionTable::AixLvm(_)
        | PartitionTable::Sgi(_)
        | PartitionTable::SgiDkLabel(_)
        | PartitionTable::Rdb(_)
        | PartitionTable::Ahdi(_)
        | PartitionTable::X68k { .. } => {
            // The head goes out byte for byte; `run_via_staging` has already
            // rewritten it for a resize, or there was none to apply.
            if !head_is_patched {
                for o in overrides {
                    let Some(p) = partitions.iter().find(|p| p.index == o.index) else {
                        continue;
                    };
                    if o.export_size != p.size_bytes || o.effective_start_lba() != p.start_lba {
                        anyhow::bail!(
                            "assemble_from_staging: a {} head must be patched before staging",
                            table.type_name(),
                        );
                    }
                }
            }
            if source_head_region.is_empty() {
                log_cb("  table: disk label (inside the first slice, copied with its body)");
                return Ok((Vec::new(), None));
            }
            log_cb(&format!(
                "  table: disk label ({} bytes of head region copied verbatim)",
                source_head_region.len(),
            ));
            let head: Segment = (
                0,
                source_head_region.len() as u64,
                Box::new(std::io::Cursor::new(source_head_region.to_vec())),
            );
            Ok((vec![head], None))
        }
        PartitionTable::SolarisX86 { .. } => {
            anyhow::bail!(
                "assemble_from_staging: Solaris x86 VTOC sources are not supported (browse only)"
            );
        }
        PartitionTable::None { .. } => {
            // The volume is the disk: its body starts at byte 0, so there is
            // no table to patch and no head region to carry.
            log_cb("  table: none (partitionless volume, body from byte 0)");
            Ok((Vec::new(), None))
        }
        PartitionTable::Dsd { .. } => {
            anyhow::bail!("assemble_from_staging: double-sided-DFS sources are not supported");
        }
    }
}

#[cfg(test)]
mod tests {
    use super::*;
    use std::io::BufReader;

    /// Build a minimal MBR sector declaring one partition at LBA 1 covering
    /// `partition_sectors` sectors. Type byte 0x83 (Linux) — bypasses both
    /// the FAT/NTFS/exFAT smart-compaction probe (no matching VBR magic in
    /// our synthetic data) and the GPT protective-MBR special case, so the
    /// orchestrator falls through to raw passthrough.
    fn build_test_mbr(partition_sectors: u32) -> [u8; 512] {
        let mut mbr = [0u8; 512];
        // Boot signature.
        mbr[510] = 0x55;
        mbr[511] = 0xAA;
        // Primary partition entry at offset 446. Active flag 0, CHS-start
        // dummy, type 0x83, CHS-end dummy, LBA start 1, LBA size N.
        mbr[446] = 0x00;
        mbr[450] = 0x83;
        mbr[454..458].copy_from_slice(&1u32.to_le_bytes()); // start LBA
        mbr[458..462].copy_from_slice(&partition_sectors.to_le_bytes());
        mbr
    }

    /// BKP-001: the resize plan covers primaries only, so logicals came out as zeros.
    #[test]
    fn a_resized_chd_with_logical_partitions_is_refused() {
        let tmp = tempfile::tempdir().unwrap();
        let source_path = tmp.path().join("source.img");
        let mut data = vec![0u8; 8192 * 512];
        data[..512].copy_from_slice(&build_test_mbr(4095));
        std::fs::write(&source_path, &data).unwrap();
        let source_file = File::open(&source_path).unwrap();
        let mut br = BufReader::new(source_file.try_clone().unwrap());
        let table = PartitionTable::detect(&mut br).unwrap();
        let mut partitions = table.partitions();
        let mut logical = partitions[0].clone();
        logical.index = 4;
        logical.is_logical = true;
        partitions.push(logical);
        let output_base = tmp.path().join("out");
        let targets = [(partitions[0].index, 2048 * 512)];
        let inputs = SingleFileChdInputs {
            keep_swap: true,
            source_file: &source_file,
            source_size: data.len() as u64,
            source_partition_table_bytes: &data[..512],
            partition_table: &table,
            partitions: &partitions,
            partition_filter: None,
            sector_by_sector: false,
            chd_options: None,
            is_dvd: false,
            output_base: &output_base,
            resize_targets: Some(&targets),
            hfsplus_clone_targets: None,
            alignment_sectors: 0,
            checksum_type: crate::backup::ChecksumType::Sha256,
        };
        let err = build_resize_plans(&inputs).expect_err("logicals would be lost");
        assert!(err.to_string().contains("logical partitions"), "{err}");
    }

    /// Label schemes take the verbatim-head path, a partitionless volume has no
    /// head, and a container the pipeline cannot assemble must stay refused.
    #[test]
    fn is_supported_covers_the_disk_label_schemes() {
        for table in [
            PartitionTable::Sun(sun_label()),
            PartitionTable::Next(next_label()),
            PartitionTable::ApmTs(ts_map()),
        ] {
            assert!(is_supported(&table), "{}", table.type_name());
            assert!(is_verbatim_head_scheme(&table), "{}", table.type_name());
        }
        let superfloppy = PartitionTable::None {
            size_bytes: 4096,
            fs_hint: "Unknown".into(),
        };
        assert!(is_supported(&superfloppy));
        assert!(!is_verbatim_head_scheme(&superfloppy));
        let dsd = PartitionTable::Dsd { size_bytes: 409600 };
        assert!(!is_supported(&dsd));
        assert!(!is_verbatim_head_scheme(&dsd));
    }

    fn ts_map() -> part_tables::apm::TsMap {
        use part_tables::apm::{TsEntry, TsMap};
        let hfs = TsEntry {
            start_block: 6,
            block_count: 100,
            fs_id: "TFS1".into(),
        };
        let blocks = TsMap::build_blocks(106, &[hfs]);
        TsMap::parse_blocks(&blocks[..512], &blocks[512..]).unwrap()
    }

    fn sun_label() -> part_tables::sun::SunDiskLabel {
        let mut buf = vec![0u8; 512];
        buf[436] = 0; // ntrks high
        buf[437] = 2; // ntrks = 2
        buf[439] = 32; // nsect = 32
        buf[433] = 100; // ncyl = 100
        buf[444 + 4 + 3] = 64; // slice 0 num_sectors = 64
        buf[508] = 0xDA;
        buf[509] = 0xBE;
        let mut csum: u16 = 0;
        for w in buf.chunks_exact(2) {
            csum ^= u16::from_be_bytes([w[0], w[1]]);
        }
        buf[510] = (csum >> 8) as u8;
        buf[511] = csum as u8;
        part_tables::sun::SunDiskLabel::parse(&buf).expect("synthetic Sun label")
    }

    fn next_label() -> part_tables::next::NextDiskLabel {
        use part_tables::next::{build_label, NextLabelSpec, NextPartitionSpec};
        let spec = NextLabelSpec {
            partitions: vec![
                Some(NextPartitionSpec {
                    base: 0,
                    size: 64,
                    ..Default::default()
                }),
                None,
                None,
                None,
                None,
                None,
                None,
                None,
            ],
            ..Default::default()
        };
        let buf = build_label(&spec);
        part_tables::next::NextDiskLabel::parse(&buf, 0).expect("synthetic NeXT label")
    }

    #[test]
    fn is_supported_accepts_mbr() {
        let mbr_bytes = build_test_mbr(64);
        let mut br = std::io::Cursor::new(mbr_bytes.to_vec());
        let table = PartitionTable::detect(&mut br).expect("detect MBR");
        assert!(is_supported(&table));
    }

    /// A NeXT-labeled disk keeps its label, boot blocks and front porch in a
    /// head region no writer can patch, so the single-file CHD copies those
    /// bytes verbatim and the round-trip must reproduce them exactly.
    #[test]
    fn end_to_end_round_trip_next_label() {
        use part_tables::next::{build_label, NextLabelSpec, NextPartitionSpec};

        const SECTOR: u64 = 1024;
        const FRONT: u64 = 160;
        const PART_SECTORS: u64 = 2048;
        let total_bytes = (FRONT + PART_SECTORS + 64) * SECTOR;

        let mut spec = NextLabelSpec {
            front_porch: FRONT as u16,
            ..Default::default()
        };
        spec.partitions = vec![
            Some(NextPartitionSpec {
                base: 0,
                size: PART_SECTORS as i32,
                mount_point: "/".to_string(),
                ..Default::default()
            }),
            None,
            None,
            None,
            None,
            None,
            None,
            None,
        ];
        let label = build_label(&spec);

        let mut data = vec![0u8; total_bytes as usize];
        for &block in part_tables::next::LABEL_BLOCKS.iter() {
            let at = (block * 512) as usize;
            data[at..at + label.len()].copy_from_slice(&label);
            // Each copy stamps its own block number; the checksum ignores it.
            data[at + 4..at + 8].copy_from_slice(&(block as u32).to_be_bytes());
        }
        // Boot code in the porch, past the label copies, and a body pattern.
        for i in 0..4096usize {
            data[60 * 512 + i] = ((i % 253) as u8).wrapping_add(2);
        }
        let body = (FRONT * SECTOR) as usize;
        for i in 0..(PART_SECTORS * SECTOR) as usize {
            data[body + i] = ((i % 251) as u8).wrapping_add(1);
        }

        let tmp = tempfile::tempdir().unwrap();
        let source_path = tmp.path().join("source.img");
        std::fs::write(&source_path, &data).unwrap();
        let source_file = File::open(&source_path).unwrap();

        let mut br = BufReader::new(source_file.try_clone().unwrap());
        let table = PartitionTable::detect(&mut br).expect("detect NeXT label");
        assert!(matches!(table, PartitionTable::Next(_)));
        assert!(is_supported(&table));
        let partitions = table.partitions();
        assert_eq!(partitions.len(), 1);

        let output_base = tmp.path().join("disk");
        let head_bytes: [u8; 512] = data[..512].try_into().unwrap();
        let mut log_buf: Vec<String> = Vec::new();
        let result = run_via_staging(
            SingleFileChdInputs {
                keep_swap: true,
                source_file: &source_file,
                source_size: total_bytes,
                source_partition_table_bytes: &head_bytes,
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
            &mut |_: u64| {},
            &|| false,
            &mut |s: &str| log_buf.push(s.to_string()),
            &mut |_, _| {},
            &mut |_| {},
            None,
        )
        .expect("NeXT single-file CHD backup");
        assert_eq!(result.container_logical_size, total_bytes);

        let chd_path = tmp.path().join("disk.chd");
        let mut reader = ChdReader::open(&chd_path).unwrap();
        let mut back = vec![0u8; total_bytes as usize];
        reader.seek(SeekFrom::Start(0)).unwrap();
        reader.read_exact(&mut back).unwrap();
        assert_eq!(
            &back[..(FRONT * SECTOR) as usize],
            &data[..(FRONT * SECTOR) as usize],
            "the whole head region - label copies and boot code - is verbatim"
        );
        assert_eq!(&back[body..], &data[body..], "partition body is verbatim");

        let mut br = BufReader::new(ChdReader::open(&chd_path).unwrap());
        let detected = PartitionTable::detect(&mut br).expect("detect after round-trip");
        assert!(
            matches!(detected, PartitionTable::Next(_)),
            "round-tripped CHD should still parse as a NeXT label, got: {}",
            detected.type_name(),
        );
    }

    /// The old Apple TS map backs up whole: DDR, map and the driver blocks ahead of
    /// the HFS volume ride verbatim, and the CHD re-detects and opens as before.
    #[test]
    fn end_to_end_round_trip_apm_ts_map() {
        use part_tables::apm::{TsEntry, TsMap};
        let hfs = fs_mac::hfs::create_blank_hfs(2 * 1024 * 1024, 512, "Manhole").unwrap();
        let blocks = (hfs.len() / 512) as u32;
        let entry = TsEntry {
            start_block: 6,
            block_count: blocks,
            fs_id: "TFS1".into(),
        };
        let mut data = TsMap::build_blocks(6 + blocks, &[entry]);
        // Driver code in blocks 2-5, the way HD SC Setup lays it out.
        data.extend((0..4 * 512).map(|i| (i % 249) as u8 + 3));
        data.extend_from_slice(&hfs);
        let total_bytes = data.len() as u64;

        let tmp = tempfile::tempdir().unwrap();
        let source_path = tmp.path().join("source.img");
        std::fs::write(&source_path, &data).unwrap();
        let source_file = File::open(&source_path).unwrap();
        let mut br = BufReader::new(source_file.try_clone().unwrap());
        let table = PartitionTable::detect(&mut br).expect("detect TS map");
        assert!(matches!(table, PartitionTable::ApmTs(_)));
        let partitions = table.partitions();
        let output_base = tmp.path().join("disk");
        let head_bytes: [u8; 512] = data[..512].try_into().unwrap();
        run_via_staging(
            SingleFileChdInputs {
                keep_swap: true,
                source_file: &source_file,
                source_size: total_bytes,
                source_partition_table_bytes: &head_bytes,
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
            &mut |_: u64| {},
            &|| false,
            &mut |_: &str| {},
            &mut |_, _| {},
            &mut |_| {},
            None,
        )
        .expect("TS-map single-file CHD backup");

        let chd_path = tmp.path().join("disk.chd");
        let mut reader = ChdReader::open(&chd_path).unwrap();
        let mut back = vec![0u8; total_bytes as usize];
        reader.read_exact(&mut back).unwrap();
        assert_eq!(back, data, "the whole disk is verbatim");
        let mut br = BufReader::new(ChdReader::open(&chd_path).unwrap());
        let detected = PartitionTable::detect(&mut br).unwrap();
        assert!(matches!(detected, PartitionTable::ApmTs(_)));
        let p = &detected.partitions()[0];
        let fs = crate::fs::open_filesystem(
            BufReader::new(ChdReader::open(&chd_path).unwrap()),
            p.byte_offset(),
            0,
            p.partition_type_string.as_deref(),
        )
        .unwrap();
        assert_eq!(fs.volume_label(), Some("Manhole"));
    }

    /// The RDSK block and its PART / FSHD / LSEG chain live in the reserved
    /// area ahead of the first partition, which is exactly what a re-serialized
    /// table would lose — so the head region has to arrive byte for byte.
    #[test]
    fn end_to_end_round_trip_amiga_rdb() {
        use crate::partition::provision::{self, Geometry, PartSpec};
        use crate::partition::type_catalog::TableKind;

        const TOTAL: u64 = 16 * 1024 * 1024;
        let geometry = Geometry::default();
        let specs = vec![
            PartSpec {
                size: Some(4 * 1024 * 1024),
                type_text: Some("DOS\\3".to_string()),
                name: Some("DH0".to_string()),
            },
            PartSpec {
                size: Some(4 * 1024 * 1024),
                type_text: Some("PFS\\3".to_string()),
                name: Some("DH1".to_string()),
            },
        ];
        let align = provision::default_align(TableKind::Rdb, geometry);
        let placed = provision::place(&specs, TableKind::Rdb, TOTAL, align, geometry)
            .expect("place two RDB partitions");

        let tmp = tempfile::tempdir().unwrap();
        let source_path = tmp.path().join("source.img");
        {
            let mut f = File::create(&source_path).unwrap();
            f.set_len(TOTAL).unwrap();
            provision::write_table(&mut f, TableKind::Rdb, &placed, TOTAL, geometry)
                .expect("write the RDB");
            // Recognisable bytes in each body, so a shifted segment shows up.
            for (i, p) in placed.iter().enumerate() {
                f.seek(SeekFrom::Start(p.start_lba * 512)).unwrap();
                let body: Vec<u8> = (0..4096u32).map(|b| (b as u8) ^ (i as u8 + 1)).collect();
                f.write_all(&body).unwrap();
            }
            f.flush().unwrap();
        }
        let source_file = File::open(&source_path).unwrap();
        let data = std::fs::read(&source_path).unwrap();

        let mut br = BufReader::new(source_file.try_clone().unwrap());
        let table = PartitionTable::detect(&mut br).expect("detect the RDB");
        assert!(matches!(table, PartitionTable::Rdb(_)));
        assert!(is_supported(&table));
        assert!(is_verbatim_head_scheme(&table));
        let partitions = table.partitions();
        assert_eq!(partitions.len(), 2);
        let head_len = partitions[0].byte_offset() as usize;
        assert!(head_len > 0, "the RDB reserved area stands ahead of DH0");

        let output_base = tmp.path().join("disk");
        let head_bytes: [u8; 512] = data[..512].try_into().unwrap();
        let result = run_via_staging(
            SingleFileChdInputs {
                keep_swap: true,
                source_file: &source_file,
                source_size: TOTAL,
                source_partition_table_bytes: &head_bytes,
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
            &mut |_: u64| {},
            &|| false,
            &mut |_: &str| {},
            &mut |_, _| {},
            &mut |_| {},
            None,
        )
        .expect("RDB single-file CHD backup");
        assert_eq!(result.container_logical_size, TOTAL);

        let chd_path = tmp.path().join("disk.chd");
        let mut reader = ChdReader::open(&chd_path).unwrap();
        let mut back = vec![0u8; TOTAL as usize];
        reader.seek(SeekFrom::Start(0)).unwrap();
        reader.read_exact(&mut back).unwrap();
        assert_eq!(
            &back[..head_len],
            &data[..head_len],
            "RDSK, PART and FSHD blocks copied verbatim"
        );
        for p in &partitions {
            let (a, b) = (p.byte_offset() as usize, p.size_bytes as usize);
            assert_eq!(&back[a..a + b], &data[a..a + b], "{} body", p.type_name);
        }

        let mut br = BufReader::new(ChdReader::open(&chd_path).unwrap());
        let detected = PartitionTable::detect(&mut br).expect("detect after round-trip");
        assert!(
            matches!(detected, PartitionTable::Rdb(_)),
            "round-tripped CHD should still parse as an RDB, got: {}",
            detected.type_name(),
        );
    }

    /// The reserved area is where the driver chain lives, and a compacted body
    /// zero-fills free blocks — so an RDB claiming blocks past the first
    /// partition has to be refused, not quietly truncated.
    #[test]
    fn an_rdb_reaching_past_the_head_is_refused() {
        use crate::partition::provision::{self, Geometry, PartSpec};
        use crate::partition::type_catalog::TableKind;

        const TOTAL: u64 = 8 * 1024 * 1024;
        let geometry = Geometry::default();
        let specs = vec![PartSpec {
            size: Some(2 * 1024 * 1024),
            type_text: Some("DOS\\3".to_string()),
            name: Some("DH0".to_string()),
        }];
        let align = provision::default_align(TableKind::Rdb, geometry);
        let placed =
            provision::place(&specs, TableKind::Rdb, TOTAL, align, geometry).expect("place");
        let mut img = std::io::Cursor::new(vec![0u8; TOTAL as usize]);
        provision::write_table(&mut img, TableKind::Rdb, &placed, TOTAL, geometry).expect("write");
        img.seek(SeekFrom::Start(0)).unwrap();
        let table = PartitionTable::detect(&mut img).expect("detect");
        let PartitionTable::Rdb(rdb) = table else {
            panic!("expected an RDB");
        };

        let head = placed[0].start_lba * 512;
        assert!(
            verify_head_covers_label(&PartitionTable::Rdb(rdb.clone()), head).is_ok(),
            "the reserved area ends where the first partition starts"
        );

        let mut greedy = rdb;
        greedy.header.rdb_blk_hi = (head / 512) as u32 + 8;
        let err = verify_head_covers_label(&PartitionTable::Rdb(greedy), head).unwrap_err();
        assert!(
            err.to_string().contains("RDSK/PART/FSHD"),
            "the error has to name what would be lost: {err}"
        );
    }

    /// An SGI volume header stands in front of slot 0 and holds the PROM's
    /// standalone binaries, so the head region has to reach the CHD verbatim —
    /// there is no writer that could rebuild it.
    #[test]
    fn end_to_end_round_trip_sgi_volume_header() {
        use crate::partition::sgi_hdd_builder::{build_sgi_efs_hdd, SgiHddOptions};

        let (data, _layout) = build_sgi_efs_hdd(&SgiHddOptions::new(8 * 1024 * 1024, "rbtest"))
            .expect("build an SGI EFS hard disk");
        let total_bytes = data.len() as u64;

        let tmp = tempfile::tempdir().unwrap();
        let source_path = tmp.path().join("source.img");
        std::fs::write(&source_path, &data).unwrap();
        let source_file = File::open(&source_path).unwrap();

        let mut br = BufReader::new(source_file.try_clone().unwrap());
        let table = PartitionTable::detect(&mut br).expect("detect the volume header");
        assert!(matches!(table, PartitionTable::Sgi(_)));
        assert!(is_supported(&table));
        assert!(is_verbatim_head_scheme(&table));
        let partitions = table.partitions();
        assert_eq!(
            partitions.len(),
            1,
            "an fx data disk has one browsable slot"
        );
        assert!(
            !crate::partition::partitions_overlap(&partitions),
            "one slot cannot overlap itself, so this takes the per-slot path"
        );
        let head_len = partitions[0].byte_offset() as usize;
        assert!(head_len > 0, "the volume header stands ahead of slot 0");

        let output_base = tmp.path().join("disk");
        let head_bytes: [u8; 512] = data[..512].try_into().unwrap();
        let result = run_via_staging(
            SingleFileChdInputs {
                keep_swap: true,
                source_file: &source_file,
                source_size: total_bytes,
                source_partition_table_bytes: &head_bytes,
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
            &mut |_: u64| {},
            &|| false,
            &mut |_: &str| {},
            &mut |_, _| {},
            &mut |_| {},
            None,
        )
        .expect("SGI single-file CHD backup");
        assert_eq!(result.container_logical_size, total_bytes);

        let chd_path = tmp.path().join("disk.chd");
        let mut reader = ChdReader::open(&chd_path).unwrap();
        let mut back = vec![0u8; total_bytes as usize];
        reader.seek(SeekFrom::Start(0)).unwrap();
        reader.read_exact(&mut back).unwrap();
        assert_eq!(
            &back[..head_len],
            &data[..head_len],
            "volume header and volume directory copied verbatim"
        );
        let body = partitions[0].byte_offset() as usize;
        let end = body + partitions[0].size_bytes as usize;
        assert_eq!(
            &back[body..end],
            &data[body..end],
            "slot 0 body is verbatim"
        );

        let mut br = BufReader::new(ChdReader::open(&chd_path).unwrap());
        let detected = PartitionTable::detect(&mut br).expect("detect after round-trip");
        assert!(
            matches!(detected, PartitionTable::Sgi(_)),
            "round-tripped CHD should still parse as an SGI volume header, got: {}",
            detected.type_name(),
        );
    }

    /// Build a tiny GPT-formatted disk and round-trip it through
    /// `single_file_chd::run`, then assert that the resulting CHD has both
    /// the protective MBR + primary GPT at the start and a backup GPT at
    /// the last 33 LBAs.
    #[test]
    fn end_to_end_round_trip_gpt() {
        use part_tables::gpt::{build_minimal_gpt, Gpt, Guid};

        const TOTAL_SECTORS: u64 = 8192; // 4 MiB
        const SECTOR_SIZE: u64 = 512;
        let total_bytes = TOTAL_SECTORS * SECTOR_SIZE;

        // One Linux-data partition spanning LBAs 64..4095 (~2 MiB).
        let linux_data_guid = Guid::from_string("0FC63DAF-8483-4772-8E79-3D69D8477DE4").unwrap();
        let gpt = build_minimal_gpt(
            &[(linux_data_guid, 64, 4095, "linux".to_string())],
            total_bytes,
        );

        // Synthesise the on-disk image: protective MBR at 0, primary GPT
        // at LBA 1.., partition at LBA 64, backup GPT at last 33 LBAs.
        let mut data = vec![0u8; total_bytes as usize];
        let prot_mbr = Gpt::build_protective_mbr(TOTAL_SECTORS);
        data[..512].copy_from_slice(&prot_mbr);
        let primary = gpt.build_primary_gpt(TOTAL_SECTORS);
        data[512..512 + primary.len()].copy_from_slice(&primary);
        // Fill the partition body with a recognizable pattern.
        let part_offset = 64 * 512;
        let part_end = (4095 + 1) * 512;
        for i in 0..(part_end - part_offset) as usize {
            data[part_offset as usize + i] = ((i % 251) as u8).wrapping_add(1);
        }
        let backup = gpt.build_backup_gpt(TOTAL_SECTORS);
        let backup_offset = (total_bytes - backup.len() as u64) as usize;
        data[backup_offset..backup_offset + backup.len()].copy_from_slice(&backup);

        let tmp = tempfile::tempdir().unwrap();
        let source_path = tmp.path().join("source.img");
        std::fs::write(&source_path, &data).unwrap();
        let source_file = File::open(&source_path).unwrap();

        let mut br = BufReader::new(source_file.try_clone().unwrap());
        let table = PartitionTable::detect(&mut br).expect("detect GPT");
        assert!(matches!(table, PartitionTable::Gpt { .. }));
        let partitions = table.partitions();

        let output_base = tmp.path().join("disk");
        let mbr_bytes: [u8; 512] = data[..512].try_into().unwrap();
        let mut log_buf: Vec<String> = Vec::new();
        let mut log_cb = |s: &str| log_buf.push(s.to_string());
        let mut progress_cb = |_: u64| {};
        let cancel = || false;
        let result = run_via_staging(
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
            &cancel,
            &mut log_cb,
            &mut |_, _| {},
            &mut |_| {},
            None,
        )
        .expect("GPT single-file CHD backup");
        assert_eq!(result.container_logical_size, total_bytes);

        // Read back via ChdReader and assert the resulting image parses as
        // GPT — that's the strongest assertion the synthesised image is
        // tool-compatible (CRCs, headers, backup header all valid).
        let chd_path = tmp.path().join("disk.chd");
        let chd_reader = ChdReader::open(&chd_path).unwrap();
        let mut br = BufReader::new(chd_reader);
        let detected = PartitionTable::detect(&mut br).expect("detect after round-trip");
        assert!(
            matches!(detected, PartitionTable::Gpt { .. }),
            "round-tripped CHD should still parse as GPT, got: {}",
            detected.type_name(),
        );
    }

    /// Backup-time resize round-trip: build a 4 MiB MBR disk with one
    /// 0x83 (Linux) partition spanning sectors 1..=4095, ask
    /// `single_file_chd::run` to shrink it to half size, and verify the
    /// resulting CHD's MBR carries the new size + the partition body
    /// lives at its declared offset. We use a 0x83 partition so no
    /// in-place FS resize fires (the FS-specific resizers are tested in
    /// their own modules) — this exercises the plumbing in isolation.
    #[test]
    fn resize_plan_round_trip_shrinks_mbr_partition() {
        const TOTAL_SECTORS: u32 = 8192;
        const PART_SECTORS: u32 = 4095;
        const NEW_PART_SECTORS: u32 = 2048;
        const SECTOR_SIZE: u64 = 512;
        let total_bytes = (TOTAL_SECTORS as u64) * SECTOR_SIZE;
        let new_part_bytes = (NEW_PART_SECTORS as u64) * SECTOR_SIZE;

        let tmp = tempfile::tempdir().unwrap();
        let source_path = tmp.path().join("source.img");

        let mut data = vec![0u8; total_bytes as usize];
        data[..512].copy_from_slice(&build_test_mbr(PART_SECTORS));
        // Distinct pattern in the partition body.
        for i in 0..(PART_SECTORS as u64 * SECTOR_SIZE) as usize {
            data[512 + i] = ((i % 251) as u8).wrapping_add(7);
        }
        std::fs::write(&source_path, &data).unwrap();
        let source_file = File::open(&source_path).unwrap();

        let mut br = BufReader::new(source_file.try_clone().unwrap());
        let table = PartitionTable::detect(&mut br).expect("detect MBR");
        let partitions = table.partitions();
        assert_eq!(partitions.len(), 1);
        assert_eq!(partitions[0].size_bytes, PART_SECTORS as u64 * SECTOR_SIZE);

        let mbr_bytes: [u8; 512] = data[..512].try_into().unwrap();
        let output_base = tmp.path().join("disk");
        let resize_targets = vec![(0usize, new_part_bytes)];

        let mut log_buf: Vec<String> = Vec::new();
        let mut log_cb = |s: &str| log_buf.push(s.to_string());
        let mut progress_cb = |_: u64| {};
        let cancel = || false;

        let result = run_via_staging(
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
                resize_targets: Some(&resize_targets),
                hfsplus_clone_targets: None,
                alignment_sectors: 0,
                checksum_type: crate::backup::ChecksumType::Sha256,
            },
            &mut progress_cb,
            &cancel,
            &mut log_cb,
            &mut |_, _| {},
            &mut |_| {},
            None,
        )
        .expect("resize-plan single-file CHD backup");

        // Disk envelope now shrinks to fit the resized partition extent
        // (was previously locked to `total_bytes`). Floor: end-of-last-
        // partition rounded up to alignment. For this MBR fixture
        // (alignment_sectors=0 → 512-byte alignment, no GPT trailer) it
        // equals new_part_start + new_part_bytes = 512 + new_part_bytes.
        let expected_envelope = 512 + new_part_bytes;
        assert_eq!(
            result.container_logical_size, expected_envelope,
            "disk envelope shrinks to fit resized partition"
        );
        assert!(
            result.container_logical_size < total_bytes,
            "shrunken envelope must be smaller than source"
        );
        assert_eq!(result.partition_ranges.len(), 1);
        assert_eq!(result.partition_ranges[0].offset_in_disk, 512);
        assert_eq!(
            result.partition_ranges[0].length, new_part_bytes,
            "metadata length must reflect new partition size"
        );

        // Read back: MBR entry should now be NEW_PART_SECTORS.
        let chd_path = tmp.path().join("disk.chd");
        let mut reader = ChdReader::open(&chd_path).expect("reopen CHD");
        let mut head = [0u8; 512];
        reader.read_exact(&mut head).unwrap();
        let entry_size_lba = u32::from_le_bytes([
            head[446 + 12],
            head[446 + 13],
            head[446 + 14],
            head[446 + 15],
        ]);
        assert_eq!(
            entry_size_lba, NEW_PART_SECTORS,
            "MBR partition size must be patched to the new value",
        );

        // Partition body bytes 0..new_part_bytes must equal source's
        // first new_part_bytes — we shrank, so we kept the head data.
        reader.seek(SeekFrom::Start(512)).unwrap();
        let mut body = vec![0u8; new_part_bytes as usize];
        reader.read_exact(&mut body).unwrap();
        assert_eq!(
            body,
            data[512..512 + new_part_bytes as usize],
            "partition body must equal source's leading new_part_bytes",
        );

        // Disk envelope now shrinks to (512 + new_part_bytes), so the
        // old "tail past new partition end" no longer exists in the CHD.
        // Verify by reading one byte at the old-partition tail offset and
        // confirming the read fails (past EOF).
        reader.seek(SeekFrom::Start(512 + new_part_bytes)).unwrap();
        let mut one = [0u8; 1];
        let beyond = reader.read_exact(&mut one);
        assert!(
            beyond.is_err(),
            "disk envelope must end exactly at 512 + new_part_bytes; \
             reading past that should EOF (got {beyond:?})"
        );
    }

    /// Build an in-memory FAT12 partition image with cluster 2 allocated
    /// (EOF chain) and clusters 3..N free. Free-cluster sectors are
    /// pre-filled with 0xAB so we can prove the layout-preserving reader
    /// emits zeros there even though the source had garbage.
    fn build_test_fat12_partition() -> Vec<u8> {
        const BYTES_PER_SECTOR: usize = 512;
        const TOTAL_SECTORS: usize = 16;
        let mut img = vec![0u8; TOTAL_SECTORS * BYTES_PER_SECTOR];

        // Boot sector (BPB).
        img[0] = 0xEB;
        img[1] = 0x3C;
        img[2] = 0x90;
        img[3..11].copy_from_slice(b"MSDOS5.0");
        img[11..13].copy_from_slice(&(BYTES_PER_SECTOR as u16).to_le_bytes());
        img[13] = 1; // sectors per cluster
        img[14..16].copy_from_slice(&1u16.to_le_bytes()); // reserved sectors
        img[16] = 1; // num FATs
        img[17..19].copy_from_slice(&16u16.to_le_bytes()); // root entries
        img[19..21].copy_from_slice(&(TOTAL_SECTORS as u16).to_le_bytes());
        img[21] = 0xF8; // media byte
        img[22..24].copy_from_slice(&1u16.to_le_bytes()); // sectors per FAT
        img[510] = 0x55;
        img[511] = 0xAA;

        // FAT (1 sector at offset 512). FAT12 entries 0+1 are reserved
        // (0xFF8 + 0xFFF), entry 2 = EOF (0xFFF), entries 3..N = 0 (free).
        let fat = BYTES_PER_SECTOR;
        // FAT12 packing: entries 0,1 share 3 bytes.
        img[fat] = 0xF8;
        img[fat + 1] = 0xFF;
        img[fat + 2] = 0xFF;
        // Entry 2 occupies bytes 3..4.5 — the low nibble of byte 4 is
        // entry 2's high 4 bits, the high nibble of byte 4 is entry 3's
        // low 4 bits. We want entry 2 = 0xFFF, entry 3 = 0x000.
        img[fat + 3] = 0xFF;
        img[fat + 4] = 0x0F;
        // All later FAT bytes stay 0 → clusters 3..N are free.

        // Root dir (1 sector, all zero = empty directory). Already zero.

        // Data area starts at sector 3. Cluster 2 = sector 3.
        let data_start = 3 * BYTES_PER_SECTOR;
        let cluster2 = &mut img[data_start..data_start + BYTES_PER_SECTOR];
        let payload = b"hello layout-preserving FAT world";
        cluster2[..payload.len()].copy_from_slice(payload);

        // Fill clusters 3..N with 0xAB garbage so we can detect the
        // layout-preserving reader actually zeros them.
        for cluster in 3..(TOTAL_SECTORS - 3) {
            let off = (3 + cluster - 2) * BYTES_PER_SECTOR;
            for b in &mut img[off..off + BYTES_PER_SECTOR] {
                *b = 0xAB;
            }
        }

        img
    }

    /// Compact-always round-trip: a synthetic FAT12 partition with
    /// cluster 2 allocated and clusters 3..N free-but-garbage-filled
    /// goes through the single-file CHD pipeline. We assert that the
    /// resulting CHD body is the *packed* FAT volume at the start of
    /// the partition extent (BPB shrunk, allocated cluster's payload
    /// preserved) followed by zero-fill — the source's 0xAB garbage
    /// in free clusters must not bleed through.
    #[test]
    fn packed_and_padded_fat_zeros_free_clusters() {
        const PART_SECTORS: u32 = 16;
        const TOTAL_SECTORS: u32 = PART_SECTORS + 1;
        const SECTOR_SIZE: u64 = 512;
        let total_bytes = (TOTAL_SECTORS as u64) * SECTOR_SIZE;

        let fat_image = build_test_fat12_partition();
        assert_eq!(fat_image.len(), (PART_SECTORS as usize) * 512);

        let tmp = tempfile::tempdir().unwrap();
        let source_path = tmp.path().join("source.img");
        let mut data = vec![0u8; total_bytes as usize];
        // MBR with one FAT12 partition (type 0x01) starting at LBA 1.
        let mut mbr = [0u8; 512];
        mbr[510] = 0x55;
        mbr[511] = 0xAA;
        mbr[450] = 0x01; // FAT12
        mbr[454..458].copy_from_slice(&1u32.to_le_bytes());
        mbr[458..462].copy_from_slice(&PART_SECTORS.to_le_bytes());
        data[..512].copy_from_slice(&mbr);
        data[512..512 + fat_image.len()].copy_from_slice(&fat_image);
        std::fs::write(&source_path, &data).unwrap();

        let source_file = File::open(&source_path).unwrap();
        let mut br = BufReader::new(source_file.try_clone().unwrap());
        let table = PartitionTable::detect(&mut br).expect("detect MBR");
        let partitions = table.partitions();
        let mbr_bytes: [u8; 512] = data[..512].try_into().unwrap();

        let output_base = tmp.path().join("disk");
        let mut log_buf: Vec<String> = Vec::new();
        let mut log_cb = |s: &str| log_buf.push(s.to_string());
        let mut progress_cb = |_: u64| {};
        let cancel = || false;
        let result = run_via_staging(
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
            &cancel,
            &mut log_cb,
            &mut |_, _| {},
            &mut |_| {},
            None,
        )
        .expect("layout-preserving FAT backup");

        assert_eq!(result.container_logical_size, total_bytes);
        let joined = log_buf.join("\n");
        assert!(
            joined.contains("packed-and-padded reader"),
            "log must mention packed-and-padded reader; got:\n{joined}",
        );

        let chd_path = tmp.path().join("disk.chd");
        let mut reader = ChdReader::open(&chd_path).expect("reopen CHD");
        let mut readback = vec![0u8; total_bytes as usize];
        reader.read_exact(&mut readback).unwrap();

        // MBR sector survives unchanged at offset 0.
        assert_eq!(&readback[..512], &data[..512], "MBR must round-trip");

        // Inside the partition extent: BPB at offset 512 has
        // total_sectors patched to the new (smaller) packed footprint.
        let bpb = &readback[512..1024];
        assert_eq!(&bpb[..3], &[0xEB, 0x3C, 0x90], "BPB jump must be intact");
        let new_total_sectors_16 = u16::from_le_bytes([bpb[19], bpb[20]]);
        assert!(
            (new_total_sectors_16 as u32) < PART_SECTORS,
            "packed BPB.total_sectors ({new_total_sectors_16}) must be smaller than \
             original partition extent ({PART_SECTORS})",
        );

        // Cluster 2's payload survived through the pipeline. Its
        // position inside the packed image is reserved + FAT + root_dir
        // sectors from partition start, but rather than recompute that
        // here we just look for the marker bytes anywhere in the
        // partition body.
        let part = &readback[512..512 + PART_SECTORS as usize * 512];
        assert!(
            part.windows(b"hello layout-preserving FAT world".len())
                .any(|w| w == b"hello layout-preserving FAT world"),
            "cluster 2's payload must survive the pack-and-pad round trip",
        );

        // The trailing slack — bytes after the packed volume — must be
        // zero, even though the source had 0xAB garbage in its free
        // clusters. Use the new BPB total_sectors as the boundary.
        let packed_end = 512 + (new_total_sectors_16 as usize) * 512;
        let part_end = 512 + (PART_SECTORS as usize) * 512;
        if packed_end < part_end {
            let tail = &readback[packed_end..part_end];
            assert!(
                tail.iter().all(|b| *b == 0),
                "packed-tail slack must be zero; saw {} non-zero bytes",
                tail.iter().filter(|b| **b != 0).count(),
            );
        }

        // Sanity: the source had 0xAB garbage in its free clusters, so
        // the zero-tail assertion above is meaningful.
        let src_free = &data[512 + 4 * 512..512 + (PART_SECTORS as usize) * 512];
        assert!(
            src_free.contains(&0xAB),
            "test setup failed - source free region must contain garbage",
        );
    }

    /// Stage 7: feed `refresh_metadata_after_edit` a backup folder whose
    /// metadata.json has stale partition + container checksums. After the
    /// call, both should reflect the actual CHD's contents.
    #[test]
    fn refresh_metadata_after_edit_recomputes_checksums() {
        use crate::backup::metadata::{
            AlignmentMetadata, BackupLayout, BackupMetadata, PartitionMetadata,
        };

        // Build a real single-file CHD backup body via `run` so the
        // recomputed numbers match values the production path agrees with.
        const TOTAL_SECTORS: u32 = 8192;
        const PART_SECTORS: u32 = 4095;
        const SECTOR_SIZE: u64 = 512;
        let total_bytes = (TOTAL_SECTORS as u64) * SECTOR_SIZE;
        let part_bytes = (PART_SECTORS as u64) * SECTOR_SIZE;

        let tmp = tempfile::tempdir().expect("tempdir");
        let backup_folder = tmp.path().join("mybackup");
        std::fs::create_dir(&backup_folder).unwrap();
        let source_path = tmp.path().join("source.img");

        let mut data = vec![0u8; total_bytes as usize];
        data[..512].copy_from_slice(&build_test_mbr(PART_SECTORS));
        for i in 0..(part_bytes as usize) {
            data[512 + i] = ((i % 251) as u8).wrapping_add(1);
        }
        std::fs::write(&source_path, &data).unwrap();

        let source_file = File::open(&source_path).unwrap();
        let source_size = source_file.metadata().unwrap().len();
        let mut br = BufReader::new(source_file.try_clone().unwrap());
        let table = PartitionTable::detect(&mut br).expect("detect MBR");
        let partitions = table.partitions();
        let mbr_bytes = {
            let mut buf = [0u8; 512];
            buf.copy_from_slice(&data[..512]);
            buf
        };
        let output_base = backup_folder.join("mybackup");
        let inputs = SingleFileChdInputs {
            keep_swap: true,
            source_file: &source_file,
            source_size,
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
        };
        let mut log_cb = |_: &str| {};
        let mut progress_cb = |_: u64| {};
        let cancel_check = || false;
        let result = run_via_staging(
            inputs,
            &mut progress_cb,
            &cancel_check,
            &mut log_cb,
            &mut |_, _| {},
            &mut |_| {},
            None,
        )
        .expect("single-file CHD backup");

        let real_part_checksum = result.partition_ranges[0].checksum.clone();
        let real_container_sha1 = result.container_sha1.clone();

        // Write a metadata.json with intentionally-stale checksums.
        let metadata = BackupMetadata {
            version: 1,
            created: "2026-05-05T00:00:00Z".to_string(),
            source_device: source_path.display().to_string(),
            source_size_bytes: source_size,
            partition_table_type: "MBR".to_string(),
            checksum_type: "sha256".to_string(),
            compression_type: "chd".to_string(),
            split_size_mib: None,
            sector_by_sector: false,
            layout: BackupLayout::SingleFileChd,
            container: Some(result.container_filename.clone()),
            container_logical_size: Some(result.container_logical_size),
            container_sha1: Some("stale-container-sha1".to_string()),
            size_policy: None,
            alignment: AlignmentMetadata {
                detected_type: "None".to_string(),
                first_partition_lba: 1,
                alignment_sectors: 0,
                heads: 0,
                sectors_per_track: 0,
            },
            partitions: vec![PartitionMetadata {
                index: 0,
                type_name: "Linux".to_string(),
                partition_type_byte: 0x83,
                start_lba: 1,
                start_byte: None,
                original_size_bytes: part_bytes,
                imaged_size_bytes: part_bytes,
                compressed_files: vec![],
                checksum: "stale-partition-checksum".to_string(),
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
        let metadata_path = backup_folder.join("metadata.json");
        std::fs::write(
            &metadata_path,
            serde_json::to_string_pretty(&metadata).unwrap(),
        )
        .unwrap();

        // Run the helper and re-read.
        refresh_metadata_after_edit(&backup_folder, &mut |_| {}).expect("refresh metadata");

        let after: BackupMetadata =
            serde_json::from_str(&std::fs::read_to_string(&metadata_path).unwrap()).unwrap();
        assert_eq!(
            after.partitions[0].checksum, real_part_checksum,
            "partition checksum must be refreshed to the live CHD value",
        );
        assert_eq!(
            after.container_sha1.as_deref(),
            Some(real_container_sha1.as_str()),
            "container_sha1 must be refreshed to the live CHD value",
        );
    }

    /// Stage 8a: re-export a raw image to a CHD with no resize plan.
    /// Verifies the destination filename matches what the user asked for
    /// and the bytes round-trip.
    #[test]
    fn run_export_no_resize_round_trips_raw_to_chd() {
        const TOTAL_SECTORS: u32 = 8192;
        const PART_SECTORS: u32 = 4095;
        const SECTOR_SIZE: u64 = 512;
        let total_bytes = (TOTAL_SECTORS as u64) * SECTOR_SIZE;

        let tmp = tempfile::tempdir().unwrap();
        let source_path = tmp.path().join("source.img");

        let mut data = vec![0u8; total_bytes as usize];
        data[..512].copy_from_slice(&build_test_mbr(PART_SECTORS));
        for i in 0..(PART_SECTORS as u64 * SECTOR_SIZE) as usize {
            data[512 + i] = ((i % 251) as u8).wrapping_add(13);
        }
        std::fs::write(&source_path, &data).unwrap();

        let mut br = BufReader::new(File::open(&source_path).unwrap());
        let table = PartitionTable::detect(&mut br).unwrap();
        let partitions = table.partitions();
        let mbr_bytes: [u8; 512] = data[..512].try_into().unwrap();

        let dest_path = tmp.path().join("export.chd");
        let mut log_buf: Vec<String> = Vec::new();
        let mut log_cb = |s: &str| log_buf.push(s.to_string());
        let mut progress_cb = |_: u64| {};
        let cancel = || false;

        run_export(
            SingleFileChdExportInputs {
                source_path: &source_path,
                partition_table: &table,
                partitions: &partitions,
                source_partition_table_bytes: &mbr_bytes,
                alignment_sectors: 0,
                dest_path: &dest_path,
                chd_options: None,
                is_dvd: false,
                resize_targets: None,
            },
            &mut progress_cb,
            &cancel,
            &mut log_cb,
        )
        .expect("run_export no-resize");

        assert!(
            dest_path.exists(),
            "export must produce {}",
            dest_path.display()
        );
        let mut reader = ChdReader::open(&dest_path).unwrap();
        let mut readback = vec![0u8; total_bytes as usize];
        reader.read_exact(&mut readback).unwrap();
        assert_eq!(
            readback, data,
            "no-resize re-export must round-trip the source byte-for-byte",
        );
    }

    /// Stage 8a: re-export a raw image with a per-partition shrink plan.
    /// Verifies the output's MBR carries the new partition size and the
    /// (smaller) partition body bytes match the source's prefix.
    #[test]
    fn run_export_with_resize_shrinks_partition() {
        const TOTAL_SECTORS: u32 = 8192;
        const PART_SECTORS: u32 = 4095;
        const NEW_PART_SECTORS: u32 = 2048;
        const SECTOR_SIZE: u64 = 512;
        let total_bytes = (TOTAL_SECTORS as u64) * SECTOR_SIZE;
        let new_part_bytes = (NEW_PART_SECTORS as u64) * SECTOR_SIZE;

        let tmp = tempfile::tempdir().unwrap();
        let source_path = tmp.path().join("source.img");

        let mut data = vec![0u8; total_bytes as usize];
        data[..512].copy_from_slice(&build_test_mbr(PART_SECTORS));
        for i in 0..(PART_SECTORS as u64 * SECTOR_SIZE) as usize {
            data[512 + i] = ((i % 251) as u8).wrapping_add(19);
        }
        std::fs::write(&source_path, &data).unwrap();

        let mut br = BufReader::new(File::open(&source_path).unwrap());
        let table = PartitionTable::detect(&mut br).unwrap();
        let partitions = table.partitions();
        let mbr_bytes: [u8; 512] = data[..512].try_into().unwrap();

        let dest_path = tmp.path().join("export.chd");
        let resize_targets = vec![(0usize, new_part_bytes)];
        let mut log_buf: Vec<String> = Vec::new();
        let mut log_cb = |s: &str| log_buf.push(s.to_string());
        let mut progress_cb = |_: u64| {};
        let cancel = || false;

        run_export(
            SingleFileChdExportInputs {
                source_path: &source_path,
                partition_table: &table,
                partitions: &partitions,
                source_partition_table_bytes: &mbr_bytes,
                alignment_sectors: 0,
                dest_path: &dest_path,
                chd_options: None,
                is_dvd: false,
                resize_targets: Some(&resize_targets),
            },
            &mut progress_cb,
            &cancel,
            &mut log_cb,
        )
        .expect("run_export with resize");

        let mut reader = ChdReader::open(&dest_path).unwrap();
        // MBR entry should reflect the new size.
        let mut head = [0u8; 512];
        reader.read_exact(&mut head).unwrap();
        let entry_size_lba = u32::from_le_bytes([
            head[0x1BE + 12],
            head[0x1BE + 13],
            head[0x1BE + 14],
            head[0x1BE + 15],
        ]);
        assert_eq!(
            entry_size_lba as u64, NEW_PART_SECTORS as u64,
            "MBR entry size must be the new size after resize",
        );
        // Partition body prefix should match the source's first
        // `new_part_bytes` of partition data.
        reader.seek(SeekFrom::Start(SECTOR_SIZE)).unwrap();
        let mut body = vec![0u8; new_part_bytes as usize];
        reader.read_exact(&mut body).unwrap();
        assert_eq!(
            body,
            data[512..(512 + new_part_bytes as usize)],
            "shrunk partition body must match source prefix",
        );
    }

    /// Stage 8a: estimate sums partition sizes + adds a head/tail
    /// allowance for the resize path; output_bytes uses the supplied CHD
    /// file size when provided.
    #[test]
    fn estimate_export_disk_usage_matches_partition_layout() {
        const TOTAL_SECTORS: u32 = 8192;
        const PART_SECTORS: u32 = 4095;
        let mbr_bytes = build_test_mbr(PART_SECTORS);
        let mut br = std::io::Cursor::new(mbr_bytes.to_vec());
        let table = PartitionTable::detect(&mut br).unwrap();
        let partitions = table.partitions();

        let est_no_resize = estimate_export_disk_usage(
            (TOTAL_SECTORS as u64) * 512,
            Some(123_456_789),
            &partitions,
            false,
        );
        assert_eq!(est_no_resize.scratch_bytes, 0);
        assert_eq!(est_no_resize.output_bytes, 123_456_789);

        let est_resize = estimate_export_disk_usage(
            (TOTAL_SECTORS as u64) * 512,
            Some(123_456_789),
            &partitions,
            true,
        );
        // Sum of partition sizes + 1 MiB head/tail allowance.
        let sum: u64 = partitions.iter().map(|p| p.size_bytes).sum();
        assert_eq!(est_resize.scratch_bytes, sum + 1024 * 1024);
        assert_eq!(est_resize.output_bytes, 123_456_789);
        assert_eq!(est_resize.required_total(), sum + 1024 * 1024 + 123_456_789,);
    }

    /// Commit 1a: `assemble_from_staging` reads a zstd-staged partition
    /// body and emits a CHD whose decompressed image matches the source.
    /// Builds a synthetic 4 MiB MBR disk with one partition, writes the
    /// partition body to `<staging>/partition-0.zst`, runs the assembler,
    /// and verifies the round-trip.
    #[test]
    fn assemble_from_staging_round_trip_mbr_single_partition() {
        const TOTAL_SECTORS: u32 = 8192;
        const PART_SECTORS: u32 = 4095;
        const SECTOR_SIZE: u64 = 512;
        let total_bytes = (TOTAL_SECTORS as u64) * SECTOR_SIZE;
        let part_bytes = (PART_SECTORS as u64) * SECTOR_SIZE;

        let tmp = tempfile::tempdir().expect("tempdir");
        let staging = tmp.path().join("staging");
        std::fs::create_dir(&staging).unwrap();

        // Build the source bytes (MBR + body + zero tail) just so we can
        // compare against the decompressed CHD. Only the MBR + body are
        // fed to the assembler; the tail is zero-filled by the stream
        // builder.
        let mut data = vec![0u8; total_bytes as usize];
        let mbr = build_test_mbr(PART_SECTORS);
        data[..512].copy_from_slice(&mbr);
        for i in 0..(part_bytes as usize) {
            data[512 + i] = ((i % 251) as u8).wrapping_add(1);
        }

        // Stage the partition body as partition-0.zst.
        let body = &data[512..(512 + part_bytes as usize)];
        let staged_path = staging.join("partition-0.zst");
        {
            let f = File::create(&staged_path).unwrap();
            let mut enc = crate::rbformats::zstd_compat::ZstdEncoder::new(f, 3).unwrap();
            enc.write_all(body).unwrap();
            enc.finish().unwrap();
        }

        // Parse the synthesised MBR the same way `run_backup` would.
        let mut br = std::io::Cursor::new(mbr.to_vec());
        let table = PartitionTable::detect(&mut br).unwrap();
        let partitions = table.partitions();
        assert_eq!(partitions.len(), 1);

        // No resize: plan mirrors the source layout.
        let part = &partitions[0];
        let plans = vec![PartitionResizePlan {
            index: part.index,
            old_start_lba: part.start_lba,
            old_size_bytes: part.size_bytes,
            new_start_lba: part.start_lba,
            new_size_bytes: part.size_bytes,
            needs_data_move: false,
            move_delta_bytes: 0,
        }];

        let output_base = tmp.path().join("disk");
        let inputs = AssembleFromStagingInputs {
            staging_dir: &staging,
            plans: &plans,
            source_partition_table_bytes: &mbr,
            partition_table: &table,
            partition_filter: None,
            partitions: &partitions,
            source_size: total_bytes,
            output_base: &output_base,
            chd_options: None,
            is_dvd: false,
            alignment_sectors: 0,
            source_head_region: &[],
            head_is_patched: false,
            checksum_type: crate::backup::ChecksumType::Sha256,
        };

        let mut log_buf: Vec<String> = Vec::new();
        let mut log_cb = |s: &str| log_buf.push(s.to_string());
        let mut progress_seen: u64 = 0;
        let mut progress_cb = |n: u64| progress_seen = progress_seen.max(n);
        let cancel_check = || false;

        let result = assemble_from_staging(
            inputs,
            &mut progress_cb,
            &cancel_check,
            &mut log_cb,
            &mut |_, _| {},
        )
        .expect("assemble_from_staging");

        // No-op plan → envelope = source_size (matches legacy run's
        // behaviour for "no resize" backups).
        assert_eq!(result.container_filename, "disk.chd");
        assert_eq!(result.container_logical_size, total_bytes);
        assert_eq!(result.partition_ranges.len(), 1);
        assert_eq!(result.partition_ranges[0].offset_in_disk, 512);
        assert_eq!(result.partition_ranges[0].length, part_bytes);
        assert!(progress_seen > 0, "progress callback never fired");

        let chd_path = tmp.path().join("disk.chd");
        let mut reader = ChdReader::open(&chd_path).expect("reopen CHD");
        let mut readback = vec![0u8; total_bytes as usize];
        reader.read_exact(&mut readback).expect("read full CHD");
        assert_eq!(
            readback, data,
            "assembled CHD must round-trip the synthesised disk image byte-for-byte",
        );
    }

    /// A partitionless volume is the disk: logical size equals the source size,
    /// the one body sits at byte 0, and nothing is written ahead of it.
    #[test]
    fn run_via_staging_round_trip_superfloppy_no_resize() {
        const TOTAL_SECTORS: u32 = 2880;
        const SECTOR_SIZE: u64 = 512;
        let total_bytes = (TOTAL_SECTORS as u64) * SECTOR_SIZE;

        let tmp = tempfile::tempdir().expect("tempdir");
        let source_path = tmp.path().join("floppy.img");

        // Not a filesystem the compact readers know, so the body goes through
        // raw passthrough and the readback has to match every byte.
        let data: Vec<u8> = (0..total_bytes as usize)
            .map(|i| ((i * 7) % 251) as u8)
            .collect();
        std::fs::write(&source_path, &data).unwrap();

        let source_file = File::open(&source_path).unwrap();
        let table = PartitionTable::None {
            size_bytes: total_bytes,
            fs_hint: "Unknown".into(),
        };
        let partitions = table.partitions();
        assert_eq!(partitions.len(), 1);
        assert_eq!(partitions[0].start_lba, 0);

        let mut sector0 = [0u8; 512];
        sector0.copy_from_slice(&data[..512]);

        let output_base = tmp.path().join("disk");
        let inputs = SingleFileChdInputs {
            keep_swap: true,
            source_file: &source_file,
            source_size: total_bytes,
            source_partition_table_bytes: &sector0,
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
        };

        let mut log_buf: Vec<String> = Vec::new();
        let mut log_cb = |s: &str| log_buf.push(s.to_string());
        let mut progress_cb = |_: u64| {};
        let cancel_check = || false;

        let result = run_via_staging(
            inputs,
            &mut progress_cb,
            &cancel_check,
            &mut log_cb,
            &mut |_, _| {},
            &mut |_| {},
            None,
        )
        .expect("run_via_staging on a partitionless volume");

        assert_eq!(result.container_filename, "disk.chd");
        assert_eq!(result.container_logical_size, total_bytes);
        assert_eq!(result.partition_ranges.len(), 1);
        assert_eq!(result.partition_ranges[0].offset_in_disk, 0);
        assert_eq!(result.partition_ranges[0].length, total_bytes);

        let chd_path = tmp.path().join("disk.chd");
        let mut reader = ChdReader::open(&chd_path).expect("reopen CHD");
        let mut readback = vec![0u8; total_bytes as usize];
        reader.read_exact(&mut readback).expect("read full CHD");
        assert_eq!(
            readback, data,
            "a partitionless volume must round-trip the whole image byte-for-byte",
        );
        let joined = log_buf.join("\n");
        assert!(
            joined.contains("partitionless volume"),
            "log must say no table was written; got: {joined}",
        );
    }

    /// A resize on a verbatim-head scheme is applied before staging: the CHD
    /// carries the rewritten label, the bodies where it says, and the drive's size.
    #[test]
    fn run_export_with_resize_rewrites_a_verbatim_label() {
        use crate::partition::provision::{self, Geometry, PartSpec};
        use crate::partition::type_catalog::TableKind;
        const DISK: u64 = 64 * 1024 * 1024;
        for kind in [
            TableKind::Sun,
            TableKind::Next,
            TableKind::Sgi,
            TableKind::SgiDkLabel,
            TableKind::Atari,
            TableKind::X68k,
        ] {
            let tmp = tempfile::tempdir().unwrap();
            let source_path = tmp.path().join("disk.img");
            let geometry = Geometry::default();
            let align = provision::default_align(kind, geometry);
            let specs = vec![
                PartSpec {
                    size: Some(16 * 1024 * 1024),
                    ..Default::default()
                },
                PartSpec {
                    size: None,
                    ..Default::default()
                },
            ];
            let placed = provision::place(&specs, kind, DISK, align, geometry).unwrap();
            {
                let mut file = File::create(&source_path).unwrap();
                file.set_len(DISK).unwrap();
                provision::write_table(&mut file, kind, &placed, DISK, geometry).unwrap();
            }
            let mut br = BufReader::new(File::open(&source_path).unwrap());
            let table = PartitionTable::detect(&mut br).unwrap();
            let name = table.type_name();
            let partitions = table.partitions();
            assert_eq!(partitions.len(), 2, "{name}");
            let mut sector0 = [0u8; 512];
            br.seek(SeekFrom::Start(0)).unwrap();
            br.read_exact(&mut sector0).unwrap();

            let dest_path = tmp.path().join("export.chd");
            let targets = vec![(partitions[0].index, 4 * 1024 * 1024u64)];
            let mut log_buf: Vec<String> = Vec::new();
            let mut log_cb = |s: &str| log_buf.push(s.to_string());
            run_export(
                SingleFileChdExportInputs {
                    source_path: &source_path,
                    partition_table: &table,
                    partitions: &partitions,
                    source_partition_table_bytes: &sector0,
                    alignment_sectors: 0,
                    dest_path: &dest_path,
                    chd_options: None,
                    is_dvd: false,
                    resize_targets: Some(&targets),
                },
                &mut |_| {},
                &|| false,
                &mut log_cb,
            )
            .unwrap_or_else(|e| panic!("{name}: {e:#}"));

            let mut reader = ChdReader::open(&dest_path).unwrap();
            assert_eq!(
                reader.logical_size(),
                DISK,
                "{name}: the image keeps the drive's size"
            );
            let mut image = vec![0u8; DISK as usize];
            reader.read_exact(&mut image).unwrap();
            let again = PartitionTable::detect(&mut std::io::Cursor::new(image)).unwrap();
            let after = again.partitions();
            assert_eq!(after.len(), 2, "{name}");
            assert!(
                after[0].size_bytes < partitions[0].size_bytes,
                "{name}: the first partition must have shrunk"
            );
            assert!(
                after[1].start_lba < partitions[1].start_lba,
                "{name}: the second partition must have moved down"
            );
            assert!(
                log_buf.iter().any(|l| l.contains("rewritten")),
                "{name}: the label rewrite must be logged: {log_buf:?}"
            );
        }
    }

    /// Commit 1b: `run_via_staging` (no resize, MBR, raw passthrough)
    /// produces a CHD that round-trips the source disk. Exercises the
    /// full stage-then-assemble cycle end-to-end and verifies the
    /// staging dir is cleaned up afterwards.
    #[test]
    fn run_via_staging_round_trip_mbr_no_resize() {
        const TOTAL_SECTORS: u32 = 8192;
        const PART_SECTORS: u32 = 4095;
        const SECTOR_SIZE: u64 = 512;
        let total_bytes = (TOTAL_SECTORS as u64) * SECTOR_SIZE;
        let part_bytes = (PART_SECTORS as u64) * SECTOR_SIZE;

        let tmp = tempfile::tempdir().expect("tempdir");
        let source_path = tmp.path().join("source.img");

        let mut data = vec![0u8; total_bytes as usize];
        data[..512].copy_from_slice(&build_test_mbr(PART_SECTORS));
        for i in 0..(part_bytes as usize) {
            data[512 + i] = ((i % 251) as u8).wrapping_add(1);
        }
        std::fs::write(&source_path, &data).unwrap();

        let source_file = File::open(&source_path).unwrap();
        let source_size = source_file.metadata().unwrap().len();
        let mut br = BufReader::new(source_file.try_clone().unwrap());
        let table = PartitionTable::detect(&mut br).unwrap();
        let partitions = table.partitions();
        assert_eq!(partitions.len(), 1);

        let mbr_bytes = {
            let mut buf = [0u8; 512];
            buf.copy_from_slice(&data[..512]);
            buf
        };

        let output_base = tmp.path().join("disk");
        let inputs = SingleFileChdInputs {
            keep_swap: true,
            source_file: &source_file,
            source_size,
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
        };

        let mut log_buf: Vec<String> = Vec::new();
        let mut log_cb = |s: &str| log_buf.push(s.to_string());
        let mut progress_seen: u64 = 0;
        let mut progress_cb = |n: u64| progress_seen = progress_seen.max(n);
        let cancel_check = || false;

        let result = run_via_staging(
            inputs,
            &mut progress_cb,
            &cancel_check,
            &mut log_cb,
            &mut |_, _| {},
            &mut |_| {},
            None,
        )
        .expect("run_via_staging");

        // No-op plan → envelope = source_size, byte-for-byte round-trip.
        assert_eq!(result.container_filename, "disk.chd");
        assert_eq!(result.container_logical_size, total_bytes);
        assert_eq!(result.partition_ranges.len(), 1);
        assert_eq!(result.partition_ranges[0].offset_in_disk, 512);
        assert_eq!(result.partition_ranges[0].length, part_bytes);
        assert!(progress_seen > 0, "progress callback never fired");

        let chd_path = tmp.path().join("disk.chd");
        let mut reader = ChdReader::open(&chd_path).expect("reopen CHD");
        let mut readback = vec![0u8; total_bytes as usize];
        reader.read_exact(&mut readback).expect("read full CHD");
        assert_eq!(
            readback, data,
            "run_via_staging must round-trip the source disk byte-for-byte",
        );

        // Log explains how the partition was read: our 0x83 partition has no
        // compact reader, so it must fall back to raw passthrough.
        let joined = log_buf.join("\n");
        assert!(
            joined.contains("raw passthrough") || joined.contains("compact reader"),
            "log must explain how partition was read; got: {joined}",
        );

        // Staging dir must be gone — tempfile::TempDir's drop runs on
        // success. Glob for any leftover ".rb-chd-staging-*" sibling.
        let parent = output_base.parent().unwrap();
        for entry in std::fs::read_dir(parent).unwrap() {
            let name = entry.unwrap().file_name();
            let s = name.to_string_lossy();
            assert!(
                !s.starts_with(".rb-chd-staging-"),
                "staging dir leaked: {s}",
            );
        }
    }

    /// APM round-trip through the staging path. Mirrors
    /// `end_to_end_round_trip_apm` but exercises `run_via_staging`
    /// instead of `run` to confirm the head region is captured eagerly
    /// and overlaid with patched DDR + entries on the assembly side.
    #[test]
    fn run_via_staging_round_trip_apm() {
        const TOTAL_BLOCKS: u64 = 8192;
        const SECTOR: u64 = 512;
        let total_bytes = TOTAL_BLOCKS * SECTOR;

        let mut data = vec![0u8; total_bytes as usize];
        const DDR_SIG: u16 = 0x4552;
        data[0..2].copy_from_slice(&DDR_SIG.to_be_bytes());
        data[2..4].copy_from_slice(&512u16.to_be_bytes());
        data[4..8].copy_from_slice(&(TOTAL_BLOCKS as u32).to_be_bytes());

        const ENTRY_SIG: u16 = 0x504D;
        let entries = [
            ("Apple", "Apple_partition_map", 1u32, 2u32),
            ("MacOS", "Apple_HFS", 64u32, 4096u32),
        ];
        for (i, (name, ptype, start, count)) in entries.iter().enumerate() {
            let off = (1 + i) * 512;
            data[off..off + 2].copy_from_slice(&ENTRY_SIG.to_be_bytes());
            data[off + 4..off + 8].copy_from_slice(&(entries.len() as u32).to_be_bytes());
            data[off + 8..off + 12].copy_from_slice(&start.to_be_bytes());
            data[off + 12..off + 16].copy_from_slice(&count.to_be_bytes());
            let nb = name.as_bytes();
            data[off + 16..off + 16 + nb.len()].copy_from_slice(nb);
            let tb = ptype.as_bytes();
            data[off + 48..off + 48 + tb.len()].copy_from_slice(tb);
            data[off + 84..off + 88].copy_from_slice(&count.to_be_bytes());
            data[off + 88..off + 92].copy_from_slice(&0x33u32.to_be_bytes());
        }
        let part_offset = 64usize * 512;
        let part_len = 4096usize * 512;
        for i in 0..part_len {
            data[part_offset + i] = ((i % 251) as u8).wrapping_add(2);
        }

        let tmp = tempfile::tempdir().unwrap();
        let source_path = tmp.path().join("source.img");
        std::fs::write(&source_path, &data).unwrap();
        let source_file = File::open(&source_path).unwrap();

        let mut br = BufReader::new(source_file.try_clone().unwrap());
        let table = PartitionTable::detect(&mut br).expect("detect APM");
        assert!(matches!(table, PartitionTable::Apm(_)));
        let partitions = table.partitions();

        let output_base = tmp.path().join("disk");
        let mbr_bytes: [u8; 512] = data[..512].try_into().unwrap();
        let mut log_buf: Vec<String> = Vec::new();
        let mut log_cb = |s: &str| log_buf.push(s.to_string());
        let mut progress_cb = |_: u64| {};
        let cancel = || false;

        let result = run_via_staging(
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
            &cancel,
            &mut log_cb,
            &mut |_, _| {},
            &mut |_| {},
            None,
        )
        .expect("APM run_via_staging");
        // No-op plan → envelope equals source disk size.
        assert_eq!(result.container_logical_size, total_bytes);

        let chd_path = tmp.path().join("disk.chd");
        let mut reader = ChdReader::open(&chd_path).unwrap();
        let extent = result.container_logical_size as usize;
        let mut readback = vec![0u8; extent];
        reader.read_exact(&mut readback).unwrap();

        // No-op backup (envelope == source size), so the head region — DDR +
        // both APM entries — round-trips verbatim; nothing is patched.
        assert_eq!(
            &readback[..1024],
            &data[..1024],
            "DDR + first APM entry mismatch",
        );
        // Partition body survives at its declared offset.
        assert_eq!(
            &readback[part_offset..part_offset + part_len],
            &data[part_offset..part_offset + part_len],
            "APM partition body mismatch after run_via_staging",
        );

        let mut br2 = BufReader::new(std::io::Cursor::new(readback));
        let detected = PartitionTable::detect(&mut br2).expect("re-detect APM");
        assert!(
            matches!(detected, PartitionTable::Apm(_)),
            "round-tripped CHD should still parse as APM, got {}",
            detected.type_name(),
        );
    }

    /// HFS+ defrag-clone producer-thread error propagation: when the
    /// caller flags a partition as a clone target but the underlying
    /// bytes aren't valid HFS+, the producer thread's open error
    /// surfaces back to `run_via_staging`'s caller (rather than being
    /// swallowed or surfacing as a generic broken-pipe). Exercises the
    /// `producer.join()` path and the producer/consumer error
    /// reconciliation.
    #[test]
    fn run_via_staging_propagates_hfsplus_clone_producer_errors() {
        const PART_SECTORS: u32 = 4095;
        let mbr = build_test_mbr(PART_SECTORS);
        let mut br = std::io::Cursor::new(mbr.to_vec());
        let table = PartitionTable::detect(&mut br).unwrap();
        let partitions = table.partitions();
        let tmp = tempfile::tempdir().unwrap();
        let source_path = tmp.path().join("source.img");
        // All zeros — no valid HFS+ volume header, so the producer
        // thread's HfsPlusFilesystem::open call must fail.
        std::fs::write(&source_path, vec![0u8; ((PART_SECTORS as usize) + 1) * 512]).unwrap();
        let source_file = File::open(&source_path).unwrap();
        let source_size = source_file.metadata().unwrap().len();
        let output_base = tmp.path().join("disk");
        let clone_targets = vec![(
            partitions[0].index,
            partitions[0].size_bytes,
            fs::DefragCloneShape::Flat,
        )];
        let inputs = SingleFileChdInputs {
            keep_swap: true,
            source_file: &source_file,
            source_size,
            source_partition_table_bytes: &mbr,
            partition_table: &table,
            partitions: &partitions,
            partition_filter: None,
            sector_by_sector: false,
            chd_options: None,
            is_dvd: false,
            output_base: &output_base,
            resize_targets: None,
            hfsplus_clone_targets: Some(&clone_targets),
            alignment_sectors: 0,
            checksum_type: crate::backup::ChecksumType::Sha256,
        };
        let err = run_via_staging(
            inputs,
            &mut |_| {},
            &|| false,
            &mut |_| {},
            &mut |_, _| {},
            &mut |_| {},
            None,
        )
        .expect_err("invalid HFS+ source must surface a clone-producer error");
        let msg = format!("{err:#}");
        // Error chain should reference either the clone pipeline or the
        // HFS+ open. We don't pin to a specific layer since the exact
        // chain depends on which side races to fail first.
        assert!(
            msg.to_ascii_lowercase().contains("hfs+")
                || msg.to_ascii_lowercase().contains("defrag-clone"),
            "error message must reference HFS+ / defrag-clone path: {msg}",
        );
    }
}
