//! Size strings and the free space between partitions.

use super::*;

/// Parse a human-friendly size string — the inverse of [`format_size`].
/// Accepts plain bytes plus `B`/`K`/`KiB`/`M`/`MiB`/`G`/`GiB` suffixes.
pub fn parse_size(s: &str) -> anyhow::Result<u64> {
    let s = s.trim();
    if s.is_empty() {
        anyhow::bail!("empty size");
    }
    let (num_part, mult): (&str, u64) =
        if let Some(rest) = s.strip_suffix("KiB").or_else(|| s.strip_suffix('K')) {
            (rest, 1024)
        } else if let Some(rest) = s.strip_suffix("MiB").or_else(|| s.strip_suffix('M')) {
            (rest, 1024 * 1024)
        } else if let Some(rest) = s.strip_suffix("GiB").or_else(|| s.strip_suffix('G')) {
            (rest, 1024 * 1024 * 1024)
        } else if let Some(rest) = s.strip_suffix('B') {
            (rest, 1)
        } else {
            (s, 1)
        };
    let n: u64 = num_part
        .trim()
        .parse()
        .map_err(|_| anyhow::anyhow!("invalid size {s:?}"))?;
    n.checked_mul(mult)
        .ok_or_else(|| anyhow::anyhow!("size {s:?} overflows u64"))
}

/// An unallocated byte range between (or after) partitions.
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub struct FreeRegion {
    pub start_lba: u64,
    pub size_bytes: u64,
}

impl FreeRegion {
    pub fn start_byte(&self) -> u64 {
        self.start_lba * 512
    }
}

/// Every unallocated gap on a `disk_size_bytes` disk, in disk order.
///
/// Extended containers are skipped so their logical children account for the
/// space instead of double-counting it. Overlapping entries collapse into the
/// running high-water mark rather than producing negative gaps.
pub fn free_regions(partitions: &[PartitionInfo], disk_size_bytes: u64) -> Vec<FreeRegion> {
    free_regions_from_ranges(
        partitions
            .iter()
            .filter(|p| !p.is_extended_container && p.size_bytes > 0)
            .map(|p| {
                let start = p.start_lba.saturating_mul(512);
                (start, start.saturating_add(p.size_bytes))
            }),
        disk_size_bytes,
    )
}

/// [`free_regions`] over raw `(start_byte, end_byte)` ranges, for callers
/// holding a pending layout rather than a parsed partition list.
pub fn free_regions_from_ranges(
    used: impl IntoIterator<Item = (u64, u64)>,
    disk_size_bytes: u64,
) -> Vec<FreeRegion> {
    let mut used: Vec<(u64, u64)> = used.into_iter().collect();
    used.sort_unstable();

    let mut regions = Vec::new();
    let mut cursor = 0u64;
    for (start, end) in used {
        if start > cursor {
            regions.push(FreeRegion {
                start_lba: cursor / 512,
                size_bytes: start - cursor,
            });
        }
        cursor = cursor.max(end);
    }
    if disk_size_bytes > cursor {
        regions.push(FreeRegion {
            start_lba: cursor / 512,
            size_bytes: disk_size_bytes - cursor,
        });
    }
    regions
}

/// The largest gap a new partition could occupy, or `None` when the disk is
/// full. Gaps reaching below `min_start_lba` are clamped up to it, so the
/// caller can fence off the partition-table / boot area at the head of the
/// disk instead of being offered a start LBA that would overwrite it.
pub fn largest_free_region(
    partitions: &[PartitionInfo],
    disk_size_bytes: u64,
    min_start_lba: u64,
) -> Option<FreeRegion> {
    free_regions(partitions, disk_size_bytes)
        .into_iter()
        .filter_map(|r| {
            if r.start_lba >= min_start_lba {
                return Some(r);
            }
            let shift = (min_start_lba - r.start_lba) * 512;
            r.size_bytes
                .checked_sub(shift)
                .filter(|s| *s > 0)
                .map(|s| FreeRegion {
                    start_lba: min_start_lba,
                    size_bytes: s,
                })
        })
        .max_by_key(|r| r.size_bytes)
}
