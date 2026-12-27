//! A volume group's logical volumes in Resize Image: what each holds, how far it shrinks or
//! grows, and the per-LV resize the engine runs around the physical volume's own resize.
//!
//! An LV grows from the group's free extents (`part_tables::lvm::{aix,hpux}::grow_lv`), then its
//! filesystem grows into them: AIX JFS by whole allocation groups (`fs_unix::jfs1_trim::grow`),
//! HP-UX VxFS (`vxfs_edit::trim::grow`) and HFS (`ufs_resize`). Paging and swap only change size.
//! Shrinks run before the physical volume's resize and grows after it, so a grow can use extents
//! the disk only has once it is bigger. See docs/grow_survey.md section 9.

use std::io::{Read, Seek};

use anyhow::{bail, Context, Result};
use part_tables::lvm::pv_resize::PvGeometry;
use part_tables::lvm::{ExtentReader, LogicalVolume};

use crate::partition::PartitionTable;
use disk_core::display::format_size;

/// Paging or swap space kept at the least: it holds no data.
pub const SWAP_KEEP: u64 = 64 << 20;

/// What a logical volume holds, as the engine resizes it.
#[derive(Debug, Clone, Copy, PartialEq, Eq, serde::Serialize, serde::Deserialize)]
pub enum LvKind {
    Jfs,
    Vxfs,
    Hfs,
    /// Paging (AIX) or swap and dump (HP-UX): no filesystem, only its size.
    Swap,
}

impl LvKind {
    pub fn label(self) -> &'static str {
        match self {
            LvKind::Jfs => "JFS",
            LvKind::Vxfs => "VxFS",
            LvKind::Hfs => "HFS",
            LvKind::Swap => "swap",
        }
    }
}

/// One logical volume as the wizard shows it.
#[derive(Debug, Clone, PartialEq, Eq, serde::Serialize, serde::Deserialize)]
pub struct LvProbe {
    pub lv: u32,
    /// `hd2 (/usr, JFS)`.
    pub label: String,
    pub size: u64,
    pub minimum: Option<u64>,
    pub maximum: Option<u64>,
    /// Why it keeps its size (a boot image, a log, content this does not know).
    pub fixed: Option<String>,
    pub kind: Option<LvKind>,
}

fn volumes(table: &PartitionTable) -> Option<(&[(u32, LogicalVolume)], u64)> {
    match table {
        PartitionTable::AixLvm(l) => Some((l.volumes.as_slice(), l.pp_size)),
        PartitionTable::HpuxLvm(l) => Some((l.volumes.as_slice(), l.pe_size)),
        _ => None,
    }
}

fn round_up(v: u64, unit: u64) -> u64 {
    v.div_ceil(unit) * unit
}

fn cstr(b: &[u8]) -> String {
    String::from_utf8_lossy(b.split(|&c| c == 0).next().unwrap_or(&[]))
        .trim()
        .to_string()
}

/// Every LV the table lists, `(LV number, name, size)`, for rows the wizard shows before it probes.
pub fn listed(table: &PartitionTable) -> Vec<(u32, String, u64)> {
    volumes(table).map_or_else(Vec::new, |(v, _)| {
        v.iter()
            .map(|(lv, vol)| (*lv, vol.name.clone(), vol.size_bytes))
            .collect()
    })
}

/// The single-disk group's geometry: how many extents a disk of a given size holds.
pub fn geometry<R: Read + Seek>(
    table: &PartitionTable,
    file: &mut R,
    disk: u64,
) -> Result<PvGeometry> {
    Ok(match table {
        PartitionTable::AixLvm(_) => part_tables::lvm::aix::geometry(file, disk)?,
        PartitionTable::HpuxLvm(_) => part_tables::lvm::hpux::geometry(file)?,
        _ => bail!("not a volume group"),
    })
}

/// Every complete LV of the group, with what it holds and how far it resizes.
pub fn probe_lvs<R: Read + Seek + Send>(
    table: &PartitionTable,
    file: &mut R,
    disk: u64,
) -> Vec<LvProbe> {
    let Some((vols, ext)) = volumes(table) else {
        return Vec::new();
    };
    let aix_pinned = match table {
        PartitionTable::AixLvm(_) => {
            part_tables::lvm::aix::pinned_lvs(file, disk).unwrap_or_default()
        }
        _ => Vec::new(),
    };
    let aix_mirrored = match table {
        PartitionTable::AixLvm(_) => {
            part_tables::lvm::aix::mirrored_lvs(file, disk).unwrap_or_default()
        }
        _ => Vec::new(),
    };
    let swaps = hpux_swap_starts(table, file);
    let mut out = Vec::new();
    for (lv, vol) in vols {
        let mut p = LvProbe {
            lv: *lv,
            label: vol.name.clone(),
            size: vol.size_bytes,
            minimum: None,
            maximum: None,
            fixed: None,
            kind: None,
        };
        if !vol.complete {
            p.fixed = Some("not every extent is on this disk".into());
            out.push(p);
            continue;
        }
        match table {
            PartitionTable::AixLvm(_) => aix_probe(file, vol, ext, aix_pinned.contains(lv), &mut p),
            _ => hpux_probe(file, vol, ext, &swaps, &mut p),
        }
        // A mirrored LV's new LPs would get one copy: it shrinks here, and grows in AIX.
        if aix_mirrored.contains(lv) && p.fixed.is_none() {
            p.maximum = Some(vol.size_bytes);
        }
        out.push(p);
    }
    out
}

fn aix_probe<R: Read + Seek>(
    file: &mut R,
    vol: &LogicalVolume,
    pp: u64,
    pinned: bool,
    p: &mut LvProbe,
) {
    let kind = part_tables::lvm::aix::lv_kind(file, vol);
    match kind.as_deref() {
        _ if pinned => p.fixed = Some(format!("{}: the boot image keeps its size", vol.name)),
        Some("jfs") => {
            let mut r = ExtentReader::new(&mut *file, vol.runs.clone());
            let name = part_tables::lvm::pv_resize::read_at(&mut r, 4096 + 24, 6)
                .map(|b| cstr(&b))
                .unwrap_or_default();
            p.label = match name.is_empty() {
                true => format!("{} (JFS)", vol.name),
                false => format!("{} ({name}, JFS)", vol.name),
            };
            p.kind = Some(LvKind::Jfs);
            if let Ok(t) = fs_unix::jfs1_trim::trim_info(&mut r, 0) {
                p.minimum = Some(round_up(t.min_ags * t.ag_bytes, pp).min(vol.size_bytes));
            }
            match fs_unix::jfs1_trim::grow_info(&mut r, 0) {
                Ok(g) => p.maximum = Some((g.max_ags * g.ag_bytes).max(vol.size_bytes) / pp * pp),
                Err(e) => p.fixed = Some(format!("{}: {e}", vol.name)),
            }
        }
        Some("paging") => {
            p.label = format!("{} (paging)", vol.name);
            p.kind = Some(LvKind::Swap);
            p.minimum = Some(round_up(SWAP_KEEP, pp).min(vol.size_bytes));
        }
        Some(k) => p.fixed = Some(format!("{} ({k}) keeps its size", vol.name)),
        None => {
            p.fixed = Some(format!(
                "{} has no LV control block and keeps its size",
                vol.name
            ))
        }
    }
}

/// Where HP-UX's LIF `LABEL` puts swap and dump, so an LV starting there is swap.
fn hpux_swap_starts<R: Read + Seek>(table: &PartitionTable, file: &mut R) -> Vec<u64> {
    let PartitionTable::HpuxLvm(l) = table else {
        return Vec::new();
    };
    if !l.has_lif {
        return Vec::new();
    }
    let read = |f: &mut R, at: u64, n: usize| part_tables::lvm::pv_resize::read_at(f, at, n).ok();
    let be = |b: &[u8], o: usize| u32::from_be_bytes([b[o], b[o + 1], b[o + 2], b[o + 3]]) as u64;
    let Some(head) = read(file, 0, 256) else {
        return Vec::new();
    };
    let Some(dir) = read(file, be(&head, 8) * 256, 2048) else {
        return Vec::new();
    };
    let Some(label) = dir
        .chunks_exact(32)
        .find(|e| &e[0..10] == b"LABEL     ")
        .map(|e| be(e, 12) * 256)
    else {
        return Vec::new();
    };
    let Some(lab) = read(file, label, 256) else {
        return Vec::new();
    };
    // Swap and dump are the third and fourth `(start KiB, size KiB)` entries.
    [52usize, 68]
        .iter()
        .map(|&o| be(&lab, o) * 1024)
        .filter(|&s| s != 0)
        .collect()
}

fn hpux_probe<R: Read + Seek + Send>(
    file: &mut R,
    vol: &LogicalVolume,
    pe: u64,
    swaps: &[u64],
    p: &mut LvProbe,
) {
    let mut r = ExtentReader::new(&mut *file, vol.runs.clone());
    if fs_unix::vxfs::detect(&mut r, 0).is_some() {
        p.label = format!("{} (VxFS)", vol.name);
        p.kind = Some(LvKind::Vxfs);
        match fs_unix::vxfs_edit::trim::trim_info_ro(r, 0) {
            Ok(t) => {
                let used = t.min_blocks * t.bsize;
                p.minimum =
                    Some(round_up(used + super::hpux_headroom(used), pe).min(vol.size_bytes));
                p.maximum = Some((t.max_blocks * t.bsize).max(vol.size_bytes) / pe * pe);
            }
            Err(e) => p.fixed = Some(format!("{}: {e}", vol.name)),
        }
        return;
    }
    let sb = part_tables::lvm::pv_resize::read_at(&mut r, 8192, 1376).unwrap_or_default();
    let magic = sb
        .get(1372..1376)
        .map(|m| u32::from_be_bytes([m[0], m[1], m[2], m[3]]));
    if matches!(magic, Some(0x0009_5014 | 0x0019_5612 | 0x0001_1954)) {
        let mnt = cstr(&sb[212..212 + 64]);
        p.label = match mnt.is_empty() {
            true => format!("{} (HFS)", vol.name),
            false => format!("{} ({mnt}, HFS)", vol.name),
        };
        p.kind = Some(LvKind::Hfs);
        p.minimum = Some(vol.size_bytes);
        if let Some(why) = fs_unix::ufs_resize::ufs_grow_blocker(&mut r, 0) {
            p.fixed = Some(format!("{}: {why}", vol.name));
        }
        return;
    }
    if vol.runs.first().is_some_and(|r| swaps.contains(&r.0)) {
        p.label = format!("{} (swap)", vol.name);
        p.kind = Some(LvKind::Swap);
        p.minimum = Some(round_up(SWAP_KEEP, pe).min(vol.size_bytes));
        return;
    }
    p.fixed = Some(format!(
        "{} holds nothing this can resize and keeps its size",
        vol.name
    ));
}

/// Check `sizes` (`(LV, new bytes)`) against what each LV allows and what a disk of `disk` holds.
pub fn check_sizes<R: Read + Seek + Send>(
    table: &PartitionTable,
    file: &mut R,
    old_disk: u64,
    disk: u64,
    sizes: &[(u32, u64)],
) -> Result<()> {
    let Some((vols, ext)) = volumes(table) else {
        bail!("not a volume group");
    };
    let probes = probe_lvs(table, file, old_disk);
    for &(lv, size) in sizes {
        let p = probes
            .iter()
            .find(|p| p.lv == lv)
            .ok_or_else(|| anyhow::anyhow!("the volume group has no LV {lv}"))?;
        let size = round_up(size, ext);
        if let Some(why) = &p.fixed {
            bail!("{why}");
        }
        if let Some(m) = p.minimum.filter(|m| size < *m) {
            bail!("{} shrinks to {} at the smallest", p.label, format_size(m));
        }
        if let Some(m) = p.maximum.filter(|m| size > *m) {
            bail!("{} grows to {} at most", p.label, format_size(m));
        }
    }
    let used: u64 = vols
        .iter()
        .map(|(lv, v)| {
            let size = sizes
                .iter()
                .find(|s| s.0 == *lv)
                .map_or(v.size_bytes, |s| round_up(s.1, ext));
            size / ext
        })
        .sum();
    let ext_sizes: Vec<(u32, u32)> = sizes
        .iter()
        .map(|&(lv, s)| (lv, (round_up(s, ext) / ext) as u32))
        .collect();
    // The disk's own limits once the shrinks are done, as resize_pv will hold it to them.
    let shrunk: Vec<(u32, u32)> = ext_sizes
        .iter()
        .copied()
        .filter(|&(lv, n)| {
            vols.iter()
                .any(|(l, v)| *l == lv && (n as u64) * ext < v.size_bytes)
        })
        .collect();
    let b = match table {
        PartitionTable::AixLvm(_) => {
            part_tables::lvm::aix::pv_bounds_with(file, old_disk, &shrunk)?
        }
        _ => part_tables::lvm::hpux::pv_bounds_with(file, &shrunk)?,
    };
    if disk < b.floor || disk > b.ceiling {
        bail!(
            "with these logical volumes the disk can be {} to {}",
            format_size(b.floor),
            format_size(b.ceiling)
        );
    }
    if let PartitionTable::HpuxLvm(_) = table {
        part_tables::lvm::hpux::check_lv_sizes(file, disk, &ext_sizes)?;
    }
    let room = geometry(table, file, old_disk)?.extents_for(disk) as u64;
    if used > room {
        bail!(
            "the logical volumes need {} and a {} disk holds {} of them",
            format_size(used * ext),
            format_size(disk),
            format_size(room * ext)
        );
    }
    Ok(())
}

fn find(table: &PartitionTable, lv: u32) -> Result<&LogicalVolume> {
    volumes(table)
        .and_then(|(v, _)| v.iter().find(|(n, _)| *n == lv).map(|(_, v)| v))
        .ok_or_else(|| anyhow::anyhow!("LV {lv} is gone"))
}

/// Shrink each LV in `sizes` that gets smaller: its filesystem first, then its extents.
pub fn shrink_lvs(
    table: &PartitionTable,
    file: &mut std::fs::File,
    disk: u64,
    sizes: &[(u32, u64)],
    log: &mut dyn FnMut(&str),
) -> Result<()> {
    let Some((_, ext)) = volumes(table) else {
        bail!("not a volume group");
    };
    let probes = probe_lvs(table, file, disk);
    for &(lv, size) in sizes {
        let vol = find(table, lv)?.clone();
        let new = round_up(size, ext);
        if new >= vol.size_bytes {
            continue;
        }
        let p = probes.iter().find(|p| p.lv == lv).expect("probed");
        let new_ext = (new / ext) as u32;
        match p.kind {
            Some(LvKind::Jfs) => {
                let mut w = ExtentReader::new(&mut *file, vol.runs.clone());
                let t = fs_unix::jfs1_trim::trim_info(&mut w, 0)?;
                let ags = (new / t.ag_bytes) / t.step * t.step;
                if ags < t.ags {
                    fs_unix::jfs1_trim::trim(&mut w, 0, ags.max(t.min_ags))
                        .with_context(|| format!("trim {}", p.label))?;
                }
            }
            Some(LvKind::Vxfs) => {
                let bsize = fs_unix::vxfs_edit::trim::trim_info(
                    ExtentReader::new(&mut *file, vol.runs.clone()),
                    0,
                )?
                .bsize;
                let w = ExtentReader::new(&mut *file, vol.runs.clone());
                fs_unix::vxfs_edit::trim::shrink(w, 0, new / bsize, log)
                    .with_context(|| format!("shrink {}", p.label))?;
            }
            Some(LvKind::Swap) => {}
            _ => bail!("{} cannot shrink", p.label),
        }
        match table {
            PartitionTable::AixLvm(_) => part_tables::lvm::aix::shrink_lv(file, lv, new_ext)?,
            _ => part_tables::lvm::hpux::shrink_lv(file, lv, new_ext)?,
        }
        log(&format!(
            "{}: {} -> {}",
            p.label,
            format_size(vol.size_bytes),
            format_size(new)
        ));
    }
    Ok(())
}

/// Grow each LV in `sizes` that gets bigger: its extents first, then its filesystem.
pub fn grow_lvs(
    file: &mut std::fs::File,
    disk: u64,
    sizes: &[(u32, u64)],
    log: &mut dyn FnMut(&str),
) -> Result<()> {
    for &(lv, size) in sizes {
        let table = PartitionTable::detect(&mut *file)?;
        let Some((_, ext)) = volumes(&table) else {
            bail!("not a volume group");
        };
        let vol = find(&table, lv)?.clone();
        let new = round_up(size, ext);
        if new <= vol.size_bytes {
            continue;
        }
        let kind = probe_lvs(&table, file, disk)
            .into_iter()
            .find(|p| p.lv == lv)
            .and_then(|p| p.kind);
        let new_ext = (new / ext) as u32;
        match &table {
            PartitionTable::AixLvm(_) => part_tables::lvm::aix::grow_lv(file, disk, lv, new_ext)?,
            _ => part_tables::lvm::hpux::grow_lv(file, lv, new_ext, log)?,
        }
        let old_size = vol.size_bytes;
        let table = PartitionTable::detect(&mut *file)?;
        let vol = find(&table, lv)?.clone();
        let mut w = ExtentReader::new(&mut *file, vol.runs.clone());
        match kind {
            Some(LvKind::Jfs) => {
                let g = fs_unix::jfs1_trim::grow_info(&mut w, 0)?;
                let ags = (new / g.ag_bytes).min(g.max_ags);
                if ags > g.ags {
                    fs_unix::jfs1_trim::grow(&mut w, 0, ags)
                        .with_context(|| format!("grow {}", vol.name))?;
                }
            }
            Some(LvKind::Vxfs) => {
                let bsize = fs_unix::vxfs_edit::trim::trim_info(
                    ExtentReader::new(&mut *file, vol.runs.clone()),
                    0,
                )?
                .bsize;
                let w = ExtentReader::new(&mut *file, vol.runs.clone());
                fs_unix::vxfs_edit::trim::grow(w, 0, new / bsize, log)
                    .with_context(|| format!("grow {}", vol.name))?;
            }
            Some(LvKind::Hfs) => {
                fs_unix::ufs_resize::resize_ufs_in_place(&mut w, 0, new, &mut |m: &str| log(m))
                    .with_context(|| format!("grow {}", vol.name))?;
            }
            Some(LvKind::Swap) | None => {}
        }
        log(&format!(
            "{}: {} -> {}",
            vol.name,
            format_size(old_size),
            format_size(new)
        ));
    }
    Ok(())
}

/// Whether `sizes` changes any LV of `table`.
pub fn any_change(table: &PartitionTable, sizes: &[(u32, u64)]) -> bool {
    let Some((vols, ext)) = volumes(table) else {
        return false;
    };
    sizes.iter().any(|&(lv, s)| {
        vols.iter()
            .any(|(n, v)| *n == lv && round_up(s, ext) != v.size_bytes)
    })
}
