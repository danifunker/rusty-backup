//! What each AIX or HP-UX logical volume holds: JFS, VxFS or HFS (with the mount point where the
//! filesystem records one), paging or swap, or something else. VxFS records no mount point, so an
//! HP-UX VxFS volume is known only by its `lvolN` name.

use std::io::{Read, Seek};

use part_tables::lvm::pv_resize::read_at;
use part_tables::lvm::{ExtentReader, LogicalVolume};

use crate::table::PartitionTable;

/// The contents of one logical volume.
#[derive(Debug, Clone, PartialEq, Eq)]
pub enum LvContent {
    /// AIX JFS, with the mount point its superblock names.
    Jfs { mount: Option<String> },
    /// HP-UX VxFS and its disk layout version (3 on HP-UX 10.20, 4 on 11.x).
    Vxfs { layout: u32 },
    /// HP-UX HFS, with the mount point its superblock names.
    Hfs { mount: Option<String> },
    /// AIX paging space.
    Paging,
    /// HP-UX swap and dump, where the boot area's `LABEL` puts them.
    Swap,
    /// An AIX LV whose control block names another type (`boot`, `jfslog`, ...).
    Other(String),
    /// Nothing recognised: no AIX LV control block, or no filesystem this knows.
    Unknown,
    /// Not every extent of the LV is on this disk.
    Incomplete,
}

/// One logical volume of an AIX or HP-UX volume group.
#[derive(Debug, Clone, PartialEq, Eq)]
pub struct LvInfo {
    /// The LV number the group uses.
    pub number: u32,
    /// `hd4` on AIX, `lvol3` on HP-UX.
    pub name: String,
    /// From the LV's own extent count.
    pub size: u64,
    /// `(byte offset on this disk, length)`, in logical order.
    pub runs: Vec<(u64, u64)>,
    pub content: LvContent,
}

/// The group's LVs and its extent size, for an AIX or HP-UX table.
pub fn volumes(table: &PartitionTable) -> Option<(&[(u32, LogicalVolume)], u64)> {
    match table {
        PartitionTable::AixLvm(l) => Some((l.volumes.as_slice(), l.pp_size)),
        PartitionTable::HpuxLvm(l) => Some((l.volumes.as_slice(), l.pe_size)),
        _ => None,
    }
}

fn cstr(b: &[u8]) -> String {
    String::from_utf8_lossy(b.split(|&c| c == 0).next().unwrap_or(&[]))
        .trim()
        .to_string()
}

fn non_empty(s: String) -> Option<String> {
    (!s.is_empty()).then_some(s)
}

/// Every LV of an AIX or HP-UX table with what it holds; empty for any other table.
pub fn logical_volumes<R: Read + Seek>(table: &PartitionTable, file: &mut R) -> Vec<LvInfo> {
    let Some((vols, _)) = volumes(table) else {
        return Vec::new();
    };
    let swaps = hpux_swap_starts(table, file);
    vols.iter()
        .map(|(lv, vol)| LvInfo {
            number: *lv,
            name: vol.name.clone(),
            size: vol.size_bytes,
            runs: vol.runs.clone(),
            content: content(table, file, vol, &swaps),
        })
        .collect()
}

/// What `vol` holds; `swaps` are HP-UX's swap and dump starts from [`hpux_swap_starts`].
pub fn content<R: Read + Seek>(
    table: &PartitionTable,
    file: &mut R,
    vol: &LogicalVolume,
    swaps: &[u64],
) -> LvContent {
    if !vol.complete {
        return LvContent::Incomplete;
    }
    match table {
        PartitionTable::AixLvm(_) => aix_content(file, vol),
        PartitionTable::HpuxLvm(_) => hpux_content(file, vol, swaps),
        _ => LvContent::Unknown,
    }
}

/// What an AIX LV holds, from its LV control block and JFS superblock.
pub fn aix_content<R: Read + Seek>(file: &mut R, vol: &LogicalVolume) -> LvContent {
    match part_tables::lvm::aix::lv_kind(file, vol).as_deref() {
        Some("jfs") => {
            let mut r = ExtentReader::new(&mut *file, vol.runs.clone());
            let mount = read_at(&mut r, 4096 + 24, 6)
                .map(|b| cstr(&b))
                .unwrap_or_default();
            LvContent::Jfs {
                mount: non_empty(mount),
            }
        }
        Some("paging") => LvContent::Paging,
        Some(k) => LvContent::Other(k.to_string()),
        None => LvContent::Unknown,
    }
}

/// What an HP-UX LV holds: VxFS, HFS, or swap where `swaps` (from [`hpux_swap_starts`]) says.
pub fn hpux_content<R: Read + Seek>(file: &mut R, vol: &LogicalVolume, swaps: &[u64]) -> LvContent {
    let mut r = ExtentReader::new(&mut *file, vol.runs.clone());
    if let Some((at, big)) = fs_unix::vxfs::detect(&mut r, 0) {
        let layout = read_at(&mut r, at + 4, 4).map_or(0, |b| {
            let v = [b[0], b[1], b[2], b[3]];
            if big {
                u32::from_be_bytes(v)
            } else {
                u32::from_le_bytes(v)
            }
        });
        return LvContent::Vxfs { layout };
    }
    let sb = read_at(&mut r, 8192, 1376).unwrap_or_default();
    let magic = sb
        .get(1372..1376)
        .map(|m| u32::from_be_bytes([m[0], m[1], m[2], m[3]]));
    if matches!(magic, Some(0x0009_5014 | 0x0019_5612 | 0x0001_1954)) {
        return LvContent::Hfs {
            mount: non_empty(cstr(&sb[212..212 + 64])),
        };
    }
    if vol.runs.first().is_some_and(|r| swaps.contains(&r.0)) {
        return LvContent::Swap;
    }
    LvContent::Unknown
}

/// Where HP-UX's LIF `LABEL` puts swap and dump, so an LV starting there is swap.
pub fn hpux_swap_starts<R: Read + Seek>(table: &PartitionTable, file: &mut R) -> Vec<u64> {
    let PartitionTable::HpuxLvm(l) = table else {
        return Vec::new();
    };
    if !l.has_lif {
        return Vec::new();
    }
    let read = |f: &mut R, at: u64, n: usize| read_at(f, at, n).ok();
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
