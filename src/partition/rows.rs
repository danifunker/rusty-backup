//! The partition rows each scheme lists: LVM volumes, BSD and TS labels, MBR entries,
//! Solaris slices (PAR-017 split this out of `partition/mod.rs`).

use super::*;

/// HP-UX LVs by number, after the LIF boot volume (row 0) when the disk has one.
pub(super) fn hpux_lvm_partitions(lvm: &HpuxLvm) -> Vec<PartitionInfo> {
    let mut lead = Vec::new();
    if lvm.has_lif {
        lead.push(lvm_row(
            0,
            "LIF boot area".into(),
            0,
            lvm.lif_end,
            Some("LIF".into()),
        ));
    }
    lvm_rows("HP-UX LVM", &lvm.volumes, lvm.pe_start, lead)
}

fn lvm_row(
    index: usize,
    type_name: String,
    start: u64,
    size: u64,
    ts: Option<String>,
) -> PartitionInfo {
    PartitionInfo {
        index,
        type_name,
        partition_type_byte: 0,
        start_lba: start / 512,
        start_byte: Some(start),
        size_bytes: size,
        bootable: false,
        is_logical: false,
        is_extended_container: false,
        partition_type_string: ts,
        hfs_block_size: None,
        rdb_part_block: None,
        drv_name: None,
    }
}

/// One row per LV: contiguous ones open in place, split ones through their runs, and
/// ones with extents on another disk carry the reason they cannot open.
pub(super) fn lvm_rows(
    scheme: &str,
    volumes: &[(u32, lvm::LogicalVolume)],
    data_start: u64,
    mut out: Vec<PartitionInfo>,
) -> Vec<PartitionInfo> {
    for (n, lv) in volumes {
        let start = lv.runs.first().map(|r| r.0).unwrap_or(data_start);
        let type_string = if !lv.complete {
            Some(format!(
                "{LVM_UNAVAILABLE}{} has extents on another disk; only single-disk volume groups are supported",
                lv.name
            ))
        } else if lv.contiguous_start().is_some() {
            None
        } else {
            Some(lvm::encode_runs(&lv.runs))
        };
        out.push(lvm_row(
            *n as usize,
            format!("{scheme} {}", lv.name),
            start,
            lv.size_bytes,
            type_string,
        ));
    }
    out
}

/// Type-string prefix for an LV row that cannot be opened; the reason follows the colon.
pub const LVM_UNAVAILABLE: &str = "LVM-UNAVAILABLE:";

/// First index of an LV row, clear of every table's own slot numbers.
pub const LVM2_INDEX_BASE: usize = 1000;

/// Type-name prefix of a Linux LVM2 LV row, which views a PV partition and is never backed up.
pub const LVM2_ROW: &str = "LVM2 ";

/// Type-name prefix of a row for a Linux RAID member's data, also a view of a partition.
pub const MD_ROW: &str = "Linux md ";

pub(crate) fn is_lvm_type(ts: &str) -> bool {
    ts.starts_with(LVM_UNAVAILABLE) || ts.starts_with(lvm::LVM_RUNS) || ts.starts_with(lvm::MD_RUNS)
}

/// True for a row [`partitions_with_volumes`] added: an LV or RAID volume inside another row.
pub fn is_volume_view(p: &PartitionInfo) -> bool {
    p.type_name.starts_with(LVM2_ROW) || p.type_name.starts_with(MD_ROW)
}

/// The table's rows, then one per Linux LVM2 LV or RAID volume found in a partition. Browse and the CLI
/// list these; backup, restore, resize and the editor use [`PartitionTable::partitions`].
pub fn partitions_with_volumes<R: Read + Seek>(
    reader: &mut R,
    table: &PartitionTable,
) -> Vec<PartitionInfo> {
    let mut rows = table.partitions();
    let extra = volume_rows(reader, &rows);
    rows.extend(extra);
    rows
}

/// The LVM2 LV and Linux RAID rows for what is inside `rows`, numbered after them.
pub fn volume_rows<R: Read + Seek>(reader: &mut R, rows: &[PartitionInfo]) -> Vec<PartitionInfo> {
    let mut out = Vec::new();
    let mut next = rows
        .iter()
        .map(|p| p.index + 1)
        .max()
        .unwrap_or(0)
        .max(LVM2_INDEX_BASE);
    let mut pvs: Vec<(u64, u64)> = rows
        .iter()
        .filter(|p| {
            !p.is_extended_container && !p.partition_type_string.as_deref().is_some_and(is_lvm_type)
        })
        .map(|p| (p.byte_offset(), p.size_bytes))
        .collect();
    // mdadm leaves an old table on a disk it takes whole, so a member behind one is listed beside it.
    if !rows.is_empty() && pvs.iter().all(|p| p.0 != 0) {
        let size = reader.seek(SeekFrom::End(0)).unwrap_or(0);
        if part_tables::md::detect(reader, 0, size).is_some_and(|m| m.data_offset > 0) {
            pvs.push((0, size));
        }
    }
    for (start, len) in pvs {
        let raid = part_tables::md::detect(reader, start, len);
        let raid_name = raid
            .as_ref()
            .map(|m| format!("{MD_ROW}{} ({})", m.name, m.level_name()));
        if let (Some(m), Some(name)) = (&raid, &raid_name) {
            if let Some(why) = m.unreadable() {
                let ts = Some(format!("{LVM_UNAVAILABLE}{why}"));
                out.push(lvm_row(next, name.clone(), start, len, ts));
                next += 1;
                continue;
            }
        }
        // A whole disk whose data starts at 0 already opens as itself.
        let moved = raid.as_ref().filter(|m| start + m.data_offset > 0);
        let (start, len) = moved.map_or((start, len), |m| (start + m.data_offset, m.data_size));
        let Some(found) = lvm::linux::detect(reader, start, len) else {
            if let (Some(_), Some(name)) = (moved, raid_name) {
                let ts = lvm::encode_runs_as(lvm::MD_RUNS, &[(start, len)]);
                out.push(lvm_row(next, name, start, len, Some(ts)));
                next += 1;
            }
            continue;
        };
        let vg = match found {
            Ok(vg) => vg,
            Err(e) => {
                let ts = Some(format!("{LVM_UNAVAILABLE}{e}"));
                out.push(lvm_row(next, format!("{LVM2_ROW}PV"), start, len, ts));
                next += 1;
                continue;
            }
        };
        for lv in vg.volumes {
            let v = &lv.volume;
            let type_string = match (&lv.unsupported, v.contiguous_start()) {
                (Some(why), _) => Some(format!("{LVM_UNAVAILABLE}{why}")),
                (None, _) if raid.is_some() => Some(lvm::encode_runs_as(lvm::MD_RUNS, &v.runs)),
                (None, Some(_)) => None,
                (None, None) => Some(lvm::encode_runs(&v.runs)),
            };
            let at = v.runs.first().map(|r| r.0).unwrap_or(vg.pe_start);
            let name = format!("{LVM2_ROW}{}/{}", vg.vg_name, v.name);
            out.push(lvm_row(next, name, at, v.size_bytes, type_string));
            next += 1;
        }
    }
    out
}

/// Slot index given to the LIF boot-area row, past any real BSD slot letter.
pub const BSD_LIF_ROW_INDEX: usize = 26;

/// Row index of the area after the last Domain/OS logical volume (LVs use 0..9).
pub const APOLLO_RESERVED_ROW_INDEX: usize = 10;

/// One row per PC-98 entry; volumes open by detection, as their sectors run to 2048 bytes.
pub(super) fn pc98_partitions(table: &part_tables::pc98::Pc98Table) -> Vec<PartitionInfo> {
    table
        .partitions
        .iter()
        .map(|p| PartitionInfo {
            index: p.index as usize,
            type_name: format!("{} ({})", p.type_name(), p.name),
            partition_type_byte: 0,
            start_lba: p.start_lba,
            start_byte: None,
            size_bytes: p.sectors * 512,
            bootable: p.bootable(),
            is_logical: false,
            is_extended_container: false,
            partition_type_string: None,
            hfs_block_size: None,
            rdb_part_block: None,
            drv_name: None,
        })
        .collect()
}

/// One row per IDEDOS partition; a +3DOS one opens as CP/M with its own XDPB.
pub(super) fn idedos_partitions(table: &part_tables::idedos::IdedosTable) -> Vec<PartitionInfo> {
    table
        .partitions()
        .map(|p| PartitionInfo {
            index: p.slot,
            type_name: format!("{} ({})", p.type_name(), p.name),
            partition_type_byte: p.kind,
            start_lba: table.start_lba(p),
            start_byte: None,
            size_bytes: p.sectors() * 512,
            bootable: false,
            is_logical: false,
            is_extended_container: false,
            partition_type_string: Some(format!("IDEDOS:{:02X}", p.kind)),
            hfs_block_size: None,
            rdb_part_block: None,
            drv_name: None,
        })
        .collect()
}

/// One row per fixed Xbox partition; each opens by FATX auto-detection at its start.
pub(super) fn xbox_partitions(layout: &XboxDiskLayout) -> Vec<PartitionInfo> {
    layout
        .partitions
        .iter()
        .map(|p| PartitionInfo {
            index: p.index as usize,
            type_name: if p.formatted {
                format!("{} {}", layout.kind_name(), p.name)
            } else {
                format!("{} {} (unformatted)", layout.kind_name(), p.name)
            },
            partition_type_byte: 0,
            start_lba: p.start / 512,
            start_byte: Some(p.start),
            size_bytes: p.size,
            bootable: false,
            is_logical: false,
            is_extended_container: false,
            partition_type_string: None,
            hfs_block_size: None,
            rdb_part_block: None,
            drv_name: None,
        })
        .collect()
}

/// One row per Domain/OS logical volume (the type string routes it to the Domain/OS reader),
/// then the badspot / diagnostic area so a whole-disk copy keeps it.
pub(super) fn apollo_partitions(label: &ApolloDiskLabel) -> Vec<PartitionInfo> {
    label
        .volumes
        .iter()
        .map(|lv| {
            let start = label.start_byte(lv);
            let name = if lv.name.is_empty() {
                format!("Domain/OS LV {}", lv.index)
            } else {
                format!("Domain/OS LV {} ({})", lv.index, lv.name)
            };
            PartitionInfo {
                index: lv.index,
                type_name: name,
                partition_type_byte: 0,
                start_lba: start / 512,
                start_byte: Some(start),
                size_bytes: label.size_bytes(lv),
                bootable: lv.index == 0,
                is_logical: false,
                is_extended_container: false,
                partition_type_string: Some(APOLLO_LV_TYPE.to_string()),
                hfs_block_size: None,
                rdb_part_block: None,
                drv_name: None,
            }
        })
        .chain(label.reserved_tail().map(|(start, size)| PartitionInfo {
            index: APOLLO_RESERVED_ROW_INDEX,
            type_name: "Domain/OS badspot / diagnostic area".to_string(),
            partition_type_byte: 0,
            start_lba: start / 512,
            start_byte: Some(start),
            size_bytes: size,
            bootable: false,
            is_logical: false,
            is_extended_container: false,
            partition_type_string: Some("apollo-reserved".to_string()),
            hfs_block_size: None,
            rdb_part_block: None,
            drv_name: None,
        }))
        .collect()
}

/// BSD label slots, then the LIF boot volume ahead of them when the disk has one.
pub(super) fn bsd_partitions(label: &BsdDiskLabel) -> Vec<PartitionInfo> {
    let row = |index: usize, type_name: String, start: u64, size: u64, ts: Option<String>| {
        PartitionInfo {
            index,
            type_name,
            partition_type_byte: 0,
            start_lba: start / 512,
            start_byte: Some(start),
            size_bytes: size,
            bootable: false,
            is_logical: false,
            is_extended_container: false,
            partition_type_string: ts,
            hfs_block_size: None,
            rdb_part_block: None,
            drv_name: None,
        }
    };
    let mut out: Vec<PartitionInfo> = label
        .browsable_partitions()
        .map(|(i, p)| {
            // Type byte 0: the UFS superblock is found by content, so swap simply won't open.
            let name = format!("BSD {} ({})", p.letter, label.slot_fstype_name(p));
            row(i, name, label.start_byte(p), label.size_bytes(p), None)
        })
        .collect();
    if label.has_lif {
        out.push(row(
            BSD_LIF_ROW_INDEX,
            "LIF boot area".to_string(),
            0,
            label.head_bytes(),
            Some("LIF".to_string()),
        ));
    }
    out
}

/// Old `TS` map rows; `TFS1` reads as `Apple_HFS` so every HFS path opens it.
pub(super) fn ts_map_partitions(map: &TsMap) -> Vec<PartitionInfo> {
    map.entries
        .iter()
        .enumerate()
        .map(|(i, e)| {
            let type_string = if e.is_hfs() {
                "Apple_HFS".to_string()
            } else {
                e.fs_id.clone()
            };
            PartitionInfo {
                index: i,
                type_name: format!("{} ({})", type_string, e.fs_id),
                partition_type_byte: 0,
                start_lba: e.start_block as u64,
                start_byte: None,
                size_bytes: e.size_bytes(),
                bootable: false,
                is_logical: false,
                is_extended_container: false,
                partition_type_string: Some(type_string),
                hfs_block_size: None,
                rdb_part_block: None,
                drv_name: None,
            }
        })
        .collect()
}

/// The MBR's own entries: primaries at their slot (0-3), EBR logicals from 4.
pub(super) fn mbr_partitions(mbr: &Mbr) -> Vec<PartitionInfo> {
    let mut result: Vec<PartitionInfo> = mbr
        .entries
        .iter()
        .enumerate()
        .filter(|(_, e)| !e.is_empty())
        .map(|(i, e)| PartitionInfo {
            index: i,
            type_name: if mbr.icon_qnx2 && mbr.icon_blank & (1 << i) != 0 {
                "QNX 2 (not formatted)".to_string()
            } else if mbr.icon_qnx2 && matches!(e.partition_type, 0x07..=0x09) {
                "QNX 2".to_string()
            } else {
                e.partition_type_name().to_string()
            },
            partition_type_byte: e.partition_type,
            start_lba: e.start_lba as u64,
            start_byte: None,
            size_bytes: e.size_bytes(),
            bootable: e.bootable,
            is_logical: false,
            is_extended_container: e.is_extended(),
            partition_type_string: None,
            hfs_block_size: None,
            rdb_part_block: None,
            drv_name: None,
        })
        .collect();

    // Append logical partitions from EBR chain (index 4+)
    for (j, e) in mbr.logical_partitions.iter().enumerate() {
        result.push(PartitionInfo {
            index: 4 + j,
            type_name: e.partition_type_name().to_string(),
            partition_type_byte: e.partition_type,
            start_lba: e.start_lba as u64,
            start_byte: None,
            size_bytes: e.size_bytes(),
            bootable: e.bootable,
            is_logical: true,
            is_extended_container: false,
            partition_type_string: None,
            hfs_block_size: None,
            rdb_part_block: None,
            drv_name: None,
        });
    }

    result
}

/// Where the non-Solaris MBR entries index on a Solaris x86 disk (slices own 0-15).
pub const SOLARIS_MBR_INDEX_BASE: usize = part_tables::solaris_x86::MBR_INDEX_BASE;

/// The VTOC slices as partitions; `index` is the slice number.
pub(super) fn solaris_slice_partitions(label: &SolarisX86Label) -> Vec<PartitionInfo> {
    label
        .browsable_slices()
        .map(|(i, s)| PartitionInfo {
            index: i,
            // Solaris slices are UFS; leave the type byte at 0 so
            // `open_filesystem` finds the superblock itself.
            type_name: format!("Solaris s{i} ({})", s.tag_name()),
            partition_type_byte: 0,
            start_lba: s.start_sector,
            start_byte: None,
            size_bytes: s.size_bytes(),
            bootable: s.tag == 2,
            is_logical: false,
            is_extended_container: false,
            partition_type_string: None,
            hfs_block_size: None,
            rdb_part_block: None,
            drv_name: None,
        })
        .collect()
}
