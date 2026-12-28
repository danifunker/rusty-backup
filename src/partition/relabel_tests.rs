//! App-side tests of `part_tables::relabel`: they build their disks with the app provisioner.

use crate::partition::provision::{self, Geometry, PartSpec};
use crate::partition::type_catalog::TableKind;
use crate::partition::PartitionTable;
use part_tables::relabel::*;
use part_tables::PartitionSizeOverride;
use std::io::{Cursor, Read, Seek, SeekFrom};

const DISK: u64 = 64 * 1024 * 1024;

/// A two-partition disk of `kind` from the provisioner, as raw bytes.
fn disk_of(kind: TableKind) -> Vec<u8> {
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
    let placed = provision::place(&specs, kind, DISK, align, geometry)
        .unwrap_or_else(|e| panic!("{} place: {e:#}", kind.label()));
    let mut file = tempfile::tempfile().unwrap();
    file.set_len(DISK).unwrap();
    provision::write_table(&mut file, kind, &placed, DISK, geometry)
        .unwrap_or_else(|e| panic!("{} write: {e:#}", kind.label()));
    file.seek(SeekFrom::Start(0)).unwrap();
    let mut bytes = Vec::new();
    file.read_to_end(&mut bytes).unwrap();
    bytes
}

/// Shrink the first partition to 4 MiB, slide the second down after it.
fn shrink_first(parts: &[crate::partition::PartitionInfo]) -> Vec<PartitionSizeOverride> {
    let a = &parts[0];
    let b = &parts[1];
    let new_a = 4 * 1024 * 1024;
    vec![
        PartitionSizeOverride {
            index: a.index,
            start_lba: a.start_lba,
            original_size: a.size_bytes,
            export_size: new_a,
            new_start_lba: None,
            heads: 0,
            sectors_per_track: 0,
        },
        PartitionSizeOverride {
            index: b.index,
            start_lba: b.start_lba,
            original_size: b.size_bytes,
            export_size: b.size_bytes,
            new_start_lba: Some(a.start_lba + new_a / 512),
            heads: 0,
            sectors_per_track: 0,
        },
    ]
}

fn head_len(parts: &[crate::partition::PartitionInfo]) -> usize {
    parts
        .iter()
        .map(|p| p.byte_offset())
        .min()
        .unwrap_or(512)
        .max(512) as usize
}

/// Every scheme: patch, re-detect, and the label describes the new layout.
#[test]
fn every_patchable_scheme_reparses_to_the_new_layout() {
    for kind in [
        TableKind::Sun,
        TableKind::Next,
        TableKind::Sgi,
        TableKind::SgiDkLabel,
        TableKind::Rdb,
        TableKind::Atari,
        TableKind::X68k,
    ] {
        let bytes = disk_of(kind);
        let table = PartitionTable::detect(&mut Cursor::new(bytes.clone())).unwrap();
        let name = table.type_name();
        assert!(can_patch(name), "{name}");
        let parts = table.partitions();
        assert_eq!(parts.len(), 2, "{name}");
        let overrides = shrink_first(&parts);
        let head = &bytes[..head_len(&parts)];
        let mut log = Vec::new();
        let patched = patch_head_for_restore(name, head, &overrides, DISK, &mut |m| {
            log.push(m.to_string())
        })
        .unwrap_or_else(|e| panic!("{name}: {e:#}"));
        assert_eq!(patched.head.len(), head.len(), "{name}: head length");

        let mut disk = bytes.clone();
        disk[..patched.head.len()].copy_from_slice(&patched.head);
        let again = PartitionTable::detect(&mut Cursor::new(disk)).unwrap();
        let after = again.partitions();
        assert_eq!(after.len(), 2, "{name}: partition count after patch");
        for (o, p) in patched.overrides.iter().zip(after.iter()) {
            assert_eq!(p.index, o.index, "{name}: slot");
            assert_eq!(p.start_lba, o.effective_start_lba(), "{name}: start");
            assert_eq!(p.size_bytes, o.export_size, "{name}: size");
        }
        assert!(
            after[0].size_bytes < parts[0].size_bytes,
            "{name}: the first partition must have shrunk"
        );
        assert!(
            after[1].start_lba < parts[1].start_lba,
            "{name}: the second must have moved down"
        );
        assert!(!log.is_empty(), "{name}: the patcher must say what it did");
    }
}

/// Bytes outside the entries are untouched: boot code, driver chains, the IPL.
#[test]
fn a_patch_leaves_the_rest_of_the_head_verbatim() {
    for kind in [
        TableKind::Sgi,
        TableKind::Atari,
        TableKind::X68k,
        TableKind::Rdb,
    ] {
        let bytes = disk_of(kind);
        let table = PartitionTable::detect(&mut Cursor::new(bytes.clone())).unwrap();
        let name = table.type_name();
        let parts = table.partitions();
        let head = &bytes[..head_len(&parts)];
        let patched =
            patch_head_for_restore(name, head, &shrink_first(&parts), DISK, &mut |_| {}).unwrap();
        let changed = head
            .iter()
            .zip(patched.head.iter())
            .filter(|(a, b)| a != b)
            .count();
        assert!(
            changed > 0 && changed <= 4 * 512,
            "{name}: {changed} bytes changed"
        );
    }
}

#[test]
fn a_layout_past_the_target_is_refused() {
    let bytes = disk_of(TableKind::Sgi);
    let table = PartitionTable::detect(&mut Cursor::new(bytes.clone())).unwrap();
    let parts = table.partitions();
    let mut overrides = shrink_first(&parts);
    overrides[1].export_size = DISK;
    let err =
        patch_head_for_restore("SGI", &bytes[..512], &overrides, DISK, &mut |_| {}).unwrap_err();
    assert!(err.to_string().contains("past"), "{err:#}");
}

#[test]
fn a_slot_that_moved_since_backup_is_refused() {
    let bytes = disk_of(TableKind::Atari);
    let table = PartitionTable::detect(&mut Cursor::new(bytes.clone())).unwrap();
    let parts = table.partitions();
    let mut overrides = shrink_first(&parts);
    overrides[0].start_lba += 1;
    let err =
        patch_head_for_restore("AHDI", &bytes[..512], &overrides, DISK, &mut |_| {}).unwrap_err();
    assert!(err.to_string().contains("starts at"), "{err:#}");
}

/// The old Apple TS map: entries and the DDR's block count follow the resize,
/// and the driver blocks between the map and the first partition do not move.
#[test]
fn apm_ts_patch_rewrites_entries_and_ddr() {
    use part_tables::apm::{TsEntry, TsMap};
    let entries = [
        TsEntry {
            start_block: 6,
            block_count: 1000,
            fs_id: "TFS1".into(),
        },
        TsEntry {
            start_block: 1006,
            block_count: 500,
            fs_id: "TFS1".into(),
        },
    ];
    let mut head = TsMap::build_blocks(1506, &entries);
    head.resize(6 * 512, 0xA5);
    let table = PartitionTable::detect(&mut Cursor::new(head.clone())).unwrap();
    assert_eq!(table.type_name(), "APM-TS");
    assert!(can_patch("APM-TS"));
    let parts = table.partitions();
    let overrides = vec![
        PartitionSizeOverride::size_only(0, 6, 1000 * 512, 400 * 512),
        PartitionSizeOverride {
            new_start_lba: Some(406),
            ..PartitionSizeOverride::size_only(1, 1006, 500 * 512, 500 * 512)
        },
    ];
    assert_eq!(parts.len(), 2);
    let target = 2000 * 512;
    let patched = patch_head_for_restore("APM-TS", &head, &overrides, target, &mut |_| {}).unwrap();
    assert_eq!(
        &patched.head[1024..],
        &head[1024..],
        "driver blocks verbatim"
    );
    let map = TsMap::parse_blocks(&patched.head[..512], &patched.head[512..1024]).unwrap();
    assert_eq!(map.ddr.block_count, 2000);
    assert_eq!(
        (map.entries[0].start_block, map.entries[0].block_count),
        (6, 400)
    );
    assert_eq!(
        (map.entries[1].start_block, map.entries[1].block_count),
        (406, 500)
    );
    let mut moved = overrides.clone();
    moved[0].start_lba = 7;
    let err = patch_head_for_restore("APM-TS", &head, &moved, target, &mut |_| {}).unwrap_err();
    assert!(err.to_string().contains("no TS map entry"), "{err:#}");
}

#[test]
fn repack_rounds_up_and_never_overlaps() {
    let overrides = vec![
        PartitionSizeOverride::size_only(0, 100, 1000 * 512, 1001 * 512),
        PartitionSizeOverride::size_only(1, 2000, 500 * 512, 500 * 512),
    ];
    let out = repack(&overrides, 100 * 512, 0).unwrap();
    assert_eq!(out[0].export_size, 1100 * 512);
    assert_eq!(out[0].new_start_lba, None);
    assert_eq!(out[1].effective_start_lba(), 2000);
    let out = repack(&overrides, 100 * 512, 150 * 512).unwrap();
    assert_eq!(out[0].effective_start_lba(), 200);
}
