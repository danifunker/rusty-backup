//! The app side of partition-table editing: checks an edit list against the table the app
//! parsed, then hands the byte work to `part_tables::edit`.

use std::io::{Read, Seek, Write};

use anyhow::{bail, Result};

use super::PartitionTable;
pub use part_tables::edit::PartitionTableEdit;
use part_tables::edit::{EditTarget, HeadPart};

/// Validate a set of edits against the current partition table.
///
/// Returns a list of warning messages. Returns Err if any edit is invalid
/// (e.g. overlapping partitions, exceeds disk size).
pub fn validate_edits(
    current_table: &PartitionTable,
    edits: &[PartitionTableEdit],
    disk_size_bytes: u64,
) -> Result<Vec<String>> {
    let mut warnings = Vec::new();
    let mut partitions = current_table.partitions();

    // Apply edits to a simulated partition list
    for edit in edits {
        match edit {
            PartitionTableEdit::ResizeEntry {
                index,
                new_size_bytes,
            } => {
                if let Some(p) = partitions.iter_mut().find(|p| p.index == *index) {
                    p.size_bytes = *new_size_bytes;
                } else {
                    bail!("partition index {} not found", index);
                }
            }
            PartitionTableEdit::MoveEntry {
                index,
                new_start_lba,
            } => {
                let Some(p) = partitions.iter_mut().find(|p| p.index == *index) else {
                    bail!("partition index {} not found", index);
                };
                let (old, container) = (p.start_lba, p.is_extended_container);
                p.start_lba = *new_start_lba;
                // EBR addresses are container-relative, so the logicals travel with it.
                if container {
                    for l in partitions.iter_mut().filter(|l| l.is_logical) {
                        l.start_lba = (l.start_lba + *new_start_lba).saturating_sub(old);
                    }
                }
            }
            PartitionTableEdit::ChangeType { index, .. } => {
                if !partitions.iter().any(|p| p.index == *index) {
                    bail!("partition index {} not found", index);
                }
            }
            PartitionTableEdit::DeleteEntry { index } => {
                partitions.retain(|p| p.index != *index);
            }
            PartitionTableEdit::SetBootable { index, .. } => {
                if !partitions.iter().any(|p| p.index == *index) {
                    bail!("partition index {} not found", index);
                }
            }
            PartitionTableEdit::AddEntry {
                start_lba,
                size_bytes,
                ..
            } => {
                // Find next available index
                let next_idx = partitions.iter().map(|p| p.index).max().unwrap_or(0) + 1;
                partitions.push(super::PartitionInfo {
                    index: next_idx,
                    type_name: String::new(),
                    partition_type_byte: 0,
                    start_lba: *start_lba,
                    start_byte: None,
                    size_bytes: *size_bytes,
                    bootable: false,
                    is_logical: false,
                    is_extended_container: false,
                    partition_type_string: None,
                    hfs_block_size: None,
                    rdb_part_block: None,
                    drv_name: None,
                });
            }
        }
    }

    // Check for overlaps
    let mut sorted: Vec<_> = partitions
        .iter()
        .filter(|p| !p.is_extended_container)
        .collect();
    sorted.sort_by_key(|p| p.start_lba);

    for i in 0..sorted.len() {
        let end_lba = sorted[i].start_lba + sorted[i].size_bytes / 512;

        // Check disk bounds
        if end_lba * 512 > disk_size_bytes {
            bail!(
                "partition {} extends beyond disk (ends at LBA {}, disk has {} sectors)",
                sorted[i].index,
                end_lba,
                disk_size_bytes / 512,
            );
        }

        // Check overlap with next
        if i + 1 < sorted.len() && end_lba > sorted[i + 1].start_lba {
            bail!(
                "partitions {} and {} overlap (partition {} ends at LBA {}, partition {} starts at LBA {})",
                sorted[i].index,
                sorted[i + 1].index,
                sorted[i].index,
                end_lba,
                sorted[i + 1].index,
                sorted[i + 1].start_lba,
            );
        }
    }

    // MBR: check max 4 primary entries
    if matches!(current_table, PartitionTable::Mbr(_)) {
        let primary_count = partitions.iter().filter(|p| !p.is_logical).count();
        if primary_count > 4 {
            bail!(
                "MBR supports at most 4 primary partitions (have {})",
                primary_count
            );
        }
    }

    // Check for very small partitions
    for p in &partitions {
        if p.size_bytes > 0 && p.size_bytes < 512 {
            warnings.push(format!(
                "partition {} is smaller than one sector ({} bytes)",
                p.index, p.size_bytes,
            ));
        }
    }

    Ok(warnings)
}

/// Apply validated edits to a device or image file.
///
/// This modifies only the partition table structures (MBR, GPT header/entries, APM map).
/// Partition data is NOT touched.
pub fn apply_edits(
    file: &mut (impl Read + Write + Seek),
    current_table: &PartitionTable,
    edits: &[PartitionTableEdit],
    disk_size_bytes: u64,
    log_cb: &mut impl FnMut(&str),
) -> Result<()> {
    let parts: Vec<HeadPart> = current_table
        .partitions()
        .into_iter()
        .filter(|p| !p.is_extended_container)
        .map(|p| HeadPart {
            index: p.index,
            start_lba: p.start_lba,
            size_bytes: p.size_bytes,
        })
        .collect();
    let refused = |what: &str| EditTarget::Refused(what.to_string());
    let target = match current_table {
        PartitionTable::Mbr(mbr) => EditTarget::Mbr(mbr),
        PartitionTable::Gpt { gpt, .. } => EditTarget::Gpt(gpt),
        PartitionTable::Apm(apm) => EditTarget::Apm(apm),
        PartitionTable::Rdb(rdb) => EditTarget::Rdb(rdb, &parts),
        PartitionTable::Sgi(vh) => EditTarget::Sgi(vh),
        PartitionTable::Ahdi(_) => EditTarget::Ahdi(&parts),
        PartitionTable::X68k { .. } => EditTarget::X68k(&parts),
        PartitionTable::Sun(_) => EditTarget::Sun,
        PartitionTable::Next(label) => EditTarget::Next(label),
        PartitionTable::Bsd(label) => EditTarget::Bsd(label),
        PartitionTable::SolarisX86 { mbr, label } => EditTarget::SolarisX86 { mbr, label },
        PartitionTable::SgiDkLabel(label) => EditTarget::SgiDkLabel(label),
        PartitionTable::ApmTs(_) => refused(
            "old Apple TS partition-map editing is not implemented (read / browse / back up only)",
        ),
        PartitionTable::Apollo(_) => refused(
            "Apollo Domain/OS volume-label editing is not implemented (read / browse / back up only)",
        ),
        PartitionTable::Overlay(o) => EditTarget::Refused(format!(
            "this disk's table is behind {}; partition editing is not implemented (read / browse / back up only)",
            o.kind.name()
        )),
        PartitionTable::Idedos(t) => EditTarget::Idedos(t),
        PartitionTable::Pc98(_) => refused(
            "PC-98 partition-table editing is not implemented (read / browse / back up only)",
        ),
        PartitionTable::Xbox(_) => {
            refused("an Xbox drive's partitions are fixed by the console and cannot be edited")
        }
        PartitionTable::HpuxLvm(_) => {
            refused("HP-UX LVM editing is not yet implemented (read / browse / back up only)")
        }
        PartitionTable::AixLvm(_) => {
            refused("AIX LVM editing is not yet implemented (read / browse / back up only)")
        }
        PartitionTable::None { .. } => refused("cannot edit partition table on a superfloppy"),
        PartitionTable::Dsd { .. } => {
            refused("cannot edit partition table on a double-sided DFS (.dsd) image")
        }
    };
    part_tables::edit::apply_edits(file, target, edits, disk_size_bytes, log_cb)?;
    Ok(())
}

#[cfg(test)]
mod tests {
    use super::*;
    use part_tables::gpt::Gpt;
    use part_tables::mbr::{build_minimal_mbr, Mbr};
    use part_tables::sgi::{SgiPartitionType, SgiVolumeHeader, SGI_TYPE_BYTE_EFS};
    use std::io::Cursor;

    #[test]
    fn test_validate_overlapping_partitions() {
        let mbr_bytes = build_minimal_mbr(0x12345678, &[(0x0C, 2048, 1000, true)], 255, 63);
        let mbr = Mbr::parse(&mbr_bytes).unwrap();
        let table = PartitionTable::Mbr(mbr);

        // Add a partition that overlaps with the first
        let edits = vec![PartitionTableEdit::AddEntry {
            start_lba: 2500, // overlaps 2048..3048
            size_bytes: 1000 * 512,
            partition_type: 0x83,
            type_string: None,
            bootable: false,
        }];

        let result = validate_edits(&table, &edits, 100_000 * 512);
        assert!(result.is_err());
        assert!(result.unwrap_err().to_string().contains("overlap"));
    }

    #[test]
    fn test_validate_exceeds_disk() {
        let mbr_bytes = build_minimal_mbr(0x12345678, &[(0x0C, 2048, 1000, true)], 255, 63);
        let mbr = Mbr::parse(&mbr_bytes).unwrap();
        let table = PartitionTable::Mbr(mbr);

        let edits = vec![PartitionTableEdit::ResizeEntry {
            index: 0,
            new_size_bytes: 100_000 * 512, // way bigger than disk
        }];

        let result = validate_edits(&table, &edits, 10_000 * 512);
        assert!(result.is_err());
        assert!(result.unwrap_err().to_string().contains("beyond disk"));
    }

    #[test]
    fn test_validate_valid_edits() {
        let mbr_bytes = build_minimal_mbr(0x12345678, &[(0x0C, 2048, 1000, true)], 255, 63);
        let mbr = Mbr::parse(&mbr_bytes).unwrap();
        let table = PartitionTable::Mbr(mbr);

        let edits = vec![PartitionTableEdit::ResizeEntry {
            index: 0,
            new_size_bytes: 2000 * 512,
        }];

        let result = validate_edits(&table, &edits, 100_000 * 512);
        assert!(result.is_ok());
    }

    #[test]
    fn test_apply_mbr_resize() {
        let mbr_bytes = build_minimal_mbr(0x12345678, &[(0x0C, 2048, 1000, true)], 255, 63);
        let mut disk = vec![0u8; 100_000 * 512];
        disk[..512].copy_from_slice(&mbr_bytes);

        let mbr = Mbr::parse(&mbr_bytes).unwrap();
        let table = PartitionTable::Mbr(mbr);

        let edits = vec![PartitionTableEdit::ResizeEntry {
            index: 0,
            new_size_bytes: 2000 * 512,
        }];

        let mut cursor = Cursor::new(&mut disk[..]);
        apply_edits(&mut cursor, &table, &edits, 100_000 * 512, &mut |_| {}).unwrap();

        // Re-parse and verify
        let updated = Mbr::parse(disk[..512].try_into().unwrap()).unwrap();
        let non_empty: Vec<_> = updated.entries.iter().filter(|e| !e.is_empty()).collect();
        assert_eq!(non_empty.len(), 1);
        assert_eq!(non_empty[0].total_sectors, 2000);
        assert_eq!(non_empty[0].start_lba, 2048);
    }

    #[test]
    fn test_apply_mbr_delete() {
        let mbr_bytes = build_minimal_mbr(
            0x12345678,
            &[(0x0C, 2048, 1000, true), (0x83, 4096, 2000, false)],
            255,
            63,
        );
        let mut disk = vec![0u8; 100_000 * 512];
        disk[..512].copy_from_slice(&mbr_bytes);

        let mbr = Mbr::parse(&mbr_bytes).unwrap();
        let table = PartitionTable::Mbr(mbr);

        let edits = vec![PartitionTableEdit::DeleteEntry { index: 0 }];

        let mut cursor = Cursor::new(&mut disk[..]);
        apply_edits(&mut cursor, &table, &edits, 100_000 * 512, &mut |_| {}).unwrap();

        let updated = Mbr::parse(disk[..512].try_into().unwrap()).unwrap();
        let non_empty: Vec<_> = updated.entries.iter().filter(|e| !e.is_empty()).collect();
        assert_eq!(non_empty.len(), 1);
        assert_eq!(non_empty[0].partition_type, 0x83);
    }

    /// PAR-002: a delete used to shift the indices the edits after it name.
    #[test]
    fn a_gpt_delete_leaves_later_edits_on_their_own_partitions() {
        use part_tables::gpt::{build_minimal_gpt, Guid};
        let disk_size = 100_000u64 * 512;
        let guid = Guid::from_string("EBD0A0A2-B9E5-4433-87C0-68B6B72699C7").unwrap();
        let gpt = build_minimal_gpt(
            &[
                (guid, 2048, 4095, "a".into()),
                (guid, 4096, 6143, "b".into()),
                (guid, 8192, 10239, "c".into()),
            ],
            disk_size,
        );
        let pmbr = Gpt::build_protective_mbr(disk_size / 512);
        let table = PartitionTable::Gpt {
            protective_mbr: Mbr::parse(&pmbr).unwrap(),
            gpt,
        };
        let mut disk = vec![0u8; disk_size as usize];
        let edits = vec![
            PartitionTableEdit::DeleteEntry { index: 0 },
            PartitionTableEdit::ResizeEntry {
                index: 2,
                new_size_bytes: 4096 * 512,
            },
        ];
        let mut cursor = Cursor::new(&mut disk[..]);
        apply_edits(&mut cursor, &table, &edits, disk_size, &mut |_| {}).unwrap();
        let updated = Gpt::parse(&mut Cursor::new(&disk[..])).unwrap();
        let spans: Vec<(u64, u64)> = updated
            .entries
            .iter()
            .map(|e| (e.first_lba, e.last_lba))
            .collect();
        assert_eq!(spans, vec![(4096, 6143), (8192, 12287)]);
    }

    /// PAR-003: growing the last GPT partition to the disk's end put the backup table inside it.
    #[test]
    fn a_gpt_partition_cannot_grow_into_the_backup_table() {
        use part_tables::gpt::{build_minimal_gpt, Guid};
        let disk_size = 100_000u64 * 512;
        let guid = Guid::from_string("EBD0A0A2-B9E5-4433-87C0-68B6B72699C7").unwrap();
        let gpt = build_minimal_gpt(&[(guid, 2048, 4095, "a".into())], disk_size);
        let pmbr = Gpt::build_protective_mbr(disk_size / 512);
        let table = PartitionTable::Gpt {
            protective_mbr: Mbr::parse(&pmbr).unwrap(),
            gpt,
        };
        let mut disk = vec![0u8; disk_size as usize];
        let mut grow = |sectors: u64| {
            let edits = [PartitionTableEdit::ResizeEntry {
                index: 0,
                new_size_bytes: sectors * 512,
            }];
            apply_edits(
                &mut Cursor::new(&mut disk[..]),
                &table,
                &edits,
                disk_size,
                &mut |_| {},
            )
        };
        assert!(grow(100_000 - 2048).is_err(), "to the very last sector");
        grow(100_000 - 34 - 2048 + 1).expect("up to the last usable LBA");
    }

    /// PAR-004: a size past 2 TiB used to wrap in the MBR's 32-bit field and land as a tiny partition.
    #[test]
    fn an_mbr_size_past_32_bits_is_refused() {
        let mbr_bytes = build_minimal_mbr(0x1234, &[(0x0C, 2048, 1000, false)], 255, 63);
        let mut disk = vec![0u8; 4096 * 512];
        disk[..512].copy_from_slice(&mbr_bytes);
        let table = PartitionTable::Mbr(Mbr::parse(&mbr_bytes).unwrap());
        let edits = [PartitionTableEdit::ResizeEntry {
            index: 0,
            new_size_bytes: (1u64 << 32) * 512 + 512,
        }];
        let err = apply_edits(
            &mut Cursor::new(&mut disk[..]),
            &table,
            &edits,
            u64::MAX,
            &mut |_| {},
        )
        .expect_err("wraps to one sector");
        assert!(err.to_string().contains("32-bit"), "{err}");
        assert_eq!(&disk[..512], &mbr_bytes[..], "the table is untouched");
    }

    // --- SGI disklabel writer tests (Phase 3 of disk_expansion.md) ---

    fn mk_sgi_table_with_one_xfs() -> (PartitionTable, Vec<u8>) {
        use part_tables::sgi::{
            SgiPartitionEntry, SgiVolumeDirEntry, SgiVolumeHeader, SGI_NUM_PARTITIONS,
            SGI_NUM_VOL_DIR, SGI_VOLHDR_MAGIC,
        };
        // One Xfs partition at slot 0 starting at LBA 4096 with 1000 sectors.
        let mut vh = SgiVolumeHeader {
            magic: SGI_VOLHDR_MAGIC,
            root_part_num: 0,
            swap_part_num: 1,
            device_parameters: part_tables::sgi::SgiDeviceParameters::for_geometry(403, 16, 63),
            bootfile: "/unix".to_string(),
            volume_directory: Vec::new(),
            partitions: Vec::new(),
            checksum: 0,
            checksum_valid: true,
        };
        while vh.volume_directory.len() < SGI_NUM_VOL_DIR {
            vh.volume_directory.push(SgiVolumeDirEntry {
                name: String::new(),
                block_num: 0,
                bytes: 0,
            });
        }
        vh.partitions.push(SgiPartitionEntry {
            blocks: 1000,
            first: 4096,
            partition_type_raw: SgiPartitionType::Xfs.as_u32(),
        });
        while vh.partitions.len() < SGI_NUM_PARTITIONS {
            vh.partitions.push(SgiPartitionEntry {
                blocks: 0,
                first: 0,
                partition_type_raw: 0,
            });
        }

        let mut disk = vec![0u8; 100_000 * 512];
        disk[..512].copy_from_slice(&vh.to_bytes());

        (PartitionTable::Sgi(vh), disk)
    }

    #[test]
    fn sgi_resize_grows_blocks_and_recomputes_checksum() {
        let (table, mut disk) = mk_sgi_table_with_one_xfs();
        let edits = vec![PartitionTableEdit::ResizeEntry {
            index: 0,
            new_size_bytes: 2000 * 512,
        }];
        let mut cursor = Cursor::new(&mut disk[..]);
        apply_edits(&mut cursor, &table, &edits, 100_000 * 512, &mut |_| {}).unwrap();

        let updated = SgiVolumeHeader::parse(&disk[..512]).unwrap();
        assert_eq!(updated.partitions[0].blocks, 2000);
        assert_eq!(updated.partitions[0].first, 4096);
        assert_eq!(
            updated.partitions[0].partition_type(),
            SgiPartitionType::Xfs
        );
        // Checksum must round-trip — parse() rejects bad headers, so reaching
        // here means the new sum-to-zero invariant holds.
        assert!(updated.checksum_valid);
    }

    #[test]
    fn sgi_add_entry_fills_first_free_slot() {
        let (table, mut disk) = mk_sgi_table_with_one_xfs();
        let edits = vec![PartitionTableEdit::AddEntry {
            start_lba: 10_000,
            size_bytes: 500 * 512,
            partition_type: SGI_TYPE_BYTE_EFS,
            type_string: None,
            bootable: false,
        }];
        let mut cursor = Cursor::new(&mut disk[..]);
        apply_edits(&mut cursor, &table, &edits, 100_000 * 512, &mut |_| {}).unwrap();

        let updated = SgiVolumeHeader::parse(&disk[..512]).unwrap();
        // Slot 0 still has the original XFS; the new EFS goes into slot 1
        // (slot 8/10 are reserved for volume wrappers but stay empty here
        // so the next empty slot is 1).
        assert_eq!(
            updated.partitions[0].partition_type(),
            SgiPartitionType::Xfs
        );
        assert_eq!(
            updated.partitions[1].partition_type(),
            SgiPartitionType::Efs
        );
        assert_eq!(updated.partitions[1].first, 10_000);
        assert_eq!(updated.partitions[1].blocks, 500);
    }

    #[test]
    fn sgi_delete_clears_slot_in_place() {
        let (table, mut disk) = mk_sgi_table_with_one_xfs();
        let edits = vec![PartitionTableEdit::DeleteEntry { index: 0 }];
        let mut cursor = Cursor::new(&mut disk[..]);
        apply_edits(&mut cursor, &table, &edits, 100_000 * 512, &mut |_| {}).unwrap();

        let updated = SgiVolumeHeader::parse(&disk[..512]).unwrap();
        assert!(updated.partitions[0].is_empty());
    }

    #[test]
    fn sgi_change_type_accepts_string_or_byte() {
        let (table, mut disk) = mk_sgi_table_with_one_xfs();
        let edits = vec![PartitionTableEdit::ChangeType {
            index: 0,
            new_type_byte: 0,
            new_type_string: Some("EFS".into()),
        }];
        let mut cursor = Cursor::new(&mut disk[..]);
        apply_edits(&mut cursor, &table, &edits, 100_000 * 512, &mut |_| {}).unwrap();

        let updated = SgiVolumeHeader::parse(&disk[..512]).unwrap();
        assert_eq!(
            updated.partitions[0].partition_type(),
            SgiPartitionType::Efs
        );
    }

    // ---- SGI disk label ---------------------------------------------------

    /// A minimal but valid label: geometry that parses, one slot at block 119.
    fn dklabel_disk(swabbed: bool) -> Vec<u8> {
        use byteorder::{BigEndian, ByteOrder};
        use part_tables::sgi_dklabel::{swab16_in_place, SGI_DKLABEL_MAGIC};
        let mut img = vec![0u8; 4 * 1024 * 1024];
        BigEndian::write_u32(&mut img[0x00..0x04], SGI_DKLABEL_MAGIC);
        BigEndian::write_u16(&mut img[0x08..0x0A], 100); // cylinders
        BigEndian::write_u16(&mut img[0x0A..0x0C], 4); // heads
        BigEndian::write_u16(&mut img[0x0C..0x0E], 20); // sectors
                                                        // slot 0: 119 .. 119+1000
        BigEndian::write_u32(&mut img[0x16..0x1A], 119);
        BigEndian::write_u32(&mut img[0x1A..0x1E], 1000);
        if swabbed {
            let mut head = img[..512].to_vec();
            swab16_in_place(&mut head);
            img[..512].copy_from_slice(&head);
        }
        img
    }

    fn dklabel_of(img: &[u8]) -> part_tables::sgi_dklabel::SgiDiskLabel {
        part_tables::sgi_dklabel::SgiDiskLabel::parse(&img[..512]).unwrap()
    }

    fn edit_dklabel(img: &mut Vec<u8>, edits: &[PartitionTableEdit]) -> Result<()> {
        let label = dklabel_of(img);
        let total = img.len() as u64;
        let mut cur = Cursor::new(std::mem::take(img));
        let r = part_tables::edit::apply_edits(
            &mut cur,
            part_tables::edit::EditTarget::SgiDkLabel(&label),
            edits,
            total,
            &mut |_| {},
        )
        .map_err(anyhow::Error::from);
        *img = cur.into_inner();
        r
    }

    /// Build a disk with one of the two new tables on it, through the same
    /// writer `rb-cli new hd` uses, so the tests edit what a user would have.
    fn provisioned_disk(kind: crate::partition::type_catalog::TableKind, disk: u64) -> Vec<u8> {
        use crate::partition::provision::{place, Geometry, PartSpec};

        let geometry = Geometry {
            heads: 16,
            sectors_per_track: 63,
        };
        let align = crate::partition::provision::default_align(kind, geometry);
        let specs = vec![PartSpec {
            size: Some(disk / 4),
            type_text: None,
            name: None,
        }];
        let placed = place(&specs, kind, disk, align, geometry).unwrap();
        let mut cur = Cursor::new(vec![0u8; disk as usize]);
        crate::partition::provision::write_table(&mut cur, kind, &placed, disk, geometry).unwrap();
        cur.into_inner()
    }

    fn next_disk() -> Vec<u8> {
        provisioned_disk(
            crate::partition::type_catalog::TableKind::Next,
            64 * 1024 * 1024,
        )
    }

    fn next_label_of(img: &[u8]) -> part_tables::next::NextDiskLabel {
        let mut cur = Cursor::new(img.to_vec());
        part_tables::next::detect(&mut cur).expect("a NeXT label")
    }

    fn edit_next(img: &mut Vec<u8>, edits: &[PartitionTableEdit]) -> Result<()> {
        let label = next_label_of(img);
        let total = img.len() as u64;
        let mut cur = Cursor::new(std::mem::take(img));
        let r = part_tables::edit::apply_edits(
            &mut cur,
            part_tables::edit::EditTarget::Next(&label),
            edits,
            total,
            &mut |_| {},
        )
        .map_err(anyhow::Error::from);
        *img = cur.into_inner();
        r
    }

    /// `p_base` is in 1024-byte sectors past the front porch. An editor that
    /// took the LBA at face value would put the partition at half its offset.
    #[test]
    fn next_move_converts_the_lba_into_porch_relative_sectors() {
        let mut img = next_disk();
        let lba = 8 * 1024 * 1024 / 512;
        edit_next(
            &mut img,
            &[PartitionTableEdit::MoveEntry {
                index: 0,
                new_start_lba: lba,
            }],
        )
        .unwrap();
        let label = next_label_of(&img);
        let (_, p) = label.browsable_partitions().next().unwrap();
        assert_eq!(p.base, (8 * 1024 * 1024 / 1024) - 160);
        assert_eq!(p.start_byte, 8 * 1024 * 1024);
    }

    #[test]
    fn next_add_fills_the_first_free_slot_and_types_it() {
        let mut img = next_disk();
        edit_next(
            &mut img,
            &[PartitionTableEdit::AddEntry {
                start_lba: 32 * 1024 * 1024 / 512,
                size_bytes: 4 * 1024 * 1024,
                partition_type: 0,
                type_string: Some("swap".to_string()),
                bootable: false,
            }],
        )
        .unwrap();
        let label = next_label_of(&img);
        let live: Vec<_> = label.browsable_partitions().collect();
        assert_eq!(live.len(), 2);
        assert_eq!(live[1].0, 1, "slot b, the first free one");
        assert_eq!(live[1].1.fs_type, "swap");
    }

    /// The resize engine emits Resize then Move for one slot; the move used to
    /// read the slot's size from the label parsed before the resize.
    #[test]
    fn next_resize_then_move_keeps_the_new_size() {
        let mut img = next_disk();
        let new_size = 6 * 1024 * 1024;
        edit_next(
            &mut img,
            &[
                PartitionTableEdit::ResizeEntry {
                    index: 0,
                    new_size_bytes: new_size,
                },
                PartitionTableEdit::MoveEntry {
                    index: 0,
                    new_start_lba: 8 * 1024 * 1024 / 512,
                },
            ],
        )
        .unwrap();
        let label = next_label_of(&img);
        let (_, p) = label.browsable_partitions().next().unwrap();
        assert_eq!(p.size as u64 * 1024, new_size);
        assert_eq!(p.start_byte, 8 * 1024 * 1024);
    }

    #[test]
    fn next_two_adds_take_two_slots() {
        let mut img = next_disk();
        let add = |mb: u64| PartitionTableEdit::AddEntry {
            start_lba: mb * 1024 * 1024 / 512,
            size_bytes: 4 * 1024 * 1024,
            partition_type: 0,
            type_string: Some("swap".to_string()),
            bootable: false,
        };
        edit_next(&mut img, &[add(32), add(40)]).unwrap();
        let label = next_label_of(&img);
        let live: Vec<_> = label.browsable_partitions().collect();
        assert_eq!(
            live.iter().map(|(i, _)| *i).collect::<Vec<_>>(),
            vec![0, 1, 2]
        );
    }

    /// A v2 label keeps its checksum after `dl_bad`; stamping v3's offset left
    /// the real one stale, and every copy stopped validating.
    #[test]
    fn next_v2_label_is_still_a_label_after_an_edit() {
        use part_tables::next::{NextDiskLabel, LABEL_SPAN, NEXT_LABEL_V2};
        let mut img = next_disk();
        for block in [0u64, 15, 30, 45] {
            let off = (block * 512) as usize;
            let copy = &mut img[off..off + LABEL_SPAN];
            copy[0..4].copy_from_slice(&NEXT_LABEL_V2.to_be_bytes());
            NextDiskLabel::stamp_checksum(copy, NEXT_LABEL_V2);
        }
        assert_eq!(next_label_of(&img).version, NEXT_LABEL_V2);
        edit_next(
            &mut img,
            &[PartitionTableEdit::ResizeEntry {
                index: 0,
                new_size_bytes: 6 * 1024 * 1024,
            }],
        )
        .unwrap();
        let label = next_label_of(&img);
        assert_eq!(label.version, NEXT_LABEL_V2);
        assert_eq!(
            label.browsable_partitions().next().unwrap().1.size as u64 * 1024,
            6 * 1024 * 1024
        );
    }

    /// Every copy the disk carries has to be rewritten, and only those: a
    /// NeXTSTEP/Intel disk has no copy at block 0.
    #[test]
    fn next_edits_rewrite_only_the_copies_that_exist() {
        use part_tables::next::LABEL_SPAN;

        let mut img = next_disk();
        // Stamp a PC boot sector over the copy at block 0, as NeXTSTEP/Intel does.
        for b in img[..LABEL_SPAN].iter_mut() {
            *b = 0;
        }
        img[510] = 0x55;
        img[511] = 0xAA;
        edit_next(
            &mut img,
            &[PartitionTableEdit::ResizeEntry {
                index: 0,
                new_size_bytes: 8 * 1024 * 1024,
            }],
        )
        .unwrap();
        assert_eq!(&img[510..512], &[0x55, 0xAA], "block 0 was overwritten");
        for block in [15u64, 30, 45] {
            let at = (block * 512) as usize;
            let label =
                part_tables::next::NextDiskLabel::parse(&img[at..at + LABEL_SPAN], 0).unwrap();
            let (_, p) = label.browsable_partitions().next().unwrap();
            assert_eq!(p.size_bytes, 8 * 1024 * 1024, "copy at block {block}");
        }
    }

    #[test]
    fn next_refuses_a_size_that_is_not_whole_label_sectors() {
        let mut img = next_disk();
        let err = edit_next(
            &mut img,
            &[PartitionTableEdit::ResizeEntry {
                index: 0,
                new_size_bytes: 1536,
            }],
        )
        .expect_err("1.5 KiB is not a whole number of 1024-byte sectors");
        assert!(format!("{err:#}").contains("1024-byte sectors"), "{err:#}");
    }

    #[test]
    fn next_set_type_needs_a_string_and_refuses_clearing_the_root() {
        let mut img = next_disk();
        let err = edit_next(
            &mut img,
            &[PartitionTableEdit::ChangeType {
                index: 0,
                new_type_byte: 0x83,
                new_type_string: None,
            }],
        )
        .expect_err("p_type is a name, not a byte");
        assert!(format!("{err:#}").contains("--type-string"), "{err:#}");

        let err = edit_next(
            &mut img,
            &[PartitionTableEdit::SetBootable {
                index: 0,
                bootable: false,
            }],
        )
        .expect_err("d_rootpartition always names a slot");
        assert!(format!("{err:#}").contains("d_rootpartition"), "{err:#}");
    }

    #[test]
    fn next_overlap_is_refused() {
        let mut img = next_disk();
        let err = edit_next(
            &mut img,
            &[PartitionTableEdit::AddEntry {
                start_lba: 2 * 1024 * 1024 / 512,
                size_bytes: 8 * 1024 * 1024,
                partition_type: 0,
                type_string: None,
                bootable: false,
            }],
        )
        .expect_err("lands on top of partition a");
        assert!(format!("{err:#}").contains("overlap"), "{err:#}");
    }

    fn solaris_disk() -> Vec<u8> {
        provisioned_disk(
            crate::partition::type_catalog::TableKind::SolarisX86,
            256 * 1024 * 1024,
        )
    }

    fn solaris_parts(img: &[u8]) -> crate::partition::PartitionTable {
        let mut cur = Cursor::new(img.to_vec());
        crate::partition::PartitionTable::detect(&mut cur).expect("a Solaris x86 disk")
    }

    fn edit_solaris(img: &mut Vec<u8>, edits: &[PartitionTableEdit]) -> Result<()> {
        let table = solaris_parts(img);
        let crate::partition::PartitionTable::SolarisX86 { mbr, label } = &table else {
            panic!("not a Solaris x86 disk");
        };
        let mut cur = Cursor::new(std::mem::take(img));
        let r = part_tables::edit::apply_edits(
            &mut cur,
            EditTarget::SolarisX86 { mbr, label },
            edits,
            0,
            &mut |_| {},
        )
        .map_err(anyhow::Error::from);
        *img = cur.into_inner();
        r
    }

    /// The label sector is a whole `struct dk_label`, so an edit that does not
    /// re-stamp the checksum leaves something Solaris itself would refuse.
    #[test]
    fn solaris_resize_keeps_the_tag_and_restamps_the_checksum() {
        use byteorder::{ByteOrder, LittleEndian};

        let mut img = solaris_disk();
        let before = solaris_parts(&img);
        let crate::partition::PartitionTable::SolarisX86 { label, .. } = &before else {
            unreachable!()
        };
        let (start, tag) = (label.partition_start_lba, label.slices[0].tag);

        edit_solaris(
            &mut img,
            &[PartitionTableEdit::ResizeEntry {
                index: 0,
                new_size_bytes: 16 * 1024 * 1024,
            }],
        )
        .unwrap();

        let at = ((start + 1) * 512) as usize;
        let sector = &img[at..at + 512];
        let mut x = 0u16;
        for w in sector.chunks_exact(2) {
            x ^= LittleEndian::read_u16(w);
        }
        assert_eq!(x, 0, "dkl_cksum no longer closes the sector");
        let after = solaris_parts(&img);
        let crate::partition::PartitionTable::SolarisX86 { label, .. } = &after else {
            unreachable!()
        };
        assert_eq!(label.slices[0].tag, tag, "the tag survived the resize");
        assert_eq!(label.slices[0].size_bytes(), 16 * 1024 * 1024);
    }

    #[test]
    fn solaris_refuses_set_bootable_and_a_slice_past_the_data_area() {
        let mut img = solaris_disk();
        let err = edit_solaris(
            &mut img,
            &[PartitionTableEdit::SetBootable {
                index: 0,
                bootable: true,
            }],
        )
        .expect_err("slices carry no boot flag");
        assert!(format!("{err:#}").contains("MBR entry"), "{err:#}");

        let err = edit_solaris(
            &mut img,
            &[PartitionTableEdit::ResizeEntry {
                index: 0,
                new_size_bytes: 1024 * 1024 * 1024,
            }],
        )
        .expect_err("1 GiB does not fit a 256 MiB disk");
        assert!(format!("{err:#}").contains("data area"), "{err:#}");
    }

    /// A slice tag is a name or a number, and the two must resolve the same.
    #[test]
    fn solaris_set_type_accepts_a_name_or_a_number() {
        let mut img = solaris_disk();
        edit_solaris(
            &mut img,
            &[PartitionTableEdit::ChangeType {
                index: 0,
                new_type_byte: 0,
                new_type_string: Some("usr".to_string()),
            }],
        )
        .unwrap();
        let table = solaris_parts(&img);
        let crate::partition::PartitionTable::SolarisX86 { label, .. } = &table else {
            unreachable!()
        };
        assert_eq!(label.slices[0].tag_name(), "usr");

        edit_solaris(
            &mut img,
            &[PartitionTableEdit::ChangeType {
                index: 0,
                new_type_byte: 7,
                new_type_string: None,
            }],
        )
        .unwrap();
        let table = solaris_parts(&img);
        let crate::partition::PartitionTable::SolarisX86 { label, .. } = &table else {
            unreachable!()
        };
        assert_eq!(label.slices[0].tag_name(), "var");
    }

    #[test]
    fn dklabel_resize_updates_the_slot() {
        let mut img = dklabel_disk(false);
        edit_dklabel(
            &mut img,
            &[PartitionTableEdit::ResizeEntry {
                index: 0,
                new_size_bytes: 2000 * 512,
            }],
        )
        .unwrap();
        assert_eq!(dklabel_of(&img).map[0].size, 2000);
        assert_eq!(dklabel_of(&img).map[0].base, 119);
    }

    #[test]
    fn dklabel_edits_preserve_a_byte_swapped_image() {
        let mut img = dklabel_disk(true);
        assert_eq!(
            dklabel_of(&img).byte_order,
            part_tables::sgi_dklabel::SgiLabelByteOrder::Swabbed
        );
        edit_dklabel(
            &mut img,
            &[PartitionTableEdit::ResizeEntry {
                index: 0,
                new_size_bytes: 1500 * 512,
            }],
        )
        .unwrap();
        let after = dklabel_of(&img);
        // Still swabbed, and the edit landed: writing must not silently
        // normalise the medium's word order.
        assert_eq!(
            after.byte_order,
            part_tables::sgi_dklabel::SgiLabelByteOrder::Swabbed
        );
        assert_eq!(after.map[0].size, 1500);
    }

    #[test]
    fn dklabel_add_uses_the_first_free_slot() {
        let mut img = dklabel_disk(false);
        edit_dklabel(
            &mut img,
            &[PartitionTableEdit::AddEntry {
                start_lba: 2000,
                size_bytes: 500 * 512,
                partition_type: 0,
                type_string: None,
                bootable: false,
            }],
        )
        .unwrap();
        let m = dklabel_of(&img).map;
        assert_eq!((m[1].base, m[1].size), (2000, 500));
    }

    #[test]
    fn dklabel_overlap_is_refused() {
        let mut img = dklabel_disk(false);
        let before = img.clone();
        let err = edit_dklabel(
            &mut img,
            &[PartitionTableEdit::AddEntry {
                start_lba: 500,
                size_bytes: 1000 * 512,
                partition_type: 0,
                type_string: None,
                bootable: false,
            }],
        )
        .unwrap_err();
        assert!(format!("{err}").contains("overlap"), "{err}");
        assert_eq!(img, before, "a refused edit must not write");
    }

    #[test]
    fn dklabel_wrapper_slot_containment_is_allowed() {
        let mut img = dklabel_disk(false);
        // A slot spanning the whole drive is how the label spells "everything".
        edit_dklabel(
            &mut img,
            &[PartitionTableEdit::AddEntry {
                start_lba: 0,
                size_bytes: 8192 * 512,
                partition_type: 0,
                type_string: None,
                bootable: false,
            }],
        )
        .unwrap();
        assert_eq!(dklabel_of(&img).map[1].size, 8192);
    }

    #[test]
    fn dklabel_past_end_is_refused() {
        let mut img = dklabel_disk(false);
        let err = edit_dklabel(
            &mut img,
            &[PartitionTableEdit::ResizeEntry {
                index: 0,
                new_size_bytes: 64 * 1024 * 1024,
            }],
        )
        .unwrap_err();
        assert!(format!("{err}").contains("past the"), "{err}");
    }

    #[test]
    fn dklabel_change_type_is_refused_with_a_reason() {
        let mut img = dklabel_disk(false);
        let err = edit_dklabel(
            &mut img,
            &[PartitionTableEdit::ChangeType {
                index: 0,
                new_type_byte: 0x83,
                new_type_string: None,
            }],
        )
        .unwrap_err();
        assert!(format!("{err}").contains("no type field"), "{err}");
    }

    #[test]
    fn dklabel_set_bootable_moves_d_bootfs() {
        let mut img = dklabel_disk(false);
        // Add a second slot, then boot from the partition listed second.
        edit_dklabel(
            &mut img,
            &[PartitionTableEdit::AddEntry {
                start_lba: 2000,
                size_bytes: 500 * 512,
                partition_type: 0,
                type_string: None,
                bootable: false,
            }],
        )
        .unwrap();
        edit_dklabel(
            &mut img,
            &[PartitionTableEdit::SetBootable {
                index: 1,
                bootable: true,
            }],
        )
        .unwrap();
        assert_eq!(dklabel_of(&img).bootfs, 1);
    }

    /// An empty or wrapper slot is not a partition, so editing one must be
    /// refused rather than landing on a slot the caller never saw.
    #[test]
    fn dklabel_editing_an_unlisted_slot_is_refused() {
        let mut img = dklabel_disk(false);
        let err =
            edit_dklabel(&mut img, &[PartitionTableEdit::DeleteEntry { index: 4 }]).unwrap_err();
        assert!(format!("{err}").contains("not a listed partition"), "{err}");
    }
}
