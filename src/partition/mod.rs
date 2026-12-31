pub mod alignment;
pub mod editor;
mod free;
pub mod mac_cd_builder;
pub mod next_cd_builder;
pub(crate) mod overlay;
pub mod provision;
pub mod resize;
pub mod sgi_hdd_builder;
pub mod type_catalog;
pub mod x68k_hdd_builder;
pub mod x68k_ipl;

// Detection and the table types live in the MIT rb-detection crate; the app sees them here.
pub use rb_detection::table::*;
// The parent-module names the partition tests were written against.
#[cfg(test)]
use {
    crate::error::RustyBackupError,
    part_tables::{apm, gpt, sgi, x68k},
    part_tables::{apm::TsMap, mbr::Mbr, x68k::X68kPartitionTable},
    std::io::{Read, Seek, SeekFrom},
};

/// The crate's rows (table, then LVM / RAID volumes), with ISO 9660 partitions named by content.
pub fn partitions_with_volumes<R: std::io::Read + std::io::Seek>(
    reader: &mut R,
    table: &PartitionTable,
) -> Vec<PartitionInfo> {
    let mut rows = rb_detection::table::partitions_with_volumes(reader, table);
    crate::fs::relabel_iso9660_rows(reader, &mut rows);
    rows
}

pub use alignment::{detect_alignment, AlignmentType, PartitionAlignment};
pub use free::{
    free_regions, free_regions_from_ranges, largest_free_region, parse_size, FreeRegion,
};

/// The byte offset of the MBR entry for the extended container starting at `start_lba`.
pub(crate) fn extended_entry_offset(mbr: &[u8; 512], start_lba: u64) -> Option<usize> {
    (0..4).map(|i| 446 + i * 16).find(|&off| {
        let entry_start =
            u32::from_le_bytes([mbr[off + 8], mbr[off + 9], mbr[off + 10], mbr[off + 11]]);
        matches!(mbr[off + 4], 0x05 | 0x0F | 0x85) && entry_start as u64 == start_lba
    })
}

/// Set the sector count of the extended container at `start_lba`; `false` when the MBR has none
/// there. The restore, raw export and VHD export each patched it with their own copy (RST-023).
pub(crate) fn set_extended_total_sectors(mbr: &mut [u8; 512], start_lba: u64, total: u32) -> bool {
    let Some(off) = extended_entry_offset(mbr, start_lba) else {
        return false;
    };
    mbr[off + 12..off + 16].copy_from_slice(&total.to_le_bytes());
    true
}

#[cfg(test)]
mod tests;

#[cfg(test)]
mod native_slot_tests {
    use super::*;

    /// The `slot` column and `@sN` must agree with the platform's own tools:
    /// `diskutil` counts APM map entries from 1, so the third entry is `s3`.
    #[test]
    fn apm_slots_match_diskutil_numbering() {
        let apm = apm::build_minimal_apm(
            &[
                ("Apple_Driver43".to_string(), 64, 32),
                ("Apple_HFS".to_string(), 96, 1000),
                ("Apple_HFS".to_string(), 1096, 1000),
            ],
            512,
            4000,
        );
        let table = PartitionTable::Apm(apm);
        assert!(table.has_native_slots());

        // The map and driver entries are filtered out, so position and slot
        // diverge — which is the whole reason both are shown.
        let parts = table.partitions();
        assert_eq!(parts.len(), 2, "map + driver are not data partitions");
        assert_eq!(table.native_slot(&parts[0]), Some(3));
        assert_eq!(table.native_slot(&parts[1]), Some(4));
    }
}

#[cfg(test)]
mod type_name_parity {
    use super::*;

    /// Never called — it exists so that adding a `PartitionTable` variant is a
    /// compile error here, which is the cue to extend `ALL_TYPE_NAMES` too.
    #[allow(dead_code)]
    fn every_variant_has_an_index(t: &PartitionTable) -> usize {
        match t {
            PartitionTable::Mbr(_) => 0,
            PartitionTable::Gpt { .. } => 1,
            PartitionTable::Apm(_) => 2,
            PartitionTable::Rdb(_) => 3,
            PartitionTable::Sgi(_) => 4,
            PartitionTable::SgiDkLabel(_) => 5,
            PartitionTable::Sun(_) => 6,
            PartitionTable::Next(_) => 7,
            PartitionTable::SolarisX86 { .. } => 8,
            PartitionTable::Ahdi(_) => 9,
            PartitionTable::X68k { .. } => 10,
            PartitionTable::None { .. } => 11,
            PartitionTable::Dsd { .. } => 12,
            PartitionTable::Bsd(_) => 13,
            PartitionTable::HpuxLvm(_) => 14,
            PartitionTable::AixLvm(_) => 15,
            PartitionTable::ApmTs(_) => 16,
            PartitionTable::Apollo(_) => 17,
            PartitionTable::Xbox(_) => 18,
            PartitionTable::Overlay(_) => 19,
            PartitionTable::Pc98(_) => 20,
            PartitionTable::Idedos(_) => 21,
        }
    }

    #[test]
    fn all_type_names_covers_every_variant() {
        assert_eq!(
            PartitionTable::ALL_TYPE_NAMES.len(),
            14,
            "a PartitionTable variant was added or removed: update ALL_TYPE_NAMES, \
             every_variant_has_an_index, and the README table tests/doc_parity.rs checks"
        );
    }
}

#[cfg(test)]
mod layout_expectation_tests {
    use super::*;

    fn superfloppy() -> PartitionTable {
        PartitionTable::None {
            size_bytes: 1_474_560,
            fs_hint: "FAT".into(),
        }
    }

    #[test]
    fn superfloppy_is_not_partitioned() {
        let pt = superfloppy();
        assert!(!pt.is_partitioned());
        assert!(pt.layout_matches("superfloppy"));
        assert!(pt.layout_matches("FLAT"));
        assert!(pt.layout_matches("none"));
        assert!(!pt.layout_matches("partitioned"));
        assert!(!pt.layout_matches("mbr"));
    }

    #[test]
    fn a_scheme_name_matches_only_itself() {
        let pt = PartitionTable::Dsd {
            size_bytes: 409_600,
        };
        assert!(pt.layout_matches("dsd"));
        assert!(!pt.layout_matches("mbr"));
        // Dsd has no on-disk table but yields two addressable volumes, so it
        // answers "partitioned" — that is what a caller is actually asking.
        assert!(pt.layout_matches("partitioned"));
        assert!(!pt.layout_matches("superfloppy"));
    }

    #[test]
    fn punctuation_and_case_are_ignored() {
        let pt = PartitionTable::Dsd {
            size_bytes: 409_600,
        };
        assert!(pt.layout_matches("D-S-D"));
        assert!(pt.layout_matches("dsd "));
    }

    #[test]
    fn the_vocabulary_covers_every_scheme_and_alias() {
        // A new PartitionTable variant must become askable, not silently
        // unaskable; ALL_TYPE_NAMES is pinned against the variant count by
        // type_name_parity, so this inherits that guard.
        for n in PartitionTable::ALL_TYPE_NAMES {
            assert!(is_known_layout(n), "{n} should be askable");
        }
        for (a, _) in PartitionTable::LAYOUT_ALIASES {
            assert!(is_known_layout(a), "{a} should be askable");
        }
        assert!(!is_known_layout("mbrr"));
        assert!(!is_known_layout(""));
    }
}

#[cfg(test)]
mod overlap_tests {
    use super::*;

    fn part(index: usize, start_lba: u64, size_bytes: u64) -> PartitionInfo {
        PartitionInfo {
            index,
            type_name: "test".into(),
            partition_type_byte: 0,
            start_lba,
            start_byte: None,
            size_bytes,
            bootable: false,
            is_logical: false,
            is_extended_container: false,
            partition_type_string: None,
            hfs_block_size: None,
            rdb_part_block: None,
            drv_name: None,
        }
    }

    #[test]
    fn adjacent_partitions_do_not_overlap() {
        // 119..17969, 17969..35700, 35700..115430 — the SGI-DkLabel fixture.
        let parts = [
            part(0, 119, 17_850 * 512),
            part(1, 17_969, 17_731 * 512),
            part(2, 35_700, 79_730 * 512),
        ];
        assert!(!partitions_overlap(&parts));
    }

    /// An `fx` disk describes several alternative layouts at once, so two of
    /// its slots really do claim the same sectors.
    #[test]
    fn sgi_alternative_layouts_overlap() {
        let parts = [
            part(0, 2_520, 39_480 * 512),
            part(1, 1_533_000, 39_480 * 512),
            part(2, 2_520, 1_569_960 * 512),
        ];
        assert!(partitions_overlap(&parts));
    }

    /// Order of the input must not matter — the SGI slot list is not sorted.
    #[test]
    fn overlap_is_found_whatever_the_slot_order() {
        let parts = [part(0, 1_000, 512), part(1, 0, 2_000 * 512)];
        assert!(partitions_overlap(&parts));
    }

    #[test]
    fn a_zero_length_slot_cannot_overlap_anything() {
        let parts = [part(0, 2_520, 0), part(1, 2_520, 512)];
        assert!(!partitions_overlap(&parts));
    }

    /// MBR gets away with the same shape because `build_ebr_chain` rebuilds
    /// its EBRs on restore; nothing rebuilds an AHDI XGM chain, so those disks
    /// have to be imaged whole.
    #[test]
    fn an_ahdi_xgm_chain_forces_a_whole_disk_body() {
        let mut logical = part(1, 2_048, 1024);
        logical.is_logical = true;
        let parts = [part(0, 2, 1024), logical];
        let ahdi = ahdi_table();
        assert_eq!(
            whole_disk_body_reason(&ahdi, &parts),
            Some("its XGM extended chain has no writer")
        );
        // Primaries only: the per-partition split is fine.
        assert_eq!(whole_disk_body_reason(&ahdi, &parts[..1]), None);
    }

    /// A real two-primary AHDI root sector, built by the provisioner.
    fn ahdi_table() -> PartitionTable {
        use crate::partition::provision::{self, Geometry, PartSpec};
        use crate::partition::type_catalog::TableKind;
        const TOTAL: u64 = 8 * 1024 * 1024;
        let geometry = Geometry::default();
        let specs = vec![PartSpec {
            size: Some(2 * 1024 * 1024),
            type_text: Some("GEM".to_string()),
            name: None,
        }];
        let align = provision::default_align(TableKind::Atari, geometry);
        let placed =
            provision::place(&specs, TableKind::Atari, TOTAL, align, geometry).expect("place");
        let mut img = std::io::Cursor::new(vec![0u8; TOTAL as usize]);
        provision::write_table(&mut img, TableKind::Atari, &placed, TOTAL, geometry)
            .expect("write an AHDI root sector");
        img.set_position(0);
        PartitionTable::detect(&mut img).expect("detect AHDI")
    }

    #[test]
    fn the_whole_disk_stand_in_starts_at_zero_and_spans_the_drive() {
        let table = PartitionTable::None {
            size_bytes: 4096,
            fs_hint: "Unknown".into(),
        };
        let p = whole_disk_partition(&table, 4096);
        assert_eq!(p.byte_offset(), 0, "its body has to carry the label");
        assert_eq!(p.size_bytes, 4096);
    }
}

#[cfg(test)]
mod unrecognized_media_tests {
    use super::*;
    use std::io::Cursor;

    /// Nothing identified the medium, so the diagnosis must say that — not
    /// blame the MBR, which for a signatureless format was never there to be
    /// wrong. Regression guard for the message that sent a user hunting a
    /// detection regression that did not exist.
    #[test]
    fn unidentified_media_names_itself_and_offers_a_way_out() {
        let mut img = vec![0x5Au8; 600 * 1024];
        img[510] = 0x12;
        img[511] = 0x34;
        let err = PartitionTable::detect(&mut Cursor::new(img)).unwrap_err();
        assert!(
            matches!(err, RustyBackupError::UnrecognizedMedia(_)),
            "expected UnrecognizedMedia, got {err:?}"
        );
        let text = err.to_string();
        assert!(text.contains("no partition table"), "got: {text}");
        assert!(text.contains("--fs-type"), "must offer the way out: {text}");
    }

    /// A whitelisted floppy size keeps its superfloppy fallback. Signatureless
    /// discs of other sizes must still fail — `cli_cpm_floppy::
    /// ls_without_fs_type_still_errors_clearly` depends on it.
    #[test]
    fn a_whitelisted_floppy_size_still_falls_back_to_superfloppy() {
        let mut img = vec![0x5Au8; 1_474_560];
        img[510] = 0x12;
        img[511] = 0x34;
        let table = PartitionTable::detect(&mut Cursor::new(img)).unwrap();
        assert!(matches!(table, PartitionTable::None { .. }));
    }
}

#[cfg(test)]
mod detection_snapshot;
#[cfg(test)]
mod moved_tests;
#[cfg(test)]
mod relabel_tests;
