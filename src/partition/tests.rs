use super::*;
use disk_core::display::format_size;
use std::io::Cursor;

#[test]
fn only_the_extended_entry_at_that_start_is_resized() {
    let mut mbr = [0u8; 512];
    let entry = |mbr: &mut [u8; 512], i: usize, ty: u8, start: u32| {
        let off = 446 + i * 16;
        mbr[off + 4] = ty;
        mbr[off + 8..off + 12].copy_from_slice(&start.to_le_bytes());
    };
    entry(&mut mbr, 0, 0x06, 2048);
    entry(&mut mbr, 1, 0x0F, 4096);
    assert!(
        !set_extended_total_sectors(&mut mbr, 2048, 9),
        "a FAT entry is not extended"
    );
    assert!(!set_extended_total_sectors(&mut mbr, 8192, 9));
    assert!(set_extended_total_sectors(&mut mbr, 4096, 777));
    assert_eq!(&mbr[446 + 16 + 12..446 + 32], &777u32.to_le_bytes());
    assert_eq!(&mbr[446 + 12..446 + 16], &[0; 4]);
}

fn part(index: usize, start_lba: u64, size_bytes: u64) -> PartitionInfo {
    PartitionInfo {
        index,
        type_name: "t".into(),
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

const MIB: u64 = 1024 * 1024;

#[test]
fn free_regions_finds_leading_middle_and_trailing_gaps() {
    // 100 MiB disk: table area, 10 MiB part, 10 MiB hole, 10 MiB part, rest free.
    let parts = vec![
        part(0, 2048, 10 * MIB),
        part(1, 2048 + (20 * MIB / 512), 10 * MIB),
    ];
    let regions = free_regions(&parts, 100 * MIB);
    assert_eq!(
        regions,
        vec![
            FreeRegion {
                start_lba: 0,
                size_bytes: 2048 * 512
            },
            FreeRegion {
                start_lba: 2048 + (10 * MIB / 512),
                size_bytes: 10 * MIB
            },
            FreeRegion {
                start_lba: 2048 + (30 * MIB / 512),
                size_bytes: 70 * MIB - 2048 * 512
            },
        ],
    );
}

#[test]
fn free_regions_ignores_extended_container_and_full_disk() {
    let mut container = part(0, 2048, 90 * MIB);
    container.is_extended_container = true;
    let parts = vec![container, part(1, 2048 + 2048, 90 * MIB - MIB)];
    // The container is skipped, so the trailing gap is measured off the
    // logical partition's end, not the container's.
    let regions = free_regions(&parts, 100 * MIB);
    assert_eq!(regions.len(), 2);
    assert_eq!(regions[0].start_lba, 0);

    // A disk with no room left reports nothing.
    assert!(free_regions(&[part(0, 0, 100 * MIB)], 100 * MIB).is_empty());
}

#[test]
fn largest_free_region_clamps_below_min_start() {
    // Only gap is the head-of-disk table area plus a 40 MiB tail.
    let parts = vec![part(0, 2048, 50 * MIB)];
    let biggest = largest_free_region(&parts, 100 * MIB, 2048).unwrap();
    assert_eq!(biggest.start_lba, 2048 + (50 * MIB / 512));
    assert_eq!(biggest.size_bytes, 50 * MIB - 2048 * 512);

    // With no partitions the whole disk is one gap, clamped past the table.
    let whole = largest_free_region(&[], 100 * MIB, 2048).unwrap();
    assert_eq!(whole.start_lba, 2048);
    assert_eq!(whole.size_bytes, 100 * MIB - 2048 * 512);
}

#[test]
fn largest_free_region_prefers_a_middle_gap_over_a_smaller_tail() {
    let parts = vec![
        part(0, 2048, 10 * MIB),
        part(1, 2048 + (60 * MIB / 512), 35 * MIB),
    ];
    let biggest = largest_free_region(&parts, 100 * MIB, 2048).unwrap();
    assert_eq!(biggest.start_lba, 2048 + (10 * MIB / 512));
    assert_eq!(biggest.size_bytes, 50 * MIB);
}

#[test]
fn byte_offset_honors_start_byte_override() {
    let mut p = PartitionInfo {
        index: 0,
        type_name: "t".into(),
        partition_type_byte: 0,
        start_lba: 64,
        start_byte: None,
        size_bytes: 0,
        bootable: false,
        is_logical: false,
        is_extended_container: false,
        partition_type_string: None,
        hfs_block_size: None,
        rdb_part_block: None,
        drv_name: None,
    };
    // No override -> start_lba * 512.
    assert_eq!(p.byte_offset(), 64 * 512);
    // Override -> the exact (possibly non-512-aligned) byte.
    p.start_byte = Some(8448);
    assert_eq!(p.byte_offset(), 8448);
}

#[test]
fn x68k_sasi_partition_info_carries_non_aligned_byte_offset() {
    // SASI table at byte 0x400, 256-byte sectors, partition at sector 33.
    let table = X68kPartitionTable {
        disk_size_field: 0,
        entries: vec![x68k::X68kEntry {
            name_raw: *b"Human68k",
            name_display: "Human68k".into(),
            start_sector: 33,
            length_sectors: 40750,
        }],
    };
    let pt = PartitionTable::X68k {
        table,
        size_bytes: 10_441_728,
        sector_size: 256,
    };
    let infos = pt.partitions();
    assert_eq!(infos.len(), 1);
    // byte_offset() must be the exact 256-byte-sector offset, which is
    // NOT recoverable from start_lba * 512.
    assert_eq!(infos[0].byte_offset(), 33 * 256);
    assert_eq!(infos[0].size_bytes, 40750 * 256);
    assert_ne!(infos[0].start_lba * 512, infos[0].byte_offset());
}

/// (type, start_lba, sectors, start_head, start_sec, start_cyl,
/// end_head, end_sec, end_cyl) — test-only MBR entry tuple.
type MbrChsEntry = (u8, u32, u32, u8, u8, u16, u8, u8, u16);

/// Build MBR bytes with specific partition start LBAs and CHS values.
fn make_mbr_with_chs(entries: &[MbrChsEntry]) -> [u8; 512] {
    let mut data = [0u8; 512];
    data[440..444].copy_from_slice(&0x12345678u32.to_le_bytes());

    for (i, &(ptype, start_lba, sectors, sh, ss, sc, eh, es, ec)) in entries.iter().enumerate() {
        let offset = 446 + i * 16;
        data[offset] = 0x80; // bootable
        data[offset + 1] = sh;
        data[offset + 2] = (ss & 0x3F) | ((sc >> 2) as u8 & 0xC0);
        data[offset + 3] = sc as u8;
        data[offset + 4] = ptype;
        data[offset + 5] = eh;
        data[offset + 6] = (es & 0x3F) | ((ec >> 2) as u8 & 0xC0);
        data[offset + 7] = ec as u8;
        data[offset + 8..offset + 12].copy_from_slice(&start_lba.to_le_bytes());
        data[offset + 12..offset + 16].copy_from_slice(&sectors.to_le_bytes());
    }

    data[510] = 0x55;
    data[511] = 0xAA;
    data
}

#[test]
fn test_detect_mbr_from_reader() {
    let mbr_data = make_mbr_with_chs(&[(0x0C, 2048, 1048576, 0, 1, 0, 254, 63, 100)]);
    let mut cursor = Cursor::new(mbr_data.to_vec());
    let table = PartitionTable::detect(&mut cursor).unwrap();

    assert_eq!(table.type_name(), "MBR");
    assert_eq!(table.partitions().len(), 1);
    assert_eq!(table.partitions()[0].type_name, "FAT32 (LBA)");
}

/// An `ER` DDR + `TS` map disk with a blank HFS volume at block 6 (The Manhole's layout).
fn ts_map_hfs_disk(name: &str) -> Vec<u8> {
    use part_tables::apm::TsEntry;
    let hfs = fs_mac::hfs::create_blank_hfs(4 * 1024 * 1024, 512, name).unwrap();
    let blocks = (hfs.len() / 512) as u32;
    let entry = TsEntry {
        start_block: 6,
        block_count: blocks,
        fs_id: "TFS1".into(),
    };
    let mut disk = TsMap::build_blocks(6 + blocks, &[entry]);
    disk.resize(6 * 512, 0);
    disk.extend_from_slice(&hfs);
    disk
}

#[test]
fn ts_map_disk_opens_its_hfs_volume_through_the_source_path() {
    let tmp = tempfile::tempdir().unwrap();
    let path = tmp.path().join("manhole.img");
    std::fs::write(&path, ts_map_hfs_disk("Manhole CD-ROM")).unwrap();
    let mut src = crate::model::source_reader::open_read(&path).unwrap();
    let table = PartitionTable::detect(&mut src).unwrap();
    assert_eq!(table.type_name(), "APM-TS");
    let parts = table.partitions();
    assert_eq!(parts.len(), 1);
    assert_eq!(parts[0].partition_type_string.as_deref(), Some("Apple_HFS"));
    assert_eq!(parts[0].byte_offset(), 6 * 512);
    assert_eq!(table.native_slot(&parts[0]), Some(1));
    let fs = crate::fs::open_filesystem(
        crate::model::source_reader::open_read(&path).unwrap(),
        parts[0].byte_offset(),
        parts[0].partition_type_byte,
        parts[0].partition_type_string.as_deref(),
    )
    .unwrap();
    assert_eq!(fs.volume_label(), Some("Manhole CD-ROM"));
}

#[test]
fn detect_zeroed_ddr_apm_cd() {
    // A classic-Mac CD with a valid APM but an all-zero block 0 (a CD needs
    // no SCSI driver block) and its PM map at byte 1024 must detect as APM,
    // not error out with "invalid boot signature".
    let block_size = 1024usize;
    let entries: &[(&str, u32, u32)] = &[
        ("Apple_partition_map", 1, 3),
        ("Apple_HFS", 64, 200),
        ("Apple_Free", 264, 100),
    ];
    let total_blocks = 1 + entries.len();
    let mut data = vec![0u8; total_blocks * block_size]; // block 0 stays zero
    for (i, (ptype, start, count)) in entries.iter().enumerate() {
        let off = (1 + i) * block_size;
        data[off..off + 2].copy_from_slice(&0x504Du16.to_be_bytes()); // "PM"
        data[off + 4..off + 8].copy_from_slice(&(entries.len() as u32).to_be_bytes());
        data[off + 8..off + 12].copy_from_slice(&start.to_be_bytes());
        data[off + 12..off + 16].copy_from_slice(&count.to_be_bytes());
        let pt = ptype.as_bytes();
        data[off + 48..off + 48 + pt.len()].copy_from_slice(pt); // partition_type
        data[off + 88..off + 92].copy_from_slice(&0x33u32.to_be_bytes()); // status
    }

    let mut cursor = Cursor::new(data);
    let table = PartitionTable::detect(&mut cursor).expect("zeroed-DDR APM must detect");
    match &table {
        PartitionTable::Apm(apm) => {
            assert!(
                !apm.ddr_present,
                "ddr_present should be false for a zeroed DDR"
            );
            assert_eq!(apm.entries.len(), 3);
            assert_eq!(apm.entries[1].partition_type, "Apple_HFS");
            assert_eq!(apm.entries[1].start_block, 64);
        }
        other => panic!("expected APM, got {}", other.type_name()),
    }
}

#[test]
fn test_format_size() {
    assert_eq!(format_size(0), "0 B");
    assert_eq!(format_size(512), "512 B");
    assert_eq!(format_size(1024), "1.0 KiB");
    assert_eq!(format_size(1048576), "1.0 MiB");
    assert_eq!(format_size(1073741824), "1.0 GiB");
    assert_eq!(format_size(1099511627776), "1.0 TiB");
    assert_eq!(format_size(536870912), "512.0 MiB");
}

#[test]
fn test_detect_superfloppy_fat12() {
    // Build a realistic FAT12 VBR with non-zero boot code in partition table area
    let mut data = vec![0u8; 1474560]; // 1.44 MB floppy
    data[0] = 0xEB; // JMP short
    data[1] = 0x3C;
    data[2] = 0x90; // NOP
                    // OEM ID
    data[3..11].copy_from_slice(b"MSDOS5.0");
    // bytes_per_sector = 512
    data[11] = 0x00;
    data[12] = 0x02;
    // sectors_per_cluster = 1
    data[13] = 0x01;
    // reserved_sectors = 1
    data[14] = 0x01;
    data[15] = 0x00;
    // num_fats = 2
    data[16] = 0x02;
    // media descriptor = 0xF0 (floppy)
    data[21] = 0xF0;
    // Boot signature
    data[510] = 0x55;
    data[511] = 0xAA;
    // Simulate non-zero bootstrap code in the partition table area (bytes 446-509)
    // This is common in real floppy VBRs and should NOT prevent superfloppy detection
    for (i, slot) in data[446..510].iter_mut().enumerate() {
        *slot = 0xCD + ((446 + i) as u8 % 17); // arbitrary non-zero boot code
    }

    let mut cursor = Cursor::new(data);
    let table = PartitionTable::detect(&mut cursor).unwrap();
    assert_eq!(table.type_name(), "None");
    let parts = table.partitions();
    assert_eq!(parts.len(), 1);
    assert_eq!(parts[0].start_lba, 0);
    assert_eq!(parts[0].size_bytes, 1474560);
    assert_eq!(parts[0].type_name, "FAT");
}

/// A `.mdv` cartridge header, as it appears on a real MiSTer cartridge:
/// ten zero bytes, an `ff ff ff` sync, then the ASCII name.
fn mdv_sector_zero() -> [u8; 512] {
    let mut s = [0u8; 512];
    s[0x0A] = 0xFF;
    s[0x0B] = 0xFF;
    s[0x0C] = 0xFF;
    s[0x0E..0x18].copy_from_slice(b"Test      ");
    s
}

#[test]
fn an_mdv_cartridge_is_a_superfloppy_not_a_bad_mbr() {
    let sector0 = mdv_sector_zero();
    let mut img = vec![0u8; fs_8bit::qdos_mdv::MDV_CART_BYTES];
    img[..512].copy_from_slice(&sector0);
    let mut cur = std::io::Cursor::new(img);
    assert_eq!(
        detect_superfloppy(&sector0, &mut cur).as_deref(),
        Some("qdos_mdv"),
        "R-033: the MBR parse used to claim this and refuse the cartridge"
    );
}

/// The control in the other direction, which is what R-022 taught: a probe
/// that fires too eagerly is worse than one that never fires. Both halves
/// of the gate have to be required.
#[test]
fn the_mdv_probe_needs_both_the_size_and_the_header() {
    // Right header, wrong length.
    let sector0 = mdv_sector_zero();
    let mut short = std::io::Cursor::new(vec![0u8; 4096]);
    assert_ne!(
        detect_superfloppy(&sector0, &mut short).as_deref(),
        Some("qdos_mdv"),
        "a cartridge header at the wrong length must not be claimed"
    );

    // Right length, wrong header — an all-zero cartridge-sized file.
    let blank = [0u8; 512];
    let mut sized = std::io::Cursor::new(vec![0u8; fs_8bit::qdos_mdv::MDV_CART_BYTES]);
    assert_ne!(
        detect_superfloppy(&blank, &mut sized).as_deref(),
        Some("qdos_mdv"),
        "cartridge-sized bytes without the header must not be claimed"
    );
}

#[test]
fn qnx2_hard_disk_one_based_start_is_corrected() {
    // LEXICON layout: type 0x07 entry says sector 30, the QNX 2 volume's block 1 is sector 29.
    let mut img = vec![0u8; 64 * 512];
    img[0x1BE + 4] = 0x07;
    img[0x1BE + 8..0x1BE + 12].copy_from_slice(&30u32.to_le_bytes());
    img[0x1BE + 12..0x1BE + 16].copy_from_slice(&34u32.to_le_bytes());
    img[510] = 0x55;
    img[511] = 0xAA;
    let b1 = 29 * 512;
    img[b1 + 68] = 0x40;
    img[b1 + 68 + 1..b1 + 68 + 5].copy_from_slice(&3u32.to_le_bytes());
    img[b1 + 68 + 26] = 0x25;
    // Block 3 (sector 31): the root's extent header, 4 data bytes.
    img[31 * 512 + 8..31 * 512 + 12].copy_from_slice(&4u32.to_le_bytes());
    let mut first = [0u8; 512];
    first.copy_from_slice(&img[..512]);
    let mut mbr = Mbr::parse(&first).unwrap();
    qnx2_one_based_starts(&mut std::io::Cursor::new(img), &mut mbr, &first);
    assert_eq!(mbr.entries[0].start_lba, 29);
    // An NTFS-style 0x07 entry with nothing QNX-like before it is left alone.
    let mut plain = Mbr::parse(&first).unwrap();
    qnx2_one_based_starts(
        &mut std::io::Cursor::new(vec![0u8; 64 * 512]),
        &mut plain,
        &first,
    );
    assert_eq!(plain.entries[0].start_lba, 30);
}

/// An ICON disk whose fdisk wrote starts 0-based (ICONdrive2, 64 x 32 geometry) keeps them.
#[test]
fn icon_disk_with_zero_based_start_is_left_alone() {
    let disk = |root_sector: usize| {
        let mut img = vec![0u8; 64 * 512];
        img[0x10] = 0x02;
        img[0x2F] = 0x03;
        img[0x1BE + 4] = 0x07;
        img[0x1BE + 8..0x1BE + 12].copy_from_slice(&30u32.to_le_bytes());
        img[0x1BE + 12..0x1BE + 16].copy_from_slice(&34u32.to_le_bytes());
        img[510] = 0x55;
        img[511] = 0xAA;
        let b1 = root_sector * 512;
        img[b1 + 68] = 0x40;
        img[b1 + 68 + 1..b1 + 68 + 5].copy_from_slice(&3u32.to_le_bytes());
        img[b1 + 68 + 26] = 0x25;
        let ext = (root_sector + 2) * 512;
        img[ext + 8..ext + 12].copy_from_slice(&4u32.to_le_bytes());
        img
    };
    for (root, want) in [(30, 30), (29, 29)] {
        let img = disk(root);
        let mut first = [0u8; 512];
        first.copy_from_slice(&img[..512]);
        let mut mbr = Mbr::parse(&first).unwrap();
        qnx2_one_based_starts(&mut std::io::Cursor::new(img), &mut mbr, &first);
        assert!(mbr.icon_qnx2);
        assert_eq!(mbr.entries[0].start_lba, want, "root at sector {root}");
        assert_eq!(mbr.icon_blank, 0);
    }
    // A blank second partition follows the disk's convention, not the 1-based default.
    let mut img = disk(30);
    img[0x1CE + 4] = 0x08;
    img[0x1CE + 8..0x1CE + 12].copy_from_slice(&50u32.to_le_bytes());
    img[0x1CE + 12..0x1CE + 16].copy_from_slice(&10u32.to_le_bytes());
    let mut first = [0u8; 512];
    first.copy_from_slice(&img[..512]);
    let mut mbr = Mbr::parse(&first).unwrap();
    qnx2_one_based_starts(&mut std::io::Cursor::new(img), &mut mbr, &first);
    assert_eq!(mbr.entries[1].start_lba, 50);
    assert_eq!(mbr.icon_blank, 0b10);
}

#[test]
fn detect_superfloppy_qdos_fat_without_jump_bytes() {
    // The QDOS `work.ph` boot sector: "IBM  2.0", 202 x 512-byte sectors, media F8, no jump.
    let mut img = vec![0u8; 202 * 512];
    img[3..11].copy_from_slice(b"IBM  2.0");
    img[11..24].copy_from_slice(&[0, 2, 1, 1, 0, 2, 0x40, 0, 0xCA, 0, 0xF8, 1, 0]);
    let mut first = [0u8; 512];
    first.copy_from_slice(&img[..512]);
    let got = detect_superfloppy(&first, &mut std::io::Cursor::new(img.clone()));
    assert_eq!(got.as_deref(), Some("FAT"));
    img.extend_from_slice(&[0u8; 512]);
    let got = detect_superfloppy(&first, &mut std::io::Cursor::new(img));
    assert_ne!(
        got.as_deref(),
        Some("FAT"),
        "only claimed at its exact length"
    );
}

#[test]
fn detect_superfloppy_by_fs_signature() {
    // Each FS signature planted at its magic offset must be detected as a
    // bare (partition-table = None) volume of that type — the bare-FS probe
    // fires before the MBR parse. FAT12's fuller BPB + geometry asserts stay
    // in test_detect_superfloppy_fat12. `build` returns a fresh image so the
    // per-FS buffer size (btrfs needs 0x10000+, HFS is an 800K floppy) can
    // differ.
    // (expected fs type, builder that returns a fresh synthetic image).
    type Case = (&'static str, fn() -> Vec<u8>);
    let cases: &[Case] = &[
        ("NTFS", || {
            // OEM ID "NTFS    " at offset 3 discriminates from a junk MBR.
            let mut d = vec![0u8; 1024 * 1024];
            d[0] = 0xEB;
            d[1] = 0x52;
            d[2] = 0x90;
            d[3..11].copy_from_slice(b"NTFS    ");
            for (i, s) in d[446..510].iter_mut().enumerate() {
                *s = 0x4E + ((446 + i) as u8 % 13);
            }
            d[510] = 0x55;
            d[511] = 0xAA;
            d
        }),
        ("exFAT", || {
            let mut d = vec![0u8; 1024 * 1024];
            d[0] = 0xEB;
            d[1] = 0x76;
            d[2] = 0x90;
            d[3..11].copy_from_slice(b"EXFAT   ");
            for (i, s) in d[446..510].iter_mut().enumerate() {
                *s = 0x4E + ((446 + i) as u8 % 13);
            }
            d[510] = 0x55;
            d[511] = 0xAA;
            d
        }),
        ("XFS", || {
            // "XFSB" at byte 0; no 0xAA55 signature.
            let mut d = vec![0u8; 1024 * 1024];
            d[0..4].copy_from_slice(b"XFSB");
            d
        }),
        ("ext", || {
            // ext2/3/4 magic 0xEF53 (LE) at 0x38 of the superblock at 1024,
            // with the inode and block counts a real volume never has at zero.
            let mut d = vec![0u8; 1024 * 1024];
            d[1024..1028].copy_from_slice(&128u32.to_le_bytes());
            d[1028..1032].copy_from_slice(&1024u32.to_le_bytes());
            d[1024 + 0x38] = 0x53;
            d[1024 + 0x39] = 0xEF;
            d
        }),
        ("btrfs", || {
            // "_BHRfS_M" at 0x40 of the superblock at 0x10000.
            let mut d = vec![0u8; 0x10000 + 4096];
            d[0x10000 + 0x40..0x10000 + 0x48].copy_from_slice(b"_BHRfS_M");
            d
        }),
        ("HFS", || {
            // MDB signature 0x4244 at offset 1024 with a real block count
            // and size; no JMP / MBR signature.
            let mut d = vec![0u8; 819200];
            d[1024] = 0x42;
            d[1025] = 0x44;
            d[1024 + 18..1024 + 20].copy_from_slice(&1594u16.to_be_bytes());
            d[1024 + 20..1024 + 24].copy_from_slice(&512u32.to_be_bytes());
            d
        }),
    ];
    for (expected, build) in cases {
        let mut cursor = Cursor::new(build());
        let table = PartitionTable::detect(&mut cursor).unwrap();
        assert_eq!(table.type_name(), "None", "{expected}: expected bare FS");
        let parts = table.partitions();
        assert_eq!(parts.len(), 1, "{expected}: one synthetic partition");
        assert_eq!(&parts[0].type_name, expected, "{expected}: wrong fs type");
    }
}

#[test]
fn detect_superfloppy_unix_fs_from_real_images() {
    // R-009: JFS, UFS1, UFS2 and ReiserFS drivers all worked, but
    // `detect_superfloppy` had no probe for them, so a bare partition dump
    // died with "invalid boot signature" before reaching the driver. Real
    // fixtures, not planted magic — the deep superblock offsets are exactly
    // what a synthetic image would get wrong in the same way twice.
    for (fixture, expected) in [
        ("test_jfs.img.zst", "JFS"),
        ("test_ufs1.img.zst", "UFS"),
        ("test_ufs2.img.zst", "UFS"),
        ("test_reiserfs_v3_6.img.zst", "ReiserFS"),
    ] {
        let path = format!("tests/fixtures/{fixture}");
        let compressed = std::fs::read(&path).unwrap_or_else(|e| panic!("read {path}: {e}"));
        let mut decoder = crate::rbformats::zstd_compat::decoder(Cursor::new(compressed))
            .unwrap_or_else(|e| panic!("zstd decoder for {path}: {e}"));
        let mut img = Vec::new();
        std::io::Read::read_to_end(&mut decoder, &mut img).expect("decompress");

        let table = PartitionTable::detect(&mut Cursor::new(img))
            .unwrap_or_else(|e| panic!("{fixture}: detect failed: {e}"));
        assert_eq!(table.type_name(), "None", "{fixture}: expected bare FS");
        let parts = table.partitions();
        assert_eq!(parts.len(), 1, "{fixture}");
        assert_eq!(parts[0].type_name, expected, "{fixture}: wrong fs type");
        assert_eq!(parts[0].start_lba, 0, "{fixture}");
        // Auto-detect at open time, so no dispatch string is needed.
        assert!(parts[0].partition_type_string.is_none(), "{fixture}");
    }
}

#[test]
fn detect_superfloppy_bare_sfs_routes_by_dostype() {
    // R-017: same omission as R-009, but SFS resolves differently.
    // `detect_filesystem_type` has no SFS probe, so the hint must travel as
    // a DosType in `partition_type_string` — the AmigaDOS route — or the
    // volume is detected and then fails to open.
    let img = fs_amiga::sfs::create_blank_sfs(8192, "Test").expect("format SFS");
    let table = PartitionTable::detect(&mut Cursor::new(img)).expect("detect");
    assert_eq!(table.type_name(), "None");
    let parts = table.partitions();
    assert_eq!(parts.len(), 1);
    assert_eq!(parts[0].partition_type_string.as_deref(), Some("SFS\\0"));
    assert_eq!(parts[0].type_name, "SFS (Amiga)");
}

#[test]
fn detect_superfloppy_bare_pfs3_routes_by_dostype() {
    // F-003: the same omission as R-017, found by exposing the builder on
    // `new volume` — a bare PFS3 image fell through to the MBR parse and
    // reported "invalid boot signature". The boot magic on disk is
    // `PFS\x01` (last byte a version), while the dispatcher matches the
    // `PFS\3` DosType, so the probe has to translate.
    let img = fs_amiga::pfs3::create_blank_pfs3(16384, "Test").expect("format PFS3");
    let table = PartitionTable::detect(&mut Cursor::new(img)).expect("detect");
    assert_eq!(table.type_name(), "None");
    let parts = table.partitions();
    assert_eq!(parts.len(), 1);
    assert_eq!(parts[0].partition_type_string.as_deref(), Some("PFS\\3"));
}

#[test]
fn detect_superfloppy_pfs3_probe_rejects_bare_magic() {
    // Four bytes of boot magic with nothing behind them is a bootblock, not
    // a volume; the rootblock gate must reject it.
    let mut d = vec![0u8; 1024 * 1024];
    d[0..4].copy_from_slice(b"PFS\x01");
    assert!(!fs_amiga::pfs3::looks_like_pfs3(&mut Cursor::new(&d), 0));
}

#[test]
fn detect_superfloppy_sfs_probe_rejects_bare_magic() {
    // `SFS\0` at byte 0 with nothing behind it is a custom bootblock, not a
    // volume. The ownblock + checksum gate must reject it rather than hand
    // the SFS driver a face-plant.
    let mut d = vec![0u8; 1024 * 1024];
    d[0..4].copy_from_slice(b"SFS\0");
    d[52..56].copy_from_slice(&512u32.to_be_bytes());
    assert!(!fs_amiga::sfs::looks_like_sfs(&mut Cursor::new(&d), 0));
}

#[test]
fn test_amiga_ndos_classification() {
    // A custom bootblock Amiga disk: valid `DOS\0` boot-block magic, a
    // root-block pointer of 880 (standard 880K floppy), but the root
    // block itself is all zeros — no AmigaDOS filesystem. Must classify
    // as Amiga-NDOS, not DOS\0 (which would face-plant in the AFFS parser).
    let mut data = vec![0u8; 901_120]; // 1760 blocks
    data[0..4].copy_from_slice(b"DOS\0");
    // boot-block root pointer (big-endian u32 at offset 8) = block 880
    data[8..12].copy_from_slice(&880u32.to_be_bytes());
    // block 880 left zero -> no T_HEADER/ST_ROOT.

    let mut cursor = Cursor::new(data);
    let table = PartitionTable::detect(&mut cursor).unwrap();
    assert_eq!(table.type_name(), "None");
    let parts = table.partitions();
    assert_eq!(parts.len(), 1);
    assert_eq!(parts[0].type_name, "Amiga NDOS (no filesystem)");
    assert_eq!(
        parts[0].partition_type_string.as_deref(),
        Some("Amiga-NDOS")
    );
}

#[test]
fn test_amiga_dos_with_valid_root_block_is_affs() {
    // Same boot-block magic, but this time block 880 carries a real
    // root block (T_HEADER + ST_ROOT). Must classify as DOS\0 so the
    // AFFS driver gets dispatched — i.e. the NDOS path must NOT swallow
    // genuine AmigaDOS floppies.
    let mut data = vec![0u8; 901_120];
    data[0..4].copy_from_slice(b"DOS\0");
    data[8..12].copy_from_slice(&880u32.to_be_bytes());
    let root = 880 * 512;
    data[root..root + 4].copy_from_slice(&2u32.to_be_bytes()); // T_HEADER
    data[root + 508..root + 512].copy_from_slice(&1u32.to_be_bytes()); // ST_ROOT

    let mut cursor = Cursor::new(data);
    let table = PartitionTable::detect(&mut cursor).unwrap();
    assert_eq!(table.type_name(), "None");
    let parts = table.partitions();
    assert_eq!(parts.len(), 1);
    assert_eq!(parts[0].partition_type_string.as_deref(), Some("DOS\\0"));
}

#[test]
fn test_hfs_superfloppy_backup_flow() {
    use std::io::BufReader;

    // Simulate the EXACT backup flow for an HFS floppy using a real
    // temp file (not Cursor) to catch File+BufReader interaction bugs.
    let mut data = vec![0xAAu8; 819200]; // 800K floppy, filled with 0xAA
                                         // HFS MDB signature at offset 1024
    data[1024] = 0x42;
    data[1025] = 0x44;

    // Write to a real temp file
    let tmp_dir = std::env::temp_dir();
    let tmp_path = tmp_dir.join("rusty_backup_test_hfs_floppy.img");
    std::fs::write(&tmp_path, &data).unwrap();

    let file = std::fs::File::open(&tmp_path).unwrap();
    let mut source = BufReader::new(file);

    // Step 1: Read first 512 bytes for MBR export (same as backup)
    let mut mbr_bytes = [0u8; 512];
    source.read_exact(&mut mbr_bytes).unwrap();
    source.seek(SeekFrom::Start(0)).unwrap();

    // Step 2: Detect partition table
    let table = PartitionTable::detect(&mut source).unwrap();
    assert_eq!(table.type_name(), "None");
    let partitions = table.partitions();
    assert_eq!(partitions.len(), 1);
    assert_eq!(partitions[0].start_lba, 0);
    let image_size = partitions[0].size_bytes;
    assert_eq!(image_size, 819200);

    // Step 3: Simulate get_file_size bypassing BufReader
    // (In real code: get_file_size(source.get_ref(), ...) seeks the
    // underlying File directly via &File impl Seek)
    {
        let inner: &std::fs::File = source.get_ref();
        let mut file_ref = inner;
        let _sz = std::io::Seek::seek(&mut file_ref, SeekFrom::End(0)).unwrap();
        std::io::Seek::seek(&mut file_ref, SeekFrom::Start(0)).unwrap();
    }

    // Step 4: Seek back and read data (trim-based path)
    let part_offset = partitions[0].start_lba * 512; // 0
    source.seek(SeekFrom::Start(part_offset)).unwrap();
    let part_reader = (&mut source).take(image_size);

    let mut output = Vec::new();
    let mut buf = [0u8; 65536]; // 64K chunks
    let mut limited = part_reader;
    loop {
        let n = limited.read(&mut buf).unwrap();
        if n == 0 {
            break;
        }
        output.extend_from_slice(&buf[..n]);
    }

    // Cleanup
    let _ = std::fs::remove_file(&tmp_path);

    // Verify we read the full floppy
    assert_eq!(
        output.len(),
        819200,
        "Expected 819200 bytes but got {}",
        output.len()
    );
    assert_eq!(&output, &data);
}

#[test]
fn test_real_mbr_not_superfloppy() {
    // A real MBR with valid partition entries should NOT be detected as superfloppy
    let mbr_data = make_mbr_with_chs(&[(0x0C, 2048, 1048576, 0, 1, 0, 254, 63, 100)]);
    let mut cursor = Cursor::new(mbr_data.to_vec());
    let table = PartitionTable::detect(&mut cursor).unwrap();
    assert_eq!(table.type_name(), "MBR");
}

/// Build a minimal GPT disk image with a protective MBR + GPT header + entries.
fn make_gpt_disk_image(entries: &[(gpt::Guid, u64, u64, &str)]) -> Vec<u8> {
    let num_entries = 128u32;
    let entry_size = 128u32;
    let total_sectors: u64 = 34 + 1024;
    let mut image = vec![0u8; total_sectors as usize * 512];

    // Protective MBR at LBA 0
    image[446] = 0x00;
    image[450] = 0xEE; // GPT protective type
    image[454..458].copy_from_slice(&1u32.to_le_bytes());
    image[458..462].copy_from_slice(&0xFFFFFFFFu32.to_le_bytes());
    image[510] = 0x55;
    image[511] = 0xAA;

    // GPT header at LBA 1
    let hdr = 512usize;
    image[hdr..hdr + 8].copy_from_slice(&0x5452415020494645u64.to_le_bytes());
    image[hdr + 8..hdr + 12].copy_from_slice(&0x00010000u32.to_le_bytes());
    image[hdr + 12..hdr + 16].copy_from_slice(&92u32.to_le_bytes());
    image[hdr + 24..hdr + 32].copy_from_slice(&1u64.to_le_bytes());
    image[hdr + 32..hdr + 40].copy_from_slice(&(total_sectors - 1).to_le_bytes());
    image[hdr + 40..hdr + 48].copy_from_slice(&34u64.to_le_bytes());
    image[hdr + 48..hdr + 56].copy_from_slice(&(total_sectors - 34).to_le_bytes());
    image[hdr + 56..hdr + 72].copy_from_slice(&[0xAAu8; 16]);
    image[hdr + 72..hdr + 80].copy_from_slice(&2u64.to_le_bytes());
    image[hdr + 80..hdr + 84].copy_from_slice(&num_entries.to_le_bytes());
    image[hdr + 84..hdr + 88].copy_from_slice(&entry_size.to_le_bytes());

    // Partition entries at LBA 2
    for (i, (type_guid, first_lba, last_lba, name)) in entries.iter().enumerate() {
        let off = 1024 + i * entry_size as usize;
        image[off..off + 16].copy_from_slice(type_guid.as_bytes());
        // unique GUID
        image[off + 16..off + 32].copy_from_slice(&[
            1,
            2,
            3,
            4,
            5,
            6,
            7,
            8,
            9,
            10,
            11,
            12,
            13,
            14,
            15,
            (i as u8) + 1,
        ]);
        image[off + 32..off + 40].copy_from_slice(&first_lba.to_le_bytes());
        image[off + 40..off + 48].copy_from_slice(&last_lba.to_le_bytes());
        let name_off = off + 56;
        for (j, ch) in name.encode_utf16().enumerate() {
            let o = name_off + j * 2;
            if o + 2 <= off + entry_size as usize {
                image[o..o + 2].copy_from_slice(&ch.to_le_bytes());
            }
        }
    }

    image
}

#[test]
fn test_detect_valid_gpt_disk() {
    let ms_basic = gpt::Guid::from_string("EBD0A0A2-B9E5-4433-87C0-68B6B72699C7").unwrap();
    let image = make_gpt_disk_image(&[(ms_basic, 2048, 1050623, "DATA")]);
    let mut cursor = Cursor::new(image);
    let table = PartitionTable::detect(&mut cursor).unwrap();

    assert_eq!(table.type_name(), "GPT");
    let parts = table.partitions();
    assert_eq!(parts.len(), 1);
    assert_eq!(parts[0].start_lba, 2048);
    assert_eq!(parts[0].size_bytes, (1050623 - 2048 + 1) * 512);
    // GPT entries should have partition_type_string set
    assert!(parts[0].partition_type_string.is_some());
    assert_eq!(
        parts[0].partition_type_string.as_deref().unwrap(),
        "EBD0A0A2-B9E5-4433-87C0-68B6B72699C7"
    );
}

#[test]
fn test_protective_mbr_with_corrupt_gpt_returns_error() {
    // Build a disk with protective 0xEE MBR but no valid GPT header
    let mut image = vec![0u8; 34 * 512];
    // Protective MBR
    image[450] = 0xEE;
    image[454..458].copy_from_slice(&1u32.to_le_bytes());
    image[458..462].copy_from_slice(&0xFFFFFFFFu32.to_le_bytes());
    image[510] = 0x55;
    image[511] = 0xAA;
    // LBA 1 is all zeros — invalid GPT signature

    let mut cursor = Cursor::new(image);
    let result = PartitionTable::detect(&mut cursor);
    assert!(
        result.is_err(),
        "Expected error when GPT header is corrupt, not a fallback to MBR"
    );
}

#[test]
fn test_detect_sgi_volhdr_fixture() {
    // The fixture is just 4 KiB; detect() expects a seekable source it
    // can also probe for size, so pad to a plausible disk image size.
    let path =
        std::path::Path::new(env!("CARGO_MANIFEST_DIR")).join("tests/fixtures/sgi/irix_volhdr.bin");
    let mut buf = std::fs::read(&path).expect("fixture present");
    buf.resize(1 << 20, 0); // 1 MiB padding - the partition list math
                            // doesn't need real data past the header.

    let mut cursor = Cursor::new(buf);
    let table = PartitionTable::detect(&mut cursor).expect("SGI detected");
    assert_eq!(table.type_name(), "SGI");

    let parts = table.partitions();
    // Disk-wide wrappers (VOLHDR, VOLUME) are filtered out of the
    // surfaced list; the IRIX 6.5 fixture has exactly one real
    // partition (XFS at index 0).
    assert_eq!(parts.len(), 1, "expected one displayed partition");
    let xfs = &parts[0];
    assert_eq!(xfs.type_name, "SGI XFS");
    assert_eq!(xfs.partition_type_byte, sgi::SGI_TYPE_BYTE_XFS);
    assert_eq!(xfs.start_lba, 0x0004_1000);
    assert_eq!(xfs.size_bytes, 0x0BB3_F000u64 * 512);
    assert_eq!(table.disk_signature(), 0);
    // SGI partitions must NOT set `partition_type_string` — that field
    // is the APM/GPT string-route channel and would short-circuit
    // `open_filesystem` past the synthetic type-byte dispatch.
    assert!(
        xfs.partition_type_string.is_none(),
        "SGI partitions must route by type byte, not string"
    );
}

#[test]
fn test_detect_ahdi_two_partitions() {
    use byteorder::{BigEndian, ByteOrder};
    // Build a synthetic AHDI disk: 32 MiB, with GEM @ sector 2 (8 MiB)
    // and BGM @ sector 16386 (8 MiB). No 0xAA55 trailing signature.
    let disk_sectors: usize = 65_536;
    let mut disk = vec![0u8; disk_sectors * 512];

    // GEM at slot 0
    let s0 = 0x1C6;
    disk[s0] = 0x01;
    disk[s0 + 1..s0 + 4].copy_from_slice(b"GEM");
    BigEndian::write_u32(&mut disk[s0 + 4..s0 + 8], 2);
    BigEndian::write_u32(&mut disk[s0 + 8..s0 + 12], 16_384);

    // BGM at slot 1
    let s1 = 0x1C6 + 12;
    disk[s1] = 0x01;
    disk[s1 + 1..s1 + 4].copy_from_slice(b"BGM");
    BigEndian::write_u32(&mut disk[s1 + 4..s1 + 8], 16_386);
    BigEndian::write_u32(&mut disk[s1 + 8..s1 + 12], 16_384);

    // Disk size field
    BigEndian::write_u32(&mut disk[0x1F6..0x1FA], disk_sectors as u32);

    // Stamp the AHDI checksum so checksum_valid is true.
    let mut sum: u32 = 0;
    for chunk in disk[..512].chunks_exact(2) {
        sum = sum.wrapping_add(u16::from_be_bytes([chunk[0], chunk[1]]) as u32);
    }
    let cksum = ((0x1234u32.wrapping_sub(sum)) & 0xFFFF) as u16;
    BigEndian::write_u16(&mut disk[0x1FE..0x200], cksum);

    let mut cursor = Cursor::new(disk);
    let table = PartitionTable::detect(&mut cursor).expect("AHDI detected");
    assert_eq!(table.type_name(), "AHDI");
    let parts = table.partitions();
    assert_eq!(parts.len(), 2);
    assert_eq!(parts[0].type_name, "AHDI GEM");
    assert_eq!(parts[0].start_lba, 2);
    assert_eq!(parts[0].size_bytes, 16_384u64 * 512);
    assert_eq!(parts[0].partition_type_byte, 0x01); // FAT12
    assert_eq!(parts[1].type_name, "AHDI BGM");
    assert_eq!(parts[1].partition_type_byte, 0x06); // FAT16
    assert!(!parts[0].is_logical);
    assert!(!parts[0].is_extended_container);
}

#[test]
fn test_detect_ahdi_does_not_fire_on_fat_superfloppy() {
    // A FAT12 floppy must still resolve to PartitionTable::None — the
    // AHDI probe should reject when the BPB is valid (`0xEB` JMP + valid
    // BPB fields) and there is no clean AHDI partition entry shape at
    // 0x1C6+.
    let mut data = vec![0u8; 1_474_560];
    data[0] = 0xEB;
    data[1] = 0x3C;
    data[2] = 0x90;
    data[3..11].copy_from_slice(b"MSDOS5.0");
    data[11] = 0x00; // 512 bps
    data[12] = 0x02;
    data[13] = 0x01;
    data[14] = 0x01;
    data[15] = 0x00;
    data[16] = 0x02;
    data[21] = 0xF0;
    // Leave bytes 446..510 zero so the AHDI entries at 0x1C6 are all
    // empty. AHDI would reject — no exists() entry.
    data[510] = 0x55;
    data[511] = 0xAA;

    let mut cursor = Cursor::new(data);
    let table = PartitionTable::detect(&mut cursor).unwrap();
    assert_eq!(table.type_name(), "None");
    assert_eq!(table.partitions()[0].type_name, "FAT");
}

#[test]
fn test_sgi_magic_routed_to_sgi_not_mbr() {
    // Build a 1 MiB cursor whose sector 0 has the SGI magic and a
    // 0xAA55 trailing signature too. Detection must pick SGI, not
    // misparse as a borked MBR.
    let mut buf = vec![0u8; 1 << 20];
    buf[0..4].copy_from_slice(&sgi::SGI_VOLHDR_MAGIC.to_be_bytes());
    // Put a single XFS partition entry so partitions() yields a row.
    let off = 0x138;
    let blocks: u32 = 16 * 1024 * 2; // 16 MiB
    let first: u32 = 64;
    buf[off..off + 4].copy_from_slice(&blocks.to_be_bytes());
    buf[off + 4..off + 8].copy_from_slice(&first.to_be_bytes());
    buf[off + 8..off + 12].copy_from_slice(&sgi::SgiPartitionType::Xfs.as_u32().to_be_bytes());
    // Boot-signature bytes are deliberately left as 0 — but even if a
    // disk's bytes happened to look like a valid MBR signature, the SGI
    // magic check runs first.
    buf[510] = 0x55;
    buf[511] = 0xAA;

    let mut cursor = Cursor::new(buf);
    let table = PartitionTable::detect(&mut cursor).expect("SGI detected");
    assert_eq!(table.type_name(), "SGI");
    assert_eq!(table.partitions().len(), 1);
}

/// X68000 Human68k floppy with the standard little-endian BPB at offset
/// 11 ("X68IPL30" disks) and a 68000 BRA.S (0x60) boot opcode. Must be
/// detected as a `human68k` superfloppy, not misparsed as an MBR — the
/// regression behind "invalid boot signature: expected 0xAA55".
#[test]
fn human68k_floppy_le_bpb_detected_as_superfloppy() {
    // 1232 sectors x 1024 B = 1,261,568 B (X68000 2HD), matching the
    // real MasterDisk_V2.xdf geometry.
    let total = 1232usize * 1024;
    let mut buf = vec![0u8; total];
    buf[0] = 0x60; // BRA.S (68000), not x86 JMP
    buf[1] = 0x3c;
    buf[3..11].copy_from_slice(b"X68IPL30");
    buf[11] = 0x00; // bytes/sector LE = 1024
    buf[12] = 0x04;
    buf[13] = 0x01; // sectors/cluster
    buf[14] = 0x01; // reserved sectors LE = 1
    buf[15] = 0x00;
    buf[16] = 0x02; // num FATs
    buf[17] = 0xc0; // root entries LE = 192
    buf[18] = 0x00;
    buf[19] = 0xd0; // total sectors (16-bit) LE = 1232
    buf[20] = 0x04;
    buf[21] = 0xfe; // media descriptor
    buf[22] = 0x02; // sectors/FAT LE = 2
    buf[23] = 0x00;
    // No 0xAA55 signature — Human68k floppies don't carry one.

    let mut cursor = Cursor::new(buf);
    let table = PartitionTable::detect(&mut cursor).expect("human68k detected");
    assert_eq!(table.type_name(), "None");
    let parts = table.partitions();
    assert_eq!(parts.len(), 1);
    assert_eq!(parts[0].type_name, "Human68k (FAT)");
    assert_eq!(parts[0].partition_type_string.as_deref(), Some("human68k"));
    assert_eq!(parts[0].size_bytes, total as u64);
}

/// Same, but with the Sharp/KG big-endian BPB at offset 0x12 ("Hudson
/// soft" game disks). Human68kBpb::parse handles both layouts.
#[test]
fn human68k_floppy_be_bpb_detected_as_superfloppy() {
    let total = 1232usize * 1024;
    let mut buf = vec![0u8; total];
    buf[0] = 0x60; // BRA.S
    buf[1] = 0x1c;
    buf[2..16].copy_from_slice(b"Hudson soft 2.");
    // Big-endian BPB at 0x12.
    buf[0x12] = 0x04; // bytes/sector BE = 1024
    buf[0x13] = 0x00;
    buf[0x14] = 0x01; // sectors/cluster
    buf[0x15] = 0x02; // num FATs
    buf[0x16] = 0x00; // reserved sectors BE = 1
    buf[0x17] = 0x01;
    buf[0x18] = 0x00; // root entries BE = 192
    buf[0x19] = 0xc0;
    buf[0x1a] = 0x04; // total sectors (16-bit) BE = 1232
    buf[0x1b] = 0xd0;
    buf[0x1c] = 0xfe; // media descriptor
    buf[0x1d] = 0x02; // sectors/FAT

    let mut cursor = Cursor::new(buf);
    let table = PartitionTable::detect(&mut cursor).expect("human68k detected");
    assert_eq!(table.type_name(), "None");
    let parts = table.partitions();
    assert_eq!(parts.len(), 1);
    assert_eq!(parts[0].type_name, "Human68k (FAT)");
    assert_eq!(parts[0].partition_type_string.as_deref(), Some("human68k"));
}

#[test]
fn bpbless_dos1_floppy_is_a_fat_superfloppy() {
    // A DOS 1.1 320K disk: boot code with no BPB, two FATs headed FF FF FF at sectors 1 and 2.
    let mut img = vec![0u8; 640 * 512];
    img[..11].copy_from_slice(&[0xEB, 0x2F, 0x14, 0, 0, 0, 0x60, 0, 0x20, 0x37, 0x2D]);
    for at in [512, 1024] {
        img[at..at + 3].copy_from_slice(&[0xFF, 0xFF, 0xFF]);
    }
    let mut first = [0u8; 512];
    first.copy_from_slice(&img[..512]);
    let got = detect_superfloppy(&first, &mut std::io::Cursor::new(img.clone()));
    assert_eq!(got.as_deref(), Some("FAT"));
    let table = PartitionTable::detect(&mut std::io::Cursor::new(img.clone())).unwrap();
    assert!(matches!(table, PartitionTable::None { ref fs_hint, .. } if fs_hint == "FAT"));
    // Nothing on the disk records its size, so a resize would only cut or pad the image.
    let resize = crate::fs::in_place_resize_support(&mut std::io::Cursor::new(&img), 0, None);
    assert!(matches!(resize, crate::fs::InPlaceResize::Unsupported(_)));
    let fs = crate::fs::open_filesystem(std::io::Cursor::new(img), 0, 0, None).unwrap();
    assert_eq!(fs.fs_type(), "FAT12");
}
