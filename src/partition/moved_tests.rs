//! Tests of app behaviour (dispatch, detection, builders) over code that moved into the
//! `crates/` workspace; each module is named after the crate module it exercises.

mod rdb {
    use byteorder::{BigEndian, ByteOrder};
    use part_tables::rdb::*;
    use std::io::Cursor;

    fn make_block(magic: &[u8; 4], fields: &[(usize, u32)]) -> [u8; 512] {
        let mut buf = [0u8; 512];
        buf[0..4].copy_from_slice(magic);
        for &(idx, v) in fields {
            BigEndian::write_u32(&mut buf[idx * 4..idx * 4 + 4], v);
        }
        // Compute checksum: sum of all i32s with checksum slot = 0 should
        // be negated and stored.
        BigEndian::write_i32(&mut buf[2 * 4..2 * 4 + 4], 0);
        let mut sum: i32 = 0;
        for i in 0..128 {
            sum = sum.wrapping_add(BigEndian::read_i32(&buf[i * 4..i * 4 + 4]));
        }
        BigEndian::write_i32(&mut buf[2 * 4..2 * 4 + 4], sum.wrapping_neg());
        buf
    }

    /// One-PART RDB ("SS1", cylinders 2..=3 at 4x32) whose partition starts with `content`.
    fn rdb_with_content(dos_type: u32, content: &[u8], disk_len: usize) -> Vec<u8> {
        let mut disk = vec![0u8; disk_len];
        let rdsk = make_block(
            RDSK_SIGNATURE,
            &[
                (1, 64),
                (4, 512),
                (7, 1),
                (8, NO_BLOCK),
                (6, NO_BLOCK),
                (9, NO_BLOCK),
            ],
        );
        disk[0..512].copy_from_slice(&rdsk);
        let part = make_block(
            PART_SIGNATURE,
            &[
                (1, 64),
                (4, NO_BLOCK),
                (9, u32::from_be_bytes([3, b'S', b'S', b'1'])),
                (32, 16),
                (33, 128),
                (35, 4),
                (36, 1),
                (37, 32),
                (41, 2),
                (42, 3),
                (48, dos_type),
            ],
        );
        disk[512..1024].copy_from_slice(&part);
        let start = 2 * 4 * 32 * 512;
        if disk.len() >= start + content.len() {
            disk[start..start + content.len()].copy_from_slice(content);
        }
        disk
    }

    #[test]
    fn dos_type_parses_back_from_every_catalogued_tag() {
        for choice in
            crate::partition::type_catalog::choices(crate::partition::type_catalog::TableKind::Rdb)
        {
            let parsed = parse_dos_type(choice.value)
                .unwrap_or_else(|| panic!("{} did not parse", choice.value));
            assert_eq!(format_dos_type(parsed), choice.value);
        }
        assert_eq!(parse_dos_type("muFS"), Some(0x6D75_4653));
        assert_eq!(parse_dos_type("DOS"), None);
        assert_eq!(parse_dos_type("DOS\\x"), None);
    }

    /// ShapeShifter's raw Mac partitions: an HFS volume under a PFS\3 DosType routes as HFS.
    #[test]
    fn hfs_under_a_pfs_dostype_routes_as_hfs() {
        let mut hfs = vec![0u8; 1536];
        hfs[0..2].copy_from_slice(b"LK");
        hfs[1024..1026].copy_from_slice(b"BD");
        hfs[1044..1048].copy_from_slice(&4096u32.to_be_bytes());
        let len = 2 * 4 * 32 * 512 * 2;
        let rdb = Rdb::parse(&mut Cursor::new(rdb_with_content(0x5046_5303, &hfs, len))).unwrap();
        let info = &crate::partition::PartitionTable::Rdb(rdb.clone()).partitions()[0];
        assert_eq!(info.partition_type_string.as_deref(), Some("Apple_HFS"));
        assert!(
            info.type_name.contains("declared PFS\\3"),
            "{}",
            info.type_name
        );
    }
}

mod sgi_dklabel {
    use byteorder::{BigEndian, ByteOrder};
    use part_tables::sgi_dklabel::*;

    /// The label from the real IRIS 3130 `Priam V170` disk, native order.
    fn sample_label() -> Vec<u8> {
        let mut b = vec![0u8; 512];
        BigEndian::write_u32(&mut b[0..4], part_tables::sgi_dklabel::SGI_DKLABEL_MAGIC);
        BigEndian::write_u16(&mut b[0x04..0x06], 1); // DT_V170
        BigEndian::write_u16(&mut b[0x06..0x08], 0); // DC_DSD5217
        BigEndian::write_u16(&mut b[0x08..0x0A], 987);
        BigEndian::write_u16(&mut b[0x0A..0x0C], 7);
        BigEndian::write_u16(&mut b[0x0C..0x0E], 17);
        BigEndian::write_u32(&mut b[0x0E..0x12], 115_430);
        BigEndian::write_u16(&mut b[0x12..0x14], 2023);
        b[0x14] = 0; // bootfs
        b[0x15] = 1; // swapfs
        let slots: [(u32, u32); 8] = [
            (119, 17850),
            (17969, 17731),
            (35700, 79730),
            (119, 115_311),
            (0, 0),
            (0, 0),
            (119, 115_311),
            (0, 115_430),
        ];
        for (i, (base, size)) in slots.iter().enumerate() {
            let o = 0x16 + i * 8;
            BigEndian::write_u32(&mut b[o..o + 4], *base);
            BigEndian::write_u32(&mut b[o + 4..o + 8], *size);
        }
        b[0x56] = 1; // interleave
        b[0x58] = 11; // cylskew
        b[0x5C..0x5C + 10].copy_from_slice(b"Priam V170");
        b[0x8E..0x8E + 4].copy_from_slice(b"0000");
        b
    }

    fn swabbed(mut b: Vec<u8>) -> Vec<u8> {
        swab16_in_place(&mut b);
        b
    }

    #[test]
    fn partition_table_reports_the_word_order() {
        use crate::partition::PartitionTable;
        let native = PartitionTable::SgiDkLabel(SgiDiskLabel::parse(&sample_label()).unwrap());
        let swapped =
            PartitionTable::SgiDkLabel(SgiDiskLabel::parse(&swabbed(sample_label())).unwrap());
        assert_eq!(native.byte_order_name(), Some("native"));
        assert_eq!(swapped.byte_order_name(), Some("byte-swapped"));
    }

    #[test]
    fn tables_without_a_word_order_report_none() {
        use crate::partition::PartitionTable;
        let sf = PartitionTable::None {
            size_bytes: 1_474_560,
            fs_hint: "FAT".to_string(),
        };
        assert_eq!(sf.byte_order_name(), None);
    }
}

mod solaris_x86 {
    /// A Solaris disk is still an MBR disk: the other primaries and the EBR
    /// logicals list after the slices instead of vanishing (P3, 2026-09-01).
    #[test]
    fn the_rest_of_the_mbr_lists_after_the_slices() {
        use crate::partition::provision::{default_align, place, write_table, Geometry, PartSpec};
        use crate::partition::type_catalog::TableKind;
        use crate::partition::{PartitionTable, SOLARIS_MBR_INDEX_BASE};
        use std::io::Cursor;
        let disk = 256u64 * 1024 * 1024;
        let geometry = Geometry {
            heads: 16,
            sectors_per_track: 63,
        };
        let kind = TableKind::SolarisX86;
        let align = default_align(kind, geometry);
        let specs = vec![PartSpec {
            size: Some(disk / 4),
            type_text: None,
            name: None,
        }];
        let placed = place(&specs, kind, disk, align, geometry).unwrap();
        let mut cur = Cursor::new(vec![0u8; disk as usize]);
        write_table(&mut cur, kind, &placed, disk, geometry).unwrap();
        let mut img = cur.into_inner();

        // Slot 1: a FAT16 primary; slot 2: an extended container holding one
        // Linux logical 63 sectors in. Both sit past the Solaris partition.
        let mut entry = |slot: usize, kind: u8, start: u32, sectors: u32| {
            let e = 446 + slot * 16;
            img[e + 4] = kind;
            img[e + 8..e + 12].copy_from_slice(&start.to_le_bytes());
            img[e + 12..e + 16].copy_from_slice(&sectors.to_le_bytes());
        };
        let fat_start = 96 * 2048u32;
        let ext_start = 160 * 2048u32;
        entry(1, 0x06, fat_start, 32 * 2048);
        entry(2, 0x05, ext_start, 64 * 2048);
        let ebr = ext_start as usize * 512;
        img[ebr + 446 + 4] = 0x83;
        img[ebr + 446 + 8..ebr + 446 + 12].copy_from_slice(&63u32.to_le_bytes());
        img[ebr + 446 + 12..ebr + 446 + 16].copy_from_slice(&(32 * 2048u32).to_le_bytes());
        img[ebr + 510] = 0x55;
        img[ebr + 511] = 0xAA;

        let table = PartitionTable::detect(&mut Cursor::new(img)).unwrap();
        let PartitionTable::SolarisX86 { mbr, label } = &table else {
            panic!("not a Solaris x86 disk: {table:?}");
        };
        assert_eq!(mbr.logical_partitions.len(), 1, "the EBR walk still runs");
        let parts = table.partitions();
        let slices = label.browsable_slices().count();
        assert!(slices >= 1 && parts.len() == slices + 3, "{parts:?}");
        let rest: Vec<_> = parts[slices..]
            .iter()
            .map(|p| (p.index, p.partition_type_byte, p.start_lba, p.is_logical))
            .collect();
        let b = SOLARIS_MBR_INDEX_BASE;
        assert_eq!(
            rest,
            vec![
                (b + 1, 0x06, fat_start as u64, false),
                (b + 2, 0x05, ext_start as u64, false),
                (b + 4, 0x83, ext_start as u64 + 63, true),
            ]
        );
        assert!(parts.iter().all(|p| p.index != b + label.mbr_slot));
        assert_eq!(table.native_slot(&parts[0]), Some(parts[0].index as u32));
        assert_eq!(
            table.native_slot(&parts[slices]),
            None,
            "no `sN` for MBR entries"
        );
    }
}

mod bsd_dedicated {
    //! FreeBSD/alpha "dangerously dedicated": the label at byte 64 inside slice a, which starts at 0.
    use crate::partition::PartitionTable;
    use fs_unix::ufs_format::{create_blank_ufs1, Ufs1FormatParams};
    use std::io::Cursor;

    const MIB: usize = 1024 * 1024;
    const SLICE: usize = 4 * MIB;

    fn ufs(label: &str) -> Vec<u8> {
        let params = Ufs1FormatParams {
            size_bytes: SLICE as u64,
            label: Some(label.to_string()),
            ..Default::default()
        };
        create_blank_ufs1(&params).expect("format")
    }

    /// Slots a (FFS at 0), b (swap), c (raw), e (FFS), little-endian, label at byte 64.
    fn disk() -> Vec<u8> {
        let sectors = (3 * SLICE / 512) as u32;
        let mut d = vec![0u8; 3 * SLICE];
        d[..SLICE].copy_from_slice(&ufs("slice-a"));
        d[2 * SLICE..].copy_from_slice(&ufs("slice-e"));
        let l = 64;
        let put32 = |d: &mut Vec<u8>, o: usize, v: u32| {
            d[l + o..l + o + 4].copy_from_slice(&v.to_le_bytes())
        };
        put32(&mut d, 0, part_tables::bsd::BSD_DISKMAGIC);
        put32(&mut d, 132, part_tables::bsd::BSD_DISKMAGIC);
        d[l + 8..l + 11].copy_from_slice(b"da0");
        put32(&mut d, 40, 512);
        put32(&mut d, 60, sectors);
        d[l + 138..l + 140].copy_from_slice(&5u16.to_le_bytes());
        let slot = (SLICE / 512) as u32;
        let slots = [
            (slot, 0, 7u8),
            (slot, slot, 1),
            (sectors, 0, 0),
            (0, 0, 0),
            (slot, 2 * slot, 7),
        ];
        for (i, (size, off, ty)) in slots.iter().enumerate() {
            let p = 148 + i * 16;
            put32(&mut d, p, *size);
            put32(&mut d, p + 4, *off);
            d[l + p + 12] = *ty;
        }
        let ck = (0..148 + 5 * 16).step_by(2).fold(0u16, |x, o| {
            x ^ u16::from_le_bytes([d[l + o], d[l + o + 1]])
        });
        d[l + 136..l + 138].copy_from_slice(&ck.to_le_bytes());
        d
    }

    #[test]
    fn the_label_wins_over_the_ufs_at_sector_zero() {
        let d = disk();
        let pt = PartitionTable::detect(&mut Cursor::new(&d)).expect("detect");
        assert!(matches!(pt, PartitionTable::Bsd(_)), "{}", pt.type_name());
        let parts = pt.partitions();
        let names: Vec<&str> = parts.iter().map(|p| p.type_name.as_str()).collect();
        assert_eq!(names, ["BSD a (4.2BSD)", "BSD b (swap)", "BSD e (4.2BSD)"]);
        for (at, label) in [(0, "slice-a"), (2, "slice-e")] {
            let p = &parts[at];
            let fs = crate::fs::open_filesystem_sized(
                Cursor::new(d.clone()),
                p.byte_offset(),
                Some(p.size_bytes),
                p.partition_type_byte,
                p.partition_type_string.as_deref(),
            );
            let mut fs = fs.expect("open slice");
            assert_eq!(fs.volume_label(), Some(label));
            let root = fs.root().expect("root");
            fs.list_directory(&root).expect("ls");
        }
    }

    #[test]
    fn a_bad_checksum_leaves_the_whole_disk_ufs() {
        let mut d = disk();
        d[64 + 136] ^= 1;
        let pt = PartitionTable::detect(&mut Cursor::new(&d)).expect("detect");
        assert!(!matches!(pt, PartitionTable::Bsd(_)));
        assert!(
            matches!(pt, PartitionTable::None { .. }),
            "{}",
            pt.type_name()
        );
    }

    #[test]
    fn the_swap_slice_raw_view_ends_with_the_slice() {
        let d = disk();
        let pt = PartitionTable::detect(&mut Cursor::new(&d)).expect("detect");
        let p = &pt.partitions()[1];
        let mut fs = crate::fs::open_filesystem_sized(
            Cursor::new(d.clone()),
            p.byte_offset(),
            Some(p.size_bytes),
            p.partition_type_byte,
            p.partition_type_string.as_deref(),
        )
        .expect("carve view");
        let root = fs.root().expect("root");
        let whole = fs.list_directory(&root).expect("ls");
        let whole = whole
            .iter()
            .find(|e| e.name == "whole-disk.img")
            .expect("raw");
        assert_eq!(whole.size, SLICE as u64);
    }
}

mod bsd_alpha_build {
    //! `new hd bsd-alpha`'s build: the label, its two checksums and the UFS it describes.
    use crate::model::disk_builder::RowFormat;
    use crate::model::format::FsKind;
    use crate::model::provision_runner::{run_worker, MacDriver, ProvisionRequest};
    use crate::partition::provision::{place, Geometry, PartSpec};
    use crate::partition::type_catalog::TableKind;
    use crate::partition::PartitionTable;
    use std::sync::{Arc, Mutex};

    const MIB: u64 = 1024 * 1024;

    fn spec(size: Option<u64>, fstype: &str, letter: &str) -> PartSpec {
        PartSpec {
            size,
            type_text: Some(fstype.to_string()),
            name: Some(letter.to_string()),
        }
    }

    #[test]
    fn a_formatted_alpha_disk_carries_both_checksums_and_its_ufs_geometry() {
        let dir = tempfile::tempdir().unwrap();
        let path = dir.path().join("alpha.img");
        // Small: the whole disk is read back, and the 32-bit CI leg has little address space.
        let disk = 24 * MIB;
        let specs = [
            spec(Some(8 * MIB), "4.2BSD", "a"),
            spec(Some(4 * MIB), "swap", "b"),
            spec(None, "4.2BSD", "e"),
        ];
        let placed = place(&specs, TableKind::Bsd, disk, MIB, Geometry::default()).unwrap();
        assert_eq!(
            placed[0].start_lba, 0,
            "a starts at sector 0, around the label"
        );
        let mut ufs = RowFormat::new(FsKind::Ufs);
        ufs.opts.block_size = Some(16 * 1024);
        let formats = vec![Some(ufs.clone()), None, Some(ufs)];
        let req = ProvisionRequest {
            target_path: path.clone(),
            target_size_bytes: disk,
            kind: TableKind::Bsd,
            geometry: Geometry::default(),
            sources: vec![None; placed.len()],
            partitions: placed.clone(),
            formats,
            folders: Vec::new(),
            full_write: false,
            rdb_handlers: Vec::new(),
            mac_driver: MacDriver::Off,
            head: None,
            donor: None,
            copies: Vec::new(),
        };
        let status = Arc::new(Mutex::new(
            crate::model::physical_write_runner::PhysicalWriteStatus {
                finished: false,
                error: None,
                log_messages: Vec::new(),
                current_bytes: 0,
                total_bytes: 0,
                cancel_requested: false,
            },
        ));
        run_worker(&req, status).expect("build");

        let bytes = std::fs::read(&path).unwrap();
        let mut sector = [0u8; 512];
        sector.copy_from_slice(&bytes[..512]);
        assert_eq!(&sector[..64], &[0u8; 64]);
        let stored = u64::from_le_bytes(sector[504..512].try_into().unwrap());
        assert_eq!(stored, part_tables::bsd::alpha_srm_checksum(&sector));
        let label = &sector[64..64 + 148 + 8 * 16];
        let xor = (0..label.len()).step_by(2).fold(0u16, |x, o| {
            x ^ u16::from_le_bytes([label[o], label[o + 1]])
        });
        assert_eq!(xor, 0, "the label XORs to zero");

        // Slot a takes fsize / frag / cpg from the UFS superblock 8 KiB into it.
        let sb = 8192;
        let le = |o: usize| u32::from_le_bytes(bytes[o..o + 4].try_into().unwrap());
        let a = 64 + 148;
        assert_eq!(le(a + 8), le(sb + 0x34), "p_fsize");
        assert_eq!(u32::from(bytes[a + 13]), le(sb + 0x38), "p_frag");
        assert_eq!(le(sb + 0x34), 2048);
        let cpg = u16::from_le_bytes([bytes[a + 14], bytes[a + 15]]);
        assert_eq!(u32::from(cpg), le(sb + 0xB4), "p_cpg");

        let pt = PartitionTable::detect(&mut std::io::Cursor::new(&bytes)).unwrap();
        let names: Vec<String> = pt
            .partitions()
            .iter()
            .map(|p| p.type_name.clone())
            .collect();
        assert_eq!(names, ["BSD a (4.2BSD)", "BSD b (swap)", "BSD e (4.2BSD)"]);
        for p in pt
            .partitions()
            .iter()
            .filter(|p| p.type_name.contains("4.2BSD"))
        {
            let mut fs = crate::fs::open_filesystem_sized(
                std::io::Cursor::new(bytes.clone()),
                p.byte_offset(),
                Some(p.size_bytes),
                p.partition_type_byte,
                p.partition_type_string.as_deref(),
            )
            .expect("UFS opens");
            let root = fs.root().unwrap();
            assert!(fs.list_directory(&root).unwrap().is_empty());
        }
    }
}

mod lvm_linux {
    use crate::partition::{partitions_with_volumes, PartitionTable, LVM_UNAVAILABLE};
    use std::io::{Read, Seek, SeekFrom};

    const MIB: usize = 1 << 20;

    fn fixture() -> tempfile::NamedTempFile {
        let packed = std::fs::read("tests/fixtures/test_lvm2.img.zst").unwrap();
        let file = tempfile::NamedTempFile::new().unwrap();
        std::fs::write(file.path(), zstd::decode_all(&packed[..]).unwrap()).unwrap();
        file
    }

    fn rows(path: &std::path::Path) -> Vec<crate::partition::PartitionInfo> {
        let mut f = std::fs::File::open(path).unwrap();
        let table = PartitionTable::detect(&mut f).unwrap();
        assert_eq!(
            table.partitions().len(),
            1,
            "the table itself still has the PV alone"
        );
        partitions_with_volumes(&mut f, &table)
    }

    /// The fixture's root LV is PEs 6-8 then 0-2; a file put into it lands in those extents
    /// only, reads back, and the stitched volume checks clean (with e2fsck when installed).
    #[test]
    fn a_two_run_lv_lists_reads_and_edits_in_place() {
        let disk = fixture();
        let rows = rows(disk.path());
        let names: Vec<&str> = rows.iter().map(|p| p.type_name.as_str()).collect();
        assert_eq!(
            names,
            [
                "Linux LVM",
                "LVM2 fixvg/root",
                "LVM2 fixvg/swap",
                "LVM2 fixvg/pool"
            ]
        );
        let pool = rows[3].partition_type_string.as_deref().unwrap();
        assert!(
            pool.starts_with(LVM_UNAVAILABLE) && pool.contains("thin-pool"),
            "{pool}"
        );
        assert_eq!(
            rows[2].partition_type_string, None,
            "one run opens like a partition"
        );
        let root = rows[1].clone();
        let runs = root.partition_type_string.clone().unwrap();

        let rw = std::fs::OpenOptions::new()
            .read(true)
            .write(true)
            .open(disk.path())
            .unwrap();
        let mut fs = crate::fs::open_editable_filesystem(rw, 0, 0, Some(&runs)).unwrap();
        let dir = fs.root().unwrap();
        let body = b"written through two LV runs\n".repeat(400);
        let opts = disk_core::filesystem::CreateFileOptions::default();
        fs.create_file(&dir, "NEW.TXT", &mut &body[..], body.len() as u64, &opts)
            .unwrap();
        fs.sync_metadata().unwrap();
        drop(fs);

        let ro = std::fs::File::open(disk.path()).unwrap();
        let mut fs = crate::fs::open_filesystem(ro, 0, 0, Some(&runs)).unwrap();
        let top = fs.root().unwrap();
        let entries = fs.list_directory(&top).unwrap();
        let read = |fs: &mut Box<dyn disk_core::filesystem::Filesystem>, n: &str| {
            let e = entries.iter().find(|e| e.name == n).unwrap();
            fs.read_file(e, usize::MAX).unwrap()
        };
        assert_eq!(read(&mut fs, "NEW.TXT"), body);
        let big = read(&mut fs, "BIG.BIN");
        let want: Vec<u8> = (0..4 * MIB + 12345)
            .map(|i| ((i * 7 + i / 4096) & 0xFF) as u8)
            .collect();
        assert!(
            big == want,
            "BIG.BIN spans both runs and reads in logical order"
        );
        let report = fs.fsck().expect("ext has fsck").unwrap();
        assert!(report.errors.is_empty(), "{:?}", report.errors);

        let mut raw = std::fs::File::open(disk.path()).unwrap();
        let mut swap = vec![0u8; 2 * MIB];
        raw.seek(SeekFrom::Start(rows[2].byte_offset())).unwrap();
        raw.read_exact(&mut swap).unwrap();
        assert!(
            swap.iter().all(|&b| b == 0x5a),
            "the swap LV between the runs is untouched"
        );
        let mut stitched = Vec::new();
        let decoded = part_tables::lvm::decode_runs(&runs).unwrap();
        part_tables::lvm::ExtentReader::new(raw, decoded)
            .read_to_end(&mut stitched)
            .unwrap();
        e2fsck_clean(&stitched);
    }

    /// A PV on the whole disk (`pvcreate /dev/sdb`) has no table; its LVs list after it.
    #[test]
    fn a_whole_disk_pv_lists_its_volumes() {
        let packed = std::fs::read("tests/fixtures/test_lvm2.img.zst").unwrap();
        let disk = zstd::decode_all(&packed[..]).unwrap();
        let mut pv = std::io::Cursor::new(disk[MIB..].to_vec());
        let table = PartitionTable::detect(&mut pv).unwrap();
        assert!(matches!(table, PartitionTable::None { .. }), "no table");
        let rows = partitions_with_volumes(&mut pv, &table);
        let names: Vec<&str> = rows.iter().map(|p| p.type_name.as_str()).collect();
        assert_eq!(
            names,
            [
                "Linux LVM",
                "LVM2 fixvg/root",
                "LVM2 fixvg/swap",
                "LVM2 fixvg/pool"
            ]
        );
        let runs = rows[1].partition_type_string.clone().unwrap();
        let fs = crate::fs::open_filesystem(pv, 0, 0, Some(&runs)).unwrap();
        assert_eq!(fs.volume_label(), Some("fixroot"));
    }

    fn e2fsck_clean(img: &[u8]) {
        let tool = [
            "/opt/homebrew/opt/e2fsprogs/sbin/e2fsck",
            "/usr/sbin/e2fsck",
            "/sbin/e2fsck",
        ]
        .into_iter()
        .find(|p| std::path::Path::new(p).exists());
        let Some(tool) = tool else {
            eprintln!("e2fsck not installed; skipping the oracle check");
            return;
        };
        let file = tempfile::NamedTempFile::new().unwrap();
        std::fs::write(file.path(), img).unwrap();
        let out = std::process::Command::new(tool)
            .arg("-fn")
            .arg(file.path())
            .output()
            .unwrap();
        assert!(
            out.status.success(),
            "e2fsck: {}",
            String::from_utf8_lossy(&out.stdout)
        );
    }
}

mod md_linux {
    use crate::partition::{partitions_with_volumes, PartitionTable, LVM_UNAVAILABLE};
    use part_tables::md;
    use std::io::Cursor;

    fn fixture(name: &str) -> Vec<u8> {
        let packed = std::fs::read(format!("tests/fixtures/md/{name}.img.zst")).unwrap();
        zstd::decode_all(&packed[..]).unwrap()
    }

    /// Made by mdadm: RAID-1, RAID-5, near-2 RAID-10 and RAID-0 members; see the fixture's README.
    #[test]
    fn one_member_reads_when_it_is_a_mirror_and_explains_itself_when_not() {
        let mut disk = Cursor::new(fixture("parts"));
        let table = PartitionTable::detect(&mut disk).unwrap();
        let rows = partitions_with_volumes(&mut disk, &table);
        let names: Vec<&str> = rows[4..].iter().map(|p| p.type_name.as_str()).collect();
        assert_eq!(
            names,
            [
                "Linux md mirror (RAID-1)",
                "Linux md parity (RAID-5)",
                "Linux md ten (RAID-10)",
                "Linux md md4 (RAID-0)"
            ]
        );
        let numbers: String = (1..=60_000).map(|i| format!("{i}\n")).collect();
        for row in &rows[4..] {
            let ts = row.partition_type_string.clone().unwrap();
            let mirror = row.type_name.contains("RAID-1");
            assert_eq!(!ts.starts_with(LVM_UNAVAILABLE), mirror, "{ts}");
            if !mirror {
                continue;
            }
            let mut fs = crate::fs::open_filesystem(disk.clone(), 0, 0, Some(&ts)).unwrap();
            let root = fs.root().unwrap();
            let list = fs.list_directory(&root).unwrap();
            let file = list.iter().find(|e| e.name == "numbers.txt").unwrap();
            assert!(fs.read_file(file, usize::MAX).unwrap() == numbers.as_bytes());
            // Writing to one side would split the mirror.
            assert!(crate::fs::open_editable_filesystem(disk.clone(), 0, 0, Some(&ts)).is_err());
        }
    }

    #[test]
    fn damaged_and_big_endian_superblocks() {
        let disk = fixture("parts");
        let member = |n: usize| disk[(2048 + n * 16384) * 512..][..16384 * 512].to_vec();
        let look = |m: &[u8]| md::detect(&mut Cursor::new(m), 0, m.len() as u64);
        let mut first = member(0);
        assert_eq!(look(&first).unwrap().version, "1.2");
        first[4096 + 80] ^= 1;
        assert_eq!(look(&first), None, "the checksum must hold");
        // The old format is in the machine's byte order.
        let mut old = member(3);
        let want = look(&old).unwrap();
        assert_eq!((want.version, want.level), ("0.90", 0));
        let at = old.len() - 65_536;
        old[at..at + 4096]
            .chunks_exact_mut(4)
            .for_each(<[u8]>::reverse);
        assert_eq!(look(&old), Some(want));
    }

    /// A version 1.x superblock's checksum, over the header and its role list.
    fn seal(sb: &mut [u8]) {
        let roles = u32::from_le_bytes(sb[220..224].try_into().unwrap()) as usize;
        sb[216..220].fill(0);
        let sum: u64 = sb[..256 + roles * 2]
            .chunks(4)
            .map(|c| c.iter().rev().fold(0, |v, &b| v << 8 | u64::from(b)))
            .sum();
        let sum = (sum as u32).wrapping_add((sum >> 32) as u32);
        sb[216..220].copy_from_slice(&sum.to_le_bytes());
    }

    /// The fixture's mirror rewritten with a 1.0 superblock: at the end, with the data at the start.
    fn mirror_with_data_first(sectors: usize) -> Vec<u8> {
        let disk = fixture("parts");
        let old = &disk[2048 * 512..][..16384 * 512];
        let m = md::detect(&mut Cursor::new(old), 0, old.len() as u64).unwrap();
        let mut new = old[m.data_offset as usize..].to_vec();
        new.resize(sectors * 512, 0);
        let mut sb = old[4096..8192].to_vec();
        let at = (sectors - 16) & !7;
        sb[128..136].fill(0);
        sb[144..152].copy_from_slice(&(at as u64).to_le_bytes());
        seal(&mut sb);
        new[at * 512..at * 512 + 4096].copy_from_slice(&sb);
        new
    }

    #[test]
    fn a_mirror_whose_data_comes_first_is_not_edited() {
        let member = mirror_with_data_first(16384);
        let len = member.len() as u64;
        let found = md::detect(&mut Cursor::new(&member), 0, len).unwrap();
        assert_eq!((found.version, found.data_offset), ("1.0", 0));
        let ctx = |len| crate::fs::EditContext {
            partition_len: Some(len),
            ..Default::default()
        };
        let refused = |disk: &[u8], at: u64, len: Option<u64>| {
            let disk = Cursor::new(disk.to_vec());
            crate::fs::open_filesystem(disk.clone(), at, 0x83, None).unwrap();
            let r = match len {
                Some(len) => {
                    crate::fs::open_editable_filesystem_with(disk, at, ctx(len), 0x83, None)
                }
                None => crate::fs::open_editable_filesystem(disk, at, 0x83, None),
            };
            r.err().is_some_and(|e| e.to_string().contains("RAID"))
        };
        // The whole disk, then a partition whose length comes from the caller or the table.
        assert!(refused(&member, 0, None));
        let mut disk = fixture("parts");
        disk[2048 * 512..][..16384 * 512].copy_from_slice(&member);
        assert!(refused(&disk, 2048 * 512, Some(len)));
        assert!(refused(&disk, 2048 * 512, None));
        // A partition inside a whole disk that is a member is part of the array too.
        let mut disk = mirror_with_data_first(65_536);
        disk.copy_within(..16384 * 512, 2048 * 512);
        disk[..2048 * 512].fill(0);
        disk[446 + 4] = 0x83;
        disk[446 + 8..446 + 12].copy_from_slice(&2048u32.to_le_bytes());
        disk[446 + 12..446 + 16].copy_from_slice(&16384u32.to_le_bytes());
        disk[510..512].copy_from_slice(&[0x55, 0xAA]);
        disk[(2048 + 16384 - 16) * 512..][..4096].fill(0);
        assert!(refused(&disk, 2048 * 512, Some(len)));
        // Without the superblock it is an ordinary volume, whatever the last partition holds.
        let mut disk = fixture("parts");
        disk[2048 * 512..][..16384 * 512].copy_from_slice(&member);
        let at = (2048 + 16384 - 16) * 512;
        disk[at..at + 4096].fill(0);
        assert!(!refused(&disk, 2048 * 512, Some(len)));
    }

    #[test]
    fn a_table_wins_over_an_older_whole_disk_member() {
        // A 1.2 member leaves sector 0 free: it gets a table with one partition over its second half.
        let mut disk = fixture("parts")[2048 * 512..][..16384 * 512].to_vec();
        let total = (disk.len() / 512) as u32;
        disk[446 + 4] = 0x83;
        disk[446 + 8..446 + 12].copy_from_slice(&(total / 2).to_le_bytes());
        disk[446 + 12..446 + 16].copy_from_slice(&(total / 4).to_le_bytes());
        disk[510..512].copy_from_slice(&[0x55, 0xAA]);
        let mut cur = Cursor::new(disk);
        let table = PartitionTable::detect(&mut cur).unwrap();
        assert!(matches!(table, PartitionTable::Mbr(_)));
        let rows = partitions_with_volumes(&mut cur, &table);
        assert_eq!(rows[0].start_lba, u64::from(total / 2));
        // The member may be the newer of the two, so what it holds is still listed.
        assert_eq!(rows.len(), 2);
        assert_eq!(rows[1].type_name, "Linux md mirror (RAID-1)");
        // A table that points past the disk is not one.
        cur.get_mut()[446 + 12..446 + 16].copy_from_slice(&total.to_le_bytes());
        let table = PartitionTable::detect(&mut cur).unwrap();
        assert!(matches!(table, PartitionTable::None { .. }));
    }

    #[test]
    fn lvm_inside_a_whole_disk_member_is_read_only() {
        let mut disk = Cursor::new(fixture("whole-lvm"));
        let table = PartitionTable::detect(&mut disk).unwrap();
        let rows = partitions_with_volumes(&mut disk, &table);
        assert_eq!(rows[0].type_name, "Linux RAID");
        assert_eq!(rows[1].type_name, "LVM2 fixvg/root");
        let ts = rows[1].partition_type_string.clone().unwrap();
        let fs = crate::fs::open_filesystem(disk.clone(), 0, 0, Some(&ts)).unwrap();
        assert_eq!(fs.volume_label(), Some("fixroot"));
        assert!(crate::fs::open_editable_filesystem(disk, 0, 0, Some(&ts)).is_err());
    }
}
