//! Superfloppy (partition-table-less) backups honour `--format`.
//!
//! Backup used to force `CompressionType::None` for a superfloppy *and* record
//! `compression_type: "none"` in metadata regardless of the requested codec.
//! When the force was lifted the metadata still lied, so restore fed the
//! compressed bytes to the target verbatim — a tiny "backup" that restored to
//! garbage ("Bad magic number in super-block").
//!
//! The invariant these tests pin: whatever codec is chosen, the restored image
//! is byte-identical to what the raw path produces, and metadata names the
//! codec that was actually written.

use std::sync::{Arc, Mutex};

use rusty_backup::backup::{
    run_backup, BackupConfig, BackupProgress, ChecksumType, CompressionType,
};
use rusty_backup::restore::{RestoreAlignment, RestoreConfig, RestoreProgress};

fn backup_config(
    src: &std::path::Path,
    dest: &std::path::Path,
    name: &str,
    compression: CompressionType,
) -> BackupConfig {
    BackupConfig {
        source_path: src.to_path_buf(),
        destination_dir: dest.to_path_buf(),
        backup_name: name.to_string(),
        compression,
        checksum: ChecksumType::Crc32,
        split_size_mib: None,
        sector_by_sector: false,
        partition_filter: None,
        chd_options: None,
        size_policy: None,
        partition_target_sizes: None,
        shrink_to_minimum: false,
        precomputed_minimum_sizes: None,
        defrag_partition_indices: None,
        defrag_fat: false,
        keep_swap: false,
    }
}

/// Back up `src` with `compression`, restore it, and return
/// (restored bytes, metadata compression_type, data file names).
fn round_trip(
    work: &std::path::Path,
    src: &std::path::Path,
    tag: &str,
    compression: CompressionType,
) -> (Vec<u8>, String, Vec<String>) {
    let backups = work.join(format!("backups-{tag}"));
    std::fs::create_dir_all(&backups).unwrap();
    run_backup(
        backup_config(src, &backups, tag, compression),
        Arc::new(Mutex::new(BackupProgress::default())),
    )
    .unwrap_or_else(|e| panic!("{tag}: backup failed: {e:?}"));

    let folder = backups.join(tag);
    let meta: serde_json::Value =
        serde_json::from_reader(std::fs::File::open(folder.join("metadata.json")).unwrap())
            .unwrap();
    let recorded = meta["compression_type"].as_str().unwrap().to_string();
    let files: Vec<String> = meta["partitions"][0]["compressed_files"]
        .as_array()
        .unwrap()
        .iter()
        .map(|v| v.as_str().unwrap().to_string())
        .collect();

    // Every file metadata names must actually be on disk — a stale name here
    // is how a "successful" backup turns into an unrestorable one.
    for f in &files {
        assert!(
            folder.join(f).exists(),
            "{tag}: metadata names {f}, which does not exist"
        );
    }

    let target = work.join(format!("restored-{tag}.img"));
    let src_size = std::fs::metadata(src).unwrap().len();
    rusty_backup::restore::run_restore(
        RestoreConfig {
            backup_folder: folder,
            target_path: target.clone(),
            target_is_device: false,
            target_size: src_size,
            alignment: RestoreAlignment::Original,
            partition_sizes: Vec::new(),
            write_zeros_to_unused: false,
            install_mac_driver: true,
        },
        Arc::new(Mutex::new(RestoreProgress::default())),
    )
    .unwrap_or_else(|e| panic!("{tag}: restore failed: {e:?}"));

    (std::fs::read(&target).unwrap(), recorded, files)
}

/// A FAT16 superfloppy: no partition table, one volume filling the image.
fn fat_superfloppy(path: &std::path::Path) {
    let blob = fs_pc::fat::create_blank_fat(16 * 1024 * 1024, Some("SFTEST")).unwrap();
    std::fs::write(path, &blob).unwrap();

    use disk_core::filesystem::{CreateFileOptions, EditableFilesystem, Filesystem};
    let file = std::fs::OpenOptions::new()
        .read(true)
        .write(true)
        .open(path)
        .unwrap();
    let mut fs = fs_pc::fat::FatFilesystem::open(file, 0).unwrap();
    let root = fs.root().unwrap();
    // Compressible but not all-zero, so a codec difference would show up.
    let payload: Vec<u8> = (0..40_000u32).map(|i| (i % 251) as u8).collect();
    let mut data = &payload[..];
    fs.create_file(
        &root,
        "DOC.BIN",
        &mut data,
        payload.len() as u64,
        &CreateFileOptions::default(),
    )
    .unwrap();
    EditableFilesystem::sync_metadata(&mut fs).unwrap();
}

#[test]
fn superfloppy_honours_every_codec_and_restores_identically() {
    let dir = tempfile::tempdir().unwrap();
    let work = dir.path().to_path_buf();
    let src = work.join("source.img");
    fat_superfloppy(&src);
    let source_bytes = std::fs::read(&src).unwrap();

    // Raw is the reference: it is the shape the superfloppy path always
    // supported, so every codec must reproduce it byte for byte.
    let (raw_out, raw_type, raw_files) = round_trip(&work, &src, "raw", CompressionType::None);
    assert_eq!(raw_type, "none");
    assert!(
        raw_files[0].ends_with(".img"),
        "raw superfloppy keeps the friendly .img extension, got {}",
        raw_files[0]
    );
    assert_eq!(
        raw_out, source_bytes,
        "raw superfloppy restore must be byte-identical to the source"
    );

    for (tag, compression, ext) in [
        ("zstd", CompressionType::Zstd, ".zst"),
        ("gzip", CompressionType::Gzip, ".gz"),
        ("lz4", CompressionType::Lz4, ".lz4"),
    ] {
        let (out, recorded, files) = round_trip(&work, &src, tag, compression);
        assert_eq!(
            recorded,
            compression.as_str(),
            "{tag}: metadata must name the codec actually written"
        );
        assert!(
            files[0].ends_with(ext),
            "{tag}: expected a {ext} member, got {}",
            files[0]
        );
        assert_eq!(
            out, raw_out,
            "{tag}: restored image must match the raw restore byte for byte"
        );
        assert_eq!(out, source_bytes, "{tag}: restore must match the source");
    }
}

/// A `.chd` holds a whole disk, so a partitionless volume backs up as one
/// container sized to the source, never a `partition-0.chd` of the packed body.
#[cfg(feature = "chd")]
#[test]
fn superfloppy_chd_is_one_whole_disk_container() {
    let dir = tempfile::tempdir().unwrap();
    let work = dir.path().to_path_buf();
    let src = work.join("source.img");
    fat_superfloppy(&src);
    let source_bytes = std::fs::read(&src).unwrap();

    let backups = work.join("backups-chd");
    std::fs::create_dir_all(&backups).unwrap();
    run_backup(
        backup_config(&src, &backups, "chd", CompressionType::Chd),
        Arc::new(Mutex::new(BackupProgress::default())),
    )
    .unwrap_or_else(|e| panic!("chd: backup failed: {e:?}"));

    let folder = backups.join("chd");
    let meta: serde_json::Value =
        serde_json::from_reader(std::fs::File::open(folder.join("metadata.json")).unwrap())
            .unwrap();
    assert_eq!(meta["layout"], "single-file-chd");
    assert_eq!(meta["compression_type"], "chd");
    assert_eq!(meta["container"], "chd.chd");
    assert_eq!(
        meta["container_logical_size"].as_u64().unwrap(),
        source_bytes.len() as u64,
        "the CHD must be the whole disk, not the packed volume"
    );
    assert!(
        folder.join("chd.chd").exists(),
        "the single container is missing"
    );
    assert!(
        !folder.join("partition-0.chd").exists(),
        "a per-partition CHD was written for a partitionless volume"
    );

    let target = work.join("restored-chd.img");
    rusty_backup::restore::run_restore(
        RestoreConfig {
            backup_folder: folder,
            target_path: target.clone(),
            target_is_device: false,
            target_size: source_bytes.len() as u64,
            alignment: RestoreAlignment::Original,
            partition_sizes: Vec::new(),
            write_zeros_to_unused: false,
            install_mac_driver: true,
        },
        Arc::new(Mutex::new(RestoreProgress::default())),
    )
    .unwrap_or_else(|e| panic!("chd: restore failed: {e:?}"));
    assert_eq!(
        std::fs::read(&target).unwrap(),
        source_bytes,
        "chd: restore must match the source byte for byte"
    );
}

/// A blank NTFS superfloppy, backup boot sector in its last sector.
fn ntfs_superfloppy(path: &std::path::Path) -> Vec<u8> {
    let size = 20 * 1024 * 1024u64;
    let mut img = std::io::Cursor::new(vec![0u8; size as usize]);
    fs_pc::ntfs_format::create_blank_ntfs(&mut img, size, 64, Some("NTFSSF")).unwrap();
    std::fs::write(path, img.get_ref()).unwrap();
    img.into_inner()
}

/// The packed NTFS stream stops one sector before the backup boot sector, so
/// both layouts have to put it back or the restore fails fsck.
#[cfg(feature = "chd")]
#[test]
fn ntfs_superfloppy_comes_back_with_its_backup_boot_sector() {
    let dir = tempfile::tempdir().unwrap();
    let work = dir.path().to_path_buf();
    let src = work.join("source.img");
    let source_bytes = ntfs_superfloppy(&src);
    assert_eq!(
        &source_bytes[..512],
        &source_bytes[source_bytes.len() - 512..],
        "the formatter puts the VBR copy in the last sector"
    );

    for (tag, compression) in [
        ("zstd", CompressionType::Zstd),
        ("chd", CompressionType::Chd),
    ] {
        let (out, _, _) = round_trip(&work, &src, tag, compression);
        assert_eq!(
            out, source_bytes,
            "{tag}: NTFS restore must match the source"
        );
    }
}

/// The compressed member has to be genuinely smaller — otherwise the codec
/// silently degraded to a raw copy and the whole feature is a no-op.
#[test]
fn compressed_superfloppy_member_is_smaller_than_raw() {
    let dir = tempfile::tempdir().unwrap();
    let work = dir.path().to_path_buf();
    let src = work.join("source.img");
    fat_superfloppy(&src);

    let size_of = |tag: &str, compression: CompressionType| -> u64 {
        let backups = work.join(format!("backups-{tag}"));
        std::fs::create_dir_all(&backups).unwrap();
        run_backup(
            backup_config(&src, &backups, tag, compression),
            Arc::new(Mutex::new(BackupProgress::default())),
        )
        .unwrap();
        let folder = backups.join(tag);
        let meta: serde_json::Value =
            serde_json::from_reader(std::fs::File::open(folder.join("metadata.json")).unwrap())
                .unwrap();
        meta["partitions"][0]["compressed_files"]
            .as_array()
            .unwrap()
            .iter()
            .map(|f| {
                std::fs::metadata(folder.join(f.as_str().unwrap()))
                    .unwrap()
                    .len()
            })
            .sum()
    };

    let raw = size_of("raw", CompressionType::None);
    let zstd = size_of("zstd", CompressionType::Zstd);
    assert!(
        zstd < raw / 2,
        "zstd superfloppy member ({zstd} bytes) should be far smaller than raw ({raw} bytes)"
    );
}

/// A backup trimmed to what the catalogue points at lost side 1 of some disks and RT-11's later
/// volumes, and failed on disks that aren't a whole number of 512-byte sectors.
#[test]
fn every_byte_of_an_old_floppy_comes_back() {
    let dir = tempfile::tempdir().unwrap();
    let fixtures = std::path::Path::new(env!("CARGO_MANIFEST_DIR")).join("tests/fixtures");
    let mut disks = Vec::new();
    for name in [
        "isis/sd.img.zst",
        "isis/dd.img.zst",
        "oric/sedoric.img.zst",
        "bk/mkdos.img.zst",
        "adam/eos.dsk.zst",
    ] {
        let packed = std::fs::read(fixtures.join(name)).unwrap();
        disks.push((name, zstd::decode_all(&packed[..]).unwrap()));
    }
    for sub in ["sam", "thomson", "rt11"] {
        let Ok(list) = std::fs::read_dir(fixtures.join(sub)) else {
            continue;
        };
        for e in list.flatten() {
            let name = e.file_name().to_string_lossy().into_owned();
            if name.ends_with(".zst") && !name.contains(".dsk") {
                let packed = std::fs::read(e.path()).unwrap();
                let name: &'static str = Box::leak(format!("{sub}-{name}").into_boxed_str());
                disks.push((name, zstd::decode_all(&packed[..]).unwrap()));
            }
        }
    }
    let mut wrong = Vec::new();
    for (name, mut disk) in disks {
        // Bytes no catalogue mentions, at the very end.
        let end = disk.len();
        disk[end - 100..].fill(0x5A);
        let tag = name.replace(['/', '.'], "-");
        let src = dir.path().join(format!("{tag}.img"));
        std::fs::write(&src, &disk).unwrap();
        for (how, codec) in [
            ("zstd", CompressionType::Zstd),
            ("chd", CompressionType::Chd),
        ] {
            let (out, _, _) = round_trip(dir.path(), &src, &format!("{tag}-{how}"), codec);
            if out != disk {
                wrong.push(format!(
                    "{name} {how}: {} of {} bytes",
                    out.len(),
                    disk.len()
                ));
            }
        }
    }
    assert!(wrong.is_empty(), "{wrong:#?}");
}
