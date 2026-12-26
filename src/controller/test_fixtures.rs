//! Fixture builders for shell tests (the TUI's), so a view's tests reach the model through here.

pub use crate::partition::type_catalog::TableKind;

/// A blank FAT volume of `size` bytes.
pub fn blank_fat(size: u64, label: Option<&str>) -> Vec<u8> {
    fs_pc::fat::create_blank_fat(size, label).expect("blank FAT")
}

/// A blank ext4 volume of `size` bytes.
pub fn blank_ext4(size: u64, label: &str) -> Vec<u8> {
    fs_unix::ext_format::create_blank_ext4(size, label).expect("blank ext4")
}

const MIB: usize = 1024 * 1024;

/// A 16 MiB MBR disk image: a 4 MiB FAT16 partition at LBA 2048, the rest free.
pub fn mbr_with_gap(dir: &std::path::Path) -> std::path::PathBuf {
    let vol = blank_fat(4 * MIB as u64, Some("GAP"));
    let mut bytes = vec![0u8; 16 * MIB];
    bytes[2048 * 512..2048 * 512 + vol.len()].copy_from_slice(&vol);
    let e = 0x1BE;
    bytes[e + 4] = 0x06;
    bytes[e + 8..e + 12].copy_from_slice(&2048u32.to_le_bytes());
    bytes[e + 12..e + 16].copy_from_slice(&((vol.len() / 512) as u32).to_le_bytes());
    bytes[510] = 0x55;
    bytes[511] = 0xAA;
    let path = dir.join("gap.img");
    std::fs::write(&path, bytes).expect("write gap.img");
    path
}

/// A 64 MiB IRIX disk: an SGI volume header and one EFS partition.
pub fn sgi_efs_disk(dir: &std::path::Path) -> std::path::PathBuf {
    use crate::partition::sgi_hdd_builder::{build_sgi_disk, SgiHddOptions};
    let (img, _) = build_sgi_disk(&SgiHddOptions::new(64 << 20, "tui")).expect("SGI disk");
    let path = dir.join("irix.img");
    std::fs::write(&path, img).expect("write irix.img");
    path
}

/// A blank Diablo 31 Alto pack saved as a PDI.
pub fn alto_pack(dir: &std::path::Path) -> std::path::PathBuf {
    let geometry = crate::model::alto_resize::AltoTarget::Diablo31.geometry();
    let disk = fs_xerox::alto::write::create_blank(geometry).expect("blank Alto pack");
    let path = dir.join("pack.pdi");
    std::fs::write(&path, fs_xerox::alto::pdi::write(&disk)).expect("write pack.pdi");
    path
}

/// A flat 4 MiB classic-HFS volume (a BasiliskII `.hfv`).
pub fn hfs_volume(dir: &std::path::Path) -> std::path::PathBuf {
    let bytes = fs_mac::hfs::create_blank_hfs(4 * MIB as u64, 4096, "Work").expect("blank HFS");
    let path = dir.join("vol.hfv");
    std::fs::write(&path, bytes).expect("write vol.hfv");
    path
}

/// [`hfs_volume`] holding `README`, a TEXT / ttxt file with Mac dates.
pub fn hfs_volume_with_text(dir: &std::path::Path) -> std::path::PathBuf {
    let path = hfs_volume(dir);
    let session = crate::model::browse_session::BrowseSession {
        source_path: Some(path.clone()),
        ..Default::default()
    };
    let (mut fs, commit) = session.open_editable().expect("editable HFS");
    let root = fs.as_filesystem_mut().root().expect("root");
    let opts = disk_core::filesystem::CreateFileOptions {
        os_type: Some(*b"TEXT"),
        os_creator: Some(*b"ttxt"),
        ..Default::default()
    };
    let mut data: &[u8] = b"hello";
    fs.create_file(&root, "README", &mut data, 5, &opts)
        .expect("create README");
    fs.sync_metadata().expect("sync");
    drop(fs);
    commit.commit().expect("commit");
    path
}

/// A StuffIt archive at `dir/disk.sit` whose one entry is a 1 MiB raw HFS disk.
pub fn sit_holding_hfs_disk(dir: &std::path::Path) -> std::path::PathBuf {
    use arc_mac::stuffit::{build_archive, StuffItInput, WriteMethod};
    let disk = fs_mac::hfs::create_blank_hfs(1024 * 1024, 512, "Disk").expect("blank HFS");
    let entry = StuffItInput {
        name: "Disk.image".into(),
        type_code: *b"rohd",
        creator_code: *b"ddsk",
        finder_flags: 0,
        create_date: 0,
        mod_date: 0,
        data_fork: disk,
        resource_fork: Vec::new(),
    };
    let path = dir.join("disk.sit");
    let bytes = build_archive(&[entry], WriteMethod::Store).expect("StuffIt archive");
    std::fs::write(&path, bytes).expect("write disk.sit");
    path
}

/// A SquashFS image at `dir/vol.sqfs` holding `a.txt`.
pub fn squashfs_volume(dir: &std::path::Path) -> std::path::PathBuf {
    use fs_squashfs::squashfs_write::{write_squashfs, BuildNode, BuildOptions};
    let root = BuildNode::dir(
        "",
        0o755,
        vec![BuildNode::file("a.txt", 0o644, b"hi".to_vec())],
    );
    let path = dir.join("vol.sqfs");
    let mut out = std::fs::File::create(&path).expect("create vol.sqfs");
    write_squashfs(&mut out, &root, &BuildOptions::default()).expect("SquashFS image");
    path
}

/// A blank 1.2 MB X68000 XDF floppy.
pub fn blank_xdf(dir: &std::path::Path) -> std::path::PathBuf {
    let path = dir.join("disk.xdf");
    std::fs::write(&path, vec![0xE5u8; 1_261_568]).expect("write disk.xdf");
    path
}

/// A blank 1.44 MB DOS floppy at `path`.
pub fn dos_floppy(path: &std::path::Path) {
    let img = fs_pc::fat::create_dos_floppy(1_474_560, Some("F")).expect("format");
    std::fs::write(path, img).expect("write floppy");
}

/// A `disk_mib` MiB image with one blank FAT volume per entry of `parts_mib`, under `kind`'s table.
pub fn fat_disk(
    dir: &std::path::Path,
    kind: crate::partition::type_catalog::TableKind,
    disk_mib: u64,
    parts_mib: &[u64],
) -> std::path::PathBuf {
    use crate::partition::provision::{place, write_table, Geometry, PartSpec};
    use crate::partition::type_catalog::TableKind;
    use std::io::{Seek, SeekFrom, Write};
    const MIB: u64 = 1024 * 1024;
    let specs: Vec<PartSpec> = parts_mib
        .iter()
        .map(|&m| PartSpec {
            size: Some(m * MIB),
            type_text: matches!(kind, TableKind::Mbr).then(|| "0C".to_string()),
            name: None,
        })
        .collect();
    let size = disk_mib * MIB;
    let placed = place(&specs, kind, size, MIB, Geometry::default()).unwrap();
    let path = dir.join("disk.img");
    let mut file = std::fs::File::create(&path).unwrap();
    file.set_len(size).unwrap();
    write_table(&mut file, kind, &placed, size, Geometry::default()).unwrap();
    for p in &placed {
        file.seek(SeekFrom::Start(p.start_byte())).unwrap();
        file.write_all(&blank_fat(p.size_bytes, None)).unwrap();
    }
    path
}

/// A data disk holding one HP-UX volume group, laid out as HP-UX 11.11's pvcreate and
/// `vgcreate -e 400` leave it but with 64 KiB extents; `map[pe] = (lv, le)`, `lv` 0 for free.
pub fn hpux_volume_group(dir: &std::path::Path, map: &[(u16, u16)]) -> std::path::PathBuf {
    let (data, pe, pes) = (1024usize, 64usize, map.len());
    let kib = data + pes * pe + 40;
    let mut d = vec![0u8; kib * 1024];
    let put = |d: &mut [u8], o: usize, v: u32| d[o..o + 4].copy_from_slice(&v.to_be_bytes());
    let r = 8192;
    d[r..r + 8].copy_from_slice(b"LVMREC01");
    for (o, v) in [
        (8, 0x7772_9da0u32),
        (12, 0x6b30_12cc),
        (16, 0x7772_9da0),
        (20, 0x6b30_12cd),
        (24, kib as u32 - 1),
        (32, 96),
        (36, 128),
        (40, 38),
        (44, 2),
        (48, 128),
        (52, 176),
        (56, 8),
        (60, 168),
        (64, 216),
        (68, (pes * pe) as u32),
        (72, data as u32),
        (76, 16),
        (80, pe as u32),
        (84, 39),
        (88, (data + pes * pe) as u32),
    ] {
        put(&mut d, r + o, v);
    }
    d[9 * 1024..9 * 1024 + 8].copy_from_slice(b"DEFECT01");
    let rec = d[r..r + 1024].to_vec();
    d[72 * 1024..73 * 1024].copy_from_slice(&rec);
    let mut v = vec![0u8; 38 * 1024];
    put(&mut v, 0, 0x6b30_12ce);
    put(&mut v, 8, 0x7772_9da0);
    put(&mut v, 12, 0x6b30_12cd);
    v[16..18].copy_from_slice(&255u16.to_be_bytes());
    v[20..22].copy_from_slice(&400u16.to_be_bytes());
    for lv in 1..=3u16 {
        let n = map.iter().filter(|m| m.0 == lv).count() as u16;
        let e = 1024 + (lv as usize - 1) * 16;
        v[e..e + 4].copy_from_slice(&[(n >> 8) as u8, n as u8, 3, 0x21]);
    }
    let pv = 5 * 1024;
    put(&mut v, pv, 0x7772_9da0);
    put(&mut v, pv + 4, 0x6b30_12cc);
    v[pv + 8..pv + 10].copy_from_slice(&(pes as u16).to_be_bytes());
    v[pv + 12..pv + 16].copy_from_slice(&[0x01, 0x90, 0, 39]);
    for (i, &(lv, le)) in map.iter().enumerate() {
        v[pv + 16 + i * 4..pv + 18 + i * 4].copy_from_slice(&lv.to_be_bytes());
        v[pv + 18 + i * 4..pv + 20 + i * 4].copy_from_slice(&le.to_be_bytes());
    }
    let t = v.len() - 1024;
    let stamp = v[0..8].to_vec();
    v[t..t + 8].copy_from_slice(&stamp);
    for at in [128usize, 176] {
        d[at * 1024..at * 1024 + v.len()].copy_from_slice(&v);
    }
    for i in 0..pes {
        put(&mut d, (data + i * pe) * 1024, 0xB000 + i as u32);
    }
    let path = dir.join("hpux-vg.img");
    std::fs::write(&path, d).unwrap();
    path
}
