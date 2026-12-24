//! A CHD backup of an MBR disk keeps its logical partitions (BKP-002), and a restore brings them
//! back from CHD backups made before their EBRs were copied.

use std::path::Path;
use std::process::Command;

use part_tables::mbr::{build_ebr_chain, LogicalPartitionInfo};

const SECTORS: usize = 4096;
const EXTENDED: u32 = 1000;

fn rb(args: &[&str]) -> String {
    let out = Command::new(env!("CARGO_BIN_EXE_rb-cli"))
        .args(args)
        .output()
        .expect("run rb-cli");
    let err = String::from_utf8_lossy(&out.stderr).into_owned();
    assert!(out.status.success(), "{args:?}: {err}");
    err
}

/// One primary and two logical partitions, each filled with its own byte.
fn disk() -> Vec<u8> {
    let mut d = vec![0u8; SECTORS * 512];
    let entry = |kind: u8, start: u32, len: u32| {
        let mut e = [0u8; 16];
        e[4] = kind;
        e[8..12].copy_from_slice(&start.to_le_bytes());
        e[12..].copy_from_slice(&len.to_le_bytes());
        e
    };
    d[446..462].copy_from_slice(&entry(0x83, 63, 900));
    d[462..478].copy_from_slice(&entry(0x05, EXTENDED, 3000));
    d[510..512].copy_from_slice(&[0x55, 0xAA]);
    let logical = |start_lba, total_sectors| LogicalPartitionInfo {
        start_lba,
        total_sectors,
        partition_type: 0x83,
    };
    let chain = build_ebr_chain(EXTENDED, &[logical(1063, 900), logical(2063, 1500)]).unwrap();
    for (at, sector) in chain {
        d[at as usize..at as usize + 512].copy_from_slice(&sector);
    }
    for (start, len, fill) in [(63, 900, 0x11), (1063, 900, 0x22), (2063, 1500, 0x33)] {
        d[start * 512..(start + len) * 512].fill(fill);
    }
    d
}

fn path(dir: &Path, name: &str) -> String {
    dir.join(name).to_string_lossy().into_owned()
}

#[test]
fn logical_partitions_survive_a_chd_backup() {
    let tmp = tempfile::tempdir().unwrap();
    let dir = tmp.path();
    let (src, dest) = (path(dir, "src.img"), path(dir, ""));
    let disk = disk();
    std::fs::write(&src, &disk).unwrap();
    rb(&["backup", &src, &dest, "--name", "b", "--format", "chd"]);

    let folder = dir.join("b");
    let out = path(dir, "out.img");
    rb(&["restore", &folder.to_string_lossy(), &out]);
    assert!(std::fs::read(&out).unwrap() == disk, "restore differs");

    // An older backup: the same container without the EBRs.
    let mut old = disk.clone();
    for lba in [EXTENDED as usize, 2062] {
        old[lba * 512..(lba + 1) * 512].fill(0);
    }
    let flat = path(dir, "old.img");
    std::fs::write(&flat, &old).unwrap();
    let into = folder.to_string_lossy();
    rb(&["convert", &flat, &into, "--format", "chd"]);
    let meta = folder.join("metadata.json");
    let text = std::fs::read_to_string(&meta).unwrap();
    assert!(text.contains("\"b.chd\""));
    std::fs::write(&meta, text.replace("\"b.chd\"", "\"old.chd\"")).unwrap();
    let again = path(dir, "again.img");
    let log = rb(&["restore", &folder.to_string_lossy(), &again]);
    assert!(log.contains("Rebuilt the links"), "{log}");
    assert!(std::fs::read(&again).unwrap() == disk, "rebuild differs");
}

/// An MBR may list a partition after one that starts later on the disk.
#[test]
fn partitions_listed_out_of_disk_order_back_up() {
    let tmp = tempfile::tempdir().unwrap();
    let dir = tmp.path();
    let mut disk = disk();
    // Swap the first two entries, then add a primary behind the extended partition.
    let (a, b) = (disk[446..462].to_vec(), disk[462..478].to_vec());
    disk[446..462].copy_from_slice(&b);
    disk[462..478].copy_from_slice(&a);
    disk[478 + 4] = 0x83;
    disk[478 + 8..478 + 12].copy_from_slice(&4010u32.to_le_bytes());
    disk[478 + 12..494].copy_from_slice(&50u32.to_le_bytes());
    disk[4010 * 512..4060 * 512].fill(0x44);
    let src = path(dir, "src.img");
    std::fs::write(&src, &disk).unwrap();
    for format in ["chd", "zstd"] {
        rb(&[
            "backup",
            &src,
            &path(dir, ""),
            "--name",
            format,
            "--format",
            format,
        ]);
        let out = path(dir, &format!("{format}.img"));
        rb(&["restore", &path(dir, format), &out]);
        let back = std::fs::read(&out).unwrap();
        for (start, len) in [(63, 900), (1063, 900), (2063, 1500), (4010, 50)] {
            let range = start * 512..(start + len) * 512;
            assert!(
                back.get(range.clone()) == Some(&disk[range]),
                "{format} at {start}"
            );
        }
    }
}
