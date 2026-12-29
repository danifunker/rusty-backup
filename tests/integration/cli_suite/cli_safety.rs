//! The CLI's refusals for writes that would damage data (slice-6 review, LWR / LFI / LCO).

use std::path::{Path, PathBuf};
use std::process::Command;

fn cli_bin() -> PathBuf {
    PathBuf::from(env!("CARGO_BIN_EXE_rb-cli"))
}

fn run_raw(args: &[&str]) -> (bool, String) {
    let out = Command::new(cli_bin())
        .args(args)
        .output()
        .expect("spawn rb-cli");
    let text = format!(
        "{}{}",
        String::from_utf8_lossy(&out.stdout),
        String::from_utf8_lossy(&out.stderr)
    );
    (out.status.success(), text)
}

fn run(args: &[&str]) -> String {
    let (ok, text) = run_raw(args);
    assert!(ok, "command {args:?} failed:\n{text}");
    text
}

fn s(p: &Path) -> &str {
    p.to_str().unwrap()
}

#[test]
fn new_refuses_an_existing_file_without_overwrite() {
    let dir = tempfile::tempdir().unwrap();
    let img = dir.path().join("v.img");
    std::fs::write(&img, b"keep me").unwrap();
    let (ok, out) = run_raw(&["new", "volume", "fat", s(&img), "--size", "4M"]);
    assert!(!ok && out.contains("--overwrite"), "{out}");
    assert_eq!(std::fs::read(&img).unwrap(), b"keep me");
    run(&[
        "new",
        "volume",
        "fat",
        s(&img),
        "--size",
        "4M",
        "--overwrite",
    ]);
    assert_eq!(std::fs::metadata(&img).unwrap().len(), 4 << 20);
}

#[test]
fn boot_blocks_go_only_onto_hfs() {
    let dir = tempfile::tempdir().unwrap();
    let img = dir.path().join("fat.img");
    run(&["new", "volume", "fat", s(&img), "--size", "4M"]);
    let before = std::fs::read(&img).unwrap();
    let bb = dir.path().join("bb.bin");
    std::fs::write(&bb, vec![0x4Cu8; 1024]).unwrap();
    let (ok, out) = run_raw(&["put", s(&img), "--boot", s(&bb)]);
    assert!(!ok && out.contains("HFS / MFS only"), "{out}");
    assert_eq!(
        std::fs::read(&img).unwrap(),
        before,
        "the FAT boot sector is untouched"
    );
}

#[test]
fn resize_refuses_a_filesystem_with_no_resizer() {
    let dir = tempfile::tempdir().unwrap();
    let img = dir.path().join("minix.img");
    run(&["new", "volume", "minix2", s(&img), "--size", "8M"]);
    let len = std::fs::metadata(&img).unwrap().len();
    let (ok, out) = run_raw(&["resize", s(&img), "--size", "4M", "--confirm-shrink"]);
    assert!(!ok && out.contains("no in-place resizer"), "{out}");
    assert_eq!(
        std::fs::metadata(&img).unwrap().len(),
        len,
        "the image is not cut"
    );
}

#[test]
fn resize_refuses_a_bfs_grow_past_its_journal_limit_before_growing_the_image() {
    let dir = tempfile::tempdir().unwrap();
    let img = dir.path().join("beos.img");
    run(&["new", "volume", "bfs", s(&img), "--size", "72M"]);
    let len = std::fs::metadata(&img).unwrap().len();
    let (ok, out) = run_raw(&["resize", s(&img), "--size", "8G"]);
    assert!(!ok && out.contains("at most"), "{out}");
    assert_eq!(
        std::fs::metadata(&img).unwrap().len(),
        len,
        "the image is not grown"
    );
}

#[test]
fn an_mbr_type_change_needs_a_type_byte() {
    let dir = tempfile::tempdir().unwrap();
    let img = dir.path().join("mbr.img");
    run(&[
        "new",
        "hd",
        "mbr",
        s(&img),
        "--size",
        "8M",
        "--partition",
        "rest:0c",
    ]);
    let (ok, out) = run_raw(&[
        "partmap",
        "set-type",
        s(&img),
        "1",
        "--type-string",
        "Apple_HFS",
    ]);
    assert!(!ok && out.contains("non-zero type byte"), "{out}");
    let shown = run(&["show", "partmap", s(&img)]);
    assert!(
        !shown.trim().is_empty(),
        "the partition is still listed:\n{shown}"
    );
}

#[test]
fn restore_refuses_its_own_source_and_an_existing_target() {
    let dir = tempfile::tempdir().unwrap();
    let img = dir.path().join("src.img");
    run(&["new", "volume", "fat", s(&img), "--size", "4M"]);
    let before = std::fs::read(&img).unwrap();
    let (ok, out) = run_raw(&["restore", s(&img), s(&img)]);
    assert!(!ok && out.contains("is the backup being restored"), "{out}");
    assert_eq!(std::fs::read(&img).unwrap(), before);
    let other = dir.path().join("other.img");
    std::fs::write(&other, b"keep").unwrap();
    let (ok, out) = run_raw(&["restore", s(&img), s(&other)]);
    assert!(!ok && out.contains("--overwrite"), "{out}");
}

#[test]
fn a_second_backup_with_the_same_name_needs_overwrite() {
    let dir = tempfile::tempdir().unwrap();
    let img = dir.path().join("src.img");
    run(&["new", "volume", "fat", s(&img), "--size", "4M"]);
    let bk = dir.path().join("bk");
    let args = [
        "backup",
        s(&img),
        s(&bk),
        "--name",
        "job",
        "--format",
        "zstd",
    ];
    run(&args);
    let (ok, out) = run_raw(&args);
    assert!(!ok && out.contains("--overwrite"), "{out}");
    let mut again = args.to_vec();
    again.push("--overwrite");
    run(&again);
    assert!(bk.join("job").join("metadata.json").is_file());
    // A failed replacement leaves the old backup where it was.
    let gone = dir.path().join("missing.img");
    let (ok, _) = run_raw(&[
        "backup",
        s(&gone),
        s(&bk),
        "--name",
        "job",
        "--format",
        "zstd",
        "--overwrite",
    ]);
    assert!(!ok);
    assert!(
        bk.join("job").join("metadata.json").is_file(),
        "the old backup survives"
    );
}

#[test]
fn floppy_convert_refuses_to_write_over_its_input() {
    let dir = tempfile::tempdir().unwrap();
    let img = dir.path().join("a.img");
    std::fs::write(&img, vec![0u8; 1_261_568]).unwrap();
    let before = std::fs::metadata(&img).unwrap().len();
    let (ok, _out) = run_raw(&["floppy", "convert", s(&img), s(&img), "--to", "xdf"]);
    assert!(!ok);
    assert_eq!(std::fs::metadata(&img).unwrap().len(), before);
}

#[test]
fn a_glob_on_a_case_sensitive_volume_matches_case() {
    let dir = tempfile::tempdir().unwrap();
    let img = dir.path().join("ext.img");
    run(&["new", "volume", "ext", s(&img), "--size", "8M"]);
    let host = dir.path().join("f.txt");
    std::fs::write(&host, b"x").unwrap();
    run(&["put", s(&img), s(&host), "/a.c"]);
    run(&["put", s(&img), s(&host), "/B.C"]);
    run(&["rm", s(&img), "/*.C"]);
    let listing = run(&["ls", s(&img), "/"]);
    assert!(listing.contains("a.c"), "a.c must survive:\n{listing}");
    assert!(!listing.contains("B.C"), "{listing}");
}

#[test]
fn a_batch_on_a_backup_folder_edits_the_partition_in_place() {
    let dir = tempfile::tempdir().unwrap();
    let img = dir.path().join("src.img");
    run(&["new", "volume", "fat", s(&img), "--size", "4M"]);
    let bk = dir.path().join("bk");
    run(&[
        "backup",
        s(&img),
        s(&bk),
        "--name",
        "job",
        "--format",
        "zstd",
    ]);
    let folder = bk.join("job");
    let script = dir.path().join("s.json");
    let target = format!("{}@1", folder.display());
    let body = serde_json::json!({
        "schema": "rb-cli-batch/1",
        "target": target,
        "operations": [{"op": "mkdir", "path": "/NEWDIR"}],
    });
    std::fs::write(&script, body.to_string()).unwrap();
    run(&["batch", s(&script)]);
    let listing = run(&["ls", &target, "/"]);
    assert!(listing.contains("NEWDIR"), "{listing}");
    let leftovers: Vec<_> = std::fs::read_dir(&folder)
        .unwrap()
        .filter_map(|e| e.ok())
        .filter(|e| e.file_name().to_string_lossy().contains(".tmp"))
        .collect();
    assert!(leftovers.is_empty(), "no temp file is left in the backup");
}

#[cfg(unix)]
#[test]
fn get_leaves_normal_modes_and_no_temp_file() {
    use std::os::unix::fs::PermissionsExt;
    let dir = tempfile::tempdir().unwrap();
    let img = dir.path().join("v.img");
    run(&["new", "volume", "fat", s(&img), "--size", "4M"]);
    let host = dir.path().join("in.txt");
    std::fs::write(&host, b"hello").unwrap();
    run(&["put", s(&img), s(&host), "/IN.TXT"]);
    let out = dir.path().join("out");
    std::fs::create_dir(&out).unwrap();
    run(&["get", s(&img), "/IN.TXT", s(&out)]);
    let got = out.join("IN.TXT");
    assert_eq!(std::fs::read(&got).unwrap(), b"hello");
    let mode = std::fs::metadata(&got).unwrap().permissions().mode();
    assert_eq!(
        mode & 0o444,
        0o444,
        "readable as a plain create made it: {mode:o}"
    );
    let names: Vec<_> = std::fs::read_dir(&out)
        .unwrap()
        .map(|e| e.unwrap().file_name())
        .collect();
    assert_eq!(names.len(), 1, "{names:?}");
}
