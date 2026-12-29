//! Pins what detection reports for every fixture, so moving detection into `rb-detection` can be
//! checked against it. `RB_SNAPSHOT_WRITE=1` rewrites the snapshot; `RB_SNAPSHOT_CORPUS=<dir>`
//! also walks a corpus of raw images (BigDisk's `rb-fixtures`) into a second, uncommitted file.

use std::fmt::Write as _;
use std::io::{Read, Seek};
use std::path::{Path, PathBuf};

use super::{partitions_with_volumes, PartitionTable};

const SNAPSHOT: &str = "tests/data/detection_snapshot.tsv";
const CORPUS_SNAPSHOT: &str = "target/detection_snapshot_corpus.tsv";
/// Extensions that are archives of an image rather than an image.
const PACKED: &[&str] = &[
    "gz", "zip", "7z", "xz", "bz2", "tgz", "md", "txt", "tsv", "toml", "json",
];

fn files(dir: &Path, out: &mut Vec<PathBuf>) {
    let Ok(rd) = std::fs::read_dir(dir) else {
        return;
    };
    let mut entries: Vec<_> = rd.flatten().map(|e| e.path()).collect();
    entries.sort();
    for p in entries {
        if p.is_dir() {
            files(&p, out);
        } else {
            out.push(p);
        }
    }
}

fn ext(p: &Path) -> String {
    p.extension()
        .and_then(|e| e.to_str())
        .unwrap_or("")
        .to_ascii_lowercase()
}

/// One image's detection, as lines of the snapshot.
fn describe<R: Read + Seek + Send>(name: &str, r: &mut R, size: u64, out: &mut String) {
    let fs0 = crate::fs::detect_filesystem_type(r, 0);
    match PartitionTable::detect(r) {
        Err(e) => {
            let _ = writeln!(out, "{name}\tERR\t{e}\tfs0={fs0}");
        }
        Ok(table) => {
            let _ = writeln!(out, "{name}\t{}\tfs0={fs0}", table.type_name());
            for p in partitions_with_volumes(r, &table) {
                let fs = crate::fs::detect_filesystem_type(r, p.byte_offset());
                let _ = writeln!(
                    out,
                    "{name}\trow\t{}\t{}\t{:#04x}\t{}\t{}\t{}\t{}\t{}",
                    p.index,
                    p.type_name,
                    p.partition_type_byte,
                    p.byte_offset(),
                    p.size_bytes,
                    p.partition_type_string.as_deref().unwrap_or("-"),
                    if p.is_extended_container { "ext" } else { "-" },
                    fs
                );
            }
            for lv in crate::model::resize_image::lvs::probe_lvs(&table, r, size) {
                let _ = writeln!(
                    out,
                    "{name}\tlv\t{}\t{}\t{}\t{:?}",
                    lv.lv, lv.label, lv.size, lv.kind
                );
            }
        }
    }
}

fn snapshot_of(root: &Path, paths: &[PathBuf], unpack: bool) -> String {
    let mut out = String::new();
    for p in paths {
        let name = p.strip_prefix(root).unwrap_or(p).display().to_string();
        let e = ext(p);
        if PACKED.contains(&e.as_str()) {
            continue;
        }
        if e == "zst" {
            if !unpack {
                continue;
            }
            // Unpacked to a temp file, so a large fixture never sits in memory.
            let mut tmp = tempfile::tempfile().unwrap();
            let Ok(f) = std::fs::File::open(p) else {
                continue;
            };
            let Ok(mut dec) = crate::rbformats::zstd_compat::decoder(f) else {
                let _ = writeln!(out, "{name}\tUNPACK-ERR");
                continue;
            };
            if std::io::copy(&mut dec, &mut tmp).is_err() {
                let _ = writeln!(out, "{name}\tUNPACK-ERR");
                continue;
            }
            let size = tmp.metadata().map(|m| m.len()).unwrap_or(0);
            describe(&name, &mut tmp, size, &mut out);
        } else {
            let Ok(mut f) = std::fs::File::open(p) else {
                continue;
            };
            let size = f.metadata().map(|m| m.len()).unwrap_or(0);
            describe(&name, &mut f, size, &mut out);
        }
    }
    out
}

/// Every committed fixture detects exactly as the snapshot recorded.
#[test]
fn detection_matches_the_snapshot() {
    let root = Path::new(env!("CARGO_MANIFEST_DIR"));
    let fixtures = root.join("tests/fixtures");
    let mut paths = Vec::new();
    files(&fixtures, &mut paths);
    let got = snapshot_of(&fixtures, &paths, true);
    let path = root.join(SNAPSHOT);
    if std::env::var_os("RB_SNAPSHOT_WRITE").is_some() {
        std::fs::create_dir_all(path.parent().unwrap()).unwrap();
        std::fs::write(&path, &got).unwrap();
    }
    let want = std::fs::read_to_string(&path).expect("no snapshot: run with RB_SNAPSHOT_WRITE=1");
    let (g, w): (Vec<_>, Vec<_>) = (got.lines().collect(), want.lines().collect());
    let diffs: Vec<String> = g
        .iter()
        .zip(&w)
        .filter(|(a, b)| a != b)
        .take(20)
        .map(|(a, b)| format!("now:  {a}\nwas:  {b}"))
        .collect();
    assert!(
        diffs.is_empty() && g.len() == w.len(),
        "{} lines now, {} recorded\n{}",
        g.len(),
        w.len(),
        diffs.join("\n")
    );
}

/// The same over a corpus of raw images, when one is given; compared with its last run.
#[test]
#[ignore]
fn detection_matches_the_corpus_snapshot() {
    let Some(dir) = std::env::var_os("RB_SNAPSHOT_CORPUS") else {
        return;
    };
    let root = PathBuf::from(dir);
    let mut paths = Vec::new();
    files(&root, &mut paths);
    let got = snapshot_of(&root, &paths, false);
    let path = Path::new(env!("CARGO_MANIFEST_DIR")).join(CORPUS_SNAPSHOT);
    if std::env::var_os("RB_SNAPSHOT_WRITE").is_some() {
        std::fs::write(&path, &got).unwrap();
    }
    let want = std::fs::read_to_string(&path).expect("no corpus snapshot yet");
    assert_eq!(got, want);
}
