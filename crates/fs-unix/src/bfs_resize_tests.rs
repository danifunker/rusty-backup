use super::*;
use crate::bfs_write::create_blank_bfs;
use disk_core::filesystem::{
    CreateDirectoryOptions, CreateFileOptions, EditableFilesystem, Filesystem,
};
use std::fs::File;

const MIB: u64 = 1024 * 1024;

/// A 72 MiB volume with a folder of files, written to a sparse temp file.
fn volume(endian: BfsEndian) -> (tempfile::NamedTempFile, Vec<(String, Vec<u8>)>) {
    let img = create_blank_bfs(72 * MIB, 1024, "Grow", endian).unwrap();
    let mut fs = BfsFilesystem::open(std::io::Cursor::new(img), 0).unwrap();
    let root = fs.root().unwrap();
    let dir = fs
        .create_directory(&root, "apps", &CreateDirectoryOptions::default())
        .unwrap();
    let mut files = Vec::new();
    for i in 0..40 {
        let body: Vec<u8> = (0..(i * 3001 + 17)).map(|n| (n * 7 + i) as u8).collect();
        let name = format!("file-{i:02}");
        let mut src = body.as_slice();
        fs.create_file(
            &dir,
            &name,
            &mut src,
            body.len() as u64,
            &CreateFileOptions::default(),
        )
        .unwrap();
        files.push((name, body));
    }
    fs.sync_metadata().unwrap();
    let tmp = tempfile::NamedTempFile::new().unwrap();
    std::fs::write(tmp.path(), fs.reader.into_inner()).unwrap();
    (tmp, files)
}

fn resize(path: &std::path::Path, size: u64) -> Result<bool, FilesystemError> {
    let mut f = std::fs::OpenOptions::new()
        .read(true)
        .write(true)
        .open(path)
        .unwrap();
    if size > f.metadata().unwrap().len() {
        f.set_len(size).unwrap();
    }
    let done = resize_bfs_in_place(&mut f, 0, size, &mut |_| {})?;
    f.set_len(size).unwrap();
    Ok(done)
}

/// Every file reads back the same, and fsck finds nothing wrong.
fn check(path: &std::path::Path, files: &[(String, Vec<u8>)]) -> BfsSuperBlock {
    let mut fs = BfsFilesystem::open(File::open(path).unwrap(), 0).unwrap();
    let report = fs.fsck_bfs().unwrap();
    assert!(report.errors.is_empty(), "{:?}", report.errors);
    let root = fs.root().unwrap();
    let dir = fs
        .list_directory(&root)
        .unwrap()
        .into_iter()
        .find(|e| e.name == "apps");
    let listed = fs.list_directory(&dir.unwrap()).unwrap();
    assert_eq!(listed.len(), files.len());
    for (name, body) in files {
        let e = listed.iter().find(|e| &e.name == name).unwrap();
        assert_eq!(&fs.read_file(e, usize::MAX).unwrap(), body, "{name}");
    }
    fs.superblock().clone()
}

#[test]
fn a_volume_grows_with_its_journal_end_and_files_in_place() {
    for endian in [BfsEndian::Big, BfsEndian::Little] {
        let (tmp, files) = volume(endian);
        let before = check(tmp.path(), &files);
        assert!(resize(tmp.path(), 1024 * MIB).unwrap());
        let after = check(tmp.path(), &files);
        assert_eq!(after.num_blocks, 1024 * 1024);
        assert_eq!(after.num_ags, 128);
        let end =
            |sb: &BfsSuperBlock| sb.log_blocks.to_block(sb.ag_shift) + sb.log_blocks.len as u64;
        assert_eq!(end(&after), end(&before));
        assert_eq!(after.log_blocks.to_block(after.ag_shift), 129);
        assert_eq!(after.used_blocks, before.used_blocks);
        assert_eq!(after.root_dir, before.root_dir);
    }
}

#[test]
fn a_grown_volume_takes_new_files_in_its_new_space() {
    let (tmp, mut files) = volume(BfsEndian::Big);
    resize(tmp.path(), 512 * MIB).unwrap();
    let f = std::fs::OpenOptions::new()
        .read(true)
        .write(true)
        .open(tmp.path())
        .unwrap();
    let mut fs = BfsFilesystem::open(f, 0).unwrap();
    let root = fs.root().unwrap();
    let dir = fs
        .list_directory(&root)
        .unwrap()
        .into_iter()
        .find(|e| e.name == "apps")
        .unwrap();
    // Bigger than the 72 MiB the volume had: it can only land past the old end.
    let body = vec![0x5a; 100 * MIB as usize];
    let mut src = body.as_slice();
    fs.create_file(
        &dir,
        "big",
        &mut src,
        body.len() as u64,
        &CreateFileOptions::default(),
    )
    .unwrap();
    fs.sync_metadata().unwrap();
    drop(fs);
    files.push(("big".into(), body));
    check(tmp.path(), &files);
}

#[test]
fn a_grown_volume_shrinks_back_to_its_last_used_block() {
    let (tmp, files) = volume(BfsEndian::Big);
    let original = check(tmp.path(), &files);
    resize(tmp.path(), 2048 * MIB).unwrap();
    let floor = bfs_shrink_floor(&mut File::open(tmp.path()).unwrap(), 0).unwrap();
    assert!(floor <= 72 * MIB, "{floor}");
    assert!(resize(tmp.path(), 72 * MIB).unwrap());
    let back = check(tmp.path(), &files);
    assert_eq!(back.num_blocks, original.num_blocks);
    assert_eq!(back.log_blocks, original.log_blocks);
    assert!(resize(tmp.path(), floor - 1024 * 64).is_err());
}

#[test]
fn a_grow_past_the_journal_limit_is_refused_and_changes_nothing() {
    let (tmp, files) = volume(BfsEndian::Big);
    let limit = bfs_grow_limit(&mut File::open(tmp.path()).unwrap(), 0).unwrap();
    // 2,058-block journal end, 1,536 kept: 521 groups of 8 MiB.
    assert_eq!(limit, 521 * 8 * MIB);
    let before = std::fs::read(tmp.path()).unwrap();
    let mut f = std::fs::OpenOptions::new()
        .read(true)
        .write(true)
        .open(tmp.path())
        .unwrap();
    assert!(resize_bfs_in_place(&mut f, 0, limit + 8 * MIB, &mut |_| {}).is_err());
    assert_eq!(std::fs::read(tmp.path()).unwrap(), before);
    assert!(resize(tmp.path(), limit).unwrap());
    let sb = check(tmp.path(), &files);
    assert_eq!(sb.log_blocks.len as u64, MIN_LOG_BLOCKS);
}

#[test]
fn a_volume_with_a_live_journal_is_refused() {
    let (tmp, _) = volume(BfsEndian::Big);
    let mut f = std::fs::OpenOptions::new()
        .read(true)
        .write(true)
        .open(tmp.path())
        .unwrap();
    // The blank volume keeps its superblock at byte 512; log_end is at 104.
    f.seek(SeekFrom::Start(512 + 104)).unwrap();
    f.write_all(&7i64.to_be_bytes()).unwrap();
    assert!(resize_bfs_in_place(&mut f, 0, 256 * MIB, &mut |_| {}).is_err());
}

#[test]
fn something_that_is_not_bfs_is_left_alone() {
    let mut c = std::io::Cursor::new(vec![0u8; 4 * MIB as usize]);
    assert!(!resize_bfs_in_place(&mut c, 0, 8 * MIB, &mut |_| {}).unwrap());
}
