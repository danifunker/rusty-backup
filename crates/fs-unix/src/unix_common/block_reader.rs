//! What the read-only block-based drivers share: cached metadata blocks, a streaming file copy that
//! knows about holes, and a `FileEntry` from POSIX attributes.

use std::collections::HashMap;
use std::io::{Read, Seek, SeekFrom, Write};
use std::sync::Arc;

use disk_core::entry::{EntryType, FileEntry};
use disk_core::filesystem::FilesystemError;
use disk_core::unix_common::inode::format_unix_timestamp;

/// Metadata blocks kept before the cache is emptied; bounds it at 64 blocks of any size.
const CACHED: usize = 64;

pub(crate) struct Blocks<R> {
    reader: R,
    base: u64,
    pub size: u64,
    /// Blocks in the volume; anything past this is corruption.
    pub count: u64,
    cache: HashMap<u64, Arc<Vec<u8>>>,
}

impl<R: Read + Seek> Blocks<R> {
    pub fn new(reader: R, base: u64, size: u64, count: u64) -> Self {
        Self {
            reader,
            base,
            size,
            count,
            cache: HashMap::new(),
        }
    }

    /// Read a data block, or the start of one, straight into `buf`.
    pub fn data(&mut self, block: u64, buf: &mut [u8]) -> Result<(), FilesystemError> {
        if block >= self.count {
            return Err(FilesystemError::InvalidData(format!(
                "block {block} is past the end of the volume ({} blocks)",
                self.count
            )));
        }
        self.reader
            .seek(SeekFrom::Start(self.base + block * self.size))?;
        self.reader.read_exact(buf)?;
        Ok(())
    }

    /// Read a metadata block through the cache.
    pub fn meta(&mut self, block: u64) -> Result<Arc<Vec<u8>>, FilesystemError> {
        if let Some(hit) = self.cache.get(&block) {
            return Ok(hit.clone());
        }
        let mut buf = vec![0u8; self.size as usize];
        self.data(block, &mut buf)?;
        if self.cache.len() >= CACHED {
            self.cache.clear();
        }
        let buf = Arc::new(buf);
        self.cache.insert(block, buf.clone());
        Ok(buf)
    }
}

/// Stream `len` bytes, `chunk` at a time. `fill` gets a chunk's index and a zeroed buffer, which it
/// leaves alone for a hole.
pub(crate) fn copy_chunks(
    len: u64,
    chunk: u64,
    out: &mut dyn Write,
    mut fill: impl FnMut(u64, &mut [u8]) -> Result<(), FilesystemError>,
) -> Result<u64, FilesystemError> {
    let mut buf = vec![0u8; chunk as usize];
    let mut done = 0u64;
    while done < len {
        buf.fill(0);
        fill(done / chunk, &mut buf)?;
        let n = (len - done).min(chunk);
        out.write_all(&buf[..n as usize])?;
        done += n;
    }
    Ok(done)
}

/// An inode's attributes, as every POSIX-style driver has them.
pub(crate) struct Posix {
    pub location: u64,
    pub mode: u32,
    pub uid: u32,
    pub gid: u32,
    pub size: u64,
    /// Seconds since 1970; 0 is "not recorded".
    pub mtime: u64,
}

impl Posix {
    pub fn is_dir(&self) -> bool {
        self.mode & 0xF000 == 0x4000
    }

    pub fn is_symlink(&self) -> bool {
        self.mode & 0xF000 == 0xA000
    }

    /// `target` is the link text, for a symlink.
    pub fn entry(self, name: String, parent: &str, target: Option<Vec<u8>>) -> FileEntry {
        let mut special = None;
        let kind = match self.mode & 0xF000 {
            0x4000 => EntryType::Directory,
            0x8000 => EntryType::File,
            0xA000 => EntryType::Symlink,
            other => {
                let what = match other {
                    0x2000 => "char device",
                    0x6000 => "block device",
                    0x1000 => "fifo",
                    0xC000 => "socket",
                    _ => "unknown",
                };
                special = Some(what.to_string());
                EntryType::Special
            }
        };
        let mtime = (self.mtime != 0).then_some(self.mtime);
        let path = format!("{}/{name}", parent.trim_end_matches('/'));
        FileEntry {
            modified: mtime.map(|t| format_unix_timestamp(t as i64)),
            modified_unix: mtime,
            symlink_target: target.map(|t| String::from_utf8_lossy(&t).into_owned()),
            special_type: special,
            mode: Some(self.mode),
            uid: Some(self.uid),
            gid: Some(self.gid),
            ..FileEntry::bare(name, path, kind, self.size, self.location)
        }
    }
}

/// The error for asking a non-directory for its entries, or a directory for its data.
pub(crate) fn wrong_kind(entry: &FileEntry, wanted: &str) -> FilesystemError {
    FilesystemError::InvalidData(format!("{} is not a {wanted}", entry.path))
}

/// The listing's entry for a name whose inode can't be read, so its neighbours still show.
pub(crate) fn unreadable(name: String, parent: &str, location: u64) -> FileEntry {
    let path = format!("{}/{name}", parent.trim_end_matches('/'));
    FileEntry::new_special(name, path, location, "unreadable inode".into())
}

/// Copy exactly `len` bytes from the reader's position; a short copy is an error.
pub(crate) fn copy_exact<R: Read>(
    reader: &mut R,
    len: u64,
    out: &mut dyn Write,
) -> Result<u64, FilesystemError> {
    let done = std::io::copy(&mut reader.take(len), out)?;
    if done != len {
        return Err(FilesystemError::InvalidData(format!(
            "the image ends {} bytes before the file does",
            len - done
        )));
    }
    Ok(done)
}

#[cfg(test)]
pub(crate) mod testing {
    //! Checks for the tree the test VM writes (`tests/fixtures/vm-tree.md`).

    use super::*;
    use disk_core::filesystem::Filesystem;

    pub(crate) fn fixture(path: &str) -> Vec<u8> {
        let path = format!("{}/../../tests/fixtures/{path}", env!("CARGO_MANIFEST_DIR"));
        zstd::decode_all(&std::fs::read(path).unwrap()[..]).unwrap()
    }

    pub(crate) fn find(fs: &mut dyn Filesystem, path: &str) -> FileEntry {
        let mut dir = fs.root().unwrap();
        for part in path.split('/') {
            let found = fs.list_directory(&dir).unwrap();
            dir = found
                .into_iter()
                .find(|e| e.name == part)
                .unwrap_or_else(|| panic!("{path}: no {part}"));
        }
        dir
    }

    /// Everything but `sparse.bin`, whose 4.5 GB are checked block by block by each driver.
    pub(crate) fn check_vm_tree(fs: &mut dyn Filesystem) {
        let mut read = |path: &str| {
            let e = find(fs, path);
            fs.read_file(&e, usize::MAX).unwrap()
        };
        let text: Vec<u8> = (0..5000)
            .flat_map(|i| format!("line {i:07}\n").into_bytes())
            .collect();
        assert_eq!(read("hello.txt"), b"hello ubifs\n");
        assert!(read("sub/text.txt") == text && read("hardlink.txt") == text);
        assert_eq!(read("rand.bin").len(), 12_345);
        let holes = read("holes.bin");
        assert!(holes.len() == 40_004 && holes.ends_with(b"\0tail"));
        assert_eq!(read("sub/deeper/f77"), b"file 77\n");
        assert_eq!(read("sub/many399"), b"entry 399\n");
        assert_eq!(read("sub/renamed8"), b"entry 8\n");
        assert!(read("empty.bin").is_empty() && read("zero.bin") == vec![0u8; 20_480]);

        let sub = find(fs, "sub");
        let names: Vec<String> = fs
            .list_directory(&sub)
            .unwrap()
            .into_iter()
            .map(|e| e.name)
            .collect();
        // 400 files less the one deleted, plus text.txt and deeper.
        assert_eq!(names.len(), 401);
        assert!(!names
            .iter()
            .any(|n| n == "many7" || n == "many8" || n == "."));
        let hello = find(fs, "hello.txt");
        assert_eq!((hello.uid, hello.gid), (Some(100), Some(20)));
        assert_eq!(hello.modified_unix, Some(1_000_000_000));
        assert_eq!(hello.mode.map(|m| m & 0o777), Some(0o755));
        let link = find(fs, "link-to-text");
        assert_eq!(link.symlink_target.as_deref(), Some("sub/text.txt"));
        let null = find(fs, "null");
        assert_eq!(null.special_type.as_deref(), Some("char device"));
        assert_eq!(find(fs, "sparse.bin").size, 4_505_600_013);
        let empty = find(fs, "emptydir");
        assert!(fs.list_directory(&empty).unwrap().is_empty());
    }
}
