//! OCFS2, Oracle's shared-disk cluster filesystem in the Linux kernel: read-only.
//!
//! Facts come from the kernel's `fs/ocfs2/ocfs2_fs.h`. Everything is little-endian:
//!
//! - The superblock is an inode-shaped block numbered 2 (`OCFSV2`), so its byte offset depends on the
//!   block size (512 to 4096). It names the root and system directories, and the cluster size.
//! - An inode is a block (`INODE01`) whose number is its address. From C0h it holds one of: the data
//!   itself (flag 1 at 76h), a short symlink's text, or a list of extents.
//! - An extent list is a tree: at depth 0 its records give a file cluster, a length in clusters and the
//!   first block; above that they point at extent blocks (`EXBLK01`) with a list at 30h.
//! - Directories are ext2-style records with 64-bit inode numbers. An indexed directory keeps those too.
//!
//! The journal isn't replayed, so a volume that wasn't unmounted shows what had reached its place.
//! The older OCFS (Red Hat 2.1 era) is a different format.

use std::collections::HashSet;
use std::io::{Read, Seek, SeekFrom, Write};
use std::sync::Arc;

use disk_core::entry::FileEntry;
use disk_core::filesystem::{Filesystem, FilesystemError};

use crate::unix_common::block_reader::{copy_chunks, unreadable, wrong_kind, Blocks, Posix};

const SUPER: &[u8] = b"OCFSV2\0\0";
const INODE: &[u8] = b"INODE01\0";
const EXTENT: &[u8] = b"EXBLK01\0";
const SUPER_BLOCK: u64 = 2;
/// Where an inode's type-specific part starts.
const BODY: usize = 0xC0;
const EXTENT_LIST: usize = 0x30;
const DYN_INLINE: u16 = 0x1;
/// Space reserved for a file but never written.
const UNWRITTEN: u8 = 0x1;
const MAX_DEPTH: u16 = 8;
/// Far past any real directory; a bigger size is damage.
const MAX_DIR: u64 = 1 << 28;
/// Heartbeat-only volumes hold no files, and a resize or feature change can be cut short.
const UNREADABLE: u32 = 0x2 | 0x4;

fn le16(b: &[u8], o: usize) -> u16 {
    u16::from_le_bytes([b[o], b[o + 1]])
}

fn le32(b: &[u8], o: usize) -> u32 {
    u32::from_le_bytes([b[o], b[o + 1], b[o + 2], b[o + 3]])
}

fn le64(b: &[u8], o: usize) -> u64 {
    u64::from(le32(b, o)) | u64::from(le32(b, o + 4)) << 32
}

fn bad(what: impl std::fmt::Display) -> FilesystemError {
    FilesystemError::InvalidData(format!("OCFS2: {what}"))
}

/// The start of the superblock and the block size it was found at.
fn read_super<R: Read + Seek>(reader: &mut R, offset: u64) -> Option<([u8; 512], u32)> {
    for bits in 9..=12 {
        let mut sb = [0u8; 512];
        let at = offset + (SUPER_BLOCK << bits);
        reader.seek(SeekFrom::Start(at)).ok()?;
        reader.read_exact(&mut sb).ok()?;
        let cluster_bits = le32(&sb, BODY + 0x3C);
        let ok = sb.starts_with(SUPER)
            && le32(&sb, BODY + 0x38) == bits
            && (12..=20).contains(&cluster_bits)
            && le64(&sb, BODY + 0x28) > SUPER_BLOCK;
        if ok {
            return Some((sb, bits));
        }
    }
    None
}

/// Whether an OCFS2 superblock is at any of its possible places after `offset`.
pub fn looks_like_ocfs2<R: Read + Seek>(reader: &mut R, offset: u64) -> bool {
    let ok = read_super(reader, offset).is_some();
    let _ = reader.seek(SeekFrom::Start(offset));
    ok
}

/// A run of a file's blocks; `disk` is `None` where nothing was written.
#[derive(Debug, Clone, Copy)]
struct Extent {
    first: u64,
    len: u64,
    disk: Option<u64>,
}

pub struct Ocfs2Filesystem<R> {
    blocks: Blocks<R>,
    /// Blocks per cluster, as a shift.
    cluster_shift: u32,
    root: u64,
    label: Option<String>,
    used: u64,
}

impl<R: Read + Seek> Ocfs2Filesystem<R> {
    pub fn open(mut reader: R, partition_offset: u64) -> Result<Self, FilesystemError> {
        let (sb, bits) = read_super(&mut reader, partition_offset)
            .ok_or_else(|| FilesystemError::Parse("no OCFS2 superblock".into()))?;
        let incompat = le32(&sb, BODY + 0x20);
        if incompat & UNREADABLE != 0 {
            return Err(FilesystemError::Unsupported(format!(
                "OCFS2 volume with incompatible features {incompat:#x} (heartbeat-only or mid-resize)"
            )));
        }
        let cluster_shift = le32(&sb, BODY + 0x3C) - bits;
        let label = &sb[BODY + 0x50..BODY + 0x90];
        let label = &label[..label.iter().position(|&b| b == 0).unwrap_or(label.len())];
        let clusters = u64::from(le32(&sb, 0x14));
        let mut fs = Self {
            blocks: Blocks::new(
                reader,
                partition_offset,
                1 << bits,
                clusters << cluster_shift,
            ),
            cluster_shift,
            root: le64(&sb, BODY + 0x28),
            label: (!label.is_empty()).then(|| String::from_utf8_lossy(label).into_owned()),
            used: clusters << (cluster_shift + bits),
        };
        let root = fs.inode(fs.root)?;
        if !posix(fs.root, &root).is_dir() {
            return Err(bad("the root inode is not a directory"));
        }
        // The cluster bitmap is a system file that counts its own used and total bits.
        // Without it only the free-space figure is lost.
        if let Ok(used) = fs.used_clusters(le64(&sb, BODY + 0x30)) {
            fs.used = used.min(clusters) << (cluster_shift + bits);
        }
        Ok(fs)
    }

    fn used_clusters(&mut self, system: u64) -> Result<u64, FilesystemError> {
        let system = self.inode(system)?;
        let names = self.names(&system)?;
        let bitmap = names.iter().find(|(n, _)| n == "global_bitmap");
        let (_, at) = bitmap.ok_or_else(|| bad("no cluster bitmap"))?;
        Ok(le32(self.inode(*at)?.as_slice(), 0xB8).into())
    }

    fn typed(&mut self, at: u64, magic: &[u8]) -> Result<Arc<Vec<u8>>, FilesystemError> {
        let block = self.blocks.meta(at)?;
        if !block.starts_with(magic) {
            let kind = String::from_utf8_lossy(&magic[..5]);
            return Err(bad(format!("block {at} is not an {kind} block")));
        }
        Ok(block)
    }

    fn inode(&mut self, at: u64) -> Result<Arc<Vec<u8>>, FilesystemError> {
        self.typed(at, INODE)
    }

    /// Add the extents of the list at `list` in `block`, in file order.
    fn extents(
        &mut self,
        block: &[u8],
        list: usize,
        above: Option<u16>,
        seen: &mut HashSet<u64>,
        out: &mut Vec<Extent>,
    ) -> Result<(), FilesystemError> {
        let (depth, used) = (le16(block, list), usize::from(le16(block, list + 4)));
        if above.map_or(depth > MAX_DEPTH, |a| a.checked_sub(1) != Some(depth)) {
            return Err(bad("an extent tree has the wrong depth"));
        }
        let records = block
            .get(list + 16..list + 16 + used * 16)
            .ok_or_else(|| bad("an extent list is longer than its block"))?;
        for r in records.chunks_exact(16) {
            let at = le64(r, 8);
            if depth > 0 {
                // An emptied record keeps its slot with a zero address.
                if at != 0 {
                    if !seen.insert(at) {
                        return Err(bad("an extent tree uses a block twice"));
                    }
                    let child = self.typed(at, EXTENT)?;
                    self.extents(&child, EXTENT_LIST, Some(depth), seen, out)?;
                }
                continue;
            }
            let len = u64::from(le16(r, 4)) << self.cluster_shift;
            if len > 0 {
                out.push(Extent {
                    first: u64::from(le32(r, 0)) << self.cluster_shift,
                    len,
                    disk: (r[7] & UNWRITTEN == 0).then_some(at),
                });
            }
        }
        Ok(())
    }

    fn copy_data(
        &mut self,
        inode: &[u8],
        limit: u64,
        out: &mut dyn Write,
    ) -> Result<u64, FilesystemError> {
        let len = le64(inode, 0x20).min(limit);
        let inline = le16(inode, 0x76) & DYN_INLINE != 0;
        let short_link = posix(0, inode).is_symlink() && le32(inode, 0x14) == 0;
        if inline || short_link {
            // Inline data has its own capacity first; a symlink's text starts right away.
            let from = BODY + if inline { 8 } else { 0 };
            let data = usize::try_from(len)
                .ok()
                .and_then(|n| inode.get(from..from.checked_add(n)?))
                .ok_or_else(|| bad("inline data is longer than its block"))?;
            out.write_all(data)?;
            return Ok(len);
        }
        let mut map = Vec::new();
        self.extents(inode, BODY, None, &mut HashSet::new(), &mut map)?;
        copy_chunks(len, self.blocks.size, out, |index, buf| {
            let next = map.partition_point(|e| e.first <= index);
            let Some(e) = next.checked_sub(1).map(|i| map[i]) else {
                return Ok(());
            };
            match e.disk {
                Some(at) if index < e.first + e.len => {
                    self.blocks.data(at.saturating_add(index - e.first), buf)
                }
                _ => Ok(()),
            }
        })
    }

    /// An inode's attributes and, for a symlink, its text.
    fn child(&mut self, at: u64) -> Result<(Posix, Option<Vec<u8>>), FilesystemError> {
        let inode = self.inode(at)?;
        let attrs = posix(at, &inode);
        let mut text = Vec::new();
        if attrs.is_symlink() {
            self.copy_data(&inode, self.blocks.size, &mut text)?;
        }
        let target = attrs.is_symlink().then_some(text);
        Ok((attrs, target))
    }

    fn names(&mut self, dir: &[u8]) -> Result<Vec<(String, u64)>, FilesystemError> {
        if le64(dir, 0x20) > MAX_DIR {
            return Err(bad("a directory is impossibly big"));
        }
        let mut data = Vec::new();
        self.copy_data(dir, u64::MAX, &mut data)?;
        let mut out = Vec::new();
        // Records never cross a block, and each block ends in a trailer with inode 0.
        for block in data.chunks(self.blocks.size as usize) {
            let mut at = 0;
            while at + 12 <= block.len() {
                let rec_len = usize::from(le16(block, at + 8));
                let name_len = usize::from(block[at + 10]);
                if rec_len < 12 || at + rec_len > block.len() || 12 + name_len > rec_len {
                    return Err(bad("a directory record is damaged"));
                }
                let name = &block[at + 12..at + 12 + name_len];
                if le64(block, at) != 0 && name != b"." && name != b".." {
                    out.push((String::from_utf8_lossy(name).into_owned(), le64(block, at)));
                }
                at += rec_len;
            }
        }
        Ok(out)
    }
}

fn posix(at: u64, inode: &[u8]) -> Posix {
    Posix {
        location: at,
        mode: u32::from(le16(inode, 0x28)),
        uid: le32(inode, 0x18),
        gid: le32(inode, 0x1C),
        size: le64(inode, 0x20),
        mtime: le64(inode, 0x40),
    }
}

impl<R: Read + Seek + Send> Filesystem for Ocfs2Filesystem<R> {
    fn root(&mut self) -> Result<FileEntry, FilesystemError> {
        Ok(FileEntry::new_directory("/".into(), "/".into(), self.root))
    }

    fn list_directory(&mut self, entry: &FileEntry) -> Result<Vec<FileEntry>, FilesystemError> {
        let dir = self.inode(entry.location)?;
        if !posix(0, &dir).is_dir() {
            return Err(wrong_kind(entry, "directory"));
        }
        let mut names = self.names(&dir)?;
        names.sort();
        let mut out = Vec::new();
        for (name, at) in names {
            out.push(match self.child(at) {
                Ok((attrs, target)) => attrs.entry(name, &entry.path, target),
                Err(_) => unreadable(name, &entry.path, at),
            });
        }
        Ok(out)
    }

    fn read_file(
        &mut self,
        entry: &FileEntry,
        max_bytes: usize,
    ) -> Result<Vec<u8>, FilesystemError> {
        let inode = self.inode(entry.location)?;
        let mut out = Vec::new();
        self.copy_data(&inode, max_bytes as u64, &mut out)?;
        Ok(out)
    }

    fn write_file_to(
        &mut self,
        entry: &FileEntry,
        writer: &mut dyn Write,
    ) -> Result<u64, FilesystemError> {
        let inode = self.inode(entry.location)?;
        if posix(0, &inode).is_dir() {
            return Err(wrong_kind(entry, "file"));
        }
        self.copy_data(&inode, u64::MAX, writer)
    }

    fn volume_label(&self) -> Option<&str> {
        self.label.as_deref()
    }

    fn fs_type(&self) -> &str {
        "OCFS2"
    }

    fn total_size(&self) -> u64 {
        self.blocks.count * self.blocks.size
    }

    fn used_size(&self) -> u64 {
        self.used
    }

    fn last_data_byte(&mut self) -> Result<u64, FilesystemError> {
        Ok(self.total_size())
    }
}

#[cfg(test)]
mod tests {
    use super::*;
    use crate::unix_common::block_reader::testing::{find, fixture};
    use std::io::Cursor;

    /// Formatted by ocfs2-tools and filled by the kernel; see the fixture's README.
    fn image() -> Vec<u8> {
        fixture("ocfs2/ocfs2.img.zst")
    }

    #[test]
    fn a_volume_the_kernel_wrote_reads_back() {
        let img = image();
        assert!(looks_like_ocfs2(&mut Cursor::new(&img), 0));
        let mut fs = Ocfs2Filesystem::open(Cursor::new(img), 0).unwrap();
        assert_eq!(fs.volume_label(), Some("RBOCFS2"));
        assert_eq!(fs.total_size(), 64 << 20);
        // `debugfs.ocfs2` counts 4342 used clusters.
        assert_eq!(fs.used_size(), 4342 * 4096);
        let mut read = |path: &str| {
            let e = find(&mut fs, path);
            fs.read_file(&e, usize::MAX).unwrap()
        };
        assert_eq!(read("hello.txt"), b"hello ubifs\n");
        assert_eq!(read("again.txt"), b"hello ubifs\n");
        let text: Vec<u8> = (0..5000)
            .flat_map(|i| format!("line {i:07}\n").into_bytes())
            .collect();
        assert!(read("sub/text.txt") == text);
        // 700 separate runs, more than an inode's own extent list holds.
        let mut holes = vec![0u8; 699 * 8192 + 10];
        for i in 0..700 {
            let line = format!("chunk {i}\n");
            holes[i * 8192..][..line.len()].copy_from_slice(line.as_bytes());
        }
        // Left from the shared tree's file of the same name, which this one was written over.
        holes[40_000..40_004].copy_from_slice(b"tail");
        assert!(read("holes.bin") == holes);
        assert!(read("prealloc") == vec![0u8; 40_960]);
        assert_eq!(read("many/file-number-399"), b"399\n");

        let many = find(&mut fs, "many");
        assert_eq!(fs.list_directory(&many).unwrap().len(), 400);
        let link = find(&mut fs, "longlink");
        assert_eq!(link.symlink_target, Some("long/".repeat(60) + "end"));
        let hello = find(&mut fs, "hello.txt");
        assert_eq!((hello.uid, hello.gid), (Some(5), Some(7)));
        let pipe = find(&mut fs, "pipe");
        assert_eq!(pipe.special_type.as_deref(), Some("fifo"));
    }

    #[test]
    fn a_damaged_inode_does_not_hide_its_neighbours() {
        let mut img = image();
        let mut fs = Ocfs2Filesystem::open(Cursor::new(img.clone()), 0).unwrap();
        let root = fs.root().unwrap();
        let count = fs.list_directory(&root).unwrap().len();
        let at = find(&mut fs, "hello.txt").location as usize;
        img[at * 4096] ^= 1;
        let mut fs = Ocfs2Filesystem::open(Cursor::new(img), 0).unwrap();
        let list = fs.list_directory(&root).unwrap();
        assert_eq!(list.len(), count);
        let hello = list.iter().find(|e| e.name == "hello.txt").unwrap();
        assert_eq!(hello.special_type.as_deref(), Some("unreadable inode"));
    }

    #[test]
    fn a_tree_of_the_wrong_depth_is_an_error() {
        let mut img = image();
        let at = find(
            &mut Ocfs2Filesystem::open(Cursor::new(img.clone()), 0).unwrap(),
            "holes.bin",
        );
        img[at.location as usize * 4096 + BODY] = 2;
        let mut fs = Ocfs2Filesystem::open(Cursor::new(img), 0).unwrap();
        assert!(fs.read_file(&at, usize::MAX).is_err());
    }
}
