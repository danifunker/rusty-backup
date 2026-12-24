//! Read-only engine for small floppy filesystems whose whole catalogue is known after opening.
//!
//! A driver's parser turns the on-disk directory into [`Node`]s, each a list of byte ranges, and
//! [`CatalogFilesystem`] serves them. Only metadata is held; file data is streamed from the ranges.
//! A file whose sector chain is damaged keeps its place in the listing and reports the fault on read.

use std::io::{Read, Seek, SeekFrom, Write};

use disk_core::entry::FileEntry;
use disk_core::filesystem::{Filesystem, FilesystemError};

pub(crate) fn bad(what: impl Into<String>) -> FilesystemError {
    FilesystemError::InvalidData(what.into())
}

/// The volume's bytes, addressed from its start and bounded by its end.
pub(crate) struct Disk<'a, R> {
    reader: &'a mut R,
    base: u64,
    pub len: u64,
}

impl<'a, R: Read + Seek> Disk<'a, R> {
    pub fn new(reader: &'a mut R, base: u64) -> Result<Self, FilesystemError> {
        let len = reader.seek(SeekFrom::End(0))?.saturating_sub(base);
        Ok(Disk { reader, base, len })
    }

    pub fn read(&mut self, at: u64, len: usize) -> Result<Vec<u8>, FilesystemError> {
        if at
            .checked_add(len as u64)
            .map_or(true, |end| end > self.len)
        {
            return Err(bad("a sector address runs past the end of the disk"));
        }
        self.reader.seek(SeekFrom::Start(self.base + at))?;
        let mut buf = vec![0u8; len];
        self.reader.read_exact(&mut buf)?;
        Ok(buf)
    }
}

/// A run of file data; `at` is `None` for a sparse hole.
#[derive(Debug, Clone, Copy)]
pub(crate) struct Run {
    pub at: Option<u64>,
    pub len: u64,
}

/// Add a run, joining it to the previous one when they touch.
pub(crate) fn push_run(runs: &mut Vec<Run>, at: Option<u64>, len: u64) {
    if let Some(last) = runs.last_mut() {
        let joins = match (last.at, at) {
            (Some(a), Some(b)) => a + last.len == b,
            (None, None) => true,
            _ => false,
        };
        if joins {
            last.len += len;
            return;
        }
    }
    runs.push(Run { at, len });
}

#[derive(Debug, Clone, Default)]
pub(crate) struct Node {
    /// Index of the directory this is in; `None` for the root.
    pub parent: Option<usize>,
    pub name: String,
    pub is_dir: bool,
    pub runs: Vec<Run>,
    pub size: u64,
    pub modified: Option<String>,
    pub fault: Option<String>,
}

impl Node {
    /// A file from its parsed data, or a listed-but-unreadable one when the chain was damaged.
    pub fn file(name: String, data: Result<(Vec<Run>, u64), FilesystemError>) -> Self {
        let (runs, size, fault) = match data {
            Ok((runs, size)) => (runs, size, None),
            Err(e) => (Vec::new(), 0, Some(e.to_string())),
        };
        Node {
            name: name.replace('/', "_"),
            runs,
            size,
            fault,
            ..Node::default()
        }
    }
}

#[derive(Debug, Clone, Default)]
pub(crate) struct Catalog {
    pub label: Option<String>,
    pub total: u64,
    pub used: u64,
    pub nodes: Vec<Node>,
    /// File data is stored with every bit flipped.
    pub invert: bool,
}

impl Catalog {
    /// Put each node in its folder, given (folder number, node) pairs and each node's folder number.
    pub fn place(&mut self, folders: &[(u8, usize)], parents: &[u8]) {
        for (at, &parent) in parents.iter().enumerate() {
            let found = folders.iter().find(|f| f.0 == parent && f.1 != at);
            self.nodes[at].parent = found.filter(|_| parent != 0).map(|f| f.1);
        }
        // Folders inside each other would hide what they hold; show such a ring at the top instead.
        for at in 0..self.nodes.len() {
            let (mut up, mut steps) = (self.nodes[at].parent, 0);
            while let Some(p) = up {
                up = self.nodes[p].parent;
                steps += 1;
                if steps > self.nodes.len() {
                    self.nodes[at].parent = None;
                    break;
                }
            }
        }
    }
}

/// Flips every bit on the way through.
struct Inverted<'a>(&'a mut dyn Write);

impl Write for Inverted<'_> {
    fn write(&mut self, buf: &[u8]) -> std::io::Result<usize> {
        let flipped: Vec<u8> = buf.iter().map(|b| !b).collect();
        self.0.write_all(&flipped)?;
        Ok(buf.len())
    }

    fn flush(&mut self) -> std::io::Result<()> {
        self.0.flush()
    }
}

/// Run `parse` as a probe: true when it accepts the volume, with the reader left at `offset`.
pub(crate) fn probe<R: Read + Seek>(
    reader: &mut R,
    offset: u64,
    parse: impl FnOnce(&mut Disk<'_, R>) -> Result<Catalog, FilesystemError>,
) -> bool {
    let ok = Disk::new(reader, offset)
        .and_then(|mut d| parse(&mut d))
        .is_ok();
    let _ = reader.seek(SeekFrom::Start(offset));
    ok
}

/// A mounted read-only volume of one of the catalogue formats.
pub struct CatalogFilesystem<R> {
    reader: R,
    base: u64,
    len: u64,
    kind: &'static str,
    catalog: Catalog,
}

impl<R: Read + Seek> CatalogFilesystem<R> {
    pub(crate) fn open_with(
        mut reader: R,
        base: u64,
        kind: &'static str,
        parse: impl FnOnce(&mut Disk<'_, R>) -> Result<Catalog, FilesystemError>,
    ) -> Result<Self, FilesystemError> {
        let mut disk = Disk::new(&mut reader, base)?;
        let len = disk.len;
        let catalog = parse(&mut disk)?;
        Ok(Self {
            reader,
            base,
            len,
            kind,
            catalog,
        })
    }

    fn copy(
        &mut self,
        entry: &FileEntry,
        limit: u64,
        out: &mut dyn Write,
    ) -> Result<u64, FilesystemError> {
        let node = (entry.location as usize)
            .checked_sub(1)
            .and_then(|i| self.catalog.nodes.get(i))
            .filter(|n| !n.is_dir)
            .ok_or_else(|| bad(format!("{} is not a file", entry.path)))?;
        if let Some(fault) = &node.fault {
            return Err(bad(format!("{}: {fault}", entry.path)));
        }
        let mut left = node.size.min(limit);
        let mut done = 0;
        for run in &node.runs {
            let n = run.len.min(left);
            if n == 0 {
                break;
            }
            let copied = match run.at {
                Some(at) => {
                    self.reader.seek(SeekFrom::Start(self.base + at))?;
                    let mut data = (&mut self.reader).take(n);
                    if self.catalog.invert {
                        std::io::copy(&mut data, &mut Inverted(out))?
                    } else {
                        std::io::copy(&mut data, out)?
                    }
                }
                None => std::io::copy(&mut std::io::repeat(0).take(n), out)?,
            };
            if copied != n {
                return Err(bad(format!("{} ends early: the image is cut", entry.path)));
            }
            left -= n;
            done += n;
        }
        if left > 0 {
            return Err(bad(format!(
                "{} is {left} bytes shorter on the disk than its directory says",
                entry.path
            )));
        }
        Ok(done)
    }
}

impl<R: Read + Seek + Send> Filesystem for CatalogFilesystem<R> {
    fn root(&mut self) -> Result<FileEntry, FilesystemError> {
        Ok(FileEntry::new_directory("/".into(), "/".into(), 0))
    }

    fn list_directory(&mut self, entry: &FileEntry) -> Result<Vec<FileEntry>, FilesystemError> {
        let parent = (entry.location as usize).checked_sub(1);
        let base = entry.path.trim_end_matches('/');
        let nodes = self.catalog.nodes.iter().enumerate();
        let mut out: Vec<FileEntry> = nodes
            .filter(|(_, n)| n.parent == parent)
            .map(|(i, n)| {
                let path = format!("{base}/{}", n.name);
                let mut fe = if n.is_dir {
                    FileEntry::new_directory(n.name.clone(), path, i as u64 + 1)
                } else {
                    FileEntry::new_file(n.name.clone(), path, n.size, i as u64 + 1)
                };
                fe.modified = n.modified.clone();
                fe
            })
            .collect();
        let fault = parent.and_then(|i| self.catalog.nodes.get(i)?.fault.as_ref());
        if let Some(fault) = fault {
            if out.is_empty() {
                return Err(bad(format!("{}: {fault}", entry.path)));
            }
            // What was read before the damage stays, with a line that says more is missing.
            let (name, path) = ("(damaged)", format!("{base}/(damaged)"));
            out.push(FileEntry::new_special(
                name.into(),
                path,
                u64::MAX,
                fault.clone(),
            ));
        }
        Ok(out)
    }

    fn read_file(
        &mut self,
        entry: &FileEntry,
        max_bytes: usize,
    ) -> Result<Vec<u8>, FilesystemError> {
        let mut out = Vec::new();
        self.copy(entry, max_bytes as u64, &mut out)?;
        Ok(out)
    }

    fn write_file_to(
        &mut self,
        entry: &FileEntry,
        writer: &mut dyn Write,
    ) -> Result<u64, FilesystemError> {
        self.copy(entry, u64::MAX, writer)
    }

    fn volume_label(&self) -> Option<&str> {
        self.catalog.label.as_deref()
    }

    fn fs_type(&self) -> &str {
        self.kind
    }

    fn total_size(&self) -> u64 {
        self.catalog.total
    }

    fn used_size(&self) -> u64 {
        self.catalog.used
    }

    /// The whole disk: nothing on these tells a trimmed image apart from a damaged or smaller one.
    fn last_data_byte(&mut self) -> Result<u64, FilesystemError> {
        Ok(self.len)
    }
}

/// `YYYY-MM-DD HH:MM:SS`, or `None` when the parts are no date.
pub(crate) fn date(y: u32, m: u32, d: u32, hour: u32, min: u32, sec: u32) -> Option<String> {
    let ok = (1..=12).contains(&m) && (1..=31).contains(&d) && hour < 24 && min < 60 && sec < 60;
    ok.then(|| format!("{y:04}-{m:02}-{d:02} {hour:02}:{min:02}:{sec:02}"))
}

/// A trimmed name when every byte is printable ASCII and something is left.
pub(crate) fn plain_label(raw: &[u8]) -> Option<String> {
    let end = raw.iter().position(|&b| b == 0).unwrap_or(raw.len());
    let text = &raw[..end];
    let ok = text.iter().all(|b| (0x20..0x7F).contains(b));
    let text = String::from_utf8_lossy(text).trim().to_string();
    (ok && !text.is_empty()).then_some(text)
}

/// `NAME.EXT` from separate space-padded fields.
pub(crate) fn dotted(name: &[u8], ext: &[u8]) -> String {
    let show = |b: &[u8]| -> String {
        let s: String = b.iter().map(|&c| display_char(c)).collect();
        s.trim_end().to_string()
    };
    let (name, ext) = (show(name), show(ext));
    if ext.is_empty() {
        name
    } else {
        format!("{name}.{ext}")
    }
}

/// ASCII as it is, half-width katakana as Unicode, anything else as `_`.
fn display_char(c: u8) -> char {
    match c {
        0x20..=0x7E => c as char,
        0xA1..=0xDF => char::from_u32(0xFF61 + u32::from(c - 0xA1)).unwrap_or('_'),
        _ => '_',
    }
}

#[cfg(test)]
pub(crate) mod testing {
    use super::*;
    use std::io::Cursor;

    /// Every file as (path, contents or error), depth first.
    pub fn files(
        fs: &mut CatalogFilesystem<Cursor<Vec<u8>>>,
    ) -> Vec<(String, Result<Vec<u8>, String>)> {
        let mut out = Vec::new();
        let mut todo = vec![fs.root().unwrap()];
        while let Some(dir) = todo.pop() {
            for e in fs.list_directory(&dir).unwrap() {
                if e.is_directory() {
                    todo.push(e);
                } else {
                    let data = fs.read_file(&e, usize::MAX).map_err(|e| e.to_string());
                    out.push((e.path, data));
                }
            }
        }
        out
    }

    /// `n` bytes of the numbered lines `mk8bit.py` fills files with.
    pub fn text(tag: &str, n: usize) -> Vec<u8> {
        let lines = (0..).flat_map(|i| format!("{tag} line {i}\r").into_bytes());
        lines.take(n).collect()
    }

    /// Check a volume's files, by path, against what they should hold.
    pub fn expect(fs: &mut CatalogFilesystem<Cursor<Vec<u8>>>, want: &[(&str, Vec<u8>)]) {
        let got = files(fs);
        for (path, data) in want {
            let found = got.iter().find(|(p, _)| p == path);
            let (_, bytes) = found.unwrap_or_else(|| panic!("{path} is not listed"));
            let bytes = bytes.as_ref().unwrap_or_else(|e| panic!("{e}"));
            assert_eq!(bytes.len(), data.len(), "{path}");
            assert!(bytes == data, "{path}");
        }
        assert_eq!(got.len(), want.len(), "{got:?}");
    }

    pub fn fixture(name: &str) -> Vec<u8> {
        let root = env!("CARGO_MANIFEST_DIR");
        let raw = std::fs::read(format!("{root}/../../tests/fixtures/{name}")).unwrap();
        zstd::decode_all(&raw[..]).unwrap()
    }
}
