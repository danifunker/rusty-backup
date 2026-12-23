//! SIMH magnetic tape images (`.tap`): read.
//!
//! The framing is SIMH's: each record is a 32-bit little-endian length, the data padded to an even length, and
//! the length again. A length of 0 is a tape mark, FFFFFFFEh a gap, FFFFFFFFh the end of the medium. The top four
//! bits are a class: 0 good, 8 read with errors, others private data that isn't on the tape. E11's variant has no
//! padding and is accepted too.
//!
//! What lies between two tape marks is a tape file. Each shows as one file, except that:
//!
//! - a tar archive (its first block has a good checksum) shows as a folder;
//!   What a tar holds that can't be read is still listed: a member after a damaged header (listing picks up at the
//!   next sound one), a hard link whose target is missing, a GNU sparse file (its holes aren't expanded);
//! - ANSI and IBM label groups (80-byte `VOL1`, `HDR1`, `EOF1`, ... records, in ASCII or EBCDIC) aren't listed. They
//!   name the file they precede, and the volume.

use std::io::{Read, Seek, SeekFrom, Write};

use disk_core::entry::FileEntry;
use disk_core::filesystem::{Filesystem, FilesystemError};
use disk_core::unix_common::inode::format_unix_timestamp;

const MARK: u32 = 0;
const GAP: u32 = 0xFFFF_FFFE;
const END: u32 = 0xFFFF_FFFF;
/// Longer than any drive's record; keeps other files from passing as tapes.
const MAX_RECORD: u32 = 1 << 20;
const TAR_BLOCK: u64 = 512;
/// A tar name or link target kept in a block of its own.
const MAX_LONG: u64 = 64 << 10;

fn bad(what: impl std::fmt::Display) -> FilesystemError {
    FilesystemError::InvalidData(format!("tape: {what}"))
}

enum Frame {
    Record { at: u64, len: u64 },
    Skip,
    Mark,
    End,
}

struct Image<R> {
    reader: R,
    start: u64,
    len: u64,
}

impl<R: Read + Seek> Image<R> {
    fn word(&mut self, at: u64) -> Option<u32> {
        let mut b = [0u8; 4];
        self.reader.seek(SeekFrom::Start(self.start + at)).ok()?;
        self.reader.read_exact(&mut b).ok()?;
        Some(u32::from_le_bytes(b))
    }

    /// The frame at `at` and where the next one starts; `None` when the framing is broken.
    fn frame(&mut self, at: u64) -> Option<(Frame, u64)> {
        if at + 4 > self.len {
            return Some((Frame::End, at));
        }
        let word = self.word(at)?;
        match word {
            MARK => return Some((Frame::Mark, at + 4)),
            GAP => return Some((Frame::Skip, at + 4)),
            END => return Some((Frame::End, at)),
            _ => {}
        }
        let len = word & 0x0FFF_FFFF;
        if len > MAX_RECORD {
            return None;
        }
        let len = u64::from(len);
        let padded = at + 4 + len + len % 2;
        let tail = if self.word(padded) == Some(word) {
            padded
        } else if len % 2 == 1 && self.word(padded - 1) == Some(word) {
            padded - 1
        } else {
            return None;
        };
        let frame = match word >> 28 {
            0 | 8 if len > 0 => Frame::Record { at: at + 4, len },
            _ => Frame::Skip,
        };
        Some((frame, tail + 4))
    }
}

/// Whether the bytes at `offset` start with sound tape framing.
pub fn looks_like_simh<R: Read + Seek>(reader: &mut R, offset: u64) -> bool {
    let Ok(end) = reader.seek(SeekFrom::End(0)) else {
        return false;
    };
    let mut image = Image {
        reader: &mut *reader,
        start: offset,
        len: end.saturating_sub(offset),
    };
    let (mut at, mut records) = (0, 0);
    for _ in 0..64 {
        match image.frame(at) {
            Some((Frame::End, _)) => break,
            Some((frame, next)) => {
                records += u32::from(matches!(frame, Frame::Record { .. }));
                at = next;
            }
            // A damaged tape is still one when it starts well.
            None => {
                records = if records < 4 { 0 } else { records };
                break;
            }
        }
        // A blank image would otherwise be a run of tape marks.
        if records == 0 && at >= 16 {
            break;
        }
    }
    let _ = reader.seek(SeekFrom::Start(offset));
    records > 0
}

/// Records of one length, evenly spaced in the image, as a drive writes them.
struct Run {
    at: u64,
    len: u64,
    stride: u64,
    count: u64,
}

/// One tape file: where its records are.
struct TapeFile {
    /// Counted from 1, as `mt fsf` users do from the start of the tape.
    number: u64,
    runs: Vec<Run>,
    size: u64,
    broken: bool,
}

impl TapeFile {
    fn new(number: u64) -> Self {
        TapeFile {
            number,
            runs: Vec::new(),
            size: 0,
            broken: false,
        }
    }

    fn push(&mut self, at: u64, len: u64) {
        self.size += len;
        if let Some(r) = self.runs.last_mut().filter(|r| r.len == len) {
            if r.count == 1 {
                r.stride = at - r.at;
            }
            if at == r.at + r.stride * r.count {
                r.count += 1;
                return;
            }
        }
        self.runs.push(Run {
            at,
            len,
            stride: 0,
            count: 1,
        });
    }

    /// Whether every record could be an 80-byte label.
    fn may_be_labels(&self) -> bool {
        self.size <= 32 * 80 && self.runs.iter().all(|r| r.len == 80)
    }
}

struct Node {
    name: String,
    parent: Option<usize>,
    is_dir: bool,
    file: usize,
    offset: u64,
    size: u64,
    link: Option<String>,
    /// What this is instead of a file: a device, or why it can't be read.
    special: Option<String>,
    /// Mode, owner, group and mtime, from a tar header.
    owner: Option<(u32, u32, u32, u64)>,
}

pub struct SimhTape<R> {
    image: Image<R>,
    files: Vec<TapeFile>,
    nodes: Vec<Node>,
    label: Option<String>,
}

impl<R: Read + Seek> SimhTape<R> {
    pub fn open(mut reader: R, offset: u64) -> Result<Self, FilesystemError> {
        if !looks_like_simh(&mut reader, offset) {
            return Err(FilesystemError::Parse("not a SIMH tape image".into()));
        }
        let len = reader.seek(SeekFrom::End(0))? - offset;
        let mut tape = Self {
            image: Image {
                reader,
                start: offset,
                len,
            },
            files: vec![TapeFile::new(1)],
            nodes: Vec::new(),
            label: None,
        };
        tape.scan();
        tape.list()?;
        Ok(tape)
    }

    fn scan(&mut self) {
        let mut at = 0;
        loop {
            let Some((frame, next)) = self.image.frame(at) else {
                self.files.last_mut().unwrap().broken = true;
                break;
            };
            match frame {
                Frame::Record { at, len } => {
                    self.files.last_mut().unwrap().push(at, len);
                }
                // A run of tape marks takes no memory, only numbers.
                Frame::Mark => {
                    let last = self.files.last_mut().unwrap();
                    let next = last.number + 1;
                    if last.size == 0 {
                        last.number = next;
                    } else {
                        self.files.push(TapeFile::new(next));
                    }
                }
                Frame::Skip => {}
                Frame::End => break,
            }
            at = next;
        }
    }

    fn list(&mut self) -> Result<(), FilesystemError> {
        let mut named = None;
        for n in 0..self.files.len() {
            let file = &self.files[n];
            if file.size == 0 && !file.broken {
                continue;
            }
            let number = file.number;
            if file.may_be_labels() {
                if let Some(labels) = self.labels(n)? {
                    for l in labels {
                        match &l[..4] {
                            "VOL1" => {
                                let id = l[4..10].trim().to_string();
                                self.label = (!id.is_empty()).then_some(id);
                            }
                            "HDR1" => named = Some(l[4..21].trim().replace(['/', '\\'], "_")),
                            _ => {}
                        }
                    }
                    continue;
                }
            }
            let head = self.read(n, 0, 512)?;
            let tar = is_tar(&head);
            let name = named.take().filter(|s| !s.is_empty()).unwrap_or_else(|| {
                let kind = if tar {
                    "tar"
                } else if is_dump(&head) {
                    "dump"
                } else {
                    "bin"
                };
                format!("file-{number}.{kind}")
            });
            let name = self.free_name(None, name);
            let size = self.files[n].size;
            self.nodes.push(Node {
                name,
                parent: None,
                is_dir: tar,
                file: n,
                offset: 0,
                size: if tar { 0 } else { size },
                link: None,
                special: None,
                owner: None,
            });
            if tar {
                self.list_tar(n, self.nodes.len() - 1)?;
            }
        }
        Ok(())
    }

    fn free_name(&self, parent: Option<usize>, name: String) -> String {
        let taken = |s: &str| self.nodes.iter().any(|n| n.parent == parent && n.name == s);
        if !taken(&name) {
            return name;
        }
        (2..)
            .map(|i| format!("{name} ({i})"))
            .find(|s| !taken(s))
            .unwrap()
    }

    /// The records of a label group as text, or `None` when they aren't labels.
    fn labels(&mut self, n: usize) -> Result<Option<Vec<String>>, FilesystemError> {
        let mut out = Vec::new();
        let raw = self.read(n, 0, self.files[n].size)?;
        for l in raw.chunks_exact(80) {
            let text: String = if l[0] >= 0xC1 {
                l.iter().map(|&b| ebcdic(b)).collect()
            } else {
                l.iter()
                    .map(|&b| if b.is_ascii() { b as char } else { '?' })
                    .collect()
            };
            let known = ["VOL", "HDR", "EOF", "EOV", "UVL", "UHL", "UTL"];
            if !known.contains(&&text[..3]) || !text.as_bytes()[3].is_ascii_alphanumeric() {
                return Ok(None);
            }
            out.push(text);
        }
        Ok(Some(out))
    }

    fn list_tar(&mut self, n: usize, top: usize) -> Result<(), FilesystemError> {
        let mut dirs = std::collections::HashMap::new();
        dirs.insert(String::new(), top);
        let mut seen = std::collections::HashMap::new();
        let (mut at, size) = (0, self.files[n].size);
        let (mut long_name, mut long_link) = (None, None);
        let (mut long_size, mut sparse) = (None, false);
        let mut lost = false;
        while at + TAR_BLOCK <= size {
            let h = self.read(n, at, TAR_BLOCK)?;
            if !is_tar(&h) {
                // The archive ends at an empty block.
                if !lost && h.iter().all(|&b| b == 0) {
                    break;
                }
                // One entry for each damaged stretch, then on to the next sound header.
                if !lost {
                    let why = "a damaged header; what it named is lost".to_string();
                    self.nodes.push(Node {
                        name: format!("(damaged at byte {at})"),
                        parent: Some(top),
                        is_dir: false,
                        file: n,
                        offset: at,
                        size: 0,
                        link: None,
                        special: Some(why),
                        owner: None,
                    });
                    (long_name, long_link, long_size, sparse) = (None, None, None, false);
                }
                lost = true;
                at += TAR_BLOCK;
                continue;
            }
            lost = false;
            let kind = h[156];
            let mut len = number(&h[124..136]);
            if !matches!(kind, b'L' | b'K' | b'x' | b'g') {
                len = long_size.take().unwrap_or(len);
            }
            let mut data = at + TAR_BLOCK;
            // An old GNU sparse member's map can go on in blocks of its own.
            let mut more = kind == b'S' && h[482] != 0;
            while more && data + TAR_BLOCK <= size {
                more = self.read(n, data, TAR_BLOCK)?[504] != 0;
                data += TAR_BLOCK;
            }
            let holds_data = !matches!(kind, b'1'..=b'6');
            let stored = if holds_data { len } else { 0 };
            at = data.saturating_add(stored.div_ceil(TAR_BLOCK).saturating_mul(TAR_BLOCK));
            if matches!(kind, b'L' | b'K' | b'x' | b'g') {
                let body = self.read(n, data, len.min(MAX_LONG))?;
                match kind {
                    b'L' => long_name = Some(text(&body)),
                    b'K' => long_link = Some(text(&body)),
                    b'x' => {
                        long_name = pax(&body, "path").or(long_name);
                        long_link = pax(&body, "linkpath").or(long_link);
                        long_size = pax(&body, "size").and_then(|s| s.parse().ok());
                        let real = pax(&body, "GNU.sparse.name");
                        sparse = real.is_some()
                            || pax(&body, "GNU.sparse.size").is_some()
                            || pax(&body, "GNU.sparse.realsize").is_some();
                        long_name = real.or(long_name);
                    }
                    _ => {}
                }
                continue;
            }
            let path = long_name.take().unwrap_or_else(|| {
                let prefix = text(&h[345..500]);
                if &h[257..262] == b"ustar" && h[263] == b'0' && !prefix.is_empty() {
                    format!("{prefix}/{}", text(&h[..100]))
                } else {
                    text(&h[..100])
                }
            });
            let link = long_link.take().unwrap_or_else(|| text(&h[157..257]));
            // Before ustar, a trailing slash was all that marked a directory.
            let is_dir = kind == b'5' || path.ends_with('/');
            let parts: Vec<&str> = path
                .split('/')
                .filter(|p| !matches!(*p, "" | "." | ".."))
                .collect();
            let Some((name, above)) = parts.split_last() else {
                continue;
            };
            let parent = self.folder(&mut dirs, n, top, above);
            let owner = Some((
                number(&h[100..108]) as u32,
                number(&h[108..116]) as u32,
                number(&h[116..124]) as u32,
                number(&h[136..148]),
            ));
            if is_dir {
                let all = self.folder(&mut dirs, n, top, &parts);
                self.nodes[all].owner = owner;
                continue;
            }
            let mut stored = stored;
            let sparse = std::mem::take(&mut sparse) || kind == b'S';
            let mut special = sparse.then(|| "a GNU sparse file, not supported".to_string());
            let link = match kind {
                // A hard link has the data of an earlier entry.
                b'1' => {
                    let to = link.trim_start_matches("./").trim_start_matches('/');
                    if let Some(&(at, len)) = seen.get(to) {
                        (data, stored) = (at, len);
                    } else {
                        special = Some(format!("hard link to {to}, which is not in the archive"));
                    }
                    None
                }
                b'2' => Some(link),
                b'3' | b'4' | b'6' => {
                    let what = match kind {
                        b'3' => "char device",
                        b'4' => "block device",
                        _ => "fifo",
                    };
                    special = Some(what.to_string());
                    None
                }
                _ => None,
            };
            if special.is_none() && link.is_none() {
                seen.insert(parts.join("/"), (data, stored));
            }
            self.nodes.push(Node {
                name: (*name).to_string(),
                parent: Some(parent),
                is_dir: false,
                file: n,
                offset: data,
                size: stored,
                link,
                special,
                owner,
            });
        }
        Ok(())
    }

    fn folder(
        &mut self,
        dirs: &mut std::collections::HashMap<String, usize>,
        n: usize,
        top: usize,
        parts: &[&str],
    ) -> usize {
        let (mut at, mut path) = (top, String::new());
        for part in parts {
            path = format!("{path}/{part}");
            at = match dirs.get(&path) {
                Some(&d) => d,
                None => {
                    self.nodes.push(Node {
                        name: (*part).to_string(),
                        parent: Some(at),
                        is_dir: true,
                        file: n,
                        offset: 0,
                        size: 0,
                        link: None,
                        special: None,
                        owner: None,
                    });
                    dirs.insert(path.clone(), self.nodes.len() - 1);
                    self.nodes.len() - 1
                }
            };
        }
        at
    }

    /// Up to `len` bytes of a tape file, fewer at its end.
    fn read(&mut self, n: usize, at: u64, len: u64) -> Result<Vec<u8>, FilesystemError> {
        let mut out = Vec::new();
        self.copy(n, at, len, &mut out)?;
        Ok(out)
    }

    fn copy(
        &mut self,
        n: usize,
        at: u64,
        len: u64,
        out: &mut dyn Write,
    ) -> Result<u64, FilesystemError> {
        let file = &self.files[n];
        let (mut skip, mut left) = (at, len);
        for run in &file.runs {
            if skip >= run.len * run.count {
                skip -= run.len * run.count;
                continue;
            }
            for i in skip / run.len..run.count {
                if left == 0 {
                    break;
                }
                let inside = skip % run.len;
                let take = (run.len - inside).min(left);
                let from = self.image.start + run.at + i * run.stride + inside;
                self.image.reader.seek(SeekFrom::Start(from))?;
                let done = std::io::copy(&mut (&mut self.image.reader).take(take), out)?;
                if done < take {
                    return Err(bad("the image is cut short"));
                }
                left -= take;
                skip = 0;
            }
            skip = 0;
        }
        Ok(len - left)
    }

    fn copy_node(
        &mut self,
        entry: &FileEntry,
        limit: u64,
        out: &mut dyn Write,
    ) -> Result<u64, FilesystemError> {
        let node = self.nodes.get(entry.location as usize);
        let node = node.ok_or_else(|| bad("no such file"))?;
        if let Some(why) = &node.special {
            return Err(bad(format!("{}: {why}", entry.path)));
        }
        if node.is_dir || node.link.is_some() {
            return Err(bad(format!("{} has no data of its own", entry.path)));
        }
        let (n, at, size) = (node.file, node.offset, node.size);
        let want = size.min(limit);
        let done = self.copy(n, at, want, out)?;
        if done < want || self.files[n].broken && at + done >= self.files[n].size {
            return Err(bad(format!("{} is cut short on the tape", entry.path)));
        }
        Ok(done)
    }
}

/// A tar header has its own checksum, taken with the checksum field as spaces.
fn is_tar(h: &[u8]) -> bool {
    if h.len() < 512 || h[0] == 0 {
        return false;
    }
    let sum: u64 = h.iter().map(|&b| u64::from(b)).sum();
    let own: u64 = h[148..156].iter().map(|&b| u64::from(b)).sum();
    sum - own + 8 * 32 == number(&h[148..156])
}

fn is_dump(h: &[u8]) -> bool {
    let magic = |b: &[u8]| matches!(b, [0, 0, 0xEA, 0x6B | 0x6C] | [0x6B | 0x6C, 0xEA, 0, 0]);
    h.len() >= 28 && magic(&h[24..28])
}

/// An octal field, or GNU tar's base-256 form.
fn number(field: &[u8]) -> u64 {
    if field[0] & 0x80 != 0 {
        return field[1..]
            .iter()
            .fold(0, |n: u64, &b| n.wrapping_shl(8) | u64::from(b));
    }
    field
        .iter()
        .skip_while(|&&b| b == b' ')
        .take_while(|b| (b'0'..=b'7').contains(b))
        .fold(0, |n: u64, &b| n.wrapping_shl(3) | u64::from(b - b'0'))
}

fn text(raw: &[u8]) -> String {
    let end = raw.iter().position(|&b| b == 0).unwrap_or(raw.len());
    String::from_utf8_lossy(&raw[..end]).into_owned()
}

/// One value from a pax header, whose lines are `length key=value`.
fn pax(body: &[u8], key: &str) -> Option<String> {
    let mut rest = body;
    while let Some(space) = rest.iter().position(|&b| b == b' ') {
        let len: usize = std::str::from_utf8(&rest[..space]).ok()?.parse().ok()?;
        let line = rest.get(space + 1..len.checked_sub(1)?)?;
        let line = String::from_utf8_lossy(line);
        if let Some((k, v)) = line.split_once('=') {
            if k == key {
                return Some(v.to_string());
            }
        }
        rest = rest.get(len..)?;
    }
    None
}

/// The EBCDIC characters a label can hold.
fn ebcdic(b: u8) -> char {
    match b {
        0xC1..=0xC9 => (b - 0xC1 + b'A') as char,
        0xD1..=0xD9 => (b - 0xD1 + b'J') as char,
        0xE2..=0xE9 => (b - 0xE2 + b'S') as char,
        0xF0..=0xF9 => (b - 0xF0 + b'0') as char,
        0x40 | 0 => ' ',
        0x4B => '.',
        0x5B => '$',
        0x60 => '-',
        0x61 => '/',
        0x6D => '_',
        0x7B => '#',
        0x7C => '@',
        _ => '?',
    }
}

impl<R: Read + Seek + Send> Filesystem for SimhTape<R> {
    fn root(&mut self) -> Result<FileEntry, FilesystemError> {
        Ok(FileEntry::new_directory("/".into(), "/".into(), u64::MAX))
    }

    fn list_directory(&mut self, entry: &FileEntry) -> Result<Vec<FileEntry>, FilesystemError> {
        let parent = (entry.location != u64::MAX).then_some(entry.location as usize);
        if parent.is_some_and(|p| !self.nodes.get(p).is_some_and(|n| n.is_dir)) {
            return Err(bad(format!("{} is not a directory", entry.path)));
        }
        let base = entry.path.trim_end_matches('/');
        let kids = self.nodes.iter().enumerate();
        let kids = kids.filter(|(_, n)| n.parent == parent);
        let list = kids.map(|(i, n)| {
            let (name, path) = (n.name.clone(), format!("{base}/{}", n.name));
            let mut fe = match &n.link {
                _ if n.is_dir => FileEntry::new_directory(name, path, i as u64),
                Some(to) => FileEntry::new_symlink(name, path, 0, i as u64, to.clone()),
                None if n.special.is_some() => {
                    let why = n.special.clone().unwrap_or_default();
                    FileEntry::new_special(name, path, i as u64, why)
                }
                None => FileEntry::new_file(name, path, n.size, i as u64),
            };
            if let Some((mode, uid, gid, mtime)) = n.owner {
                fe.mode = Some(mode);
                fe.uid = Some(uid);
                fe.gid = Some(gid);
                fe.modified_unix = Some(mtime);
                fe.modified = Some(format_unix_timestamp(mtime as i64));
            }
            fe
        });
        Ok(list.collect())
    }

    fn read_file(
        &mut self,
        entry: &FileEntry,
        max_bytes: usize,
    ) -> Result<Vec<u8>, FilesystemError> {
        let mut out = Vec::new();
        self.copy_node(entry, max_bytes as u64, &mut out)?;
        Ok(out)
    }

    fn write_file_to(
        &mut self,
        entry: &FileEntry,
        writer: &mut dyn Write,
    ) -> Result<u64, FilesystemError> {
        self.copy_node(entry, u64::MAX, writer)
    }

    fn volume_label(&self) -> Option<&str> {
        self.label.as_deref()
    }

    fn fs_type(&self) -> &str {
        "SIMH tape"
    }

    fn total_size(&self) -> u64 {
        self.image.len
    }

    fn used_size(&self) -> u64 {
        self.files.iter().map(|f| f.size).sum()
    }

    fn last_data_byte(&mut self) -> Result<u64, FilesystemError> {
        Ok(self.image.len)
    }
}

#[cfg(test)]
mod tests {
    use super::*;
    use std::io::Cursor;

    fn fixture(name: &str) -> Vec<u8> {
        let path = format!(
            "{}/../../tests/fixtures/tap/{name}.tap.zst",
            env!("CARGO_MANIFEST_DIR")
        );
        zstd::decode_all(&std::fs::read(path).unwrap()[..]).unwrap()
    }

    fn walk(fs: &mut SimhTape<Cursor<Vec<u8>>>) -> Vec<(String, u64, String)> {
        let mut out = Vec::new();
        let mut todo = vec![fs.root().unwrap()];
        while let Some(dir) = todo.pop() {
            for e in fs.list_directory(&dir).unwrap() {
                if e.is_directory() {
                    todo.push(e);
                    continue;
                }
                let head = match &e.symlink_target {
                    Some(t) => format!("-> {t}"),
                    None => {
                        let data = fs.read_file(&e, usize::MAX).unwrap();
                        assert_eq!(data.len() as u64, e.size, "{}", e.path);
                        let line = data.split(|&b| b == b'\n').next().unwrap();
                        String::from_utf8_lossy(line).into_owned()
                    }
                };
                out.push((e.path, e.size, head));
            }
        }
        out.sort();
        out
    }

    fn row(path: &str, size: u64, head: &str) -> (String, u64, String) {
        (path.into(), size, head.into())
    }

    #[test]
    fn a_unix_tape_shows_its_tars_as_folders() {
        let img = fixture("unix");
        assert!(looks_like_simh(&mut Cursor::new(&img), 0));
        let mut fs = SimhTape::open(Cursor::new(img), 0).unwrap();
        let long = "a-long-folder-name-".repeat(6);
        let want = [
            row("/file-1.bin", 1537, "boot line 0"),
            row(&format!("/file-2.tar/{long}/leaf.txt"), 5, "deep"),
            row("/file-2.tar/etc/motd", 6, "hello"),
            row("/file-2.tar/etc/motd.link", 0, "-> motd"),
            row("/file-2.tar/etc/twin", 6, "hello"),
            row("/file-2.tar/usr/big.txt", 30_000, "big line 0"),
            row("/file-4.tar/old.txt", 700, "old line 0"),
        ];
        assert_eq!(walk(&mut fs), want);
        let root = fs.root().unwrap();
        let tar = &fs.list_directory(&root).unwrap()[1];
        let etc = &fs.list_directory(tar).unwrap()[0];
        assert_eq!(etc.name, "etc");
        let motd = &fs.list_directory(etc).unwrap()[0];
        assert_eq!(motd.modified_unix, Some(981_173_106));
        assert_eq!(motd.mode.unwrap() & 0o777, 0o640);
    }

    #[test]
    fn labels_name_the_files_in_either_character_set() {
        for name in ["ansi", "ibm"] {
            let mut fs = SimhTape::open(Cursor::new(fixture(name)), 0).unwrap();
            assert_eq!(fs.volume_label(), Some("RBTAPE"), "{name}");
            let want = [
                row("/README.TXT", 2000, "readme line 0"),
                row("/SOURCE.DAT", 5001, "source line 0"),
            ];
            assert_eq!(walk(&mut fs), want, "{name}");
        }
    }

    /// A tar member's blocks, header first.
    fn member(name: &str, kind: u8, link: &str, data: &[u8]) -> Vec<u8> {
        let mut h = vec![0u8; 512];
        h[..name.len()].copy_from_slice(name.as_bytes());
        h[100..107].copy_from_slice(b"0000644");
        h[124..135].copy_from_slice(format!("{:011o}", data.len()).as_bytes());
        h[156] = kind;
        h[157..157 + link.len()].copy_from_slice(link.as_bytes());
        h[257..263].copy_from_slice(b"ustar\0");
        h[148..156].fill(b' ');
        let sum: u32 = h.iter().map(|&b| u32::from(b)).sum();
        h[148..155].copy_from_slice(format!("{sum:06o}\0").as_bytes());
        h.extend_from_slice(data);
        h.resize(h.len().next_multiple_of(512), 0);
        h
    }

    /// A tape of tar blocks, 10 KiB to a record.
    fn tape(tar: &[u8]) -> Vec<u8> {
        let mut out = Vec::new();
        for r in tar.chunks(10_240) {
            let len = (r.len() as u32).to_le_bytes();
            out.extend([&len[..], r, &len[..]].concat());
        }
        out.extend([0; 4]);
        out
    }

    #[test]
    fn what_a_tar_cannot_give_back_is_listed() {
        let pax = b"22 GNU.sparse.major=1\n29 GNU.sparse.name=holes.img\n";
        assert_eq!(pax.len(), 22 + 29);
        assert_eq!(super::pax(b"99 a=b\n", "c"), None);
        assert_eq!(super::pax(b"8 a=b\n", "c"), None);
        let mut tar = [
            member("first", b'0', "", b"first\n"),
            member("lost", b'0', "", &[b'x'; 700]),
            member("after", b'0', "", b"after\n"),
            member("twin", b'1', "first", b""),
            member("orphan", b'1', "lost", b""),
            member("pipe", b'6', "", b""),
            member("old-sparse", b'S', "", b"packed\n"),
            member("x", b'x', "", pax),
            member("GNUSparseFile.1/holes.img", b'0', "", b"packed\n"),
            member("last", b'0', "", b"last\n"),
            vec![0; 1024],
        ]
        .concat();
        // The second header's name.
        tar[1024] ^= 1;
        let mut fs = SimhTape::open(Cursor::new(tape(&tar)), 0).unwrap();
        let root = fs.root().unwrap();
        let top = fs.list_directory(&root).unwrap().remove(0);
        let list = fs.list_directory(&top).unwrap();
        let names: Vec<&str> = list.iter().map(|e| e.name.as_str()).collect();
        let want = [
            "first",
            "(damaged at byte 1024)",
            "after",
            "twin",
            "orphan",
            "pipe",
            "old-sparse",
            "holes.img",
            "last",
        ];
        assert_eq!(names, want);
        for e in &list {
            let whole = matches!(&e.name[..], "first" | "after" | "twin" | "last");
            assert_eq!(e.special_type.is_none(), whole, "{}", e.name);
            assert_eq!(fs.read_file(e, usize::MAX).is_ok(), whole, "{}", e.name);
        }
        assert_eq!(fs.read_file(&list[3], usize::MAX).unwrap(), b"first\n");
    }

    #[test]
    fn long_runs_of_records_and_marks_stay_small() {
        let mut img = Vec::new();
        for i in 0..1000u32 {
            // Odd lengths are padded, and every hundredth record is shorter.
            let len = if i % 100 == 99 { 51 } else { 101usize };
            let word = (len as u32).to_le_bytes();
            img.extend_from_slice(&word);
            img.extend((0..len).map(|b| (b as u32 + i) as u8));
            img.push(0);
            img.extend_from_slice(&word);
        }
        img.extend([0u8; 4 * 5000]);
        img.extend([4, 0, 0, 0, b'l', b'a', b's', b't', 4, 0, 0, 0]);
        let mut fs = SimhTape::open(Cursor::new(img), 0).unwrap();
        assert_eq!(fs.files.len(), 2);
        assert!(fs.files[0].runs.len() <= 20);
        let mut want = Vec::new();
        for i in 0..1000u32 {
            let len = if i % 100 == 99 { 51 } else { 101 };
            want.extend((0..len).map(|b| (b + i) as u8));
        }
        assert!(fs.read(0, 0, u64::MAX).unwrap() == want);
        assert_eq!(fs.read(0, 10_051, 300).unwrap(), want[10_051..10_351]);
        let root = fs.root().unwrap();
        let list = fs.list_directory(&root).unwrap();
        assert_eq!(list[1].name, "file-5001.bin");
    }

    #[test]
    fn a_cut_tape_keeps_what_is_whole() {
        let mut img = fixture("ansi");
        let len = img.len();
        img.truncate(len - 1000);
        let mut fs = SimhTape::open(Cursor::new(img), 0).unwrap();
        let root = fs.root().unwrap();
        let list = fs.list_directory(&root).unwrap();
        assert!(fs.read_file(&list[0], usize::MAX).is_ok());
        assert!(fs.read_file(&list[1], usize::MAX).is_err());
        assert!(!looks_like_simh(&mut Cursor::new(vec![0u8; 4096]), 0));
    }
}
