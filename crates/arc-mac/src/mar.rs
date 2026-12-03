// SPDX-License-Identifier: MIT
//! MAR archive reader + writer (classic Mac, Hampa Hug's `mar` tool).
//!
//! A `.mar` archive stores a **single** Mac item — a file or a folder tree —
//! with both forks, type/creator, Finder flags, and 1904-epoch dates. It is the
//! native format of the `mar` MPW/Mac tool. Layout (all fields big-endian):
//!
//! ```text
//! [128-byte record header] [data block] [rsrc block] [comment block] ...
//! ```
//!
//! Each record header is 128 bytes:
//!   0   u32  magic 'MAR\x80' (0x4d415280)
//!   4   u32  id: 'file' (file) | 'fold' (folder start) | '----' (folder end)
//!   8   pstr name (length byte + up to 63 Mac-Roman bytes, 64 bytes total)
//!   72  u32  data fork size        76  u32  rsrc fork size
//!   80  u32  comment size          84  u32  file flags (bit0 = locked)
//!   88  u32  create date (Mac 1904)  92  u32  mod date
//!   96  16   FInfo/DInfo: type@96 creator@100 finderFlags@104 ...
//!   124 u32  header CRC (over bytes 0..124)
//!
//! A `file` header is followed by its data, resource, and comment blocks (each
//! present only when its size > 0). A block is `[payload][u32 CRC][zero pad]`,
//! padded so `payload + 4 + pad` is a multiple of 128. A `fold` header is
//! followed by its children (more records) terminated by a `----` header.
//!
//! The whole byte stream may be wrapped in LZW (Unix `compress`, magic `1f 9d`)
//! or an LZ4 frame (magic `04 22 4d 18`); an unwrapped archive starts directly
//! with the first record's `MAR\x80`. We read/write the **stored** (unwrapped)
//! form; a compressed archive is detected and reported (not silently mis-read).
//!
//! Both CRCs use a non-reflected CRC-32 with the Castagnoli polynomial
//! 0x1edc6f41 (init 0, no xorout) — `mar`'s own checksum, distinct from the
//! StuffIt/Compact-Pro fork checksums.
//!
//! Clean-room Rust from the format as described by the GPL-2.0 `mar-0.2.0`
//! sources (Hampa Hug); no code is copied. Forks are decoded eagerly into a
//! buffer and exposed through the shared [`StuffItArchive`] model (stored forks,
//! offsets into the returned buffer) so the existing extract / browse / CLI path
//! handles MAR with no special case — exactly like the loose-BinHex synthesis in
//! [`super::extract`].

use anyhow::{bail, Context, Result};

use crate::data::ArchiveData;
use crate::writer::{length_changed, Counted, FileMeta, ForkSource};
use std::io::Write;

use fs_mac::mac_roman::{decode_mac_filename, utf8_to_mac_roman};

use super::stuffit::{ForkCodec, ForkInfo, StuffItArchive, StuffItEntry, StuffItInputNode};

const MAR_MAGIC: u32 = 0x4d41_5280; // 'MAR\x80'
const MAR_FILE: u32 = 0x6669_6c65; // 'file'
const MAR_FOLDER_START: u32 = 0x666f_6c64; // 'fold'
const MAR_FOLDER_END: u32 = 0x2d2d_2d2d; // '----'
const HEADER_LEN: usize = 128;
const NAME_OFF: usize = 8;
const NAME_MAX: usize = 63;

/// LZW (`compress`) wrapper magic.
const LZW_MAGIC: [u8; 2] = [0x1f, 0x9d];
/// LZ4 frame wrapper magic.
const LZ4_MAGIC: [u8; 4] = [0x04, 0x22, 0x4d, 0x18];

// ---------------------------------------------------------------------------
// CRC-32 (poly 0x1edc6f41, MSB-first, init 0) — mar's header + fork checksum.
// ---------------------------------------------------------------------------

const fn build_crc_table() -> [u32; 256] {
    let mut tab = [0u32; 256];
    let mut i = 0;
    while i < 256 {
        let mut reg = (i as u32) << 24;
        let mut j = 0;
        while j < 8 {
            if reg & 0x8000_0000 != 0 {
                reg = (reg << 1) ^ 0x1edc_6f41;
            } else {
                reg <<= 1;
            }
            j += 1;
        }
        tab[i] = reg;
        i += 1;
    }
    tab
}

static CRC_TABLE: [u32; 256] = build_crc_table();

fn mar_crc32(data: &[u8]) -> u32 {
    mar_crc32_update(0, data)
}

/// [`mar_crc32`] continued from `reg` over `data`, for bytes that arrive in chunks.
fn mar_crc32_update(mut reg: u32, data: &[u8]) -> u32 {
    for &b in data {
        let idx = ((reg >> 24) ^ b as u32) & 0xff;
        reg = (reg << 8) ^ CRC_TABLE[idx as usize];
    }
    reg
}

fn u16_be(buf: &[u8], i: usize) -> u16 {
    u16::from_be_bytes([buf[i], buf[i + 1]])
}

fn u32_be(buf: &[u8], i: usize) -> u32 {
    u32::from_be_bytes([buf[i], buf[i + 1], buf[i + 2], buf[i + 3]])
}

/// True if `buf` begins with a valid 128-byte MAR record header (magic + a
/// header CRC that checks out). This is the unwrapped (stored) form.
fn is_mar_header(buf: &[u8]) -> bool {
    buf.len() >= HEADER_LEN
        && u32_be(buf, 0) == MAR_MAGIC
        && mar_crc32(&buf[..124]) == u32_be(buf, 124)
}

/// Detect a stored (unwrapped) MAR archive by its first record header.
/// Compressed wrappers are intentionally **not** reported here — `parse`
/// surfaces them with a clear "not yet supported" message rather than a
/// detection false-positive on the generic LZW/LZ4 magics.
pub fn is_mar(data: &[u8]) -> bool {
    is_mar_header(data)
}

// ---------------------------------------------------------------------------
// Reader
// ---------------------------------------------------------------------------

/// Parse a MAR archive in `data`. Forks are stored [`ForkCodec::Mar`] references into `data`,
/// each checked against its MAR CRC-32 when read (ARC-010).
pub fn parse(data: &ArchiveData) -> Result<StuffItArchive> {
    let head = data.bytes_at(0, data.len().min(HEADER_LEN as u64) as usize)?;
    if !is_mar_header(&head) {
        if head.len() >= 2 && head[..2] == LZW_MAGIC {
            bail!(
                "MAR archive is LZW-compressed (Unix `compress`); only stored MAR is \
                 supported so far. Decompress it first (e.g. `uncompress`) or open it \
                 with the `mar` tool."
            );
        }
        if head.len() >= 4 && head[..4] == LZ4_MAGIC {
            bail!(
                "MAR archive is LZ4-compressed; only stored MAR is supported so far. \
                 Decompress the LZ4 frame first."
            );
        }
        bail!("not a MAR archive (bad magic or header CRC)");
    }

    let mut entries: Vec<StuffItEntry> = Vec::new();
    let mut pos = 0u64;
    parse_record(data, &mut pos, &[], &mut entries).context("parsing MAR archive")?;
    Ok(StuffItArchive {
        entries,
        truncated: None,
        damage: Vec::new(),
    })
}

/// Copy one [`ForkCodec::Mar`] fork out of `archive`, checking its MAR CRC-32.
pub(crate) fn decompress_fork(archive: &[u8], fork: &ForkInfo) -> Result<Vec<u8>> {
    let start = fork.offset as usize;
    let end = start.saturating_add(fork.compressed_len as usize);
    if end > archive.len() {
        bail!("MAR fork runs past the end of the archive");
    }
    let payload = &archive[start..end];
    let got = mar_crc32(payload);
    if got != fork.crc32 {
        bail!(
            "MAR fork CRC mismatch (got {got:#010x}, expected {:#010x})",
            fork.crc32
        );
    }
    Ok(payload.to_vec())
}

/// Parse one record at `*pos` (advancing it past the record and any fork
/// blocks / nested children), appending the entry (and, for folders, its
/// descendants) to `entries`.
fn parse_record(
    data: &ArchiveData,
    pos: &mut u64,
    parent_path: &[String],
    entries: &mut Vec<StuffItEntry>,
) -> Result<()> {
    // Folders recurse: cap the nesting so a crafted archive can't overflow the stack.
    if parent_path.len() > 256 {
        bail!("MAR folders nested more than 256 deep");
    }
    if *pos + HEADER_LEN as u64 > data.len() {
        bail!("truncated MAR record header");
    }
    let hdr = data.bytes_at(*pos, HEADER_LEN)?;
    let hdr: &[u8] = &hdr;
    if !is_mar_header(hdr) {
        bail!("bad MAR record header (magic/CRC)");
    }
    let id = u32_be(hdr, 4);
    *pos += HEADER_LEN as u64;

    let name = read_name(hdr);
    let mut path = parent_path.to_vec();
    path.push(name.clone());

    let create_date = u32_be(hdr, 88);
    let mod_date = u32_be(hdr, 92);
    let type_code = [hdr[96], hdr[97], hdr[98], hdr[99]];
    let creator_code = [hdr[100], hdr[101], hdr[102], hdr[103]];
    let finder_flags = u16_be(hdr, 104);

    match id {
        MAR_FILE => {
            let data_size = u32_be(hdr, 72);
            let rsrc_size = u32_be(hdr, 76);
            let comment_size = u32_be(hdr, 80);
            let data_fork = read_block(data, pos, data_size, "data")?;
            let rsrc_fork = read_block(data, pos, rsrc_size, "resource")?;
            // Skipped: the archive model has nowhere to put a Finder comment.
            let _ = read_block(data, pos, comment_size, "comment")?;
            entries.push(StuffItEntry {
                path,
                name,
                is_dir: false,
                type_code,
                creator_code,
                finder_flags,
                create_date,
                mod_date,
                data: data_fork,
                rsrc: rsrc_fork,
            });
        }
        MAR_FOLDER_START => {
            entries.push(StuffItEntry {
                path: path.clone(),
                name,
                is_dir: true,
                type_code,
                creator_code,
                finder_flags,
                create_date,
                mod_date,
                data: None,
                rsrc: None,
            });
            loop {
                if *pos + HEADER_LEN as u64 > data.len() {
                    bail!("MAR folder is not terminated (missing '----' record)");
                }
                let child = data.bytes_at(*pos, HEADER_LEN)?;
                if !is_mar_header(&child) {
                    bail!("bad MAR record header inside folder");
                }
                if u32_be(&child, 4) == MAR_FOLDER_END {
                    *pos += HEADER_LEN as u64;
                    break;
                }
                parse_record(data, pos, &path, entries)?;
            }
        }
        MAR_FOLDER_END => bail!("unexpected MAR '----' (folder end) record"),
        other => bail!("unknown MAR record id {other:#010x}"),
    }
    Ok(())
}

/// Read the name P-string out of a record header (Mac-Roman → UTF-8).
fn read_name(hdr: &[u8]) -> String {
    let len = (hdr[NAME_OFF] as usize).min(NAME_MAX);
    decode_mac_filename(&hdr[NAME_OFF + 1..NAME_OFF + 1 + len])
}

/// One fork/comment block: `size` payload bytes, a 4-byte big-endian MAR CRC-32, then zero
/// padding to 128 bytes. Advances `*pos` past it; a lazy [`ForkCodec::Mar`] fork, `None` if empty.
fn read_block(
    data: &ArchiveData,
    pos: &mut u64,
    size: u32,
    what: &str,
) -> Result<Option<ForkInfo>> {
    if size == 0 {
        return Ok(None);
    }
    let payload_start = *pos;
    let crc_at = payload_start + size as u64;
    let pad = (128 - ((size as u64 + 4) & 127)) & 127;
    let block_end = crc_at + 4 + pad;
    if block_end > data.len() {
        bail!("MAR {what} block extends past end of archive");
    }
    let want = u32_be(&data.bytes_at(crc_at, 4)?, 0);
    *pos = block_end;
    Ok(Some(ForkInfo {
        method: 0,
        codec: ForkCodec::Mar,
        encrypted: false,
        uncompressed_len: size,
        compressed_len: size,
        crc: 0,
        crc32: want,
        offset: payload_start,
    }))
}

// ---------------------------------------------------------------------------
// Writer (stored)
// ---------------------------------------------------------------------------

/// Build a stored MAR archive. A MAR holds a single root item: with one input
/// node the node becomes the root; with several, they're wrapped in a folder
/// named `root_name`. Forks are stored uncompressed (this tool never writes the
/// optional LZW/LZ4 wrapper). The result round-trips through [`parse`] and is
/// read by the `mar` tool.
pub fn build_archive(root_name: &str, tree: &[StuffItInputNode]) -> Result<Vec<u8>> {
    if tree.is_empty() {
        bail!("cannot build an empty MAR archive");
    }
    let root = (tree.len() > 1).then_some(root_name);
    let mut w = MarWriter::new(Vec::new(), root)?;
    for node in tree {
        write_node(&mut w, node)?;
    }
    w.finish()
}

fn write_node<W: Write>(w: &mut MarWriter<W>, node: &StuffItInputNode) -> Result<()> {
    match node {
        StuffItInputNode::File(f) => w.add_file(
            &FileMeta {
                name: f.name.clone(),
                type_code: f.type_code,
                creator_code: f.creator_code,
                finder_flags: f.finder_flags,
                create_date: f.create_date,
                mod_date: f.mod_date,
            },
            &mut f.data_fork.as_slice(),
            &mut f.resource_fork.as_slice(),
        ),
        StuffItInputNode::Folder {
            name,
            finder_flags,
            create_date,
            mod_date,
            children,
        } => {
            w.start_folder(name, *finder_flags, *create_date, *mod_date)?;
            for child in children {
                write_node(w, child)?;
            }
            w.end_folder()
        }
    }
}

/// Writes a stored MAR archive to `out` as entries arrive, holding no fork whole (ARC-010).
/// A MAR holds one top-level record, so several entries go inside a root folder.
pub struct MarWriter<W: Write> {
    out: W,
    depth: usize,
    root: bool,
    entries: usize,
}

impl<W: Write> MarWriter<W> {
    /// Start an archive; `root` names the folder that holds several top-level entries.
    pub fn new(out: W, root: Option<&str>) -> Result<Self> {
        let mut w = MarWriter {
            out,
            depth: 0,
            root: root.is_some(),
            entries: 0,
        };
        if let Some(name) = root {
            w.folder_header(name, 0, 0, 0)?;
        }
        Ok(w)
    }

    /// Open a folder; entries until the matching [`MarWriter::end_folder`] go inside it.
    pub fn start_folder(
        &mut self,
        name: &str,
        finder_flags: u16,
        create_date: u32,
        mod_date: u32,
    ) -> Result<()> {
        self.folder_header(name, finder_flags, create_date, mod_date)?;
        self.depth += 1;
        self.entries += 1;
        Ok(())
    }

    /// Close the innermost open folder.
    pub fn end_folder(&mut self) -> Result<()> {
        if self.depth == 0 {
            bail!("MAR: end_folder with no folder open");
        }
        self.end_marker()?;
        self.depth -= 1;
        Ok(())
    }

    /// Add one file, streaming its data fork and then its resource fork.
    pub fn add_file(
        &mut self,
        meta: &FileMeta,
        data: &mut dyn ForkSource,
        rsrc: &mut dyn ForkSource,
    ) -> Result<()> {
        let len32 = |n: u64| {
            u32::try_from(n).map_err(|_| {
                anyhow::anyhow!("MAR: a fork of '{}' passes the 4 GiB limit", meta.name)
            })
        };
        let mut hdr = [0u8; HEADER_LEN];
        put_u32(&mut hdr, 0, MAR_MAGIC);
        put_u32(&mut hdr, 4, MAR_FILE);
        write_name(&mut hdr, &meta.name)?;
        put_u32(&mut hdr, 72, len32(data.len())?);
        put_u32(&mut hdr, 76, len32(rsrc.len())?);
        // comment_size (80) and file_flags (84) stay 0.
        put_u32(&mut hdr, 88, meta.create_date);
        put_u32(&mut hdr, 92, meta.mod_date);
        hdr[96..100].copy_from_slice(&meta.type_code);
        hdr[100..104].copy_from_slice(&meta.creator_code);
        put_u16(&mut hdr, 104, meta.finder_flags);
        seal_header(&mut hdr);
        self.out.write_all(&hdr)?;
        self.entries += 1;
        self.block(&meta.name, data)?;
        self.block(&meta.name, rsrc)?;
        // No comment block (size 0 -> omitted, matching the mar encoder).
        Ok(())
    }

    /// Close the root folder, if any, and hand back the output.
    pub fn finish(mut self) -> Result<W> {
        if self.depth != 0 {
            bail!("MAR: {} folder(s) left open", self.depth);
        }
        if self.entries == 0 {
            bail!("cannot build an empty MAR archive");
        }
        if self.root {
            self.end_marker()?;
        }
        self.out.flush()?;
        Ok(self.out)
    }

    fn folder_header(
        &mut self,
        name: &str,
        finder_flags: u16,
        create_date: u32,
        mod_date: u32,
    ) -> Result<()> {
        let mut hdr = [0u8; HEADER_LEN];
        put_u32(&mut hdr, 0, MAR_MAGIC);
        put_u32(&mut hdr, 4, MAR_FOLDER_START);
        write_name(&mut hdr, name)?;
        // sizes (72/76/80) and flags (84) stay 0 for a folder.
        put_u32(&mut hdr, 88, create_date);
        put_u32(&mut hdr, 92, mod_date);
        put_u16(&mut hdr, 104, finder_flags);
        seal_header(&mut hdr);
        self.out.write_all(&hdr)?;
        Ok(())
    }

    fn end_marker(&mut self) -> Result<()> {
        let mut end = [0u8; HEADER_LEN];
        put_u32(&mut end, 0, MAR_MAGIC);
        put_u32(&mut end, 4, MAR_FOLDER_END);
        seal_header(&mut end);
        self.out.write_all(&end)?;
        Ok(())
    }

    /// A fork block: payload, its CRC-32, then zero padding to 128 bytes; nothing when empty.
    fn block(&mut self, name: &str, src: &mut dyn ForkSource) -> Result<()> {
        let len = src.len();
        if len == 0 {
            return Ok(());
        }
        let mut w = MarCrc {
            inner: Counted {
                inner: &mut self.out,
                count: 0,
            },
            reg: 0,
        };
        let fed = src.write_to(&mut w)?;
        if fed != len || w.inner.count != len {
            return Err(length_changed(name, len, fed));
        }
        let crc = w.reg;
        self.out.write_all(&crc.to_be_bytes())?;
        let pad = (128 - ((len + 4) & 127)) & 127;
        self.out.write_all(&vec![0u8; pad as usize])?;
        Ok(())
    }
}

/// Takes MAR's CRC-32 of what passes through to `inner`.
struct MarCrc<W: Write> {
    inner: W,
    reg: u32,
}

impl<W: Write> Write for MarCrc<W> {
    fn write(&mut self, buf: &[u8]) -> std::io::Result<usize> {
        let n = self.inner.write(buf)?;
        self.reg = mar_crc32_update(self.reg, &buf[..n]);
        Ok(n)
    }
    fn flush(&mut self) -> std::io::Result<()> {
        self.inner.flush()
    }
}

/// Stamp a header's CRC-32 over bytes 0..124 into bytes 124..128.
fn seal_header(hdr: &mut [u8; HEADER_LEN]) {
    let crc = mar_crc32(&hdr[..124]);
    put_u32(hdr, 124, crc);
}

/// Write a Mac filename as a Pascal string into a header's name field
/// (offset 8, length byte + up to 63 Mac-Roman bytes).
fn write_name(hdr: &mut [u8; HEADER_LEN], name: &str) -> Result<()> {
    let bytes = utf8_to_mac_roman(name).unwrap_or_else(|_| {
        name.chars()
            .map(|c| if c.is_ascii() { c as u8 } else { b'_' })
            .collect()
    });
    let mut bytes = bytes;
    if bytes.len() > NAME_MAX {
        log::warn!("MAR: name '{name}' cut to {NAME_MAX} Mac characters");
        bytes.truncate(NAME_MAX);
    }
    hdr[NAME_OFF] = bytes.len() as u8;
    hdr[NAME_OFF + 1..NAME_OFF + 1 + bytes.len()].copy_from_slice(&bytes);
    Ok(())
}

fn put_u16(buf: &mut [u8], i: usize, v: u16) {
    buf[i..i + 2].copy_from_slice(&v.to_be_bytes());
}

fn put_u32(buf: &mut [u8], i: usize, v: u32) {
    buf[i..i + 4].copy_from_slice(&v.to_be_bytes());
}

#[cfg(test)]
mod tests {
    use super::*;
    use crate::stuffit::StuffItInput;

    fn file_node(
        name: &str,
        ty: &[u8; 4],
        cr: &[u8; 4],
        data: &[u8],
        rsrc: &[u8],
    ) -> StuffItInputNode {
        StuffItInputNode::File(StuffItInput {
            name: name.to_string(),
            type_code: *ty,
            creator_code: *cr,
            finder_flags: 0,
            create_date: 0xA7E1_1134,
            mod_date: 0xE116_2A21,
            data_fork: data.to_vec(),
            resource_fork: rsrc.to_vec(),
        })
    }

    #[test]
    fn crc32_known_header_passes_roundtrip() {
        // A sealed header's CRC must validate via the reader's check.
        let mut hdr = [0u8; HEADER_LEN];
        put_u32(&mut hdr, 0, MAR_MAGIC);
        put_u32(&mut hdr, 4, MAR_FILE);
        seal_header(&mut hdr);
        assert!(is_mar_header(&hdr));
        // Corrupting any covered byte breaks the header CRC.
        hdr[8] ^= 0x01;
        assert!(!is_mar_header(&hdr));
    }

    #[test]
    fn single_file_roundtrip() {
        let data = vec![0xABu8; 5000]; // multi-block, exercises padding
        let rsrc = b"a resource fork".to_vec();
        let node = file_node("Test File", b"APPL", b"TEST", &data, &rsrc);
        let bytes = build_archive("ignored", &[node]).unwrap();

        assert!(is_mar(&bytes), "writer output is detected as MAR");
        let buf = ArchiveData::Mem(bytes.clone());
        let arc = parse(&buf).unwrap();
        assert_eq!(arc.entries.len(), 1);
        let e = &arc.entries[0];
        assert_eq!(e.name, "Test File");
        assert!(!e.is_dir);
        assert_eq!(&e.type_code, b"APPL");
        assert_eq!(&e.creator_code, b"TEST");
        assert_eq!(e.create_date, 0xA7E1_1134);
        let df = buf.decompress(e.data.as_ref().unwrap()).unwrap();
        assert_eq!(df, data, "data fork round-trips byte-exact");
        let rf = buf.decompress(e.rsrc.as_ref().unwrap()).unwrap();
        assert_eq!(rf, rsrc, "resource fork round-trips byte-exact");
    }

    #[test]
    fn data_only_and_rsrc_only_files() {
        // A file with no resource fork, and one with no data fork.
        let nodes = vec![
            file_node("DataOnly", b"TEXT", b"ttxt", b"hello", &[]),
            file_node("RsrcOnly", b"rsrc", b"RSED", &[], b"only rsrc"),
        ];
        let bytes = build_archive("Holder", &nodes).unwrap();
        let buf = ArchiveData::Mem(bytes.clone());
        let arc = parse(&buf).unwrap();
        // Two files wrapped in the synthetic "Holder" folder.
        assert!(arc.entries.iter().any(|e| e.is_dir && e.name == "Holder"));
        let d = arc.entries.iter().find(|e| e.name == "DataOnly").unwrap();
        assert!(d.data.is_some() && d.rsrc.is_none());
        assert_eq!(buf.decompress(d.data.as_ref().unwrap()).unwrap(), b"hello");
        let r = arc.entries.iter().find(|e| e.name == "RsrcOnly").unwrap();
        assert!(r.data.is_none() && r.rsrc.is_some());
        assert_eq!(
            buf.decompress(r.rsrc.as_ref().unwrap()).unwrap(),
            b"only rsrc"
        );
    }

    #[test]
    fn nested_folder_roundtrip() {
        let inner = StuffItInputNode::Folder {
            name: "Inner".to_string(),
            finder_flags: 0,
            create_date: 0,
            mod_date: 0,
            children: vec![file_node("Leaf", b"TEXT", b"ttxt", b"leaf data", &[])],
        };
        let root = StuffItInputNode::Folder {
            name: "Root".to_string(),
            finder_flags: 0,
            create_date: 0,
            mod_date: 0,
            children: vec![file_node("Top", b"TEXT", b"ttxt", b"top data", &[]), inner],
        };
        let bytes = build_archive("ignored", &[root]).unwrap();
        let _buf = ArchiveData::Mem(bytes.clone());
        let arc = parse(&_buf).unwrap();
        let leaf = arc.entries.iter().find(|e| e.name == "Leaf").unwrap();
        assert_eq!(
            leaf.path,
            vec!["Root", "Inner", "Leaf"],
            "nested path reconstructed"
        );
        let top = arc.entries.iter().find(|e| e.name == "Top").unwrap();
        assert_eq!(top.path, vec!["Root", "Top"]);
    }

    #[test]
    fn rejects_non_mar() {
        assert!(parse(&ArchiveData::Mem(
            b"not a mar at all, definitely not 128 bytes of header....".to_vec()
        ))
        .is_err());
        // LZW/LZ4-wrapped MAR is recognized but reported as unsupported.
        let lzw = parse(&ArchiveData::Mem(vec![0x1f, 0x9d, 0x90, 0x00]))
            .unwrap_err()
            .to_string();
        assert!(lzw.contains("LZW"), "LZW wrapper reported: {lzw}");
        let lz4 = parse(&ArchiveData::Mem(vec![0x04, 0x22, 0x4d, 0x18, 0x00]))
            .unwrap_err()
            .to_string();
        assert!(lz4.contains("LZ4"), "LZ4 wrapper reported: {lz4}");
    }

    /// Validate against a real `.mar` if one is present locally (not committed); reading each
    /// fork checks its MAR CRC-32, so clean reads prove byte-correct decoding.
    #[test]
    fn parse_real_mar_if_present() {
        let path = std::path::Path::new("/Users/dani/Downloads/Bumpaint_1.0.mar");
        let Ok(raw) = std::fs::read(path) else {
            eprintln!("skipping: {} not present", path.display());
            return;
        };
        assert!(is_mar(&raw), "real sample detected as MAR");
        let buf = ArchiveData::Mem(raw.clone());
        let arc = parse(&buf).expect("real MAR parses");
        assert_eq!(arc.entries.len(), 1, "Bumpaint is a single application");
        let e = &arc.entries[0];
        assert_eq!(e.name, "Bumpaint 1.0");
        assert_eq!(&e.type_code, b"APPL");
        assert_eq!(&e.creator_code, b"BUMP");
        let data = e.data.as_ref().expect("APPL has a data fork");
        let rsrc = e.rsrc.as_ref().expect("APPL has a resource fork");
        // 0x0002983a / 0x000143ee from the header.
        assert_eq!(data.uncompressed_len, 170_042);
        assert_eq!(rsrc.uncompressed_len, 82_926);
        assert_eq!(buf.decompress(data).unwrap().len(), 170_042);
        assert_eq!(buf.decompress(rsrc).unwrap().len(), 82_926);
    }
}
