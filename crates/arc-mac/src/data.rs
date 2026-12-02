//! An archive's bytes: in memory, or an open file read a range at a time (ARC-010).
//!
//! Every parser reads through [`ArchiveBytes`], so an archive opened from a path is never
//! read whole: headers and directories are read where they sit, and each fork's compressed
//! bytes only when it is extracted. Memory is bounded by the largest fork, not the archive.
//! A wrapper's payload (a MacBinary's data fork, the archive inside a `.sea`) is a window of
//! the same file. Only BinHex, a text encoding, is decoded first, into a temp file.

use std::borrow::Cow;
use std::io::{Read, Seek, SeekFrom};
use std::sync::{Arc, Mutex};

use anyhow::{bail, Context, Result};

use crate::stuffit::{decompress_fork, ForkInfo};

/// Where an archive's bytes come from; fork offsets in its entries are relative to these.
pub enum ArchiveData {
    /// The whole archive (or a decoded wrapper's payload) in memory.
    Mem(Vec<u8>),
    /// `len` bytes of a file from `start`, read a range at a time.
    File {
        file: Arc<Mutex<std::fs::File>>,
        start: u64,
        len: u64,
        /// A temp file this data lives in (a decoded BinHex), deleted with the last window on it.
        _temp: Option<Arc<tempfile::TempPath>>,
    },
}

/// Bytes a parser reads at offsets: a slice in memory, or an [`ArchiveData`] that may be a file.
pub trait ArchiveBytes {
    /// The length in bytes.
    fn total(&self) -> u64;
    /// `len` bytes at `offset`, or an error when they run past the end.
    fn bytes_at(&self, offset: u64, len: usize) -> Result<Cow<'_, [u8]>>;
}

impl ArchiveBytes for [u8] {
    fn total(&self) -> u64 {
        self.len() as u64
    }
    fn bytes_at(&self, offset: u64, len: usize) -> Result<Cow<'_, [u8]>> {
        let end = offset
            .checked_add(len as u64)
            .filter(|&e| e <= self.len() as u64);
        match end {
            Some(end) => Ok(Cow::Borrowed(&self[offset as usize..end as usize])),
            None => bail!(
                "archive range {offset}+{len} runs past its end ({} bytes)",
                self.len()
            ),
        }
    }
}

impl ArchiveBytes for Vec<u8> {
    fn total(&self) -> u64 {
        self.len() as u64
    }
    fn bytes_at(&self, offset: u64, len: usize) -> Result<Cow<'_, [u8]>> {
        self.as_slice().bytes_at(offset, len)
    }
}

impl ArchiveBytes for ArchiveData {
    fn total(&self) -> u64 {
        self.len()
    }
    fn bytes_at(&self, offset: u64, len: usize) -> Result<Cow<'_, [u8]>> {
        ArchiveData::bytes_at(self, offset, len)
    }
}

/// The bytes a forward scan reads per call; a window may straddle two reads.
const SCAN_CHUNK: usize = 1 << 20;

/// The offset of the first `width`-byte window in `from..to` that `hit` accepts, read a chunk at a time.
pub(crate) fn find_window<B: ArchiveBytes + ?Sized>(
    src: &B,
    from: u64,
    to: u64,
    width: usize,
    mut hit: impl FnMut(&[u8]) -> bool,
) -> Result<Option<u64>> {
    let to = to.min(src.total());
    let mut pos = from;
    while width > 0 && pos.saturating_add(width as u64) <= to {
        let take = ((to - pos) as usize).min(SCAN_CHUNK + width - 1);
        let buf = src.bytes_at(pos, take)?;
        if let Some(i) = buf.windows(width).position(&mut hit) {
            return Ok(Some(pos + i as u64));
        }
        pos += (take - width + 1) as u64;
    }
    Ok(None)
}

/// Call `f` on every chunk of `src`, in order.
pub(crate) fn for_each_chunk<B: ArchiveBytes + ?Sized>(
    src: &B,
    mut f: impl FnMut(&[u8]),
) -> Result<()> {
    let mut pos = 0u64;
    while pos < src.total() {
        let take = ((src.total() - pos) as usize).min(SCAN_CHUNK);
        f(&src.bytes_at(pos, take)?);
        pos += take as u64;
    }
    Ok(())
}

/// Reads an [`ArchiveData`] front to back; see [`ArchiveData::reader`].
pub struct ArchiveReader<'a> {
    data: &'a ArchiveData,
    pos: u64,
}

impl Read for ArchiveReader<'_> {
    fn read(&mut self, buf: &mut [u8]) -> std::io::Result<usize> {
        let left = self.data.len().saturating_sub(self.pos);
        let n = (buf.len() as u64).min(left).min(SCAN_CHUNK as u64) as usize;
        if n == 0 {
            return Ok(0);
        }
        let got = self
            .data
            .bytes_at(self.pos, n)
            .map_err(|e| disk_core::io_other(e.to_string()))?;
        buf[..n].copy_from_slice(&got);
        self.pos += n as u64;
        Ok(n)
    }
}

impl std::fmt::Debug for ArchiveData {
    fn fmt(&self, f: &mut std::fmt::Formatter<'_>) -> std::fmt::Result {
        match self {
            ArchiveData::Mem(b) => write!(f, "ArchiveData::Mem({} bytes)", b.len()),
            ArchiveData::File { start, len, .. } => {
                write!(f, "ArchiveData::File({len} bytes from {start})")
            }
        }
    }
}

impl From<Vec<u8>> for ArchiveData {
    fn from(bytes: Vec<u8>) -> Self {
        ArchiveData::Mem(bytes)
    }
}

impl ArchiveData {
    /// An open archive file, read on demand.
    pub fn file(file: std::fs::File) -> Result<Self> {
        Self::file_kept(file, None)
    }

    /// An open temp file, deleted when the last [`ArchiveData`] on it is dropped.
    pub fn temp_file(file: std::fs::File, path: tempfile::TempPath) -> Result<Self> {
        Self::file_kept(file, Some(Arc::new(path)))
    }

    fn file_kept(mut file: std::fs::File, temp: Option<Arc<tempfile::TempPath>>) -> Result<Self> {
        let len = file
            .seek(SeekFrom::End(0))
            .context("measuring the archive")?;
        Ok(ArchiveData::File {
            file: Arc::new(Mutex::new(file)),
            start: 0,
            len,
            _temp: temp,
        })
    }

    /// `len` bytes of this from `offset`, as their own archive (a wrapper's payload); a file is not copied.
    pub fn window(self, offset: u64, len: u64) -> Result<Self> {
        if offset
            .checked_add(len)
            .filter(|&e| e <= self.len())
            .is_none()
        {
            bail!(
                "archive window {offset}+{len} runs past its end ({} bytes)",
                self.len()
            );
        }
        Ok(match self {
            ArchiveData::Mem(mut b) => {
                b.truncate((offset + len) as usize);
                b.drain(..offset as usize);
                ArchiveData::Mem(b)
            }
            ArchiveData::File {
                file, start, _temp, ..
            } => ArchiveData::File {
                file,
                start: start + offset,
                len,
                _temp,
            },
        })
    }

    /// `len` bytes of this from `offset` as their own archive, leaving this one as it is.
    pub fn sub(&self, offset: u64, len: u64) -> Result<Self> {
        if offset
            .checked_add(len)
            .filter(|&e| e <= self.len())
            .is_none()
        {
            bail!(
                "archive window {offset}+{len} runs past its end ({} bytes)",
                self.len()
            );
        }
        Ok(match self {
            ArchiveData::Mem(b) => {
                ArchiveData::Mem(b[offset as usize..(offset + len) as usize].to_vec())
            }
            ArchiveData::File {
                file, start, _temp, ..
            } => ArchiveData::File {
                file: file.clone(),
                start: start + offset,
                len,
                _temp: _temp.clone(),
            },
        })
    }

    /// A reader over the whole archive from its start, a chunk at a time.
    pub fn reader(&self) -> ArchiveReader<'_> {
        ArchiveReader { data: self, pos: 0 }
    }

    /// The archive's length in bytes.
    pub fn len(&self) -> u64 {
        match self {
            ArchiveData::Mem(b) => b.len() as u64,
            ArchiveData::File { len, .. } => *len,
        }
    }

    /// True for an empty archive.
    pub fn is_empty(&self) -> bool {
        self.len() == 0
    }

    /// The whole archive when it is in memory.
    pub fn as_slice(&self) -> Option<&[u8]> {
        match self {
            ArchiveData::Mem(b) => Some(b),
            ArchiveData::File { .. } => None,
        }
    }

    /// `len` bytes at `offset`, or an error when they run past the end.
    pub fn bytes_at(&self, offset: u64, len: usize) -> Result<Cow<'_, [u8]>> {
        let end = offset.checked_add(len as u64).filter(|&e| e <= self.len());
        let Some(end) = end else {
            bail!(
                "archive range {offset}+{len} runs past its end ({} bytes)",
                self.len()
            );
        };
        match self {
            ArchiveData::Mem(b) => Ok(Cow::Borrowed(&b[offset as usize..end as usize])),
            ArchiveData::File { file, start, .. } => {
                let mut f = file
                    .lock()
                    .unwrap_or_else(std::sync::PoisonError::into_inner);
                f.seek(SeekFrom::Start(start + offset))?;
                let mut buf = vec![0u8; len];
                f.read_exact(&mut buf)
                    .with_context(|| format!("reading {len} archive bytes at {offset}"))?;
                Ok(Cow::Owned(buf))
            }
        }
    }

    /// Decompress one fork, reading only its own compressed bytes from a file-backed archive.
    pub fn decompress(&self, fork: &ForkInfo) -> Result<Vec<u8>> {
        match self {
            ArchiveData::Mem(b) => decompress_fork(b, fork),
            ArchiveData::File { .. } => {
                let have = self.len();
                let end = fork.offset.saturating_add(fork.compressed_len as u64);
                if end > have {
                    bail!(
                        "fork data extends past end of archive (needs {} compressed bytes at \
                         offset {}, archive holds {have}; the archive is truncated)",
                        fork.compressed_len,
                        fork.offset
                    );
                }
                let comp = self.bytes_at(fork.offset, fork.compressed_len as usize)?;
                let local = ForkInfo {
                    offset: 0,
                    ..fork.clone()
                };
                decompress_fork(&comp, &local)
            }
        }
    }
}
