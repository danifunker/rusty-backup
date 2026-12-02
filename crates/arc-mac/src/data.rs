//! An archive's bytes: in memory, or an open file read a range at a time (ARC-010).
//!
//! The formats whose directory names every fork by offset (MacZip, MAR) are parsed straight
//! from the file and each fork is read only when it is extracted, so memory is bounded by the
//! largest fork rather than the archive. The others (StuffIt, Compact Pro, BinHex, Tome) are
//! floppy-era small and their parsers walk a byte slice, so they are read whole into memory.

use std::borrow::Cow;
use std::io::{Read, Seek, SeekFrom};
use std::sync::Mutex;

use anyhow::{bail, Context, Result};

use crate::stuffit::{decompress_fork, ForkInfo};

/// Where an archive's bytes come from; fork offsets in its entries are relative to these.
pub enum ArchiveData {
    /// The whole archive (or a decoded wrapper's payload) in memory.
    Mem(Vec<u8>),
    /// An archive file, read a range at a time.
    File {
        file: Mutex<std::fs::File>,
        len: u64,
    },
}

impl std::fmt::Debug for ArchiveData {
    fn fmt(&self, f: &mut std::fmt::Formatter<'_>) -> std::fmt::Result {
        match self {
            ArchiveData::Mem(b) => write!(f, "ArchiveData::Mem({} bytes)", b.len()),
            ArchiveData::File { len, .. } => write!(f, "ArchiveData::File({len} bytes)"),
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
    pub fn file(mut file: std::fs::File) -> Result<Self> {
        let len = file
            .seek(SeekFrom::End(0))
            .context("measuring the archive")?;
        Ok(ArchiveData::File {
            file: Mutex::new(file),
            len,
        })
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

    /// The whole archive when it is in memory, for parsers that walk a slice.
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
            ArchiveData::File { file, .. } => {
                let mut f = file
                    .lock()
                    .map_err(|_| anyhow::anyhow!("the archive file lock was poisoned"))?;
                f.seek(SeekFrom::Start(offset))?;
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
