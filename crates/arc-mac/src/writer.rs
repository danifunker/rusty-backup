//! What the archive writers stream from: a fork's bytes, wherever they are.
//!
//! [`crate::stuffit::SitWriter`] and [`crate::mar::MarWriter`] write an archive as they go, so
//! no fork is held whole. A fork is a [`ForkSource`]: something that knows its length and can
//! write its bytes out, more than once if asked (the StuffIt writer measures RLE before it
//! writes). Bytes in memory, a host file and a window of an open archive are sources; a caller
//! with its own reader (a volume's file, say) implements the trait or uses [`FnSource`].

use std::io::Write;
use std::path::PathBuf;

use anyhow::{Context, Result};

use crate::data::ArchiveData;

/// A fork's bytes for a writer: its length, and a way to write them, as often as needed.
pub trait ForkSource {
    /// The fork's length in bytes.
    fn len(&self) -> u64;
    /// Write the whole fork to `out`, returning how many bytes went.
    fn write_to(&mut self, out: &mut dyn Write) -> Result<u64>;
    /// True for an empty fork.
    fn is_empty(&self) -> bool {
        self.len() == 0
    }
}

impl ForkSource for &[u8] {
    fn len(&self) -> u64 {
        <[u8]>::len(self) as u64
    }
    fn write_to(&mut self, out: &mut dyn Write) -> Result<u64> {
        out.write_all(self)?;
        Ok(<[u8]>::len(self) as u64)
    }
}

impl ForkSource for Vec<u8> {
    fn len(&self) -> u64 {
        Vec::len(self) as u64
    }
    fn write_to(&mut self, out: &mut dyn Write) -> Result<u64> {
        out.write_all(self)?;
        Ok(Vec::len(self) as u64)
    }
}

/// A host file's bytes, opened each time they are written.
pub struct PathSource {
    path: PathBuf,
    len: u64,
}

impl PathSource {
    /// The file at `path`, measured now.
    pub fn new(path: PathBuf) -> Result<Self> {
        let len = std::fs::metadata(&path)
            .with_context(|| format!("reading {}", path.display()))?
            .len();
        Ok(PathSource { path, len })
    }
}

impl ForkSource for PathSource {
    fn len(&self) -> u64 {
        self.len
    }
    fn write_to(&mut self, out: &mut dyn Write) -> Result<u64> {
        let mut f = std::fs::File::open(&self.path)
            .with_context(|| format!("reading {}", self.path.display()))?;
        Ok(std::io::copy(&mut f, out)?)
    }
}

impl ForkSource for ArchiveData {
    fn len(&self) -> u64 {
        ArchiveData::len(self)
    }
    fn write_to(&mut self, out: &mut dyn Write) -> Result<u64> {
        Ok(std::io::copy(&mut self.reader(), out)?)
    }
}

/// A fork of `len` bytes written by a closure, for a caller with its own reader.
pub struct FnSource<F: FnMut(&mut dyn Write) -> Result<u64>> {
    pub len: u64,
    pub write: F,
}

impl<F: FnMut(&mut dyn Write) -> Result<u64>> ForkSource for FnSource<F> {
    fn len(&self) -> u64 {
        self.len
    }
    fn write_to(&mut self, out: &mut dyn Write) -> Result<u64> {
        (self.write)(out)
    }
}

/// A file's Finder info for a writer.
#[derive(Debug, Clone, Default)]
pub struct FileMeta {
    /// Mac filename (each format cuts it to its own limit).
    pub name: String,
    pub type_code: [u8; 4],
    pub creator_code: [u8; 4],
    pub finder_flags: u16,
    /// Mac 1904-epoch timestamps (0 is acceptable).
    pub create_date: u32,
    pub mod_date: u32,
}

/// Counts what passes through to `inner`, and checks a source wrote exactly what it said.
pub(crate) struct Counted<W: Write> {
    pub inner: W,
    pub count: u64,
}

impl<W: Write> Write for Counted<W> {
    fn write(&mut self, buf: &[u8]) -> std::io::Result<usize> {
        let n = self.inner.write(buf)?;
        self.count += n as u64;
        Ok(n)
    }
    fn flush(&mut self) -> std::io::Result<()> {
        self.inner.flush()
    }
}

/// The error for a source that wrote other than its stated length.
pub(crate) fn length_changed(name: &str, said: u64, wrote: u64) -> anyhow::Error {
    anyhow::anyhow!("a fork of '{name}' was {said} bytes, but {wrote} were written (it changed?)")
}
