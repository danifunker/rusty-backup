//! Small shims the desktop and the Rust 1.73 vintage builds both call: `io_other` and
//! `repeat_n` re-exported from `disk-core`, a zip entry-name accessor that papers over zip 9
//! versus zip 2.4, and file helpers. Each `#[cfg]`-splits only where the two toolchains differ.

pub use disk_core::{io_other, repeat_n};

/// A zip entry's decoded name. zip 9 decodes it fallibly; the vintage builds' zip 2.4 returns `&str`.
pub trait ZipEntryName {
    /// The entry name, falling back to a lossy decode of the raw bytes when zip 9 cannot decode it.
    fn entry_name(&self) -> String;
}

#[cfg(not(feature = "rust173-polyfill"))]
impl<R: std::io::Read + ?Sized> ZipEntryName for zip::read::ZipFile<'_, R> {
    fn entry_name(&self) -> String {
        match self.name() {
            Ok(n) => n.into_owned(),
            Err(_) => String::from_utf8_lossy(self.name_raw()).into_owned(),
        }
    }
}

#[cfg(feature = "rust173-polyfill")]
impl ZipEntryName for zip::read::ZipFile<'_> {
    fn entry_name(&self) -> String {
        self.name().to_string()
    }
}

/// Up to the first `n` bytes of `path`, for sniffing a header without reading the whole file.
pub fn read_head(path: &std::path::Path, n: usize) -> std::io::Result<Vec<u8>> {
    use std::io::Read;
    let mut buf = Vec::with_capacity(n);
    std::fs::File::open(path)?
        .take(n as u64)
        .read_to_end(&mut buf)?;
    Ok(buf)
}
