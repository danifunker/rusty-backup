//! The rule every verb that writes a new host file follows: an existing file is replaced only
//! with `--overwrite`, and a disk device is never taken for an image path.

use std::path::Path;

use anyhow::{bail, Result};

/// Refuse `path` when it exists and `overwrite` is off, or when it names a disk device.
pub fn check_new_output(path: &Path, overwrite: bool) -> Result<()> {
    if crate::cli::device_safety::looks_like_device_path(path) {
        bail!(
            "{} is a disk device; this writes an image file (`rb-cli write` puts an image on a disk)",
            path.display()
        );
    }
    if path.exists() && !overwrite {
        bail!(
            "{} already exists; pass --overwrite to replace it",
            path.display()
        );
    }
    Ok(())
}

#[cfg(test)]
mod tests {
    use super::*;

    #[test]
    fn an_existing_file_needs_overwrite_and_a_device_is_refused() {
        let dir = tempfile::tempdir().unwrap();
        let path = dir.path().join("disk.img");
        check_new_output(&path, false).unwrap();
        std::fs::write(&path, b"x").unwrap();
        let err = check_new_output(&path, false).unwrap_err().to_string();
        assert!(err.contains("--overwrite"), "{err}");
        check_new_output(&path, true).unwrap();
        assert!(check_new_output(Path::new("/dev/disk9"), true).is_err());
    }
}
