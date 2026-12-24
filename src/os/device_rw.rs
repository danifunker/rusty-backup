//! Read-write access to a raw device in whole sectors, for editing a filesystem in place.
//!
//! A raw disk (`/dev/rdiskN`, `\\.\PhysicalDriveN`) refuses any transfer that is not a whole
//! number of sectors, while the filesystem editors write a few bytes at a time. [`DeviceRw`] sits
//! between them: a partial sector is read, changed and written back at once, so nothing is held
//! back that a crash or an unplugged stick could lose.
//!
//! Every transfer names its own offset. On macOS the descriptor is a duplicate of the one the
//! first authorization returned, and duplicates share one kernel offset, so a seek here would
//! move the place another reader of the same disk is at.

use std::io::{self, Read, Seek, SeekFrom, Write};
use std::path::Path;

use anyhow::Result;

use super::DeviceWriteHandle;

const SECTOR: usize = 512;
/// Sector sizes to try, smallest first; the first a device will read is its own.
const SECTORS: [usize; 4] = [SECTOR, 1024, 2048, 4096];
const CHUNK: usize = 64 * 1024;

/// Whether editing `path` goes through [`DeviceRw`]: a disk node, where the OS can open one for
/// writing. Solaris and Windows drive letters keep the plain file open.
pub fn handles(path: &Path) -> bool {
    cfg!(any(target_os = "macos", target_os = "linux", windows))
        && super::is_physical_device(path)
        && super::looks_like_device_path(&super::normalize_device_path(path))
}

/// What is mounted from the disk `path` names, which editing it would unmount.
pub fn mounted_on(path: &Path) -> Vec<String> {
    let path = super::normalize_device_path(path);
    #[cfg(target_os = "linux")]
    return super::linux::mounted_on(&path);
    #[cfg(not(target_os = "linux"))]
    super::enumerate_devices()
        .into_iter()
        .filter(|d| is_on_disk(&path.to_string_lossy(), &d.path.to_string_lossy()))
        .flat_map(|d| d.partitions)
        .filter(|p| !p.mount_point.as_os_str().is_empty())
        .map(|p| p.mount_point.display().to_string())
        .collect()
}

/// A disk that transfers at explicit offsets.
pub trait SectorIo {
    fn read_at(&self, buf: &mut [u8], offset: u64) -> io::Result<usize>;
    fn write_at(&self, buf: &[u8], offset: u64) -> io::Result<usize>;
    fn sync(&self) -> io::Result<()>;
}

impl SectorIo for DeviceWriteHandle {
    fn read_at(&self, buf: &mut [u8], offset: u64) -> io::Result<usize> {
        #[cfg(unix)]
        return std::os::unix::fs::FileExt::read_at(&self.file, buf, offset);
        #[cfg(windows)]
        return std::os::windows::fs::FileExt::seek_read(&self.file, buf, offset);
    }

    fn write_at(&self, buf: &[u8], offset: u64) -> io::Result<usize> {
        #[cfg(unix)]
        return std::os::unix::fs::FileExt::write_at(&self.file, buf, offset);
        #[cfg(windows)]
        return std::os::windows::fs::FileExt::seek_write(&self.file, buf, offset);
    }

    fn sync(&self) -> io::Result<()> {
        super::sync_committed(&self.file)
    }
}

/// A device as a byte-addressed `Read + Write + Seek`; see the module header.
pub struct DeviceRw<D: SectorIo> {
    dev: D,
    pos: u64,
    len: u64,
    buf: Vec<u8>,
    /// The device bytes `buf` holds, as (start, length).
    held: (u64, usize),
    sector: usize,
    /// Largest transfer the device takes; one sector for a USB floppy drive (R19).
    max_io: usize,
    dirty: bool,
}

impl DeviceRw<DeviceWriteHandle> {
    /// Unmount `path`'s volumes and open it for editing, reusing an earlier authorization.
    pub fn open(path: &Path) -> Result<Self> {
        let path = super::normalize_device_path(path);
        // Opening for writing unmounts the disk, which must never happen to the running system.
        let system = super::enumerate_devices().into_iter().find(|d| {
            d.is_system && is_on_disk(&path.to_string_lossy(), &d.path.to_string_lossy())
        });
        if let Some(d) = system {
            anyhow::bail!(
                "{} is the disk this computer runs from; it can be browsed but not edited",
                d.path.display()
            );
        }
        let handle = super::open_target_preserving(&path)?;
        let len = super::get_file_size(&handle.file, &path)?;
        Ok(Self::new(handle, len))
    }
}

/// Whether device `path` is the disk `disk` or one of its partitions (`sda1`, `nvme0n1p2`, `disk6s5`).
fn is_on_disk(path: &str, disk: &str) -> bool {
    let plain = |s: &str| s.replace("/dev/rdisk", "/dev/disk").to_ascii_lowercase();
    let (path, disk) = (plain(path), plain(disk));
    let Some(rest) = path.strip_prefix(&disk) else {
        return false;
    };
    let ends_in_digit = disk.ends_with(|c: char| c.is_ascii_digit());
    match rest.strip_prefix(['p', 's']) {
        Some(n) => n.starts_with(|c: char| c.is_ascii_digit()),
        None => {
            rest.is_empty() || (!ends_in_digit && rest.starts_with(|c: char| c.is_ascii_digit()))
        }
    }
}

impl<D: SectorIo> DeviceRw<D> {
    pub fn new(dev: D, len: u64) -> Self {
        let mut buf = vec![0; CHUNK];
        // A 4K-sector disk refuses a 512-byte read; nothing readable leaves 512 to report its error.
        let sector = SECTORS
            .into_iter()
            .find(|&n| dev.read_at(&mut buf[..n], 0).is_ok());
        Self {
            dev,
            pos: 0,
            len,
            buf,
            sector: sector.unwrap_or(SECTOR),
            held: (0, 0),
            max_io: CHUNK,
            dirty: false,
        }
    }

    /// Fill `buf` with up to `want` bytes from the sector boundary `start`.
    fn load(&mut self, start: u64, want: usize) -> io::Result<()> {
        self.held = (0, 0);
        let want = want.min(self.max_io);
        let got = match self.read_run(start, want) {
            Err(e) if want > self.sector => match self.read_run(start, self.sector) {
                Ok(n) => {
                    self.max_io = self.sector;
                    n
                }
                Err(_) => return Err(e),
            },
            other => other?,
        };
        self.held = (start, got);
        Ok(())
    }

    fn read_run(&mut self, start: u64, want: usize) -> io::Result<usize> {
        let mut got = 0;
        while got < want {
            match self
                .dev
                .read_at(&mut self.buf[got..want], start + got as u64)
            {
                Ok(0) => break,
                Ok(n) => got += n,
                Err(e) if e.kind() == io::ErrorKind::Interrupted => {}
                Err(e) => return Err(e),
            }
            // A run that stops inside a sector can't be continued from there.
            if got % self.sector != 0 {
                break;
            }
        }
        Ok(got)
    }

    fn write_run(&mut self, at: usize, len: usize, start: u64) -> io::Result<()> {
        let mut put = 0;
        while put < len {
            let from = &self.buf[at + put..at + len];
            match self.dev.write_at(from, start + put as u64) {
                Ok(n) if n > 0 && n % self.sector == 0 => put += n,
                Ok(_) => {
                    return Err(io::Error::new(
                        io::ErrorKind::WriteZero,
                        "the device took only part of a sector",
                    ))
                }
                Err(e) if e.kind() == io::ErrorKind::Interrupted => {}
                Err(e) => return Err(e),
            }
        }
        Ok(())
    }

    fn holds(&self, pos: u64) -> bool {
        pos >= self.held.0 && pos - self.held.0 < self.held.1 as u64
    }

    fn check_end(&self) -> io::Result<()> {
        if self.pos >= self.len {
            return Err(io::Error::new(
                io::ErrorKind::WriteZero,
                "write past the end of the device",
            ));
        }
        Ok(())
    }
}

impl<D: SectorIo> Read for DeviceRw<D> {
    fn read(&mut self, out: &mut [u8]) -> io::Result<usize> {
        if out.is_empty() || self.pos >= self.len {
            return Ok(0);
        }
        if !self.holds(self.pos) {
            let within = (self.pos % self.sector as u64) as usize;
            let want = (within + out.len().min(CHUNK)).div_ceil(self.sector) * self.sector;
            let start = self.pos - within as u64;
            let left = (self.len - start).min(CHUNK as u64) as usize;
            self.load(start, want.min(left.div_ceil(self.sector) * self.sector))?;
            if !self.holds(self.pos) {
                return Ok(0);
            }
        }
        let at = (self.pos - self.held.0) as usize;
        let n = (self.held.1 - at).min(out.len());
        out[..n].copy_from_slice(&self.buf[at..at + n]);
        self.pos += n as u64;
        Ok(n)
    }
}

impl<D: SectorIo> Write for DeviceRw<D> {
    fn write(&mut self, data: &[u8]) -> io::Result<usize> {
        if data.is_empty() {
            return Ok(0);
        }
        self.check_end()?;
        let within = (self.pos % self.sector as u64) as usize;
        let start = self.pos - within as u64;
        let whole = data
            .len()
            .min((self.len - self.pos).min(CHUNK as u64) as usize)
            / self.sector;
        if within == 0 && whole > 0 {
            let mut n = (whole * self.sector).min(self.max_io);
            self.held = (0, 0);
            self.buf[..n].copy_from_slice(&data[..n]);
            self.dirty = true;
            if let Err(e) = self.write_run(0, n, start) {
                // The same refusal a USB floppy drive gives a large read (R19).
                if n == self.sector || self.write_run(0, self.sector, start).is_err() {
                    return Err(e);
                }
                self.max_io = self.sector;
                n = self.sector;
            }
            self.held = (start, n);
            self.pos += n as u64;
            return Ok(n);
        }
        if !self.holds(start) {
            self.load(start, self.sector)?;
        }
        let at = if self.holds(start) {
            (start - self.held.0) as usize
        } else {
            self.held.1
        };
        if self.held.1 < at + self.sector {
            self.held = (0, 0);
            return Err(io::Error::new(
                io::ErrorKind::UnexpectedEof,
                "could not read the whole sector to change part of it",
            ));
        }
        let n = data.len().min(self.sector - within);
        self.buf[at + within..at + within + n].copy_from_slice(&data[..n]);
        self.dirty = true;
        if let Err(e) = self.write_run(at, self.sector, start) {
            self.held = (0, 0);
            return Err(e);
        }
        self.pos += n as u64;
        Ok(n)
    }

    fn flush(&mut self) -> io::Result<()> {
        if self.dirty {
            self.dev.sync()?;
            self.dirty = false;
        }
        Ok(())
    }
}

impl<D: SectorIo> Seek for DeviceRw<D> {
    fn seek(&mut self, to: SeekFrom) -> io::Result<u64> {
        let next = match to {
            SeekFrom::Start(n) => Some(n),
            SeekFrom::End(d) => self.len.checked_add_signed(d),
            SeekFrom::Current(d) => self.pos.checked_add_signed(d),
        };
        self.pos =
            next.ok_or_else(|| io::Error::new(io::ErrorKind::InvalidInput, "seek out of range"))?;
        Ok(self.pos)
    }
}

#[cfg(test)]
mod tests {
    use super::*;
    use std::sync::{Arc, Mutex};

    /// A disk that, like a raw device, refuses a transfer that is not whole sectors.
    #[derive(Clone)]
    struct RawDisk {
        bytes: Arc<Mutex<Vec<u8>>>,
        max_io: usize,
        sector: usize,
    }

    impl RawDisk {
        fn new(bytes: Vec<u8>, max_io: usize) -> Self {
            Self {
                bytes: Arc::new(Mutex::new(bytes)),
                max_io,
                sector: SECTOR,
            }
        }

        fn check(&self, len: usize, offset: u64) -> io::Result<()> {
            if len % self.sector != 0 || offset % self.sector as u64 != 0 || len > self.max_io {
                return Err(io::Error::new(io::ErrorKind::InvalidInput, "EINVAL"));
            }
            Ok(())
        }
    }

    impl SectorIo for RawDisk {
        fn read_at(&self, buf: &mut [u8], offset: u64) -> io::Result<usize> {
            self.check(buf.len(), offset)?;
            let all = self.bytes.lock().unwrap();
            let from = &all[(offset as usize).min(all.len())..];
            let n = from.len().min(buf.len());
            buf[..n].copy_from_slice(&from[..n]);
            Ok(n)
        }

        fn write_at(&self, buf: &[u8], offset: u64) -> io::Result<usize> {
            self.check(buf.len(), offset)?;
            let at = offset as usize;
            self.bytes.lock().unwrap()[at..at + buf.len()].copy_from_slice(buf);
            Ok(buf.len())
        }

        fn sync(&self) -> io::Result<()> {
            Ok(())
        }
    }

    /// Random reads, writes and seeks match a plain in-memory file at every step.
    #[test]
    fn unaligned_access_matches_a_plain_file() {
        for (max_io, sector) in [
            (CHUNK, SECTOR),
            (SECTOR, SECTOR),
            (CHUNK, 4096),
            (4096, 4096),
        ] {
            let size = 304 * SECTOR;
            let start: Vec<u8> = (0..size).map(|i| (i * 7 / 3) as u8).collect();
            let mut disk = RawDisk::new(start.clone(), max_io);
            disk.sector = sector;
            let mut dev = DeviceRw::new(disk.clone(), size as u64);
            let mut plain = io::Cursor::new(start);
            let mut seed = 0x2545_F491_4F6C_DD1Du64;
            let mut next = |below: usize| {
                seed ^= seed << 13;
                seed ^= seed >> 7;
                seed ^= seed << 17;
                (seed % below as u64) as usize
            };
            for round in 0..3000 {
                let len = 1 + if next(4) == 0 {
                    next(90_000)
                } else {
                    next(700)
                };
                let at = next(size - len) as u64;
                dev.seek(SeekFrom::Start(at)).unwrap();
                plain.seek(SeekFrom::Start(at)).unwrap();
                if next(2) == 0 {
                    let data = vec![round as u8; len];
                    dev.write_all(&data).unwrap();
                    plain.write_all(&data).unwrap();
                } else {
                    let (mut a, mut b) = (vec![0; len], vec![0; len]);
                    dev.read_exact(&mut a).unwrap();
                    plain.read_exact(&mut b).unwrap();
                    assert!(a == b, "round {round}: {len} bytes at {at}");
                }
            }
            assert!(*disk.bytes.lock().unwrap() == *plain.get_ref());
        }
    }

    #[test]
    fn partitions_belong_to_their_own_disk_only() {
        for (path, disk, on) in [
            ("/dev/sda", "/dev/sda", true),
            ("/dev/sda1", "/dev/sda", true),
            ("/dev/sdaa1", "/dev/sda", false),
            ("/dev/nvme0n1p2", "/dev/nvme0n1", true),
            ("/dev/nvme0n10", "/dev/nvme0n1", false),
            ("/dev/rdisk1s5", "/dev/disk1", true),
            ("/dev/disk10", "/dev/disk1", false),
            (r"\\.\PhysicalDrive0", r"\\.\PHYSICALDRIVE0", true),
            (r"\\.\PhysicalDrive10", r"\\.\PhysicalDrive1", false),
        ] {
            assert_eq!(is_on_disk(path, disk), on, "{path} on {disk}");
        }
    }

    #[test]
    fn the_end_of_the_device_is_a_hard_stop() {
        let disk = RawDisk::new(vec![1; 4 * SECTOR], CHUNK);
        let mut dev = DeviceRw::new(disk.clone(), 4 * SECTOR as u64);
        assert_eq!(dev.seek(SeekFrom::End(-3)).unwrap(), 4 * SECTOR as u64 - 3);
        assert!(dev.write_all(&[9; 8]).is_err());
        dev.seek(SeekFrom::Start(0)).unwrap();
        let mut all = Vec::new();
        dev.read_to_end(&mut all).unwrap();
        assert_eq!(all.len(), 4 * SECTOR);
        assert_eq!(all[4 * SECTOR - 4..], [1, 9, 9, 9]);
    }

    /// An editor working on a sector-only disk leaves what it leaves in an image file.
    #[test]
    fn a_filesystem_edits_in_place_on_a_raw_disk() {
        use disk_core::filesystem::CreateFileOptions;
        let image = fs_pc::fat::create_blank_fat(16 << 20, Some("USB")).unwrap();
        let disk = RawDisk::new(image.clone(), CHUNK);
        let dev = DeviceRw::new(disk.clone(), image.len() as u64);
        let mut fs = crate::fs::open_editable_filesystem(dev, 0, 0, None).unwrap();
        let root = fs.root().unwrap();
        let body = vec![0x5a; 70_001];
        let opts = CreateFileOptions::default();
        fs.create_file(&root, "NEW.BIN", &mut &body[..], body.len() as u64, &opts)
            .unwrap();
        fs.sync_metadata().unwrap();
        drop(fs);
        let after = io::Cursor::new(disk.bytes.lock().unwrap().clone());
        let mut fs = crate::fs::open_filesystem(after, 0, 0, None).unwrap();
        let root = fs.root().unwrap();
        let file = fs.list_directory(&root).unwrap().remove(0);
        assert_eq!(file.name, "NEW.BIN");
        assert!(fs.read_file(&file, usize::MAX).unwrap() == body);
    }
}
