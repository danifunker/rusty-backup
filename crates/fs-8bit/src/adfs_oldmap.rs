//! The Acorn ADFS old map (S, M, L and D formats): the free-space map in the first two
//! 256-byte sectors, checked by its sector checksums and a Hugo / Nick root directory.
//! Here rather than in the GPL `fs-adfs` crate so detection can use it under MIT.

use std::io::{Read, Seek, SeekFrom};

use disk_core::filesystem::FilesystemError;

/// Old-map (FileCore "old map", used by S/M/L and D formats) free-space map,
/// stored in the first two 256-byte sectors of the disc.
///
/// - Sector 0: `FreeStart[82]` (3-byte start sectors) · disc-name odd chars ·
///   `OldSize` (3-byte disc size in 256-B sectors) · `Check0`.
/// - Sector 1: `FreeLen[82]` (3-byte fragment lengths) · disc-name even chars ·
///   `OldId` · boot option · `FreeEnd` (3 × fragment count) · `Check1`.
///
/// Free fragments are `(start_sector, length_sectors)` pairs, sorted ascending,
/// adjacent runs merged. Files are **contiguous** (start + length), so there is
/// no fragment chain to walk — unlike the new-map FSM.
#[derive(Debug, Clone)]
pub struct AdfsOldMap {
    /// `(start_sector, length_sectors)` free fragments, in 256-byte-sector units.
    pub free: Vec<(u32, u32)>,
    pub disc_sectors: u32,
    pub disc_id: u16,
    pub boot_option: u8,
    pub disc_name: String,
}

/// Old-map sector checksum: start at 255, then add-with-carry bytes 254..=0.
/// (Byte 255 is the stored checksum and is excluded.)
pub fn old_map_checksum(sec: &[u8]) -> u8 {
    let mut sum: u32 = 255;
    let mut carry: u32 = 0;
    for i in (0..=254usize).rev() {
        sum = sec[i] as u32 + (sum & 0xFF) + carry;
        carry = u32::from(sum > 0xFF);
        sum &= 0xFF;
    }
    (sum & 0xFF) as u8
}

impl AdfsOldMap {
    /// Detect + parse an old-map disc. Returns `Err` when the map checksums
    /// don't verify or the root directory isn't a Hugo/Nick block — i.e. this
    /// is not an old-map ADFS disc.
    pub fn parse<R: Read + Seek>(
        reader: &mut R,
        partition_offset: u64,
    ) -> Result<Self, FilesystemError> {
        reader.seek(SeekFrom::Start(partition_offset))?;
        let mut buf = [0u8; 512];
        reader.read_exact(&mut buf)?;
        let s0 = &buf[0..256];
        let s1 = &buf[256..512];

        if s0[0xFF] != old_map_checksum(s0) || s1[0xFF] != old_map_checksum(s1) {
            return Err(FilesystemError::InvalidData(
                "ADFS old-map checksum mismatch (not a D-format disc)".into(),
            ));
        }

        // Root directory must be a Hugo (or Nick) block at byte 1024.
        reader.seek(SeekFrom::Start(partition_offset + 1024))?;
        let mut root = [0u8; 5];
        reader.read_exact(&mut root)?;
        if !matches!(&root[1..5], b"Hugo" | b"Nick") {
            return Err(FilesystemError::InvalidData(
                "ADFS old-map: no root directory at byte 1024".into(),
            ));
        }

        let free_end = s1[0xFE] as usize; // 3 × fragment count
        let mut free = Vec::new();
        for i in 0..(free_end / 3).min(82) {
            let start = u32::from_le_bytes([s0[i * 3], s0[i * 3 + 1], s0[i * 3 + 2], 0]);
            let len = u32::from_le_bytes([s1[i * 3], s1[i * 3 + 1], s1[i * 3 + 2], 0]);
            free.push((start, len));
        }
        let disc_sectors = u32::from_le_bytes([s0[0xFC], s0[0xFD], s0[0xFE], 0]);
        // Free runs past the disc are dropped and overlapping ones merged, so the allocator
        // can only hand out sectors that exist and are free once.
        let mut free: Vec<(u32, u32)> = free
            .into_iter()
            .filter(|&(st, ln)| ln > 0 && st < disc_sectors)
            .map(|(st, ln)| (st, ln.min(disc_sectors - st)))
            .collect();
        free.sort_by_key(|&(st, _)| st);
        let mut merged: Vec<(u32, u32)> = Vec::new();
        for (st, ln) in free {
            if let Some(last) = merged.last_mut() {
                if st <= last.0 + last.1 {
                    last.1 = last.1.max(st + ln - last.0);
                    continue;
                }
            }
            merged.push((st, ln));
        }
        let free = merged;
        let disc_id = u16::from_le_bytes([s1[0xFB], s1[0xFC]]);
        let boot_option = s1[0xFD];
        // Disc name: 10 chars interleaved — odd-index chars in sector 0
        // (0xF7..0xFC), even-index chars in sector 1 (0xF6..0xFB). Best-effort;
        // the name is cosmetic.
        let mut name = String::new();
        for i in 0..10 {
            let b = if i % 2 == 0 {
                s1[0xF6 + i / 2]
            } else {
                s0[0xF7 + i / 2]
            };
            if (0x20..=0x7E).contains(&b) {
                name.push(b as char);
            }
        }
        let disc_name = name.trim().to_string();

        Ok(Self {
            free,
            disc_sectors,
            disc_id,
            boot_option,
            disc_name,
        })
    }

    /// Total free space in bytes (sum of fragment lengths × 256).
    pub fn free_bytes(&self) -> u64 {
        self.free.iter().map(|&(_, len)| len as u64 * 256).sum()
    }

    /// Allocate `n` contiguous 256-byte sectors (first-fit), returning the start
    /// sector. Files on old-map discs are contiguous, so an allocation is a
    /// single run carved from the head of the first large-enough free fragment.
    pub fn alloc(&mut self, n: u32) -> Option<u32> {
        if n == 0 {
            return None;
        }
        for i in 0..self.free.len() {
            let (start, len) = self.free[i];
            if len >= n {
                if len == n {
                    self.free.remove(i);
                } else {
                    self.free[i] = (start + n, len - n);
                }
                return Some(start);
            }
        }
        None
    }

    /// Return `n` sectors starting at `start` to the free list, coalescing with
    /// any adjacent free runs (the old map keeps fragments sorted + merged).
    pub fn free_run(&mut self, start: u32, n: u32) {
        if n == 0 {
            return;
        }
        self.free.push((start, n));
        self.free.sort_by_key(|&(s, _)| s);
        let mut merged: Vec<(u32, u32)> = Vec::new();
        for &(s, l) in &self.free {
            if let Some(last) = merged.last_mut() {
                if last.0 + last.1 == s {
                    last.1 += l;
                    continue;
                }
            }
            merged.push((s, l));
        }
        self.free = merged;
    }
}

/// True if `partition_offset` begins an old-map (S/M/L/D format) ADFS disc:
/// checksum-valid old free-space map in the first two sectors + a Hugo/Nick root
/// directory at byte 1024. Used by the superfloppy / filesystem detectors, since
/// old-map discs carry no Disc Record for the primary ADFS probe to find.
pub fn detect_old_map_dformat<R: Read + Seek>(reader: &mut R, partition_offset: u64) -> bool {
    AdfsOldMap::parse(reader, partition_offset).is_ok()
}
