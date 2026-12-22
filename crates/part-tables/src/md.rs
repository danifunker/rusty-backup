//! Linux software RAID (`md`, `mdadm`): one member disk or partition.
//!
//! Superblock formats, from the kernel's `md_p.h`:
//!
//! - 1.x, little-endian, 256 bytes plus 2 per device: magic, major version 1, array UUID and name, level, layout,
//!   chunk, devices, then this member's data offset and size in sectors, its own offset, its number and a
//!   checksum. A table of roles follows (FFFFh spare, FFFEh faulty). 1.1 is at the start of the member, 1.2
//!   4 KB in, 1.0 at least 8 KB from the end, on a 4 KB boundary.
//! - 0.90, in the byte order of the machine, in the last 64 KB-aligned 64 KB: the same facts as 32-bit words. The
//!   data starts at 0.
//!
//! A mirror (RAID-1, or RAID-10 with as many near copies as devices) has the whole volume on every member, so
//! one is enough to read it. Any other level needs the other members.

use std::io::{Read, Seek, SeekFrom};

const MAGIC: u32 = 0xA92B_4EFC;
const SECTOR: u64 = 512;
const SPARE: u16 = 0xFFFF;
const FAULTY: u16 = 0xFFFE;

#[derive(Debug, Clone, PartialEq, Eq)]
pub struct MdMember {
    /// Superblock version, as `mdadm -E` prints it.
    pub version: &'static str,
    pub level: i32,
    /// The array's name, without the host it was made on.
    pub name: String,
    pub devices: u32,
    /// This member's place in the array; `None` for a spare or a failed one.
    pub role: Option<u32>,
    /// Where the data starts, in bytes from the start of the member.
    pub data_offset: u64,
    /// The array's bytes on this member.
    pub data_size: u64,
    /// Every member holds the whole volume.
    pub mirror: bool,
    /// The member was still being rebuilt.
    pub rebuilding: bool,
}

impl MdMember {
    pub fn level_name(&self) -> String {
        match self.level {
            -1 => "linear".into(),
            -4 => "multipath".into(),
            n => format!("RAID-{n}"),
        }
    }

    /// Why this member alone can't be read, or `None` when it can.
    pub fn unreadable(&self) -> Option<String> {
        let what = format!("Linux {} array \"{}\"", self.level_name(), self.name);
        let Some(role) = self.role else {
            return Some(format!("this is a spare or failed disk of the {what}"));
        };
        if !self.mirror && self.devices != 1 {
            return Some(format!(
                "this is disk {} of {} of the {what}; all of them are needed to read it",
                role + 1,
                self.devices
            ));
        }
        self.rebuilding
            .then(|| format!("this disk of the {what} was still being rebuilt"))
    }
}

fn read_at<R: Read + Seek>(reader: &mut R, at: u64, len: usize) -> Option<Vec<u8>> {
    let mut buf = vec![0u8; len];
    reader.seek(SeekFrom::Start(at)).ok()?;
    reader.read_exact(&mut buf).ok()?;
    Some(buf)
}

fn is_mirror(level: i32, layout: u32, devices: u32) -> bool {
    // RAID-10's layout is near copies, then far copies.
    level == 1 || level == 10 && layout & 0xFF == devices && layout >> 8 & 0xFF == 1
}

/// The member at `start` (`len` bytes), or `None` when it has no valid superblock.
pub fn detect<R: Read + Seek>(reader: &mut R, start: u64, len: u64) -> Option<MdMember> {
    let sectors = len / SECTOR;
    if sectors < 256 {
        return None;
    }
    let end = (sectors - 16) & !7;
    version1(reader, start, 8, "1.2")
        .or_else(|| version1(reader, start, 0, "1.1"))
        .or_else(|| version1(reader, start, end, "1.0"))
        .or_else(|| version0(reader, start, len))
        .filter(|m| m.data_offset < len && m.data_size > 0)
        .map(|mut m| {
            m.data_size = m.data_size.min(len - m.data_offset);
            m
        })
}

fn version1<R: Read + Seek>(
    reader: &mut R,
    start: u64,
    sector: u64,
    version: &'static str,
) -> Option<MdMember> {
    let sb = read_at(reader, start + sector * SECTOR, 1024)?;
    let u16_at = |o: usize| u16::from_le_bytes([sb[o], sb[o + 1]]);
    let u32_at = |o: usize| u32::from_le_bytes([sb[o], sb[o + 1], sb[o + 2], sb[o + 3]]);
    let u64_at = |o: usize| u64::from(u32_at(o)) | u64::from(u32_at(o + 4)) << 32;
    // A copy of the superblock elsewhere names another place.
    if u32_at(0) != MAGIC || u32_at(4) != 1 || u64_at(144) != sector {
        return None;
    }
    let roles = u32_at(220) as usize;
    if roles > 384 {
        return None;
    }
    let mut sum = 0u64;
    let mut at = 0;
    while at + 4 <= 256 + roles * 2 {
        if at != 216 {
            sum += u64::from(u32_at(at));
        }
        at += 4;
    }
    if roles % 2 == 1 {
        sum += u64::from(u16_at(at));
    }
    if (sum as u32).wrapping_add((sum >> 32) as u32) != u32_at(216) {
        return None;
    }
    let name = &sb[32..64];
    let name = String::from_utf8_lossy(&name[..name.iter().position(|&b| b == 0).unwrap_or(32)]);
    let name = name.rsplit(':').next().unwrap_or_default().to_string();
    let (level, layout, devices) = (u32_at(72) as i32, u32_at(76), u32_at(92));
    let number = u32_at(160) as usize;
    let role = if number < roles {
        u16_at(256 + number * 2)
    } else {
        SPARE
    };
    let mirror = is_mirror(level, layout, devices);
    // Only a mirror's size is the array's own; the others keep what this member has.
    let size = if mirror { u64_at(80) } else { u64_at(136) };
    Some(MdMember {
        version,
        level,
        name,
        devices,
        role: (role != SPARE && role != FAULTY).then_some(role.into()),
        data_offset: u64_at(128).checked_mul(SECTOR)?,
        data_size: size.min(u64_at(136)).checked_mul(SECTOR)?,
        mirror,
        // Set until a rebuild has gone all the way.
        rebuilding: u32_at(8) & 2 != 0,
    })
}

fn version0<R: Read + Seek>(reader: &mut R, start: u64, len: u64) -> Option<MdMember> {
    const RESERVED: u64 = 64 << 10;
    let at = (len / RESERVED).checked_sub(1)? * RESERVED;
    let sb = read_at(reader, start + at, 4096)?;
    let raw = |i: usize| [sb[i * 4], sb[i * 4 + 1], sb[i * 4 + 2], sb[i * 4 + 3]];
    let big = u32::from_be_bytes(raw(0)) == MAGIC;
    let word = |i: usize| {
        if big {
            u32::from_be_bytes(raw(i))
        } else {
            u32::from_le_bytes(raw(i))
        }
    };
    if word(0) != MAGIC || word(1) != 0 || word(2) != 90 {
        return None;
    }
    let mut sum = 0u64;
    for i in 0..1024 {
        // Word 38 is the checksum.
        if i != 38 {
            sum += u64::from(word(i));
        }
    }
    if (sum as u32).wrapping_add((sum >> 32) as u32) != word(38) {
        return None;
    }
    let (level, devices, layout) = (word(7) as i32, word(10), word(64));
    let role = word(992 + 3);
    let mirror = is_mirror(level, layout, devices);
    Some(MdMember {
        version: "0.90",
        level,
        name: format!("md{}", word(11)),
        devices,
        role: (role < devices).then_some(role),
        data_offset: 0,
        data_size: if mirror { u64::from(word(8)) << 10 } else { at },
        mirror,
        rebuilding: false,
    })
}
