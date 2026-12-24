//! RT-11, DEC's single-user PDP-11 operating system (also on the UKNC and other PDP-11 clones): read.
//!
//! Layout, from DEC's *RT-11 Volume and File Formats Manual*; every word is a little-endian `u16`:
//!
//! - 512-byte blocks. Block 1 is the home block; its word at byte offset 0724 (octal) names the
//!   first directory block, 6 on every volume DEC wrote (used when the word is out of range).
//! - The directory is a chain of two-block segments, numbered from 1. Each starts with five words:
//!   segments allocated, next segment (0 ends the chain), highest segment in use, extra bytes per
//!   entry, and the block where this segment's first file starts.
//! - Entries are seven words plus the extra bytes: status, the name as three Radix-50 words (six
//!   characters, then a three-character type), length in blocks, job / channel, creation date.
//!   Status bits, in octal: tentative 400, empty 1000, permanent 2000, end of segment 4000,
//!   protected 100000. Files lie back to back from the segment's first block, empties included.
//! - A date word holds the month in bits 13-10, the day in 9-5 and the year less 1972 in 4-0, with
//!   bits 15-14 (the "age") adding 32 years each. Aaru's RT-11 reader packs these fields and the
//!   status bits differently; the manual, and two other independent RT-11 tools, agree with this one.
//!
//! RT-11 records lengths in blocks only, so every file reads as a whole number of blocks.
//! Floppy images must be in logical block order (SIMH `.dsk`); interleaved RX01 / RX02 track dumps
//! are not de-interleaved here.

use std::io::{Read, Seek, SeekFrom, Write};

use disk_core::entry::FileEntry;
use disk_core::filesystem::{Filesystem, FilesystemError};

const BLOCK: u64 = 512;
const HOME_FIRST_DIR: usize = 0o724;
const DEFAULT_DIR_BLOCK: u64 = 6;
const SEGMENT_BYTES: usize = 1024;
const MAX_SEGMENTS: u16 = 31;

const E_TENT: u16 = 0o400;
const E_MPTY: u16 = 0o1000;
const E_PERM: u16 = 0o2000;
const E_EOS: u16 = 0o4000;
const E_PROT: u16 = 0o100000;

const RAD50: &[u8; 40] = b" ABCDEFGHIJKLMNOPQRSTUVWXYZ$.%0123456789";

/// Three Radix-50 characters from one word.
fn rad50(word: u16) -> String {
    let mut w = word as usize;
    let mut out = [b' '; 3];
    for c in out.iter_mut().rev() {
        *c = RAD50[w % 40];
        w /= 40;
    }
    String::from_utf8_lossy(&out).into_owned()
}

/// An RT-11 date word as Unix seconds at midnight, or `None` for no / an invalid date.
pub fn date_to_unix(word: u16) -> Option<u64> {
    let month = i64::from((word >> 10) & 15);
    let day = i64::from((word >> 5) & 31);
    let year = 1972 + i64::from(word & 31) + 32 * i64::from(word >> 14);
    if word == 0 || !(1..=12).contains(&month) || day == 0 {
        return None;
    }
    let (y, m) = if month <= 2 {
        (year - 1, month + 9)
    } else {
        (year, month - 3)
    };
    let era = y.div_euclid(400);
    let yoe = y - era * 400;
    let doe = yoe * 365 + yoe / 4 - yoe / 100 + (153 * m + 2) / 5 + day - 1;
    u64::try_from((era * 146_097 + doe - 719_468) * 86_400).ok()
}

#[derive(Debug, Clone)]
struct DirEntry {
    status: u16,
    name: String,
    start: u64,
    blocks: u64,
    date: u16,
}

fn word(b: &[u8], o: usize) -> u16 {
    u16::from_le_bytes([b[o], b[o + 1]])
}

/// Whether an RT-11 directory sits at `offset`: a sane first segment header and an end-of-segment entry.
pub fn looks_like_rt11<R: Read + Seek>(reader: &mut R, offset: u64) -> bool {
    let ok =
        Rt11Filesystem::open(&mut *reader, offset).is_ok_and(|fs| fs.files > 0 || fs.entries > 0);
    let _ = reader.seek(SeekFrom::Start(offset));
    ok
}

pub struct Rt11Filesystem<R> {
    reader: R,
    partition_offset: u64,
    blocks: u64,
    entries_list: Vec<DirEntry>,
    files: usize,
    entries: usize,
    label: Option<String>,
}

impl<R: Read + Seek> Rt11Filesystem<R> {
    pub fn open(mut reader: R, partition_offset: u64) -> Result<Self, FilesystemError> {
        let end = reader.seek(SeekFrom::End(0))?;
        let blocks = end.saturating_sub(partition_offset) / BLOCK;
        if blocks < DEFAULT_DIR_BLOCK + 2 {
            return Err(FilesystemError::Parse(
                "too small for an RT-11 volume".into(),
            ));
        }
        let mut home = [0u8; 512];
        reader.seek(SeekFrom::Start(partition_offset + BLOCK))?;
        reader.read_exact(&mut home)?;
        let named = u64::from(word(&home, HOME_FIRST_DIR));
        let dir_block = if (2..blocks).contains(&named) {
            named
        } else {
            DEFAULT_DIR_BLOCK
        };
        // Volume id: 12 ASCII bytes at 0730 octal, blank-padded ("RT11A" on DEC-initialised volumes).
        let vol = String::from_utf8_lossy(&home[0o730..0o730 + 12])
            .trim()
            .to_string();
        let label = (!vol.is_empty() && vol.bytes().all(|b| b.is_ascii_graphic() || b == b' '))
            .then_some(vol);

        let mut entries_list = Vec::new();
        let mut seg = 1u16;
        let mut total = None;
        let mut visited = 0;
        let mut seg_buf = vec![0u8; SEGMENT_BYTES];
        while seg != 0 {
            visited += 1;
            if visited > MAX_SEGMENTS as usize || total.is_some_and(|t| seg > t) {
                return Err(FilesystemError::InvalidData(
                    "RT-11 directory segment chain is broken".into(),
                ));
            }
            let at = (dir_block + 2 * u64::from(seg - 1)) * BLOCK;
            if at / BLOCK + 2 > blocks {
                return Err(FilesystemError::Parse(
                    "RT-11 directory segment lies past the volume".into(),
                ));
            }
            reader.seek(SeekFrom::Start(partition_offset + at))?;
            reader.read_exact(&mut seg_buf)?;
            let (segs, next, extra, mut data) = (
                word(&seg_buf, 0),
                word(&seg_buf, 2),
                word(&seg_buf, 6) as usize,
                u64::from(word(&seg_buf, 8)),
            );
            if seg == 1 {
                if segs == 0 || segs > MAX_SEGMENTS || word(&seg_buf, 4) > segs || extra % 2 != 0 {
                    return Err(FilesystemError::Parse(
                        "no RT-11 directory segment header".into(),
                    ));
                }
                total = Some(segs);
            }
            if extra > SEGMENT_BYTES - 24 {
                return Err(FilesystemError::Parse(
                    "RT-11 extra bytes per entry is out of range".into(),
                ));
            }
            let mut p = 10;
            let mut ended = false;
            while p + 14 + extra <= SEGMENT_BYTES {
                let status = word(&seg_buf, p);
                if status & E_EOS != 0 {
                    ended = true;
                    break;
                }
                if status & (E_TENT | E_MPTY | E_PERM) == 0 {
                    return Err(FilesystemError::Parse(format!(
                        "RT-11 entry status {status:o} is not a file state"
                    )));
                }
                let len = u64::from(word(&seg_buf, p + 8));
                let base = rad50(word(&seg_buf, p + 2)) + &rad50(word(&seg_buf, p + 4));
                let ty = rad50(word(&seg_buf, p + 6));
                let name = format!("{}.{}", base.trim_end(), ty.trim_end());
                // Images are often cut after the last file, inside the free space that follows it.
                if data + len > blocks && status & E_PERM != 0 {
                    return Err(FilesystemError::InvalidData(format!(
                        "RT-11 file {name} runs past the volume"
                    )));
                }
                entries_list.push(DirEntry {
                    status,
                    name,
                    start: data,
                    blocks: len,
                    date: word(&seg_buf, p + 12),
                });
                data += len;
                p += 14 + extra;
            }
            if !ended {
                return Err(FilesystemError::Parse(
                    "RT-11 directory segment has no end marker".into(),
                ));
            }
            seg = next;
        }
        let files = entries_list
            .iter()
            .filter(|e| e.status & E_PERM != 0)
            .count();
        let entries = entries_list.len();
        Ok(Self {
            reader,
            partition_offset,
            blocks,
            entries_list,
            files,
            entries,
            label,
        })
    }
}

impl<R: Read + Seek + Send> Filesystem for Rt11Filesystem<R> {
    fn root(&mut self) -> Result<FileEntry, FilesystemError> {
        Ok(FileEntry::new_directory("/".into(), "/".into(), u64::MAX))
    }

    fn list_directory(&mut self, entry: &FileEntry) -> Result<Vec<FileEntry>, FilesystemError> {
        if entry.location != u64::MAX {
            return Err(FilesystemError::InvalidData(format!(
                "{} is not a directory",
                entry.path
            )));
        }
        Ok(self
            .entries_list
            .iter()
            .enumerate()
            .filter(|(_, e)| e.status & E_PERM != 0)
            .map(|(i, e)| {
                let mut fe = FileEntry::new_file(
                    e.name.clone(),
                    format!("/{}", e.name),
                    e.blocks * BLOCK,
                    i as u64,
                );
                fe.modified_unix = date_to_unix(e.date);
                fe.native_attrs = Some(format!(
                    "{} blocks at block {}{}",
                    e.blocks,
                    e.start,
                    if e.status & E_PROT != 0 {
                        ", protected"
                    } else {
                        ""
                    }
                ));
                fe
            })
            .collect())
    }

    fn read_file(
        &mut self,
        entry: &FileEntry,
        max_bytes: usize,
    ) -> Result<Vec<u8>, FilesystemError> {
        let mut out = Vec::new();
        let len = entry.size.min(max_bytes as u64);
        self.copy_file(entry, len, &mut out)?;
        Ok(out)
    }

    fn write_file_to(
        &mut self,
        entry: &FileEntry,
        writer: &mut dyn Write,
    ) -> Result<u64, FilesystemError> {
        self.copy_file(entry, entry.size, writer)
    }

    fn volume_label(&self) -> Option<&str> {
        self.label.as_deref()
    }

    fn fs_type(&self) -> &str {
        "RT-11"
    }

    fn total_size(&self) -> u64 {
        self.blocks * BLOCK
    }

    fn used_size(&self) -> u64 {
        let used: u64 = self
            .entries_list
            .iter()
            .filter(|e| e.status & E_PERM != 0)
            .map(|e| e.blocks)
            .sum();
        used * BLOCK
    }

    fn allocation_unit(&self) -> Option<u64> {
        Some(BLOCK)
    }

    /// The whole disk: only volume 0 is read here, and others can follow it every 65536 blocks.
    fn last_data_byte(&mut self) -> Result<u64, FilesystemError> {
        Ok(self.total_size())
    }
}

impl<R: Read + Seek> Rt11Filesystem<R> {
    fn copy_file(
        &mut self,
        entry: &FileEntry,
        len: u64,
        out: &mut dyn Write,
    ) -> Result<u64, FilesystemError> {
        let e = self
            .entries_list
            .get(entry.location as usize)
            .filter(|e| e.status & E_PERM != 0)
            .ok_or_else(|| FilesystemError::NotFound(entry.path.clone()))?
            .clone();
        self.reader
            .seek(SeekFrom::Start(self.partition_offset + e.start * BLOCK))?;
        Ok(std::io::copy(
            &mut (&mut self.reader).take(len.min(e.blocks * BLOCK)),
            out,
        )?)
    }
}

#[cfg(test)]
mod tests {
    use super::*;
    use std::io::Cursor;

    fn r50(s: &str) -> u16 {
        s.bytes()
            .chain(std::iter::repeat(b' '))
            .take(3)
            .fold(0u16, |v, c| {
                v * 40
                    + RAD50
                        .iter()
                        .position(|&r| r == c.to_ascii_uppercase())
                        .unwrap() as u16
            })
    }

    /// Segment entries as (status, name, type, blocks, date).
    type Spec<'a> = (u16, &'a str, &'a str, u16, u16);

    /// A volume of `blocks` blocks with the given directory segments, each file filled with its index.
    fn volume(blocks: u64, extra: u16, segments: &[&[Spec]]) -> Vec<u8> {
        let mut img = vec![0u8; (blocks * BLOCK) as usize];
        img[512 + HOME_FIRST_DIR..512 + HOME_FIRST_DIR + 2].copy_from_slice(&6u16.to_le_bytes());
        img[512 + 0o730..512 + 0o730 + 12].copy_from_slice(b"RT11A       ");
        let nseg = segments.len() as u16;
        let mut data = 6 + 2 * u64::from(nseg.max(4));
        let mut fill = 1u8;
        for (i, seg) in segments.iter().enumerate() {
            let at = ((6 + 2 * i as u64) * BLOCK) as usize;
            let next = if i + 1 < segments.len() {
                i as u16 + 2
            } else {
                0
            };
            for (k, v) in [nseg.max(4), next, nseg, extra, data as u16]
                .iter()
                .enumerate()
            {
                img[at + 2 * k..at + 2 * k + 2].copy_from_slice(&v.to_le_bytes());
            }
            let mut p = at + 10;
            for &(status, name, ty, len, date) in seg.iter() {
                let words = [
                    status,
                    r50(&name[..name.len().min(3)]),
                    r50(name.get(3..).unwrap_or("")),
                    r50(ty),
                    len,
                    0,
                    date,
                ];
                for (k, v) in words.iter().enumerate() {
                    img[p + 2 * k..p + 2 * k + 2].copy_from_slice(&v.to_le_bytes());
                }
                if status & E_PERM != 0 {
                    let s = (data * BLOCK) as usize;
                    img[s..s + len as usize * 512].fill(fill);
                    fill += 1;
                }
                data += u64::from(len);
                p += 14 + extra as usize;
            }
            img[p..p + 2].copy_from_slice(&E_EOS.to_le_bytes());
        }
        img
    }

    /// 1986-03-14: month 3 << 10, day 14 << 5, year 14.
    const DATE: u16 = (3 << 10) | (14 << 5) | 14;

    #[test]
    fn files_across_two_segments_read_back() {
        let img = volume(
            400,
            2,
            &[
                &[
                    (E_PERM, "SWAP", "SYS", 25, DATE),
                    (E_MPTY, "", "", 10, 0),
                    (E_PERM | E_PROT, "RT11SJ", "SYS", 70, DATE),
                ],
                &[(E_PERM, "HELLO", "MAC", 2, 0), (E_MPTY, "", "", 50, 0)],
            ],
        );
        assert!(looks_like_rt11(&mut Cursor::new(&img), 0));
        let mut fs = Rt11Filesystem::open(Cursor::new(img), 0).unwrap();
        assert_eq!(fs.volume_label(), Some("RT11A"));
        let root = fs.root().unwrap();
        let files = fs.list_directory(&root).unwrap();
        let names: Vec<&str> = files.iter().map(|e| e.name.as_str()).collect();
        assert_eq!(names, ["SWAP.SYS", "RT11SJ.SYS", "HELLO.MAC"]);
        assert_eq!(files[1].size, 70 * 512);
        assert!(files[1]
            .native_attrs
            .as_deref()
            .unwrap()
            .contains("protected"));
        assert_eq!(files[0].modified_unix, Some(511_142_400));
        let data = fs.read_file(&files[2], usize::MAX).unwrap();
        assert_eq!((data.len(), data[0], data[1023]), (1024, 3, 3));
        let first = fs.read_file(&files[1], usize::MAX).unwrap();
        assert!(first.iter().all(|&b| b == 2));
        assert_eq!(fs.used_size(), 97 * 512);
    }

    #[test]
    fn an_image_cut_inside_its_free_space_opens() {
        let spec: &[Spec] = &[(E_PERM, "HELLO", "MAC", 2, 0), (E_MPTY, "", "", 380, 0)];
        let mut img = volume(400, 0, &[spec]);
        img.truncate(20 * BLOCK as usize);
        let mut fs = Rt11Filesystem::open(Cursor::new(&img), 0).unwrap();
        let root = fs.root().unwrap();
        assert_eq!(fs.list_directory(&root).unwrap().len(), 1);
        // A file that is cut off still means the image is damaged.
        img.truncate(15 * BLOCK as usize);
        assert!(Rt11Filesystem::open(Cursor::new(img), 0).is_err());
    }

    #[test]
    fn dates_and_ages() {
        assert_eq!(date_to_unix(DATE), Some(511_142_400));
        // Age 1 adds 32 years: 2018-03-14.
        assert_eq!(date_to_unix((1 << 14) | DATE), Some(1_520_985_600));
        assert_eq!(date_to_unix(0), None);
    }

    #[test]
    fn other_data_is_not_rt11() {
        assert!(!looks_like_rt11(&mut Cursor::new(vec![0u8; 256 * 1024]), 0));
        assert!(!looks_like_rt11(
            &mut Cursor::new(vec![0xE5u8; 256 * 1024]),
            0
        ));
    }
}
