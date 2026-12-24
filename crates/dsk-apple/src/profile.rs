//! Raw Apple ProFile / Widget hard-disk images: a flat run of 532-byte blocks, each a 20-byte tag
//! plus 512 data bytes. Tag-first is how the drive returns a block over the parallel port (and how
//! Cameo/Aphid, the Selector and IDEFile store it); data-first is BLU's and the Widget's order.
//!
//! [`ProfileDataReader`] presents the 512-byte data blocks as one flat volume, dropping the tags,
//! optionally through the Lisa's **5:1 software interleave**: Lisa OS and MacWorks address the drive
//! through a driver that maps logical block `L` to drive block `16 * (L / 16) + T[L % 16]` with
//! `T` = [`LISA_INTERLEAVE`]; Xenix and UniPlus drive it directly. The Lisa File System itself
//! needs the tags, so it reads the container whole (`fs_mac::lisa`); this view serves everything
//! else.
//!
//! **GEMDOS** (GEM on the Lisa) leaves out its FAT12 boot sector: block 0 holds Lisa boot code, the
//! first FAT starts at block 1 with its copy right after, then the root directory.
//! [`gemdos_boot_sector`] rebuilds the BPB for [`Sector0Overlay`] to serve as block 0: the FAT size is
//! where the copy matches, and the cluster size and root-directory length are the ones that land a
//! `.PRG` / `.APP` file's start cluster on its `0x601A` program header.

#[cfg(feature = "rust173-polyfill")]
use disk_core::rust173::IntIsMultipleOf as _;
use std::io::{self, Read, Seek, SeekFrom, Write};

/// Bytes of one tag.
pub const TAG_BYTES: u64 = 20;
/// Bytes of one drive block: tag plus data.
pub const BLOCK_BYTES: u64 = TAG_BYTES + 512;
/// Drive block within each 16-block group for logical block `L % 16`.
pub const LISA_INTERLEAVE: [u8; 16] = [0, 5, 10, 15, 4, 9, 14, 3, 8, 13, 2, 7, 12, 1, 6, 11];
/// File ID the Lisa boot ROM looks for in block 0's tag.
const FID_BOOT: u16 = 0xAAAA;
/// Smallest believable image: well under a 5 MB ProFile (9,728 blocks), above any floppy.
const MIN_BLOCKS: u64 = 1024;

/// Where a raw ProFile image keeps its tags.
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub struct ProfileLayout {
    pub blocks: u64,
    /// Tag before data (`true`) or after it.
    pub tag_first: bool,
}

/// Recognise a raw ProFile image: a whole number of 532-byte blocks whose block 0 is tagged as
/// the boot block (file ID `0xAAAA`), tag-first or data-first.
pub fn detect_raw_profile<R: Read + Seek>(reader: &mut R) -> Option<ProfileLayout> {
    let len = reader.seek(SeekFrom::End(0)).ok()?;
    if len == 0 || !len.is_multiple_of(BLOCK_BYTES) || len / BLOCK_BYTES < MIN_BLOCKS {
        return None;
    }
    let mut b0 = [0u8; BLOCK_BYTES as usize];
    reader.seek(SeekFrom::Start(0)).ok()?;
    reader.read_exact(&mut b0).ok()?;
    let fid = |o: usize| u16::from_be_bytes([b0[o + 4], b0[o + 5]]);
    let tag_first = if fid(0) == FID_BOOT {
        true
    } else if fid(512) == FID_BOOT {
        false
    } else {
        return None;
    };
    Some(ProfileLayout {
        blocks: len / BLOCK_BYTES,
        tag_first,
    })
}

/// The data blocks of a raw ProFile image as one flat `Read + Seek` volume.
pub struct ProfileDataReader<R> {
    inner: R,
    layout: ProfileLayout,
    interleaved: bool,
    pos: u64,
}

impl<R: Read + Seek> ProfileDataReader<R> {
    /// A view in drive order (`interleaved == false`) or in the Lisa driver's logical order.
    pub fn new(inner: R, layout: ProfileLayout, interleaved: bool) -> Self {
        ProfileDataReader {
            inner,
            layout,
            interleaved,
            pos: 0,
        }
    }

    /// Give back the underlying image reader.
    pub fn into_inner(self) -> R {
        self.inner
    }

    /// Bytes of data in the view.
    pub fn len(&self) -> u64 {
        self.layout.blocks * 512
    }

    /// Whether the view is empty.
    pub fn is_empty(&self) -> bool {
        self.layout.blocks == 0
    }

    /// Drive block holding logical block `l`; the last partial group of 16 is never interleaved.
    fn drive_block(&self, l: u64) -> u64 {
        let full = self.layout.blocks - self.layout.blocks % 16;
        if self.interleaved && l < full {
            16 * (l / 16) + LISA_INTERLEAVE[(l % 16) as usize] as u64
        } else {
            l
        }
    }
}

impl<R: Read + Seek> Read for ProfileDataReader<R> {
    fn read(&mut self, buf: &mut [u8]) -> io::Result<usize> {
        if self.pos >= self.len() || buf.is_empty() {
            return Ok(0);
        }
        let block = self.pos / 512;
        let within = self.pos % 512;
        let take = ((512 - within) as usize).min(buf.len());
        let data_at = if self.layout.tag_first { TAG_BYTES } else { 0 };
        let at = self.drive_block(block) * BLOCK_BYTES + data_at + within;
        self.inner.seek(SeekFrom::Start(at))?;
        self.inner.read_exact(&mut buf[..take])?;
        self.pos += take as u64;
        Ok(take)
    }
}

/// Writes land in the data half of each block; the tags stay as they were.
impl<R: Read + Write + Seek> Write for ProfileDataReader<R> {
    fn write(&mut self, buf: &[u8]) -> io::Result<usize> {
        if buf.is_empty() {
            return Ok(0);
        }
        if self.pos >= self.len() {
            return Err(io::Error::new(
                io::ErrorKind::WriteZero,
                "past the end of the ProFile",
            ));
        }
        let block = self.pos / 512;
        let within = self.pos % 512;
        let take = ((512 - within) as usize).min(buf.len());
        let data_at = if self.layout.tag_first { TAG_BYTES } else { 0 };
        let at = self.drive_block(block) * BLOCK_BYTES + data_at + within;
        self.inner.seek(SeekFrom::Start(at))?;
        self.inner.write_all(&buf[..take])?;
        self.pos += take as u64;
        Ok(take)
    }

    fn flush(&mut self) -> io::Result<()> {
        self.inner.flush()
    }
}

impl<R: Read + Seek> Seek for ProfileDataReader<R> {
    fn seek(&mut self, pos: SeekFrom) -> io::Result<u64> {
        let next = match pos {
            SeekFrom::Start(p) => p as i128,
            SeekFrom::End(d) => self.len() as i128 + d as i128,
            SeekFrom::Current(d) => self.pos as i128 + d as i128,
        };
        if next < 0 {
            return Err(io::Error::new(
                io::ErrorKind::InvalidInput,
                "seek before the start",
            ));
        }
        self.pos = next as u64;
        Ok(self.pos)
    }
}

/// A synthesized boot sector (BPB) for GEMDOS's FAT12 volume, which starts at block 0 without one;
/// geometry as in the module docs.
pub fn gemdos_boot_sector<R: Read + Seek>(view: &mut R, blocks: u64) -> Option<[u8; 512]> {
    let mut read = |block: u64, buf: &mut [u8]| -> Option<()> {
        view.seek(SeekFrom::Start(block * 512)).ok()?;
        view.read_exact(buf).ok()
    };
    let mut fat0 = [0u8; 512];
    read(1, &mut fat0)?;
    if fat0[0] < 0xF0 || fat0[1] != 0xFF || fat0[2] != 0xFF {
        return None;
    }
    let mut copy = [0u8; 512];
    let spf = (1..=64u64).find(|&n| read(1 + n, &mut copy).is_some() && copy == fat0)?;
    let root = 1 + 2 * spf;
    let mut first = [0u8; 512];
    read(root, &mut first)?;
    // The first PRG / APP / TOS / TTP entry tells the geometry apart.
    let (start, _) = first.chunks_exact(32).find_map(|e| {
        let prg = [b"PRG", b"APP", b"TOS", b"TTP"]
            .iter()
            .any(|x| &e[8..11] == *x);
        let cluster = u16::from_le_bytes([e[26], e[27]]) as u64;
        (e[0] != 0 && e[0] != 0xE5 && prg && cluster >= 2).then_some((cluster, ()))
    })?;
    let mut head = [0u8; 2];
    let (spc, root_blocks) = [2u64, 1, 4, 8].iter().find_map(|&spc| {
        [32u64, 16, 8, 14, 7, 64, 4].iter().find_map(|&rb| {
            let at = root + rb + (start - 2) * spc;
            (at < blocks && read(at, &mut head).is_some() && head == [0x60, 0x1A])
                .then_some((spc, rb))
        })
    })?;
    let data = root + root_blocks;
    // FAT12 tops out at 4084 clusters; the FAT's own size caps it lower still.
    let clusters = ((blocks - data) / spc).min(4084).min(spf * 512 * 2 / 3 - 2);
    let total = data + clusters * spc;
    let mut bs = [0u8; 512];
    bs[0..3].copy_from_slice(&[0xEB, 0x3C, 0x90]);
    bs[3..11].copy_from_slice(b"GEMDOS  ");
    bs[11..13].copy_from_slice(&512u16.to_le_bytes());
    bs[13] = spc as u8;
    bs[14..16].copy_from_slice(&1u16.to_le_bytes());
    bs[16] = 2;
    bs[17..19].copy_from_slice(&((root_blocks * 16) as u16).to_le_bytes());
    bs[19..21].copy_from_slice(&(total as u16).to_le_bytes());
    bs[21] = fat0[0];
    bs[22..24].copy_from_slice(&(spf as u16).to_le_bytes());
    bs[510] = 0x55;
    bs[511] = 0xAA;
    Some(bs)
}

/// A reader that serves its first 512 bytes from a replacement sector.
pub struct Sector0Overlay<R> {
    inner: R,
    sector: [u8; 512],
    pos: u64,
}

impl<R: Read + Seek> Sector0Overlay<R> {
    pub fn new(inner: R, sector: [u8; 512]) -> Self {
        Sector0Overlay {
            inner,
            sector,
            pos: 0,
        }
    }
}

impl<R: Read + Seek> Read for Sector0Overlay<R> {
    fn read(&mut self, buf: &mut [u8]) -> io::Result<usize> {
        if self.pos < 512 {
            let n = ((512 - self.pos) as usize).min(buf.len());
            buf[..n].copy_from_slice(&self.sector[self.pos as usize..self.pos as usize + n]);
            self.pos += n as u64;
            return Ok(n);
        }
        self.inner.seek(SeekFrom::Start(self.pos))?;
        let n = self.inner.read(buf)?;
        self.pos += n as u64;
        Ok(n)
    }
}

/// The synthesized sector is not on the disk, so a write that touches it is refused.
impl<R: Read + Write + Seek> Write for Sector0Overlay<R> {
    fn write(&mut self, buf: &[u8]) -> io::Result<usize> {
        if buf.is_empty() {
            return Ok(0);
        }
        if self.pos < 512 {
            if buf.len() as u64 <= 512 - self.pos
                && self.sector[self.pos as usize..self.pos as usize + buf.len()] == *buf
            {
                self.pos += buf.len() as u64;
                return Ok(buf.len());
            }
            return Err(io::Error::new(
                io::ErrorKind::PermissionDenied,
                "GEMDOS keeps no boot sector on the ProFile; the synthesized one can't be written",
            ));
        }
        self.inner.seek(SeekFrom::Start(self.pos))?;
        let n = self.inner.write(buf)?;
        self.pos += n as u64;
        Ok(n)
    }

    fn flush(&mut self) -> io::Result<()> {
        self.inner.flush()
    }
}

impl<R: Read + Seek> Seek for Sector0Overlay<R> {
    fn seek(&mut self, pos: SeekFrom) -> io::Result<u64> {
        let end = self.inner.seek(SeekFrom::End(0))?;
        let next = match pos {
            SeekFrom::Start(p) => p as i128,
            SeekFrom::End(d) => end as i128 + d as i128,
            SeekFrom::Current(d) => self.pos as i128 + d as i128,
        };
        if next < 0 {
            return Err(io::Error::new(
                io::ErrorKind::InvalidInput,
                "seek before the start",
            ));
        }
        self.pos = next as u64;
        Ok(self.pos)
    }
}

#[cfg(test)]
mod tests {
    use super::*;
    use std::io::Cursor;

    /// 1024 blocks whose data starts with the drive block number; block 0 tagged as boot.
    fn image(tag_first: bool) -> Vec<u8> {
        let mut d = Vec::new();
        for n in 0..1024u32 {
            let mut tag = [0u8; 20];
            if n == 0 {
                tag[4..6].copy_from_slice(&FID_BOOT.to_be_bytes());
            }
            let mut data = [0u8; 512];
            data[..4].copy_from_slice(&n.to_be_bytes());
            if tag_first {
                d.extend_from_slice(&tag);
                d.extend_from_slice(&data);
            } else {
                d.extend_from_slice(&data);
                d.extend_from_slice(&tag);
            }
        }
        d
    }

    fn block_at(r: &mut ProfileDataReader<Cursor<Vec<u8>>>, l: u64) -> u32 {
        let mut b = [0u8; 4];
        r.seek(SeekFrom::Start(l * 512)).unwrap();
        r.read_exact(&mut b).unwrap();
        u32::from_be_bytes(b)
    }

    #[test]
    fn detects_both_orders_and_maps_blocks() {
        for tag_first in [true, false] {
            let img = image(tag_first);
            let layout = detect_raw_profile(&mut Cursor::new(&img)).expect("detect");
            assert_eq!(
                layout,
                ProfileLayout {
                    blocks: 1024,
                    tag_first
                }
            );
            let mut flat = ProfileDataReader::new(Cursor::new(img.clone()), layout, false);
            assert_eq!(flat.len(), 1024 * 512);
            assert_eq!(block_at(&mut flat, 17), 17);
            let mut lisa = ProfileDataReader::new(Cursor::new(img), layout, true);
            assert_eq!(block_at(&mut lisa, 16 + 1), 16 + 5);
            assert_eq!(block_at(&mut lisa, 3), 15);
        }
    }

    #[test]
    fn reads_span_block_boundaries() {
        let img = image(true);
        let layout = detect_raw_profile(&mut Cursor::new(&img)).unwrap();
        let mut flat = ProfileDataReader::new(Cursor::new(img), layout, false);
        let mut buf = vec![0u8; 1024];
        flat.seek(SeekFrom::Start(510)).unwrap();
        flat.read_exact(&mut buf).unwrap();
        assert_eq!(&buf[2..6], &1u32.to_be_bytes());
        assert_eq!(&buf[514..518], &2u32.to_be_bytes());
    }

    #[test]
    fn writes_keep_the_tags_and_follow_the_interleave() {
        for tag_first in [true, false] {
            let img = image(tag_first);
            let layout = detect_raw_profile(&mut Cursor::new(&img)).unwrap();
            let mut lisa = ProfileDataReader::new(Cursor::new(img.clone()), layout, true);
            lisa.seek(SeekFrom::Start(17 * 512 + 500)).unwrap();
            lisa.write_all(&[0xEE; 30]).unwrap();
            let out = lisa.into_inner().into_inner();
            let data_at = if tag_first { 20 } else { 0 };
            let tag_at = if tag_first { 0 } else { 512 };
            // Logical 17 is drive 21, logical 18 is drive 26.
            let d21 = 21 * 532 + data_at;
            assert_eq!(&out[d21 + 500..d21 + 512], &[0xEE; 12]);
            let d26 = 26 * 532 + data_at;
            assert_eq!(&out[d26..d26 + 18], &[0xEE; 18]);
            assert_eq!(out[d26 + 18..d26 + 512], img[d26 + 18..d26 + 512]);
            for b in 0..1024 {
                let t = b * 532 + tag_at;
                assert_eq!(out[t..t + 20], img[t..t + 20], "tag of block {b}");
            }
        }
    }

    #[test]
    fn the_synthesized_sector_refuses_changes() {
        let mut o = Sector0Overlay::new(Cursor::new(vec![0u8; 4096]), [9u8; 512]);
        o.seek(SeekFrom::Start(10)).unwrap();
        assert!(
            o.write_all(&[9u8; 20]).is_ok(),
            "an unchanged rewrite is harmless"
        );
        o.seek(SeekFrom::Start(10)).unwrap();
        assert!(o.write_all(&[1u8; 20]).is_err());
        o.seek(SeekFrom::Start(1024)).unwrap();
        o.write_all(&[5u8; 8]).unwrap();
        assert_eq!(&o.inner.get_ref()[1024..1032], &[5u8; 8]);
    }

    #[test]
    fn gemdos_geometry_is_recovered() {
        // Block 0 boot code, FATs at 1 and 4 (3 sectors each), root at 7 (16 blocks), data at 23.
        let mut v = vec![0u8; 200 * 512];
        for fat in [1usize, 4] {
            v[fat * 512..fat * 512 + 4].copy_from_slice(&[0xF7, 0xFF, 0xFF, 0x0F]);
        }
        let e = 7 * 512;
        v[e..e + 11].copy_from_slice(b"DESKTOP APP");
        v[e + 26..e + 28].copy_from_slice(&3u16.to_le_bytes());
        // Cluster 3 with 2 sectors per cluster: 23 + 2.
        v[25 * 512..25 * 512 + 2].copy_from_slice(&[0x60, 0x1A]);
        let bs = gemdos_boot_sector(&mut Cursor::new(&v), 200).expect("geometry");
        assert_eq!(bs[13], 2, "sectors per cluster");
        assert_eq!(
            u16::from_le_bytes([bs[17], bs[18]]),
            16 * 16,
            "root entries"
        );
        assert_eq!(u16::from_le_bytes([bs[22], bs[23]]), 3, "sectors per FAT");
        assert_eq!(bs[21], 0xF7);
        let mut o = Sector0Overlay::new(Cursor::new(v), bs);
        let mut b = [0u8; 4];
        o.seek(SeekFrom::Start(510)).unwrap();
        o.read_exact(&mut b).unwrap();
        assert_eq!(b, [0x55, 0xAA, 0xF7, 0xFF]);
    }

    #[test]
    fn not_a_profile_without_the_boot_tag() {
        let mut img = image(true);
        img[4] = 0;
        assert!(detect_raw_profile(&mut Cursor::new(img)).is_none());
    }
}
