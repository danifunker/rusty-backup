//! Open the volume inside a raw Lisa ProFile image that isn't a Lisa File System.
//!
//! Xenix and UniPlus put a System V / Xenix filesystem on the drive in drive order; MacWorks puts
//! an MFS or HFS volume behind its boot area, in the Lisa driver's 5:1 interleaved order; GEMDOS
//! (GEM on the Lisa) leaves a FAT12 volume without its boot sector, which is synthesized (see
//! `dsk_apple::profile`). A boot-only disk (BLU, the Selector) opens as the carve view of its data.
//! The image itself stays whole, tags and all, for backup; browsing and editing go through the view,
//! and an edit rewrites only data bytes, never a tag.

use std::io::{Read, Seek, SeekFrom, Write};

use dsk_apple::profile::{
    detect_raw_profile, gemdos_boot_sector, ProfileDataReader, Sector0Overlay,
};
use fs_unix::sysv;

use super::{
    open_editable_filesystem, open_filesystem, EditableFilesystem, Filesystem, FilesystemError,
};

/// How far into the data a volume may start, in 512-byte blocks.
const SCAN_BLOCKS: u64 = 8192;

/// What a raw ProFile image holds, and where.
#[derive(Debug, Clone, PartialEq, Eq)]
pub enum ProfileVolume {
    /// System V / Xenix at this byte offset of the drive-order view.
    Unix(u64),
    /// MFS / HFS at this byte offset of the interleaved view.
    Mac(u64),
    /// FAT12 from block 0 of the drive-order view, behind this synthesized boot sector.
    Gemdos(Box<[u8; 512]>),
    /// Nothing recognised: boot blocks only, or an unknown layout.
    Unknown,
}

/// A classic-Mac volume header at `offset + 1024`: HFS `BD` or MFS `D2 D7`, with a sane block size.
fn mac_volume_at<R: Read + Seek>(r: &mut R, offset: u64) -> bool {
    let mut b = [0u8; 0x18];
    if r.seek(SeekFrom::Start(offset + 1024)).is_err() || r.read_exact(&mut b).is_err() {
        return false;
    }
    let sig = [b[0], b[1]];
    let al_blk = u32::from_be_bytes([b[0x14], b[0x15], b[0x16], b[0x17]]);
    (sig == *b"BD" || sig == [0xD2, 0xD7]) && al_blk >= 512 && al_blk % 512 == 0
}

/// Find the volume of a raw ProFile image; `None` if it isn't one.
pub fn locate<R: Read + Seek>(reader: R) -> Option<(ProfileVolume, R)> {
    let mut reader = reader;
    let layout = detect_raw_profile(&mut reader)?;
    let scan = layout.blocks.min(SCAN_BLOCKS);
    let mut flat = ProfileDataReader::new(reader, layout, false);
    if let Some(b) = (0..scan).find(|&b| sysv::looks_like_sysv(&mut flat, b * 512)) {
        return Some((ProfileVolume::Unix(b * 512), flat.into_inner()));
    }
    if let Some(bs) = gemdos_boot_sector(&mut flat, layout.blocks) {
        return Some((ProfileVolume::Gemdos(Box::new(bs)), flat.into_inner()));
    }
    let mut lisa = ProfileDataReader::new(flat.into_inner(), layout, true);
    let found = match (0..scan).find(|&b| mac_volume_at(&mut lisa, b * 512)) {
        Some(b) => ProfileVolume::Mac(b * 512),
        None => ProfileVolume::Unknown,
    };
    Some((found, lisa.into_inner()))
}

/// Open the filesystem inside a raw ProFile image (Xenix, UniPlus, MacWorks, GEMDOS).
pub fn open<R: Read + Seek + Send + 'static>(
    reader: R,
) -> Result<Box<dyn Filesystem>, FilesystemError> {
    // Boxed so the recursive open stays one type instead of nesting readers.
    let reader: Box<dyn crate::rbformats::ReadSeek> = Box::new(reader);
    let (vol, mut reader) =
        locate(reader).ok_or_else(|| FilesystemError::Parse("not a raw ProFile image".into()))?;
    let layout = detect_raw_profile(&mut reader)
        .ok_or_else(|| FilesystemError::Parse("not a raw ProFile image".into()))?;
    let view = |interleaved| -> Box<dyn crate::rbformats::ReadSeek> {
        Box::new(ProfileDataReader::new(reader, layout, interleaved))
    };
    match vol {
        ProfileVolume::Unix(off) => open_filesystem(view(false), off, 0, None),
        ProfileVolume::Mac(off) => open_filesystem(view(true), off, 0, None),
        ProfileVolume::Gemdos(bs) => {
            let fat: Box<dyn crate::rbformats::ReadSeek> =
                Box::new(Sector0Overlay::new(view(false), *bs));
            open_filesystem(fat, 0, 0, None)
        }
        ProfileVolume::Unknown => Ok(Box::new(super::carve::CarveFilesystem::open(
            view(false),
            0,
        )?)),
    }
}

/// [`open`] for editing: the same view, written through with every tag left alone.
pub fn open_editable<R: Read + Write + Seek + Send + 'static>(
    reader: R,
) -> Result<Box<dyn EditableFilesystem>, FilesystemError> {
    let reader: Box<dyn crate::rbformats::ReadWriteSeek> = Box::new(reader);
    let (vol, mut reader) =
        locate(reader).ok_or_else(|| FilesystemError::Parse("not a raw ProFile image".into()))?;
    let layout = detect_raw_profile(&mut reader)
        .ok_or_else(|| FilesystemError::Parse("not a raw ProFile image".into()))?;
    let view = |interleaved| -> Box<dyn crate::rbformats::ReadWriteSeek> {
        Box::new(ProfileDataReader::new(reader, layout, interleaved))
    };
    match vol {
        ProfileVolume::Unix(off) => open_editable_filesystem(view(false), off, 0, None),
        ProfileVolume::Mac(off) => open_editable_filesystem(view(true), off, 0, None),
        ProfileVolume::Gemdos(bs) => {
            let fat: Box<dyn crate::rbformats::ReadWriteSeek> =
                Box::new(Sector0Overlay::new(view(false), *bs));
            open_editable_filesystem(fat, 0, 0, None)
        }
        ProfileVolume::Unknown => Err(FilesystemError::Unsupported(
            "this ProFile holds boot blocks only; there is no volume to edit".into(),
        )),
    }
}
