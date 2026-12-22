//! UBI, the volume layer under UBIFS on raw NAND: work out which physical eraseblock (PEB) holds
//! each logical one (LEB). Facts come from the kernel's `drivers/mtd/ubi/ubi-media.h`.
//!
//! Every PEB starts with an erase-counter header (`UBI#`) that says where the volume-id header
//! (`UBI!`) and the data are. The volume-id header names the volume and LEB; when two PEBs claim
//! the same LEB the higher sequence number wins, unless it is an unfinished copy whose data CRC is
//! wrong. Volume names are in the "layout volume", id 0x7FFFEFFF. All fields are big-endian.
//!
//! A flash dump can hold several UBI partitions. The erase-counter header carries a number drawn when
//! the image was made, so PEBs with another number are left out.

use std::collections::BTreeMap;
use std::io::{Read, Seek, SeekFrom};

use disk_core::filesystem::FilesystemError;

const EC_MAGIC: &[u8; 4] = b"UBI#";
const VID_MAGIC: &[u8; 4] = b"UBI!";
const HDR: usize = 64;
const LAYOUT_VOLUME: u32 = 0x7FFF_EFFF;
const VTBL_RECORD: usize = 172;
const MAX_VOLUMES: usize = 128;
const MIN_PEB: u64 = 2048;

fn be32(b: &[u8], o: usize) -> u32 {
    u32::from_be_bytes([b[o], b[o + 1], b[o + 2], b[o + 3]])
}

/// The kernel's `crc32(~0, ..)`: the usual CRC-32 without the final inversion.
pub(crate) fn crc32_raw(data: &[u8]) -> u32 {
    let mut crc = flate2::Crc::new();
    crc.update(data);
    !crc.sum()
}

/// Where a volume's logical eraseblocks are in the image.
#[derive(Debug, Clone)]
pub(crate) struct LebMap {
    pub leb_size: u64,
    /// Byte offset of each LEB's data; `None` is unmapped and reads as 0xFF.
    pub lebs: Vec<Option<u64>>,
    /// A static volume has every LEB, so an unmapped one was lost.
    pub is_static: bool,
}

impl LebMap {
    pub fn read<R: Read + Seek>(
        &self,
        reader: &mut R,
        lnum: u32,
        offs: u64,
        buf: &mut [u8],
    ) -> Result<(), FilesystemError> {
        if offs + buf.len() as u64 > self.leb_size {
            return Err(FilesystemError::InvalidData(format!(
                "read at {offs:#x} runs past eraseblock {lnum}"
            )));
        }
        match self.lebs.get(lnum as usize) {
            Some(Some(at)) => {
                reader.seek(SeekFrom::Start(at + offs))?;
                reader.read_exact(buf)?;
            }
            Some(None) if self.is_static => {
                return Err(FilesystemError::InvalidData(format!(
                    "eraseblock {lnum} of the volume is missing from the image"
                )))
            }
            Some(None) => buf.fill(0xFF),
            None => {
                return Err(FilesystemError::InvalidData(format!(
                    "eraseblock {lnum} is past the end of the volume"
                )))
            }
        }
        Ok(())
    }
}

#[derive(Debug, Clone)]
pub(crate) struct UbiVolume {
    pub name: String,
    pub map: LebMap,
    /// A static volume's exact length; a dynamic one is as long as its last mapped LEB.
    pub size: u64,
}

#[derive(Debug, Clone)]
pub(crate) struct UbiDevice {
    pub peb_size: u64,
    pub pebs: u64,
    pub mapped: u64,
    pub volumes: Vec<UbiVolume>,
    /// Volumes the table names that have no eraseblock in the image.
    pub empty: Vec<String>,
}

struct Claim {
    sqnum: u64,
    data_at: u64,
    data_size: u32,
    /// LEBs in a static volume.
    used_ebs: u32,
    is_static: bool,
    data_pad: u32,
}

fn read_header<R: Read + Seek>(reader: &mut R, at: u64, magic: &[u8; 4]) -> Option<[u8; HDR]> {
    let mut h = [0u8; HDR];
    reader.seek(SeekFrom::Start(at)).ok()?;
    reader.read_exact(&mut h).ok()?;
    let ok = &h[..4] == magic && h[4] == 1 && crc32_raw(&h[..60]) == be32(&h, 60);
    ok.then_some(h)
}

/// Whether a UBI erase-counter header sits at `offset`.
pub fn looks_like_ubi<R: Read + Seek>(reader: &mut R, offset: u64) -> bool {
    let ok = read_header(reader, offset, EC_MAGIC).is_some();
    let _ = reader.seek(SeekFrom::Start(offset));
    ok
}

/// The eraseblock size isn't stored: it is the finest spacing of the first few headers.
fn peb_size<R: Read + Seek>(reader: &mut R, offset: u64, len: u64) -> u64 {
    let mut found = 0;
    let mut size = u64::MAX;
    let mut at = MIN_PEB;
    while at < len && found < 8 {
        if read_header(reader, offset + at, EC_MAGIC).is_some() {
            size = size.min(at & at.wrapping_neg());
            found += 1;
        }
        // Half the size seen is still tried, since the block between two headers may be a bad one.
        at += if size == u64::MAX {
            MIN_PEB
        } else {
            (size / 2).max(MIN_PEB)
        };
    }
    size.min(len)
}

pub(crate) fn attach<R: Read + Seek>(
    reader: &mut R,
    offset: u64,
) -> Result<UbiDevice, FilesystemError> {
    let bad = |what: &str| FilesystemError::InvalidData(format!("UBI: {what}"));
    let first = read_header(reader, offset, EC_MAGIC).ok_or_else(|| bad("no UBI header"))?;
    let (vid_at, data_at) = (u64::from(be32(&first, 16)), u64::from(be32(&first, 20)));
    let len = reader.seek(SeekFrom::End(0))?.saturating_sub(offset);
    let peb = peb_size(reader, offset, len);
    if vid_at < HDR as u64 || data_at < vid_at + HDR as u64 || data_at >= peb {
        return Err(bad("header offsets don't fit the eraseblock"));
    }
    let leb_size = peb - data_at;
    let mut claims: BTreeMap<(u32, u32), Claim> = BTreeMap::new();
    let pebs = len / peb;
    for n in 0..pebs {
        let base = offset + n * peb;
        let Some(ec) = read_header(reader, base, EC_MAGIC) else {
            continue;
        };
        // Images made before the number existed have 0 there.
        let (ours, theirs) = (be32(&first, 24), be32(&ec, 24));
        if ours != 0 && theirs != 0 && ours != theirs {
            continue;
        }
        let Some(vid) = read_header(reader, base + vid_at, VID_MAGIC) else {
            continue;
        };
        let key = (be32(&vid, 8), be32(&vid, 12));
        if u64::from(key.1) >= pebs {
            continue;
        }
        let claim = Claim {
            sqnum: u64::from(be32(&vid, 40)) << 32 | u64::from(be32(&vid, 44)),
            data_at: base + data_at,
            data_size: be32(&vid, 20),
            used_ebs: be32(&vid, 24),
            is_static: vid[5] == 2,
            data_pad: be32(&vid, 28),
        };
        if claims.get(&key).is_some_and(|old| old.sqnum >= claim.sqnum) {
            continue;
        }
        // An interrupted wear-levelling copy leaves a newer header over incomplete data.
        if vid[6] != 0 && u64::from(claim.data_size) <= leb_size {
            let mut data = vec![0u8; claim.data_size as usize];
            reader.seek(SeekFrom::Start(claim.data_at))?;
            reader.read_exact(&mut data)?;
            if crc32_raw(&data) != be32(&vid, 32) {
                continue;
            }
        }
        claims.insert(key, claim);
    }

    let names = volume_names(reader, &claims, leb_size)?;
    let mut volumes: Vec<UbiVolume> = Vec::new();
    let mut empty = names.clone();
    for (id, _) in claims.keys() {
        empty.remove(id);
    }
    let mut last_id = None;
    let mapped = claims.len() as u64;
    for ((id, lnum), claim) in claims {
        // Volume ids from LAYOUT_VOLUME up are UBI's own (volume table, fastmap).
        if id as usize >= MAX_VOLUMES {
            continue;
        }
        if last_id != Some(id) {
            last_id = Some(id);
            volumes.push(UbiVolume {
                name: names
                    .get(&id)
                    .cloned()
                    .unwrap_or_else(|| format!("volume{id}")),
                map: LebMap {
                    leb_size: leb_size.saturating_sub(u64::from(claim.data_pad)),
                    lebs: Vec::new(),
                    is_static: claim.is_static,
                },
                size: 0,
            });
        }
        let vol = volumes.last_mut().expect("pushed above");
        let (lnum, mut count) = (lnum as usize, vol.map.lebs.len().max(lnum as usize + 1));
        if claim.is_static && u64::from(claim.used_ebs) <= pebs {
            count = count.max(claim.used_ebs as usize);
        }
        vol.map.lebs.resize(count, None);
        vol.map.lebs[lnum] = Some(claim.data_at);
        vol.size = count as u64 * vol.map.leb_size;
        // Only a static volume's last LEB can be partly filled.
        if claim.is_static && lnum + 1 == count {
            let unused = vol.map.leb_size.saturating_sub(claim.data_size.into());
            vol.size -= unused;
        }
    }
    Ok(UbiDevice {
        peb_size: peb,
        pebs,
        mapped,
        volumes,
        empty: empty.into_values().collect(),
    })
}

/// Names by volume id, from whichever copy of the volume table is present.
fn volume_names<R: Read + Seek>(
    reader: &mut R,
    claims: &BTreeMap<(u32, u32), Claim>,
    leb_size: u64,
) -> Result<BTreeMap<u32, String>, FilesystemError> {
    let mut names = BTreeMap::new();
    let table = [0, 1]
        .iter()
        .find_map(|&lnum| claims.get(&(LAYOUT_VOLUME, lnum)));
    let Some(table) = table else {
        return Ok(names);
    };
    let count = (leb_size as usize / VTBL_RECORD).min(MAX_VOLUMES);
    let mut buf = vec![0u8; count * VTBL_RECORD];
    reader.seek(SeekFrom::Start(table.data_at))?;
    reader.read_exact(&mut buf)?;
    for (id, r) in buf.chunks(VTBL_RECORD).enumerate() {
        let len = usize::from(u16::from_be_bytes([r[14], r[15]]));
        if be32(r, 0) != 0 && len <= 127 && crc32_raw(&r[..168]) == be32(r, 168) {
            let name = String::from_utf8_lossy(&r[16..16 + len]).replace('/', "_");
            names.insert(id as u32, name);
        }
    }
    Ok(names)
}
