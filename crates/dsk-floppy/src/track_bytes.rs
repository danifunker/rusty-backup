//! Sector dumps that keep more than the sectors: TRS-80 JV3 and DMK, and the Oric `MFM_DISK`.
//!
//! - **JV3**: 2901 three-byte headers (track, sector, flags), a write-protect byte at 8703, then the
//!   sectors' data in header order. A second block of headers may follow the first block's data. An
//!   unused header has track and sector FFh and still owns data space. The size code is XORed: in use
//!   0-3 mean 256, 128, 1024, 512 bytes; unused 0-3 mean 512, 1024, 128, 256.
//! - **DMK**: a 16-byte header (tracks at 1, track length at 2, flags at 4), then the raw bytes of each
//!   track side. A track starts with 64 pointers to its address marks, bit 15 marking double density.
//!   Single-density bytes are stored twice unless flag 40h or 80h is set.
//! - **`MFM_DISK`** (Oric emulators): sides, tracks and geometry at 8, 12 and 16, then 6400 raw MFM
//!   bytes a track from 256. Geometry 1 stores side after side, 2 alternates them. It is laid out side
//!   after side, as the Oric's disk systems number their tracks.
//!
//! - **SAD** (SAM Coupe): `Aley's disk backup`, four bytes of geometry, then plain sectors.
//!
//! JV3 and DMK have no magic number, so a file is claimed only when its whole structure adds up.

use anyhow::{bail, Result};
use std::collections::{BTreeMap, HashSet};

use crate::imd::{lay_out, ImdDisk, RawSector};

const JV3_HEADERS: usize = 2901;
const JV3_DATA: usize = JV3_HEADERS * 3 + 1;
const DMK_HEADER: usize = 16;
const DMK_TABLE: usize = 128;
const ORIC_HEADER: usize = 256;
const ORIC_TRACK: usize = 6400;

const KIND_DATA: u8 = 1;
const KIND_DELETED: u8 = 3;
/// Added to a kind when the sector was recorded with a data error.
const WITH_ERROR: u8 = 4;

fn crc16(data: impl Iterator<Item = u8>) -> u16 {
    data.fold(0xFFFF, |crc, b| {
        (0..8).fold(crc ^ u16::from(b) << 8, |c, _| {
            (c << 1) ^ if c & 0x8000 != 0 { 0x1021 } else { 0 }
        })
    })
}

/// The JV3 sectors, or `None` when the headers do not describe `bytes`.
fn jv3_sectors(bytes: &[u8]) -> Option<Vec<RawSector>> {
    let mut out = Vec::new();
    let mut seen = HashSet::new();
    let mut block = 0;
    // Real files have one or two header blocks.
    for _ in 0..2 {
        let Some(head) = bytes.get(block..block + JV3_DATA) else {
            break;
        };
        if !matches!(head[JV3_DATA - 1], 0 | 0xFF) {
            return if out.is_empty() { None } else { Some(out) };
        }
        let mut at = block + JV3_DATA;
        for h in head[..JV3_DATA - 1].chunks_exact(3) {
            let (track, sector, flags) = (h[0], h[1], h[2]);
            let free = track == 0xFF && sector == 0xFF;
            let code = flags & 3;
            let size = match (free, code) {
                (false, 0) | (true, 3) => 256,
                (false, 1) | (true, 2) => 128,
                (false, 2) | (true, 1) => 1024,
                _ => 512,
            };
            if !free {
                let side = u32::from(flags >> 4 & 1);
                let data = bytes.get(at..at + size)?;
                if track > 95 || !seen.insert((track, side, sector)) {
                    return None;
                }
                // 60h is the data mark: 0 is normal in either density, the rest mark a directory.
                let deleted = flags & 0x60 != 0;
                let kind = if deleted { KIND_DELETED } else { KIND_DATA };
                out.push(RawSector {
                    cyl: track.into(),
                    side,
                    record: sector.into(),
                    size,
                    kind: kind + if flags & 8 != 0 { WITH_ERROR } else { 0 },
                    data: data.to_vec(),
                });
            }
            at += size;
        }
        block = at;
    }
    (out.len() >= 10).then_some(out)
}

pub fn looks_like_jv3(bytes: &[u8]) -> bool {
    jv3_sectors(bytes).is_some()
}

pub fn decode_jv3_bytes(bytes: &[u8]) -> Result<ImdDisk> {
    let Some(sectors) = jv3_sectors(bytes) else {
        bail!("JV3: the sector headers do not match the file");
    };
    finish("JV3", sectors)
}

fn finish(what: &str, sectors: Vec<RawSector>) -> Result<ImdDisk> {
    let marked = |s: &&RawSector| s.kind == KIND_DELETED || s.kind == KIND_DELETED + WITH_ERROR;
    let deleted = sectors.iter().filter(marked).count();
    let (header, comment) = (what.to_string(), String::new());
    lay_out(what, sectors, header, comment, BTreeMap::new(), deleted)
}

struct Dmk {
    tracks: usize,
    track_len: usize,
    sides: usize,
    /// Single-density bytes are stored once.
    single_copy: bool,
}

/// The DMK header when it accounts for a file of `len` bytes.
fn dmk_header(head: &[u8], len: u64) -> Option<Dmk> {
    let h = head.get(..DMK_HEADER)?;
    let track_len = usize::from(u16::from_le_bytes([h[2], h[3]]));
    let (tracks, sides) = (usize::from(h[1]), if h[4] & 0x10 != 0 { 1 } else { 2 });
    let ok = matches!(h[0], 0 | 0xFF)
        && (1..=96).contains(&tracks)
        && (DMK_TABLE + 1024..=0x4000).contains(&track_len)
        && h[5..].iter().all(|&b| b == 0)
        && (DMK_HEADER + tracks * sides * track_len) as u64 == len;
    ok.then_some(Dmk {
        tracks,
        track_len,
        sides,
        single_copy: h[4] & 0xC0 != 0,
    })
}

pub fn looks_like_dmk(head: &[u8], len: u64) -> bool {
    dmk_header(head, len).is_some()
}

/// The sector whose address mark is at `at`; every byte is stored `step` times.
fn sector_at(
    track: &[u8],
    at: usize,
    step: usize,
    mfm: bool,
    cyl: u32,
    side: u32,
) -> Option<RawSector> {
    let byte = |i: usize| track.get(at + i * step).copied();
    let sync = [0xA1u8; 3];
    let sync = if mfm { &sync[..] } else { &[] };
    let crc_ok = |from: usize, n: usize| -> Option<bool> {
        let body: Option<Vec<u8>> = (from..from + n).map(byte).collect();
        let stored = u16::from_be_bytes([byte(from + n)?, byte(from + n + 1)?]);
        Some(crc16(sync.iter().copied().chain(body?)) == stored)
    };
    if byte(0)? != 0xFE || !crc_ok(0, 5)? {
        return None;
    }
    let size = 128usize << (byte(4)? & 3);
    let mut sector = RawSector {
        cyl,
        side,
        record: byte(3)?.into(),
        size,
        kind: 0,
        data: Vec::new(),
    };
    // The data mark follows within the controller's window of about 43 bytes.
    let mark = (7..7 + 60).find(|&i| {
        let is_mark = matches!(byte(i), Some(0xF8..=0xFB));
        is_mark && (!mfm || (1..=3).all(|k| byte(i - k) == Some(0xA1)))
    });
    let Some(mark) = mark else {
        return Some(sector);
    };
    let Some(good) = crc_ok(mark, size + 1) else {
        return Some(sector);
    };
    let deleted = byte(mark)? != 0xFB;
    sector.kind = if deleted { KIND_DELETED } else { KIND_DATA };
    sector.kind += if good { 0 } else { WITH_ERROR };
    sector.data = (mark + 1..=mark + size).filter_map(byte).collect();
    Some(sector)
}

pub fn decode_dmk_bytes(bytes: &[u8]) -> Result<ImdDisk> {
    let Some(d) = dmk_header(bytes, bytes.len() as u64) else {
        bail!("DMK: the header does not match the file");
    };
    let mut sectors = Vec::new();
    for (i, track) in bytes[DMK_HEADER..].chunks_exact(d.track_len).enumerate() {
        let (cyl, side) = ((i / d.sides) as u32, (i % d.sides) as u32);
        for p in track[..DMK_TABLE].chunks_exact(2) {
            let p = u16::from_le_bytes([p[0], p[1]]);
            if p == 0 {
                break;
            }
            let mfm = p & 0x8000 != 0;
            let step = if mfm || d.single_copy { 1 } else { 2 };
            let at = usize::from(p & 0x3FFF);
            sectors.extend(sector_at(track, at, step, mfm, cyl, side));
        }
    }
    let mut disk = finish("DMK", sectors)?;
    disk.header = format!("DMK, {} tracks, {} side(s)", d.tracks, d.sides);
    Ok(disk)
}

const SAD_MAGIC: &[u8] = b"Aley's disk backup";
const SAD_HEADER: usize = 22;

pub fn looks_like_sad(head: &[u8]) -> bool {
    head.starts_with(SAD_MAGIC)
}

/// The sectors after a SAD header, side after side.
pub fn sad_payload(bytes: &[u8]) -> Result<&[u8]> {
    if !looks_like_sad(bytes) || bytes.len() < SAD_HEADER {
        bail!("SAD: no header");
    }
    let [sides, tracks, sectors, units] = [18, 19, 20, 21].map(|i| usize::from(bytes[i]));
    let len = sides * tracks * sectors * units * 64;
    match bytes.get(SAD_HEADER..SAD_HEADER + len) {
        Some(body) if len > 0 => Ok(body),
        _ => bail!("SAD: {sides}x{tracks}x{sectors} sectors do not fit the file"),
    }
}

pub fn looks_like_mfm_disk(head: &[u8]) -> bool {
    head.starts_with(b"MFM_DISK")
}

pub fn decode_mfm_disk_bytes(bytes: &[u8]) -> Result<ImdDisk> {
    if !looks_like_mfm_disk(bytes) || bytes.len() < ORIC_HEADER {
        bail!("MFM_DISK: no header");
    }
    let word = |o: usize| {
        u32::from_le_bytes([bytes[o], bytes[o + 1], bytes[o + 2], bytes[o + 3]]) as usize
    };
    let (sides, tracks, geometry) = (word(8), word(12), word(16));
    if !(1..=2).contains(&sides) || !(1..=128).contains(&tracks) || !(1..=2).contains(&geometry) {
        bail!("MFM_DISK: {sides} sides, {tracks} tracks, geometry {geometry} is no Oric disk");
    }
    let mut sectors = Vec::new();
    for (i, track) in bytes[ORIC_HEADER..].chunks(ORIC_TRACK).enumerate() {
        let (cyl, side) = match geometry {
            1 => (i % tracks, i / tracks),
            _ => (i / sides, i % sides),
        };
        if side >= sides || cyl >= tracks {
            break;
        }
        for at in 3..track.len() {
            if track[at] == 0xFE && track[at - 3..at] == [0xA1; 3] {
                sectors.extend(sector_at(track, at, 1, true, cyl as u32, side as u32));
            }
        }
    }
    // Side 1 starts after the last track in use, not after unformatted ones.
    let used = sectors.iter().map(|s| s.cyl).max().unwrap_or(0) + 1;
    for s in &mut sectors {
        s.cyl += s.side * used;
        s.side = 0;
    }
    finish("MFM_DISK", sectors)
}

#[cfg(test)]
mod tests {
    use super::*;

    fn fixture(name: &str) -> Vec<u8> {
        let root = env!("CARGO_MANIFEST_DIR");
        let raw = std::fs::read(format!("{root}/../../tests/fixtures/{name}.zst")).unwrap();
        zstd::decode_all(&raw[..]).unwrap()
    }

    #[test]
    fn every_trs80_container_gives_the_same_disk() {
        let jv1 = fixture("trs80/ldos-sd.jv1");
        let jv3 = fixture("trs80/ldos-sd.jv3");
        assert!(looks_like_jv3(&jv3) && !looks_like_jv3(&jv1));
        // Both JV3 files were written by MAME's floptool.
        let disk = decode_jv3_bytes(&jv3).unwrap();
        assert!(disk.image == jv1 && disk.faults.is_empty());
        let disk = decode_jv3_bytes(&fixture("trs80/newdos-dd.jv3")).unwrap();
        assert!(disk.image == fixture("trs80/newdos-dd.img"));
        for (dmk, flat) in [
            ("ldos-sd.dmk", "ldos-sd.jv1"),
            ("newdos-dd.dmk", "newdos-dd.img"),
        ] {
            let dmk = fixture(&format!("trs80/{dmk}"));
            assert!(looks_like_dmk(&dmk, dmk.len() as u64));
            assert!(!looks_like_dmk(&dmk, dmk.len() as u64 - 1));
            let disk = decode_dmk_bytes(&dmk).unwrap();
            assert!(disk.image == fixture(&format!("trs80/{flat}")), "{flat}");
            assert!(disk.faults.is_empty());
        }
    }

    #[test]
    fn a_damaged_dmk_sector_is_reported() {
        let mut dmk = fixture("trs80/newdos-dd.dmk");
        let at = DMK_HEADER + usize::from(u16::from_le_bytes([dmk[16], dmk[17]]) & 0x3FFF);
        dmk[at + 100] ^= 1;
        let disk = decode_dmk_bytes(&dmk).unwrap();
        assert_eq!(disk.faults.len(), 1);
        assert!(
            disk.image == {
                let mut want = fixture("trs80/newdos-dd.img");
                let bad = disk
                    .image
                    .iter()
                    .zip(&want)
                    .position(|(a, b)| a != b)
                    .unwrap();
                want[bad] ^= 1;
                want
            }
        );
    }

    #[test]
    fn a_sad_header_must_match_the_file() {
        let mut sad = [SAD_MAGIC, &[2, 80, 10, 8]].concat();
        sad.resize(SAD_HEADER + 819_200, 7);
        assert_eq!(sad_payload(&sad).unwrap().len(), 819_200);
        assert!(sad_payload(&sad[..sad.len() - 1]).is_err());
    }

    #[test]
    fn oric_tracks_come_out_side_after_side() {
        let flat = fixture("oric/sedoric.img");
        let disk = decode_mfm_disk_bytes(&fixture("oric/sedoric.dsk")).unwrap();
        assert!(disk.image == flat && disk.faults.is_empty());
    }
}
