//! Applesauce `.a2r` flux captures, versions 2 and 3.
//!
//! Layout (from Applesauce's published A2R 2.x and 3.x references): `"A2R2"` or
//! `"A2R3"`, `FF 0A 0D 0A`, then chunks of a 4-byte id, a u32 LE length and the
//! body. v3 keeps raw captures in `RWCP` chunks: version, resolution (u32,
//! picoseconds per tick), 11 reserved bytes, then records of `'C'`, capture type
//! (1 timing, 2 bits, 3 extended timing), location (u16), an index count and that
//! many u32 index positions, a u32 data length and the data, ending at `'X'`. v2
//! keeps them in `STRM`: location (u8, `FF` ends), type, u32 length, u32 loop
//! point, data, at a fixed 125 ns tick. Timing bytes are tick deltas where 255
//! adds 255 and continues. A location is `track * 2 + side`, except on a 5.25"
//! Apple drive (v3 drive type 1, v2 disk type 1), where it counts quarter tracks.
//! Every timing capture of a location, all revolutions, joins one [`FluxTrack`] so
//! the decoder has every copy to choose from. `SLVD`, `META` and others are skipped.

use super::FluxTrack;
use disk_core::bytes::{le16, le32};
use std::collections::BTreeMap;

const TAIL: [u8; 4] = [0xFF, 0x0A, 0x0D, 0x0A];

/// Whether `head` starts like an A2R v2 or v3 file.
pub fn looks_like_a2r(head: &[u8]) -> bool {
    head.len() >= 8 && matches!(&head[0..4], b"A2R2" | b"A2R3") && head[4..8] == TAIL
}

/// Tick deltas to nanoseconds; a 255 byte carries into the next one.
fn intervals(data: &[u8], ps_per_tick: u64, out: &mut Vec<u32>) {
    let mut ticks = 0u64;
    for &b in data {
        ticks += b as u64;
        if b != 255 {
            out.push(((ticks * ps_per_tick + 500) / 1000).min(u32::MAX as u64) as u32);
            ticks = 0;
        }
    }
}

/// `(cylinder, side)` of a capture location, or `None` for a quarter / half track.
fn place(location: u32, quarter_tracks: bool) -> Option<(u32, u32)> {
    if quarter_tracks {
        (location % 4 == 0).then_some((location / 4, 0))
    } else {
        Some((location / 2, location % 2))
    }
}

/// Every track's flux, all timing captures and revolutions back to back, in nanoseconds.
pub fn parse(data: &[u8]) -> Result<Vec<FluxTrack>, String> {
    if !looks_like_a2r(data) {
        return Err("not an A2R image".into());
    }
    let v3 = data[3] == b'3';
    let mut quarter_tracks = false;
    let mut by_place: BTreeMap<(u32, u32), Vec<u32>> = BTreeMap::new();
    let mut at = 8;
    while at + 8 <= data.len() {
        let id = &data[at..at + 4];
        let len = le32(data, at + 4).unwrap_or(0) as usize;
        let body = data
            .get(at + 8..at + 8 + len)
            .ok_or_else(|| format!("chunk {} at {at:#x} runs past the end", ascii(id)))?;
        match id {
            // v3 drive type 1 and v2 disk type 1 are the 5.25" Apple drive, in quarter tracks.
            b"INFO" => quarter_tracks = body.get(33) == Some(&1),
            b"RWCP" if v3 => rwcp(body, quarter_tracks, &mut by_place)?,
            b"STRM" if !v3 => strm(body, quarter_tracks, &mut by_place)?,
            _ => {}
        }
        at += 8 + len;
    }
    if by_place.is_empty() {
        return Err("no timing captures in the A2R image".into());
    }
    Ok(by_place
        .into_iter()
        .map(|((cyl, head), intervals_ns)| FluxTrack {
            cyl,
            head,
            intervals_ns,
        })
        .collect())
}

fn ascii(id: &[u8]) -> String {
    id.iter().map(|&b| b as char).collect()
}

/// The capture records of a v3 `RWCP` chunk.
fn rwcp(
    body: &[u8],
    quarter_tracks: bool,
    out: &mut BTreeMap<(u32, u32), Vec<u32>>,
) -> Result<(), String> {
    let ps = le32(body, 1).ok_or("RWCP header is short")? as u64;
    if ps == 0 {
        return Err("RWCP resolution is zero".into());
    }
    let mut at = 16;
    while let Some(&mark) = body.get(at) {
        if mark == b'X' {
            break;
        }
        if mark != b'C' {
            return Err(format!("RWCP: no capture mark at {at:#x}"));
        }
        let kind = body.get(at + 1).copied().ok_or("RWCP record is short")?;
        let location = le16(body, at + 2).ok_or("RWCP record is short")? as u32;
        let indexes = body.get(at + 4).copied().ok_or("RWCP record is short")? as usize;
        let size_at = at + 5 + indexes * 4;
        let size = le32(body, size_at).ok_or("RWCP record is short")? as usize;
        let flux = body
            .get(size_at + 4..size_at + 4 + size)
            .ok_or_else(|| format!("RWCP capture at {at:#x} runs past the chunk"))?;
        // Type 2 is the deprecated 4 us bitstream; only timing captures carry flux.
        if matches!(kind, 1 | 3) {
            if let Some(p) = place(location, quarter_tracks) {
                intervals(flux, ps, out.entry(p).or_default());
            }
        }
        at = size_at + 4 + size;
    }
    Ok(())
}

/// The capture records of a v2 `STRM` chunk, at its fixed 125 ns tick.
fn strm(
    body: &[u8],
    quarter_tracks: bool,
    out: &mut BTreeMap<(u32, u32), Vec<u32>>,
) -> Result<(), String> {
    let mut at = 0;
    while let Some(&location) = body.get(at) {
        if location == 0xFF {
            break;
        }
        let kind = body.get(at + 1).copied().ok_or("STRM record is short")?;
        let size = le32(body, at + 2).ok_or("STRM record is short")? as usize;
        let flux = body
            .get(at + 10..at + 10 + size)
            .ok_or_else(|| format!("STRM capture at {at:#x} runs past the chunk"))?;
        if matches!(kind, 1 | 3) {
            if let Some(p) = place(location as u32, quarter_tracks) {
                intervals(flux, 125_000, out.entry(p).or_default());
            }
        }
        at += 10 + size;
    }
    Ok(())
}

#[cfg(test)]
mod tests {
    use super::super::mfm::tests::{encode, sector};
    use super::*;

    fn chunk(id: &[u8; 4], body: &[u8]) -> Vec<u8> {
        let mut v = id.to_vec();
        v.extend_from_slice(&(body.len() as u32).to_le_bytes());
        v.extend_from_slice(body);
        v
    }

    fn ticks(ns: &[u32], ps: u64) -> Vec<u8> {
        let mut v = Vec::new();
        for &n in ns {
            let mut t = (n as u64 * 1000 + ps / 2) / ps;
            while t >= 255 {
                v.push(255);
                t -= 255;
            }
            v.push(t as u8);
        }
        v
    }

    fn info(drive_type: u8) -> Vec<u8> {
        let mut v = vec![1u8];
        v.extend_from_slice(&[b' '; 32]);
        v.extend_from_slice(&[drive_type, 0, 0, 0]);
        chunk(b"INFO", &v)
    }

    /// A v3 file with one RWCP chunk holding `captures` of `(type, location, flux ns)`.
    fn a2r3(captures: &[(u8, u16, Vec<u32>)]) -> Vec<u8> {
        let mut body = vec![1u8];
        body.extend_from_slice(&62_500u32.to_le_bytes());
        body.extend_from_slice(&[0; 11]);
        for (kind, loc, ns) in captures {
            let data = ticks(ns, 62_500);
            body.extend_from_slice(&[b'C', *kind]);
            body.extend_from_slice(&loc.to_le_bytes());
            body.push(1);
            body.extend_from_slice(&3_200_000u32.to_le_bytes());
            body.extend_from_slice(&(data.len() as u32).to_le_bytes());
            body.extend_from_slice(&data);
        }
        body.push(b'X');
        let mut f = b"A2R3".to_vec();
        f.extend_from_slice(&TAIL);
        f.extend(info(3));
        f.extend(chunk(b"META", b"title\tTest\n"));
        f.extend(chunk(b"RWCP", &body));
        f
    }

    #[test]
    fn v3_timing_captures_join_per_location_and_bits_are_skipped() {
        let f = a2r3(&[
            (1, 3, vec![4000, 6000, 20_000]),
            (2, 3, vec![8000]),
            (3, 3, vec![2000]),
            (1, 0, vec![4000]),
        ]);
        let t = parse(&f).unwrap();
        assert_eq!(t.len(), 2);
        assert_eq!(
            (t[0].cyl, t[0].head, t[0].intervals_ns.clone()),
            (0, 0, vec![4000])
        );
        assert_eq!((t[1].cyl, t[1].head), (1, 1));
        assert_eq!(t[1].intervals_ns, vec![4000, 6000, 20_000, 2000]);
    }

    #[test]
    fn v2_stream_records_use_a_125ns_tick() {
        let mut strm = Vec::new();
        for (loc, kind, ns) in [(5u8, 1u8, vec![4000u32, 40_000]), (2, 2, vec![4000])] {
            let data = ticks(&ns, 125_000);
            strm.extend_from_slice(&[loc, kind]);
            strm.extend_from_slice(&(data.len() as u32).to_le_bytes());
            strm.extend_from_slice(&0u32.to_le_bytes());
            strm.extend_from_slice(&data);
        }
        strm.push(0xFF);
        let mut f = b"A2R2".to_vec();
        f.extend_from_slice(&TAIL);
        f.extend(info(2));
        f.extend(chunk(b"STRM", &strm));
        let t = parse(&f).unwrap();
        assert_eq!(t.len(), 1);
        assert_eq!((t[0].cyl, t[0].head), (2, 1));
        assert_eq!(t[0].intervals_ns, vec![4000, 40_000]);
    }

    #[test]
    fn apple_525_locations_are_quarter_tracks() {
        assert_eq!(place(8, true), Some((2, 0)));
        assert_eq!(place(9, true), None);
        assert_eq!(place(9, false), Some((4, 1)));
    }

    #[test]
    fn an_mfm_disk_decodes_through_a2r() {
        let mut caps = Vec::new();
        for loc in 0..4u16 {
            let (c, side) = ((loc / 2) as u8, (loc % 2) as u8);
            let mut stream = Vec::new();
            for r in 1..=2u8 {
                stream.extend(sector(c, 0xF0 + side * 2, r, &[loc as u8 * 4 + r; 512]));
            }
            stream.extend([(0x4E, false); 40]);
            caps.push((1, loc, encode(&stream, 1000)));
        }
        let d = super::super::decode_disk(&parse(&a2r3(&caps)).unwrap()).unwrap();
        assert_eq!((d.cylinders, d.heads, d.sectors_per_track), (2, 2, 2));
        assert!(d.faults.is_empty(), "{:?}", d.faults);
        assert_eq!(d.image[512 * 3], 4 + 2);
    }

    #[test]
    fn rejects_other_files() {
        assert!(parse(b"A2R1\xFF\x0A\x0D\x0A").is_err());
        assert!(!looks_like_a2r(b"WOZ2\xFF\x0A\x0D\x0A"));
    }
}
