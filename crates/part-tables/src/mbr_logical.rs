//! Resize the last logical partition of an MBR extended partition, in place.
//!
//! Three records describe a logical partition's end: entry 0 of its own EBR, the link
//! (entry 1) in the EBR before it when it is not the first, and the MBR's extended entry
//! when the container ends with it. [`plan_logical_resize`] reads them and returns the
//! sectors to write; [`resize_logical_partition`] writes them. Only the 16-byte entries
//! change, so boot code, the disk signature and every other byte of each sector are kept.
//!
//! A partition that anything follows (another logical, a primary past it) is refused
//! before a byte is written: growing it would run over its neighbour, and moving the
//! neighbour is not this function's job.

use std::io::{Read, Seek, SeekFrom, Write};

use crate::mbr::{ebr_chain_sectors, lba_to_chs};
use crate::PartitionError;

const TABLE: usize = 446;
const ENTRY: usize = 16;

/// The sectors a logical resize writes, worked out before any of them is.
#[derive(Debug, Clone)]
pub struct LogicalResizePlan {
    /// `(byte offset, new sector)`, MBR first.
    pub writes: Vec<(u64, [u8; 512])>,
    /// The logical partition's number as tools count it: 5 for the first logical.
    pub number: usize,
    pub old_sectors: u32,
    pub new_sectors: u32,
}

fn bad(msg: String) -> PartitionError {
    PartitionError::InvalidMbr(msg)
}

fn read_sector<R: Read + Seek>(r: &mut R, lba: u64) -> Result<[u8; 512], PartitionError> {
    let mut s = [0u8; 512];
    r.seek(SeekFrom::Start(lba * 512))?;
    r.read_exact(&mut s)?;
    Ok(s)
}

fn field(s: &[u8; 512], slot: usize, at: usize) -> u32 {
    let o = TABLE + slot * ENTRY + at;
    u32::from_le_bytes([s[o], s[o + 1], s[o + 2], s[o + 3]])
}

fn set_field(s: &mut [u8; 512], slot: usize, at: usize, v: u32) {
    let o = TABLE + slot * ENTRY + at;
    s[o..o + 4].copy_from_slice(&v.to_le_bytes());
}

fn slot_empty(s: &[u8; 512], slot: usize) -> bool {
    s[TABLE + slot * ENTRY + 4] == 0 && field(s, slot, 8) == 0 && field(s, slot, 12) == 0
}

fn chs_at(s: &[u8; 512], o: usize) -> (u32, u32, u32) {
    let cyl = (u32::from(s[o + 1] & 0xC0) << 2) | u32::from(s[o + 2]);
    (cyl, u32::from(s[o]), u32::from(s[o + 1] & 0x3F))
}

/// Move a slot's CHS end to `new_end` with the geometry its old start and end were written in;
/// a CHS that no common geometry explains is left as it was rather than given a guessed one.
fn move_chs_end(s: &mut [u8; 512], slot: usize, old_start: u64, old_end: u64, new_end: u64) {
    let o = TABLE + slot * ENTRY;
    let clamp = |lba: u64| u32::try_from(lba).unwrap_or(u32::MAX);
    let (start_chs, end_chs) = (chs_at(s, o + 1), chs_at(s, o + 5));
    let mut tries = vec![(end_chs.1 + 1, end_chs.2)];
    for h in [255, 240, 128, 64, 32, 16] {
        tries.extend([(h, 63), (h, 32)]);
    }
    let fits = |&(h, spt): &(u32, u32)| {
        spt > 0
            && lba_to_chs(clamp(old_start), h, spt) == start_chs
            && lba_to_chs(clamp(old_end), h, spt) == end_chs
    };
    let Some((heads, spt)) = tries.into_iter().find(fits) else {
        return;
    };
    let (c, h, sct) = lba_to_chs(clamp(new_end), heads, spt);
    s[o + 5] = h as u8;
    s[o + 6] = ((c >> 2) & 0xC0) as u8 | (sct & 0x3F) as u8;
    s[o + 7] = c as u8;
}

/// Set primary entry `slot`'s sector count in an MBR sector, moving its CHS end the same way.
pub fn resize_primary_entry(mbr: &mut [u8; 512], slot: usize, new_sectors: u32) {
    let start = u64::from(field(mbr, slot, 8));
    let old_end = start + u64::from(field(mbr, slot, 12));
    set_field(mbr, slot, 12, new_sectors);
    if new_sectors > 0 && old_end > start {
        move_chs_end(
            mbr,
            slot,
            start,
            old_end - 1,
            start + u64::from(new_sectors) - 1,
        );
    }
}

/// Plan resizing the logical partition that starts at byte `partition_offset` to
/// `new_size_bytes`, on a disk of `disk_size_bytes`. Reads only; see the module docs.
pub fn plan_logical_resize<R: Read + Seek>(
    reader: &mut R,
    partition_offset: u64,
    new_size_bytes: u64,
    disk_size_bytes: u64,
) -> Result<LogicalResizePlan, PartitionError> {
    if partition_offset % 512 != 0 || new_size_bytes % 512 != 0 || new_size_bytes == 0 {
        return Err(bad(format!(
            "a logical partition is whole 512-byte sectors (offset {partition_offset}, size {new_size_bytes})"
        )));
    }
    let mut mbr = read_sector(reader, 0)?;
    if mbr[510..] != [0x55, 0xAA] {
        return Err(bad("sector 0 has no MBR signature".into()));
    }
    let ext_slot = (0..4)
        .find(|&i| matches!(mbr[TABLE + i * ENTRY + 4], 0x05 | 0x0F | 0x85) && !slot_empty(&mbr, i))
        .ok_or_else(|| bad("the MBR has no extended partition".into()))?;
    let ext_start = field(&mbr, ext_slot, 8);
    let ext_end = u64::from(ext_start) + u64::from(field(&mbr, ext_slot, 12));
    let chain = ebr_chain_sectors(reader, ext_start)?;

    let start_lba = partition_offset / 512;
    let mut found = None;
    let mut starts = Vec::new();
    for (k, (ebr_lba, ebr)) in chain.iter().enumerate() {
        if slot_empty(ebr, 0) {
            continue;
        }
        let abs = u64::from(*ebr_lba) + u64::from(field(ebr, 0, 8));
        starts.push((k, abs));
        if abs == start_lba {
            found = Some(k);
        }
    }
    let k = found.ok_or_else(|| {
        bad(format!(
            "no logical partition starts at sector {start_lba} of the extended partition"
        ))
    })?;
    let number = 5 + starts.iter().position(|(i, _)| *i == k).unwrap_or(0);
    if let Some((_, other)) = starts.iter().find(|(i, s)| *i != k && *s > start_lba) {
        return Err(bad(format!(
            "partition {number} is not the last logical partition: another starts after it, at sector {other}"
        )));
    }
    if k + 1 < chain.len() || !slot_empty(&chain[k].1, 1) {
        return Err(bad(format!(
            "the extended partition's EBR chain goes on past partition {number}"
        )));
    }
    for i in (0..4).filter(|&i| i != ext_slot && !slot_empty(&mbr, i)) {
        let s = u64::from(field(&mbr, i, 8));
        if s >= start_lba {
            return Err(bad(format!(
                "primary partition {} starts at sector {s}, after partition {number}",
                i + 1
            )));
        }
    }

    let (ebr_lba, mut ebr) = chain[k];
    let old_sectors = field(&ebr, 0, 12);
    let old_end = start_lba + u64::from(old_sectors);
    let new_sectors = u32::try_from(new_size_bytes / 512).map_err(|_| {
        bad(format!(
            "partition {number} would be past what an MBR entry holds (2 TiB)"
        ))
    })?;
    let new_end = start_lba + u64::from(new_sectors);
    if new_end * 512 > disk_size_bytes {
        return Err(bad(format!(
            "partition {number} would end at byte {}, past the {disk_size_bytes}-byte disk",
            new_end * 512
        )));
    }
    if new_end > u64::from(u32::MAX) {
        return Err(bad(format!(
            "partition {number} would end past sector 2^32, which an MBR cannot address"
        )));
    }

    let mut writes = Vec::new();
    // The container ends with its last logical unless it had room to spare past it.
    let new_ext_end = match ext_end <= old_end {
        true => new_end,
        false => ext_end.max(new_end),
    };
    if new_ext_end != ext_end {
        set_field(
            &mut mbr,
            ext_slot,
            12,
            (new_ext_end - u64::from(ext_start)) as u32,
        );
        move_chs_end(
            &mut mbr,
            ext_slot,
            u64::from(ext_start),
            ext_end - 1,
            new_ext_end - 1,
        );
        writes.push((0, mbr));
    }
    if k > 0 {
        let (prev_lba, mut prev) = chain[k - 1];
        let link_start = u64::from(ext_start) + u64::from(field(&prev, 1, 8));
        let link_end = link_start + u64::from(field(&prev, 1, 12));
        let new_link_end = match link_end <= old_end {
            true => new_end,
            false => link_end.max(new_end),
        };
        if new_link_end != link_end {
            set_field(&mut prev, 1, 12, (new_link_end - link_start) as u32);
            move_chs_end(&mut prev, 1, link_start, link_end - 1, new_link_end - 1);
            writes.push((u64::from(prev_lba) * 512, prev));
        }
    }
    set_field(&mut ebr, 0, 12, new_sectors);
    move_chs_end(&mut ebr, 0, start_lba, old_end - 1, new_end - 1);
    writes.push((u64::from(ebr_lba) * 512, ebr));
    Ok(LogicalResizePlan {
        writes,
        number,
        old_sectors,
        new_sectors,
    })
}

/// Resize the last logical partition, which starts at byte `partition_offset`, to
/// `new_size_bytes`. The filesystem inside is the caller's: this changes the table only.
pub fn resize_logical_partition<F: Read + Write + Seek>(
    file: &mut F,
    partition_offset: u64,
    new_size_bytes: u64,
    disk_size_bytes: u64,
    log_cb: &mut impl FnMut(&str),
) -> Result<LogicalResizePlan, PartitionError> {
    let plan = plan_logical_resize(file, partition_offset, new_size_bytes, disk_size_bytes)?;
    for (at, sector) in &plan.writes {
        file.seek(SeekFrom::Start(*at))?;
        file.write_all(sector)?;
    }
    file.flush()?;
    log_cb(&format!(
        "Logical partition {}: {} -> {} sectors ({} record(s) written)",
        plan.number,
        plan.old_sectors,
        plan.new_sectors,
        plan.writes.len()
    ));
    Ok(plan)
}

#[cfg(test)]
mod tests {
    use super::*;
    use crate::mbr::{parse_ebr_chain, Mbr};
    use std::io::Cursor;

    fn entry(s: &mut [u8; 512], slot: usize, ty: u8, start: u32, len: u32) {
        let o = TABLE + slot * ENTRY;
        s[o + 4] = ty;
        s[o + 8..o + 12].copy_from_slice(&start.to_le_bytes());
        s[o + 12..o + 16].copy_from_slice(&len.to_le_bytes());
        // A real geometry (255 x 63) so the CHS follows the size.
        for (at, lba) in [(1, start), (5, start + len - 1)] {
            let (c, h, sc) = lba_to_chs(lba, 255, 63);
            s[o + at] = h as u8;
            s[o + at + 1] = ((c >> 2) & 0xC0) as u8 | sc as u8;
            s[o + at + 2] = c as u8;
        }
    }

    /// A 64 MiB disk: a FAT primary, then an extended partition holding `logicals` (start, len).
    fn disk(logicals: &[(u32, u32)], after: Option<(u32, u32)>) -> Vec<u8> {
        let mut d = vec![0u8; 64 << 20];
        let mut mbr = [0u8; 512];
        for (i, b) in mbr.iter_mut().take(440).enumerate() {
            *b = (i % 251) as u8 + 1;
        }
        mbr[440..444].copy_from_slice(&0xC0FFEE11u32.to_le_bytes());
        entry(&mut mbr, 0, 0x06, 63, 4000);
        let ext_start = 4063;
        let ext_end = logicals.last().map_or(ext_start + 1, |l| l.0 + l.1);
        entry(&mut mbr, 1, 0x05, ext_start, ext_end - ext_start);
        if let Some((s, l)) = after {
            entry(&mut mbr, 2, 0x83, s, l);
        }
        mbr[510] = 0x55;
        mbr[511] = 0xAA;
        d[..512].copy_from_slice(&mbr);
        for (i, &(start, len)) in logicals.iter().enumerate() {
            let ebr_lba = match i {
                0 => ext_start,
                _ => start - 63,
            };
            let mut ebr = [0u8; 512];
            entry(&mut ebr, 0, 0x07, start - ebr_lba, len);
            if let Some(&(ns, nl)) = logicals.get(i + 1) {
                let next_ebr = ns - 63;
                entry(&mut ebr, 1, 0x05, next_ebr - ext_start, ns + nl - next_ebr);
            }
            ebr[510] = 0x55;
            ebr[511] = 0xAA;
            let at = ebr_lba as usize * 512;
            d[at..at + 512].copy_from_slice(&ebr);
        }
        d
    }

    fn logicals(d: &[u8]) -> Vec<(u32, u32)> {
        let mbr = Mbr::parse(d[..512].try_into().unwrap()).unwrap();
        let mut c = Cursor::new(d);
        parse_ebr_chain(&mut c, mbr.entries[1].start_lba)
            .unwrap()
            .iter()
            .map(|e| (e.start_lba, e.total_sectors))
            .collect()
    }

    #[test]
    fn grows_the_only_logical_and_its_container() {
        let mut d = disk(&[(4126, 20000)], None);
        let before = d[..446].to_vec();
        let size = d.len() as u64;
        let mut c = Cursor::new(&mut d[..]);
        resize_logical_partition(&mut c, 4126 * 512, 100_000 * 512, size, &mut |_| {}).unwrap();
        assert_eq!(logicals(&d), vec![(4126, 100_000)]);
        let mbr = Mbr::parse(d[..512].try_into().unwrap()).unwrap();
        assert_eq!(
            mbr.entries[1].start_lba + mbr.entries[1].total_sectors,
            104_126
        );
        assert_eq!(
            &d[..446],
            &before[..],
            "boot code and disk signature are kept"
        );
        let end = mbr.entries[1].chs_end;
        assert_eq!(
            (
                u32::from(end.cylinder),
                u32::from(end.head),
                u32::from(end.sector)
            ),
            lba_to_chs(104_125, 255, 63)
        );
    }

    #[test]
    fn grows_the_second_of_two_logicals_and_the_link_before_it() {
        let mut d = disk(&[(4126, 20000), (24189, 10000)], None);
        let size = d.len() as u64;
        let mut c = Cursor::new(&mut d[..]);
        let plan =
            resize_logical_partition(&mut c, 24189 * 512, 50_000 * 512, size, &mut |_| {}).unwrap();
        assert_eq!(plan.number, 6);
        assert_eq!(plan.writes.len(), 3);
        assert_eq!(logicals(&d), vec![(4126, 20000), (24189, 50_000)]);
        let first_ebr: [u8; 512] = d[4063 * 512..4064 * 512].try_into().unwrap();
        let link_start = 4063 + field(&first_ebr, 1, 8);
        assert_eq!(link_start + field(&first_ebr, 1, 12), 74_189);
    }

    #[test]
    fn shrinks_too() {
        let mut d = disk(&[(4126, 20000)], None);
        let size = d.len() as u64;
        let mut c = Cursor::new(&mut d[..]);
        resize_logical_partition(&mut c, 4126 * 512, 8000 * 512, size, &mut |_| {}).unwrap();
        assert_eq!(logicals(&d), vec![(4126, 8000)]);
    }

    #[test]
    fn refuses_a_logical_that_another_follows_and_writes_nothing() {
        let mut d = disk(&[(4126, 20000), (24189, 10000)], None);
        let before = d.clone();
        let size = d.len() as u64;
        let mut c = Cursor::new(&mut d[..]);
        let e = resize_logical_partition(&mut c, 4126 * 512, 30_000 * 512, size, &mut |_| {})
            .unwrap_err();
        assert!(e.to_string().contains("not the last logical"), "{e}");
        assert!(d == before);
    }

    #[test]
    fn refuses_when_a_primary_follows() {
        let mut d = disk(&[(4126, 20000)], Some((30_000, 1000)));
        let size = d.len() as u64;
        let mut c = Cursor::new(&mut d[..]);
        let e = resize_logical_partition(&mut c, 4126 * 512, 22_000 * 512, size, &mut |_| {})
            .unwrap_err();
        assert!(e.to_string().contains("primary partition 3"), "{e}");
    }

    #[test]
    fn refuses_past_the_disk_and_an_unknown_start() {
        let mut d = disk(&[(4126, 20000)], None);
        let size = d.len() as u64;
        let mut c = Cursor::new(&mut d[..]);
        assert!(plan_logical_resize(&mut c, 4126 * 512, size, size).is_err());
        assert!(plan_logical_resize(&mut c, 4000 * 512, 512, size).is_err());
    }

    #[test]
    fn keeps_a_container_that_already_reaches_further() {
        let mut d = disk(&[(4126, 20000)], None);
        // Give the container 40,000 spare sectors past its logical.
        let mut mbr: [u8; 512] = d[..512].try_into().unwrap();
        set_field(&mut mbr, 1, 12, 60_063);
        d[..512].copy_from_slice(&mbr);
        let size = d.len() as u64;
        let mut c = Cursor::new(&mut d[..]);
        let plan =
            resize_logical_partition(&mut c, 4126 * 512, 30_000 * 512, size, &mut |_| {}).unwrap();
        assert_eq!(plan.writes.len(), 1, "only the EBR changes");
    }
}
