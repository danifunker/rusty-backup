//! Resize and move the logical partitions of an MBR extended partition, in place.
//!
//! Three records describe a logical partition's end: entry 0 of its own EBR, the link
//! (entry 1) in the EBR before it when it is not the first, and the MBR's extended entry
//! when the container ends with it. [`plan_logical_resize`] reads them and returns the
//! sectors to write; [`resize_logical_partition`] writes them. Only the 16-byte entries
//! change, so boot code, the disk signature and every other byte of each sector are kept.
//!
//! A partition that anything follows (another logical, a primary past it) is refused
//! before a byte is written: growing it would run over its neighbour. To move the
//! neighbours too, [`plan_logical_relayout`] rebuilds the whole chain from a layout.

use std::io::{Read, Seek, SeekFrom, Write};

use crate::mbr::{ebr_chain_sectors, lba_to_chs};
use crate::os2_lvm::{patch_dlat, plan_dlat, DlatChange};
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
    move_chs(s, slot, (old_start, old_end), (old_start, new_end));
}

/// [`move_chs_end`] for a slot whose start moves too: both CHS fields follow `new`.
fn move_chs(s: &mut [u8; 512], slot: usize, old: (u64, u64), new: (u64, u64)) {
    let o = TABLE + slot * ENTRY;
    let clamp = |lba: u64| u32::try_from(lba).unwrap_or(u32::MAX);
    let (start_chs, end_chs) = (chs_at(s, o + 1), chs_at(s, o + 5));
    let mut tries = vec![(end_chs.1 + 1, end_chs.2)];
    for h in [255, 240, 128, 64, 32, 16] {
        tries.extend([(h, 63), (h, 32)]);
    }
    let fits = |&(h, spt): &(u32, u32)| {
        spt > 0
            && lba_to_chs(clamp(old.0), h, spt) == start_chs
            && lba_to_chs(clamp(old.1), h, spt) == end_chs
    };
    let Some((heads, spt)) = tries.into_iter().find(fits) else {
        return;
    };
    for (at, lba) in [(o + 1, new.0), (o + 5, new.1)] {
        let (c, h, sct) = lba_to_chs(clamp(lba), heads, spt);
        s[at] = h as u8;
        s[at + 1] = ((c >> 2) & 0xC0) as u8 | (sct & 0x3F) as u8;
        s[at + 2] = c as u8;
    }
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
    let change = DlatChange {
        old_start: start_lba,
        new_start: start_lba,
        new_sectors: u64::from(new_sectors),
    };
    let disk = disk_size_bytes / 512;
    if let Some((lba, s)) = plan_dlat(reader, u64::from(ebr_lba), start_lba, &[change], disk)? {
        writes.push((lba * 512, s));
    }
    Ok(LogicalResizePlan {
        writes,
        number,
        old_sectors,
        new_sectors,
    })
}

/// A logical partition's new place: it starts at `old_start_lba` now.
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub struct LogicalChange {
    pub old_start_lba: u64,
    pub new_start_lba: u64,
    pub new_sectors: u64,
}

/// Plan moving and resizing any of the logical partitions, on a disk of `disk_size_bytes`.
///
/// Read the chain before any partition data moves: the EBR sectors are rebuilt from what is read
/// here, each kept at its old distance before its partition, so plan first and write afterwards.
pub fn plan_logical_relayout<R: Read + Seek>(
    reader: &mut R,
    changes: &[LogicalChange],
    disk_size_bytes: u64,
) -> Result<Vec<(u64, [u8; 512])>, PartitionError> {
    let mut mbr = read_sector(reader, 0)?;
    if mbr[510..] != [0x55, 0xAA] {
        return Err(bad("sector 0 has no MBR signature".into()));
    }
    let ext_slot = (0..4)
        .find(|&i| matches!(mbr[TABLE + i * ENTRY + 4], 0x05 | 0x0F | 0x85) && !slot_empty(&mbr, i))
        .ok_or_else(|| bad("the MBR has no extended partition".into()))?;
    let ext_start = u64::from(field(&mbr, ext_slot, 8));
    let ext_end = ext_start + u64::from(field(&mbr, ext_slot, 12));
    let chain = ebr_chain_sectors(reader, ext_start as u32)?;
    // (EBR LBA, sector, start, sectors) of each logical, in chain order.
    let mut logicals = Vec::new();
    for (ebr_lba, ebr) in &chain {
        if slot_empty(ebr, 0) {
            if logicals.is_empty() && chain.len() == 1 {
                break;
            }
            return Err(bad(format!(
                "the EBR at sector {ebr_lba} holds no partition; its chain is not one this can rewrite"
            )));
        }
        let start = u64::from(*ebr_lba) + u64::from(field(ebr, 0, 8));
        logicals.push((
            u64::from(*ebr_lba),
            *ebr,
            start,
            u64::from(field(ebr, 0, 12)),
        ));
    }
    for c in changes {
        if !logicals.iter().any(|l| l.2 == c.old_start_lba) {
            return Err(bad(format!(
                "no logical partition starts at sector {}",
                c.old_start_lba
            )));
        }
    }
    let placed: Vec<(u64, u64)> = logicals
        .iter()
        .map(|l| {
            changes
                .iter()
                .find(|c| c.old_start_lba == l.2)
                .map_or((l.2, l.3), |c| (c.new_start_lba, c.new_sectors))
        })
        .collect();
    let old_last_end = logicals.last().map_or(ext_start, |l| l.2 + l.3);
    let mut prev_end = ext_start;
    let mut ebrs = Vec::new();
    for (k, (l, &(start, sectors))) in logicals.iter().zip(&placed).enumerate() {
        let number = 5 + k;
        let gap = l.2 - l.0;
        let ebr = start.saturating_sub(gap);
        if k == 0 && ebr != ext_start {
            return Err(bad(format!(
                "partition {number} is the first logical: it stays at the start of its extended partition"
            )));
        }
        if sectors == 0 || (k > 0 && ebr < prev_end) || ebr < ext_start {
            return Err(bad(format!(
                "partition {number} at sector {start} ({sectors} sectors) would overlap the one before it"
            )));
        }
        if u32::try_from(sectors).is_err() || start + sectors > u64::from(u32::MAX) {
            return Err(bad(format!(
                "partition {number} would be past what an MBR entry holds (2 TiB)"
            )));
        }
        if (start + sectors) * 512 > disk_size_bytes {
            return Err(bad(format!(
                "partition {number} would end at byte {}, past the {disk_size_bytes}-byte disk",
                (start + sectors) * 512
            )));
        }
        prev_end = start + sectors;
        ebrs.push(ebr);
    }
    let new_last_end = prev_end.max(ext_start + 1);
    let new_ext_end = match ext_end <= old_last_end {
        true => new_last_end,
        false => ext_end.max(new_last_end),
    };
    for i in (0..4).filter(|&i| i != ext_slot && !slot_empty(&mbr, i)) {
        let s = u64::from(field(&mbr, i, 8));
        let e = s + u64::from(field(&mbr, i, 12));
        if s < new_ext_end && e > ext_start {
            return Err(bad(format!(
                "primary partition {} at sector {s} is in the extended partition's way",
                i + 1
            )));
        }
    }
    let mut writes = Vec::new();
    if new_ext_end != ext_end {
        set_field(&mut mbr, ext_slot, 12, (new_ext_end - ext_start) as u32);
        move_chs_end(&mut mbr, ext_slot, ext_start, ext_end - 1, new_ext_end - 1);
        writes.push((0, mbr));
    }
    for (k, l) in logicals.iter().enumerate() {
        let (start, sectors) = placed[k];
        let mut ebr = l.1;
        set_field(&mut ebr, 0, 12, sectors as u32);
        move_chs(
            &mut ebr,
            0,
            (l.2, l.2 + l.3 - 1),
            (start, start + sectors - 1),
        );
        if let Some(next) = logicals.get(k + 1) {
            let (ns, nsz) = placed[k + 1];
            let old_link = (next.0, next.2 + next.3 - 1);
            let new_link = (ebrs[k + 1], ns + nsz - 1);
            set_field(&mut ebr, 1, 8, (new_link.0 - ext_start) as u32);
            set_field(&mut ebr, 1, 12, (new_link.1 + 1 - new_link.0) as u32);
            move_chs(&mut ebr, 1, old_link, new_link);
        }
        if ebr != l.1 || ebrs[k] != l.0 {
            writes.push((ebrs[k] * 512, ebr));
        }
        let change = [DlatChange {
            old_start: l.2,
            new_start: start,
            new_sectors: sectors,
        }];
        let disk = disk_size_bytes / 512;
        if ebrs[k] != l.0 {
            // A moved EBR takes the rest of its track along, OS/2's DLAT included.
            for lba in l.0 + 1..l.2 {
                let mut s = read_sector(reader, lba)?;
                patch_dlat(&mut s, (l.0, ebrs[k]), &change, disk);
                if s.iter().any(|&b| b != 0) {
                    writes.push(((lba - l.0 + ebrs[k]) * 512, s));
                }
            }
        } else if let Some((lba, s)) = plan_dlat(reader, l.0, l.2, &change, disk)? {
            writes.push((lba * 512, s));
        }
    }
    Ok(writes)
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

    fn relayout(d: &mut [u8], changes: &[LogicalChange]) -> Result<usize, PartitionError> {
        let size = d.len() as u64;
        let writes = plan_logical_relayout(&mut Cursor::new(&d[..]), changes, size)?;
        for (at, sector) in &writes {
            d[*at as usize..*at as usize + 512].copy_from_slice(sector);
        }
        Ok(writes.len())
    }

    #[test]
    fn growing_the_first_logical_moves_the_second_and_its_ebr() {
        let mut d = disk(&[(4126, 20000), (24189, 10000)], None);
        relayout(
            &mut d,
            &[
                LogicalChange {
                    old_start_lba: 4126,
                    new_start_lba: 4126,
                    new_sectors: 30000,
                },
                LogicalChange {
                    old_start_lba: 24189,
                    new_start_lba: 34189,
                    new_sectors: 10000,
                },
            ],
        )
        .unwrap();
        assert_eq!(logicals(&d), vec![(4126, 30000), (34189, 10000)]);
        let mbr = Mbr::parse(d[..512].try_into().unwrap()).unwrap();
        assert_eq!(
            mbr.entries[1].start_lba + mbr.entries[1].total_sectors,
            44_189
        );
        let moved: [u8; 512] = d[34126 * 512..34127 * 512].try_into().unwrap();
        assert_eq!(
            field(&moved, 0, 8),
            63,
            "the EBR keeps its distance before its partition"
        );
    }

    #[test]
    fn a_relayout_with_nothing_changed_writes_nothing() {
        let mut d = disk(&[(4126, 20000), (24189, 10000)], None);
        assert_eq!(relayout(&mut d, &[]).unwrap(), 0);
    }

    #[test]
    fn a_relayout_refuses_overlap_a_moved_first_logical_and_a_primary_in_the_way() {
        let mut d = disk(&[(4126, 20000), (24189, 10000)], Some((40_000, 1000)));
        let before = d.clone();
        let grow = LogicalChange {
            old_start_lba: 4126,
            new_start_lba: 4126,
            new_sectors: 25000,
        };
        let e = relayout(&mut d, &[grow]).unwrap_err();
        assert!(e.to_string().contains("overlap"), "{e}");
        let first = LogicalChange {
            old_start_lba: 4126,
            new_start_lba: 5000,
            new_sectors: 20000,
        };
        let e = relayout(&mut d, &[first]).unwrap_err();
        assert!(e.to_string().contains("first logical"), "{e}");
        let push = LogicalChange {
            old_start_lba: 24189,
            new_start_lba: 34189,
            new_sectors: 10000,
        };
        let e = relayout(&mut d, &[push]).unwrap_err();
        assert!(e.to_string().contains("primary partition 3"), "{e}");
        assert!(d == before);
    }

    #[test]
    fn a_moved_ebr_carries_its_os2_drive_letter_table() {
        use crate::os2_lvm::{dlat_crc, is_dlat, DLAT_SIG1, DLAT_SIG2};
        let mut d = disk(&[(4126, 20000), (24189, 10000)], None);
        let mut t = [0u8; 512];
        t[0..4].copy_from_slice(&DLAT_SIG1.to_le_bytes());
        t[4..8].copy_from_slice(&DLAT_SIG2.to_le_bytes());
        t[0x1C] = 255;
        t[0x20] = 63;
        t[0x3C + 8..0x3C + 12].copy_from_slice(&10000u32.to_le_bytes());
        t[0x3C + 12..0x3C + 16].copy_from_slice(&24189u32.to_le_bytes());
        let crc = dlat_crc(&t);
        t[8..12].copy_from_slice(&crc.to_le_bytes());
        let at = (24126 + 62) * 512;
        d[at..at + 512].copy_from_slice(&t);
        relayout(
            &mut d,
            &[
                LogicalChange {
                    old_start_lba: 4126,
                    new_start_lba: 4126,
                    new_sectors: 30000,
                },
                LogicalChange {
                    old_start_lba: 24189,
                    new_start_lba: 34189,
                    new_sectors: 12000,
                },
            ],
        )
        .unwrap();
        let at = (34126 + 62) * 512;
        let moved: [u8; 512] = d[at..at + 512].try_into().unwrap();
        assert!(is_dlat(&moved));
        let get = |o: usize| u32::from_le_bytes(moved[o..o + 4].try_into().unwrap());
        assert_eq!((get(0x3C + 8), get(0x3C + 12)), (12000, 34189));
        assert_eq!(get(8), dlat_crc(&moved));
    }
}
