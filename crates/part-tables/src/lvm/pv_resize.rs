//! What AIX and HP-UX share when a single-disk volume group's physical volume changes size.
//!
//! A shrink first moves every extent that lies past the new end into a free extent below it,
//! taken in (LV, logical extent) order so a moved LV stays in one run where it can. Data is
//! copied before any metadata is written, so a stop part-way leaves the old map, which still
//! describes every extent, in force. A pinned LV (a boot image the firmware finds by its
//! sector) never moves; one past the new end refuses the shrink.

use std::collections::{BTreeSet, HashMap};
use std::io::{self, Read, Seek, SeekFrom, Write};

/// One physical extent's owner, `(LV number, logical extent)`, or `None` when it is free.
pub type ExtentMap = Vec<Option<(u16, u32)>>;

pub(super) fn invalid(msg: String) -> io::Error {
    io::Error::new(io::ErrorKind::InvalidInput, msg)
}

/// The fewest extents the map fits in once extents move: every used one, and the pinned in place.
pub fn floor_extents(map: &[Option<(u16, u32)>], pinned: &dyn Fn(u16) -> bool) -> usize {
    let used = map.iter().filter(|e| e.is_some()).count();
    let last_pinned = map
        .iter()
        .rposition(|e| e.is_some_and(|(lv, _)| pinned(lv)))
        .map_or(0, |i| i + 1);
    used.max(last_pinned)
}

/// `(from, to)` extent moves that empty everything at or past `new_count`.
pub fn plan_moves(
    map: &[Option<(u16, u32)>],
    new_count: usize,
    pinned: &dyn Fn(u16) -> bool,
    name: &dyn Fn(u16) -> String,
) -> io::Result<Vec<(usize, usize)>> {
    let mut sources: Vec<(u16, u32, usize)> = map
        .iter()
        .enumerate()
        .skip(new_count)
        .filter_map(|(i, e)| e.map(|(lv, le)| (lv, le, i)))
        .collect();
    if let Some(&(lv, _, _)) = sources.iter().find(|s| pinned(s.0)) {
        return Err(invalid(format!(
            "{} is the boot image the firmware finds by its place, and it lies past the new end",
            name(lv)
        )));
    }
    sources.sort_unstable();
    let mut free: BTreeSet<usize> = (0..new_count.min(map.len()))
        .filter(|&i| map[i].is_none())
        .collect();
    if sources.len() > free.len() {
        return Err(invalid(format!(
            "{} extents in use would need {} free ones below the new end, and there are {}",
            sources.len(),
            sources.len(),
            free.len()
        )));
    }
    let mut at: HashMap<(u16, u32), usize> = map
        .iter()
        .enumerate()
        .take(new_count)
        .filter_map(|(i, e)| e.map(|k| (k, i)))
        .collect();
    let mut moves = Vec::new();
    for (k, &(lv, le, from)) in sources.iter().enumerate() {
        // Right after the LV's previous extent when that is free, so the LV stays in one run.
        let next = le
            .checked_sub(1)
            .and_then(|p| at.get(&(lv, p)))
            .map(|&p| p + 1)
            .filter(|n| free.contains(n));
        // Else the first hole that takes every extent of this LV still to move.
        let want = sources[k..].iter().take_while(|s| s.0 == lv).count();
        let to = match next {
            Some(n) => n,
            None => first_run(&free, want).unwrap_or(*free.iter().next().expect("counted above")),
        };
        free.remove(&to);
        at.insert((lv, le), to);
        moves.push((from, to));
    }
    Ok(moves)
}

/// The start of the first run of `len` consecutive free extents.
fn first_run(free: &BTreeSet<usize>, len: usize) -> Option<usize> {
    let mut start = None;
    let mut prev = None;
    for &i in free {
        if prev.map_or(true, |p: usize| i != p + 1) {
            start = Some(i);
        }
        prev = Some(i);
        if let Some(s) = start.filter(|&s| i + 1 - s >= len) {
            return Some(s);
        }
    }
    None
}

/// Copy `len` bytes from `from` to `to` on the disk, a megabyte at a time.
pub fn copy_bytes<F: Read + Write + Seek>(
    f: &mut F,
    from: u64,
    to: u64,
    len: u64,
) -> io::Result<()> {
    let mut buf = vec![0u8; 1 << 20];
    let mut done = 0u64;
    while done < len {
        let n = (len - done).min(buf.len() as u64) as usize;
        f.seek(SeekFrom::Start(from + done))?;
        f.read_exact(&mut buf[..n])?;
        f.seek(SeekFrom::Start(to + done))?;
        f.write_all(&buf[..n])?;
        done += n as u64;
    }
    Ok(())
}

/// Read `len` bytes at `at`.
pub fn read_at<F: Read + Seek>(f: &mut F, at: u64, len: usize) -> io::Result<Vec<u8>> {
    let mut buf = vec![0u8; len];
    f.seek(SeekFrom::Start(at))?;
    f.read_exact(&mut buf)?;
    Ok(buf)
}

/// Write `data` at `at`.
pub fn write_at<F: Write + Seek>(f: &mut F, at: u64, data: &[u8]) -> io::Result<()> {
    f.seek(SeekFrom::Start(at))?;
    f.write_all(data)
}

/// Where a physical volume can go: its smallest and largest disk sizes, in bytes.
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub struct PvBounds {
    pub floor: u64,
    pub ceiling: u64,
}

#[cfg(test)]
mod tests {
    use super::*;

    #[test]
    fn moves_the_tail_into_the_lowest_holes_in_lv_order() {
        let map: ExtentMap = vec![
            Some((1, 0)),
            None,
            Some((2, 0)),
            None,
            Some((3, 1)),
            Some((3, 0)),
        ];
        let none = |_: u16| false;
        assert_eq!(floor_extents(&map, &none), 4);
        let moves = plan_moves(&map, 4, &none, &|lv| format!("lv{lv}")).unwrap();
        assert_eq!(
            moves,
            vec![(5, 1), (4, 3)],
            "no hole takes both of lv3's extents"
        );
        assert!(plan_moves(&map, 3, &none, &|lv| format!("lv{lv}")).is_err());
    }

    #[test]
    fn a_pinned_lv_holds_the_floor_and_refuses_to_move() {
        let map: ExtentMap = vec![None, None, Some((1, 0)), None, Some((5, 0))];
        let pinned = |lv: u16| lv == 5;
        assert_eq!(floor_extents(&map, &pinned), 5);
        let err = plan_moves(&map, 3, &pinned, &|_| "hd5".to_string()).unwrap_err();
        assert!(err.to_string().contains("hd5"));
    }
}
