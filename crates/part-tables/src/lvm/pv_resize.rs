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

/// How one LV grows: other LVs' extents moved out of its way, then its new extents in order.
#[derive(Debug, Clone, PartialEq, Eq)]
pub struct GrowPlan {
    pub moves: Vec<(usize, usize)>,
    pub added: Vec<usize>,
}

/// Grow `lv` from `old` to `new` extents in `map`; a contiguous LV takes the extents right after
/// its last, moving whatever else sits there. A pinned LV in the way refuses, unless `movable`
/// lets it go whole to a free run of its own (swap, which only its start names).
#[allow(clippy::too_many_arguments)]
pub fn plan_grow(
    map: &[Option<(u16, u32)>],
    lv: u16,
    old: u32,
    new: u32,
    contiguous: bool,
    pinned: &dyn Fn(u16) -> bool,
    movable: &dyn Fn(u16) -> bool,
    name: &dyn Fn(u16) -> String,
) -> io::Result<GrowPlan> {
    let add = new.saturating_sub(old) as usize;
    let mut free: BTreeSet<usize> = (0..map.len()).filter(|&i| map[i].is_none()).collect();
    let last = map
        .iter()
        .position(|e| *e == Some((lv, old.saturating_sub(1))));
    if add == 0 {
        return Ok(GrowPlan {
            moves: Vec::new(),
            added: Vec::new(),
        });
    }
    if !contiguous {
        if add > free.len() {
            return Err(invalid(format!(
                "{} needs {add} more extents and {} are free",
                name(lv),
                free.len()
            )));
        }
        let mut added = Vec::new();
        // Straight after its last extent first, so the LV stays in one run.
        let mut next = last.map(|l| l + 1);
        while added.len() < add {
            let to = match next.filter(|n| free.contains(n)) {
                Some(n) => n,
                None => first_run(&free, add - added.len())
                    .unwrap_or(*free.iter().next().expect("counted above")),
            };
            free.remove(&to);
            added.push(to);
            next = Some(to + 1);
        }
        return Ok(GrowPlan {
            moves: Vec::new(),
            added,
        });
    }
    let start = last.map_or(0, |l| l + 1);
    let range = start..start + add;
    if range.end > map.len() {
        return Err(invalid(format!(
            "{} is contiguous and {add} more extents after it would pass the disk's end",
            name(lv)
        )));
    }
    let mut moves = Vec::new();
    let mut in_way: Vec<usize> = range.clone().filter(|&i| map[i].is_some()).collect();
    let mut outside: BTreeSet<usize> = free
        .iter()
        .copied()
        .filter(|i| !range.contains(i))
        .collect();
    let mut whole: Vec<u16> = Vec::new();
    for &i in &in_way {
        let (other, _) = map[i].expect("filtered");
        if pinned(other) && !whole.contains(&other) {
            if !movable(other) {
                return Err(invalid(format!(
                    "{} is contiguous and {} (also contiguous) follows it",
                    name(lv),
                    name(other)
                )));
            }
            whole.push(other);
        }
    }
    // A movable contiguous LV goes whole to the first free run that holds it.
    for &other in &whole {
        let mut ext: Vec<(u32, usize)> = (0..map.len())
            .filter_map(|i| map[i].filter(|e| e.0 == other).map(|e| (e.1, i)))
            .collect();
        ext.sort_unstable();
        let to = first_run(&outside, ext.len()).ok_or_else(|| {
            invalid(format!(
                "{} must move out of {}'s way and no free run of {} extents holds it",
                name(other),
                name(lv),
                ext.len()
            ))
        })?;
        for (k, &(_, from)) in ext.iter().enumerate() {
            outside.remove(&(to + k));
            moves.push((from, to + k));
            if !range.contains(&from) {
                outside.insert(from);
            }
        }
        in_way.retain(|&i| map[i].map(|e| e.0) != Some(other));
    }
    if in_way.len() > outside.len() {
        return Err(invalid(format!(
            "{} needs {add} extents after it, and the {} in use there have nowhere to go",
            name(lv),
            in_way.len()
        )));
    }
    for &from in &in_way {
        let to = *outside.iter().next().expect("counted above");
        outside.remove(&to);
        moves.push((from, to));
    }
    Ok(GrowPlan {
        moves,
        added: range.collect(),
    })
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

/// What sizes a physical volume: how many extents a disk of a given size holds.
#[derive(Debug, Clone, Copy, PartialEq, Eq, serde::Serialize, serde::Deserialize)]
pub struct PvGeometry {
    pub extent_bytes: u64,
    /// Bytes before extent 0 (labels, VGDAs) and after the last (AIX's bad-block pool).
    pub head_bytes: u64,
    pub tail_bytes: u64,
    pub max_extents: usize,
    /// HP-UX: pvcreate also leaves a defect directory of one entry per 8 MiB, less one.
    pub hpux: bool,
}

impl PvGeometry {
    /// The extents a disk of `disk` bytes holds.
    pub fn extents_for(&self, disk: u64) -> usize {
        let defects = match self.hpux {
            true => ((disk >> 10) >> 13).saturating_sub(1) << 10,
            false => 0,
        };
        let room = disk.saturating_sub(self.head_bytes + self.tail_bytes + defects);
        ((room / self.extent_bytes.max(1)) as usize).min(self.max_extents)
    }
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
    fn a_grow_follows_the_lv_and_a_contiguous_one_moves_its_neighbour() {
        let map: ExtentMap = vec![Some((1, 0)), Some((2, 0)), None, Some((3, 0)), None, None];
        let none = |_: u16| false;
        let name = |lv: u16| format!("lv{lv}");
        let g = plan_grow(&map, 2, 1, 3, false, &none, &none, &name).unwrap();
        assert_eq!(g.added, vec![2, 4], "after lv2's last, then the next hole");
        let g = plan_grow(&map, 1, 1, 3, true, &none, &none, &name).unwrap();
        assert_eq!(g.added, vec![1, 2]);
        assert_eq!(
            g.moves,
            vec![(1, 4)],
            "lv2 leaves the range for a free extent past it"
        );
        let pin = |lv: u16| lv == 2;
        assert!(plan_grow(&map, 1, 1, 2, true, &pin, &none, &name).is_err());
        let g = plan_grow(&map, 1, 1, 2, true, &pin, &pin, &name).unwrap();
        assert_eq!(
            (g.added.clone(), g.moves),
            (vec![1], vec![(1, 2)]),
            "lv2 moves whole"
        );
        assert!(
            plan_grow(&map, 3, 1, 4, true, &none, &none, &name).is_err(),
            "past the end"
        );
        assert!(
            plan_grow(&map, 2, 1, 5, false, &none, &none, &name).is_err(),
            "3 free"
        );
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
