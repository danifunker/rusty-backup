//! ICON / LEXICON hard disks: recognise the header block, and tell whether the QNX 2 entries in
//! its table count their starts from 0 (release 5.00) or 1 (release 4.10).

use std::io::{Read, Seek, SeekFrom};

const SECTOR: u64 = 512;

/// Whether a partition's first two blocks show it was never formatted: all zero apart from the
/// 16-byte stamp the ICON's `fdisk` leaves at the end of block 1 (seen on a real ST-251).
pub fn looks_unformatted(head: &[u8; 1024]) -> bool {
    head[..496].iter().all(|&b| b == 0) && head[512..].iter().all(|&b| b == 0)
}

/// Whether `sector0` is an ICON hard-disk header.
pub fn is_icon_header(sector0: &[u8]) -> bool {
    sector0.len() >= 512
        && sector0[0x10] == 0x02
        && sector0[0x2F] == 0x03
        && sector0[0x1FE..0x200] == [0x55, 0xAA]
}

/// How an ICON disk's QNX 2 entries (types 07-09) count their starts; the system release sets it.
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub enum StartBase {
    /// The entry names the QNX 2 volume's first sector: release 5.00.
    Zero,
    /// The entry names the sector after it: release 4.10 (LEXICON).
    One,
}

impl StartBase {
    pub fn other(self) -> Self {
        match self {
            StartBase::Zero => StartBase::One,
            StartBase::One => StartBase::Zero,
        }
    }

    pub fn label(self) -> &'static str {
        match self {
            StartBase::Zero => "0-based",
            StartBase::One => "1-based",
        }
    }

    /// The ICON system release that stores starts this way.
    pub fn release(self) -> &'static str {
        match self {
            StartBase::Zero => "5.00",
            StartBase::One => "4.10",
        }
    }

    /// The CLI spelling: `zero-based` / `one-based`.
    pub fn parse(s: &str) -> Option<Self> {
        match s.to_ascii_lowercase().as_str() {
            "zero-based" | "0-based" | "zero" | "0" => Some(StartBase::Zero),
            "one-based" | "1-based" | "one" | "1" => Some(StartBase::One),
            _ => None,
        }
    }
}

/// An ICON table's QNX 2 entries: (slot, stored start).
pub fn qnx2_entries(sector0: &[u8]) -> Vec<(usize, u32)> {
    (0..4)
        .filter_map(|i| {
            let e = &sector0[0x1BE + 16 * i..0x1BE + 16 * (i + 1)];
            let start = u32::from_le_bytes([e[8], e[9], e[10], e[11]]);
            (matches!(e[4], 0x07..=0x09) && start >= 1).then_some((i, start))
        })
        .collect()
}

/// Which convention an ICON disk's QNX 2 entries use, judged by where their roots are.
/// `None` for a disk that isn't ICON, has no formatted QNX 2 partition, or mixes the two.
pub fn start_base<R: Read + Seek>(r: &mut R) -> Option<StartBase> {
    let mut s0 = [0u8; 512];
    r.seek(SeekFrom::Start(0)).ok()?;
    r.read_exact(&mut s0).ok()?;
    if !is_icon_header(&s0) {
        return None;
    }
    let mut found = None;
    for (_, start) in qnx2_entries(&s0) {
        let at = u64::from(start) * SECTOR;
        let base = if qnx2fs::looks_like_qnx2(r, at) {
            StartBase::Zero
        } else if qnx2fs::looks_like_qnx2(r, at - SECTOR) {
            StartBase::One
        } else {
            continue;
        };
        if found.is_some_and(|f| f != base) {
            return None;
        }
        found = Some(base);
    }
    let _ = r.seek(SeekFrom::Start(0));
    found
}
