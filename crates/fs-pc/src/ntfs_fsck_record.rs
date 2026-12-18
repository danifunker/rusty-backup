//! Per-record MFT checks for NTFS fsck (Phase 2 of `docs/ntfs_fsck_plan.md`).
//!
//! Pure functions over one record's bytes, so every rule is testable without a
//! volume. [`classify`] and [`check_fixup`] look at the record as stored;
//! [`check_record`] takes it after the fixup is applied and checks:
//!
//! - **Header**: the update sequence array's place and size, bytes-allocated
//!   equal to the record size, the attribute offset, bytes-in-use (8-aligned,
//!   and exactly the end marker's offset + 8, as Windows writes it; see R-050),
//!   and on 3.1 headers the record's own number.
//! - **Attributes**: each header inside bytes-in-use with a sane length, types
//!   in ascending order, names and resident values inside their attribute,
//!   instance ids unique and below the header's next-instance counter.
//! - **Non-resident attributes**: the mapping pairs decode inside the
//!   attribute, cover exactly `last_vcn - start_vcn + 1` clusters, and the
//!   first fragment's sizes hold `initialized <= data <= allocated`, with the
//!   allocation a whole number of clusters (and equal to the runs when the
//!   attribute cannot continue in another record).
//!
//! Findings carry a code and a short detail; `ntfs_fsck` aggregates them.

/// A record's byte pattern before any parsing.
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub(crate) enum RawState {
    /// All zeros: never initialised.
    Empty,
    /// `BAAD`: Windows found a torn multi-sector write here.
    Baad,
    /// `FILE`.
    File,
    /// Anything else.
    Garbage,
}

pub(crate) fn classify(raw: &[u8]) -> RawState {
    match raw.get(0..4) {
        Some(b"FILE") => RawState::File,
        Some(b"BAAD") => RawState::Baad,
        _ if raw.iter().all(|&b| b == 0) => RawState::Empty,
        _ => RawState::Garbage,
    }
}

/// One problem in one record.
#[derive(Debug, Clone, PartialEq, Eq)]
pub(crate) struct Finding {
    pub(crate) code: &'static str,
    pub(crate) detail: String,
}

impl Finding {
    /// True when the record's run lists cannot be trusted, so its clusters are unknown.
    pub(crate) fn untraceable(&self) -> bool {
        matches!(
            self.code,
            "AttributeOverrun" | "RunListMalformed" | "RunListOverrun" | "RecordAttrOffset"
        )
    }
}

fn u16_at(b: &[u8], o: usize) -> u16 {
    u16::from_le_bytes([b[o], b[o + 1]])
}

fn u32_at(b: &[u8], o: usize) -> u32 {
    u32::from_le_bytes([b[o], b[o + 1], b[o + 2], b[o + 3]])
}

fn u64_at(b: &[u8], o: usize) -> u64 {
    u64::from_le_bytes(b[o..o + 8].try_into().unwrap())
}

/// Check the update sequence array of a record as stored (before the fixup is applied).
pub(crate) fn check_fixup(raw: &[u8]) -> Result<(), Finding> {
    let bad = |detail: String| Finding {
        code: "RecordFixupMismatch",
        detail,
    };
    if raw.len() < 0x30 {
        return Err(bad("record shorter than its header".into()));
    }
    let (ofs, count) = (u16_at(raw, 4) as usize, u16_at(raw, 6) as usize);
    if count != raw.len() / 512 + 1 || ofs % 2 != 0 || ofs + 2 * count > raw.len() {
        return Err(bad(format!("update sequence array at {ofs:#x} x {count}")));
    }
    let usn = u16_at(raw, ofs);
    for i in 1..count {
        let end = i * 512 - 2;
        if u16_at(raw, end) != usn {
            return Err(bad(format!(
                "block {i} ends {:#06x}, expected {usn:#06x}",
                u16_at(raw, end)
            )));
        }
    }
    Ok(())
}

/// Check a fixed-up, in-use `FILE` record numbered `rec_num`.
pub(crate) fn check_record(rec: &[u8], rec_num: u64, cluster_size: u64) -> Vec<Finding> {
    let mut out = Vec::new();
    let mut f = |code: &'static str, detail: String| out.push(Finding { code, detail });
    let size = rec.len();
    let (usa_ofs, usa_count) = (u16_at(rec, 4) as usize, u16_at(rec, 6) as usize);
    let attrs_off = u16_at(rec, 0x14) as usize;
    let in_use = u32_at(rec, 0x18) as usize;
    let allocated = u32_at(rec, 0x1C) as usize;
    // The whole reference: an extension of $MFT names record 0 with a non-zero sequence.
    let base_ref = u64_at(rec, 0x20);
    let next_instance = u16_at(rec, 0x28);

    if allocated != size {
        f(
            "RecordAllocatedSize",
            format!("says {allocated:#x}, records are {size:#x}"),
        );
    }
    // A 3.1 header puts the update sequence array at 0x30 and the record's own number at 0x2C.
    if usa_ofs == 0x30 && u32_at(rec, 0x2C) as u64 != rec_num & 0xFFFF_FFFF {
        f(
            "RecordNumberMismatch",
            format!("header says {}", u32_at(rec, 0x2C)),
        );
    }
    if in_use > size || in_use % 8 != 0 {
        f("RecordBytesInUse", format!("bytes in use {in_use:#x}"));
        return out;
    }
    if attrs_off % 8 != 0 || attrs_off < usa_ofs + 2 * usa_count || attrs_off + 4 > in_use {
        f(
            "RecordAttrOffset",
            format!("first attribute at {attrs_off:#x}"),
        );
        return out;
    }

    let mut pos = attrs_off;
    let mut prev_type = 0u32;
    let mut instances: Vec<u16> = Vec::new();
    let mut has_list = false;
    let mut end_at = None;
    while pos + 4 <= in_use {
        let atype = u32_at(rec, pos);
        if atype == 0xFFFF_FFFF {
            end_at = Some(pos);
            break;
        }
        let len = if pos + 8 <= in_use {
            u32_at(rec, pos + 4) as usize
        } else {
            0
        };
        if len < 0x18 || len % 8 != 0 || pos + len > in_use {
            f(
                "AttributeOverrun",
                format!("type {atype:#x} at {pos:#x}, length {len:#x}"),
            );
            return out;
        }
        let a = &rec[pos..pos + len];
        if atype < prev_type {
            f(
                "AttributeOrder",
                format!("type {atype:#x} after {prev_type:#x}"),
            );
        }
        prev_type = atype;
        has_list |= atype == 0x20;
        let (name_len, name_off) = (a[9] as usize, u16_at(a, 10) as usize);
        if name_len > 0 && name_off + 2 * name_len > len {
            f("AttributeName", format!("type {atype:#x} at {pos:#x}"));
        }
        let instance = u16_at(a, 14);
        if instances.contains(&instance) {
            f("AttributeInstanceDuplicate", format!("instance {instance}"));
        } else if instance >= next_instance {
            f(
                "AttributeInstanceRange",
                format!("instance {instance}, next is {next_instance}"),
            );
        }
        instances.push(instance);
        match a[8] {
            0 => {
                let (vlen, voff) = (u32_at(a, 16) as usize, u16_at(a, 20) as usize);
                if voff + vlen > len {
                    f(
                        "AttributeValueOverrun",
                        format!("type {atype:#x} at {pos:#x}"),
                    );
                }
            }
            1 if len >= 0x40 => check_non_resident(a, atype, cluster_size, &mut f),
            _ => f(
                "AttributeOverrun",
                format!("type {atype:#x} at {pos:#x}: bad header"),
            ),
        }
        pos += len;
    }
    match end_at {
        None => f(
            "AttributeOverrun",
            "no end marker inside bytes in use".into(),
        ),
        Some(e) if e + 8 != in_use => f(
            "RecordBytesInUse",
            format!("bytes in use {in_use:#x}, end marker at {e:#x}"),
        ),
        Some(_) => {}
    }
    // Only a base record with no attribute list holds every fragment of its attributes.
    if base_ref != 0 || has_list {
        out.retain(|x| x.code != "AttributeAllocatedSize");
    }
    out
}

fn check_non_resident(
    a: &[u8],
    atype: u32,
    cluster_size: u64,
    f: &mut impl FnMut(&'static str, String),
) {
    let start = u64_at(a, 16) as i64;
    let last = u64_at(a, 24) as i64;
    let mp = u16_at(a, 32) as usize;
    let (alloc, data, init) = (u64_at(a, 40), u64_at(a, 48), u64_at(a, 56));
    if mp < 0x40 || mp >= a.len() {
        f(
            "RunListOverrun",
            format!("type {atype:#x}: mapping pairs at {mp:#x}"),
        );
        return;
    }
    let mut p = mp;
    let mut clusters: i64 = 0;
    let mut lcn: i64 = 0;
    loop {
        if p >= a.len() {
            f("RunListOverrun", format!("type {atype:#x}: no terminator"));
            return;
        }
        let h = a[p];
        if h == 0 {
            break;
        }
        let (lb, ob) = ((h & 0x0F) as usize, (h >> 4) as usize);
        if lb == 0 || lb > 8 || ob > 8 {
            f(
                "RunListMalformed",
                format!("type {atype:#x}: header byte {h:#04x}"),
            );
            return;
        }
        if p + 1 + lb + ob > a.len() {
            f(
                "RunListOverrun",
                format!("type {atype:#x}: run past the attribute"),
            );
            return;
        }
        let len = le_signed(&a[p + 1..p + 1 + lb]);
        if len <= 0 {
            f(
                "RunListMalformed",
                format!("type {atype:#x}: run length {len}"),
            );
            return;
        }
        if ob > 0 {
            let next = lcn + le_signed(&a[p + 1 + lb..p + 1 + lb + ob]);
            // NT 4.0 writes a sparse run (the $BadClus:$Bad stream) as LCN -1, not as no offset.
            if next != -1 {
                lcn = next;
            }
            if next < -1 {
                f("RunListMalformed", format!("type {atype:#x}: LCN below 0"));
                return;
            }
        }
        clusters += len;
        p += 1 + lb + ob;
    }
    if clusters != last - start + 1 {
        f(
            "RunListLength",
            format!("type {atype:#x}: runs cover {clusters} clusters, VCNs {start}..={last}"),
        );
    }
    if start == 0 {
        if init > data || data > alloc || alloc % cluster_size != 0 {
            f(
                "AttributeSizes",
                format!("type {atype:#x}: allocated {alloc}, data {data}, initialized {init}"),
            );
        } else if (last + 1) as u64 * cluster_size != alloc {
            f(
                "AttributeAllocatedSize",
                format!(
                    "type {atype:#x}: allocated {alloc}, runs cover {}",
                    (last + 1) as u64 * cluster_size
                ),
            );
        }
    }
}

/// A little-endian two's-complement integer of 1 to 8 bytes.
fn le_signed(b: &[u8]) -> i64 {
    let mut v: i64 = 0;
    for (i, &x) in b.iter().enumerate() {
        v |= (x as i64) << (8 * i);
    }
    let bits = 8 * b.len();
    if bits < 64 && (v >> (bits - 1)) & 1 == 1 {
        v -= 1i64 << bits;
    }
    v
}

/// The `(record, sequence)` each `$ATTRIBUTE_LIST` entry points at.
pub(crate) fn attribute_list_refs(al: &[u8]) -> Result<Vec<(u64, u16)>, Finding> {
    let mut out = Vec::new();
    let mut p = 0usize;
    while p < al.len() {
        if p + 0x1A > al.len() {
            break;
        }
        let elen = u16_at(al, p + 4) as usize;
        if elen < 0x1A || elen % 8 != 0 || p + elen > al.len() {
            return Err(Finding {
                code: "AttributeListMalformed",
                detail: format!("entry at {p:#x}, length {elen:#x}"),
            });
        }
        let r = u64_at(al, p + 0x10);
        out.push((r & 0xFFFF_FFFF_FFFF, (r >> 48) as u16));
        p += elen;
    }
    Ok(out)
}

#[cfg(test)]
mod tests {
    use super::*;

    /// A fixed-up 1 KiB 3.1 record for `rec_num`: `$STANDARD_INFORMATION`, a non-resident `$DATA`, end.
    fn sample(rec_num: u32) -> Vec<u8> {
        let mut r = vec![0u8; 1024];
        r[0..4].copy_from_slice(b"FILE");
        r[4..6].copy_from_slice(&0x30u16.to_le_bytes());
        r[6..8].copy_from_slice(&3u16.to_le_bytes());
        r[0x14..0x16].copy_from_slice(&0x38u16.to_le_bytes());
        r[0x16..0x18].copy_from_slice(&1u16.to_le_bytes());
        r[0x1C..0x20].copy_from_slice(&1024u32.to_le_bytes());
        r[0x28..0x2A].copy_from_slice(&2u16.to_le_bytes());
        r[0x2C..0x30].copy_from_slice(&rec_num.to_le_bytes());
        // $STANDARD_INFORMATION: resident, 0x48 value bytes, instance 0.
        let si = 0x38;
        r[si..si + 4].copy_from_slice(&0x10u32.to_le_bytes());
        r[si + 4..si + 8].copy_from_slice(&0x60u32.to_le_bytes());
        r[si + 16..si + 20].copy_from_slice(&0x48u32.to_le_bytes());
        r[si + 20..si + 22].copy_from_slice(&0x18u16.to_le_bytes());
        // $DATA: non-resident, 4 clusters at LCN 100, instance 1.
        let d = si + 0x60;
        r[d..d + 4].copy_from_slice(&0x80u32.to_le_bytes());
        r[d + 4..d + 8].copy_from_slice(&0x48u32.to_le_bytes());
        r[d + 8] = 1;
        r[d + 14..d + 16].copy_from_slice(&1u16.to_le_bytes());
        r[d + 24..d + 32].copy_from_slice(&3u64.to_le_bytes());
        r[d + 32..d + 34].copy_from_slice(&0x40u16.to_le_bytes());
        for o in [40, 48, 56] {
            r[d + o..d + o + 8].copy_from_slice(&16384u64.to_le_bytes());
        }
        r[d + 0x40..d + 0x44].copy_from_slice(&[0x11, 4, 100, 0]);
        let end = d + 0x48;
        r[end..end + 4].copy_from_slice(&0xFFFF_FFFFu32.to_le_bytes());
        r[0x18..0x1C].copy_from_slice(&((end + 8) as u32).to_le_bytes());
        r
    }

    fn codes(r: &[u8]) -> Vec<&'static str> {
        check_record(r, 7, 4096).iter().map(|f| f.code).collect()
    }

    #[test]
    fn a_well_formed_record_passes() {
        assert!(
            codes(&sample(7)).is_empty(),
            "{:?}",
            check_record(&sample(7), 7, 4096)
        );
    }

    #[test]
    fn header_rules() {
        let mut r = sample(7);
        r[0x18] += 8;
        assert_eq!(codes(&r), ["RecordBytesInUse"]);
        let mut r = sample(7);
        r[0x1C..0x20].copy_from_slice(&4096u32.to_le_bytes());
        assert_eq!(codes(&r), ["RecordAllocatedSize"]);
        assert_eq!(codes(&sample(8)), ["RecordNumberMismatch"]);
        let mut r = sample(7);
        r[0x14] = 0x10;
        assert_eq!(codes(&r), ["RecordAttrOffset"]);
    }

    #[test]
    fn attribute_rules() {
        let (si, d) = (0x38usize, 0x98usize);
        let mut r = sample(7);
        r[d + 4..d + 8].copy_from_slice(&0x400u32.to_le_bytes());
        assert_eq!(codes(&r), ["AttributeOverrun"]);
        let mut r = sample(7);
        r[si..si + 4].copy_from_slice(&0x90u32.to_le_bytes());
        assert_eq!(codes(&r), ["AttributeOrder"]);
        let mut r = sample(7);
        r[d + 14] = 0;
        assert_eq!(codes(&r), ["AttributeInstanceDuplicate"]);
        let mut r = sample(7);
        r[0x28] = 1;
        assert_eq!(codes(&r), ["AttributeInstanceRange"]);
        let mut r = sample(7);
        r[si + 16..si + 20].copy_from_slice(&0x100u32.to_le_bytes());
        assert_eq!(codes(&r), ["AttributeValueOverrun"]);
    }

    #[test]
    fn run_list_rules() {
        let d = 0x98usize;
        let mut r = sample(7);
        r[d + 0x40] = 0x19;
        assert_eq!(codes(&r), ["RunListMalformed"]);
        let mut r = sample(7);
        r[d + 0x41] = 5;
        assert_eq!(codes(&r), ["RunListLength"]);
        let mut r = sample(7);
        r[d + 56..d + 64].copy_from_slice(&20000u64.to_le_bytes());
        assert_eq!(codes(&r), ["AttributeSizes"]);
        let mut r = sample(7);
        r[d + 40..d + 48].copy_from_slice(&32768u64.to_le_bytes());
        assert_eq!(codes(&r), ["AttributeAllocatedSize"]);
        // An extension record may hold just part of the attribute's allocation.
        r[0x20] = 5;
        assert!(codes(&r).is_empty());
    }

    #[test]
    fn nt4_sparse_run_at_lcn_minus_one() {
        let d = 0x98usize;
        let mut r = sample(7);
        // NT 4.0's $BadClus:$Bad: 0x3F87DF clusters at LCN -1, as on the PowerPC fixture.
        r[d + 0x40..d + 0x46].copy_from_slice(&[0x13, 0xDF, 0x87, 0x3F, 0xFF, 0]);
        r[d + 24..d + 32].copy_from_slice(&(0x3F87DFu64 - 1).to_le_bytes());
        for o in [40, 48] {
            r[d + o..d + o + 8].copy_from_slice(&(0x3F87DFu64 * 4096).to_le_bytes());
        }
        assert!(codes(&r).is_empty(), "{:?}", check_record(&r, 7, 4096));
        r[d + 0x44] = 0xFE;
        assert_eq!(codes(&r), ["RunListMalformed"]);
    }

    #[test]
    fn fixup_and_classify() {
        let mut raw = sample(7);
        let usn = [0x34u8, 0x12];
        raw[0x30..0x32].copy_from_slice(&usn);
        for i in 1..3 {
            raw[i * 512 - 2..i * 512].copy_from_slice(&usn);
        }
        assert!(check_fixup(&raw).is_ok());
        raw[1022] = 0;
        assert_eq!(check_fixup(&raw).unwrap_err().code, "RecordFixupMismatch");
        assert_eq!(classify(&raw), RawState::File);
        assert_eq!(classify(&[0u8; 1024]), RawState::Empty);
        assert_eq!(classify(b"BAAD...."), RawState::Baad);
        assert_eq!(classify(b"junk...."), RawState::Garbage);
    }

    #[test]
    fn attribute_list_entries() {
        let mut al = vec![0u8; 0x40];
        for (i, rec) in [(0usize, 7u64), (0x20, 9)] {
            al[i + 4..i + 6].copy_from_slice(&0x20u16.to_le_bytes());
            al[i + 0x10..i + 0x18].copy_from_slice(&(rec | 3u64 << 48).to_le_bytes());
        }
        assert_eq!(attribute_list_refs(&al).unwrap(), [(7, 3), (9, 3)]);
        al[4] = 0x13;
        assert!(attribute_list_refs(&al).is_err());
        assert_eq!(le_signed(&[0xFF]), -1);
        assert_eq!(le_signed(&[0x00, 0x80]), -32768);
    }
}
