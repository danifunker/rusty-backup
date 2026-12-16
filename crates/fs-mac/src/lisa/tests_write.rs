use super::vol::*;

#[test]
fn twenty_byte_labels_round_trip_and_xor_to_zero() {
    let data = [0x5Au8; 512];
    let l = Label {
        version: 3,
        fileid: -7,
        used: 0,
        abs: 324,
        rel: 0,
        fwd: -1,
        bkwd: -1,
        ..Label::default()
    };
    for fmt in [TagFmt::Profile, TagFmt::Widget] {
        let mut t = [0u8; 20];
        fmt.encode(&l, &data, &mut t);
        assert_eq!(fmt.decode(&t, 0), l, "{fmt:?}");
        let x = t.iter().chain(data.iter()).fold(0u8, |a, &b| a ^ b);
        assert_eq!(x, 0, "{fmt:?} checksum");
    }
    // The real ProFile leader label of the Workshop's s-file 0xf6, as Lisa wrote it.
    let real = [
        0x00, 0x03, 0x00, 0x00, 0xff, 0x0a, 0x80, 0x00, 0x00, 0x01, 0x44,
    ];
    let d = TagFmt::Profile.decode(
        &[&real[..], &[0x34, 0, 0, 0xff, 0xff, 0xff, 0xff, 0xff, 0xff]].concat(),
        0,
    );
    assert_eq!(
        (d.version, d.fileid, d.abs, d.rel, d.fwd),
        (3, -246, 324, 0, -1)
    );
}

#[test]
fn sony_labels_pack_dataused_into_the_links() {
    // The 0x0f sample's MDDF label: file 1, 314 bytes used, no links.
    let t = [
        0x00, 0x00, 0x3f, 0x00, 0x00, 0x01, 0x00, 0x00, 0x4f, 0xff, 0xd7, 0xff,
    ];
    let l = TagFmt::Sony.decode(&t, 0);
    assert_eq!((l.fileid, l.used, l.fwd, l.bkwd), (1, 314, -1, -1));
    let mut back = [0u8; 12];
    TagFmt::Sony.encode(&l, &[0u8; 512], &mut back);
    assert_eq!(back, t);
}

#[test]
fn keys_order_by_parent_then_name_without_case() {
    let a = make_key(0, "SegMap.Obj");
    let b = make_key(0, "system.cd_Modem A");
    let c = make_key(1, "AAA");
    assert!(key_cmp(&a, &b).is_lt());
    assert!(key_cmp(&b, &c).is_lt());
    assert!(key_cmp(&make_key(0, "abc"), &make_key(0, "ABC")).is_eq());
    assert!(
        key_cmp(&make_key(0, ""), &make_key(0, "A")).is_lt(),
        "the thread key sorts first"
    );
}

#[test]
fn flat_hash_matches_lisa() {
    // u[1]*(u[L]+1) + sum u[m+1]*(u[m+2]+1), upper-cased, mod the table size.
    let t = (b'A' as i32) * (b'C' as i32 + 1) + (b'B' as i32) * (b'C' as i32 + 1);
    assert_eq!(flat_hash("abc", 100), t as usize % 100);
    assert_eq!(flat_hash("", 100), 0);
}

#[test]
fn interleave_maps_pages_to_drive_blocks() {
    // The LOS 3.1 ProFile: page 0 at logical block 38 lives in drive block 46.
    assert_eq!(map_block(38, true, 9728, 0), Some(46));
    assert_eq!(map_block(38, true, 9728, 1), Some(35));
    assert_eq!(map_block(38, false, 9728, 1), Some(39));
    assert_eq!(map_block(38, true, 9728, -1), None);
}
