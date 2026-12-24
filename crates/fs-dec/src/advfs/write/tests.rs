use super::*;

#[test]
fn descriptors_join_adjacent_runs_and_terminate() {
    let r = [
        Run {
            at: 0,
            blk: 160,
            pages: 2,
        },
        Run {
            at: 2,
            blk: 400,
            pages: 3,
        },
    ];
    assert_eq!(descriptors(&r), vec![(0, 160), (2, 400), (5, XTNT_TERM)]);
    assert!(descriptors(&[]).is_empty());
}

#[test]
fn directory_entries_pad_names_and_carry_the_full_tag() {
    let e = dir_entry((9, 0x8001), "abc", entry_len("abc"));
    assert_eq!(e.len(), 20);
    assert_eq!(u32le(&e, 0), 9);
    assert_eq!(u16le(&e, 4), 20);
    assert_eq!(&e[8..12], b"abc\0");
    assert_eq!((u32le(&e, 12), u32le(&e, 16)), (9, 0x8001));
    assert_eq!(entry_len("abcd"), 24, "a 4-byte name still gets a NUL word");
}

#[test]
fn a_fresh_directory_page_tiles_its_blocks() {
    let p = empty_dir_page();
    assert_eq!(u32le(&p, DIR_TRAILER), 7680);
    assert_eq!(u32le(&p, DIR_TRAILER + 8), 1);
    for b in (0..PAGE).step_by(DIR_BLOCK) {
        assert_eq!((u32le(&p, b), u16le(&p, b + 4)), (0, 512));
    }
}

#[test]
fn cells_end_with_a_nil_record() {
    let c = build_cell(
        None,
        1,
        (7, 0x8001),
        (1, 0x8001),
        &[(BSR_BF_INHERIT_ATTR, &[0u8; INHERIT_LEN])],
    );
    assert_eq!(u16le(&c, 6), 1);
    assert_eq!(
        find_rec(&c, BSR_BF_INHERIT_ATTR),
        Some((MCELL_RECORDS + 4, INHERIT_LEN))
    );
    let nil = MCELL_RECORDS + 64;
    assert_eq!((u16le(&c, nil), c[nil + 2]), (4, 0));
}

#[test]
fn names() {
    assert!(check_name("ok.txt").is_ok());
    assert!(check_name("a/b").is_err());
    assert!(check_name("..").is_err());
    assert!(check_name(&"x".repeat(256)).is_err());
}

#[test]
fn split_maps_end_and_restart_at_the_same_page() {
    let runs: Vec<Run> = (0..40)
        .map(|i| Run {
            at: i,
            blk: 1000 + 32 * i,
            pages: 1,
        })
        .collect();
    let d = descriptors(&runs);
    assert_eq!(d.len(), 41);
    assert_eq!(d[40], (40, XTNT_TERM));
}
