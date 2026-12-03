//! Write StuffIt and MAR archives from fixed trees, for comparing writer changes byte for byte.
//! Usage: `cargo run --example archive_writer_golden -- OUT_DIR`.

use arc_mac::stuffit::{build_archive_tree, StuffItInput, StuffItInputNode, WriteMethod};

fn file(name: &str, data: Vec<u8>, rsrc: Vec<u8>) -> StuffItInputNode {
    StuffItInputNode::File(StuffItInput {
        name: name.into(),
        type_code: *b"TEXT",
        creator_code: *b"ttxt",
        finder_flags: 0x0100,
        create_date: 0x1111_1111,
        mod_date: 0x2222_2222,
        data_fork: data,
        resource_fork: rsrc,
    })
}

fn main() {
    let out = std::path::PathBuf::from(std::env::args().nth(1).expect("out dir"));
    std::fs::create_dir_all(&out).unwrap();
    // Runs, literal 0x90s, runs of 0x90, runs past 255, and data RLE cannot shrink.
    let runs: Vec<u8> = (0..70_000u32)
        .map(|i| match i % 1000 {
            0..=299 => 0x41,
            300..=309 => 0x90,
            310..=320 => (i % 7) as u8,
            _ => 0x00,
        })
        .collect();
    let noise: Vec<u8> = (0..5000u32)
        .map(|i| (i.wrapping_mul(2_654_435_761) >> 13) as u8)
        .collect();
    let tree = vec![
        file(
            "Runs",
            runs.clone(),
            b"\x90\x90\x90RSRC\x00\x00\x00\x00".to_vec(),
        ),
        file("Noise", noise.clone(), Vec::new()),
        file("Empty", Vec::new(), Vec::new()),
        StuffItInputNode::Folder {
            name: "Folder\u{e9} ".into(),
            finder_flags: 0x4000,
            create_date: 3,
            mod_date: 4,
            children: vec![
                file("Inner", runs[..3000].to_vec(), noise[..100].to_vec()),
                StuffItInputNode::Folder {
                    name: "Deeper".into(),
                    finder_flags: 0,
                    create_date: 0,
                    mod_date: 0,
                    children: vec![file(
                        "A name longer than thirty-one Mac characters",
                        vec![1, 2, 3],
                        Vec::new(),
                    )],
                },
            ],
        },
    ];
    std::fs::write(
        out.join("store.sit"),
        build_archive_tree(&tree, WriteMethod::Store).unwrap(),
    )
    .unwrap();
    std::fs::write(
        out.join("rle.sit"),
        build_archive_tree(&tree, WriteMethod::Rle).unwrap(),
    )
    .unwrap();
    std::fs::write(
        out.join("multi.mar"),
        arc_mac::mar::build_archive("Root", &tree).unwrap(),
    )
    .unwrap();
    std::fs::write(
        out.join("single.mar"),
        arc_mac::mar::build_archive("Root", &tree[..1]).unwrap(),
    )
    .unwrap();
}
