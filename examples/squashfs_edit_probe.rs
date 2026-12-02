//! Build a SquashFS image from a host folder, then edit it in place: add one file and save.
//! Usage: `cargo run --example squashfs_edit_probe -- build DIR IMAGE`, `-- edit IMAGE` or `-- dump IMAGE`.

use disk_core::filesystem::{CreateFileOptions, EditableFilesystem, Filesystem};
use fs_squashfs::squashfs_edit::{SizeBudget, SquashfsEditor};
use fs_squashfs::squashfs_write::{write_squashfs, BuildNode, BuildOptions};

fn main() {
    let args: Vec<String> = std::env::args().collect();
    match args[1].as_str() {
        "build" => {
            let tree = BuildNode::from_host_dir(std::path::Path::new(&args[2])).expect("read dir");
            let mut out = std::fs::File::create(&args[3]).expect("create");
            write_squashfs(&mut out, &tree, &BuildOptions::default()).expect("write");
        }
        "edit" => {
            let path = std::path::Path::new(&args[2]);
            let file = std::fs::OpenOptions::new()
                .read(true)
                .write(true)
                .open(path)
                .expect("open");
            let mut ed = SquashfsEditor::open_within(file, 0, None, SizeBudget::Fit, Some(path))
                .expect("open editor");
            let root = ed.root().unwrap();
            let body = b"added by the probe\n";
            ed.create_file(
                &root,
                "probe.txt",
                &mut &body[..],
                body.len() as u64,
                &CreateFileOptions::default(),
            )
            .expect("create");
            ed.sync_metadata().expect("sync");
            println!(
                "entries at root: {}",
                ed.list_directory(&root).unwrap().len()
            );
        }
        "dump" => {
            use fs_squashfs::squashfs::SquashfsFilesystem;
            use sha2::{Digest, Sha256};
            let file = std::fs::File::open(&args[2]).expect("open");
            let mut fs = SquashfsFilesystem::open(file, 0).expect("open");
            let mut stack = vec![fs.root().unwrap()];
            while let Some(dir) = stack.pop() {
                for e in fs.list_directory(&dir).unwrap() {
                    let mut line = format!(
                        "{} {:?} {} {:?} {:?}",
                        e.path, e.entry_type, e.size, e.mode, e.uid
                    );
                    if e.is_file() {
                        let data = fs.read_file(&e, usize::MAX).unwrap();
                        let hex: String = Sha256::digest(&data)
                            .iter()
                            .map(|b| format!("{b:02x}"))
                            .collect();
                        line += &format!(" {hex}");
                    }
                    if e.path != "/probe.txt" {
                        line += &format!(" {:?}", e.modified);
                    }
                    println!("{line}");
                    if e.is_directory() {
                        stack.push(e);
                    }
                }
            }
        }
        _ => panic!("build, edit or dump"),
    }
}
