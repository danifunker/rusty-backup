//! Print every entry of an APFS image with its size, Mac metadata and content hashes.
//! Usage: `cargo run --example apfs_manifest -- IMAGE [OFFSET] [PASSPHRASE]`.

use disk_core::filesystem::Filesystem;
use sha2::{Digest, Sha256};

struct Hasher(Sha256);

impl std::io::Write for Hasher {
    fn write(&mut self, b: &[u8]) -> std::io::Result<usize> {
        self.0.update(b);
        Ok(b.len())
    }
    fn flush(&mut self) -> std::io::Result<()> {
        Ok(())
    }
}

fn hex(b: &[u8]) -> String {
    b.iter().map(|x| format!("{x:02x}")).collect()
}

fn walk<F: Filesystem>(fs: &mut F, dir: &disk_core::entry::FileEntry) {
    for e in fs.list_directory(dir).expect("list") {
        let mut line = format!("{} {:?} {}", e.path, e.entry_type, e.size);
        if let Some(t) = e.type_code {
            line += &format!(
                " type={:?} creator={:?} flags={:?}",
                t, e.creator_code, e.finder_flags
            );
        }
        if let Some(target) = &e.symlink_target {
            line += &format!(" -> {target}");
        }
        if e.is_file() {
            let mut h = Hasher(Sha256::new());
            let n = fs.write_file_to(&e, &mut h).expect("read");
            line += &format!(" data={n}:{}", hex(&h.0.finalize()));
            let rsize = fs.resource_fork_size(&e);
            if rsize > 0 {
                let mut h = Hasher(Sha256::new());
                let n = fs.write_resource_fork_to(&e, &mut h).expect("rsrc");
                line += &format!(" rsrc={rsize}/{n}:{}", hex(&h.0.finalize()));
            }
        }
        println!("{line}");
        if e.is_directory() {
            walk(fs, &e);
        }
    }
}

fn main() {
    let args: Vec<String> = std::env::args().collect();
    let file = std::fs::File::open(&args[1]).expect("open image");
    let offset = args.get(2).map(|s| s.parse().unwrap()).unwrap_or(0);
    let pw = args.get(3).map(String::as_str);
    let mut fs =
        fs_apfs::apfs::ApfsFilesystem::open_with_passphrase(file, offset, pw).expect("open APFS");
    println!(
        "label={:?} used={} total={}",
        fs.volume_label(),
        fs.used_size(),
        fs.total_size()
    );
    let root = fs.root().unwrap();
    walk(&mut fs, &root);
}
