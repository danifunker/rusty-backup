//! Grow an HPFS volume in place: the code is MIT `fs_pc::hpfs_resize`, re-exported here.

pub use fs_pc::hpfs_resize::*;

#[cfg(test)]
mod tests {
    use super::*;
    use crate::hpfs::{create_blank_hpfs, HpfsFilesystem};
    use disk_core::filesystem::{CreateFileOptions, EditableFilesystem, Filesystem};
    use std::io::Cursor;

    fn with_files(size: u64) -> (Vec<u8>, Vec<(String, Vec<u8>)>) {
        let img = create_blank_hpfs(size, "GROW").unwrap();
        let mut fs = HpfsFilesystem::open(Cursor::new(img), 0).unwrap();
        let root = fs.root().unwrap();
        let mut files = Vec::new();
        for i in 0..5usize {
            let data: Vec<u8> = (0..(5000 + i * 70_000))
                .map(|b| (b * 13 + i) as u8)
                .collect();
            let name = format!("file{i}.dat");
            fs.create_file(
                &root,
                &name,
                &mut Cursor::new(data.clone()),
                data.len() as u64,
                &CreateFileOptions::default(),
            )
            .unwrap();
            files.push((name, data));
        }
        fs.sync_metadata().unwrap();
        (fs.into_inner().into_inner(), files)
    }

    fn check(img: Vec<u8>, files: &[(String, Vec<u8>)]) -> HpfsFilesystem<Cursor<Vec<u8>>> {
        let mut fs = HpfsFilesystem::open(Cursor::new(img), 0).unwrap();
        let r = fs.fsck().unwrap().unwrap();
        assert!(r.errors.is_empty(), "{:?}", r.errors);
        let root = fs.root().unwrap();
        let list = fs.list_directory(&root).unwrap();
        for (name, data) in files {
            let e = list.iter().find(|e| &e.name == name).expect("listed");
            assert_eq!(&fs.read_file(e, usize::MAX).unwrap(), data, "{name}");
        }
        fs
    }

    fn grow(img: &mut Vec<u8>, to: u64) {
        img.resize(to as usize, 0);
        let mut cur = Cursor::new(std::mem::take(img));
        assert!(resize_hpfs_in_place(&mut cur, 0, to, &mut |_| {}).unwrap());
        *img = cur.into_inner();
    }

    #[test]
    fn a_grow_inside_the_last_band_frees_its_tail() {
        let (mut img, files) = with_files(5 << 20);
        let free = HpfsFilesystem::open(Cursor::new(img.clone()), 0)
            .unwrap()
            .free_space()
            .unwrap();
        grow(&mut img, 8 << 20);
        let mut fs = check(img, &files);
        assert_eq!(fs.free_space().unwrap(), free + (3 << 20));
    }

    #[test]
    fn a_grow_adds_bands_and_the_new_space_takes_a_file() {
        let (mut img, files) = with_files(12 << 20);
        grow(&mut img, 40 << 20);
        let mut fs = check(img, &files);
        assert!(fs.free_space().unwrap() > 30 << 20);
        let root = fs.root().unwrap();
        let big = vec![0x6Bu8; 24 << 20];
        fs.create_file(
            &root,
            "big.bin",
            &mut Cursor::new(big.clone()),
            big.len() as u64,
            &CreateFileOptions::default(),
        )
        .unwrap();
        fs.sync_metadata().unwrap();
        let mut all = files.clone();
        all.push(("big.bin".into(), big));
        check(fs.into_inner().into_inner(), &all);
    }

    #[test]
    fn a_grow_past_1024_bands_moves_the_bitmap_list() {
        // Only the metadata matters; the file is sparse.
        let mut f = tempfile::tempfile().unwrap();
        let old = 8180u64 << 20;
        let len = crate::hpfs::write_blank_hpfs_into(&mut f, 0, old, "BIG").unwrap();
        let new = 8300u64 << 20;
        f.set_len(new).unwrap();
        let mut logged = String::new();
        resize_hpfs_in_place(&mut f, 0, new, &mut |m| logged.push_str(m)).unwrap();
        assert!(
            len == old && logged.contains("bitmap list moved"),
            "{logged}"
        );
        let mut fs = HpfsFilesystem::open(f, 0).unwrap();
        let r = fs.fsck().unwrap().unwrap();
        assert!(r.errors.is_empty(), "{:?}", r.errors);
        assert!(fs.free_space().unwrap() > 8200 << 20);
    }

    #[test]
    fn a_shrink_is_refused_and_another_filesystem_left_alone() {
        let (img, _) = with_files(12 << 20);
        let mut cur = Cursor::new(img);
        assert!(resize_hpfs_in_place(&mut cur, 0, 8 << 20, &mut |_| {}).is_err());
        let mut cur = Cursor::new(vec![0u8; 1 << 20]);
        assert!(!resize_hpfs_in_place(&mut cur, 0, 2 << 20, &mut |_| {}).unwrap());
    }
}
