# rb-detection

What is on a disk image: its partition table (MBR, GPT, APM, RDB, Sun, SGI, NeXT, BSD, AIX and
HP-UX LVM, Atari AHDI, X68000, PC-98, and the rest Rusty Backup reads), its volumes and logical
volumes, and the filesystem in each, with its version where that matters (the VxFS disk layout).

```rust
let mut f = std::fs::File::open("disk.img")?;
let disk = rb_detection::identify(&mut f)?;
for v in &disk.volumes {
    println!("{} {:?} {:?} {:?}", v.index, v.name, v.role, v.fs.map(|f| f.kind.display_name()));
}
```

It only reads, through any `Read + Seek`, and its memory does not grow with the size of the disk.
Filesystems are recognised in the same fixed order Rusty Backup uses; each `FsKind` names the
family crate that reads it (`fs-pc`, `fs-unix`, `fs-mac`, ...). HPFS and ADFS are recognised here
under MIT, though the crates that read them are GPL-2.0-only.

The default zstd backend is the pure-Rust one, so the crate builds with no C. It builds on Rust
1.73 with `rust173-polyfill`.
