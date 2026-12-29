# fs-unix

Unix-family filesystems, one Cargo feature each:

| Feature | Filesystem | Support |
|---|---|---|
| `ext` | ext2 / ext3 / ext4 | read, edit, create, check |
| `ufs` | UFS1 / UFS2 / 4.3BSD FFS, big or little endian | read, edit, create, check; grow UFS1 and UFS2 in place (`ufs_resize`) |
| `efs` | SGI EFS (IRIX) and IRIS 3000 EFS v1 | read, edit, check, resize |
| `jfs` | JFS2 (Linux, OS/2, AIX 5); AIX JFS1 | JFS2 read, edit, check; JFS1 read |
| `btrfs` | btrfs | read |
| `reiserfs` | ReiserFS 3.5 / 3.6 | read |
| `vxfs` | Veritas VxFS (HP-UX, UnixWare) | read, edit |
| `minix` | Minix V1 / V2 / V3 | read, edit, create, check |
| `early-linux` | the original Linux extfs (1992) and xiafs (1993) | read |
| `f2fs` | F2FS | read |
| `nilfs2` | NILFS2, at the newest checkpoint | read |
| `ocfs2` | OCFS2 (Oracle cluster filesystem) | read |
| `omfs` | OMFS (Rio Karma, ReplayTV) | read |
| `gfs2` | GFS2 | read |
| `romfs` | Linux romfs (`-rom1fs-`) | read |
| `uwbfs` | UnixWare / SCO boot filesystem (BFS) | read |
| `sysv` | System V (68000 and x86) and 68000 Xenix (the V7 family: UniPlus and Xenix on the Lisa) | read, edit |
| `bfs` | BeOS / Haiku BFS | read, edit, create, check; grow and shrink in place (`bfs_resize`) |
| `ofs` | the old BeOS fs (BeBox prototypes, DR8 and earlier) | read, edit, check |

`ofs` is off by default. Early BeOS used Mac-style type / creator codes, so it depends on `fs-mac` (with no features, so no HFS code). Every feature is MIT.

Each implements the `disk-core` filesystem traits. Builds on Rust 1.73 and later. Part of [rusty-backup](https://github.com/danifunker/rusty-backup).

MIT licensed.
