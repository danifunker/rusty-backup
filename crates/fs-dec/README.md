# fs-dec

Filesystems from Digital Equipment Corporation systems:

| Module | Filesystem | Support |
|---|---|---|
| `ods` | OpenVMS Files-11 **ODS-2** and **ODS-5** (VAX, Alpha, Itanium system and data disks) | read |

Implements the `disk-core` filesystem traits. Builds on Rust 1.73 and later. Part of [rusty-backup](https://github.com/danifunker/rusty-backup).

Written from the published Files-11 on-disk structure; licensed MIT.
