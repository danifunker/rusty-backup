# fs-dec

Filesystems from Digital Equipment Corporation systems:

| Module | Filesystem | Support |
|---|---|---|
| `ods` | OpenVMS Files-11 **ODS-2** and **ODS-5** (VAX, Alpha, Itanium system and data disks) | read; edit on ODS-2 |
| `advfs` | Tru64 UNIX / Digital UNIX **AdvFS**, on-disk versions 3 and 4, single-volume domains | read, edit |

Implements the `disk-core` filesystem traits. Builds on Rust 1.73 and later. Part of [rusty-backup](https://github.com/danifunker/rusty-backup).

Written from the published Files-11 and AdvFS on-disk layouts (no code from HP's GPL AdvFS release); licensed MIT.
