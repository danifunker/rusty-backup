# fs-dec

Filesystems from Digital Equipment Corporation systems:

| Module | Filesystem | Support |
|---|---|---|
| `ods` | OpenVMS Files-11 **ODS-2** and **ODS-5** (VAX, Alpha, Itanium system and data disks) | read, check; edit, grow (`ods::resize`) and shrink with data moves (`ods::shrink`) on ODS-2 |
| `advfs` | Tru64 UNIX / Digital UNIX **AdvFS**, on-disk versions 3 and 4, single-volume domains | read, edit |
| `rt11` | PDP-11 **RT-11** volumes (also UKNC and other PDP-11 clones), in logical block order | read |

Implements the `disk-core` filesystem traits. Builds on Rust 1.73 and later. Part of [rusty-backup](https://github.com/danifunker/rusty-backup).

Written from the published Files-11, AdvFS and RT-11 on-disk layouts (no code from HP's GPL AdvFS release); licensed MIT.
