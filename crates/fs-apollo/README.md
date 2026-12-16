# fs-apollo

Apollo Domain/OS (SR10) logical volumes: browse, extract and edit.

| Module | What | Support |
|---|---|---|
| `domain` | The Domain/OS filesystem of one logical volume: VTOC, file maps, B-tree directory pages, soft links, `uasc` text files | read, edit (create / delete / rename; see `docs/domain_os_editing.md` in rusty-backup) |

The physical-volume label that lists a disk's logical volumes is parsed by `part-tables` (`apollo`).

Reads headerless disks (SCSI, and the 4 KB-block HP 9000/400 layout) and disks whose controller
keeps a 32-byte header in front of every 1024-byte sector (ESDI / ANSI Winchesters, MAME's `.awd`). Implements the `disk-core` filesystem traits. Builds on
Rust 1.73 and later. Part of [rusty-backup](https://github.com/danifunker/rusty-backup).

Written from the published Domain Engineering Handbook layouts and checked against the
reconstructions in [apollofs](https://github.com/project-phoebus/apollofs); licensed MIT.
