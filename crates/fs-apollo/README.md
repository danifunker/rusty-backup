# fs-apollo

Apollo Domain/OS (SR10) logical volumes: read-only browse and extract.

| Module | What | Support |
|---|---|---|
| `domain` | The Domain/OS filesystem of one logical volume: VTOC, file maps, B-tree directory pages, soft links, `uasc` text files | read |

The physical-volume label that lists a disk's logical volumes is parsed by `part-tables` (`apollo`).

Headerless disks only (SCSI, and the 4 KB-block HP 9000/400 layout); disks with 32-byte per-block
headers (pre-SCSI controllers) are not read. Implements the `disk-core` filesystem traits. Builds on
Rust 1.73 and later. Part of [rusty-backup](https://github.com/danifunker/rusty-backup).

Written from the published Domain Engineering Handbook layouts and checked against the
reconstructions in [apollofs](https://github.com/project-phoebus/apollofs); licensed MIT.
