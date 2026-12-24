# dsk-tape

Tape images as browsable, editable trees, one Cargo feature per tape format.

**`sun2tape`** (the first format): Sun QIC tape images (`SUN2TAPE` `.qic`). Each tape file appears as one tree: tar sections, `compress(1)`-ed tar sections, and UFS miniroots.
- **Editing:** add, mkdir, rename, delete, chmod and chown inside those sections.
- **How edits are saved:** a tape has no free space, so every edit rebuilds the tape beside the original, which is kept as `<name>.bak`.
- **What stays as it was:** untouched tape files stay byte-identical, and the table of contents is copied unchanged.

**`dump`**: `dump(8)` backups of BSD, SunOS and Linux filesystems, read-only, in either byte order and with Linux's zlib compression.

**`simh`**: SIMH `.tap` images of any magnetic tape, read-only. Tar archives show as folders, and ANSI or IBM labels name the files and the volume.

The `sun2tape` feature uses `arc-mac` for the `compress(1)` codec. `arc-mac`'s decoders are LGPL-2.1-or-later, so a build with `sun2tape` carries LGPL code. This crate's own code is MIT.

Builds on Rust 1.73 and later. Part of [rusty-backup](https://github.com/danifunker/rusty-backup).

MIT licensed.
