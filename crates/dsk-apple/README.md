# dsk-apple

Apple disk-image containers, one Cargo feature each:

| Feature | Container | Support |
|---|---|---|
| `dc42` | DiskCopy 4.2, including Lisa / Twiggy images with their tag bytes | read, write |
| `twomg` | 2IMG / 2MG (Apple II) | read, write |
| `woz` | WOZ 1 / 2 (Apple II) and MOOF (Macintosh 3.5") flux-accurate bitstream images | read, write |
| `nib` | Raw Apple II 5.25" track bytes (`.nib`, `.nb2`) | read |
| `dart` | DART, Apple's compressed floppy archive (RLE and LZH chunks) | read |
| `profile` | raw Lisa ProFile / Widget images (532-byte tagged blocks), as a flat data view with or without the Lisa 5:1 interleave; GEMDOS's missing boot sector synthesized | read, write (data only; tags kept) |

Builds on Rust 1.73 and later. Part of [rusty-backup](https://github.com/danifunker/rusty-backup).

MIT licensed.
