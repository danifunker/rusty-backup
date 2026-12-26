# fs-fep

The Symbolics FEP file system, as the XL1200 and other Ivory Lisp Machines keep it on their
disks: read, edit (files and directories, with versions), create a blank disk, check the free
map against the files, and grow or shrink a disk in place. Images are SCSI2SD dumps: each
1280-byte block in 1536 bytes. The layout is the one `docs/NOTES.md` of the MiSTer XL1200 core
describes; see `src/fep.rs`.
