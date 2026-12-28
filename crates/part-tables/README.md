# part-tables

Parse, describe (as serde / JSON) and write the partition tables and disk labels found on real vintage and modern disks:

PC MBR (with logical partitions), GPT, Apple Partition Map (and the pre-1986 `TS` map), BSD disklabel, Sun VTOC, SGI volume header and IRIS 3000 disk label (either 16-bit word order), NeXT disk label, Amiga Rigid Disk Block, Atari AHDI, Sharp X68000, Solaris x86 VTOC, AIX / HP-UX / Linux LVM volume groups, Linux software RAID members, NEC PC-98 disks, drive-overlay disks (OnTrack Disk Manager, EZ-Drive), and the fixed Xbox / Xbox 360 drive layouts (detection included, since no table exists on disk). Each is a Cargo feature.

Errors come back as `PartitionError`. `mbr_logical::resize_logical_partition` grows or shrinks the last logical partition in place (its EBR, the link before it and the extended entry; boot code and disk signature are kept), refusing before any write when anything follows it. Detecting which scheme a disk uses, moving partitions, and building whole bootable disks are left to the application. Builds on Rust 1.73 and later. Part of [rusty-backup](https://github.com/danifunker/rusty-backup).

MIT licensed.
