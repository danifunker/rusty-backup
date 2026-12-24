# ZFS fixtures

Pools made by OpenZFS 2.4.1 on Linux 7.0, exported, then copied off their devices. `seq.txt` is `seq 1 150000` throughout.

- `features`: feature flags, LZ4, 512-byte sectors. Child datasets `gzip`, `lzjb`, `zle`, `zstd` and `off` hold `seq.txt`
  with that compression; `big` has 1 MiB records and `dn` 2 KiB dnodes. A snapshot keeps the deleted `tiny`.
- `legacy`: pool version 28 with filesystem versions 4 and 3, whose attributes are in the old fixed structure.
- `copies`: two copies of all data, SHA-256 checksums, 4 KiB sectors.
- `gang`: one side of a mirror, with every block of 8 KiB or more split into gang blocks; `vol` is a volume holding
  `seq 1 200000`, and `secret` is an encrypted dataset.
- `raidz`: the first MiB of one disk of a three-disk RAID-Z set, to check that it is refused by name.

No pool written by Solaris or FreeBSD, and none of the opposite byte order, has been tried.
