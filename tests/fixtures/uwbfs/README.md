# UnixWare BFS fixture

A 2 MiB volume made by `mkfs.bfs -N 64 -V RBVOL -F stand` (util-linux 2.41.3) and filled through Linux 7.0's `bfs`
driver: `unix` (133890 bytes of text), `boot` (`hello`, owner 5, group 7), an empty file, `two.blocks` (exactly
1024 bytes) and one file deleted again, which leaves a hole in the inode table and the directory.
