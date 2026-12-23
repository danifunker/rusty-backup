# OCFS2 fixture

A 64 MiB volume made by `mkfs.ocfs2 -M local -b 4K -C 4K -N 1 -L RBOCFS2` (ocfs2-tools 1.8.9) and filled through Linux
7.0's `ocfs2` driver; `fsck.ocfs2 -n -f` passes. Besides the tree of [`vm-tree.md`](../vm-tree.md) it holds
`holes.bin` (700 lines, `chunk <n>`, 8 KiB apart, and `tail` at 40000: a two-level extent tree), `many/` (400 files, an indexed
directory), `longlink` (a 303-byte symlink), `prealloc` (reserved, never written), `again.txt` (a hard link to
`hello.txt`) and `pipe`.
