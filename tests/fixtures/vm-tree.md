# The tree the test VM writes

`f2fs/f2fs.img.zst`, `nilfs2/nilfs2.img.zst`, `gfs2/gfs2.img.zst` and `ubifs/live-nand.ubi.zst` were
written by the real Linux 7.0 drivers in a QEMU VM (Ubuntu's kernel package, a busybox initramfs,
one raw virtio disk per image), not by a tool of ours.

Every volume got the same tree:

- `hello.txt` (12 bytes, 0755, owner 100:20, 2001-09-09), `rand.bin` (12,345 random bytes),
  `empty.bin`, `zero.bin` (20 KiB of zeros), `holes.bin` (40,000 zeros, then `tail`)
- `sub/text.txt` (`line 0000000` to `line 0004999`), hard-linked as `hardlink.txt` and symlinked as
  `link-to-text`
- `sub/deeper/` with `leaf.txt` and `f1` to `f120`, and an empty `emptydir/`
- `sub/many0` to `sub/many399`; then `many7` was deleted and `many8` renamed to `renamed8`
- `sparse.bin`: `at <block>` at 4 KiB blocks 5, 1500, 3000 and 1,100,000 and holes between, to
  reach every level of block mapping (4.5 GB long, a few blocks stored)
- `null` (character device 1:3) and `pipe`

`live-nand.ubi` is a 16 MiB `nandsim` chip (512-byte pages, 16 KiB blocks) copied with `dd` while
UBIFS was mounted. It has the first four groups without `zero.bin`. After a remount, `new.txt` and
`newdir/x` were written, `hello.txt` deleted, `sub/deeper/leaf.txt` moved to `moved.txt`, `rand.bin`
cut to 5000 bytes and a line appended to `sub/text.txt`, so those changes are only in the journal.
