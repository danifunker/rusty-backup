# OMFS fixture

`mkomfs.py` builds a 4 MiB volume with 8 KiB blocks and 2 KiB system blocks. Linux 7.0's `omfs` driver mounted it, read
every file but `big.txt` correctly, and then wrote `fromlinux`, `newdir/` and `newdir/copy` to it; `omfs.img.zst` is the
volume after that. `big.txt` has 111 one-block runs, so its extent table continues in a second block. Linux restarts
its block count in each table, which stops it at block 97; a variant whose second table repeated the first 97 blocks
read back correctly there. No volume from a real Rio Karma or ReplayTV has been tried.
