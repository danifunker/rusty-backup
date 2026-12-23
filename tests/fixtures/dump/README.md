# dump(8) fixtures

Written by Linux `dump` 0.4b52, level 0, in the test VM, from ext2 volumes:

- `tree.dump`, `tree-zlib.dump` (`-z6`): the tree in `../vm-tree.md`.
- `runs.dump`: `big.txt` (`line 0000000` to `line 0299999`, 3.9 MB) and `dir/comb.bin`, 700 pieces of
  text (`block NNNN`) 8 KiB apart with holes between. They reach the two-byte run lengths and a map
  that spans three headers.
