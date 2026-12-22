# VM disk fixtures

One raw disk of 40 MiB + 512 bytes, converted by `qemu-img` 11.1.3 to each format and compressed with zstd. The
disk is empty but for `sector NNNNNNNN` at the start of sectors 0, 1, 127, 128, 2047, 2048, 40000, 65535,
65536 and 81920 (the last sector).

| File | Options |
|---|---|
| `vdi.vdi`, `static.vdi` | `-O vdi`, `-o static=on` |
| `dynamic.vhdx`, `fixed.vhdx`, `small-blocks.vhdx` | `-O vhdx`, `-o subformat=fixed`, `-o block_size=1M` |
| `parallels.hds`, `parallels-64k.hds` | `-O parallels`, `-o cluster_size=65536` |
| `qed.qed`, `qed-8k.qed` | `-O qed`, `-o cluster_size=8192,table_size=2` |
