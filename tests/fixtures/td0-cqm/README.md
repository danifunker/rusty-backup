# TeleDisk and CopyQM fixtures

One 720K disk (80 x 2 x 9 x 512) with no filesystem. Sector `n` is zeros when `n % 4` is 0; `sector NNNNN`
then `n & 255` when 1; `sector NNNNN` repeated when 2; pseudo-random bytes when 3. Raw SHA-256:
`2e484372a7888173e48526e15262fb03e74c11f197c01d2816d41696726fe3bd`.

- `plain.td0` and `disk.cqm` were written by `dsktrans` from libdsk 1.5.9.
- `packed.td0` is `plain.td0` with TeleDisk 2 "advanced compression" (LZSS and adaptive Huffman), packed
  by a script of ours; `dsktrans` unpacks it to the same disk.
