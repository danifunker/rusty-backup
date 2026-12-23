# EWF (EnCase) fixtures

One raw disk of 12291 sectors, written by `ewfacquirestream` (libewf 20140816) and compressed with zstd. Every
eighth sector starts with `sector NNNNNNNN`, sectors 100 to 239 are random and 6000 to 8999 are zero. Its SHA-256 is
`eb75239f73383175ec4a59695aa693e3f5af90cfea40024ec32cc6d3d2aa5424`.

| File | Options |
|---|---|
| `encase5.E01` | `-f encase5 -c best` |
| `ftk.E01` | `-f ftk -c fast` |
| `split.E01` to `split.E05` | `-f encase6 -c none -S 1500000` |
