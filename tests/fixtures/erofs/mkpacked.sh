#!/bin/bash
# Builds the compressed EROFS images in this folder. usage: mkpacked.sh OUT_DIR  (needs erofs-utils 1.9, python3)
set -e
out=$(mkdir -p "$1" && cd "$1" && pwd); tree=$(mktemp -d); mkdir "$tree/sub"
TREE=$tree OUT=$out python3 - <<'P'
import os, random, zlib
random.seed(7)
def lines(tag, n):
    o, i = bytearray(), 0
    while len(o) < n:
        o += b'%s line %d %d\n' % (tag, i, i * i % 977); i += 1
    return bytes(o[:n])
files = {
    'text.txt': lines(b'text', 100000), 'rand.bin': random.randbytes(9001), 'zeros.bin': bytes(200000),
    # Compressible and random runs in turn, so stored and packed extents mix.
    'mixed.bin': b''.join(lines(b'm%d' % i, random.randint(100, 20000)) if i % 2 else random.randbytes(random.randint(1, 1500)) for i in range(24)),
    'small.txt': b'hello world\n', 'sub/tail.txt': lines(b'tail', 5000), 'sub/exact.bin': lines(b'e', 8192), 'empty': b'',
    'sub/dup.txt': lines(b'text', 100000)[:50123] + b'different ending'}
files.update({'sub/f%02d' % i: lines(b'f%d' % i, 50 + i * 37) for i in range(30)})
with open(os.environ['OUT'] + '/packed.crc32', 'w') as sums:
    for name, data in sorted(files.items()):
        open(os.environ['TREE'] + '/' + name, 'wb').write(data)
        sums.write('%08x %s\n' % (zlib.crc32(data), name))
P
mk() { name=$1; shift; mkfs.erofs -T981173106 --all-root --quiet "$@" "$out/$name.erofs" "$tree" 2>&1 | grep -iv "debug options" || true; }
mk lz4 -zlz4
mk lz4hc -zlz4hc -C65536
mk legacy -zlz4 -Elegacy-compress
mk tail -zlz4hc -Eztailpacking
mk frag -zlz4hc -C65536 -Efragments
mk allfrag -zlz4hc -Eall-fragments,dedupe
mk dedupe -zlz4 -Ededupe,fragments
mk lzma -zlzma -C16384
mk deflate -zdeflate -C32768 -Eztailpacking
mk zstd -zzstd -C65536 -Efragments
mk multi -zlz4:lzma -C16384
mk b1k -zlz4 -b1024
mk chunk --chunksize=4096
mk dirz -zlz4 --zD
rm -r "$tree"
