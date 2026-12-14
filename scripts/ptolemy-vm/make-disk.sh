#!/bin/bash
# Build a bootable Ptolemy hard-disk image from one HFS+ partition of a
# rusty-backup per-partition zstd backup (docs/ptolemy-ppc-build-host.md).
#
# Ptolemy wraps a bare HFS volume in an Apple partition map only for its CD
# drive, so a --disk image needs a real map. This writes a 64-block APM (the
# same shape Ptolemy synthesises for CDs: map at 1, the volume at 64, so the
# volume is hd:2), streams the partition in behind it as a sparse file, pads
# it to the partition's original size and writes the alternate volume header
# that a compacted backup leaves out. The stream's SHA-256 is checked on the way.
#
# Usage: make-disk.sh BACKUP_DIR PARTITION_INDEX OUT.img
# pipefail: a failed zstd must stop the script, not leave a zero-filled image whose stream hash still matches.
set -euo pipefail

if [ $# -ne 3 ]; then
    echo "usage: $0 BACKUP_DIR PARTITION_INDEX OUT.img" >&2
    exit 2
fi
backup=$1
index=$2
out=$3
zst="$backup/partition-$index.zst"
[ -f "$backup/metadata.json" ] || { echo "no metadata.json in $backup" >&2; exit 1; }
[ -f "$zst" ] || { echo "missing $zst (split backups are not handled)" >&2; exit 1; }
[ -e "$out" ] && { echo "$out exists; remove it first" >&2; exit 1; }

size=$(python3 -I -c '
import json, sys
m = json.load(open(sys.argv[1]))
p = [p for p in m["partitions"] if p["index"] == int(sys.argv[2])][0]
if p.get("hfsplus_signature") is None:
    sys.exit("partition %s is not HFS+" % sys.argv[2])
print(p["original_size_bytes"])
' "$backup/metadata.json" "$index")
apm=32768
echo "partition $index: $size bytes; image $out"

# The APM: DDM at block 0, the map entry, the HFS entry.
python3 -I - "$out" "$size" "$apm" <<'EOF'
import struct, sys
out, size, apm = sys.argv[1], int(sys.argv[2]), int(sys.argv[3])
blocks, map_blocks = size // 512, apm // 512
head = bytearray(apm)
head[0:2] = b"ER"
struct.pack_into(">HI", head, 2, 512, blocks + map_blocks)
def entry(off, start, count, name, kind, status):
    head[off:off + 2] = b"PM"
    struct.pack_into(">III", head, off + 4, 2, start, count)
    head[off + 16:off + 16 + len(name)] = name
    head[off + 48:off + 48 + len(kind)] = kind
    struct.pack_into(">I", head, off + 84, count)
    struct.pack_into(">I", head, off + 88, status)
entry(512, 1, map_blocks - 1, b"Apple", b"Apple_partition_map", 3)
entry(1024, map_blocks, blocks, b"Mac_OS_X", b"Apple_HFS", 0x7F)
open(out, "xb").write(head)
EOF

# The volume, sparse, 32 KiB in (zero blocks are seeked over, not written).
sumfile="$out.sha256-check"
cat "$zst" | tee >(shasum -a 256 | cut -d' ' -f1 > "$sumfile") \
    | zstd -dc | dd of="$out" bs=32k seek=1 conv=notrunc,sparse 2>/dev/null
truncate -s $((apm + size)) "$out"
for _ in 1 2 3 4 5 6 7 8 9 10; do [ -s "$sumfile" ] && break; sleep 1; done
want=$(cut -d' ' -f1 < "$zst.sha256")
got=$(cat "$sumfile")
rm -f "$sumfile"
if [ "$want" != "$got" ]; then
    echo "SHA-256 mismatch for $zst: want $want, got $got" >&2
    exit 1
fi
echo "stream SHA-256 OK ($got)"

# The alternate volume header: a copy of the primary, 1024 bytes before the end.
dd if="$out" of="$out" bs=512 count=1 skip=$(((apm + 1024) / 512)) \
    seek=$(((apm + size - 1024) / 512)) conv=notrunc 2>/dev/null
echo "alternate volume header written"
