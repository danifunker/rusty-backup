#!/bin/bash
# Has cpmtools write one disk per CP/M preset. usage: mkcpm.sh OUT_DIR < LIST  (LIST lines: PRESET CPMTOOLS_FORMAT BYTES)
set -e
out=$(mkdir -p "$1" && cd "$1" && pwd); t=$(mktemp -d); cd "$t"
# With this line, cpmcp puts a 1.44 MB disk's directory two tracks past where mkfs.cpm does.
sed '/libdsk:format ibm1440/d' "${DISKDEFS:-/etc/cpmtools/diskdefs}" > diskdefs
python3 - <<'P'
def text(tag, n):
    o, i = b"", 0
    while len(o) < n:
        o += b"%s line %d\r\n" % (tag, i)
        i += 1
    return o[:n]
for name, tag, n in (("hello.txt", b"hello", 1280), ("big.dat", b"big", 40960), ("tiny.com", b"tiny", 128), ("gone.x", b"gone", 5120)):
    open(name, "wb").write(text(tag, n))
P
while read -r name format bytes; do
    img=$out/$name.img
    mkfs.cpm -f "$format" "$img"
    # mkfs.cpm stops after the directory; a real disk's empty blocks hold E5h.
    python3 -c 'import sys; f=open(sys.argv[1],"ab"); f.write(b"\xe5"*(int(sys.argv[2])-f.tell()))' "$img" "$bytes"
    cpmcp -f "$format" "$img" gone.x 0:gone.x
    cpmcp -f "$format" "$img" hello.txt 0:hello.txt
    cpmrm -f "$format" "$img" 0:gone.x
    cpmcp -f "$format" "$img" big.dat 0:big.dat
    cpmcp -f "$format" "$img" tiny.com 0:tiny.com
    cpmcp -f "$format" "$img" 0:big.dat back && cmp back big.dat && rm back
done
rm -r "$t"
