"""Write a small RT-11 volume (RX02 size, one directory segment) holding the files named on the command line.

usage: mkrt11.py OUT.dsk FILE...   (names are upper-cased into 6.3 Radix-50; dates are 1986-03-14)
"""
import os, struct, sys
B, N = 512, 988
R = ' ABCDEFGHIJKLMNOPQRSTUVWXYZ$.%0123456789'
def r50(s):
    v = 0
    for c in s.upper().ljust(3)[:3]:
        v = v * 40 + R.index(c)
    return v
out, files = sys.argv[1], sys.argv[2:]
img = bytearray(N * B)
struct.pack_into('<H', img, B + 0o724, 6)
img[B + 0o730:B + 0o730 + 12] = b'RT11A       '
data = 6 + 2 * 4
struct.pack_into('<5H', img, 6 * B, 4, 0, 1, 0, data)
p, blk = 6 * B + 10, data
date = (3 << 10) | (14 << 5) | 14
for f in files:
    body = open(f, 'rb').read()
    n = -(-len(body) // B)
    base, _, ext = os.path.basename(f).upper().partition('.')
    struct.pack_into('<7H', img, p, 0o2000, r50(base[:3]), r50(base[3:6]), r50(ext), n, 0, date)
    img[blk * B:blk * B + len(body)] = body
    p, blk = p + 14, blk + n
struct.pack_into('<7H', img, p, 0o1000, r50('EMP'), r50('TY'), r50('FIL'), N - blk, 0, 0)
struct.pack_into('<H', img, p + 14, 0o4000)
open(out, 'wb').write(img)
