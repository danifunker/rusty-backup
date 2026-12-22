"""Write a small synthetic FATX (Xbox) or XTAF (Xbox 360) volume: python mkfatx.py out.img [--big]."""
import sys, struct
out, big = sys.argv[1], '--big' in sys.argv
E = '>' if big else '<'
H, CB, CL = 4096, 16384, 64
fat_bytes = -(-((CL + 1) * 2) // H) * H
data_at = H + fat_bytes
img = bytearray(H + fat_bytes + CL * CB)
img[:4] = b'XTAF' if big else b'FATX'
struct.pack_into(E + 'III', img, 4, 0xCAFEF00D, 32, 1)
img[16:H] = b'\xff' * (H - 16)
links = {0: 0xFFF8, 1: 0xFFFF, 2: 0xFFFF, 3: 4, 4: 0xFFFF, 5: 0xFFFF, 6: 0xFFFF}
for c, v in links.items():
    struct.pack_into(E + 'H', img, H + 2 * c, v)
cl = lambda c: data_at + (c - 1) * CB
date, time = (5 << 9) | (6 << 5) | 7, (8 << 11) | (9 << 5) | 5
def entry(at, name, attr, first, size):
    img[at:at + 64] = b'\xff' * 64
    img[at] = len(name); img[at + 1] = attr
    img[at + 2:at + 2 + len(name)] = name.encode()
    struct.pack_into(E + 'II', img, at + 44, first, size)
    for p in (52, 56, 60):
        struct.pack_into(E + 'HH', img, at + p, *((date, time) if big else (time, date)))
r = cl(1)
entry(r, 'default.xbe', 0x20, 2, 12)
entry(r + 64, 'save.bin', 0x20, 3, 20000)
entry(r + 128, 'UDATA', 0x10, 5, 0)
img[r + 192] = 0xFF
img[cl(2):cl(2) + 12] = b'hello, xbox\n'
img[cl(3):cl(3) + 20000] = bytes(i % 251 for i in range(20000))
entry(cl(5), 'TitleMeta.xbx', 0x20, 6, 3)
img[cl(5) + 64] = 0x00
img[cl(6):cl(6) + 3] = b'abc'
open(out, 'wb').write(img)
