"""Build the PC-98 fixtures: two FAT volumes behind an NEC table, once per emulator header.

usage: mkpc98.py FIRST.img SECOND.img OUT_DIR   (needs the zstandard module)
The geometry is 8 heads of 17 sectors. The IPL and boot code are not included.
"""
import struct
import sys
import zstandard

HEADS, SPT = 8, 17
CYL = HEADS * SPT * 512
vols, out = [open(p, "rb").read() for p in sys.argv[1:3]], sys.argv[3]

table, body, at = b"", {}, 1
for i, (vol, name, sid) in enumerate(zip(vols, (b"MS-DOS 6.20", b"DATA"), (0xA1, 0x91))):
    cyls = -(-len(vol) // CYL)
    table += struct.pack("<BBHBBHBBHBBH16s", 0xA0 - 0x80 * i, sid, 0, 0, 0, at, 0, 0, at, 0, 0, at + cyls - 1, name.ljust(16))
    body[at], at = vol, at + cyls
disk = bytearray((at + 1) * CYL)
disk[4:8], disk[510:512] = b"IPL1", b"\x55\xaa"
disk[512 : 512 + len(table)] = table
for cyl, vol in body.items():
    disk[cyl * CYL : cyl * CYL + len(vol)] = vol
cyls, size = at + 1, len(disk)

headers = {
    "disk.hdi": struct.pack("<8I", 0, 0, 4096, size, 512, SPT, HEADS, cyls).ljust(4096, b"\0"),
    "disk.nhd": (b"T98HDDIMAGE.R0\0\0" + bytes(256) + struct.pack("<IIHHH", 512, cyls, HEADS, SPT, 512)).ljust(512, b"\0"),
    "virtual98.hdd": (b"VHD1.00\0" + bytes(132) + struct.pack("<HHBBHI", size >> 20, 512, SPT, HEADS, cyls, size // 512)).ljust(220, b"\0"),
}
for name, head in headers.items():
    packed = zstandard.ZstdCompressor(level=19).compress(head + bytes(disk))
    open(f"{out}/{name}.zst", "wb").write(packed)
    print(name, len(head), cyls, len(packed))
