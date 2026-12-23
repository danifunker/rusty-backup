"""Build the drive-overlay fixtures: one primary and one logical FAT volume behind a decoy table.

usage: mkddo.py PRIMARY.img LOGICAL.img OUT_DIR   (needs the zstandard module)
The hidden table follows OnTrack Disk Manager (sector 63, addresses from there) and EZ-Drive
(sector 1, plain addresses). The overlay's own boot code is not included.
"""
import struct
import sys
import zstandard

primary, logical, out = open(sys.argv[1], "rb").read(), open(sys.argv[2], "rb").read(), sys.argv[3]
np, nl = len(primary) // 512, len(logical) // 512


def entry(kind, start, count, active=0):
    return struct.pack("<B3sB3sII", active, b"\1\1\0", kind, b"\xfe\xff\xff", start, count)


def table(*entries):
    return b"\0" * 446 + b"".join(entries).ljust(64, b"\0") + b"\x55\xaa"


for name, decoy, table_at, shift in (("ontrack", 0x54, 63, 63), ("ez-drive", 0x55, 1, 0)):
    ext = 63 + np
    total = shift + ext + 63 + nl
    disk = bytearray(total * 512)

    def put(sector, data):
        disk[sector * 512 : sector * 512 + len(data)] = data

    put(0, table(entry(decoy, 1, total - 1, 0x80)))
    put(table_at, table(entry(0x06, 63, np, 0x80), entry(0x05, ext, 63 + nl)))
    put(shift + 63, primary)
    put(shift + ext, table(entry(0x06, 63, nl)))
    put(shift + ext + 63, logical)
    packed = zstandard.ZstdCompressor(level=19).compress(bytes(disk))
    open(f"{out}/{name}.img.zst", "wb").write(packed)
    print(name, len(disk), len(packed))
