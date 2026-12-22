"""Builds a small OMFS volume (Rio Karma / ReplayTV) that Linux mounts. usage: python -I mkomfs.py OUT"""
import struct
import sys

BLOCK, SYS, COUNT = 8192, 2048, 512
NONE = 0xFFFFFFFFFFFFFFFF
DIR_START, EXTENTS, CONT = 0x1B8, 0x1D0, 0x40
disk = bytearray(BLOCK * COUNT)
pool = list(range(COUNT - 1, 20, -1))
meta = iter(range(5, 20))
used = {0, 1, 2, 3, 4}


def crc16(data):
    crc = 0
    for b in data:
        crc ^= b << 8
        for _ in range(8):
            crc = ((crc << 1) ^ 0x1021 if crc & 0x8000 else crc << 1) & 0xFFFF
    return crc


def put(block, kind, body):
    """A metadata block: 24-byte header, then `body`, which starts at offset 24."""
    body = body.ljust(SYS - 24, b"\0")
    head = bytearray(struct.pack(">QIHHBcBBI", block, SYS - 24, crc16(body), 0, 1, kind, 0xD2, 0, 0))
    for b in head[:19]:
        head[19] ^= b
    disk[block * BLOCK:block * BLOCK + SYS] = bytes(head) + body
    used.add(block)


def name_hash(name, buckets):
    h = 0
    for i, c in enumerate(name.lower()):
        h ^= c << (i % 24)
    return h % buckets


def inode(block, parent, sibling, kind, name, size, tail):
    body = struct.pack(">QQQ", parent, sibling, 1000000000000).ljust(0x53 - 24, b"\0") + kind
    body = body.ljust(0x98 - 24, b"\0") + name.ljust(256, b"\0") + struct.pack(">Q", size)
    put(block, b"I", body.ljust(tail[0] - 24, b"\0") + tail[1])


def table(runs, following=NONE):
    """An extent table: the runs, then a closing entry holding the complement of their sum."""
    total = sum(n for _, n in runs)
    raw = struct.pack(">QII", following, len(runs) + 1, 0)
    raw += b"".join(struct.pack(">QQ", at, n) for at, n in runs)
    return raw + struct.pack(">QQ", NONE, NONE ^ total)


def file(block, parent, sibling, name, data):
    n = -(-len(data) // BLOCK)
    runs = []
    for i in range(n):
        at = pool.pop(0)
        used.add(at)
        part = data[i * BLOCK:(i + 1) * BLOCK]
        disk[at * BLOCK:at * BLOCK + len(part)] = part
        runs.append((at, 1))
    first = (SYS - EXTENTS - 16) // 16 - 1
    follow = NONE
    if len(runs) > first:
        follow = next(meta)
        put(follow, b"I", b"\0" * (CONT - 24) + table(runs[first:]))
    inode(block, parent, sibling, b"F", name, len(data), (EXTENTS, table(runs[:first], follow)))


def folder(block, parent, sibling, name, items):
    """items: (name, data or list of items)"""
    buckets = (SYS - DIR_START) // 8
    heads = [NONE] * buckets
    for item, data in items:
        at = next(meta)
        slot = name_hash(item, buckets)
        make = folder if isinstance(data, list) else file
        make(at, block, heads[slot], item, data)
        heads[slot] = at
    inode(block, parent, sibling, b"D", name, SYS,
          (DIR_START, b"".join(struct.pack(">Q", h) for h in heads)))


text = b"".join(b"line %07d\n" % i for i in range(120000))[:BLOCK * 110 + 77]
folder(4, NONE, NONE, b"", [
    (b"hello.txt", b"hello omfs\n"),
    (b"empty", b""),
    (b"big.txt", text),
    (b"sub", [(b"inner.txt", b"inner\n"), (b"exact", text[:BLOCK])]),
    (b"no", b"c\n"), (b"on", b"d\n"),
])
put(1, b"I", struct.pack(">QQQQIIQ", 0, COUNT, 4, 3, BLOCK, 1, 1) + b"RBOMFS".ljust(64, b"\0"))
bitmap = bytearray(BLOCK)
for b in used:
    bitmap[b // 8] |= 1 << b % 8
disk[3 * BLOCK:4 * BLOCK] = bitmap
disk[:256 + 32] = b"\0" * 256 + struct.pack(">QQIIII", 1, COUNT, 0xC2993D87, BLOCK, 1, SYS)
open(sys.argv[1], "wb").write(disk)
