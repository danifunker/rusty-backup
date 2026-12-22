#!/usr/bin/env python3
"""Build small extfs and xiafs volumes (Linux 1.0 layouts) for the early_linux tests.

No mkfs for either runs on a current host, so the layout is written from the Linux 1.0 headers.
usage: mkearly.py OUTDIR   (needs the zstandard module)
"""
import struct, sys, hashlib
import zstandard

MTIME = 725846400  # 1993-01-01 00:00 UTC


def build(kind, zone, big_len):
    ext = kind == 'ext'
    ninodes = 64
    itab = -(-ninodes * 64 // zone)
    imap = zmap = 1
    table = 2 if ext else 1 + imap + zmap
    first = table + itab
    per = zone // 4
    big_zones = -(-big_len // zone)
    nzones = first + big_zones + 40
    img = bytearray(nzones * zone)
    nxt = [first]

    def alloc(data=b''):
        z = nxt[0]
        nxt[0] += 1
        img[z * zone:z * zone + len(data)] = data
        return z

    def pointers(blocks):
        """Zone pointers for a list of blocks, where None is a hole."""
        direct = 9 if ext else 8
        zs = [0 if b is None else alloc(b) for b in blocks]
        out = zs[:direct] + [0] * (direct - len(zs[:direct]))
        rest = zs[direct:]

        def table_of(ptrs):
            return alloc(struct.pack('<%dI' % len(ptrs), *ptrs)) if any(ptrs) else 0
        out.append(table_of(rest[:per]))
        rest = rest[per:]
        assert len(rest) <= per * per
        out.append(table_of([table_of(rest[i:i + per]) for i in range(0, len(rest), per)]))
        return out + ([0] if ext else [])

    def put_inode(ino, mode, size, ptrs, nlinks=1):
        at = table * zone + (ino - 1) * 64
        if ext:
            raw = struct.pack('<HHIIHH12I', mode, 100, size, MTIME, 20, nlinks, *ptrs)
        else:
            # The inode's 512-byte block count rides in the top bytes of the first three pointers.
            blocks = sum(1 for p in ptrs if p) * zone // 512
            ptrs = [p | ((blocks >> (8 * i) & 0xff) << 24 if i < 3 else 0) for i, p in enumerate(ptrs)]
            raw = struct.pack('<HHHHIIII10I', mode, nlinks, 100, 20, size, MTIME + 9, MTIME + 5, MTIME, *ptrs)
        assert len(raw) == 64
        img[at:at + 64] = raw

    def split(data):
        return [data[i:i + zone] for i in range(0, len(data), zone)]

    def dir_block(entries):
        out = b''
        for i, (ino, name) in enumerate(entries):
            name = name.encode()
            need = -(-(8 + len(name)) // 8) * 8 if ext else max(12, -(-(8 + len(name)) // 4) * 4)
            rec = zone - len(out) if i == len(entries) - 1 else need
            head = struct.pack('<IHH', ino, rec, len(name)) if ext else struct.pack('<IHB', ino, rec, len(name))
            out += (head + name).ljust(rec, b'\0')
        assert len(out) == zone
        return out

    big = b''.join(b'line %07d\n' % i for i in range(big_len // 13))
    # Inode 2 is the bad-block inode in both. Entry "gone" is deleted: inode 0, name left behind.
    root = [(1, '.'), (1, '..'), (3, 'hello.txt'), (0, 'gone'), (4, 'sub'), (6, 'holes.bin'), (7, 'link'), (8, 'null')]
    put_inode(1, 0o40755, zone, pointers([dir_block(root)]), 3)
    put_inode(3, 0o100644, 12, pointers([b'hello, 1993\n']))
    put_inode(4, 0o40755, zone, pointers([dir_block([(4, '.'), (1, '..'), (5, 'big.txt')])]), 2)
    put_inode(5, 0o100644, len(big), pointers(split(big)))
    put_inode(6, 0o100600, 12 * zone + 4, pointers([None] * 12 + [b'tail']))
    put_inode(7, 0o120777, 11, pointers([b'sub/big.txt']))
    put_inode(8, 0o20666, 0, [0x103] + [0] * (11 if ext else 9))

    if ext:
        # Free blocks and inodes are linked lists; only the counts matter to a reader.
        sb = struct.pack('<14I', ninodes, nzones, 0, nzones - nxt[0], 0, ninodes - 8, first, 0,
                         (9 + 256 + 65536 + (1 << 24)) * 1024 & 0x7fffffff, 0, 0, 0, 0, 0) + struct.pack('<H', 0x137D)
        img[1024:1024 + len(sb)] = sb
    else:
        shift = {1024: 0, 2048: 1, 4096: 2}[zone]
        sb = struct.pack('<16I', zone, nzones, ninodes, nzones - first, imap, zmap, first, shift,
                         (8 + per + per * per) * zone & 0x7fffffff, 0, 0, 0, 0, 0, 0, 0x012FD16D)
        img[512:512 + len(sb)] = sb

        def bitmap(z, used, valid):
            bits = bytearray(b'\xff' * zone)
            for n in range(used + 1, valid + 1):
                bits[n // 8] &= ~(1 << (n % 8))
            img[z * zone:(z + 1) * zone] = bits
        bitmap(1, 8, ninodes)
        bitmap(2, nxt[0] - first, nzones - first)
    return bytes(img), big


out = sys.argv[1]
for name, kind, zone, blocks in [('extfs', 'ext', 1024, 300), ('xiafs-1k', 'xia', 1024, 300), ('xiafs-4k', 'xia', 4096, 1100)]:
    img, big = build(kind, zone, blocks * zone)
    packed = zstandard.ZstdCompressor(level=19).compress(img)
    open(f'{out}/{name}.img.zst', 'wb').write(packed)
    print(name, len(img), len(packed), hashlib.sha256(packed).hexdigest(), 'big', len(big), hashlib.sha256(big).hexdigest())
