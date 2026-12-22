"""Builds the TRS-80, SAM Coupe, Sedoric, N88-BASIC and Atari fixtures from the published layouts.

usage: python -I mk8bit.py OUT_DIR   (writes OUT_DIR/{trs80,sam,oric,n88,atari}/ uncompressed)

These are synthetic: no DOS wrote them. See tests/fixtures/mk8bit.md for what was cross-checked.
"""
import os
import struct
import sys

OUT = sys.argv[1]


def text(tag, n):
    out = b""
    i = 0
    while len(out) < n:
        out += b"%s line %d\r" % (tag, i)
        i += 1
    return out[:n]


def save(name, data):
    path = os.path.join(OUT, name)
    os.makedirs(os.path.dirname(path), exist_ok=True)
    with open(path, "wb") as f:
        f.write(data)


def crc16(data):
    crc = 0xFFFF
    for b in data:
        crc ^= b << 8
        for _ in range(8):
            crc = ((crc << 1) ^ 0x1021 if crc & 0x8000 else crc << 1) & 0xFFFF
    return struct.pack(">H", crc)


# ---- TRS-80 ----------------------------------------------------------------------------------------

def trs_hash(name):
    a = 0
    for c in name:
        a ^= c
        a = ((a << 1) | (a >> 7)) & 0xFF
    return a or 1


def trs_disk(cyls, cyl_secs, spg, dir_cyl, version, flags, files, new_dates=False):
    """files: (name8, ext3, data, [(cyl, first granule, granules)...])"""
    disk = bytearray(cyls * cyl_secs * 256)
    gpc = cyl_secs // spg
    gat = bytearray(b"\xff" * 0x60 + b"\x00" * 0xA0)
    for c in range(cyls):
        gat[c] = 0xFF & ~((1 << gpc) - 1)
    hit = bytearray(256)
    dir_secs = 10 if spg == 5 else cyl_secs
    ents = bytearray((dir_secs - 2) * 256)
    where = lambda dec: (dec & 31) * 256 + (dec >> 5) * 32

    def take(c, g, n):
        for k in range(n):
            gat[c + (g + k) // gpc] |= 1 << ((g + k) % gpc)

    def entry(dec, attr, name, size, extents, date=(0, 0, 0, 0)):
        e = bytearray(32)
        e[0] = attr
        e[1], e[2] = date[0], date[1]
        e[3] = size & 0xFF
        e[5:16] = name
        e[16:20] = b"\x96\x42\x96\x42"
        if new_dates:
            e[18], e[19] = date[2], date[3]
        e[20:22] = struct.pack("<H", (size + 255) // 256)
        fill(e, extents)
        ents[where(dec):where(dec) + 32] = e
        hit[dec] = trs_hash(name)

    def fill(e, extents):
        e[22:32] = b"\xff" * 10
        for i, (c, g, n) in enumerate(extents[:4]):
            e[22 + 2 * i] = c
            e[23 + 2 * i] = g << 5 | (n - 1)

    entry(0, 0x5E, b"BOOT    SYS", 5 * 256, [(0, 0, 1)])
    take(0, 0, 1)
    entry(1, 0x5D, b"DIR     SYS", dir_secs * 256, [(dir_cyl, 0, dir_secs // spg)])
    take(dir_cyl, 0, dir_secs // spg)
    dec = 2
    for name, ext, data, extents in files:
        month, day = 7, 14
        date = (month, day << 3 | (86 - 80), 0, 0)
        if new_dates:  # 1994-07-14 15:42
            date = (month, day << 3, 15 << 3 | 42 >> 3, (42 & 7) << 5 | 14)
        entry(dec, 0x10, name + ext, len(data), extents, date)
        at = 0
        for c, g, n in extents:
            take(c, g, n)
            pos = (c * cyl_secs + g * spg) * 256
            part = data[at:at + n * spg * 256]
            disk[pos:pos + len(part)] = part
            at += len(part)
        assert at == len(data), name
        if len(extents) > 4:  # continue in an extended entry one row down
            more = dec + 32
            ents[where(dec) + 30] = 0xFE
            ents[where(dec) + 31] = more
            x = bytearray(32)
            x[0], x[1] = 0x90, dec
            fill(x, extents[4:])
            ents[where(more):where(more) + 32] = x
            hit[more] = hit[dec]
        dec += 1
    # A deleted file keeps its text but loses its in-use bit and hash.
    gone = bytearray(32)
    gone[5:16] = b"GONE    TXT"
    ents[where(dec):where(dec) + 32] = gone
    gat[0xCB], gat[0xCC], gat[0xCD] = version, cyls - 35 if cyls >= 35 else 0, flags
    gat[0xD0:0xD8] = b"RBTRS80 "
    gat[0xD8:0xE0] = b"07/14/86"
    gat[0xE0] = 0x0D
    base = dir_cyl * cyl_secs * 256
    disk[base:base + 256] = gat
    disk[base + 256:base + 512] = hit
    disk[base + 512:base + 512 + len(ents)] = ents
    disk[0:3] = bytes([0x00, 0xFE, dir_cyl])
    return bytes(disk)


def dmk(flat, cyls, sides, spt, dd):
    """Raw track bytes with address marks; single density stored doubled."""
    tlen = 0x1900 if dd else 0x1900
    out = bytearray(struct.pack("<BBHB", 0, cyls, tlen, 0x10 if sides == 1 else 0) + b"\0" * 11)
    for i in range(cyls * sides):
        body, marks = bytearray(), []
        for s in range(spt):
            sec = flat[(i * spt + s) * 256:(i * spt + s + 1) * 256]
            sync = b"\xa1\xa1\xa1" if dd else b""
            gap, lead = (b"\x4e" * 24, b"\0" * 12) if dd else (b"\xff" * 12, b"\0" * 6)
            head = bytes([0xFE, i // sides, i % sides, s, 1])
            data = b"\xfb" + sec
            body += gap + lead + sync
            marks.append(len(body))
            body += head + crc16(sync + head) + gap[:22] + lead + sync + data + crc16(sync + data)
        rep = 1 if dd else 2
        table = b"".join(
            struct.pack("<H", 128 + m * rep | (0x8000 if dd else 0)) for m in marks)
        raw = bytes(b for b in body for _ in range(rep))
        track = table.ljust(128, b"\0") + raw
        assert len(track) <= tlen, len(track)
        out += track.ljust(tlen, b"\x4e" if dd else b"\xff")
    return bytes(out)


HELLO = text(b"hello", 512 + 62)
FULL = text(b"full", 512)
frag = text(b"fragment", 5 * 256 * 6 - 100)
sd = trs_disk(40, 10, 5, 20, 0x51, 0x01, [
    (b"HELLO   ", b"TXT", HELLO, [(1, 0, 1)]),
    (b"FULL    ", b"BIN", FULL, [(1, 1, 1)]),
    (b"FRAG    ", b"DAT", frag, [(c, c % 2, 1) for c in range(3, 9)]),
])
save("trs80/ldos-sd.jv1", sd)
save("trs80/ldos-sd.dmk", dmk(sd, 40, 1, 10, False))
save("trs80/lsdos-ds.img", trs_disk(40, 36, 6, 20, 0x63, 0x40 | 0x20 | 8 | 2, [
    (b"HELLO   ", b"TXT", HELLO, [(1, 0, 1)]),
    (b"FRAG    ", b"DAT", frag, [(3, 5, 2), (9, 0, 3)]),
], new_dates=True))
# NEWDOS/80: granules of 5 sectors on 18-sector tracks, so lumps drift against the tracks.
nd = trs_disk(72, 10, 5, 17, 0x82, 0, [
    (b"HELLO   ", b"TXT", HELLO, [(1, 0, 1)]),
    (b"FRAG    ", b"DAT", frag, [(30, 1, 6)]),
])
save("trs80/newdos-dd.img", nd)
save("trs80/newdos-dd.dmk", dmk(nd, 40, 1, 18, True))


# ---- SAM Coupe -------------------------------------------------------------------------------------

def sam_disk():
    disk = bytearray(819200)
    pos = lambda t, s: (((t & 0x7F) * 2 + (t >> 7)) * 10 + s - 1) * 512
    order = [(t | side << 7, s) for side in (0, 1) for t in range(4 if side == 0 else 0, 80)
             for s in range(1, 11)]
    free = [a for a in order if a != (4, 1)]
    slot = 0

    def put(kind, name, data, header, code=0, info=b""):
        nonlocal slot
        body = header + data
        n = (len(body) + 509) // 510
        # Every other sector, so the chain really has to be followed.
        secs = free[0:2 * n:2]
        for a in secs:
            free.remove(a)
        e = bytearray(256)
        e[0] = kind
        e[1:11] = name.ljust(10)
        e[11:13] = struct.pack(">H", n)
        for i, (t, s) in enumerate(secs):
            nxt = secs[i + 1] if i + 1 < n else (0, 0)
            p = pos(t, s)
            disk[p:p + 510] = body[i * 510:(i + 1) * 510].ljust(510, b"\0")
            disk[p + 510:p + 512] = bytes(nxt)
            bit = order.index((t, s))
            e[15 + bit // 8] |= 1 << bit % 8
        if n:
            e[13:15] = bytes(secs[0])
        e[210:210 + len(info)] = info
        if 16 <= kind <= 20:
            e[236] = 1
            e[237:239] = struct.pack("<H", 0x8000)
            e[239] = len(data) // 16384
            e[240:242] = struct.pack("<H", len(data) % 16384)
        e[254] = code
        d = pos(slot // 20, slot % 20 // 2 + 1) + slot % 2 * 256
        disk[d:d + 256] = e
        slot += 1
        return d

    def head(kind, data):
        return struct.pack("<BHHBBBB", kind, len(data) % 16384, 0x8000, 0, 0, len(data) // 16384, 1)

    code = text(b"code", 20000)
    first = put(19, b"code.bin", code, head(19, code))
    disk[first + 210:first + 220] = b"RBSAM     "
    disk[first + 252:first + 254] = b"\x12\x34"
    d = put(21, b"games", b"", b"")
    disk[d + 250] = 1
    inner = text(b"inner", 700)
    put(16, b"inside", inner, head(16, inner), code=1)
    zx = text(b"zx", 1500)
    put(4, b"zxcode", zx, struct.pack("<BHHHH", 3, len(zx), 32768, 0, 0),
        info=b"\0\x03" + struct.pack("<HHHH", len(zx), 32768, 0, 0)[:8])
    snap = text(b"snap", 510 * 3)
    put(5, b"snapshot", snap, b"")
    gone = put(19, b"erased", b"x" * 600, head(19, b"x" * 600))
    disk[gone] = 0
    return bytes(disk)


save("sam/files.mgt", sam_disk())


# ---- Oric Sedoric ----------------------------------------------------------------------------------

def sedoric():
    tracks, spt = 42, 17
    disk = bytearray(tracks * 2 * spt * 256)
    pos = lambda t, s: ((t >> 7) * tracks + (t & 0x7F)) * spt * 256 + (s - 1) * 256
    # From the end of side 0 onto side 1.
    pool = [(t, s) for t in range(30, 42) for s in range(1, 18)]
    pool += [(0x80 | t, s) for t in range(42) for s in range(1, 18)]
    entries = []

    def put(name, ext, parts):
        """parts: (data, type flags, start address)"""
        first, count, link_at = None, 0, None
        for data, kind, start in parts:
            n = (len(data) + 255) // 256
            pairs = b""
            for i in range(n):
                a = pool.pop(0)
                pairs += bytes(a)
                p = pos(*a)
                disk[p:p + 256] = data[i * 256:(i + 1) * 256].ljust(256, b"\0")
            chunk, rest = pairs[:244], pairs[244:]
            # A sequential file keeps no length, so its end address means nothing.
            end = start + len(data) - 1 if not kind & 0x18 else 0
            desc = b"\0\0\xff" + struct.pack("<BHHHH", kind, start, end, 0, n) + chunk
            count += n
            while True:
                a = pool.pop(0)
                count += 1
                disk[pos(*a):pos(*a) + 256] = desc.ljust(256, b"\0")
                if link_at is not None:
                    disk[link_at:link_at + 2] = bytes(a)
                first = first or a
                link_at = pos(*a)
                if not rest:
                    break
                desc, rest = b"\0\0" + rest[:254], rest[254:]
        entries.append(name.ljust(9) + ext.ljust(3) + bytes(first)
                       + bytes([count & 0xFF, 0x40 | count >> 8]))

    put(b"LONG", b"TXT", [(text(b"long", 130 * 256 + 5), 0x40, 0x0600)])
    put(b"MERGED", b"COM", [(text(b"part1", 300), 0x40, 0x9000), (text(b"part2", 700), 0x40, 0xA000)])
    put(b"RECORDS", b"SEQ", [(text(b"seq", 512), 0x10, 0)])
    many = [b"\0" * 16] + entries  # the first slot is a deleted entry
    d = pos(20, 4)
    disk[d:d + 2] = bytes((20, 7))
    disk[d + 16:d + 16 + 32] = b"".join(many[:2])
    d = pos(20, 7)
    disk[d + 2] = 0x30
    disk[d + 16:d + 16 + 32] = b"".join(many[2:])
    free = len(pool)
    for sector in (2, 3):
        head = b"\xff\0" + struct.pack("<HHBBBB", free, 3, tracks, spt, 2, tracks | 0x80) + b"\x01"
        disk[pos(20, sector):pos(20, sector) + len(head)] = head
    disk[pos(20, 1) + 9:pos(20, 1) + 30] = b"RBSEDORIC".ljust(21)
    return bytes(disk), tracks, spt


def oric_dsk(flat, tracks, sides, spt):
    out = bytearray((b"MFM_DISK" + struct.pack("<III", sides, tracks, 1)).ljust(256, b"\0"))
    for i in range(tracks * sides):
        t = bytearray(b"\x4e" * 40)
        for s in range(spt):
            head = bytes([0xFE, i % tracks, i // tracks, s + 1, 1])
            data = b"\xfb" + flat[(i * spt + s) * 256:(i * spt + s + 1) * 256]
            sync = b"\xa1" * 3
            t += b"\0" * 12 + sync + head + crc16(sync + head) + b"\x4e" * 22
            t += b"\0" * 12 + sync + data + crc16(sync + data) + b"\x4e" * 40
        assert len(t) <= 6250, len(t)
        out += t.ljust(6400, b"\x4e")
    return bytes(out)


flat, tracks, spt = sedoric()
save("oric/sedoric.img", flat)
save("oric/sedoric.dsk", oric_dsk(flat, tracks, 2, spt))


# ---- N88-BASIC -------------------------------------------------------------------------------------

def n88(tracks, spt, dir_track, spc, dir_secs, reserved):
    disk = bytearray(tracks * spt * 256)
    clusters = tracks * spt // spc
    fat = bytearray(b"\xff" * 256)
    for c in reserved:
        fat[c] = 0xFE
    pool = [c for c in range(clusters - 1, 0, -1) if fat[c] == 0xFF]
    entries = b""
    for name, attr, data in ((b"HELLO bas", 0x80, text(b"n88", 300)),
                             (b"BIG   dat", 0x01, text(b"big", spc * 256 * 3 + 256 * 5))):
        n = -(-len(data) // (spc * 256))
        mine = [pool.pop(0) for _ in range(n)]
        for i, c in enumerate(mine):
            part = data[i * spc * 256:(i + 1) * spc * 256]
            disk[c * spc * 256:c * spc * 256 + len(part)] = part
            fat[c] = mine[i + 1] if i + 1 < n else 0xC0 + (len(part) + 255) // 256
        entries += name + bytes([attr, mine[0]]) + b"\xff" * 5
    entries = b"\0ONE  txt" + b"\0" * 7 + entries
    d = dir_track * spt * 256
    disk[d:d + dir_secs * 256] = entries.ljust(dir_secs * 256, b"\xff")
    for k in range(3):
        p = d + (spt - 3 + k) * 256
        disk[p:p + 256] = fat
    return bytes(disk)


def d88(flat, tracks, spt, media, fm_first=False):
    offsets, body = [], b""
    for t in range(tracks):
        offsets.append(0x2B0 + len(body))
        size = 128 if fm_first and t == 0 else 256
        for s in range(spt):
            p = (t * spt + s) * 256
            body += struct.pack("<BBBBHBBB5xH", t // 2, t % 2, s + 1, size // 256, spt,
                                0x40 if size == 128 else 0, 0, 0, size) + flat[p:p + size]
    head = b"RB-N88".ljust(17, b"\0") + b"\0" * 9 + bytes([0, media])
    head += struct.pack("<I", 0x2B0 + len(body))
    return head + b"".join(struct.pack("<I", o) for o in offsets).ljust(656, b"\0") + body


two_d = n88(80, 16, 37, 8, 12, (74, 75))
save("n88/basic-2d.d88", d88(two_d, 80, 16, 0))
save("n88/basic-2hd.d88", d88(n88(154, 26, 70, 26, 22, (0, 1, 70)), 154, 26, 0x20, True))


# ---- Atari 8-bit -----------------------------------------------------------------------------------

def atr(body, size):
    return struct.pack("<HHHB9x", 0x0296, len(body) // 16 & 0xFFFF, size, len(body) // 16 >> 16) + body


def apos(n, size):
    return (n - 1) * 128 if n <= 3 else 384 + (n - 4) * size


def sparta():
    size, count = 256, 720
    disk = bytearray(384 + (count - 3) * size)
    pool = list(range(count, 10, -1))  # downwards, so nothing is contiguous
    used = 0

    def put(data, hole=None):
        """Write a mapped file; `hole` is a sector index stored as absent."""
        nonlocal used
        n = max(1, -(-len(data) // size))
        secs = []
        for i in range(n):
            if i == hole:
                assert not any(data[i * size:(i + 1) * size])
                secs.append(0)
                continue
            a = pool.pop(0)
            secs.append(a)
            part = data[i * size:(i + 1) * size]
            disk[apos(a, size):apos(a, size) + len(part)] = part
        maps = [pool.pop(0) for _ in range(-(-n // 126))]
        for i, m in enumerate(maps):
            raw = struct.pack("<HH", maps[i + 1] if i + 1 < len(maps) else 0, maps[i - 1] if i else 0)
            raw += b"".join(struct.pack("<H", s) for s in secs[i * 126:(i + 1) * 126])
            disk[apos(m, size):apos(m, size) + size] = raw.ljust(size, b"\0")
        return maps[0]

    def entry(flag, m, length, name):
        return struct.pack("<BH", flag, m) + struct.pack("<I", length)[:3] + name + bytes(
            [14, 7, 94, 15, 42, 7])

    def folder(parent, name, entries):
        n = 23 * (1 + len(entries))
        head = struct.pack("<BH", 0x28, parent) + struct.pack("<I", n)[:3] + name + bytes(
            [14, 7, 94, 15, 42, 7])
        return head + b"".join(entries), n

    big = text(b"big", 126 * 256 + 300)
    holey = text(b"holey", 256) + b"\0" * 256 + text(b"after", 100)
    m_big, m_hole = put(big), put(holey, hole=1)
    m_in = put(text(b"inner", 400))
    m_root = pool.pop()  # reserved up front: subdirectories point back at it
    sub, n = folder(m_root, b"SUB        ", [entry(8, m_in, 400, b"INNER   TXT")])
    m_sub = put(sub)
    root, n_root = folder(0, b"MAIN       ", [
        entry(8, m_big, len(big), b"BIG     DAT"),
        entry(0x10, 99, 5, b"GONE    TXT"),
        entry(8, m_hole, len(holey), b"HOLEY   DAT"),
        entry(0x28, m_sub, n, b"SUB        "),
    ])
    data = pool.pop(0)
    disk[apos(data, size):apos(data, size) + len(root)] = root
    disk[apos(m_root, size):apos(m_root, size) + 6] = struct.pack("<HHH", 0, 0, data)
    boot = bytearray(128)
    boot[7] = 0x80
    boot[9:18] = struct.pack("<HHHBH", m_root, count, len(pool), 1, 5)
    boot[22:30] = b"RBSPARTA"
    boot[30], boot[31], boot[32] = 40, 0, 0x20
    disk[:128] = boot
    return bytes(disk)


def dos2(count, size, kind, total, mydos):
    disk = bytearray(384 + (count - 3) * size if size == 256 else count * size)
    pos = (lambda n: apos(n, size)) if size == 256 else (lambda n: (n - 1) * size)
    pool = [n for n in range(count, 3, -1) if not 340 <= n <= 368]

    def put(slot, data, wide):
        n = max(1, -(-len(data) // (size - 3)))
        secs = [pool.pop(0) for _ in range(n)]
        for i, a in enumerate(secs):
            part = data[i * (size - 3):(i + 1) * (size - 3)]
            nxt = secs[i + 1] if i + 1 < n else 0
            hi = nxt >> 8 if wide else slot << 2 | nxt >> 8
            raw = part.ljust(size - 3, b"\0") + bytes([hi, nxt & 0xFF, len(part)])
            disk[pos(a):pos(a) + size] = raw
        return n, secs[0]

    def folder(first, items):
        for slot, (flag, name, data) in enumerate(items):
            if flag & 0x10:
                start = pool[-8]
                assert pool[-8:] == list(range(start, start - 8, -1))
                start -= 7
                del pool[-8:]
                folder(start, data)
                n = 8
            else:
                n, start = put(slot, data, flag & 4)
            e = struct.pack("<BHH", flag, n, start) + name
            p = pos(first + slot // 8) + slot % 8 * 16
            disk[p:p + 16] = e

    items = [(0x42, b"HELLO   TXT", text(b"hello", 1000)), (0x80, b"GONE    TXT", b""),
             (0x62, b"LOCKED  BIN", text(b"locked", 253))]
    if mydos:
        items += [(0x46, b"WIDE    DAT", text(b"wide", 5000)),
                  (0x10, b"FOLDER     ", [(0x46, b"INNER   TXT", text(b"inner", 600))])]
    if count > 1023:  # beyond a 10-bit link, so MyDOS writes every file with wide ones
        items = [(f | 4 if f & 0x40 else f, n, d) for f, n, d in items]
    folder(361, items)
    disk[pos(360):pos(360) + 5] = struct.pack("<BHH", kind, total, len(pool))
    return bytes(disk)


save("atari/sparta-dd.atr", atr(sparta(), 256))
save("atari/mydos-dd.atr", atr(dos2(720, 256, 2, 708, True), 256))
save("atari/mydos-big.atr", atr(dos2(2880, 256, 4, 2867, True), 256))
save("atari/dos2-dd.atr", atr(dos2(720, 256, 2, 707, False), 256))
