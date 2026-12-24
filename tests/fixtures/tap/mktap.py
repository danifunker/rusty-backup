"""Builds the SIMH tape fixtures. usage: python3 mktap.py OUT_DIR  (needs GNU tar; writes OUT_DIR/*.tap)"""
import os
import struct
import subprocess
import sys
import tempfile

out = sys.argv[1]
os.makedirs(out, exist_ok=True)


def text(tag, n):
    o, i = b"", 0
    while len(o) < n:
        o += b"%s line %d\n" % (tag, i)
        i += 1
    return o[:n]


def rec(data):
    return struct.pack("<I", len(data)) + data + bytes(len(data) % 2) + struct.pack("<I", len(data))


def blocked(data, size):
    return b"".join(rec(data[i:i + size]) for i in range(0, len(data), size))


MARK = bytes(4)
with tempfile.TemporaryDirectory() as t:
    long = "a-long-folder-name-" * 6
    for d in ("etc", "usr", long):
        os.mkdir(f"{t}/{d}")
    files = {"etc/motd": b"hello\n", "usr/big.txt": text(b"big", 30000), f"{long}/leaf.txt": b"deep\n", "old.txt": text(b"old", 700)}
    for name, data in files.items():
        open(f"{t}/{name}", "wb").write(data)
        os.chmod(f"{t}/{name}", 0o640)
    os.symlink("motd", f"{t}/etc/motd.link")
    os.link(f"{t}/etc/motd", f"{t}/etc/twin")

    def tar(*args):
        same = ["--sort=name", "--owner=root:0", "--group=root:0", "--mtime=@981173106"]
        return subprocess.run(["tar", "-C", t, *same, "-cf", "-", *args], check=True, stdout=subprocess.PIPE).stdout

    gnu = tar("--format=gnu", "etc", "usr", long)
    old = tar("--format=v7", "old.txt")
# An odd-length record, an erase gap, an empty tape file, then a tar in the old format.
open(f"{out}/unix.tap", "wb").write(
    rec(text(b"boot", 1537)) + MARK + blocked(gnu, 10240) + struct.pack("<I", 0xFFFFFFFE) + MARK + MARK
    + blocked(old, 5120) + MARK + MARK + b"\xff" * 4)


def labelled(code):
    def group(*lines):
        return b"".join(rec(line.ljust(80).encode(code)) for line in lines) + MARK

    def hdr(kind, name, n):
        return f"{kind}1{name:<17}RBTAPE0001{n:04}000100 01034 01034 000000"

    tape = b""
    for n, (name, data) in enumerate((("README.TXT", text(b"readme", 2000)), ("SOURCE.DAT", text(b"source", 5001))), 1):
        first = ["VOL1RBTAPE"] if n == 1 else []
        tape += group(*first, hdr("HDR", name, n), "HDR2F0080000080") + blocked(data, 800) + MARK + group(hdr("EOF", name, n), "EOF2F0080000080")
    return tape + MARK


open(f"{out}/ansi.tap", "wb").write(labelled("ascii"))
open(f"{out}/ibm.tap", "wb").write(labelled("cp037"))
