#!/usr/bin/env python3
"""UFS grow: rb-cli grows a volume FreeBSD made, then FreeBSD 15.1's fsck_ffs judges it.

    ufs_grow_freebsd.py ufs1|ufs2

ufs1 grows fs.ufs1.freebsd151.hd (256 MiB, 4 groups) to 2 GiB, and ufs2 grows
fs.ufs2.freebsd151-ckhash.hd (512 MiB, FreeBSD 12+ CRC32C check-hashes) to 2 GiB,
each with `rb-cli resize`, so the run adds groups, extends the last one and grows
the cylinder summary. The check is oracles/freebsd/fsck_ffs.py, which needs
local.toml's `[emulators] freebsd15`.
"""

import os
import struct
import subprocess
import sys

sys.path.insert(0, os.path.dirname(os.path.abspath(__file__)))
import scenario as sc  # noqa: E402

FIXTURES = {
    "ufs1": "fs.ufs1.freebsd151.hd.img",
    "ufs2": "fs.ufs2.freebsd151-ckhash.hd.img",
}
ORACLE = os.path.join(sc.REGRESS, "oracles", "freebsd", "fsck_ffs.py")
SIZE = 2 << 30


def main():
    variant = sys.argv[1] if len(sys.argv) > 1 else "ufs2"
    if variant not in FIXTURES:
        print(__doc__)
        sys.exit(2)
    sc.serialvm.emulator_path("freebsd15")
    work = sc.workdir()
    img = sc.fixture(FIXTURES[variant], work)
    with open(img, "r+b") as f:
        f.truncate(SIZE)
    sc.rb("resize", img, "--size", str(SIZE))
    # The control breaks the last group, one the grow wrote.
    sc.damage(img, [(last_cg(img), 2048)])
    p = subprocess.run([sys.executable, ORACLE, img], capture_output=True, text=True, timeout=900)
    print(p.stdout[-2500:] + p.stderr[-500:])
    sc.finish(p.returncode, work)


def last_cg(path):
    """Offset of the last cylinder group header of the (little-endian, FreeBSD) volume."""
    with open(path, "rb") as f:
        for sb in (65536, 8192):
            f.seek(sb)
            b = f.read(1376)
            if struct.unpack("<I", b[1372:1376])[0] in (0x011954, 0x19540119):
                cblkno, ncg, fsize, fpg = (struct.unpack("<i", b[o:o + 4])[0] for o in (12, 44, 52, 188))
                return ((ncg - 1) * fpg + cblkno) * fsize
    raise SystemExit(f"no UFS superblock in {path}")


if __name__ == "__main__":
    main()
