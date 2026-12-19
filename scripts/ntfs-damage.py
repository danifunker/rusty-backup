#!/usr/bin/env python3
"""Make the known-bad NTFS images (set D of docs/ntfs_fsck_plan.md).

Each is a Windows-written fixture from scripts/ntfs-fixtures.ps1 with one thing
damaged, so fsck and chkdsk can be compared on it. The edits are made here and not
by rusty-backup, so a bug in our NTFS code cannot hide itself.

    python scripts/ntfs-damage.py [--dir DIR] [--only sds,owner]

Writes DIR/fs.ntfs.bad-<kind>.hd.img (odd-<kind> where chkdsk accepts it) and .img.zst, and updates DIR/catalogue-rows.tsv.
DIR defaults to regression-tests/scratch/ntfs-fixtures (gitignored). Record chkdsk's
verdicts afterwards with scripts/ntfs-chkdsk-all.ps1 (elevated).
"""

import argparse
import hashlib
import pathlib
import struct
from concurrent.futures import ThreadPoolExecutor

U16, U32, U64 = "<H", "<I", "<Q"


def get(fmt, buf, off):
    return struct.unpack_from(fmt, buf, off)[0]


def unfix(buf):
    """Undo the update sequence of a FILE record or INDX block."""
    uo, uc = get(U16, buf, 4), get(U16, buf, 6)
    for i in range(1, uc):
        end = i * 512 - 2
        assert buf[end : end + 2] == buf[uo : uo + 2], "torn source block"
        buf[end : end + 2] = buf[uo + 2 * i : uo + 2 * i + 2]
    return buf


def refix(buf):
    uo, uc = get(U16, buf, 4), get(U16, buf, 6)
    for i in range(1, uc):
        end = i * 512 - 2
        buf[uo + 2 * i : uo + 2 * i + 2] = buf[end : end + 2]
        buf[end : end + 2] = buf[uo : uo + 2]
    return buf


class Attr:
    def __init__(self, rec, pos):
        self.pos, self.type, self.len = pos, get(U32, rec, pos), get(U32, rec, pos + 4)
        self.resident = rec[pos + 8] == 0
        name = pos + get(U16, rec, pos + 10)
        self.name = rec[name : name + 2 * rec[pos + 9]].decode("utf-16le")
        if self.resident:
            self.value = pos + get(U16, rec, pos + 20)
            self.size = get(U32, rec, pos + 16)
        else:
            self.runs = list(self._runs(rec, pos + get(U16, rec, pos + 32)))
            self.size = get(U64, rec, pos + 48)

    @staticmethod
    def _runs(rec, p):
        lcn = 0
        while rec[p]:
            nl, no = rec[p] & 15, rec[p] >> 4
            count = int.from_bytes(rec[p + 1 : p + 1 + nl], "little")
            lcn += int.from_bytes(rec[p + 1 + nl : p + 1 + nl + no], "little", signed=True)
            yield (lcn if no else None, count)
            p += 1 + nl + no


class Volume:
    def __init__(self, path):
        self.d = bytearray(path.read_bytes())
        self.off = get(U32, self.d, 0x1C6) * 512
        boot = self.off
        assert self.d[boot + 3 : boot + 7] == b"NTFS", "no NTFS at partition 1"
        self.cs = get(U16, self.d, boot + 11) * self.d[boot + 13]
        cpr = struct.unpack_from("<b", self.d, boot + 64)[0]
        self.rs = self.cs * cpr if cpr > 0 else 1 << -cpr
        self.mft = None
        first = self.off + get(U64, self.d, boot + 48) * self.cs
        self.mft = self.attr(unfix(self.d[first : first + self.rs]), 0x80)

    def at(self, attr, pos):
        """Image offset of byte `pos` of a non-resident stream."""
        vcn, intra = divmod(pos, self.cs)
        for lcn, count in attr.runs:
            if vcn < count:
                return self.off + (lcn + vcn) * self.cs + intra
            vcn -= count
        raise ValueError("past the end of the stream")

    def record(self, n):
        at = self.at(self.mft, n * self.rs)
        return unfix(self.d[at : at + self.rs])

    def put_record(self, n, rec):
        at = self.at(self.mft, n * self.rs)
        self.d[at : at + self.rs] = refix(rec)

    @staticmethod
    def attrs(rec):
        pos = get(U16, rec, 0x14)
        while get(U32, rec, pos) != 0xFFFFFFFF:
            a = Attr(rec, pos)
            yield a
            pos += a.len

    def attr(self, rec, atype, name=""):
        return next(a for a in self.attrs(rec) if (a.type, a.name) == (atype, name))

    def find(self, name):
        """The base record of the file holding the name `name`."""
        for n in range(self.mft.size // self.rs):
            at = self.at(self.mft, n * self.rs)
            if self.d[at : at + 4] != b"FILE" or not self.d[at + 0x16] & 1:
                continue
            rec = self.record(n)
            for a in self.attrs(rec):
                if a.type == 0x30 and rec[a.value + 66 : a.value + a.size].decode("utf-16le") == name:
                    # An extension record names its base; a base record has 0 there.
                    return get(U64, rec, 0x20) & 0xFFFFFFFFFFFF or n
        raise LookupError(name)

    def edit_index(self, n, name, want, edit):
        """Call edit(buf, entry) on the one entry of index `name` whose key satisfies want."""
        hits = 0
        rec = self.record(n)
        root = self.attr(rec, 0x90, name)
        if self._entries(rec, root.value + 16, want, edit):
            self.put_record(n, rec)
            hits += 1
        bs = get(U32, rec, root.value + 8)
        for a in [a for a in self.attrs(rec) if (a.type, a.name) == (0xA0, name)]:
            for pos in range(0, a.size, bs):
                at = self.at(a, pos)
                if self.d[at : at + 4] != b"INDX":
                    continue
                buf = unfix(self.d[at : at + bs])
                if self._entries(buf, 0x18, want, edit):
                    self.d[at : at + bs] = refix(buf)
                    hits += 1
        assert hits == 1, f"{hits} matching entries in {name}"

    @staticmethod
    def _entries(buf, node, want, edit):
        pos = node + get(U32, buf, node)
        while not get(U16, buf, pos + 12) & 2:
            if want(bytes(buf[pos + 16 : pos + 16 + get(U16, buf, pos + 10)])):
                edit(buf, pos)
                return True
            pos += get(U16, buf, pos + 8)
        return False


def std_info(field, value):
    """Overwrite a u32 of readme.txt's $STANDARD_INFORMATION."""

    def damage(v):
        n = v.find("readme.txt")
        rec = v.record(n)
        struct.pack_into(U32, rec, v.attr(rec, 0x10).value + field, value)
        v.put_record(n, rec)

    return damage


def flip(name, atype, mask):
    """Flip bits in the first byte of a resident attribute of file `name`."""

    def damage(v):
        n = v.find(name)
        rec = v.record(n)
        rec[v.attr(rec, atype).value] ^= mask
        v.put_record(n, rec)

    return damage


def sds(offsets):
    """Flip a byte of the first descriptor at each copy's offset in $SDS."""

    def damage(v):
        stream = v.attr(v.record(9), 0x80, "$SDS")
        for o in offsets:
            v.d[v.at(stream, o + 28)] ^= 0x10

    return damage


def security_index(name):
    """Point the entry for security id 0x100 sixteen bytes past its descriptor."""

    def damage(v):
        idpos = 0 if name == "$SII" else 4

        def edit(buf, e):
            data = e + get(U16, buf, e)
            struct.pack_into(U64, buf, data + 8, get(U64, buf, data + 8) + 16)

        v.edit_index(9, name, lambda k: get(U32, k, idpos) == 0x100, edit)

    return damage


def upcase_table(v):
    v.d[v.at(v.attr(v.record(10), 0x80), 2 * 0x61)] = 0x61


def upcase_info(remove):
    def damage(v):
        rec = v.record(10)
        a = v.attr(rec, 0x80, "$Info")
        if remove:
            used = get(U32, rec, 0x18)
            rec[a.pos : used] = rec[a.pos + a.len : used] + bytes(a.len)
            struct.pack_into(U32, rec, 0x18, used - a.len)
        else:
            rec[a.value + 8] ^= 0xFF
        v.put_record(10, rec)

    return damage


def extend_flag(v):
    rec = v.record(11)
    rec[0x16] &= ~2 & 0xFF
    v.put_record(11, rec)


def system_name(v):
    """$Boot becomes $Bopt in its record and in the root index, so only the name is wrong."""
    old, new = "$Boot".encode("utf-16le"), "$Bopt".encode("utf-16le")
    rec = v.record(7)
    at = v.attr(rec, 0x30).value + 66
    assert rec[at : at + 10] == old
    rec[at : at + 10] = new
    v.put_record(7, rec)

    def edit(buf, e):
        buf[e + 16 + 66 : e + 16 + 76] = new

    v.edit_index(5, "$I30", lambda k: k[66:] == old, edit)


def own_descriptor(v):
    """Give data.bin the root's $SECURITY_DESCRIPTOR beside its security id."""
    n = v.find("data.bin")
    rec, root = v.record(n), v.record(5)
    src = v.attr(root, 0x50)
    attr = root[src.pos : src.pos + src.len]
    struct.pack_into(U16, attr, 14, get(U16, rec, 0x28))
    at = next(a.pos for a in v.attrs(rec) if a.type > 0x50)
    used = get(U32, rec, 0x18)
    assert used + len(attr) <= v.rs, "no room in the record"
    rec[at : used + len(attr)] = attr + rec[at:used]
    struct.pack_into(U32, rec, 0x18, used + len(attr))
    struct.pack_into(U16, rec, 0x28, get(U16, rec, 0x28) + 1)
    v.put_record(n, rec)


def link_count(name, by=1):
    def damage(v):
        n = v.find(name)
        rec = v.record(n)
        struct.pack_into(U16, rec, 0x12, get(U16, rec, 0x12) + by)
        v.put_record(n, rec)

    return damage


# kind: (source fixture, damage, what it is). chkdsk accepts the odd- ones.
KINDS = {
    "sds": ("features", sds([0]), "A byte of a descriptor in $Secure:$SDS, first copy only."),
    "sds-both": ("features", sds([0, 0x40000]), "The same byte in both copies of $Secure:$SDS."),
    "sii": ("features", security_index("$SII"), "A $Secure:$SII entry with a wrong $SDS offset."),
    "sdh": ("features", security_index("$SDH"), "A $Secure:$SDH entry with a wrong $SDS offset."),
    "secid": ("features", std_info(0x34, 9999), "A file with a security id $Secure lacks."),
    "odd-owner": ("features", std_info(0x30, 77777), "A file with an owner id $Quota lacks."),
    "objid": ("features", flip("a.txt", 0x40, 0xFF), "A file whose object id differs from $ObjId."),
    "reparse": ("features", flip("junction", 0xC0, 0x01), "A reparse tag that differs from $Reparse."),
    "upcase": ("features", upcase_table, "$UpCase maps 'a' to itself."),
    "upcase-noinfo": ("features", upcase_info(True), "$UpCase without its $Info stream."),
    "upcase-badinfo": ("features", upcase_info(False), "A byte of $UpCase:$Info's checksum."),
    "sysname": ("features", system_name, "Record 7 named $Bopt, in the record and the root index."),
    "sysflag": ("features", extend_flag, "$Extend without its directory flag."),
    "odd-links": ("features", link_count("data.bin"), "A link count one above the file's names."),
    "odd-links-low": ("features", link_count("a.txt", -1), "A link count one below the file's names."),
    "secid-beside": ("features", own_descriptor, "A file with a security id and its own descriptor."),
    "odd-links-attrlist": (
        "attrlist",
        link_count("target.bin"),
        "A link count one above the names of a file with an $ATTRIBUTE_LIST.",
    ),
}


def main():
    ap = argparse.ArgumentParser(description=__doc__.splitlines()[0])
    here = pathlib.Path(__file__).resolve().parent.parent
    ap.add_argument("--dir", type=pathlib.Path, default=here / "regression-tests/scratch/ntfs-fixtures")
    ap.add_argument("--only", help="comma-separated kinds: " + ", ".join(KINDS))
    args = ap.parse_args()
    import zstandard

    chosen = args.only.split(",") if args.only else list(KINDS)
    rows_file = args.dir / "catalogue-rows.tsv"
    rows = {}
    if rows_file.exists():
        for line in rows_file.read_text(encoding="utf-8").splitlines():
            rows[line.split("\t")[0]] = line
    verdicts = {}
    verdict_file = args.dir / "verdicts.tsv"
    if verdict_file.exists():
        for line in verdict_file.read_text(encoding="utf-8").splitlines()[1:]:
            verdicts[line.split("\t")[0]] = line.split("\t")[2]
    def build(kind):
        source, damage, what = KINDS[kind]
        src = args.dir / f"fs.ntfs.win11-{source}.hd.img"
        v = Volume(src)
        damage(v)
        fid = f"fs.ntfs.{kind if kind.startswith('odd-') else 'bad-' + kind}.hd"
        raw = bytes(v.d)
        (args.dir / f"{fid}.img").write_bytes(raw)
        packed = zstandard.ZstdCompressor(level=19).compress(raw)
        (args.dir / f"{fid}.img.zst").write_bytes(packed)
        verdict = verdicts.get(fid, "not run")
        note = f"win11-{source} with one change: {what} chkdsk: {verdict}. Whole disk, NTFS at @1."
        return fid, what, "\t".join(
            [fid, f"{fid}.img.zst", str(len(packed)), hashlib.sha256(packed).hexdigest(),
             hashlib.sha256(raw).hexdigest(), "generated-win11 + scripts/ntfs-damage.py", "no", "synthetic", note]
        )

    # zstd releases the GIL; four at a time keeps memory near 1 GB.
    with ThreadPoolExecutor(4) as pool:
        for fid, what, row in pool.map(build, chosen):
            rows[fid] = row
            print(f"{fid}: {what}")
    rows_file.write_bytes(("\n".join(rows.values()) + "\n").encode("utf-8"))


if __name__ == "__main__":
    main()
