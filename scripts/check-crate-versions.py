#!/usr/bin/env python3
"""Fail when a manifest asks for a workspace crate at a version that crate no longer is.

Every `crates/*` dependency is written `{ path = "...", version = "..." }`: the path is used
inside this repository, the version once published. If the version requirement stops matching
the crate's own version (a breaking bump on one side only), crates.io users get two
incompatible copies of the same crate. This checks the workspace crates, the app and the
vintage manifests (`rb-cli-vintage`, `rb-cli-ppc`, `rb-cli-sol9`) and the front ends.
"""
import pathlib
import re
import sys

try:
    import tomllib
except ModuleNotFoundError:  # Python < 3.11
    import tomli as tomllib

ROOT = pathlib.Path(__file__).resolve().parent.parent


def parse(ver):
    return tuple(int(x) for x in re.findall(r"\d+", ver)[:3]) + (0,) * (3 - len(re.findall(r"\d+", ver)[:3]))


def caret_ok(req, have):
    """Cargo's default (caret) requirement: `req` <= `have`, same left-most non-zero part."""
    req = req.strip().lstrip("^")
    if req.startswith(("=", ">", "<", "~", "*")):
        return True
    r, h = parse(req), parse(have)
    if h < r:
        return False
    parts = len(re.findall(r"\d+", req))
    if r[0] != 0:
        return h[0] == r[0]
    if parts >= 2 and r[1] != 0:
        return h[:2] == r[:2]
    if parts >= 3:
        return h == r
    return h[0] == 0 if parts == 1 else h[:2] == r[:2]


def main():
    crates = {}
    for m in sorted((ROOT / "crates").glob("*/Cargo.toml")):
        pkg = tomllib.loads(m.read_text())["package"]
        crates[m.parent.resolve()] = (pkg["name"], pkg["version"])
    manifests = sorted((ROOT / "crates").glob("*/Cargo.toml"))
    manifests += [ROOT / "Cargo.toml"]
    manifests += [ROOT / d / "Cargo.toml" for d in ("rb-cli-vintage", "rb-cli-ppc", "rb-cli-sol9")]
    manifests += sorted((ROOT / "frontends").glob("*/Cargo.toml"))
    bad = []
    for m in manifests:
        if not m.exists():
            continue
        doc = tomllib.loads(m.read_text())
        tables = [doc.get(k, {}) for k in ("dependencies", "dev-dependencies", "build-dependencies")]
        for tgt in doc.get("target", {}).values():
            tables += [tgt.get(k, {}) for k in ("dependencies", "dev-dependencies")]
        for deps in tables:
            for key, spec in deps.items():
                if not isinstance(spec, dict) or "path" not in spec:
                    continue
                target = (m.parent / spec["path"]).resolve()
                if target not in crates:
                    continue
                name, have = crates[target]
                req = spec.get("version")
                rel = m.relative_to(ROOT)
                if req is None:
                    if m.parent.parent == ROOT / "crates":
                        bad.append(f"{rel}: {key} has no version, so it cannot be published")
                    continue
                if not caret_ok(req, have):
                    bad.append(f"{rel}: {key} asks for {req}, but {name} is {have}")
    for b in bad:
        print(b)
    print(f"{len(bad)} mismatch(es) across {len(manifests)} manifests")
    return 1 if bad else 0


if __name__ == "__main__":
    sys.exit(main())
