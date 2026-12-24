# Fixture Policy and Catalog

## The rule

**No fixture file, and no path to a fixture file, is ever committed to this
repository.** Case manifests reference fixtures by *logical ID* only. The
mapping from ID to a real file lives in the catalogue beside the corpus, which
is itself gitignored — and a run resolves it entirely on local disk. See
§ Local first.

This keeps the repo small, keeps redistribution-restricted material out of
git history, and lets different hosts hold different subsets of the corpus
without the manifests changing.

Note this is a different policy from `tests/fixtures/`, which *does* commit
small synthetic `.zst` fixtures for `cargo test`. Those stay where they are.
The regression corpus is the large, real-world, non-redistributable set.

## Locations

### Local first

**A run reads local disk. It never reads a share.**

```
rb-regress fixtures --sync      # copy the corpus down, once
rb-regress run                  # everything from here is local
```

`local.toml` names two separate things and the difference matters:

| key | what | read by |
|-----|------|---------|
| `fixture_root` | the working copy a run reads | every command |
| `corpus_source` | where `--sync` fetches from | `fixtures --sync`, nothing else |

Pointing `fixture_root` straight at the share works, and is a mistake. It is
slow; a share that drops mid-run produces a wall of `skip-fixture` that reads
like a corpus problem; it makes the share's address a runtime dependency of
the suite, which on a public repository is how a private path ends up in a
doc; and it hides gaps in the corpus itself.

That last one is not hypothetical. Three optical cases passed for weeks
against the share and failed the moment the corpus was copied local, because
the share still held sibling files — `BOOKSHELF.img`, `BOOKSHELF.sub`,
`mixedmode-both.bin` — that `sync` had never been asked to fetch. A fixture
stored in its own directory is a **set**: only its entry point is catalogued,
and a CloneCD dump is nothing without its `.img` and `.sub`. `sync` now brings
the whole directory.

The control for "is it really local": move `fixtures/` aside and run. Every
corpus-backed case must report `skip-fixture`. Anything that still passes is
reading something it should not be.

### Where things live

**The source's address is not in this repository and must not be added.** It
lives in `regression-tests/local.toml`, which is gitignored; see
`local.toml.example`. This table used to give a literal `\\HOST\share\...`
path, which was both wrong and something a public repo should never carry.

| What | Where, relative to the corpus root |
|------|-------|
| Corpus | `fixtures\` |
| Large-fixture annex | `fixtures-large\` |
| Catalog | `fixture-map.tsv` |
| Gap list | `missing-fixtures.md` |
| Run reports | `runs\` |
| Inventory scans | `scans\` |

**The catalogue travels with the corpus.** It sits beside the fixture
directory, not inside it, and `--sync` copies it down first — so with
`fixture_root = "fixtures"` the runner reads
`regression-tests/fixture-map.tsv` (gitignored), and `--sync` keeps it
current.

That closes a trap the old share-rooted setup had. There were two copies of
the catalogue, the repo one drifted four rows behind, and appending to the
wrong one produced a `fixtures` count that stubbornly refused to change. Now
there is one local copy and one command that refreshes it. When you add a
fixture, append to the catalogue at the source and re-run `--sync`.

The runner locates the corpus through, in order: `--fixture-root`, the
`RB_FIXTURE_ROOT` environment variable, then a gitignored
`regression-tests/local.toml`. It never hardcodes a path.

## Logical ID scheme

Lowercase, dot-separated, stable forever. Renaming an ID is a breaking change
to every manifest that references it.

```
<axis>.<family>.<variant>.<shape>
```

- `axis` — one of `fs`, `fmt`, `optical`, `part`, `hw`
- `family` — the filesystem / container / scheme, matching `COVERAGE.md`
- `variant` — the meaningful sub-variant, or `base`
- `shape` — `floppy`, `hd`, `cd`, `superfloppy`, `multipart`

Examples:

```
fs.fat16.dos622.hd
fs.fat12.base.floppy
fs.cpm.amstrad-data.floppy
fs.affs.ffs-intl.hd
fs.hfsplus.journalled.hd
fs.xfs.v5.hd
fmt.chd.single-file.hd
fmt.gho.password.hd
fmt.woz.base.floppy
optical.iso9660.rockridge.cd
part.ahdi.xgm-chain.multipart
part.x68k.scsi.multipart
```

## Minimum corpus

The inventory scan turned up **6,400 candidate files totalling ~2 TB** across
the four sources. Almost none of that should become a fixture. The corpus has
to be copyable to a laptop, a Linux box, a Mac and eventually a PowerPC
machine, so the governing question is not "what could we test with" but
"what is the smallest set that still proves the matrix".

### The provenance rule — read this first

**No fixture may be produced by rusty-backup.** A fixture exists to be an
independent opinion about what the bytes should look like; one we generated
ourselves is not independent, and a bug on both the write and read side
cancels out silently. See `README.md` § "Why tier 1 is not coverage".

Acceptable provenance, best first:

1. **Real-world vendor media** — install CDs, shipped game disks, images
   pulled off working hardware. Proves compatibility with what users
   actually own, quirks included.
2. **The canonical third-party formatter** — `mkfs.fat`, `mkfs.jfs`,
   `mkfs.reiserfs`, `makefs`/`newfs`, `mkfs.cpm`, Apple Disk Utility,
   `chdman`. These *are* the reference implementations, so an image one
   produces is a legitimate oracle.
3. **Never `rb-cli`.** Not `new`, not `reformat`, not `convert`.

Audited 2026-08-02: every generator under `scripts/` uses a third-party tool
(`mkfs.fat`, `mkfs.cpm`, `mkfs.jfs`, `mkfs.reiserfs`, `makefs`, `newfs`).
The committed corpus is clean. Keep it that way — a new generator that
shells out to `rb-cli` is a bug in the test suite, not a shortcut.

Record the producing tool and its version in the catalogue `origin` column,
so a future reader can tell a vendor image from a `mkfs` image at a glance.

### What rusty-backup's own builders are still for

`rb-cli new` / `reformat` / `convert` remain useful, just not as fixtures:

- **Tier 1 smoke** — build, read back, catch panics and round-trip
  regressions. Never the sole coverage for a format.
- **Tier 6 subjects** — build an image, then hand it to `fsck.ext4`,
  `chdman info`, `qemu-img check`, `unsquashfs -s`, or mount it on the real
  OS. That is a genuine test of the write path, because the verdict comes
  from somebody else.

The distinction throughout: *rusty-backup output is a thing under test, never
a source of truth.*

### Resolution order

Every case resolves its input through the first of these that can supply it.

**1. A reference fixture already in `tests/fixtures/` — 0 extra bytes.**

**2. A reference fixture on the NAS corpus.**

**3. Generate one with the canonical third-party formatter**, and add the
script to `scripts/` so it is reproducible.

For context, here is what our own builders can construct. This is **not** a
list of things that need no fixture — it is the list of write paths that need
a tier-6 oracle behind them:

| Builder | Reach |
|---------|-------|
| `new volume` | hfs, hfsplus, hfv, fat, ntfs, hpfs, ext, ext3, ext4, affs, prodos, efs, minix2, minix3 |
| `new floppy` | fat, hfs, atari, apple-dos, cpm (9 DPB presets), os9, ucsd, trdos, ti99, oric, mfs, adfs, minix |
| `new hd` | x68k (Human68k + X68000 table), sgi-efs (SGI volume header + EFS) |
| `optical new` | sgi-efs CD |
| `squashfs create` | SquashFS, from any host directory |
| `reformat` | same filesystem set, applied in place |
| `convert --format` | chd, chd-dvd, chd-cd, bincue, vhd, vhd-dynamic, qcow2, vmdk-flat, vmdk-sparse, raw, twomg, woz, moof, dc42 |
| `floppy convert` | xdf, hdm, dim, d88 |
| `backup --format` | zstd, gzip, lz4, raw, VHD, single-file CHD |

That is roughly **26 filesystem families and 18 container formats we can
write**, and 13 of the 14 `new volume` filesystems format at 2 MB
(ext3/ext4 need 8 MB), so building them during a run is cheap.

**Read this as a workload, not a saving.** An earlier revision of this
document counted these as "covered with zero stored bytes". That was wrong:
being able to write a format is not evidence of writing it *correctly*.
Every one of those 26 + 18 now needs

- a **reference fixture** so the read path is checked against somebody
  else's bytes, and
- a **tier-6 oracle** so the write path is checked by somebody else's tool.

So the corpus requirement went up, not down. The compensation is that the
oracle side is mostly free — `fsck.ext4`, `fsck_msdos`, `chdman info`,
`qemu-img check`, `unsquashfs -s`, `cpmtools` and mounting on the host cover
a large share of that list without hosting a single extra byte.

### Step 1 in detail — what the repo already carries

`tests/fixtures/` holds **68 files totalling 4.0 MB**, all zstd-compressed and
already cloned onto every machine that has the source. Most are under 5 KB
(`test_fat16.img.zst` is 842 bytes; `test_cbm_1541.d64.zst` is 196).

`fixture-map.repo.tsv` maps logical IDs onto these via a `repo:` relpath
prefix. Those rows resolve with **no NAS, no network and no configured
fixture root** — a bare clone can run them. 45 IDs are mapped today,
totalling 3.3 MB, and they cover the filesystems with no builder: exFAT,
APFS, btrfs, JFS, ReiserFS, UFS1/2, XFS v4/v5, CBM DOS across five drive
models, RS-DOS, OS-9, DragonDOS, Acorn DFS, CP/M variants, Human68k, Ghost
(including the password path), MSA and AHDI.

### Step 2 in detail — what the NAS corpus still has to supply

What remains after the repo fixtures is genuinely short:

| Still needed | Why | Candidate source |
|--------------|-----|------------------|
| Apple Lisa FS | no builder, no committed fixture | — |
| PFS3, SFS | builders exist inside the engine for tests but are not exposed on the CLI | promote the internal `create_blank_pfs3` / `create_blank_sfs` to `new volume` and this row disappears |
| Alto BFS/TFS, Pilot/Cedar, Dwarf | no builder, no committed fixture | NAS `Software/PARC-Stuff.zip` |
| QDOS QXL.WIN | only a microdrive anchor is committed | — |
| DMG, NDIF/self-mounting, sparseimage, DART | read-only container formats | NAS `Software` (114 `.dmg`), `Old Mac Stuff` |
| IMZ (encrypted), ZIP-disk, WinImage, cb-dos/cbk | read-only container formats | — |
| Amiga ADF / HDF / ADZ / HDZ | real-world Amiga media | **ConsoleGames: 155 `.adf`, 11 `.hdf`** |
| Optical: UDF, High Sierra, VMS ODS-2, GameCube/Wii, CD-i, 3DO | no builder | ConsoleGames `.cdi` / `.iso`, but **cut to size first** |
| Floppy preservation: `.imd` | sector format | ConsoleGames: 15 `.imd`. (`.scp` and `.hfe` are now covered: `flux.scp.*` / `flux.hfe*.*`, made with Greaseweazle `gw convert` from disks whose sector dumps are already fixtures.) |
| A handful of real-world "messy" images | fragmentation, vendor quirks, known-bad | any source |

Scanning found **28,196 candidates / ~6.7 TB** across the three reachable
sources, so material is never the constraint — selection is. ConsoleGames
alone holds 2,525 GiB of `.chd` and 1,932 GiB of `.iso` that have no fixture
value whatsoever. Take the `.adf`/`.hdf`/`.scp`/`.imd` gap-fillers, minimise
the optical picks aggressively, and leave the rest where it is.

Perhaps **25–40 fixtures**. At the sizes the committed corpus already
demonstrates, that is tens of megabytes, not gigabytes.

### Budget

**Hard ceiling on the core corpus: 250 MB.** If a fixture would push past it,
minimise something first. Optical fixtures are the main risk — a real ISO can
be 700 MB on its own, so cut them to the smallest disc that still carries the
structure under test rather than storing a whole game or install disc.

Track the total in the catalogue; the run report prints it.

### Oracles: what they are vs whether you have them

Same split as the corpus, for the same reason.

| file | tracked? | holds |
|------|----------|-------|
| `data/oracles.toml` | **yes** | what an oracle *is* — tool, kind, what it proves, the `check` command |
| `data/oracles.local.toml` | **no**, gitignored | whether *this* machine has it, and where |

```bash
rb-regress oracles --detect    # probe this host, rewrite the overlay
rb-regress oracles --set fs-uae=/path/to/fs-uae    # provide one by hand
rb-regress oracles --export    # print it, to seed another machine
```

**Scanning a MiSTer.** The board is just another host in `local.toml` — give
that entry an `ssh` target and:

```bash
rb-regress oracles --scan mister-core
```

It lists `/media/fat/_Computer/*.rbf`, strips MiSTer's `_YYYYMMDD` build-date
suffix (which moves on every board update, so the bare name is the only stable
identifier), and matches what it finds against the `core` field on each
`mister-core-*` oracle. Cores present are recorded `verified`; cores the
registry names and the board lacks are reported as **MISSING** rather than
quietly skipped. Results merge into the overlay, so a scan never discards what
`--detect` found on this machine.

The core names were read off a real board, not guessed — `Ti994a`, not
`TI-99_4A`, and `CoCo3` rather than `CoCo2`.

Nothing new to configure: the board's address and key are in `local.toml` with
every other machine, which is the one file that never reaches the repo.

**Finding emulators.** They install as apps, not commands, so `PATH` alone
never finds them. `--detect` also searches the platform's usual roots —
`%ProgramFiles%`, `C:/Tools`, `C:/Emulators` on Windows; `/Applications` (into
`.app/Contents/MacOS`) on macOS; `/opt` and `~/.local/bin` on Linux — one level
deep. Point it somewhere else with `RB_EMULATOR_DIRS`, which takes the
platform's path separator and needs no edit to anything.

If it still cannot find one, `--detect` **asks**, and writes what you give it.
Only for emulators, and only on a terminal:

- **Only emulators**, because that is the case where the tool *is* installed and
  we merely cannot see it. A package oracle that came back absent is genuinely
  not installed — prompting there would be 18 questions to reach the 5 that matter.
- **Only on a terminal**, because the harness runs in CI and over ssh, where a
  prompt nobody answers is indistinguishable from a hang. `--no-prompt` forces
  the quiet path.

A blank answer skips; a path that does not exist is refused and re-asked rather
than written and discovered weeks later as a silent skip.

A `--set` hint is sticky: it survives re-detection, which is the point. Note the
check is only that the path *exists* — nothing verifies it is the program you
named, so a wrong path stays wrong until you overwrite it.

An emulator whose binary is found records **`installed`**, not `verified`: the
binary alone does not make the oracle runnable, since it still needs a
configured guest. `verified` would overclaim and `manual` would hide it.

An overlay row replaces the tracked one for the same `(oracle, platform)`.

**Why the split.** A path like `D:/ROMs/Amiga/Shared/rom` was committed to a
public repo because availability lived in the tracked file. Machine paths are
neither portable nor publishable; the tracked registry now carries no
`path_hint` at all. Re-running `--detect` preserves hints you have already
recorded, because it reads them back from the merged registry.

**Two things `--detect` deliberately will not do:**

- A `mount` oracle is the *kernel's* opinion, so it is only probed on
  Linux / WSL / the MiSTer HPS. Probing the program name on Windows found
  Cygwin's unrelated `mount` and called AFFS "verified" — a confidently wrong
  answer, which is the worst kind here.
- An emulator or MiSTer core is recorded `manual`, not `absent`. `which` cannot
  find a running guest, and "absent" would read as a missing install rather
  than a different kind of oracle.

A `path_hint` may name the program or the directory holding it — `chdman`'s is
a directory, and testing it as a file reported the tool missing on a box that
has it.

### Declaring what a fixture is

The catalogue's last three columns let a row state its own identity, and
`rb-regress fixtures --identify` enforces it by running `rb-cli inspect`:

| column | meaning |
|--------|---------|
| `expect_fs` | the filesystem it must identify as (`HPFS`, `DOS 3.3`, …) |
| `expect_layout` | `superfloppy`, `partitioned`, or a scheme name (`mbr`, `rdb`, …) |
| `fs_type` | a `--fs-type` preset the fixture needs to be identifiable at all — CP/M disks carry no signature |

**Why this exists.** `origin = harvested-verified` used to mean "`rb-cli inspect`
opened it", which a universal reader says about *anything*: an Apple DOS fixture
that was really a bare bootloader with no VTOC passed that bar and sat in the
corpus for weeks (R-031). "It opened" is not identification.

Rows that declare nothing are skipped, so populating is incremental. Three
groups are deliberately left undeclared:

- **optical discs** — `inspect` is the wrong verb for them; `optical info` reads
  them. A separate check could cover those.
- **encrypted images** (`fmt.gho.password`, `fmt.imz.encrypted`) — identifying
  them needs a password the catalogue does not carry.
- **`fs.apple-dos.invaders.floppy`** — it would fail, correctly. Its ID claims a
  filesystem it does not have. The honest fix is renaming the fixture, not
  weakening the check.

An `--identify` run is slower than a plain inventory: it opens every declaring
fixture, expanding compressed ones through the same per-run cache a case uses.

### Hosts that cannot reach the share

`--sync` assumes the host can see `corpus_source`. Not all of them can: on the
Linux and macOS oracle hosts `corpus_source` is deliberately **commented out**,
and their corpus was `scp`'d over from the orchestrating box. Runs there read
local disk like everywhere else; only the distribution differs.

Admitting a fixture therefore takes three steps per such host:

1. `scp` the file into `fixtures/` (or `fixtures-large/`).
2. **Append the catalogue row to that host's `fixture-map.tsv`.** It is
   gitignored, so it does not arrive with `git pull`. Miss this and the file is
   present, the case still reports `skip-fixture`, and the run stays green with
   a quietly smaller pass count.
3. `rb-regress fixtures` on the host — expect `N catalogued - N verified, 0
   missing, 0 CORRUPT`.

Because a missing fixture degrades to `skip-fixture` rather than a failure, a
host that never got the sync stays green while covering less than its peers.
`rb-regress consolidate` reports that directly, as **COVERAGE SKEW** — cases
that ran on some hosts and skipped on others. Read it rather than eyeballing
pass counts.

### The large-fixture annex

Some formats have no small specimen. A UDF DVD-Video is 483 MB and cannot be
truncated — UDF puts an anchor near the *end* of the disc, so cutting it
destroys the structure under test. Refusing the fixture would mean refusing
UDF coverage entirely.

So: fixtures that cannot be brought under roughly 50 MB live in

```
\\NAS\share\rb-fixtures\fixtures-large\
```

and are catalogued with a `../fixtures-large/` relpath.

**The annex is part of the standard corpus, not an opt-in extra.** Coverage
is never disabled just because a fixture is big — 250 MB is a target to aim
at, not a rule that silently drops formats. Sync the annex like everything
else.

The escape hatch exists for genuinely constrained hosts only: because an
unresolvable fixture already degrades to `skip-fixture` rather than a
failure, a machine that cannot hold the annex still completes a run, and the
report says exactly which cases were skipped and why. That is a
last-resort behaviour, not the default posture.

Some formats simply have no small specimen and never will:

| Fixture | Size | Why it cannot shrink |
|---------|-----:|----------------------|
| `part.sun.solaris-disk.multipart` | 1.57 GB | An installed Solaris system; the Sun label + UFS slices only exist on a real installed disk. |
| `optical.ufs.nextstep33.cd` | 356 MB | NeXTSTEP install CD — the only common UFS-formatted optical media. |
| `optical.high-sierra.bookshelf.cd` | 318 MB | Microsoft Bookshelf. High Sierra discs are 1986-89 only; there is no small one to find. |
| `optical.udf.dvd-video.cd` | 483 MB | UDF anchors sit near the end of the disc, so truncation destroys the structure under test. |
| `fmt.gho.ntfs-compressed.hd` | 822 MB | The only NTFS + compressed (High/zlib, file-aware) Ghost sample; it is what reaches the incremental MFT parser (6048 MFT records, 6104 runs), and a Ghost image cannot be cut without re-imaging a smaller NTFS volume. |
| `flux.emu.icon4-st251.hd` | 103 MB | Gesswein MFM reader cell capture of a whole real ST-251 (820 x 6 heads); its value is that it decodes byte-identical to the sector dump, which needs every track. |
| `fs.qnx2.lexicon-64mb.hd` | 71 MB | LEXICON 64 MB disk made with the real ICON `hdformat` / `fdisk` / `dinit`; its three QNX 2 partitions start at LBA 88 / 65623 / 131158, so the second and third exist only near the end. |
| `fs.qnx2.icon4-st251.hd` | 57 MB | Real ICON 4.10.01 fileserver drive, 820 x 6 x 17 stored as 820 x 8 x 17: the head padding in every cylinder is the thing under test. |
| `flux.scp.amiga-dd.floppy` | 26 MB | SCP flux of a whole floppy (`gw convert` of `fmt.adf.amiga-dd.floppy`); flux, not sectors, is the size. |
| `flux.scp.icon-help410.floppy` | 26 MB | SCP flux of the whole ICON help diskette (`gw convert` of its KryoFlux set); same reason. |
| `flux.a2r.icon-bc-lumbering.floppy` | 37 MB | Applesauce A2R of a whole ICON diskette whose sector IDs give heads F0h / F2h, several revolutions a track; flux is the size. |
| `flux.a2r.icon-cargo-sailer.floppy` | 31 MB | The same for an 800K interleaved ICON diskette; its image must match `fmt.imd.icon-cargo-sailer.floppy`. |
| `fs.ntfs.nt4-alpha-wks.hd` | 107 MB | Installed NT 4.0 Workstation (DEC Alpha) on NTFS 1.2: only real NT writes one, and it is the reference the NTFS 1.2 formatter is checked against (its root SD is `nt4_sd_root.bin`). |

Anything added to the annex must carry a note like the above explaining why
it could not be shrunk. The annex is a minimisation backlog, not a dumping
ground — but a big fixture always beats no coverage.

### Rules for admitting a new fixture

A fixture earns its place only if it answers yes to all four:

1. Can neither be synthesized nor served from `tests/fixtures/`.
2. Is the smallest image that still proves the case.
3. Proves something no existing fixture already proves.
4. Its provenance and redistribution status are recorded.

And the standing preference: **shrinking the corpus beats growing it.** Every
new `rb-cli new` builder that lands should retire fixtures — when a builder
appears for a filesystem, move its cases from tier 2 to tier 1 and delete the
fixture rows. Note the reverse pressure too: R-009 (bare JFS/UFS/ReiserFS
images fail detection) means those four currently *need* their fixtures
exercised through a path that works, so fixing detection also improves
coverage.

### Storage form

Store zstd-compressed wherever the container does not already compress. The
runner decompresses into a per-run fixture cache in process (no external
`zstd` binary needed) and reuses the expansion across every case that names
the same fixture.

### Populated-system fixtures — a distinct class

The canonical five-file payload below is deliberately minimal, which makes it
good for proving a driver reads *something* and useless for proving the edit
path is safe. A freshly formatted volume with five files has no
fragmentation, no deep hierarchy, no near-full allocation bitmap, no
long-name edge cases, and nothing valuable to corrupt.

So tier 3 (mutation) needs a second class: **real installed systems with a
lot of real files on them.** These are for `put` / `rm` / `mkdir` / `chmod` /
resize against a volume that looks like something a user actually owns, with
the assertion that *nothing else changed*.

What makes a good one:

- A real OS install, not a synthesized volume.
- Hundreds to thousands of files, several directories deep.
- Filesystem-native metadata in real use — Mac type/creator codes and
  resource forks, Amiga protection bits and comments, Unix permissions.
- Meaningfully full, so allocation has to work rather than always
  appending into free space.
- Ideally something whose breakage is obvious — a blessed System Folder, a
  bootable partition.

Admitted so far:

| Fixture | Size | Why it is a good edit target |
|---------|-----:|------------------------------|
| `fs.hfs.populated-macii.hd` | 20 MB | Real Mac II disk: APM + HFS, blessed `System 7.1.2` folder, type/creator codes on every file (`APPL`/`SITD`/`BTFL`), Desktop DB/DF, nested folders, a 1.5 MB StuffIt archive. Small enough for the core corpus. |
| `fs.hfv.populated-macos81.hd` | 300 MB | Full Mac OS 8.1 install as a flat HFV. Annex. |
| `fs.efs-v1.populated-irix37.multipart` | 5.6 MB | Real IRIX 3.7 / GL2-W3.6 on a 60 MB Priam V170, as an IRIS 3130. Byte-swapped SGI-DkLabel over two populated EFS v1 volumes: root and a 2754-file `/usr` with the `mex` window manager, Unix owner/permission bits throughout. Boots unattended under Motion, so the same image is the oracle's reference disk. |
| `fs.qnx2.icon4-st251.hd` | 57 MB | Real Unisys ICON 4.10.01 fileserver disk (LEXICON Seagate ST-251): 431 files / 20 dirs on QNX 2 partition 1, a never-formatted partition 2, ICON owners and attribute bits, head-padded as the MFM reader wrote it. QNX's own `chkfsys` in icon-emu agreed with RB's writes to it. Annex. |
| `fs.qnx2.lexicon-10mb.hd` | 10.7 MB | Unisys LEXICON 10 MB disk after install (306 x 4 x 17): drive record, bad-block table, boot loader and a populated QNX 2 volume (425 files / 20 dirs) whose type-0x07 entry is 1-based. |

Available on the NAS but **not admitted** — too large to copy, fetch on
demand if a case needs them: Win98 original disk (3.1 GB CHD), IRIX 5.3
(727 MB CHD) and IRIX 6.5 (5.4 GB), Ken's Dell Optiplex (2.3 GB),
Amiga 128 GB (21 GB), plus several G3/G4/G5 Mac clones under
`VintageSystemBackups/`.

**Still wanted in this class**, one per major editable filesystem: a
populated **FAT32** (Win98-era), **ext**, **NTFS** and **AFFS** volume, each
small enough to admit. The Win98 image above is the right *content* at the
wrong *size* — shrinking it is a better use of effort than sourcing new
material. EFS v1 is now covered by `fs.efs-v1.populated-irix37.multipart`;
IRIX 5.3 / 6.5 would still be the way to a populated **EFS** (the later
format), which that fixture does not stand in for.

The safety rule still applies: mutation cases always run on a scratch copy
(`{fixture_copy}`), never on the corpus file.

### Canonical payload

Reuse the payload the existing `tests/fixtures/` generators already use, so
assertions stay uniform across filesystems:

- `/hello.txt` — short ASCII
- `/subdir/nested.txt` — proves directory descent
- `/link.txt -> hello.txt` — symlink, where the filesystem has them
- `/tiny.txt` — 10 bytes, exercises tail-packing / inline-data paths
- `/large.bin` — 24 KiB deterministic, forces indirect / extent block walks

Filesystems with native metadata add the relevant extras: Mac type/creator
and a resource fork, Amiga protection bits and a file comment, Unix owner and
permission bits.

## Catalog format

`fixture-map.tsv`, tab-separated, one row per fixture, header row present:

| Column | Meaning |
|--------|---------|
| `id` | Logical ID. Primary key. |
| `relpath` | Path relative to the corpus root. |
| `bytes` | Size on disk of the stored (possibly compressed) file. |
| `sha256` | Of the stored file, for integrity checking. |
| `inner_sha256` | Of the decompressed image, where stored compressed. |
| `origin` | Where it came from — the scan source, a generator script, or a URL. |
| `redistributable` | `yes` / `no` / `unknown`. Governs whether it may leave the NAS. |
| `minimised` | `no`, or a note describing what was cut. |
| `notes` | Anything a future reader needs: quirks, why this image, known bad. |

`fixture-map.json` carries the same rows for the runner to consume; the TSV
is the human-editable form and the JSON is generated from it.

## Sources being harvested

| Source | Reachable | Notes |
|--------|:---------:|-------|
| `\\NAS\share` | yes | Richest source. `VintageSystemBackups`, `Old DOS and Windows Stuff`, `Old Mac Stuff`, `SGI-IRIX`, `BlueSCSI Images`, `Operating Systems`, `Recovery Disks`, `winworld-pc`, `SampleFixtures`. |
| `\\NAS\games` | yes | `Amiga`, `Emulators`, `ROMs`, `HardwareGames`, `Backups`. |
| `C:\Temp` | yes | Working scratch with a lot of real material already (`.hdf`, `.iso`, `.cue/.bin`, ClassicMacHDDs, BlueSCSI-v2). |
| MiSTer `/media/fat/games` | host up | `mister.local`, reachable over SSH with a dedicated key; host / user / identity live in the gitignored `local.toml`. (The "refuses public-key auth, blocked" note was resolved 2026-08-02.) |

## Missing fixtures

A case whose fixture ID is absent from the catalog resolves to
`skip-fixture` and is written to `missing-fixtures.md` in the run bundle with
the case ID, the fixture ID, and what the case would have proven. That file
is the shopping list.

This is expected to be long at first and to shrink over time. It is never a
run failure.

## Relationship to `docs/need_fixtures.md`

`docs/need_fixtures.md` tracks fixtures needed to unblock *engine* work and
is scoped to `tests/fixtures/`. This document covers the regression corpus.
When a fixture would serve both, generate it small enough to commit and put
it in `tests/fixtures/`; the regression suite can reference committed
fixtures too, by ID, with the catalog pointing into the repo.
