# Ptolemy: an emulated PowerPC build host

The PowerPC `rb-cli` needs a PowerPC Mac to run gcc 10 on the C that mrustc
emits ([build-ppc-mrustc.md](build-ppc-mrustc.md), "The two-machine model").
That used to be the real Power Mac G5. This page replaces it with the same
Leopard install running as a guest in [Ptolemy](https://github.com/dadanobel/ptolemy),
a PowerPC Mac emulator for Apple silicon (GPL-2.0, macOS 15 or later), so the
G5 can stay switched off.

The guest is `PPC_HOST`; nothing else in the build changes.

## What was measured

On a Mac mini M1 (16 GB), the guest a 7447A G4 with 2 GB:

| | real G5 (dual 970, 4 GB) | Ptolemy guest |
|---|---|---|
| libcore, 27.5 MB of C | ~104 s | 105 s |
| `ppclibs` for G3, end to end | minutes | 4 min 8 s |
| libstd objects (G3) | - | 20 of 20 byte-identical to the G5's |

The guest's objects are the G5's objects, bit for bit: same gcc, same SDK,
same flags, and gcc does not care which PowerPC it runs on. The G5 bundle is
only compiler flags (`-mcpu=970`), so the guest builds it too. It just
cannot *run* it: there is no G5 in Ptolemy 1.0, so the 970 smoke test still
needs real hardware.

## One-time setup

### 1. Build Ptolemy from source

At commit 458b27f (v1.0-beta6 plus README changes), in `~/repos/ptolemy`:

```sh
git clone https://github.com/dadanobel/ptolemy.git ~/repos/ptolemy
cd ~/repos/ptolemy
git checkout 458b27f                 # the commit this page was tested at; its helper runs as root
OPTICS_NO_TESTS=1 sh build.sh        # -> build/ptolemy-engine (ad hoc signed, hypervisor entitlement)
sh tools/build-network.sh            # -> build/network/ptolemy-network-helper
```

The firmware ROM is built on Linux. Docker's arm64 `ubuntu:24.04` works and
gives the same bytes as the docs' amd64 build. Ptolemy's package list leaves
out the host compiler:

```sh
cd ~/repos/ptolemy/firmware/openbios
docker run --rm -v "$PWD":/src -w /src ubuntu:24.04 sh -c '
  apt-get update && apt-get install -y gcc libc6-dev gcc-powerpc-linux-gnu fcode-utils xsltproc make python3 &&
  config/scripts/switch-arch ppc && SOURCE_DATE_EPOCH=1792972800 make'
shasum -a 256 obj-ppc/openbios-qemu.elf   # 31e616d290e636209276e5d73e6d3af673f68d65d5c4f1050dbb1d1ad4195921
cp obj-ppc/openbios-qemu.elf ../../build/openbios-ppc
```

### 2. Make the guest disk from the G5 backup

The Leopard volume is partition 4 of the G5's rusty-backup (a per-partition
zstd backup folder): Leopard 10.5.8, gcc 10.5.0 at
`/opt/local/libexec/gcc10-bootstrap`, MacPorts, the 10.3.9 / 10.4u / 10.5 SDKs.

```sh
scripts/ptolemy-vm/make-disk.sh /Volumes/<backup-share>/<g5-backup-folder> 4 \
    /Volumes/ExtSSD/ptolemy-vms/leopard/leopard.img
cp -c leopard.img leopard-golden.img      # an APFS clone: the rollback point, free until the copy diverges
```

Ptolemy wraps a bare HFS volume in an Apple partition map only for its CD
drive (`optical_prefix` in `src/block.c`), not for `--disk`, so the script
writes a 64-block map of the same shape (map at block 1, volume at block 64,
so the volume is `hd:2`). It streams the partition in behind the map as a
sparse file, checks the stream's SHA-256 against the backup's, pads to the
original size and writes the alternate volume header that a compacted
backup leaves out. 85 GB logical, about 66 GB on disk, 8 minutes from the NAS.
`fsck_hfs -n` on the result is clean.

Keep it on a local disk, never SMB. It contains Apple's system and SDKs, so
it is never published or uploaded anywhere.

### 3. ssh

The guest is the G5's own install, with the same users, authorised keys and
ssh host key. Check the key against `~/.ssh/known_hosts_g5_leopard` before
trusting it. The `~/.ssh/config` entry:

```
Host ptolemy-leopard
    Include ~/.ssh/ptolemy-leopard-host.conf
    HostName 192.168.2.2
    User admin
    HostKeyAlias ptolemy-leopard
    UserKnownHostsFile ~/.ssh/known_hosts_ptolemy_leopard
    WarnWeakCrypto no-pq-kex
    PubkeyAcceptedAlgorithms +ssh-rsa
    HostKeyAlgorithms +ssh-rsa
    ServerAliveInterval 60
    ServerAliveCountMax 10
```

`WarnWeakCrypto` stops OpenSSH 10 printing a post-quantum warning for every
remote compile (Leopard's OpenSSH 5.2 has no post-quantum key exchange). The
address is the guest's vmnet DHCP lease (`/var/db/dhcpd_leases`), which
changes from boot to boot: `guest.sh up` writes it to the included file, and
ssh takes the first `HostName` it reads, so the fixed one is only a fallback.

## Running it

Networking first. Ptolemy's default network (`--network-user`) is NAT with
no inbound connections, so ssh needs vmnet shared mode, which needs root.
Ptolemy splits that into a small helper (`tools/network-helper.m`). It
serves exactly one engine, waits at most 120 s for it and exits when that
engine stops, so keep a root loop restarting it, in a terminal left open.
The loop runs a root-owned copy of the helper, never the one in your home
folder: anything running as you could replace that file, and the loop would
then run it as root, with no password asked, at its next turn.

```sh
sudo install -d -o root -g wheel -m 755 /usr/local/libexec
sudo install -o root -g wheel -m 755 ~/repos/ptolemy/build/network/ptolemy-network-helper /usr/local/libexec/
sudo sh -c 'while :; do /usr/local/libexec/ptolemy-network-helper --uid 501; sleep 1; done'
```

(Use your own uid, from `id -u`.) Install the helper again only after
reviewing a Ptolemy update and rebuilding it. Each helper makes a new
`/private/var/run/ptolemy-net.XXXXXX/control`; the scripts use the newest one.

Then, as yourself:

```sh
scripts/ptolemy-vm/guest.sh up        # boot headless, wait for ssh (about 25 s)
scripts/ptolemy-vm/guest.sh status
scripts/ptolemy-vm/guest.sh down      # shut Leopard down cleanly (a few seconds)
```

`guest.sh up` runs `run.sh` (`WINDOW=1` shows the screen) and writes the
guest's DHCP lease to `~/.ssh/ptolemy-leopard-host.conf`, which the ssh entry
includes: vmnet gives the guest a new MAC, and so a new address, on most
boots. `down` asks the logged-in session to shut down through `osascript`,
since Leopard's `sudo` has no `-n`, waits for the engine to exit, and kills it
(`-9` if need be) if it does not. It finds the engine by the disk image it has
open, so it also stops one started by hand. `up` refuses to boot while any
engine still has `leopard.img` open: two VMs on one HFS+ image corrupt it.

**One CPU.** `run.sh` boots a single 7447A. With two (`CPUS=2`, Ptolemy's
dual G4) the RTL8139 stops answering for seconds at a time under load: in a
3-minute bulk ssh test, 7 outages up to 18 s against none with one CPU, and a
third of the throughput (39 against 122 transfers of 30 MB). An outage drops
the ssh carrying a compile and fails the build. The GMAC, the other NIC, is
no way round it: Leopard here never brings it up.

Then build with the guest as `PPC_HOST`, through the all-families driver:

```sh
PPC_HOST=ptolemy-leopard scripts/build-all-ppc.sh 750        # or 750 7400 970
```

Prefer it to calling `build-ppc.sh ppc` by hand. It exports
`MINICARGO_NO_DEBUG_ASSERTIONS=1`, which the shipped bundles are built with;
a bare `build-ppc.sh ppc` (or `build-ppc-cocoa.sh app`) builds with debug
assertions, and since that changes the emitted C, switching between the two
re-transpiles the engine and recompiles every unit: hours. It also builds each
family's `librbcocoahost.a` on the Mac before linking, which the guest, made
from an August backup, does not have. `PPC_JOBS` defaults to 2, which
overlaps one unit's transfer with another's compile.

## Publishing a release

The Mac OS X PowerPC bundles are not built in CI (GitHub-hosted macOS
runners are VMs with no nested virtualisation, so Ptolemy cannot run there).
They are built here and attached to the release CI already made:

```sh
scripts/ptolemy-vm/release-ppc.sh         # the latest release; --tag vX for another
```

It refuses a checkout whose code differs from the tag, or has uncommitted
changes, anywhere outside `scripts/`, `docs/`, `.github/` and `*.md`: the
build scripts may be newer than the release, the compiled code may not. It
restarts the guest, even one already running, so each step gets a fresh VM,
shuts it down at the end unless `--keep-guest` is given, and:

1. builds rb-cli for G3, G4 and G5 (`scripts/build-all-ppc.sh`), stamped
   with the release's version;
2. builds the Cocoa app for G3 and G4 (`scripts/build-ppc-cocoa.sh`);
3. smoke-tests the G3 and G4 bundles in the guest (`scripts/ppc-smoke.sh`,
   against `target/release/rb-cli`; the G5 bundle cannot run on a G4);
4. uploads, with `gh release upload --clobber`:
   `rb-cli-macos-ppc-<g3|g4|g5>-<version>.tar.gz` and
   `Rusty-Backup-Cocoa-macos-ppc-<g3|g4>-<version>.dmg`.

`--no-upload` stops before step 4; `--families "750"`, `--no-cocoa`,
`--no-smoke` and `--keep-guest` narrow it. `--no-build` skips step 1 and
packages what an earlier run built, once it has checked that each family's
`rb-cli` (and, for G3 and G4, `rusty-backup-cocoa`) has this release's
version compiled in. The tree's `.release-version` stamp alone proves
nothing: `build-ppc.sh` writes it before compiling, so a run that died
mid-build leaves the new stamp beside the old release's binaries. This is
the way to finish a run that failed after compiling, without another 9 hours.

The G5 bundle is packaged but never run here: `scripts/ppc-package.sh` runs
the packaged `rb-cli` as a check only when the packaging Mac can run it, and
the emulated G4 cannot run `ppc970` code. Logs go to
`~/ppc-release-logs/<version>/`. A new version re-transpiles the engine
(build-ppc-mrustc.md, "Version stamping"), so a release run takes hours.
The updater ignores these names: `cli_arch_tag` in `src/update.rs` has no
macOS PowerPC entry.

## Limits and traps

### The 3-hour hang

The guest hangs about **3 h 11 min after its VM starts**, busy or idle: it
stops answering even ARP and the engine spins a host core at 100%. Seen twice
in a row: at 11,496 s, and between about 10,600 and 11,500 s. That is when the VM's
24 MHz Arm counter (`CNTVCT`, which Hypervisor.framework starts at zero for
each VM) passes 2^38 (11,453 s), so the cause is likely an overflow somewhere
in Ptolemy's host-timer handling. The JIT's own timebase read is a full
128-bit multiply and is not it (`epicycle/jit.c`, the `mfspr TB` path). Leopard
logs nothing; the screenshots show only the screen it last drew before
display sleep. Not reported upstream yet.

A fresh engine process is a fresh VM, so `guest.sh restart` resets the clock.
A family's build takes close to 3 hours, so `release-ppc.sh` restarts the
guest before each family and before the app and smoke steps, and retries a
family that fails on another fresh guest, up to three attempts.

A retry is a whole family again, about 3 hours, not a resume. On every rerun
of the `ppc` stage, seeded or not, minicargo re-transpiles from `serde` and
`disk-core` onward; the engine's `.c` gets a new mtime, `ppc-split-tu.py`
re-splits it, and all 10 units compile again (the split's stamp is the
source's mtime). Making a rerun transpile-quiet is the open problem of
build-ppc-mrustc.md's "Transpile once across CPU families".

### The rest

- **No G5.** Ptolemy 1.0's CPUs are 750, 7400, 7447A and 7455;
  `experimental/g5` does not boot (a G5 is planned for 1.1). G3 and G4
  bundles can be smoke-tested in the guest; the G5 bundle cannot.
- **2 GB of guest RAM**, against the G5's 4 GB. The engine's C is split into
  units ([build-ppc-mrustc.md](build-ppc-mrustc.md), "The 16 MB branch
  limit"), so no single `cc1` comes near that.
- **The host's memory.** On a 16 GB Mac the guest costs about 3 GB, and
  mrustc's transpile runs on the host at the same time. Close the browser
  first. A runaway process that pushes the Mac into swap starves
  WindowServer, and the watchdog panics the machine. That happened once
  during this setup, and the culprit was an old `rb-cli inspect`, not
  Ptolemy.
- **An unclean stop** leaves the HFS+ journal to replay: `fsck_hfs -n` then
  says "Journal needs to be replayed", and Leopard does it at the next boot.
  For a clean stop, `scripts/ptolemy-vm/guest.sh down`.
- **GitHub-hosted macOS runners** are virtual machines without nested
  virtualisation, so Hypervisor.framework, and Ptolemy with it, is not
  available there; even `--interpreter` creates the hypervisor VM first
  (`pt_hv_init` in `src/firmware.c`). Hence the local release script above.
