#!/usr/bin/env bash
# Make the unclean ext3 / ext4 volumes in tests/fixtures/ext-journal: each is copied while Linux has
# it mounted, so its journal holds changes that never reached the volume. Needs root (loop mounts),
# e2fsprogs, python3 and zstd; WSL works. Usage: generate-ext-journal-fixtures.sh [OUTDIR]
#
# To check a repair, compare it with Linux's own: `e2fsck -y -E journal_only` on a copy, or a mount.
set -euo pipefail

REPO="$(cd "$(dirname "$0")/.." && pwd)"
OUT="$(realpath -m "${1:-$REPO/tests/fixtures/ext-journal}")"
WORK="$(mktemp -d)"
trap 'mountpoint -q "$WORK/m" && umount "$WORK/m"; rm -rf "$WORK"' EXIT
mkdir -p "$WORK/m" "$OUT"
cd "$WORK"

one() { # name mountopts mke2fs-args...
  local n=$1 o=$2; shift 2
  mke2fs -q -F -U 11111111-2222-3333-4444-555555555555 "$@" $n.img 24M
  mount -o loop,$o $n.img m
  mkdir m/keep m/gone m/big; echo old > m/keep/old.txt; echo data > m/keep/a.txt; seq 1 200000 > m/keep/trunc.bin
  for i in $(seq 1 400); do echo k$i > m/big/entry_with_a_long_name_$i; done
  for i in $(seq 1 150); do mkdir m/gone/d$i; done
  python3 - <<'P'
import os
for i in range(6): 
    f='m/keep/x%d'%i; open(f,'w').write('x'); os.setxattr(f,'user.big',b'v'*600)
open('m/keep/own','w').write('o'); os.setxattr('m/keep/own','user.big',b'w'*600)
P
  sync; umount m; mount -o loop,$o $n.img m
  rm m/keep/x0
  # A second session: the changes below are committed to the journal, not checkpointed.
  rm -r m/gone; rm m/keep/old.txt; ln m/keep/a.txt m/keep/hard.txt; ln -s a.txt m/keep/sym
  for i in $(seq 1 3 400); do rm m/big/entry_with_a_long_name_$i; done
  # File blocks that begin with the journal's magic number: escaped when data is journaled.
  python3 - m/keep/magic.bin <<'P'
import sys
open(sys.argv[1],'wb').write((b'\xc0\x3b\x39\x98'+b'M'*1020)*64)
P
  for i in $(seq 1 60); do echo n$i > m/keep/new$i; done
  python3 -c "
import os,time,subprocess
f=open('m/keep/open.bin','wb'); os.setxattr('m/keep/open.bin','user.big',b'v'*600); f.write(b'z'*600000); f.flush(); os.fsync(f.fileno()); os.unlink('m/keep/open.bin')
d=os.open('m/keep',os.O_RDONLY); os.fsync(d)
g=open('m/keep/last.txt','w'); g.write('last\n'); g.flush(); os.fsync(g.fileno())
subprocess.check_call(['cp','--sparse=always','$n.img','$n.dirty'])
"
  umount m; rm $n.img
}

one ext3_1k commit=300 -t ext3 -b 1024
one ext4_4k commit=300 -t ext4 -b 4096
one ext4_nocsum commit=300 -t ext4 -b 1024 -O ^metadata_csum,^64bit,^orphan_file,^metadata_csum_seed,uninit_bg
one ext4_datajournal commit=300,data=journal -t ext4 -b 1024 -O ^orphan_file,^metadata_csum_seed
one ext4_orphanfile commit=300 -t ext4 -b 1024 -O orphan_file

for f in *.dirty; do zstd -q -f -19 "$f" -o "$OUT/${f%.dirty}.img.zst"; done
