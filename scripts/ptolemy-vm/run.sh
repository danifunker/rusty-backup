#!/bin/sh
# Start the Leopard PPC build guest in Ptolemy (docs/ptolemy-ppc-build-host.md).
#
# Environment:
#   PTOLEMY   Ptolemy checkout with build/ptolemy-engine and the ROM (default ~/repos/ptolemy)
#   VM_DIR    folder with leopard.img; nvram.bin and logs go here too
#   NET       path of the network helper's control socket, or "user" for
#             outbound-only NAT (no ssh in); default: the newest helper socket
#   WINDOW    1: show the window; 0 (default): headless
#   SHOTS     seconds between screenshots into $VM_DIR/shots (0: none)
#   CPUS      1 (default) or 2. Two CPUs stall the RTL8139 under load for
#             seconds at a time, which kills remote compiles (see the doc)
#   EXTRA     more engine arguments, e.g. "--of boot-args=-v"
set -eu

PTOLEMY=${PTOLEMY:-$HOME/repos/ptolemy}
VM_DIR=${VM_DIR:-/Volumes/ExtSSD/ptolemy-vms/leopard}
WINDOW=${WINDOW:-0}
SHOTS=${SHOTS:-0}
CPUS=${CPUS:-1}
EXTRA=${EXTRA:-}

engine=$PTOLEMY/build/ptolemy-engine
rom=$PTOLEMY/build/openbios-ppc
[ -x "$engine" ] || { echo "no engine at $engine (sh build.sh in $PTOLEMY)" >&2; exit 1; }
[ -f "$rom" ] || { echo "no ROM at $rom (see docs/ptolemy-ppc-build-host.md)" >&2; exit 1; }
[ -f "$VM_DIR/leopard.img" ] || { echo "no $VM_DIR/leopard.img (scripts/ptolemy-vm/make-disk.sh)" >&2; exit 1; }

if [ -z "${NET:-}" ]; then
    NET=$(ls -dt /private/var/run/ptolemy-net.*/control 2>/dev/null | head -1 || true)
    [ -n "$NET" ] || { echo "no network helper socket; start it (see the doc) or set NET=user" >&2; exit 1; }
fi
if [ "$NET" = user ]; then
    net="--network-user"
else
    net="--network-socket $NET"
fi

set -- --rom "$rom" --disk "$VM_DIR/leopard.img" --nvram "$VM_DIR/nvram.bin" \
    --cpu 7447a --ram-mb 2048 --radeon-fast --vram-mb 256 --of 'auto-boot?=true' \
    --seconds 0 $net
if [ "$WINDOW" = 1 ]; then
    set -- "$@" --window
else
    set -- "$@" --devices
fi
if [ "$SHOTS" != 0 ]; then
    mkdir -p "$VM_DIR/shots"
    set -- "$@" --shots "$VM_DIR/shots" "$SHOTS"
fi
# shellcheck disable=SC2086
set -- "$@" $EXTRA

echo "$engine $*" >&2
PT_CPUS=$CPUS PT_RESTART=reexec exec "$engine" "$@"
