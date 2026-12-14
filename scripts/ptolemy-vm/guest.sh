#!/bin/bash
# Start, stop or check the Leopard build guest (docs/ptolemy-ppc-build-host.md).
#
#   guest.sh up       start it headless (if ssh doesn't already answer) and wait for ssh
#   guest.sh down     shut Leopard down cleanly and wait for the engine to exit
#   guest.sh restart  down, then up: a fresh VM (see "The 3-hour hang" in the doc)
#   guest.sh status   say whether the engine runs and ssh answers
#
# The guest's address is its vmnet DHCP lease. `up` writes it to
# ~/.ssh/ptolemy-leopard-host.conf, which the ptolemy-leopard ssh entry includes,
# so a new MAC (and so a new lease) after a restart needs no manual edit.
#
# Two engines on one disk image corrupt its HFS+ volume, so `down` makes sure
# every engine with leopard.img open has exited (SIGKILL if need be), and `up`
# refuses to boot while one still has it open, including one started by hand.
set -euo pipefail

HERE="$(cd "$(dirname "$0")" && pwd)"
VM_DIR=${VM_DIR:-/Volumes/ExtSSD/ptolemy-vms/leopard}
HOST=${PPC_GUEST:-ptolemy-leopard}
IMAGE="$VM_DIR/leopard.img"
PIDFILE="$VM_DIR/engine.pid"
LOG="$VM_DIR/engine.log"
HOSTCONF="$HOME/.ssh/ptolemy-leopard-host.conf"

note() { printf '%s\n' "$*" >&2; }
ssh_ok() { ssh -o BatchMode=yes -o ConnectTimeout=5 "$HOST" true 2>/dev/null; }
engine_pid() {
    local pid
    pid=$(cat "$PIDFILE" 2>/dev/null) || return 1
    # Until run.sh execs the engine, the pid is still the shell running run.sh.
    kill -0 "$pid" 2>/dev/null && ps -p "$pid" -o comm=,args= | grep -q -E 'ptolemy-engine|run\.sh' && echo "$pid"
}

# Every engine with the image open, whoever started it: a hand-started one has no pidfile.
image_pids() {
    local p
    for p in $(lsof -t -- "$IMAGE" 2>/dev/null || true); do
        ps -p "$p" -o comm= | grep -q 'ptolemy-engine' && echo "$p"
    done
    return 0
}

# The pidfile's engine and every other one on the image, space-separated.
engine_pids() { { engine_pid || true; image_pids; } | sort -un | tr '\n' ' ' | sed 's/ *$//'; }

any_alive() {
    local p
    for p in $1; do kill -0 "$p" 2>/dev/null && return 0; done
    return 1
}

# SIGTERM, then SIGKILL: an engine in the 3-hour hang spins and may not act on the first.
# shellcheck disable=SC2086
kill_engines() {
    local pids=$1 waited=0
    kill $pids 2>/dev/null || true
    while any_alive "$pids" && [ $waited -lt 15 ]; do sleep 1; waited=$((waited + 1)); done
    if any_alive "$pids"; then
        note "the engine did not exit on SIGTERM; sending SIGKILL"
        kill -9 $pids 2>/dev/null || true
        waited=0
        while any_alive "$pids" && [ $waited -lt 10 ]; do sleep 1; waited=$((waited + 1)); done
    fi
    if any_alive "$pids"; then
        note "could not stop the engine (pid $pids); not going on with $IMAGE still open"
        exit 1
    fi
}

# The lease for the MAC the engine printed; dhcpd writes octets without leading zeros.
guest_ip() {
    local mac
    mac=$(sed -n 's/.*network: RTL8139.*MAC \([0-9a-f:]*\).*/\1/p' "$LOG" | tail -1)
    [ -n "$mac" ] || return 1
    mac=$(echo "$mac" | awk -F: '{for (i = 1; i <= NF; i++) { sub(/^0/, "", $i) } OFS = ":"; $1 = $1; print}')
    awk -v mac="1,$mac" '
        /ip_address=/ { ip = substr($0, index($0, "=") + 1) }
        /hw_address=/ { if (substr($0, index($0, "=") + 1) == mac) found = ip }
        END { if (found) print found; else exit 1 }' /var/db/dhcpd_leases
}

up() {
    if ssh_ok; then
        note "$HOST already answers"
        return 0
    fi
    if engine_pid >/dev/null; then
        note "the engine runs (pid $(engine_pid)) but ssh does not answer yet"
    else
        local others
        others=$(image_pids)
        if [ -n "$others" ]; then
            note "an engine not started by guest.sh (pid $others) has $IMAGE open and ssh does not answer."
            note "Stop it first (guest.sh down): two VMs on one disk image corrupt it."
            exit 1
        fi
        local sock
        sock=$(ls -dt /private/var/run/ptolemy-net.*/control 2>/dev/null | head -1 || true)
        if [ -z "$sock" ]; then
            note "The vmnet helper is not running. Start its loop in another terminal and leave it open"
            note "(docs/ptolemy-ppc-build-host.md, \"Running it\"):"
            note "  sudo sh -c 'while :; do /usr/local/libexec/ptolemy-network-helper --uid $(id -u); sleep 1; done'"
            exit 1
        fi
        note "starting the guest headless (log: $LOG)"
        NET="$sock" WINDOW="${WINDOW:-0}" nohup "$HERE/run.sh" > "$LOG" 2>&1 &
        echo $! > "$PIDFILE"
    fi
    local waited=0 ip="" quad='^[0-9]{1,3}(\.[0-9]{1,3}){3}$'
    while [ $waited -lt 300 ]; do
        engine_pid >/dev/null || { note "the engine exited; see $LOG"; tail -5 "$LOG" >&2; exit 1; }
        if [ -z "$ip" ] && ip=$(guest_ip); then
            # The value lands in ~/.ssh config: accept a dotted quad and nothing else.
            if [[ $ip =~ $quad ]]; then
                note "guest address $ip"
                printf '# Written by scripts/ptolemy-vm/guest.sh: the guest'"'"'s vmnet lease.\nHostName %s\n' "$ip" > "$HOSTCONF.tmp"
                mv -f "$HOSTCONF.tmp" "$HOSTCONF"
            else
                note "ignoring a lease address that is not an IPv4 address"
                ip=""
            fi
        fi
        if [ -n "$ip" ] && ssh_ok; then
            note "$HOST is up after ${waited}s"
            return 0
        fi
        sleep 5
        waited=$((waited + 5))
    done
    note "no ssh after 300s; see $LOG and $VM_DIR/shots"
    exit 1
}

down() {
    local pids waited=0
    pids=$(engine_pids)
    if ssh_ok; then
        note "shutting Leopard down"
        # Leopard's sudo has no -n; the logged-in admin can ask the GUI session instead.
        ssh -o BatchMode=yes "$HOST" "osascript -e 'tell application \"System Events\" to shut down'" >/dev/null 2>&1 || true
        if [ -z "$pids" ]; then
            # A guest answers but no engine has this image open: it is some other VM, or one booted from another path.
            while ssh_ok && [ $waited -lt 120 ]; do sleep 3; waited=$((waited + 3)); done
            if ssh_ok; then
                note "$HOST still answers after 120s and no engine has $IMAGE open; stop that guest by hand"
                exit 1
            fi
            note "$HOST stopped answering after ${waited}s"
            rm -f "$PIDFILE"
            return 0
        fi
        while any_alive "$pids" && [ $waited -lt 180 ]; do sleep 3; waited=$((waited + 3)); done
        if any_alive "$pids"; then
            note "the guest did not power off in 180s; stopping the engine"
            kill_engines "$pids"
        else
            note "guest stopped after ${waited}s"
        fi
    elif [ -n "$pids" ]; then
        note "the guest does not answer (hung?); stopping the engine (pid $pids)"
        kill_engines "$pids"
    else
        note "no engine has $IMAGE open"
    fi
    rm -f "$PIDFILE"
}

status() {
    local pids
    pids=$(engine_pids)
    if [ -n "$pids" ]; then echo "engine: running (pid $pids)"; else echo "engine: not running"; fi
    if ssh_ok; then echo "ssh: $HOST answers"; else echo "ssh: $HOST does not answer"; fi
}

case "${1:-}" in
    up) up ;;
    down) down ;;
    restart) down; up ;;
    status) status ;;
    *) echo "usage: $0 up|down|restart|status" >&2; exit 2 ;;
esac
