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
set -euo pipefail

HERE="$(cd "$(dirname "$0")" && pwd)"
VM_DIR=${VM_DIR:-/Volumes/ExtSSD/ptolemy-vms/leopard}
HOST=${PPC_GUEST:-ptolemy-leopard}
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
        local sock
        sock=$(ls -dt /private/var/run/ptolemy-net.*/control 2>/dev/null | head -1 || true)
        if [ -z "$sock" ]; then
            note "The vmnet helper is not running. Start it in another terminal and leave it open:"
            note "  sudo ~/repos/ptolemy/build/network/ptolemy-network-helper --uid \$(id -u)"
            exit 1
        fi
        note "starting the guest headless (log: $LOG)"
        NET="$sock" WINDOW="${WINDOW:-0}" nohup "$HERE/run.sh" > "$LOG" 2>&1 &
        echo $! > "$PIDFILE"
    fi
    local waited=0 ip=""
    while [ $waited -lt 300 ]; do
        engine_pid >/dev/null || { note "the engine exited; see $LOG"; tail -5 "$LOG" >&2; exit 1; }
        if [ -z "$ip" ] && ip=$(guest_ip); then
            note "guest address $ip"
            printf '# Written by scripts/ptolemy-vm/guest.sh: the guest'"'"'s vmnet lease.\nHostName %s\n' "$ip" > "$HOSTCONF"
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
    local pid
    pid=$(engine_pid) || pid=""
    if ssh_ok; then
        note "shutting Leopard down"
        # Leopard's sudo has no -n; the logged-in admin can ask the GUI session instead.
        ssh -o BatchMode=yes "$HOST" "osascript -e 'tell application \"System Events\" to shut down'" >/dev/null 2>&1 || true
    elif [ -n "$pid" ]; then
        note "the guest does not answer (hung?); stopping the engine"
        kill "$pid"
    fi
    if [ -z "$pid" ]; then
        # Not ours (started by hand): wait for it to go quiet, so a following `up` boots a new one.
        local quiet=0
        while ssh_ok && [ $quiet -lt 120 ]; do sleep 3; quiet=$((quiet + 3)); done
        note "no engine started by guest.sh was running"
        return 0
    fi
    local waited=0
    while kill -0 "$pid" 2>/dev/null && [ $waited -lt 180 ]; do
        sleep 3
        waited=$((waited + 3))
    done
    if kill -0 "$pid" 2>/dev/null; then
        note "the guest did not power off in 180s; stopping the engine"
        kill "$pid"
    else
        note "guest stopped after ${waited}s"
    fi
    rm -f "$PIDFILE"
}

status() {
    if pid=$(engine_pid); then echo "engine: running (pid $pid)"; else echo "engine: not started by guest.sh"; fi
    if ssh_ok; then echo "ssh: $HOST answers"; else echo "ssh: $HOST does not answer"; fi
}

case "${1:-}" in
    up) up ;;
    down) down ;;
    restart) down; up ;;
    status) status ;;
    *) echo "usage: $0 up|down|restart|status" >&2; exit 2 ;;
esac
