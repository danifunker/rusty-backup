#!/bin/bash
# Run `hdiutil "$@"`, retrying when macOS reports the image or volume busy.
#
#   scripts/hdiutil-retry.sh create -volname "Rusty Backup" -srcfolder app.app -format UDZO out.dmg
#
# GitHub's macOS runners intermittently fail `hdiutil create` / `convert` with
# "Resource busy": a scanner (XProtect, Spotlight) still holds the new image or a
# volume of the same name is still attached. It clears on its own within seconds,
# so detach any leftover volume, wait, and try again (5 tries, 5/10/15/20 s apart).

set -uo pipefail

VOLNAME=""
prev=""
for arg in "$@"; do
    [ "$prev" = "-volname" ] && VOLNAME=$arg
    prev=$arg
done

LOG=$(mktemp)
trap 'rm -f "$LOG"' EXIT
for attempt in 1 2 3 4 5; do
    hdiutil "$@" 2>"$LOG"
    status=$?
    cat "$LOG" >&2
    if [ "$status" = 0 ]; then
        exit 0
    fi
    if ! grep -q "Resource busy" "$LOG" || [ "$attempt" = 5 ]; then
        exit "$status"
    fi
    # A volume a failed create left attached keeps the next one busy; only ours, by -volname.
    if [ -n "$VOLNAME" ]; then
        for vol in "/Volumes/$VOLNAME" "/Volumes/$VOLNAME "*; do
            [ -d "$vol" ] && hdiutil info 2>/dev/null | grep -qF "$vol" \
                && hdiutil detach -force "$vol" >/dev/null 2>&1
        done
    fi
    echo "hdiutil: resource busy, retrying in $((attempt * 5)) s (attempt $((attempt + 1)) of 5)" >&2
    sleep $((attempt * 5))
done
