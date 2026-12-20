#!/bin/bash
# Notarize a file with Apple, retrying what is transient, and optionally staple the ticket.
#
#   scripts/notarize-retry.sh <file> [--staple]
#
# Credentials come from MACOS_NOTARIZE_APPLE_ID, MACOS_NOTARIZE_PASSWORD and MACOS_TEAM_ID.
#
# - An upload that fails (network, Apple 5xx) is retried with backoff: 30, 60, 120 s.
# - A wait that times out is resumed with `notarytool wait <id>`, never a second upload.
# - A verdict of Invalid / Rejected fails at once and prints Apple's log: retrying cannot help.
# - `stapler staple` is retried, since a fresh ticket can take a while to reach the CDN.

set -uo pipefail

FILE=${1:?the file to notarize}
STAPLE=${2:-}
: "${MACOS_NOTARIZE_APPLE_ID:?}" "${MACOS_NOTARIZE_PASSWORD:?}" "${MACOS_TEAM_ID:?}"
AUTH=(--apple-id "$MACOS_NOTARIZE_APPLE_ID" --password "$MACOS_NOTARIZE_PASSWORD"
    --team-id "$MACOS_TEAM_ID")
OUT=$(mktemp)
trap 'rm -f "$OUT"' EXIT

# A field of notarytool's JSON output, or nothing.
field() { plutil -extract "$1" raw -o - "$OUT" 2>/dev/null; }

ID=""
STATUS=""
for attempt in 1 2 3 4; do
    if [ -z "$ID" ]; then
        echo "Submitting $FILE for notarization (attempt $attempt of 4)..."
        xcrun notarytool submit "$FILE" "${AUTH[@]}" --wait --timeout 30m \
            --output-format json >"$OUT"
    else
        echo "Waiting on submission $ID (attempt $attempt of 4)..."
        xcrun notarytool wait "$ID" "${AUTH[@]}" --timeout 30m --output-format json >"$OUT"
    fi
    # Keep the last known id: a timed-out wait may print none, and must not cause a re-upload.
    new_id=$(field id || true)
    if [ -n "$new_id" ] && [ "$new_id" != "null" ]; then
        ID=$new_id
    fi
    STATUS=$(field status || true)
    echo "notarytool: id=${ID:-none} status=${STATUS:-none}"
    case "$STATUS" in
        Accepted)
            break
            ;;
        Invalid | Rejected)
            echo "::error::Apple rejected $FILE ($STATUS); its log follows"
            xcrun notarytool log "$ID" "${AUTH[@]}" || true
            exit 1
            ;;
    esac
    [ "$attempt" = 4 ] && break
    delay=$((30 * (1 << (attempt - 1))))
    echo "notarytool: no verdict yet, retrying in $delay s"
    sleep "$delay"
done
if [ "$STATUS" != "Accepted" ]; then
    echo "::error::notarization of $FILE did not finish (last status: ${STATUS:-none})"
    exit 1
fi

[ "$STAPLE" = "--staple" ] || exit 0
for attempt in 1 2 3 4 5; do
    xcrun stapler staple "$FILE" && exit 0
    [ "$attempt" = 5 ] && break
    echo "stapler: ticket not reachable yet, retrying in 30 s (attempt $((attempt + 1)) of 5)"
    sleep 30
done
echo "::error::could not staple the notarization ticket to $FILE"
exit 1
