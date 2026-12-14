#!/bin/bash
# Build the Mac OS X PowerPC bundles in the Ptolemy guest and attach them to a
# GitHub release (docs/ptolemy-ppc-build-host.md, "Publishing a release").
#
#   scripts/ptolemy-vm/release-ppc.sh [--tag vYYYY-MM-DD-HH-MM] [--families "750 7400 970"]
#                                     [--no-build] [--no-cocoa] [--no-smoke] [--no-upload] [--keep-guest]
#
# The tag defaults to the latest release. Everything outside scripts/, docs/,
# .github/ and *.md must match that tag, so the bundles carry the release's code
# and its version stamp; the build scripts themselves may be newer.
# Assets:
#   rb-cli-macos-ppc-<g3|g4|g5>-<version>.tar.gz
#   Rusty-Backup-Cocoa-macos-ppc-<g3|g4>-<version>.dmg
# The run is long (the engine is re-transpiled whenever the version changes);
# logs land in $LOGDIR. The vmnet helper must already run (guest.sh says how).
# --no-build packages what an earlier run built (each family's binaries must have
# this release's version compiled in) and goes on from there.
set -euo pipefail

RB_DIR="$(cd "$(dirname "$0")/../.." && pwd)"
HERE="$RB_DIR/scripts/ptolemy-vm"
TAG=""
FAMILIES="750 7400 970"
BUILD=1 COCOA=1 SMOKE=1 UPLOAD=1 KEEP=0
while [ $# -gt 0 ]; do
    case "$1" in
        --tag) TAG=$2; shift ;;
        --families) FAMILIES=$2; shift ;;
        --no-build) BUILD=0 ;;
        --no-cocoa) COCOA=0 ;;
        --no-smoke) SMOKE=0 ;;
        --no-upload) UPLOAD=0 ;;
        --keep-guest) KEEP=1 ;;
        -h | --help) sed -n '2,17p' "$0"; exit 0 ;;
        *) echo "unknown argument $1" >&2; exit 2 ;;
    esac
    shift
done

note() { printf '\033[33m== %s\033[0m\n' "$*"; }
die() { printf '\033[31mrelease-ppc: %s\033[0m\n' "$*" >&2; exit 1; }
label_of() { case "$1" in 750) echo g3 ;; 7400) echo g4 ;; 970) echo g5 ;; *) die "unknown family $1" ;; esac; }
# build-ppc.sh writes .release-version before compiling, so only the binary itself proves its version.
built_for_release() { [ -f "$1" ] && LC_ALL=C grep -a -q -F "$VERSION" "$1"; }
PPC_TREES="${MRUSTC_DIR:-$HOME/repos/mrustc}/output-rb-ppc"

cd "$RB_DIR"
[ -n "$TAG" ] || TAG=$(gh release view --json tagName --jq .tagName) || die "no latest release found"
VERSION=${TAG#v}
git rev-parse -q --verify "$TAG^{commit}" >/dev/null || die "tag $TAG is not fetched (git fetch --tags)"
# What gets compiled must be the release's; the build scripts and docs may be newer.
BUILD_PATHS=(. ':(exclude)scripts' ':(exclude)docs' ':(exclude).github' ':(exclude)*.md')
git diff --quiet "$TAG" -- "${BUILD_PATHS[@]}" ||
    die "the code differs from $TAG (git diff $TAG -- . ':(exclude)scripts' ...); check out the tag's code first"
[ -z "$(git status --porcelain --untracked-files=no -- "${BUILD_PATHS[@]}")" ] ||
    die "the checkout has uncommitted changes outside scripts/ and docs/"
if [ "$UPLOAD" = 1 ]; then
    gh release view "$TAG" >/dev/null || die "no release $TAG"
fi
LOGDIR=${LOGDIR:-$HOME/ppc-release-logs/$VERSION}
mkdir -p "$LOGDIR" dist
START="$LOGDIR/.started"
touch "$START"
note "release $TAG, families: $FAMILIES, logs: $LOGDIR"

# Pause mrustc when this Mac runs short of memory: a starved WindowServer panics the
# machine (the doc's "Limits and traps"). Resumes once memory recovers.
memguard() {
    local paused=0 free swap pids
    while true; do
        free=$(memory_pressure -Q 2>/dev/null | awk -F': ' '/free percentage/{gsub("%","",$2); print $2}')
        swap=$(sysctl -n vm.swapusage | awk '{gsub("M","",$6); print int($6)}')
        pids=$(pgrep -x mrustc; pgrep -x minicargo) || true
        if [ $paused = 0 ] && { [ "${free:-100}" -lt 12 ] || [ "$swap" -gt 6000 ]; }; then
            [ -n "$pids" ] && kill -STOP $pids
            paused=1
            echo "$(date +%T) memory low (free ${free}%, swap ${swap} MB): build paused" >> "$LOGDIR/memguard.log"
        elif [ $paused = 1 ] && [ "${free:-0}" -ge 30 ] && [ "$swap" -lt 3000 ]; then
            [ -n "$pids" ] && kill -CONT $pids
            paused=0
            echo "$(date +%T) memory back (free ${free}%): build resumed" >> "$LOGDIR/memguard.log"
        fi
        sleep 3
    done
}
memguard &
guard=$!
started_guest=0
cleanup() {
    kill $guard 2>/dev/null && wait $guard 2>/dev/null || true
    if [ $started_guest = 1 ] && [ $KEEP = 0 ]; then "$HERE/guest.sh" down || true; fi
}
trap cleanup EXIT

export PPC_HOST=ptolemy-leopard PPC_JOBS=${PPC_JOBS:-2} RELEASE_VERSION="$VERSION"

# The guest hangs about 3 h 11 min after its VM starts (the doc's "The 3-hour hang"), and a
# family takes nearly that long. So every family gets a fresh guest, and a failed attempt is
# retried on another; the engine units an attempt finished are reused, not recompiled.
started_guest=1
seed=""
assets=()
for cpu in $FAMILIES; do
    label=$(label_of "$cpu")
    src="dist/rb-cli-ppc-$label.tar.gz"
    if [ "$BUILD" = 0 ]; then
        built_for_release "$PPC_TREES-$label/rb-cli" ||
            die "$PPC_TREES-$label/rb-cli is missing or not built as $VERSION; run without --no-build"
        note "packaging the $label build"
        "$HERE/guest.sh" up
        PPC_CPU=$cpu scripts/build-ppc.sh dist > "$LOGDIR/$label-dist.log" 2>&1 ||
            die "packaging $label failed; see $LOGDIR/$label-dist.log"
        cp -p "$src" "dist/rb-cli-macos-ppc-$label-$VERSION.tar.gz"
        assets+=("dist/rb-cli-macos-ppc-$label-$VERSION.tar.gz")
        continue
    fi
    for attempt in 1 2 3; do
        note "rb-cli for $label, attempt $attempt, on a fresh guest"
        "$HERE/guest.sh" restart
        mark="$LOGDIR/.attempt-$label-$attempt"
        touch "$mark"
        from=""
        [ "$attempt" = 1 ] && from=$seed  # a retry resumes its own half-built tree
        PPC_SEED_FROM="$from" PPC_ALL_LOGDIR="$LOGDIR/$label-$attempt" scripts/build-all-ppc.sh "$cpu" 2>&1 |
            tee -a "$LOGDIR/build-all.log"
        [ -f "$src" ] && [ "$src" -nt "$mark" ] && break
        [ "$attempt" = 3 ] && die "$label failed three times; see $LOGDIR/$label-*"
    done
    [ -n "$seed" ] || seed=$label
    cp -p "$src" "dist/rb-cli-macos-ppc-$label-$VERSION.tar.gz"
    assets+=("dist/rb-cli-macos-ppc-$label-$VERSION.tar.gz")
done
[ "$BUILD" = 0 ] || "$HERE/guest.sh" restart  # the app bundles and smoke tests get a fresh guest too

if [ "$COCOA" = 1 ]; then
    for cpu in $FAMILIES; do
        [ "$cpu" = 970 ] && continue  # the app ships for G3 and G4 (docs/platform_matrix.md)
        label=$(label_of "$cpu")
        note "the Cocoa app for $label"
        built_for_release "$PPC_TREES-$label/rusty-backup-cocoa" ||
            die "$PPC_TREES-$label/rusty-backup-cocoa is missing or not built as $VERSION"
        # build-all-ppc.sh already linked rusty-backup-cocoa; this packs the .app and DMG.
        PPC_CPU=$cpu scripts/build-ppc-cocoa.sh bundle > "$LOGDIR/cocoa-$label.log" 2>&1 ||
            die "the $label app failed; see $LOGDIR/cocoa-$label.log"
        assets+=("dist/Rusty-Backup-Cocoa-macos-ppc-$label-$VERSION.dmg")
    done
fi

if [ "$SMOKE" = 1 ]; then
    [ -x target/release/rb-cli ] || die "ppc-smoke.sh compares against target/release/rb-cli; cargo build --release first"
    for cpu in $FAMILIES; do
        [ "$cpu" = 970 ] && { note "no smoke test for g5: the guest is a G4"; continue; }
        label=$(label_of "$cpu")
        note "smoke test, $label"
        ssh ptolemy-leopard "rm -rf rb-smoke-$label && mkdir rb-smoke-$label && cd rb-smoke-$label && tar xzf -" \
            < "dist/rb-cli-macos-ppc-$label-$VERSION.tar.gz"
        bin=$(ssh ptolemy-leopard "ls -d rb-smoke-$label/*/rb-cli rb-smoke-$label/rb-cli 2>/dev/null | head -1")
        [ -n "$bin" ] || die "no rb-cli inside the $label bundle"
        scripts/ppc-smoke.sh "/Users/admin/$bin" > "$LOGDIR/smoke-$label.log" 2>&1 ||
            die "smoke test for $label found mismatches; see $LOGDIR/smoke-$label.log"
    done
fi

if [ "$UPLOAD" = 1 ]; then
    note "uploading ${#assets[@]} assets to $TAG"
    gh release upload "$TAG" "${assets[@]}" --clobber
else
    note "not uploading; the assets are:"
fi
printf '  %s\n' "${assets[@]}"
