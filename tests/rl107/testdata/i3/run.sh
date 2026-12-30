#!/bin/sh
# Test the files next to this runner, including local edits and new source files.
set -eu
mode=${1:-o04}
case "$mode" in o04|all|race) ;; *) echo 'usage: sh run.sh [o04|all|race]' >&2; exit 2;; esac
unset CDPATH
base=$(cd "$(dirname "$0")/../../../.." && pwd -P)
export GOTOOLCHAIN=local GOWORK=off GOPROXY=off GOSUMDB=off GOTELEMETRY=off
modcache=$(go env GOMODCACHE)
root=$(mktemp -d /private/tmp/i3.XXXXXX)
echo "I3 source: $base"
echo "I3 temporary directory: $root"
mkdir "$root/home" "$root/cache"
export HOME="$root/home" TMPDIR="$root" GOCACHE="$root/cache" GOMODCACHE="$modcache"
export PYTHONDONTWRITEBYTECODE=1 GOENV=off
unset SQUID_RELAY_STATE_DIR SQUID_RELAY_PLUGIN_SOCKET I2_RELAY GOFLAGS NODE_OPTIONS

# Copy regular files only. Never follow links to another checkout or host data.
# The same traversal fingerprints the live source and the isolated build tree.
source_tree(){
    /usr/bin/python3 -I -B - "$@" <<'PY'
import hashlib
import shutil
import sys
from pathlib import Path

source = Path(sys.argv[1])
target = Path(sys.argv[2]) if len(sys.argv) == 3 else None
skip = {".git", "node_modules", "__pycache__", ".venv", ".DS_Store", ".env"}
digest = hashlib.sha256()

def visit(folder):
    for item in sorted(folder.iterdir()):
        rel = item.relative_to(source)
        if item.name in skip or item.name.startswith(".env.") or item.name.endswith(".test"):
            continue
        if str(rel) in {"relay", "relay.exe", "bin", "coverage.out"}:
            continue
        if item.is_symlink():
            raise SystemExit(f"source must be self-contained, found symlink: {rel}")
        if item.is_dir():
            if target:
                (target / rel).mkdir()
            visit(item)
        elif item.is_file():
            path = target / rel if target else item
            if target:
                shutil.copy(item, path)
            digest.update(bytes(rel) + b"\0" + hashlib.sha256(path.read_bytes()).digest())
        else:
            raise SystemExit(f"not a regular source file: {rel}")

if target:
    target.mkdir()
visit(source)
print(digest.hexdigest())
PY
}

snapshot=$(source_tree "$base" "$root/src")
echo "I3 source SHA-256: $snapshot"
cd "$root/src"
export I3_PROD="$root/relay" I3_TEST="$root/integration"
set --
if [ "$mode" = race ]; then set -- -race; fi
go build "$@" -o "$I3_PROD" ./cmd/relay
test_i3(){
    go test -tags rl107i2,rl107i3 -v -timeout=10m "$@" ./tests/rl107
}
if [ "$mode" != race ]; then test_i3 -count=1 -run '^TestI3Binary$'; fi
python3 tests/rl107/testdata/i3/overlay.py "$root"
go build "$@" -overlay "$root/i3.json" -o "$I3_TEST" ./cmd/relay
case "$mode" in
    o04) test_i3 -count=1 -run '^TestI3O04$' ;;
    race) test_i3 -race -count=5 -run '^TestI3' ;;
    all)
        test_i3 -count=1 -run '^TestI3'
        # Preserve independent results if one regression fails.
        rc=0
        go test -count=1 ./... || rc=1
        go test -race -count=1 ./... || rc=1
        go vet ./... || rc=1
        go vet -tags rl107i2,rl107i3 ./tests/rl107 || rc=1
        /usr/bin/python3 -B plugins/kimi-code/tests/test_relay.py || rc=1
        /usr/bin/python3 -B plugins/kimi-code/tests/test_hooks.py || rc=1
        node --test mvp/kimi-p3/receipt.test.mjs || rc=1
        node mvp/kimi-p3/offline.mjs || rc=1
        if [ "$rc" != 0 ]; then exit 1; fi
        ;;
esac
live=$(source_tree "$base")
built=$(source_tree "$root/src")
if [ "$live" != "$snapshot" ] || [ "$built" != "$snapshot" ]; then
    echo "I3 source changed during the run; inspect $root before retrying" >&2
    exit 1
fi
cd "$base"
case "$root" in /private/tmp/i3.??????) rm -rf "$root" ;; *) exit 1;; esac
echo "I3 $mode passed, source unchanged"
