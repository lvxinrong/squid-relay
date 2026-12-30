#!/bin/sh
# Run from the integration worktree, never from a developer's real KAP home.
set -eu
mode=${1:-o04}
case "$mode" in o04|all|race) ;; *) echo 'usage: sh run.sh [o04|all|race]' >&2; exit 2;; esac
base=$(cd "$(dirname "$0")/../../../.." && pwd -P)
work=${RL107_WORKSPACE:-/Users/lv/codex-workspace}
manifest="$work/reviews/relay-rl-107-i3-input/r2/SHA256SUMS"
export GOTOOLCHAIN=local GOWORK=off GOPROXY=off GOSUMDB=off GOTELEMETRY=off
modcache=$(go env GOMODCACHE)
echo "1db294b717418de640b5d6c45cefdc3cd4e8ef3ea44dbbf1a72e871fb4ca37a9  $manifest" | shasum -a 256 -c -
root=$(mktemp -d /private/tmp/i3.XXXXXX)
echo "$root"
mkdir "$root"/src "$root"/home "$root"/cache
git -C "$base" archive 1d22f8d | tar -xf - -C "$root/src"
cd "$root/src"
while read -r digest f; do
 case "$f" in
 internal/core/*|internal/store/*) from=$base-core ;;
 internal/ipc/*|internal/supervisor/*) from=$base-communication ;;
 internal/mcp/*|internal/cli/*|internal/notify/*) from=$base-manager ;;
 internal/adapter/kimi/*|plugins/kimi-code/*) from=$base-kimi ;;
 *) from=$base ;;
 esac
 mkdir -p "$(dirname "$f")"
 cp "$from/$f" "$f"
done < "$manifest"
shasum -a 256 -c "$manifest" > "$root/input.log"
wc -l "$root/input.log"
test "$(wc -l < "$root/input.log" | tr -d ' ')" = 126
mkdir -p tests/rl107/testdata/i3
for f in "$base"/tests/rl107/i3_*_test.go; do
    cp "$f" tests/rl107/
done
cp "$base/tests/rl107/testdata/i3/overlay.py" tests/rl107/testdata/i3/
export HOME="$root/home" TMPDIR="$root" GOCACHE="$root/cache" GOMODCACHE="$modcache"
export PYTHONDONTWRITEBYTECODE=1 GOENV=off
unset SQUID_RELAY_STATE_DIR SQUID_RELAY_PLUGIN_SOCKET I2_RELAY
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
shasum -a 256 -c "$manifest" > "$root/post.log"
cmp "$root/input.log" "$root/post.log"
cd "$base"
# Only the private, freshly exported source and cache created above.
case "$root" in /private/tmp/i3.??????) rm -rf "$root" ;; *) exit 1;; esac
echo "I3 $mode passed, 126 inputs unchanged"

