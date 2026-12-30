#!/bin/sh
# Add the synthetic endpoint and fault trigger only to a private test copy.
set -eu
unset CDPATH
cd "$(dirname "$0")/../../../.."
case ${1:-normal} in normal) set -- ;; race) set -- -race ;; *) exit 2 ;; esac
export GOWORK=off GOTOOLCHAIN=local GOPROXY=off GOSUMDB=off GOTELEMETRY=off
modules=$(go env GOMODCACHE)
out=$(mktemp -d /private/tmp/i1test.XXXXXX)
echo "I1 test directory: $out"
mkdir "$out/src" "$out/home"
export HOME="$out/home" TMPDIR="$out" GOMODCACHE="$modules" GOCACHE="$out/cache" GOENV=off
unset GOFLAGS SQUID_RELAY_STATE_DIR SQUID_RELAY_PLUGIN_SOCKET
cp -R cmd internal tests go.mod go.sum "$out/src/"
mkdir -p "$out/src/plugins"
cp -R plugins/kimi-code plugins/dsh "$out/src/plugins/"
cd "$out/src"
go test "$@" -count=1 -run '^(TestI1|TestOnlyExplicitOffline|TestTerminalAndRetiredLink|TestCanceledGenerationBeforeConnClose)' -v ./cmd/relay
/usr/bin/python3 -I -B tests/rl107/testdata/i3/overlay.py "$out"
cp tests/rl107/testdata/rl108/fixture.go cmd/relay/fixture_i1.go
/usr/bin/python3 -I -B - <<'PY'
from pathlib import Path
for name, old, new in [
    ("terminals", "kimiRegistration(root),", "kimiRegistration(root), testRegistration(root),"),
    ("kimi", "return plugin.Serve(ctx, ln)", "return serveUntilFault(ctx, ln, plugin)"),
]:
    path = Path("cmd/relay", name+".go")
    text = path.read_text()
    if text.count(old) != 1:
        raise SystemExit("unexpected source in " + name)
    path.write_text(text.replace(old, new))
PY
export I3_TEST="$out/integration"
go build "$@" -overlay "$out/i3.json" -o "$I3_TEST" ./cmd/relay
go test "$@" -tags rl107i2,rl107i3,rl108 -count=1 -timeout=3m -run '^TestI1' -v ./tests/rl107
cd /
case "$out" in /private/tmp/i1test.??????) rm -rf "$out";; *) exit 1;; esac
