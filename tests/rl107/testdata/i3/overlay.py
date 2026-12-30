"""Generate test-only entry probes outside an exported RL-107 tree."""
import json
from pathlib import Path
import sys

src = Path.cwd()
out = Path(sys.argv[1]).resolve()
if (src / ".git").exists() or out != src.parent or not (src / "internal/adapter/kimi/kap.go").is_file():
    raise SystemExit("expected the isolated joint export and its parent")
cmd = src / "cmd/relay"
files = {cmd / "probes_i3.go": src / "tests/rl107/testdata/i2/probes.go"}


def overlay(name, edits):
    path = cmd / name
    text = path.read_text()
    for old, new in edits:
        if text.count(old) != 1:
            raise SystemExit("unexpected source: " + old)
        text = text.replace(old, new)
    target = out / name
    target.write_text(text)
    files[path] = target


overlay("parent.go", [
    ('"github.com/lvxinrong/squid-relay/internal/notify"', ''),
    ('notify.ShowMac', 'display'),
    ('cli.ConfirmMac', 'confirm'),
    ('core.New(db,', 'core.New(observedStore{db},'),
    ('log.Info("relay ready")', 'marker("i3-test",os.Getpid()); log.Info("relay ready")'),
])
# The original IPC metadata and request reach Core unchanged. Faults only
# fail the first report before Handle or drop the result after Handle.
overlay("bridge.go", [
    ('"time"', '"time"\n "os"'),
    ('v, err := e.Handle(ctx, p, raw)', '''
    if q.Method == c.Report {
        marker("reports", q.ID)
        if os.Remove(fixtureFile("lose-before")) == nil {
            return nil, c.Failure(c.Unavailable)
        }
    }
    if q.Method == c.Submit { marker("submissions",q.ID) }
    v, err := e.Handle(ctx, p, raw)
    if err != nil && q.Method == c.Report { marker("report-rejected",err) }
    if err == nil && q.Method == c.Report {
        if os.Remove(fixtureFile("lose-after")) == nil {
            return nil, c.Failure(c.OutcomeUnknown)
        }
        marker("reported", q.ID)
    }
    '''),
])
(out / "i3.json").write_text(json.dumps({"Replace": {str(k): str(v) for k, v in files.items()}}))

