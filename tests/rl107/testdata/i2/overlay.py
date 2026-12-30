"""Create Go overlay files outside the module. Never patch a worktree."""
import json
import sys
from pathlib import Path

src=Path.cwd()
out=Path(sys.argv[1]).resolve()
data=src/"tests/rl107/testdata/i2"
if any((src/"internal/adapter/kimi").glob("*.go")) or (src/".git").exists():
    raise SystemExit("use an exported I2 copy without a real terminal")
files={src/"internal/adapter/kimi/terminal.go":data/"terminal.go",
       src/"cmd/relay/probes_i2.go":data/"probes.go"}

def overlay(path,edits):
    source=src/path
    body=source.read_text()
    for old,new in edits:
        assert body.count(old)==1,old
        body=body.replace(old,new)
    target=out/source.name
    target.write_text(body)
    files[source]=target

overlay("cmd/relay/parent.go",[
 ('"github.com/lvxinrong/squid-relay/internal/notify"', ''),
 ('notify.ShowMac','display'), ('cli.ConfirmMac','confirm'),
 ('core.New(db,','core.New(observedStore{db},'),
 ('defer eng.Close()','defer eng.Close()\n go watchQueue(ctx,eng)'),
 ('err = errors.Join(err, db.Close())','err = errors.Join(err, db.Close()); marker("life","db-closed"); barrier("closed")'),
 ('err = errors.Join(err, lock.Close())','err = errors.Join(err, lock.Close()); marker("life","unlocked")'),
 ('db, err := open(', 'marker("life","opening"); barrier("opening"); db, err := open('),
])
overlay("cmd/relay/bridge.go",[
 ('return e.Detach(ctx, epoch)','marker("retiring",epoch); return e.Detach(ctx, epoch)'),
 ('v, err := e.Handle(', 'marker("incoming",q.Method); if q.Method==c.Report {barrier("delayed-report")}; v, err := e.Handle('),
 ('v, err := e.Handle(ctx, p, raw)', 'v, err := e.Handle(ctx, p, raw); if q.Method==c.Report {marker("report-result",err!=nil)}'),
 ('v, err := c.DecodeObject[T](raw)','marker("reverse",m); v, err := c.DecodeObject[T](raw)'),
])
(out/"overlay.json").write_text(json.dumps({"Replace":{str(k):str(v) for k,v in files.items()}}))

