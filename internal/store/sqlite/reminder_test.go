package sqlite

import (
	"context"
	"crypto/rand"
	"encoding/json/jsontext"
	"path/filepath"
	"testing"
	"time"

	c "github.com/lvxinrong/squid-relay/internal/contract"
	"github.com/lvxinrong/squid-relay/internal/core"
	"github.com/lvxinrong/squid-relay/internal/relaytest"
	"github.com/lvxinrong/squid-relay/tests/rl107/fixtures"
)

// V002 rows predate the richer reason set and the persistent notification
// marker. Use literal legacy JSON so new fields cannot leak into the input.
func TestLegacyOfflineReminder(t *testing.T) {
	ctx, cancel := context.WithTimeout(t.Context(), 5*time.Second)
	defer cancel()
	path := filepath.Join(t.TempDir(), "legacy.db")
	db := openTest(t, path)
	check(t, db.Commit(ctx, core.Change{Workspace: "W", Objects: []core.Object{
		{Kind: core.WorkspaceKind, ID: "W", Value: core.Workspace{ID: "W", Project: t.TempDir()}},
	}}))
	check(t, db.Commit(ctx, core.Change{Workspace: "W", Generation: 1, Objects: []core.Object{
		{Kind: core.BoardKind, ID: "B", Value: jsontext.Value(`{"board_id":"B","name":"seat","worker_id":"A","assigned_task_id":"T","pending_dispatch_id":"D"}`)},
		{Kind: core.WorkerKind, ID: "A", Parent: "B", Value: jsontext.Value(`{"board_id":"B","worker_id":"A","status":"bound","terminal_type":"test","project":"/fixture","binding":{"binding_id":"L","session":{"terminal_type":"test","host_id":"H","project":"/fixture","session_id":"S"}}}`)},
		{Kind: core.DispatchKind, ID: "D", Parent: "R", Value: jsontext.Value(`{"binding_id":"L","dispatch_id":"D","board_id":"B","worker_id":"A","task_id":"T","round_id":"R","version":"V","status":"awaiting_accept","pending":true,"alert":"host_offline"}`)},
	}}))
	check(t, db.Close())
	shown := make(chan c.WorkerID, 2)
	cfg := core.Config{Capacity: 1, CodeKey: make([]byte, 32), Notifier: fixtures.NotifyFunc(func(_ context.Context, ws c.WorkspaceID, id c.WorkerID) error {
		if ws != "W" {
			t.Error("wrong workspace")
		}
		shown <- id
		return nil
	})}
	rand.Read(cfg.CodeKey)
	for pass := range 2 {
		db = openTest(t, path)
		e, err := core.New(db, cfg)
		check(t, err)
		proxy := &relaytest.Terminal{Handle: func(context.Context, c.Request) ([]byte, error) {
			t.Error("reconnect probed an explicitly offline delivery")
			return nil, c.Failure(c.Unavailable)
		}}
		check(t, e.Attach(ctx, 7, proxy))
		if pass == 0 {
			select {
			case id := <-shown:
				if id != "A" {
					t.Fatal("wrong worker")
				}
			case <-ctx.Done():
				t.Fatal("old alert not restored")
			}
		}
		var b core.Board
		for !b.Reminder.Notified {
			check(t, db.Get(ctx, "W", core.BoardKind, "B", &b))
		}
		e.Close()
		count(t, db.db, "SELECT count(*) FROM schema_migrations", 2)
		check(t, db.Close())
	}
	if len(shown) != 0 {
		t.Fatal("repeated successful display")
	}
}
