package sqlite

import (
	"database/sql"
	"os"
	"path/filepath"
	"strings"
	"testing"
	"testing/fstest"

	c "github.com/lvxinrong/squid-relay/internal/contract"
	"github.com/lvxinrong/squid-relay/internal/core"
)

func check(t *testing.T, err error) {
	t.Helper()
	if err != nil {
		t.Fatal(err)
	}
}
func openTest(t *testing.T, path string) *Store {
	t.Helper()
	s, err := Open(t.Context(), path)
	check(t, err)
	t.Cleanup(func() { s.Close() })
	return s
}
func count(t *testing.T, db *sql.DB, q string, want int) {
	t.Helper()
	var n int
	check(t, db.QueryRow(q).Scan(&n))
	if n != want {
		t.Fatalf("%s: got %d want %d", q, n, want)
	}
}

func TestMigrations(t *testing.T) {
	ctx := t.Context()
	path := filepath.Join(t.TempDir(), "old.db")
	db, err := sql.Open("sqlite", path)
	check(t, err)
	defer db.Close()
	all, err := migrations(scripts)
	check(t, err)
	if all[0].digest != "32f6ed194e22bdd9d67d7b930bd9b1ce91f0933841d77da0c8d16f815d35deed" ||
		all[1].digest != "1657bb97e0cb1a2bcac8c733e9be583055f774b74860dabbcb1bcb2904760e14" {
		t.Fatal("published script bytes changed")
	}
	old := fstest.MapFS{"migrations/" + all[0].name: {Data: []byte(all[0].body)}}
	check(t, migrate(ctx, db, old))
	_, err = db.Exec("INSERT INTO workspaces VALUES('legacy',7)")
	check(t, err)
	old["migrations/V002__bad.sql"] = &fstest.MapFile{Data: []byte("CREATE TABLE partial(x); INSERT INTO missing VALUES (1);")}
	if migrate(ctx, db, old) == nil {
		t.Fatal("broken script accepted")
	}
	count(t, db, "SELECT count(*) FROM sqlite_master WHERE name='partial'", 0)
	count(t, db, "SELECT count(*) FROM schema_migrations", 1)
	check(t, db.Close())
	for range 2 {
		s := openTest(t, path)
		count(t, s.db, "SELECT count(*) FROM schema_migrations", len(all))
		count(t, s.db, "SELECT generation FROM workspaces WHERE workspace_id='legacy'", 7)
		check(t, s.Close())
	}
}
func TestDrift(t *testing.T) {
	for _, stmt := range []string{
		"UPDATE schema_migrations SET checksum='bad' WHERE version=1",
		"UPDATE schema_migrations SET script='renamed' WHERE version=2",
		"DELETE FROM schema_migrations WHERE version=1",
		"INSERT INTO schema_migrations(version,script,checksum) VALUES(999,'future','x')",
	} {
		path := filepath.Join(t.TempDir(), "test.db")
		s := openTest(t, path)
		_, err := s.db.Exec(stmt)
		check(t, err)
		check(t, s.Close())
		if s, err := Open(t.Context(), path); err == nil {
			s.Close()
			t.Fatal(stmt)
		}
	}
	if _, err := migrations(fstest.MapFS{"migrations/V01__a.sql": {Data: []byte("SELECT 1")}, "migrations/V1__b.sql": {Data: []byte("SELECT 2")}}); err == nil {
		t.Fatal("duplicate")
	}
}
func TestAtomicCommit(t *testing.T) {
	ctx := t.Context()
	s := openTest(t, filepath.Join(t.TempDir(), "test.db"))
	if s.db.Stats().MaxOpenConnections != 1 {
		t.Fatal("pool")
	}
	for _, w := range []c.WorkspaceID{"A", "B"} {
		check(t, s.Commit(ctx, core.Change{Workspace: w, Objects: []core.Object{{Kind: core.WorkspaceKind, ID: string(w), Value: map[string]any{"project": w}}}}))
	}
	ref, err := s.Stage(ctx, "A", strings.NewReader("sample"))
	check(t, err)
	if s.CheckAttachment(ctx, "B", ref) == nil {
		t.Fatal("foreign attachment")
	}
	m := c.Material{Revision: c.Revision{TaskID: "T", RoundID: "R", Version: "V"}, Body: "original", Attachments: []string{ref}}
	key := core.RequestKey{Caller: "manager", ID: "Q"}
	change := core.Change{Workspace: "A", Generation: 1, Objects: []core.Object{{Kind: core.BoardKind, ID: "X", Value: c.BoardSpec{Name: "old"}}}, Material: &m, Request: &core.Record{RequestKey: key, Method: "task.create", Digest: "digest", Result: []byte("{}")}}
	check(t, s.Commit(ctx, change))
	if s.Commit(ctx, change) == nil {
		t.Fatal("stale generation")
	}
	change.Generation = 2
	change.Objects[0].Value = c.BoardSpec{Name: "new"}
	m.Body = "overwrite"
	if s.Commit(ctx, change) == nil {
		t.Fatal("immutable")
	}
	change.Material = nil
	if s.Commit(ctx, change) == nil {
		t.Fatal("duplicate request must roll back prior board write")
	}
	change.Request.ID = "Q2"
	_, err = s.db.Exec("CREATE TRIGGER injected BEFORE INSERT ON requests BEGIN SELECT RAISE(ABORT,'fail'); END")
	check(t, err)
	if s.Commit(ctx, change) == nil {
		t.Fatal("injection failed")
	}
	count(t, s.db, "SELECT generation FROM workspaces WHERE workspace_id='A'", 2)
	var board c.BoardSpec
	check(t, s.Get(ctx, "A", core.BoardKind, "X", &board))
	if board.Name != "old" {
		t.Fatal("partial board commit")
	}
	check(t, s.Get(ctx, "A", core.MaterialKind, "V", &m))
	if m.Body != "original" || s.Get(ctx, "B", core.MaterialKind, "V", &m) == nil {
		t.Fatal("material")
	}
	for _, w := range []c.WorkspaceID{"A", "B"} {
		r, err := s.Replay(ctx, w, key)
		check(t, err)
		if (r != nil) != (w == "A") {
			t.Fatal("request isolation")
		}
	}
	r, err := s.Replay(ctx, "A", change.Request.RequestKey)
	check(t, err)
	if r != nil {
		t.Fatal("partial replay")
	}
	p := filepath.Join(s.root, relative("A", ref))
	check(t, os.WriteFile(p, []byte("altered"), 0600))
	if s.CheckAttachment(ctx, "A", ref) == nil {
		t.Fatal("digest")
	}
	check(t, os.Remove(p))
	if s.CheckAttachment(ctx, "A", ref) == nil {
		t.Fatal("missing")
	}
}
