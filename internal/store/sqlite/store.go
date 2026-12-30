package sqlite

import (
	"context"
	"database/sql"
	"encoding/json/v2"
	"errors"
	"fmt"
	"net/url"
	"path/filepath"

	c "github.com/lvxinrong/squid-relay/internal/contract"
	"github.com/lvxinrong/squid-relay/internal/core"
	"modernc.org/sqlite"
	sqlite3 "modernc.org/sqlite/lib"
)

type Store struct {
	db   *sql.DB
	root string
}

var _ core.Store = (*Store)(nil)

func Open(ctx context.Context, path string) (*Store, error) {
	if path == "" {
		return nil, errors.New("missing database path")
	}
	abs, err := filepath.Abs(path)
	if err != nil {
		return nil, err
	}
	uri := url.URL{Scheme: "file", Path: abs, RawQuery: "_pragma=foreign_keys(1)"}
	db, err := sql.Open("sqlite", uri.String())
	if err != nil {
		return nil, err
	}
	db.SetMaxOpenConns(1)
	db.SetMaxIdleConns(1)
	if err = migrate(ctx, db, scripts); err != nil {
		db.Close()
		return nil, err
	}
	return &Store{db, filepath.Join(filepath.Dir(abs), "attachments")}, nil
}
func (s *Store) Close() error { return s.db.Close() }

func (s *Store) Workspaces(ctx context.Context) ([]c.WorkspaceID, error) {
	rows, err := s.db.QueryContext(ctx, query("workspaces"))
	if err != nil {
		return nil, err
	}
	defer rows.Close()
	var ids []c.WorkspaceID
	for rows.Next() {
		var id c.WorkspaceID
		if err = rows.Scan(&id); err != nil {
			return nil, err
		}
		ids = append(ids, id)
	}
	return ids, rows.Err()
}

func (s *Store) Generation(ctx context.Context, w c.WorkspaceID) (uint64, error) {
	var n uint64
	err := s.db.QueryRowContext(ctx, query("generation"), w).Scan(&n)
	if errors.Is(err, sql.ErrNoRows) {
		return 0, nil
	}
	return n, err
}
func decode(row *sql.Row, out any) error {
	var raw string
	err := row.Scan(&raw)
	if errors.Is(err, sql.ErrNoRows) {
		return c.Failure(c.Forbidden)
	}
	if err != nil {
		return err
	}
	return json.Unmarshal([]byte(raw), out)
}
func (s *Store) Get(ctx context.Context, w c.WorkspaceID, k core.Kind, id string, out any) error {
	return decode(s.db.QueryRowContext(ctx, query("get"), w, k, id), out)
}
func (s *Store) List(ctx context.Context, w c.WorkspaceID, k core.Kind, parent string, out any) error {
	return decode(s.db.QueryRowContext(ctx, query("list"), w, k, parent, parent), out)
}
func (s *Store) Replay(ctx context.Context, w c.WorkspaceID, k core.RequestKey) (*core.Record, error) {
	r := core.Record{RequestKey: k}
	var result string
	err := s.db.QueryRowContext(ctx, query("replay"), w, k.Caller, k.Binding, k.ID).Scan(&r.Method, &r.Digest, &result)
	if errors.Is(err, sql.ErrNoRows) {
		return nil, nil
	}
	if err != nil {
		return nil, err
	}
	r.Result = []byte(result)
	return &r, nil
}

func (s *Store) Commit(ctx context.Context, a core.Change) error {
	w := a.Workspace
	if a.Generation == 0 && (len(a.Objects) != 1 || a.Objects[0].Kind != core.WorkspaceKind || a.Objects[0].ID != string(w)) {
		return c.Failure(c.Conflict)
	}
	if a.Material != nil {
		for _, ref := range a.Material.Attachments {
			if err := s.CheckAttachment(ctx, w, ref); err != nil {
				return err
			}
		}
	}
	err := transaction(ctx, s.db, func(tx *sql.Tx) error {
		if a.Generation == 0 {
			if _, err := tx.ExecContext(ctx, query("create"), w); err != nil {
				return err
			}
		} else {
			res, err := tx.ExecContext(ctx, query("advance"), w, a.Generation)
			if err != nil {
				return err
			}
			n, err := res.RowsAffected()
			if err != nil {
				return err
			}
			if n != 1 {
				return c.Failure(c.Conflict)
			}
		}
		put := func(o core.Object) error {
			b, err := json.Marshal(o.Value)
			if err != nil {
				return err
			}
			_, err = tx.ExecContext(ctx, query("put"), w, o.Kind, o.ID, o.Parent, string(b))
			return err
		}
		for _, o := range a.Objects {
			if err := put(o); err != nil {
				return err
			}
		}
		if m := a.Material; m != nil {
			if err := put(core.Object{Kind: core.MaterialKind, ID: m.Version, Parent: string(m.RoundID), Value: m}); err != nil {
				return err
			}
			for _, ref := range m.Attachments {
				if _, err := tx.ExecContext(ctx, query("attachment"), w, m.Version, relative(w, ref), ref); err != nil {
					return err
				}
			}
		}
		if r := a.Request; r != nil {
			_, err := tx.ExecContext(ctx, query("record"), w, r.Caller, r.Binding, r.ID, r.Method, r.Digest, string(r.Result))
			return err
		}
		return nil
	})
	var e *sqlite.Error
	if errors.As(err, &e) && e.Code()&255 == sqlite3.SQLITE_CONSTRAINT {
		return fmt.Errorf("%w: %w", c.Failure(c.Conflict), err)
	}
	return err
}
