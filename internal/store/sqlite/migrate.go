// Package sqlite stores Relay state. The owner must hold the instance lock
// before Open and keep it until Close.
package sqlite

import (
	"context"
	"crypto/sha256"
	"database/sql"
	"embed"
	"fmt"
	"io/fs"
	"regexp"
	"slices"
	"strconv"
	"strings"
)

//go:embed migrations/*.sql sql/*.sql
var scripts embed.FS

func query(name string) string {
	b, err := scripts.ReadFile("sql/" + name + ".sql")
	if err != nil {
		panic(err)
	}
	return string(b)
}

type migration struct {
	version            int
	name, digest, body string
}

var filename = regexp.MustCompile(`^V([0-9]+)__[a-zA-Z0-9_]+\.sql$`)

func migrations(f fs.FS) ([]migration, error) {
	entries, err := fs.ReadDir(f, "migrations")
	if err != nil {
		return nil, err
	}
	var list []migration
	for _, e := range entries {
		name := e.Name()
		m := filename.FindStringSubmatch(name)
		if m == nil {
			return nil, fmt.Errorf("invalid migration %q", name)
		}
		v, err := strconv.Atoi(m[1])
		if err != nil || v <= 0 {
			return nil, fmt.Errorf("invalid version %q", name)
		}
		data, err := fs.ReadFile(f, "migrations/"+name)
		if err != nil {
			return nil, err
		}
		if strings.TrimSpace(string(data)) == "" {
			return nil, fmt.Errorf("empty migration %q", name)
		}
		// SHA-256, lowercase hex, over exact embedded bytes (including line endings).
		list = append(list, migration{v, name, fmt.Sprintf("%x", sha256.Sum256(data)), string(data)})
	}
	slices.SortFunc(list, func(a, b migration) int { return a.version - b.version })
	for i, m := range list {
		if i > 0 && list[i-1].version == m.version {
			return nil, fmt.Errorf("duplicate migration %d", m.version)
		}
	}
	return list, nil
}

func migrate(ctx context.Context, db *sql.DB, f fs.FS) error {
	list, err := migrations(f)
	if err != nil {
		return err
	}
	if _, err = db.ExecContext(ctx, query("history")); err != nil {
		return err
	}
	rows, err := db.QueryContext(ctx, query("versions"))
	if err != nil {
		return err
	}
	defer rows.Close()
	for rows.Next() {
		var v int
		var name, sum string
		if err = rows.Scan(&v, &name, &sum); err != nil {
			return err
		}
		if len(list) == 0 || list[0].version != v || list[0].name != name || list[0].digest != sum {
			return fmt.Errorf("incompatible migration history at version %d", v)
		}
		list = list[1:]
	}
	if err = rows.Err(); err != nil {
		return err
	}
	for _, m := range list {
		err = transaction(ctx, db, func(tx *sql.Tx) error {
			if _, err := tx.ExecContext(ctx, m.body); err != nil {
				return err
			}
			_, err := tx.ExecContext(ctx, query("migrated"), m.version, m.name, m.digest)
			return err
		})
		if err != nil {
			return fmt.Errorf("apply %s: %w", m.name, err)
		}
	}
	return nil
}

func transaction(ctx context.Context, db *sql.DB, fn func(*sql.Tx) error) error {
	tx, err := db.BeginTx(ctx, nil)
	if err != nil {
		return err
	}
	defer tx.Rollback()
	if err = fn(tx); err != nil {
		return err
	}
	return tx.Commit()
}
