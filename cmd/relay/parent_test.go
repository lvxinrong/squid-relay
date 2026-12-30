package main

import (
	"bytes"
	"context"
	"errors"
	"os"
	"path/filepath"
	"strings"
	"testing"
	"time"

	c "github.com/lvxinrong/squid-relay/internal/contract"
	"github.com/lvxinrong/squid-relay/internal/store/sqlite"
	"github.com/lvxinrong/squid-relay/internal/supervisor"
)

type watchedDB struct {
	database
	after func()
}

func (db watchedDB) Close() error { err := db.database.Close(); db.after(); return err }

func TestInstanceLifetime(t *testing.T) {
	for _, failure := range []string{"open", "serve", "normal"} {
		t.Run(failure, func(t *testing.T) {
			cfg, err := loadSettings(filepath.Join(t.TempDir(), "instance"))
			if err != nil {
				t.Fatal(err)
			}
			path := filepath.Join(cfg.root, "run", "relay.lock")
			held := func() {
				lock, err := supervisor.AcquireInstanceLock(path)
				if err == nil {
					lock.Close()
				}
				if !errors.Is(err, supervisor.ErrInstanceLocked) {
					t.Fatal("lock not held", err)
				}
			}
			sentinel := errors.New("injected failure")
			var steps []string
			open := func(ctx context.Context, dbPath string) (database, error) {
				held()
				steps = append(steps, "open")
				if failure == "open" {
					return nil, sentinel
				}
				db, err := sqlite.Open(ctx, dbPath)
				if err != nil {
					return nil, err
				}
				return watchedDB{db, func() { held(); steps = append(steps, "close") }}, nil
			}
			serve := func(_ context.Context, _ settings, _ *supervisor.InstanceLock, _ database, key []byte) error {
				held()
				steps = append(steps, "serve")
				if len(key) != 32 {
					t.Fatal("key")
				}
				if failure == "serve" {
					return sentinel
				}
				return nil
			}
			err = withInstance(t.Context(), cfg, open, serve)
			if failure == "normal" && err != nil || failure != "normal" && !errors.Is(err, sentinel) {
				t.Fatal(err)
			}
			expected := "open serve close"
			if failure == "open" {
				expected = "open"
			}
			if strings.Join(steps, " ") != expected {
				t.Fatal(steps)
			}
			lock, err := supervisor.AcquireInstanceLock(path)
			if err != nil {
				t.Fatal(err)
			}
			defer lock.Close()
			if err = withInstance(t.Context(), cfg, open, serve); !errors.Is(err, supervisor.ErrInstanceLocked) || strings.Join(steps, " ") != expected {
				t.Fatal("second opener", steps, err)
			}
		})
	}
}

func TestStableCodeKeyAndConfig(t *testing.T) {
	dir := t.TempDir()
	config := []byte("[core]\nqueue_capacity=3\n[dispatch]\naccept_timeout='2s'\n[mcp]\nport=12345\n")
	if err := os.WriteFile(filepath.Join(dir, "config.toml"), config, 0600); err != nil {
		t.Fatal(err)
	}
	cfg, err := loadSettings(dir)
	if err != nil || cfg.timeout != 2*time.Second || cfg.Core.Capacity != 3 || cfg.MCP.Port != 12345 {
		t.Fatal(cfg, err)
	}
	k, err := codeKey(dir)
	if err != nil {
		t.Fatal(err)
	}
	k2, err := codeKey(dir)
	if err != nil || !bytes.Equal(k, k2) {
		t.Fatal("key changed")
	}
	existing := t.TempDir()
	if err = os.WriteFile(filepath.Join(existing, "relay.db"), nil, 0600); err != nil {
		t.Fatal(err)
	}
	_, err = codeKey(existing)
	wantFault(t, err, c.Unavailable)
	if err = clearStaleSocket(filepath.Join(existing, "relay.db")); err == nil {
		t.Fatal("non-socket removed")
	}
}

func TestNotifierDoesNotDeduplicate(t *testing.T) {
	failure := errors.New("presentation failed")
	attempts := 0
	n := workerNotifier{show: func(_ context.Context, title, body string) error {
		attempts++
		if title != "Squid Relay" || body != "Worker「Kimi」运行异常，请检查。" {
			t.Fatal(title, body)
		}
		if attempts == 1 {
			return failure
		}
		return nil
	}}
	if !errors.Is(n.Notify(t.Context(), "private-workspace", "Kimi"), failure) {
		t.Fatal("lost error")
	}
	for range 2 {
		if err := n.Notify(t.Context(), "private-workspace", "Kimi"); err != nil {
			t.Fatal(err)
		}
	}
	if attempts != 3 {
		t.Fatal("display suppressed retry")
	}
}
