// Added only to the isolated test build via -overlay.
package main

import (
	"context"
	"fmt"
	c "github.com/lvxinrong/squid-relay/internal/contract"
	"github.com/lvxinrong/squid-relay/internal/core"
	"os"
	"path/filepath"
	"reflect"
	"time"
)

func fixtureFile(name string) string { return filepath.Join(os.Getenv("HOME"), "host", name) }
func init() {
	if _, err := os.Stat(fixtureFile("i2-only")); err != nil {
		panic("isolated test home required")
	}
}
func marker(name string, value any) {
	f, err := os.OpenFile(fixtureFile(name), os.O_WRONLY|os.O_APPEND|os.O_CREATE, 0600)
	if err != nil {
		panic(err)
	}
	defer f.Close()
	if _, err = fmt.Fprintln(f, value); err != nil {
		panic(err)
	}
}
func armed(name string) bool { _, err := os.Stat(fixtureFile("hold-" + name)); return err == nil }
func barrier(name string) {
	if !armed(name) {
		return
	}
	marker("hit-"+name, os.Getpid())
	deadline := time.Now().Add(15 * time.Second)
	for armed(name) {
		if time.Now().After(deadline) {
			panic("unreleased test barrier: " + name)
		}
		time.Sleep(5 * time.Millisecond)
	}
}
func confirm(_ context.Context, _ string) error {
	marker("confirm", os.Getpid())
	if armed("deny") {
		return c.Failure(c.Forbidden)
	}
	return nil
}
func display(_ context.Context, title, message string) error {
	marker("display", title+" "+message)
	return nil
}

// Delegate all storage to the assembled SQLite store. Only block outside a
// transaction, on the actual consumer, either side of the atomic commit.
type observedStore struct{ core.Store }

func (s observedStore) Commit(ctx context.Context, change core.Change) error {
	if change.Request != nil {
		barrier("before-" + string(change.Request.Method))
	}
	if err := s.Store.Commit(ctx, change); err != nil {
		return err
	}
	if change.Request != nil {
		marker("commits", change.Request.Method)
		barrier("after-" + string(change.Request.Method))
	}
	return nil
}

// Read-only observation. Do not enqueue or alter engine state here.
func watchQueue(ctx context.Context, e *core.Engine) {
	q := reflect.ValueOf(e).Elem().FieldByName("queue")
	if q.Cap() != 1 {
		panic("queue must be configured with capacity one")
	}
	ticker := time.NewTicker(2 * time.Millisecond)
	defer ticker.Stop()
	for {
		select {
		case <-ctx.Done():
			return
		case <-ticker.C:
		}
		if armed("observe-full") && q.Len() == q.Cap() {
			marker("full", q.Len())
			return
		}
	}
}
