package core_test

import (
	"context"
	"errors"
	"sync/atomic"
	"testing"

	c "github.com/lvxinrong/squid-relay/internal/contract"
	"github.com/lvxinrong/squid-relay/internal/core"
	"github.com/lvxinrong/squid-relay/internal/relaytest"
	"github.com/lvxinrong/squid-relay/internal/store/sqlite"
	"github.com/lvxinrong/squid-relay/tests/rl107/fixtures"
)

var _ fixtures.Link = (*core.Engine)(nil)

func expectCode(t *testing.T, err error, want c.Code) {
	t.Helper()
	if want == "" {
		check(t, err)
		return
	}
	var f *c.Fault
	if !errors.As(err, &f) || f.Code != want {
		t.Fatalf("want %s, got %v", want, err)
	}
}

func TestSupervisorEpochs(t *testing.T) {
	f := setup(t, nil, nil)
	f.shutdown()
	var err error
	// Create a fresh consumer without the helper's initial Attach.
	f.db, err = sqlite.Open(f.ctx, f.path)
	check(t, err)
	f.e, err = core.New(f.db, f.cfg)
	check(t, err)
	f.unlink = func() {}
	var link context.Context
	var proxy *relaytest.Terminal
	expectCode(t, f.e.Attach(f.ctx, 3, proxy), c.InvalidRequest)
	for _, s := range fixtures.LinkSteps() {
		if s.Action == "attach" {
			if proxy == nil {
				a := f.h.terminal()
				proxy = &a
				link, f.unlink = context.WithCancel(f.ctx)
			}
			err = f.e.Attach(link, s.Epoch, proxy)
		} else {
			if f.mgr.Connection == s.Epoch {
				f.unlink()
				proxy = nil
			}
			err = f.e.Detach(f.ctx, s.Epoch)
		}
		expectCode(t, err, s.Reject)
		f.mgr.Connection = s.Current
		if s.Current == 0 {
			f.deny(f.mgr, id(), "workspace.get", struct{}{}, c.Forbidden)
			continue
		}
		manager[core.Workspace](f, "workspace.get", struct{}{})
		other := f.h.terminal()
		expectCode(t, f.e.Attach(link, s.Current, &other), c.Conflict)
	}
	dead, cancel := context.WithCancel(f.ctx)
	cancel()
	if f.e.Attach(dead, 20, f.h.terminal()) == nil {
		t.Fatal("canceled link admitted")
	}
}

type blockedReplay struct {
	core.Store
	started, release chan struct{}
}

func (s *blockedReplay) Replay(ctx context.Context, w c.WorkspaceID, k core.RequestKey) (*core.Record, error) {
	if k.ID == "held" {
		close(s.started)
		<-s.release
	}
	return s.Store.Replay(ctx, w, k)
}

func TestCanceledLinkBeforeCommit(t *testing.T) {
	s := &blockedReplay{started: make(chan struct{}), release: make(chan struct{})}
	f := setup(t, nil, func(store core.Store) core.Store { s.Store = store; return s })
	p := f.mgr
	done := make(chan error, 1)
	go func() { _, err := f.run(p, "held", "board.create", c.BoardSpec{Name: "held"}); done <- err }()
	select {
	case <-s.started:
	case <-f.ctx.Done():
		t.Fatal("missing barrier")
	}
	f.unlink()
	close(s.release)
	expectCode(t, <-done, c.Unavailable)
	f.deny(p, id(), "workspace.get", struct{}{}, c.Forbidden)
	f.connect(&host{})
	boards := manager[struct {
		Items []core.Board `json:"items"`
	}](f, "board.list", struct{}{})
	if len(boards.Items) != 1 {
		t.Fatal("canceled transaction committed")
	}
	f.e.Close()
	f.deny(f.mgr, id(), "board.create", c.BoardSpec{Name: "closed"}, c.Unavailable)
}

type failScan struct {
	core.Store
	fail atomic.Bool
}

func (s *failScan) Workspaces(ctx context.Context) ([]c.WorkspaceID, error) {
	if s.fail.Swap(false) {
		return nil, errors.New("scan failed")
	}
	return s.Store.Workspaces(ctx)
}

func TestFailedAttachAndDuplicateRecovery(t *testing.T) {
	s := &failScan{}
	f := setup(t, nil, func(store core.Store) core.Store { s.Store = store; return s })
	d := f.send(f.draft())
	f.unlink()
	check(t, f.e.Detach(f.ctx, f.mgr.Connection))
	s.fail.Store(true)
	a := f.h.terminal()
	if f.e.Attach(f.ctx, 9, &a) == nil {
		t.Fatal("published broken scan")
	}
	f.mgr.Connection = 9
	f.deny(f.mgr, id(), "workspace.get", struct{}{}, c.Forbidden)
	expectCode(t, f.e.Attach(f.ctx, 9, &a), c.Conflict)
	check(t, f.e.Detach(f.ctx, 9))
	f.mgr.Connection = 22
	check(t, f.e.Attach(f.ctx, 22, &a))
	f.wait(func() bool { return f.get(d).Observation == "running" })
	check(t, f.e.Attach(f.ctx, 22, &a))
	check(t, f.e.Detach(f.ctx, 9))
	if f.h.recoveries.Load() != 1 || f.h.sends.Load() != 1 {
		t.Fatal("duplicate probe or execution")
	}
}

func TestOldVerifyCannotInspectNewLink(t *testing.T) {
	entered, release, returned := make(chan struct{}), make(chan struct{}), make(chan struct{})
	var pause atomic.Bool
	h := &host{hook: func(_ context.Context, r c.Request) ([]byte, error) {
		if r.Method == c.Verify && pause.Load() {
			close(entered)
			<-release
			close(returned)
		}
		return nil, nil
	}}
	f := setup(t, h, nil)
	pause.Store(true)
	d := manager[core.Dispatch](f, "dispatch.send", f.draft().Revision)
	select {
	case <-entered:
	case <-f.ctx.Done():
		t.Fatal("no verify")
	}
	fresh := &host{}
	f.connect(fresh)
	close(release)
	<-returned
	if f.get(d).Status != "rejected" || h.inspects.Load()+fresh.inspects.Load()+h.sends.Load()+fresh.sends.Load() != 0 {
		t.Fatal("late Verify escaped")
	}
}

type lateScanFailure struct{ core.Store }

func (s lateScanFailure) List(ctx context.Context, w c.WorkspaceID, k core.Kind, parent string, out any) error {
	if w == "B" && k == core.BoardKind {
		return errors.New("second workspace unavailable")
	}
	return s.Store.List(ctx, w, k, parent, out)
}

func TestAttachFailsAfterFindingPendingWork(t *testing.T) {
	f := setup(t, nil, func(store core.Store) core.Store { return lateScanFailure{store} })
	f.send(f.draft())
	check(t, f.e.Register(f.ctx, id(), core.Workspace{ID: "B", Project: t.TempDir()}))
	f.unlink()
	check(t, f.e.Detach(f.ctx, f.mgr.Connection))
	h := &host{}
	proxy := h.terminal()
	if f.e.Attach(f.ctx, 19, &proxy) == nil {
		t.Fatal("partial scan accepted")
	}
	check(t, f.e.Detach(f.ctx, 19))
	if h.recoveries.Load() != 0 || h.sends.Load() != 0 {
		t.Fatal("incomplete scan issued a reverse call")
	}
}
