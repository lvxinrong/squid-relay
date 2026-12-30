package core_test

import (
	"context"
	"errors"
	"os"
	"path/filepath"
	"sync/atomic"
	"testing"

	c "github.com/lvxinrong/squid-relay/internal/contract"
	"github.com/lvxinrong/squid-relay/internal/core"
)

func TestWorkerScopeAndLostBindReply(t *testing.T) {
	f := setup(t, nil, nil)
	alias := filepath.Join(t.TempDir(), "alias")
	check(t, os.Symlink(f.plugin.Session.Project, alias))
	p := f.plugin
	p.Session.Project = alias
	in := c.BindInput{Session: p.Session, Code: f.reg.Code}
	f.shutdown()
	f.open(nil)
	p.Connection = f.plugin.Connection
	if call[c.Binding](f, p, "bind", c.Bind, in) != f.binding {
		t.Fatal("bind replay lost across restart or path alias")
	}
	f.deny(p, id(), c.Bind, in, c.Forbidden)
	forged := p
	forged.Workspace = f.mgr.Workspace
	f.deny(forged, "bind", c.Bind, in, c.Forbidden)
	forged = p
	forged.Session.Host = "other"
	f.deny(forged, "bind", c.Bind, in, c.Forbidden)
	forged.Session = p.Session
	forged.Session.SessionID = "other"
	in.Session = forged.Session
	f.deny(forged, "bind", c.Bind, in, c.Forbidden)
	forged = f.mgr
	forged.Session = p.Session
	f.deny(forged, id(), "workspace.get", struct{}{}, c.Forbidden)
	b := manager[core.Board](f, "board.create", c.BoardSpec{Name: "other"})
	reg := c.Registration{BoardRef: b.BoardRef, Terminal: "test", Project: "relative"}
	f.deny(f.mgr, id(), "worker.register", reg, c.InvalidRequest)
	reg.Project = filepath.Join(t.TempDir(), "missing")
	f.deny(f.mgr, id(), "worker.register", reg, c.InvalidRequest)
	reg.Project = alias
	registered := call[core.RegistrationResult](f, f.mgr, "alias", "worker.register", reg)
	reg.Project = f.plugin.Session.Project
	if call[core.RegistrationResult](f, f.mgr, "alias", "worker.register", reg).WorkerID != registered.WorkerID {
		t.Fatal("alias changed request digest")
	}
	check(t, os.Remove(alias))
	check(t, os.Symlink(t.TempDir(), alias))
	in.Session = p.Session
	f.deny(p, "bind", c.Bind, in, c.Forbidden)
}

type duplicateWorkers struct {
	core.Store
	duplicate atomic.Bool
}

func (s *duplicateWorkers) List(ctx context.Context, w c.WorkspaceID, k core.Kind, parent string, out any) error {
	if err := s.Store.List(ctx, w, k, parent, out); err != nil {
		return err
	}
	if rows, ok := out.(*[]core.Worker); ok && s.duplicate.Load() {
		*rows = append(*rows, *rows...)
	}
	return nil
}
func TestAmbiguousWorkerFailsClosed(t *testing.T) {
	s := &duplicateWorkers{}
	f := setup(t, nil, func(store core.Store) core.Store { s.Store = store; return s })
	d := f.send(f.draft())
	s.duplicate.Store(true)
	f.deny(f.plugin, "bind", c.Bind, c.BindInput{Session: f.plugin.Session, Code: f.reg.Code}, c.Forbidden)
	f.deny(f.plugin, id(), c.Accept, d.Delivery, c.Forbidden)
	if f.current().Current != "" {
		t.Fatal("ambiguous session switched board")
	}
}

func TestRevokedWhileVerifying(t *testing.T) {
	f := setup(t, nil, nil)
	h, started, release := blockMethod(c.Verify)
	f.connect(h)
	b := manager[core.Board](f, "board.create", c.BoardSpec{Name: "second"})
	reg := manager[core.RegistrationResult](f, "worker.register", c.Registration{BoardRef: b.BoardRef, Terminal: "test", Project: t.TempDir()})
	p := f.plugin
	p.Session.Project = reg.Project
	p.Session.SessionID = "new"
	result := make(chan error, 1)
	go func() {
		_, err := f.run(p, id(), c.Bind, c.BindInput{Session: p.Session, Code: reg.Code})
		result <- err
	}()
	select {
	case <-started:
	case <-f.ctx.Done():
		t.Fatal("verify not started")
	}
	manager[core.Worker](f, "worker.unregister", reg.WorkerRef)
	close(release)
	expectCode(t, <-result, c.Forbidden)
}

func TestEvidenceAndResumeMode(t *testing.T) {
	f := setup(t, nil, nil)
	r := f.draft()
	d := f.send(r)
	f.accept(d)
	for _, resume := range []bool{false, true} {
		p, receipt := f.receipt(d, c.Replied)
		for _, bad := range []core.Turn{{}, {Delivery: d.Delivery, ID: receipt.TurnID, Outcome: c.Replied, PromptID: "prompt"}} {
			q := p
			q.Turn = bad
			f.deny(q, id(), c.Submit, receipt, c.InvalidRequest)
		}
		for _, change := range []func(*core.Principal){
			func(q *core.Principal) { q.Workspace = f.mgr.Workspace },
			func(q *core.Principal) { q.Session.SessionID = "other" },
			func(q *core.Principal) { q.Turn.ID = "other" },
			func(q *core.Principal) { q.Turn.Outcome = c.Interrupted },
			func(q *core.Principal) { q.Turn.BindingID = "wrong" },
			func(q *core.Principal) { q.Turn.DispatchID = "wrong" },
			func(q *core.Principal) { q.Turn.PromptID = "wrong" },
			func(q *core.Principal) {
				if resume {
					q.Turn.Mode = c.ModeDispatch
				} else {
					q.Turn.Mode = c.ModeResume
				}
			},
		} {
			bad := p
			change(&bad)
			f.deny(bad, id(), c.Submit, receipt, c.Forbidden)
		}
		if f.view(r).Receipt != nil || f.get(d).Status != "running" {
			t.Fatal("bad turn advanced execution")
		}
		if !resume {
			f.submit(d, c.Interrupted)
			d = manager[core.Dispatch](f, "dispatch.resume", ref(d))
			f.wait(func() bool { return !f.get(d).ReceivedAt.IsZero() })
			f.accept(d)
			f.shutdown()
			f.open(nil)
			f.wait(func() bool { return f.get(d).Observation == "running" })
		} else {
			f.submit(d, c.Replied)
		}
	}
	if f.h.sends.Load() != 2 {
		t.Fatal("automatic resume")
	}
}

func TestObservationCannotReleaseWrongMode(t *testing.T) {
	replies := make(chan c.Observation, 1)
	h := &host{hook: func(ctx context.Context, r c.Request) ([]byte, error) {
		if r.Method != c.Recover {
			return nil, nil
		}
		select {
		case v := <-replies:
			return c.EncodeResult(r.ID, v)
		case <-ctx.Done():
			return nil, ctx.Err()
		}
	}}
	f := setup(t, h, nil)
	r := f.draft()
	d := f.send(r)
	f.accept(d)
	f.submit(d, c.Interrupted)
	d = manager[core.Dispatch](f, "dispatch.resume", ref(d))
	f.wait(func() bool { return !f.get(d).ReceivedAt.IsZero() })
	f.accept(d)
	manager[core.Round](f, "round.abort", c.RoundAction{RoundRef: c.RoundRef{RoundID: r.RoundID}, Reason: "end"})
	for _, obs := range []c.Observation{
		{DispatchID: d.DispatchID, Observation: "stopped"},
		{DispatchID: d.DispatchID, Observation: "completed", Mode: c.ModeDispatch},
		{DispatchID: "other", Observation: "stopped", Mode: c.ModeResume},
		{DispatchID: d.DispatchID, Observation: "not_sent", Mode: c.ModeDispatch},
		{DispatchID: d.DispatchID, Observation: "bogus"},
	} {
		replies <- obs
		manager[core.Dispatch](f, "dispatch.recover", ref(d))
		// A fresh inspect is admitted only after the recovery callback completes.
		f.wait(func() bool { _, err := f.run(f.mgr, id(), "worker.inspect", f.reg.WorkerRef); return err == nil })
		got := f.get(d)
		if !got.Pending || got.Observation != "unknown" || got.Status != "unresolved" {
			t.Fatal("bad observation released quarantine")
		}
	}
	replies <- c.Observation{DispatchID: d.DispatchID, Observation: "stopped", Mode: c.ModeResume}
	manager[core.Dispatch](f, "dispatch.recover", ref(d))
	f.wait(func() bool { return !f.get(d).Pending })
	if f.h.sends.Load() != 2 || f.view(r).Receipt != nil {
		t.Fatal("recovery executed or submitted")
	}
}

func TestExplicitOfflineAndTransportFailure(t *testing.T) {
	var offline atomic.Bool
	var transport atomic.Bool
	h := &host{hook: func(_ context.Context, r c.Request) ([]byte, error) {
		if r.Method == c.Verify {
			if offline.Load() {
				return nil, core.ErrHostOffline
			}
			if transport.Load() {
				return nil, errors.New("transport failure")
			}
		}
		return nil, nil
	}}
	f := setup(t, h, nil)
	r := f.draft()
	offline.Store(true)
	rejected := manager[core.Dispatch](f, "dispatch.send", r.Revision)
	f.wait(func() bool { return !f.get(rejected).Pending })
	if f.get(rejected).Observation != "offline" || h.sends.Load() != 0 {
		t.Fatal("offline preflight sent offer")
	}
	offline.Store(false)
	d := f.send(r)
	f.accept(d)
	transport.Store(true)
	manager[core.Dispatch](f, "dispatch.recover", ref(d))
	f.wait(func() bool { return f.get(d).Observation == "unknown" })
	if f.get(d).Reasons.Offline {
		t.Fatal("IPC failure became offline")
	}
	offline.Store(true)
	manager[core.Dispatch](f, "dispatch.recover", ref(d))
	f.wait(func() bool { return f.get(d).Observation == "offline" })
	f.connect(h)
	if !f.get(d).Pending || h.recoveries.Load() != 0 || h.sends.Load() != 1 {
		t.Fatal("offline recovery ran host")
	}
	offline.Store(false)
	transport.Store(false)
	f.recover(d)
	if f.h.sends.Load() != 1 {
		t.Fatal("reoffered delivery")
	}
}

func TestSubmitBeforeOfferReply(t *testing.T) {
	h, started, release := blockMethod(c.Dispatch)
	f := setup(t, h, nil)
	r := f.draft()
	d := manager[core.Dispatch](f, "dispatch.send", r.Revision)
	select {
	case <-started:
	case <-f.ctx.Done():
		t.Fatal("no offer")
	}
	f.accept(d)
	p, receipt := f.receipt(d, c.Replied)
	call[struct{}](f, p, "receipt", c.Submit, receipt)
	close(release)
	f.wait(func() bool { _, err := f.run(f.mgr, id(), "worker.inspect", f.reg.WorkerRef); return err == nil })
	p.Turn.PromptID = "other"
	f.deny(p, "receipt", c.Submit, receipt, c.Forbidden)
	if f.get(d).Status != string(c.Replied) || f.view(r).Status != "pending_review" {
		t.Fatal("late offer regressed delivery")
	}
}

func TestOfflineBindDoesNotConsumeCode(t *testing.T) {
	f := setup(t, nil, nil)
	b := manager[core.Board](f, "board.create", c.BoardSpec{Name: "offline"})
	reg := manager[core.RegistrationResult](f, "worker.register", c.Registration{BoardRef: b.BoardRef, Terminal: "test", Project: t.TempDir()})
	p := f.plugin
	p.Session.Project = reg.Project
	p.Session.SessionID = "offline"
	in := c.BindInput{Session: p.Session, Code: reg.Code}
	f.connect(&host{hook: func(context.Context, c.Request) ([]byte, error) { return nil, core.ErrHostOffline }})
	p.Connection = f.mgr.Connection
	q := id()
	f.deny(p, q, c.Bind, in, c.Unavailable)
	if manager[core.Worker](f, "worker.get", reg.WorkerRef).Binding != nil {
		t.Fatal("offline session bound")
	}
	f.connect(&host{})
	p.Connection = f.mgr.Connection
	call[c.Binding](f, p, q, c.Bind, in)
}
