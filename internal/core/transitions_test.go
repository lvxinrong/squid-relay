package core_test

import (
	"context"
	"errors"
	"fmt"
	"sync/atomic"
	"testing"

	c "github.com/lvxinrong/squid-relay/internal/contract"
	"github.com/lvxinrong/squid-relay/internal/core"
)

func TestReplaysAndConflicts(t *testing.T) {
	f := setup(t, nil, nil)
	r := f.draft()
	d := call[core.Dispatch](f, f.mgr, "send", "dispatch.send", r.Revision)
	f.wait(func() bool { return !f.get(d).ReceivedAt.IsZero() })
	f.deny(f.mgr, id(), "dispatch.send", r.Revision, c.WorkerBusy)
	f.deny(f.mgr, "send", "task.cancel", c.TaskRef{TaskID: r.TaskID}, c.Conflict)
	a := call[c.Accepted](f, f.plugin, "accept", c.Accept, d.Delivery)
	if f.accept(d).Material.Revision != a.Material.Revision {
		t.Fatal("accept replay")
	}
	p, receipt := f.receipt(d, c.Replied)
	call[struct{}](f, p, "submit", c.Submit, receipt)
	call[struct{}](f, p, "submit", c.Submit, receipt)
	call[struct{}](f, p, id(), c.Submit, receipt)
	receipt.Answer = "replacement"
	f.deny(p, id(), c.Submit, receipt, c.Conflict)
	f.deny(p, "submit", c.Submit, receipt, c.Conflict)
	f.deny(f.plugin, "accept", c.Accept, d.Delivery, c.Forbidden)
	v := f.view(r)
	if v.Receipt.Answer == receipt.Answer {
		t.Fatal("receipt overwritten")
	}
	in := review(v, c.Rework)
	retry := call[core.Round](f, f.mgr, "review", "round.review", in)
	f.shutdown()
	f.open(nil)
	if call[core.Round](f, f.mgr, "review", "round.review", in) != retry {
		t.Fatal("second successor")
	}
	if call[core.Dispatch](f, f.mgr, "send", "dispatch.send", r.Revision) != d || f.h.sends.Load() != 1 || f.h.recoveries.Load() != 0 {
		t.Fatal("replayed execution")
	}
	in.Decision = c.Approve
	f.deny(f.mgr, "review", "round.review", in, c.Conflict)
	if f.view(r).Review.Decision != c.Rework {
		t.Fatal("review changed")
	}
}

func TestOppositeReviews(t *testing.T) {
	f := setup(t, nil, nil)
	r := f.draft()
	d := f.send(r)
	f.accept(d)
	f.submit(d, c.Replied)
	v := f.view(r)
	wrong := review(v, c.Approve)
	wrong.ExpectedStateVersion++
	f.deny(f.mgr, id(), "round.review", wrong, c.Conflict)
	results := make(chan error, 2)
	start := make(chan struct{})
	for _, decision := range []c.Decision{c.Approve, c.Rework} {
		go func() {
			<-start
			_, err := f.run(f.mgr, id(), "round.review", review(v, decision))
			results <- err
		}()
	}
	close(start)
	assertOne(t, results)
	if f.view(r).Review == nil || f.h.sends.Load() != 1 {
		t.Fatal("missing review or implicit dispatch")
	}
}

func assertOne(t *testing.T, ch chan error) {
	t.Helper()
	a, b := <-ch, <-ch
	if a == nil {
		a, b = b, a
	}
	var fail *c.Fault
	if b != nil || !errors.As(a, &fail) || (fail.Code != c.Conflict && fail.Code != c.Forbidden) {
		t.Fatalf("expected one winner: %v / %v", a, b)
	}
}
func TestRevokeAccept(t *testing.T) {
	f := setup(t, nil, nil)
	r := f.draft()
	d := f.send(r)
	manager[core.Dispatch](f, "dispatch.revoke", ref(d))
	f.deny(f.plugin, id(), c.Accept, d.Delivery, c.Forbidden)
	if f.current().Current != "" {
		t.Fatal("revoked task switched board")
	}
	d = f.send(r)
	ch := make(chan error, 2)
	go func() { _, err := f.run(f.mgr, id(), "dispatch.revoke", ref(d)); ch <- err }()
	go func() { _, err := f.run(f.plugin, id(), c.Accept, d.Delivery); ch <- err }()
	assertOne(t, ch)
	if (f.get(d).Status == "running") != (f.current().Current == r.TaskID) {
		t.Fatal("non-atomic switch")
	}
}

func TestAuthorityAndReports(t *testing.T) {
	f := setup(t, nil, nil)
	check(t, f.e.Register(f.ctx, "register", core.Workspace{ID: "B", Project: t.TempDir()}))
	other := f.mgr
	other.Workspace = "B"
	f.deny(other, id(), "board.get", f.board.BoardRef, c.Forbidden)
	f.deny(other, id(), "task.assign", c.Assignment{TaskRef: c.TaskRef{TaskID: "missing"}, BoardRef: f.board.BoardRef}, c.Forbidden)
	f.deny(f.mgr, id(), "user.force", f.reg.WorkerRef, c.Forbidden)
	f.deny(f.mgr, id(), "worker.unregister", map[string]any{"worker_id": f.reg.WorkerID, "force": true}, c.InvalidRequest)
	in := c.BindInput{Session: f.plugin.Session, Code: f.reg.Code}
	if call[c.Binding](f, f.plugin, "bind", c.Bind, in) != f.binding {
		t.Fatal("binding retry")
	}
	f.deny(f.plugin, id(), c.Bind, in, c.Forbidden)
	p := f.plugin
	p.Workspace = "B"
	f.deny(p, "bind", c.Bind, in, c.Forbidden)
	r := f.draft()
	d := f.send(r)
	f.deny(other, id(), "dispatch.get", ref(d), c.Forbidden)
	f.deny(other, id(), "round.get", c.RoundRef{RoundID: r.RoundID}, c.Forbidden)
	for _, mutate := range []func(*core.Principal){
		func(p *core.Principal) { p.Session.SessionID = "other" },
		func(p *core.Principal) { p.Session.Host = "wrong" },
		func(p *core.Principal) { p.Session.Project = "wrong" },
		func(p *core.Principal) { p.Workspace = "B" },
		func(p *core.Principal) { p.Caller = c.Adapter },
		func(p *core.Principal) { p.Connection++ },
	} {
		p := f.plugin
		mutate(&p)
		f.deny(p, id(), c.Accept, d.Delivery, c.Forbidden)
	}
	f.accept(d)
	bad := c.ReadInput{Delivery: d.Delivery, Revision: r.Revision}
	bad.Version = "other"
	f.deny(f.plugin, id(), c.Read, bad, c.Forbidden)
	adapter, receipt := f.receipt(d, c.Replied)
	f.deny(f.plugin, id(), c.Submit, receipt, c.Forbidden)
	p = adapter
	p.Turn.ID = "different"
	f.deny(p, id(), c.Submit, receipt, c.Forbidden)
	p = adapter
	p.Turn.PromptID = "wrong"
	f.deny(p, id(), c.Submit, receipt, c.Forbidden)
	f.deny(adapter, id(), c.Report, c.Event{Delivery: d.Delivery, Kind: c.AwaitingApproval}, c.Forbidden)
	adapter.Turn = core.Turn{}
	ev := c.Event{Delivery: d.Delivery, Kind: c.AwaitingApproval}
	f.deny(f.plugin, id(), c.Report, ev, c.Forbidden)
	for range 2 {
		call[struct{}](f, adapter, id(), c.Report, ev)
	}
	if f.get(d).Status != "running" || len(manager[core.Overview](f, "workspace.overview", struct{}{}).Alerts) != 1 {
		t.Fatal("report changed execution")
	}
	ev.Kind = c.InjectionBlocked
	f.deny(adapter, id(), c.Report, ev, c.Forbidden)
	call[struct{}](f, f.plugin, id(), c.Report, ev)
	f.submit(d, c.Replied)
}

func TestBusyAndRejected(t *testing.T) {
	for _, state := range []c.SessionState{c.Busy, c.Approval, c.Missing, c.Offline, c.Unknown, c.Idle} {
		t.Run(string(state), func(t *testing.T) {
			h := &host{hook: func(_ context.Context, r c.Request) ([]byte, error) {
				switch r.Method {
				case c.Inspect:
					return c.EncodeResult(r.ID, c.Inspection{State: state})
				case c.Dispatch:
					d, _ := c.DecodeObject[c.Target](r.Payload)
					return c.EncodeResult(r.ID, c.Offered{DispatchID: d.DispatchID, Disposition: c.Rejected})
				}
				return nil, nil
			}}
			f := setup(t, h, nil)
			r := f.draft()
			d := manager[core.Dispatch](f, "dispatch.send", r.Revision)
			f.wait(func() bool { return f.get(d).Status == "rejected" })
			b := f.current()
			if b.Current != "" || b.Pending != "" || f.view(r).Status != "draft" || (state != c.Idle && h.sends.Load() != 0) {
				t.Fatal("precheck or refusal")
			}
			f.deny(f.plugin, id(), c.Accept, d.Delivery, c.Forbidden)
		})
	}
}

func TestErrorInterruptResumeRedo(t *testing.T) {
	f := setup(t, nil, nil)
	r := f.draft()
	d := f.send(r)
	f.accept(d)
	f.submit(d, c.ExecutionError)
	action := c.RoundAction{RoundRef: c.RoundRef{RoundID: r.RoundID}, Reason: "redo"}
	f.deny(f.mgr, id(), "dispatch.resume", ref(d), c.Conflict)
	next := manager[core.Round](f, "round.redo", action)
	f.deny(f.mgr, id(), "round.redo", action, c.Conflict)
	if f.view(next).Material.Body != "requirements" || f.current().Round != r.RoundID || f.h.sends.Load() != 1 {
		t.Fatal("redo")
	}
	d = f.send(next)
	f.accept(d)
	f.submit(d, c.Interrupted)
	action.RoundID = next.RoundID
	f.deny(f.mgr, id(), "round.redo", action, c.Conflict)
	cont := manager[core.Dispatch](f, "dispatch.resume", ref(d))
	f.wait(func() bool { return !f.get(cont).ReceivedAt.IsZero() })
	manager[core.Dispatch](f, "dispatch.revoke", ref(cont))
	if f.view(next).Status != "interrupted" {
		t.Fatal("interruption lost")
	}
	cont = manager[core.Dispatch](f, "dispatch.resume", ref(d))
	f.wait(func() bool { return !f.get(cont).ReceivedAt.IsZero() })
	if cont.Previous != d.DispatchID || cont.RoundID != d.RoundID || f.accept(cont).Material != nil {
		t.Fatal("resume injected material")
	}
	f.deny(f.plugin, id(), c.Read, c.ReadInput{Delivery: cont.Delivery, Revision: cont.Revision}, c.Forbidden)
	f.submit(d, c.Interrupted)
	if f.view(next).Status != "running" {
		t.Fatal("old receipt advanced new dispatch")
	}
	f.submit(cont, c.Interrupted)
	manager[core.Round](f, "round.abort", action)
	manager[core.Round](f, "round.redo", action)
	if f.h.sends.Load() != 4 {
		t.Fatal("implicit execution")
	}
}

func TestCancellation(t *testing.T) {
	f := setup(t, nil, nil)
	r := f.draft()
	d := f.send(r)
	manager[core.Task](f, "task.cancel", c.TaskRef{TaskID: r.TaskID})
	f.deny(f.plugin, id(), c.Accept, d.Delivery, c.Forbidden)
	r = f.draft()
	d = f.send(r)
	f.accept(d)
	cancel := manager[core.Task](f, "task.cancel", c.TaskRef{TaskID: r.TaskID})
	if !cancel.Cancel || !f.get(d).Pending {
		t.Fatal("interrupted pending work")
	}
	receipt := f.submit(d, c.Replied)
	v := f.view(r)
	if *v.Receipt != receipt || manager[core.Task](f, "task.get", cancel.TaskRef).Status != "canceled" {
		t.Fatal("cancel lost reply")
	}
	f.deny(f.mgr, id(), "round.review", review(v, c.Approve), c.Conflict)
}

func TestUnregister(t *testing.T) {
	f := setup(t, nil, nil)
	r := f.draft()
	d := f.send(r)
	f.accept(d)
	w := manager[core.Worker](f, "worker.unregister", f.reg.WorkerRef)
	if w.Status != "closing" {
		t.Fatal("premature unbind")
	}
	f.submit(d, c.Replied)
	f.wait(func() bool { return f.current().Worker == "" })
	if f.h.inspects.Load() != 2 {
		t.Fatal("missing idle check")
	}
	f.deny(f.plugin, "bind", c.Bind, c.BindInput{Session: f.plugin.Session, Code: f.reg.Code}, c.Forbidden)
	reg := manager[core.RegistrationResult](f, "worker.register", f.reg.Registration)
	manager[core.Worker](f, "worker.unregister", reg.WorkerRef)
	f.deny(f.plugin, id(), c.Bind, c.BindInput{Session: f.plugin.Session, Code: reg.Code}, c.Forbidden)
	reg = manager[core.RegistrationResult](f, "worker.register", f.reg.Registration)
	b := call[c.Binding](f, f.plugin, id(), c.Bind, c.BindInput{Session: f.plugin.Session, Code: reg.Code})
	if b.BindingID == f.binding.BindingID {
		t.Fatal("binding reused")
	}
	manager[core.Round](f, "round.review", review(f.view(r), c.Approve))
}

func TestAbortAndForce(t *testing.T) {
	for _, force := range []bool{false, true} {
		t.Run(fmt.Sprint(force), func(t *testing.T) {
			h := &host{hook: func(_ context.Context, r c.Request) ([]byte, error) {
				if r.Method != c.Recover {
					return nil, nil
				}
				d, _ := c.DecodeObject[c.Target](r.Payload)
				return c.EncodeResult(r.ID, c.Observation{DispatchID: d.DispatchID, Observation: "stopped", Mode: c.ModeDispatch})
			}}
			f := setup(t, h, nil)
			r := f.draft()
			d := f.send(r)
			f.accept(d)
			if force {
				check(t, f.e.ForceUnregister(f.ctx, id(), "A", f.reg.WorkerID, f.binding.BindingID, "user request"))
				f.deny(f.plugin, id(), c.Accept, d.Delivery, c.Forbidden)
			}
			action := c.RoundAction{RoundRef: c.RoundRef{RoundID: r.RoundID}, Reason: "no response"}
			manager[core.Round](f, "round.abort", action)
			adapter, receipt := f.receipt(d, c.Replied)
			code := c.Conflict
			if force {
				code = c.Forbidden
			}
			f.deny(adapter, id(), c.Submit, receipt, code)
			f.deny(f.mgr, id(), "round.redo", action, c.Conflict)
			manager[core.Dispatch](f, "dispatch.recover", ref(d))
			f.wait(func() bool { return !f.get(d).Pending })
			manager[core.Round](f, "round.redo", action)
			if f.view(r).Receipt != nil || h.sends.Load() != 1 {
				t.Fatal("late receipt")
			}
		})
	}
}

func TestUnknownRecovery(t *testing.T) {
	var wrong atomic.Bool
	h := &host{hook: func(_ context.Context, r c.Request) ([]byte, error) {
		if r.Method == c.Dispatch {
			return nil, context.DeadlineExceeded
		}
		return nil, nil
	}}
	f := setup(t, h, nil)
	r := f.draft()
	d := manager[core.Dispatch](f, "dispatch.send", r.Revision)
	f.wait(func() bool { return f.get(d).Observation == "running" })
	if f.current().Current != "" || h.recoveries.Load() != 1 || h.sends.Load() != 1 {
		t.Fatal("unknown result")
	}
	f.shutdown()
	second := &host{hook: func(_ context.Context, r c.Request) ([]byte, error) {
		if r.Method == c.Recover {
			got, _ := c.DecodeObject[c.Target](r.Payload)
			if got.Delivery != d.Delivery {
				wrong.Store(true)
			}
			return c.EncodeResult(r.ID, c.Observation{DispatchID: got.DispatchID, Observation: "received"})
		}
		return nil, nil
	}}
	f.h = second
	f.open(nil)
	f.wait(func() bool { return f.get(d).Observation == "received" })
	f.accept(d)
	manager[core.Dispatch](f, "dispatch.recover", ref(d))
	f.wait(func() bool { return second.recoveries.Load() == 2 })
	f.submit(d, c.Replied)
	if wrong.Load() || second.sends.Load() != 0 {
		t.Fatal("wrong recovery")
	}
}

type failNextCommit struct {
	core.Store
	fail atomic.Bool
}

func (s *failNextCommit) Commit(ctx context.Context, ch core.Change) error {
	if ch.Request != nil && s.fail.Swap(false) {
		// A real SQLite constraint violation after the board and round writes.
		ch.Objects = append(ch.Objects, core.Object{Kind: core.EventKind, ID: "", Value: struct{}{}})
	}
	return s.Store.Commit(ctx, ch)
}
func TestAcceptRollback(t *testing.T) {
	failure := &failNextCommit{}
	f := setup(t, nil, func(s core.Store) core.Store { failure.Store = s; return failure })
	first := f.draft()
	d := f.send(first)
	f.accept(d)
	f.submit(d, c.Replied)
	manager[core.Round](f, "round.review", review(f.view(first), c.Approve))
	next := f.draft()
	d = f.send(next)
	failure.fail.Store(true)
	f.deny(f.plugin, "retry", c.Accept, d.Delivery, c.Conflict)
	if f.current().Current != first.TaskID || manager[core.Task](f, "task.get", c.TaskRef{TaskID: first.TaskID}).Archived || f.view(next).Status != "draft" || f.get(d).Status != "awaiting_accept" {
		t.Fatal("partial acceptance")
	}
	call[c.Accepted](f, f.plugin, "retry", c.Accept, d.Delivery)
	if f.current().Current != next.TaskID || f.h.sends.Load() != 2 {
		t.Fatal("retry did not use original dispatch")
	}
}

func TestExclusiveBindingAndProject(t *testing.T) {
	f := setup(t, nil, nil)
	b := manager[core.Board](f, "board.create", c.BoardSpec{Name: "B"})
	reg := f.reg.Registration
	reg.BoardRef = b.BoardRef
	reg.Project = f.managerProject
	f.deny(f.mgr, id(), "worker.register", reg, c.Conflict)
	reg.Project = f.plugin.Session.Project
	second := manager[core.RegistrationResult](f, "worker.register", reg)
	f.deny(f.plugin, id(), c.Bind, c.BindInput{Session: f.plugin.Session, Code: second.Code}, c.Conflict)
	other := f.plugin
	other.Session.SessionID = "s2"
	call[c.Binding](f, other, id(), c.Bind, c.BindInput{Session: other.Session, Code: second.Code})
	if err := f.e.Register(f.ctx, id(), core.Workspace{ID: "B", Project: reg.Project}); err == nil {
		t.Fatal("worker used as manager")
	}
}

func TestOfflineReconnectAndExplicitRecover(t *testing.T) {
	f := setup(t, nil, nil)
	d := f.send(f.draft())
	f.accept(d)
	p, _ := f.receipt(d, c.Replied)
	p.Turn = core.Turn{}
	call[struct{}](f, p, id(), c.Report, c.Event{Delivery: d.Delivery, Kind: c.HostOffline})
	h := &host{}
	f.connect(h)
	if f.get(d).Alert != c.HostOffline || h.recoveries.Load() != 0 {
		t.Fatal("probed offline host")
	}
	manager[core.Dispatch](f, "dispatch.recover", ref(d))
	f.wait(func() bool { return f.get(d).Observation == "running" })
	if h.sends.Load() != 0 || h.recoveries.Load() != 1 {
		t.Fatal("unexpected retry")
	}
	f.submit(d, c.Replied)
}

func TestAllListsAndViews(t *testing.T) {
	f := setup(t, nil, nil)
	r := f.draft()
	d := f.send(r)
	f.accept(d)
	f.submit(d, c.Interrupted)
	resumed := manager[core.Dispatch](f, "dispatch.resume", ref(d))
	f.wait(func() bool { return !f.get(resumed).ReceivedAt.IsZero() })
	f.accept(resumed)
	if f.get(d).Receipt.Evidence == "" {
		t.Fatal("missing original interruption evidence")
	}
	manager[core.Workspace](f, "workspace.get", struct{}{})
	manager[core.Board](f, "board.update", c.UpdateBoard{BoardRef: f.board.BoardRef, BoardSpec: c.BoardSpec{Name: "new"}})
	manager[core.Worker](f, "worker.get", f.reg.WorkerRef)
	for _, tc := range []struct {
		m  c.Method
		in any
		n  int
	}{
		{"board.list", struct{}{}, 1}, {"worker.list", struct{}{}, 1}, {"task.list", struct{}{}, 1},
		{"round.list", c.TaskRef{TaskID: r.TaskID}, 1}, {"dispatch.list", c.RoundRef{RoundID: r.RoundID}, 2},
	} {
		result := manager[struct {
			Items []map[string]any `json:"items"`
		}](f, tc.m, tc.in)
		if len(result.Items) != tc.n {
			t.Fatalf("bad list %s", tc.m)
		}
	}
}
