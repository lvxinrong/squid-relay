package core_test

import (
	"context"
	"errors"
	"sync/atomic"
	"testing"
	"time"

	c "github.com/lvxinrong/squid-relay/internal/contract"
	"github.com/lvxinrong/squid-relay/internal/core"
	"github.com/lvxinrong/squid-relay/tests/rl107/fixtures"
)

type displayCall struct {
	ws     c.WorkspaceID
	worker c.WorkerID
	result chan error
}
type desktop chan displayCall

func (sink desktop) config(timeout time.Duration) core.Config {
	return core.Config{AcceptTimeout: timeout, Notifier: fixtures.NotifyFunc(func(ctx context.Context, ws c.WorkspaceID, w c.WorkerID) error {
		call := displayCall{ws, w, make(chan error, 1)}
		select {
		case sink <- call:
		case <-ctx.Done():
			return ctx.Err()
		}
		select {
		case err := <-call.result:
			return err
		case <-ctx.Done():
			return ctx.Err()
		}
	})}
}
func (sink desktop) take(f *rig) chan error {
	f.t.Helper()
	select {
	case call := <-sink:
		if call.ws != f.mgr.Workspace || call.worker != f.reg.WorkerID {
			f.t.Fatal("wrong reminder target")
		}
		return call.result
	case <-f.ctx.Done():
		f.t.Fatal("missing desktop call")
	}
	return nil
}
func (sink desktop) quiet(t *testing.T) {
	t.Helper()
	select {
	case <-sink:
		t.Fatal("unexpected desktop call")
	default:
	}
}
func (sink desktop) confirm(f *rig) {
	f.t.Helper()
	sink.take(f) <- nil
	f.wait(func() bool { return f.current().Reminder.Notified })
}
func (f *rig) report(d core.Dispatch, kind c.EventKind) {
	f.t.Helper()
	p := f.plugin
	if kind != c.InjectionBlocked && kind != c.AcceptBlocked {
		p.Caller = c.Adapter
	}
	call[struct{}](f, p, id(), c.Report, c.Event{Delivery: d.Delivery, Kind: kind})
}
func (f *rig) recover(d core.Dispatch) {
	f.t.Helper()
	manager[core.Dispatch](f, "dispatch.recover", ref(d))
	f.wait(func() bool {
		got := f.get(d)
		return got.Observation == "running" && !got.Reasons.Offline && !got.Reasons.Collection
	})
}

func TestO12ReportsDuringRecovery(t *testing.T) {
	for _, tc := range []struct {
		name          string
		before, after c.EventKind
		failDisplay   bool
		want          core.Reasons
	}{
		{"existing_offline", c.HostOffline, "", false, core.Reasons{}},
		{"new_offline", "", c.HostOffline, false, core.Reasons{Offline: true}},
		{"retry_display", "", c.HostOffline, true, core.Reasons{Offline: true}},
		{"new_collection", c.HostOffline, c.CollectionBlocked, false, core.Reasons{Collection: true}},
		{"new_injection", c.CollectionBlocked, c.InjectionBlocked, false, core.Reasons{Injection: true}},
		{"fresh_offline_report", c.HostOffline, c.HostOffline, false, core.Reasons{Offline: true}},
	} {
		t.Run(tc.name, func(t *testing.T) {
			sampled, release := make(chan struct{}), make(chan struct{})
			h := &host{}
			h.hook = func(ctx context.Context, r c.Request) ([]byte, error) {
				if r.Method != c.Recover || h.recoveries.Load() != 1 {
					return nil, nil
				}
				d, err := c.DecodeObject[c.Delivery](r.Payload)
				if err != nil {
					return nil, err
				}
				raw, err := c.EncodeResult(r.ID, c.Observation{DispatchID: d.DispatchID, Observation: "running"})
				close(sampled)
				select {
				case <-release:
					return raw, err
				case <-ctx.Done():
					return nil, ctx.Err()
				}
			}
			sink := make(desktop, 8)
			f := setupConfig(t, h, nil, sink.config(0))
			d := f.send(f.draft())
			f.accept(d)
			reportBefore := func() {
				p := f.plugin
				p.Caller = c.Adapter
				call[struct{}](f, p, "before", c.Report, c.Event{Delivery: d.Delivery, Kind: tc.before})
			}
			if tc.before != "" {
				reportBefore()
				sink.confirm(f)
			}
			manager[core.Dispatch](f, "dispatch.recover", ref(d))
			select {
			case <-sampled:
			case <-f.ctx.Done():
				t.Fatal("missing recovery sample")
			}
			if tc.before != "" && tc.after != "" {
				// Replaying the original request must not protect the old reason.
				reportBefore()
			}
			if tc.after != "" {
				f.report(d, tc.after)
				if tc.failDisplay {
					sink.take(f) <- errors.New("display down")
				} else if tc.before == "" {
					sink.confirm(f)
				}
			}
			episode := f.current().Reminder
			close(release)
			f.wait(func() bool { return f.get(d).Observation == "running" })
			if got := f.get(d); got.Reasons != tc.want || got.Alert != tc.after {
				t.Fatalf("after late running: reasons=%+v alert=%q, want %+v alert=%q", got.Reasons, got.Alert, tc.want, tc.after)
			}
			if tc.after != "" {
				if episode.ID == "" || f.current().Reminder != episode {
					t.Fatal("recovery lost the active reminder")
				}
				if tc.failDisplay {
					sink.confirm(f)
					if f.current().Reminder.ID != episode.ID {
						t.Fatal("retry changed reminder")
					}
				}
			}
			if h.sends.Load() != 1 || h.recoveries.Load() != 1 {
				t.Fatal("unexpected host work")
			}
			if tc.after != "" {
				manager[core.Dispatch](f, "dispatch.recover", ref(d))
				f.wait(func() bool { return f.current().Reminder.ID == "" })
				if h.recoveries.Load() != 2 || h.sends.Load() != 1 {
					t.Fatal("expected one explicit follow-up and no resend")
				}
			}
			if f.current().Reminder.ID != "" || f.get(d).Reasons != (core.Reasons{}) {
				t.Fatal("explicit recovery did not resolve existing reasons")
			}
			sink.quiet(t)
		})
	}
}

func TestO12TimeoutOverlapAndReset(t *testing.T) {
	sink := make(desktop, 8)
	f := setupConfig(t, nil, nil, sink.config(20*time.Millisecond))
	// No GET, overview, or any other request drives the timer.
	d := manager[core.Dispatch](f, "dispatch.send", f.draft().Revision)
	first := sink.take(f)
	f.report(d, c.AcceptBlocked)
	f.report(d, c.HostOffline)
	got := f.get(d)
	if !got.Reasons.Timeout || !got.Reasons.Accept || !got.Reasons.Offline {
		t.Fatal("overlapping facts lost")
	}
	episode := f.current().Reminder
	if episode.Notified {
		t.Fatal("marked before desktop success")
	}
	first <- nil
	f.wait(func() bool { return f.current().Reminder.Notified })
	f.recover(d)
	if !f.get(d).Reasons.Timeout || !f.get(d).Reasons.Accept || f.current().Reminder.ID != episode.ID {
		t.Fatal("partial recovery reset reminder")
	}
	f.report(d, c.HostOffline)
	f.accept(d)
	if !f.get(d).Reasons.Offline || f.get(d).Reasons.Timeout || f.current().Reminder.ID != episode.ID {
		t.Fatal("accept cleared unrelated offline fact")
	}
	f.recover(d)
	if f.current().Reminder.ID != "" {
		t.Fatal("all reasons resolved")
	}
	sink.quiet(t)
	f.report(d, c.AwaitingApproval)
	sink.confirm(f)
	if f.current().Reminder.ID == episode.ID {
		t.Fatal("old reminder reused")
	}
	f.report(d, c.CollectionBlocked)
	f.recover(d)
	if !f.get(d).Reasons.Approval || !f.current().Reminder.Notified {
		t.Fatal("running inferred approval")
	}
	f.submit(d, c.Replied)
	if f.current().Reminder.ID != "" || f.h.sends.Load() != 1 {
		t.Fatal("unexpected active reminder or send")
	}
	sink.quiet(t)
}

func TestO12StaleSuccessAndSlowDesktop(t *testing.T) {
	sink := make(desktop, 8)
	f := setupConfig(t, nil, nil, sink.config(0))
	d := f.send(f.draft())
	f.accept(d)
	f.report(d, c.HostOffline)
	old := sink.take(f)
	f.recover(d)
	f.report(d, c.HostOffline)
	current := f.current().Reminder
	if current.ID == "" || current.Notified {
		t.Fatal("expected fresh episode")
	}
	sink.quiet(t)
	old <- nil
	next := sink.take(f)
	if f.current().Reminder != current {
		t.Fatal("late success acknowledged a new episode")
	}
	f.submit(d, c.Replied)
	next <- nil
	if f.current().Reminder.ID != "" {
		t.Fatal("resolved reminder revived")
	}
}

func TestO12IndependentWorkers(t *testing.T) {
	sink := make(desktop, 8)
	f := setupConfig(t, nil, nil, sink.config(0))
	d := f.send(f.draft())
	f.accept(d)
	f.report(d, c.AwaitingApproval)
	first := sink.take(f)
	other := *f
	other.mgr.Workspace = "B"
	check(t, f.e.Register(f.ctx, id(), core.Workspace{ID: "B", Project: t.TempDir()}))
	other.board = manager[core.Board](&other, "board.create", c.BoardSpec{Name: "other"})
	other.plugin.Session.SessionID = "other"
	other.reg = manager[core.RegistrationResult](&other, "worker.register", c.Registration{BoardRef: other.board.BoardRef, Terminal: "test", Project: other.plugin.Session.Project})
	other.binding = call[c.Binding](&other, other.plugin, id(), c.Bind, c.BindInput{Session: other.plugin.Session, Code: other.reg.Code})
	d2 := other.send(other.draft())
	other.accept(d2)
	other.report(d2, c.InjectionBlocked)
	f.deny(f.plugin, id(), c.Accept, d2.Delivery, c.Forbidden)
	sink.quiet(t)
	first <- nil
	sink.confirm(&other)
	if !f.current().Reminder.Notified {
		t.Fatal("first worker suppressed")
	}
}

func TestO12DisplayFailureRetry(t *testing.T) {
	sink := make(desktop, 8)
	f := setupConfig(t, nil, nil, sink.config(0))
	d := f.send(f.draft())
	f.accept(d)
	f.report(d, c.HostOffline)
	sink.take(f) <- errors.New("desktop down")
	sink.confirm(f)
	if f.h.sends.Load() != 1 || f.h.recoveries.Load() != 0 {
		t.Fatal("display retry contacted host")
	}
	f.report(d, c.HostOffline)
	sink.quiet(t)
}

func TestO14TerminalRestart(t *testing.T) {
	for _, out := range []c.Outcome{c.Interrupted, c.ExecutionError} {
		t.Run(string(out), func(t *testing.T) {
			sink := make(desktop, 8)
			f := setupConfig(t, nil, nil, sink.config(0))
			r := f.draft()
			d := f.send(r)
			f.accept(d)
			f.submit(d, out)
			sink.take(f) <- errors.New("desktop down")
			if f.current().Pending != "" || len(manager[core.Overview](f, "workspace.overview", struct{}{}).Alerts) != 1 {
				t.Fatal("terminal lost after pending cleared")
			}
			f.shutdown()
			f.open(nil)
			sink.confirm(f)
			f.shutdown()
			f.open(nil)
			f.submit(d, out)
			if !f.current().Reminder.Notified || f.h.sends.Load() != 1 || f.h.recoveries.Load() != 0 {
				t.Fatal("terminal replay or automatic host action")
			}
			sink.quiet(t)
			if out == c.Interrupted {
				cont := manager[core.Dispatch](f, "dispatch.resume", ref(d))
				f.wait(func() bool { return !f.get(cont).ReceivedAt.IsZero() })
				manager[core.Dispatch](f, "dispatch.revoke", ref(cont))
				if !f.current().Reminder.Notified {
					t.Fatal("revoked continuation resolved interruption")
				}
				cont = manager[core.Dispatch](f, "dispatch.resume", ref(d))
				f.wait(func() bool { return !f.get(cont).ReceivedAt.IsZero() })
				f.accept(cont)
				if f.current().Reminder.ID != "" {
					t.Fatal("accepted resume did not resolve interruption")
				}
				f.submit(cont, c.Replied)
			} else {
				manager[core.Round](f, "round.redo", c.RoundAction{RoundRef: c.RoundRef{RoundID: r.RoundID}, Reason: "retry"})
			}
			if f.current().Reminder.ID != "" {
				t.Fatal("handled terminal still active")
			}
			sink.quiet(t)
		})
	}
}

func TestO14ContinuousThroughTerminal(t *testing.T) {
	sink := make(desktop, 8)
	f := setupConfig(t, nil, nil, sink.config(0))
	d := f.send(f.draft())
	f.accept(d)
	f.report(d, c.CollectionBlocked)
	sink.confirm(f)
	previous := f.current().Reminder
	f.submit(d, c.ExecutionError)
	if f.current().Reminder != previous {
		t.Fatal("terminal split a continuous episode")
	}
	f.shutdown()
	f.open(nil)
	if f.current().Reminder != previous {
		t.Fatal("reopened episode changed")
	}
	sink.quiet(t)
}

type failDisplayCommit struct {
	core.Store
	failed atomic.Bool
}

func (s *failDisplayCommit) Commit(ctx context.Context, ch core.Change) error {
	for _, ob := range ch.Objects {
		if b, ok := ob.Value.(core.Board); ok && b.Reminder.Notified && !s.failed.Swap(true) {
			return errors.New("simulated display success before commit")
		}
	}
	return s.Store.Commit(ctx, ch)
}
func TestO12SuccessBeforeDurableConfirmation(t *testing.T) {
	sink := make(desktop, 8)
	fault := &failDisplayCommit{}
	f := setupConfig(t, nil, func(s core.Store) core.Store { fault.Store = s; return fault }, sink.config(0))
	d := f.send(f.draft())
	f.accept(d)
	f.submit(d, c.ExecutionError)
	sink.take(f) <- nil
	select {
	case <-f.e.Failures():
	case <-f.ctx.Done():
		t.Fatal("missing failure")
	}
	if f.current().Reminder.Notified {
		t.Fatal("failure persisted success")
	}
	f.shutdown()
	f.open(nil)
	sink.confirm(f)
}

func TestO14NormalReplySilent(t *testing.T) {
	sink := make(desktop, 8)
	f := setupConfig(t, nil, nil, sink.config(0))
	d := f.send(f.draft())
	f.accept(d)
	p, r := f.receipt(d, c.Replied)
	r.Answer = "  I failed.\n"
	call[struct{}](f, p, id(), c.Submit, r)
	f.shutdown()
	f.open(nil)
	if f.current().Reminder.ID != "" || len(manager[core.Overview](f, "workspace.overview", struct{}{}).Alerts) != 0 {
		t.Fatal("normal reply alarm")
	}
	sink.quiet(t)
}

func TestO12RestartBeforeDisplay(t *testing.T) {
	// The fact is committed with no desktop connected. The new parent must
	// find it even though the dispatch is no longer pending.
	f := setup(t, nil, nil)
	d := f.send(f.draft())
	f.accept(d)
	f.submit(d, c.ExecutionError)
	previous := f.current().Reminder
	if previous.ID == "" || previous.Notified {
		t.Fatal("missing durable unsent episode")
	}
	f.shutdown()
	sink := make(desktop, 8)
	f.cfg.Notifier = sink.config(0).Notifier
	f.open(nil)
	sink.confirm(f)
	if f.current().Reminder.ID != previous.ID || f.h.sends.Load() != 1 {
		t.Fatal("restart created a new episode or execution")
	}
}

func TestO14RejectedResumePreservesInterruption(t *testing.T) {
	sink := make(desktop, 8)
	h := &host{hook: func(_ context.Context, r c.Request) ([]byte, error) {
		if r.Method != c.Resume {
			return nil, nil
		}
		in, err := c.DecodeObject[c.ResumeInput](r.Payload)
		if err != nil {
			return nil, err
		}
		return c.EncodeResult(r.ID, c.Offered{DispatchID: in.DispatchID, Disposition: c.Rejected})
	}}
	f := setupConfig(t, h, nil, sink.config(0))
	r := f.draft()
	d := f.send(r)
	f.accept(d)
	original := f.submit(d, c.Interrupted)
	sink.confirm(f)
	before := f.current().Reminder
	next := manager[core.Dispatch](f, "dispatch.resume", ref(d))
	f.wait(func() bool { return f.get(next).Status == "rejected" })
	view := f.view(r)
	if view.Status != "interrupted" || view.Receipt == nil || *view.Receipt != original || f.current().Reminder != before || h.sends.Load() != 2 {
		t.Fatal("rejected resume changed original interruption")
	}
	sink.quiet(t)
}
