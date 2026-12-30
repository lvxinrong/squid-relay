package core_test

import (
	"context"
	"sync"
	"testing"

	c "github.com/lvxinrong/squid-relay/internal/contract"
	"github.com/lvxinrong/squid-relay/internal/core"
)

type waitingContext struct {
	context.Context
	once    sync.Once
	entered chan struct{}
}

func (w *waitingContext) Done() <-chan struct{} {
	w.once.Do(func() { close(w.entered) })
	return w.Context.Done()
}

func TestFullFIFOStillReceives(t *testing.T) {
	f := setup(t, nil, nil)
	r := f.draft()
	d := f.send(r)
	f.accept(d)
	adapter, receipt := f.receipt(d, c.Replied)
	raw, err := c.EncodeRequest("submit", c.Submit, receipt)
	check(t, err)

	// Hold the consumer and fill its sole spare slot, then wait until Submit
	// is actually trying to enqueue. No timer-based assumptions about load.
	started, release := make(chan struct{}), make(chan struct{})
	check(t, f.e.EnqueueTest(func() {
		close(started)
		select {
		case <-release:
		case <-f.ctx.Done():
		}
	}))
	<-started
	second := make(chan struct{})
	check(t, f.e.EnqueueTest(func() { close(second) }))
	ctx := &waitingContext{Context: f.ctx, entered: make(chan struct{})}
	done := make(chan error, 1)
	go func() { _, err := f.e.Handle(ctx, adapter, raw); done <- err }()
	select {
	case <-ctx.entered:
	case <-f.ctx.Done():
		t.Fatal("submission never attempted")
	}
	select {
	case <-done:
		t.Fatal("premature acknowledgement")
	default:
	}
	close(release)
	check(t, <-done)
	select {
	case <-second:
	default:
		t.Fatal("out of order")
	}
	if *f.view(r).Receipt != receipt || f.h.sends.Load() != 1 {
		t.Fatal("lost or repeated delivery")
	}
}

func blockMethod(method c.Method) (*host, chan struct{}, chan struct{}) {
	started, release := make(chan struct{}), make(chan struct{})
	var once sync.Once
	h := &host{hook: func(ctx context.Context, r c.Request) ([]byte, error) {
		if r.Method == method {
			once.Do(func() { close(started) })
			select {
			case <-release:
			case <-ctx.Done():
				return nil, ctx.Err()
			}
		}
		return nil, nil
	}}
	return h, started, release
}

func TestCancelDuringPreflight(t *testing.T) {
	h, started, release := blockMethod(c.Inspect)
	f := setup(t, h, nil)
	r := f.draft()
	d := manager[core.Dispatch](f, "dispatch.send", r.Revision)
	select {
	case <-started:
	case <-f.ctx.Done():
		t.Fatal("no inspect")
	}
	f.deny(f.mgr, id(), "task.update", c.UpdateTask{TaskRef: c.TaskRef{TaskID: r.TaskID}, Draft: c.Draft{Body: "changed"}}, c.WorkerBusy)
	manager[core.Task](f, "task.cancel", c.TaskRef{TaskID: r.TaskID})
	close(release)
	f.wait(func() bool { _, err := f.run(f.mgr, id(), "worker.inspect", f.reg.WorkerRef); return err == nil })
	if f.get(d).Status != "revoked" || h.sends.Load() != 0 || f.current().Pending != "" {
		t.Fatal("late preflight escaped")
	}
}

func TestParallelWorkersAndLateOffer(t *testing.T) {
	h, started, release := blockMethod(c.Dispatch)
	f := setup(t, h, nil)
	r := f.draft()
	d := manager[core.Dispatch](f, "dispatch.send", r.Revision)
	select {
	case <-started:
	case <-f.ctx.Done():
		t.Fatal("no dispatch")
	}
	f.accept(d)
	// The first host call cannot hold the database, consumer or other sessions.
	other := *f
	other.board = manager[core.Board](f, "board.create", c.BoardSpec{Name: "second"})
	other.reg = manager[core.RegistrationResult](f, "worker.register", c.Registration{BoardRef: other.board.BoardRef, Terminal: "test", Project: f.plugin.Session.Project})
	in := c.BindInput{Session: other.plugin.Session, Code: other.reg.Code}
	other.deny(other.plugin, id(), c.Bind, in, c.WorkerBusy)
	other.plugin.Session.SessionID = "s2"
	in.Session = other.plugin.Session
	other.binding = call[c.Binding](&other, other.plugin, id(), c.Bind, in)
	r2 := other.draft()
	d2 := manager[core.Dispatch](&other, "dispatch.send", r2.Revision)
	other.wait(func() bool { return h.sends.Load() == 2 })
	other.accept(d2)
	other.submit(d2, c.Replied)
	close(release)
	f.wait(func() bool { return !f.get(d).ReceivedAt.IsZero() })
	if f.get(d).Status != "running" || other.view(r2).Status != "pending_review" {
		t.Fatal("late offer regressed state")
	}
}

func TestReconnectFencesOldConnection(t *testing.T) {
	h, started, release := blockMethod(c.Dispatch)
	f := setup(t, h, nil)
	d := manager[core.Dispatch](f, "dispatch.send", f.draft().Revision)
	select {
	case <-started:
	case <-f.ctx.Done():
		t.Fatal("no dispatch")
	}
	stale := f.plugin
	replacement := &host{}
	f.connect(replacement)
	close(release)
	f.wait(func() bool { return f.get(d).Observation == "running" })
	f.deny(stale, id(), c.Accept, d.Delivery, c.Forbidden)
	f.accept(d)
	if replacement.sends.Load() != 0 || replacement.recoveries.Load() != 1 || !f.get(d).ReceivedAt.IsZero() {
		t.Fatal("stale connection")
	}
}

func TestUnregisterDuringInspect(t *testing.T) {
	h, started, release := blockMethod(c.Inspect)
	f := setup(t, h, nil)
	done := make(chan struct{})
	go func() {
		defer close(done)
		_, _ = f.run(f.mgr, id(), "worker.inspect", f.reg.WorkerRef)
	}()
	select {
	case <-started:
	case <-f.ctx.Done():
		t.Fatal("no inspect")
	}
	manager[core.Worker](f, "worker.unregister", f.reg.WorkerRef)
	close(release)
	<-done
	f.wait(func() bool { return f.current().Worker == "" })
	if h.inspects.Load() != 2 {
		t.Fatal("missing fresh idle check")
	}
}
