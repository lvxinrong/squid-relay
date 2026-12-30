package core_test

import (
	"context"
	"crypto/rand"
	"encoding/json/jsontext"
	"errors"
	"path/filepath"
	"sync/atomic"
	"testing"
	"time"

	c "github.com/lvxinrong/squid-relay/internal/contract"
	"github.com/lvxinrong/squid-relay/internal/core"
	"github.com/lvxinrong/squid-relay/internal/relaytest"
	"github.com/lvxinrong/squid-relay/internal/store/sqlite"
)

type host struct {
	sends, recoveries, inspects atomic.Int32
	hook                        func(context.Context, c.Request) ([]byte, error)
}

func (h *host) terminal() relaytest.Terminal {
	return relaytest.Terminal{Handle: func(ctx context.Context, r c.Request) ([]byte, error) {
		switch r.Method {
		case c.Dispatch, c.Resume:
			h.sends.Add(1)
		case c.Recover:
			h.recoveries.Add(1)
		case c.Inspect:
			h.inspects.Add(1)
		}
		if h.hook != nil {
			if v, err := h.hook(ctx, r); v != nil || err != nil {
				return v, err
			}
		}
		switch r.Method {
		case c.Verify:
			return c.EncodeResult(r.ID, struct{}{})
		case c.Inspect:
			return c.EncodeResult(r.ID, c.Inspection{State: c.Idle})
		case c.Recover:
			d, _ := c.DecodeObject[c.Delivery](r.Payload)
			return c.EncodeResult(r.ID, c.Observation{DispatchID: d.DispatchID, Observation: "running"})
		case c.Dispatch, c.Resume:
			d, _ := c.DecodeObject[c.ResumeInput](r.Payload)
			return c.EncodeResult(r.ID, c.Offered{DispatchID: d.DispatchID, Disposition: c.Received, PromptID: "prompt"})
		}
		return nil, c.Failure(c.InvalidRequest)
	}}
}

type rig struct {
	t              *testing.T
	ctx            context.Context
	path           string
	db             *sqlite.Store
	e              *core.Engine
	h              *host
	mgr, plugin    core.Principal
	board          core.Board
	reg            core.RegistrationResult
	binding        c.Binding
	cfg            core.Config
	managerProject string
	unlink         context.CancelFunc
}

func check(t *testing.T, err error) {
	t.Helper()
	if err != nil {
		t.Fatal(err)
	}
}
func id() c.RequestID { return c.RequestID(rand.Text()) }
func (f *rig) connect(h *host) {
	f.h = h
	if f.unlink != nil {
		f.unlink()
		check(f.t, f.e.Detach(f.ctx, f.mgr.Connection))
	}
	epoch := f.mgr.Connection + 7
	link, cancel := context.WithCancel(f.ctx)
	f.unlink = cancel
	proxy := h.terminal()
	check(f.t, f.e.Attach(link, epoch, &proxy))
	f.mgr.Connection = epoch
	f.plugin.Connection = epoch
}
func (f *rig) open(wrap func(core.Store) core.Store) {
	var err error
	f.db, err = sqlite.Open(f.ctx, f.path)
	check(f.t, err)
	var store core.Store = f.db
	if wrap != nil {
		store = wrap(store)
	}
	f.e, err = core.New(store, f.cfg)
	check(f.t, err)
	f.connect(f.h)
}
func (f *rig) shutdown() {
	f.unlink()
	f.unlink = nil
	f.e.Close()
	check(f.t, f.db.Close())
}
func setup(t *testing.T, h *host, wrap func(core.Store) core.Store) *rig {
	t.Helper()
	return setupConfig(t, h, wrap, core.Config{})
}
func setupConfig(t *testing.T, h *host, wrap func(core.Store) core.Store, cfg core.Config) *rig {
	t.Helper()
	if h == nil {
		h = &host{}
	}
	ctx, cancel := context.WithTimeout(t.Context(), 12*time.Second)
	t.Cleanup(cancel)
	cfg.Capacity = 1
	cfg.CodeKey = make([]byte, 32)
	f := &rig{t: t, ctx: ctx, h: h, path: filepath.Join(t.TempDir(), "db"), cfg: cfg}
	rand.Read(f.cfg.CodeKey)
	f.mgr = core.Principal{Workspace: "A", Caller: c.Manager}
	f.managerProject = t.TempDir()
	f.plugin = core.Principal{Caller: c.Plugin, Session: c.Session{Terminal: "test", Host: "host", Project: t.TempDir(), SessionID: "s1"}}
	f.open(wrap)
	t.Cleanup(f.shutdown)
	check(t, f.e.Register(ctx, "register", core.Workspace{ID: "A", Project: f.managerProject}))
	f.board = manager[core.Board](f, "board.create", c.BoardSpec{Name: "board"})
	f.reg = manager[core.RegistrationResult](f, "worker.register", c.Registration{BoardRef: f.board.BoardRef, Terminal: "test", Project: f.plugin.Session.Project})
	f.binding = call[c.Binding](f, f.plugin, "bind", c.Bind, c.BindInput{Session: f.plugin.Session, Code: f.reg.Code})
	return f
}
func (f *rig) run(p core.Principal, q c.RequestID, m c.Method, in any) (jsontext.Value, error) {
	raw, err := c.EncodeRequest(q, m, in)
	if err != nil {
		return nil, err
	}
	return f.e.Handle(f.ctx, p, raw)
}
func call[T any](f *rig, p core.Principal, q c.RequestID, m c.Method, in any) T {
	f.t.Helper()
	raw, err := f.run(p, q, m, in)
	if err != nil {
		f.t.Fatalf("%s failed: %v", m, err)
	}
	v, err := c.DecodeObject[T](raw)
	if err != nil {
		f.t.Fatalf("%s response shape: %v", m, err)
	}
	return v
}
func manager[T any](f *rig, m c.Method, in any) T {
	f.t.Helper()
	return call[T](f, f.mgr, id(), m, in)
}
func (f *rig) deny(p core.Principal, q c.RequestID, m c.Method, in any, code c.Code) {
	f.t.Helper()
	_, err := f.run(p, q, m, in)
	var fail *c.Fault
	if !errors.As(err, &fail) || fail.Code != code {
		f.t.Fatalf("%s: want %s got %v", m, code, err)
	}
}
func (f *rig) current() core.Board { return manager[core.Board](f, "board.get", f.board.BoardRef) }
func (f *rig) draft() core.Round {
	r := manager[core.Round](f, "task.create", c.Draft{Body: "requirements"})
	manager[core.Task](f, "task.assign", c.Assignment{BoardRef: f.board.BoardRef, TaskRef: c.TaskRef{TaskID: r.TaskID}})
	return r
}
func (f *rig) wait(fn func() bool) {
	f.t.Helper()
	for !fn() {
		select {
		case err := <-f.e.Failures():
			f.t.Fatal(err)
		case <-f.ctx.Done():
			f.t.Fatal("condition timed out")
		case <-time.After(time.Millisecond):
		}
	}
}
func ref(d core.Dispatch) c.DispatchRef { return c.DispatchRef{DispatchID: d.DispatchID} }
func (f *rig) get(d core.Dispatch) core.Dispatch {
	return manager[core.Dispatch](f, "dispatch.get", ref(d))
}
func (f *rig) send(r core.Round) core.Dispatch {
	f.t.Helper()
	d := manager[core.Dispatch](f, "dispatch.send", r.Revision)
	f.wait(func() bool { return !f.get(d).ReceivedAt.IsZero() })
	return d
}
func (f *rig) accept(d core.Dispatch) c.Accepted {
	f.t.Helper()
	a := call[c.Accepted](f, f.plugin, id(), c.Accept, d.Delivery)
	check(f.t, c.CheckAcceptance(d.Delivery, d.Previous != "", a))
	return a
}
func (f *rig) receipt(d core.Dispatch, out c.Outcome) (core.Principal, c.Receipt) {
	p := f.plugin
	p.Caller = c.Adapter
	mode := c.ModeDispatch
	if d.Previous != "" {
		mode = c.ModeResume
	}
	p.Turn = core.Turn{Mode: mode, Delivery: d.Delivery, ID: "turn-" + string(d.DispatchID), PromptID: "prompt", Outcome: out}
	r := c.Receipt{Delivery: d.Delivery, TurnID: p.Turn.ID, Outcome: out}
	if out == c.Replied {
		r.Answer = "  Need clarification?\n"
	} else {
		r.Evidence = "host confirmed"
	}
	return p, r
}
func (f *rig) submit(d core.Dispatch, out c.Outcome) c.Receipt {
	f.t.Helper()
	p, r := f.receipt(d, out)
	call[struct{}](f, p, id(), c.Submit, r)
	return r
}
func (f *rig) view(r core.Round) core.RoundView {
	return manager[core.RoundView](f, "round.get", c.RoundRef{RoundID: r.RoundID})
}
func review(v core.RoundView, decision c.Decision) c.Review {
	rev := v.Revision
	rev.Version = v.ReplyVersion
	return c.Review{Revision: rev, Decision: decision, ExpectedStateVersion: v.StateVersion, Comment: "additional instructions"}
}

func TestLifecycle(t *testing.T) {
	f := setupConfig(t, nil, nil, core.Config{AcceptTimeout: time.Millisecond})
	r := f.draft()
	newer := manager[core.Round](f, "task.update", c.UpdateTask{TaskRef: c.TaskRef{TaskID: r.TaskID}, Draft: c.Draft{Body: "fixed"}})
	f.deny(f.mgr, id(), "dispatch.send", r.Revision, c.Conflict)
	if f.h.sends.Load() != 0 {
		t.Fatal("implicit send")
	}
	d := f.send(newer)
	if f.current().Current != "" {
		t.Fatal("switched before accept")
	}
	read := c.ReadInput{Delivery: d.Delivery, Revision: newer.Revision}
	f.deny(f.plugin, id(), c.Read, read, c.Forbidden)
	f.wait(func() bool { return len(manager[core.Overview](f, "workspace.overview", struct{}{}).Alerts) == 1 })
	a := f.accept(d)
	if a.Material.Body != "fixed" || f.current().Current != r.TaskID {
		t.Fatal("wrong board or version")
	}
	call[c.Material](f, f.plugin, id(), c.Read, read)
	f.deny(f.mgr, id(), "dispatch.revoke", ref(d), c.Conflict)
	reply := f.submit(d, c.Replied)
	v := f.view(r)
	if v.Status != "pending_review" || *v.Receipt != reply || f.current().Assigned != r.TaskID {
		t.Fatal("lost reply or approved automatically")
	}
	f.deny(f.plugin, id(), c.Read, read, c.Forbidden)
	bad := review(v, c.Approve)
	bad.Version = r.Version
	f.deny(f.mgr, id(), "round.review", bad, c.Conflict)
	next := manager[core.Round](f, "round.review", review(v, c.Clarify))
	if next.TaskID != r.TaskID || next.RoundID == r.RoundID || f.current().Round != r.RoundID || f.h.sends.Load() != 1 {
		t.Fatal("unexpected successor")
	}
	d2 := f.send(next)
	if f.accept(d2).Material.Body != "fixed\n\nadditional instructions" {
		t.Fatal("clarification")
	}
	f.submit(d2, c.Replied)
	manager[core.Round](f, "round.review", review(f.view(next), c.Approve))
	last := f.draft()
	d3 := f.send(last)
	if f.current().Current != r.TaskID {
		t.Fatal("old board lost")
	}
	f.accept(d3)
	if f.current().Current != last.TaskID || !manager[core.Task](f, "task.get", c.TaskRef{TaskID: r.TaskID}).Archived {
		t.Fatal("archive")
	}
	if *f.view(r).Receipt != reply {
		t.Fatal("original changed")
	}
}
