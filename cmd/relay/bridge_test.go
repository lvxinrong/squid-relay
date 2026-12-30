package main

import (
	"context"
	"encoding/json/jsontext"
	"encoding/json/v2"
	"errors"
	"log/slog"
	"net"
	"sync/atomic"
	"testing"
	"time"

	"github.com/lvxinrong/squid-relay/internal/adapter"
	"github.com/lvxinrong/squid-relay/internal/adapter/kimi"
	c "github.com/lvxinrong/squid-relay/internal/contract"
	"github.com/lvxinrong/squid-relay/internal/core"
	"github.com/lvxinrong/squid-relay/internal/ipc"
	"github.com/lvxinrong/squid-relay/internal/supervisor"
	f "github.com/lvxinrong/squid-relay/tests/rl107/fixtures"
)

func wantFault(t *testing.T, err error, code c.Code) {
	t.Helper()
	var fault *c.Fault
	if !errors.As(err, &fault) || fault.Code != code {
		t.Fatalf("wanted %s, got %v", code, err)
	}
}

type probeEngine struct {
	terminal core.TerminalAdapter
	epoch    uint64
	handle   func(core.Principal, c.Request) (any, error)
}

func (p *probeEngine) Attach(_ context.Context, epoch uint64, a core.TerminalAdapter) error {
	p.epoch, p.terminal = epoch, a
	return nil
}

func (p *probeEngine) Detach(ctx context.Context, epoch uint64) error {
	if epoch == p.epoch {
		p.terminal = nil
		p.epoch = 0
	}
	return ctx.Err()
}

func (p *probeEngine) Handle(_ context.Context, principal core.Principal, raw []byte) (jsontext.Value, error) {
	q, err := c.DecodeRequest(principal.Caller, raw)
	if err != nil {
		return nil, err
	}
	v, err := p.handle(principal, q)
	if err != nil {
		return nil, err
	}
	return json.Marshal(v)
}

type terminalStub struct {
	offers atomic.Int32
}

func (a *terminalStub) Verify(_ context.Context, id c.RequestID, b c.Binding) error {
	if b.Session != f.Session() || b.BindingID != "B1" || id != "V" {
		return c.Failure(c.Forbidden)
	}
	return nil
}

func (a *terminalStub) Inspect(_ context.Context, id c.RequestID, b c.Binding) (c.SessionState, error) {
	if id != "I" || b.Session != f.Session() {
		return c.Unknown, c.Failure(c.Forbidden)
	}
	return c.Idle, nil
}

func (a *terminalStub) Dispatch(_ context.Context, id c.RequestID, d c.Target) (c.Offered, error) {
	a.offers.Add(1)
	if id != "D" || d.DispatchID != "D1" {
		return c.Offered{}, c.Failure(c.Conflict)
	}
	return c.Offered{DispatchID: d.DispatchID, Disposition: c.Received, PromptID: "D1"}, nil
}

func (a *terminalStub) Recover(_ context.Context, id c.RequestID, d c.Target) (c.Observation, error) {
	if id != "R" {
		return c.Observation{}, c.Failure(c.Conflict)
	}
	return c.Observation{DispatchID: d.DispatchID, Observation: "completed", Mode: c.ModeResume}, nil
}

func (a *terminalStub) Resume(_ context.Context, id c.RequestID, r c.TargetResume) (c.Offered, error) {
	a.offers.Add(1)
	if id != "S" || r.Previous != "D1" || r.DispatchID != "D2" {
		return c.Offered{}, c.Failure(c.Conflict)
	}
	return c.Offered{DispatchID: r.DispatchID, Disposition: c.Received, PromptID: "D2"}, nil
}

// Both ends run the previous IPC framing over an isolated in-memory stream.
func pair(t *testing.T, cfg supervisor.ParentConfig, epoch uint64, a core.TerminalAdapter) (*ipc.Conn, *ipc.Conn) {
	t.Helper()
	return pairSet(t, cfg, epoch, registration{f.Session().Terminal, func(adapter.PluginGateway, adapter.Collector) (*terminal, error) { return stubTerminal(a), nil }})
}
func stubTerminal(a core.TerminalAdapter) *terminal {
	return &terminal{TerminalAdapter: a, serve: func(ctx context.Context) error { <-ctx.Done(); return nil }, close: func(context.Context) error { return nil }}
}
func pairSet(t *testing.T, cfg supervisor.ParentConfig, epoch uint64, entries ...registration) (*ipc.Conn, *ipc.Conn) {
	life, cancel := context.WithCancel(t.Context())
	set, err := newTerminals(life, nil, slog.New(slog.DiscardHandler), entries...)
	if err != nil {
		t.Fatal(err)
	}
	t.Cleanup(func() { cancel(); set.wait() })
	x, y := net.Pipe()
	up := []c.Caller{c.Manager, c.Plugin, c.Adapter}
	down := []c.Caller{c.Core}
	parent, err := ipc.NewConn(x, ipc.Config{LocalCallers: down, RemoteCallers: up, MetaHandler: func(ctx context.Context, caller c.Caller, meta ipc.RequestMeta, q c.Request) ([]byte, error) {
		return cfg.Handler(ctx, epoch, caller, meta, q)
	}})
	if err != nil {
		t.Fatal(err)
	}
	t.Cleanup(func() { parent.Close() })
	child, err := ipc.NewConn(y, ipc.Config{LocalCallers: up, RemoteCallers: down, Handler: terminalHandler(set)})
	if err != nil {
		t.Fatal(err)
	}
	t.Cleanup(func() { child.Close() })
	if err = cfg.OnConnected(parent.Context(), epoch, parent); err != nil {
		t.Fatal(err)
	}
	return parent, child
}

func TestTerminalAndRetiredLink(t *testing.T) {
	ctx, cancel := context.WithTimeout(t.Context(), 3*time.Second)
	defer cancel()
	e := new(probeEngine)
	var cfg supervisor.ParentConfig
	wireParent(&cfg, e)
	host := new(terminalStub)
	conn, _ := pair(t, cfg, 7, host)
	a := e.terminal
	b := c.Binding{BindingID: "B1", Session: f.Session()}
	d1 := c.Target{Binding: b, Delivery: c.Delivery{BindingID: b.BindingID, DispatchID: "D1"}}
	d2 := c.Target{Binding: b, Delivery: c.Delivery{BindingID: b.BindingID, DispatchID: "D2"}}
	if e.epoch != 7 {
		t.Fatal(e.epoch)
	}
	if err := a.Verify(ctx, "V", b); err != nil {
		t.Fatal(err)
	}
	if v, err := a.Inspect(ctx, "I", b); err != nil || v != c.Idle {
		t.Fatal(v, err)
	}
	if v, err := a.Dispatch(ctx, "D", d1); err != nil || v.PromptID != "D1" {
		t.Fatal(v, err)
	}
	if v, err := a.Resume(ctx, "S", c.TargetResume{Target: d2, Previous: "D1"}); err != nil || v.PromptID != "D2" {
		t.Fatal(v, err)
	}
	if v, err := a.Recover(ctx, "R", d2); err != nil || c.CheckObservation("D2", c.ModeResume, v) != nil || v.Observation != "completed" {
		t.Fatal(v, err)
	}
	if host.offers.Load() != 2 {
		t.Fatal("recover offered")
	}
	conn.Close()
	if err := cfg.OnDisconnected(7); err != nil || e.terminal != nil {
		t.Fatal(err)
	}
	next := new(terminalStub)
	pair(t, cfg, 19, next)
	if _, err := a.Dispatch(ctx, "D", d1); err == nil || next.offers.Load() != 0 || e.epoch != 19 {
		t.Fatal("retired proxy switched links")
	}
	if _, err := e.terminal.Dispatch(ctx, "D", d1); err != nil || next.offers.Load() != 1 {
		t.Fatal(err)
	}
}

type verifyHost struct {
	kimi.Host
	cause error
}

func (h verifyHost) Verify(context.Context, c.Session) error { return h.cause }

func TestOnlyExplicitOffline(t *testing.T) {
	for _, cause := range []error{kimi.ErrOffline, kimi.ErrConflict, c.Failure(c.Unavailable), c.Failure(c.OutcomeUnknown), context.DeadlineExceeded} {
		e := new(probeEngine)
		var cfg supervisor.ParentConfig
		wireParent(&cfg, e)
		registry := kimi.NewRegistry()
		a := kimi.NewAdapter(verifyHost{cause: cause}, nil, registry)
		t.Cleanup(func() { a.Close() })
		pair(t, cfg, 17, kimiTerminal{a, registry})
		err := e.terminal.Verify(t.Context(), "V", c.Binding{BindingID: "B1", Session: f.Session()})
		if err == nil || errors.Is(err, core.ErrHostOffline) != (cause == kimi.ErrOffline) {
			t.Fatal(cause, err)
		}
	}
}

func TestIngressMetadata(t *testing.T) {
	ctx, cancel := context.WithTimeout(t.Context(), 3*time.Second)
	defer cancel()
	e := new(probeEngine)
	var cfg supervisor.ParentConfig
	wireParent(&cfg, e)
	_, ch := pair(t, cfg, 31, new(terminalStub))
	s := f.Session()
	d := c.Delivery{BindingID: "B1", DispatchID: "D1"}
	mat := c.Material{Revision: c.Revision{TaskID: "T", RoundID: "R", Version: "v"}, Body: "fixture"}
	got := make(chan core.Principal, 10)
	var shown atomic.Int32
	n := workerNotifier{show: func(context.Context, string, string) error { shown.Add(1); return nil }}
	e.handle = func(p core.Principal, q c.Request) (any, error) {
		got <- p
		switch q.Method {
		case c.Bind:
			return c.Binding{BindingID: "B1", Session: s}, nil
		case c.Accept:
			return c.Accepted{Delivery: d, Material: &mat}, nil
		case c.Read:
			return mat, nil
		case c.Submit:
			r, err := c.DecodeObject[c.Receipt](q.Payload)
			if err != nil || r != f.Submission() {
				return nil, c.Failure(c.Conflict)
			}
			if r.Outcome != c.Replied {
				return nil, n.Notify(ctx, "A", "W")
			}
		}
		return struct{}{}, nil
	}
	g := pluginGateway{ingress{ch, s.Terminal}}
	a := collector{ingress{ch, s.Terminal}}
	if _, err := g.Bind(ctx, "B", s, c.BindInput{Session: s, Code: "code"}); err != nil {
		t.Fatal(err)
	}
	if _, err := g.Accept(ctx, "A", s, d); err != nil {
		t.Fatal(err)
	}
	if _, err := g.Read(ctx, "R", s, c.ReadInput{Delivery: d, Revision: mat.Revision}); err != nil {
		t.Fatal(err)
	}
	if err := g.Report(ctx, "P", s, c.Event{Delivery: d, Kind: c.InjectionBlocked}); err != nil {
		t.Fatal(err)
	}
	if err := a.Report(ctx, "E", s, c.Event{Delivery: d, Kind: c.HostOffline}); err != nil {
		t.Fatal(err)
	}
	if err := a.Submit(ctx, "S", s, f.HostTurn(), f.Submission()); err != nil {
		t.Fatal(err)
	}
	if shown.Load() != 0 {
		t.Fatal("normal reply alerted")
	}
	raw, _ := c.EncodeRequest("Q", "workspace.get", struct{}{})
	for _, id := range []c.WorkspaceID{"A", "B"} {
		if _, err := managerExchange(ch, nil)(ctx, id, raw); err != nil {
			t.Fatal(err)
		}
	}
	for i, role := range []c.Caller{c.Plugin, c.Plugin, c.Plugin, c.Plugin, c.Adapter, c.Adapter, c.Manager, c.Manager} {
		want := core.Principal{Caller: role, Connection: 31, Session: s}
		if i == 5 {
			want.Turn = core.Turn(f.HostTurn())
		}
		if role == c.Manager {
			want.Session = c.Session{}
			want.Workspace = []c.WorkspaceID{"A", "B"}[i-6]
		}
		if p := <-got; p != want {
			t.Fatalf("%d: %+v", i, p)
		}
	}
	turn := f.HostTurn()
	turn.ID = "wrong"
	wantFault(t, a.Submit(ctx, "S", s, turn, f.Submission()), c.Forbidden)
	wantFault(t, a.Submit(ctx, "S", s, c.TurnEvidence{}, f.Submission()), c.InvalidRequest)
	wantFault(t, g.Report(ctx, "P", s, c.Event{Delivery: d, Kind: c.HostOffline}), c.Forbidden)
	_, err := managerExchange(ch, nil)(ctx, "", raw)
	wantFault(t, err, c.Forbidden)
	if len(got) != 0 {
		t.Fatal("invalid input forwarded")
	}
}

func TestCanceledGenerationBeforeConnClose(t *testing.T) {
	e := new(probeEngine)
	var cfg supervisor.ParentConfig
	wireParent(&cfg, e)
	host := new(terminalStub)
	conn, _ := pair(t, cfg, 51, host)
	link, cancel := context.WithCancel(conn.Context())
	if err := cfg.OnConnected(link, 51, conn); err != nil {
		t.Fatal(err)
	}
	cancel()
	_, err := e.terminal.Dispatch(t.Context(), "D", c.Target{Binding: c.Binding{BindingID: "B1", Session: f.Session()}, Delivery: c.Delivery{BindingID: "B1", DispatchID: "D1"}})
	wantFault(t, err, c.Unavailable)
	if host.offers.Load() != 0 {
		t.Fatal("retired link sent a request")
	}
}

func TestUnconfiguredAndAmbiguousHost(t *testing.T) {
	s := f.Session()
	wantFault(t, localKimi{}.Verify(t.Context(), s), c.Unavailable)
	s.Project = t.TempDir()
	var err error
	s.Project, err = canonicalProject(s.Project)
	if err != nil {
		t.Fatal(err)
	}
	h := localKimi{root: t.TempDir(), host: s.Host}
	wantFault(t, h.Verify(t.Context(), s), c.Unavailable)
	s.Host = "another"
	wantFault(t, h.Verify(t.Context(), s), c.Forbidden)
}
