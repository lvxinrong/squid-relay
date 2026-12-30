// Test terminal only, used as an overlay when the real Kimi package is absent.
// Files belong to the simulated host, which outlives both service processes.
package kimi

import (
	"context"
	"crypto/rand"
	"encoding/json/v2"
	"errors"
	"github.com/lvxinrong/squid-relay/internal/adapter"
	c "github.com/lvxinrong/squid-relay/internal/contract"
	"github.com/lvxinrong/squid-relay/internal/ipc"
	"net"
	"os"
	"path/filepath"
	"sync"
	"time"
)

const TerminalType = "kimi-code"

var (
	ErrBusy      = errors.New("busy")
	ErrMissing   = errors.New("missing")
	ErrConflict  = errors.New("conflict")
	ErrUncertain = errors.New("uncertain")
	ErrOffline   = errors.New("offline")
)

type Offer struct {
	Delivery c.Delivery
	Resume   bool
	Signal   string
}
type Turn struct{}
type Host interface {
	Verify(context.Context, c.Session) error
	Inspect(context.Context, c.Session) (c.SessionState, error)
	Offer(context.Context, c.Session, Offer) (c.Offered, error)
	Turns(context.Context, c.Session) ([]Turn, error)
}
type KAPHost struct{ Host }

func LoadKAP(string, string) (*KAPHost, error) { return nil, ErrMissing }

func path(name string) string { return filepath.Join(os.Getenv("HOME"), "host", name) }
func exists(file string) bool { _, err := os.Stat(path(file)); return err == nil }
func record(name string, v any) {
	raw, err := json.Marshal(v)
	if err != nil {
		panic(err)
	}
	file, err := os.OpenFile(path(name), os.O_APPEND|os.O_CREATE|os.O_WRONLY, 0600)
	if err != nil {
		panic(err)
	}
	defer file.Close()
	if _, err = file.Write(append(raw, '\n')); err != nil {
		panic(err)
	}
}
func save(name string, v any) {
	raw, err := json.Marshal(v)
	if err != nil {
		panic(err)
	}
	tmp := name + "-" + rand.Text()
	if err = os.WriteFile(path(tmp), raw, 0600); err != nil {
		panic(err)
	}
	if err = os.Rename(path(tmp), path(name)); err != nil {
		panic(err)
	}
}
func load(name string, v any) bool {
	data, err := os.ReadFile(path(name))
	return err == nil && json.Unmarshal(data, v) == nil
}
func pause(ctx context.Context, name string) error {
	if !exists("hold-" + name) {
		return nil
	}
	record("hit-"+name, os.Getpid())
	for exists("hold-" + name) {
		select {
		case <-ctx.Done():
			return ctx.Err()
		case <-time.After(4 * time.Millisecond):
		}
	}
	return nil
}

type Registry struct {
	collector adapter.Collector
}

func NewRegistry() *Registry { return new(Registry) }

// Two independent test adapters behind the single I1 terminal port. The
// second is selected only for a native session on the second test host.
type Adapter struct{ first, second *testAdapter }
type testAdapter struct {
	r        *Registry
	sessions sync.Map
	active   sync.Map
}

func (a *testAdapter) enter(id c.SessionID) func() {
	if _, busy := a.active.LoadOrStore(id, true); busy {
		record("overlap", id)
	}
	return func() { a.active.Delete(id) }
}
func (a *Adapter) host(s c.Session) *testAdapter {
	if s.Host == "second-host" {
		return a.second
	}
	return a.first
}
func (a *Adapter) target(d c.Delivery) *testAdapter {
	if _, ok := a.second.sessions.Load(d.BindingID); ok {
		return a.second
	}
	return a.first
}
func (a *Adapter) Verify(ctx context.Context, id c.RequestID, b c.Binding) error {
	return a.host(b.Session).Verify(ctx, id, b)
}
func (a *Adapter) Inspect(ctx context.Context, id c.RequestID, b c.Binding) (c.SessionState, error) {
	return a.host(b.Session).Inspect(ctx, id, b)
}
func (a *Adapter) Dispatch(ctx context.Context, id c.RequestID, d c.Delivery) (c.Offered, error) {
	return a.target(d).Dispatch(ctx, id, d)
}
func (a *Adapter) Recover(ctx context.Context, id c.RequestID, d c.Delivery) (c.Observation, error) {
	return a.target(d).Recover(ctx, id, d)
}

type Option func(*Adapter)

func NewAdapter(_ Host, a adapter.Collector, r *Registry, _ ...Option) *Adapter {
	r.collector = a
	return &Adapter{&testAdapter{r: r}, &testAdapter{r: r}}
}
func (*Adapter) Close() error { return nil }
func (a *testAdapter) Verify(ctx context.Context, _ c.RequestID, b c.Binding) error {
	defer a.enter(b.Session.SessionID)()
	var native c.Session
	key := string(b.Session.SessionID)
	if !load(key+".session", &native) || native != b.Session {
		return ErrConflict
	}
	if exists(key + ".offline") {
		return ErrOffline
	}
	a.sessions.Store(b.BindingID, native)
	return nil
}
func (a *testAdapter) Inspect(ctx context.Context, _ c.RequestID, b c.Binding) (c.SessionState, error) {
	defer a.enter(b.Session.SessionID)()
	id := string(b.Session.SessionID)
	if err := pause(ctx, "inspect-"+id); err != nil {
		return c.Unknown, err
	}
	return c.Idle, nil
}

type signal struct {
	Request  c.RequestID
	Delivery c.Delivery
	Prompt   string
	Mode     string
}
type execution struct {
	TurnID  string
	Signal  signal
	Outcome c.Outcome
	Text    string
}

func (a *testAdapter) Dispatch(ctx context.Context, id c.RequestID, d c.Delivery) (c.Offered, error) {
	v, ok := a.sessions.Load(d.BindingID)
	if !ok {
		return c.Offered{}, ErrMissing
	}
	session := v.(c.Session)
	defer a.enter(session.SessionID)()
	record("adapter", session.Host)
	name := string(session.SessionID)
	if err := pause(ctx, "before-"+name); err != nil {
		return c.Offered{}, err
	}
	sent := signal{id, d, string(d.DispatchID), c.ModeDispatch}
	record(name+".offers", sent)
	save(name+".signal", sent)
	if err := pause(ctx, "offered-"+name); err != nil {
		return c.Offered{}, err
	}
	return c.Offered{DispatchID: d.DispatchID, Disposition: c.Received, PromptID: sent.Prompt}, nil
}
func (a *Adapter) Resume(context.Context, c.RequestID, c.ResumeInput) (c.Offered, error) {
	return c.Offered{}, ErrBusy
}

func (r *Registry) collect(ctx context.Context, s c.Session, d c.Delivery) error {
	name := string(s.SessionID)
	var run execution
	if !load(name+".ended", &run) || run.Signal.Delivery != d || run.Signal.Prompt != string(d.DispatchID) || run.TurnID == "" {
		return ErrConflict
	}
	evidence := c.TurnEvidence{Delivery: run.Signal.Delivery, ID: run.TurnID, Outcome: run.Outcome, PromptID: run.Signal.Prompt, Mode: run.Signal.Mode}
	receipt := c.Receipt{Delivery: d, TurnID: run.TurnID, Outcome: run.Outcome, Answer: run.Text}
	id := c.RequestID("submit-" + run.TurnID)
	record(name+".submits", id)
	if err := pause(ctx, "submit-"+name); err != nil {
		return err
	}
	err := r.collector.Submit(ctx, id, s, evidence, receipt)
	if err == nil {
		record(name+".acks", id)
	}
	return err
}

func (a *testAdapter) Recover(ctx context.Context, _ c.RequestID, d c.Delivery) (c.Observation, error) {
	obs := c.Observation{DispatchID: d.DispatchID, Observation: "unknown"}
	v, ok := a.sessions.Load(d.BindingID)
	if !ok {
		return obs, ErrMissing
	}
	s := v.(c.Session)
	defer a.enter(s.SessionID)()
	name := string(s.SessionID)
	record(name+".recovers", d.DispatchID)
	var sent signal
	// This host has a complete durable ledger, unlike finite KAP history.
	if !load(name+".signal", &sent) || sent.Delivery != d {
		obs.Observation = "not_sent"
		return obs, nil
	}
	obs.Observation = "received"
	var run execution
	if load(name+".started", &run) && run.Signal == sent {
		obs.Observation = "running"
	}
	if load(name+".ended", &run) && run.Signal == sent {
		if err := a.r.collect(ctx, s, d); err != nil {
			return obs, err
		}
		obs.Observation = "completed"
		obs.Mode = run.Signal.Mode
	}
	return obs, nil
}

// The driver chooses an existing native session and a host action, never a
// workspace, epoch, binding ID, receipt or proof. Only Bind takes a code.
type action struct {
	Session string
	Op      string
	Code    string
}
type PluginServer struct {
	Gateway  adapter.PluginGateway
	Registry *Registry
}

func ListenPlugin(addr string) (net.Listener, error) { return net.Listen("unix", addr) }
func (p *PluginServer) Serve(ctx context.Context, ln net.Listener) error {
	for {
		conn, err := ln.Accept()
		if err != nil {
			return ctx.Err()
		}
		go func() {
			defer conn.Close()
			conn.SetDeadline(time.Now().Add(20 * time.Second))
			raw, err := ipc.ReadFrame(conn, 4096)
			if err != nil {
				return
			}
			req, err := c.DecodeObject[action](raw)
			if err == nil {
				err = p.act(ctx, req)
			}
			result := "ok"
			if err != nil {
				result = err.Error()
			}
			_ = ipc.WriteFrame(conn, []byte(result), 4096)
		}()
	}
}
func (p *PluginServer) act(ctx context.Context, q action) error {
	var s c.Session
	name := q.Session
	if !filepath.IsLocal(name) || filepath.Base(name) != name || !load(name+".session", &s) || string(s.SessionID) != name {
		return ErrMissing
	}
	if q.Op == "bind" {
		b, err := p.Gateway.Bind(ctx, c.RequestID(rand.Text()), s, c.BindInput{Session: s, Code: q.Code})
		if err != nil {
			return err
		}
		save(name+".binding", b)
		return nil
	}
	var sent signal
	var b c.Binding
	if !load(name+".signal", &sent) || !load(name+".binding", &b) || b.Session != s || b.BindingID != sent.Delivery.BindingID {
		return ErrMissing
	}
	switch q.Op {
	case "accept":
		// Deliberately overlap equal business IDs in opposite directions.
		res, err := p.Gateway.Accept(ctx, sent.Request, s, sent.Delivery)
		if err != nil {
			return err
		}
		if err = c.CheckAcceptance(sent.Delivery, false, res); err != nil {
			return err
		}
		if res.Material.Body != "material-I2-private" {
			return ErrConflict
		}
		if exists(name + ".started") {
			return ErrConflict
		}
		run := execution{TurnID: rand.Text(), Signal: sent}
		record(name+".starts", run.TurnID)
		save(name+".started", run)
	case "finish":
		var run execution
		if !load(name+".started", &run) || run.Signal != sent {
			return ErrMissing
		}
		run.Text = "  I2-original-private\n\n"
		run.Outcome = c.Replied
		save(name+".ended", run)
		return p.Registry.collect(ctx, s, sent.Delivery)
	case "blocked":
		return p.Registry.collector.Report(ctx, c.RequestID(rand.Text()), s, c.Event{Delivery: sent.Delivery, Kind: c.CollectionBlocked})
	default:
		return ErrConflict
	}
	return nil
}
