package main

import (
	"context"
	"fmt"
	"log/slog"
	"os"
	"path/filepath"
	"sync"
	"sync/atomic"
	"testing"
	"time"

	"github.com/lvxinrong/squid-relay/internal/adapter"
	"github.com/lvxinrong/squid-relay/internal/adapter/kimi"
	c "github.com/lvxinrong/squid-relay/internal/contract"
	"github.com/lvxinrong/squid-relay/internal/relaytest"
	"github.com/lvxinrong/squid-relay/internal/supervisor"
	f "github.com/lvxinrong/squid-relay/tests/rl107/fixtures"
)

func TestI1Route(t *testing.T) {
	ctx, cancel := context.WithTimeout(t.Context(), 5*time.Second)
	defer cancel()
	e := new(probeEngine)
	var cfg supervisor.ParentConfig
	wireParent(&cfg, e)
	var calls atomic.Int32
	// Each method must reach both endpoints before either one returns.
	arrived := make(chan struct{}, 2)
	proceed := make(chan struct{})
	entry := func(name string) registration {
		return registration{name, func(adapter.PluginGateway, adapter.Collector) (*terminal, error) {
			return stubTerminal(relaytest.Terminal{Handle: func(ctx context.Context, q c.Request) ([]byte, error) {
				calls.Add(1)
				var b c.Binding
				var out any
				switch q.Method {
				case c.Verify, c.Inspect:
					b, _ = c.DecodeObject[c.Binding](q.Payload)
					out = c.Inspection{State: c.Idle}
					if q.Method == c.Verify {
						out = struct{}{}
					}
				case c.Dispatch, c.Resume, c.Recover:
					d, _ := c.DecodeObject[c.TargetResume](q.Payload)
					b = d.Binding
					if d.DispatchID != c.DispatchID(name+"-D") || (q.Method == c.Resume && d.Previous != c.DispatchID(name+"-old")) {
						return nil, c.Failure(c.Conflict)
					}
					out = c.Offered{DispatchID: d.DispatchID, Disposition: c.Received, PromptID: name}
					if q.Method == c.Recover {
						out = c.Observation{DispatchID: d.DispatchID, Observation: "running"}
					}
				}
				s := f.Session()
				s.Terminal = name
				if b.Session != s || b.BindingID != c.BindingID(name+"-B") || q.ID != c.RequestID(name+string(q.Method)) {
					return nil, c.Failure(c.Forbidden)
				}
				select {
				case arrived <- struct{}{}:
				case <-ctx.Done():
					return nil, ctx.Err()
				}
				select {
				case <-proceed:
				case <-ctx.Done():
					return nil, ctx.Err()
				}
				return c.EncodeResult(q.ID, out)
			}}), nil
		}}
	}
	pairSet(t, cfg, 42, entry(kimi.TerminalType), entry("test"))
	a := e.terminal
	for _, m := range []c.Method{c.Verify, c.Inspect, c.Dispatch, c.Recover, c.Resume} {
		errors := make(chan error, 2)
		for _, name := range []string{kimi.TerminalType, "test"} {
			go func() {
				s := f.Session()
				s.Terminal = name
				b := c.Binding{BindingID: c.BindingID(name + "-B"), Session: s}
				d := c.Target{Binding: b, Delivery: c.Delivery{BindingID: b.BindingID, DispatchID: c.DispatchID(name + "-D")}}
				id := c.RequestID(name + string(m))
				var err error
				switch m {
				case c.Verify:
					err = a.Verify(ctx, id, b)
				case c.Inspect:
					var v c.SessionState
					v, err = a.Inspect(ctx, id, b)
					if err == nil && v != c.Idle {
						err = fmt.Errorf("state %s", v)
					}
				case c.Dispatch, c.Resume:
					var v c.Offered
					if m == c.Dispatch {
						v, err = a.Dispatch(ctx, id, d)
					} else {
						v, err = a.Resume(ctx, id, c.TargetResume{Target: d, Previous: c.DispatchID(name + "-old")})
					}
					if err == nil && (v.PromptID != name || v.DispatchID != d.DispatchID) {
						err = fmt.Errorf("offer %v", v)
					}
				case c.Recover:
					var v c.Observation
					v, err = a.Recover(ctx, id, d)
					if err == nil && (v.DispatchID != d.DispatchID || v.Observation != "running") {
						err = fmt.Errorf("observation %v", v)
					}
				}
				errors <- err
			}()
		}
		for range 2 {
			select {
			case <-arrived:
			case err := <-errors:
				t.Fatal(m, err)
			case <-ctx.Done():
				t.Fatal("serialized terminals", m)
			}
		}
		for range 2 {
			proceed <- struct{}{}
		}
		for range 2 {
			if err := <-errors; err != nil {
				t.Fatal(m, err)
			}
		}
	}
	b := c.Binding{BindingID: "B", Session: f.Session()}
	bad := c.Target{Binding: b, Delivery: c.Delivery{BindingID: "other", DispatchID: "D"}}
	_, err := a.Dispatch(ctx, "bad", bad)
	wantFault(t, err, c.InvalidRequest)
	_, err = a.Recover(ctx, "bad", bad)
	wantFault(t, err, c.InvalidRequest)
	_, err = a.Resume(ctx, "bad", c.TargetResume{Target: bad, Previous: "old"})
	wantFault(t, err, c.InvalidRequest)
	b.Session.Terminal = "unknown"
	wantFault(t, a.Verify(ctx, "bad", b), c.Forbidden)
	if calls.Load() != 10 {
		t.Fatal(calls.Load())
	}
}

func TestI1ScopedIngress(t *testing.T) {
	// A nil connection would panic if a foreign request reached the transport.
	g := pluginGateway{ingress{nil, "test"}}
	a := collector{ingress{nil, "test"}}
	s := f.Session()
	d := f.Submission().Delivery
	ctx := t.Context()
	_, err := g.Bind(ctx, "B", s, c.BindInput{Session: s, Code: "code"})
	wantFault(t, err, c.Forbidden)
	_, err = g.Accept(ctx, "A", s, d)
	wantFault(t, err, c.Forbidden)
	_, err = g.Read(ctx, "R", s, c.ReadInput{Delivery: d})
	wantFault(t, err, c.Forbidden)
	wantFault(t, g.Report(ctx, "E", s, c.Event{Delivery: d, Kind: c.InjectionBlocked}), c.Forbidden)
	wantFault(t, a.Report(ctx, "E", s, c.Event{Delivery: d, Kind: c.CollectionBlocked}), c.Forbidden)
	wantFault(t, a.Submit(ctx, "S", s, f.HostTurn(), f.Submission()), c.Forbidden)
}

func TestI1IndependentStartup(t *testing.T) {
	ctx, cancel := context.WithTimeout(t.Context(), 4*time.Second)
	defer cancel()
	log := slog.New(slog.DiscardHandler)
	var opens, closed atomic.Int32
	started, release := make(chan struct{}), make(chan struct{})
	slow := registration{"slow", func(adapter.PluginGateway, adapter.Collector) (*terminal, error) {
		if opens.Add(1) == 1 {
			close(started)
		}
		select {
		case <-release:
		case <-ctx.Done():
			return nil, ctx.Err()
		}
		a := stubTerminal(new(terminalStub))
		a.close = func(context.Context) error { closed.Add(1); return nil }
		return a, nil
	}}
	fast := registration{"fast", func(adapter.PluginGateway, adapter.Collector) (*terminal, error) {
		return stubTerminal(new(terminalStub)), nil
	}}
	_, err := newTerminals(ctx, nil, log, slow, slow)
	wantFault(t, err, c.Conflict)
	set, err := newTerminals(ctx, nil, log, slow, fast)
	if err != nil {
		t.Fatal(err)
	}
	var wg sync.WaitGroup
	for range 32 {
		wg.Go(func() {
			_, done, err := set.acquire(ctx, "slow")
			if err != nil {
				t.Error(err)
				return
			}
			done()
		})
	}
	select {
	case <-started:
	case <-ctx.Done():
		t.Fatal(ctx.Err())
	}
	_, done, err := set.acquire(ctx, "fast")
	if err != nil {
		t.Fatal(err)
	}
	done()
	close(release)
	wg.Wait()
	cancel()
	set.wait()
	if opens.Load() != 1 || closed.Load() != 1 {
		t.Fatal(opens.Load(), closed.Load())
	}
	_, _, err = set.acquire(t.Context(), "slow")
	wantFault(t, err, c.Unavailable)
}
func TestI1Settings(t *testing.T) {
	root := t.TempDir()
	load := func(body string) (settings, error) {
		if err := os.WriteFile(filepath.Join(root, "config.toml"), []byte(body), 0600); err != nil {
			t.Fatal(err)
		}
		return loadSettings(root)
	}
	for _, body := range []string{"[kimi]\nhost_id=42", "[kimi]\nhost_id='H'", "[kimi]\nruntime_root='p'\nhost_id='H'", "[kimi]\noops=true", "kimi=false"} {
		cfg, err := load(body)
		if err != nil {
			t.Fatal("global rejection", body, err)
		}
		if _, err = kimiSettings(cfg.Kimi); err == nil {
			t.Fatal("terminal accepted", body)
		}
	}
	for _, body := range []string{"[kimi", "[mcp]\nport=0", "typo=true"} {
		if _, err := load(body); err == nil {
			t.Fatal("global accepted", body)
		}
	}
}
