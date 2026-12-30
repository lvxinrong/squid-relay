// Copied into the isolated test build only. No production registration.
package main

import (
	"context"
	"crypto/rand"
	"encoding/json/v2"
	"net"
	"os"
	"path/filepath"
	"time"

	"github.com/lvxinrong/squid-relay/internal/adapter"
	"github.com/lvxinrong/squid-relay/internal/adapter/kimi"
	c "github.com/lvxinrong/squid-relay/internal/contract"
	"github.com/lvxinrong/squid-relay/internal/ipc"
)

func serveUntilFault(ctx context.Context, ln net.Listener, plugin kimi.PluginServer) error {
	marker("kimi-listens", os.Getpid())
	done := make(chan struct{})
	defer close(done)
	go func() {
		ticker := time.NewTicker(10 * time.Millisecond)
		defer ticker.Stop()
		for {
			select {
			case <-done:
				return
			case <-ticker.C:
				if os.Remove(fixtureFile("stop-kimi")) == nil {
					ln.Close()
					return
				}
			}
		}
	}()
	return plugin.Serve(ctx, ln)
}

type second struct {
	g    adapter.PluginGateway
	sink adapter.Collector
}

func testRegistration(root string) registration {
	return registration{"test", func(g adapter.PluginGateway, sink adapter.Collector) (*terminal, error) {
		path := filepath.Join(root, "run", "test.sock")
		if err := clearStaleSocket(path); err != nil {
			return nil, err
		}
		ln, err := net.Listen("unix", path)
		if err != nil {
			return nil, err
		}
		a := second{g, sink}
		return &terminal{TerminalAdapter: a, serve: func(ctx context.Context) error {
			stop := context.AfterFunc(ctx, func() { ln.Close() })
			defer stop()
			for {
				conn, err := ln.Accept()
				if err != nil {
					return err
				}
				conn.SetDeadline(time.Now().Add(4 * time.Second))
				a.bind(ctx, conn)
				conn.Close()
			}
		}, close: func(context.Context) error { ln.Close(); return nil }}, nil
	}}
}

func (a second) bind(ctx context.Context, conn net.Conn) {
	data, err := ipc.ReadFrame(conn, 4096)
	if err != nil {
		return
	}
	in, err := c.DecodeObject[c.BindInput](data)
	if err != nil {
		return
	}
	b, err := a.g.Bind(ctx, c.RequestID(rand.Text()), in.Session, in)
	if err != nil {
		return
	}
	ipc.WriteFrame(conn, []byte(b.BindingID), 4096)
}
func (a second) Verify(_ context.Context, _ c.RequestID, b c.Binding) error {
	if b.Session.Terminal != "test" || b.Session.Host != "fixture" {
		return c.Failure(c.Forbidden)
	}
	return nil
}
func (a second) Inspect(ctx context.Context, id c.RequestID, b c.Binding) (c.SessionState, error) {
	return c.Idle, a.Verify(ctx, id, b)
}

// The simulated host stores its accepted turn separately from Core. Only
// Dispatch and explicit Resume create turns. Recovery reads the original.
type testTurn struct {
	Target     c.Target
	Turn, Mode string
	Outcome    c.Outcome
}

func (a second) Dispatch(ctx context.Context, id c.RequestID, d c.Target) (c.Offered, error) {
	return a.offer(ctx, id, d, false)
}
func (a second) Resume(ctx context.Context, id c.RequestID, r c.TargetResume) (c.Offered, error) {
	old, err := readTurn()
	if err != nil || old.Target.Binding != r.Binding || old.Target.DispatchID != r.Previous || old.Outcome != c.Interrupted {
		return c.Offered{}, c.Failure(c.Conflict)
	}
	return a.offer(ctx, id, r.Target, true)
}
func (a second) offer(ctx context.Context, id c.RequestID, d c.Target, resume bool) (c.Offered, error) {
	marker("second-offers", d.DispatchID)
	accepted, err := a.g.Accept(ctx, id, d.Binding.Session, d.Delivery)
	if err != nil {
		return c.Offered{}, err
	}
	if accepted.Resume != resume || resume && accepted.Material != nil || !resume && (accepted.Material == nil || accepted.Material.Body != "second-body") {
		return c.Offered{}, c.Failure(c.Conflict)
	}
	turn := testTurn{d, rand.Text(), c.ModeDispatch, c.Replied}
	if resume {
		turn.Mode = c.ModeResume
	} else if armed("interrupt") {
		turn.Outcome = c.Interrupted
	}
	body, err := json.Marshal(turn)
	if err != nil {
		return c.Offered{}, err
	}
	if err = os.WriteFile(fixtureFile("second-turn"), body, 0600); err != nil {
		return c.Offered{}, err
	}
	marker("second-starts", turn.Turn)
	if !armed("second") {
		if _, err = a.submit(ctx, d); err != nil {
			return c.Offered{}, err
		}
	}
	return c.Offered{DispatchID: d.DispatchID, PromptID: string(d.DispatchID), Disposition: c.Received}, nil
}
func readTurn() (testTurn, error) {
	raw, err := os.ReadFile(fixtureFile("second-turn"))
	if err != nil {
		return testTurn{}, err
	}
	return c.DecodeObject[testTurn](raw)
}
func (a second) submit(ctx context.Context, d c.Target) (c.Observation, error) {
	turn, err := readTurn()
	if err != nil || turn.Target != d {
		return c.Observation{}, c.Failure(c.Conflict)
	}
	t := c.TurnEvidence{Delivery: d.Delivery, ID: turn.Turn, Outcome: turn.Outcome, PromptID: string(d.DispatchID), Mode: turn.Mode}
	r := c.Receipt{Delivery: d.Delivery, TurnID: t.ID, Outcome: t.Outcome, Answer: "second-answer"}
	obs := c.Observation{DispatchID: d.DispatchID, Observation: "completed", Mode: turn.Mode}
	if turn.Outcome == c.Interrupted {
		obs.Observation = "stopped"
		r.Answer = ""
		r.Evidence = "fixture interrupted"
	}
	return obs, a.sink.Submit(ctx, c.RequestID("second-"+t.ID), d.Binding.Session, t, r)
}
func (a second) Recover(ctx context.Context, _ c.RequestID, d c.Target) (c.Observation, error) {
	marker("second-recovers", d.DispatchID)
	return a.submit(ctx, d)
}
