package relaytest_test

import (
	"context"
	"errors"
	"fmt"
	"testing"

	c "github.com/lvxinrong/squid-relay/internal/contract"
	"github.com/lvxinrong/squid-relay/internal/core"
	"github.com/lvxinrong/squid-relay/internal/relaytest"
)

var _ core.TerminalAdapter = relaytest.Terminal{}

func sampleTarget() c.Target {
	return c.Target{Binding: c.Binding{BindingID: "B1", Session: c.Session{Terminal: "test", Host: "H", Project: "/p", SessionID: "S"}}, Delivery: c.Delivery{BindingID: "B1", DispatchID: "D1"}}
}
func ExampleTerminal() {
	terminal := relaytest.Terminal{Handle: func(ctx context.Context, r c.Request) ([]byte, error) {
		if r.Method != c.Recover {
			return c.EncodeFailure(r.ID, c.Forbidden)
		}
		return c.EncodeResult(r.ID, c.Observation{DispatchID: "D1", Observation: "running"})
	}}
	result, err := terminal.Recover(context.Background(), "Q7", sampleTarget())
	fmt.Println(result.DispatchID, result.Observation, err)
	// Output: D1 running <nil>
}

func TestLostResponseDoesNotRedispatch(t *testing.T) {
	var methods []c.Method
	terminal := relaytest.Terminal{Handle: func(ctx context.Context, r c.Request) ([]byte, error) {
		methods = append(methods, r.Method)
		switch r.Method {
		case c.Dispatch:
			return nil, context.DeadlineExceeded
		case c.Recover:
			return c.EncodeResult(r.ID, c.Observation{DispatchID: "D1", Observation: "running"})
		default:
			return nil, errors.New("unexpected operation")
		}
	}}
	d := sampleTarget()
	if _, err := terminal.Dispatch(t.Context(), "Q6", d); !errors.Is(err, context.DeadlineExceeded) {
		t.Fatal(err)
	}
	got, err := terminal.Recover(t.Context(), "Q7", d)
	if err != nil || got.DispatchID != d.DispatchID || got.Observation != "running" || fmt.Sprint(methods) != "[dispatch recover]" {
		t.Fatal(got, err, methods)
	}
}

func TestCancelledOrForbiddenDoesNotReachPeer(t *testing.T) {
	p := relaytest.Peer{Caller: c.Plugin, Handle: func(context.Context, c.Request) ([]byte, error) { t.Fatal("called peer"); return nil, nil }}
	ctx, cancel := context.WithCancel(t.Context())
	cancel()
	if _, err := p.Exchange(ctx, nil); !errors.Is(err, context.Canceled) {
		t.Fatal(err)
	}
	body, err := c.EncodeRequest("Q1", c.Submit, struct{}{})
	if err != nil {
		t.Fatal(err)
	}
	if _, err = p.Exchange(t.Context(), body); err == nil {
		t.Fatal("allowed plugin submit")
	}
}
