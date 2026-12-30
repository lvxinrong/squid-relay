package fixtures_test

import (
	"context"
	"encoding/json/jsontext"
	"encoding/json/v2"
	"errors"
	"os"
	"testing"

	c "github.com/lvxinrong/squid-relay/internal/contract"
	"github.com/lvxinrong/squid-relay/internal/core"
	"github.com/lvxinrong/squid-relay/internal/relaytest"
	f "github.com/lvxinrong/squid-relay/tests/rl107/fixtures"
)

func fault(t *testing.T, err error, want c.Code) {
	t.Helper()
	var v *c.Fault
	if !errors.As(err, &v) || v.Code != want {
		t.Fatalf("got %v, want %s", err, want)
	}
}

// Exercise the actual five-method consumer interface through the existing
// memory peer. A sample is a single exchange, never an automatic retry.
func TestTerminalVectors(t *testing.T) {
	data, err := os.ReadFile("terminal.json")
	if err != nil {
		t.Fatal(err)
	}
	var samples []struct {
		Request jsontext.Value `json:"request"`
		Success jsontext.Value `json:"success"`
		Failure jsontext.Value `json:"failure"`
	}
	if err = json.Unmarshal(data, &samples, json.RejectUnknownMembers(true)); err != nil {
		t.Fatal(err)
	}
	failures := map[c.Method]c.Code{c.Verify: c.Forbidden, c.Inspect: c.Unavailable, c.Dispatch: c.OutcomeUnknown, c.Recover: c.Conflict, c.Resume: c.WorkerBusy}
	for _, sample := range samples {
		q, err := c.DecodeRequest(c.Core, sample.Request)
		if err != nil || failures[q.Method] == "" {
			t.Fatal(q, err)
		}
		want := failures[q.Method]
		delete(failures, q.Method)
		for _, role := range []c.Caller{c.Plugin, c.Adapter, c.Manager} {
			_, err := c.DecodeRequest(role, sample.Request)
			fault(t, err, c.Forbidden)
		}
		t.Run(string(q.Method), func(t *testing.T) {
			for _, fail := range []bool{false, true} {
				calls := 0
				terminal := relaytest.Terminal{Handle: func(_ context.Context, got c.Request) ([]byte, error) {
					calls++
					if got.ID != q.ID || got.Method != q.Method || string(got.Payload) != string(q.Payload) {
						t.Fatalf("wrong request: %+v", got)
					}
					if fail {
						return sample.Failure, nil
					}
					return sample.Success, nil
				}}
				err := invoke(t, terminal, q)
				if fail {
					fault(t, err, want)
				} else if err != nil {
					t.Fatal(err)
				}
				if calls != 1 {
					t.Fatal("call count", calls)
				}
			}
		})
	}
	if len(failures) != 0 {
		t.Fatal("missing samples", failures)
	}
}

func invoke(t *testing.T, a core.TerminalAdapter, q c.Request) error {
	t.Helper()
	ctx := t.Context()
	b := c.Binding{BindingID: "B1", Session: f.Session()}
	d := c.Target{Binding: b, Delivery: c.Delivery{BindingID: "B1", DispatchID: "D1"}}
	var offer c.Offered
	var err error
	switch q.Method {
	case c.Verify:
		return a.Verify(ctx, q.ID, b)
	case c.Inspect:
		state, err := a.Inspect(ctx, q.ID, b)
		if err == nil && state != c.Idle {
			t.Fatal(state)
		}
		return err
	case c.Dispatch:
		offer, err = a.Dispatch(ctx, q.ID, d)
	case c.Resume:
		d.DispatchID = "D2"
		offer, err = a.Resume(ctx, q.ID, c.TargetResume{Target: d, Previous: "D1"})
	case c.Recover:
		d.DispatchID = "D2"
		o, err := a.Recover(ctx, q.ID, d)
		if err != nil {
			return err
		}
		if o.Observation != "completed" {
			t.Fatal(o)
		}
		return c.CheckObservation(d.DispatchID, c.ModeResume, o)
	default:
		t.Fatal(q.Method)
	}
	if err == nil && (offer.DispatchID != d.DispatchID || offer.Disposition != c.Received || offer.PromptID != string(d.DispatchID)) {
		t.Fatal(offer)
	}
	return err
}
