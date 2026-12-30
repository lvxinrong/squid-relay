package fixtures_test

import (
	"context"
	"testing"

	c "github.com/lvxinrong/squid-relay/internal/contract"
	"github.com/lvxinrong/squid-relay/internal/core"
	"github.com/lvxinrong/squid-relay/internal/relaytest"
	f "github.com/lvxinrong/squid-relay/tests/rl107/fixtures"
)

// Verify callback arguments and failure propagation without implementing a
// supervisor or a second epoch allocator.
type linkProbe struct{ attached, detached uint64 }

func (p *linkProbe) Attach(ctx context.Context, epoch uint64, a core.TerminalAdapter) error {
	p.attached = epoch
	return c.Failure(c.Unavailable)
}
func (p *linkProbe) Detach(ctx context.Context, epoch uint64) error {
	p.detached = epoch
	return ctx.Err()
}

func TestFailedAttachCleanup(t *testing.T) {
	p := new(linkProbe)
	var receiver f.Link = p
	link, cancel := context.WithCancel(t.Context())
	defer cancel()
	const epoch = 7
	err := receiver.Attach(link, epoch, relaytest.Terminal{})
	fault(t, err, c.Unavailable)
	cancel()
	if err := receiver.Detach(t.Context(), epoch); err != nil || p.attached != epoch || p.detached != epoch {
		t.Fatal(p, err)
	}
}

func TestManagerBoundary(t *testing.T) {
	// Trusted synthetic workspace selection and explicit user command. No bearer
	// exists at registration time. Registration is not a business MCP method.
	const project = "/fixture/manager"
	register := func(_ context.Context, id c.RequestID, actual string) (c.WorkspaceID, error) {
		if id == "" || actual != project {
			return "", c.Failure(c.Forbidden)
		}
		return "A", nil
	}
	ws, err := register(t.Context(), "Q1", project)
	if err != nil || ws != "A" {
		t.Fatal(ws, err)
	}
	if _, err := register(t.Context(), "Q1", "/fixture/other"); err == nil {
		t.Fatal("wrong project")
	}
	for _, role := range []c.Caller{c.Manager, c.Plugin, c.Adapter, c.Core} {
		for _, method := range []c.Method{"manager.register", "user.register", "user.force"} {
			if role.Allows(method) {
				t.Fatalf("%d admitted %s", role, method)
			}
		}
	}
	tokens := f.Credentials{"fixture-A": ws, "fixture-B": "B"}
	// An authenticated Manager may still target a foreign resource. Only Core
	// can establish resource ownership. This fixture's D1 belongs to A.
	raw, err := c.EncodeRequest("Q2", "dispatch.get", c.DispatchRef{DispatchID: "D1"})
	if err != nil {
		t.Fatal(err)
	}
	read := func(token string) error {
		actual, err := tokens.Verify(t.Context(), token)
		if err != nil {
			return err
		}
		if _, err = c.DecodeRequest(c.Manager, raw); err != nil {
			return err
		}
		if actual != "A" {
			return c.Failure(c.Forbidden)
		}
		return nil
	}
	if err = read("fixture-A"); err != nil {
		t.Fatal(err)
	}
	for _, token := range []string{"", "invalid", "fixture-B"} {
		fault(t, read(token), c.Forbidden)
	}
	_, err = c.DecodeRequest(c.Manager, []byte(`{"request_id":"Q2","method":"dispatch.get","payload":{"dispatch_id":"D1","workspace_id":"A"}}`))
	fault(t, err, c.InvalidRequest)
}

func TestWorkerOnlySink(t *testing.T) {
	var attempts int
	var sink interface {
		Notify(context.Context, c.WorkspaceID, c.WorkerID) error
	} = f.NotifyFunc(
		func(_ context.Context, w c.WorkspaceID, id c.WorkerID) error {
			if w != "A" || id != "worker-1" {
				t.Fatal(w, id)
			}
			attempts++
			if attempts == 1 {
				return c.Failure(c.Unavailable)
			}
			return nil
		})
	fault(t, sink.Notify(t.Context(), "A", "worker-1"), c.Unavailable)
	// Explicit calls remain observable. Suppression belongs only to Core.
	for range 2 {
		if err := sink.Notify(t.Context(), "A", "worker-1"); err != nil {
			t.Fatal(err)
		}
	}
	if attempts != 3 {
		t.Fatal(attempts)
	}
	// An exception is a worker fact, not a request to display a banner.
	for _, tc := range []struct {
		kind c.EventKind
		role c.Caller
	}{
		{c.AcceptBlocked, c.Plugin}, {c.InjectionBlocked, c.Plugin},
		{c.AwaitingApproval, c.Adapter}, {c.HostOffline, c.Adapter}, {c.CollectionBlocked, c.Adapter},
	} {
		raw, err := c.EncodeRequest("Q", c.Report, c.Event{Delivery: c.Delivery{BindingID: "B1", DispatchID: "D1"}, Kind: tc.kind})
		if err != nil {
			t.Fatal(err)
		}
		for _, role := range []c.Caller{c.Plugin, c.Adapter} {
			_, err = c.DecodeRequest(role, raw)
			if role != tc.role {
				fault(t, err, c.Forbidden)
			} else if err != nil {
				t.Fatal(err)
			}
		}
	}
	for _, kind := range []c.EventKind{"accept_timeout", "review_pending", "ERROR", "INTERRUPTED"} {
		raw, err := c.EncodeRequest("Q", c.Report, c.Event{Delivery: c.Delivery{BindingID: "B1", DispatchID: "D1"}, Kind: kind})
		if err != nil {
			t.Fatal(err)
		}
		for _, role := range []c.Caller{c.Plugin, c.Adapter} {
			_, err = c.DecodeRequest(role, raw)
			fault(t, err, c.InvalidRequest)
		}
	}
}
