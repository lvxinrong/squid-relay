package fixtures_test

import (
	"context"
	"testing"

	"github.com/lvxinrong/squid-relay/internal/adapter"
	c "github.com/lvxinrong/squid-relay/internal/contract"
	f "github.com/lvxinrong/squid-relay/tests/rl107/fixtures"
)

func TestPluginBoundary(t *testing.T) {
	const old = `{"request_id":"A","method":"accept","payload":{"binding_id":"B1","dispatch_id":"D1"}}`
	const host = `{"terminal_type":"kimi-code","host_id":"H1","project":"/fixture/worker","session_id":"S1"}`
	// The old frame is still a valid *inner* request. The plugin ingress must
	// reject it before decoding a business method.
	if _, err := c.DecodeRequest(c.Plugin, []byte(old)); err != nil {
		t.Fatal(err)
	}
	outer := `{"session":` + host + `,"request":` + old + `}`
	for _, bad := range []string{old, `{"session":` + host + `,"request":` + old + `,"workspace_id":"A"}`} {
		_, err := c.DecodeObject[f.PluginFrame]([]byte(bad))
		fault(t, err, c.InvalidRequest)
	}
	frame, err := c.DecodeObject[f.PluginFrame]([]byte(outer))
	if err != nil || frame.Session != f.Session() {
		t.Fatal(frame, err)
	}
	q, err := c.DecodeRequest(c.Plugin, frame.Request)
	if err != nil || q.Method != c.Accept {
		t.Fatal(q, err)
	}
	missing, err := c.DecodeObject[f.PluginFrame]([]byte(`{"request":` + old + `}`))
	if err != nil || missing.Session != (c.Session{}) {
		t.Fatal(missing, err)
	}
	// Absent fields decode to zero. Presence and ownership need explicit checks.
	var gateway adapter.PluginGateway = plugin{}
	d := c.Delivery{BindingID: "B1", DispatchID: "D1"}
	bound, err := gateway.Bind(t.Context(), "B", frame.Session, c.BindInput{Session: frame.Session, Code: "fixture"})
	if err != nil || bound.BindingID != d.BindingID || bound.Session != frame.Session {
		t.Fatal(bound, err)
	}
	accepted, err := gateway.Accept(t.Context(), q.ID, frame.Session, d)
	if err != nil {
		t.Fatal(err)
	}
	if err = c.CheckAcceptance(d, false, accepted); err != nil {
		t.Fatal(err)
	}
	_, err = gateway.Accept(t.Context(), q.ID, missing.Session, d)
	fault(t, err, c.InvalidRequest)
	other := frame.Session
	other.SessionID = "S2"
	_, err = gateway.Accept(t.Context(), q.ID, other, d)
	fault(t, err, c.Forbidden)
	_, err = gateway.Bind(t.Context(), "B", other, c.BindInput{Session: frame.Session, Code: "fixture"})
	fault(t, err, c.Forbidden)
	raw, err := c.EncodeRequest("U", c.Submit, f.Submission())
	if err != nil {
		t.Fatal(err)
	}
	_, err = c.DecodeRequest(c.Plugin, raw)
	fault(t, err, c.Forbidden)
}

// Minimal caller fixtures pin the signatures. They do not grant real access.
type plugin struct{}

func (plugin) Bind(_ context.Context, _ c.RequestID, s c.Session, in c.BindInput) (c.Binding, error) {
	if s != in.Session || s != f.Session() || in.Code != "fixture" {
		return c.Binding{}, c.Failure(c.Forbidden)
	}
	return c.Binding{BindingID: "B1", Session: s}, nil
}
func (plugin) Accept(_ context.Context, _ c.RequestID, s c.Session, d c.Delivery) (c.Accepted, error) {
	if s.Terminal == "" || s.Host == "" || s.Project == "" || s.SessionID == "" {
		return c.Accepted{}, c.Failure(c.InvalidRequest)
	}
	if s != f.Session() || d.BindingID != "B1" || d.DispatchID != "D1" {
		return c.Accepted{}, c.Failure(c.Forbidden)
	}
	return c.Accepted{Delivery: d, Material: &c.Material{Revision: c.Revision{TaskID: "task", RoundID: "round", Version: "v"}, Body: "fixture"}}, nil
}
func (plugin) Read(context.Context, c.RequestID, c.Session, c.ReadInput) (c.Material, error) {
	return c.Material{}, c.Failure(c.Unavailable)
}
func (plugin) Report(context.Context, c.RequestID, c.Session, c.Event) error {
	return c.Failure(c.Unavailable)
}

type collector struct{}

func (collector) Report(context.Context, c.RequestID, c.Session, c.Event) error {
	return c.Failure(c.Unavailable)
}
func (collector) Submit(_ context.Context, _ c.RequestID, s c.Session, turn c.TurnEvidence, r c.Receipt) error {
	if err := c.CheckTurnEvidence(turn); err != nil {
		return err
	}
	// Synthetic persisted record: B1/D2, Previous D1, prompt not yet stored.
	if s != f.Session() || turn.Delivery != (c.Delivery{BindingID: "B1", DispatchID: "D2"}) ||
		turn.Mode != c.ModeResume || turn.PromptID != "D2" || r.Delivery != turn.Delivery ||
		turn.ID != r.TurnID || turn.Outcome != r.Outcome {
		return c.Failure(c.Forbidden)
	}
	return nil
}

func TestSubmitBoundary(t *testing.T) {
	var sink adapter.Collector = collector{}
	receipt := f.Submission()
	submit := func(v c.TurnEvidence) error { return sink.Submit(t.Context(), "U", f.Session(), v, receipt) }
	if err := submit(f.HostTurn()); err != nil {
		t.Fatal(err)
	}
	fault(t, submit(c.TurnEvidence{}), c.InvalidRequest)
	foreign := f.Session()
	foreign.SessionID = "S2"
	fault(t, sink.Submit(t.Context(), "U", foreign, f.HostTurn(), receipt), c.Forbidden)
	for _, mutate := range []func(*c.TurnEvidence){
		func(v *c.TurnEvidence) { v.Mode = c.ModeDispatch },
		func(v *c.TurnEvidence) { v.PromptID = "" },
		func(v *c.TurnEvidence) { v.PromptID = "D1" },
		func(v *c.TurnEvidence) { v.ID = "T1" },
		func(v *c.TurnEvidence) { v.BindingID = "B2" },
		func(v *c.TurnEvidence) { v.DispatchID = "D1" },
		func(v *c.TurnEvidence) { v.Outcome = c.Interrupted },
	} {
		v := f.HostTurn()
		mutate(&v)
		fault(t, submit(v), c.Forbidden)
	}
}
