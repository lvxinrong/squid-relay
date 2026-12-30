package kimi

import (
	"context"
	"errors"
	"sync"
	"testing"
	"time"

	c "github.com/lvxinrong/squid-relay/internal/contract"
)

type fakeHost struct {
	mu          sync.Mutex
	inspect     c.SessionState
	offerState  c.SessionState
	offerErr    error
	offers      int
	queued      int
	interrupted int
	signals     []string
	turns       []Turn
}

func (h *fakeHost) Verify(context.Context, c.Session) error { return nil }
func (h *fakeHost) Inspect(context.Context, c.Session) (c.SessionState, error) {
	h.mu.Lock()
	defer h.mu.Unlock()
	return h.inspect, nil
}
func (h *fakeHost) Offer(_ context.Context, _ c.Session, offer Offer) (c.Offered, error) {
	h.mu.Lock()
	defer h.mu.Unlock()
	h.offers++
	if h.offerState != c.Idle {
		return c.Offered{DispatchID: offer.Delivery.DispatchID, Disposition: c.Rejected}, ErrBusy
	}
	h.signals = append(h.signals, offer.Signal)
	if h.offerErr != nil {
		return c.Offered{DispatchID: offer.Delivery.DispatchID, Disposition: c.Uncertain}, h.offerErr
	}
	return c.Offered{DispatchID: offer.Delivery.DispatchID, Disposition: c.Received, PromptID: string(offer.Delivery.DispatchID)}, nil
}
func (h *fakeHost) Turns(context.Context, c.Session) ([]Turn, error) {
	h.mu.Lock()
	defer h.mu.Unlock()
	return append([]Turn(nil), h.turns...), nil
}
func (h *fakeHost) counts() (int, int, int) {
	h.mu.Lock()
	defer h.mu.Unlock()
	return h.offers, h.queued, h.interrupted
}

type fakeCollector struct {
	mu                    sync.Mutex
	receipts              []c.Receipt
	evidence              []c.TurnEvidence
	sessions              []c.Session
	eventSessions         []c.Session
	ids                   []c.RequestID
	events                []c.Event
	eventIDs              []c.RequestID
	submitErr             error
	reportErr             error
	reportAcceptedOnError bool
	reportAccepted        []bool
	ready                 chan struct{}
}

func (f *fakeCollector) Submit(_ context.Context, id c.RequestID, session c.Session, evidence c.TurnEvidence, receipt c.Receipt) error {
	f.mu.Lock()
	f.receipts = append(f.receipts, receipt)
	f.evidence = append(f.evidence, evidence)
	f.sessions = append(f.sessions, session)
	f.ids = append(f.ids, id)
	err := f.submitErr
	f.mu.Unlock()
	if f.ready != nil {
		select {
		case f.ready <- struct{}{}:
		default:
		}
	}
	return err
}
func (f *fakeCollector) Report(_ context.Context, id c.RequestID, session c.Session, event c.Event) error {
	f.mu.Lock()
	f.events = append(f.events, event)
	f.eventSessions = append(f.eventSessions, session)
	f.eventIDs = append(f.eventIDs, id)
	err := f.reportErr
	f.reportAccepted = append(f.reportAccepted, err == nil || f.reportAcceptedOnError)
	f.mu.Unlock()
	return err
}

func adapterBinding() c.Binding {
	return c.Binding{BindingID: "B1", Session: c.Session{Terminal: TerminalType, Host: "test-host", Project: "/tmp/project", SessionID: "session_a"}}
}

func newTestAdapter(t *testing.T, host Host, collector *fakeCollector, options ...Option) *Adapter {
	t.Helper()
	registry := NewRegistry()
	if err := registry.Remember(adapterBinding()); err != nil {
		t.Fatal(err)
	}
	a := NewAdapter(host, collector, registry, options...)
	t.Cleanup(func() { _ = a.Close() })
	return a
}

func TestP7InitiallyBusyAndPrecheckRaceRejectWithoutLateExecution(t *testing.T) {
	for _, test := range []struct {
		name    string
		inspect c.SessionState
		offer   c.SessionState
	}{{"initially busy", c.Busy, c.Busy}, {"busy after precheck", c.Idle, c.Busy}} {
		t.Run(test.name, func(t *testing.T) {
			host := &fakeHost{inspect: test.inspect, offerState: test.offer}
			a := newTestAdapter(t, host, &fakeCollector{}, WithPollInterval(time.Hour))
			b := adapterBinding()
			state, err := a.Inspect(t.Context(), "Q1", b)
			if err != nil || state != test.inspect {
				t.Fatal(state, err)
			}
			d := c.Delivery{BindingID: b.BindingID, DispatchID: "D1"}
			offered, err := a.Dispatch(t.Context(), "Q2", d)
			if err != nil || offered.Disposition != c.Rejected {
				t.Fatalf("offered=%#v err=%v", offered, err)
			}
			if offers, queued, interrupted := host.counts(); offers != 1 || queued != 0 || interrupted != 0 {
				t.Fatalf("offers=%d queued=%d interrupted=%d", offers, queued, interrupted)
			}
			host.mu.Lock()
			host.inspect, host.offerState = c.Idle, c.Idle
			host.mu.Unlock()
			observation, err := a.Recover(t.Context(), "Q3", d)
			if err != nil || observation.Observation != "not_sent" {
				t.Fatal(observation, err)
			}
			if offers, queued, interrupted := host.counts(); offers != 1 || queued != 0 || interrupted != 0 {
				t.Fatalf("late execution: offers=%d queued=%d interrupted=%d", offers, queued, interrupted)
			}
		})
	}
}

func TestLostOfferResponseRecoversOriginalWithoutRedispatch(t *testing.T) {
	host := &fakeHost{inspect: c.Idle, offerState: c.Idle, offerErr: ErrUncertain}
	collector := &fakeCollector{}
	a := newTestAdapter(t, host, collector, WithPollInterval(time.Hour))
	d := c.Delivery{BindingID: "B1", DispatchID: "D1"}
	offered, err := a.Dispatch(t.Context(), "Q1", d)
	if err != nil || offered.Disposition != c.Uncertain {
		t.Fatal(offered, err)
	}
	_, turn := receiptFixture(t, d.DispatchID)
	host.mu.Lock()
	host.turns = []Turn{turn}
	host.mu.Unlock()
	observation, err := a.Recover(t.Context(), "Q2", d)
	if err != nil || observation.Observation != "completed" {
		t.Fatal(observation, err)
	}
	if _, err := a.Dispatch(t.Context(), "Q1", d); err != nil {
		t.Fatal(err)
	}
	if offers, _, _ := host.counts(); offers != 1 {
		t.Fatalf("dispatch repeated: %d", offers)
	}
	collector.mu.Lock()
	defer collector.mu.Unlock()
	if len(collector.receipts) != 1 || collector.receipts[0].Answer != " original answer \n" || collector.ids[0] != "adapter-submit:B1:D1" {
		t.Fatalf("receipts=%#v ids=%v", collector.receipts, collector.ids)
	}
}

func TestAdapterCollectsFinalAnswerWithoutWaitingInDispatch(t *testing.T) {
	host := &fakeHost{inspect: c.Idle, offerState: c.Idle}
	collector := &fakeCollector{ready: make(chan struct{}, 1)}
	a := newTestAdapter(t, host, collector, WithPollInterval(time.Millisecond))
	d := c.Delivery{BindingID: "B1", DispatchID: "D1"}
	_, turn := receiptFixture(t, d.DispatchID)
	host.mu.Lock()
	host.turns = []Turn{turn}
	host.mu.Unlock()
	start := time.Now()
	offered, err := a.Dispatch(t.Context(), "Q1", d)
	if err != nil || offered.Disposition != c.Received || time.Since(start) > time.Second {
		t.Fatal(offered, err)
	}
	select {
	case <-collector.ready:
	case <-time.After(2 * time.Second):
		t.Fatal("receipt was not collected")
	}
	collector.mu.Lock()
	defer collector.mu.Unlock()
	if len(collector.receipts) != 1 || collector.receipts[0].Delivery != d || collector.receipts[0].TurnID != "turn-1" {
		t.Fatalf("receipts=%#v", collector.receipts)
	}
}

func TestRecoverDoesNotOfferAndResumeUsesOnlyResumeSignal(t *testing.T) {
	host := &fakeHost{inspect: c.Idle, offerState: c.Idle}
	a := newTestAdapter(t, host, &fakeCollector{}, WithPollInterval(time.Hour))
	d := c.Delivery{BindingID: "B1", DispatchID: "D1"}
	if _, err := a.Recover(t.Context(), "Q1", d); err != nil {
		t.Fatal(err)
	}
	if offers, _, _ := host.counts(); offers != 0 {
		t.Fatalf("recover started %d offers", offers)
	}
	next := c.ResumeInput{Delivery: c.Delivery{BindingID: "B1", DispatchID: "D2"}, Previous: "D1"}
	if _, err := a.Resume(t.Context(), "Q2", next); err != nil {
		t.Fatal(err)
	}
	host.mu.Lock()
	defer host.mu.Unlock()
	want, _ := SignalFor(next.Delivery, true)
	if len(host.signals) != 1 || host.signals[0] != want {
		t.Fatalf("signals=%q want=%q", host.signals, want)
	}
}

func TestDuplicateOfferReturnsOriginalReceiptWithoutReachingHost(t *testing.T) {
	host := &fakeHost{offerState: c.Idle}
	a := newTestAdapter(t, host, &fakeCollector{}, WithPollInterval(time.Hour))
	d := c.Delivery{BindingID: "B1", DispatchID: "D1"}
	first, err := a.Dispatch(t.Context(), "Q1", d)
	if err != nil || first.Disposition != c.Received {
		t.Fatal(first, err)
	}
	second, err := a.Dispatch(t.Context(), "Q2", d)
	if err != nil || second != first {
		t.Fatal(second, first, err)
	}
	if offers, _, _ := host.counts(); offers != 1 {
		t.Fatalf("offers=%d", offers)
	}
}

func TestAdapterPropagatesContextCancellation(t *testing.T) {
	a := newTestAdapter(t, &fakeHost{}, &fakeCollector{})
	ctx, cancel := context.WithCancel(t.Context())
	cancel()
	_, err := a.Dispatch(ctx, "Q1", c.Delivery{BindingID: "B1", DispatchID: "D1"})
	if !errors.Is(err, context.Canceled) {
		t.Fatal(err)
	}
}

func TestClosedAdapterCannotOffer(t *testing.T) {
	host := &fakeHost{offerState: c.Idle}
	a := newTestAdapter(t, host, &fakeCollector{})
	if err := a.Close(); err != nil {
		t.Fatal(err)
	}
	_, err := a.Dispatch(t.Context(), "Q1", c.Delivery{BindingID: "B1", DispatchID: "D1"})
	var fault *c.Fault
	if !errors.As(err, &fault) || fault.Code != c.Unavailable {
		t.Fatal(err)
	}
	if offers, _, _ := host.counts(); offers != 0 {
		t.Fatalf("closed adapter offered %d times", offers)
	}
}
