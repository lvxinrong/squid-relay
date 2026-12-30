package kimi

import (
	"context"
	"errors"
	"testing"
	"time"

	c "github.com/lvxinrong/squid-relay/internal/contract"
)

type recoveryHost struct {
	fakeHost
	calls   int
	turnErr error
}

func (h *recoveryHost) Turns(context.Context, c.Session) ([]Turn, error) {
	h.mu.Lock()
	defer h.mu.Unlock()
	h.calls++
	return append([]Turn(nil), h.turns...), h.turnErr
}

func waitRecovery(t *testing.T, condition func() bool) {
	t.Helper()
	deadline := time.Now().Add(2 * time.Second)
	for time.Now().Before(deadline) {
		if condition() {
			return
		}
		time.Sleep(2 * time.Millisecond)
	}
	t.Fatal("recovery condition was not met")
}

func TestLateRejectedReceiptReportsEndedWithoutRepeatedSubmit(t *testing.T) {
	for _, code := range []c.Code{c.Conflict, c.Forbidden, c.InvalidRequest} {
		t.Run(string(code), func(t *testing.T) {
			host := &fakeHost{inspect: c.Idle, offerState: c.Idle}
			collector := &fakeCollector{submitErr: c.Failure(code)}
			a := newTestAdapter(t, host, collector, WithPollInterval(time.Hour))
			d := c.Delivery{BindingID: "B1", DispatchID: "D1"}
			if _, err := a.Dispatch(t.Context(), "Q1", d); err != nil {
				t.Fatal(err)
			}
			_, turn := receiptFixture(t, d.DispatchID)
			host.mu.Lock()
			host.turns = []Turn{turn}
			host.mu.Unlock()
			for i := 0; i < 2; i++ {
				observation, err := a.Recover(t.Context(), "Q2", d)
				if err != nil || observation.Observation != "completed" || observation.Mode != c.ModeDispatch {
					t.Fatal(observation, err)
				}
			}
			collector.mu.Lock()
			if len(collector.receipts) != 1 || collector.receipts[0].Answer != " original answer \n" {
				t.Fatalf("submit attempts=%#v", collector.receipts)
			}
			collector.mu.Unlock()
			a.mu.Lock()
			state := a.deliveries[d.DispatchID]
			rejected, submitted, submitErr := state.rejected, state.submitted, state.submitErr
			a.mu.Unlock()
			var fault *c.Fault
			if !rejected || submitted || !errors.As(submitErr, &fault) || fault.Code != code {
				t.Fatalf("rejected=%t submitted=%t err=%v", rejected, submitted, submitErr)
			}
			if offers, _, _ := host.counts(); offers != 1 {
				t.Fatalf("host offers=%d", offers)
			}
		})
	}
}

func TestRejectedWithoutSufficientEndEvidenceStaysUnknown(t *testing.T) {
	host := &fakeHost{inspect: c.Idle, offerState: c.Idle}
	collector := &fakeCollector{submitErr: c.Failure(c.Conflict)}
	a := newTestAdapter(t, host, collector, WithPollInterval(time.Hour))
	d := c.Delivery{BindingID: "B1", DispatchID: "D1"}
	if _, err := a.Dispatch(t.Context(), "Q1", d); err != nil {
		t.Fatal(err)
	}
	_, turn := receiptFixture(t, d.DispatchID)
	host.mu.Lock()
	host.turns = []Turn{turn, turn}
	host.mu.Unlock()
	observation, err := a.Recover(t.Context(), "Q2", d)
	if !errors.Is(err, ErrConflict) || observation.Observation != "unknown" {
		t.Fatal(observation, err)
	}
	collector.mu.Lock()
	defer collector.mu.Unlock()
	if len(collector.receipts) != 0 {
		t.Fatalf("submitted ambiguous evidence: %#v", collector.receipts)
	}
}

func TestTransientSubmitFailureKeepsEndedObservationAndRetries(t *testing.T) {
	host := &fakeHost{inspect: c.Idle, offerState: c.Idle}
	collector := &fakeCollector{submitErr: c.Failure(c.Unavailable)}
	a := newTestAdapter(t, host, collector, WithPollInterval(time.Hour))
	d := c.Delivery{BindingID: "B1", DispatchID: "D1"}
	if _, err := a.Dispatch(t.Context(), "Q1", d); err != nil {
		t.Fatal(err)
	}
	_, turn := receiptFixture(t, d.DispatchID)
	host.mu.Lock()
	host.turns = []Turn{turn}
	host.mu.Unlock()
	for i := 0; i < 3; i++ {
		if i == 1 {
			collector.mu.Lock()
			collector.submitErr = nil
			collector.mu.Unlock()
		}
		observation, err := a.Recover(t.Context(), "Q2", d)
		if err != nil || observation.Observation != "completed" {
			t.Fatal(observation, err)
		}
	}
	collector.mu.Lock()
	if len(collector.receipts) != 2 {
		t.Fatalf("submit attempts=%d", len(collector.receipts))
	}
	collector.mu.Unlock()
	a.mu.Lock()
	state := a.deliveries[d.DispatchID]
	if !state.submitted || state.rejected {
		t.Fatalf("submitted=%t rejected=%t", state.submitted, state.rejected)
	}
	a.mu.Unlock()
}

func TestStoppedObservationForExplicitHostFailureAndInterrupt(t *testing.T) {
	for _, outcome := range []string{"failed", "cancelled"} {
		host := &fakeHost{inspect: c.Idle, offerState: c.Idle}
		a := newTestAdapter(t, host, &fakeCollector{}, WithPollInterval(time.Hour))
		d := c.Delivery{BindingID: "B1", DispatchID: "D1"}
		_, turn := receiptFixture(t, d.DispatchID)
		turn.Outcome = outcome
		host.mu.Lock()
		host.turns = []Turn{turn}
		host.mu.Unlock()
		observation, err := a.Recover(t.Context(), "Q1", d)
		if err != nil || observation.Observation != "stopped" {
			t.Fatal(observation, err)
		}
	}
}

func TestOfflineStopsPollingUntilExplicitRecover(t *testing.T) {
	host := &recoveryHost{fakeHost: fakeHost{inspect: c.Idle, offerState: c.Idle}, turnErr: ErrOffline}
	collector := &fakeCollector{}
	a := newTestAdapter(t, host, collector, WithPollInterval(5*time.Millisecond))
	d := c.Delivery{BindingID: "B1", DispatchID: "D1"}
	if _, err := a.Dispatch(t.Context(), "Q1", d); err != nil {
		t.Fatal(err)
	}
	waitRecovery(t, func() bool {
		host.mu.Lock()
		calls := host.calls
		host.mu.Unlock()
		collector.mu.Lock()
		defer collector.mu.Unlock()
		return calls == 1 && len(collector.events) == 1 && collector.events[0].Kind == c.HostOffline
	})
	time.Sleep(20 * time.Millisecond)
	host.mu.Lock()
	if host.calls != 1 {
		t.Fatalf("offline polling continued: %d", host.calls)
	}
	_, turn := receiptFixture(t, d.DispatchID)
	host.turnErr = nil
	host.turns = []Turn{turn}
	host.mu.Unlock()
	observation, err := a.Recover(t.Context(), "Q2", d)
	if err != nil || observation.Observation != "completed" {
		t.Fatal(observation, err)
	}
	host.mu.Lock()
	calls := host.calls
	host.mu.Unlock()
	collector.mu.Lock()
	if calls != 2 || len(collector.receipts) != 1 || len(collector.events) != 1 {
		t.Fatalf("calls=%d receipts=%d events=%v", calls, len(collector.receipts), collector.events)
	}
	collector.mu.Unlock()
	if offers, _, _ := host.counts(); offers != 1 {
		t.Fatalf("recover redispatched: %d", offers)
	}
	if _, err := a.Recover(t.Context(), "Q3", d); err != nil {
		t.Fatal(err)
	}
	host.mu.Lock()
	defer host.mu.Unlock()
	if host.calls != 2 {
		t.Fatalf("durable receipt caused more host polling: %d", host.calls)
	}
}

func TestSecondOutageAfterConfirmedRecoveryUsesNewRequestID(t *testing.T) {
	host := &recoveryHost{fakeHost: fakeHost{inspect: c.Idle, offerState: c.Idle}, turnErr: ErrOffline}
	collector := &fakeCollector{}
	a := newTestAdapter(t, host, collector, WithPollInterval(2*time.Millisecond))
	d := c.Delivery{BindingID: "B1", DispatchID: "D1"}
	if _, err := a.Dispatch(t.Context(), "Q1", d); err != nil {
		t.Fatal(err)
	}
	waitRecovery(t, func() bool {
		collector.mu.Lock()
		defer collector.mu.Unlock()
		return len(collector.events) == 1 && collector.events[0].Kind == c.HostOffline
	})
	host.mu.Lock()
	host.turnErr = nil
	host.mu.Unlock()
	observation, err := a.Recover(t.Context(), "Q2", d)
	if err != nil || observation.Observation != "received" {
		t.Fatal(observation, err)
	}
	collector.mu.Lock()
	firstID := collector.eventIDs[0]
	collector.mu.Unlock()
	host.mu.Lock()
	host.turnErr = ErrOffline
	host.mu.Unlock()
	waitRecovery(t, func() bool {
		collector.mu.Lock()
		defer collector.mu.Unlock()
		return len(collector.events) == 2 && collector.events[1].Kind == c.HostOffline
	})
	collector.mu.Lock()
	secondID := collector.eventIDs[1]
	collector.mu.Unlock()
	if firstID == secondID {
		t.Fatalf("independent outages shared request ID %q", firstID)
	}
	host.mu.Lock()
	calls := host.calls
	host.mu.Unlock()
	time.Sleep(10 * time.Millisecond)
	host.mu.Lock()
	if host.calls != calls {
		t.Fatalf("second outage did not stop polling: before=%d after=%d", calls, host.calls)
	}
	host.mu.Unlock()
	if offers, _, _ := host.counts(); offers != 1 {
		t.Fatalf("two outages caused %d offers", offers)
	}
	a.mu.Lock()
	state := a.deliveries[d.DispatchID]
	if state.submitted || state.rejected || !state.offline {
		t.Fatalf("submitted=%t rejected=%t offline=%t", state.submitted, state.rejected, state.offline)
	}
	a.mu.Unlock()
}

func TestRepeatedOutageWithoutRecoveryKeepsOriginalEvent(t *testing.T) {
	host := &recoveryHost{fakeHost: fakeHost{inspect: c.Idle, offerState: c.Idle}, turnErr: ErrOffline}
	collector := &fakeCollector{}
	a := newTestAdapter(t, host, collector, WithPollInterval(2*time.Millisecond))
	d := c.Delivery{BindingID: "B1", DispatchID: "D1"}
	if _, err := a.Dispatch(t.Context(), "Q1", d); err != nil {
		t.Fatal(err)
	}
	waitRecovery(t, func() bool {
		collector.mu.Lock()
		defer collector.mu.Unlock()
		return len(collector.events) == 1
	})
	collector.mu.Lock()
	firstID := collector.eventIDs[0]
	collector.mu.Unlock()
	for i := 0; i < 2; i++ {
		observation, err := a.Recover(t.Context(), "Q2", d)
		if err != nil || observation.Observation != "offline" {
			t.Fatal(observation, err)
		}
	}
	collector.mu.Lock()
	if len(collector.events) != 1 || collector.eventIDs[0] != firstID {
		t.Fatalf("same outage acquired a new event: ids=%v", collector.eventIDs)
	}
	collector.mu.Unlock()
	a.mu.Lock()
	reportID := a.deliveries[d.DispatchID].reportID
	a.mu.Unlock()
	if reportID != firstID {
		t.Fatalf("same outage changed request ID from %q to %q", firstID, reportID)
	}
	if offers, _, _ := host.counts(); offers != 1 {
		t.Fatalf("duplicate recover caused %d offers", offers)
	}
}

func TestSecondOutageAfterAdapterRecreationUsesFreshRequestID(t *testing.T) {
	host := &recoveryHost{fakeHost: fakeHost{inspect: c.Idle, offerState: c.Idle}, turnErr: ErrOffline}
	collector := &fakeCollector{}
	first := newTestAdapter(t, host, collector, WithPollInterval(2*time.Millisecond))
	d := c.Delivery{BindingID: "B1", DispatchID: "D-rebuild"}
	if _, err := first.Dispatch(t.Context(), "Q1", d); err != nil {
		t.Fatal(err)
	}
	waitRecovery(t, func() bool {
		collector.mu.Lock()
		defer collector.mu.Unlock()
		return len(collector.events) == 1
	})
	if err := first.Close(); err != nil {
		t.Fatal(err)
	}
	second := newTestAdapter(t, host, collector, WithPollInterval(2*time.Millisecond))
	_, running := receiptFixture(t, d.DispatchID)
	running.Status = "running"
	host.mu.Lock()
	host.turnErr = nil
	host.turns = []Turn{running}
	host.mu.Unlock()
	observation, err := second.Recover(t.Context(), "Q2", d)
	if err != nil || observation.Observation != "running" {
		t.Fatal(observation, err)
	}
	host.mu.Lock()
	host.turnErr = ErrOffline
	host.mu.Unlock()
	waitRecovery(t, func() bool {
		collector.mu.Lock()
		defer collector.mu.Unlock()
		return len(collector.events) == 2
	})
	collector.mu.Lock()
	if collector.eventIDs[0] == collector.eventIDs[1] {
		t.Fatalf("recreated adapter reused %q for a new outage", collector.eventIDs[0])
	}
	if collector.events[0].Kind != c.HostOffline || collector.events[1].Kind != c.HostOffline {
		t.Fatalf("events=%v", collector.events)
	}
	collector.mu.Unlock()
	if offers, _, _ := host.counts(); offers != 1 {
		t.Fatalf("adapter recreation caused %d offers", offers)
	}
}

func TestPersistentConflictKeepsOneRequestID(t *testing.T) {
	d, one := receiptFixture(t, "D1")
	two := one
	two.ID = "turn-2"
	host := &fakeHost{offerState: c.Idle, turns: []Turn{one, two}}
	collector := &fakeCollector{}
	a := newTestAdapter(t, host, collector, WithPollInterval(time.Hour))
	if _, err := a.Dispatch(t.Context(), "Q1", d); err != nil {
		t.Fatal(err)
	}
	for _, requestID := range []c.RequestID{"Q2", "Q3", "Q4"} {
		observation, err := a.Recover(t.Context(), requestID, d)
		if err == nil || observation.Observation != "unknown" {
			t.Fatal(observation, err)
		}
	}
	collector.mu.Lock()
	defer collector.mu.Unlock()
	if len(collector.events) != 1 || len(collector.eventIDs) != 1 || collector.events[0].Kind != c.CollectionBlocked {
		t.Fatalf("continuing conflict changed event identity: events=%v ids=%v", collector.events, collector.eventIDs)
	}
	if len(collector.receipts) != 0 {
		t.Fatalf("ambiguous evidence was submitted: %#v", collector.receipts)
	}
}

func TestUnavailableReportRetriesSameIDUntilAcknowledged(t *testing.T) {
	host := &recoveryHost{fakeHost: fakeHost{inspect: c.Idle, offerState: c.Idle}, turnErr: ErrUncertain}
	collector := &fakeCollector{reportErr: c.Failure(c.Unavailable)}
	a := newTestAdapter(t, host, collector, WithPollInterval(time.Hour))
	d := c.Delivery{BindingID: "B1", DispatchID: "D1"}
	if _, err := a.Dispatch(t.Context(), "Q1", d); err != nil {
		t.Fatal(err)
	}
	if _, err := a.Recover(t.Context(), "Q2", d); err == nil {
		t.Fatal("expected continuing collection failure")
	}
	collector.mu.Lock()
	if len(collector.eventIDs) != 1 {
		t.Fatalf("report attempts=%d", len(collector.eventIDs))
	}
	firstID := collector.eventIDs[0]
	collector.reportErr = nil
	collector.mu.Unlock()
	if _, err := a.Recover(t.Context(), "Q3", d); err == nil {
		t.Fatal("expected continuing collection failure")
	}
	if _, err := a.Recover(t.Context(), "Q4", d); err == nil {
		t.Fatal("expected continuing collection failure")
	}
	collector.mu.Lock()
	if len(collector.eventIDs) != 2 || collector.eventIDs[0] != firstID || collector.eventIDs[1] != firstID {
		t.Fatalf("unacknowledged event changed request ID: %v", collector.eventIDs)
	}
	collector.mu.Unlock()
	a.mu.Lock()
	state := a.deliveries[d.DispatchID]
	if !state.reportAcked || state.reportID != firstID {
		t.Fatalf("acked=%t request=%q first=%q", state.reportAcked, state.reportID, firstID)
	}
	a.mu.Unlock()
	if offers, _, _ := host.counts(); offers != 1 {
		t.Fatalf("report retries caused %d offers", offers)
	}
}

func TestOfflineReportRetryDoesNotQueryHost(t *testing.T) {
	for _, committed := range []bool{false, true} {
		t.Run(map[bool]string{false: "before_core", true: "response_lost"}[committed], func(t *testing.T) {
			host := &recoveryHost{fakeHost: fakeHost{inspect: c.Idle, offerState: c.Idle}, turnErr: ErrOffline}
			collector := &fakeCollector{reportErr: c.Failure(c.Unavailable), reportAcceptedOnError: committed}
			a := newTestAdapter(t, host, collector, WithPollInterval(2*time.Millisecond))
			d := c.Delivery{BindingID: "B1", DispatchID: "D1"}
			if _, err := a.Dispatch(t.Context(), "Q1", d); err != nil {
				t.Fatal(err)
			}
			waitRecovery(t, func() bool {
				collector.mu.Lock()
				defer collector.mu.Unlock()
				return len(collector.eventIDs) >= 1
			})
			collector.mu.Lock()
			firstID := collector.eventIDs[0]
			if collector.reportAccepted[0] != committed {
				t.Fatalf("first committed=%t expected=%t", collector.reportAccepted[0], committed)
			}
			collector.reportErr = nil
			collector.mu.Unlock()
			waitRecovery(t, func() bool {
				collector.mu.Lock()
				defer collector.mu.Unlock()
				a.mu.Lock()
				acked := a.deliveries[d.DispatchID].reportAcked
				a.mu.Unlock()
				count := len(collector.eventIDs)
				return count >= 2 && collector.reportAccepted[count-1] && acked
			})
			collector.mu.Lock()
			if collector.eventIDs[0] != firstID || collector.eventIDs[1] != firstID {
				t.Fatalf("offline retry changed request ID: %v", collector.eventIDs)
			}
			if collector.eventSessions[0] != adapterBinding().Session || collector.eventSessions[1] != adapterBinding().Session {
				t.Fatalf("offline retry lost session: %#v", collector.eventSessions)
			}
			collector.mu.Unlock()
			host.mu.Lock()
			calls := host.calls
			host.mu.Unlock()
			if calls != 1 {
				t.Fatalf("offline retry queried host %d times", calls)
			}
			a.mu.Lock()
			state := a.deliveries[d.DispatchID]
			if !state.reportAcked || !state.offline {
				t.Fatalf("acked=%t offline=%t", state.reportAcked, state.offline)
			}
			a.mu.Unlock()
			if offers, _, _ := host.counts(); offers != 1 {
				t.Fatalf("offline retry caused %d offers", offers)
			}
			collector.mu.Lock()
			attempts := len(collector.eventIDs)
			collector.mu.Unlock()
			time.Sleep(10 * time.Millisecond)
			collector.mu.Lock()
			if len(collector.eventIDs) != attempts {
				t.Fatalf("offline retry continued after acknowledgment: before=%d after=%d", attempts, len(collector.eventIDs))
			}
			collector.mu.Unlock()
			host.mu.Lock()
			if host.calls != calls {
				t.Fatalf("offline retry queried host after acknowledgment: before=%d after=%d", calls, host.calls)
			}
			host.mu.Unlock()
		})
	}
}

func TestRebuiltOfflineReportRetriesWithoutSecondRecover(t *testing.T) {
	for _, committed := range []bool{false, true} {
		t.Run(map[bool]string{false: "before_core", true: "response_lost"}[committed], func(t *testing.T) {
			host := &recoveryHost{fakeHost: fakeHost{inspect: c.Idle, offerState: c.Idle}, turnErr: ErrOffline}
			collector := &fakeCollector{reportErr: c.Failure(c.Unavailable), reportAcceptedOnError: committed}
			a := newTestAdapter(t, host, collector, WithPollInterval(2*time.Millisecond))
			d := c.Delivery{BindingID: "B1", DispatchID: "D1"}
			observation, err := a.Recover(t.Context(), "Q1", d)
			if err != nil || observation.Observation != "offline" {
				t.Fatal(observation, err)
			}
			collector.mu.Lock()
			if len(collector.eventIDs) != 1 {
				t.Fatalf("missing initial offline report: %v", collector.eventIDs)
			}
			firstID := collector.eventIDs[0]
			collector.reportErr = nil
			collector.mu.Unlock()
			waitRecovery(t, func() bool {
				collector.mu.Lock()
				defer collector.mu.Unlock()
				a.mu.Lock()
				acked := a.deliveries[d.DispatchID].reportAcked
				a.mu.Unlock()
				count := len(collector.eventIDs)
				return count >= 2 && collector.reportAccepted[count-1] && acked
			})
			collector.mu.Lock()
			for i, id := range collector.eventIDs {
				if id != firstID || collector.events[i].Kind != c.HostOffline || collector.eventSessions[i] != adapterBinding().Session {
					t.Fatalf("offline retry changed evidence: ids=%v events=%v sessions=%v", collector.eventIDs, collector.events, collector.eventSessions)
				}
			}
			collector.mu.Unlock()
			host.mu.Lock()
			if host.calls != 1 || host.offers != 0 {
				t.Fatalf("offline retry used host: turns=%d offers=%d", host.calls, host.offers)
			}
			host.mu.Unlock()
		})
	}
}

func TestOrdinaryCollectionFailureKeepsPolling(t *testing.T) {
	host := &recoveryHost{fakeHost: fakeHost{inspect: c.Idle, offerState: c.Idle}, turnErr: ErrUncertain}
	collector := &fakeCollector{ready: make(chan struct{}, 1)}
	a := newTestAdapter(t, host, collector, WithPollInterval(2*time.Millisecond))
	d := c.Delivery{BindingID: "B1", DispatchID: "D1"}
	if _, err := a.Dispatch(t.Context(), "Q1", d); err != nil {
		t.Fatal(err)
	}
	waitRecovery(t, func() bool {
		collector.mu.Lock()
		defer collector.mu.Unlock()
		return len(collector.events) == 1 && collector.events[0].Kind == c.CollectionBlocked
	})
	host.mu.Lock()
	_, turn := receiptFixture(t, d.DispatchID)
	host.turnErr = nil
	host.turns = []Turn{turn}
	host.mu.Unlock()
	select {
	case <-collector.ready:
	case <-time.After(2 * time.Second):
		t.Fatal("collection did not resume after an ordinary error")
	}
	collector.mu.Lock()
	defer collector.mu.Unlock()
	if len(collector.events) != 1 || collector.events[0].Kind != c.CollectionBlocked {
		t.Fatalf("events=%v", collector.events)
	}
}
