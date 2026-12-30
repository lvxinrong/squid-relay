package kimi

import (
	"testing"
	"time"

	c "github.com/lvxinrong/squid-relay/internal/contract"
)

func runningTurn(t *testing.T, d c.Delivery) Turn {
	t.Helper()
	_, turn := receiptFixture(t, d.DispatchID)
	turn.Status = "running"
	turn.Outcome = ""
	turn.Items = turn.Items[:1]
	return turn
}

func TestApprovalWaitClearAndReentry(t *testing.T) {
	host := &fakeHost{inspect: c.Idle, offerState: c.Idle}
	collector := &fakeCollector{}
	a := newTestAdapter(t, host, collector, WithPollInterval(2*time.Millisecond))
	d := c.Delivery{BindingID: "B1", DispatchID: "D1"}
	if _, err := a.Dispatch(t.Context(), "Q1", d); err != nil {
		t.Fatal(err)
	}
	host.mu.Lock()
	host.inspect = c.Approval
	host.turns = []Turn{runningTurn(t, d)}
	host.mu.Unlock()
	waitRecovery(t, func() bool {
		collector.mu.Lock()
		defer collector.mu.Unlock()
		return len(collector.events) == 1 && collector.events[0].Kind == c.AwaitingApproval
	})
	collector.mu.Lock()
	firstID := collector.eventIDs[0]
	if collector.eventSessions[0] != adapterBinding().Session {
		t.Fatalf("approval lost session: %#v", collector.eventSessions[0])
	}
	collector.mu.Unlock()
	host.mu.Lock()
	host.inspect = c.Busy
	host.mu.Unlock()
	waitRecovery(t, func() bool {
		a.mu.Lock()
		defer a.mu.Unlock()
		return a.deliveries[d.DispatchID].reported == ""
	})
	host.mu.Lock()
	host.inspect = c.Approval
	host.mu.Unlock()
	waitRecovery(t, func() bool {
		collector.mu.Lock()
		defer collector.mu.Unlock()
		return len(collector.events) == 2 && collector.events[1].Kind == c.AwaitingApproval
	})
	collector.mu.Lock()
	defer collector.mu.Unlock()
	if collector.eventIDs[1] == firstID {
		t.Fatalf("independent approval reused request ID %q", firstID)
	}
	if len(collector.receipts) != 0 {
		t.Fatalf("approval generated a receipt: %#v", collector.receipts)
	}
	if offers, _, _ := host.counts(); offers != 1 {
		t.Fatalf("approval caused %d offers", offers)
	}
}

func TestApprovalRejectsMalformedRunningTurn(t *testing.T) {
	for _, test := range []struct {
		name, status, kind, id string
		valid                  bool
	}{
		{name: "known", status: "running", kind: "agent", id: "T1", valid: true},
		{name: "missing status", status: "", kind: "agent", id: "T1"},
		{name: "unknown status", status: "unrecognized", kind: "agent", id: "T1"},
		{name: "missing turn id", status: "running", kind: "agent", id: ""},
		{name: "wrong kind", status: "running", kind: "other", id: "T1"},
	} {
		t.Run(test.name, func(t *testing.T) {
			d := c.Delivery{BindingID: "B1", DispatchID: "D1"}
			turn := runningTurn(t, d)
			turn.Status = test.status
			turn.Kind = test.kind
			turn.ID = test.id
			host := &fakeHost{inspect: c.Approval, offerState: c.Idle, turns: []Turn{turn}}
			collector := &fakeCollector{}
			a := newTestAdapter(t, host, collector, WithPollInterval(time.Hour))
			observation, err := a.Recover(t.Context(), "Q1", d)
			collector.mu.Lock()
			defer collector.mu.Unlock()
			approval := false
			for _, event := range collector.events {
				approval = approval || event.Kind == c.AwaitingApproval
			}
			if approval != test.valid || len(collector.receipts) != 0 {
				t.Fatalf("approval evidence mismatch: observation=%q approval=%t receipts=%d err=%v", observation.Observation, approval, len(collector.receipts), err)
			}
			if test.valid {
				if err != nil || observation.Observation != "running" {
					t.Fatal(observation, err)
				}
			} else if err == nil || observation.Observation == "running" {
				t.Fatalf("malformed turn was accepted as running: %#v err=%v", observation, err)
			}
		})
	}
}

func TestApprovalRequiresUniqueRunningTurn(t *testing.T) {
	for _, test := range []struct {
		name  string
		turns func(c.Delivery) []Turn
	}{
		{name: "missing turn", turns: func(c.Delivery) []Turn { return nil }},
		{name: "duplicate turns", turns: func(d c.Delivery) []Turn {
			one := runningTurn(t, d)
			two := one
			two.ID = "turn-2"
			return []Turn{one, two}
		}},
	} {
		t.Run(test.name, func(t *testing.T) {
			host := &fakeHost{inspect: c.Approval, offerState: c.Idle}
			collector := &fakeCollector{}
			a := newTestAdapter(t, host, collector, WithPollInterval(2*time.Millisecond))
			d := c.Delivery{BindingID: "B1", DispatchID: "D1"}
			if _, err := a.Dispatch(t.Context(), "Q1", d); err != nil {
				t.Fatal(err)
			}
			host.mu.Lock()
			host.turns = test.turns(d)
			host.mu.Unlock()
			time.Sleep(20 * time.Millisecond)
			collector.mu.Lock()
			defer collector.mu.Unlock()
			for _, event := range collector.events {
				if event.Kind == c.AwaitingApproval {
					t.Fatalf("approval was inferred without a unique running turn: %v", collector.events)
				}
			}
			if len(collector.receipts) != 0 {
				t.Fatalf("approval generated a receipt: %#v", collector.receipts)
			}
		})
	}
}
