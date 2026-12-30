package kimi

import (
	"context"
	"sync"
	"testing"
	"time"

	c "github.com/lvxinrong/squid-relay/internal/contract"
)

type serialHost struct {
	mu     sync.Mutex
	active int
	peak   int
}

func (h *serialHost) wait() {
	h.mu.Lock()
	h.active++
	if h.active > h.peak {
		h.peak = h.active
	}
	h.mu.Unlock()
	time.Sleep(2 * time.Millisecond)
	h.mu.Lock()
	h.active--
	h.mu.Unlock()
}

func (h *serialHost) Verify(context.Context, c.Session) error { h.wait(); return nil }
func (h *serialHost) Inspect(context.Context, c.Session) (c.SessionState, error) {
	h.wait()
	return c.Idle, nil
}
func (h *serialHost) Offer(_ context.Context, _ c.Session, offer Offer) (c.Offered, error) {
	h.wait()
	return c.Offered{DispatchID: offer.Delivery.DispatchID, Disposition: c.Received, PromptID: string(offer.Delivery.DispatchID)}, nil
}
func (h *serialHost) Turns(context.Context, c.Session) ([]Turn, error) { h.wait(); return nil, nil }

func TestHostCallsAreSerializedPerSession(t *testing.T) {
	host := new(serialHost)
	a := newTestAdapter(t, host, &fakeCollector{}, WithPollInterval(time.Hour))
	b := adapterBinding()
	d := c.Delivery{BindingID: b.BindingID, DispatchID: "D1"}
	start := make(chan struct{})
	var wg sync.WaitGroup
	calls := []func(){
		func() { _ = a.Verify(t.Context(), "Q1", b) },
		func() { _, _ = a.Inspect(t.Context(), "Q2", b) },
		func() { _, _ = a.Dispatch(t.Context(), "Q3", d) },
		func() { _, _ = a.Recover(t.Context(), "Q4", d) },
		func() { _, _ = a.Inspect(t.Context(), "Q5", b) },
		func() { _ = a.Verify(t.Context(), "Q6", b) },
	}
	for _, call := range calls {
		wg.Add(1)
		go func() {
			defer wg.Done()
			<-start
			call()
		}()
	}
	close(start)
	wg.Wait()
	host.mu.Lock()
	defer host.mu.Unlock()
	if host.peak != 1 {
		t.Fatalf("concurrent host calls in one session: peak=%d", host.peak)
	}
}
