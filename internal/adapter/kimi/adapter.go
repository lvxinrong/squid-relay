package kimi

import (
	"context"
	"crypto/rand"
	"errors"
	"fmt"
	"sync"
	"time"

	"github.com/lvxinrong/squid-relay/internal/adapter"
	c "github.com/lvxinrong/squid-relay/internal/contract"
)

type deliveryState struct {
	probeMu     sync.Mutex
	reportMu    sync.Mutex
	delivery    c.Delivery
	resume      bool
	resumeKnown bool
	offered     c.Offered
	offeredSet  bool
	watching    bool
	watchAgain  bool
	submitted   bool
	rejected    bool
	offline     bool
	receipt     *c.Receipt
	evidence    c.TurnEvidence
	hasEvidence bool
	submitErr   error
	reported    c.EventKind
	reportID    c.RequestID
	reportAcked bool
}

// Adapter implements the five Core terminal operations. Only Offer may emit a
// model-bound signal; Recover exclusively reads and submits the original turn.
type Adapter struct {
	host         Host
	collector    adapter.Collector
	registry     *Registry
	poll         time.Duration
	ctx          context.Context
	cancel       context.CancelFunc
	lifecycle    sync.RWMutex
	wg           sync.WaitGroup
	mu           sync.Mutex
	sessionLocks sync.Map
	deliveries   map[c.DispatchID]*deliveryState
}

type sessionLockKey struct {
	terminal string
	id       c.SessionID
}

func (a *Adapter) lockSession(session c.Session) func() {
	key := sessionLockKey{terminal: session.Terminal, id: session.SessionID}
	value, _ := a.sessionLocks.LoadOrStore(key, new(sync.Mutex))
	mutex := value.(*sync.Mutex)
	mutex.Lock()
	return mutex.Unlock
}

type Option func(*Adapter)

func WithPollInterval(interval time.Duration) Option {
	return func(a *Adapter) {
		if interval > 0 {
			a.poll = interval
		}
	}
}

func NewAdapter(host Host, collector adapter.Collector, registry *Registry, options ...Option) *Adapter {
	if registry == nil {
		registry = NewRegistry()
	}
	ctx, cancel := context.WithCancel(context.Background())
	a := &Adapter{
		host: host, collector: collector, registry: registry, poll: 1200 * time.Millisecond,
		ctx: ctx, cancel: cancel, deliveries: make(map[c.DispatchID]*deliveryState),
	}
	for _, option := range options {
		option(a)
	}
	return a
}

func (a *Adapter) Close() error {
	a.lifecycle.Lock()
	a.cancel()
	a.lifecycle.Unlock()
	a.wg.Wait()
	return nil
}

func (a *Adapter) Verify(ctx context.Context, _ c.RequestID, b c.Binding) error {
	unlock := a.lockSession(b.Session)
	err := a.host.Verify(ctx, b.Session)
	unlock()
	if err != nil {
		return err
	}
	return a.registry.Remember(b)
}

func (a *Adapter) Inspect(ctx context.Context, _ c.RequestID, b c.Binding) (c.SessionState, error) {
	if err := a.registry.Remember(b); err != nil {
		return c.Unknown, err
	}
	unlock := a.lockSession(b.Session)
	state, err := a.host.Inspect(ctx, b.Session)
	unlock()
	return state, err
}

func (a *Adapter) Dispatch(ctx context.Context, _ c.RequestID, d c.Delivery) (c.Offered, error) {
	return a.offer(ctx, d, false)
}

func (a *Adapter) Resume(ctx context.Context, _ c.RequestID, r c.ResumeInput) (c.Offered, error) {
	if r.Previous == "" || r.Previous == r.DispatchID {
		return c.Offered{}, c.Failure(c.InvalidRequest)
	}
	return a.offer(ctx, r.Delivery, true)
}

func (a *Adapter) offer(ctx context.Context, d c.Delivery, resume bool) (c.Offered, error) {
	a.lifecycle.RLock()
	defer a.lifecycle.RUnlock()
	if a.ctx.Err() != nil {
		return c.Offered{}, c.Failure(c.Unavailable)
	}
	if err := ctx.Err(); err != nil {
		return c.Offered{}, err
	}
	signal, err := SignalFor(d, resume)
	if err != nil {
		return c.Offered{}, err
	}
	session, err := a.registry.Session(d.BindingID)
	if err != nil {
		return c.Offered{}, err
	}
	a.mu.Lock()
	if old := a.deliveries[d.DispatchID]; old != nil {
		if old.delivery != d || old.resumeKnown && old.resume != resume {
			a.mu.Unlock()
			return c.Offered{}, c.Failure(c.Conflict)
		}
		if old.offeredSet {
			result := old.offered
			a.mu.Unlock()
			return result, nil
		}
		a.mu.Unlock()
		return c.Offered{DispatchID: d.DispatchID, Disposition: c.Uncertain}, nil
	}
	a.deliveries[d.DispatchID] = &deliveryState{delivery: d, resume: resume, resumeKnown: true}
	a.mu.Unlock()

	unlock := a.lockSession(session)
	offered, offerErr := a.host.Offer(ctx, session, Offer{Delivery: d, Resume: resume, Signal: signal})
	unlock()
	if offerErr != nil {
		disposition := c.Uncertain
		if errors.Is(offerErr, ErrBusy) || errors.Is(offerErr, ErrOffline) || errors.Is(offerErr, ErrMissing) {
			disposition = c.Rejected
		}
		offered = c.Offered{DispatchID: d.DispatchID, Disposition: disposition}
	} else {
		if offered.DispatchID != d.DispatchID || offered.PromptID != "" && offered.PromptID != string(d.DispatchID) {
			offered = c.Offered{DispatchID: d.DispatchID, Disposition: c.Uncertain}
		}
		switch offered.Disposition {
		case c.Received:
			offered.PromptID = string(d.DispatchID)
		case c.Rejected, c.Uncertain:
		default:
			offered = c.Offered{DispatchID: d.DispatchID, Disposition: c.Uncertain}
		}
	}

	a.mu.Lock()
	state := a.deliveries[d.DispatchID]
	state.offered = offered
	state.offeredSet = true
	a.mu.Unlock()
	if offered.Disposition != c.Rejected {
		a.startWatcher(d.DispatchID)
	}
	return offered, nil
}

type probeResult struct {
	receipt     *c.Receipt
	evidence    c.TurnEvidence
	hasEvidence bool
	matched     bool
	offline     bool
	submitErr   error
	rejected    bool
}

func observationForReceipt(receipt *c.Receipt) string {
	if receipt != nil && receipt.Outcome == c.Replied {
		return "completed"
	}
	return "stopped"
}

func permanentRejection(err error) bool {
	var fault *c.Fault
	if !errors.As(err, &fault) {
		return false
	}
	return fault.Code == c.Conflict || fault.Code == c.Forbidden || fault.Code == c.InvalidRequest
}

func clearReported(state *deliveryState) {
	state.reported = ""
	state.reportID = ""
	state.reportAcked = false
}

func (a *Adapter) Recover(ctx context.Context, _ c.RequestID, d c.Delivery) (c.Observation, error) {
	a.lifecycle.RLock()
	defer a.lifecycle.RUnlock()
	observation := c.Observation{DispatchID: d.DispatchID, Observation: "unknown"}
	if a.ctx.Err() != nil {
		return observation, c.Failure(c.Unavailable)
	}
	if err := ctx.Err(); err != nil {
		return observation, err
	}
	a.mu.Lock()
	state := a.deliveries[d.DispatchID]
	if state == nil {
		state = &deliveryState{delivery: d}
		a.deliveries[d.DispatchID] = state
	} else if state.delivery != d {
		a.mu.Unlock()
		return observation, c.Failure(c.Conflict)
	}
	retryOffline := state.offline && state.reported == c.HostOffline && state.reportID != "" && !state.reportAcked
	if !retryOffline {
		state.offline = false
	}
	a.mu.Unlock()
	if retryOffline {
		a.reportEvent(d.DispatchID, c.HostOffline)
		observation.Observation = "offline"
		return observation, nil
	}
	result, err := a.probe(ctx, d.DispatchID)
	if err != nil {
		a.reportEvent(d.DispatchID, c.CollectionBlocked)
		return observation, err
	}
	switch {
	case result.offline:
		observation.Observation = "offline"
	case result.receipt != nil:
		observation.Observation = observationForReceipt(result.receipt)
		if result.hasEvidence {
			observation.Mode = result.evidence.Mode
		}
	case result.matched:
		observation.Observation = "running"
	default:
		a.mu.Lock()
		offered, offeredSet := state.offered, state.offeredSet
		a.mu.Unlock()
		if offeredSet {
			switch offered.Disposition {
			case c.Rejected:
				observation.Observation = "not_sent"
			case c.Received:
				observation.Observation = "received"
			}
		}
	}
	if result.submitErr != nil && !result.rejected {
		a.reportEvent(d.DispatchID, c.CollectionBlocked)
	}
	a.startWatcher(d.DispatchID)
	return observation, nil
}

func (a *Adapter) probe(ctx context.Context, id c.DispatchID) (probeResult, error) {
	a.mu.Lock()
	state := a.deliveries[id]
	if state == nil {
		a.mu.Unlock()
		return probeResult{}, c.Failure(c.InvalidRequest)
	}
	a.mu.Unlock()
	state.probeMu.Lock()
	defer state.probeMu.Unlock()

	a.mu.Lock()
	d := state.delivery
	result := probeResult{
		rejected: state.rejected, submitErr: state.submitErr,
		evidence: state.evidence, hasEvidence: state.hasEvidence,
	}
	if state.receipt != nil {
		receipt := *state.receipt
		result.receipt = &receipt
		result.matched = true
	}
	var resume *bool
	if state.resumeKnown {
		value := state.resume
		resume = &value
	}
	alreadySubmitted := state.submitted
	a.mu.Unlock()
	if result.receipt != nil && (alreadySubmitted || result.rejected) {
		return result, nil
	}

	session, err := a.registry.Session(d.BindingID)
	if err != nil {
		return probeResult{}, err
	}
	if result.receipt == nil {
		unlock := a.lockSession(session)
		turns, err := a.host.Turns(ctx, session)
		unlock()
		if errors.Is(err, ErrOffline) {
			a.mu.Lock()
			state.offline = true
			a.mu.Unlock()
			a.reportEvent(id, c.HostOffline)
			return probeResult{offline: true}, nil
		}
		if err != nil {
			return probeResult{}, err
		}
		a.mu.Lock()
		state.offline = false
		a.mu.Unlock()
		receipt, evidence, matched, err := matchTurn(d, resume, turns)
		if err != nil {
			return probeResult{matched: matched}, err
		}
		if receipt == nil {
			if matched {
				unlock := a.lockSession(session)
				inspection, inspectErr := a.host.Inspect(ctx, session)
				unlock()
				if inspectErr != nil {
					return probeResult{}, inspectErr
				}
				a.mu.Lock()
				switch inspection {
				case c.Approval:
					if state.reported != c.AwaitingApproval {
						clearReported(state)
					}
				case c.Idle, c.Busy:
					clearReported(state)
				}
				a.mu.Unlock()
				if inspection == c.Approval {
					a.reportEvent(id, c.AwaitingApproval)
				}
				return probeResult{matched: true}, nil
			}
			a.mu.Lock()
			if state.reported != c.AwaitingApproval {
				clearReported(state)
			}
			a.mu.Unlock()
			return probeResult{matched: false}, nil
		}
		a.mu.Lock()
		clearReported(state)
		a.mu.Unlock()
		result.receipt = receipt
		result.evidence = evidence
		result.hasEvidence = true
		result.matched = true
		a.mu.Lock()
		saved := *receipt
		state.receipt = &saved
		state.evidence = evidence
		state.hasEvidence = true
		state.submitErr = nil
		a.mu.Unlock()
	}

	if !result.hasEvidence {
		return probeResult{}, c.Failure(c.Internal)
	}
	if err := c.CheckTurnEvidence(result.evidence); err != nil {
		return probeResult{}, err
	}
	if result.evidence.Delivery != d || result.evidence.PromptID != string(d.DispatchID) ||
		result.evidence.ID != result.receipt.TurnID || result.evidence.Outcome != result.receipt.Outcome {
		return probeResult{}, fmt.Errorf("%w: receipt and turn evidence disagree", ErrConflict)
	}
	var submitErr error
	if a.collector == nil {
		submitErr = c.Failure(c.Unavailable)
	} else {
		requestID := c.RequestID("adapter-submit:" + string(d.BindingID) + ":" + string(d.DispatchID))
		submitErr = a.collector.Submit(ctx, requestID, session, result.evidence, *result.receipt)
	}
	result.submitErr = submitErr
	a.mu.Lock()
	state.submitErr = submitErr
	switch {
	case submitErr == nil:
		state.submitted = true
		clearReported(state)
	case permanentRejection(submitErr):
		state.rejected = true
		result.rejected = true
	}
	a.mu.Unlock()
	return result, nil
}

func (a *Adapter) startWatcher(id c.DispatchID) {
	a.mu.Lock()
	state := a.deliveries[id]
	if state == nil || state.submitted || state.rejected || a.ctx.Err() != nil {
		a.mu.Unlock()
		return
	}
	retryOffline := state.offline && state.reported == c.HostOffline && state.reportID != "" && !state.reportAcked
	if state.offline && !retryOffline {
		a.mu.Unlock()
		return
	}
	if state.watching {
		state.watchAgain = true
		a.mu.Unlock()
		return
	}
	state.watching = true
	state.watchAgain = false
	a.wg.Add(1)
	a.mu.Unlock()
	go func() {
		defer a.wg.Done()
		defer func() {
			a.mu.Lock()
			state.watching = false
			restart := state.watchAgain && !state.submitted && !state.rejected && !state.offline && a.ctx.Err() == nil
			state.watchAgain = false
			a.mu.Unlock()
			if restart {
				a.startWatcher(id)
			}
		}()
		for {
			timer := time.NewTimer(a.poll)
			select {
			case <-a.ctx.Done():
				timer.Stop()
				return
			case <-timer.C:
			}
			a.mu.Lock()
			done := state.submitted || state.rejected
			offline := state.offline
			reported, reportID, acked := state.reported, state.reportID, state.reportAcked
			a.mu.Unlock()
			if done {
				return
			}
			if offline {
				if reported == c.HostOffline && reportID != "" && !acked {
					a.reportEvent(id, c.HostOffline)
					a.mu.Lock()
					acked = state.reportAcked
					a.mu.Unlock()
					if acked {
						return
					}
					continue
				}
				return
			}
			result, err := a.probe(a.ctx, id)
			if err != nil {
				a.reportEvent(id, c.CollectionBlocked)
			} else if result.submitErr != nil && !result.rejected {
				a.reportEvent(id, c.CollectionBlocked)
			}
			a.mu.Lock()
			done = state.submitted || state.rejected
			a.mu.Unlock()
			if done {
				return
			}
		}
	}()
}

// CloseIngress drains offers and watchers before reporting a lost listener.
// On link shutdown the next child reconciles the pending IDs instead. Report
// reuses its request ID on a lost reply and never replays a dispatch.
func (a *Adapter) CloseIngress(ctx context.Context) error {
	a.Close()
	var failed error
	for id, state := range a.deliveries {
		if ctx.Err() != nil {
			break
		}
		if state.submitted || state.rejected || state.offeredSet && state.offered.Disposition == c.Rejected {
			continue
		}
		// A prior collection alert may have been cleared by a successful probe.
		if state.reportAcked {
			clearReported(state)
		}
		err := a.report(ctx, id, c.CollectionBlocked)
		if err != nil && !permanentRejection(err) {
			if err = a.report(ctx, id, c.CollectionBlocked); err != nil && !permanentRejection(err) {
				failed = err
			}
		}
	}
	return failed
}

func (a *Adapter) reportEvent(id c.DispatchID, kind c.EventKind) {
	a.report(a.ctx, id, kind)
}
func (a *Adapter) report(ctx context.Context, id c.DispatchID, kind c.EventKind) error {
	a.mu.Lock()
	state := a.deliveries[id]
	a.mu.Unlock()
	if state == nil {
		return nil
	}
	state.reportMu.Lock()
	defer state.reportMu.Unlock()
	a.mu.Lock()
	if state.reported == kind && state.reportID != "" && state.reportAcked || a.collector == nil || ctx.Err() != nil {
		a.mu.Unlock()
		return nil
	}
	requestID := state.reportID
	if state.reported != kind || requestID == "" {
		requestID = c.RequestID("adapter-report:" + string(kind) + ":" + string(state.delivery.BindingID) + ":" + string(state.delivery.DispatchID) + ":" + rand.Text())
	}
	state.reported = kind
	state.reportID = requestID
	state.reportAcked = false
	d := state.delivery
	a.mu.Unlock()
	session, sessionErr := a.registry.Session(d.BindingID)
	if sessionErr != nil {
		return sessionErr
	}
	err := a.collector.Report(ctx, requestID, session, c.Event{Delivery: d, Kind: kind})
	if err == nil {
		a.mu.Lock()
		if state.reported == kind && state.reportID == requestID {
			state.reportAcked = true
		}
		a.mu.Unlock()
	}
	return err
}
