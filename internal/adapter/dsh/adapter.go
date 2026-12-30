package dsh

import (
	"context"
	"crypto/rand"
	"errors"
	"log/slog"
	"strings"
	"sync"
	"time"

	adapterpkg "github.com/lvxinrong/squid-relay/internal/adapter"
	c "github.com/lvxinrong/squid-relay/internal/contract"
)

// Config constructs one DSH terminal adapter. SocketPath and Collector are
// required. The adapter opens a fresh Unix connection per host RPC and keeps
// in-memory binding routing plus asynchronous collection watchers.
type Config struct {
	SocketPath     string
	Collector      adapterpkg.Collector
	MaxFrameBytes  int
	RequestTimeout time.Duration
	PollInterval   time.Duration
	RetryDelay     time.Duration
	MaxRetryDelay  time.Duration
	Logger         *slog.Logger
}

type watchKey struct {
	binding  c.BindingID
	dispatch c.DispatchID
}

// Adapter provides the DSH operations and uses the Collector sink for
// Deliveries turned into evidence. It never reads Relay storage.
type Adapter struct {
	cfg        Config
	client     *hostClient
	lifetime   context.Context
	cancel     context.CancelFunc
	closeOnce  sync.Once
	wg         sync.WaitGroup
	mu         sync.Mutex
	bindings   map[c.BindingID]c.Binding
	watches    map[watchKey]*watch
	finished   map[watchKey]struct{}
	reportSeen map[c.RequestID]struct{}
}

// New validates configuration and creates an adapter. Call Close when the
// communication process detaches or shuts down.
func New(cfg Config) (*Adapter, error) {
	if strings.TrimSpace(cfg.SocketPath) == "" {
		return nil, errors.New("dsh: SocketPath is required")
	}
	if cfg.Collector == nil {
		return nil, errors.New("dsh: Collector is required")
	}
	if cfg.MaxFrameBytes == 0 {
		cfg.MaxFrameBytes = defaultMaxFrameBytes
	} else if cfg.MaxFrameBytes < 0 || cfg.MaxFrameBytes > 64<<20 {
		return nil, errors.New("dsh: MaxFrameBytes is out of range")
	}
	if cfg.RequestTimeout <= 0 {
		cfg.RequestTimeout = 5 * time.Second
	}
	if cfg.PollInterval <= 0 {
		cfg.PollInterval = 500 * time.Millisecond
	}
	if cfg.RetryDelay <= 0 {
		cfg.RetryDelay = 500 * time.Millisecond
	}
	if cfg.MaxRetryDelay <= 0 {
		cfg.MaxRetryDelay = 5 * time.Second
	}
	if cfg.MaxRetryDelay < cfg.RetryDelay {
		cfg.MaxRetryDelay = cfg.RetryDelay
	}
	lifetime, cancel := context.WithCancel(context.Background())
	a := &Adapter{
		cfg:        cfg,
		client:     newHostClient(cfg),
		lifetime:   lifetime,
		cancel:     cancel,
		bindings:   make(map[c.BindingID]c.Binding),
		watches:    make(map[watchKey]*watch),
		finished:   make(map[watchKey]struct{}),
		reportSeen: make(map[c.RequestID]struct{}),
	}
	return a, nil
}

// Close cancels polling and pending collection/report retries and waits for
// their goroutines to exit. It is idempotent.
func (a *Adapter) Close() error {
	if a == nil {
		return nil
	}
	a.closeOnce.Do(func() {
		a.cancel()
		a.wg.Wait()
	})
	return nil
}

func (a *Adapter) log(level slog.Level, msg string, args ...any) {
	if a == nil || a.cfg.Logger == nil {
		return
	}
	a.cfg.Logger.Log(context.Background(), level, msg, args...)
}

func (a *Adapter) rememberBinding(b c.Binding) bool {
	a.mu.Lock()
	defer a.mu.Unlock()
	if existing, ok := a.bindings[b.BindingID]; ok {
		return existing.Session == b.Session
	}
	a.bindings[b.BindingID] = b
	return true
}

// RememberBinding lets the integrator restore a binding routing entry from
// trusted Core state after adapter recreation. It does not verify the host.
func (a *Adapter) RememberBinding(b c.Binding) error {
	if err := validateBinding(b); err != nil {
		return err
	}
	if !a.rememberBinding(b) {
		return c.Failure(c.Forbidden)
	}
	return nil
}

func (a *Adapter) binding(id c.BindingID) (c.Binding, bool) {
	a.mu.Lock()
	defer a.mu.Unlock()
	b, ok := a.bindings[id]
	return b, ok
}

// Verify checks host identity through the plugin and records the trusted
// binding route for later Dispatch/Recover calls that carry no session.
func (a *Adapter) Verify(ctx context.Context, _ c.RequestID, b c.Binding) error {
	if err := validateBinding(b); err != nil {
		return err
	}
	if !a.rememberBinding(b) {
		return c.Failure(c.Forbidden)
	}
	var out struct{}
	result := a.client.call(ctx, "verify", sessionParams{BindingID: string(b.BindingID), Session: b.Session}, &out)
	if result.fault != nil {
		a.log(slog.LevelWarn, "dsh verify", "binding_id", string(b.BindingID), "error_code", string(result.fault.Code))
		return result.fault
	}
	if result.err != nil {
		if detectOffline(a.cfg.SocketPath).explicit {
			return ErrHostOffline
		}
		return c.Failure(c.Unavailable)
	}
	return nil
}

// Inspect reads passive host state without loading or waking a session.
func (a *Adapter) Inspect(ctx context.Context, _ c.RequestID, b c.Binding) (c.SessionState, error) {
	if err := validateBinding(b); err != nil {
		return "", err
	}
	if !a.rememberBinding(b) {
		return "", c.Failure(c.Forbidden)
	}
	var out inspectResult
	result := a.client.call(ctx, "inspect", sessionParams{BindingID: string(b.BindingID), Session: b.Session}, &out)
	if result.fault != nil {
		return "", result.fault
	}
	if result.err != nil {
		if detectOffline(a.cfg.SocketPath).explicit {
			return c.Offline, nil
		}
		return "", c.Failure(c.Unavailable)
	}
	if !validState(out.State) {
		return "", c.Failure(c.InvalidRequest)
	}
	return c.SessionState(out.State), nil
}

// Dispatch delivers only the dispatch ID and mode signal to the bound native
// session. It never waits for a model turn to finish.
func (a *Adapter) Dispatch(ctx context.Context, _ c.RequestID, d c.Delivery) (c.Offered, error) {
	if err := validateDelivery(d); err != nil {
		return c.Offered{}, err
	}
	b, ok := a.binding(d.BindingID)
	if !ok {
		return c.Offered{}, c.Failure(c.Forbidden)
	}
	params := dispatchParams{
		BindingID:  string(d.BindingID),
		Session:    b.Session,
		DispatchID: string(d.DispatchID),
		Mode:       c.ModeDispatch,
	}
	var res offeredResult
	result := a.client.call(ctx, "dispatch", params, &res)
	if result.fault != nil {
		return c.Offered{}, result.fault
	}
	if result.err != nil {
		if result.sent {
			return c.Offered{}, c.Failure(c.OutcomeUnknown)
		}
		return c.Offered{}, c.Failure(c.Unavailable)
	}
	offered, err := validateOffered(d, res)
	if err != nil {
		return c.Offered{}, err
	}
	if offered.Disposition == c.Received {
		a.ensureWatch(b, d, c.ModeDispatch, offered.PromptID, nil)
	}
	return offered, nil
}

// Resume sends a new dispatch ID that only carries the continuation mode. The
// previous dispatch association stays in plugin/core metadata, never the signal.
func (a *Adapter) Resume(ctx context.Context, _ c.RequestID, in c.ResumeInput) (c.Offered, error) {
	if err := validateDelivery(in.Delivery); err != nil {
		return c.Offered{}, err
	}
	if in.Previous == "" || in.Previous == in.DispatchID {
		return c.Offered{}, c.Failure(c.InvalidRequest)
	}
	b, ok := a.binding(in.BindingID)
	if !ok {
		return c.Offered{}, c.Failure(c.Forbidden)
	}
	params := resumeParams{
		BindingID:          string(in.BindingID),
		Session:            b.Session,
		DispatchID:         string(in.DispatchID),
		PreviousDispatchID: string(in.Previous),
	}
	var res offeredResult
	result := a.client.call(ctx, "resume", params, &res)
	if result.fault != nil {
		return c.Offered{}, result.fault
	}
	if result.err != nil {
		if result.sent {
			return c.Offered{}, c.Failure(c.OutcomeUnknown)
		}
		return c.Offered{}, c.Failure(c.Unavailable)
	}
	offered, err := validateOffered(in.Delivery, res)
	if err != nil {
		return c.Offered{}, err
	}
	if offered.Disposition == c.Received {
		a.ensureWatch(b, in.Delivery, c.ModeResume, offered.PromptID, nil)
	}
	return offered, nil
}

// Recover only checks the original dispatch and restores evidence collection.
// It never sends a signal, calls accept, or starts a model turn.
func (a *Adapter) Recover(ctx context.Context, _ c.RequestID, d c.Delivery) (c.Observation, error) {
	if err := validateDelivery(d); err != nil {
		return c.Observation{}, err
	}
	b, ok := a.binding(d.BindingID)
	if !ok {
		return c.Observation{}, c.Failure(c.Forbidden)
	}
	var ev evidenceResult
	params := evidenceParams{BindingID: string(d.BindingID), Session: b.Session, DispatchID: string(d.DispatchID)}
	result := a.client.call(ctx, "evidence", params, &ev)
	if result.fault != nil {
		return c.Observation{}, result.fault
	}
	if result.err != nil {
		offline := detectOffline(a.cfg.SocketPath)
		if offline.explicit {
			a.enqueueReport(b, d, c.HostOffline, offline.fingerprint)
			return c.Observation{DispatchID: d.DispatchID, Observation: "offline"}, nil
		}
		return c.Observation{}, c.Failure(c.Unavailable)
	}
	if err := ev.validate(d.DispatchID); err != nil {
		return c.Observation{}, err
	}
	mode := ev.Mode
	promptID := ev.PromptID
	if ev.Terminal != nil {
		mode = ev.Terminal.Mode
		promptID = ev.Terminal.PromptID
	}
	if ev.Observation == "offline" {
		fingerprint := "offline"
		if offline := detectOffline(a.cfg.SocketPath); offline.explicit {
			fingerprint = offline.fingerprint
		}
		a.enqueueReport(b, d, c.HostOffline, fingerprint)
	}
	if ev.AwaitingApproval {
		a.enqueueReport(b, d, c.AwaitingApproval, ev.ApprovalEpisode)
	}
	if ev.CollectionBlocked {
		a.enqueueReport(b, d, c.CollectionBlocked, ev.Reason)
	}
	if validMode(mode) && (ev.Observation == "received" || ev.Observation == "running" ||
		ev.Observation == "completed" || ev.Observation == "stopped") {
		copyEv := ev
		a.ensureWatch(b, d, mode, promptID, &copyEv)
	}
	return c.Observation{DispatchID: d.DispatchID, Observation: ev.Observation, Mode: ev.Mode}, nil
}

// CloseIngress runs after the slot has drained all terminal calls. Outstanding
// watches lose their collector on a listener failure. Retain original IDs and
// report that fact, unless the shared link is gone and Core will reconcile.
func (a *Adapter) CloseIngress(ctx context.Context) error {
	a.mu.Lock()
	pending := make([]*watch, 0, len(a.watches))
	for _, w := range a.watches {
		pending = append(pending, w)
	}
	a.mu.Unlock()
	a.Close()
	var failed error
	for _, w := range pending {
		if ctx.Err() != nil {
			break
		}
		if _, done := a.finished[w.key]; done {
			continue
		}
		id := deriveRequestID("ingress", string(w.delivery.BindingID), string(w.delivery.DispatchID), rand.Text())
		event := c.Event{Delivery: w.delivery, Kind: c.CollectionBlocked}
		for attempt := 0; attempt < 2; attempt++ {
			call, cancel := context.WithTimeout(ctx, a.cfg.RequestTimeout)
			err := a.cfg.Collector.Report(call, id, w.binding.Session, event)
			cancel()
			if err == nil || permanentError(err) || ctx.Err() != nil {
				break
			}
			if attempt == 1 {
				failed = err
			}
		}
	}
	return failed
}
