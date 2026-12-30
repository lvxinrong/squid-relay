package core

import (
	"context"
	"crypto/rand"
	"encoding/json/jsontext"
	"errors"
	"sync"
	"time"

	c "github.com/lvxinrong/squid-relay/internal/contract"
)

// Principal is supplied by the authenticated transport, never decoded from
// payload. Submit also requires independent correlation from the host collector.
type Principal struct {
	Caller     c.Caller
	Workspace  c.WorkspaceID
	Connection uint64
	Session    c.Session
	Turn       Turn
}
type Turn struct {
	c.Delivery
	ID       string
	Outcome  c.Outcome
	PromptID string
}

type Config struct {
	Capacity      int
	AcceptTimeout time.Duration
	// Stable, private key supplied by the owner. Codes can be reissued on an
	// authorized register retry without storing plaintext codes or credentials.
	CodeKey []byte
}

// Only the loop touches connection state and schedules effects. Responses
// have a private buffered slot so abandoned clients cannot stop the consumer.
type Engine struct {
	store    Store
	cfg      Config
	queue    chan func()
	failures chan error
	gate     sync.RWMutex
	life     context.Context
	shutdown context.CancelFunc
	done     chan struct{}
	once     sync.Once

	epoch          uint64
	adapter        TerminalAdapter
	link           context.Context
	cancel         context.CancelFunc
	busy           map[sessionKey]bool
	deferredChecks map[sessionKey]func()
}
type sessionKey struct {
	terminal string
	session  c.SessionID
}

func key(b c.Binding) sessionKey { return sessionKey{b.Session.Terminal, b.Session.SessionID} }

func New(s Store, cfg Config) (*Engine, error) {
	if s == nil || cfg.Capacity < 1 || len(cfg.CodeKey) < 32 || cfg.AcceptTimeout < 0 {
		return nil, c.Failure(c.InvalidRequest)
	}
	cfg.CodeKey = append([]byte(nil), cfg.CodeKey...)
	life, shutdown := context.WithCancel(context.Background())
	e := &Engine{
		store: s, cfg: cfg,
		queue: make(chan func(), cfg.Capacity), failures: make(chan error, 1),
		life: life, shutdown: shutdown, done: make(chan struct{}),
	}
	go func() {
		defer close(e.done)
		for f := range e.queue {
			f()
		}
		if e.cancel != nil {
			e.cancel()
		}
	}()
	return e, nil
}

func (e *Engine) Close() {
	e.once.Do(func() {
		e.shutdown()
		e.gate.Lock()
		close(e.queue)
		e.gate.Unlock()
	})
	<-e.done
}

func (e *Engine) enqueue(ctx context.Context, f func()) error {
	e.gate.RLock()
	defer e.gate.RUnlock()
	select {
	case <-e.life.Done():
		return c.Failure(c.Unavailable)
	default:
	}
	select {
	case <-ctx.Done():
		return ctx.Err()
	case <-e.life.Done():
		return c.Failure(c.Unavailable)
	case e.queue <- f:
		return nil
	}
}
func (e *Engine) do(ctx context.Context, fn func() (any, error)) (any, error) {
	type result struct {
		v   any
		err error
	}
	ch := make(chan result, 1)
	if err := e.enqueue(ctx, func() { v, err := fn(); ch <- result{v, err} }); err != nil {
		return nil, err
	}
	select {
	case <-ctx.Done():
		return nil, ctx.Err()
	case r := <-ch:
		return r.v, r.err
	}
}

func (e *Engine) current(epoch uint64) bool {
	select {
	case <-e.life.Done():
		return false
	default:
	}
	return e.adapter != nil && epoch == e.epoch
}

// Connect replaces the current link, fences stale replies and reconciles
// durable pending deliveries. Pass nil on disconnect to stop outbound calls.
func (e *Engine) Connect(ctx context.Context, a TerminalAdapter) (uint64, error) {
	v, err := e.do(ctx, func() (any, error) {
		if e.cancel != nil {
			e.cancel()
		}
		e.epoch++
		e.adapter = a
		e.busy = make(map[sessionKey]bool)
		e.deferredChecks = make(map[sessionKey]func())
		e.link, e.cancel = context.WithCancel(e.life)
		if a != nil {
			if err := e.reconcile(); err != nil {
				e.cancel()
				e.adapter = nil
				return nil, err
			}
		}
		return e.epoch, nil
	})
	if err != nil {
		return 0, err
	}
	return v.(uint64), nil
}

// Handle takes a contract request body and returns the result object. Only
// contract.Fault codes may cross the transport boundary.
func (e *Engine) Handle(ctx context.Context, p Principal, raw []byte) (jsontext.Value, error) {
	if p.Caller == c.Core {
		return nil, c.Failure(c.Forbidden)
	}
	req, err := c.DecodeRequest(p.Caller, raw)
	if err != nil {
		return nil, err
	}
	req.Payload = req.Payload.Clone()
	return e.request(ctx, p, req, false)
}

// Register and ForceUnregister are reserved for the local user CLI.
func (e *Engine) Register(ctx context.Context, id c.RequestID, w Workspace) error {
	return e.local(ctx, id, w.ID, "user.register", w)
}

// ForceUnregister targets the binding confirmed by the user. Never resolve
// a replacement binding on behalf of an earlier confirmation.
func (e *Engine) ForceUnregister(ctx context.Context, id c.RequestID, w c.WorkspaceID, worker c.WorkerID, expected c.BindingID, reason string) error {
	return e.local(ctx, id, w, "user.force", forceInput{Worker: worker, Binding: expected, Reason: reason})
}

func nextID() c.RequestID { return c.RequestID(rand.Text()) }

// launch never waits on a host or enqueues from the consumer itself.
// follow-up work is admitted only after the current session's call completes.
func (e *Engine) launch(b c.Binding, call func(context.Context, TerminalAdapter) func()) {
	epoch, ctx, a := e.epoch, e.link, e.adapter
	if !e.current(epoch) {
		return
	}
	e.busy[key(b)] = true
	go func() {
		if ctx.Err() != nil {
			return
		}
		done := call(ctx, a)
		_ = e.enqueue(ctx, func() {
			if !e.current(epoch) {
				return
			}
			k := key(b)
			delete(e.busy, k)
			onFree := e.deferredChecks[k]
			delete(e.deferredChecks, k)
			done()
			if onFree != nil && !e.busy[k] {
				onFree()
			}
		})
	}()
}

func conflict() error  { return c.Failure(c.Conflict) }
func forbidden() error { return c.Failure(c.Forbidden) }
func busy() error      { return c.Failure(c.WorkerBusy) }
func invalid() error   { return c.Failure(c.InvalidRequest) }
func fault(err error) error {
	var f *c.Fault
	if errors.As(err, &f) {
		return c.Failure(f.Code)
	}
	return c.Failure(c.Internal)
}
