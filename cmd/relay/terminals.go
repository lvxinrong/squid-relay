package main

import (
	"context"
	"log/slog"
	"sync"

	"github.com/lvxinrong/squid-relay/internal/adapter"
	c "github.com/lvxinrong/squid-relay/internal/contract"
	"github.com/lvxinrong/squid-relay/internal/core"
)

// Factories own their listener, configuration and background work. Serve
// returns on cancellation or ingress failure. Close drains the adapter and
// accounts for any lost collection before the next instance can open.
type terminal struct {
	core.TerminalAdapter
	serve func(context.Context) error
	close func(context.Context) error
}
type terminalFactory func(adapter.PluginGateway, adapter.Collector) (*terminal, error)
type registration struct {
	name string
	open terminalFactory
}

// Keep optional top-level config sections beside the static list. Parent
// settings still reject malformed TOML and unrecognized global keys.
type terminalSettings struct {
	Kimi any `toml:"kimi"`
}

func registrations(root string) []registration {
	return []registration{
		kimiRegistration(root),
		dshRegistration(root),
	}
}

// The registry is immutable after construction. Each slot has its own
// initialization attempt. Never keep a second binding -> terminal index.
type terminals map[string]*slot
type slot struct {
	registration
	life    context.Context
	ingress ingress
	log     *slog.Logger

	mu      sync.Mutex
	current *attempt
}
type attempt struct {
	ready, done chan struct{}
	terminal    *terminal
	draining    bool
	calls       sync.WaitGroup
}

func newTerminals(life context.Context, u upstream, log *slog.Logger, entries ...registration) (terminals, error) {
	set := make(terminals)
	for _, r := range entries {
		if r.name == "" || r.open == nil {
			return nil, c.Failure(c.InvalidRequest)
		}
		if set[r.name] != nil {
			return nil, c.Failure(c.Conflict)
		}
		set[r.name] = &slot{registration: r, life: life, ingress: ingress{u, r.name}, log: log}
	}
	return set, nil
}

// Start listeners even without an outstanding dispatch: a previously issued
// binding code may be the first request after a process restart.
func (set terminals) start() {
	for _, s := range set {
		s.mu.Lock()
		s.startLocked()
		s.mu.Unlock()
	}
}
func (s *slot) startLocked() *attempt {
	if s.current == nil {
		a := &attempt{ready: make(chan struct{}), done: make(chan struct{})}
		s.current = a
		go s.run(a)
	}
	return s.current
}

func (s *slot) run(a *attempt) {
	t, err := s.open(pluginGateway{s.ingress}, collector{s.ingress})
	s.mu.Lock()
	if err != nil {
		s.log.Warn("terminal initialization failed", "terminal", s.name)
		s.current = nil
		close(a.ready)
		close(a.done)
		s.mu.Unlock()
		return
	}
	a.terminal = t
	close(a.ready)
	s.mu.Unlock()
	err = t.serve(s.life)
	s.mu.Lock()
	a.draining = true
	s.mu.Unlock()
	if s.life.Err() == nil {
		s.log.Warn("terminal ingress stopped", "terminal", s.name, "returned_error", err != nil)
	}
	a.calls.Wait()
	if err := t.close(s.life); err != nil && s.life.Err() == nil {
		s.log.Error("terminal cleanup failed", "terminal", s.name)
	}
	s.mu.Lock()
	s.current = nil
	close(a.done)
	s.mu.Unlock()
}

// A canceled waiter cannot abort another caller's startup. A failed attempt
// is shared, never retried by a loop. Only a later demand opens a new one.
func (set terminals) acquire(ctx context.Context, name string) (core.TerminalAdapter, func(), error) {
	s := set[name]
	if s == nil {
		return nil, nil, c.Failure(c.Forbidden)
	}
	for {
		s.mu.Lock()
		if ctx.Err() != nil || s.life.Err() != nil {
			s.mu.Unlock()
			return nil, nil, c.Failure(c.Unavailable)
		}
		a := s.startLocked()
		draining := a.draining
		wait := a.ready
		if draining {
			wait = a.done
		}
		s.mu.Unlock()
		select {
		case <-ctx.Done():
			return nil, nil, c.Failure(c.Unavailable)
		case <-s.life.Done():
			return nil, nil, c.Failure(c.Unavailable)
		case <-wait:
		}
		if draining {
			continue
		}
		s.mu.Lock()
		defer s.mu.Unlock()
		if a.terminal == nil || a.draining || ctx.Err() != nil || s.life.Err() != nil {
			return nil, nil, c.Failure(c.Unavailable)
		}
		a.calls.Add(1)
		return a.terminal, a.calls.Done, nil
	}
}

// Called only after life is canceled. No new attempt can be admitted.
func (set terminals) wait() {
	for _, s := range set {
		s.mu.Lock()
		a := s.current
		s.mu.Unlock()
		if a != nil {
			<-a.done
		}
	}
}
