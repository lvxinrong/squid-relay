package kimi

import (
	"path/filepath"
	"sync"

	c "github.com/lvxinrong/squid-relay/internal/contract"
)

// Registry associates Core-authorized binding IDs with host addressing data.
// It grants no authorization by itself; Core remains the authority.
type Registry struct {
	mu       sync.RWMutex
	bindings map[c.BindingID]c.Session
}

func NewRegistry() *Registry {
	return &Registry{bindings: make(map[c.BindingID]c.Session)}
}

func validSession(session c.Session) bool {
	return session.Terminal != "" && session.Host != "" && session.SessionID != "" && filepath.IsAbs(session.Project)
}

func (r *Registry) Remember(b c.Binding) error {
	if b.BindingID == "" || !validSession(b.Session) {
		return c.Failure(c.InvalidRequest)
	}
	r.mu.Lock()
	defer r.mu.Unlock()
	if old, ok := r.bindings[b.BindingID]; ok && old != b.Session {
		return c.Failure(c.Conflict)
	}
	if r.bindings == nil {
		r.bindings = make(map[c.BindingID]c.Session)
	}
	r.bindings[b.BindingID] = b.Session
	return nil
}

func (r *Registry) Session(id c.BindingID) (c.Session, error) {
	r.mu.RLock()
	defer r.mu.RUnlock()
	s, ok := r.bindings[id]
	if !ok {
		return c.Session{}, c.Failure(c.Unavailable)
	}
	return s, nil
}
