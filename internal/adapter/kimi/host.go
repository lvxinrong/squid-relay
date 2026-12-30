package kimi

import (
	"context"
	"errors"

	c "github.com/lvxinrong/squid-relay/internal/contract"
)

var (
	ErrBusy       = errors.New("kimi session busy")
	ErrOffline    = errors.New("kimi host offline")
	ErrMissing    = errors.New("kimi session missing")
	ErrUncertain  = errors.New("kimi host outcome unknown")
	ErrConflict   = errors.New("kimi host evidence conflict")
	ErrPermission = errors.New("kimi host permission denied")
)

type Offer struct {
	Delivery c.Delivery
	Resume   bool
	Signal   string
}

type Turn struct {
	ID      string     `json:"turn_id"`
	Kind    string     `json:"kind"`
	Status  string     `json:"status"`
	Outcome string     `json:"outcome"`
	Items   []TurnItem `json:"items"`
}

type TurnItem struct {
	Type      string   `json:"type"`
	Status    string   `json:"status,omitempty"`
	Text      string   `json:"text,omitempty"`
	PromptIDs []string `json:"prompt_ids,omitempty"`
}

// Host exposes immediate observations and transport receipt. Offer must never
// wait for the model turn to finish. Turns is read-only and scoped to one main
// agent in one explicitly bound session.
type Host interface {
	Verify(context.Context, c.Session) error
	Inspect(context.Context, c.Session) (c.SessionState, error)
	Offer(context.Context, c.Session, Offer) (c.Offered, error)
	Turns(context.Context, c.Session) ([]Turn, error)
}
