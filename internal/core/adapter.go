// Package core owns the decisions. Its transport implementation must run
// these operations off the single consumer and enqueue their results.
package core

import (
	"context"
	"errors"

	c "github.com/lvxinrong/squid-relay/internal/contract"
)

// ErrHostOffline means Verify positively identified an offline host.
// Transport failures and missing credentials are not evidence of this.
var ErrHostOffline = errors.New("host offline")

// TerminalAdapter returns a transport observation, never the final answer.
// No method may wait for a model turn to finish. In particular Recover only
// probes the original dispatch and must not start a new execution.
type TerminalAdapter interface {
	Verify(context.Context, c.RequestID, c.Binding) error
	Inspect(context.Context, c.RequestID, c.Binding) (c.SessionState, error)
	Dispatch(context.Context, c.RequestID, c.Target) (c.Offered, error)
	Recover(context.Context, c.RequestID, c.Target) (c.Observation, error)
	Resume(context.Context, c.RequestID, c.TargetResume) (c.Offered, error)
}
