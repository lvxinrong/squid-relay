// Package fixtures supplies synthetic RL-107 inputs for offline tests only.
// It deliberately has no dependency on supervisor, ipc, sqlite or host SDKs.
package fixtures

import (
	"context"
	"encoding/json/jsontext"

	c "github.com/lvxinrong/squid-relay/internal/contract"
	"github.com/lvxinrong/squid-relay/internal/core"
)

// Link is the receiving side of the synchronous supervisor callbacks.
// Consumers can assert their *core.Engine against this test interface.
type Link interface {
	Attach(context.Context, uint64, core.TerminalAdapter) error
	Detach(context.Context, uint64) error
}

type LinkStep struct {
	Action  string
	Epoch   uint64
	Reject  c.Code
	Current uint64
}

// LinkSteps is a single ordered scenario. Reuse one live proxy per epoch.
// Cancel the link before detach and use a separate live cleanup context.
func LinkSteps() []LinkStep {
	return []LinkStep{
		{"attach", 0, c.InvalidRequest, 0},
		{"attach", 7, "", 7},
		{"attach", 7, "", 7},
		{"attach", 9, c.Conflict, 7},
		{"detach", 7, "", 0},
		{"detach", 7, "", 0},
		{"attach", 7, c.Conflict, 0},
		{"attach", 12, "", 12},
		{"detach", 7, "", 12},
		{"attach", 8, c.Conflict, 12},
		{"detach", 12, "", 0},
	}
}

// PluginFrame is a fixture for the private Hook socket, never a contract.Request
// or a general IPC envelope. Session comes from the host each time.
type PluginFrame struct {
	Session c.Session      `json:"session"`
	Request jsontext.Value `json:"request"`
}

func Session() c.Session {
	return c.Session{Terminal: "kimi-code", Host: "H1", Project: "/fixture/worker", SessionID: "S1"}
}

// The two independent sources stay separate even in negative tests.
func HostTurn() c.TurnEvidence {
	return c.TurnEvidence{Delivery: c.Delivery{BindingID: "B1", DispatchID: "D2"},
		ID: "T2", Outcome: c.Replied, PromptID: "D2", Mode: c.ModeResume}
}
func Submission() c.Receipt {
	return c.Receipt{Delivery: c.Delivery{BindingID: "B1", DispatchID: "D2"},
		TurnID: "T2", Outcome: c.Replied, Answer: "  original\n"}
}

// Credentials is an immutable test lookup for the MCP Verify callback.
// It has no registration side effects. Use only synthetic credentials.
type Credentials map[string]c.WorkspaceID

func (tokens Credentials) Verify(ctx context.Context, bearer string) (c.WorkspaceID, error) {
	if err := ctx.Err(); err != nil {
		return "", err
	}
	if bearer == "" || tokens[bearer] == "" {
		return "", c.Failure(c.Forbidden)
	}
	return tokens[bearer], nil
}

// NotifyFunc is a stateless sink. Tests choose success or failure per attempt.
// The Core owns episode tracking, persistence, serialization and retries.
type NotifyFunc func(context.Context, c.WorkspaceID, c.WorkerID) error

func (f NotifyFunc) Notify(ctx context.Context, workspace c.WorkspaceID, worker c.WorkerID) error {
	return f(ctx, workspace, worker)
}
