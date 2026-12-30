package core

import (
	"context"
	"encoding/json/jsontext"

	c "github.com/lvxinrong/squid-relay/internal/contract"
)

// A workspace generation covers every object used to decide a transition,
// including negative lookups. Commit compares it before applying any changes.
// Only the consumer may write. It never owns a database transaction.
type Store interface {
	Workspaces(context.Context) ([]c.WorkspaceID, error)
	Generation(context.Context, c.WorkspaceID) (uint64, error)
	Get(context.Context, c.WorkspaceID, Kind, string, any) error
	List(context.Context, c.WorkspaceID, Kind, string, any) error
	Replay(context.Context, c.WorkspaceID, RequestKey) (*Record, error)
	Commit(context.Context, Change) error
	CheckAttachment(context.Context, c.WorkspaceID, string) error
}

type Kind string

const (
	WorkspaceKind Kind = "workspace"
	BoardKind     Kind = "board"
	WorkerKind    Kind = "worker"
	TaskKind      Kind = "task"
	RoundKind     Kind = "round"
	DispatchKind  Kind = "dispatch"
	MaterialKind  Kind = "material"
	ReceiptKind   Kind = "receipt"
	ReviewKind    Kind = "review"
	EventKind     Kind = "event"
)

type RequestKey struct {
	Caller  string
	Binding c.BindingID
	ID      c.RequestID
}
type Record struct {
	RequestKey
	Method c.Method
	Digest string
	Result jsontext.Value
}
type Object struct {
	Kind   Kind
	ID     string
	Parent string
	Value  any
}
type Change struct {
	Workspace  c.WorkspaceID
	Generation uint64
	Objects    []Object
	Request    *Record
	// Attachment references pinned to an immutable material version.
	Material *c.Material
}
