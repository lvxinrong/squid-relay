package contract

import "strings"

// Manager commands are scoped by the ingress credential. There is deliberately
// no caller, workspace override or force flag in any of these bodies.
type BoardRef struct {
	BoardID BoardID `json:"board_id"`
}
type WorkerRef struct {
	WorkerID WorkerID `json:"worker_id"`
}
type TaskRef struct {
	TaskID TaskID `json:"task_id"`
}
type RoundRef struct {
	RoundID RoundID `json:"round_id"`
}
type DispatchRef struct {
	DispatchID DispatchID `json:"dispatch_id"`
}

type BoardSpec struct {
	Name        string `json:"name"`
	Description string `json:"description,omitempty"`
}

type UpdateBoard struct {
	BoardRef
	BoardSpec
}

type Registration struct {
	BoardRef
	Terminal string `json:"terminal_type"`
	Project  string `json:"project"`
}

type Draft struct {
	Body        string   `json:"body"`
	Attachments []string `json:"attachment_refs,omitempty"`
}

type UpdateTask struct {
	TaskRef
	Draft
}

type Assignment struct {
	TaskRef
	BoardRef
}

type RoundAction struct {
	RoundRef
	Reason string `json:"reason"`
}

// The table doubles as the allowlist and shape check. Core is responsible
// for semantic validation, such as whether a given draft can still be sent.
var managerCommands = map[Method]func([]byte) error{
	"workspace.get":      empty,
	"workspace.overview": empty,

	"board.create": checked(BoardSpec.valid),
	"board.get":    checked(BoardRef.valid),
	"board.list":   empty,
	"board.update": checked(func(b UpdateBoard) bool { return b.BoardRef.valid() && b.BoardSpec.valid() }),

	"worker.register":   checked(func(r Registration) bool { return r.BoardRef.valid() && r.Terminal != "" && r.Project != "" }),
	"worker.unregister": checked(WorkerRef.valid),
	"worker.get":        checked(WorkerRef.valid),
	"worker.list":       empty,
	"worker.inspect":    checked(WorkerRef.valid),

	"task.create": checked(Draft.valid),
	"task.update": checked(func(t UpdateTask) bool { return t.TaskRef.valid() && t.Draft.valid() }),
	"task.get":    checked(TaskRef.valid),
	"task.list":   empty,
	"task.assign": checked(func(a Assignment) bool { return a.TaskRef.valid() && a.BoardRef.valid() }),
	"task.cancel": checked(TaskRef.valid),

	"round.get":    checked(RoundRef.valid),
	"round.list":   checked(TaskRef.valid),
	"round.review": checked(Review.valid),
	"round.abort":  checked(RoundAction.valid),
	"round.redo":   checked(RoundAction.valid),

	"dispatch.send":    checked(Revision.valid),
	"dispatch.get":     checked(DispatchRef.valid),
	"dispatch.list":    checked(RoundRef.valid),
	"dispatch.revoke":  checked(DispatchRef.valid),
	"dispatch.recover": checked(DispatchRef.valid),
	"dispatch.resume":  checked(DispatchRef.valid),
}

func empty(raw []byte) error {
	_, err := DecodeObject[struct{}](raw)
	return err
}

func checked[T any](valid func(T) bool) func([]byte) error {
	return func(raw []byte) error {
		v, err := DecodeObject[T](raw)
		if err != nil || !valid(v) {
			return Failure(InvalidRequest)
		}
		return nil
	}
}

func (b BoardRef) valid() bool    { return b.BoardID != "" }
func (w WorkerRef) valid() bool   { return w.WorkerID != "" }
func (t TaskRef) valid() bool     { return t.TaskID != "" }
func (r RoundRef) valid() bool    { return r.RoundID != "" }
func (d DispatchRef) valid() bool { return d.DispatchID != "" }
func (b BoardSpec) valid() bool   { return strings.TrimSpace(b.Name) != "" }
func (d Draft) valid() bool       { return strings.TrimSpace(d.Body) != "" }
func (r RoundAction) valid() bool { return r.RoundRef.valid() && strings.TrimSpace(r.Reason) != "" }
func (r Review) valid() bool {
	return r.Revision.valid() && r.ExpectedStateVersion > 0 && (r.Decision == Approve || r.Decision == Clarify || r.Decision == Rework)
}
