package core

import (
	"time"

	c "github.com/lvxinrong/squid-relay/internal/contract"
)

type Workspace struct {
	ID      c.WorkspaceID `json:"workspace_id"`
	Project string        `json:"project"`
}
type Board struct {
	Reminder Reminder `json:"reminder,omitzero"`
	// An explicit offline preflight can close its attempt without clearing the fault.
	Offline c.DispatchID `json:"offline_dispatch_id,omitempty"`
	c.BoardRef
	c.BoardSpec
	Worker   c.WorkerID   `json:"worker_id,omitempty"`
	Current  c.TaskID     `json:"current_task_id,omitempty"`
	Round    c.RoundID    `json:"current_round_id,omitempty"`
	Assigned c.TaskID     `json:"assigned_task_id,omitempty"`
	Pending  c.DispatchID `json:"pending_dispatch_id,omitempty"`
}
type Worker struct {
	c.WorkerRef
	c.Registration
	Status     string     `json:"status"`
	Binding    *c.Binding `json:"binding,omitempty"`
	Unresolved bool       `json:"unresolved,omitempty"`
	Reason     string     `json:"reason,omitempty"`
}
type RegistrationResult struct {
	Worker
	Code string `json:"code"`
}
type Task struct {
	c.TaskRef
	Board    c.BoardID `json:"board_id,omitempty"`
	Round    c.RoundID `json:"round_id"`
	Status   string    `json:"status"`
	Cancel   bool      `json:"cancel_requested,omitempty"`
	Archived bool      `json:"archived,omitempty"`
}
type Round struct {
	c.Revision                // material revision
	StateVersion uint64       `json:"state_version"`
	Status       string       `json:"status"`
	Binding      c.BindingID  `json:"binding_id,omitempty"`
	Accepted     c.DispatchID `json:"accepted_dispatch_id,omitempty"`
	ReplyVersion string       `json:"reply_version,omitempty"`
	Reason       string       `json:"reason,omitempty"`
	Next         c.RoundID    `json:"next_round_id,omitempty"`
	Decision     c.Decision   `json:"decision,omitempty"`
}
type RoundView struct {
	Round
	Material c.Material `json:"material"`
	Receipt  *c.Receipt `json:"receipt,omitempty"`
	Review   *c.Review  `json:"review,omitempty"`
}

// Dispatch includes Receipt only on dispatch.get. This keeps prior
// interruption evidence accessible after the round moves on to a resume.
type Dispatch struct {
	Receipt *c.Receipt `json:"receipt,omitempty"`
	c.Delivery
	c.Revision
	Board       c.BoardID    `json:"board_id"`
	Worker      c.WorkerID   `json:"worker_id"`
	Previous    c.DispatchID `json:"previous_dispatch_id,omitempty"`
	Status      string       `json:"status"`
	Pending     bool         `json:"pending"`
	Prompt      string       `json:"prompt_id,omitempty"`
	ReceivedAt  time.Time    `json:"received_at,omitzero"`
	Observation string       `json:"observation,omitempty"`
	Reasons     Reasons      `json:"reasons,omitzero"`
	Alert       c.EventKind  `json:"alert,omitempty"`
}
type Overview struct {
	Boards  []Board        `json:"boards"`
	Reviews []c.RoundID    `json:"pending_review"`
	Alerts  []c.DispatchID `json:"alerts"`
}

const (
	draft         = "draft"
	running       = "running"
	pendingReview = "pending_review"
	approved      = "approved"
	canceled      = "canceled"
	aborted       = "aborted"
	interrupted   = "interrupted"
	failed        = "error"
	inspecting    = "inspecting"
	offered       = "awaiting_accept"
	unresolved    = "unresolved"
	bound         = "bound"
	closing       = "closing"
	unbound       = "unbound"
)

func (t Task) closed() bool { return t.Status == approved || t.Status == canceled }
func (d *Dispatch) end(status string, b *Board) {
	d.Status = status
	d.Pending = false
	d.Alert = ""
	d.Reasons = Reasons{}
	b.Pending = ""
}
