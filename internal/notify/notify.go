// Package notify adapts Core reminders to the local desktop. Core decides
// when to notify and owns persistent deduplication across process restarts.
package notify

import (
	"context"
	"os/exec"
	"sync"

	c "github.com/lvxinrong/squid-relay/internal/contract"
)

// These are internal reminder kinds, not new Gateway report methods.
const (
	AcceptTimeout c.EventKind = "accept_timeout"
	ReviewPending c.EventKind = "review_pending"
)

var summaries = map[c.EventKind]string{
	AcceptTimeout:       "投递尚未接单，请到工作区核实。",
	ReviewPending:       "有新交付待审阅，请到工作区查看。",
	c.AwaitingApproval:  "有操作等待授权，请在原客户端处理。",
	c.HostOffline:       "宿主离线，请恢复客户端后核实原投递。",
	c.CollectionBlocked: "收件受阻，请核实原投递。",
	c.AcceptBlocked:     "接单受阻，请到工作区查看。",
	c.InjectionBlocked:  "材料注入受阻，请到工作区查看。",
}

// Wait identifies one outstanding reminder. Independent approvals on the
// same dispatch use different IDs. No task, answer or diagnostic is accepted.
type Wait struct {
	Workspace c.WorkspaceID
	ID        string
	Kind      c.EventKind
}

type Desktop struct {
	Show   func(context.Context, string, string) error
	active sync.Map
}

// Notify suppresses repeated reports while the wait is outstanding. Run
// outside the Core consumer. Failed presentations may be retried explicitly.
func (d *Desktop) Notify(ctx context.Context, w Wait) error {
	message, ok := summaries[w.Kind]
	if !ok || w.Workspace == "" || w.ID == "" {
		return c.Failure(c.InvalidRequest)
	}
	if d.Show == nil {
		return c.Failure(c.Unavailable)
	}
	attempt := new(byte)
	if _, loaded := d.active.LoadOrStore(w, attempt); loaded {
		return nil
	}
	if err := d.Show(ctx, "Squid Relay", message); err != nil {
		// A late failure must not clear a newer presentation after Resolve.
		d.active.CompareAndDelete(w, attempt)
		return c.Failure(c.Unavailable)
	}
	return nil
}

func (d *Desktop) Resolve(w Wait) { d.active.Delete(w) }

// ShowMac passes text as data to a fixed script, without shell expansion.
func ShowMac(ctx context.Context, title, message string) error {
	const script = `on run argv
display notification (item 2 of argv) with title (item 1 of argv)
end run`
	return exec.CommandContext(ctx, "/usr/bin/osascript", "-e", script, title, message).Run()
}
