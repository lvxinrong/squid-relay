//go:build rl107i2 && rl107i3

package rl107_test

import (
	"crypto/sha256"
	"fmt"
	"os"
	"path/filepath"
	"testing"

	"github.com/lvxinrong/squid-relay/internal/adapter/kimi"
	c "github.com/lvxinrong/squid-relay/internal/contract"
	"github.com/lvxinrong/squid-relay/internal/core"
)

func (x *trial3) notice(n int) {
	x.t.Helper()
	x.wait("display", n)
	eventually(x.t, "persisted notification", func() bool { return x.boardState().Reminder.Notified })
}

func TestI3NoInjection(t *testing.T) {
	for _, mode := range []string{"missing", "digest", "hook", "accept-reply"} {
		t.Run(mode, func(t *testing.T) {
			x := setup3(t)
			var attachment string
			if mode == "missing" || mode == "digest" {
				// Stage a test-only content-addressed file, then lose it after preflight.
				data := []byte("private attachment")
				ref := fmt.Sprintf("%x", sha256.Sum256(data))
				dir := filepath.Join(x.dir, "data", "attachments", fmt.Sprintf("%x", sha256.Sum256([]byte(x.account.ID))))
				must(t, os.MkdirAll(dir, 0700))
				attachment = filepath.Join(dir, ref)
				must(t, os.WriteFile(attachment, data, 0600))
				x.round = call[core.Round](t, x.s, "task.update", c.UpdateTask{TaskRef: c.TaskRef{TaskID: x.round.TaskID}, Draft: c.Draft{Body: material3, Attachments: []string{ref}}})
				x.request = prepare(t, "dispatch.send", x.round.Revision)
			}
			p := x.deliver()
			switch mode {
			case "missing":
				must(t, os.Rename(attachment, attachment+".held"))
			case "digest":
				must(t, os.WriteFile(attachment, []byte("changed"), 0600))
			case "hook":
				x.write("state/deliveries", "cannot create a claim under a file")
			case "accept-reply":
				x.hold("after-accept")
			}
			x.hook(x.k.target, p.signal, 2, "")
			displays := 0
			if mode == "accept-reply" {
				x.hit("after-accept")
				x.release("after-accept")
				x.wait("reported", 1)
				x.notice(1)
				displays = 1
				d := x.get()
				b := x.boardState()
				if d.DispatchID != x.ref.DispatchID || !d.Pending || d.Status != "running" || d.Receipt != nil ||
					b.Pending != d.DispatchID || b.Current != x.round.TaskID {
					t.Fatal("lost accepted dispatch after reply loss")
				}
				if !d.Reasons.Injection || d.Reasons.Accept || d.Alert != c.InjectionBlocked ||
					b.Reminder.ID == "" || !b.Reminder.Notified || b.Reminder.Worker != x.worker.WorkerID {
					t.Fatal("missing injection_blocked or durable worker reminder")
				}
				t.Logf("pending=%v status=%s alert=%s notified=%v", d.Pending, d.Status, d.Alert, b.Reminder.Notified)
			} else {
				d := x.get()
				if d.Status != "awaiting_accept" || x.boardState().Current != "" {
					t.Fatal("failed injection advanced board")
				}
				if mode != "hook" {
					if !d.Reasons.Accept {
						t.Fatal("missing accept_blocked")
					}
					displays = 1
					x.notice(1)
				}
			}
			x.hook(x.k.target, p.signal, 2, "")
			x.summary(1, 3, 0, 0, 0, displays)
			if mode == "accept-reply" && (x.rows("event") != 1 || x.count("submissions") != 0) {
				t.Fatal("expected one injection incident and no Submit after duplicate signal")
			}
		})
	}
}

func TestI3Busy(t *testing.T) {
	for _, n := range []int{2, 3} {
		t.Run([]string{"", "", "inspect", "final"}[n], func(t *testing.T) {
			x := setup3(t)
			x.k.update(func() { x.k.busyAt = x.k.counts.sessions + n })
			x.send()
			eventually(t, "rejected", func() bool { return x.get().Status == "rejected" })
			if x.k.snapshot().sessions != x.k.busyAt {
				t.Fatal("wrong busy boundary")
			}
			x.summary(0, 1, 0, 0, 0, 0)
		})
	}
}

func TestI3QueuedHostIsIneligible(t *testing.T) {
	x := setup3(t)
	// Negative control: the host becomes busy after the final check and
	// acknowledges a queued request. This host must fail P7 qualification.
	x.k.update(func() { x.k.enqueue = true })
	x.send()
	eventually(t, "queued receipt", func() bool { return !x.get().ReceivedAt.IsZero() })
	if len(x.k.offers) != 0 || x.k.snapshot().queued != 1 || x.get().Status != "awaiting_accept" {
		t.Fatal("queue counterexample missing")
	}
	x.k.update(func() { x.k.activity = "idle"; x.k.offers <- x.k.held })
	x.finish(x.launch(x.take(false), false))
	t.Log("P7 negative control: delayed start after busy -> idle, host ineligible")
	x.summary(1, 2, 1, 1, 0, 0)
}
func TestI3LostPUT(t *testing.T) {
	x := setup3(t)
	x.k.update(func() { x.k.lose = true })
	p := x.deliver()
	eventually(t, "unknown outcome", func() bool { d := x.get(); return d.Pending && d.Observation == "unknown" && d.Reasons.Collection })
	x.notice(1)
	if runCall[core.Dispatch](t, x.s, x.request).DispatchID != x.ref.DispatchID {
		t.Fatal("changed dispatch")
	}
	x.finish(x.launch(p, false))
	if x.boardState().Reminder.ID != "" {
		t.Fatal("stale incident")
	}
	x.summary(1, 2, 1, 1, 0, 1)
}
func TestI3Evidence(t *testing.T) {
	for _, bad := range []string{"signal", "two-answers", "mixed-input", "duplicate-turn", "wrong-mode", "empty-turn", "outside-history"} {
		t.Run(bad, func(t *testing.T) {
			x := setup3(t)
			v := x.launch(x.deliver(), false)
			wrong := ended(v, "completed")
			wrong.Items = append([]kimi.TurnItem(nil), wrong.Items...)
			turns := []kimi.Turn{wrong}
			switch bad {
			case "signal":
				wrong.Items[0].Text += " extra"
			case "wrong-mode":
				wrong.Items[0].Text = "[SQUID-RELAY:RESUME:V1:" + string(x.ref.DispatchID) + "]"
			case "empty-turn":
				turns[0].ID = ""
			case "two-answers":
				turns[0].Items = append(wrong.Items, wrong.Items[1])
			case "mixed-input":
				wrong.Items[0].PromptIDs = append(wrong.Items[0].PromptIDs, "other")
			case "duplicate-turn":
				turns = append(turns, wrong)
			case "outside-history":
				turns = make([]kimi.Turn, 6)
				for i := range turns {
					turns[i] = wrong
					turns[i].ID = fmt.Sprint(i)
					turns[i].Items = []kimi.TurnItem{{Type: "user_message", PromptIDs: []string{fmt.Sprint(i)}}, wrong.Items[1]}
				}
			}
			x.k.update(func() { x.k.turns = turns; x.k.activity = "idle" })
			// A fresh adapter has no prior offer cache or inferred mode.
			x.replaceChild()
			x.s = x.connect(x.account)
			x.notice(1)
			if d := x.get(); d.Receipt != nil || !d.Pending || d.Status != "running" || !d.Reasons.Collection {
				t.Fatal("unsupported answer accepted")
			}
			if x.count("submissions") != 0 && bad != "wrong-mode" {
				t.Fatal("unexpected submit")
			}
			x.summary(1, 2, 1, 0, 0, 1)
		})
	}
}
