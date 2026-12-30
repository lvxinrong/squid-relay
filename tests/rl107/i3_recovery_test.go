//go:build rl107i2 && rl107i3

package rl107_test

import (
	"database/sql"
	"path/filepath"
	"strings"
	"syscall"
	"testing"
	"time"

	c "github.com/lvxinrong/squid-relay/internal/contract"
	"github.com/lvxinrong/squid-relay/internal/core"
)

func TestI3SubmitLoss(t *testing.T) {
	for _, stage := range []string{"before-submit", "after-submit"} {
		t.Run(stage, func(t *testing.T) {
			x := setup3(t)
			v := x.launch(x.deliver(), false)
			x.hold(stage)
			x.publish(ended(v, "completed"))
			x.hit(stage)
			old := x.current
			x.signal(old.parent, syscall.SIGKILL)
			x.gone(old)
			x.current = ids{}
			x.release(stage)
			atCrash := x.rows("receipt")
			t.Logf("at crash receipts=%d", atCrash)
			if (stage == "before-submit" && atCrash != 0) || (stage == "after-submit" && atCrash != 1) {
				t.Fatal("wrong commit boundary")
			}
			x.start()
			// Observe autonomous recovery before creating another MCP session.

			eventually(t, "Submit committed", func() bool { return strings.Contains(read(x.file("commits")), "submit\n") })
			x.s = x.connect(x.account)
			x.received(v, c.Replied)
			ids := strings.Fields(read(x.file("submissions")))
			if len(ids) != 2-atCrash || ids[0] != ids[len(ids)-1] {
				t.Fatal("unexpected resubmission")
			}
			x.summary(1, 2, 1, 1, 0, 0)
		})
	}
}

func TestI3Offline(t *testing.T) {
	for _, mode := range []string{"same-before", "same-after", "rebuilt-before", "rebuilt-after"} {
		t.Run(mode, func(t *testing.T) {
			x := setup3(t)
			v := x.launch(x.deliver(), false)
			lose := "lose-" + strings.Split(mode, "-")[1]
			x.write(lose, "")
			// Fence the old process before switching /turns to HTTP 503. Session
			// verification stays reachable, so the rebuilt Adapter performs Recover.
			if strings.HasPrefix(mode, "rebuilt") {
				old := x.current
				x.signal(old.child, syscall.SIGKILL)
				eventually(t, "old child exited", func() bool { return dead(old.child) })
				x.k.update(func() { x.k.offline = true })
				x.replaced(old)
			} else {
				x.k.update(func() { x.k.offline = true })
			}
			x.wait("reports", 1)
			atFailure := x.k.snapshot()
			x.wait("reported", 1)
			// Include a whole polling period after acknowledgement.
			time.Sleep(1400 * time.Millisecond)
			ids := strings.Fields(read(x.file("reports")))
			if len(ids) != 2 || ids[0] != ids[1] || exists(x.file(lose)) || x.k.snapshot() != atFailure {
				t.Fatal("offline retry changed ID, repeated polling or missing fault")
			}
			t.Logf("reports=2 same ID, reads at first failure and after ACK=%d", atFailure.reads)
			x.s = x.connect(x.account)
			x.notice(1)
			if !x.get().Reasons.Offline {
				t.Fatal("lost host_offline")
			}
			// Recover can persist the first offline reason before a lost
			// Report is retried. Count the report ledger independently.
			initial := x.rows("event")
			if initial != 1 {
				t.Fatalf("first outage event rows=%d, want 1", initial)
			}
			x.k.update(func() { x.k.offline = false })
			call[core.Dispatch](t, x.s, "dispatch.recover", x.ref)
			eventually(t, "explicit recovery", func() bool {
				d := x.get()
				return d.Observation == "running" && !d.Reasons.Offline && x.boardState().Reminder.ID == ""
			})
			x.k.update(func() { x.k.offline = true })
			x.wait("reported", 2)
			x.notice(2)
			ids = strings.Fields(read(x.file("reports")))
			if len(ids) != 3 || ids[2] == ids[0] || !x.get().Reasons.Offline {
				t.Fatal("second outage not distinct")
			}
			x.k.update(func() { x.k.offline = false })
			x.publish(ended(v, "completed"))
			call[core.Dispatch](t, x.s, "dispatch.recover", x.ref)
			x.received(v, c.Replied)
			if x.boardState().Reminder.ID != "" {
				t.Fatal("stale reminder")
			}
			x.summary(1, 2, 1, 1, 0, 2)
			final := x.rows("event")
			if final != 2 {
				t.Fatalf("second outage event rows=%d, want 2", final)
			}
			db, err := sql.Open("sqlite", "file:"+filepath.Join(x.dir, "data", "relay.db")+"?mode=ro")
			must(t, err)
			defer db.Close()
			var n int
			must(t, db.QueryRow("SELECT count(*) FROM requests WHERE method='report' AND request_id IN (?,?)", ids[0], ids[2]).Scan(&n))
			if n != 2 || strings.Count(read(x.file("commits")), "report\n") != 2 {
				t.Fatal("wrong durable report IDs")
			}
			t.Logf("distinct reports=%d event rows=%d -> %d", n, initial, final)
		})
	}
}
func TestI3Approval(t *testing.T) {
	x := setup3(t)
	v := x.launch(x.deliver(), false)
	x.k.update(func() { x.k.interaction = "approval" })
	x.notice(1)
	if !x.get().Reasons.Approval {
		t.Fatal("lost approval")
	}
	x.k.update(func() { x.k.interaction = "none" })
	call[core.Dispatch](t, x.s, "dispatch.recover", x.ref)
	eventually(t, "running observation", func() bool { return x.get().Observation == "running" })
	if !x.get().Reasons.Approval {
		t.Fatal("inferred approval release")
	}
	x.finish(v)
	x.summary(1, 2, 1, 1, 0, 1)
}

func TestI3Interrupted(t *testing.T) {
	x := setup3(t)
	v := x.launch(x.deliver(), false)
	x.publish(ended(v, "interrupted"))
	d1 := x.received(v, c.Interrupted)
	x.notice(1)
	first := x.ref
	x.replaceChild()
	x.s = x.connect(x.account)
	if !x.boardState().Reminder.Notified || x.k.snapshot().puts != 1 {
		t.Fatal("lost incident or automatic resume")
	}
	req := prepare(t, "dispatch.resume", first)
	d2 := runCall[core.Dispatch](t, x.s, req)
	if d2.Previous != d1.DispatchID || d2.DispatchID == d1.DispatchID || d2.BindingID != d1.BindingID || d2.Revision != d1.Revision {
		t.Fatal("bad resume lineage")
	}
	x.ref = c.DispatchRef{DispatchID: d2.DispatchID}
	p := x.take(true)
	if runCall[core.Dispatch](t, x.s, req).DispatchID != d2.DispatchID {
		t.Fatal("resume replay changed ID")
	}
	v2 := x.launch(p, true)
	if x.boardState().Reminder.ID != "" {
		t.Fatal("interrupt still open")
	}
	x.hook(x.k.target, p.signal, 2, "")
	x.finish(v2)
	prior := call[core.Dispatch](t, x.s, "dispatch.get", first)
	if prior.Receipt == nil || *prior.Receipt != *d1.Receipt {
		t.Fatal("interruption overwritten")
	}
	x.summary(2, 4, 2, 2, 0, 1)
}
func TestI3HostError(t *testing.T) {
	x := setup3(t)
	v := x.launch(x.deliver(), false)
	x.publish(ended(v, "failed"))
	x.received(v, c.ExecutionError)
	x.notice(1)
	x.stop()
	x.start()
	x.s = x.connect(x.account)
	if !x.boardState().Reminder.Notified {
		t.Fatal("unhandled error lost")
	}
	x.received(v, c.ExecutionError)
	x.summary(1, 2, 1, 1, 0, 1)
}
