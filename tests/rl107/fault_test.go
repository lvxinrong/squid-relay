//go:build rl107i2

package rl107_test

import (
	"strings"
	"syscall"
	"testing"

	"github.com/lvxinrong/squid-relay/internal/core"
)

func scenario(t *testing.T) (*job, account) {
	t.Helper()
	r := newRig(t)
	r.start()
	a := r.register("A")
	return r.job(r.connect(a)), a
}
func async[T any](f func() T) <-chan T {
	ch := make(chan T, 1)
	go func() { ch <- f() }()
	return ch
}
func (j *job) interrupt(parent bool, stage string) {
	t := j.t
	t.Helper()
	j.hold(stage)
	done := async(func() error { return j.action("finish") })
	j.hit(stage)
	old := j.current
	if parent {
		j.signal(old.parent, syscall.SIGKILL)
		j.gone(old)
		j.current = ids{}
	} else {
		j.signal(old.child, syscall.SIGKILL)
		j.wait("retiring", 1)
	}
	j.release(stage)
	if err := <-done; err == nil {
		t.Fatal("unexpected submit ack")
	}
	if parent {
		n := j.rows("receipt")
		t.Logf("at crash receipts=%d", n)
		if (stage == "before-submit" && n != 0) || (stage == "after-submit" && n != 1) {
			t.Fatal("wrong commit boundary")
		}
		j.start()
	} else {
		j.replaced(old)
	}
}

func TestChildLoss(t *testing.T) {
	for _, stage := range []string{"inspect", "before", "offered", "accepted", "submit", "committed"} {
		t.Run(stage, func(t *testing.T) {
			j, a := scenario(t)
			point := stage + "-" + j.name
			switch stage {
			case "inspect", "before", "offered":
				j.hold(point)
				j.send()
				j.hit(point)
				want := "awaiting_accept"
				if stage == "inspect" {
					want = "inspecting"
				}
				if d := j.get(); !d.Pending || d.Status != want || !d.ReceivedAt.IsZero() {
					t.Fatal("unexpected pre-crash state", d.Status)
				}
				j.replaceChild()
				j.release(point)
			default:
				j.send()
				j.accept()
				if j.get().Status != "running" {
					t.Fatal("expected running")
				}
				switch stage {
				case "accepted":
					j.replaceChild()
				case "submit":
					j.interrupt(false, point)
				case "committed":
					j.interrupt(false, "after-submit")
				}
			}
			// No MCP or host ingress between reconnect and the recovery observation.
			if stage != "inspect" && stage != "committed" {
				j.wait(j.name+".recovers", 1)
			}
			if stage == "submit" {
				j.wait(j.name+".acks", 1)
			}
			j.s = j.connect(a)
			offers, receipts := 1, 1
			switch stage {
			case "inspect", "before":
				offers, receipts = 0, 0
				eventually(t, "rejected", func() bool {
					d := j.get()
					return !d.Pending && d.Status == "rejected" && (stage == "inspect" || d.Observation == "not_sent")
				})
			case "offered":
				eventually(t, "received", func() bool { return j.get().Observation == "received" })
				j.accept()
				must(t, j.action("finish"))
			case "accepted":
				eventually(t, "running", func() bool { return j.get().Observation == "running" })
				must(t, j.action("finish"))
			}
			if receipts == 1 {
				j.receipt()
			}
			j.stop()
			j.counts(offers, receipts)
			j.verifyDB(receipts, 0, 0)
			probes := 1
			if stage == "inspect" || stage == "committed" {
				probes = 0
			}
			if j.count(j.name+".recovers") != probes {
				t.Fatal("unexpected recovery attempts")
			}
		})
	}
}
func TestParentLoss(t *testing.T) {
	for _, stage := range []string{"before-submit", "after-submit"} {
		t.Run(stage, func(t *testing.T) {
			j, a := scenario(t)
			j.send()
			j.accept()
			j.interrupt(true, stage)
			expected := 0
			if stage == "before-submit" {
				expected = 1
				j.wait(j.name+".acks", 1)
			}
			j.s = j.connect(a)
			j.receipt()
			if runCall[core.Dispatch](t, j.s, j.request).DispatchID != j.ref.DispatchID {
				t.Fatal("lost send replay")
			}
			j.stop()
			j.counts(1, 1)
			j.verifyDB(1, 0, 0)
			if j.count(j.name+".recovers") != expected || j.count(j.name+".submits") != 1+expected || j.count(j.name+".acks") != expected {
				t.Fatal("unexpected retry")
			}
		})
	}
}

func TestLateReportAndBackoff(t *testing.T) {
	j, a := scenario(t)
	j.send()
	j.accept()
	j.hold("delayed-report")
	done := async(func() error { return j.action("blocked") })
	j.hit("delayed-report")
	j.replaceChild()
	j.wait(j.name+".recovers", 1)
	j.release("delayed-report")
	if <-done == nil {
		t.Fatal("old caller saw success")
	}
	j.wait("report-result", 1)
	if read(j.file("report-result")) != "true\n" {
		t.Fatal("late call accepted")
	}
	j.replaceChild()
	j.wait(j.name+".recovers", 2)
	if !strings.Contains(j.log(), `"retry_in":"100ms"`) || !strings.Contains(j.log(), `"retry_in":"200ms"`) {
		t.Fatal("missing retry schedule")
	}
	j.s = j.connect(a)
	if j.get().Alert != "" {
		t.Fatal("retired link set alert")
	}
	must(t, j.action("finish"))
	j.receipt()
	j.stop()
	if j.rows("event") != 0 {
		t.Fatal("old event committed")
	}
	j.counts(1, 1)
	j.verifyDB(1, 0, 0)
}
func TestExplicitRecover(t *testing.T) {
	j, _ := scenario(t)
	j.send()
	eventually(t, "offer acknowledged", func() bool { return !j.get().ReceivedAt.IsZero() })
	if j.count(j.name+".recovers") != 0 {
		t.Fatal("unexpected automatic probe")
	}
	call[core.Dispatch](t, j.s, "dispatch.recover", j.ref)
	j.wait(j.name+".recovers", 1)
	eventually(t, "explicit recovery", func() bool { return j.get().Observation == "received" })
	j.accept()
	must(t, j.action("finish"))
	j.receipt()
	j.stop()
	j.counts(1, 1)
	j.verifyDB(1, 0, 0)
	if j.count(j.name+".recovers") != 1 {
		t.Fatal("unexpected probes")
	}
}
func TestOffline(t *testing.T) {
	j, a := scenario(t)
	j.write(j.name+".offline", "")
	j.send()
	notified := func() bool { return call[core.Board](t, j.s, "board.get", j.board).Reminder.Notified }
	eventually(t, "notified", notified)
	if d := j.get(); d.Pending || d.Status != "rejected" || d.Observation != "offline" || !d.Reasons.Offline {
		t.Fatal("missing host offline")
	}
	if read(j.file("display")) != "Squid Relay Worker「"+string(j.worker.WorkerID)+"」运行异常，请检查。\n" {
		t.Fatal("unsafe display")
	}
	j.stop()
	j.start()
	j.s = j.connect(a)
	if !notified() || !j.get().Reasons.Offline {
		t.Fatal("lost reminder")
	}
	j.stop()
	j.counts(0, 0)
	j.verifyDB(0, 0, 1)
}
