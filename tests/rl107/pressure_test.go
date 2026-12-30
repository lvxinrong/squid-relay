//go:build rl107i2

package rl107_test

import (
	"strings"
	"syscall"
	"testing"

	c "github.com/lvxinrong/squid-relay/internal/contract"
	"github.com/lvxinrong/squid-relay/internal/core"
)

// Hold the consumer at an actual write and observe a second request occupying
// its single FIFO slot. Neither request is injected directly into Core.
func (j *job) fill(a account) (<-chan reply, <-chan reply) {
	t := j.t
	t.Helper()
	s := j.connect(a)
	write := prepare(t, "board.create", c.BoardSpec{Name: "slow"})
	query := prepare(t, "workspace.get", struct{}{})
	j.hold("before-board.create")
	first := async(func() reply { return invoke(t.Context(), j.s, write) })
	j.hit("before-board.create")
	j.hold("observe-full")
	second := async(func() reply { return invoke(t.Context(), s, query) })
	j.wait("full", 1)
	return first, second
}
func TestBackpressure(t *testing.T) {
	for _, host := range []string{"offline-host", "second-host"} {
		t.Run(host, func(t *testing.T) {
			j, a := scenario(t)
			other := j.jobAt(j.connect(a), host)
			point := "offered-" + j.name
			j.hold(point)
			j.send()
			j.hit(point)
			invoke(t.Context(), j.s, prepare(t, "worker.inspect", j.worker)).check(t, c.WorkerBusy)
			// Accept uses the ID from the still outstanding reverse Dispatch.
			j.accept()
			other.send()
			other.accept()
			must(t, other.action("finish"))
			other.receipt()
			if d := j.get(); d.Status != "running" || !d.ReceivedAt.IsZero() {
				t.Fatal("slow session advanced")
			}
			first, second := j.fill(a)
			done := async(func() error { return j.action("finish") })
			eventually(t, "second Submit reached parent", func() bool { return strings.Count(read(j.file("incoming")), "submit\n") == 2 })
			j.release(point)
			eventually(t, "both reverse replies read with FIFO full", func() bool { return strings.Count(read(j.file("reverse")), "dispatch\n") == 2 })
			if j.count(j.name+".acks") != 0 || strings.Count(read(j.file("commits")), "submit\n") != 1 {
				t.Fatal("submission bypassed FIFO")
			}
			j.release("before-board.create")
			(<-first).check(t, "")
			(<-second).check(t, "")
			must(t, <-done)
			j.receipt()
			j.stop()
			j.counts(1, 1)
			other.counts(1, 1)
			j.verifyDB(2, 0, 0)
			if j.count("overlap") != 0 || read(j.file("adapter")) != "\"offline-host\"\n\""+host+"\"\n" {
				t.Fatal("session overlap or wrong adapter")
			}
		})
	}
}

func TestStopFull(t *testing.T) {
	for _, mode := range []string{"stop", "SIGINT", "SIGTERM"} {
		t.Run(mode, func(t *testing.T) {
			j, a := scenario(t)
			j.send()
			j.accept()
			must(t, j.action("finish"))
			j.receipt()
			pending := j.job(j.s)
			point := "inspect-" + pending.name
			j.hold(point)
			pending.send()
			j.hit(point)
			first, second := j.fill(a)
			old := j.current
			var stop <-chan error
			if mode == "stop" {
				stop = async(func() error { _, err := j.cli("stop"); return err })
			} else {
				sig := syscall.SIGINT
				if mode == "SIGTERM" {
					sig = syscall.SIGTERM
				}
				j.signal(old.parent, sig)
			}
			j.wait("retiring", 1)
			j.release("before-board.create")
			if stop != nil {
				must(t, <-stop)
			}
			j.gone(old)
			j.current = ids{}
			j.release(point)
			// The two waiting clients may see a transport error or an unknown outcome.
			<-first
			<-second
			if read(j.file("life")) != "opening\ndb-closed\nunlocked\n" || strings.Count(j.log(), "communication child started") != 1 {
				t.Fatal("stop order or relaunch")
			}
			j.noSockets()
			j.verifyDB(1, 0, 0)
			j.start()
			j.s = j.connect(a)
			pending.s = j.s
			j.receipt()
			if d := pending.get(); d.Pending || d.Status != "rejected" {
				t.Fatal("preflight resumed after shutdown")
			}
			j.stop()
			pending.counts(0, 0)
			j.counts(1, 1)
			j.verifyDB(1, 0, 0)
		})
	}
}

func TestReminderClears(t *testing.T) {
	j, _ := scenario(t)
	j.send()
	j.accept()
	must(t, j.action("blocked"))
	must(t, j.action("blocked"))
	board := func() core.Board { return call[core.Board](t, j.s, "board.get", j.board) }
	eventually(t, "persisted display", func() bool { return board().Reminder.Notified })
	if !j.get().Reasons.Collection {
		t.Fatal("missing reason")
	}
	must(t, j.action("finish"))
	j.receipt()
	if board().Reminder.ID != "" || j.get().Alert != "" {
		t.Fatal("incident not closed")
	}
	j.stop()
	j.counts(1, 1)
	j.verifyDB(1, 0, 1)
	if j.rows("event") != 1 {
		t.Fatal("duplicate event")
	}
}
