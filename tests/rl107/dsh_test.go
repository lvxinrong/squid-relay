//go:build rl107i2 && rl107i3 && rl108

package rl107_test

import (
	"bufio"
	"context"
	"fmt"
	"os"
	"os/exec"
	"path/filepath"
	"testing"
	"time"

	c "github.com/lvxinrong/squid-relay/internal/contract"
	"github.com/lvxinrong/squid-relay/internal/core"
)

// Same native ID and project, focus on a third session. Drive both installed
// terminal implementations through the same Core and communication child.
func TestI1DSH(t *testing.T) {
	for _, mode := range []string{"rebuild", "resume"} {
		t.Run(mode, func(t *testing.T) {
			x := setup3(t)
			s := x.connect(x.account)
			board := call[core.Board](t, s, "board.create", c.BoardSpec{Name: "DSH"})
			reg := call[core.RegistrationResult](t, s, "worker.register", c.Registration{BoardRef: board.BoardRef, Terminal: "dsh", Project: x.k.project})
			x.secrets = append(x.secrets, reg.Code, "DSH-material", "DSH-answer")
			ctx, cancel := context.WithTimeout(t.Context(), 30*time.Second)
			defer cancel()
			host := exec.CommandContext(ctx, "node", "testdata/rl108/dsh.mjs", x.k.project, x.k.target, x.k.neighbor, mode)
			host.Env = []string{"HOME=" + x.home, "TMPDIR=" + x.home, "PATH=/usr/bin:/bin"}
			host.Stderr = os.Stderr
			input, err := host.StdinPipe()
			must(t, err)
			out, err := host.StdoutPipe()
			must(t, err)
			must(t, host.Start())
			defer func() {
				if host.ProcessState == nil {
					cancel()
					host.Wait()
				}
			}()
			scan := bufio.NewScanner(out)
			send := func(cmd string) { _, err := fmt.Fprintln(input, cmd); must(t, err) }
			expect := func(want string) {
				if !scan.Scan() || scan.Text() != want {
					t.Fatalf("DSH host expected %s", want)
				}
			}
			send(reg.Code)
			expect("bound")
			w := call[core.Worker](t, s, "worker.get", reg.WorkerRef)
			if w.Binding == nil || w.Binding.Session.Terminal != "dsh" || string(w.Binding.Session.SessionID) != x.k.target {
				t.Fatal("wrong binding")
			}
			round := call[core.Round](t, s, "task.create", c.Draft{Body: "DSH-material"})
			call[core.Task](t, s, "task.assign", c.Assignment{BoardRef: board.BoardRef, TaskRef: c.TaskRef{TaskID: round.TaskID}})
			d := &job{rig: x.rig, s: s, worker: reg.WorkerRef, board: board.BoardRef, round: round, request: prepare(t, "dispatch.send", round.Revision)}
			d.send()
			v := x.launch(x.deliver(), false)
			expect("started")
			orig := d.get()
			if orig.Status != "running" || orig.BindingID != w.Binding.BindingID || orig.BindingID == x.get().BindingID {
				t.Fatal("wrong dispatch")
			}
			if mode == "rebuild" {
				x.replaceChild()
				x.s = x.connect(x.account)
				d.s = x.connect(x.account)
			}
			send("release")
			x.finish(v)
			waitReceipt := func() core.Dispatch {
				var result core.Dispatch
				eventually(t, "DSH receipt", func() bool { result = d.get(); return result.Receipt != nil })
				if result.Receipt.Delivery != result.Delivery || result.BindingID != orig.BindingID || result.Receipt.TurnID == v.ID {
					t.Fatal("crossed receipt")
				}
				return result
			}
			got := waitReceipt()
			if mode == "resume" {
				if got.Receipt.Outcome != c.Interrupted {
					t.Fatal("missing interruption")
				}
				x.wait("display", 1)
				next := call[core.Dispatch](t, d.s, "dispatch.resume", d.ref)
				d.ref.DispatchID = next.DispatchID
				expect("started")
				prev := got
				got = waitReceipt()
				if got.Previous != prev.DispatchID || got.Receipt.TurnID == prev.Receipt.TurnID {
					t.Fatal("lost resume lineage")
				}
			}
			if got.Receipt.Outcome != c.Replied || got.Receipt.Answer != "  DSH-answer\n" {
				t.Fatal("wrong answer")
			}
			send("stop")
			must(t, input.Close())
			must(t, host.Wait())
			if mode == "resume" {
				x.summary(1, 2, 1, 3, 0, 1)
			} else {
				x.summary(1, 2, 1, 2, 0, 0)
			}
			for _, name := range []string{"dsh.sock", "dsh-host.sock"} {
				if exists(filepath.Join(x.dir, "run", name)) {
					t.Fatal("leaked socket", name)
				}
			}
		})
	}
}
