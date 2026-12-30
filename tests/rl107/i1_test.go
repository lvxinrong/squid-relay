//go:build rl107i2 && rl107i3 && rl108

package rl107_test

import (
	"crypto/rand"
	"fmt"
	"net"
	"net/http/httptest"
	"os"
	"path/filepath"
	"strings"
	"sync"
	"testing"

	"github.com/lvxinrong/squid-relay/internal/adapter/kimi"
	c "github.com/lvxinrong/squid-relay/internal/contract"
	"github.com/lvxinrong/squid-relay/internal/core"
	sdk "github.com/modelcontextprotocol/go-sdk/mcp"
)

func secondJob(r *rig, s *sdk.ClientSession, project, id string) *job {
	t := r.t
	t.Helper()
	b := call[core.Board](t, s, "board.create", c.BoardSpec{Name: "second"})
	reg := call[core.RegistrationResult](t, s, "worker.register", c.Registration{BoardRef: b.BoardRef, Terminal: "test", Project: project})
	r.secrets = append(r.secrets, reg.Code)
	session := c.Session{Terminal: "test", Host: "fixture", Project: project, SessionID: c.SessionID(id)}
	out, err := r.frame("test", c.BindInput{Session: session, Code: reg.Code})
	must(t, err)
	w := call[core.Worker](t, s, "worker.get", reg.WorkerRef)
	if w.Binding == nil || w.Binding.Session != session || string(w.Binding.BindingID) != out {
		t.Fatal("second binding")
	}
	round := call[core.Round](t, s, "task.create", c.Draft{Body: "second-body"})
	call[core.Task](t, s, "task.assign", c.Assignment{TaskRef: c.TaskRef{TaskID: round.TaskID}, BoardRef: b.BoardRef})
	return &job{rig: r, s: s, worker: reg.WorkerRef, board: b.BoardRef, round: round, request: prepare(t, "dispatch.send", round.Revision)}
}

func secondReceipt(j *job, rebuilt bool) {
	t := j.t
	t.Helper()
	var d core.Dispatch
	eventually(t, "second receipt", func() bool { d = j.get(); return !d.Pending })
	if d.Receipt == nil || d.Receipt.Delivery != d.Delivery || d.Receipt.DispatchID != j.ref.DispatchID || d.Receipt.Answer != "second-answer" || d.Receipt.TurnID != strings.TrimSpace(read(j.file("second-starts"))) || j.count("second-offers") != 1 || j.count("second-starts") != 1 {
		t.Fatal("wrong second turn")
	}
	probes := strings.Fields(read(j.file("second-recovers")))
	if rebuilt && (len(probes) != 1 || probes[0] != string(d.DispatchID)) || !rebuilt && len(probes) != 0 {
		t.Fatal("wrong second recovery")
	}
	t.Logf("second offers=1 starts=1 receipts=1 probes=%d", len(probes))
}

func TestI1FirstBind(t *testing.T) {
	r := i3Rig(t, "I3_TEST")
	k := &kap3{t: t, project: r.host, target: rand.Text(), host: rand.Text(), token: rand.Text(), activity: "idle", interaction: "none"}
	r.secrets = append(r.secrets, k.token)
	srv := httptest.NewServer(k)
	defer srv.Close()
	instances := filepath.Join(r.host, "server", "instances")
	must(t, os.MkdirAll(instances, 0700))
	r.write("server/instances/local.json", fmt.Sprintf(`{"product":"kimi-code-desktop","host":"127.0.0.1","port":%d}`, srv.Listener.Addr().(*net.TCPAddr).Port))
	r.write("server.token", k.token)
	config := filepath.Join(r.dir, "config.toml")
	base := read(config)
	must(t, os.WriteFile(config, []byte(base+"[kimi]\nhost_id=42\n"), 0600))
	r.start()
	original := r.current
	s := r.connect(r.register("manager"))
	b := call[core.Board](t, s, "board.create", c.BoardSpec{Name: "first"})
	reg := c.Registration{BoardRef: b.BoardRef, Terminal: kimi.TerminalType, Project: k.project}
	request := prepare(t, "worker.register", reg)
	invoke(t.Context(), s, request).check(t, c.Unavailable)
	reg.Terminal = "unknown"
	invoke(t.Context(), s, prepare(t, "worker.register", reg)).check(t, c.Forbidden)
	second := secondJob(r, s, k.project, k.target)
	second.send()
	secondReceipt(second, false)
	socket := filepath.Join(r.dir, "run", "kimi.sock")
	must(t, os.WriteFile(socket, []byte("occupied"), 0600))
	must(t, os.WriteFile(config, []byte(base+fmt.Sprintf("[kimi]\nruntime_root=%q\nhost_id=%q\n", r.host, k.host)), 0600))
	invoke(t.Context(), s, request).check(t, c.Unavailable)
	if read(socket) != "occupied" || call[core.Board](t, s, "board.get", b.BoardRef).Worker != "" {
		t.Fatal("occupied path or worker changed")
	}
	must(t, os.Remove(socket))
	var wg sync.WaitGroup
	var replies [8]reply
	for i := range replies {
		wg.Go(func() { replies[i] = invoke(t.Context(), s, request) })
	}
	wg.Wait()
	first := runCall[core.RegistrationResult](t, s, request)
	r.secrets = append(r.secrets, first.Code)
	for _, reply := range replies {
		result, err := c.DecodeObject[core.RegistrationResult](reply.check(t, "").Result)
		must(t, err)
		if result.WorkerID != first.WorkerID || result.Code != first.Code || result.Code == "" {
			t.Fatal("registration changed")
		}
	}
	r.wait("kimi-listens", 1)
	// Failure after allocation: same request must restore the listener and code.
	r.write("stop-kimi", "")
	eventually(t, "ingress exited", func() bool {
		return !exists(socket) && strings.Contains(read(filepath.Join(r.dir, "logs", "communication.log")), "terminal ingress stopped")
	})
	again := runCall[core.RegistrationResult](t, s, request)
	if again.WorkerID != first.WorkerID || again.Code != first.Code {
		t.Fatal("lost pending registration")
	}
	r.wait("kimi-listens", 2)
	session := c.Session{Terminal: kimi.TerminalType, Project: k.project, Host: k.host, SessionID: c.SessionID(k.target)}
	raw, err := c.EncodeRequest("bind", c.Bind, c.BindInput{Session: session, Code: first.Code})
	must(t, err)
	q, err := c.DecodeRequest(c.Plugin, raw)
	must(t, err)
	out, err := r.frame("kimi", map[string]any{"session": session, "request": q})
	must(t, err)
	response, err := c.DecodeResponse("bind", []byte(out))
	must(t, err)
	if response.Error != nil {
		t.Fatal(response.Error)
	}
	w := call[core.Worker](t, s, "worker.get", first.WorkerRef)
	if w.Binding == nil || w.Binding.Session != session || r.status() != original || r.count("kimi-listens") != 2 {
		t.Fatal("first binding, listener count or process changed")
	}
	invoke(t.Context(), s, request).check(t, c.Conflict)
	t.Log("concurrent register=8 listener=1 pending code replayed after exit; bind=1 child unchanged")
	r.stop()
	if exists(filepath.Join(r.dir, "run", "test.sock")) {
		t.Fatal("second listener leaked")
	}
	r.verifyDB(1, 0, 0)
}

func TestI1Pending(t *testing.T) {
	for _, mode := range []string{"listener", "rebuild"} {
		t.Run(mode, func(t *testing.T) {
			x := setup3(t)
			second := secondJob(x.rig, x.s, x.k.project, x.k.target)
			old := x.current
			turn := x.launch(x.deliver(), false)
			original := x.get().Delivery
			socket := filepath.Join(x.dir, "run", "kimi.sock")
			if mode == "rebuild" {
				x.hold("second")
				second.send()
				x.wait("second-starts", 1)
				if d := second.get(); !d.Pending || d.Status != "running" || d.BindingID == original.BindingID {
					t.Fatal("two pending bindings")
				}
				config := filepath.Join(x.dir, "config.toml")
				good := read(config)
				must(t, os.WriteFile(config, []byte(strings.Replace(good, "runtime_root=", "bad_root=", 1)), 0600))
				x.replaceChild()
				x.s = x.connect(x.account)
				second.s = x.s
				secondReceipt(second, true)
				x.notice(1)
				must(t, os.WriteFile(config, []byte(good), 0600))
			} else {
				x.write("lose-after", "")
				x.write("stop-kimi", "")
				x.notice(1)
				x.wait("reported", 1)
				reports := strings.Fields(read(x.file("reports")))
				if len(reports) != 2 || reports[0] != reports[1] || x.rows("event") != 1 {
					t.Fatal("lost listener report replay")
				}
				second.send()
				secondReceipt(second, false)
				if x.status() != old {
					t.Fatal("listener killed child")
				}
			}
			d := x.get()
			if !d.Pending || d.Status != "running" || !d.Reasons.Collection || d.Reasons.Offline || d.Delivery != original || exists(socket) || x.count("display") != 1 {
				t.Fatal("wrong local failure", d.Status, d.Reasons)
			}
			x.publish(ended(turn, "completed"))
			call[core.Dispatch](t, x.s, "dispatch.recover", x.ref)
			recovered := x.received(turn, c.Replied)
			if recovered.Delivery != original || x.boardState().Reminder.ID != "" || x.count("kimi-listens") != 2 || x.count("submissions") != 2 || x.status() != x.current {
				t.Fatal("wrong recovery")
			}
			t.Log("pending=running collection_blocked=true host_offline=false; original delivery and turn recovered")
			x.summary(1, 2, 1, 2, 0, 1)
			if exists(filepath.Join(x.dir, "run", "test.sock")) {
				t.Fatal("second listener leaked")
			}
		})
	}
}

// Same native ID and project. Each pair enters through independent MCP
// clients; TestI1Route additionally fences both replies at each IPC method.
func TestI1BothResume(t *testing.T) {
	x := setup3(t)
	second := secondJob(x.rig, x.connect(x.account), x.k.project, x.k.target)
	x.hold("second")
	x.hold("interrupt")
	both := func(left, right *sdk.CallToolParams) {
		var a, b reply
		var wg sync.WaitGroup
		wg.Go(func() { a = invoke(t.Context(), x.s, left) })
		wg.Go(func() { b = invoke(t.Context(), second.s, right) })
		wg.Wait()
		for j, r := range map[*job]reply{x.job: a, second: b} {
			d, err := c.DecodeObject[core.Dispatch](r.check(t, "").Result)
			must(t, err)
			if d.DispatchID == "" || d.Revision != j.round.Revision {
				t.Fatal("crossed dispatch")
			}
			if j.ref.DispatchID != "" && j.ref.DispatchID != d.DispatchID && d.Previous != j.ref.DispatchID {
				t.Fatal("wrong previous")
			}
			j.ref.DispatchID = d.DispatchID
		}
	}
	both(x.request, second.request)
	turn := x.launch(x.take(false), false)
	x.wait("second-starts", 1)
	x.publish(ended(turn, "interrupted"))
	both(prepare(t, "dispatch.recover", x.ref), prepare(t, "dispatch.recover", second.ref))
	first := x.received(turn, c.Interrupted)
	var other core.Dispatch
	eventually(t, "second interruption", func() bool { other = second.get(); return other.Receipt != nil })
	if other.Status != string(c.Interrupted) || other.BindingID == first.BindingID || other.Receipt.TurnID == turn.ID {
		t.Fatal("crossed turns")
	}
	x.wait("display", 2)
	x.release("second")
	both(prepare(t, "dispatch.resume", x.ref), prepare(t, "dispatch.resume", second.ref))
	next := x.launch(x.take(true), true)
	x.finish(next)
	var d core.Dispatch
	eventually(t, "second resume", func() bool { d = second.get(); return d.Receipt != nil })
	if d.Previous != other.DispatchID || d.BindingID != other.BindingID || d.Receipt.Answer != "second-answer" || d.Receipt.TurnID == other.Receipt.TurnID || x.count("second-offers") != 2 || x.count("second-starts") != 2 || x.count("second-recovers") != 1 || x.count("submissions") != 4 {
		t.Fatal("resume counts or lineage")
	}
	if x.get().Previous != first.DispatchID || x.get().BindingID != first.BindingID {
		t.Fatal("Kimi lineage")
	}
	t.Log("two terminals, same session: explicit resume=2, distinct previous IDs and receipts")
	x.summary(2, 3, 2, 4, 0, 2)
}
