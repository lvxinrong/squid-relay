//go:build rl107i2 && rl107i3

package rl107_test

import (
	"bytes"
	"context"
	"crypto/rand"
	"encoding/json/v2"
	"fmt"
	"io"
	"net"
	"net/http"
	"net/http/httptest"
	"os"
	"os/exec"
	"path/filepath"
	"regexp"
	"strings"
	"sync"
	"testing"
	"time"

	"github.com/lvxinrong/squid-relay/internal/adapter/kimi"
	c "github.com/lvxinrong/squid-relay/internal/contract"
	"github.com/lvxinrong/squid-relay/internal/core"
)

const material3 = "I3-private 任务正文\n第二行"
const answer3 = "  I3-private 答复：自述失败。\n\n"

type prompt3 struct{ id, signal string }
type counters3 struct{ puts, sessions, reads, queued int }
type kap3 struct {
	held                                   prompt3
	t                                      *testing.T
	target, neighbor, project, host, token string
	mu                                     sync.Mutex
	activity, interaction                  string
	busyAt                                 int
	turns                                  []kimi.Turn
	lose, offline, enqueue                 bool
	counts                                 counters3
	offers                                 chan prompt3
}

func (k *kap3) update(f func()) {
	k.mu.Lock()
	defer k.mu.Unlock()
	f()
}
func (k *kap3) snapshot() (v counters3) { k.update(func() { v = k.counts }); return }
func (k *kap3) ServeHTTP(w http.ResponseWriter, r *http.Request) {
	k.mu.Lock()
	defer k.mu.Unlock()
	fail := func() { k.t.Error("unexpected KAP session, credential or request"); w.WriteHeader(403) }
	if r.Header.Get("Authorization") != "Bearer "+k.token {
		fail()
		return
	}
	const prefix = "/api/v1/sessions/"
	path := prefix + k.target
	if !strings.HasPrefix(r.URL.Path, path) {
		fail()
		return
	}
	var data any
	switch {
	case r.Method == "GET" && r.URL.Path == path:
		k.counts.sessions++
		state := k.activity
		if k.busyAt == k.counts.sessions {
			state = "busy"
		}
		data = map[string]any{"id": k.target, "cwd": k.project, "workspace_id": "kap-local", "archived": false, "activity": state, "pending_interaction": k.interaction}
	case r.Method == "GET" && r.URL.Path == path+"/agents/main/turns" && r.URL.RawQuery == "page_size=6":
		k.counts.reads++
		if k.offline {
			w.WriteHeader(503)
			return
		}
		data = map[string]any{"turns": k.turns}
	case r.Method == "PUT" && strings.HasPrefix(r.URL.Path, path+"/prompts/"):
		k.counts.puts++
		id := strings.TrimPrefix(r.URL.Path, path+"/prompts/")
		body, err := io.ReadAll(io.LimitReader(r.Body, 4096))
		var req struct {
			Delivery string `json:"delivery"`
			Content  []struct {
				Type string `json:"type"`
				Text string `json:"text"`
			} `json:"content"`
		}
		if err != nil || json.Unmarshal(body, &req, json.RejectUnknownMembers(true)) != nil || req.Delivery != "queue" || len(req.Content) != 1 || req.Content[0].Type != "text" || id == "" {
			fail()
			return
		}
		signal := req.Content[0].Text
		if signal != "[SQUID-RELAY:DISPATCH:V1:"+id+"]" && signal != "[SQUID-RELAY:RESUME:V1:"+id+"]" {
			fail()
			return
		}
		if k.enqueue {
			k.counts.queued++
			k.activity = "busy"
			k.held = prompt3{id, signal}
		} else {
			select {
			case k.offers <- prompt3{id, signal}:
			default:
				fail()
				return
			}
		}
		if k.lose {
			panic(http.ErrAbortHandler)
		}
		data = map[string]string{"prompt_id": id}
	default:
		fail()
		return
	}
	encoded, err := json.Marshal(map[string]any{"code": 0, "data": data})
	if err != nil {
		fail()
		return
	}
	w.Header().Set("Content-Type", "application/json")
	_, _ = w.Write(encoded)
}

type trial3 struct {
	*job
	k                       *kap3
	account                 account
	hooks, releases, starts int
	script                  string
	match                   *regexp.Regexp
}

func setup3(t *testing.T) *trial3 {
	t.Helper()
	r := i3Rig(t, "I3_TEST")
	k := &kap3{t: t, project: filepath.Join(r.home, "worker"), target: rand.Text(), neighbor: rand.Text(), host: rand.Text(), token: rand.Text(), activity: "idle", interaction: "none", offers: make(chan prompt3, 8)}
	r.secrets = append(r.secrets, k.token, "I3-private")
	must(t, os.Mkdir(k.project, 0700))
	server := httptest.NewServer(k)
	t.Cleanup(server.Close)
	root := r.file("kap")
	instances := filepath.Join(root, "server", "instances")
	must(t, os.MkdirAll(instances, 0700))
	descr := fmt.Sprintf(`{"product":"kimi-code-desktop","host":"127.0.0.1","port":%d}`, server.Listener.Addr().(*net.TCPAddr).Port)
	must(t, os.WriteFile(filepath.Join(instances, "local.json"), []byte(descr), 0600))
	must(t, os.WriteFile(filepath.Join(root, "server.token"), []byte(k.token), 0600))
	config := filepath.Join(r.dir, "config.toml")
	must(t, os.WriteFile(config, []byte(read(config)+fmt.Sprintf("\n[kimi]\nruntime_root=%q\nhost_id=%q\n", root, k.host)), 0600))
	plugin, err := filepath.Abs("../../plugins/kimi-code")
	must(t, err)
	var manifest struct {
		Hooks []struct {
			Matcher string `json:"matcher"`
			Command string `json:"command"`
		} `json:"hooks"`
	}
	must(t, json.Unmarshal([]byte(read(filepath.Join(plugin, "kimi.plugin.json"))), &manifest))
	if len(manifest.Hooks) != 1 || manifest.Hooks[0].Command != "/usr/bin/python3 -I -B ./hooks/entry.py" {
		t.Fatal("unexpected plugin entry")
	}
	r.start()
	if strings.TrimSpace(read(r.file("i3-test"))) != fmt.Sprint(r.current.parent) {
		t.Fatal("missing test confirmation boundary")
	}
	a := r.register("manager")
	s := r.connect(a)
	b := call[core.Board](t, s, "board.create", c.BoardSpec{Name: "I3"})
	reg := call[core.RegistrationResult](t, s, "worker.register", c.Registration{BoardRef: b.BoardRef, Terminal: kimi.TerminalType, Project: k.project})
	r.secrets = append(r.secrets, reg.Code)
	x := &trial3{job: &job{rig: r, s: s, board: b.BoardRef, worker: reg.WorkerRef}, k: k, account: a, script: plugin, match: regexp.MustCompile(manifest.Hooks[0].Matcher)}
	bind, err := kimi.BindSignal(reg.Code)
	must(t, err)
	x.hook(k.target, bind, 2, "")
	w := call[core.Worker](t, s, "worker.get", reg.WorkerRef)
	if w.Binding == nil || string(w.Binding.Session.SessionID) != k.target || w.Binding.Session.Project != k.project || w.Binding.Session.Host != k.host {
		t.Fatal("binding not established")
	}
	x.draft()
	return x
}
func (x *trial3) draft() {
	t := x.t
	t.Helper()
	x.round = call[core.Round](t, x.s, "task.create", c.Draft{Body: material3})
	call[core.Task](t, x.s, "task.assign", c.Assignment{TaskRef: c.TaskRef{TaskID: x.round.TaskID}, BoardRef: x.board})
	x.request = prepare(t, "dispatch.send", x.round.Revision)
}
func (x *trial3) hook(session, signal string, code int, want string) {
	t := x.t
	t.Helper()
	if !x.match.MatchString(signal) {
		t.Fatal("manifest did not select hook")
	}
	event := map[string]any{"hook_event_name": "UserPromptSubmit", "agent_id": "main", "is_steer": false, "session_id": session, "cwd": x.k.project, "host_id": x.k.host, "prompt": []map[string]string{{"type": "text", "text": signal}}}
	body, err := json.Marshal(event)
	must(t, err)
	ctx, cancel := context.WithTimeout(t.Context(), 10*time.Second)
	defer cancel()
	cmd := exec.CommandContext(ctx, "/usr/bin/python3", "-I", "-B", "./hooks/entry.py")
	cmd.Dir = x.script
	cmd.Stdin = bytes.NewReader(body)
	cmd.Env = []string{"HOME=" + x.home, "PATH=/usr/bin:/bin", "TMPDIR=" + x.home, "SQUID_RELAY_PLUGIN_SOCKET=" + filepath.Join(x.dir, "run", "kimi.sock"), "SQUID_RELAY_STATE_DIR=" + x.file("state")}
	var stderr bytes.Buffer
	cmd.Stderr = &stderr
	raw, err := cmd.Output()
	if cmd.ProcessState == nil || cmd.ProcessState.ExitCode() != code || ctx.Err() != nil {
		t.Fatalf("hook expected %d: %v", code, err)
	}
	if (code == 2 && stderr.String() != "Squid Relay signal handled without a model call\n") || (code == 0 && stderr.Len() != 0) {
		t.Fatal("hook diagnostics")
	}
	x.hooks++
	if want == "" {
		if len(raw) != 0 {
			t.Fatal("unexpected injection")
		}
	} else {
		var reply struct {
			Output struct {
				Context string `json:"additionalContext"`
			} `json:"hookSpecificOutput"`
		}
		if json.Unmarshal(raw, &reply, json.RejectUnknownMembers(true)) != nil || reply.Output.Context != want {
			t.Fatal("wrong injection")
		}
	}
	if code == 0 {
		x.releases++
	}
}
func (x *trial3) take(resume bool) prompt3 {
	x.t.Helper()
	select {
	case p := <-x.k.offers:
		mode := "DISPATCH"
		if resume {
			mode = "RESUME"
		}
		if p.id != string(x.ref.DispatchID) || p.signal != "[SQUID-RELAY:"+mode+":V1:"+p.id+"]" {
			x.t.Fatal("signal mismatch")
		}
		return p
	case <-time.After(6 * time.Second):
		x.t.Fatal("no PUT")
		return prompt3{}
	}
}
func (x *trial3) deliver() prompt3 { x.t.Helper(); x.send(); return x.take(false) }
func (x *trial3) launch(p prompt3, resume bool) kimi.Turn {
	x.t.Helper()
	want := material3
	if resume {
		want = ""
	}
	x.hook(x.k.target, p.signal, 0, want)
	if x.get().Status != "running" {
		x.t.Fatal("no durable Accept")
	}
	x.starts++
	v := kimi.Turn{ID: rand.Text(), Kind: "agent", Status: "running", Items: []kimi.TurnItem{{Type: "user_message", Text: p.signal, PromptIDs: []string{p.id}}}}
	x.publish(v)
	return v
}
func (x *trial3) publish(v kimi.Turn) {
	x.k.update(func() {
		x.k.activity = "turn"
		if v.Status == "ended" {
			x.k.activity = "idle"
		}
		if len(x.k.turns) > 0 && x.k.turns[0].ID == v.ID {
			x.k.turns[0] = v
		} else {
			x.k.turns = append([]kimi.Turn{v}, x.k.turns...)
		}
	})
}
func ended(v kimi.Turn, outcome string) kimi.Turn {
	v.Status = "ended"
	v.Outcome = outcome
	if outcome == "completed" {
		v.Items = append(v.Items, kimi.TurnItem{Type: "assistant_message", Text: answer3, Status: "ended"})
	}
	return v
}
func (x *trial3) received(v kimi.Turn, want c.Outcome) core.Dispatch {
	x.t.Helper()
	var d core.Dispatch
	eventually(x.t, "receipt", func() bool { d = x.get(); return !d.Pending })
	if d.DispatchID != x.ref.DispatchID || d.Prompt != string(d.DispatchID) || d.Status != string(want) || d.Receipt == nil || d.Receipt.Delivery != d.Delivery || d.Receipt.TurnID != v.ID || d.Receipt.Outcome != want {
		x.t.Fatal("wrong receipt or evidence", d.Status)
	}
	if want == c.Replied && d.Receipt.Answer != answer3 {
		x.t.Fatal("original altered")
	}
	return d
}
func (x *trial3) finish(v kimi.Turn) {
	x.t.Helper()
	x.publish(ended(v, "completed"))
	x.received(v, c.Replied)
}
func (x *trial3) summary(puts, hooks, starts, receipts, reviews, displays int) {
	x.t.Helper()
	x.stop()
	n := x.k.snapshot()
	x.t.Logf("PUT=%d Hook=%d released=%d starts=%d Submit=%d turnsGET=%d", n.puts, x.hooks, x.releases, x.starts, x.count("submissions"), n.reads)
	if n.puts != puts || x.hooks != hooks || x.releases != starts || x.starts != starts || len(x.k.offers) != 0 {
		x.t.Fatal("unexpected delivery or execution")
	}
	x.verifyDB(receipts, reviews, displays)
}
