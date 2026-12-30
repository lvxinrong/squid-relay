//go:build rl107i2

package rl107_test

import (
	"context"
	"crypto/rand"
	"encoding/json/v2"
	"fmt"
	"net"
	"net/http"
	"os"
	"path/filepath"
	"strings"
	"testing"
	"time"

	c "github.com/lvxinrong/squid-relay/internal/contract"
	"github.com/lvxinrong/squid-relay/internal/core"
	"github.com/lvxinrong/squid-relay/internal/ipc"
	"github.com/lvxinrong/squid-relay/internal/mcp"
	sdk "github.com/modelcontextprotocol/go-sdk/mcp"
)

func (r *rig) frame(socket string, data any) (string, error) {
	b, err := json.Marshal(data)
	if err != nil {
		return "", err
	}
	conn, err := net.DialTimeout("unix", filepath.Join(r.dir, "run", socket+".sock"), 2*time.Second)
	if err != nil {
		return "", err
	}
	defer conn.Close()
	if err = conn.SetDeadline(time.Now().Add(18 * time.Second)); err != nil {
		return "", err
	}
	if err = ipc.WriteFrame(conn, b, 4096); err != nil {
		return "", err
	}
	raw, err := ipc.ReadFrame(conn, 4096)
	return string(raw), err
}

type account struct {
	ID     c.WorkspaceID `json:"workspace_id"`
	Token  string        `json:"token"`
	Active bool          `json:"active"`
}

func (r *rig) register(name string) account {
	t := r.t
	t.Helper()
	dir := filepath.Join(r.home, name)
	must(t, os.MkdirAll(dir, 0700))
	key := "reg-" + name
	out, err := r.frame("control", map[string]string{"op": "register", "request_id": key, "project": dir})
	must(t, err)
	var result struct {
		ID    c.WorkspaceID `json:"workspace_id"`
		Error *c.Fault      `json:"error"`
	}
	must(t, json.Unmarshal([]byte(out), &result))
	file := filepath.Join(r.dir, "data", "managers.json")
	if exists(r.file("hold-deny")) {
		if result.Error == nil || result.Error.Code != c.Forbidden || result.ID != "" || exists(file) {
			t.Fatal("confirmation bypass")
		}
		return account{}
	}
	var accounts map[string]account
	must(t, json.Unmarshal([]byte(read(file)), &accounts))
	a := accounts[key]
	if !a.Active || a.ID == "" || a.ID != result.ID || a.Token == "" || strings.Contains(out, a.Token) {
		t.Fatal("invalid registration or leaked credential")
	}
	r.secrets = append(r.secrets, a.Token)
	return a
}

type bearer string

func (b bearer) RoundTrip(req *http.Request) (*http.Response, error) {
	req = req.Clone(req.Context())
	req.Header.Set("Authorization", "Bearer "+string(b))
	return http.DefaultTransport.RoundTrip(req)
}
func (r *rig) connect(a account) *sdk.ClientSession {
	t := r.t
	t.Helper()
	client := sdk.NewClient(&sdk.Implementation{Name: "i2", Version: "1"}, nil)
	s, err := client.Connect(t.Context(), &sdk.StreamableClientTransport{
		Endpoint:   fmt.Sprintf("http://127.0.0.1:%d/mcp", r.port),
		HTTPClient: &http.Client{Transport: bearer(a.Token), Timeout: 15 * time.Second}, MaxRetries: -1, DisableStandaloneSSE: true}, nil)
	must(t, err)
	t.Cleanup(func() { s.Close() })
	if call[core.Workspace](t, s, "workspace.get", struct{}{}).ID != a.ID {
		t.Fatal("credential scope")
	}
	return s
}
func prepare(t *testing.T, m c.Method, v any) *sdk.CallToolParams {
	t.Helper()
	p, err := mcp.Prepare(m, v)
	must(t, err)
	return p
}

type reply struct {
	out c.Response
	err error
}

func invoke(ctx context.Context, s *sdk.ClientSession, p *sdk.CallToolParams) reply {
	res, err := s.CallTool(ctx, p)
	if err != nil {
		return reply{err: err}
	}
	if len(res.Content) != 1 || res.StructuredContent == nil {
		return reply{err: fmt.Errorf("missing MCP content")}
	}
	txt, ok := res.Content[0].(*sdk.TextContent)
	if !ok {
		return reply{err: fmt.Errorf("non-text reply")}
	}
	v, err := c.DecodeObject[c.Response]([]byte(txt.Text))
	if err == nil && res.IsError != (v.Error != nil) {
		err = fmt.Errorf("inconsistent fault")
	}
	return reply{v, err}
}
func (x reply) check(t *testing.T, want c.Code) c.Response {
	t.Helper()
	must(t, x.err)
	var got c.Code
	if x.out.Error != nil {
		got = x.out.Error.Code
	}
	if got != want {
		t.Fatalf("got %q want %q", got, want)
	}
	return x.out
}
func runCall[T any](t *testing.T, s *sdk.ClientSession, p *sdk.CallToolParams) T {
	t.Helper()
	out := invoke(t.Context(), s, p).check(t, "")
	v, err := c.DecodeObject[T](out.Result)
	must(t, err)
	return v
}
func call[T any](t *testing.T, s *sdk.ClientSession, m c.Method, p any) T {
	t.Helper()
	return runCall[T](t, s, prepare(t, m, p))
}

type job struct {
	*rig
	name    string
	s       *sdk.ClientSession
	worker  c.WorkerRef
	board   c.BoardRef
	round   core.Round
	request *sdk.CallToolParams
	ref     c.DispatchRef
}

func (r *rig) job(s *sdk.ClientSession) *job {
	r.t.Helper()
	return r.jobAt(s, "offline-host")
}
func (r *rig) jobAt(s *sdk.ClientSession, host string) *job {
	t := r.t
	t.Helper()
	name := rand.Text()
	project := filepath.Join(r.home, "project-"+name)
	must(t, os.Mkdir(project, 0700))
	b := call[core.Board](t, s, "board.create", c.BoardSpec{Name: "board-" + name})
	reg := call[core.RegistrationResult](t, s, "worker.register", c.Registration{BoardRef: b.BoardRef, Terminal: "kimi-code", Project: project})
	r.secrets = append(r.secrets, reg.Code)
	native, err := json.Marshal(c.Session{Terminal: "kimi-code", Host: host, Project: project, SessionID: c.SessionID(name)})
	must(t, err)
	r.write(name+".session", string(native))
	out, err := r.frame("kimi", map[string]string{"Op": "bind", "Session": name, "Code": reg.Code})
	must(t, err)
	if out != "ok" {
		t.Fatal("bind", out)
	}
	round := call[core.Round](t, s, "task.create", c.Draft{Body: "material-I2-private"})
	call[core.Task](t, s, "task.assign", c.Assignment{TaskRef: c.TaskRef{TaskID: round.TaskID}, BoardRef: b.BoardRef})
	return &job{rig: r, name: name, s: s, worker: reg.WorkerRef, board: b.BoardRef, round: round, request: prepare(t, "dispatch.send", round.Revision)}
}
func (j *job) send() {
	j.t.Helper()
	d := runCall[core.Dispatch](j.t, j.s, j.request)
	if d.DispatchID == "" || !d.Pending || d.Status != "inspecting" || d.Revision != j.round.Revision {
		j.t.Fatal("bad send")
	}
	j.ref = c.DispatchRef{DispatchID: d.DispatchID}
}
func (j *job) get() core.Dispatch {
	j.t.Helper()
	return call[core.Dispatch](j.t, j.s, "dispatch.get", j.ref)
}
func (j *job) action(op string) error {
	out, err := j.frame("kimi", map[string]string{"Op": op, "Session": j.name})
	if err != nil {
		return err
	}
	if out != "ok" {
		return fmt.Errorf("%s: %s", op, out)
	}
	return nil
}
func (j *job) accept() {
	j.t.Helper()
	eventually(j.t, "host signal", func() bool { return exists(j.file(j.name + ".signal")) })
	must(j.t, j.action("accept"))
}

const original = "  I2-original-private\n\n"

func (j *job) receipt() {
	j.t.Helper()
	d := j.get()
	var turn string
	must(j.t, json.Unmarshal([]byte(read(j.file(j.name+".starts"))), &turn))
	if d.DispatchID != j.ref.DispatchID || d.Pending || d.Status != string(c.Replied) || d.Receipt == nil || d.Receipt.Delivery != d.Delivery || d.Receipt.Answer != original || d.Receipt.TurnID != turn || turn == "" || d.Receipt.Outcome != c.Replied {
		j.t.Fatalf("bad receipt status=%s pending=%v", d.Status, d.Pending)
	}
}
func (j *job) counts(offers, starts int) {
	j.t.Helper()
	if j.count(j.name+".offers") != offers || j.count(j.name+".starts") != starts {
		j.t.Fatal("unexpected offer/start count")
	}
	for _, id := range strings.Fields(read(j.file(j.name + ".recovers"))) {
		if id != fmt.Sprintf("%q", j.ref.DispatchID) {
			j.t.Fatal("recovery switched dispatch")
		}
	}
	ids := strings.Fields(read(j.file(j.name + ".submits")))
	for _, id := range ids {
		if id != ids[0] {
			j.t.Fatal("submit ID changed")
		}
	}
	j.t.Logf("offers=%d starts=%d probes=%d submit intents=%d ack=%d", offers, starts, j.count(j.name+".recovers"), len(ids), j.count(j.name+".acks"))
}
func (r *rig) verifyDB(receipts, reviews, displays int) {
	r.t.Helper()
	if r.rows("receipt") != receipts || r.rows("review") != reviews || r.count("display") != displays {
		r.t.Fatalf("receipts=%d reviews=%d display=%d", r.rows("receipt"), r.rows("review"), r.count("display"))
	}
	r.t.Logf("receipts=%d reviews=%d display=%d", receipts, reviews, displays)
}
func TestReview(t *testing.T) {
	r := newRig(t)
	r.start()
	r.hold("deny")
	r.register("A")
	r.release("deny")
	a := r.register("A")
	if r.register("A") != a || r.count("confirm") != 2 {
		t.Fatal("registration replay")
	}
	sessions := []*sdk.ClientSession{r.connect(a), r.connect(a)}
	b := r.connect(r.register("B"))
	j := r.job(sessions[0])
	j.send()
	eventually(t, "delivery", func() bool { return !j.get().ReceivedAt.IsZero() })
	j.accept()
	must(t, j.action("finish"))
	j.receipt()
	if j.get().Prompt != string(j.ref.DispatchID) {
		t.Fatal("wrong prompt")
	}
	invoke(t.Context(), b, prepare(t, "dispatch.get", j.ref)).check(t, c.Forbidden)
	if runCall[core.Dispatch](t, sessions[1], j.request).DispatchID != j.ref.DispatchID {
		t.Fatal("send replay")
	}
	params := make([]*sdk.CallToolParams, 2)
	for i, s := range sessions {
		m, err := mcp.ReadRound(t.Context(), s, j.round.RoundID)
		must(t, err)
		if m.Answer != original {
			t.Fatal("original changed")
		}
		params[i], err = m.Review([]c.Decision{c.Approve, c.Rework}[i], "review")
		must(t, err)
	}
	gate := make(chan struct{})
	results := [2]chan reply{make(chan reply, 1), make(chan reply, 1)}
	for i, s := range sessions {
		go func() { <-gate; results[i] <- invoke(t.Context(), s, params[i]) }()
	}
	close(gate)
	got := []reply{<-results[0], <-results[1]}
	winner := 0
	if got[0].out.Error != nil {
		winner = 1
	}
	ok := got[winner].check(t, "")
	got[1-winner].check(t, c.Conflict)
	replay := invoke(t.Context(), sessions[1-winner], params[winner]).check(t, "")
	if string(ok.Result) != string(replay.Result) || ok.ID != replay.ID {
		t.Fatal("review replay")
	}
	r.stop()
	j.counts(1, 1)
	r.verifyDB(1, 1, 0)
}
