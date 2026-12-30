package main

import (
	"context"
	"encoding/json/v2"
	"net"
	"os"
	"path/filepath"
	"strings"
	"sync"
	"sync/atomic"
	"testing"
	"time"

	"github.com/lvxinrong/squid-relay/internal/cli"
	c "github.com/lvxinrong/squid-relay/internal/contract"
	"github.com/lvxinrong/squid-relay/internal/core"
	"github.com/lvxinrong/squid-relay/internal/ipc"
	"github.com/lvxinrong/squid-relay/internal/supervisor"
)

// The test plugin supplies its selected directory. No terminal registration,
// real dialog or bearer is involved. Drop the reply only after sending.
func pluginCommand(t *testing.T, s *controlServer, q controlRequest, drop bool) controlReply {
	t.Helper()
	parent, client := net.Pipe()
	defer client.Close()
	client.SetDeadline(time.Now().Add(3 * time.Second))
	done := make(chan struct{})
	go func() { defer close(done); s.serveConn(t.Context(), parent) }()
	raw, err := json.Marshal(q)
	if err != nil {
		t.Fatal(err)
	}
	if err = ipc.WriteFrame(client, raw, controlLimit); err != nil {
		t.Fatal(err)
	}
	if drop {
		client.Close()
		<-done
		return controlReply{}
	}
	body, err := ipc.ReadFrame(client, controlLimit)
	if err != nil {
		t.Fatal(err)
	}
	<-done
	r, err := c.DecodeObject[controlReply](body)
	if err != nil {
		t.Fatal(err)
	}
	return r
}

func TestManualRegistrationAndLostReply(t *testing.T) {
	dir := t.TempDir()
	project, err := canonicalProject(t.TempDir())
	if err != nil {
		t.Fatal(err)
	}
	path := filepath.Join(dir, "managers.json")
	var calls int
	var first core.Workspace
	allowed := false
	store := &credentials{path: path, confirm: func(_ context.Context, prompt string) error {
		if !strings.Contains(prompt, "Manager") || !strings.Contains(prompt, project) || !strings.Contains(prompt, "共享") {
			return c.Failure(c.InvalidRequest)
		}
		if !allowed {
			return c.Failure(c.Forbidden)
		}
		return nil
	}, register: func(_ context.Context, id c.RequestID, w core.Workspace) error {
		calls++
		if id != "Q" || w.Project != project || w.ID == "" {
			t.Error("unconfirmed registration")
		}
		if calls == 1 {
			first = w
			return c.Failure(c.OutcomeUnknown)
		}
		if w != first {
			t.Error("new workspace on retry")
		}
		return nil
	}}
	server := &controlServer{creds: store, status: func() cli.Status { return cli.Status{CorePID: 17} }}
	q := controlRequest{Op: "register", Project: project, ID: "Q"}
	if r := pluginCommand(t, server, controlRequest{Op: "status"}, false); r.Status.CorePID != 17 {
		t.Fatal(r)
	}
	if r := pluginCommand(t, server, q, false); r.Error == nil || r.Error.Code != c.Forbidden || calls != 0 {
		t.Fatal(r)
	}
	if _, err = os.Stat(path); !os.IsNotExist(err) {
		t.Fatal(err)
	}
	allowed = true
	if r := pluginCommand(t, server, q, false); r.Error == nil || r.Error.Code != c.OutcomeUnknown {
		t.Fatal(r)
	}
	records, err := store.read()
	if err != nil {
		t.Fatal(err)
	}
	pending := records["Q"]
	if pending.Active || pending.Token == "" || pending.Workspace != first.ID {
		t.Fatal("missing pending record")
	}
	_, err = store.verify(t.Context(), pending.Token)
	wantFault(t, err, c.Forbidden)
	server.creds = &credentials{path: path, register: store.register, confirm: store.confirm}
	other := q
	other.Project = t.TempDir()
	if r := pluginCommand(t, server, other, false); r.Error == nil || r.Error.Code != c.Conflict {
		t.Fatal(r)
	}
	pluginCommand(t, server, q, true)
	r := pluginCommand(t, server, q, false)
	if r.Error != nil || r.Workspace != first.ID || calls != 2 {
		t.Fatal(r, calls)
	}
	if r := pluginCommand(t, server, other, false); r.Error == nil || r.Error.Code != c.Conflict {
		t.Fatal(r)
	}
	st, err := os.Stat(path)
	if err != nil || st.Mode().Perm() != 0600 {
		t.Fatal(st, err)
	}
	if id, err := store.verify(t.Context(), pending.Token); err != nil || id != first.ID {
		t.Fatal(id, err)
	}
}

func TestWorkspaceCredentialsEveryRequest(t *testing.T) {
	store := &credentials{path: filepath.Join(t.TempDir(), "managers.json")}
	write := func(records map[c.RequestID]credential) {
		raw, err := json.Marshal(records)
		if err != nil {
			t.Fatal(err)
		}
		if err = publish(store.path, raw); err != nil {
			t.Fatal(err)
		}
	}
	records := map[c.RequestID]credential{"a": {Workspace: "A", Token: "alpha", Active: true}, "b": {Workspace: "B", Token: "beta", Active: true}}
	write(records)
	check := func(token string, want c.WorkspaceID) {
		t.Helper()
		id, err := store.verify(t.Context(), token)
		if want == "" {
			wantFault(t, err, c.Forbidden)
		}
		if id != want || want != "" && err != nil {
			t.Fatalf("got %s %v want %s", id, err, want)
		}
	}
	check("alpha", "A")
	check("beta", "B")
	check("", "")
	check("bad", "")
	records["a"] = credential{Workspace: "A", Token: "alpha", Active: false}
	write(records)
	check("alpha", "")
	check("beta", "B")
	records["a"] = credential{Workspace: "A", Token: "alpha", Active: true, ExpiresAt: time.Now().Add(-time.Minute)}
	write(records)
	check("alpha", "")
	records["a"] = credential{Workspace: "A", Token: "alpha", Active: true, Revoked: true}
	write(records)
	check("alpha", "")
	records["a"] = credential{Workspace: "A", Token: "beta", Active: true}
	write(records)
	check("beta", "")
	delete(records, "a")
	write(records)
	check("beta", "B")
	if err := os.Chmod(store.path, 0644); err != nil {
		t.Fatal(err)
	}
	check("beta", "")
}

func TestConcurrentRegistration(t *testing.T) {
	var calls atomic.Int32
	root := t.TempDir()
	store := &credentials{path: filepath.Join(root, "managers.json"), confirm: func(context.Context, string) error { return nil },
		register: func(context.Context, c.RequestID, core.Workspace) error { calls.Add(1); return nil }}
	var wg sync.WaitGroup
	results := make(chan c.WorkspaceID, 8)
	for range 8 {
		wg.Go(func() {
			id, err := store.provision(t.Context(), cli.Registration{ID: "q", Project: root})
			if err != nil {
				t.Error(err)
			}
			results <- id
		})
	}
	wg.Wait()
	close(results)
	first := <-results
	for id := range results {
		if first == "" || id != first {
			t.Error("divergent registration")
		}
	}
	if calls.Load() != 1 {
		t.Fatal(calls.Load())
	}
}

func TestControlAuthority(t *testing.T) {
	var calls int
	s := controlServer{creds: &credentials{confirm: func(context.Context, string) error { return c.Failure(c.Forbidden) }},
		force: func(context.Context, cli.Removal) error { calls++; return nil }}
	for _, args := range [][]string{
		{"manager", "register", "--project", t.TempDir()},
		{"worker", "unregister", "--force", "--workspace", "A", "--worker", "W", "--binding", "B", "--reason", "reason"},
	} {
		if _, err := s.handle(t.Context(), controlRequest{Op: "force", Args: args}); err == nil {
			t.Fatal("unconfirmed control")
		}
	}
	if calls != 0 {
		t.Fatal(calls)
	}
	_, err := c.DecodeObject[controlRequest]([]byte(`{"op":"register","project":"/tmp","request_id":"q","confirmed":true}`))
	wantFault(t, err, c.InvalidRequest)
}

func TestCanceledControlDrainsIdleConnection(t *testing.T) {
	ctx, cancel := context.WithCancel(t.Context())
	a, b := net.Pipe()
	defer b.Close()
	s := controlServer{}
	done := make(chan struct{})
	go func() { s.serveConn(ctx, a); close(done) }()
	cancel()
	select {
	case <-done:
	case <-time.After(time.Second):
		t.Fatal("request reader blocked shutdown")
	}
}

// Simulate the stateless MCP Verify + Exchange callbacks on one shared IPC
// link. D1 is owned by A in this synthetic Core. Bearers never enter the frame.
func TestManagerScopeAcrossSharedConnection(t *testing.T) {
	ctx, cancel := context.WithTimeout(t.Context(), 3*time.Second)
	defer cancel()
	store := &credentials{path: filepath.Join(t.TempDir(), "managers.json")}
	entries := map[c.RequestID]credential{
		"Q1": {Workspace: "A", Token: "token-1", Active: true},
		"Q2": {Workspace: "B", Token: "token-2", Active: true},
	}
	body, err := json.Marshal(entries)
	if err != nil {
		t.Fatal(err)
	}
	if err = publish(store.path, body); err != nil {
		t.Fatal(err)
	}
	var requests atomic.Int32
	e := &probeEngine{handle: func(p core.Principal, q c.Request) (any, error) {
		requests.Add(1)
		if p.Caller != c.Manager || p.Connection != 43 || p.Workspace != "A" || q.Method != "dispatch.get" || string(q.Payload) != `{"dispatch_id":"D1"}` {
			return nil, c.Failure(c.Forbidden)
		}
		return struct{}{}, nil
	}}
	var cfg supervisor.ParentConfig
	wireParent(&cfg, e)
	_, ch := pair(t, cfg, 43, new(terminalStub))
	exchange := managerExchange(ch, nil)
	raw, err := c.EncodeRequest("same", "dispatch.get", c.DispatchRef{DispatchID: "D1"})
	if err != nil {
		t.Fatal(err)
	}
	for _, token := range []string{"token-1", "", "token-2", "missing", "token-1"} {
		w, err := store.verify(ctx, token)
		if token == "" || token == "missing" {
			wantFault(t, err, c.Forbidden)
			continue
		}
		if err != nil {
			t.Fatal(err)
		}
		rawReply, err := exchange(ctx, w, raw)
		if err != nil {
			t.Fatal(err)
		}
		reply, err := c.DecodeResponse("same", rawReply)
		if err != nil {
			t.Fatal(err)
		}
		if token == "token-2" {
			if reply.Error == nil || reply.Error.Code != c.Forbidden {
				t.Fatal("cross-workspace read")
			}
		} else if reply.Error != nil {
			t.Fatal(reply.Error)
		}
	}
	if requests.Load() != 3 {
		t.Fatal(requests.Load())
	}
}
