package mcp

import (
	"context"
	"crypto/rand"
	"encoding/json/v2"
	"errors"
	"net/http"
	"net/http/httptest"
	"strings"
	"sync/atomic"
	"testing"
	"time"

	c "github.com/lvxinrong/squid-relay/internal/contract"
	sdk "github.com/modelcontextprotocol/go-sdk/mcp"
)

type bearer string

func (b bearer) RoundTrip(r *http.Request) (*http.Response, error) {
	r = r.Clone(r.Context())
	r.Header.Set("Authorization", "Bearer "+string(b))
	return http.DefaultTransport.RoundTrip(r)
}

func serve(t *testing.T, verify Verify, exchange Exchange) string {
	t.Helper()
	server, err := Listen(0, verify, exchange)
	if err != nil {
		t.Fatal(err)
	}
	if !strings.HasPrefix(server.Endpoint(), "http://127.0.0.1:") {
		t.Fatal("wrong listener")
	}
	done := make(chan error, 1)
	go func() { done <- server.Serve() }()
	t.Cleanup(func() {
		ctx, cancel := context.WithTimeout(context.Background(), 5*time.Second)
		defer cancel()
		if err := server.Shutdown(ctx); err != nil {
			t.Error(err)
		}
		if err := <-done; err != nil {
			t.Error(err)
		}
	})
	return server.Endpoint()
}

func connect(t *testing.T, url, token string) *sdk.ClientSession {
	t.Helper()
	client := sdk.NewClient(&sdk.Implementation{Name: "test", Version: "1"}, nil)
	session, err := client.Connect(t.Context(), &sdk.StreamableClientTransport{
		Endpoint: url, HTTPClient: &http.Client{Transport: bearer(token), Timeout: 5 * time.Second},
		MaxRetries: -1, DisableStandaloneSSE: true,
	}, nil)
	if err != nil {
		t.Fatal(err)
	}
	t.Cleanup(func() { session.Close() })
	return session
}

func call(t *testing.T, s *sdk.ClientSession, p *sdk.CallToolParams, want c.Code) c.Response {
	t.Helper()
	res, err := s.CallTool(t.Context(), p)
	if err != nil {
		t.Fatal(err)
	}
	if len(res.Content) != 1 || res.StructuredContent == nil {
		t.Fatal("missing content")
	}
	out, err := c.DecodeObject[c.Response]([]byte(res.Content[0].(*sdk.TextContent).Text))
	if err != nil {
		t.Fatal(err)
	}
	var code c.Code
	if out.Error != nil {
		code = out.Error.Code
	}
	if res.IsError != (want != "") || code != want {
		t.Fatalf("%s: got %q, want %q", p.Name, code, want)
	}
	return out
}

func prepare(t *testing.T, method c.Method, payload any) *sdk.CallToolParams {
	t.Helper()
	p, err := Prepare(method, payload)
	if err != nil {
		t.Fatal(err)
	}
	return p
}

func TestCatalog(t *testing.T) {
	token := rand.Text()
	var calls atomic.Int32
	s := connect(t, serve(t, verifier(token), func(_ context.Context, ws c.WorkspaceID, body []byte) ([]byte, error) {
		r, err := c.DecodeRequest(c.Manager, body)
		if err != nil || ws != "A" {
			return nil, errors.New("invalid")
		}
		calls.Add(1)
		return c.EncodeResult(r.ID, struct{}{})
	}), token)
	list, err := s.ListTools(t.Context(), nil)
	if err != nil {
		t.Fatal(err)
	}
	if len(list.Tools) != 28 {
		t.Fatal("unexpected tool count", len(list.Tools))
	}
	for _, tool := range list.Tools {
		if !c.Manager.Allows(c.Method(tool.Name)) {
			t.Fatal("unexpected method", tool.Name)
		}
		raw, err := json.Marshal(tool.InputSchema)
		if err != nil {
			t.Fatal(err)
		}
		var schema struct {
			Properties map[string]any `json:"properties"`
			Additional bool           `json:"additionalProperties"`
		}
		if json.Unmarshal(raw, &schema) != nil || schema.Additional {
			t.Fatal(tool.Name)
		}
		args := map[string]any{}
		for name := range schema.Properties {
			switch name {
			case "expected_state_version":
				args[name] = 1
			case "attachment_refs":
				args[name] = []string{"A"}
			case "decision":
				args[name] = "APPROVE"
			case "request_id":
				args[name] = rand.Text()
			default:
				args[name] = "X"
			}
		}
		call(t, s, &sdk.CallToolParams{Name: tool.Name, Arguments: args}, "")
	}
	for method, args := range map[string]map[string]any{
		"worker.unregister": {"worker_id": "W", "force": true},
		"workspace.get":     {"workspace_id": "B"},
		"board.list":        {"caller": "user"},
		"worker.inspect":    {"worker_id": "W", "session_id": "other"},
		"round.review":      {"task_id": "T", "round_id": "R", "decision": "APPROVE", "version": "V"},
		"dispatch.send":     {"task_id": "T", "round_id": "R", "version": "V", "binding_id": "B"},
	} {
		args["request_id"] = rand.Text()
		call(t, s, &sdk.CallToolParams{Name: method, Arguments: args}, c.InvalidRequest)
	}
	for _, name := range []string{"manager.register", "worker.force_unregister", "accept", "submit"} {
		if _, err := s.CallTool(t.Context(), &sdk.CallToolParams{Name: name}); err == nil {
			t.Fatal(name)
		}
	}
	if calls.Load() != 28 {
		t.Fatal("unexpected exchange count", calls.Load())
	}
}

func TestPerRequestAuth(t *testing.T) {
	first, second := rand.Text(), rand.Text()
	revoked := false
	verify := func(_ context.Context, token string) (c.WorkspaceID, error) {
		if token == first && !revoked {
			return "A", nil
		}
		if token == second {
			return "B", nil
		}
		return "A", errors.New("private diagnostic")
	}
	var calls atomic.Int32
	h := newHandler(verify, func(_ context.Context, ws c.WorkspaceID, raw []byte) ([]byte, error) {
		calls.Add(1)
		r, err := c.DecodeRequest(c.Manager, raw)
		if err != nil {
			return nil, err
		}
		if ws != "A" {
			return c.EncodeFailure(r.ID, c.Forbidden)
		}
		return c.EncodeResult(r.ID, struct{}{})
	})
	post := func(body string, want int, headers ...string) string {
		t.Helper()
		r := httptest.NewRequest(http.MethodPost, "http://127.0.0.1/mcp", strings.NewReader(body))
		r.Header.Set("Content-Type", "application/json")
		r.Header.Set("Accept", "application/json, text/event-stream")
		for _, v := range headers {
			r.Header.Add("Authorization", "Bearer "+v)
		}
		w := httptest.NewRecorder()
		h.ServeHTTP(w, r)
		if w.Code != want || w.Header().Get("Mcp-Session-Id") != "" {
			t.Fatalf("unexpected status/session: %d", w.Code)
		}
		if strings.Contains(w.Body.String(), "private diagnostic") {
			t.Fatal("leaked diagnostic")
		}
		return w.Body.String()
	}
	init := `{"jsonrpc":"2.0","id":1,"method":"initialize","params":{"protocolVersion":"2025-06-18","capabilities":{},"clientInfo":{"name":"test","version":"1"}}}`
	get := `{"jsonrpc":"2.0","id":2,"method":"tools/call","params":{"name":"task.get","arguments":{"task_id":"T"}}}`
	post(init, 401)
	post(init, 200, first)
	post(get, 401)
	post(get, 401, first, second)
	post(get, 401, rand.Text())
	if !strings.Contains(post(get, 200, first), "result") {
		t.Fatal("no result")
	}
	if !strings.Contains(post(get, 200, second), "FORBIDDEN") {
		t.Fatal("wrong workspace")
	}
	revoked = true
	post(get, 401, first)
	post(strings.Replace(get, `"task_id":"T"`, `"task_id":"T","task_id":"X"`, 1), 200, second)
	if calls.Load() != 2 {
		t.Fatal("unexpected exchange count", calls.Load())
	}
}

func TestPrepareFreezesIntent(t *testing.T) {
	p := c.Draft{Body: "合成草稿", Attachments: []string{"fixed"}}
	first := prepare(t, "task.create", p)
	next := prepare(t, "task.create", p)
	p.Attachments[0] = "changed"
	decode := func(params *sdk.CallToolParams) c.RequestID {
		t.Helper()
		raw, err := json.Marshal(params.Arguments)
		if err != nil {
			t.Fatal(err)
		}
		var args struct {
			c.Draft
			ID c.RequestID `json:"request_id"`
		}
		if json.Unmarshal(raw, &args) != nil || args.ID == "" || len(args.Attachments) != 1 || args.Attachments[0] != "fixed" {
			t.Fatal("intent changed after preparation")
		}
		return args.ID
	}
	if decode(first) == decode(next) {
		t.Fatal("new intent reused an old key")
	}
}
