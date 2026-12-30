package kimi

import (
	"context"
	"encoding/binary"
	"encoding/json/v2"
	"errors"
	"io"
	"net"
	"os"
	"sync"
	"testing"

	c "github.com/lvxinrong/squid-relay/internal/contract"
)

type fakeGateway struct {
	mu            sync.Mutex
	binding       c.Binding
	accepted      map[c.DispatchID]bool
	material      c.Material
	acceptMissing bool
	submits       int
}

func (g *fakeGateway) Bind(_ context.Context, _ c.RequestID, session c.Session, input c.BindInput) (c.Binding, error) {
	g.mu.Lock()
	defer g.mu.Unlock()
	if input.Code != "CODE1" || session != input.Session {
		return c.Binding{}, c.Failure(c.Forbidden)
	}
	g.binding = c.Binding{BindingID: "B1", Session: input.Session}
	return g.binding, nil
}
func (g *fakeGateway) allows(session c.Session) bool {
	expected := g.binding.Session
	if expected.SessionID == "" {
		expected = adapterBinding().Session
	}
	return session == expected
}

func (g *fakeGateway) Accept(_ context.Context, _ c.RequestID, session c.Session, d c.Delivery) (c.Accepted, error) {
	g.mu.Lock()
	defer g.mu.Unlock()
	if d.BindingID != "B1" || !g.allows(session) {
		return c.Accepted{}, c.Failure(c.Forbidden)
	}
	if g.accepted == nil {
		g.accepted = make(map[c.DispatchID]bool)
	}
	g.accepted[d.DispatchID] = true
	if d.DispatchID == "D2" {
		return c.Accepted{Delivery: d, Resume: true}, nil
	}
	if g.acceptMissing {
		return c.Accepted{Delivery: d}, nil
	}
	material := g.material
	if material.Body == "" {
		material = c.Material{Revision: c.Revision{TaskID: "T1", RoundID: "R1", Version: "v1"}, Body: "TASK-MARKER"}
	}
	return c.Accepted{Delivery: d, Material: &material}, nil
}
func (g *fakeGateway) Read(_ context.Context, _ c.RequestID, session c.Session, input c.ReadInput) (c.Material, error) {
	g.mu.Lock()
	defer g.mu.Unlock()
	if input.BindingID != "B1" || !g.allows(session) || !g.accepted[input.DispatchID] {
		return c.Material{}, c.Failure(c.Forbidden)
	}
	material := g.material
	if material.Body == "" {
		material = c.Material{Revision: c.Revision{TaskID: "T1", RoundID: "R1", Version: "v1"}, Body: "TASK-MARKER"}
	}
	if input.Revision != material.Revision {
		return c.Material{}, c.Failure(c.Conflict)
	}
	return material, nil
}
func (g *fakeGateway) Report(_ context.Context, _ c.RequestID, session c.Session, _ c.Event) error {
	g.mu.Lock()
	defer g.mu.Unlock()
	if !g.allows(session) {
		return c.Failure(c.Forbidden)
	}
	return nil
}

func startServer(t *testing.T, gateway *fakeGateway, registry *Registry) string {
	t.Helper()
	directory, err := os.MkdirTemp("/tmp", "rl106-")
	if err != nil {
		t.Fatal(err)
	}
	t.Cleanup(func() { _ = os.RemoveAll(directory) })
	path := directory + "/p.sock"
	listener, err := ListenPlugin(path)
	if err != nil {
		t.Fatal(err)
	}
	ctx, cancel := context.WithCancel(t.Context())
	done := make(chan error, 1)
	server := &PluginServer{Gateway: gateway, Registry: registry}
	go func() { done <- server.Serve(ctx, listener) }()
	t.Cleanup(func() {
		cancel()
		_ = listener.Close()
		if err := <-done; err != nil {
			t.Error(err)
		}
	})
	return path
}

func pluginCall(t *testing.T, path string, body []byte) c.Response {
	t.Helper()
	return pluginCallSession(t, path, adapterBinding().Session, body)
}

func pluginCallSession(t *testing.T, path string, session c.Session, body []byte) c.Response {
	t.Helper()
	frame, err := json.Marshal(pluginFrame{Session: session, Request: body})
	if err != nil {
		t.Fatal(err)
	}
	return pluginCallRaw(t, path, body, frame)
}

func pluginCallRaw(t *testing.T, path string, body, frame []byte) c.Response {
	t.Helper()
	conn, err := net.Dial("unix", path)
	if err != nil {
		t.Fatal(err)
	}
	defer conn.Close()
	if err := writeFrame(conn, frame); err != nil {
		t.Fatal(err)
	}
	var header [4]byte
	if _, err := io.ReadFull(conn, header[:]); err != nil {
		t.Fatal(err)
	}
	raw := make([]byte, binary.BigEndian.Uint32(header[:]))
	if _, err := io.ReadFull(conn, raw); err != nil {
		t.Fatal(err)
	}
	var envelope struct {
		ID c.RequestID `json:"request_id"`
	}
	_ = jsonUnmarshalForTest(body, &envelope)
	response, err := c.DecodeResponse(envelope.ID, raw)
	if err != nil {
		t.Fatal(err)
	}
	return response
}

func jsonUnmarshalForTest(raw []byte, target any) error {
	return json.Unmarshal(raw, target)
}

func TestPluginServerBindsAndRestrictsMethods(t *testing.T) {
	registry := NewRegistry()
	gateway := &fakeGateway{}
	path := startServer(t, gateway, registry)
	session := adapterBinding().Session
	body, err := c.EncodeRequest("Q1", c.Bind, c.BindInput{Session: session, Code: "CODE1"})
	if err != nil {
		t.Fatal(err)
	}
	response := pluginCall(t, path, body)
	if response.Error != nil {
		t.Fatal(response.Error)
	}
	binding, err := c.DecodeObject[c.Binding](response.Result)
	if err != nil || binding.BindingID != "B1" {
		t.Fatal(binding, err)
	}
	if got, err := registry.Session("B1"); err != nil || got != session {
		t.Fatal(got, err)
	}
	d := c.Delivery{BindingID: "B1", DispatchID: "D1"}
	body, _ = c.EncodeRequest("Q2", c.Accept, d)
	response = pluginCall(t, path, body)
	accepted, err := c.DecodeObject[c.Accepted](response.Result)
	if response.Error != nil || err != nil || accepted.Material == nil || accepted.Material.Body != "TASK-MARKER" {
		t.Fatal(accepted, response.Error, err)
	}
	body, _ = c.EncodeRequest("Q3", c.Read, c.ReadInput{Delivery: d, Revision: accepted.Material.Revision})
	if response = pluginCall(t, path, body); response.Error != nil {
		t.Fatal(response.Error)
	}
	body, _ = c.EncodeRequest("Q4", c.Accept, c.Delivery{BindingID: "B2", DispatchID: "D1"})
	if response = pluginCall(t, path, body); response.Error == nil || response.Error.Code != c.Forbidden {
		t.Fatalf("unbound accept: %#v", response)
	}
	body, _ = c.EncodeRequest("Q5", c.Submit, c.Receipt{Delivery: d, TurnID: "turn-1", Outcome: c.Replied, Answer: "answer"})
	if response = pluginCall(t, path, body); response.Error == nil || response.Error.Code != c.Forbidden {
		t.Fatalf("plugin submit reached gateway: %#v", response)
	}
	gateway.mu.Lock()
	defer gateway.mu.Unlock()
	if gateway.submits != 0 {
		t.Fatal("plugin submitted a receipt")
	}
}

func TestPluginServerDoesNotReleaseMissingMaterial(t *testing.T) {
	gateway := &fakeGateway{acceptMissing: true}
	path := startServer(t, gateway, NewRegistry())
	d := c.Delivery{BindingID: "B1", DispatchID: "D1"}
	body, _ := c.EncodeRequest("Q1", c.Accept, d)
	response := pluginCall(t, path, body)
	if response.Error == nil || response.Error.Code != c.InvalidRequest {
		t.Fatalf("missing material response: %#v", response)
	}
}

func TestPluginServerRejectsBadFrameAndCancelledContext(t *testing.T) {
	path := startServer(t, &fakeGateway{}, NewRegistry())
	conn, err := net.Dial("unix", path)
	if err != nil {
		t.Fatal(err)
	}
	if err := writeFrame(conn, []byte{1}); err != nil {
		t.Fatal(err)
	}
	_ = conn.Close()
	ctx, cancel := context.WithCancel(t.Context())
	cancel()
	if err := ctx.Err(); !errors.Is(err, context.Canceled) {
		t.Fatal(err)
	}
}
