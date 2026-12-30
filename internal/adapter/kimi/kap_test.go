package kimi

import (
	"context"
	"encoding/json/v2"
	"errors"
	"fmt"
	"net/http"
	"net/http/httptest"
	"os"
	"path/filepath"
	"sync"
	"testing"
	"time"

	c "github.com/lvxinrong/squid-relay/internal/contract"
)

type kapFixture struct {
	mu        sync.Mutex
	session   kapSession
	turns     []Turn
	puts      int
	getStatus int
	dropPut   bool
	putStatus int
	lastBody  map[string]any
}

func (f *kapFixture) handler(t *testing.T) http.Handler {
	return http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		if r.Header.Get("Authorization") != "Bearer fixture-token" {
			w.WriteHeader(http.StatusUnauthorized)
			return
		}
		f.mu.Lock()
		defer f.mu.Unlock()
		if r.URL.Path == "/api/v1/sessions/session_a" && r.Method == http.MethodGet {
			if f.getStatus != 0 {
				w.WriteHeader(f.getStatus)
				return
			}
			writeKAPJSON(t, w, map[string]any{"code": 0, "data": f.session})
			return
		}
		if r.URL.Path == "/api/v1/sessions/session_a/prompts/D1" && r.Method == http.MethodPut {
			f.puts++
			if f.dropPut {
				conn, _, err := w.(http.Hijacker).Hijack()
				if err != nil {
					t.Error(err)
					return
				}
				_ = conn.Close()
				return
			}
			if f.putStatus != 0 {
				w.WriteHeader(f.putStatus)
				return
			}
			if err := json.UnmarshalRead(r.Body, &f.lastBody); err != nil {
				t.Error(err)
				w.WriteHeader(http.StatusBadRequest)
				return
			}
			writeKAPJSON(t, w, map[string]any{"code": 0, "data": map[string]any{"prompt_id": "D1"}})
			return
		}
		if r.URL.Path == "/api/v1/sessions/session_a/agents/main/turns" && r.Method == http.MethodGet {
			if r.URL.Query().Get("page_size") != "6" {
				t.Error("missing bounded history")
			}
			writeKAPJSON(t, w, map[string]any{"code": 0, "data": map[string]any{"turns": f.turns}})
			return
		}
		w.WriteHeader(http.StatusNotFound)
	})
}

func writeKAPJSON(t *testing.T, w http.ResponseWriter, value any) {
	t.Helper()
	raw, err := json.Marshal(value)
	if err != nil {
		t.Error(err)
		return
	}
	w.Header().Set("Content-Type", "application/json")
	_, _ = w.Write(raw)
}

func newKAPFixture(t *testing.T) (*KAPHost, *kapFixture) {
	t.Helper()
	archived := false
	fixture := &kapFixture{session: kapSession{ID: "session_a", CWD: "/tmp/project", WorkspaceID: "workspace", Activity: "idle", PendingInteraction: "none", Archived: &archived}}
	server := httptest.NewServer(fixture.handler(t))
	t.Cleanup(server.Close)
	host, err := NewKAPHost(KAPConfig{BaseURL: server.URL + "/api/v1/sessions/", Token: "fixture-token", HostID: "test-host"})
	if err != nil {
		t.Fatal(err)
	}
	return host, fixture
}

func TestKAPHostVerifyInspectOfferAndTurns(t *testing.T) {
	host, fixture := newKAPFixture(t)
	session := adapterBinding().Session
	if err := host.Verify(t.Context(), session); err != nil {
		t.Fatal(err)
	}
	if state, err := host.Inspect(t.Context(), session); err != nil || state != c.Idle {
		t.Fatal(state, err)
	}
	d := c.Delivery{BindingID: "B1", DispatchID: "D1"}
	signal, _ := SignalFor(d, false)
	offered, err := host.Offer(t.Context(), session, Offer{Delivery: d, Signal: signal})
	if err != nil || offered.Disposition != c.Received || offered.PromptID != "D1" {
		t.Fatal(offered, err)
	}
	fixture.mu.Lock()
	if fixture.puts != 1 || fixture.lastBody["delivery"] != "queue" {
		t.Fatalf("puts=%d body=%v", fixture.puts, fixture.lastBody)
	}
	_, turn := receiptFixture(t, "D1")
	fixture.turns = []Turn{turn}
	fixture.mu.Unlock()
	turns, err := host.Turns(t.Context(), session)
	if err != nil || len(turns) != 1 || turns[0].Items[0].PromptIDs[0] != "D1" {
		t.Fatal(turns, err)
	}
}

func TestKAPHostBusyAfterInspectDoesNotPutPrompt(t *testing.T) {
	host, fixture := newKAPFixture(t)
	session := adapterBinding().Session
	if state, err := host.Inspect(t.Context(), session); err != nil || state != c.Idle {
		t.Fatal(state, err)
	}
	fixture.mu.Lock()
	fixture.session.Activity = "turn"
	fixture.mu.Unlock()
	d := c.Delivery{BindingID: "B1", DispatchID: "D1"}
	offered, err := host.Offer(t.Context(), session, Offer{Delivery: d})
	if !errors.Is(err, ErrBusy) || offered.Disposition != c.Rejected {
		t.Fatal(offered, err)
	}
	fixture.mu.Lock()
	fixture.session.Activity = "idle"
	puts := fixture.puts
	fixture.mu.Unlock()
	time.Sleep(20 * time.Millisecond)
	fixture.mu.Lock()
	defer fixture.mu.Unlock()
	if fixture.puts != 0 || puts != 0 {
		t.Fatalf("prompt queued or delayed: %d", fixture.puts)
	}
}

func TestKAPHostDroppedPromptResponseIsUncertain(t *testing.T) {
	host, fixture := newKAPFixture(t)
	fixture.mu.Lock()
	fixture.dropPut = true
	fixture.mu.Unlock()
	d := c.Delivery{BindingID: "B1", DispatchID: "D1"}
	offered, err := host.Offer(t.Context(), adapterBinding().Session, Offer{Delivery: d})
	if !errors.Is(err, ErrUncertain) || offered.Disposition != c.Uncertain {
		t.Fatal(offered, err)
	}
	fixture.mu.Lock()
	defer fixture.mu.Unlock()
	if fixture.puts != 1 {
		t.Fatalf("puts=%d", fixture.puts)
	}
}

func TestKAPHostPromptConflictIsUncertainRatherThanRejected(t *testing.T) {
	host, fixture := newKAPFixture(t)
	fixture.mu.Lock()
	fixture.putStatus = http.StatusConflict
	fixture.mu.Unlock()
	d := c.Delivery{BindingID: "B1", DispatchID: "D1"}
	offered, err := host.Offer(t.Context(), adapterBinding().Session, Offer{Delivery: d})
	if !errors.Is(err, ErrUncertain) || offered.Disposition != c.Uncertain {
		t.Fatal(offered, err)
	}
	fixture.mu.Lock()
	defer fixture.mu.Unlock()
	if fixture.puts != 1 {
		t.Fatalf("puts=%d", fixture.puts)
	}
}

func TestKAPHostPermissionDeniedIsNotOffline(t *testing.T) {
	for _, code := range []int{http.StatusUnauthorized, http.StatusForbidden} {
		host, fixture := newKAPFixture(t)
		fixture.mu.Lock()
		fixture.getStatus = code
		fixture.mu.Unlock()
		state, err := host.Inspect(t.Context(), adapterBinding().Session)
		if state != c.Unknown || !errors.Is(err, ErrPermission) || errors.Is(err, ErrOffline) {
			t.Fatalf("HTTP %d inspect=%s err=%v", code, state, err)
		}
		if _, turnErr := host.Turns(t.Context(), adapterBinding().Session); !errors.Is(turnErr, ErrPermission) || errors.Is(turnErr, ErrOffline) {
			t.Fatalf("HTTP %d turns err=%v", code, turnErr)
		}
	}
}

func TestKAPHostApprovalAndCancellationAreDistinct(t *testing.T) {
	host, fixture := newKAPFixture(t)
	fixture.mu.Lock()
	fixture.session.PendingInteraction = "approval"
	fixture.mu.Unlock()
	if state, err := host.Inspect(t.Context(), adapterBinding().Session); err != nil || state != c.Approval {
		t.Fatal(state, err)
	}
	fixture.mu.Lock()
	fixture.session.PendingInteraction = "none"
	fixture.mu.Unlock()
	if state, err := host.Inspect(t.Context(), adapterBinding().Session); err != nil || state != c.Idle {
		t.Fatal(state, err)
	}
	ctx, cancel := context.WithCancel(t.Context())
	cancel()
	state, err := host.Inspect(ctx, adapterBinding().Session)
	if !errors.Is(err, context.Canceled) || state != c.Unknown {
		t.Fatal(state, err)
	}
}

func TestLoadKAPFailuresAreNotConfirmedOffline(t *testing.T) {
	if _, err := LoadKAP(t.TempDir(), "test-host"); err == nil || errors.Is(err, ErrOffline) {
		t.Fatalf("missing runtime classified as offline: %v", err)
	}
	root := t.TempDir()
	instances := filepath.Join(root, "server", "instances")
	if err := os.MkdirAll(instances, 0o700); err != nil {
		t.Fatal(err)
	}
	body := []byte(`{"product":"kimi-code-desktop","host":"127.0.0.1","port":43210}`)
	for _, name := range []string{"one.json", "two.json"} {
		if err := os.WriteFile(filepath.Join(instances, name), body, 0o600); err != nil {
			t.Fatal(err)
		}
	}
	if _, err := LoadKAP(root, "test-host"); !errors.Is(err, ErrConflict) || errors.Is(err, ErrOffline) {
		t.Fatalf("ambiguous runtime classified incorrectly: %v", err)
	}
	if err := os.Remove(filepath.Join(instances, "two.json")); err != nil {
		t.Fatal(err)
	}
	if _, err := LoadKAP(root, "test-host"); err == nil || errors.Is(err, ErrOffline) {
		t.Fatalf("missing credential classified as offline: %v", err)
	}
}

func TestLoadKAPUsesExplicitPrivateRuntime(t *testing.T) {
	root := t.TempDir()
	instances := filepath.Join(root, "server", "instances")
	if err := os.MkdirAll(instances, 0o700); err != nil {
		t.Fatal(err)
	}
	if err := os.WriteFile(filepath.Join(root, "server.token"), []byte("fixture-token\n"), 0o600); err != nil {
		t.Fatal(err)
	}
	body := fmt.Sprintf(`{"product":"kimi-code-desktop","host":"127.0.0.1","port":43210}`)
	if err := os.WriteFile(filepath.Join(instances, "fixture.json"), []byte(body), 0o600); err != nil {
		t.Fatal(err)
	}
	host, err := LoadKAP(root, "test-host")
	if err != nil {
		t.Fatal(err)
	}
	if host.base != "http://127.0.0.1:43210/api/v1/sessions/" || host.token != "fixture-token" || host.hostID != "test-host" {
		t.Fatalf("unexpected KAP configuration")
	}
	if _, err := NewKAPHost(KAPConfig{BaseURL: "http://example.com/api/v1/sessions/", Token: "fixture-token", HostID: "test-host"}); err == nil {
		t.Fatal("accepted non-loopback KAP endpoint")
	}
}
