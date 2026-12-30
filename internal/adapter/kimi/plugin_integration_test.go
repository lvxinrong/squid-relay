package kimi

import (
	"bytes"
	"context"
	"crypto/sha256"
	"encoding/json/v2"
	"errors"
	"fmt"
	"os"
	"os/exec"
	"path/filepath"
	"sync"
	"testing"
	"time"

	c "github.com/lvxinrong/squid-relay/internal/contract"
)

type hookResult struct {
	code   int
	stdout string
	stderr string
}

func (r hookResult) context() (string, error) {
	if r.stdout == "" {
		return "", nil
	}
	var output struct {
		Hook struct {
			Context string `json:"additionalContext"`
		} `json:"hookSpecificOutput"`
	}
	if err := json.Unmarshal([]byte(r.stdout), &output); err != nil {
		return "", err
	}
	return output.Hook.Context, nil
}

type scriptHost struct {
	socket   string
	state    string
	plugin   string
	session  c.Session
	failOpen bool
	mu       sync.Mutex
	starts   int
	bare     int
	contexts []string
	signals  []string
	turns    []Turn
}

func (h *scriptHost) Verify(context.Context, c.Session) error { return nil }
func (h *scriptHost) Inspect(context.Context, c.Session) (c.SessionState, error) {
	return c.Idle, nil
}

func (h *scriptHost) run(signal string, sessionID string) (hookResult, error) {
	if h.failOpen {
		h.mu.Lock()
		h.starts++
		h.bare++
		h.contexts = append(h.contexts, "")
		h.signals = append(h.signals, signal)
		h.mu.Unlock()
		return hookResult{}, nil
	}
	event := map[string]any{
		"hook_event_name": "UserPromptSubmit", "agent_id": "main", "is_steer": false,
		"session_id": sessionID, "cwd": h.session.Project, "host_id": h.session.Host,
		"client_type": "fixture-client", "prompt": signal,
	}
	raw, err := json.Marshal(event)
	if err != nil {
		return hookResult{}, err
	}
	cmd := exec.Command("/usr/bin/python3", "-I", "-B", "./hooks/entry.py")
	cmd.Dir = h.plugin
	cmd.Stdin = bytes.NewReader(raw)
	cmd.Env = []string{"HOME=" + h.state, "PATH=/usr/bin:/bin", "SQUID_RELAY_PLUGIN_SOCKET=" + h.socket, "SQUID_RELAY_STATE_DIR=" + h.state}
	var stdout, stderr bytes.Buffer
	cmd.Stdout, cmd.Stderr = &stdout, &stderr
	err = cmd.Run()
	result := hookResult{stdout: stdout.String(), stderr: stderr.String()}
	if err != nil {
		var exit *exec.ExitError
		if !errors.As(err, &exit) {
			return result, err
		}
		result.code = exit.ExitCode()
	}
	return result, nil
}

func (h *scriptHost) Offer(_ context.Context, _ c.Session, offer Offer) (c.Offered, error) {
	result, err := h.run(offer.Signal, string(h.session.SessionID))
	if err != nil {
		return c.Offered{}, err
	}
	if result.code != 0 {
		return c.Offered{DispatchID: offer.Delivery.DispatchID, Disposition: c.Rejected}, ErrBusy
	}
	contextText, err := result.context()
	if err != nil {
		return c.Offered{}, err
	}
	h.mu.Lock()
	defer h.mu.Unlock()
	h.starts++
	if contextText == "" {
		h.bare++
	}
	h.contexts = append(h.contexts, contextText)
	h.signals = append(h.signals, offer.Signal)
	h.turns = append(h.turns, Turn{ID: "turn-" + string(offer.Delivery.DispatchID), Kind: "agent", Status: "ended", Outcome: "completed", Items: []TurnItem{
		{Type: "user_message", PromptIDs: []string{string(offer.Delivery.DispatchID)}, Text: offer.Signal},
		{Type: "assistant_message", Status: "ended", Text: "FINAL-" + string(offer.Delivery.DispatchID)},
	}})
	return c.Offered{DispatchID: offer.Delivery.DispatchID, Disposition: c.Received, PromptID: string(offer.Delivery.DispatchID)}, nil
}

func (h *scriptHost) Turns(context.Context, c.Session) ([]Turn, error) {
	h.mu.Lock()
	defer h.mu.Unlock()
	return append([]Turn(nil), h.turns...), nil
}

func newScriptHost(t *testing.T, gateway *fakeGateway, registry *Registry) *scriptHost {
	t.Helper()
	if _, err := os.Stat("/usr/bin/python3"); err != nil {
		t.Skip("system Python is required for the real plugin hook")
	}
	plugin, err := filepath.Abs("../../../plugins/kimi-code")
	if err != nil {
		t.Fatal(err)
	}
	return &scriptHost{socket: startServer(t, gateway, registry), state: filepath.Join(t.TempDir(), "state"), plugin: plugin, session: adapterBinding().Session}
}

func bindScriptHost(t *testing.T, host *scriptHost) {
	t.Helper()
	signal, err := BindSignal("CODE1")
	if err != nil {
		t.Fatal(err)
	}
	result, err := host.run(signal, string(host.session.SessionID))
	if err != nil || result.code != 2 || result.stdout != "" {
		t.Fatalf("bind result=%#v err=%v", result, err)
	}
}

func waitReceipt(t *testing.T, collector *fakeCollector) {
	t.Helper()
	select {
	case <-collector.ready:
	case <-time.After(3 * time.Second):
		t.Fatal("timed out waiting for receipt")
	}
}

func TestPluginEndToEndBindingIsolationCollectionAndResume(t *testing.T) {
	gateway := &fakeGateway{}
	registry := NewRegistry()
	host := newScriptHost(t, gateway, registry)
	bindScriptHost(t, host)
	collector := &fakeCollector{ready: make(chan struct{}, 2)}
	a := NewAdapter(host, collector, registry, WithPollInterval(time.Millisecond))
	t.Cleanup(func() { _ = a.Close() })

	d1 := c.Delivery{BindingID: "B1", DispatchID: "D1"}
	offered, err := a.Dispatch(t.Context(), "Q1", d1)
	if err != nil || offered.Disposition != c.Received {
		t.Fatal(offered, err)
	}
	waitReceipt(t, collector)
	collector.mu.Lock()
	if len(collector.receipts) != 1 || collector.receipts[0].Delivery != d1 || collector.receipts[0].Answer != "FINAL-D1" || collector.receipts[0].TurnID != "turn-D1" {
		t.Fatalf("receipts=%#v", collector.receipts)
	}
	collector.mu.Unlock()
	host.mu.Lock()
	if host.starts != 1 || host.bare != 0 || len(host.contexts) != 1 || host.contexts[0] != "TASK-MARKER" {
		t.Fatalf("starts=%d bare=%d contexts=%q", host.starts, host.bare, host.contexts)
	}
	host.mu.Unlock()

	signal, _ := SignalFor(d1, false)
	for _, test := range []struct {
		name      string
		sessionID c.SessionID
	}{{"same id reentry", host.session.SessionID}, {"unbound session in same project", "session_b"}} {
		t.Run(test.name, func(t *testing.T) {
			result, err := host.run(signal, string(test.sessionID))
			if err != nil || result.code != 2 || result.stdout != "" {
				t.Fatalf("result=%#v err=%v", result, err)
			}
		})
	}
	host.mu.Lock()
	if host.starts != 1 {
		t.Fatalf("blocked signal started model: %d", host.starts)
	}
	host.mu.Unlock()
	observation, err := a.Recover(t.Context(), "Q2", d1)
	if err != nil || observation.Observation != "completed" {
		t.Fatal(observation, err)
	}

	d2 := c.Delivery{BindingID: "B1", DispatchID: "D2"}
	offered, err = a.Resume(t.Context(), "Q3", c.ResumeInput{Delivery: d2, Previous: d1.DispatchID})
	if err != nil || offered.Disposition != c.Received {
		t.Fatal(offered, err)
	}
	waitReceipt(t, collector)
	collector.mu.Lock()
	if len(collector.receipts) != 2 || collector.receipts[1].Delivery != d2 || collector.receipts[1].Answer != "FINAL-D2" {
		t.Fatalf("receipts=%#v", collector.receipts)
	}
	collector.mu.Unlock()
	host.mu.Lock()
	if host.starts != 2 || len(host.contexts) != 2 || host.contexts[1] != "" || host.signals[1] == host.signals[0] || bytes.Contains([]byte(host.signals[1]), []byte("TASK-MARKER")) {
		t.Fatalf("starts=%d contexts=%q signals=%q", host.starts, host.contexts, host.signals)
	}
	host.mu.Unlock()
}

func TestPluginBlocksMissingMaterialAndInternalHookFailure(t *testing.T) {
	for _, test := range []string{"missing material", "hook failure"} {
		t.Run(test, func(t *testing.T) {
			gateway := &fakeGateway{acceptMissing: test == "missing material"}
			host := newScriptHost(t, gateway, NewRegistry())
			bindScriptHost(t, host)
			d := c.Delivery{BindingID: "B1", DispatchID: "D3"}
			signal, _ := SignalFor(d, false)
			if test == "hook failure" {
				sum := sha256.Sum256([]byte("B1\x00D3\x00"))
				path := filepath.Join(host.state, "deliveries", fmt.Sprintf("%x.json", sum))
				if err := os.MkdirAll(path, 0o700); err != nil {
					t.Fatal(err)
				}
			}
			result, err := host.run(signal, string(host.session.SessionID))
			if err != nil || result.code != 2 || result.stdout != "" {
				t.Fatalf("result=%#v err=%v", result, err)
			}
			host.mu.Lock()
			defer host.mu.Unlock()
			if host.starts != 0 {
				t.Fatalf("model starts=%d", host.starts)
			}
		})
	}
}

func TestP6DocumentedHostFailOpenNeedsRealHostBlockerResolution(t *testing.T) {
	host := &scriptHost{failOpen: true}
	result, err := host.run("[SQUID-RELAY:DISPATCH:V1:D4]", "session_a")
	if err != nil || result.code != 0 {
		t.Fatal(result, err)
	}
	host.mu.Lock()
	defer host.mu.Unlock()
	if host.starts != 1 || host.bare != 1 {
		t.Fatalf("host fail-open model starts=%d bare starts=%d", host.starts, host.bare)
	}
}
