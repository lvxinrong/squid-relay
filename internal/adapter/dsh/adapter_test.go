package dsh

import (
	"context"
	"encoding/binary"
	"encoding/json"
	"errors"
	"io"
	"log/slog"
	"net"
	"os"
	"os/exec"
	"path/filepath"
	"strings"
	"sync/atomic"
	"testing"
	"time"

	adapterpkg "github.com/lvxinrong/squid-relay/internal/adapter"
	c "github.com/lvxinrong/squid-relay/internal/contract"
)

var _ adapterpkg.Collector = (*recordingCollector)(nil)

func frameJSON(t *testing.T, text string) []byte {
	t.Helper()
	frame := make([]byte, 4+len(text))
	binary.BigEndian.PutUint32(frame[:4], uint32(len(text)))
	copy(frame[4:], text)
	return frame
}

func rawHostCall(t *testing.T, rawResponse []byte) hostResult {
	t.Helper()
	socketPath := filepath.Join(shortTempDir(t), "raw.sock")
	listener, err := net.Listen("unix", socketPath)
	if err != nil {
		t.Fatal(err)
	}
	done := make(chan struct{})
	go func() {
		defer close(done)
		conn, err := listener.Accept()
		if err != nil {
			return
		}
		defer conn.Close()
		header := make([]byte, 4)
		if _, err := io.ReadFull(conn, header); err != nil {
			return
		}
		length := binary.BigEndian.Uint32(header)
		if length > 1<<20 {
			return
		}
		body := make([]byte, int(length))
		if _, err := io.ReadFull(conn, body); err != nil {
			return
		}
		if len(rawResponse) > 0 {
			_, _ = conn.Write(rawResponse)
		}
	}()
	hc := &hostClient{socketPath: socketPath, maxFrameBytes: 1024, timeout: 500 * time.Millisecond}
	result := hc.call(context.Background(), "verify", sessionParams{BindingID: "B1", Session: testSession("A")}, &struct{}{})
	_ = listener.Close()
	select {
	case <-done:
	case <-time.After(time.Second):
		t.Fatal("raw server did not finish")
	}
	return result
}

func TestProtocolStrictFraming(t *testing.T) {
	valid := frameJSON(t, `{"id":"adapter-verify","result":{}}`)
	if res := rawHostCall(t, valid); res.err != nil || res.fault != nil {
		t.Fatalf("valid response rejected: %+v", res)
	}
	faultFrame := frameJSON(t, `{"id":"adapter-verify","error":{"code":"FORBIDDEN","message":"no"}}`)
	if res := rawHostCall(t, faultFrame); res.fault == nil || res.fault.Code != c.Forbidden {
		t.Fatalf("fault not decoded: %+v", res)
	}
	malformed := map[string][]byte{
		"zero":          {0, 0, 0, 0},
		"oversized":     {0, 0, 8, 0},
		"truncated":     {0, 0, 0, 10, '{', '}'},
		"empty-close":   nil,
		"mismatch-id":   frameJSON(t, `{"id":"other","result":{}}`),
		"both":          frameJSON(t, `{"id":"adapter-verify","result":{},"error":{"code":"FORBIDDEN","message":"x"}}`),
		"none":          frameJSON(t, `{"id":"adapter-verify"}`),
		"duplicate-key": frameJSON(t, `{"id":"adapter-verify","result":{},"result":{}}`),
		"unknown-field": frameJSON(t, `{"id":"adapter-verify","result":{},"extra":1}`),
		"unknown-code":  frameJSON(t, `{"id":"adapter-verify","error":{"code":"NOPE","message":"x"}}`),
		"empty-message": frameJSON(t, `{"id":"adapter-verify","error":{"code":"FORBIDDEN","message":""}}`),
		"result-null":   frameJSON(t, `{"id":"adapter-verify","result":null}`),
		"trailing":      frameJSON(t, `{"id":"adapter-verify","result":{}} {}`),
	}
	for name, raw := range malformed {
		t.Run(name, func(t *testing.T) {
			res := rawHostCall(t, raw)
			if res.err == nil {
				t.Fatalf("expected protocol error, got %+v", res)
			}
		})
	}
}

func TestVerifyInspectAndExplicitOffline(t *testing.T) {
	fh := startFakeHost(t)
	collector := &recordingCollector{}
	a, err := New(Config{SocketPath: fh.socketPath, Collector: collector, RequestTimeout: time.Second, PollInterval: 10 * time.Millisecond})
	if err != nil {
		t.Fatal(err)
	}
	defer a.Close()
	bound := testBinding("B1", testSession("A"))
	fh.SetReply(func(method string, _ json.RawMessage) fakeReply {
		switch method {
		case "verify":
			return fakeReply{result: struct{}{}}
		case "inspect":
			return fakeReply{result: inspectResult{State: "idle"}}
		}
		return fakeReply{faultCode: "INVALID_REQUEST"}
	})
	if err := a.Verify(context.Background(), "Q1", bound); err != nil {
		t.Fatal(err)
	}
	if fh.Count("verify") != 1 {
		t.Fatalf("verify calls = %d", fh.Count("verify"))
	}
	var params sessionParams
	if err := json.Unmarshal(fh.Params("verify")[0], &params); err != nil || params.BindingID != "B1" || params.Session != bound.Session {
		t.Fatalf("verify params = %+v, err = %v", params, err)
	}
	bad := bound
	bad.Session.Terminal = "kimi-code"
	if code := codeOf(t, a.Verify(context.Background(), "Q1", bad)); code != c.Forbidden {
		t.Fatalf("wrong terminal code = %s", code)
	}
	if fh.Count("verify") != 1 {
		t.Fatal("invalid binding must not call host")
	}
	fh.SetReply(func(method string, params json.RawMessage) fakeReply {
		if method == "verify" {
			return fakeReply{faultCode: "FORBIDDEN"}
		}
		var p sessionParams
		_ = json.Unmarshal(params, &p)
		return fakeReply{result: inspectResult{State: "idle"}}
	})
	if code := codeOf(t, a.Verify(context.Background(), "Q2", bound)); code != c.Forbidden {
		t.Fatalf("host fault code = %s", code)
	}
	for _, state := range []c.SessionState{c.Idle, c.Busy, c.Approval, c.Missing, c.Unknown, c.Offline} {
		state := state
		fh.SetReply(func(method string, _ json.RawMessage) fakeReply {
			return fakeReply{result: inspectResult{State: string(state)}}
		})
		got, err := a.Inspect(context.Background(), "Q", bound)
		if err != nil || got != state {
			t.Fatalf("inspect %s = %s, %v", state, got, err)
		}
	}
	fh.SetReply(func(string, json.RawMessage) fakeReply {
		return fakeReply{result: inspectResult{State: "weird"}}
	})
	if code := codeOf(t, func() error { _, err := a.Inspect(context.Background(), "Q", bound); return err }()); code != c.InvalidRequest {
		t.Fatalf("invalid state code = %s", code)
	}

	// No server and no lease: not explicit offline.
	noServer := filepath.Join(shortTempDir(t), "missing.sock")
	collector2 := &recordingCollector{}
	a2, err := New(Config{SocketPath: noServer, Collector: collector2})
	if err != nil {
		t.Fatal(err)
	}
	defer a2.Close()
	if err := a2.Verify(context.Background(), "Q", bound); errors.Is(err, ErrHostOffline) || codeOf(t, err) != c.Unavailable {
		t.Fatalf("no-lease verify = %v", err)
	}
	if _, err := a2.Inspect(context.Background(), "Q", bound); err == nil || codeOf(t, err) != c.Unavailable {
		t.Fatalf("no-lease inspect = %v", err)
	}
	// Stopped lease is explicit offline.
	writeLeaseForTest(t, noServer, leaseInfo{Schema: 1, InstanceID: "inst-1", PID: 1234, Status: "stopped"})
	if err := a2.Verify(context.Background(), "Q", bound); !errors.Is(err, ErrHostOffline) {
		t.Fatalf("stopped lease verify = %v", err)
	}
	state, err := a2.Inspect(context.Background(), "Q", bound)
	if err != nil || state != c.Offline {
		t.Fatalf("stopped lease inspect = %s, %v", state, err)
	}
	// Running lease with dead PID is explicit offline.
	cmd := exec.Command("sh", "-c", "exit 0")
	if err := cmd.Start(); err != nil {
		t.Fatal(err)
	}
	deadPID := cmd.Process.Pid
	_ = cmd.Wait()
	writeLeaseForTest(t, noServer, leaseInfo{Schema: 1, InstanceID: "inst-2", PID: deadPID, Status: "running"})
	if err := a2.Verify(context.Background(), "Q", bound); !errors.Is(err, ErrHostOffline) {
		t.Fatalf("dead pid verify = %v", err)
	}
	// Running lease with live PID is not explicit proof.
	writeLeaseForTest(t, noServer, leaseInfo{Schema: 1, InstanceID: "inst-3", PID: os.Getpid(), Status: "running"})
	if err := a2.Verify(context.Background(), "Q", bound); errors.Is(err, ErrHostOffline) || codeOf(t, err) != c.Unavailable {
		t.Fatalf("live pid verify = %v", err)
	}
	if state, err := a2.Inspect(context.Background(), "Q", bound); err == nil || state == c.Offline {
		t.Fatalf("live pid inspect = %s, %v", state, err)
	}
	// Corrupt lease remains non-explicit.
	if err := os.WriteFile(noServer+leaseSuffix, []byte("{broken"), 0o600); err != nil {
		t.Fatal(err)
	}
	if err := a2.Verify(context.Background(), "Q", bound); errors.Is(err, ErrHostOffline) || codeOf(t, err) != c.Unavailable {
		t.Fatalf("corrupt lease verify = %v", err)
	}
}

func TestDispatchResumeValidationAndMapping(t *testing.T) {
	fh := startFakeHost(t)
	collector := &recordingCollector{}
	a, err := New(Config{SocketPath: fh.socketPath, Collector: collector, RequestTimeout: time.Second, PollInterval: 50 * time.Millisecond})
	if err != nil {
		t.Fatal(err)
	}
	defer a.Close()
	bound := testBinding("B1", testSession("A"))
	delivery := c.Delivery{BindingID: "B1", DispatchID: "D1"}
	// Unknown binding is rejected before any host call.
	if code := codeOf(t, func() error { _, err := a.Dispatch(context.Background(), "Q", delivery); return err }()); code != c.Forbidden {
		t.Fatalf("unknown binding code = %s", code)
	}
	if fh.Count("dispatch") != 0 {
		t.Fatal("unknown binding must not call host")
	}
	if err := a.RememberBinding(bound); err != nil {
		t.Fatal(err)
	}
	var stage atomic.Value
	stage.Store("received")
	fh.SetReply(func(method string, params json.RawMessage) fakeReply {
		switch method {
		case "dispatch":
			switch stage.Load().(string) {
			case "received":
				return fakeReply{result: offeredResult{DispatchID: "D1", Disposition: "received", PromptID: "P1"}}
			case "busy":
				return fakeReply{faultCode: "WORKER_BUSY"}
			case "rejected":
				return fakeReply{result: offeredResult{DispatchID: "D1", Disposition: "rejected"}}
			case "missing-prompt":
				return fakeReply{result: offeredResult{DispatchID: "D1", Disposition: "received"}}
			case "drop":
				return fakeReply{dropResponse: true}
			}
		case "resume":
			switch stage.Load().(string) {
			case "resume-received":
				return fakeReply{result: offeredResult{DispatchID: "D2", Disposition: "received", PromptID: "P2"}}
			case "busy":
				return fakeReply{faultCode: "WORKER_BUSY"}
			}
		case "evidence":
			var p evidenceParams
			_ = json.Unmarshal(params, &p)
			mode := c.ModeDispatch
			prompt := "P1"
			if p.DispatchID == "D2" {
				mode = c.ModeResume
				prompt = "P2"
			}
			return fakeReply{result: evidenceResult{DispatchID: p.DispatchID, Observation: "running", Mode: mode, PromptID: prompt}}
		}
		return fakeReply{faultCode: "INVALID_REQUEST"}
	})
	offered, err := a.Dispatch(context.Background(), "Q", delivery)
	if err != nil || offered.DispatchID != "D1" || offered.Disposition != c.Received || offered.PromptID != "P1" {
		t.Fatalf("dispatch = %+v, %v", offered, err)
	}
	var dp dispatchParams
	if err := json.Unmarshal(fh.Params("dispatch")[0], &dp); err != nil || dp.Mode != c.ModeDispatch || dp.DispatchID != "D1" || dp.BindingID != "B1" || dp.Session != bound.Session {
		t.Fatalf("dispatch params = %+v, %v", dp, err)
	}
	stage.Store("busy")
	if code := codeOf(t, func() error { _, err := a.Dispatch(context.Background(), "Q", delivery); return err }()); code != c.WorkerBusy {
		t.Fatalf("busy dispatch code = %s", code)
	}
	stage.Store("rejected")
	if rej, err := a.Dispatch(context.Background(), "Q", delivery); err != nil || rej.Disposition != c.Rejected {
		t.Fatalf("rejected dispatch = %+v, %v", rej, err)
	}
	stage.Store("missing-prompt")
	if code := codeOf(t, func() error { _, err := a.Dispatch(context.Background(), "Q", delivery); return err }()); code != c.InvalidRequest {
		t.Fatalf("missing prompt code = %s", code)
	}
	stage.Store("drop")
	if code := codeOf(t, func() error { _, err := a.Dispatch(context.Background(), "Q", delivery); return err }()); code != c.OutcomeUnknown {
		t.Fatalf("dropped dispatch code = %s", code)
	}
	// Resume validation.
	if code := codeOf(t, func() error {
		_, err := a.Resume(context.Background(), "Q", c.ResumeInput{Delivery: c.Delivery{BindingID: "B1", DispatchID: "D2"}, Previous: ""})
		return err
	}()); code != c.InvalidRequest {
		t.Fatalf("empty previous code = %s", code)
	}
	if code := codeOf(t, func() error {
		_, err := a.Resume(context.Background(), "Q", c.ResumeInput{Delivery: c.Delivery{BindingID: "B1", DispatchID: "D2"}, Previous: "D2"})
		return err
	}()); code != c.InvalidRequest {
		t.Fatalf("same previous code = %s", code)
	}
	if fh.Count("resume") != 0 {
		t.Fatal("invalid resume must not call host")
	}
	stage.Store("resume-received")
	resumed, err := a.Resume(context.Background(), "Q", c.ResumeInput{Delivery: c.Delivery{BindingID: "B1", DispatchID: "D2"}, Previous: "D1"})
	if err != nil || resumed.PromptID != "P2" {
		t.Fatalf("resume = %+v, %v", resumed, err)
	}
	var rp resumeParams
	if err := json.Unmarshal(fh.Params("resume")[0], &rp); err != nil || rp.PreviousDispatchID != "D1" || rp.DispatchID != "D2" {
		t.Fatalf("resume params = %+v, %v", rp, err)
	}
	stage.Store("busy")
	if code := codeOf(t, func() error {
		_, err := a.Resume(context.Background(), "Q", c.ResumeInput{Delivery: c.Delivery{BindingID: "B1", DispatchID: "D2"}, Previous: "D1"})
		return err
	}()); code != c.WorkerBusy {
		t.Fatalf("busy resume code = %s", code)
	}
	if _, err := New(Config{SocketPath: ""}); err == nil {
		t.Fatal("empty socket path accepted")
	}
	if _, err := New(Config{SocketPath: "/tmp/x"}); err == nil {
		t.Fatal("nil collector accepted")
	}
}

func TestRememberBindingConflictAndClose(t *testing.T) {
	fh := startFakeHost(t)
	a, err := New(Config{SocketPath: fh.socketPath, Collector: &recordingCollector{}})
	if err != nil {
		t.Fatal(err)
	}
	if err := a.RememberBinding(c.Binding{}); err == nil || codeOf(t, err) != c.InvalidRequest {
		t.Fatalf("empty binding = %v", err)
	}
	if err := a.RememberBinding(testBinding("B1", testSession("A"))); err != nil {
		t.Fatal(err)
	}
	if err := a.RememberBinding(testBinding("B1", testSession("B"))); err == nil || codeOf(t, err) != c.Forbidden {
		t.Fatalf("binding conflict = %v", err)
	}
	if err := a.RememberBinding(testBinding("B1", testSession("A"))); err != nil {
		t.Fatal(err)
	}
	// Verify of a known binding with a differing session is forbidden before host.
	if err := a.Verify(context.Background(), "Q", testBinding("B1", testSession("B"))); err == nil || codeOf(t, err) != c.Forbidden {
		t.Fatalf("verify conflict = %v", err)
	}
	// Close is idempotent.
	if err := a.Close(); err != nil {
		t.Fatal(err)
	}
	if err := a.Close(); err != nil {
		t.Fatal(err)
	}
}

func TestLogsExcludeSensitiveContent(t *testing.T) {
	fh := startFakeHost(t)
	var logs syncBuffer
	logger := slog.New(slog.NewJSONHandler(&logs, nil))
	collector := &recordingCollector{}
	a, err := New(Config{SocketPath: fh.socketPath, Collector: collector, Logger: logger, PollInterval: 10 * time.Millisecond, RetryDelay: 10 * time.Millisecond})
	if err != nil {
		t.Fatal(err)
	}
	bound := testBinding("B1", testSession("A"))
	if err := a.RememberBinding(bound); err != nil {
		t.Fatal(err)
	}
	answerSentinel := "ANSWER_SENTINEL_GO_ADAPTER"
	fh.SetReply(func(method string, _ json.RawMessage) fakeReply {
		if method == "evidence" {
			return fakeReply{result: completedEvidence("D1", c.ModeDispatch, "P1", "7", answerSentinel)}
		}
		return fakeReply{faultCode: "INVALID_REQUEST"}
	})
	_, err = a.Recover(context.Background(), "Q", c.Delivery{BindingID: "B1", DispatchID: "D1"})
	if err != nil {
		t.Fatal(err)
	}
	waitFor(t, time.Second, func() bool { return len(collector.Submits()) == 1 })
	_ = a.Close()
	if strings.Contains(logs.String(), answerSentinel) {
		t.Fatal("answer sentinel leaked into adapter logs")
	}
}
