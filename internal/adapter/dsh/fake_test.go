package dsh

import (
	"bytes"
	"context"
	"encoding/binary"
	"encoding/json"
	"errors"
	"io"
	"net"
	"os"
	"path/filepath"
	"sync"
	"testing"
	"time"

	c "github.com/lvxinrong/squid-relay/internal/contract"
)

func shortTempDir(t *testing.T) string {
	t.Helper()
	dir, err := os.MkdirTemp("/tmp", "dsh-")
	if err != nil {
		dir = t.TempDir()
	}
	t.Cleanup(func() { _ = os.RemoveAll(dir) })
	return dir
}

type fakeReply struct {
	result       any
	faultCode    string
	dropResponse bool
}

type fakeHost struct {
	t          *testing.T
	socketPath string
	listener   net.Listener
	mu         sync.Mutex
	calls      map[string]int
	params     map[string][]json.RawMessage
	reply      func(method string, params json.RawMessage) fakeReply
	closed     chan struct{}
	closeOnce  sync.Once
	wg         sync.WaitGroup
}

type hostRequestEnvelope struct {
	ID     string          `json:"id"`
	Method string          `json:"method"`
	Params json.RawMessage `json:"params"`
}

func startFakeHost(t *testing.T) *fakeHost {
	t.Helper()
	dir := shortTempDir(t)
	socketPath := filepath.Join(dir, "host.sock")
	return startFakeHostAt(t, socketPath)
}

func startFakeHostAt(t *testing.T, socketPath string) *fakeHost {
	t.Helper()
	_ = os.Remove(socketPath)
	listener, err := net.Listen("unix", socketPath)
	if err != nil {
		t.Fatalf("listen unix: %v", err)
	}
	fh := &fakeHost{
		t:          t,
		socketPath: socketPath,
		listener:   listener,
		calls:      make(map[string]int),
		params:     make(map[string][]json.RawMessage),
		closed:     make(chan struct{}),
	}
	fh.reply = func(string, json.RawMessage) fakeReply { return fakeReply{faultCode: "INVALID_REQUEST"} }
	go fh.acceptLoop()
	t.Cleanup(fh.Close)
	return fh
}

func (f *fakeHost) Close() {
	f.closeOnce.Do(func() {
		close(f.closed)
		_ = f.listener.Close()
		_ = os.Remove(f.socketPath)
	})
	f.wg.Wait()
}

func (f *fakeHost) SetReply(fn func(method string, params json.RawMessage) fakeReply) {
	f.mu.Lock()
	f.reply = fn
	f.mu.Unlock()
}

func (f *fakeHost) Count(method string) int {
	f.mu.Lock()
	defer f.mu.Unlock()
	return f.calls[method]
}

func (f *fakeHost) Params(method string) []json.RawMessage {
	f.mu.Lock()
	defer f.mu.Unlock()
	out := make([]json.RawMessage, len(f.params[method]))
	for i, raw := range f.params[method] {
		out[i] = append(json.RawMessage(nil), raw...)
	}
	return out
}

func (f *fakeHost) acceptLoop() {
	for {
		conn, err := f.listener.Accept()
		if err != nil {
			return
		}
		f.wg.Add(1)
		go func() {
			defer f.wg.Done()
			defer conn.Close()
			f.handleConn(conn)
		}()
	}
}

func (f *fakeHost) handleConn(conn net.Conn) {
	header := make([]byte, 4)
	if _, err := io.ReadFull(conn, header); err != nil {
		return
	}
	length := binary.BigEndian.Uint32(header)
	if length == 0 || length > defaultMaxFrameBytes {
		return
	}
	body := make([]byte, int(length))
	if _, err := io.ReadFull(conn, body); err != nil {
		return
	}
	var req hostRequestEnvelope
	if err := json.Unmarshal(body, &req); err != nil || req.ID == "" || req.Method == "" {
		return
	}
	f.mu.Lock()
	f.calls[req.Method]++
	f.params[req.Method] = append(f.params[req.Method], append(json.RawMessage(nil), req.Params...))
	replyFn := f.reply
	f.mu.Unlock()
	reply := replyFn(req.Method, req.Params)
	if reply.dropResponse {
		return
	}
	var response any
	if reply.faultCode != "" {
		response = map[string]any{"id": req.ID, "error": map[string]string{"code": reply.faultCode, "message": "fault"}}
	} else {
		result := reply.result
		if result == nil {
			result = struct{}{}
		}
		response = map[string]any{"id": req.ID, "result": result}
	}
	raw, err := json.Marshal(response)
	if err != nil {
		return
	}
	frame := make([]byte, 4+len(raw))
	binary.BigEndian.PutUint32(frame[:4], uint32(len(raw)))
	copy(frame[4:], raw)
	for written := 0; written < len(frame); {
		n, err := conn.Write(frame[written:])
		if err != nil {
			return
		}
		written += n
	}
}

func writeLeaseForTest(t *testing.T, socketPath string, lease leaseInfo) {
	t.Helper()
	raw, err := json.Marshal(lease)
	if err != nil {
		t.Fatal(err)
	}
	if err := os.WriteFile(socketPath+leaseSuffix, raw, 0o600); err != nil {
		t.Fatal(err)
	}
}

type submitCall struct {
	requestID c.RequestID
	session   c.Session
	turn      c.TurnEvidence
	receipt   c.Receipt
}

type reportCall struct {
	requestID c.RequestID
	session   c.Session
	event     c.Event
}

type recordingCollector struct {
	mu         sync.Mutex
	submits    []submitCall
	reports    []reportCall
	submitHook func(submitCall) error
	reportHook func(reportCall) error
}

type syncBuffer struct {
	mu  sync.Mutex
	buf bytes.Buffer
}

func (b *syncBuffer) Write(p []byte) (int, error) {
	b.mu.Lock()
	defer b.mu.Unlock()
	return b.buf.Write(p)
}

func (b *syncBuffer) String() string {
	b.mu.Lock()
	defer b.mu.Unlock()
	return b.buf.String()
}

func (r *recordingCollector) Submit(_ context.Context, id c.RequestID, session c.Session, turn c.TurnEvidence, receipt c.Receipt) error {
	call := submitCall{requestID: id, session: session, turn: turn, receipt: receipt}
	r.mu.Lock()
	r.submits = append(r.submits, call)
	hook := r.submitHook
	r.mu.Unlock()
	if hook != nil {
		return hook(call)
	}
	return nil
}

func (r *recordingCollector) Report(_ context.Context, id c.RequestID, session c.Session, event c.Event) error {
	call := reportCall{requestID: id, session: session, event: event}
	r.mu.Lock()
	r.reports = append(r.reports, call)
	hook := r.reportHook
	r.mu.Unlock()
	if hook != nil {
		return hook(call)
	}
	return nil
}

func (r *recordingCollector) SetSubmitHook(fn func(submitCall) error) {
	r.mu.Lock()
	r.submitHook = fn
	r.mu.Unlock()
}

func (r *recordingCollector) SetReportHook(fn func(reportCall) error) {
	r.mu.Lock()
	r.reportHook = fn
	r.mu.Unlock()
}

func (r *recordingCollector) Submits() []submitCall {
	r.mu.Lock()
	defer r.mu.Unlock()
	return append([]submitCall(nil), r.submits...)
}

func (r *recordingCollector) Reports() []reportCall {
	r.mu.Lock()
	defer r.mu.Unlock()
	return append([]reportCall(nil), r.reports...)
}

func waitFor(t *testing.T, timeout time.Duration, condition func() bool) {
	t.Helper()
	deadline := time.Now().Add(timeout)
	for {
		if condition() {
			return
		}
		if time.Now().After(deadline) {
			t.Fatal("timed out waiting for condition")
		}
		time.Sleep(5 * time.Millisecond)
	}
}

func testSession(id string) c.Session {
	return c.Session{Terminal: TerminalType, Host: "H1", Project: "/fixture/worker", SessionID: c.SessionID(id)}
}

func testBinding(id string, session c.Session) c.Binding {
	return c.Binding{BindingID: c.BindingID(id), Session: session}
}

func completedEvidence(dispatch, mode, promptID, turnID, answer string) evidenceResult {
	return evidenceResult{
		DispatchID:  dispatch,
		Observation: "completed",
		Mode:        mode,
		PromptID:    promptID,
		Terminal: &terminalFacts{
			TurnID:   turnID,
			PromptID: promptID,
			Mode:     mode,
			Outcome:  string(c.Replied),
			Answer:   answer,
		},
	}
}

func codeOf(t *testing.T, err error) c.Code {
	t.Helper()
	var fault *c.Fault
	if !errors.As(err, &fault) || fault == nil {
		t.Fatalf("expected contract fault, got %v", err)
	}
	return fault.Code
}
