package ipc

import (
	"context"
	"errors"
	"net"
	"sync"
	"sync/atomic"
	"testing"
	"time"

	"github.com/lvxinrong/squid-relay/internal/contract"
)

var allCallers = []contract.Caller{contract.Core, contract.Plugin, contract.Adapter, contract.Manager}

func testConfig(handler Handler) Config {
	return Config{
		LocalCallers:  allCallers,
		RemoteCallers: allCallers,
		Handler:       handler,
	}
}

func testConfigMeta(handler MetaHandler) Config {
	return Config{
		LocalCallers:  allCallers,
		RemoteCallers: allCallers,
		MetaHandler:   handler,
	}
}

func testSession(label string) contract.Session {
	return contract.Session{
		Terminal: "kimi", Host: "host-" + label, Project: "proj-" + label, SessionID: contract.SessionID("session-" + label),
	}
}

func testAdapterSubmitMeta(delivery contract.Delivery, turnID string, outcome contract.Outcome, promptID, mode string) RequestMeta {
	return RequestMeta{
		Session: testSession("adapter"),
		Turn: TurnMeta{
			Delivery: delivery, ID: turnID, Outcome: outcome, PromptID: promptID, Mode: mode,
		},
	}
}

func testContext(t *testing.T) context.Context {
	t.Helper()
	ctx, cancel := context.WithTimeout(context.Background(), 5*time.Second)
	t.Cleanup(cancel)
	return ctx
}

func newConnPair(t *testing.T, cfgA, cfgB Config) (*Conn, *Conn) {
	t.Helper()
	netA, netB := net.Pipe()
	a, err := NewConn(netA, cfgA)
	if err != nil {
		_ = netA.Close()
		_ = netB.Close()
		t.Fatal(err)
	}
	b, err := NewConn(netB, cfgB)
	if err != nil {
		_ = a.Close()
		_ = netB.Close()
		t.Fatal(err)
	}
	t.Cleanup(func() {
		_ = a.Close()
		_ = b.Close()
	})
	return a, b
}

func observationReply(id contract.RequestID, observation string) ([]byte, error) {
	return contract.EncodeResult(id, contract.Observation{DispatchID: "D1", Observation: observation})
}

func requireFaultCode(t *testing.T, err error, want contract.Code) {
	t.Helper()
	var fault *contract.Fault
	if !errors.As(err, &fault) || fault.Code != want {
		t.Fatalf("got error %v, want fault %s", err, want)
	}
}

func TestOutOfOrderResponsesPairByRequestID(t *testing.T) {
	slowStarted := make(chan struct{})
	releaseSlow := make(chan struct{})
	handler := func(_ context.Context, _ contract.Caller, req contract.Request) ([]byte, error) {
		if req.ID == "Q-slow" {
			close(slowStarted)
			<-releaseSlow
			return observationReply(req.ID, "slow")
		}
		return observationReply(req.ID, "fast")
	}
	client, server := newConnPair(t, testConfig(handler), testConfig(handler))
	ctx := testContext(t)

	slowResult := make(chan error, 1)
	go func() {
		_, err := client.Request(ctx, contract.Core, "Q-slow", contract.Recover, contract.Delivery{BindingID: "B1", DispatchID: "D1"})
		slowResult <- err
	}()
	<-slowStarted

	raw, err := client.Request(ctx, contract.Core, "Q-fast", contract.Recover, contract.Delivery{BindingID: "B1", DispatchID: "D1"})
	if err != nil {
		t.Fatal(err)
	}
	fast, err := contract.DecodeObject[contract.Observation](raw)
	if err != nil || fast.Observation != "fast" {
		t.Fatalf("fast result=%+v err=%v", fast, err)
	}
	select {
	case err := <-slowResult:
		t.Fatalf("slow request completed before its reply: %v", err)
	default:
	}
	close(releaseSlow)
	if err := <-slowResult; err != nil {
		t.Fatal(err)
	}

	// Use both connections so the test fails if Server is accidentally unused.
	if server == nil {
		t.Fatal("missing peer")
	}
}

func TestBidirectionalOutOfOrderResponses(t *testing.T) {
	entered := make(chan contract.RequestID, 4)
	// A accepts Core requests and sends Adapter callbacks. B accepts Adapter
	// callbacks and sends Core requests: the real parent/child directions.
	coreSlowRelease := make(chan struct{})
	adapterSlowRelease := make(chan struct{})
	aHandler := func(_ context.Context, _ contract.Caller, req contract.Request) ([]byte, error) {
		if req.ID == "a-slow" {
			entered <- req.ID
			<-coreSlowRelease
			return observationReply(req.ID, "a-slow")
		}
		if req.ID == "a-fast" {
			return observationReply(req.ID, "a-fast")
		}
		return observationReply(req.ID, "unexpected")
	}
	bHandler := func(_ context.Context, _ contract.Caller, req contract.Request) ([]byte, error) {
		if req.ID == "b-slow" {
			entered <- req.ID
			<-adapterSlowRelease
		}
		return contract.EncodeResult(req.ID, struct{}{})
	}
	cfgA := Config{LocalCallers: []contract.Caller{contract.Adapter}, RemoteCallers: []contract.Caller{contract.Core}, Handler: aHandler}
	cfgB := Config{LocalCallers: []contract.Caller{contract.Core}, RemoteCallers: []contract.Caller{contract.Adapter}, Handler: bHandler}
	client, server := newConnPair(t, cfgA, cfgB)
	ctx := testContext(t)

	slowA := make(chan error, 1)
	slowB := make(chan error, 1)
	go func() {
		_, err := server.Request(ctx, contract.Core, "a-slow", contract.Recover, contract.Delivery{BindingID: "B1", DispatchID: "D1"})
		slowA <- err
	}()
	go func() {
		delivery := contract.Delivery{BindingID: "B1", DispatchID: "D1"}
		_, err := client.RequestWithMeta(ctx, contract.Adapter, testAdapterSubmitMeta(delivery, "turn-1", contract.Replied, "prompt-1", contract.ModeDispatch),
			"b-slow", contract.Submit, contract.Receipt{
				Delivery: delivery, TurnID: "turn-1", Outcome: contract.Replied, Answer: "ok",
			})
		slowB <- err
	}()
	seen := map[contract.RequestID]bool{}
	for len(seen) < 2 {
		select {
		case id := <-entered:
			seen[id] = true
		case <-ctx.Done():
			t.Fatal(ctx.Err())
		}
	}

	deliveryFast := contract.Delivery{BindingID: "B1", DispatchID: "D2"}
	fastB, err := client.RequestWithMeta(ctx, contract.Adapter, testAdapterSubmitMeta(deliveryFast, "turn-2", contract.Replied, "prompt-2", contract.ModeResume),
		"b-fast", contract.Submit, contract.Receipt{
			Delivery: deliveryFast, TurnID: "turn-2", Outcome: contract.Replied, Answer: "ok",
		})
	if err != nil {
		t.Fatal(err)
	}
	if _, err := contract.DecodeObject[struct{}](fastB); err != nil {
		t.Fatal(err)
	}
	fastA, err := server.Request(ctx, contract.Core, "a-fast", contract.Recover, contract.Delivery{BindingID: "B1", DispatchID: "D2"})
	if err != nil {
		t.Fatal(err)
	}
	fast, err := contract.DecodeObject[contract.Observation](fastA)
	if err != nil || fast.Observation != "a-fast" {
		t.Fatalf("fast result=%+v err=%v", fast, err)
	}
	select {
	case err := <-slowA:
		t.Fatalf("slow A completed before release: %v", err)
	default:
	}
	select {
	case err := <-slowB:
		t.Fatalf("slow B completed before release: %v", err)
	default:
	}
	close(coreSlowRelease)
	close(adapterSlowRelease)
	if err := <-slowA; err != nil {
		t.Fatal(err)
	}
	if err := <-slowB; err != nil {
		t.Fatal(err)
	}
}

func TestRequestTimeoutIsOutcomeUnknownAndDoesNotReplay(t *testing.T) {
	var calls atomic.Int32
	started := make(chan struct{})
	release := make(chan struct{})
	var once sync.Once
	handler := func(_ context.Context, _ contract.Caller, req contract.Request) ([]byte, error) {
		calls.Add(1)
		if req.ID == "Q-timeout" {
			once.Do(func() { close(started) })
			<-release
			return observationReply(req.ID, "late")
		}
		return observationReply(req.ID, "fresh")
	}
	client, _ := newConnPair(t, testConfig(handler), testConfig(handler))
	var releaseOnce sync.Once
	releaseAll := func() { releaseOnce.Do(func() { close(release) }) }
	t.Cleanup(releaseAll)

	timeoutCtx, cancel := context.WithTimeout(context.Background(), 80*time.Millisecond)
	defer cancel()
	timeoutResult := make(chan error, 1)
	go func() {
		_, err := client.Request(timeoutCtx, contract.Core, "Q-timeout", contract.Recover, contract.Delivery{BindingID: "B1", DispatchID: "D1"})
		timeoutResult <- err
	}()
	<-started
	err := <-timeoutResult
	requireFaultCode(t, err, contract.OutcomeUnknown)
	if got := calls.Load(); got != 1 {
		t.Fatalf("handler calls after timeout=%d, want 1", got)
	}

	// Releasing the old handler produces a late response for a retired call.
	// It must be ignored; a later, separately numbered call still succeeds.
	releaseAll()
	context2 := testContext(t)
	raw, err := client.Request(context2, contract.Core, "Q-fresh", contract.Recover, contract.Delivery{BindingID: "B1", DispatchID: "D1"})
	if err != nil {
		t.Fatal(err)
	}
	fresh, err := contract.DecodeObject[contract.Observation](raw)
	if err != nil || fresh.Observation != "fresh" {
		t.Fatalf("fresh result=%+v err=%v", fresh, err)
	}
	if got := calls.Load(); got != 2 {
		t.Fatalf("handler calls=%d, want exactly one for each request", got)
	}
}

func TestDisconnectReturnsOutcomeUnknownWithoutReplay(t *testing.T) {
	var calls atomic.Int32
	started := make(chan struct{})
	release := make(chan struct{})
	var once sync.Once
	handler := func(_ context.Context, _ contract.Caller, _ contract.Request) ([]byte, error) {
		calls.Add(1)
		once.Do(func() { close(started) })
		<-release
		return nil, contract.Failure(contract.OutcomeUnknown)
	}
	client, child := newConnPair(t, testConfig(handler), testConfig(handler))
	var releaseOnce sync.Once
	releaseAll := func() { releaseOnce.Do(func() { close(release) }) }
	t.Cleanup(releaseAll)
	ctx := testContext(t)

	requestResult := make(chan error, 1)
	go func() {
		_, err := client.Request(ctx, contract.Core, "Q-lost", contract.Recover, contract.Delivery{BindingID: "B1", DispatchID: "D1"})
		requestResult <- err
	}()
	<-started
	if err := child.Close(); err != nil {
		t.Fatal(err)
	}
	err := <-requestResult
	requireFaultCode(t, err, contract.OutcomeUnknown)
	if got := calls.Load(); got != 1 {
		t.Fatalf("handler calls=%d, want 1 (no automatic replay)", got)
	}

	_, err = client.Request(ctx, contract.Core, "Q-after-close", contract.Recover, contract.Delivery{BindingID: "B1", DispatchID: "D1"})
	requireFaultCode(t, err, contract.Unavailable)
	if got := calls.Load(); got != 1 {
		t.Fatalf("closed connection accepted a new call: handler calls=%d", got)
	}
}

func TestSameRequestIDConcurrentCallsPairBySequence(t *testing.T) {
	started := make(chan contract.DispatchID, 2)
	releaseD1 := make(chan struct{})
	releaseD2 := make(chan struct{})
	handler := func(_ context.Context, _ contract.Caller, req contract.Request) ([]byte, error) {
		delivery, err := contract.DecodeObject[contract.Delivery](req.Payload)
		if err != nil {
			return nil, err
		}
		started <- delivery.DispatchID
		if delivery.DispatchID == "D1" {
			<-releaseD1
		} else {
			<-releaseD2
		}
		return contract.EncodeResult(req.ID, contract.Observation{
			DispatchID: delivery.DispatchID, Observation: "reply-" + string(delivery.DispatchID),
		})
	}
	client, _ := newConnPair(t, testConfig(handler), testConfig(handler))
	ctx := testContext(t)
	type observationResult struct {
		raw []byte
		err error
	}
	result1 := make(chan observationResult, 1)
	result2 := make(chan observationResult, 1)
	go func() {
		raw, err := client.Request(ctx, contract.Core, "Q-same", contract.Recover, contract.Delivery{BindingID: "B1", DispatchID: "D1"})
		result1 <- observationResult{raw, err}
	}()
	go func() {
		raw, err := client.Request(ctx, contract.Core, "Q-same", contract.Recover, contract.Delivery{BindingID: "B1", DispatchID: "D2"})
		result2 <- observationResult{raw, err}
	}()
	seen := map[contract.DispatchID]bool{}
	for len(seen) < 2 {
		select {
		case id := <-started:
			seen[id] = true
		case <-ctx.Done():
			t.Fatal(ctx.Err())
		}
	}
	close(releaseD2)
	got2 := <-result2
	if got2.err != nil {
		t.Fatal(got2.err)
	}
	obs2, err := contract.DecodeObject[contract.Observation](got2.raw)
	if err != nil || obs2.DispatchID != "D2" {
		t.Fatalf("first completed reply=%+v err=%v", obs2, err)
	}
	close(releaseD1)
	got1 := <-result1
	if got1.err != nil {
		t.Fatal(got1.err)
	}
	obs1, err := contract.DecodeObject[contract.Observation](got1.raw)
	if err != nil || obs1.DispatchID != "D1" {
		t.Fatalf("second completed reply=%+v err=%v", obs1, err)
	}
}

func TestRetiredConnectionReplyCannotResolveReplacement(t *testing.T) {
	oldEntered := make(chan struct{})
	oldRelease := make(chan struct{})
	oldHandler := func(_ context.Context, _ contract.Caller, req contract.Request) ([]byte, error) {
		close(oldEntered)
		<-oldRelease
		return observationReply(req.ID, "old")
	}
	oldClient, _ := newConnPair(t, testConfig(oldHandler), testConfig(oldHandler))
	delivery := contract.Delivery{BindingID: "B1", DispatchID: "D1"}
	oldResult := make(chan error, 1)
	go func() {
		_, err := oldClient.Request(context.Background(), contract.Core, "Q-shared", contract.Recover, delivery)
		oldResult <- err
	}()
	<-oldEntered
	if err := oldClient.Close(); err != nil {
		t.Fatal(err)
	}
	requireFaultCode(t, <-oldResult, contract.OutcomeUnknown)
	select {
	case <-oldClient.Context().Done():
	default:
		t.Fatal("connection context was not canceled on close")
	}

	newEntered := make(chan struct{})
	newRelease := make(chan struct{})
	newHandler := func(_ context.Context, _ contract.Caller, req contract.Request) ([]byte, error) {
		close(newEntered)
		<-newRelease
		return observationReply(req.ID, "new")
	}
	newClient, _ := newConnPair(t, testConfig(newHandler), testConfig(newHandler))
	type callResult struct {
		raw []byte
		err error
	}
	newResult := make(chan callResult, 1)
	go func() {
		raw, err := newClient.Request(context.Background(), contract.Core, "Q-shared", contract.Recover, delivery)
		newResult <- callResult{raw, err}
	}()
	<-newEntered

	// Release the old handler after the replacement already has a pending call
	// with the same request ID. Its late write belongs only to the retired
	// connection and cannot satisfy the replacement call.
	close(oldRelease)
	time.Sleep(20 * time.Millisecond)
	close(newRelease)
	result := <-newResult
	if result.err != nil {
		t.Fatal(result.err)
	}
	observation, err := contract.DecodeObject[contract.Observation](result.raw)
	if err != nil || observation.Observation != "new" {
		t.Fatalf("replacement got %+v err=%v; old connection reply leaked", observation, err)
	}
}

type rawEndpoint struct {
	conn    *Conn
	peer    net.Conn
	seen    chan rawCall
	nextSeq uint64
}

type rawCall struct {
	caller contract.Caller
	meta   RequestMeta
	req    contract.Request
}

func newRawEndpoint(t *testing.T, remoteCallers []contract.Caller) *rawEndpoint {
	t.Helper()
	serverNet, peerNet := net.Pipe()
	seen := make(chan rawCall, 4)
	handler := func(_ context.Context, caller contract.Caller, meta RequestMeta, req contract.Request) ([]byte, error) {
		seen <- rawCall{caller: caller, meta: meta, req: req}
		return contract.EncodeResult(req.ID, struct{}{})
	}
	server, err := NewConn(serverNet, Config{
		LocalCallers:  []contract.Caller{contract.Core},
		RemoteCallers: remoteCallers,
		MetaHandler:   handler,
	})
	if err != nil {
		_ = serverNet.Close()
		_ = peerNet.Close()
		t.Fatal(err)
	}
	t.Cleanup(func() {
		_ = server.Close()
		_ = peerNet.Close()
	})
	return &rawEndpoint{conn: server, peer: peerNet, seen: seen}
}

func (e *rawEndpoint) writeRaw(t *testing.T, caller contract.Caller, body []byte) {
	t.Helper()
	e.writeRawWithMeta(t, caller, RequestMeta{}, body)
}

func (e *rawEndpoint) writeRawWithMeta(t *testing.T, caller contract.Caller, meta RequestMeta, body []byte) {
	t.Helper()
	e.nextSeq++
	frame, err := encodeRequestPacket(caller, e.nextSeq, meta, body)
	if err != nil {
		t.Fatal(err)
	}
	if err := WriteFrame(e.peer, frame, DefaultMaxFrameBytes); err != nil {
		t.Fatal(err)
	}
}

func (e *rawEndpoint) readResponse(t *testing.T) contract.Response {
	t.Helper()
	rawFrame, err := ReadFrame(e.peer, DefaultMaxFrameBytes)
	if err != nil {
		t.Fatal(err)
	}
	p, err := decodePacket(rawFrame)
	if err != nil {
		t.Fatal(err)
	}
	id, err := messageID(p.Response)
	if err != nil {
		t.Fatal(err)
	}
	resp, err := contract.DecodeResponse(id, p.Response)
	if err != nil {
		t.Fatal(err)
	}
	return resp
}

func TestBodyCannotClaimCallerPrivileges(t *testing.T) {
	endpoint := newRawEndpoint(t, []contract.Caller{contract.Plugin, contract.Adapter, contract.Manager})

	claimed := []byte(`{"request_id":"Q-claimed","method":"submit","caller":"adapter","payload":{"binding_id":"B1","dispatch_id":"D1","turn_id":"T1","outcome":"REPLIED","answer":"ok"}}`)
	endpoint.writeRaw(t, contract.Plugin, claimed)
	resp := endpoint.readResponse(t)
	if resp.Error == nil || resp.Error.Code != contract.InvalidRequest {
		t.Fatalf("claimed caller response=%+v", resp)
	}

	// Even a valid Adapter-only body cannot borrow Adapter's permission when
	// it arrives from the trusted Plugin ingress.
	submit, err := contract.EncodeRequest("Q-plugin-submit", contract.Submit, contract.Receipt{
		Delivery: contract.Delivery{BindingID: "B1", DispatchID: "D1"},
		TurnID:   "T1", Outcome: contract.Replied, Answer: "ok",
	})
	if err != nil {
		t.Fatal(err)
	}
	endpoint.writeRaw(t, contract.Plugin, submit)
	resp = endpoint.readResponse(t)
	if resp.Error == nil || resp.Error.Code != contract.Forbidden {
		t.Fatalf("method boundary response=%+v", resp)
	}
	select {
	case call := <-endpoint.seen:
		t.Fatalf("rejected request reached handler: %+v", call)
	default:
	}

	// The same body from the trusted Adapter ingress is accepted and the
	// handler observes the transport origin, not a body assertion.
	delivery := contract.Delivery{BindingID: "B1", DispatchID: "D1"}
	meta := testAdapterSubmitMeta(delivery, "T1", contract.Replied, "prompt-T1", contract.ModeDispatch)
	endpoint.writeRawWithMeta(t, contract.Adapter, meta, submit)
	resp = endpoint.readResponse(t)
	if resp.Error != nil || resp.Result == nil {
		t.Fatalf("adapter response=%+v", resp)
	}
	call := <-endpoint.seen
	if call.caller != contract.Adapter || call.req.Method != contract.Submit {
		t.Fatalf("handler saw caller=%d method=%s", call.caller, call.req.Method)
	}
	if call.meta != meta {
		t.Fatalf("handler metadata=%+v, want %+v", call.meta, meta)
	}
}

func TestRemoteOriginOutsideTrustedIngressClosesConnection(t *testing.T) {
	endpoint := newRawEndpoint(t, []contract.Caller{contract.Plugin, contract.Adapter, contract.Manager})
	recoverBody, err := contract.EncodeRequest("Q-core-to-parent", contract.Recover, contract.Delivery{BindingID: "B1", DispatchID: "D1"})
	if err != nil {
		t.Fatal(err)
	}
	endpoint.writeRaw(t, contract.Core, recoverBody)
	select {
	case <-endpoint.conn.Done():
	case <-time.After(2 * time.Second):
		t.Fatal("disallowed origin did not retire connection")
	}
	if !errors.Is(endpoint.conn.Err(), ErrProtocol) {
		t.Fatalf("connection error=%v, want ErrProtocol", endpoint.conn.Err())
	}
	select {
	case call := <-endpoint.seen:
		t.Fatalf("disallowed origin reached handler: %+v", call)
	default:
	}
}

func TestLocalCallerSetIsEnforced(t *testing.T) {
	seen := make(chan struct{}, 1)
	handler := func(context.Context, contract.Caller, contract.Request) ([]byte, error) {
		seen <- struct{}{}
		return []byte(`{}`), nil
	}
	client, _ := newConnPair(t, Config{
		LocalCallers:  []contract.Caller{contract.Core},
		RemoteCallers: []contract.Caller{contract.Plugin},
		Handler:       handler,
	}, testConfig(handler))
	body, err := contract.EncodeRequest("Q-bind", contract.Bind, contract.BindInput{
		Session: contract.Session{Terminal: "kimi", Host: "H1", Project: "proj", SessionID: "S1"},
		Code:    "one-time",
	})
	if err != nil {
		t.Fatal(err)
	}
	_, err = client.Exchange(testContext(t), contract.Plugin, body)
	requireFaultCode(t, err, contract.Forbidden)
	select {
	case <-seen:
		t.Fatal("request sent by a caller outside the local trusted set")
	default:
	}
}
