package ipc

import (
	"context"
	"errors"
	"sync/atomic"
	"testing"
	"time"

	"github.com/lvxinrong/squid-relay/internal/contract"
)

func TestManagerSameRequestIDConcurrentAcrossWorkspaces(t *testing.T) {
	type seenMeta struct {
		workspace contract.WorkspaceID
		session   contract.Session
		turn      TurnMeta
	}
	seen := make(chan seenMeta, 2)
	releaseA := make(chan struct{})
	releaseB := make(chan struct{})
	handler := func(_ context.Context, caller contract.Caller, meta RequestMeta, req contract.Request) ([]byte, error) {
		if caller != contract.Manager {
			return nil, contract.Failure(contract.Forbidden)
		}
		seen <- seenMeta{workspace: meta.Workspace, session: meta.Session, turn: meta.Turn}
		switch meta.Workspace {
		case "W-A":
			<-releaseA
		case "W-B":
			<-releaseB
		default:
			return nil, contract.Failure(contract.InvalidRequest)
		}
		return contract.EncodeResult(req.ID, struct {
			Workspace contract.WorkspaceID `json:"workspace_id"`
		}{Workspace: meta.Workspace})
	}
	client, _ := newConnPair(t, testConfigMeta(handler), testConfigMeta(handler))
	ctx := testContext(t)
	type result struct {
		raw []byte
		err error
	}
	resultA := make(chan result, 1)
	resultB := make(chan result, 1)
	call := func(workspace contract.WorkspaceID, out chan<- result) {
		raw, err := client.RequestWithMeta(ctx, contract.Manager, RequestMeta{Workspace: workspace}, "Q-same", contract.Method("workspace.get"), struct{}{})
		out <- result{raw: raw, err: err}
	}
	go call("W-A", resultA)
	go call("W-B", resultB)

	gotWorkspaces := map[contract.WorkspaceID]bool{}
	for len(gotWorkspaces) < 2 {
		select {
		case meta := <-seen:
			if meta.workspace != "W-A" && meta.workspace != "W-B" {
				t.Fatalf("unexpected workspace metadata: %+v", meta)
			}
			if meta.session != (contract.Session{}) || meta.turn != (TurnMeta{}) {
				t.Fatalf("non-workspace metadata crossed into Manager request: %+v", meta)
			}
			gotWorkspaces[meta.workspace] = true
		case <-ctx.Done():
			t.Fatal(ctx.Err())
		}
	}

	close(releaseB)
	b := <-resultB
	if b.err != nil {
		t.Fatal(b.err)
	}
	workspaceB, err := contract.DecodeObject[struct {
		Workspace contract.WorkspaceID `json:"workspace_id"`
	}](b.raw)
	if err != nil || workspaceB.Workspace != "W-B" {
		t.Fatalf("workspace B result=%+v err=%v", workspaceB, err)
	}
	close(releaseA)
	a := <-resultA
	if a.err != nil {
		t.Fatal(a.err)
	}
	workspaceA, err := contract.DecodeObject[struct {
		Workspace contract.WorkspaceID `json:"workspace_id"`
	}](a.raw)
	if err != nil || workspaceA.Workspace != "W-A" {
		t.Fatalf("workspace A result=%+v err=%v", workspaceA, err)
	}
}

func TestTrustedMetadataDeliveredIntact(t *testing.T) {
	type seenCall struct {
		caller contract.Caller
		meta   RequestMeta
		req    contract.Request
	}
	seen := make(chan seenCall, 2)
	handler := func(_ context.Context, caller contract.Caller, meta RequestMeta, req contract.Request) ([]byte, error) {
		seen <- seenCall{caller: caller, meta: meta, req: req}
		return contract.EncodeResult(req.ID, struct{}{})
	}
	client, _ := newConnPair(t, testConfigMeta(handler), testConfigMeta(handler))
	ctx := testContext(t)

	pluginSession := testSession("plugin")
	pluginMeta := RequestMeta{Session: pluginSession}
	pluginDelivery := contract.Delivery{BindingID: "B1", DispatchID: "D-plugin"}
	if _, err := client.RequestWithMeta(ctx, contract.Plugin, pluginMeta, "Q-plugin", contract.Accept, pluginDelivery); err != nil {
		t.Fatal(err)
	}
	pluginCall := <-seen
	if pluginCall.caller != contract.Plugin || pluginCall.meta != pluginMeta || pluginCall.req.Method != contract.Accept {
		t.Fatalf("plugin call=%+v, meta=%+v", pluginCall, pluginCall.meta)
	}
	if pluginCall.meta.Workspace != "" || pluginCall.meta.Turn != (TurnMeta{}) {
		t.Fatalf("plugin received fields from another ingress: %+v", pluginCall.meta)
	}

	adapterSession := testSession("adapter")
	adapterDelivery := contract.Delivery{BindingID: "B1", DispatchID: "D-adapter"}
	turn := TurnMeta{
		Delivery: adapterDelivery, ID: "host-turn-7", Outcome: contract.Replied, PromptID: "host-prompt-7", Mode: contract.ModeResume,
	}
	adapterMeta := RequestMeta{Session: adapterSession, Turn: turn}
	receipt := contract.Receipt{
		Delivery: adapterDelivery, TurnID: "payload-turn-other", Outcome: contract.Replied, Answer: "synthetic answer",
	}
	if _, err := client.RequestWithMeta(ctx, contract.Adapter, adapterMeta, "Q-adapter", contract.Submit, receipt); err != nil {
		t.Fatal(err)
	}
	adapterCall := <-seen
	if adapterCall.caller != contract.Adapter || adapterCall.meta != adapterMeta || adapterCall.req.Method != contract.Submit {
		t.Fatalf("adapter call=%+v, meta=%+v", adapterCall, adapterCall.meta)
	}
	if adapterCall.meta.Workspace != "" {
		t.Fatalf("adapter received workspace metadata: %+v", adapterCall.meta)
	}
	decodedReceipt, err := contract.DecodeObject[contract.Receipt](adapterCall.req.Payload)
	if err != nil {
		t.Fatal(err)
	}
	if decodedReceipt.TurnID != "payload-turn-other" || decodedReceipt.Answer != "synthetic answer" {
		t.Fatalf("nested receipt changed in transit: %+v", decodedReceipt)
	}
}

func TestMetadataBoundaryRejectsWrongIngressFields(t *testing.T) {
	var calls atomic.Int32
	handler := func(_ context.Context, _ contract.Caller, _ RequestMeta, req contract.Request) ([]byte, error) {
		calls.Add(1)
		return contract.EncodeResult(req.ID, struct{}{})
	}
	client, _ := newConnPair(t, testConfigMeta(handler), testConfigMeta(handler))
	ctx := testContext(t)

	delivery := contract.Delivery{BindingID: "B1", DispatchID: "D1"}
	receipt := contract.Receipt{Delivery: delivery, TurnID: "T1", Outcome: contract.Replied, Answer: "ok"}
	event := contract.Event{Delivery: delivery, Kind: contract.AwaitingApproval}
	session := testSession("valid")
	turn := TurnMeta{Delivery: delivery, ID: "T1", Outcome: contract.Replied, PromptID: "P1", Mode: contract.ModeDispatch}
	invalidOutcome := turn
	invalidOutcome.Outcome = "APPROVED"
	missingMode := turn
	missingMode.Mode = ""
	invalidMode := turn
	invalidMode.Mode = "RESUME"

	for _, tc := range []struct {
		name    string
		caller  contract.Caller
		meta    RequestMeta
		method  contract.Method
		payload any
		want    contract.Code
	}{
		{"manager-missing-workspace", contract.Manager, RequestMeta{}, contract.Method("workspace.get"), struct{}{}, contract.InvalidRequest},
		{"manager-session", contract.Manager, RequestMeta{Workspace: "W-A", Session: session}, contract.Method("workspace.get"), struct{}{}, contract.Forbidden},
		{"manager-turn", contract.Manager, RequestMeta{Workspace: "W-A", Turn: turn}, contract.Method("workspace.get"), struct{}{}, contract.Forbidden},
		{"plugin-missing-session", contract.Plugin, RequestMeta{}, contract.Accept, delivery, contract.InvalidRequest},
		{"plugin-workspace", contract.Plugin, RequestMeta{Workspace: "W-A", Session: session}, contract.Accept, delivery, contract.Forbidden},
		{"plugin-turn", contract.Plugin, RequestMeta{Session: session, Turn: turn}, contract.Accept, delivery, contract.Forbidden},
		{"adapter-missing-session", contract.Adapter, RequestMeta{Turn: turn}, contract.Submit, receipt, contract.InvalidRequest},
		{"adapter-missing-turn", contract.Adapter, RequestMeta{Session: session}, contract.Submit, receipt, contract.InvalidRequest},
		{"adapter-turn-on-report", contract.Adapter, RequestMeta{Session: session, Turn: turn}, contract.Report, event, contract.Forbidden},
		{"adapter-workspace", contract.Adapter, RequestMeta{Workspace: "W-A", Session: session, Turn: turn}, contract.Submit, receipt, contract.Forbidden},
		{"adapter-invalid-outcome", contract.Adapter, RequestMeta{Session: session, Turn: invalidOutcome}, contract.Submit, receipt, contract.InvalidRequest},
		{"adapter-missing-mode", contract.Adapter, RequestMeta{Session: session, Turn: missingMode}, contract.Submit, receipt, contract.InvalidRequest},
		{"adapter-invalid-mode", contract.Adapter, RequestMeta{Session: session, Turn: invalidMode}, contract.Submit, receipt, contract.InvalidRequest},
		{"core-metadata", contract.Core, RequestMeta{Workspace: "W-A"}, contract.Recover, recoverTarget(delivery.DispatchID), contract.Forbidden},
	} {
		t.Run(tc.name, func(t *testing.T) {
			_, err := client.RequestWithMeta(ctx, tc.caller, tc.meta, "Q-meta", tc.method, tc.payload)
			requireFaultCode(t, err, tc.want)
		})
	}
	if got := calls.Load(); got != 0 {
		t.Fatalf("metadata rejected locally still reached handler: calls=%d", got)
	}
}

func TestReceiverRevalidatesMetadataAgainstIngress(t *testing.T) {
	endpoint := newRawEndpoint(t, allCallers)
	body, err := contract.EncodeRequest("Q-manager", contract.Method("workspace.get"), struct{}{})
	if err != nil {
		t.Fatal(err)
	}
	badMeta := RequestMeta{Workspace: "W-A", Session: testSession("spoofed")}
	endpoint.writeRawWithMeta(t, contract.Manager, badMeta, body)
	resp := endpoint.readResponse(t)
	if resp.Error == nil || resp.Error.Code != contract.Forbidden {
		t.Fatalf("forbidden metadata response=%+v", resp)
	}
	select {
	case call := <-endpoint.seen:
		t.Fatalf("forbidden metadata reached handler: %+v", call)
	default:
	}

	goodMeta := RequestMeta{Workspace: "W-A"}
	endpoint.writeRawWithMeta(t, contract.Manager, goodMeta, body)
	resp = endpoint.readResponse(t)
	if resp.Error != nil || resp.Result == nil {
		t.Fatalf("valid metadata response=%+v", resp)
	}
	call := <-endpoint.seen
	if call.caller != contract.Manager || call.meta != goodMeta {
		t.Fatalf("handler got caller=%d meta=%+v", call.caller, call.meta)
	}
}

func TestNestedBodyCannotSupplyTrustedMetadata(t *testing.T) {
	endpoint := newRawEndpoint(t, allCallers)
	body := []byte(`{"request_id":"Q-body","method":"workspace.get","payload":{"workspace_id":"W-B"}}`)
	endpoint.writeRawWithMeta(t, contract.Manager, RequestMeta{Workspace: "W-A"}, body)
	resp := endpoint.readResponse(t)
	if resp.Error == nil || resp.Error.Code != contract.InvalidRequest {
		t.Fatalf("nested workspace claim response=%+v", resp)
	}
	select {
	case call := <-endpoint.seen:
		t.Fatalf("nested body supplied metadata: %+v", call)
	default:
	}
}

func TestSpoofedConnectionCodeIsRejectedAsProtocolError(t *testing.T) {
	body, err := contract.EncodeRequest("Q-connection", contract.Method("workspace.get"), struct{}{})
	if err != nil {
		t.Fatal(err)
	}
	for _, tc := range []struct {
		name  string
		frame string
	}{
		{
			name:  "top-level",
			frame: `{"origin":4,"seq":1,"connection":77,"meta":{"workspace_id":"W-A"},"request":` + string(body) + `}`,
		},
		{
			name:  "metadata",
			frame: `{"origin":4,"seq":1,"meta":{"workspace_id":"W-A","connection":77},"request":` + string(body) + `}`,
		},
	} {
		t.Run(tc.name, func(t *testing.T) {
			endpoint := newRawEndpoint(t, allCallers)
			if err := WriteFrame(endpoint.peer, []byte(tc.frame), DefaultMaxFrameBytes); err != nil {
				t.Fatal(err)
			}
			select {
			case <-endpoint.conn.Done():
			case <-time.After(2 * time.Second):
				t.Fatal("spoofed connection code did not retire connection")
			}
			if !errors.Is(endpoint.conn.Err(), ErrProtocol) {
				t.Fatalf("connection error=%v, want ErrProtocol", endpoint.conn.Err())
			}
			select {
			case call := <-endpoint.seen:
				t.Fatalf("spoofed request reached handler: %+v", call)
			default:
			}
		})
	}
}
