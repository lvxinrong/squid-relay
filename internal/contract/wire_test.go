package contract

import (
	"errors"
	"strings"
	"testing"
)

func requireFault(t *testing.T, err error, want Code) {
	t.Helper()
	var f *Fault
	if !errors.As(err, &f) || f.Code != want {
		t.Fatalf("got %v, want %s", err, want)
	}
}

func TestDocumentedMessages(t *testing.T) {
	raw, err := EncodeRequest("Q7", Recover, Target{Binding{"B1", Session{"test", "H", "/p", "S"}}, Delivery{"B1", "D1"}})
	if err != nil || string(raw) != `{"request_id":"Q7","method":"recover","payload":{"binding":{"binding_id":"B1","session":{"terminal_type":"test","host_id":"H","project":"/p","session_id":"S"}},"binding_id":"B1","dispatch_id":"D1"}}` {
		t.Fatal(string(raw), err)
	}
	r, err := DecodeRequest(Core, raw)
	if err != nil {
		t.Fatal(err)
	}
	result, err := EncodeResult(r.ID, Observation{DispatchID: "D1", Observation: "running"})
	if err != nil || string(result) != `{"request_id":"Q7","result":{"dispatch_id":"D1","observation":"running"}}` {
		t.Fatal(string(result), err)
	}
	if _, err := DecodeResponse("Q7", result); err != nil {
		t.Fatal(err)
	}
	failure, err := EncodeFailure(r.ID, WorkerBusy)
	if err != nil || string(failure) != `{"request_id":"Q7","error":{"code":"WORKER_BUSY","message":"目标会话正在执行其他任务"}}` {
		t.Fatal(string(failure), err)
	}
	decoded, err := DecodeResponse("Q7", failure)
	if err != nil || decoded.Error == nil || decoded.Error.Code != WorkerBusy {
		t.Fatal(decoded, err)
	}
}

func TestMethodBoundary(t *testing.T) {
	expected := map[Method][]Caller{
		Verify: {Core}, Inspect: {Core}, Dispatch: {Core}, Recover: {Core}, Resume: {Core},
		Bind: {Plugin}, Accept: {Plugin}, Read: {Plugin}, Submit: {Adapter}, Report: {Plugin, Adapter},
		"workspace.overview": {Manager}, "worker.unregister": {Manager}, "board.create": {Manager},
		"task.assign": {Manager}, "round.redo": {Manager}, "dispatch.resume": {Manager},
		"worker.force": {}, "manager.register": {}, "collect": {}, "worker.get.extra": {},
	}
	for m, roles := range expected {
		for _, role := range []Caller{Core, Plugin, Adapter, Manager, 0} {
			want := false
			for _, allowed := range roles {
				if role == allowed {
					want = true
				}
			}
			if role.Allows(m) != want {
				t.Errorf("caller %d, method %q", role, m)
			}
		}
	}
}

func TestOperations(t *testing.T) {
	session := Session{"kimi", "H1", "project", "S1"}
	b := Binding{"B1", session}
	d := Delivery{"B1", "D1"}
	rev := Revision{"T1", "R1", "V1"}
	for _, tc := range []struct {
		caller Caller
		method Method
		body   any
		reject Code
	}{
		{Core, Verify, b, ""}, {Core, Inspect, b, ""}, {Core, Dispatch, Target{b, d}, ""}, {Core, Recover, Target{b, d}, ""},
		{Core, Dispatch, d, InvalidRequest}, {Core, Recover, Target{Binding{"B2", session}, d}, InvalidRequest},
		{Core, Resume, TargetResume{Target{Binding{"B2", session}, d}, "old"}, InvalidRequest},
		{Plugin, Accept, Target{b, d}, InvalidRequest},
		{Core, Resume, TargetResume{Target{b, Delivery{"B1", "D2"}}, "D1"}, ""},
		{Core, Resume, TargetResume{Target{b, d}, "D1"}, InvalidRequest},
		{Plugin, Bind, BindInput{session, "synthetic"}, ""}, {Plugin, Accept, d, ""}, {Plugin, Read, ReadInput{d, rev}, ""},
		{Plugin, Report, Event{d, InjectionBlocked}, ""}, {Plugin, Report, Event{d, HostOffline}, Forbidden},
		{Adapter, Report, Event{d, AwaitingApproval}, ""}, {Adapter, Report, Event{d, InjectionBlocked}, Forbidden},
		{Adapter, Submit, Receipt{d, "turn", Replied, "要保留雨夜吗？", ""}, ""},
		{Adapter, Submit, Receipt{d, "turn", ExecutionError, "", "E1"}, ""},
		{Adapter, Submit, Receipt{d, "turn", Interrupted, "", "E2"}, ""},
		{Adapter, Submit, Receipt{d, "turn", Interrupted, "", ""}, InvalidRequest},
		{Adapter, Submit, Receipt{d, "turn", "APPROVED", "ok", ""}, InvalidRequest},
		{Manager, "round.review", Review{rev, 3, Clarify, "补充说明"}, ""},
		{Manager, "round.review", Review{rev, 0, Approve, ""}, InvalidRequest},
		{Plugin, Submit, d, Forbidden}, {Adapter, Accept, d, Forbidden}, {Manager, Dispatch, d, Forbidden},
	} {
		raw, err := EncodeRequest("Q1", tc.method, tc.body)
		if err != nil {
			t.Fatal(err)
		}
		_, err = DecodeRequest(tc.caller, raw)
		if tc.reject != "" {
			requireFault(t, err, tc.reject)
		} else if err != nil {
			t.Errorf("%s: %v", tc.method, err)
		}
	}
}

func TestMalformedBodies(t *testing.T) {
	for _, raw := range []string{
		`{}`, `{"method":"dispatch","payload":{}}`,
		`{"request_id":"Q1","method":"dispatch","payload":null}`,
		`{"request_id":"Q1","method":"dispatch","payload":{"binding_id":"B"}}`,
		`{"request_id":"Q1","method":"dispatch","payload":{"binding_id":"B","dispatch_id":"D","secret":"text"}}`,
		`{"request_id":"Q1","method":"dispatch","caller":"core","payload":{}}`,
		`{"request_id":"Q1","method":"dispatch","payload":{"binding_id":"B","dispatch_id":"D"}} {}`,
	} {
		_, err := DecodeRequest(Core, []byte(raw))
		requireFault(t, err, InvalidRequest)
		if strings.Contains(err.Error(), "secret") {
			t.Fatal("leaked payload")
		}
	}
	for _, raw := range []string{
		`{"request_id":"other","result":{}}`,
		`{"request_id":"Q1"}`,
		`{"request_id":"Q1","result":null}`,
		`{"request_id":"Q1","error":{}}`,
		`{"request_id":"Q1","result":{},"error":{"code":"INTERNAL","message":"err"}}`,
	} {
		_, err := DecodeResponse("Q1", []byte(raw))
		requireFault(t, err, InvalidRequest)
	}
}

func TestAcceptModes(t *testing.T) {
	d := Delivery{"B1", "D1"}
	material := &Material{Revision: Revision{"T1", "R1", "V1"}, Body: "雨夜"}
	ordinary := Accepted{d, material, false}
	resume := Accepted{d, nil, true}
	if CheckAcceptance(d, false, ordinary) != nil || CheckAcceptance(d, true, resume) != nil {
		t.Fatal("valid acceptance rejected")
	}
	requireFault(t, CheckAcceptance(d, true, Accepted{d, material, true}), InvalidRequest)
	requireFault(t, CheckAcceptance(d, false, Accepted{d, nil, false}), InvalidRequest)
	requireFault(t, CheckAcceptance(d, false, resume), Conflict)
	requireFault(t, CheckAcceptance(Delivery{"B2", "D1"}, false, ordinary), Conflict)
}
