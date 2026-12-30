package kimi

import (
	"encoding/json/v2"
	"testing"
	"time"

	c "github.com/lvxinrong/squid-relay/internal/contract"
)

func TestPluginServerRejectsLegacyAndMalformedFrames(t *testing.T) {
	path := startServer(t, &fakeGateway{}, NewRegistry())
	session := adapterBinding().Session
	inner, err := c.EncodeRequest("Q1", c.Bind, c.BindInput{Session: session, Code: "CODE1"})
	if err != nil {
		t.Fatal(err)
	}
	valid, err := json.Marshal(pluginFrame{Session: session, Request: inner})
	if err != nil {
		t.Fatal(err)
	}
	var withWorkspace map[string]any
	if err := json.Unmarshal(valid, &withWorkspace); err != nil {
		t.Fatal(err)
	}
	withWorkspace["workspace_id"] = "W1"
	unknownField, _ := json.Marshal(withWorkspace)
	wrongTerminal := session
	wrongTerminal.Terminal = "other"
	wrongTerminalFrame, _ := json.Marshal(pluginFrame{Session: wrongTerminal, Request: inner})
	relativeProject := session
	relativeProject.Project = "relative/project"
	relativeFrame, _ := json.Marshal(pluginFrame{Session: relativeProject, Request: inner})
	missingHost := session
	missingHost.Host = ""
	missingHostFrame, _ := json.Marshal(pluginFrame{Session: missingHost, Request: inner})
	for _, test := range []struct {
		name  string
		frame []byte
	}{
		{"legacy bare request", inner},
		{"unknown workspace field", unknownField},
		{"wrong terminal", wrongTerminalFrame},
		{"relative project", relativeFrame},
		{"missing host", missingHostFrame},
	} {
		t.Run(test.name, func(t *testing.T) {
			response := pluginCallRaw(t, path, inner, test.frame)
			if response.Error == nil || response.Error.Code != c.InvalidRequest {
				t.Fatalf("response=%#v", response)
			}
		})
	}
}

func TestPluginServerRejectsSessionMismatch(t *testing.T) {
	registry := NewRegistry()
	gateway := &fakeGateway{}
	path := startServer(t, gateway, registry)
	session := adapterBinding().Session
	bindBody, _ := c.EncodeRequest("Q1", c.Bind, c.BindInput{Session: session, Code: "CODE1"})
	if response := pluginCall(t, path, bindBody); response.Error != nil {
		t.Fatal(response.Error)
	}
	other := session
	other.SessionID = "session_b"
	d := c.Delivery{BindingID: "B1", DispatchID: "D2"}
	acceptBody, _ := c.EncodeRequest("Q2", c.Accept, d)
	if response := pluginCallSession(t, path, other, acceptBody); response.Error == nil || response.Error.Code != c.Forbidden {
		t.Fatalf("wrong session accept=%#v", response)
	}
	gateway.mu.Lock()
	if gateway.accepted[d.DispatchID] {
		t.Fatal("wrong session accepted a delivery")
	}
	gateway.mu.Unlock()
	mismatchedBind, _ := c.EncodeRequest("Q3", c.Bind, c.BindInput{Session: other, Code: "CODE1"})
	if response := pluginCallSession(t, path, session, mismatchedBind); response.Error == nil || response.Error.Code != c.Forbidden {
		t.Fatalf("outer and inner session mismatch=%#v", response)
	}
	if got, err := registry.Session("B1"); err != nil || got != session {
		t.Fatalf("binding changed after rejected bind: %#v %v", got, err)
	}
}

func TestRecoverInfersTurnModeAfterAdapterRebuild(t *testing.T) {
	for _, resume := range []bool{false, true} {
		t.Run(map[bool]string{false: c.ModeDispatch, true: c.ModeResume}[resume], func(t *testing.T) {
			host := &fakeHost{inspect: c.Idle, offerState: c.Idle}
			collector := &fakeCollector{}
			first := newTestAdapter(t, host, collector, WithPollInterval(timeHourForTest))
			d := c.Delivery{BindingID: "B1", DispatchID: "D1"}
			if resume {
				d.DispatchID = "D2"
				if _, err := first.Resume(t.Context(), "Q1", c.ResumeInput{Delivery: d, Previous: "D1"}); err != nil {
					t.Fatal(err)
				}
			} else if _, err := first.Dispatch(t.Context(), "Q1", d); err != nil {
				t.Fatal(err)
			}
			if err := first.Close(); err != nil {
				t.Fatal(err)
			}
			_, turn := receiptFixture(t, d.DispatchID)
			if resume {
				turn.Items[0].Text, _ = SignalFor(d, true)
			}
			host.mu.Lock()
			host.turns = []Turn{turn}
			host.mu.Unlock()
			second := newTestAdapter(t, host, collector, WithPollInterval(timeHourForTest))
			observation, err := second.Recover(t.Context(), "Q2", d)
			if err != nil || observation.Observation != "completed" {
				t.Fatal(observation, err)
			}
			expectedMode := c.ModeDispatch
			if resume {
				expectedMode = c.ModeResume
			}
			if observation.Mode != expectedMode {
				t.Fatalf("observation mode=%q expected=%q", observation.Mode, expectedMode)
			}
			if err := c.CheckObservation(d.DispatchID, expectedMode, observation); err != nil {
				t.Fatal(err)
			}
			collector.mu.Lock()
			if len(collector.evidence) != 1 || collector.sessions[0] != adapterBinding().Session {
				t.Fatalf("sessions=%v evidence=%#v", collector.sessions, collector.evidence)
			}
			evidence := collector.evidence[0]
			if evidence.Delivery != d || evidence.ID != "turn-1" || evidence.Outcome != c.Replied || evidence.PromptID != string(d.DispatchID) || evidence.Mode != expectedMode {
				t.Fatalf("evidence=%#v", evidence)
			}
			if len(collector.receipts) != 1 || collector.receipts[0].Answer != " original answer \n" {
				t.Fatalf("receipts=%#v", collector.receipts)
			}
			collector.mu.Unlock()
			if offers, _, _ := host.counts(); offers != 1 {
				t.Fatalf("recover redispatched: %d", offers)
			}
		})
	}
}

const timeHourForTest = time.Hour
