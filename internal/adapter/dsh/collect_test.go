package dsh

import (
	"context"
	"encoding/json"
	"log/slog"
	"os"
	"path/filepath"
	"strings"
	"sync/atomic"
	"testing"
	"time"

	c "github.com/lvxinrong/squid-relay/internal/contract"
)

func TestRecoverCollectsExactTurnAndOutcomes(t *testing.T) {
	fh := startFakeHost(t)
	collector := &recordingCollector{}
	a, err := New(Config{SocketPath: fh.socketPath, Collector: collector, PollInterval: 10 * time.Millisecond, RetryDelay: 10 * time.Millisecond})
	if err != nil {
		t.Fatal(err)
	}
	defer a.Close()
	bound := testBinding("B1", testSession("A"))
	if err := a.RememberBinding(bound); err != nil {
		t.Fatal(err)
	}
	fh.SetReply(func(method string, params json.RawMessage) fakeReply {
		if method != "evidence" {
			return fakeReply{faultCode: "INVALID_REQUEST"}
		}
		var p evidenceParams
		_ = json.Unmarshal(params, &p)
		switch p.DispatchID {
		case "D1":
			return fakeReply{result: completedEvidence("D1", c.ModeDispatch, "P1", "3", "  original\n")}
		case "D2":
			return fakeReply{result: evidenceResult{
				DispatchID: "D2", Observation: "completed", Mode: c.ModeDispatch, PromptID: "P2",
				Terminal: &terminalFacts{TurnID: "4", PromptID: "P2", Mode: c.ModeDispatch, Outcome: string(c.ExecutionError), Evidence: "turn_end:error:RATE_LIMIT"},
			}}
		case "D3":
			return fakeReply{result: evidenceResult{
				DispatchID: "D3", Observation: "stopped", Mode: c.ModeResume, PromptID: "P3",
				Terminal: &terminalFacts{TurnID: "5", PromptID: "P3", Mode: c.ModeResume, Outcome: string(c.Interrupted), Evidence: "turn_end:aborted:user"},
			}}
		case "D4":
			return fakeReply{result: evidenceResult{
				DispatchID: "D4", Observation: "completed", Mode: c.ModeDispatch, PromptID: "P4",
				CollectionBlocked: true, Reason: "mixed_input",
			}}
		case "D5":
			return fakeReply{result: evidenceResult{DispatchID: "D5", Observation: "completed"}}
		case "D6":
			return fakeReply{result: completedEvidence("D6-OTHER", c.ModeDispatch, "P6", "9", "x")}
		}
		return fakeReply{faultCode: "INVALID_REQUEST"}
	})
	recover := func(dispatch string) (c.Observation, error) {
		return a.Recover(context.Background(), "Q", c.Delivery{BindingID: "B1", DispatchID: c.DispatchID(dispatch)})
	}
	obs1, err := recover("D1")
	if err != nil || obs1.Observation != "completed" || obs1.Mode != c.ModeDispatch || obs1.DispatchID != "D1" {
		t.Fatalf("recover D1 = %+v, %v", obs1, err)
	}
	obs2, err := recover("D2")
	if err != nil || obs2.Observation != "completed" || obs2.Mode != c.ModeDispatch {
		t.Fatalf("recover D2 = %+v, %v", obs2, err)
	}
	obs3, err := recover("D3")
	if err != nil || obs3.Observation != "stopped" || obs3.Mode != c.ModeResume {
		t.Fatalf("recover D3 = %+v, %v", obs3, err)
	}
	obs4, err := recover("D4")
	if err != nil || obs4.Observation != "completed" || obs4.Mode != c.ModeDispatch {
		t.Fatalf("recover D4 = %+v, %v", obs4, err)
	}
	waitFor(t, time.Second, func() bool { return len(collector.Submits()) >= 3 })
	waitFor(t, time.Second, func() bool { return len(collector.Reports()) >= 1 })
	// Repeat verification/collection of a blocked turn must not duplicate reports.
	_, _ = recover("D4")
	time.Sleep(80 * time.Millisecond)
	submits := collector.Submits()
	if len(submits) != 3 {
		t.Fatalf("submits = %d, want 3", len(submits))
	}
	byDispatch := make(map[string]submitCall)
	for _, call := range submits {
		byDispatch[string(call.turn.DispatchID)] = call
		if call.requestID == "" || !strings.HasPrefix(string(call.requestID), "dsh-") {
			t.Fatalf("request id = %q", call.requestID)
		}
		if call.session != bound.Session {
			t.Fatalf("session = %+v", call.session)
		}
		if call.turn.ID != call.receipt.TurnID || call.turn.Outcome != call.receipt.Outcome || call.turn.Delivery != call.receipt.Delivery {
			t.Fatalf("mismatched evidence/receipt: %+v %+v", call.turn, call.receipt)
		}
	}
	if len(byDispatch) != 3 {
		t.Fatalf("distinct dispatches = %d", len(byDispatch))
	}
	c1 := byDispatch["D1"]
	if c1.turn.ID != "3" || c1.turn.PromptID != "P1" || c1.turn.Mode != c.ModeDispatch || c1.turn.Outcome != c.Replied ||
		c1.receipt.Answer != "  original\n" || c1.receipt.Evidence != "" {
		t.Fatalf("D1 submit = %+v", c1)
	}
	c2 := byDispatch["D2"]
	if c2.turn.Outcome != c.ExecutionError || c2.receipt.Answer != "" || c2.receipt.Evidence != "turn_end:error:RATE_LIMIT" {
		t.Fatalf("D2 submit = %+v", c2)
	}
	c3 := byDispatch["D3"]
	if c3.turn.Outcome != c.Interrupted || c3.turn.Mode != c.ModeResume || c3.receipt.Answer != "" || c3.receipt.Evidence != "turn_end:aborted:user" {
		t.Fatalf("D3 submit = %+v", c3)
	}
	if c1.requestID == c2.requestID || c2.requestID == c3.requestID || c1.requestID == c3.requestID {
		t.Fatal("distinct deliveries must not share submit request ids")
	}
	reports := collector.Reports()
	collectionReports := 0
	for _, report := range reports {
		if report.event.Kind != c.CollectionBlocked || report.event.DispatchID != "D4" {
			t.Fatalf("unexpected report %+v", report)
		}
		collectionReports++
	}
	if collectionReports != 1 {
		t.Fatalf("collection reports = %d, want 1", collectionReports)
	}
	// Invalid response shapes are rejected without starting collection.
	if _, err := recover("D5"); err == nil || codeOf(t, err) != c.InvalidRequest {
		t.Fatalf("D5 recover = %v", err)
	}
	if _, err := recover("D6"); err == nil || codeOf(t, err) != c.InvalidRequest {
		t.Fatalf("D6 recover = %v", err)
	}
	if len(collector.Submits()) != 3 {
		t.Fatal("invalid evidence must not submit")
	}
}

func TestWatcherRetriesApprovalAndLogsWithoutAnswer(t *testing.T) {
	fh := startFakeHost(t)
	var logs syncBuffer
	logger := slog.New(slog.NewJSONHandler(&logs, nil))
	collector := &recordingCollector{}
	a, err := New(Config{
		SocketPath: fh.socketPath, Collector: collector, Logger: logger,
		RequestTimeout: 500 * time.Millisecond, PollInterval: 10 * time.Millisecond,
		RetryDelay: 10 * time.Millisecond, MaxRetryDelay: 20 * time.Millisecond,
	})
	if err != nil {
		t.Fatal(err)
	}
	defer a.Close()
	bound := testBinding("B1", testSession("A"))
	if err := a.RememberBinding(bound); err != nil {
		t.Fatal(err)
	}
	answerSentinel := "ANSWER_SENTINEL_WATCHER"
	var evidenceCalls atomic.Int32
	var submitAttempts atomic.Int32
	var reportAttempts atomic.Int32
	fh.SetReply(func(method string, params json.RawMessage) fakeReply {
		switch method {
		case "dispatch":
			return fakeReply{result: offeredResult{DispatchID: "D1", Disposition: "received", PromptID: "P1"}}
		case "evidence":
			n := evidenceCalls.Add(1)
			if n == 1 {
				return fakeReply{result: evidenceResult{DispatchID: "D1", Observation: "running", Mode: c.ModeDispatch, PromptID: "P1"}}
			}
			if n == 2 {
				return fakeReply{result: evidenceResult{DispatchID: "D1", Observation: "running", Mode: c.ModeDispatch, PromptID: "P1", AwaitingApproval: true, ApprovalEpisode: "approval:A:5"}}
			}
			return fakeReply{result: completedEvidence("D1", c.ModeDispatch, "P1", "8", answerSentinel)}
		}
		return fakeReply{faultCode: "INVALID_REQUEST"}
	})
	collector.SetSubmitHook(func(call submitCall) error {
		n := submitAttempts.Add(1)
		if n <= 2 {
			return c.Failure(c.Unavailable)
		}
		return nil
	})
	collector.SetReportHook(func(call reportCall) error {
		n := reportAttempts.Add(1)
		if n == 1 {
			return c.Failure(c.Unavailable)
		}
		return nil
	})
	delivery := c.Delivery{BindingID: "B1", DispatchID: "D1"}
	offered, err := a.Dispatch(context.Background(), "Q", delivery)
	if err != nil || offered.PromptID != "P1" {
		t.Fatalf("dispatch = %+v, %v", offered, err)
	}
	waitFor(t, time.Second, func() bool {
		return submitAttempts.Load() == 3 && reportAttempts.Load() == 2
	})
	time.Sleep(80 * time.Millisecond)
	if got := submitAttempts.Load(); got != 3 {
		t.Fatalf("submit attempts = %d, want 3", got)
	}
	if got := reportAttempts.Load(); got != 2 {
		t.Fatalf("report attempts = %d, want 2", got)
	}
	submits := collector.Submits()
	for _, call := range submits {
		if call.requestID != submits[0].requestID {
			t.Fatal("submit retries changed request id")
		}
		if call.receipt.Answer != answerSentinel || call.turn.PromptID != "P1" || call.turn.ID != "8" {
			t.Fatalf("submit call = %+v", call)
		}
	}
	reports := collector.Reports()
	for _, report := range reports {
		if report.requestID != reports[0].requestID || report.event.Kind != c.AwaitingApproval || report.event.DispatchID != "D1" {
			t.Fatalf("report = %+v", report)
		}
	}
	_ = a.Close()
	if strings.Contains(logs.String(), answerSentinel) {
		t.Fatal("answer sentinel leaked into logs")
	}
	if strings.Contains(logs.String(), "mixed_input") {
		t.Fatal("unexpected reason in logs")
	}
}

func TestWatcherPermanentSubmitFailureAndCloseCancels(t *testing.T) {
	fh := startFakeHost(t)
	collector := &recordingCollector{}
	a, err := New(Config{SocketPath: fh.socketPath, Collector: collector, PollInterval: 10 * time.Millisecond, RetryDelay: 10 * time.Millisecond})
	if err != nil {
		t.Fatal(err)
	}
	bound := testBinding("B1", testSession("A"))
	if err := a.RememberBinding(bound); err != nil {
		t.Fatal(err)
	}
	fh.SetReply(func(method string, params json.RawMessage) fakeReply {
		if method == "evidence" {
			var p evidenceParams
			_ = json.Unmarshal(params, &p)
			return fakeReply{result: completedEvidence(p.DispatchID, c.ModeDispatch, "P-"+p.DispatchID, "9", "done")}
		}
		return fakeReply{faultCode: "INVALID_REQUEST"}
	})
	collector.SetSubmitHook(func(call submitCall) error { return c.Failure(c.Forbidden) })
	_, err = a.Recover(context.Background(), "Q", c.Delivery{BindingID: "B1", DispatchID: "D2"})
	if err != nil {
		t.Fatal(err)
	}
	waitFor(t, time.Second, func() bool { return len(collector.Submits()) == 1 && len(collector.Reports()) == 1 })
	time.Sleep(80 * time.Millisecond)
	if len(collector.Submits()) != 1 {
		t.Fatal("permanent submit failure retried")
	}
	if report := collector.Reports()[0]; report.event.Kind != c.CollectionBlocked || string(report.event.DispatchID) != "D2" {
		t.Fatalf("report = %+v", report)
	}
	_ = a.Close()

	// Close cancels an unbounded transient submit retry promptly.
	collector2 := &recordingCollector{}
	a2, err := New(Config{SocketPath: fh.socketPath, Collector: collector2, PollInterval: 10 * time.Millisecond, RetryDelay: 10 * time.Millisecond, RequestTimeout: 200 * time.Millisecond})
	if err != nil {
		t.Fatal(err)
	}
	if err := a2.RememberBinding(bound); err != nil {
		t.Fatal(err)
	}
	collector2.SetSubmitHook(func(submitCall) error { return c.Failure(c.Unavailable) })
	_, err = a2.Recover(context.Background(), "Q", c.Delivery{BindingID: "B1", DispatchID: "D3"})
	if err != nil {
		t.Fatal(err)
	}
	waitFor(t, time.Second, func() bool { return len(collector2.Submits()) >= 1 })
	started := time.Now()
	if err := a2.Close(); err != nil {
		t.Fatal(err)
	}
	if time.Since(started) > time.Second {
		t.Fatal("Close did not cancel retry promptly")
	}
	if err := a2.Close(); err != nil {
		t.Fatal(err)
	}
}

func TestExplicitOfflineSegmentsReportOrderAndRestartIDs(t *testing.T) {
	dir := shortTempDir(t)
	socketPath := filepath.Join(dir, "host.sock")
	bound := testBinding("B1", testSession("A"))
	writeLease := func(instance, status string, pid int) {
		writeLeaseForTest(t, socketPath, leaseInfo{Schema: 1, InstanceID: instance, PID: pid, Status: status})
	}
	writeLease("inst-A", "stopped", os.Getpid())

	// Segment 1: offline report is delayed (first attempt fails) while Verify recovers first.
	collector1 := &recordingCollector{}
	var reportAttempts1 atomic.Int32
	collector1.SetReportHook(func(call reportCall) error {
		if reportAttempts1.Add(1) == 1 {
			return c.Failure(c.Unavailable)
		}
		return nil
	})
	a1, err := New(Config{SocketPath: socketPath, Collector: collector1, PollInterval: 10 * time.Millisecond, RetryDelay: 20 * time.Millisecond, MaxRetryDelay: 40 * time.Millisecond, RequestTimeout: 200 * time.Millisecond})
	if err != nil {
		t.Fatal(err)
	}
	if err := a1.RememberBinding(bound); err != nil {
		t.Fatal(err)
	}
	obs, err := a1.Recover(context.Background(), "Q", c.Delivery{BindingID: "B1", DispatchID: "D1"})
	if err != nil || obs.Observation != "offline" {
		t.Fatalf("offline recover = %+v, %v", obs, err)
	}
	waitFor(t, time.Second, func() bool { return reportAttempts1.Load() >= 1 })
	// Host recovers before the offline report is confirmed.
	fh := startFakeHostAt(t, socketPath)
	fh.SetReply(func(method string, params json.RawMessage) fakeReply {
		switch method {
		case "verify":
			return fakeReply{result: struct{}{}}
		case "evidence":
			var p evidenceParams
			_ = json.Unmarshal(params, &p)
			return fakeReply{result: completedEvidence(p.DispatchID, c.ModeDispatch, "P1", "3", "recovered")}
		}
		return fakeReply{faultCode: "INVALID_REQUEST"}
	})
	writeLease("inst-A", "running", os.Getpid())
	if err := a1.Verify(context.Background(), "Q", bound); err != nil {
		t.Fatalf("verify after recovery = %v", err)
	}
	waitFor(t, time.Second, func() bool { return reportAttempts1.Load() >= 2 })
	time.Sleep(60 * time.Millisecond)
	reports1 := collector1.Reports()
	if len(reports1) != 2 || reports1[0].requestID != reports1[1].requestID {
		t.Fatalf("segment 1 report retries = %+v", reports1)
	}
	if reports1[0].event.Kind != c.HostOffline || string(reports1[0].event.DispatchID) != "D1" {
		t.Fatalf("segment 1 report event = %+v", reports1[0].event)
	}
	segment1ReportID := reports1[0].requestID
	obs, err = a1.Recover(context.Background(), "Q", c.Delivery{BindingID: "B1", DispatchID: "D1"})
	if err != nil || obs.Observation != "completed" {
		t.Fatalf("recover after recovery = %+v, %v", obs, err)
	}
	waitFor(t, time.Second, func() bool { return len(collector1.Submits()) == 1 })
	submitID1 := collector1.Submits()[0].requestID
	if err := a1.Close(); err != nil {
		t.Fatal(err)
	}
	// Segment 2: independent offline episode with a new host instance lease.
	fh.Close()
	writeLease("inst-B", "stopped", os.Getpid())
	collector2 := &recordingCollector{}
	a2, err := New(Config{SocketPath: socketPath, Collector: collector2, PollInterval: 10 * time.Millisecond, RetryDelay: 10 * time.Millisecond, RequestTimeout: 200 * time.Millisecond})
	if err != nil {
		t.Fatal(err)
	}
	if err := a2.RememberBinding(bound); err != nil {
		t.Fatal(err)
	}
	obs, err = a2.Recover(context.Background(), "Q", c.Delivery{BindingID: "B1", DispatchID: "D2"})
	if err != nil || obs.Observation != "offline" {
		t.Fatalf("segment 2 offline = %+v, %v", obs, err)
	}
	waitFor(t, time.Second, func() bool { return len(collector2.Reports()) == 1 })
	segment2ReportID := collector2.Reports()[0].requestID
	if segment2ReportID == segment1ReportID {
		t.Fatal("a new offline segment reused the previous report request id")
	}
	if collector2.Reports()[0].event.Kind != c.HostOffline || string(collector2.Reports()[0].event.DispatchID) != "D2" {
		t.Fatalf("segment 2 report = %+v", collector2.Reports()[0])
	}
	_ = a2.Close()

	// Adapter restart within the same offline segment reuses the same report id.
	collector3 := &recordingCollector{}
	a3, err := New(Config{SocketPath: socketPath, Collector: collector3, PollInterval: 10 * time.Millisecond, RetryDelay: 10 * time.Millisecond, RequestTimeout: 200 * time.Millisecond})
	if err != nil {
		t.Fatal(err)
	}
	if err := a3.RememberBinding(bound); err != nil {
		t.Fatal(err)
	}
	if _, err := a3.Recover(context.Background(), "Q", c.Delivery{BindingID: "B1", DispatchID: "D2"}); err != nil {
		t.Fatal(err)
	}
	waitFor(t, time.Second, func() bool { return len(collector3.Reports()) == 1 })
	if collector3.Reports()[0].requestID != segment2ReportID {
		t.Fatal("offline report request id changed across adapter restart within one segment")
	}

	// Host recovers with a new instance id; Recover restores collection and submits once.
	fh2 := startFakeHostAt(t, socketPath)
	fh2.SetReply(func(method string, params json.RawMessage) fakeReply {
		switch method {
		case "evidence":
			var p evidenceParams
			_ = json.Unmarshal(params, &p)
			if p.DispatchID == "D2" {
				return fakeReply{result: completedEvidence("D2", c.ModeDispatch, "P2", "4", "answer two")}
			}
			return fakeReply{result: evidenceResult{DispatchID: p.DispatchID, Observation: "running", Mode: c.ModeDispatch, PromptID: "P3"}}
		case "dispatch":
			var p dispatchParams
			_ = json.Unmarshal(params, &p)
			return fakeReply{result: offeredResult{DispatchID: p.DispatchID, Disposition: "received", PromptID: "P3"}}
		}
		return fakeReply{faultCode: "INVALID_REQUEST"}
	})
	writeLease("inst-C", "running", os.Getpid())
	obs, err = a3.Recover(context.Background(), "Q", c.Delivery{BindingID: "B1", DispatchID: "D2"})
	if err != nil || obs.Observation != "completed" {
		t.Fatalf("recovered D2 = %+v, %v", obs, err)
	}
	waitFor(t, time.Second, func() bool { return len(collector3.Submits()) == 1 })
	submitID2 := collector3.Submits()[0].requestID
	if submitID2 == submitID1 {
		t.Fatal("distinct deliveries shared a submit request id")
	}
	_ = a3.Close()

	// A fresh adapter reuses the deterministic submit request id for the same delivery.
	collector4 := &recordingCollector{}
	a4, err := New(Config{SocketPath: socketPath, Collector: collector4, PollInterval: 10 * time.Millisecond, RetryDelay: 10 * time.Millisecond, RequestTimeout: 200 * time.Millisecond})
	if err != nil {
		t.Fatal(err)
	}
	if err := a4.RememberBinding(bound); err != nil {
		t.Fatal(err)
	}
	if _, err := a4.Recover(context.Background(), "Q", c.Delivery{BindingID: "B1", DispatchID: "D2"}); err != nil {
		t.Fatal(err)
	}
	waitFor(t, time.Second, func() bool { return len(collector4.Submits()) == 1 })
	if collector4.Submits()[0].requestID != submitID2 {
		t.Fatal("submit request id changed across adapter restart")
	}

	// Explicit offline observed by a running watcher reports once, stops polling,
	// and keeps the same report id if Recover observes the same episode.
	_, err = a4.Dispatch(context.Background(), "Q", c.Delivery{BindingID: "B1", DispatchID: "D3"})
	if err != nil {
		t.Fatal(err)
	}
	time.Sleep(30 * time.Millisecond)
	fh2.Close()
	writeLease("inst-D", "stopped", os.Getpid())
	waitFor(t, time.Second, func() bool {
		for _, report := range collector4.Reports() {
			if report.event.Kind == c.HostOffline && string(report.event.DispatchID) == "D3" {
				return true
			}
		}
		return false
	})
	waitFor(t, time.Second, func() bool {
		a4.mu.Lock()
		defer a4.mu.Unlock()
		return len(a4.watches) == 0
	})
	offlineReportID := c.RequestID("")
	for _, report := range collector4.Reports() {
		if report.event.Kind == c.HostOffline && string(report.event.DispatchID) == "D3" {
			offlineReportID = report.requestID
		}
	}
	if offlineReportID == "" {
		t.Fatal("missing offline report for D3")
	}
	obs, err = a4.Recover(context.Background(), "Q", c.Delivery{BindingID: "B1", DispatchID: "D3"})
	if err != nil || obs.Observation != "offline" {
		t.Fatalf("offline D3 = %+v, %v", obs, err)
	}
	time.Sleep(50 * time.Millisecond)
	countOffline := 0
	for _, report := range collector4.Reports() {
		if report.event.Kind == c.HostOffline && string(report.event.DispatchID) == "D3" {
			countOffline++
			if report.requestID != offlineReportID {
				t.Fatal("same offline episode changed report request id")
			}
		}
	}
	if countOffline != 1 {
		t.Fatalf("same offline episode reports = %d, want 1", countOffline)
	}
	if err := a4.Close(); err != nil {
		t.Fatal(err)
	}
}
