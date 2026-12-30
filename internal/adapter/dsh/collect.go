package dsh

import (
	"context"
	"crypto/sha256"
	"encoding/hex"
	"errors"
	"log/slog"
	"strconv"
	"strings"
	"time"

	c "github.com/lvxinrong/squid-relay/internal/contract"
)

type watch struct {
	a        *Adapter
	key      watchKey
	binding  c.Binding
	delivery c.Delivery
	ctx      context.Context
	cancel   context.CancelFunc
	mode     string
	promptID string
	initial  chan *evidenceResult
}

func deriveRequestID(parts ...string) c.RequestID {
	h := sha256.New()
	for _, part := range parts {
		_, _ = h.Write([]byte(strconv.Itoa(len(part))))
		_, _ = h.Write([]byte{':'})
		_, _ = h.Write([]byte(part))
		_, _ = h.Write([]byte{';'})
	}
	return c.RequestID("dsh-" + hex.EncodeToString(h.Sum(nil)[:16]))
}

func (a *Adapter) ensureWatch(b c.Binding, d c.Delivery, mode, promptID string, initial *evidenceResult) {
	key := watchKey{binding: d.BindingID, dispatch: d.DispatchID}
	a.mu.Lock()
	if _, done := a.finished[key]; done {
		a.mu.Unlock()
		return
	}
	if existing := a.watches[key]; existing != nil {
		existing.offerInitial(initial)
		a.mu.Unlock()
		return
	}
	ctx, cancel := context.WithCancel(a.lifetime)
	w := &watch{
		a:        a,
		key:      key,
		binding:  b,
		delivery: d,
		ctx:      ctx,
		cancel:   cancel,
		mode:     mode,
		promptID: promptID,
		initial:  make(chan *evidenceResult, 1),
	}
	w.offerInitial(initial)
	a.watches[key] = w
	a.wg.Add(1)
	a.mu.Unlock()
	go w.run()
}

func (w *watch) offerInitial(ev *evidenceResult) {
	if ev == nil {
		return
	}
	copyEv := *ev
	select {
	case w.initial <- &copyEv:
	default:
	}
}

func (w *watch) run() {
	defer w.a.wg.Done()
	defer w.cancel()
	defer w.a.removeWatch(w.key, w)
	ticker := time.NewTicker(w.a.cfg.PollInterval)
	defer ticker.Stop()
	if w.processInitial() {
		return
	}
	for {
		select {
		case <-w.ctx.Done():
			return
		case ev := <-w.initial:
			if ev != nil && w.handle(*ev) {
				return
			}
		case <-ticker.C:
			ev, stop := w.poll()
			if stop {
				return
			}
			if ev != nil && w.handle(*ev) {
				return
			}
		}
	}
}

func (w *watch) processInitial() bool {
	for {
		select {
		case ev := <-w.initial:
			if ev != nil && w.handle(*ev) {
				return true
			}
		default:
			return false
		}
	}
}

func (w *watch) poll() (*evidenceResult, bool) {
	if w.ctx.Err() != nil {
		return nil, true
	}
	callCtx, cancel := context.WithTimeout(w.ctx, w.a.cfg.RequestTimeout)
	defer cancel()
	var ev evidenceResult
	params := evidenceParams{
		BindingID:  string(w.binding.BindingID),
		Session:    w.binding.Session,
		DispatchID: string(w.delivery.DispatchID),
	}
	result := w.a.client.call(callCtx, "evidence", params, &ev)
	if result.fault != nil {
		switch result.fault.Code {
		case c.InvalidRequest, c.Forbidden, c.Conflict:
			w.a.enqueueReport(w.binding, w.delivery, c.CollectionBlocked,
				"host_"+strings.ToLower(string(result.fault.Code)))
			return nil, true
		}
		return nil, false
	}
	if result.err != nil {
		offline := detectOffline(w.a.cfg.SocketPath)
		if offline.explicit {
			w.a.enqueueReport(w.binding, w.delivery, c.HostOffline, offline.fingerprint)
			return nil, true
		}
		return nil, false
	}
	if err := ev.validate(w.delivery.DispatchID); err != nil {
		w.a.enqueueReport(w.binding, w.delivery, c.CollectionBlocked, "invalid_evidence")
		return nil, true
	}
	return &ev, false
}

func (w *watch) handle(ev evidenceResult) bool {
	if ev.DispatchID != string(w.delivery.DispatchID) {
		w.block("invalid_dispatch")
		return true
	}
	evMode := ev.Mode
	evPrompt := ev.PromptID
	if ev.Terminal != nil {
		if evMode != "" && evMode != ev.Terminal.Mode {
			w.block("mode_mismatch")
			return true
		}
		evMode = ev.Terminal.Mode
		if evPrompt != "" && evPrompt != ev.Terminal.PromptID {
			w.block("prompt_mismatch")
			return true
		}
		evPrompt = ev.Terminal.PromptID
	}
	if evMode != "" {
		if !validMode(evMode) {
			w.block("invalid_mode")
			return true
		}
		if w.mode == "" {
			w.mode = evMode
		} else if w.mode != evMode {
			w.block("mode_mismatch")
			return true
		}
	}
	if evPrompt != "" {
		if w.promptID == "" {
			w.promptID = evPrompt
		} else if w.promptID != evPrompt {
			w.block("prompt_mismatch")
			return true
		}
	}
	if ev.AwaitingApproval {
		episode := ev.ApprovalEpisode
		if episode == "" {
			episode = "approval"
		}
		w.a.enqueueReport(w.binding, w.delivery, c.AwaitingApproval, episode)
	}
	if ev.Observation == "offline" {
		fingerprint := "offline"
		if offline := detectOffline(w.a.cfg.SocketPath); offline.explicit {
			fingerprint = offline.fingerprint
		}
		w.a.enqueueReport(w.binding, w.delivery, c.HostOffline, fingerprint)
		return true
	}
	if ev.Terminal != nil {
		if ev.Observation != "completed" && ev.Observation != "stopped" {
			w.block("terminal_observation")
			return true
		}
		turn, receipt, err := buildReceipt(w.delivery, w.mode, w.promptID, *ev.Terminal)
		if err != nil {
			w.block("invalid_terminal")
			return true
		}
		return w.submitTerminal(turn, receipt)
	}
	if ev.CollectionBlocked {
		w.a.enqueueReport(w.binding, w.delivery, c.CollectionBlocked, sanitizeReason(ev.Reason))
		w.a.markFinished(w.key)
		return true
	}
	switch ev.Observation {
	case "not_sent", "received", "running":
		return false
	case "completed", "stopped", "unknown":
		w.a.markFinished(w.key)
		return true
	default:
		w.block("invalid_observation")
		return true
	}
}

func buildReceipt(delivery c.Delivery, mode, promptID string, term terminalFacts) (c.TurnEvidence, c.Receipt, error) {
	if term.TurnID == "" || term.PromptID == "" || !validMode(term.Mode) {
		return c.TurnEvidence{}, c.Receipt{}, c.Failure(c.InvalidRequest)
	}
	if mode != "" && mode != term.Mode {
		return c.TurnEvidence{}, c.Receipt{}, c.Failure(c.Conflict)
	}
	if promptID != "" && promptID != term.PromptID {
		return c.TurnEvidence{}, c.Receipt{}, c.Failure(c.Conflict)
	}
	outcome := c.Outcome(term.Outcome)
	switch outcome {
	case c.Replied:
		if term.Answer == "" {
			return c.TurnEvidence{}, c.Receipt{}, c.Failure(c.InvalidRequest)
		}
	case c.ExecutionError, c.Interrupted:
		if term.Evidence == "" || term.Answer != "" {
			return c.TurnEvidence{}, c.Receipt{}, c.Failure(c.InvalidRequest)
		}
	default:
		return c.TurnEvidence{}, c.Receipt{}, c.Failure(c.InvalidRequest)
	}
	turn := c.TurnEvidence{
		Delivery: delivery,
		ID:       term.TurnID,
		Outcome:  outcome,
		PromptID: term.PromptID,
		Mode:     term.Mode,
	}
	if err := c.CheckTurnEvidence(turn); err != nil {
		return c.TurnEvidence{}, c.Receipt{}, err
	}
	receipt := c.Receipt{
		Delivery: delivery,
		TurnID:   term.TurnID,
		Outcome:  outcome,
		Answer:   term.Answer,
		Evidence: term.Evidence,
	}
	if receipt.TurnID != turn.ID || receipt.Outcome != turn.Outcome || receipt.Delivery != turn.Delivery {
		return c.TurnEvidence{}, c.Receipt{}, c.Failure(c.InvalidRequest)
	}
	return turn, receipt, nil
}

func (w *watch) submitTerminal(turn c.TurnEvidence, receipt c.Receipt) bool {
	reqID := deriveRequestID("submit", string(w.binding.BindingID), string(w.delivery.DispatchID))
	delay := w.a.cfg.RetryDelay
	for attempt := 1; ; attempt++ {
		if w.ctx.Err() != nil {
			return true
		}
		callCtx, cancel := context.WithTimeout(w.ctx, w.a.cfg.RequestTimeout)
		started := time.Now()
		err := w.a.cfg.Collector.Submit(callCtx, reqID, w.binding.Session, turn, receipt)
		cancel()
		if err == nil {
			w.a.markFinished(w.key)
			w.a.log(slog.LevelInfo, "dsh submit",
				"binding_id", string(w.binding.BindingID),
				"dispatch_id", string(w.delivery.DispatchID),
				"mode", turn.Mode, "outcome", string(turn.Outcome),
				"attempt", attempt, "elapsed_ms", time.Since(started).Milliseconds())
			return true
		}
		code := faultCode(err)
		if permanentError(err) {
			w.a.enqueueReport(w.binding, w.delivery, c.CollectionBlocked, "submit_"+strings.ToLower(code))
			w.a.markFinished(w.key)
			w.a.log(slog.LevelWarn, "dsh submit",
				"binding_id", string(w.binding.BindingID),
				"dispatch_id", string(w.delivery.DispatchID),
				"result", "rejected", "error_code", code, "attempt", attempt)
			return true
		}
		w.a.log(slog.LevelWarn, "dsh submit",
			"binding_id", string(w.binding.BindingID),
			"dispatch_id", string(w.delivery.DispatchID),
			"result", "retry", "error_code", code, "attempt", attempt)
		if !sleepContext(w.ctx, delay) {
			return true
		}
		delay *= 2
		if delay > w.a.cfg.MaxRetryDelay {
			delay = w.a.cfg.MaxRetryDelay
		}
	}
}

func (w *watch) block(reason string) {
	w.a.enqueueReport(w.binding, w.delivery, c.CollectionBlocked, sanitizeReason(reason))
	w.a.markFinished(w.key)
	w.a.log(slog.LevelWarn, "dsh collect",
		"binding_id", string(w.binding.BindingID),
		"dispatch_id", string(w.delivery.DispatchID),
		"result", "blocked", "error_code", sanitizeReason(reason))
}

func (a *Adapter) enqueueReport(b c.Binding, d c.Delivery, kind c.EventKind, key string) {
	reason := sanitizeReason(key)
	reqID := deriveRequestID("report", string(b.BindingID), string(d.DispatchID), string(kind), reason)
	event := c.Event{Delivery: d, Kind: kind}
	a.mu.Lock()
	if _, seen := a.reportSeen[reqID]; seen {
		a.mu.Unlock()
		return
	}
	a.reportSeen[reqID] = struct{}{}
	a.wg.Add(1)
	a.mu.Unlock()
	go a.runReport(reqID, b.Session, event)
}

func (a *Adapter) runReport(reqID c.RequestID, session c.Session, event c.Event) {
	defer a.wg.Done()
	delay := a.cfg.RetryDelay
	for attempt := 1; ; attempt++ {
		if a.lifetime.Err() != nil {
			return
		}
		callCtx, cancel := context.WithTimeout(a.lifetime, a.cfg.RequestTimeout)
		started := time.Now()
		err := a.cfg.Collector.Report(callCtx, reqID, session, event)
		cancel()
		if err == nil {
			a.log(slog.LevelInfo, "dsh report",
				"binding_id", string(event.BindingID),
				"dispatch_id", string(event.DispatchID),
				"kind", string(event.Kind),
				"attempt", attempt, "elapsed_ms", time.Since(started).Milliseconds())
			return
		}
		code := faultCode(err)
		if permanentError(err) {
			a.log(slog.LevelWarn, "dsh report",
				"binding_id", string(event.BindingID),
				"dispatch_id", string(event.DispatchID),
				"kind", string(event.Kind),
				"result", "rejected", "error_code", code, "attempt", attempt)
			return
		}
		if !sleepContext(a.lifetime, delay) {
			return
		}
		delay *= 2
		if delay > a.cfg.MaxRetryDelay {
			delay = a.cfg.MaxRetryDelay
		}
	}
}

func (a *Adapter) markFinished(key watchKey) {
	a.mu.Lock()
	a.finished[key] = struct{}{}
	a.mu.Unlock()
}

func (a *Adapter) removeWatch(key watchKey, w *watch) {
	a.mu.Lock()
	if a.watches[key] == w {
		delete(a.watches, key)
	}
	a.mu.Unlock()
}

func sanitizeReason(reason string) string {
	if reason == "" {
		return "blocked"
	}
	if len(reason) > 64 {
		reason = reason[:64]
	}
	out := make([]byte, 0, len(reason))
	for i := 0; i < len(reason); i++ {
		ch := reason[i]
		if (ch >= 'a' && ch <= 'z') || (ch >= 'A' && ch <= 'Z') ||
			(ch >= '0' && ch <= '9') || ch == '_' || ch == '-' || ch == '.' || ch == ':' {
			out = append(out, ch)
		}
	}
	if len(out) == 0 {
		return "blocked"
	}
	return string(out)
}

func faultCode(err error) string {
	var fault *c.Fault
	if errors.As(err, &fault) && fault != nil {
		return string(fault.Code)
	}
	return "TRANSPORT"
}

func permanentError(err error) bool {
	var fault *c.Fault
	if !errors.As(err, &fault) || fault == nil {
		return false
	}
	switch fault.Code {
	case c.InvalidRequest, c.Forbidden, c.Conflict:
		return true
	}
	return false
}

func sleepContext(ctx context.Context, delay time.Duration) bool {
	if delay <= 0 {
		select {
		case <-ctx.Done():
			return false
		default:
			return true
		}
	}
	timer := time.NewTimer(delay)
	defer timer.Stop()
	select {
	case <-ctx.Done():
		return false
	case <-timer.C:
		return true
	}
}
