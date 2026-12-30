package core

import (
	"context"
	"crypto/rand"
	"errors"
	"time"

	c "github.com/lvxinrong/squid-relay/internal/contract"
)

func (d Dispatch) mode() string {
	if d.Previous != "" {
		return c.ModeResume
	}
	return c.ModeDispatch
}

func (o *operation) send(rev c.Revision, previous c.DispatchID) (any, error) {
	r, t, b, err := o.currentRound(rev.RoundID)
	if err != nil {
		return nil, err
	}
	if b.Pending != "" || b.Worker == "" {
		return nil, busy()
	}
	w, err := get[Worker](o, WorkerKind, b.Worker)
	if err != nil {
		return nil, err
	}
	if w.Status != bound || w.Binding == nil || o.busy[key(*w.Binding)] {
		return nil, busy()
	}
	d := Dispatch{Delivery: c.Delivery{DispatchID: c.DispatchID(rand.Text()), BindingID: w.Binding.BindingID}, Revision: rev, Board: b.BoardID, Worker: w.WorkerID, Status: inspecting, Pending: true, Previous: previous}
	b.Pending = d.DispatchID
	if !d.matches(r, t, b) {
		return nil, conflict()
	}
	o.board(b)
	o.dispatch(d)
	o.after = func() { o.preflight(*w.Binding, d) }
	return d, nil
}

func (o *operation) dispatchAction(id c.DispatchID) (any, error) {
	d, err := get[Dispatch](o, DispatchKind, id)
	if err != nil {
		return nil, err
	}
	if o.req.Method == "dispatch.resume" {
		if d.Status != string(c.Interrupted) {
			return nil, conflict()
		}
		return o.send(d.Revision, id)
	}
	b, err := get[Board](o, BoardKind, d.Board)
	if err != nil {
		return nil, err
	}
	if !d.Pending || b.Pending != id {
		return nil, conflict()
	}
	if o.req.Method == "dispatch.revoke" {
		if d.Status != inspecting && d.Status != offered {
			return nil, conflict()
		}
		d.end("revoked", &b)
		o.board(b)
		o.dispatch(d)
	} else {
		w, err := get[Worker](o, WorkerKind, d.Worker)
		if err != nil {
			return nil, err
		}
		if d.Status == inspecting || w.Binding == nil || o.busy[key(*w.Binding)] {
			return nil, busy()
		}
		if w.Binding.BindingID != d.BindingID {
			return nil, conflict()
		}
		o.after = func() { o.recover(*w.Binding, d) }
	}
	return d, nil
}

func (o *operation) materialReady(rev c.Revision) bool {
	_, err := o.material(rev)
	if err != nil {
		o.backgroundError(err)
	}
	return err == nil
}

type observation struct {
	stage    c.Method
	state    c.SessionState
	offer    c.Offered
	recovery c.Observation
	err      error
}

func (o *operation) preflight(b c.Binding, d Dispatch) {
	o.launch(b, func(ctx context.Context, a TerminalAdapter) func() {
		v := observation{stage: c.Inspect}
		v.err = a.Verify(ctx, nextID(), b)
		if v.err == nil && ctx.Err() == nil {
			v.state, v.err = a.Inspect(ctx, nextID(), b)
		}
		return o.callback(b, d, v)
	})
}
func (o *operation) offer(b c.Binding, d Dispatch) {
	o.launch(b, func(ctx context.Context, a TerminalAdapter) func() {
		v := observation{stage: c.Dispatch}
		target := c.Target{Binding: b, Delivery: d.Delivery}
		if d.Previous == "" {
			v.offer, v.err = a.Dispatch(ctx, nextID(), target)
		} else {
			v.offer, v.err = a.Resume(ctx, nextID(), c.TargetResume{Target: target, Previous: d.Previous})
		}
		return o.callback(b, d, v)
	})
}
func (o *operation) recover(b c.Binding, d Dispatch) {
	// Only the FIFO touches this snapshot. Reports committed during the probe
	// can narrow what its reply is allowed to clear.
	o.recoverable[d.Delivery] = Reasons{
		Offline:    d.has(c.HostOffline),
		Collection: d.has(c.CollectionBlocked),
		Injection:  d.has(c.InjectionBlocked),
	}
	o.launch(b, func(ctx context.Context, a TerminalAdapter) func() {
		v := observation{stage: c.Recover}
		v.err = a.Verify(ctx, nextID(), b)
		if errors.Is(v.err, ErrHostOffline) {
			v.err = nil
			v.recovery = c.Observation{DispatchID: d.DispatchID, Observation: "offline"}
		} else if v.err == nil && ctx.Err() == nil {
			v.recovery, v.err = a.Recover(ctx, nextID(), c.Target{Binding: b, Delivery: d.Delivery})
		}
		return o.callback(b, d, v)
	})
}

func (o *operation) callback(b c.Binding, d Dispatch, v observation) func() {
	return func() {
		if err := o.observe(b, d, v); err != nil {
			o.backgroundError(err)
		}
	}
}

// A failed callback transaction leaves the last durable pending state intact.
// The supervisor may reconnect for reconciliation. Never retry a host send.
func (e *Engine) backgroundError(err error) {
	select {
	case e.failures <- err:
	default:
	}
}
func (e *Engine) Failures() <-chan error { return e.failures }

func (prev *operation) observe(binding c.Binding, sent Dispatch, v observation) error {
	var eligible Reasons
	if v.stage == c.Recover {
		eligible = prev.recoverable[sent.Delivery]
		delete(prev.recoverable, sent.Delivery)
	}
	o, err := prev.begin(prev.Workspace)
	if err != nil {
		return err
	}
	o.epoch = prev.epoch
	d, err := get[Dispatch](o, DispatchKind, sent.DispatchID)
	if err != nil {
		return err
	}
	b, err := get[Board](o, BoardKind, d.Board)
	if err != nil {
		return err
	}
	w, err := get[Worker](o, WorkerKind, d.Worker)
	if err != nil {
		return err
	}
	if w.Binding == nil || *w.Binding != binding || d.Delivery != sent.Delivery {
		return nil
	}
	if !d.Pending || d.DispatchID != b.Pending {
		if w.Status == closing && b.Pending == "" {
			o.checkIdle(w)
		}
		return nil
	}
	switch v.stage {
	case c.Inspect:
		if d.Status != inspecting {
			return nil
		}
		r, t, _, err := o.currentRound(d.RoundID)
		if err != nil {
			return err
		}
		if v.err == nil && (v.state == c.Idle || v.state == c.Busy || v.state == c.Approval) {
			b.Offline = ""
		}
		if v.err != nil || v.state != c.Idle || w.Status != bound || !d.matches(r, t, b) {
			d.end("rejected", &b)
			d.Observation = string(v.state)
			if errors.Is(v.err, ErrHostOffline) {
				d.Observation = "offline"
			}
			if d.Observation == "offline" {
				d.raise(c.HostOffline)
				b.Offline = d.DispatchID
			}
		} else if d.Previous == "" && !o.materialReady(r.Revision) {
			d.end("rejected", &b)
			d.Observation = "material_unavailable"
		} else {
			d.Status = offered
			o.after = func() { o.offer(binding, d) }
		}
	case c.Dispatch:
		// The plugin may have accepted (or even submitted) before this reply.
		if d.Status != offered && d.Status != running {
			return nil
		}
		if v.err == nil && v.offer.DispatchID == d.DispatchID && v.offer.Disposition == c.Received {
			d.Prompt = v.offer.PromptID
			d.ReceivedAt = time.Now().UTC()
		} else if d.Status == offered {
			if v.err == nil && v.offer.DispatchID == d.DispatchID && v.offer.Disposition == c.Rejected {
				d.end("rejected", &b)
			} else {
				d.Observation = "unknown"
				if !d.has(c.HostOffline) {
					o.after = func() { o.recover(binding, d) }
				}
			}
		} else {
			return nil
		}
	case c.Recover:
		if sent.Status != d.Status {
			return nil
		}
		obs := v.recovery.Observation
		if v.err != nil || c.CheckObservation(d.DispatchID, d.mode(), v.recovery) != nil {
			obs = "unknown"
		}
		switch obs {
		case "not_sent":
			if d.Status == offered {
				d.end("rejected", &b)
			} else {
				obs = "unknown"
			}
		case "stopped", "completed":
			// Only a quarantined, no-longer-deliverable execution can be released
			// without Submit. Observations never synthesize a receipt.
			if d.Status == unresolved {
				d.end("settled", &b)
				w.Unresolved = false
				o.saveWorker(w)
			}
		case "received":
			if d.Status == offered && d.ReceivedAt.IsZero() {
				d.ReceivedAt = time.Now().UTC()
			}
		case "offline":
			o.raiseEvent(&d, c.HostOffline)
		case "running":
		default:
			obs = "unknown"
		}
		d.Observation = obs
		if obs == "unknown" {
			d.raise(c.CollectionBlocked)
		} else if obs != "offline" {
			if eligible.Collection {
				d.clear(c.CollectionBlocked)
			}
			if eligible.Offline {
				d.clear(c.HostOffline)
			}
			if obs == "running" && eligible.Injection {
				d.clear(c.InjectionBlocked)
			}
		}
	}
	if w.Status == closing && !d.Pending {
		o.after = func() { o.checkIdle(w) }
	}
	o.board(b)
	o.dispatch(d)
	return o.commit()
}

// A persisted inspecting attempt could never have reached Dispatch. Every
// other live attempt is probed by original ID, never sent again.
func (e *Engine) reconcile() error {
	// Do not start any reverse calls until the entire scan succeeds.
	var actions []func()
	ids, err := e.store.Workspaces(e.link)
	if err != nil {
		return err
	}
	for _, id := range ids {
		o, err := e.begin(id)
		if err != nil {
			return err
		}
		o.epoch = e.epoch
		o.ctx = e.link
		boards, err := list[Board](o, BoardKind, "")
		if err != nil {
			return err
		}
		for _, b := range boards {
			if !e.current(o.epoch) {
				return c.Failure(c.Unavailable)
			}
			if err := e.restoreReminder(id, b.BoardID, o.epoch); err != nil {
				return err
			}
			if b.Pending == "" {
				if b.Worker != "" {
					w, err := get[Worker](o, WorkerKind, b.Worker)
					if err != nil {
						return err
					}
					if w.Status == closing {
						if w.Binding == nil {
							return conflict()
						}
						actions = append(actions, func() { o.checkIdle(w) })
					}
				}
				continue
			}
			d, err := get[Dispatch](o, DispatchKind, b.Pending)
			if err != nil {
				return err
			}
			w, err := get[Worker](o, WorkerKind, d.Worker)
			if err != nil {
				return err
			}
			if w.Binding == nil || w.Binding.BindingID != d.BindingID {
				return conflict()
			}
			if d.Status == inspecting {
				if err := o.observe(*w.Binding, d, observation{stage: c.Inspect, state: c.Unknown}); err != nil {
					return err
				}
			} else if !d.has(c.HostOffline) {
				actions = append(actions, func() { o.recover(*w.Binding, d) })
			}
		}
	}
	for _, action := range actions {
		action()
	}
	return nil
}
