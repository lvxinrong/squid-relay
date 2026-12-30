package core

import (
	"crypto/rand"
	"crypto/sha256"
	"fmt"
	"strings"

	c "github.com/lvxinrong/squid-relay/internal/contract"
)

func (o *operation) accepted(d Dispatch) (c.Accepted, error) {
	a := c.Accepted{Delivery: d.Delivery, Resume: d.Previous != ""}
	r, err := get[Round](o, RoundKind, d.RoundID)
	if err != nil {
		return a, err
	}
	if r.Status != running || r.Accepted != d.DispatchID || r.Binding != d.BindingID || r.Revision != d.Revision {
		return a, forbidden()
	}
	if !a.Resume {
		m, err := o.material(d.Revision)
		if err != nil {
			return a, err
		}
		a.Material = &m
	}
	return a, nil
}

func (d Dispatch) matches(r Round, t Task, b Board) bool {
	if !d.Pending || b.Pending != d.DispatchID || b.Worker != d.Worker || r.Revision != d.Revision || t.Cancel {
		return false
	}
	if d.Previous == "" {
		return r.Status == draft && t.Status == draft
	}
	return r.Status == interrupted && r.Accepted == d.Previous && d.BindingID == r.Binding
}

// T06 is the only place that switches the visible board. A replay may
// retrieve the same snapshot, but is never a second execution permit.
func (o *operation) accept(d Dispatch) (any, error) {
	if d.Status == running {
		return o.accepted(d)
	}
	r, t, b, err := o.currentRound(d.RoundID)
	if err != nil {
		return nil, err
	}
	if d.Status != offered || o.worker.Status != bound || !d.matches(r, t, b) {
		return nil, conflict()
	}
	a := c.Accepted{Delivery: d.Delivery, Resume: d.Previous != ""}
	if !a.Resume {
		m, err := o.material(d.Revision)
		if err != nil {
			return nil, err
		}
		a.Material = &m
		if b.Current != "" && b.Current != t.TaskID {
			old, err := get[Task](o, TaskKind, b.Current)
			if err != nil {
				return nil, err
			}
			if !old.closed() {
				return nil, conflict()
			}
			old.Archived = true
			o.task(old)
		}
		b.Current, b.Round = t.TaskID, r.RoundID
		o.board(b)
	}
	d.Status = running
	d.clear(acceptTimeout, c.AcceptBlocked)
	r.Status = running
	r.StateVersion++
	r.Accepted = d.DispatchID
	r.Binding = d.BindingID
	r.ReplyVersion = ""
	t.Status = running
	o.task(t)
	o.round(r)
	o.dispatch(d)
	return a, nil
}

// Report and Recover can discover the same outage in either order. Record
// its onset in the same transaction as the new active reason.
func (o *operation) raiseEvent(d *Dispatch, kind c.EventKind) bool {
	if d.has(kind) {
		return false
	}
	d.raise(kind)
	o.save(EventKind, rand.Text(), string(d.DispatchID), c.Event{Delivery: d.Delivery, Kind: kind})
	return true
}

func (o *operation) report(event c.Event) (any, error) {
	d := o.delivery
	if !d.Pending || d.Status == inspecting {
		return nil, conflict()
	}
	// The hook cannot tell whether Accept committed before its response was lost.
	if event.Kind == c.AcceptBlocked && d.Status == running {
		event.Kind = c.InjectionBlocked
	}
	if (event.Kind == c.AcceptBlocked && d.Status != offered) || (event.Kind == c.InjectionBlocked && d.Status != running) {
		return nil, conflict()
	}
	if o.raiseEvent(&d, event.Kind) {
		o.dispatch(d)
	}
	// A fresh report can reaffirm an active reason without adding an event.
	// Replays bypass this handler and failed commits never run after.
	if eligible, ok := o.recoverable[d.Delivery]; ok {
		*eligible.flag(event.Kind) = false
		o.after = func() { o.recoverable[d.Delivery] = eligible }
	}
	return struct{}{}, nil
}

func (d Dispatch) hasReceipt() bool {
	return d.Status == string(c.Replied) || d.Status == string(c.Interrupted) || d.Status == string(c.ExecutionError)
}

// Repeated late/conflicting evidence maps to an immutable audit row. A
// collision rolls back the generation change. Never acknowledge it as Submit.
func (o *operation) rejectReceipt(in c.Receipt) (any, error) {
	raw := o.req.Payload.Clone()
	if err := raw.Canonicalize(); err != nil {
		return nil, invalid()
	}
	o.save(EventKind, fmt.Sprintf("conflict-%x", sha256.Sum256(raw)), string(in.DispatchID), in)
	if err := o.commit(); err != nil {
		return nil, err
	}
	return nil, conflict()
}

func (o *operation) submit(in c.Receipt) (any, error) {
	d := o.delivery
	if strings.TrimSpace(in.TurnID) == "" || (in.Outcome == c.Replied && strings.TrimSpace(in.Answer) == "") ||
		(in.Outcome != c.Replied && (strings.TrimSpace(in.Evidence) == "" || in.Answer != "")) {
		return nil, invalid()
	}
	if !d.Pending {
		if !d.hasReceipt() {
			return nil, conflict()
		}
		prev, err := get[c.Receipt](o, ReceiptKind, d.DispatchID)
		if err != nil {
			return nil, err
		}
		if prev != in {
			return o.rejectReceipt(in)
		}
		return struct{}{}, nil
	}
	if d.Status == unresolved {
		return o.rejectReceipt(in)
	}
	if d.Status != running {
		return nil, conflict()
	}
	r, t, b, err := o.currentRound(d.RoundID)
	if err != nil {
		return nil, err
	}
	if b.Pending != d.DispatchID || r.Accepted != d.DispatchID || r.Status != running || r.Binding != d.BindingID {
		return nil, conflict()
	}
	o.save(ReceiptKind, string(d.DispatchID), string(r.RoundID), in)
	// The collector can win the race against Offered. Preserve its independent
	// prompt evidence so a replay cannot substitute a different prompt.
	if d.Prompt == "" {
		d.Prompt = o.principal.Turn.PromptID
	}
	d.end(string(in.Outcome), &b)
	r.StateVersion++
	r.ReplyVersion = string(d.DispatchID)
	switch in.Outcome {
	case c.Replied:
		r.Status = pendingReview
		if t.Cancel {
			// Collection and cancellation commit as one transition.
			r.Status = canceled
		}
	case c.ExecutionError:
		r.Status = failed
	case c.Interrupted:
		r.Status = interrupted
	}
	t.Status = r.Status
	if t.Cancel {
		t.Status = canceled
		b.Assigned = ""
	}
	o.dispatch(d)
	o.round(r)
	o.task(t)
	o.board(b)
	if o.worker.Status == closing {
		o.after = func() { o.checkIdle(o.worker) }
	}
	return struct{}{}, nil
}
