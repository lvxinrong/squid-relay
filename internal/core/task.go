package core

import (
	"crypto/rand"

	c "github.com/lvxinrong/squid-relay/internal/contract"
)

func (o *operation) material(rev c.Revision) (c.Material, error) {
	m, err := get[c.Material](o, MaterialKind, rev.Version)
	if err != nil {
		return m, err
	}
	if m.Revision != rev {
		return m, conflict()
	}
	for _, ref := range m.Attachments {
		if err := o.store.CheckAttachment(o.ctx, o.Workspace, ref); err != nil {
			return m, err
		}
	}
	return m, nil
}
func (o *operation) setDraft(r Round, d c.Draft) Round {
	r.Version = rand.Text()
	r.StateVersion++
	o.Material = &c.Material{Revision: r.Revision, Body: d.Body, Attachments: d.Attachments}
	o.round(r)
	return r
}
func (o *operation) newRound(t *Task, d c.Draft) (Round, error) {
	t.Round = c.RoundID(rand.Text())
	t.Status = draft
	o.task(*t)
	return o.setDraft(Round{Revision: c.Revision{TaskID: t.TaskID, RoundID: t.Round}, Status: draft}, d), nil
}

func (o *operation) update(in c.UpdateTask) (any, error) {
	t, err := get[Task](o, TaskKind, in.TaskID)
	if err != nil {
		return nil, err
	}
	if t.Status != draft {
		return nil, conflict()
	}
	if t.Board != "" {
		b, err := get[Board](o, BoardKind, t.Board)
		if err != nil {
			return nil, err
		}
		if b.Pending != "" {
			return nil, busy()
		}
	}
	r, err := get[Round](o, RoundKind, t.Round)
	if err != nil {
		return nil, err
	}
	return o.setDraft(r, in.Draft), nil
}
func (o *operation) assign(in c.Assignment) (any, error) {
	t, err := get[Task](o, TaskKind, in.TaskID)
	if err != nil {
		return nil, err
	}
	b, err := get[Board](o, BoardKind, in.BoardID)
	if err != nil {
		return nil, err
	}
	if t.Status != draft || t.Board != "" {
		return nil, conflict()
	}
	if b.Assigned != "" || b.Pending != "" || b.Worker == "" {
		return nil, busy()
	}
	w, err := get[Worker](o, WorkerKind, b.Worker)
	if err != nil {
		return nil, err
	}
	if w.Status != bound {
		return nil, busy()
	}
	t.Board = b.BoardID
	b.Assigned = t.TaskID
	o.board(b)
	o.task(t)
	return t, nil
}

func (o *operation) cancelTask(id c.TaskID) (any, error) {
	t, err := get[Task](o, TaskKind, id)
	if err != nil {
		return nil, err
	}
	if t.closed() {
		return nil, conflict()
	}
	if t.Status == pendingReview {
		// Invalidate only the current review snapshot. The receipt and
		// immutable reply version remain available as delivery history.
		r, err := get[Round](o, RoundKind, t.Round)
		if err != nil {
			return nil, err
		}
		if r.TaskID != t.TaskID || r.Status != pendingReview {
			return nil, conflict()
		}
		r.Status = canceled
		r.StateVersion++
		o.round(r)
	}
	if t.Board != "" {
		b, err := get[Board](o, BoardKind, t.Board)
		if err != nil {
			return nil, err
		}
		if b.Pending != "" {
			d, err := get[Dispatch](o, DispatchKind, b.Pending)
			if err != nil {
				return nil, err
			}
			if d.Status == running {
				t.Cancel = true
				o.task(t)
				return t, nil
			}
			if d.Status != unresolved {
				d.end("revoked", &b)
				o.dispatch(d)
			}
		}
		b.Assigned = ""
		o.board(b)
	}
	t.Status = canceled
	o.task(t)
	return t, nil
}

func (o *operation) currentRound(id c.RoundID) (Round, Task, Board, error) {
	r, err := get[Round](o, RoundKind, id)
	if err != nil {
		return r, Task{}, Board{}, err
	}
	t, err := get[Task](o, TaskKind, r.TaskID)
	if err != nil {
		return r, t, Board{}, err
	}
	if t.closed() || t.Round != id || r.Next != "" || t.Board == "" {
		return r, t, Board{}, conflict()
	}
	b, err := get[Board](o, BoardKind, t.Board)
	if err == nil && b.Assigned != t.TaskID {
		err = conflict()
	}
	return r, t, b, err
}

func (o *operation) review(in c.Review) (any, error) {
	r, t, b, err := o.currentRound(in.RoundID)
	if err != nil {
		return nil, err
	}
	if r.Status != pendingReview || t.Status != pendingReview || r.TaskID != in.TaskID || r.ReplyVersion != in.Version || r.StateVersion != in.ExpectedStateVersion {
		return nil, conflict()
	}
	o.save(ReviewKind, string(r.RoundID), string(t.TaskID), in)
	r.Decision = in.Decision
	r.StateVersion++
	if in.Decision == c.Approve {
		r.Status = approved
		t.Status = approved
		b.Assigned = ""
		o.board(b)
		o.task(t)
		o.round(r)
		return r, nil
	}
	r.Status = "reviewed"
	return o.successor(r, t, in.Comment)
}

func (o *operation) successor(old Round, t Task, comment string) (Round, error) {
	m, err := o.material(old.Revision)
	if err != nil {
		return Round{}, err
	}
	if comment != "" {
		m.Body += "\n\n" + comment
	}
	next, err := o.newRound(&t, c.Draft{Body: m.Body, Attachments: m.Attachments})
	old.Next = next.RoundID
	o.round(old)
	return next, err
}

func (o *operation) action(in c.RoundAction) (any, error) {
	r, t, b, err := o.currentRound(in.RoundID)
	if err != nil {
		return nil, err
	}
	r.StateVersion++
	if o.req.Method == "round.redo" {
		if (r.Status != aborted && r.Status != failed) || b.Pending != "" || t.Cancel {
			return nil, conflict()
		}
		o.save(EventKind, rand.Text(), string(r.RoundID), in)
		return o.successor(r, t, "")
	}
	if r.Status != running && r.Status != interrupted {
		return nil, conflict()
	}
	if b.Pending != "" {
		d, err := get[Dispatch](o, DispatchKind, b.Pending)
		if err != nil {
			return nil, err
		}
		if d.DispatchID != r.Accepted || (d.Status != running && d.Status != unresolved) {
			return nil, conflict()
		}
		d.Status = unresolved
		o.dispatch(d)
	}
	r.Reason = in.Reason
	r.Status = aborted
	t.Status = aborted
	if t.Cancel {
		t.Status = canceled
		b.Assigned = ""
		o.board(b)
	}
	o.round(r)
	o.task(t)
	return r, nil
}
