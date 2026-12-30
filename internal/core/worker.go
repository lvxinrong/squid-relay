package core

import (
	"context"

	c "github.com/lvxinrong/squid-relay/internal/contract"
)

func (o *operation) unregister(id c.WorkerID, expected c.BindingID, reason string) (any, error) {
	w, err := get[Worker](o, WorkerKind, id)
	if err != nil {
		return nil, err
	}
	if w.Status == unbound {
		return nil, conflict()
	}
	force := o.req.Method == "user.force"
	if force && (w.Binding == nil || w.Binding.BindingID != expected) {
		return nil, conflict()
	}
	b, err := get[Board](o, BoardKind, w.BoardID)
	if err != nil {
		return nil, err
	}
	if b.Worker != id {
		return nil, conflict()
	}
	if b.Pending != "" {
		d, err := get[Dispatch](o, DispatchKind, b.Pending)
		if err != nil {
			return nil, err
		}
		if d.Status == inspecting || d.Status == offered {
			d.end("revoked", &b)
			o.dispatch(d)
		} else if force {
			w.Unresolved = true
			d.Status = unresolved
			o.dispatch(d)
		}
	}
	if force || w.Binding == nil {
		w.Reason = reason
		w.Status = unbound
		b.Worker = ""
	} else {
		w.Status = closing
		if b.Pending == "" {
			o.after = func() { o.checkIdle(w) }
		}
	}
	o.board(b)
	o.saveWorker(w)
	return w, nil
}

func (o *operation) checkIdle(w Worker) {
	b := *w.Binding
	if o.busy[key(b)] {
		// An unrelated worker.inspect can still be in flight at T17. Once it
		// finishes, recheck the intent before requesting a fresh idle observation.
		o.deferredChecks[key(b)] = func() {
			current, err := get[Worker](o, WorkerKind, w.WorkerID)
			if err != nil {
				o.backgroundError(err)
				return
			}
			if current.Status == closing {
				o.checkIdle(current)
			}
		}
		return
	}
	o.launch(b, func(ctx context.Context, a TerminalAdapter) func() {
		state, err := a.Inspect(ctx, nextID(), b)
		return func() {
			if err != nil || state != c.Idle {
				return
			}
			if err := o.release(w); err != nil {
				o.backgroundError(err)
			}
		}
	})
}
func (prev *operation) release(old Worker) error {
	o, err := prev.begin(prev.Workspace)
	if err != nil {
		return err
	}
	o.epoch = prev.epoch
	w, err := get[Worker](o, WorkerKind, old.WorkerID)
	if err != nil {
		return err
	}
	b, err := get[Board](o, BoardKind, w.BoardID)
	if err != nil {
		return err
	}
	if w.Status != closing || w.Binding == nil || *w.Binding != *old.Binding || b.Worker != w.WorkerID || b.Pending != "" {
		return nil
	}
	w.Status = unbound
	b.Worker = ""
	o.board(b)
	o.saveWorker(w)
	return o.commit()
}
