package core

import (
	"crypto/rand"
	"strings"
	"time"

	c "github.com/lvxinrong/squid-relay/internal/contract"
)

func isQuery(m c.Method) bool {
	switch m {
	case c.Read, "workspace.get", "workspace.overview", "board.list", "board.get", "worker.list", "worker.get", "worker.inspect", "task.list", "task.get", "round.list", "round.get", "dispatch.list", "dispatch.get":
		return true
	}
	return false
}
func (o *operation) query(checked *probe) (any, error) {
	switch o.req.Method {
	case c.Read:
		in := input[c.ReadInput](o)
		if o.delivery.Status != running || o.delivery.Revision != in.Revision || o.delivery.Previous != "" {
			return nil, forbidden()
		}
		return o.material(in.Revision)
	case "workspace.get":
		return get[Workspace](o, WorkspaceKind, o.Workspace)
	case "workspace.overview":
		return o.overview()
	case "board.list":
		return items[Board](o, BoardKind, "")
	case "board.get":
		return get[Board](o, BoardKind, input[c.BoardRef](o).BoardID)
	case "worker.list":
		return items[Worker](o, WorkerKind, "")
	case "worker.get":
		return get[Worker](o, WorkerKind, input[c.WorkerRef](o).WorkerID)
	case "worker.inspect":
		w, err := get[Worker](o, WorkerKind, input[c.WorkerRef](o).WorkerID)
		if err != nil {
			return nil, err
		}
		if w.Binding == nil || w.Status == unbound {
			return nil, conflict()
		}
		if checked == nil {
			return o.probe(*w.Binding, true)
		}
		if checked.binding != *w.Binding {
			return nil, conflict()
		}
		return c.Inspection{State: checked.state}, nil
	case "task.list":
		return items[Task](o, TaskKind, "")
	case "task.get":
		return get[Task](o, TaskKind, input[c.TaskRef](o).TaskID)
	case "round.list":
		id := input[c.TaskRef](o).TaskID
		if _, err := get[Task](o, TaskKind, id); err != nil {
			return nil, err
		}
		return items[Round](o, RoundKind, id)
	case "round.get":
		return o.roundView(input[c.RoundRef](o).RoundID)
	case "dispatch.list":
		id := input[c.RoundRef](o).RoundID
		if _, err := get[Round](o, RoundKind, id); err != nil {
			return nil, err
		}
		return items[Dispatch](o, DispatchKind, id)
	case "dispatch.get":
		d, err := get[Dispatch](o, DispatchKind, input[c.DispatchRef](o).DispatchID)
		if err != nil {
			return nil, err
		}
		if d.hasReceipt() {
			receipt, err := get[c.Receipt](o, ReceiptKind, d.DispatchID)
			if err != nil {
				return nil, err
			}
			d.Receipt = &receipt
		}
		return d, nil
	}
	return nil, forbidden()
}
func (o *operation) overview() (Overview, error) {
	boards, err := list[Board](o, BoardKind, "")
	v := Overview{Boards: boards}
	if err != nil {
		return v, err
	}
	for _, b := range boards {
		if b.Current != "" {
			t, err := get[Task](o, TaskKind, b.Current)
			if err != nil {
				return v, err
			}
			if t.Status == pendingReview {
				v.Reviews = append(v.Reviews, t.Round)
			}
		}
		if b.Pending != "" {
			d, err := get[Dispatch](o, DispatchKind, b.Pending)
			if err != nil {
				return v, err
			}
			if d.Alert != "" || d.Status == unresolved || (d.Status == offered && !d.ReceivedAt.IsZero() && o.cfg.AcceptTimeout > 0 && time.Since(d.ReceivedAt) >= o.cfg.AcceptTimeout) {
				v.Alerts = append(v.Alerts, d.DispatchID)
			}
		}
	}
	return v, nil
}
func (o *operation) roundView(id c.RoundID) (RoundView, error) {
	r, err := get[Round](o, RoundKind, id)
	v := RoundView{Round: r}
	if err != nil {
		return v, err
	}
	if v.Material, err = o.material(r.Revision); err != nil {
		return v, err
	}
	if r.ReplyVersion != "" {
		receipt, err := get[c.Receipt](o, ReceiptKind, r.ReplyVersion)
		if err != nil {
			return v, err
		}
		v.Receipt = &receipt
	}
	if r.Decision != "" {
		review, err := get[c.Review](o, ReviewKind, id)
		if err != nil {
			return v, err
		}
		v.Review = &review
	}
	return v, nil
}
func (o *operation) mutate(checked *probe) (any, error) {
	switch o.req.Method {
	case "user.register":
		w := input[Workspace](o)
		if o.Generation != 0 {
			return nil, conflict()
		}
		if strings.TrimSpace(w.Project) == "" {
			return nil, invalid()
		}
		o.save(WorkspaceKind, string(w.ID), "", w)
		return w, nil
	case "user.force":
		p := input[forceInput](o)
		if strings.TrimSpace(p.Reason) == "" || p.Worker == "" || strings.TrimSpace(string(p.Binding)) == "" {
			return nil, invalid()
		}
		return o.unregister(p.Worker, p.Binding, p.Reason)
	case "board.create":
		b := Board{BoardRef: c.BoardRef{BoardID: c.BoardID(rand.Text())}, BoardSpec: input[c.BoardSpec](o)}
		o.board(b)
		return b, nil
	case "board.update":
		in := input[c.UpdateBoard](o)
		b, err := get[Board](o, BoardKind, in.BoardID)
		if err != nil {
			return nil, err
		}
		b.BoardSpec = in.BoardSpec
		o.board(b)
		return b, nil
	case "worker.register":
		in := input[c.Registration](o)
		b, err := get[Board](o, BoardKind, in.BoardID)
		if err != nil {
			return nil, err
		}
		if b.Worker != "" || b.Pending != "" {
			return nil, busy()
		}
		w := Worker{WorkerRef: c.WorkerRef{WorkerID: c.WorkerID(rand.Text())}, Registration: in, Status: "pending"}
		b.Worker = w.WorkerID
		o.board(b)
		o.saveWorker(w)
		return w, nil
	case "worker.unregister":
		return o.unregister(input[c.WorkerRef](o).WorkerID, "", "")
	case c.Bind:
		w := o.worker
		if w.Status != "pending" {
			return nil, forbidden()
		}
		if checked == nil {
			return o.probe(c.Binding{BindingID: c.BindingID(rand.Text()), Session: o.principal.Session}, false)
		}
		w.Binding = &checked.binding
		w.Status = bound
		o.saveWorker(w)
		return w.Binding, nil
	case "task.create":
		t := Task{TaskRef: c.TaskRef{TaskID: c.TaskID(rand.Text())}}
		return o.newRound(&t, input[c.Draft](o))
	case "task.update":
		return o.update(input[c.UpdateTask](o))
	case "task.assign":
		return o.assign(input[c.Assignment](o))
	case "task.cancel":
		return o.cancelTask(input[c.TaskRef](o).TaskID)
	case "round.review":
		return o.review(input[c.Review](o))
	case "round.redo", "round.abort":
		return o.action(input[c.RoundAction](o))
	case "dispatch.send":
		return o.send(input[c.Revision](o), "")
	case "dispatch.resume", "dispatch.revoke", "dispatch.recover":
		return o.dispatchAction(input[c.DispatchRef](o).DispatchID)
	case c.Accept:
		return o.accept(o.delivery)
	case c.Submit:
		return o.submit(input[c.Receipt](o))
	case c.Report:
		return o.report(input[c.Event](o))
	}
	return nil, forbidden()
}
