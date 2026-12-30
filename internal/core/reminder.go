package core

import (
	"context"
	"crypto/rand"
	"time"

	c "github.com/lvxinrong/squid-relay/internal/contract"
)

// Notifier is a stateless display port. It must honor context cancellation.
type Notifier interface {
	Notify(context.Context, c.WorkspaceID, c.WorkerID) error
}

// Reminder is stored on the board in the same transaction as the facts.
// A new ID fences a late success even if the same worker is affected again.
type Reminder struct {
	ID       string     `json:"id"`
	Worker   c.WorkerID `json:"worker_id"`
	Notified bool       `json:"notified"`
}

const acceptTimeout c.EventKind = "accept_timeout"

// Reasons retains overlapping facts. Alert remains the single latest reason
// for older clients and for dispatches persisted before RL-107.
type Reasons struct {
	Timeout    bool `json:"accept_timeout,omitempty"`
	Accept     bool `json:"accept_blocked,omitempty"`
	Injection  bool `json:"injection_blocked,omitempty"`
	Approval   bool `json:"awaiting_approval,omitempty"`
	Offline    bool `json:"host_offline,omitempty"`
	Collection bool `json:"collection_blocked,omitempty"`
}

func (r *Reasons) flag(k c.EventKind) *bool {
	switch k {
	case acceptTimeout:
		return &r.Timeout
	case c.AcceptBlocked:
		return &r.Accept
	case c.InjectionBlocked:
		return &r.Injection
	case c.AwaitingApproval:
		return &r.Approval
	case c.HostOffline:
		return &r.Offline
	case c.CollectionBlocked:
		return &r.Collection
	}
	return nil
}
func (d Dispatch) has(k c.EventKind) bool {
	f := d.Reasons.flag(k)
	return d.Alert == k || f != nil && *f
}
func (d *Dispatch) raise(k c.EventKind) {
	if f := d.Reasons.flag(d.Alert); f != nil {
		*f = true
	}
	*d.Reasons.flag(k) = true
	d.Alert = k
}
func (d *Dispatch) clear(kinds ...c.EventKind) {
	for _, k := range kinds {
		*d.Reasons.flag(k) = false
		if d.Alert == k {
			d.Alert = ""
		}
	}
	if d.Alert == "" {
		for _, k := range []c.EventKind{c.HostOffline, c.CollectionBlocked, c.AwaitingApproval, c.InjectionBlocked, c.AcceptBlocked, acceptTimeout} {
			if d.has(k) {
				d.Alert = k
				break
			}
		}
	}
}

type boardKey struct {
	ws    c.WorkspaceID
	board c.BoardID
}
type reminderPlan struct {
	key      boardKey
	notice   Reminder
	deadline time.Time
}
type reminders struct {
	timers  map[boardKey]*time.Timer
	pending map[boardKey]Reminder
	retry   map[boardKey]*time.Timer
	wake    chan struct{}
	stopped chan struct{}
}

func staged[T any, S ~string](o *operation, k Kind, id S) (T, error) {
	// Reminder planning reads the post-transition facts before their atomic write.
	for i := len(o.Objects) - 1; i >= 0; i-- {
		ob := o.Objects[i]
		if ob.Kind == k && ob.ID == string(id) {
			return ob.Value.(T), nil
		}
	}
	return get[T](o, k, id)
}

// Include an unhandled terminal even after Pending is cleared. An attempted
// resume does not resolve an interruption until the new dispatch is accepted.
func (o *operation) alerts(b Board) ([]Dispatch, Dispatch, error) {
	var active []Dispatch
	var pending Dispatch
	if b.Pending != "" {
		d, err := staged[Dispatch](o, DispatchKind, b.Pending)
		if err != nil {
			return nil, pending, err
		}
		pending = d
		if d.Alert != "" || d.Status == unresolved {
			active = append(active, d)
		}
	}
	if b.Offline != "" {
		d, err := staged[Dispatch](o, DispatchKind, b.Offline)
		if err != nil {
			return nil, pending, err
		}
		active = append(active, d)
	}
	if b.Current != "" {
		t, err := staged[Task](o, TaskKind, b.Current)
		if err != nil {
			return nil, pending, err
		}
		if t.Status == interrupted || t.Status == failed {
			r, err := staged[Round](o, RoundKind, t.Round)
			if err != nil {
				return nil, pending, err
			}
			d, err := staged[Dispatch](o, DispatchKind, r.Accepted)
			if err != nil {
				return nil, pending, err
			}
			active = append(active, d)
		}
	}
	return active, pending, nil
}

func (o *operation) planReminder(id c.BoardID) (reminderPlan, error) {
	plan := reminderPlan{key: boardKey{o.Workspace, id}}
	b, err := staged[Board](o, BoardKind, id)
	if err != nil {
		return plan, err
	}
	previous := b.Reminder
	if b.Offline != "" && (b.Assigned == "" || b.Worker == "") {
		b.Offline = ""
		o.board(b)
	}
	alerts, d, err := o.alerts(b)
	if err != nil {
		return plan, err
	}
	if d.Status == offered && !d.ReceivedAt.IsZero() && o.cfg.AcceptTimeout > 0 && !d.has(acceptTimeout) {
		deadline := d.ReceivedAt.Add(o.cfg.AcceptTimeout)
		if time.Now().Before(deadline) {
			plan.deadline = deadline
		} else {
			d.raise(acceptTimeout)
			o.dispatch(d)
			alerts = append(alerts, d)
		}
	}
	if len(alerts) != 0 {
		worker := alerts[0].Worker
		plan.notice = previous
		if previous.ID == "" || previous.Worker != worker {
			plan.notice = Reminder{ID: rand.Text(), Worker: worker}
		}
	}
	if previous != plan.notice {
		b.Reminder = plan.notice
		o.board(b)
	}
	return plan, nil
}

// Recompute from committed facts on attach and on timer wakeup. Timers
// belong to the parent, not to the lifetime of an IPC connection.
func (e *Engine) restoreReminder(ws c.WorkspaceID, id c.BoardID, epoch uint64) error {
	o, err := e.begin(ws)
	if err != nil {
		return err
	}
	o.epoch = epoch
	plan, err := o.planReminder(id)
	if err != nil {
		return err
	}
	if len(o.Objects) > 0 {
		return o.commit()
	}
	e.schedule(plan)
	return nil
}

func (e *Engine) startReminders() {
	e.timers = make(map[boardKey]*time.Timer)
	e.pending = make(map[boardKey]Reminder)
	e.retry = make(map[boardKey]*time.Timer)
	if e.cfg.Notifier == nil {
		return
	}
	e.wake = make(chan struct{}, 1)
	e.stopped = make(chan struct{})
	go e.display()
}
func (e *Engine) stopReminders() {
	for _, t := range e.timers {
		t.Stop()
	}
	for _, t := range e.retry {
		t.Stop()
	}
	if e.stopped != nil {
		<-e.stopped
	}
}

// Wakeups may be coalesced. Only the FIFO consumer touches the maps.
func (e *Engine) signal() {
	select {
	case e.wake <- struct{}{}:
	default:
	}
}
func (e *Engine) schedule(p reminderPlan) {
	k := p.key
	if t := e.timers[k]; t != nil {
		t.Stop()
		delete(e.timers, k)
	}
	if !p.deadline.IsZero() {
		e.arm(k, time.Until(p.deadline))
	}
	if e.cfg.Notifier == nil {
		return
	}
	if e.pending[k].ID != p.notice.ID || p.notice.Notified {
		if t := e.retry[k]; t != nil {
			t.Stop()
			delete(e.retry, k)
		}
		delete(e.pending, k)
	}
	if p.notice.ID != "" && !p.notice.Notified {
		e.pending[k] = p.notice
		e.signal()
	}
}
func (e *Engine) arm(k boardKey, delay time.Duration) {
	e.timers[k] = time.AfterFunc(delay, func() {
		_ = e.enqueue(e.life, func() {
			if e.life.Err() != nil {
				return
			}
			if err := e.restoreReminder(k.ws, k.board, 0); err != nil {
				e.backgroundError(err)
				e.arm(k, time.Second)
			}
		})
	})
}

// A single sender asks the consumer for the next still-live episode. It
// cannot hold the FIFO or a transaction while waiting for the desktop.
func (e *Engine) display() {
	defer close(e.stopped)
	for {
		select {
		case <-e.life.Done():
			return
		case <-e.wake:
		}
		for {
			v, err := e.do(e.life, func() (any, error) {
				for k, n := range e.pending {
					if e.retry[k] == nil {
						return reminderPlan{key: k, notice: n}, nil
					}
				}
				return nil, nil
			})
			if err != nil {
				return
			}
			if v == nil {
				break
			}
			p := v.(reminderPlan)
			if e.life.Err() != nil {
				return
			}
			delivered := e.cfg.Notifier.Notify(e.life, p.key.ws, p.notice.Worker) == nil
			if err = e.enqueue(e.life, func() { e.complete(p, delivered) }); err != nil {
				return
			}
		}
	}
}

func (e *Engine) complete(p reminderPlan, delivered bool) {
	k := p.key
	if e.life.Err() != nil || e.pending[k] != p.notice {
		return
	}
	if delivered {
		if err := e.markNotified(p); err == nil {
			return
		} else {
			e.backgroundError(err)
		}
	}
	// A failure only retries display, never a host operation. Other workers
	// can proceed while this episode is waiting.
	e.retry[k] = time.AfterFunc(time.Second, func() {
		_ = e.enqueue(e.life, func() {
			if e.pending[k] == p.notice {
				delete(e.retry, k)
				e.signal()
			}
		})
	})
}
func (e *Engine) markNotified(p reminderPlan) error {
	o, err := e.begin(p.key.ws)
	if err != nil {
		return err
	}
	b, err := get[Board](o, BoardKind, p.key.board)
	if err != nil {
		return err
	}
	if b.Reminder != p.notice {
		return conflict()
	}
	b.Reminder.Notified = true
	o.board(b)
	return o.commit()
}
