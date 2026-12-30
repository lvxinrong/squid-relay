package core

import (
	"context"
	"crypto/hmac"
	"crypto/sha256"
	"encoding/hex"
	"encoding/json/jsontext"
	"encoding/json/v2"
	"fmt"
	"os"
	"path/filepath"
	"strings"

	c "github.com/lvxinrong/squid-relay/internal/contract"
)

type forceInput struct {
	Worker  c.WorkerID
	Binding c.BindingID
	Reason  string
}

type operation struct {
	*Engine
	ctx context.Context
	Change
	epoch     uint64
	principal Principal
	req       c.Request
	worker    Worker
	delivery  Dispatch
	after     func()
	affected  c.BoardID
}

func (e *Engine) begin(w c.WorkspaceID) (*operation, error) {
	if w == "" {
		return nil, forbidden()
	}
	ctx := context.Background()
	g, err := e.store.Generation(ctx, w)
	if err != nil {
		return nil, err
	}
	return &operation{Engine: e, ctx: ctx, Change: Change{Workspace: w, Generation: g}}, nil
}
func (o *operation) save(k Kind, id, parent string, v any) {
	// A transition affects a single board. Reminder planning may refine a
	// previously staged board or dispatch (e.g. a timeout at commit time).
	switch x := v.(type) {
	case Task:
		if x.Board != "" {
			o.affected = x.Board
		}
	case Dispatch:
		o.affected = x.Board
	case Board:
		o.affected = x.BoardID
	}
	if k == BoardKind || k == DispatchKind {
		for i, ob := range o.Objects {
			if ob.Kind == k && ob.ID == id {
				o.Objects[i].Value = v
				return
			}
		}
	}
	o.Objects = append(o.Objects, Object{k, id, parent, v})
}
func (o *operation) board(b Board) { o.save(BoardKind, string(b.BoardID), "", b) }
func (o *operation) task(t Task)   { o.save(TaskKind, string(t.TaskID), string(t.Board), t) }
func (o *operation) round(r Round) { o.save(RoundKind, string(r.RoundID), string(r.TaskID), r) }
func (o *operation) dispatch(d Dispatch) {
	o.save(DispatchKind, string(d.DispatchID), string(d.RoundID), d)
}
func (o *operation) saveWorker(w Worker) {
	o.save(WorkerKind, string(w.WorkerID), string(w.BoardID), w)
}
func (o *operation) commit() error {
	var plan reminderPlan
	if o.affected != "" {
		var err error
		plan, err = o.planReminder(o.affected)
		if err != nil {
			return err
		}
	}

	if o.life.Err() != nil || o.epoch != 0 && !o.current(o.epoch) {
		return c.Failure(c.Unavailable)
	}
	if err := o.store.Commit(o.ctx, o.Change); err != nil {
		return err
	}
	if o.affected != "" {
		o.schedule(plan)
	}
	if o.after != nil {
		o.after()
	}
	return nil
}
func get[T any, S ~string](o *operation, k Kind, id S) (T, error) {
	var v T
	if id == "" {
		return v, conflict()
	}
	err := o.store.Get(o.ctx, o.Workspace, k, string(id), &v)
	return v, err
}
func list[T any, S ~string](o *operation, k Kind, parent S) ([]T, error) {
	var v []T
	err := o.store.List(o.ctx, o.Workspace, k, string(parent), &v)
	return v, err
}
func items[T any, S ~string](o *operation, k Kind, parent S) (any, error) {
	v, err := list[T](o, k, parent)
	return struct {
		Items []T `json:"items"`
	}{v}, err
}

// DecodeRequest already validated the exact concrete payload for each method.
func input[T any](o *operation) T {
	var v T
	if err := json.Unmarshal(o.req.Payload, &v); err != nil {
		panic("inconsistent internal payload type")
	}
	return v
}
func (e *Engine) local(ctx context.Context, id c.RequestID, w c.WorkspaceID, m c.Method, v any) error {
	if strings.TrimSpace(string(id)) == "" {
		return invalid()
	}
	b, err := json.Marshal(v)
	if err != nil {
		return err
	}
	_, err = e.request(ctx, Principal{Workspace: w}, c.Request{ID: id, Method: m, Payload: b}, true)
	return err
}

type probe struct {
	binding c.Binding
	state   c.SessionState
	err     error
}
type waiting struct {
	done chan probe
	link context.Context
}

func (o *operation) probe(b c.Binding, inspect bool) (any, error) {
	if o.busy[key(b)] {
		return nil, busy()
	}
	w := waiting{make(chan probe, 1), o.link}
	o.launch(b, func(ctx context.Context, a TerminalAdapter) func() {
		p := probe{binding: b}
		if inspect {
			p.state, p.err = a.Inspect(ctx, nextID(), b)
		} else {
			p.err = a.Verify(ctx, nextID(), b)
		}
		return func() { w.done <- p }
	})
	return w, nil
}

func (e *Engine) request(ctx context.Context, p Principal, r c.Request, local bool) (jsontext.Value, error) {
	var checked *probe
	for {
		result, err := e.do(ctx, func() (any, error) {
			if !local && (!e.current(p.Connection) || p.Caller == 0) {
				return nil, forbidden()
			}
			ws := p.Workspace
			var worker Worker
			if !local {
				var err error
				ws, worker, err = e.resolveWorkspace(p, r)
				if err != nil {
					return nil, err
				}
			}
			o, err := e.begin(ws)
			if err != nil {
				return nil, err
			}
			o.principal, o.req, o.worker, o.epoch = p, r, worker, p.Connection
			return o.execute(checked)
		})
		if err != nil {
			return nil, err
		}
		w, ok := result.(waiting)
		if !ok {
			return result.(jsontext.Value), nil
		}
		select {
		case <-ctx.Done():
			return nil, ctx.Err()
		case <-w.link.Done():
			return nil, c.Failure(c.Unavailable)
		case <-e.life.Done():
			return nil, c.Failure(c.Unavailable)
		case v := <-w.done:
			if v.err != nil {
				return nil, fault(v.err)
			}
			checked = &v
		}
	}
}

func (o *operation) code(id c.WorkerID) string {
	return o.Engine.bindingCode(o.Workspace, id)
}
func (e *Engine) bindingCode(ws c.WorkspaceID, id c.WorkerID) string {
	h := hmac.New(sha256.New, e.cfg.CodeKey)
	fmt.Fprintf(h, "%s\x00%s", ws, id)
	return hex.EncodeToString(h.Sum(nil)[:16])
}

func (o *operation) authorize() (RequestKey, error) {
	p, m := o.principal, o.req.Method
	k := RequestKey{ID: o.req.ID}
	if o.Generation == 0 && m != "user.register" {
		return k, forbidden()
	}
	switch p.Caller {
	case 0:
		k.Caller = "user"
	case c.Manager:
		k.Caller = "manager"
	case c.Plugin, c.Adapter:
		k.Caller = fmt.Sprint(p.Caller)
		if m == c.Bind {
			k.Caller += ":" + string(o.worker.WorkerID)
			return k, nil
		}
		d := input[c.Delivery](o)
		dispatch, err := get[Dispatch](o, DispatchKind, d.DispatchID)
		if err != nil {
			return k, err
		}
		w := o.worker
		if dispatch.Delivery != d || dispatch.Worker != w.WorkerID || dispatch.Board != w.BoardID {
			return k, forbidden()
		}
		if m == c.Submit {
			r := input[c.Receipt](o)
			if p.Turn.Delivery != d || p.Turn.ID != r.TurnID || p.Turn.Outcome != r.Outcome || p.Turn.Mode != dispatch.mode() ||
				(dispatch.Prompt != "" && dispatch.Prompt != p.Turn.PromptID) {
				return k, forbidden()
			}
		}
		if m == c.Accept || m == c.Read {
			if !dispatch.Pending || (dispatch.Status != offered && dispatch.Status != running) {
				return k, forbidden()
			}
			if dispatch.Status == running {
				if _, err := o.accepted(dispatch); err != nil {
					return k, err
				}
			}
		}
		k.Binding = d.BindingID
		o.delivery = dispatch
	default:
		return k, forbidden()
	}
	return k, nil
}

func (o *operation) execute(checked *probe) (any, error) {
	k, err := o.authorize()
	if err != nil {
		return nil, err
	}
	m := o.req.Method
	if isQuery(m) {
		v, err := o.query(checked)
		if err != nil {
			return nil, err
		}
		if _, ok := v.(waiting); ok {
			return v, nil
		}
		raw, err := json.Marshal(v)
		return jsontext.Value(raw), err
	}
	// Preserve large integral state versions. RFC 8785 number normalization
	// would round integers above 2^53.
	canonical := o.req.Payload.Clone()
	if err = canonical.Format(jsontext.ReorderRawObjects(true)); err != nil {
		return nil, invalid()
	}
	digest := fmt.Sprintf("%x", sha256.Sum256(canonical))
	prev, err := o.store.Replay(o.ctx, o.Workspace, k)
	if err != nil {
		return nil, err
	}
	if prev != nil {
		if prev.Method != m || prev.Digest != digest {
			if m == c.Submit && o.delivery.hasReceipt() {
				return o.rejectReceipt(input[c.Receipt](o))
			}
			return nil, conflict()
		}
		if m == "worker.register" {
			reg, err := c.DecodeObject[Worker](prev.Result)
			if err != nil {
				return nil, err
			}
			current, err := get[Worker](o, WorkerKind, reg.WorkerID)
			if err != nil {
				return nil, err
			}
			if current.Status != "pending" {
				return nil, conflict()
			}
			return o.registration(reg)
		}
		return prev.Result, nil
	}
	v, err := o.mutate(checked)
	if err != nil {
		return nil, err
	}
	if _, ok := v.(waiting); ok {
		return v, nil
	}
	raw, err := json.Marshal(v)
	if err != nil {
		return nil, err
	}
	o.Request = &Record{k, m, digest, raw}
	if err = o.commit(); err != nil {
		return nil, err
	}
	if m == "worker.register" {
		return o.registration(v.(Worker))
	}
	return jsontext.Value(raw), nil
}

func (o *operation) registration(w Worker) (jsontext.Value, error) {
	b, err := json.Marshal(RegistrationResult{w, o.code(w.WorkerID)})
	return b, err
}

// Resolve projects at ingress before computing a request digest. Never change a
// saved binding to follow a directory alias that has since been redirected.
func canonicalProject(project string) (string, error) {
	if !filepath.IsAbs(project) {
		return "", invalid()
	}
	path, err := filepath.EvalSymlinks(project)
	if err != nil {
		return "", invalid()
	}
	info, err := os.Stat(path)
	if err != nil || !info.IsDir() {
		return "", invalid()
	}
	return filepath.Clean(path), nil
}

func normalizeProjects(p *Principal, r *c.Request) error {
	switch p.Caller {
	case c.Manager:
		if p.Workspace == "" || p.Session != (c.Session{}) || p.Turn != (Turn{}) {
			return forbidden()
		}
		if r.Method == "worker.register" {
			reg, err := c.DecodeObject[c.Registration](r.Payload)
			if err != nil {
				return err
			}
			if reg.Project, err = canonicalProject(reg.Project); err != nil {
				return err
			}
			r.Payload, err = json.Marshal(reg)
			return err
		}
	case c.Plugin, c.Adapter:
		if p.Workspace != "" || r.Method != c.Submit && p.Turn != (Turn{}) {
			return forbidden()
		}
		if r.Method == c.Submit {
			if err := c.CheckTurnEvidence(p.Turn); err != nil {
				return err
			}
		}
		s := &p.Session
		if s.Terminal == "" || s.Host == "" || s.SessionID == "" || s.Project == "" {
			return invalid()
		}
		project, err := canonicalProject(s.Project)
		if err != nil {
			return forbidden()
		}
		s.Project = project
		if r.Method == c.Bind {
			in, err := c.DecodeObject[c.BindInput](r.Payload)
			if err != nil {
				return err
			}
			in.Session.Project, err = canonicalProject(in.Session.Project)
			if err != nil || in.Session != *s {
				return forbidden()
			}
			r.Payload, err = json.Marshal(in)
			return err
		}
	default:
		return forbidden()
	}
	return nil
}

// Called inside each FIFO pass, including after asynchronous Verify. A
// worker's ingress never supplies a workspace. Fail closed on ambiguity.
func (e *Engine) resolveWorkspace(p Principal, r c.Request) (c.WorkspaceID, Worker, error) {
	if p.Caller == c.Manager {
		return p.Workspace, Worker{}, nil
	}
	var code string
	var delivery c.Delivery
	if r.Method == c.Bind {
		in, err := c.DecodeObject[c.BindInput](r.Payload)
		if err != nil {
			return "", Worker{}, err
		}
		code = in.Code
	} else if err := json.Unmarshal(r.Payload, &delivery); err != nil {
		return "", Worker{}, invalid()
	}
	ids, err := e.store.Workspaces(e.link)
	if err != nil {
		return "", Worker{}, err
	}
	var ws c.WorkspaceID
	var found Worker
	for _, id := range ids {
		var workers []Worker
		if err = e.store.List(e.link, id, WorkerKind, "", &workers); err != nil {
			return "", Worker{}, err
		}
		for _, w := range workers {
			if w.Terminal != p.Session.Terminal || w.Project != p.Session.Project {
				continue
			}
			if r.Method == c.Bind {
				if !hmac.Equal([]byte(code), []byte(e.bindingCode(id, w.WorkerID))) {
					continue
				}
				pending := w.Status == "pending" && w.Binding == nil
				replay := w.Status == bound && w.Binding != nil && w.Binding.Session == p.Session
				if !pending && !replay {
					continue
				}
			} else if (w.Status != bound && w.Status != closing) || w.Binding == nil || w.Binding.Session != p.Session || w.Binding.BindingID != delivery.BindingID {
				continue
			}
			if ws != "" {
				return "", Worker{}, forbidden()
			}
			ws, found = id, w
		}
	}
	if ws == "" {
		return "", Worker{}, forbidden()
	}
	return ws, found, nil
}
