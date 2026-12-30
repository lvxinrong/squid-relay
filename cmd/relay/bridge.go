package main

import (
	"context"
	"encoding/json/jsontext"
	"errors"
	"time"

	"github.com/lvxinrong/squid-relay/internal/adapter/kimi"
	c "github.com/lvxinrong/squid-relay/internal/contract"
	"github.com/lvxinrong/squid-relay/internal/core"
	"github.com/lvxinrong/squid-relay/internal/ipc"
	"github.com/lvxinrong/squid-relay/internal/supervisor"
)

// Supervisor supplies the generation. Never resolve a proxy through Parent's
// current connection: an old asynchronous send must die with its own link.
type engineLink interface {
	Attach(context.Context, uint64, core.TerminalAdapter) error
	Detach(context.Context, uint64) error
	Handle(context.Context, core.Principal, []byte) (jsontext.Value, error)
}

func wireParent(cfg *supervisor.ParentConfig, e engineLink) {
	cfg.OnConnected = func(link context.Context, epoch uint64, conn *ipc.Conn) error {
		if conn == nil {
			return c.Failure(c.InvalidRequest)
		}
		return e.Attach(link, epoch, &terminalProxy{link: link, conn: conn})
	}
	cfg.OnDisconnected = func(epoch uint64) error {
		ctx, cancel := context.WithTimeout(context.Background(), 10*time.Second)
		defer cancel()
		return e.Detach(ctx, epoch)
	}
	cfg.Handler = func(ctx context.Context, epoch uint64, caller c.Caller, meta ipc.RequestMeta, q c.Request) ([]byte, error) {
		if epoch == 0 || caller == c.Core || !caller.Allows(q.Method) {
			return nil, c.Failure(c.Forbidden)
		}
		raw, err := c.EncodeRequest(q.ID, q.Method, q.Payload)
		if err != nil {
			return nil, err
		}
		p := core.Principal{Connection: epoch, Caller: caller, Workspace: meta.Workspace, Session: meta.Session, Turn: core.Turn(meta.Turn)}
		v, err := e.Handle(ctx, p, raw)
		if err != nil {
			return nil, err
		}
		return c.EncodeResult(q.ID, v)
	}
}

type terminalProxy struct {
	link context.Context
	conn *ipc.Conn
}

func terminalCall[T any](ctx context.Context, p *terminalProxy, id c.RequestID, m c.Method, in any) (T, error) {
	var zero T
	ctx, cancel := context.WithTimeout(ctx, 30*time.Second)
	defer cancel()
	if p.link.Err() != nil {
		return zero, c.Failure(c.Unavailable)
	}
	stop := context.AfterFunc(p.link, cancel)
	defer stop()
	raw, err := p.conn.Request(ctx, c.Core, id, m, in)
	if err != nil {
		return zero, err
	}
	v, err := c.DecodeObject[T](raw)
	if err != nil {
		return zero, c.Failure(c.OutcomeUnknown)
	}
	return v, nil
}

func (p *terminalProxy) Verify(ctx context.Context, id c.RequestID, b c.Binding) error {
	v, err := terminalCall[c.Verification](ctx, p, id, c.Verify, b)
	if err != nil {
		return err
	}
	if v.Offline {
		return core.ErrHostOffline
	}
	return nil
}

func (p *terminalProxy) Inspect(ctx context.Context, id c.RequestID, b c.Binding) (c.SessionState, error) {
	v, err := terminalCall[c.Inspection](ctx, p, id, c.Inspect, b)
	if err != nil {
		return c.Unknown, err
	}
	switch v.State {
	case c.Idle, c.Busy, c.Approval, c.Offline, c.Missing, c.Unknown:
		return v.State, nil
	default:
		return c.Unknown, c.Failure(c.OutcomeUnknown)
	}
}

func (p *terminalProxy) offer(ctx context.Context, id c.RequestID, m c.Method, in any, want c.DispatchID) (c.Offered, error) {
	v, err := terminalCall[c.Offered](ctx, p, id, m, in)
	if err != nil {
		return c.Offered{}, err
	}
	if v.DispatchID != want || (v.Disposition != c.Received && v.Disposition != c.Rejected && v.Disposition != c.Uncertain) {
		return c.Offered{}, c.Failure(c.OutcomeUnknown)
	}
	return v, nil
}

func (p *terminalProxy) Dispatch(ctx context.Context, id c.RequestID, d c.Delivery) (c.Offered, error) {
	return p.offer(ctx, id, c.Dispatch, d, d.DispatchID)
}

func (p *terminalProxy) Resume(ctx context.Context, id c.RequestID, r c.ResumeInput) (c.Offered, error) {
	return p.offer(ctx, id, c.Resume, r, r.DispatchID)
}

func (p *terminalProxy) Recover(ctx context.Context, id c.RequestID, d c.Delivery) (c.Observation, error) {
	v, err := terminalCall[c.Observation](ctx, p, id, c.Recover, d)
	if err != nil {
		return c.Observation{}, err
	}
	// Only Core knows Previous and can check the expected mode.
	if v.DispatchID != d.DispatchID {
		return c.Observation{}, c.Failure(c.Conflict)
	}
	return v, nil
}

// Incoming commands have already passed contract.DecodeRequest and metadata checks.
func terminalHandler(a core.TerminalAdapter) ipc.Handler {
	return func(ctx context.Context, caller c.Caller, q c.Request) ([]byte, error) {
		if caller != c.Core {
			return nil, c.Failure(c.Forbidden)
		}
		var out any
		var err error
		switch q.Method {
		case c.Verify, c.Inspect:
			b, e := c.DecodeObject[c.Binding](q.Payload)
			if e != nil {
				return nil, e
			}
			if b.Session.Terminal != kimi.TerminalType {
				return nil, c.Failure(c.Forbidden)
			}
			if q.Method == c.Verify {
				err = a.Verify(ctx, q.ID, b)
				if errors.Is(err, kimi.ErrOffline) && ctx.Err() == nil {
					return c.EncodeResult(q.ID, c.Verification{Offline: true})
				}
				out = c.Verification{}
			} else {
				var state c.SessionState
				state, err = a.Inspect(ctx, q.ID, b)
				out = c.Inspection{State: state}
			}
		case c.Dispatch, c.Recover:
			d, e := c.DecodeObject[c.Delivery](q.Payload)
			if e != nil {
				return nil, e
			}
			if q.Method == c.Dispatch {
				out, err = a.Dispatch(ctx, q.ID, d)
			} else {
				out, err = a.Recover(ctx, q.ID, d)
			}
		case c.Resume:
			r, e := c.DecodeObject[c.ResumeInput](q.Payload)
			if e != nil {
				return nil, e
			}
			out, err = a.Resume(ctx, q.ID, r)
		default:
			return nil, c.Failure(c.Forbidden)
		}
		if err != nil {
			switch {
			case errors.Is(err, kimi.ErrBusy):
				return nil, c.Failure(c.WorkerBusy)
			case errors.Is(err, kimi.ErrMissing), errors.Is(err, kimi.ErrConflict):
				return nil, c.Failure(c.Forbidden)
			case errors.Is(err, kimi.ErrUncertain):
				return nil, c.Failure(c.OutcomeUnknown)
			case errors.Is(err, kimi.ErrOffline), ctx.Err() != nil:
				return nil, c.Failure(c.Unavailable)
			}
			return nil, err
		}
		return c.EncodeResult(q.ID, out)
	}
}
