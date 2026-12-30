package main

import (
	"context"

	"github.com/lvxinrong/squid-relay/internal/adapter"
	c "github.com/lvxinrong/squid-relay/internal/contract"
	"github.com/lvxinrong/squid-relay/internal/ipc"
)

type upstream interface {
	RequestWithMeta(context.Context, c.Caller, ipc.RequestMeta, c.RequestID, c.Method, any) ([]byte, error)
	ExchangeWithMeta(context.Context, c.Caller, ipc.RequestMeta, []byte) ([]byte, error)
}

type pluginGateway struct{ upstream }
type collector struct{ upstream }

var _ adapter.PluginGateway = pluginGateway{}
var _ adapter.Collector = collector{}

func send[T any](ctx context.Context, u upstream, caller c.Caller, meta ipc.RequestMeta, id c.RequestID, m c.Method, payload any) (T, error) {
	var zero T
	raw, err := u.RequestWithMeta(ctx, caller, meta, id, m, payload)
	if err != nil {
		return zero, err
	}
	result, err := c.DecodeObject[T](raw)
	if err != nil {
		return zero, c.Failure(c.OutcomeUnknown)
	}
	return result, nil
}

func (g pluginGateway) Bind(ctx context.Context, id c.RequestID, s c.Session, in c.BindInput) (c.Binding, error) {
	if s != in.Session {
		return c.Binding{}, c.Failure(c.Forbidden)
	}
	b, err := send[c.Binding](ctx, g, c.Plugin, ipc.RequestMeta{Session: s}, id, c.Bind, in)
	if err == nil && (b.Session != s || b.BindingID == "") {
		return c.Binding{}, c.Failure(c.Conflict)
	}
	return b, err
}

func (g pluginGateway) Accept(ctx context.Context, id c.RequestID, s c.Session, d c.Delivery) (c.Accepted, error) {
	a, err := send[c.Accepted](ctx, g, c.Plugin, ipc.RequestMeta{Session: s}, id, c.Accept, d)
	if err == nil {
		// The Hook independently compares Resume against the received signal.
		if err = c.CheckAcceptance(d, a.Resume, a); err != nil {
			return c.Accepted{}, err
		}
	}
	return a, err
}

func (g pluginGateway) Read(ctx context.Context, id c.RequestID, s c.Session, in c.ReadInput) (c.Material, error) {
	v, err := send[c.Material](ctx, g, c.Plugin, ipc.RequestMeta{Session: s}, id, c.Read, in)
	if err == nil && (v.Revision != in.Revision || v.Body == "") {
		return c.Material{}, c.Failure(c.Conflict)
	}
	return v, err
}

func (g pluginGateway) Report(ctx context.Context, id c.RequestID, s c.Session, event c.Event) error {
	_, err := send[struct{}](ctx, g, c.Plugin, ipc.RequestMeta{Session: s}, id, c.Report, event)
	return err
}

func (a collector) Report(ctx context.Context, id c.RequestID, s c.Session, event c.Event) error {
	_, err := send[struct{}](ctx, a, c.Adapter, ipc.RequestMeta{Session: s}, id, c.Report, event)
	return err
}

func (a collector) Submit(ctx context.Context, id c.RequestID, s c.Session, t c.TurnEvidence, r c.Receipt) error {
	if err := c.CheckTurnEvidence(t); err != nil {
		return err
	}
	if t.Delivery != r.Delivery || t.ID != r.TurnID || t.Outcome != r.Outcome {
		return c.Failure(c.Forbidden)
	}
	meta := ipc.RequestMeta{Session: s, Turn: ipc.TurnMeta(t)}
	_, err := send[struct{}](ctx, a, c.Adapter, meta, id, c.Submit, r)
	return err
}

func managerExchange(u upstream) func(context.Context, c.WorkspaceID, []byte) ([]byte, error) {
	return func(ctx context.Context, w c.WorkspaceID, raw []byte) ([]byte, error) {
		if w == "" {
			return nil, c.Failure(c.Forbidden)
		}
		q, err := c.DecodeRequest(c.Manager, raw)
		if err != nil {
			return nil, err
		}
		if q.Method == "worker.register" {
			in, err := c.DecodeObject[c.Registration](q.Payload)
			if err != nil {
				return nil, err
			}
			in.Project, err = canonicalProject(in.Project)
			if err != nil {
				return c.EncodeFailure(q.ID, c.InvalidRequest)
			}
			raw, err = c.EncodeRequest(q.ID, q.Method, in)
			if err != nil {
				return nil, err
			}
		}
		return u.ExchangeWithMeta(ctx, c.Manager, ipc.RequestMeta{Workspace: w}, raw)
	}
}
