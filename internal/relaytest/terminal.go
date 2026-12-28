package relaytest

import (
	"context"

	c "github.com/lvxinrong/squid-relay/internal/contract"
)

// Terminal is a scripted test double for core.TerminalAdapter. Each call
// traverses the same request and response codecs without invoking a host.
type Terminal struct {
	Handle func(context.Context, c.Request) ([]byte, error)
}

func call[T any](ctx context.Context, t Terminal, id c.RequestID, method c.Method, payload any) (T, error) {
	var zero T
	raw, err := c.EncodeRequest(id, method, payload)
	if err != nil {
		return zero, err
	}
	reply, err := (Peer{Caller: c.Core, Handle: t.Handle}).Exchange(ctx, raw)
	if err != nil {
		return zero, err
	}
	response, err := c.DecodeResponse(id, reply)
	if err != nil {
		return zero, err
	}
	if response.Error != nil {
		return zero, response.Error
	}
	return c.DecodeObject[T](response.Result)
}

func (t Terminal) Verify(ctx context.Context, id c.RequestID, b c.Binding) error {
	_, err := call[struct{}](ctx, t, id, c.Verify, b)
	return err
}
func (t Terminal) Inspect(ctx context.Context, id c.RequestID, b c.Binding) (c.SessionState, error) {
	result, err := call[c.Inspection](ctx, t, id, c.Inspect, b)
	return result.State, err
}
func (t Terminal) Dispatch(ctx context.Context, id c.RequestID, d c.Delivery) (c.Offered, error) {
	return call[c.Offered](ctx, t, id, c.Dispatch, d)
}
func (t Terminal) Recover(ctx context.Context, id c.RequestID, d c.Delivery) (c.Observation, error) {
	return call[c.Observation](ctx, t, id, c.Recover, d)
}
func (t Terminal) Resume(ctx context.Context, id c.RequestID, r c.ResumeInput) (c.Offered, error) {
	return call[c.Offered](ctx, t, id, c.Resume, r)
}
