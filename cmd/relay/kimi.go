package main

import (
	"context"

	"github.com/lvxinrong/squid-relay/internal/adapter/kimi"
	c "github.com/lvxinrong/squid-relay/internal/contract"
)

// No auto-discovery at startup. Only the explicitly configured local host
// may be opened. Re-resolve its endpoint for each authorized host operation.
type localKimi struct{ root, host string }

func (h localKimi) open(ctx context.Context, s c.Session) (kimi.Host, error) {
	if err := ctx.Err(); err != nil {
		return nil, err
	}
	if h.root == "" || h.host == "" {
		return nil, c.Failure(c.Unavailable)
	}
	if s.Terminal != kimi.TerminalType || s.Host != h.host {
		return nil, c.Failure(c.Forbidden)
	}
	project, err := canonicalProject(s.Project)
	if err != nil || project != s.Project {
		return nil, c.Failure(c.Forbidden)
	}
	// Discovery can also fail because credentials are missing or multiple
	// instances exist. Neither is proof that the verified session went offline.
	endpoint, err := kimi.LoadKAP(h.root, h.host)
	if err != nil {
		return nil, c.Failure(c.Unavailable)
	}
	return endpoint, nil
}

func (h localKimi) Verify(ctx context.Context, s c.Session) error {
	host, err := h.open(ctx, s)
	if err != nil {
		return err
	}
	return host.Verify(ctx, s)
}

func (h localKimi) Inspect(ctx context.Context, s c.Session) (c.SessionState, error) {
	host, err := h.open(ctx, s)
	if err != nil {
		return c.Unknown, err
	}
	return host.Inspect(ctx, s)
}

func (h localKimi) Offer(ctx context.Context, s c.Session, in kimi.Offer) (c.Offered, error) {
	host, err := h.open(ctx, s)
	if err != nil {
		return c.Offered{}, err
	}
	return host.Offer(ctx, s, in)
}

func (h localKimi) Turns(ctx context.Context, s c.Session) ([]kimi.Turn, error) {
	host, err := h.open(ctx, s)
	if err != nil {
		return nil, err
	}
	return host.Turns(ctx, s)
}
