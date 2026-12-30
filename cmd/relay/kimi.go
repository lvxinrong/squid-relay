package main

import (
	"context"
	"errors"
	"path/filepath"
	"strings"

	"github.com/lvxinrong/squid-relay/internal/adapter"
	"github.com/lvxinrong/squid-relay/internal/adapter/kimi"
	c "github.com/lvxinrong/squid-relay/internal/contract"
	"github.com/lvxinrong/squid-relay/internal/core"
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

func kimiSettings(raw any) (localKimi, error) {
	var h localKimi
	if raw == nil {
		return h, nil
	}
	fields, ok := raw.(map[string]any)
	if !ok {
		return h, c.Failure(c.InvalidRequest)
	}
	for key, v := range fields {
		value, ok := v.(string)
		if !ok {
			return h, c.Failure(c.InvalidRequest)
		}
		switch key {
		case "runtime_root":
			h.root = value
		case "host_id":
			h.host = value
		default:
			return h, c.Failure(c.InvalidRequest)
		}
	}
	if (h.root != "" || h.host != "") && (!filepath.IsAbs(h.root) || strings.TrimSpace(h.host) == "") {
		return h, c.Failure(c.InvalidRequest)
	}
	return h, nil
}

func kimiRegistration(root string) registration {
	return registration{kimi.TerminalType, func(g adapter.PluginGateway, sink adapter.Collector) (*terminal, error) {
		// Reap only a confirmed stale socket from the previous child,
		// even when the current section cannot be decoded.
		path := filepath.Join(root, "run", "kimi.sock")
		if err := clearStaleSocket(path); err != nil {
			return nil, err
		}
		// Retry reads the current section, without hot-reloading healthy peers.
		cfg, err := loadSettings(root)
		if err != nil {
			return nil, err
		}
		host, err := kimiSettings(cfg.Kimi)
		if err != nil {
			return nil, err
		}
		ln, err := kimi.ListenPlugin(path)
		if err != nil {
			return nil, err
		}
		registry := kimi.NewRegistry()
		a := kimi.NewAdapter(host, sink, registry)
		plugin := kimi.PluginServer{Gateway: g, Registry: registry}
		return &terminal{
			TerminalAdapter: kimiTerminal{a, registry},
			serve:           func(ctx context.Context) error { return plugin.Serve(ctx, ln) },
			close:           a.CloseIngress,
		}, nil
	}}
}

// Kimi keeps its host addressing and error vocabulary private. A replacement
// instance can resolve the target even if Verify ran on the retired instance.
type kimiTerminal struct {
	a        *kimi.Adapter
	registry *kimi.Registry
}

func kimiError(ctx context.Context, err error) error {
	switch {
	case err == nil:
		return nil
	case ctx.Err() != nil:
		return c.Failure(c.Unavailable)
	case errors.Is(err, kimi.ErrBusy):
		return c.Failure(c.WorkerBusy)
	case errors.Is(err, kimi.ErrMissing), errors.Is(err, kimi.ErrConflict), errors.Is(err, kimi.ErrPermission):
		return c.Failure(c.Forbidden)
	case errors.Is(err, kimi.ErrUncertain):
		return c.Failure(c.OutcomeUnknown)
	case errors.Is(err, kimi.ErrOffline):
		return c.Failure(c.Unavailable)
	}
	return err
}
func (k kimiTerminal) Verify(ctx context.Context, id c.RequestID, b c.Binding) error {
	err := k.a.Verify(ctx, id, b)
	if errors.Is(err, kimi.ErrOffline) && ctx.Err() == nil {
		return core.ErrHostOffline
	}
	return kimiError(ctx, err)
}
func (k kimiTerminal) Inspect(ctx context.Context, id c.RequestID, b c.Binding) (c.SessionState, error) {
	v, err := k.a.Inspect(ctx, id, b)
	return v, kimiError(ctx, err)
}
func (k kimiTerminal) Dispatch(ctx context.Context, id c.RequestID, d c.Target) (c.Offered, error) {
	if err := k.registry.Remember(d.Binding); err != nil {
		return c.Offered{}, err
	}
	v, err := k.a.Dispatch(ctx, id, d.Delivery)
	return v, kimiError(ctx, err)
}
func (k kimiTerminal) Recover(ctx context.Context, id c.RequestID, d c.Target) (c.Observation, error) {
	if err := k.registry.Remember(d.Binding); err != nil {
		return c.Observation{}, err
	}
	v, err := k.a.Recover(ctx, id, d.Delivery)
	return v, kimiError(ctx, err)
}
func (k kimiTerminal) Resume(ctx context.Context, id c.RequestID, d c.TargetResume) (c.Offered, error) {
	if err := k.registry.Remember(d.Binding); err != nil {
		return c.Offered{}, err
	}
	v, err := k.a.Resume(ctx, id, c.ResumeInput{Delivery: d.Delivery, Previous: d.Previous})
	return v, kimiError(ctx, err)
}
