package main

import (
	"context"
	"errors"
	"net"
	"os"
	"path/filepath"

	"github.com/lvxinrong/squid-relay/internal/adapter"
	"github.com/lvxinrong/squid-relay/internal/adapter/dsh"
	c "github.com/lvxinrong/squid-relay/internal/contract"
	"github.com/lvxinrong/squid-relay/internal/core"
)

// The plugin owns dsh-host.sock. Relay owns only dsh.sock.
func dshRegistration(root string) registration {
	return registration{dsh.TerminalType, func(g adapter.PluginGateway, sink adapter.Collector) (*terminal, error) {
		run := filepath.Join(root, "run")
		path := filepath.Join(run, "dsh.sock")
		if err := clearStaleSocket(path); err != nil {
			return nil, err
		}
		ln, err := net.Listen("unix", path)
		if err != nil {
			return nil, err
		}
		if err = os.Chmod(path, 0600); err != nil {
			ln.Close()
			return nil, err
		}
		a, err := dsh.New(dsh.Config{SocketPath: filepath.Join(run, "dsh-host.sock"), Collector: sink})
		if err != nil {
			ln.Close()
			return nil, err
		}
		return &terminal{
			TerminalAdapter: dshTerminal{a},
			serve:           func(ctx context.Context) error { return dsh.Serve(ctx, ln, g) },
			close:           a.CloseIngress,
		}, nil
	}}
}

type dshTerminal struct{ *dsh.Adapter }

var _ core.TerminalAdapter = dshTerminal{}

func (d dshTerminal) Verify(ctx context.Context, id c.RequestID, b c.Binding) error {
	err := d.Adapter.Verify(ctx, id, b)
	if errors.Is(err, dsh.ErrHostOffline) {
		if ctx.Err() != nil {
			return c.Failure(c.Unavailable)
		}
		return core.ErrHostOffline
	}
	return err
}

// A fresh instance may receive a recovery without prior local binding state.
func (d dshTerminal) target(t c.Target) error {
	if t.Binding.BindingID != t.BindingID {
		return c.Failure(c.InvalidRequest)
	}
	return d.RememberBinding(t.Binding)
}

func (d dshTerminal) Dispatch(ctx context.Context, id c.RequestID, t c.Target) (c.Offered, error) {
	if err := d.target(t); err != nil {
		return c.Offered{}, err
	}
	return d.Adapter.Dispatch(ctx, id, t.Delivery)
}

func (d dshTerminal) Recover(ctx context.Context, id c.RequestID, t c.Target) (c.Observation, error) {
	if err := d.target(t); err != nil {
		return c.Observation{}, err
	}
	return d.Adapter.Recover(ctx, id, t.Delivery)
}

func (d dshTerminal) Resume(ctx context.Context, id c.RequestID, t c.TargetResume) (c.Offered, error) {
	if err := d.target(t.Target); err != nil {
		return c.Offered{}, err
	}
	return d.Adapter.Resume(ctx, id, c.ResumeInput{Delivery: t.Delivery, Previous: t.Previous})
}
