package dsh

import (
	"context"
	"encoding/json/jsontext"
	"errors"
	"net"
	"sync"
	"time"

	"github.com/lvxinrong/squid-relay/internal/adapter"
	c "github.com/lvxinrong/squid-relay/internal/contract"
	"github.com/lvxinrong/squid-relay/internal/ipc"
)

// Serve accepts one plugin request per connection, matching GatewayClient.
// Authoritative binding checks stay in Core, including after child restart.
func Serve(parent context.Context, ln net.Listener, g adapter.PluginGateway) error {
	ctx, cancel := context.WithCancel(parent)
	var clients sync.WaitGroup
	stop := context.AfterFunc(ctx, func() { ln.Close() })
	defer func() { cancel(); stop(); ln.Close(); clients.Wait() }()
	for {
		conn, err := ln.Accept()
		if err != nil {
			if ctx.Err() != nil {
				return nil
			}
			return err
		}
		clients.Go(func() {
			defer conn.Close()
			call, finish := context.WithTimeout(ctx, 10*time.Second)
			defer finish()
			interrupt := context.AfterFunc(call, func() { conn.Close() })
			defer interrupt()
			raw, err := ipc.ReadFrame(conn, defaultMaxFrameBytes)
			if err != nil {
				return
			}
			reply, err := pluginReply(call, g, raw)
			if err == nil {
				_ = ipc.WriteFrame(conn, reply, defaultMaxFrameBytes)
			}
		})
	}
}

type pluginFrame struct {
	Session c.Session      `json:"session"`
	Request jsontext.Value `json:"request"`
}

func pluginReply(ctx context.Context, g adapter.PluginGateway, raw []byte) ([]byte, error) {
	f, err := c.DecodeObject[pluginFrame](raw)
	if err != nil {
		return nil, err
	}
	q, err := c.DecodeRequest(c.Plugin, f.Request)
	if err != nil {
		// A well-formed request from another role must receive a denial, not a retry.
		r, decodeErr := c.DecodeObject[c.Request](f.Request)
		if decodeErr != nil {
			return nil, err
		}
		return pluginFault(r.ID, err)
	}
	if !validHostSession(f.Session) {
		return c.EncodeFailure(q.ID, c.Forbidden)
	}
	var result any = struct{}{}
	switch q.Method {
	case c.Bind:
		in, e := c.DecodeObject[c.BindInput](q.Payload)
		if e != nil || in.Session != f.Session {
			return c.EncodeFailure(q.ID, c.Forbidden)
		}
		result, err = g.Bind(ctx, q.ID, f.Session, in)
	case c.Accept:
		in, e := c.DecodeObject[c.Delivery](q.Payload)
		if e != nil {
			return pluginFault(q.ID, e)
		}
		result, err = g.Accept(ctx, q.ID, f.Session, in)
	case c.Read:
		in, e := c.DecodeObject[c.ReadInput](q.Payload)
		if e != nil {
			return pluginFault(q.ID, e)
		}
		result, err = g.Read(ctx, q.ID, f.Session, in)
	case c.Report:
		in, e := c.DecodeObject[c.Event](q.Payload)
		if e != nil {
			return pluginFault(q.ID, e)
		}
		err = g.Report(ctx, q.ID, f.Session, in)
	default:
		return c.EncodeFailure(q.ID, c.Forbidden)
	}
	if err != nil {
		return pluginFault(q.ID, err)
	}
	return c.EncodeResult(q.ID, result)
}

func pluginFault(id c.RequestID, err error) ([]byte, error) {
	var f *c.Fault
	if errors.As(err, &f) {
		return c.EncodeFailure(id, f.Code)
	}
	return c.EncodeFailure(id, c.Unavailable)
}
