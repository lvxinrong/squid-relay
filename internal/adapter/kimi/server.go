package kimi

import (
	"context"
	"encoding/binary"
	"encoding/json/jsontext"
	"encoding/json/v2"
	"errors"
	"io"
	"net"
	"os"
	"path/filepath"
	"sync"
	"time"

	"github.com/lvxinrong/squid-relay/internal/adapter"
	c "github.com/lvxinrong/squid-relay/internal/contract"
)

const maxPluginFrame = 4 << 20

func ListenPlugin(path string) (net.Listener, error) {
	if !filepath.IsAbs(path) {
		return nil, c.Failure(c.InvalidRequest)
	}
	if err := os.MkdirAll(filepath.Dir(path), 0o700); err != nil {
		return nil, err
	}
	listener, err := net.Listen("unix", path)
	if err != nil {
		return nil, err
	}
	if err := os.Chmod(path, 0o600); err != nil {
		_ = listener.Close()
		return nil, err
	}
	return listener, nil
}

type pluginFrame struct {
	Session c.Session      `json:"session"`
	Request jsontext.Value `json:"request"`
}

// PluginServer exposes only the plugin ingress. Adapter Submit is deliberately
// absent and is rejected by contract.DecodeRequest before reaching Gateway.
type PluginServer struct {
	Gateway  adapter.PluginGateway
	Registry *Registry
}

func (s *PluginServer) Serve(ctx context.Context, listener net.Listener) error {
	ctx, cancel := context.WithCancel(ctx)
	var clients sync.WaitGroup
	stop := context.AfterFunc(ctx, func() { listener.Close() })
	defer func() {
		cancel()
		stop()
		listener.Close()
		clients.Wait()
	}()
	for {
		conn, err := listener.Accept()
		if err != nil {
			if ctx.Err() != nil || errors.Is(err, net.ErrClosed) {
				return nil
			}
			return err
		}
		clients.Go(func() { s.serveConn(ctx, conn) })
	}
}

func (s *PluginServer) serveConn(ctx context.Context, conn net.Conn) {
	defer conn.Close()
	stop := context.AfterFunc(ctx, func() { conn.Close() })
	defer stop()
	_ = conn.SetDeadline(time.Now().Add(30 * time.Second))
	for {
		var header [4]byte
		if _, err := io.ReadFull(conn, header[:]); err != nil {
			return
		}
		size := binary.BigEndian.Uint32(header[:])
		if size == 0 || size > maxPluginFrame {
			return
		}
		body := make([]byte, size)
		if _, err := io.ReadFull(conn, body); err != nil {
			return
		}
		frame, request, err := decodePluginFrame(body)
		if err != nil {
			code := c.InvalidRequest
			var fault *c.Fault
			if errors.As(err, &fault) {
				code = fault.Code
			}
			reply, encodeErr := c.EncodeFailure(pluginRequestID(body), code)
			if encodeErr != nil || writeFrame(conn, reply) != nil {
				return
			}
			continue
		}
		reply, err := s.handle(ctx, frame.Session, request)
		if err != nil || writeFrame(conn, reply) != nil {
			return
		}
	}
}

func decodePluginFrame(body []byte) (pluginFrame, c.Request, error) {
	frame, err := c.DecodeObject[pluginFrame](body)
	if err != nil || !validSession(frame.Session) || frame.Session.Terminal != TerminalType || frame.Request.Kind() != '{' {
		return pluginFrame{}, c.Request{}, c.Failure(c.InvalidRequest)
	}
	request, err := c.DecodeRequest(c.Plugin, frame.Request)
	if err != nil {
		return pluginFrame{}, c.Request{}, err
	}
	return frame, request, nil
}

func pluginRequestID(body []byte) c.RequestID {
	var frame struct {
		Request jsontext.Value `json:"request"`
	}
	if json.Unmarshal(body, &frame) == nil && frame.Request.Kind() == '{' {
		var request struct {
			ID c.RequestID `json:"request_id"`
		}
		if json.Unmarshal(frame.Request, &request) == nil {
			return request.ID
		}
	}
	var legacy struct {
		ID c.RequestID `json:"request_id"`
	}
	_ = json.Unmarshal(body, &legacy)
	return legacy.ID
}

func (s *PluginServer) checkSession(session c.Session, d c.Delivery) error {
	if s.Registry == nil {
		return nil
	}
	bound, err := s.Registry.Session(d.BindingID)
	if err == nil && bound != session {
		return c.Failure(c.Forbidden)
	}
	return nil
}

func (s *PluginServer) handle(ctx context.Context, session c.Session, request c.Request) ([]byte, error) {
	if s.Gateway == nil {
		return c.EncodeFailure(request.ID, c.Unavailable)
	}
	var result any
	var err error
	switch request.Method {
	case c.Bind:
		var input c.BindInput
		input, err = c.DecodeObject[c.BindInput](request.Payload)
		if err == nil && input.Session != session {
			err = c.Failure(c.Forbidden)
		}
		if err == nil {
			var binding c.Binding
			binding, err = s.Gateway.Bind(ctx, request.ID, session, input)
			if err == nil && binding.Session != session {
				err = c.Failure(c.Forbidden)
			}
			if err == nil && s.Registry != nil {
				err = s.Registry.Remember(binding)
			}
			result = binding
		}
	case c.Accept:
		var input c.Delivery
		input, err = c.DecodeObject[c.Delivery](request.Payload)
		if err == nil {
			err = s.checkSession(session, input)
		}
		if err == nil {
			var accepted c.Accepted
			accepted, err = s.Gateway.Accept(ctx, request.ID, session, input)
			if err == nil {
				err = c.CheckAcceptance(input, accepted.Resume, accepted)
			}
			result = accepted
		}
	case c.Read:
		var input c.ReadInput
		input, err = c.DecodeObject[c.ReadInput](request.Payload)
		if err == nil {
			err = s.checkSession(session, input.Delivery)
		}
		if err == nil {
			result, err = s.Gateway.Read(ctx, request.ID, session, input)
		}
	case c.Report:
		var input c.Event
		input, err = c.DecodeObject[c.Event](request.Payload)
		if err == nil {
			err = s.checkSession(session, input.Delivery)
		}
		if err == nil {
			err = s.Gateway.Report(ctx, request.ID, session, input)
			result = struct{}{}
		}
	default:
		err = c.Failure(c.Forbidden)
	}
	if err != nil {
		code := c.Internal
		var fault *c.Fault
		if errors.As(err, &fault) {
			code = fault.Code
		}
		return c.EncodeFailure(request.ID, code)
	}
	return c.EncodeResult(request.ID, result)
}

func writeFrame(writer io.Writer, body []byte) error {
	var header [4]byte
	binary.BigEndian.PutUint32(header[:], uint32(len(body)))
	if _, err := writer.Write(header[:]); err != nil {
		return err
	}
	_, err := writer.Write(body)
	return err
}
