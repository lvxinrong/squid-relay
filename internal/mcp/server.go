// Package mcp serves only the Manager ingress in the communication process.
package mcp

import (
	"context"
	"errors"
	"log/slog"
	"net"
	"net/http"
	"strconv"
	"strings"
	"time"

	c "github.com/lvxinrong/squid-relay/internal/contract"
	"github.com/modelcontextprotocol/go-sdk/auth"
	sdk "github.com/modelcontextprotocol/go-sdk/mcp"
)

// Verify resolves the current credential on every request, including discovery.
// It must reject expired, ambiguous or revoked credentials.
type Verify func(context.Context, string) (c.WorkspaceID, error)

// Exchange sends a contract.Request body over the Manager route. The trusted
// workspace travels separately. Core rechecks ownership before deduplication.
type Exchange func(context.Context, c.WorkspaceID, []byte) ([]byte, error)

type Server struct {
	listener net.Listener
	http     *http.Server
}

// Listen binds IPv4 loopback only. Port zero selects a free local port.
func Listen(port uint16, verify Verify, exchange Exchange) (*Server, error) {
	if verify == nil || exchange == nil {
		return nil, errors.New("missing Manager verifier or exchange")
	}
	handler := newHandler(verify, exchange)
	ln, err := net.Listen("tcp4", "127.0.0.1:"+strconv.Itoa(int(port)))
	if err != nil {
		return nil, err
	}
	return &Server{ln, &http.Server{
		Handler: handler, ReadTimeout: 30 * time.Second, ReadHeaderTimeout: 5 * time.Second,
		IdleTimeout: time.Minute,
	}}, nil
}

func (s *Server) Endpoint() string { return "http://" + s.listener.Addr().String() + "/mcp" }

func (s *Server) Serve() error {
	err := s.http.Serve(s.listener)
	if errors.Is(err, http.ErrServerClosed) {
		return nil
	}
	return err
}

func (s *Server) Shutdown(ctx context.Context) error {
	err := s.http.Shutdown(ctx)
	// Also release a listener if startup was interrupted before Serve.
	s.listener.Close()
	return err
}

func newHandler(verify Verify, exchange Exchange) http.Handler {
	logger := slog.New(slog.DiscardHandler)
	server := sdk.NewServer(&sdk.Implementation{Name: "squid-relay", Version: "devel"}, &sdk.ServerOptions{Logger: logger})
	for _, cmd := range catalog {
		server.AddTool(cmd.tool(), cmd.handler(exchange))
	}
	stream := sdk.NewStreamableHTTPHandler(func(*http.Request) *sdk.Server { return server }, &sdk.StreamableHTTPOptions{
		Stateless: true, JSONResponse: true, Logger: logger, CrossOriginProtection: http.NewCrossOriginProtection(),
		MaxRequestBodyBytes: 8 << 20,
	})
	check := func(ctx context.Context, token string, req *http.Request) (*auth.TokenInfo, error) {
		if len(req.Header.Values("Authorization")) != 1 || strings.Contains(token, ",") {
			return nil, auth.ErrInvalidToken
		}
		workspace, err := verify(ctx, token)
		if err != nil || strings.TrimSpace(string(workspace)) == "" {
			return nil, auth.ErrInvalidToken
		}
		// Keep the bearer out of MCP request metadata.
		req.Header.Del("Authorization")
		return &auth.TokenInfo{UserID: string(workspace)}, nil
	}
	protected := auth.RequireBearerToken(check, &auth.RequireBearerTokenOptions{AllowMissingExpiration: true})(stream)
	return http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		w.Header().Set("Cache-Control", "no-store")
		if r.URL.Path != "/mcp" || r.URL.RawQuery != "" {
			http.NotFound(w, r)
			return
		}
		protected.ServeHTTP(w, r)
	})
}
