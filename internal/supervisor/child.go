package supervisor

import (
	"context"
	"fmt"
	"net"
	"time"

	"github.com/lvxinrong/squid-relay/internal/contract"
	"github.com/lvxinrong/squid-relay/internal/ipc"
)

const defaultDialTimeout = 5 * time.Second

// ChildConfig configures the communication child's connection to the parent's
// UDS. The trusted callers are fixed by process role: the child accepts Core
// instructions and may send Plugin, Adapter and Manager requests upstream.
type ChildConfig struct {
	SocketPath    string
	Handler       ipc.Handler
	MaxFrameBytes uint32
	WriteTimeout  time.Duration
	DialTimeout   time.Duration
}

// ConnectChild dials the parent once and starts the full-duplex IPC
// connection. Once connected, application code must watch conn.Context() (or
// conn.Done()) and stop accepting/delivering work when it is canceled. The
// parent controls connection timing by creating the listener before spawning
// this process.
func ConnectChild(ctx context.Context, cfg ChildConfig) (*ipc.Conn, error) {
	if ctx == nil {
		ctx = context.Background()
	}
	if cfg.SocketPath == "" || cfg.Handler == nil || cfg.DialTimeout < 0 || cfg.WriteTimeout < 0 {
		return nil, fmt.Errorf("%w: child connection", ErrInvalidConfig)
	}
	dialTimeout := cfg.DialTimeout
	if dialTimeout == 0 {
		dialTimeout = defaultDialTimeout
	}
	dialer := net.Dialer{Timeout: dialTimeout}
	raw, err := dialer.DialContext(ctx, "unix", cfg.SocketPath)
	if err != nil {
		return nil, err
	}
	unixConn, ok := raw.(*net.UnixConn)
	if !ok {
		_ = raw.Close()
		return nil, fmt.Errorf("%w: child socket", ErrInvalidConfig)
	}
	conn, err := ipc.NewConn(unixConn, ipc.Config{
		MaxFrameBytes: cfg.MaxFrameBytes,
		WriteTimeout:  cfg.WriteTimeout,
		LocalCallers:  []contract.Caller{contract.Plugin, contract.Adapter, contract.Manager},
		RemoteCallers: []contract.Caller{contract.Core},
		Handler:       cfg.Handler,
	})
	if err != nil {
		_ = unixConn.Close()
		return nil, err
	}
	return conn, nil
}
