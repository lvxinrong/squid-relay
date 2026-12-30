package supervisor_test

import (
	"context"
	"errors"
	"net"
	"os"
	"path/filepath"
	"testing"
	"time"

	"github.com/lvxinrong/squid-relay/internal/contract"
	"github.com/lvxinrong/squid-relay/internal/ipc"
	"github.com/lvxinrong/squid-relay/internal/supervisor"
)

func childTestHandler(context.Context, contract.Caller, contract.Request) ([]byte, error) {
	return []byte(`{}`), nil
}

func TestConnectChildVerifiesParentPID(t *testing.T) {
	for _, tc := range []struct {
		name      string
		parentPID func() int
		wantErr   error
	}{
		{name: "matching-parent", parentPID: os.Getpid},
		{name: "zero-test-compat", parentPID: func() int { return 0 }},
		{name: "wrong-parent", parentPID: func() int { return os.Getpid() + 1 }, wantErr: supervisor.ErrParentPIDMismatch},
	} {
		t.Run(tc.name, func(t *testing.T) {
			dir := shortDir(t)
			socket := filepath.Join(dir, "parent.sock")
			addr, err := net.ResolveUnixAddr("unix", socket)
			if err != nil {
				t.Fatal(err)
			}
			listener, err := net.ListenUnix("unix", addr)
			if err != nil {
				t.Fatal(err)
			}
			defer listener.Close()
			if err := listener.SetDeadline(time.Now().Add(3 * time.Second)); err != nil {
				t.Fatal(err)
			}
			accepted := make(chan *net.UnixConn, 1)
			go func() {
				conn, err := listener.AcceptUnix()
				if err == nil {
					accepted <- conn
				}
			}()
			conn, err := supervisor.ConnectChild(context.Background(), supervisor.ChildConfig{
				SocketPath: socket,
				Handler:    childTestHandler,
				ParentPID:  tc.parentPID(),
			})
			var server *net.UnixConn
			select {
			case server = <-accepted:
			case <-time.After(3 * time.Second):
				if conn != nil {
					_ = conn.Close()
				}
				t.Fatal("client did not connect")
			}
			defer server.Close()
			if conn != nil {
				defer conn.Close()
			}
			if tc.wantErr == nil {
				if err != nil || conn == nil {
					t.Fatalf("ConnectChild conn=%v err=%v", conn, err)
				}
				return
			}
			if conn != nil || !errors.Is(err, tc.wantErr) {
				t.Fatalf("ConnectChild conn=%v err=%v, want %v", conn, err, tc.wantErr)
			}
		})
	}
}

func TestConnectChildRejectsNegativeParentPID(t *testing.T) {
	dir := shortDir(t)
	conn, err := supervisor.ConnectChild(context.Background(), supervisor.ChildConfig{
		SocketPath: filepath.Join(dir, "unused.sock"),
		Handler:    childTestHandler,
		ParentPID:  -1,
	})
	if conn != nil || !errors.Is(err, supervisor.ErrInvalidConfig) {
		t.Fatalf("conn=%v err=%v, want ErrInvalidConfig", conn, err)
	}
}

var _ ipc.Handler = childTestHandler
