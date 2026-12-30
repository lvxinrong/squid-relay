package main

import (
	"context"
	"errors"
	"os"
	"path/filepath"
	"sync"
	"time"

	c "github.com/lvxinrong/squid-relay/internal/contract"
	"github.com/lvxinrong/squid-relay/internal/ipc"
	"github.com/lvxinrong/squid-relay/internal/mcp"
	"github.com/lvxinrong/squid-relay/internal/supervisor"
)

func runCommunication(ctx context.Context, args []string) error {
	pid := os.Getppid()
	if len(args) != 1 || pid <= 1 {
		return c.Failure(c.Forbidden)
	}
	root, err := instanceRoot()
	if err != nil {
		return err
	}
	cfg, err := loadSettings(root)
	if err != nil {
		return err
	}
	log, closeLog := cfg.log("communication")
	defer closeLog()
	run := filepath.Join(root, "run")
	auth := credentials{path: filepath.Join(root, "data", "managers.json")}
	var exchange mcp.Exchange
	server, err := mcp.Listen(cfg.MCP.Port, auth.verify, func(ctx context.Context, w c.WorkspaceID, raw []byte) ([]byte, error) {
		return exchange(ctx, w, raw)
	})
	if err != nil {
		return err
	}
	shutdown := func() {
		stop, cancel := context.WithTimeout(context.Background(), 5*time.Second)
		defer cancel()
		server.Shutdown(stop)
	}
	shutdown = sync.OnceFunc(shutdown)
	defer shutdown()
	// An immediate recovery may arrive before ConnectChild returns. Only this
	// handler waits for construction, never the IPC reader.
	ready := make(chan struct{})
	var handler ipc.Handler
	conn, err := supervisor.ConnectChild(ctx, supervisor.ChildConfig{ParentPID: pid, SocketPath: filepath.Join(run, "relay.sock"),
		Handler: func(link context.Context, caller c.Caller, q c.Request) ([]byte, error) {
			select {
			case <-link.Done():
				return nil, c.Failure(c.Unavailable)
			case <-ready:
			}
			return handler(link, caller, q)
		}})
	if err != nil {
		return err
	}
	defer conn.Close()
	life, cancel := context.WithCancel(conn.Context())
	stop := context.AfterFunc(ctx, cancel)
	defer stop()
	defer cancel()
	set, err := newTerminals(life, conn, log, registrations(root)...)
	if err != nil {
		return err
	}
	handler = terminalHandler(set)
	exchange = managerExchange(conn, set)
	set.start()
	close(ready)
	exit := make(chan error, 1)
	go func() { exit <- server.Serve() }()
	log.Info("communication ready")
	stopped := false
	select {
	case <-life.Done():
	case err = <-exit:
		stopped = true
		if err == nil && life.Err() == nil {
			err = errors.New("manager ingress stopped")
		}
	}
	cancel()
	conn.Close()
	shutdown()
	if !stopped {
		<-exit
	}
	set.wait()
	return err
}
