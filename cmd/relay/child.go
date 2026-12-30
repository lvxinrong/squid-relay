package main

import (
	"context"
	"errors"
	"os"
	"path/filepath"
	"sync"
	"time"

	"github.com/lvxinrong/squid-relay/internal/adapter/kimi"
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
	path := filepath.Join(run, "kimi.sock")
	if err = clearStaleSocket(path); err != nil {
		return err
	}
	ln, err := kimi.ListenPlugin(path)
	if err != nil {
		return err
	}
	defer ln.Close()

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
	registry := kimi.NewRegistry()
	terminal := kimi.NewAdapter(localKimi{root: cfg.Kimi.Root, host: cfg.Kimi.Host}, collector{conn}, registry)
	defer terminal.Close()
	defer cancel()
	handler = terminalHandler(terminal)
	exchange = managerExchange(conn)
	plugin := kimi.PluginServer{Gateway: pluginGateway{conn}, Registry: registry}
	close(ready)
	exit := make(chan error, 2)
	go func() { exit <- server.Serve() }()
	go func() { exit <- plugin.Serve(life, ln) }()
	log.Info("communication ready")
	pending := 2
	select {
	case <-life.Done():
	case err = <-exit:
		pending--
		if err == nil && life.Err() == nil {
			err = errors.New("ingress stopped")
		}
	}
	cancel()
	conn.Close()
	ln.Close()
	shutdown()
	for range pending {
		<-exit
	}
	return err
}
