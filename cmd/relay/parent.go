package main

import (
	"context"
	"errors"
	"net"
	"os"
	"path/filepath"
	"sync"

	"github.com/lvxinrong/squid-relay/internal/cli"
	"github.com/lvxinrong/squid-relay/internal/core"
	"github.com/lvxinrong/squid-relay/internal/notify"
	"github.com/lvxinrong/squid-relay/internal/store/sqlite"
	"github.com/lvxinrong/squid-relay/internal/supervisor"
)

type database interface {
	core.Store
	Close() error
}

func runCore(ctx context.Context, args []string) error {
	if len(args) != 1 {
		return errors.New("unexpected arguments")
	}
	root, err := instanceRoot()
	if err != nil {
		return err
	}
	cfg, err := loadSettings(root)
	if err != nil {
		return err
	}
	return withInstance(ctx, cfg, func(ctx context.Context, path string) (database, error) { return sqlite.Open(ctx, path) }, serveParent)
}

// Keep lock and store lifetimes lexical, including every startup failure.
func withInstance(ctx context.Context, cfg settings, open func(context.Context, string) (database, error),
	serve func(context.Context, settings, *supervisor.InstanceLock, database, []byte) error) (err error) {
	run := filepath.Join(cfg.root, "run")
	data := filepath.Join(cfg.root, "data")
	for _, dir := range []string{cfg.root, run} {
		if err = privateDir(dir); err != nil {
			return err
		}
	}
	lock, err := supervisor.AcquireInstanceLock(filepath.Join(run, "relay.lock"))
	if err != nil {
		return err
	}
	defer func() { err = errors.Join(err, lock.Close()) }()
	for _, dir := range []string{data, filepath.Join(data, "attachments"), filepath.Join(cfg.root, "logs")} {
		if err = privateDir(dir); err != nil {
			return err
		}
	}
	key, err := codeKey(data)
	if err != nil {
		return err
	}
	db, err := open(ctx, filepath.Join(data, "relay.db"))
	if err != nil {
		return err
	}
	defer func() { err = errors.Join(err, db.Close()) }()
	return serve(ctx, cfg, lock, db, key)
}

func serveParent(ctx context.Context, cfg settings, lock *supervisor.InstanceLock, db database, key []byte) (err error) {
	log, closeLog := cfg.log("core")
	defer closeLog()
	eng, err := core.New(db, core.Config{CodeKey: key, Capacity: cfg.Core.Capacity, AcceptTimeout: cfg.timeout, Notifier: workerNotifier{show: notify.ShowMac}})
	if err != nil {
		return err
	}
	defer eng.Close()
	run := filepath.Join(cfg.root, "run")
	path := filepath.Join(run, "control.sock")
	if err = clearStaleSocket(path); err != nil {
		return err
	}
	listener, err := net.Listen("unix", path)
	if err != nil {
		return err
	}
	defer listener.Close()
	if err = os.Chmod(path, 0600); err != nil {
		return err
	}
	exe, err := os.Executable()
	if err != nil {
		return err
	}
	pc := supervisor.ParentConfig{LockPath: filepath.Join(run, "relay.lock"), SocketPath: filepath.Join(run, "relay.sock"),
		Child: supervisor.ChildSpec{Path: exe, Args: []string{"__communication"}}, Logger: log}
	wireParent(&pc, eng)
	child, err := supervisor.StartParentLocked(ctx, pc, lock)
	if err != nil {
		return err
	}
	ctx, cancel := context.WithCancel(ctx)
	srv := controlServer{
		creds: &credentials{path: filepath.Join(cfg.root, "data", "managers.json"), register: eng.Register, confirm: cli.ConfirmMac},
		status: func() cli.Status {
			current := child.Status()
			v := cli.Status{CorePID: os.Getpid()}
			if current.Connected && !current.Stopping {
				v.CommunicationPID = current.ChildPID
			}
			return v
		},
		stop: cancel,
		force: func(ctx context.Context, r cli.Removal) error {
			return eng.ForceUnregister(ctx, r.ID, r.Workspace, r.Worker, r.Binding, r.Reason)
		},
	}
	var wg sync.WaitGroup
	defer func() {
		cancel()
		err = errors.Join(err, child.Stop(context.Background()))
		wg.Wait()
	}()
	exit := make(chan error, 1)
	wg.Go(func() { exit <- srv.serve(ctx, listener) })
	log.Info("relay ready")
	for {
		select {
		case <-ctx.Done():
			return nil
		case <-child.Done():
			return child.Err()
		case err := <-exit:
			return err
		case _, ok := <-eng.Failures():
			if !ok {
				return errors.New("core stopped")
			}
			log.Error("core background operation failed")
		}
	}
}
