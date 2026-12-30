package main

import (
	"context"
	"crypto/rand"
	"encoding/json/v2"
	"errors"
	"fmt"
	"io"
	"net"
	"os"
	"os/exec"
	"path/filepath"
	"strings"
	"sync"
	"syscall"
	"time"

	"github.com/lvxinrong/squid-relay/internal/cli"
	c "github.com/lvxinrong/squid-relay/internal/contract"
	"github.com/lvxinrong/squid-relay/internal/ipc"
)

const controlLimit = 64 << 10

type controlRequest struct {
	Op      string      `json:"op"`
	ID      c.RequestID `json:"request_id,omitempty"`
	Project string      `json:"project,omitempty"`
	Args    []string    `json:"args,omitempty"`
}
type controlReply struct {
	Status    *cli.Status   `json:"status,omitempty"`
	Workspace c.WorkspaceID `json:"workspace_id,omitempty"`
	Error     *c.Fault      `json:"error,omitempty"`
}

type controlServer struct {
	creds  *credentials
	status func() cli.Status
	stop   context.CancelFunc
	force  func(context.Context, cli.Removal) error
}

// Restrict the CLI parser used on the parent to one privileged local action.
type removalOnly struct {
	force func(context.Context, cli.Removal) error
}

func (removalOnly) Start(context.Context) error { return c.Failure(c.Forbidden) }
func (removalOnly) Stop(context.Context) error  { return c.Failure(c.Forbidden) }
func (removalOnly) Status(context.Context) (cli.Status, error) {
	return cli.Status{}, c.Failure(c.Forbidden)
}

func (removalOnly) RegisterManager(context.Context, cli.Registration) (c.WorkspaceID, error) {
	return "", c.Failure(c.Forbidden)
}

func (a removalOnly) ForceUnregister(ctx context.Context, r cli.Removal) error {
	return a.force(ctx, r)
}

func (s *controlServer) handle(ctx context.Context, q controlRequest) (controlReply, error) {
	var reply controlReply
	switch q.Op {
	case "register":
		if len(q.Args) != 0 {
			return reply, c.Failure(c.InvalidRequest)
		}
		id, err := s.creds.provision(ctx, cli.Registration{ID: q.ID, Project: q.Project})
		return controlReply{Workspace: id}, err
	case "force":
		if q.Project != "" || q.ID != "" || len(q.Args) < 2 || q.Args[0] != "worker" || q.Args[1] != "unregister" || s.force == nil {
			return reply, c.Failure(c.Forbidden)
		}
		parser := cli.CLI{Control: removalOnly{s.force}, Out: io.Discard, Confirm: s.creds.confirm}
		return reply, parser.Run(ctx, q.Args)
	case "status", "stop":
		if q.Project != "" || q.ID != "" || len(q.Args) != 0 {
			return reply, c.Failure(c.InvalidRequest)
		}
		if q.Op == "status" {
			v := s.status()
			reply.Status = &v
		}
		return reply, nil
	default:
		return reply, c.Failure(c.Forbidden)
	}
}

func (s *controlServer) serveConn(parent context.Context, conn net.Conn) {
	defer conn.Close()
	ctx, cancel := context.WithTimeout(parent, 60*time.Second)
	defer cancel()
	stop := context.AfterFunc(ctx, func() { conn.Close() })
	defer stop()
	raw, err := ipc.ReadFrame(conn, controlLimit)
	if err != nil {
		return
	}
	q, err := c.DecodeObject[controlRequest](raw)
	var reply controlReply
	if err == nil {
		reply, err = s.handle(ctx, q)
	}
	if err != nil {
		var fault *c.Fault
		code := c.Internal
		if errors.As(err, &fault) {
			code = fault.Code
		}
		reply = controlReply{Error: c.Failure(code)}
	}
	body, err := json.Marshal(reply)
	if err == nil {
		_ = ipc.WriteFrame(conn, body, controlLimit)
	}
	if q.Op == "stop" && reply.Error == nil {
		s.stop()
	}
}

func (s *controlServer) serve(ctx context.Context, ln net.Listener) error {
	var wg sync.WaitGroup
	defer wg.Wait()
	ctx, cancel := context.WithCancel(ctx)
	defer cancel()
	stop := context.AfterFunc(ctx, func() { ln.Close() })
	defer stop()
	for {
		conn, err := ln.Accept()
		if err != nil {
			if ctx.Err() != nil {
				return nil
			}
			return err
		}
		wg.Go(func() { s.serveConn(ctx, conn) })
	}
}

// Only called in the private instance directory under the parent lock (or by
// its sole child after the previous child has been reaped).
func clearStaleSocket(path string) error {
	st, err := os.Lstat(path)
	if errors.Is(err, os.ErrNotExist) {
		return nil
	}
	if err != nil {
		return err
	}
	if st.Mode()&os.ModeSocket == 0 {
		return c.Failure(c.Conflict)
	}
	conn, err := net.DialTimeout("unix", path, time.Second)
	if err == nil {
		conn.Close()
		return c.Failure(c.Conflict)
	}
	if !errors.Is(err, syscall.ECONNREFUSED) {
		return err
	}
	current, err := os.Lstat(path)
	if err != nil || !os.SameFile(st, current) {
		return c.Failure(c.Conflict)
	}
	return os.Remove(path)
}

func controlCall(ctx context.Context, root string, q controlRequest) (controlReply, error) {
	var none controlReply
	body, err := json.Marshal(q)
	if err != nil {
		return none, err
	}
	conn, err := (&net.Dialer{Timeout: time.Second}).DialContext(ctx, "unix", filepath.Join(root, "run", "control.sock"))
	if err != nil {
		return none, err
	}
	defer conn.Close()
	stop := context.AfterFunc(ctx, func() { conn.Close() })
	defer stop()
	conn.SetDeadline(time.Now().Add(65 * time.Second))
	if err = ipc.WriteFrame(conn, body, controlLimit); err != nil {
		return none, c.Failure(c.OutcomeUnknown)
	}
	raw, err := ipc.ReadFrame(conn, controlLimit)
	if err != nil {
		return none, c.Failure(c.OutcomeUnknown)
	}
	result, err := c.DecodeObject[controlReply](raw)
	if err != nil {
		return none, c.Failure(c.OutcomeUnknown)
	}
	if result.Error != nil {
		return none, c.Failure(result.Error.Code)
	}
	return result, nil
}

func waitUnlocked(ctx context.Context, root string) error {
	f, err := os.Open(filepath.Join(root, "run", "relay.lock"))
	if errors.Is(err, os.ErrNotExist) {
		return nil
	}
	if err != nil {
		return err
	}
	defer f.Close()
	for {
		err = syscall.Flock(int(f.Fd()), syscall.LOCK_SH|syscall.LOCK_NB)
		if !errors.Is(err, syscall.EWOULDBLOCK) {
			return err
		}
		select {
		case <-ctx.Done():
			return ctx.Err()
		case <-time.After(50 * time.Millisecond):
		}
	}
}

func startBackground(ctx context.Context, root string) error {
	path, err := os.Executable()
	if err != nil {
		return err
	}
	proc := exec.Command(path, "run")
	proc.SysProcAttr = &syscall.SysProcAttr{Setsid: true}
	if err = proc.Start(); err != nil {
		return err
	}
	exited := make(chan error, 1)
	go func() { exited <- proc.Wait() }()
	ctx, cancel := context.WithTimeout(ctx, 30*time.Second)
	defer cancel()
	for {
		select {
		case err := <-exited:
			if err != nil {
				return err
			}
			return c.Failure(c.Unavailable)
		case <-ctx.Done():
			_ = proc.Process.Signal(syscall.SIGTERM)
			return ctx.Err()
		case <-time.After(50 * time.Millisecond):
			r, err := controlCall(ctx, root, controlRequest{Op: "status"})
			if err == nil && r.Status != nil && r.Status.CorePID == proc.Process.Pid && r.Status.CommunicationPID > 0 {
				return nil
			}
		}
	}
}

func runCLI(ctx context.Context, args []string) error {
	root, err := instanceRoot()
	if err != nil {
		return err
	}
	if len(args) >= 2 && args[0] == "worker" && args[1] == "unregister" {
		// Save a stable key before the parent can display the confirmation or commit.
		key := rand.Text()
		supplied := false
		for i, arg := range args {
			k, v, hasValue := strings.Cut(arg, "=")
			if k != "--request-id" && k != "-request-id" {
				continue
			}
			if supplied {
				return c.Failure(c.InvalidRequest)
			}
			supplied = true
			if !hasValue && i+1 < len(args) {
				v = args[i+1]
			}
			if strings.TrimSpace(v) == "" {
				return c.Failure(c.InvalidRequest)
			}
			key = v
		}
		if !supplied {
			args = append(args, "--request-id="+key)
		}
		if _, err = fmt.Fprintf(os.Stdout, "request_id=%q\n", key); err != nil {
			return err
		}
		_, err = controlCall(ctx, root, controlRequest{Op: "force", Args: args})
		return err
	}
	if len(args) != 1 {
		return c.Failure(c.InvalidRequest)
	}
	switch args[0] {
	case "status":
		reply, err := controlCall(ctx, root, controlRequest{Op: "status"})
		if err != nil {
			return err
		}
		if reply.Status == nil {
			return c.Failure(c.Unavailable)
		}
		_, err = fmt.Fprintf(os.Stdout, "core_pid=%d communication_pid=%d\n", reply.Status.CorePID, reply.Status.CommunicationPID)
		return err
	case "stop", "restart":
		stop, cancel := context.WithTimeout(ctx, 20*time.Second)
		defer cancel()
		if _, err = controlCall(stop, root, controlRequest{Op: "stop"}); err != nil && !errors.Is(err, os.ErrNotExist) && !errors.Is(err, syscall.ECONNREFUSED) {
			return err
		}
		if err = waitUnlocked(stop, root); err != nil || args[0] == "stop" {
			return err
		}
		fallthrough
	case "start":
		return startBackground(ctx, root)
	default:
		return c.Failure(c.InvalidRequest)
	}
}
