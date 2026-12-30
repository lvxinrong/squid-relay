package supervisor

import (
	"context"
	"errors"
	"fmt"
	"io"
	"log/slog"
	"net"
	"os"
	"os/exec"
	"path/filepath"
	"sync"
	"syscall"
	"time"

	"github.com/lvxinrong/squid-relay/internal/contract"
	"github.com/lvxinrong/squid-relay/internal/ipc"
)

var (
	// ErrInvalidConfig is returned before a parent starts resources when a
	// required path, handler, callback, timeout or backoff value is invalid.
	ErrInvalidConfig = errors.New("supervisor: invalid configuration")
	// ErrStartTimeout means no expected child connected and attached before
	// StartTimeout.
	ErrStartTimeout = errors.New("supervisor: child did not connect before start timeout")
	// ErrSocketPathOccupied means the configured socket path cannot be safely
	// replaced: it is a non-socket file, a live listener still answers, or its
	// residual identity could not be confirmed. The existing path is preserved.
	ErrSocketPathOccupied = errors.New("supervisor: socket path is occupied or not safely replaceable")
)

var errGenerationSkipped = errors.New("supervisor: connection generation skipped")

// ChildSpec describes the executable launched by the parent. Env uses
// os/exec semantics: nil inherits the current environment; a non-nil slice is
// supplied exactly as given. Stdout and Stderr default to os.DevNull.
type ChildSpec struct {
	Path   string
	Args   []string
	Env    []string
	Dir    string
	Stdout io.Writer
	Stderr io.Writer
}

// RequestHandler receives a request already attributed by the trusted
// transport envelope: caller and RequestMeta came from the trusted local
// ingress, while epoch was assigned by this parent. Callers that may block on
// Core submission must attach epoch to the event and check Parent.IsCurrent
// before committing it. Handlers run concurrently with IPC reads, so a blocked
// submission never stops response reads.
type RequestHandler func(ctx context.Context, epoch uint64, caller contract.Caller, meta ipc.RequestMeta, req contract.Request) ([]byte, error)

type ParentConfig struct {
	LockPath   string
	SocketPath string
	Child      ChildSpec
	Handler    RequestHandler
	Logger     *slog.Logger

	// OnConnected is called synchronously, in generation order, after the
	// connection's IPC read loop exists and before inbound requests for this
	// epoch are admitted. The link context is canceled when the generation is
	// invalidated. A nil error publishes the epoch; an error triggers cleanup.
	OnConnected func(link context.Context, epoch uint64, conn *ipc.Conn) error
	// OnDisconnected is called synchronously after the generation's admission
	// is closed and its link canceled. It must use its own cleanup context,
	// never the canceled link context. A nil OnConnected requires nil here too.
	OnDisconnected func(epoch uint64) error

	MaxFrameBytes   uint32
	WriteTimeout    time.Duration
	Backoff         BackoffPolicy
	StableAfter     time.Duration
	StartTimeout    time.Duration
	ShutdownTimeout time.Duration
}

// Status is diagnostic state safe to expose to relay status. It contains no
// request payloads or process environment.
type Status struct {
	LockPath   string
	SocketPath string
	ChildPID   int
	Epoch      uint64
	Connected  bool
	Launches   int
	Restarts   int
	Stopping   bool
}

type acceptedConn struct {
	conn *net.UnixConn
	pid  int
}

type generationRef struct {
	cancel context.CancelFunc
}

type generation struct {
	conn     *ipc.Conn
	epoch    uint64
	link     context.Context
	cancel   context.CancelFunc
	ref      *generationRef
	gate     chan struct{}
	gateOnce sync.Once
}

func (g *generation) openAdmission() {
	g.gateOnce.Do(func() { close(g.gate) })
}

// Parent holds (or borrows) the instance lock and socket, launches exactly one
// child at a time, and accepts only connections whose Unix peer PID is that
// child.
type Parent struct {
	cfg        ParentConfig
	lock       *InstanceLock
	ownsLock   bool
	listener   *net.UnixListener
	socketInfo os.FileInfo

	acceptCh   chan acceptedConn
	acceptStop chan struct{}
	acceptOnce sync.Once
	acceptWG   sync.WaitGroup

	stopCh   chan struct{}
	stopOnce sync.Once
	done     chan struct{}
	readyCh  chan struct{}

	mu         sync.RWMutex
	conn       *ipc.Conn
	epoch      uint64
	nextEpoch  uint64
	currentGen *generationRef
	childPID   int
	launches   int
	stopping   bool
	err        error
}

func cloneStrings(in []string) []string {
	if in == nil {
		return nil
	}
	out := make([]string, len(in))
	copy(out, in)
	return out
}

func normalizeParentConfig(cfg ParentConfig) (ParentConfig, error) {
	if cfg.LockPath == "" || cfg.SocketPath == "" || cfg.Child.Path == "" || cfg.Handler == nil {
		return ParentConfig{}, fmt.Errorf("%w: required path or handler", ErrInvalidConfig)
	}
	if cfg.LockPath == cfg.SocketPath {
		return ParentConfig{}, fmt.Errorf("%w: lock and socket paths must differ", ErrInvalidConfig)
	}
	if (cfg.OnConnected == nil) != (cfg.OnDisconnected == nil) {
		return ParentConfig{}, fmt.Errorf("%w: lifecycle callbacks must be set together", ErrInvalidConfig)
	}
	if cfg.StartTimeout < 0 || cfg.ShutdownTimeout < 0 || cfg.StableAfter < 0 || cfg.WriteTimeout < 0 {
		return ParentConfig{}, fmt.Errorf("%w: negative timeout", ErrInvalidConfig)
	}
	if cfg.MaxFrameBytes == 0 {
		cfg.MaxFrameBytes = ipc.DefaultMaxFrameBytes
	}
	if cfg.StartTimeout == 0 {
		cfg.StartTimeout = DefaultStartTimeout
	}
	if cfg.ShutdownTimeout == 0 {
		cfg.ShutdownTimeout = DefaultShutdownTimeout
	}
	if cfg.StableAfter == 0 {
		cfg.StableAfter = DefaultStableAfter
	}
	if cfg.WriteTimeout == 0 {
		cfg.WriteTimeout = ipc.DefaultWriteTimeout
	}
	backoff, err := cfg.Backoff.withDefaults()
	if err != nil {
		return ParentConfig{}, err
	}
	cfg.Backoff = backoff
	cfg.Child.Args = cloneStrings(cfg.Child.Args)
	cfg.Child.Env = cloneStrings(cfg.Child.Env)
	if cfg.Logger == nil {
		cfg.Logger = slog.New(slog.NewJSONHandler(io.Discard, nil))
	}
	return cfg, nil
}

// StartParent acquires and owns the instance lock. It preserves the original
// standalone entry behavior: Stop and startup failure release that lock.
func StartParent(ctx context.Context, cfg ParentConfig) (*Parent, error) {
	if ctx == nil {
		ctx = context.Background()
	}
	if err := ctx.Err(); err != nil {
		return nil, err
	}
	normalized, err := normalizeParentConfig(cfg)
	if err != nil {
		return nil, err
	}
	lock, err := AcquireInstanceLock(normalized.LockPath)
	if err != nil {
		// No socket operation happens before the lock is held.
		return nil, err
	}
	return startParent(ctx, normalized, lock, true)
}

// StartParentLocked borrows lock from main. The lock must be live and name the
// same file as cfg.LockPath, and both lifecycle callbacks are required. This
// parent never closes or releases the borrowed lock on startup failure, Stop
// or fatal exit; main retains that responsibility.
func StartParentLocked(ctx context.Context, cfg ParentConfig, lock *InstanceLock) (*Parent, error) {
	if ctx == nil {
		ctx = context.Background()
	}
	normalized, err := normalizeParentConfig(cfg)
	if err != nil {
		return nil, err
	}
	if normalized.OnConnected == nil || normalized.OnDisconnected == nil {
		return nil, fmt.Errorf("%w: borrowed lock requires OnConnected and OnDisconnected", ErrInvalidConfig)
	}
	if err := validateBorrowedLock(lock, normalized.LockPath); err != nil {
		return nil, err
	}
	if err := ctx.Err(); err != nil {
		return nil, err
	}
	return startParent(ctx, normalized, lock, false)
}

func startParent(ctx context.Context, cfg ParentConfig, lock *InstanceLock, ownsLock bool) (*Parent, error) {
	if err := ctx.Err(); err != nil {
		if ownsLock {
			_ = lock.Close()
		}
		return nil, err
	}
	listener, socketInfo, err := listenPrivateSocket(cfg.SocketPath)
	if err != nil {
		if ownsLock {
			_ = lock.Close()
		}
		return nil, err
	}
	p := &Parent{
		cfg:        cfg,
		lock:       lock,
		ownsLock:   ownsLock,
		listener:   listener,
		socketInfo: socketInfo,
		acceptCh:   make(chan acceptedConn, 32),
		acceptStop: make(chan struct{}),
		stopCh:     make(chan struct{}),
		done:       make(chan struct{}),
		readyCh:    make(chan struct{}, 1),
	}
	p.acceptWG.Add(1)
	go p.acceptLoop()
	go p.manage()

	timer := time.NewTimer(cfg.StartTimeout)
	defer timer.Stop()
	for {
		select {
		case <-p.readyCh:
			status := p.Status()
			if status.Connected && !status.Stopping {
				return p, nil
			}
		case <-p.done:
			err := p.Err()
			if err == nil {
				err = errors.New("supervisor: stopped before child connected")
			}
			return nil, err
		case <-ctx.Done():
			p.signalStop()
			<-p.done
			return nil, ctx.Err()
		case <-timer.C:
			p.signalStop()
			<-p.done
			return nil, ErrStartTimeout
		}
	}
}

func listenPrivateSocket(path string) (*net.UnixListener, os.FileInfo, error) {
	if err := os.MkdirAll(filepath.Dir(path), 0o700); err != nil {
		return nil, nil, err
	}
	if info, err := os.Lstat(path); err == nil {
		if info.Mode()&os.ModeSocket == 0 {
			return nil, nil, fmt.Errorf("%w: %s", ErrSocketPathOccupied, path)
		}
		if err := removeStaleSocket(path, info); err != nil {
			return nil, nil, err
		}
	} else if !errors.Is(err, os.ErrNotExist) {
		return nil, nil, err
	}
	addr, err := net.ResolveUnixAddr("unix", path)
	if err != nil {
		return nil, nil, err
	}
	listener, err := net.ListenUnix("unix", addr)
	if err != nil {
		return nil, nil, err
	}
	listener.SetUnlinkOnClose(false)
	if err := os.Chmod(path, 0o600); err != nil {
		_ = listener.Close()
		_ = os.Remove(path)
		return nil, nil, err
	}
	info, err := os.Lstat(path)
	if err != nil {
		_ = listener.Close()
		_ = os.Remove(path)
		return nil, nil, err
	}
	return listener, info, nil
}

// removeStaleSocket proves that an existing socket path has no listener before
// removing it. A successful probe, an inconclusive probe error, or a changed
// path identity all leave the path untouched and refuse startup.
func removeStaleSocket(path string, initial os.FileInfo) error {
	probeErr := probeUnixSocket(path)
	if probeErr == nil {
		return fmt.Errorf("%w: socket has a live listener: %s", ErrSocketPathOccupied, path)
	}
	if !errors.Is(probeErr, syscall.ECONNREFUSED) {
		return fmt.Errorf("%w: cannot confirm socket is stale: %s", ErrSocketPathOccupied, path)
	}
	current, err := os.Lstat(path)
	if err != nil || current.Mode()&os.ModeSocket == 0 || !os.SameFile(initial, current) {
		return fmt.Errorf("%w: socket identity changed before cleanup: %s", ErrSocketPathOccupied, path)
	}
	return os.Remove(path)
}

func probeUnixSocket(path string) error {
	dialer := net.Dialer{Timeout: 500 * time.Millisecond}
	conn, err := dialer.Dial("unix", path)
	if err != nil {
		return err
	}
	return conn.Close()
}

func (p *Parent) acceptLoop() {
	defer p.acceptWG.Done()
	for {
		conn, err := p.listener.AcceptUnix()
		if err != nil {
			select {
			case <-p.acceptStop:
				return
			default:
			}
			if errors.Is(err, net.ErrClosed) {
				return
			}
			p.cfg.Logger.Warn("communication socket accept failed")
			continue
		}
		pid, err := peerPID(conn)
		if err != nil {
			_ = conn.Close()
			continue
		}
		event := acceptedConn{conn: conn, pid: pid}
		select {
		case p.acceptCh <- event:
		case <-p.acceptStop:
			_ = conn.Close()
			return
		default:
			_ = conn.Close()
		}
	}
}

func (p *Parent) stopAccepting() {
	p.acceptOnce.Do(func() {
		close(p.acceptStop)
		_ = p.listener.Close()
	})
}

func (p *Parent) signalStop() {
	p.stopOnce.Do(func() {
		p.mu.Lock()
		p.stopping = true
		p.epoch = 0
		ref := p.currentGen
		p.mu.Unlock()
		if ref != nil {
			ref.cancel()
		}
		close(p.stopCh)
	})
}

func (p *Parent) notifyReady() {
	select {
	case p.readyCh <- struct{}{}:
	default:
	}
}

func (p *Parent) currentChildPID() int {
	p.mu.RLock()
	defer p.mu.RUnlock()
	return p.childPID
}

func (p *Parent) isStopping() bool {
	p.mu.RLock()
	defer p.mu.RUnlock()
	return p.stopping
}

func (p *Parent) setFatal(err error) {
	p.mu.Lock()
	if p.err == nil {
		p.err = err
	}
	p.epoch = 0
	p.mu.Unlock()
	p.cfg.Logger.Error("relay supervisor stopped", "error", err)
}

// invalidateGeneration closes admission for gen before calling detached
// cleanup. It clears the published generation under the lock, cancels the
// link, releases waiting inbound handlers and closes the IPC connection.
func (p *Parent) invalidateGeneration(gen *generation) {
	if gen == nil {
		return
	}
	p.mu.Lock()
	if p.currentGen == gen.ref {
		p.currentGen = nil
		if p.conn == gen.conn {
			p.conn = nil
			p.epoch = 0
		}
	}
	p.mu.Unlock()
	gen.cancel()
	gen.openAdmission()
	if gen.conn != nil {
		_ = gen.conn.Close()
	}
}

func (p *Parent) notifyDisconnected(epoch uint64) error {
	if p.cfg.OnDisconnected == nil {
		return nil
	}
	if err := p.cfg.OnDisconnected(epoch); err != nil {
		return fmt.Errorf("supervisor: detach epoch %d: %w", epoch, err)
	}
	return nil
}

// retireGeneration invalidates gen and then waits for the synchronous detach
// callback. No next generation is attempted when this returns an error.
func (p *Parent) retireGeneration(gen *generation) error {
	if gen == nil {
		return nil
	}
	p.invalidateGeneration(gen)
	return p.notifyDisconnected(gen.epoch)
}

// attachGeneration creates the connection, runs OnConnected synchronously
// without holding the Parent mutex, and publishes the epoch only when the
// callback succeeds while the link, connection, child and stop state still
// allow it. Failure always runs detached cleanup once if OnConnected ran.
func (p *Parent) attachGeneration(event acceptedConn) (gen *generation, attachErr error, detachErr error) {
	p.mu.Lock()
	if p.stopping || p.childPID == 0 || p.childPID != event.pid || p.currentGen != nil {
		p.mu.Unlock()
		_ = event.conn.Close()
		return nil, errGenerationSkipped, nil
	}
	p.nextEpoch++
	epoch := p.nextEpoch
	link, cancel := context.WithCancel(context.Background())
	ref := &generationRef{cancel: cancel}
	p.currentGen = ref
	p.mu.Unlock()

	gate := make(chan struct{})
	gen = &generation{epoch: epoch, link: link, cancel: cancel, ref: ref, gate: gate}
	conn, err := ipc.NewConn(event.conn, ipc.Config{
		MaxFrameBytes: p.cfg.MaxFrameBytes,
		WriteTimeout:  p.cfg.WriteTimeout,
		LocalCallers:  []contract.Caller{contract.Core},
		RemoteCallers: []contract.Caller{contract.Plugin, contract.Adapter, contract.Manager},
		MetaHandler: func(ctx context.Context, caller contract.Caller, meta ipc.RequestMeta, req contract.Request) ([]byte, error) {
			select {
			case <-gate:
			case <-ctx.Done():
				return nil, contract.Failure(contract.Unavailable)
			}
			if !p.IsCurrent(epoch) {
				return nil, contract.Failure(contract.Unavailable)
			}
			return p.cfg.Handler(ctx, epoch, caller, meta, req)
		},
	})
	if err != nil {
		p.mu.Lock()
		if p.currentGen == ref {
			p.currentGen = nil
		}
		p.mu.Unlock()
		cancel()
		gen.openAdmission()
		_ = event.conn.Close()
		return nil, fmt.Errorf("supervisor: create connection epoch %d: %w", epoch, err), nil
	}
	gen.conn = conn
	go func() {
		select {
		case <-conn.Done():
			cancel()
		case <-link.Done():
		}
	}()

	select {
	case <-conn.Done():
		p.invalidateGeneration(gen)
		return nil, context.Canceled, nil
	default:
	}
	if link.Err() != nil || p.isStopping() {
		p.invalidateGeneration(gen)
		return nil, context.Canceled, nil
	}

	if p.cfg.OnConnected != nil {
		attachErr = p.cfg.OnConnected(link, epoch, conn)
	}
	if attachErr == nil {
		if err := link.Err(); err != nil {
			attachErr = err
		} else if p.isStopping() {
			attachErr = context.Canceled
		}
	}
	if attachErr != nil {
		p.invalidateGeneration(gen)
		detachErr = p.notifyDisconnected(epoch)
		return nil, fmt.Errorf("supervisor: attach epoch %d: %w", epoch, attachErr), detachErr
	}

	p.mu.Lock()
	publish := !p.stopping && p.currentGen == ref && p.childPID == event.pid && link.Err() == nil
	if publish {
		select {
		case <-conn.Done():
			publish = false
		default:
			p.conn = conn
			p.epoch = epoch
		}
	}
	p.mu.Unlock()
	if !publish {
		p.invalidateGeneration(gen)
		detachErr = p.notifyDisconnected(epoch)
		return nil, fmt.Errorf("supervisor: attach epoch %d: %w", epoch, context.Canceled), detachErr
	}

	gen.openAdmission()
	p.cfg.Logger.Info("communication connection active", "epoch", epoch, "pid", event.pid)
	p.notifyReady()
	return gen, nil, nil
}

// manage owns the single connection-management state machine. Callbacks run
// serially here, never while holding Parent.mu and never inside the IPC read
// loop. The next generation is considered only after the prior detach returns.
func (p *Parent) manage() {
	var (
		cmd          *exec.Cmd
		waitCh       chan error
		gen          *generation
		connDone     <-chan struct{}
		failures     int
		restartTimer *time.Timer
		restartC     <-chan time.Time
		stableTimer  *time.Timer
		stableC      <-chan time.Time
		termTimer    *time.Timer
		termC        <-chan time.Time
	)
	stopTimer := func(t **time.Timer, c *<-chan time.Time) {
		if *t != nil {
			(*t).Stop()
			*t = nil
		}
		*c = nil
	}
	signalTerminate := func() {
		if cmd == nil || termTimer != nil {
			return
		}
		_ = cmd.Process.Signal(syscall.SIGTERM)
		termTimer = time.NewTimer(p.cfg.ShutdownTimeout)
		termC = termTimer.C
	}
	launch := func() error {
		c := exec.Command(p.cfg.Child.Path, p.cfg.Child.Args...)
		if p.cfg.Child.Env != nil {
			c.Env = p.cfg.Child.Env
		}
		c.Dir = p.cfg.Child.Dir
		c.Stdout = p.cfg.Child.Stdout
		c.Stderr = p.cfg.Child.Stderr
		if err := c.Start(); err != nil {
			return err
		}
		ch := make(chan error, 1)
		go func() { ch <- c.Wait() }()
		cmd = c
		waitCh = ch
		p.mu.Lock()
		p.childPID = c.Process.Pid
		p.launches++
		launchNumber := p.launches
		p.mu.Unlock()
		p.cfg.Logger.Info("communication child started", "pid", c.Process.Pid, "launch", launchNumber)
		return nil
	}
	defer func() {
		// Defensive last resort: no return path may leave a child running or
		// unreaped. Normal shutdown paths set cmd/waitCh to nil first.
		if cmd != nil && waitCh != nil {
			_ = cmd.Process.Kill()
			<-waitCh
		}
		stopTimer(&restartTimer, &restartC)
		stopTimer(&stableTimer, &stableC)
		stopTimer(&termTimer, &termC)
		p.finish()
	}()

	if !p.isStopping() {
		if err := launch(); err != nil {
			p.setFatal(fmt.Errorf("supervisor: start communication child: %w", err))
			return
		}
	} else {
		return
	}

	for {
		select {
		case <-p.stopCh:
			if gen != nil {
				if err := p.retireGeneration(gen); err != nil {
					p.setFatal(err)
				}
				gen = nil
				connDone = nil
			}
			p.stopAccepting()
			if cmd != nil && waitCh != nil {
				_ = cmd.Process.Signal(syscall.SIGTERM)
				select {
				case <-waitCh:
				case <-time.After(p.cfg.ShutdownTimeout):
					_ = cmd.Process.Kill()
					<-waitCh
				}
				cmd = nil
				waitCh = nil
			}
			return

		case event := <-p.acceptCh:
			if p.isStopping() || cmd == nil || p.currentChildPID() == 0 || event.pid != p.currentChildPID() {
				_ = event.conn.Close()
				continue
			}
			// A replacement connection may not publish its generation until
			// the current one has been invalidated and synchronously detached.
			if gen != nil {
				if err := p.retireGeneration(gen); err != nil {
					p.setFatal(err)
					_ = event.conn.Close()
					return
				}
				gen = nil
				connDone = nil
				stopTimer(&stableTimer, &stableC)
			}
			if p.isStopping() || cmd == nil || p.currentChildPID() != event.pid {
				_ = event.conn.Close()
				continue
			}
			if termTimer != nil {
				_ = event.conn.Close()
				continue
			}
			newGen, attachErr, detachErr := p.attachGeneration(event)
			if detachErr != nil {
				p.setFatal(detachErr)
				return
			}
			if newGen == nil {
				if !errors.Is(attachErr, errGenerationSkipped) {
					p.cfg.Logger.Warn("communication attach failed", "error", attachErr)
					if !p.isStopping() {
						signalTerminate()
					}
				}
				continue
			}
			gen = newGen
			connDone = gen.conn.Done()
			stopTimer(&stableTimer, &stableC)
			stableTimer = time.NewTimer(p.cfg.StableAfter)
			stableC = stableTimer.C

		case <-connDone:
			connDone = nil
			if gen == nil {
				continue
			}
			current := gen
			gen = nil
			stopTimer(&stableTimer, &stableC)
			if err := p.retireGeneration(current); err != nil {
				p.setFatal(err)
				return
			}
			if p.isStopping() {
				continue
			}
			signalTerminate()

		case exitErr := <-waitCh:
			waitCh = nil
			cmd = nil
			if gen != nil {
				current := gen
				gen = nil
				connDone = nil
				stopTimer(&stableTimer, &stableC)
				if err := p.retireGeneration(current); err != nil {
					p.setFatal(err)
				}
			}
			stopTimer(&termTimer, &termC)
			p.mu.Lock()
			p.childPID = 0
			p.conn = nil
			p.epoch = 0
			launchCount := p.launches
			p.mu.Unlock()
			if p.Err() != nil || p.isStopping() {
				return
			}
			failures++
			delay := p.cfg.Backoff.Delay(failures)
			attrs := []any{"launch", launchCount, "retry_in", delay.String(), "consecutive_failures", failures}
			if exitErr != nil {
				attrs = append(attrs, "exit", exitErr.Error())
			}
			p.cfg.Logger.Warn("communication child exited; restart scheduled", attrs...)
			restartTimer = time.NewTimer(delay)
			restartC = restartTimer.C

		case <-restartC:
			restartC = nil
			restartTimer = nil
			if p.isStopping() {
				return
			}
			if err := launch(); err != nil {
				p.setFatal(fmt.Errorf("supervisor: restart communication child: %w", err))
				return
			}

		case <-stableC:
			stableC = nil
			stableTimer = nil
			if failures != 0 {
				failures = 0
				p.cfg.Logger.Info("communication child stable; backoff reset", "pid", p.currentChildPID())
			}

		case <-termC:
			termC = nil
			termTimer = nil
			if cmd != nil {
				_ = cmd.Process.Kill()
			}
		}
	}
}

func (p *Parent) finish() {
	p.stopAccepting()
	p.acceptWG.Wait()
	for {
		select {
		case event := <-p.acceptCh:
			_ = event.conn.Close()
		default:
			goto drained
		}
	}
drained:
	p.mu.Lock()
	conn := p.conn
	ref := p.currentGen
	p.conn = nil
	p.currentGen = nil
	p.epoch = 0
	p.childPID = 0
	p.mu.Unlock()
	if ref != nil {
		ref.cancel()
	}
	if conn != nil {
		_ = conn.Close()
	}
	_ = p.removeOwnSocket()
	if p.ownsLock {
		_ = p.lock.Close()
	}
	close(p.done)
}

func (p *Parent) removeOwnSocket() error {
	if p.socketInfo == nil {
		return nil
	}
	info, err := os.Lstat(p.cfg.SocketPath)
	if err != nil {
		if errors.Is(err, os.ErrNotExist) {
			return nil
		}
		return err
	}
	if !os.SameFile(p.socketInfo, info) {
		return nil
	}
	return os.Remove(p.cfg.SocketPath)
}

// Stop requests shutdown, closes admission and cancels the current link,
// synchronously detaches the generation, stops accepting, terminates and
// reaps the child, removes this instance's socket and then releases the lock
// only if this Parent acquired it itself. A borrowed lock remains held.
func (p *Parent) Stop(ctx context.Context) error {
	if ctx == nil {
		ctx = context.Background()
	}
	p.signalStop()
	select {
	case <-p.done:
		return p.Err()
	case <-ctx.Done():
		return ctx.Err()
	}
}

// Done closes after shutdown cleanup, including child reap, socket removal
// and (for self-owned locks) lock release.
func (p *Parent) Done() <-chan struct{} { return p.done }

// Err reports a fatal launch, callback or listener failure. A normal Stop
// returns nil.
func (p *Parent) Err() error {
	p.mu.RLock()
	defer p.mu.RUnlock()
	return p.err
}

// Status snapshots the lifecycle state without changing it. Connected is true
// only after OnConnected succeeded and the epoch was published.
func (p *Parent) Status() Status {
	p.mu.RLock()
	defer p.mu.RUnlock()
	restarts := 0
	if p.launches > 0 {
		restarts = p.launches - 1
	}
	return Status{
		LockPath:   p.cfg.LockPath,
		SocketPath: p.cfg.SocketPath,
		ChildPID:   p.childPID,
		Epoch:      p.epoch,
		Connected:  p.conn != nil,
		Launches:   p.launches,
		Restarts:   restarts,
		Stopping:   p.stopping,
	}
}

// CurrentEpoch returns the published connection generation, or zero while no
// generation is published or while stopping.
func (p *Parent) CurrentEpoch() uint64 {
	p.mu.RLock()
	defer p.mu.RUnlock()
	return p.epoch
}

// IsCurrent reports whether epoch still names the current published live
// connection of the current child. Queued Core submissions must check this
// before commit.
func (p *Parent) IsCurrent(epoch uint64) bool {
	p.mu.RLock()
	defer p.mu.RUnlock()
	return epoch != 0 && !p.stopping && p.epoch == epoch && p.conn != nil
}

// Exchange sends one already-encoded Core request on the current published
// child connection. It never retries or replays. No current connection reports
// UNAVAILABLE; losing a connection after dispatch reports OUTCOME_UNKNOWN to
// that caller.
func (p *Parent) Exchange(ctx context.Context, rawRequest []byte) ([]byte, error) {
	p.mu.RLock()
	if p.stopping {
		p.mu.RUnlock()
		return nil, contract.Failure(contract.Unavailable)
	}
	conn := p.conn
	p.mu.RUnlock()
	if conn == nil {
		return nil, contract.Failure(contract.Unavailable)
	}
	return conn.Exchange(ctx, contract.Core, rawRequest)
}

// Request encodes one Core request and returns either its result or the
// stable peer/transport fault. It uses the same no-retry Exchange path.
func (p *Parent) Request(ctx context.Context, id contract.RequestID, method contract.Method, payload any) ([]byte, error) {
	raw, err := contract.EncodeRequest(id, method, payload)
	if err != nil {
		return nil, err
	}
	response, err := p.Exchange(ctx, raw)
	if err != nil {
		return nil, err
	}
	decoded, err := contract.DecodeResponse(id, response)
	if err != nil {
		return nil, err
	}
	if decoded.Error != nil {
		return nil, decoded.Error
	}
	return decoded.Result, nil
}
