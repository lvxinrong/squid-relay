package supervisor_test

import (
	"bytes"
	"context"
	"errors"
	"io"
	"net"
	"os"
	"os/exec"
	"path/filepath"
	"strconv"
	"strings"
	"syscall"
	"testing"
	"time"

	"github.com/lvxinrong/squid-relay/internal/contract"
	"github.com/lvxinrong/squid-relay/internal/ipc"
	"github.com/lvxinrong/squid-relay/internal/supervisor"
)

func shortDir(t *testing.T) string {
	t.Helper()
	dir, err := os.MkdirTemp("", "rl104-")
	if err != nil {
		t.Fatal(err)
	}
	t.Cleanup(func() { _ = os.RemoveAll(dir) })
	return dir
}

func parentObservationHandler(_ context.Context, _ uint64, _ contract.Caller, _ ipc.RequestMeta, req contract.Request) ([]byte, error) {
	if req.Method != contract.Recover {
		return nil, contract.Failure(contract.InvalidRequest)
	}
	delivery, err := contract.DecodeObject[contract.Target](req.Payload)
	if err != nil {
		return nil, err
	}
	return contract.EncodeResult(req.ID, contract.Observation{
		DispatchID: delivery.DispatchID, Observation: "running",
	})
}

func testParentConfig(t *testing.T, mode string, values map[string]string) (supervisor.ParentConfig, string) {
	t.Helper()
	dir := shortDir(t)
	socket := filepath.Join(dir, "relay.sock")
	all := make(map[string]string, len(values)+1)
	for key, value := range values {
		all[key] = value
	}
	all[helperSocketEnv] = socket
	cfg := supervisor.ParentConfig{
		LockPath:   filepath.Join(dir, "relay.lock"),
		SocketPath: socket,
		Child:      helperChildSpec(mode, all),
		Handler:    parentObservationHandler,
	}
	return cfg, dir
}

func startParent(t *testing.T, cfg supervisor.ParentConfig) *supervisor.Parent {
	t.Helper()
	ctx, cancel := context.WithTimeout(context.Background(), 5*time.Second)
	defer cancel()
	parent, err := supervisor.StartParent(ctx, cfg)
	if err != nil {
		t.Fatal(err)
	}
	t.Cleanup(func() {
		stopCtx, stopCancel := context.WithTimeout(context.Background(), 4*time.Second)
		defer stopCancel()
		_ = parent.Stop(stopCtx)
	})
	return parent
}

func waitFor(t *testing.T, timeout time.Duration, description string, condition func() bool) {
	t.Helper()
	deadline := time.Now().Add(timeout)
	for {
		if condition() {
			return
		}
		if time.Now().After(deadline) {
			t.Fatalf("timed out waiting for %s", description)
		}
		time.Sleep(10 * time.Millisecond)
	}
}

func processAlive(pid int) bool {
	if pid <= 0 {
		return false
	}
	err := syscall.Kill(pid, 0)
	return err == nil || errors.Is(err, syscall.EPERM)
}

func requireFault(t *testing.T, err error, code contract.Code) {
	t.Helper()
	var fault *contract.Fault
	if !errors.As(err, &fault) || fault.Code != code {
		t.Fatalf("got %v, want fault %s", err, code)
	}
}

func decodeObservation(t *testing.T, raw []byte) contract.Observation {
	t.Helper()
	observation, err := contract.DecodeObject[contract.Observation](raw)
	if err != nil {
		t.Fatal(err)
	}
	return observation
}

func TestParentStartsOneChildExchangesAndReapsIt(t *testing.T) {
	cfg, _ := testParentConfig(t, "stay", nil)
	parent := startParent(t, cfg)
	status := parent.Status()
	if !status.Connected || status.ChildPID <= 0 || status.Epoch != 1 || status.Launches != 1 || status.Restarts != 0 {
		t.Fatalf("unexpected initial status: %+v", status)
	}
	if got := parent.CurrentEpoch(); got != status.Epoch {
		t.Fatalf("CurrentEpoch=%d, status epoch=%d", got, status.Epoch)
	}
	socketInfo, err := os.Lstat(cfg.SocketPath)
	if err != nil {
		t.Fatal(err)
	}
	if socketInfo.Mode()&os.ModeSocket == 0 || socketInfo.Mode().Perm() != 0o600 {
		t.Fatalf("socket mode=%v, want private socket", socketInfo.Mode())
	}
	if _, err := os.Stat(cfg.LockPath); err != nil {
		t.Fatalf("lock file missing while running: %v", err)
	}

	ctx, cancel := context.WithTimeout(context.Background(), 3*time.Second)
	defer cancel()
	raw, err := parent.Request(ctx, "Q-basic", contract.Recover, recoverTarget("D1"))
	if err != nil {
		t.Fatal(err)
	}
	if got := decodeObservation(t, raw); got.DispatchID != "D1" || got.Observation != "running" {
		t.Fatalf("observation=%+v", got)
	}

	pid := status.ChildPID
	stopCtx, stopCancel := context.WithTimeout(context.Background(), 3*time.Second)
	defer stopCancel()
	if err := parent.Stop(stopCtx); err != nil {
		t.Fatal(err)
	}
	select {
	case <-parent.Done():
	default:
		t.Fatal("Done not closed after Stop")
	}
	if processAlive(pid) {
		t.Fatalf("child pid %d still alive after Stop", pid)
	}
	if _, err := os.Lstat(cfg.SocketPath); !errors.Is(err, os.ErrNotExist) {
		t.Fatalf("socket after stop: %v", err)
	}
	if _, err := os.Stat(cfg.LockPath); err != nil {
		t.Fatalf("lock file should remain as an inode anchor: %v", err)
	}
	lock, err := supervisor.AcquireInstanceLock(cfg.LockPath)
	if err != nil {
		t.Fatalf("lock not released by Stop: %v", err)
	}
	if err := lock.Close(); err != nil {
		t.Fatal(err)
	}
}

func TestSecondInstanceCannotTakeLockOrCleanFirstSocket(t *testing.T) {
	cfg, _ := testParentConfig(t, "stay", nil)
	first := startParent(t, cfg)
	before, err := os.Lstat(cfg.SocketPath)
	if err != nil {
		t.Fatal(err)
	}
	lockBefore, err := os.ReadFile(cfg.LockPath)
	if err != nil {
		t.Fatal(err)
	}

	secondCtx, cancel := context.WithTimeout(context.Background(), 2*time.Second)
	defer cancel()
	second, err := supervisor.StartParent(secondCtx, cfg)
	if second != nil {
		_ = second.Stop(context.Background())
		t.Fatal("second instance unexpectedly started")
	}
	if !errors.Is(err, supervisor.ErrInstanceLocked) {
		t.Fatalf("second StartParent error=%v, want ErrInstanceLocked", err)
	}
	after, err := os.Lstat(cfg.SocketPath)
	if err != nil {
		t.Fatalf("second instance touched first socket: %v", err)
	}
	if !os.SameFile(before, after) {
		t.Fatal("second instance replaced the first instance's socket")
	}
	lockAfter, err := os.ReadFile(cfg.LockPath)
	if err != nil {
		t.Fatal(err)
	}
	if !bytes.Equal(lockBefore, lockAfter) {
		t.Fatalf("failed lock attempt changed lock file: before=%q after=%q", lockBefore, lockAfter)
	}

	ctx, cancel2 := context.WithTimeout(context.Background(), 3*time.Second)
	defer cancel2()
	raw, err := first.Request(ctx, "Q-first-still-alive", contract.Recover, recoverTarget("D1"))
	if err != nil {
		t.Fatal(err)
	}
	if got := decodeObservation(t, raw); got.Observation != "running" {
		t.Fatalf("first instance stopped serving: %+v", got)
	}
}

func TestUnexpectedChildExitsUseBoundedExponentialBackoff(t *testing.T) {
	dir := shortDir(t)
	socket := filepath.Join(dir, "relay.sock")
	startLog := filepath.Join(dir, "starts.log")
	trigger := filepath.Join(dir, "trigger")
	cfg := supervisor.ParentConfig{
		LockPath:   filepath.Join(dir, "relay.lock"),
		SocketPath: socket,
		Child: helperChildSpec("crash-after-connect", map[string]string{
			helperSocketEnv:   socket,
			helperStartLogEnv: startLog,
			helperTriggerEnv:  trigger,
		}),
		Handler:         parentObservationHandler,
		Backoff:         supervisor.BackoffPolicy{Initial: 100 * time.Millisecond, Max: 300 * time.Millisecond, Factor: 2},
		StableAfter:     10 * time.Second,
		ShutdownTimeout: 1 * time.Second,
	}
	parent := startParent(t, cfg)
	firstPID := parent.Status().ChildPID

	triggerAt := time.Now()
	if err := os.WriteFile(trigger, []byte("crash\n"), 0o600); err != nil {
		t.Fatal(err)
	}
	waitFor(t, 5*time.Second, "five child launches", func() bool {
		return len(readLaunchStarts(startLog)) >= 5
	})
	starts := readLaunchStarts(startLog)
	if starts[1].Sub(triggerAt) < 70*time.Millisecond {
		t.Fatalf("first restart too early: %v (want about 100ms)", starts[1].Sub(triggerAt))
	}
	if starts[2].Sub(starts[1]) < 170*time.Millisecond {
		t.Fatalf("second restart did not back off: %v (want about 200ms)", starts[2].Sub(starts[1]))
	}
	if starts[3].Sub(starts[2]) < 270*time.Millisecond {
		t.Fatalf("third restart did not reach cap: %v (want 300ms)", starts[3].Sub(starts[2]))
	}
	if starts[4].Sub(starts[3]) < 270*time.Millisecond {
		t.Fatalf("restart after cap was too early: %v (want 300ms)", starts[4].Sub(starts[3]))
	}
	status := parent.Status()
	if status.Launches < 5 {
		t.Fatalf("launches=%d, want at least 5", status.Launches)
	}
	if status.ChildPID != firstPID && processAlive(firstPID) {
		t.Fatalf("old child pid %d still alive during restart", firstPID)
	}

	stopCtx, cancel := context.WithTimeout(context.Background(), 3*time.Second)
	defer cancel()
	if err := parent.Stop(stopCtx); err != nil {
		t.Fatal(err)
	}
	finalStatus := parent.Status()
	if finalStatus.ChildPID != 0 && processAlive(finalStatus.ChildPID) {
		t.Fatalf("last child %d was not reaped", finalStatus.ChildPID)
	}
	countAtStop := len(readLaunchStarts(startLog))
	time.Sleep(400 * time.Millisecond)
	if after := len(readLaunchStarts(startLog)); after != countAtStop {
		t.Fatalf("supervisor relaunched after Stop: before=%d after=%d", countAtStop, after)
	}
}

func readLaunchStarts(path string) []time.Time {
	raw, err := os.ReadFile(path)
	if err != nil {
		return nil
	}
	var starts []time.Time
	for _, line := range strings.Split(string(raw), "\n") {
		fields := strings.Fields(line)
		if len(fields) < 2 {
			continue
		}
		nanos, err := strconv.ParseInt(fields[0], 10, 64)
		if err != nil {
			continue
		}
		starts = append(starts, time.Unix(0, nanos))
	}
	return starts
}

func TestDisconnectReturnsUnknownAndNewEpochDoesNotReplay(t *testing.T) {
	dir := shortDir(t)
	socket := filepath.Join(dir, "relay.sock")
	firstFile := filepath.Join(dir, "first")
	attempts := filepath.Join(dir, "attempts.log")
	cfg := supervisor.ParentConfig{
		LockPath:   filepath.Join(dir, "relay.lock"),
		SocketPath: socket,
		Child: helperChildSpec("drop-once", map[string]string{
			helperSocketEnv:    socket,
			helperFirstFileEnv: firstFile,
			helperAttemptsEnv:  attempts,
		}),
		Handler:     parentObservationHandler,
		Backoff:     supervisor.BackoffPolicy{Initial: 100 * time.Millisecond, Max: 500 * time.Millisecond, Factor: 2},
		StableAfter: 10 * time.Second,
	}
	parent := startParent(t, cfg)
	old := parent.Status()
	requestCtx, requestCancel := context.WithTimeout(context.Background(), 4*time.Second)
	defer requestCancel()
	_, err := parent.Request(requestCtx, "Q-drop", contract.Recover, recoverTarget("D1"))
	requireFault(t, err, contract.OutcomeUnknown)

	waitFor(t, 5*time.Second, "replacement child connection", func() bool {
		status := parent.Status()
		return status.Connected && status.Epoch > old.Epoch && status.ChildPID != old.ChildPID && status.ChildPID > 0
	})
	current := parent.Status()
	if current.Launches < 2 {
		t.Fatalf("launches=%d, want replacement", current.Launches)
	}
	if processAlive(old.ChildPID) {
		t.Fatalf("old child %d still alive", old.ChildPID)
	}
	if parent.IsCurrent(old.Epoch) || !parent.IsCurrent(current.Epoch) {
		t.Fatalf("epoch gate wrong: old=%d current=%d status=%+v", old.Epoch, current.Epoch, current)
	}
	attemptsBefore, err := os.ReadFile(attempts)
	if err != nil {
		t.Fatal(err)
	}
	if got := strings.Count(string(attemptsBefore), "attempt"); got != 1 {
		t.Fatalf("automatic replay happened: attempts=%d", got)
	}

	// A new transport connection has its own pending table. The upper layer
	// may explicitly verify the original request ID; that is not automatic
	// transport replay and does not disturb the old attempt record.
	ctx, cancel := context.WithTimeout(context.Background(), 3*time.Second)
	defer cancel()
	raw, err := parent.Request(ctx, "Q-drop", contract.Recover, recoverTarget("D1"))
	if err != nil {
		t.Fatal(err)
	}
	if got := decodeObservation(t, raw); got.Observation != "running" {
		t.Fatalf("recovery observation=%+v", got)
	}
	attemptsAfter, err := os.ReadFile(attempts)
	if err != nil {
		t.Fatal(err)
	}
	if got := strings.Count(string(attemptsAfter), "attempt"); got != 1 {
		t.Fatalf("replacement child ran the dropped request again: attempts=%d", got)
	}
}

func TestCallbackAndRequestInFlightWhileSubmissionHandlerBlocks(t *testing.T) {
	dir := shortDir(t)
	socket := filepath.Join(dir, "relay.sock")
	callbackFile := filepath.Join(dir, "callback-result")
	type callbackCall struct {
		id   contract.RequestID
		meta ipc.RequestMeta
	}
	entered := make(chan callbackCall, 1)
	release := make(chan struct{})
	handler := func(ctx context.Context, _ uint64, caller contract.Caller, meta ipc.RequestMeta, req contract.Request) ([]byte, error) {
		switch req.Method {
		case contract.Submit:
			if caller != contract.Adapter {
				return nil, contract.Failure(contract.Forbidden)
			}
			entered <- callbackCall{id: req.ID, meta: meta}
			select {
			case <-release:
				return contract.EncodeResult(req.ID, struct{}{})
			case <-ctx.Done():
				return nil, contract.Failure(contract.Unavailable)
			}
		case contract.Recover:
			return parentObservationHandler(ctx, 0, caller, meta, req)
		default:
			return nil, contract.Failure(contract.InvalidRequest)
		}
	}
	cfg := supervisor.ParentConfig{
		LockPath:   filepath.Join(dir, "relay.lock"),
		SocketPath: socket,
		Child: helperChildSpec("callback", map[string]string{
			helperSocketEnv:   socket,
			helperCallbackEnv: callbackFile,
		}),
		Handler: handler,
	}
	parent := startParent(t, cfg)

	select {
	case call := <-entered:
		if call.id != "C-callback" {
			t.Fatalf("callback request id=%q", call.id)
		}
		wantSession := contract.Session{Terminal: "kimi", Host: "H1", Project: "proj-a", SessionID: "S-adapter"}
		wantTurn := ipc.TurnMeta{
			Delivery: contract.Delivery{BindingID: "B1", DispatchID: "D1"},
			ID:       "T-callback", Outcome: contract.Replied, PromptID: "P-callback", Mode: contract.ModeResume,
		}
		if call.meta.Session != wantSession || call.meta.Turn != wantTurn || call.meta.Workspace != "" {
			t.Fatalf("callback metadata=%+v, want session=%+v turn=%+v", call.meta, wantSession, wantTurn)
		}
	case <-time.After(3 * time.Second):
		t.Fatal("child callback did not reach a blocked Core submission")
	}

	// The callback reply is still pending (handler blocked), yet reading the
	// reply to a separate Core request must progress.
	readCtx, cancel := context.WithTimeout(context.Background(), 2*time.Second)
	defer cancel()
	raw, err := parent.Request(readCtx, "Q-readback", contract.Recover, recoverTarget("D1"))
	if err != nil {
		t.Fatalf("response read was blocked by pending submission: %v", err)
	}
	if got := decodeObservation(t, raw); got.Observation != "running" {
		t.Fatalf("readback observation=%+v", got)
	}
	if _, err := os.Stat(callbackFile); !errors.Is(err, os.ErrNotExist) {
		t.Fatalf("callback unexpectedly completed while handler was blocked: %v", err)
	}

	close(release)
	waitFor(t, 3*time.Second, "child callback response", func() bool {
		raw, err := os.ReadFile(callbackFile)
		return err == nil && string(raw) == "ok\n"
	})
}

func TestChildStopsAndExitsWhenParentConnectionCloses(t *testing.T) {
	dir := shortDir(t)
	socket := filepath.Join(dir, "fake-parent.sock")
	stopFile := filepath.Join(dir, "child-stopped")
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

	var output bytes.Buffer
	cmd := exec.Command(os.Args[0])
	cmd.Env = helperEnv(map[string]string{
		helperModeEnv:     "stay",
		helperSocketEnv:   socket,
		helperStopFileEnv: stopFile,
	})
	cmd.Stdout = &output
	cmd.Stderr = &output
	if err := cmd.Start(); err != nil {
		t.Fatal(err)
	}
	waitCh := make(chan error, 1)
	waitDone := make(chan struct{})
	go func() {
		waitCh <- cmd.Wait()
		close(waitDone)
	}()
	t.Cleanup(func() {
		select {
		case <-waitDone:
		default:
			_ = cmd.Process.Kill()
			<-waitDone
		}
	})

	accepted, err := listener.AcceptUnix()
	if err != nil {
		t.Fatalf("helper did not connect: %v; output=%s", err, output.String())
	}
	if err := accepted.Close(); err != nil {
		t.Fatal(err)
	}
	select {
	case err := <-waitCh:
		if err != nil {
			t.Fatalf("helper exit err=%v output=%s", err, output.String())
		}
	case <-time.After(3 * time.Second):
		t.Fatal("child kept running after parent connection closed")
	}
	marker, err := os.ReadFile(stopFile)
	if err != nil {
		t.Fatalf("child did not observe cancellation: %v; output=%s", err, output.String())
	}
	if string(marker) != "stopped\n" {
		t.Fatalf("stop marker=%q", marker)
	}
}

func TestKillingParentProcessStopsChildAndReleasesLock(t *testing.T) {
	dir := shortDir(t)
	socket := filepath.Join(dir, "relay.sock")
	lockPath := filepath.Join(dir, "relay.lock")
	stopFile := filepath.Join(dir, "child-stopped")
	pidFile := filepath.Join(dir, "child.pid")

	cmd := exec.Command(os.Args[0])
	cmd.Env = helperEnv(map[string]string{
		helperModeEnv:       "parent-helper",
		helperSocketEnv:     socket,
		helperParentLockEnv: lockPath,
		helperStopFileEnv:   stopFile,
		helperChildPIDEnv:   pidFile,
	})
	cmd.Stdout = io.Discard
	cmd.Stderr = os.Stderr
	if err := cmd.Start(); err != nil {
		t.Fatal(err)
	}
	parentHelperDone := make(chan struct{})
	parentWaitErr := make(chan error, 1)
	go func() {
		parentWaitErr <- cmd.Wait()
		close(parentHelperDone)
	}()
	t.Cleanup(func() {
		select {
		case <-parentHelperDone:
		default:
			_ = cmd.Process.Kill()
			<-parentHelperDone
		}
	})
	var childPID int
	t.Cleanup(func() {
		if childPID > 0 && processAlive(childPID) {
			_ = syscall.Kill(childPID, syscall.SIGKILL)
		}
	})

	var rawPID []byte
	waitFor(t, 3*time.Second, "parent-helper child pid file", func() bool {
		var err error
		rawPID, err = os.ReadFile(pidFile)
		return err == nil && len(bytes.TrimSpace(rawPID)) > 0
	})
	pid, err := strconv.Atoi(string(bytes.TrimSpace(rawPID)))
	if err != nil || pid <= 0 {
		t.Fatalf("child pid file=%q err=%v", rawPID, err)
	}
	childPID = pid
	if !processAlive(childPID) {
		t.Fatal("child was not alive before parent kill")
	}
	if _, err := os.Lstat(socket); err != nil {
		t.Fatalf("socket missing before parent kill: %v", err)
	}

	if err := cmd.Process.Kill(); err != nil {
		t.Fatal(err)
	}
	select {
	case <-parentHelperDone:
	case <-time.After(3 * time.Second):
		t.Fatal("parent helper was not reaped after SIGKILL")
	}
	select {
	case <-parentWaitErr:
	default:
	}

	waitFor(t, 3*time.Second, "child stop marker after parent death", func() bool {
		raw, err := os.ReadFile(stopFile)
		return err == nil && string(raw) == "stopped\n"
	})
	waitFor(t, 3*time.Second, "child process exit after parent death", func() bool {
		return !processAlive(childPID)
	})
	staleInfo, err := os.Lstat(socket)
	if err != nil || staleInfo.Mode()&os.ModeSocket == 0 {
		t.Fatalf("parent SIGKILL should leave stale socket for next lock holder: info=%v err=%v", staleInfo, err)
	}

	replacementCfg := supervisor.ParentConfig{
		LockPath:   lockPath,
		SocketPath: socket,
		Child: helperChildSpec("stay", map[string]string{
			helperSocketEnv: socket,
		}),
		Handler: parentObservationHandler,
	}
	replacement := startParent(t, replacementCfg)
	ctx, cancel := context.WithTimeout(context.Background(), 3*time.Second)
	defer cancel()
	raw, err := replacement.Request(ctx, "Q-after-parent-crash", contract.Recover, recoverTarget("D1"))
	if err != nil {
		t.Fatal(err)
	}
	if got := decodeObservation(t, raw); got.Observation != "running" {
		t.Fatalf("replacement observation=%+v", got)
	}
}

func TestRogueSocketPeerIsRejected(t *testing.T) {
	cfg, _ := testParentConfig(t, "stay", nil)
	parent := startParent(t, cfg)
	before := parent.Status()
	addr, err := net.ResolveUnixAddr("unix", cfg.SocketPath)
	if err != nil {
		t.Fatal(err)
	}
	rogue, err := net.DialUnix("unix", nil, addr)
	if err != nil {
		t.Fatal(err)
	}
	defer rogue.Close()
	if err := rogue.SetReadDeadline(time.Now().Add(2 * time.Second)); err != nil {
		t.Fatal(err)
	}
	var one [1]byte
	_, err = rogue.Read(one[:])
	if !errors.Is(err, io.EOF) {
		t.Fatalf("rogue connection read err=%v, want EOF from rejected peer", err)
	}
	after := parent.Status()
	if after.ChildPID != before.ChildPID || after.Epoch != before.Epoch {
		t.Fatalf("rogue peer changed current child: before=%+v after=%+v", before, after)
	}
	ctx, cancel := context.WithTimeout(context.Background(), 3*time.Second)
	defer cancel()
	raw, err := parent.Request(ctx, "Q-after-rogue", contract.Recover, recoverTarget("D1"))
	if err != nil {
		t.Fatal(err)
	}
	if got := decodeObservation(t, raw); got.Observation != "running" {
		t.Fatalf("current child stopped working: %+v", got)
	}
}

func TestForceKillsAndReapsUnresponsiveChildOnStop(t *testing.T) {
	cfg, _ := testParentConfig(t, "ignore-term", nil)
	cfg.ShutdownTimeout = 150 * time.Millisecond
	parent := startParent(t, cfg)
	pid := parent.Status().ChildPID
	stopCtx, cancel := context.WithTimeout(context.Background(), 3*time.Second)
	defer cancel()
	if err := parent.Stop(stopCtx); err != nil {
		t.Fatal(err)
	}
	if processAlive(pid) {
		t.Fatalf("unresponsive child %d still alive after Stop", pid)
	}
	if _, err := os.Lstat(cfg.SocketPath); !errors.Is(err, os.ErrNotExist) {
		t.Fatalf("socket after force stop: %v", err)
	}
	lock, err := supervisor.AcquireInstanceLock(cfg.LockPath)
	if err != nil {
		t.Fatal(err)
	}
	if err := lock.Close(); err != nil {
		t.Fatal(err)
	}
}

func TestStartTimeoutCleansResources(t *testing.T) {
	cfg, _ := testParentConfig(t, "never-connect", nil)
	cfg.StartTimeout = 150 * time.Millisecond
	cfg.ShutdownTimeout = 500 * time.Millisecond
	ctx, cancel := context.WithTimeout(context.Background(), 3*time.Second)
	defer cancel()
	parent, err := supervisor.StartParent(ctx, cfg)
	if parent != nil {
		_ = parent.Stop(context.Background())
		t.Fatal("parent started without a child connection")
	}
	if !errors.Is(err, supervisor.ErrStartTimeout) {
		t.Fatalf("error=%v, want ErrStartTimeout", err)
	}
	if _, err := os.Lstat(cfg.SocketPath); !errors.Is(err, os.ErrNotExist) {
		t.Fatalf("socket left after start timeout: %v", err)
	}
	lock, err := supervisor.AcquireInstanceLock(cfg.LockPath)
	if err != nil {
		t.Fatalf("lock left held after start timeout: %v", err)
	}
	if err := lock.Close(); err != nil {
		t.Fatal(err)
	}
}

func TestFailedChildExecutableCleansResources(t *testing.T) {
	cfg, dir := testParentConfig(t, "stay", nil)
	cfg.Child.Path = filepath.Join(dir, "does-not-exist")
	ctx, cancel := context.WithTimeout(context.Background(), 3*time.Second)
	defer cancel()
	parent, err := supervisor.StartParent(ctx, cfg)
	if parent != nil {
		_ = parent.Stop(context.Background())
		t.Fatal("parent started with a missing child executable")
	}
	if err == nil || errors.Is(err, supervisor.ErrStartTimeout) {
		t.Fatalf("error=%v, want immediate executable failure", err)
	}
	if _, statErr := os.Lstat(cfg.SocketPath); !errors.Is(statErr, os.ErrNotExist) {
		t.Fatalf("socket left after launch failure: %v", statErr)
	}
	lock, lockErr := supervisor.AcquireInstanceLock(cfg.LockPath)
	if lockErr != nil {
		t.Fatalf("lock left held after launch failure: %v", lockErr)
	}
	if err := lock.Close(); err != nil {
		t.Fatal(err)
	}
}

func TestSocketPathOccupiedByRegularFileIsNotRemoved(t *testing.T) {
	cfg, _ := testParentConfig(t, "stay", nil)
	if err := os.WriteFile(cfg.SocketPath, []byte("keep me\n"), 0o600); err != nil {
		t.Fatal(err)
	}
	ctx, cancel := context.WithTimeout(context.Background(), 2*time.Second)
	defer cancel()
	parent, err := supervisor.StartParent(ctx, cfg)
	if parent != nil {
		_ = parent.Stop(context.Background())
		t.Fatal("parent started on a regular file")
	}
	if !errors.Is(err, supervisor.ErrSocketPathOccupied) {
		t.Fatalf("error=%v, want ErrSocketPathOccupied", err)
	}
	content, err := os.ReadFile(cfg.SocketPath)
	if err != nil {
		t.Fatal(err)
	}
	if string(content) != "keep me\n" {
		t.Fatalf("regular file was changed: %q", content)
	}
	lock, err := supervisor.AcquireInstanceLock(cfg.LockPath)
	if err != nil {
		t.Fatalf("lock left held after rejected socket path: %v", err)
	}
	if err := lock.Close(); err != nil {
		t.Fatal(err)
	}
}

func TestStaleSocketIsReplacedAfterAcquiringLock(t *testing.T) {
	cfg, _ := testParentConfig(t, "stay", nil)
	addr, err := net.ResolveUnixAddr("unix", cfg.SocketPath)
	if err != nil {
		t.Fatal(err)
	}
	stale, err := net.ListenUnix("unix", addr)
	if err != nil {
		t.Fatal(err)
	}
	stale.SetUnlinkOnClose(false)
	if err := stale.Close(); err != nil {
		t.Fatal(err)
	}
	if _, err := os.Lstat(cfg.SocketPath); err != nil {
		t.Fatalf("stale socket fixture missing: %v", err)
	}
	parent := startParent(t, cfg)
	ctx, cancel := context.WithTimeout(context.Background(), 3*time.Second)
	defer cancel()
	raw, err := parent.Request(ctx, "Q-stale-replaced", contract.Recover, recoverTarget("D1"))
	if err != nil {
		t.Fatal(err)
	}
	if got := decodeObservation(t, raw); got.Observation != "running" {
		t.Fatalf("observation=%+v", got)
	}
}

func recoverTarget(id contract.DispatchID) contract.Target {
	return contract.Target{Binding: contract.Binding{BindingID: "B1", Session: contract.Session{Terminal: "test", Host: "H", Project: "/p", SessionID: "S"}}, Delivery: contract.Delivery{BindingID: "B1", DispatchID: id}}
}
