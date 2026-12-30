package supervisor_test

import (
	"context"
	"errors"
	"fmt"
	"os"
	"path/filepath"
	"strings"
	"sync"
	"sync/atomic"
	"testing"
	"time"

	"github.com/lvxinrong/squid-relay/internal/contract"
	"github.com/lvxinrong/squid-relay/internal/ipc"
	"github.com/lvxinrong/squid-relay/internal/supervisor"
)

type eventRecorder struct {
	mu     sync.Mutex
	events []string
}

func (r *eventRecorder) add(format string, args ...any) {
	r.mu.Lock()
	defer r.mu.Unlock()
	r.events = append(r.events, fmt.Sprintf(format, args...))
}

func (r *eventRecorder) snapshot() []string {
	r.mu.Lock()
	defer r.mu.Unlock()
	return append([]string(nil), r.events...)
}

func (r *eventRecorder) joined() string {
	return strings.Join(r.snapshot(), ",")
}

func mustAcquireLock(t *testing.T, path string) *supervisor.InstanceLock {
	t.Helper()
	lock, err := supervisor.AcquireInstanceLock(path)
	if err != nil {
		t.Fatal(err)
	}
	t.Cleanup(func() { _ = lock.Close() })
	return lock
}

func assertLockHeld(t *testing.T, path string) {
	t.Helper()
	lock, err := supervisor.AcquireInstanceLock(path)
	if err == nil {
		_ = lock.Close()
		t.Fatal("instance lock was released while the outer owner still held it")
	}
	if !errors.Is(err, supervisor.ErrInstanceLocked) {
		t.Fatalf("lock check error=%v, want ErrInstanceLocked", err)
	}
}

func assertSocketAbsent(t *testing.T, path string) {
	t.Helper()
	if _, err := os.Lstat(path); !errors.Is(err, os.ErrNotExist) {
		t.Fatalf("socket path %s still exists or stat failed: %v", path, err)
	}
}

func TestStartParentLockedBorrowsLockAndKeepsIt(t *testing.T) {
	cfg, _ := testParentConfig(t, "stay", nil)
	cfg.StartTimeout = 3 * time.Second
	cfg.ShutdownTimeout = time.Second
	events := &eventRecorder{}
	cfg.OnConnected = func(link context.Context, epoch uint64, conn *ipc.Conn) error {
		if conn == nil || epoch == 0 || link.Err() != nil {
			return errors.New("invalid attach arguments")
		}
		events.add("attach:%d", epoch)
		return nil
	}
	cfg.OnDisconnected = func(epoch uint64) error {
		events.add("detach:%d", epoch)
		return nil
	}
	lock := mustAcquireLock(t, cfg.LockPath)
	parent, err := supervisor.StartParentLocked(context.Background(), cfg, lock)
	if err != nil {
		t.Fatal(err)
	}
	t.Cleanup(func() {
		ctx, cancel := context.WithTimeout(context.Background(), 2*time.Second)
		defer cancel()
		_ = parent.Stop(ctx)
	})
	status := parent.Status()
	if status.Epoch != 1 || !status.Connected {
		t.Fatalf("unexpected borrowed-lock status: %+v", status)
	}
	if got := events.joined(); got != "attach:1" {
		t.Fatalf("events after attach=%s", got)
	}

	ctx, cancel := context.WithTimeout(context.Background(), 2*time.Second)
	defer cancel()
	raw, err := parent.Request(ctx, "Q-borrowed", contract.Recover, contract.Delivery{BindingID: "B1", DispatchID: "D1"})
	if err != nil {
		t.Fatal(err)
	}
	if observation := decodeObservation(t, raw); observation.Observation != "running" {
		t.Fatalf("unexpected observation: %+v", observation)
	}
	stopCtx, stopCancel := context.WithTimeout(context.Background(), 2*time.Second)
	defer stopCancel()
	if err := parent.Stop(stopCtx); err != nil {
		t.Fatal(err)
	}
	if got := events.joined(); got != "attach:1,detach:1" {
		t.Fatalf("events after Stop=%s", got)
	}
	assertSocketAbsent(t, cfg.SocketPath)
	assertLockHeld(t, cfg.LockPath)
	if err := lock.Close(); err != nil {
		t.Fatal(err)
	}
	next, err := supervisor.AcquireInstanceLock(cfg.LockPath)
	if err != nil {
		t.Fatalf("outer lock was not released by its owner: %v", err)
	}
	if err := next.Close(); err != nil {
		t.Fatal(err)
	}
}

func TestStartParentLockedRejectsInvalidBorrow(t *testing.T) {
	noopOn := func(context.Context, uint64, *ipc.Conn) error { return nil }
	noopOff := func(uint64) error { return nil }

	t.Run("nil-lock", func(t *testing.T) {
		cfg, _ := testParentConfig(t, "stay", nil)
		cfg.OnConnected, cfg.OnDisconnected = noopOn, noopOff
		if parent, err := supervisor.StartParentLocked(context.Background(), cfg, nil); !errors.Is(err, supervisor.ErrInvalidConfig) || parent != nil {
			t.Fatalf("parent=%v err=%v, want ErrInvalidConfig", parent, err)
		}
		assertSocketAbsent(t, cfg.SocketPath)
	})

	t.Run("closed-lock", func(t *testing.T) {
		cfg, _ := testParentConfig(t, "stay", nil)
		cfg.OnConnected, cfg.OnDisconnected = noopOn, noopOff
		lock := mustAcquireLock(t, cfg.LockPath)
		if err := lock.Close(); err != nil {
			t.Fatal(err)
		}
		if parent, err := supervisor.StartParentLocked(context.Background(), cfg, lock); !errors.Is(err, supervisor.ErrInvalidConfig) || parent != nil {
			t.Fatalf("parent=%v err=%v, want ErrInvalidConfig", parent, err)
		}
		assertSocketAbsent(t, cfg.SocketPath)
	})

	t.Run("wrong-file", func(t *testing.T) {
		cfg, dir := testParentConfig(t, "stay", nil)
		cfg.OnConnected, cfg.OnDisconnected = noopOn, noopOff
		originalLockPath := cfg.LockPath
		lock := mustAcquireLock(t, originalLockPath)
		otherPath := filepath.Join(dir, "other.lock")
		if err := os.WriteFile(otherPath, []byte("keep\n"), 0o600); err != nil {
			t.Fatal(err)
		}
		cfg.LockPath = otherPath
		if parent, err := supervisor.StartParentLocked(context.Background(), cfg, lock); !errors.Is(err, supervisor.ErrInvalidConfig) || parent != nil {
			t.Fatalf("parent=%v err=%v, want ErrInvalidConfig", parent, err)
		}
		assertSocketAbsent(t, cfg.SocketPath)
		assertLockHeld(t, originalLockPath)
		content, err := os.ReadFile(otherPath)
		if err != nil || string(content) != "keep\n" {
			t.Fatalf("other lock file changed: %q err=%v", content, err)
		}
	})

	t.Run("missing-callbacks", func(t *testing.T) {
		cfg, _ := testParentConfig(t, "stay", nil)
		lock := mustAcquireLock(t, cfg.LockPath)
		if parent, err := supervisor.StartParentLocked(context.Background(), cfg, lock); !errors.Is(err, supervisor.ErrInvalidConfig) || parent != nil {
			t.Fatalf("both callbacks missing: parent=%v err=%v", parent, err)
		}
		cfg.OnConnected = noopOn
		if parent, err := supervisor.StartParentLocked(context.Background(), cfg, lock); !errors.Is(err, supervisor.ErrInvalidConfig) || parent != nil {
			t.Fatalf("one callback missing: parent=%v err=%v", parent, err)
		}
		assertSocketAbsent(t, cfg.SocketPath)
		assertLockHeld(t, cfg.LockPath)
	})
}

func TestStartParentLockedStartTimeoutKeepsBorrowedLock(t *testing.T) {
	cfg, _ := testParentConfig(t, "never-connect", nil)
	cfg.StartTimeout = 150 * time.Millisecond
	cfg.ShutdownTimeout = 500 * time.Millisecond
	cfg.OnConnected = func(context.Context, uint64, *ipc.Conn) error { return nil }
	cfg.OnDisconnected = func(uint64) error { return nil }
	lock := mustAcquireLock(t, cfg.LockPath)
	parent, err := supervisor.StartParentLocked(context.Background(), cfg, lock)
	if parent != nil || !errors.Is(err, supervisor.ErrStartTimeout) {
		t.Fatalf("parent=%v err=%v, want ErrStartTimeout", parent, err)
	}
	assertSocketAbsent(t, cfg.SocketPath)
	assertLockHeld(t, cfg.LockPath)
	if err := lock.Close(); err != nil {
		t.Fatal(err)
	}
	next, err := supervisor.AcquireInstanceLock(cfg.LockPath)
	if err != nil {
		t.Fatalf("outer lock was not released by its owner: %v", err)
	}
	if err := next.Close(); err != nil {
		t.Fatal(err)
	}
}

func TestStartParentLockedAttachFailureTimeoutKeepsBorrowedLock(t *testing.T) {
	cfg, _ := testParentConfig(t, "stay", nil)
	cfg.StartTimeout = time.Second
	cfg.ShutdownTimeout = 500 * time.Millisecond
	cfg.StableAfter = 10 * time.Second
	cfg.Backoff = supervisor.BackoffPolicy{Initial: 20 * time.Millisecond, Max: 50 * time.Millisecond, Factor: 2}
	var attaches, detaches atomic.Int32
	attachSeen := make(chan struct{})
	var attachOnce sync.Once
	cfg.OnConnected = func(link context.Context, epoch uint64, conn *ipc.Conn) error {
		attaches.Add(1)
		attachOnce.Do(func() { close(attachSeen) })
		return errors.New("synthetic persistent attach failure")
	}
	cfg.OnDisconnected = func(epoch uint64) error {
		detaches.Add(1)
		return nil
	}
	lock := mustAcquireLock(t, cfg.LockPath)
	type startResult struct {
		parent *supervisor.Parent
		err    error
	}
	result := make(chan startResult, 1)
	go func() {
		parent, err := supervisor.StartParentLocked(context.Background(), cfg, lock)
		result <- startResult{parent: parent, err: err}
	}()
	select {
	case <-attachSeen:
	case <-time.After(2 * time.Second):
		t.Fatal("OnConnected was never attempted")
	}
	var started startResult
	select {
	case started = <-result:
	case <-time.After(3 * time.Second):
		t.Fatal("StartParentLocked did not time out")
	}
	if started.parent != nil || !errors.Is(started.err, supervisor.ErrStartTimeout) {
		t.Fatalf("parent=%v err=%v, want ErrStartTimeout", started.parent, started.err)
	}
	if attaches.Load() == 0 || attaches.Load() != detaches.Load() {
		t.Fatalf("attaches=%d detaches=%d, want matched non-zero cleanup", attaches.Load(), detaches.Load())
	}
	assertSocketAbsent(t, cfg.SocketPath)
	assertLockHeld(t, cfg.LockPath)
	if err := lock.Close(); err != nil {
		t.Fatal(err)
	}
	next, err := supervisor.AcquireInstanceLock(cfg.LockPath)
	if err != nil {
		t.Fatalf("outer lock was not released by its owner: %v", err)
	}
	if err := next.Close(); err != nil {
		t.Fatal(err)
	}
}

func TestAttachFailureDetachesBeforeRetry(t *testing.T) {
	cfg, _ := testParentConfig(t, "stay", nil)
	cfg.StartTimeout = 4 * time.Second
	cfg.ShutdownTimeout = time.Second
	cfg.StableAfter = 10 * time.Second
	cfg.Backoff = supervisor.BackoffPolicy{Initial: 20 * time.Millisecond, Max: 80 * time.Millisecond, Factor: 2}
	events := &eventRecorder{}
	var attempts atomic.Int32
	links := make(map[uint64]context.Context)
	cfg.OnConnected = func(link context.Context, epoch uint64, conn *ipc.Conn) error {
		events.add("attach:%d", epoch)
		links[epoch] = link
		if attempts.Add(1) == 1 {
			return errors.New("synthetic attach failure")
		}
		return nil
	}
	cfg.OnDisconnected = func(epoch uint64) error {
		link := links[epoch]
		events.add("detach:%d:canceled=%t", epoch, link != nil && link.Err() != nil)
		return nil
	}
	lock := mustAcquireLock(t, cfg.LockPath)
	parent, err := supervisor.StartParentLocked(context.Background(), cfg, lock)
	if err != nil {
		t.Fatal(err)
	}
	t.Cleanup(func() {
		ctx, cancel := context.WithTimeout(context.Background(), 2*time.Second)
		defer cancel()
		_ = parent.Stop(ctx)
	})
	status := parent.Status()
	if status.Epoch != 2 || status.Launches != 2 || !status.Connected {
		t.Fatalf("unexpected status after failed attach retry: %+v", status)
	}
	if got := events.joined(); got != "attach:1,detach:1:canceled=true,attach:2" {
		t.Fatalf("attach failure ordering=%s", got)
	}
	stopCtx, cancel := context.WithTimeout(context.Background(), 2*time.Second)
	defer cancel()
	if err := parent.Stop(stopCtx); err != nil {
		t.Fatal(err)
	}
	if got := events.joined(); got != "attach:1,detach:1:canceled=true,attach:2,detach:2:canceled=true" {
		t.Fatalf("final callback order=%s", got)
	}
	assertLockHeld(t, cfg.LockPath)
}

func TestStartContextCancelDuringAttachCancelsLinkAndDetaches(t *testing.T) {
	cfg, _ := testParentConfig(t, "stay", nil)
	cfg.StartTimeout = 4 * time.Second
	cfg.ShutdownTimeout = time.Second
	attachEntered := make(chan struct{})
	events := &eventRecorder{}
	cfg.OnConnected = func(link context.Context, epoch uint64, conn *ipc.Conn) error {
		events.add("attach-wait:%d", epoch)
		close(attachEntered)
		<-link.Done()
		events.add("attach-canceled:%d", epoch)
		return link.Err()
	}
	cfg.OnDisconnected = func(epoch uint64) error {
		events.add("detach:%d", epoch)
		return nil
	}
	lock := mustAcquireLock(t, cfg.LockPath)
	startCtx, cancel := context.WithCancel(context.Background())
	defer cancel()
	type startResult struct {
		parent *supervisor.Parent
		err    error
	}
	result := make(chan startResult, 1)
	go func() {
		parent, err := supervisor.StartParentLocked(startCtx, cfg, lock)
		result <- startResult{parent: parent, err: err}
	}()
	select {
	case <-attachEntered:
	case <-time.After(3 * time.Second):
		t.Fatal("OnConnected was not entered")
	}
	cancel()
	select {
	case got := <-result:
		if got.parent != nil || !errors.Is(got.err, context.Canceled) {
			t.Fatalf("parent=%v err=%v, want context.Canceled", got.parent, got.err)
		}
	case <-time.After(3 * time.Second):
		t.Fatal("cancelled StartParentLocked did not return")
	}
	if got := events.joined(); got != "attach-wait:1,attach-canceled:1,detach:1" {
		t.Fatalf("interrupted attach callbacks=%s", got)
	}
	assertSocketAbsent(t, cfg.SocketPath)
	assertLockHeld(t, cfg.LockPath)
}

func TestNextGenerationWaitsForDetachAndOldEpochExpires(t *testing.T) {
	dir := shortDir(t)
	socket := filepath.Join(dir, "relay.sock")
	firstFile := filepath.Join(dir, "first")
	attemptsFile := filepath.Join(dir, "attempts")
	cfg := supervisor.ParentConfig{
		LockPath:   filepath.Join(dir, "relay.lock"),
		SocketPath: socket,
		Child: helperChildSpec("drop-once", map[string]string{
			helperSocketEnv:    socket,
			helperFirstFileEnv: firstFile,
			helperAttemptsEnv:  attemptsFile,
		}),
		Handler:         parentObservationHandler,
		StartTimeout:    4 * time.Second,
		ShutdownTimeout: time.Second,
		StableAfter:     10 * time.Second,
		Backoff:         supervisor.BackoffPolicy{Initial: 40 * time.Millisecond, Max: 100 * time.Millisecond, Factor: 2},
	}
	events := &eventRecorder{}
	var attachCount atomic.Int32
	detachEntered := make(chan struct{})
	releaseDetach := make(chan struct{})
	var releaseOnce sync.Once
	release := func() { releaseOnce.Do(func() { close(releaseDetach) }) }
	defer release()
	cfg.OnConnected = func(link context.Context, epoch uint64, conn *ipc.Conn) error {
		if link.Err() != nil || conn == nil {
			return errors.New("invalid attach arguments")
		}
		attachCount.Add(1)
		events.add("attach:%d", epoch)
		return nil
	}
	cfg.OnDisconnected = func(epoch uint64) error {
		events.add("detach:%d", epoch)
		if epoch == 1 {
			close(detachEntered)
			<-releaseDetach
		}
		return nil
	}
	lock := mustAcquireLock(t, cfg.LockPath)
	parent, err := supervisor.StartParentLocked(context.Background(), cfg, lock)
	if err != nil {
		t.Fatal(err)
	}
	t.Cleanup(func() {
		ctx, cancel := context.WithTimeout(context.Background(), 2*time.Second)
		defer cancel()
		_ = parent.Stop(ctx)
	})
	oldEpoch := parent.CurrentEpoch()
	requestCtx, requestCancel := context.WithTimeout(context.Background(), 3*time.Second)
	defer requestCancel()
	_, err = parent.Request(requestCtx, "Q-drop", contract.Recover, contract.Delivery{BindingID: "B1", DispatchID: "D1"})
	requireFault(t, err, contract.OutcomeUnknown)
	select {
	case <-detachEntered:
	case <-time.After(3 * time.Second):
		t.Fatal("OnDisconnected was not entered")
	}
	if parent.CurrentEpoch() != 0 || parent.IsCurrent(oldEpoch) {
		t.Fatalf("old epoch remained current during detach: epoch=%d old=%d", parent.CurrentEpoch(), oldEpoch)
	}
	if attachCount.Load() != 1 {
		t.Fatalf("next generation attached before detach completed: attachCount=%d", attachCount.Load())
	}
	time.Sleep(100 * time.Millisecond)
	if attachCount.Load() != 1 {
		t.Fatalf("next generation published while detach blocked: attachCount=%d", attachCount.Load())
	}
	release()
	waitFor(t, 4*time.Second, "next generation after detach", func() bool {
		status := parent.Status()
		return attachCount.Load() >= 2 && status.Connected && status.Epoch > oldEpoch
	})
	if got := events.joined(); !strings.HasPrefix(got, "attach:1,detach:1,attach:2") {
		t.Fatalf("generation callback order=%s", got)
	}
	verifyCtx, verifyCancel := context.WithTimeout(context.Background(), 3*time.Second)
	defer verifyCancel()
	raw, err := parent.Request(verifyCtx, "Q-drop", contract.Recover, contract.Delivery{BindingID: "B1", DispatchID: "D1"})
	if err != nil {
		t.Fatal(err)
	}
	if observation := decodeObservation(t, raw); observation.Observation != "running" {
		t.Fatalf("replacement observation=%+v", observation)
	}
	stopCtx, stopCancel := context.WithTimeout(context.Background(), 2*time.Second)
	defer stopCancel()
	if err := parent.Stop(stopCtx); err != nil {
		t.Fatal(err)
	}
	if got := events.joined(); got != "attach:1,detach:1,attach:2,detach:2" {
		t.Fatalf("final generation callbacks=%s", got)
	}
	assertLockHeld(t, cfg.LockPath)
}

func TestLiveReconnectPublishesNextGenerationOnlyAfterDetach(t *testing.T) {
	dir := shortDir(t)
	socket := filepath.Join(dir, "relay.sock")
	trigger := filepath.Join(dir, "reconnect.trigger")
	cfg := supervisor.ParentConfig{
		LockPath:   filepath.Join(dir, "relay.lock"),
		SocketPath: socket,
		Child: helperChildSpec("reconnect", map[string]string{
			helperSocketEnv:    socket,
			helperReconnectEnv: trigger,
		}),
		Handler:         parentObservationHandler,
		StartTimeout:    4 * time.Second,
		ShutdownTimeout: time.Second,
		StableAfter:     10 * time.Second,
	}
	events := &eventRecorder{}
	var attachCount atomic.Int32
	detachEntered := make(chan struct{})
	releaseDetach := make(chan struct{})
	var releaseOnce sync.Once
	release := func() { releaseOnce.Do(func() { close(releaseDetach) }) }
	defer release()
	cfg.OnConnected = func(link context.Context, epoch uint64, conn *ipc.Conn) error {
		if link.Err() != nil || conn == nil {
			return errors.New("invalid attach arguments")
		}
		attachCount.Add(1)
		events.add("attach:%d", epoch)
		return nil
	}
	cfg.OnDisconnected = func(epoch uint64) error {
		events.add("detach:%d", epoch)
		if epoch == 1 {
			close(detachEntered)
			<-releaseDetach
		}
		return nil
	}
	lock := mustAcquireLock(t, cfg.LockPath)
	parent, err := supervisor.StartParentLocked(context.Background(), cfg, lock)
	if err != nil {
		t.Fatal(err)
	}
	t.Cleanup(func() {
		ctx, cancel := context.WithTimeout(context.Background(), 2*time.Second)
		defer cancel()
		_ = parent.Stop(ctx)
	})
	oldEpoch := parent.CurrentEpoch()
	oldPID := parent.Status().ChildPID
	if err := os.WriteFile(trigger, []byte("reconnect\n"), 0o600); err != nil {
		t.Fatal(err)
	}
	select {
	case <-detachEntered:
	case <-time.After(3 * time.Second):
		t.Fatal("replacement connection did not start detach")
	}
	if parent.CurrentEpoch() != 0 || parent.IsCurrent(oldEpoch) || parent.Status().Connected {
		t.Fatalf("old generation still visible while detach blocked: %+v", parent.Status())
	}
	if attachCount.Load() != 1 {
		t.Fatalf("replacement attached before detach completed: attachCount=%d", attachCount.Load())
	}
	time.Sleep(100 * time.Millisecond)
	if attachCount.Load() != 1 {
		t.Fatalf("replacement published while detach blocked: attachCount=%d", attachCount.Load())
	}
	release()
	waitFor(t, 4*time.Second, "replacement generation", func() bool {
		status := parent.Status()
		return attachCount.Load() >= 2 && status.Connected && status.Epoch > oldEpoch
	})
	status := parent.Status()
	if status.ChildPID != oldPID || status.Launches != 1 || status.Epoch != oldEpoch+1 {
		t.Fatalf("unexpected replacement status: %+v", status)
	}
	if got := events.joined(); !strings.HasPrefix(got, "attach:1,detach:1,attach:2") {
		t.Fatalf("replacement callback order=%s", got)
	}
	requestCtx, requestCancel := context.WithTimeout(context.Background(), 3*time.Second)
	defer requestCancel()
	raw, err := parent.Request(requestCtx, "Q-reconnected", contract.Recover, contract.Delivery{BindingID: "B1", DispatchID: "D1"})
	if err != nil {
		t.Fatal(err)
	}
	if observation := decodeObservation(t, raw); observation.Observation != "running" {
		t.Fatalf("replacement observation=%+v", observation)
	}
	stopCtx, stopCancel := context.WithTimeout(context.Background(), 2*time.Second)
	defer stopCancel()
	if err := parent.Stop(stopCtx); err != nil {
		t.Fatal(err)
	}
	if got := events.joined(); got != "attach:1,detach:1,attach:2,detach:2" {
		t.Fatalf("final callbacks=%s", got)
	}
	assertLockHeld(t, cfg.LockPath)
}

func TestStopDuringCrashRaceDetachesOnceAndDoesNotRestart(t *testing.T) {
	dir := shortDir(t)
	socket := filepath.Join(dir, "relay.sock")
	trigger := filepath.Join(dir, "crash.trigger")
	startLog := filepath.Join(dir, "starts.log")
	cfg := supervisor.ParentConfig{
		LockPath:   filepath.Join(dir, "relay.lock"),
		SocketPath: socket,
		Child: helperChildSpec("crash-after-connect", map[string]string{
			helperSocketEnv:   socket,
			helperTriggerEnv:  trigger,
			helperStartLogEnv: startLog,
		}),
		Handler:         parentObservationHandler,
		StartTimeout:    4 * time.Second,
		ShutdownTimeout: time.Second,
		StableAfter:     10 * time.Second,
		Backoff:         supervisor.BackoffPolicy{Initial: 40 * time.Millisecond, Max: 100 * time.Millisecond, Factor: 2},
	}
	events := &eventRecorder{}
	var attachCount atomic.Int32
	detachEntered := make(chan struct{})
	releaseDetach := make(chan struct{})
	var releaseOnce sync.Once
	release := func() { releaseOnce.Do(func() { close(releaseDetach) }) }
	defer release()
	cfg.OnConnected = func(link context.Context, epoch uint64, conn *ipc.Conn) error {
		if link.Err() != nil || conn == nil {
			return errors.New("invalid attach arguments")
		}
		attachCount.Add(1)
		events.add("attach:%d", epoch)
		return nil
	}
	cfg.OnDisconnected = func(epoch uint64) error {
		events.add("detach:%d", epoch)
		if epoch == 1 {
			close(detachEntered)
			<-releaseDetach
		}
		return nil
	}
	lock := mustAcquireLock(t, cfg.LockPath)
	parent, err := supervisor.StartParentLocked(context.Background(), cfg, lock)
	if err != nil {
		t.Fatal(err)
	}
	t.Cleanup(func() {
		ctx, cancel := context.WithTimeout(context.Background(), 2*time.Second)
		defer cancel()
		_ = parent.Stop(ctx)
	})
	if err := os.WriteFile(trigger, []byte("crash\n"), 0o600); err != nil {
		t.Fatal(err)
	}
	select {
	case <-detachEntered:
	case <-time.After(3 * time.Second):
		t.Fatal("crash did not enter detach")
	}
	stopCtx, stopCancel := context.WithTimeout(context.Background(), 3*time.Second)
	defer stopCancel()
	stopResult := make(chan error, 1)
	go func() { stopResult <- parent.Stop(stopCtx) }()
	waitFor(t, time.Second, "stopping state during detach", func() bool {
		return parent.Status().Stopping
	})
	release()
	select {
	case err := <-stopResult:
		if err != nil {
			t.Fatal(err)
		}
	case <-time.After(3 * time.Second):
		t.Fatal("Stop did not finish after detach was released")
	}
	if attachCount.Load() != 1 {
		t.Fatalf("crash/stop race attached another generation: attachCount=%d", attachCount.Load())
	}
	if got := events.joined(); got != "attach:1,detach:1" {
		t.Fatalf("crash/stop race callbacks=%s", got)
	}
	time.Sleep(150 * time.Millisecond)
	if attachCount.Load() != 1 {
		t.Fatalf("restart happened after Stop: attachCount=%d", attachCount.Load())
	}
	if status := parent.Status(); status.Launches != 1 || status.ChildPID != 0 {
		t.Fatalf("unexpected final status: %+v", status)
	}
	assertLockHeld(t, cfg.LockPath)
}

func TestDetachFailureStopsParentWithoutNextGeneration(t *testing.T) {
	dir := shortDir(t)
	socket := filepath.Join(dir, "relay.sock")
	trigger := filepath.Join(dir, "crash.trigger")
	startLog := filepath.Join(dir, "starts.log")
	cfg := supervisor.ParentConfig{
		LockPath:   filepath.Join(dir, "relay.lock"),
		SocketPath: socket,
		Child: helperChildSpec("crash-after-connect", map[string]string{
			helperSocketEnv:   socket,
			helperTriggerEnv:  trigger,
			helperStartLogEnv: startLog,
		}),
		Handler:         parentObservationHandler,
		StartTimeout:    4 * time.Second,
		ShutdownTimeout: time.Second,
		StableAfter:     10 * time.Second,
		Backoff:         supervisor.BackoffPolicy{Initial: 40 * time.Millisecond, Max: 100 * time.Millisecond, Factor: 2},
	}
	errDetach := errors.New("synthetic detach failure")
	events := &eventRecorder{}
	var attachCount atomic.Int32
	cfg.OnConnected = func(link context.Context, epoch uint64, conn *ipc.Conn) error {
		if link.Err() != nil || conn == nil {
			return errors.New("invalid attach arguments")
		}
		attachCount.Add(1)
		events.add("attach:%d", epoch)
		return nil
	}
	cfg.OnDisconnected = func(epoch uint64) error {
		events.add("detach:%d", epoch)
		return errDetach
	}
	lock := mustAcquireLock(t, cfg.LockPath)
	parent, err := supervisor.StartParentLocked(context.Background(), cfg, lock)
	if err != nil {
		t.Fatal(err)
	}
	if err := os.WriteFile(trigger, []byte("crash\n"), 0o600); err != nil {
		t.Fatal(err)
	}
	select {
	case <-parent.Done():
	case <-time.After(3 * time.Second):
		t.Fatal("parent did not stop after detach failure")
	}
	if !errors.Is(parent.Err(), errDetach) {
		t.Fatalf("parent error=%v, want wrapped detach failure", parent.Err())
	}
	if got := events.joined(); got != "attach:1,detach:1" {
		t.Fatalf("detach failure callbacks=%s", got)
	}
	time.Sleep(150 * time.Millisecond)
	if attachCount.Load() != 1 {
		t.Fatalf("generation published after detach failure: attachCount=%d", attachCount.Load())
	}
	stopCtx, stopCancel := context.WithTimeout(context.Background(), time.Second)
	defer stopCancel()
	if err := parent.Stop(stopCtx); !errors.Is(err, errDetach) {
		t.Fatalf("Stop error=%v, want detach failure", err)
	}
	assertSocketAbsent(t, cfg.SocketPath)
	assertLockHeld(t, cfg.LockPath)
}

func TestEarlyRequestWaitsForAttachRelease(t *testing.T) {
	dir := shortDir(t)
	socket := filepath.Join(dir, "relay.sock")
	callbackFile := filepath.Join(dir, "callback-result")
	sentFile := filepath.Join(dir, "callback-sent")
	attachEntered := make(chan struct{})
	releaseAttach := make(chan struct{})
	var releaseOnce sync.Once
	release := func() { releaseOnce.Do(func() { close(releaseAttach) }) }
	defer release()
	handlerEntered := make(chan struct{})
	var handlerOnce sync.Once
	events := &eventRecorder{}
	cfg := supervisor.ParentConfig{
		LockPath:   filepath.Join(dir, "relay.lock"),
		SocketPath: socket,
		Child: helperChildSpec("callback", map[string]string{
			helperSocketEnv:       socket,
			helperCallbackEnv:     callbackFile,
			helperCallbackSentEnv: sentFile,
		}),
		Handler: func(ctx context.Context, epoch uint64, caller contract.Caller, meta ipc.RequestMeta, req contract.Request) ([]byte, error) {
			if caller == contract.Adapter && req.Method == contract.Submit {
				handlerOnce.Do(func() { close(handlerEntered) })
				return contract.EncodeResult(req.ID, struct{}{})
			}
			return parentObservationHandler(ctx, epoch, caller, meta, req)
		},
		OnConnected: func(link context.Context, epoch uint64, conn *ipc.Conn) error {
			if link.Err() != nil || conn == nil {
				return errors.New("invalid attach arguments")
			}
			events.add("attach:%d", epoch)
			close(attachEntered)
			<-releaseAttach
			return nil
		},
		OnDisconnected: func(epoch uint64) error {
			events.add("detach:%d", epoch)
			return nil
		},
		StartTimeout:    4 * time.Second,
		ShutdownTimeout: time.Second,
	}
	lock := mustAcquireLock(t, cfg.LockPath)
	type startResult struct {
		parent *supervisor.Parent
		err    error
	}
	result := make(chan startResult, 1)
	go func() {
		parent, err := supervisor.StartParentLocked(context.Background(), cfg, lock)
		result <- startResult{parent: parent, err: err}
	}()
	handled := make(chan struct{})
	t.Cleanup(func() {
		release()
		select {
		case <-handled:
		case got := <-result:
			if got.parent != nil {
				ctx, cancel := context.WithTimeout(context.Background(), 2*time.Second)
				defer cancel()
				_ = got.parent.Stop(ctx)
			}
		}
	})
	select {
	case <-attachEntered:
	case <-time.After(3 * time.Second):
		t.Fatal("OnConnected was not entered")
	}
	waitFor(t, 2*time.Second, "helper sending early callback", func() bool {
		raw, err := os.ReadFile(sentFile)
		return err == nil && string(raw) == "sent\n"
	})
	select {
	case <-handlerEntered:
		t.Fatal("early child request was admitted before attach published")
	default:
	}
	time.Sleep(100 * time.Millisecond)
	select {
	case <-handlerEntered:
		t.Fatal("early child request bypassed the attach gate")
	default:
	}
	release()
	var started startResult
	select {
	case started = <-result:
	case <-time.After(3 * time.Second):
		t.Fatal("StartParentLocked did not finish after attach release")
	}
	close(handled)
	if started.parent == nil || started.err != nil {
		t.Fatalf("parent=%v err=%v", started.parent, started.err)
	}
	parent := started.parent
	t.Cleanup(func() {
		ctx, cancel := context.WithTimeout(context.Background(), 2*time.Second)
		defer cancel()
		_ = parent.Stop(ctx)
	})
	select {
	case <-handlerEntered:
	case <-time.After(2 * time.Second):
		t.Fatal("early request was not admitted after attach published")
	}
	waitFor(t, 2*time.Second, "callback result after attach", func() bool {
		raw, err := os.ReadFile(callbackFile)
		return err == nil && string(raw) == "ok\n"
	})
	stopCtx, stopCancel := context.WithTimeout(context.Background(), 2*time.Second)
	defer stopCancel()
	if err := parent.Stop(stopCtx); err != nil {
		t.Fatal(err)
	}
	if got := events.joined(); got != "attach:1,detach:1" {
		t.Fatalf("early request callbacks=%s", got)
	}
	assertLockHeld(t, cfg.LockPath)
}
