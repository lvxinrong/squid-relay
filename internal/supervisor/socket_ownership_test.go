package supervisor_test

import (
	"context"
	"errors"
	"net"
	"os"
	"sync/atomic"
	"testing"
	"time"

	"github.com/lvxinrong/squid-relay/internal/ipc"
	"github.com/lvxinrong/squid-relay/internal/supervisor"
)

func assertLockAvailable(t *testing.T, path string) {
	t.Helper()
	lock, err := supervisor.AcquireInstanceLock(path)
	if err != nil {
		t.Fatalf("lock is still held: %v", err)
	}
	if err := lock.Close(); err != nil {
		t.Fatal(err)
	}
}

func TestSocketOwnershipLiveAndStaleForBothEntries(t *testing.T) {
	for _, entry := range []struct {
		name     string
		borrowed bool
	}{
		{name: "self-owned", borrowed: false},
		{name: "borrowed", borrowed: true},
	} {
		for _, live := range []bool{true, false} {
			state := "stale"
			if live {
				state = "live"
			}
			t.Run(entry.name+"/"+state, func(t *testing.T) {
				cfg, _ := testParentConfig(t, "stay", nil)
				cfg.StartTimeout = 3 * time.Second
				cfg.ShutdownTimeout = time.Second
				var attached atomic.Int32
				cfg.OnConnected = func(context.Context, uint64, *ipc.Conn) error {
					attached.Add(1)
					return nil
				}
				cfg.OnDisconnected = func(uint64) error { return nil }

				listener, err := net.ListenUnix("unix", &net.UnixAddr{Name: cfg.SocketPath, Net: "unix"})
				if err != nil {
					t.Fatal(err)
				}
				listener.SetUnlinkOnClose(false)
				if live {
					defer listener.Close()
				} else if err := listener.Close(); err != nil {
					t.Fatal(err)
				}
				before, err := os.Lstat(cfg.SocketPath)
				if err != nil {
					t.Fatal(err)
				}

				var lock *supervisor.InstanceLock
				if entry.borrowed {
					lock = mustAcquireLock(t, cfg.LockPath)
				}
				var parent *supervisor.Parent
				if entry.borrowed {
					parent, err = supervisor.StartParentLocked(context.Background(), cfg, lock)
				} else {
					parent, err = supervisor.StartParent(context.Background(), cfg)
				}
				if live {
					if parent != nil {
						ctx, cancel := context.WithTimeout(context.Background(), 2*time.Second)
						_ = parent.Stop(ctx)
						cancel()
					}
					if parent != nil || err == nil {
						t.Fatalf("live listener accepted startup: parent=%v err=%v", parent, err)
					}
					if !errors.Is(err, supervisor.ErrSocketPathOccupied) {
						t.Fatalf("live listener error=%v, want ErrSocketPathOccupied", err)
					}
					after, statErr := os.Lstat(cfg.SocketPath)
					if statErr != nil || !os.SameFile(before, after) {
						t.Fatalf("live socket path was replaced: after=%v err=%v", after, statErr)
					}
					conn, dialErr := net.DialTimeout("unix", cfg.SocketPath, time.Second)
					if dialErr != nil {
						t.Fatalf("original live listener no longer reachable: %v", dialErr)
					}
					_ = conn.Close()
					if attached.Load() != 0 {
						t.Fatalf("child attached %d times with live listener", attached.Load())
					}
					if entry.borrowed {
						assertLockHeld(t, cfg.LockPath)
					} else {
						assertLockAvailable(t, cfg.LockPath)
					}
					return
				}

				if err != nil || parent == nil || attached.Load() != 1 {
					if parent != nil {
						ctx, cancel := context.WithTimeout(context.Background(), 2*time.Second)
						_ = parent.Stop(ctx)
						cancel()
					}
					t.Fatalf("stale socket did not recover: parent=%v attached=%d err=%v", parent, attached.Load(), err)
				}
				t.Cleanup(func() {
					ctx, cancel := context.WithTimeout(context.Background(), 2*time.Second)
					defer cancel()
					_ = parent.Stop(ctx)
				})
				conn, dialErr := net.DialTimeout("unix", cfg.SocketPath, time.Second)
				if dialErr != nil {
					t.Fatalf("replacement listener unreachable: %v", dialErr)
				}
				_ = conn.Close()
				stopCtx, cancel := context.WithTimeout(context.Background(), 2*time.Second)
				if err := parent.Stop(stopCtx); err != nil {
					cancel()
					t.Fatal(err)
				}
				cancel()
				assertSocketAbsent(t, cfg.SocketPath)
				if entry.borrowed {
					assertLockHeld(t, cfg.LockPath)
					if err := lock.Close(); err != nil {
						t.Fatal(err)
					}
				}
				assertLockAvailable(t, cfg.LockPath)
			})
		}
	}
}
