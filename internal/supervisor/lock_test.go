package supervisor_test

import (
	"errors"
	"os"
	"path/filepath"
	"testing"
	"time"

	"github.com/lvxinrong/squid-relay/internal/supervisor"
)

func TestInstanceLockIsExclusiveAndReusable(t *testing.T) {
	path := filepath.Join(shortDir(t), "run", "relay.lock")
	first, err := supervisor.AcquireInstanceLock(path)
	if err != nil {
		t.Fatal(err)
	}
	t.Cleanup(func() { _ = first.Close() })
	if info, err := os.Stat(path); err != nil || info.Mode().Perm() != 0o600 {
		t.Fatalf("lock file mode=%v err=%v", info, err)
	}

	// A failed acquisition must not truncate or rewrite an existing file.
	if err := os.WriteFile(path, []byte("sentinel\n"), 0o600); err != nil {
		t.Fatal(err)
	}
	if second, err := supervisor.AcquireInstanceLock(path); !errors.Is(err, supervisor.ErrInstanceLocked) || second != nil {
		t.Fatalf("second acquire lock=%v err=%v", second, err)
	}
	content, err := os.ReadFile(path)
	if err != nil || string(content) != "sentinel\n" {
		t.Fatalf("failed acquire changed file: %q err=%v", content, err)
	}

	if err := first.Close(); err != nil {
		t.Fatal(err)
	}
	if err := first.Close(); err != nil {
		t.Fatalf("idempotent close: %v", err)
	}
	if _, err := os.Stat(path); err != nil {
		t.Fatalf("lock file should remain after release: %v", err)
	}
	third, err := supervisor.AcquireInstanceLock(path)
	if err != nil {
		t.Fatalf("reacquire after release: %v", err)
	}
	if err := third.Close(); err != nil {
		t.Fatal(err)
	}
}

func TestBackoffDelayIsBounded(t *testing.T) {
	policy := supervisor.BackoffPolicy{Initial: 100 * time.Millisecond, Max: 350 * time.Millisecond, Factor: 2}
	for failures, want := range map[int]time.Duration{
		0:  0,
		1:  100 * time.Millisecond,
		2:  200 * time.Millisecond,
		3:  350 * time.Millisecond,
		10: 350 * time.Millisecond,
	} {
		if got := policy.Delay(failures); got != want {
			t.Errorf("Delay(%d)=%v, want %v", failures, got, want)
		}
	}
	linear := supervisor.BackoffPolicy{Initial: 50 * time.Millisecond, Max: 50 * time.Millisecond, Factor: 1}
	if got := linear.Delay(4); got != 50*time.Millisecond {
		t.Fatalf("constant backoff=%v", got)
	}
}
