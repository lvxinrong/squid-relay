// Package supervisor owns the Relay single-instance lock, the parent's UDS
// listener and the lifecycle of its one communication child process.
package supervisor

import (
	"errors"
	"fmt"
	"os"
	"path/filepath"
	"sync"
	"syscall"
)

// ErrInstanceLocked means another live instance holds the same lock file.
// A caller must not remove or otherwise touch the running instance's socket.
var ErrInstanceLocked = errors.New("supervisor: instance lock is already held")

// InstanceLock is an advisory exclusive lock held by an open file descriptor
// until Close. The lock file is deliberately never removed: keeping its inode
// avoids the unlink-and-recreate race between two instances.
type InstanceLock struct {
	mu     sync.Mutex
	file   *os.File
	closed bool
	err    error
}

// AcquireInstanceLock opens path without truncating it, takes a non-blocking
// exclusive flock, and only then records this process's PID. A failed attempt
// leaves existing file contents and sockets untouched.
func AcquireInstanceLock(path string) (*InstanceLock, error) {
	if path == "" {
		return nil, fmt.Errorf("%w: empty lock path", ErrInvalidConfig)
	}
	if err := os.MkdirAll(filepath.Dir(path), 0o700); err != nil {
		return nil, err
	}
	file, err := os.OpenFile(path, os.O_CREATE|os.O_RDWR, 0o600)
	if err != nil {
		return nil, err
	}
	if err := syscall.Flock(int(file.Fd()), syscall.LOCK_EX|syscall.LOCK_NB); err != nil {
		_ = file.Close()
		if errors.Is(err, syscall.EWOULDBLOCK) || errors.Is(err, syscall.EAGAIN) {
			return nil, fmt.Errorf("%w: %s", ErrInstanceLocked, path)
		}
		return nil, fmt.Errorf("supervisor: lock %s: %w", path, err)
	}
	if err := file.Truncate(0); err != nil {
		_ = syscall.Flock(int(file.Fd()), syscall.LOCK_UN)
		_ = file.Close()
		return nil, err
	}
	if _, err := file.Seek(0, 0); err != nil {
		_ = syscall.Flock(int(file.Fd()), syscall.LOCK_UN)
		_ = file.Close()
		return nil, err
	}
	if _, err := fmt.Fprintf(file, "%d\n", os.Getpid()); err != nil {
		_ = syscall.Flock(int(file.Fd()), syscall.LOCK_UN)
		_ = file.Close()
		return nil, err
	}
	return &InstanceLock{file: file}, nil
}

// Close releases the flock and descriptor. It is idempotent and leaves the
// lock file in place so a lock always names the same inode.
func (l *InstanceLock) Close() error {
	if l == nil {
		return nil
	}
	l.mu.Lock()
	defer l.mu.Unlock()
	if l.closed {
		return l.err
	}
	l.closed = true
	if l.file == nil {
		return nil
	}
	unlockErr := syscall.Flock(int(l.file.Fd()), syscall.LOCK_UN)
	closeErr := l.file.Close()
	l.err = errors.Join(unlockErr, closeErr)
	return l.err
}

// validateBorrowedLock checks that the caller still owns an open lock for
// exactly the configured lock file. The InstanceLock remains owned by the
// caller; validation never closes or releases it.
func validateBorrowedLock(lock *InstanceLock, lockPath string) error {
	if lock == nil {
		return fmt.Errorf("%w: borrowed lock is nil", ErrInvalidConfig)
	}
	lock.mu.Lock()
	defer lock.mu.Unlock()
	if lock.closed || lock.file == nil {
		return fmt.Errorf("%w: borrowed lock is closed", ErrInvalidConfig)
	}
	heldInfo, err := lock.file.Stat()
	if err != nil {
		return fmt.Errorf("%w: borrowed lock is not open", ErrInvalidConfig)
	}
	pathInfo, err := os.Stat(lockPath)
	if err != nil {
		return fmt.Errorf("%w: lock path is not the held file", ErrInvalidConfig)
	}
	if !os.SameFile(heldInfo, pathInfo) {
		return fmt.Errorf("%w: borrowed lock does not match LockPath", ErrInvalidConfig)
	}
	return nil
}
