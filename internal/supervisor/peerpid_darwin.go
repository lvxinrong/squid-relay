//go:build darwin

package supervisor

import (
	"fmt"
	"net"
	"syscall"
)

// LOCAL_PEERPID from Darwin's sys/socket.h. SOL_LOCAL is zero.
const darwinLocalPeerPID = 0x002

func peerPID(conn *net.UnixConn) (int, error) {
	raw, err := conn.SyscallConn()
	if err != nil {
		return 0, err
	}
	var pid int
	var sockErr error
	if err := raw.Control(func(fd uintptr) {
		pid, sockErr = syscall.GetsockoptInt(int(fd), 0, darwinLocalPeerPID)
	}); err != nil {
		return 0, err
	}
	if sockErr != nil {
		return 0, sockErr
	}
	if pid <= 0 {
		return 0, fmt.Errorf("supervisor: invalid peer PID")
	}
	return pid, nil
}
