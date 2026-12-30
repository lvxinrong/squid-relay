//go:build !darwin && !linux

package supervisor

import (
	"errors"
	"net"
)

var errPeerPIDUnsupported = errors.New("supervisor: peer PID verification is unsupported on this platform")

func peerPID(*net.UnixConn) (int, error) {
	return 0, errPeerPIDUnsupported
}
