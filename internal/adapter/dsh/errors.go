// Package dsh adapts a live DeepSeek Harness (DSH) Worker plugin to Relay's
// TerminalAdapter and Collector boundaries. The adapter talks to the plugin
// over a private Unix socket and never reads Relay storage directly.
package dsh

import "errors"

// ErrHostOffline is returned by Verify only when the host lease gives explicit
// evidence that the DSH process is stopped or gone. An IPC transport error
// without that lease evidence is reported as UNAVAILABLE instead, by contract.
var ErrHostOffline = errors.New("dsh host offline")

const (
	// TerminalType is the stable terminal identifier used on the wire.
	TerminalType = "dsh"
	// ProtocolVersion is the DSH plugin host RPC protocol implemented here.
	ProtocolVersion = 1
)
