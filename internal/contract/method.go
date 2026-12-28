// Package contract defines the JSON messages shared by the two Relay processes.
// Authentication, state transitions and framing belong to the endpoints.
package contract

// Caller comes from the trusted ingress, never from user-supplied JSON.
type Caller uint8

const (
	Core Caller = iota + 1
	Plugin
	Adapter
	Manager
)

type Method string

const (
	Verify   Method = "verify"
	Inspect  Method = "inspect"
	Dispatch Method = "dispatch"
	Recover  Method = "recover"
	Resume   Method = "resume"
	Bind     Method = "bind"
	Accept   Method = "accept"
	Read     Method = "read"
	Submit   Method = "submit"
	Report   Method = "report"
)

// Allows checks the method boundary only. Core must still authorize the
// workspace, binding, delivery and reviewed version on every call.
func (caller Caller) Allows(m Method) bool {
	switch caller {
	case Core:
		return m == Verify || m == Inspect || m == Dispatch || m == Recover || m == Resume
	case Plugin:
		return m == Bind || m == Accept || m == Read || m == Report
	case Adapter:
		return m == Submit || m == Report
	case Manager:
		return managerCommands[m] != nil
	}
	return false
}
