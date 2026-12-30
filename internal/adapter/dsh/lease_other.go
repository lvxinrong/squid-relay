//go:build !unix

package dsh

// On platforms without Unix signals the adapter cannot positively prove that a
// recorded PID is gone; never claim explicit offline from an unverifiable PID.
func processAlive(pid int) bool {
	return pid > 0
}
