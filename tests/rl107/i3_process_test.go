//go:build rl107i2 && rl107i3

package rl107_test

import (
	"os"
	"path/filepath"
	"syscall"
	"testing"
)

func i3Rig(t *testing.T, env string) *rig {
	t.Helper()
	// Reuse I2's process driver, never its simulated terminal.
	t.Setenv("I2_RELAY", os.Getenv(env))
	return newRig(t)
}
func TestI3Binary(t *testing.T) {
	r := i3Rig(t, "I3_PROD")
	r.run()
	r.signal(r.current.parent, syscall.SIGTERM)
	must(t, r.foreground.Wait())
	r.foreground = nil
	r.gone(r.current)
	r.current = ids{}
	r.noSockets()
	r.start()
	if _, err := r.cli("start"); err == nil || r.status() != r.current {
		t.Fatal("duplicate instance")
	}
	old := r.current
	if out, err := r.cli("restart"); err != nil {
		t.Fatal(out, err)
	}
	r.ready()
	r.gone(old)
	r.stop()
	if exists(filepath.Join(r.dir, "data", "managers.json")) {
		t.Fatal("automatic registration")
	}
	key := filepath.Join(r.dir, "data", "code.key")
	must(t, os.Rename(key, key+".saved"))
	if _, err := r.cli("start"); err == nil || exists(key) {
		t.Fatal("lost key accepted")
	}
	r.noSockets()
	must(t, os.Rename(key+".saved", key))
	r.start()
	r.stop()
}
