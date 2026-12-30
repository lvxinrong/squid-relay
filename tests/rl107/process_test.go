//go:build rl107i2

package rl107_test

import (
	"context"
	"database/sql"
	"encoding/json/v2"
	"errors"
	"fmt"
	_ "modernc.org/sqlite"
	"net"
	"os"
	"os/exec"
	"path/filepath"
	"strings"
	"syscall"
	"testing"
	"time"
)

type ids struct{ parent, child int }
type rig struct {
	t                    *testing.T
	bin, home, dir, host string
	port                 int
	current              ids
	foreground           *exec.Cmd
	secrets              []string
}

func must(t *testing.T, err error) {
	t.Helper()
	if err != nil {
		t.Fatal(err)
	}
}
func eventually(t *testing.T, label string, ok func() bool) {
	t.Helper()
	end := time.Now().Add(10 * time.Second)
	for !ok() {
		if time.Now().After(end) {
			t.Fatal("timeout:", label)
		}
		time.Sleep(10 * time.Millisecond)
	}
}
func read(path string) string { b, _ := os.ReadFile(path); return string(b) }
func exists(path string) bool { _, err := os.Stat(path); return err == nil }
func newRig(t *testing.T) *rig {
	bin := os.Getenv("I2_RELAY")
	if !filepath.IsAbs(bin) {
		t.Fatal("build with testdata/i2/overlay.py first")
	}
	home, err := os.MkdirTemp("/private/tmp", "s2.")
	must(t, err)
	r := &rig{t: t, bin: bin, home: home, dir: filepath.Join(home, ".squid-relay"), host: filepath.Join(home, "host")}
	t.Cleanup(r.cleanup)
	for _, path := range []string{r.dir, r.host, filepath.Join(r.dir, "run")} {
		must(t, os.Mkdir(path, 0700))
	}
	r.write("i2-only", "")
	l, err := net.Listen("tcp4", "127.0.0.1:0")
	must(t, err)
	r.port = l.Addr().(*net.TCPAddr).Port
	must(t, l.Close())
	config := fmt.Sprintf("[mcp]\nport=%d\n[core]\nqueue_capacity=1\n[dispatch]\naccept_timeout='120s'\n", r.port)
	must(t, os.WriteFile(filepath.Join(r.dir, "config.toml"), []byte(config), 0600))
	return r
}

func (r *rig) file(name string) string { return filepath.Join(r.host, name) }
func (r *rig) write(name, data string) {
	r.t.Helper()
	must(r.t, os.WriteFile(r.file(name), []byte(data), 0600))
}
func (r *rig) hold(name string)      { r.write("hold-"+name, "") }
func (r *rig) release(name string)   { must(r.t, os.Remove(r.file("hold-"+name))) }
func (r *rig) count(name string) int { return strings.Count(read(r.file(name)), "\n") }
func (r *rig) wait(name string, n int) {
	r.t.Helper()
	eventually(r.t, name, func() bool { return r.count(name) >= n })
}
func (r *rig) hit(name string) { r.t.Helper(); r.wait("hit-"+name, 1) }
func (r *rig) command(ctx context.Context, args ...string) *exec.Cmd {
	cmd := exec.CommandContext(ctx, r.bin, args...)
	cmd.Dir = r.home
	cmd.Env = []string{"HOME=" + r.home, "TMPDIR=" + r.home, "PATH=/usr/bin:/bin", "GORACE=halt_on_error=1 atexit_sleep_ms=0 log_path=" + r.home + "/race"}
	return cmd
}
func (r *rig) cli(op string) (string, error) {
	ctx, cancel := context.WithTimeout(context.Background(), 25*time.Second)
	defer cancel()
	raw, err := r.command(ctx, op).CombinedOutput()
	return string(raw), err
}
func (r *rig) status() ids {
	out, err := r.cli("status")
	var p ids
	if err != nil {
		return ids{}
	}
	if n, _ := fmt.Sscanf(out, "core_pid=%d communication_pid=%d", &p.parent, &p.child); n != 2 {
		return ids{}
	}
	return p
}
func (r *rig) log() string { return read(filepath.Join(r.dir, "logs", "core.log")) }
func (r *rig) epoch(pid int) uint64 {
	for _, line := range strings.Split(r.log(), "\n") {
		var event struct {
			Msg   string `json:"msg"`
			Epoch uint64 `json:"epoch"`
			PID   int    `json:"pid"`
		}
		if json.Unmarshal([]byte(line), &event) == nil && event.Msg == "communication connection active" && event.PID == pid {
			return event.Epoch
		}
	}
	return 0
}
func (r *rig) ready() {
	r.t.Helper()
	eventually(r.t, "ready", func() bool {
		p := r.status()
		if p.parent < 2 || p.child < 2 || p.parent == p.child || r.epoch(p.child) == 0 {
			return false
		}
		r.current = p
		return true
	})
	r.t.Logf("ready parent=%d child=%d epoch=%d", r.current.parent, r.current.child, r.epoch(r.current.child))
}
func (r *rig) start() {
	r.t.Helper()
	if out, err := r.cli("start"); err != nil {
		r.t.Fatal("start", err, out, r.log())
	}
	r.ready()
}
func (r *rig) run() {
	r.t.Helper()
	r.foreground = r.command(context.Background(), "run")
	must(r.t, r.foreground.Start())
	r.ready()
	if r.current.parent != r.foreground.Process.Pid {
		r.t.Fatal("wrong foreground pid")
	}
}
func dead(pid int) bool { return pid < 2 || errors.Is(syscall.Kill(pid, 0), syscall.ESRCH) }
func (r *rig) gone(p ids) {
	r.t.Helper()
	eventually(r.t, fmt.Sprintf("reap %+v", p), func() bool { return dead(p.parent) && dead(p.child) })
}
func (r *rig) signal(pid int, sig syscall.Signal) {
	r.t.Helper()
	// Require the PID pair from this instance's private control socket immediately
	// before sending any signal. Never target a process by a lock file alone.
	if pid < 2 || (pid != r.current.parent && pid != r.current.child) || r.status() != r.current {
		r.t.Fatal("unverified test process")
	}
	must(r.t, syscall.Kill(pid, sig))
}
func (r *rig) replaceChild() {
	r.t.Helper()
	old := r.current
	r.signal(old.child, syscall.SIGKILL)
	r.replaced(old)
}
func (r *rig) replaced(old ids) {
	r.t.Helper()
	eventually(r.t, "child replacement", func() bool {
		p := r.status()
		if p.parent != old.parent || p.child < 2 || p.child == old.child || r.epoch(p.child) <= r.epoch(old.child) {
			return false
		}
		r.current = p
		return true
	})
	if !dead(old.child) {
		r.t.Fatal("old child alive")
	}
	r.t.Logf("parent=%d child %d/E%d -> %d/E%d", old.parent, old.child, r.epoch(old.child), r.current.child, r.epoch(r.current.child))
}
func (r *rig) stop() {
	r.t.Helper()
	if out, err := r.cli("stop"); err != nil {
		r.t.Fatal("stop", out, err)
	}
	if r.foreground != nil {
		must(r.t, r.foreground.Wait())
		r.foreground = nil
	}
	r.gone(r.current)
	r.current = ids{}
	r.noSockets()
}
func (r *rig) noSockets() {
	r.t.Helper()
	for _, name := range []string{"control.sock", "relay.sock", "kimi.sock"} {
		if exists(filepath.Join(r.dir, "run", name)) {
			r.t.Fatal("leftover socket", name)
		}
	}
}
func (r *rig) cleanup() {
	t := r.t
	if t.Failed() {
		t.Log("supervisor log:", r.log())
	}
	holds, _ := filepath.Glob(r.file("hold-*"))
	for _, h := range holds {
		os.Remove(h)
	}
	if exists(filepath.Join(r.dir, "run", "control.sock")) {
		_, _ = r.cli("stop")
	}
	if r.foreground != nil {
		// A failure can occur before the control listener starts.
		if r.foreground.ProcessState == nil {
			_ = r.foreground.Process.Kill()
		}
		_ = r.foreground.Wait()
	}
	if r.current.parent > 0 {
		r.gone(r.current)
	}
	races, _ := filepath.Glob(filepath.Join(r.home, "race.*"))
	for _, path := range races {
		t.Error(read(path))
	}
	logs := r.log() + read(filepath.Join(r.dir, "logs", "communication.log"))
	for _, secret := range append(r.secrets, "material-I2-private", "I2-original-private") {
		if secret != "" && strings.Contains(logs, secret) {
			t.Error("private data in runtime log")
		}
	}
	if !t.Failed() {
		must(t, os.RemoveAll(r.home))
	} else {
		t.Log("isolated test evidence", r.home)
	}
}
func (r *rig) rows(kind string) int {
	r.t.Helper()
	db, err := sql.Open("sqlite", "file:"+filepath.Join(r.dir, "data", "relay.db")+"?mode=ro")
	must(r.t, err)
	defer db.Close()
	var n int
	must(r.t, db.QueryRow("SELECT count(*) FROM objects WHERE kind=?", kind).Scan(&n))
	return n
}

func TestLifecycle(t *testing.T) {
	r := newRig(t)
	r.start()
	if _, err := r.cli("start"); err == nil || r.status() != r.current || r.count("life") != 1 {
		t.Fatal("second instance entered database")
	}
	old := r.current
	if out, err := r.cli("restart"); err != nil {
		t.Fatal(out, err)
	}
	r.ready()
	r.gone(old)
	if r.current.parent == old.parent || r.current.child == old.child {
		t.Fatal("process not replaced")
	}
	r.stop()
	for _, sig := range []syscall.Signal{syscall.SIGINT, syscall.SIGTERM} {
		r.run()
		r.signal(r.current.parent, sig)
		must(t, r.foreground.Wait())
		r.foreground = nil
		r.gone(r.current)
		r.current = ids{}
	}
	if read(r.file("life")) != strings.Repeat("opening\ndb-closed\nunlocked\n", 4) {
		t.Fatal("cleanup order", read(r.file("life")))
	}
}

func TestLiveSocketAndFailure(t *testing.T) {
	r := newRig(t)
	for _, name := range []string{"relay.sock", "control.sock"} {
		path := filepath.Join(r.dir, "run", name)
		ln, err := net.Listen("unix", path)
		must(t, err)
		original, err := os.Stat(path)
		must(t, err)
		if _, err = r.cli("start"); err == nil {
			t.Fatal("started over live socket")
		}
		after, err := os.Stat(path)
		must(t, err)
		if !os.SameFile(original, after) {
			t.Fatal("active socket replaced")
		}
		conn, err := net.DialTimeout("unix", path, time.Second)
		must(t, err)
		conn.Close()
		ln.Close()
	}
	if read(r.file("life")) != strings.Repeat("opening\ndb-closed\nunlocked\n", 2) {
		t.Fatal("startup failure cleanup")
	}
	r.start()
	r.stop()
}

func TestLockCoversStore(t *testing.T) {
	r := newRig(t)
	r.hold("opening")
	r.hold("closed")
	cmd := r.command(context.Background(), "run")
	must(t, cmd.Start())
	r.foreground = cmd
	locked := func() {
		f, err := os.Open(filepath.Join(r.dir, "run", "relay.lock"))
		must(t, err)
		defer f.Close()
		if !errors.Is(syscall.Flock(int(f.Fd()), syscall.LOCK_EX|syscall.LOCK_NB), syscall.EWOULDBLOCK) {
			t.Fatal("not locked")
		}
	}
	r.hit("opening")
	locked()
	if exists(filepath.Join(r.dir, "data", "relay.db")) {
		t.Fatal("premature open")
	}
	r.release("opening")
	r.ready()
	r.signal(r.current.parent, syscall.SIGTERM)
	r.hit("closed")
	locked()
	r.release("closed")
	must(t, cmd.Wait())
	r.foreground = nil
	r.gone(r.current)
	r.current = ids{}
}
