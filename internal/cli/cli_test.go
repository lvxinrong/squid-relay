package cli

import (
	"bytes"
	"context"
	"errors"
	"io"
	"os"
	"path/filepath"
	"slices"
	"strings"
	"testing"

	c "github.com/lvxinrong/squid-relay/internal/contract"
	"github.com/pelletier/go-toml/v2"
)

type local struct {
	root         string
	actions      []string
	capacity     int
	stopErr      error
	registration Registration
	removed      []Removal
}

func (l *local) Start(context.Context) error {
	l.actions = append(l.actions, "start")
	raw, err := os.ReadFile(filepath.Join(l.root, "config.toml"))
	if err != nil {
		return err
	}
	var config struct {
		Core struct {
			Capacity int `toml:"queue_capacity"`
		} `toml:"core"`
	}
	if err := toml.Unmarshal(raw, &config); err != nil {
		return err
	}
	l.capacity = config.Core.Capacity
	return nil
}

func (l *local) Stop(context.Context) error {
	l.actions = append(l.actions, "stop")
	return l.stopErr
}

func (l *local) Status(context.Context) (Status, error) {
	l.actions = append(l.actions, "status")
	return Status{12, 13}, nil
}

func (l *local) RegisterManager(_ context.Context, r Registration) (c.WorkspaceID, error) {
	l.registration = r
	return "A", nil
}

func (l *local) ForceUnregister(_ context.Context, r Removal) error {
	l.removed = append(l.removed, r)
	return nil
}

func TestLifecycle(t *testing.T) {
	l := &local{root: t.TempDir()}
	var out bytes.Buffer
	cli := CLI{Control: l, Out: &out}
	run := func(cmd string) {
		t.Helper()
		if err := cli.Run(t.Context(), []string{cmd}); err != nil {
			t.Fatal(err)
		}
	}
	config := func(capacity string) {
		t.Helper()
		data := []byte("[core]\nqueue_capacity = " + capacity + "\n")
		if err := os.WriteFile(filepath.Join(l.root, "config.toml"), data, 0600); err != nil {
			t.Fatal(err)
		}
	}
	config("5")
	run("start")
	if l.capacity != 5 {
		t.Fatal("wrong root")
	}
	run("status")
	if out.String() != "core_pid=12 communication_pid=13\n" {
		t.Fatal("missing process state")
	}
	config("7")
	run("restart")
	if l.capacity != 7 {
		t.Fatal("configuration not reloaded")
	}
	run("stop")
	l.stopErr = errors.New("still running")
	if err := cli.Run(t.Context(), []string{"restart"}); !errors.Is(err, l.stopErr) {
		t.Fatal("ignored shutdown error")
	}
	if !slices.Equal(l.actions, []string{"start", "status", "stop", "start", "stop", "stop"}) {
		t.Fatal(l.actions)
	}
}

func TestLocalUserOnly(t *testing.T) {
	l := &local{root: t.TempDir()}
	var out bytes.Buffer
	cli := CLI{Control: l, Out: &out}
	register := []string{"manager", "register", "--project", l.root}
	remove := strings.Fields("worker unregister --force --workspace A --worker W --binding B --reason private")
	for _, args := range [][]string{remove, register} {
		cli.Confirm = nil
		if err := cli.Run(t.Context(), args); err == nil {
			t.Fatal("missing confirmation")
		}
		cli.Confirm = func(context.Context, string) error { return errors.New("cancel") }
		if err := cli.Run(t.Context(), args); err == nil {
			t.Fatal("ignored cancellation")
		}
	}
	if len(l.removed) != 0 || l.registration.ID != "" || out.Len() != 0 {
		t.Fatal("side effect without user approval")
	}
	var prompts []string
	cli.Confirm = func(_ context.Context, msg string) error { prompts = append(prompts, msg); return nil }
	if err := cli.Run(t.Context(), register); err != nil {
		t.Fatal(err)
	}
	want, err := filepath.EvalSymlinks(l.root)
	if err != nil || l.registration.Project != want || l.registration.ID == "" || !strings.Contains(out.String(), `workspace_id="A"`) {
		t.Fatal("registration not scoped")
	}
	if err := cli.Run(t.Context(), remove); err != nil {
		t.Fatal(err)
	}
	if len(l.removed) != 1 {
		t.Fatal("missing removal")
	}
	r := l.removed[0]
	if r.ID == "" || r.ID == l.registration.ID || r.Workspace != "A" || r.Worker != "W" || r.Binding != "B" || r.Reason != "private" {
		t.Fatal("incorrect removal")
	}
	if err := cli.Run(t.Context(), append(remove, "--request-id", string(r.ID))); err != nil {
		t.Fatal(err)
	}
	if len(l.removed) != 2 || l.removed[1] != r || !strings.Contains(out.String(), string(r.ID)) {
		t.Fatal("new key on retry")
	}
	if len(prompts) != 3 || !strings.Contains(prompts[1], `"B"`) || strings.Contains(out.String(), "private") {
		t.Fatal("incorrect disclosure")
	}
}

func TestInvalidCommands(t *testing.T) {
	cli := CLI{Control: &local{root: t.TempDir()}, Out: io.Discard, Confirm: func(context.Context, string) error {
		t.Fatal("unexpected prompt")
		return nil
	}}
	for _, cmd := range []string{
		"", "run", "__communication", "status extra", "stop --force",
		"manager register --project .", "manager register --token value",
		"worker unregister --worker W",
		"worker unregister --worker W --workspace A --binding B --reason x",
		"worker unregister --force --worker W --workspace A --reason x",
		"worker unregister --force --worker W --workspace A --binding B",
		"worker unregister --force --worker W --workspace A --binding B --reason x --yes",
	} {
		if err := cli.Run(t.Context(), strings.Fields(cmd)); err == nil {
			t.Fatalf("accepted %q", cmd)
		}
	}
}
