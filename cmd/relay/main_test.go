package main

import (
	"bytes"
	"context"
	"errors"
	"strings"
	"testing"
)

func TestEntrypoints(t *testing.T) {
	var out bytes.Buffer
	role := func(name string) runFunc {
		return func(_ context.Context, args []string) error { out.WriteString(name); return nil }
	}
	e := entrypoints{role("core"), role("child"), role("cli")}
	for cmd, want := range map[string]string{"run": "core", "__communication": "child", "start": "cli", "stop": "cli", "status": "cli", "restart": "cli", "manager": "cli", "worker": "cli"} {
		out.Reset()
		if e.run(t.Context(), []string{cmd}, &out, &out) != 0 || out.String() != want {
			t.Errorf("%s -> %s", cmd, out.String())
		}
	}
}

func TestUnwiredCommandsFailClosed(t *testing.T) {
	var out bytes.Buffer
	e := entrypoints{}
	for cmd, want := range map[string]int{"version": 0, "help": 0, "run": 1, "start": 1, "__communication": 1, "secret": 2} {
		out.Reset()
		if got := e.run(t.Context(), []string{cmd}, &out, &out); got != want || out.Len() == 0 || strings.Contains(out.String(), "secret") {
			t.Fatalf("exit %d, %s", got, out.String())
		}
	}
	e.cli = func(context.Context, []string) error { return errors.New("secret") }
	out.Reset()
	if e.run(t.Context(), []string{"status"}, &out, &out) == 0 || strings.Contains(out.String(), "secret") {
		t.Fatal("error was ignored or leaked")
	}
}
