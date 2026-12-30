package notify

import (
	"context"
	"errors"
	"strings"
	"sync"
	"sync/atomic"
	"testing"

	c "github.com/lvxinrong/squid-relay/internal/contract"
)

func TestPrivateReminders(t *testing.T) {
	var calls atomic.Int32
	d := Desktop{Show: func(_ context.Context, title, message string) error {
		if title != "Squid Relay" || message == "" || strings.Contains(message, "private") {
			t.Error("unexpected desktop content")
		}
		calls.Add(1)
		return nil
	}}
	wait := Wait{"private workspace", "private wait", c.AwaitingApproval}
	var group sync.WaitGroup
	for range 12 {
		group.Go(func() {
			if err := d.Notify(t.Context(), wait); err != nil {
				t.Error(err)
			}
		})
	}
	group.Wait()
	if calls.Load() != 1 {
		t.Fatal("duplicate approval")
	}
	d.Resolve(wait)
	for _, kind := range []c.EventKind{c.AwaitingApproval, c.HostOffline, c.CollectionBlocked, AcceptTimeout, ReviewPending, c.AcceptBlocked, c.InjectionBlocked} {
		if err := d.Notify(t.Context(), Wait{wait.Workspace, wait.ID, kind}); err != nil {
			t.Fatal(err)
		}
	}
	for _, w := range []Wait{{"A", "another", c.AwaitingApproval}, {wait.Workspace, "another", c.AwaitingApproval}} {
		if err := d.Notify(t.Context(), w); err != nil {
			t.Fatal(err)
		}
	}
	if err := d.Notify(t.Context(), Wait{"A", "x", "private restart"}); err == nil || calls.Load() != 10 {
		t.Fatal("incorrect filtering")
	}
}

func TestFailedNotification(t *testing.T) {
	d := Desktop{Show: func(context.Context, string, string) error { return errors.New("private diagnostic") }}
	w := Wait{"A", "x", c.HostOffline}
	if err := d.Notify(t.Context(), w); err == nil || strings.Contains(err.Error(), "private") {
		t.Fatal("failure not sanitized")
	}
	shown := false
	d.Show = func(context.Context, string, string) error { shown = true; return nil }
	if err := d.Notify(t.Context(), w); err != nil || !shown {
		t.Fatal("retry suppressed")
	}
}

func TestLateFailure(t *testing.T) {
	var calls atomic.Int32
	started, release := make(chan struct{}), make(chan struct{})
	d := Desktop{Show: func(context.Context, string, string) error {
		if calls.Add(1) == 1 {
			close(started)
			<-release
			return errors.New("late failure")
		}
		return nil
	}}
	w := Wait{"A", "wait", c.HostOffline}
	done := make(chan error, 1)
	go func() { done <- d.Notify(t.Context(), w) }()
	<-started
	d.Resolve(w)
	err := d.Notify(t.Context(), w)
	close(release)
	if <-done == nil || err != nil || d.Notify(t.Context(), w) != nil || calls.Load() != 2 {
		t.Fatal("late failure cleared a new notification")
	}
}
