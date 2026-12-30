package core_test

import (
	"context"
	"testing"

	c "github.com/lvxinrong/squid-relay/internal/contract"
	"github.com/lvxinrong/squid-relay/internal/core"
)

func hostWithObservations(states ...string) *host {
	h := &host{}
	h.hook = func(_ context.Context, r c.Request) ([]byte, error) {
		if r.Method != c.Recover {
			return nil, nil
		}
		i := int(h.recoveries.Load()) - 1
		if i >= len(states) {
			return nil, c.Failure(c.Conflict)
		}
		d, err := c.DecodeObject[c.Delivery](r.Payload)
		if err != nil {
			return nil, err
		}
		return c.EncodeResult(r.ID, c.Observation{DispatchID: d.DispatchID, Observation: states[i]})
	}
	return h
}

func (f *rig) checkEvents(d core.Dispatch, kind c.EventKind, count int) {
	f.t.Helper()
	var events []c.Event
	check(f.t, f.db.List(f.ctx, f.mgr.Workspace, core.EventKind, string(d.DispatchID), &events))
	if len(events) != count {
		f.t.Fatalf("want %d %s events, got %+v", count, kind, events)
	}
	for _, event := range events {
		if event.Kind != kind || event.Delivery != d.Delivery {
			f.t.Fatalf("unexpected event %+v", event)
		}
	}
}

func TestAcceptBlockedCommitBoundary(t *testing.T) {
	for _, tc := range []struct {
		stage   string
		kind    c.EventKind
		reasons core.Reasons
		probes  int32
	}{
		{"awaiting_accept", c.AcceptBlocked, core.Reasons{Accept: true}, 1},
		{"running", c.InjectionBlocked, core.Reasons{Injection: true}, 2},
	} {
		t.Run(tc.stage, func(t *testing.T) {
			h := hostWithObservations("received", "running")
			sink := make(desktop, 4)
			failure := &failNextCommit{}
			f := setupConfig(t, h, func(s core.Store) core.Store { failure.Store = s; return failure }, sink.config(0))
			r := f.draft()
			d := f.send(r)
			if tc.stage == "running" {
				// Drop the successful Accept response before the caller can act on it.
				_, err := f.run(f.plugin, "accept", c.Accept, d.Delivery)
				check(t, err)
			} else {
				failure.fail.Store(true)
				f.deny(f.plugin, "accept", c.Accept, d.Delivery, c.Conflict)
			}
			event := c.Event{Delivery: d.Delivery, Kind: c.AcceptBlocked}
			bad := event
			bad.BindingID = "old"
			f.deny(f.plugin, id(), c.Report, bad, c.Forbidden)
			bad = event
			bad.DispatchID = "other"
			f.deny(f.plugin, id(), c.Report, bad, c.Forbidden)
			failure.fail.Store(true)
			f.deny(f.plugin, "blocked", c.Report, event, c.Conflict)
			f.checkEvents(d, tc.kind, 0)
			if f.current().Reminder.ID != "" || f.get(d).Alert != "" {
				t.Fatal("failed report commit leaked state")
			}
			sink.quiet(t)
			report := func() { call[struct{}](f, f.plugin, "blocked", c.Report, event) }
			report()
			sink.confirm(f)
			f.checkEvents(d, tc.kind, 1)
			episode := f.current().Reminder
			report()
			f.report(d, c.AcceptBlocked)
			if tc.stage == "running" {
				f.report(d, c.InjectionBlocked)
			}
			manager[core.Dispatch](f, "dispatch.recover", ref(d))
			f.wait(func() bool { return f.get(d).Observation == "received" })
			got, board := f.get(d), f.current()
			if got.Status != tc.stage || !got.Pending || got.Alert != tc.kind || got.Reasons != tc.reasons ||
				board.Pending != d.DispatchID || board.Reminder != episode || got.Receipt != nil {
				t.Fatalf("received changed blocked dispatch: %+v, reminder %+v", got, board.Reminder)
			}
			alerts := manager[core.Overview](f, "workspace.overview", struct{}{}).Alerts
			if len(alerts) != 1 || alerts[0] != d.DispatchID {
				t.Fatalf("unexpected alerts %v", alerts)
			}
			f.checkEvents(d, tc.kind, 1)
			if tc.stage == "running" {
				if v := f.view(r); v.Accepted != d.DispatchID || v.Status != "running" || v.Receipt != nil {
					t.Fatal("lost original acceptance")
				}
				f.recover(d)
			} else {
				call[c.Accepted](f, f.plugin, "accept", c.Accept, d.Delivery)
			}
			report() // A replay after the phase change must not create a new reason.
			if f.current().Reminder.ID != "" || f.get(d).Reasons != (core.Reasons{}) {
				t.Fatal("block survived recovery or was revived by replay")
			}
			f.submit(d, c.Replied)
			f.deny(f.plugin, id(), c.Report, event, c.Conflict)
			f.checkEvents(d, tc.kind, 1)
			if h.sends.Load() != 1 || h.recoveries.Load() != tc.probes {
				t.Fatal("unexpected host work")
			}
			sink.quiet(t)
		})
	}
}

func TestOfflineEventEpisodes(t *testing.T) {
	for _, first := range []string{"recover", "report"} {
		t.Run(first, func(t *testing.T) {
			h := hostWithObservations("offline", "running", "offline", "running")
			sink := make(desktop, 4)
			f := setupConfig(t, h, nil, sink.config(0))
			d := f.send(f.draft())
			f.accept(d)
			var previous string
			for n := 1; n <= 2; n++ {
				q := id()
				report := func() {
					p := f.plugin
					p.Caller = c.Adapter
					call[struct{}](f, p, q, c.Report, c.Event{Delivery: d.Delivery, Kind: c.HostOffline})
				}
				if first == "recover" {
					f.connect(h) // Reconciliation learns of the outage before Report arrives.
				} else {
					report()
					manager[core.Dispatch](f, "dispatch.recover", ref(d))
				}
				f.wait(func() bool { return f.get(d).Observation == "offline" })
				sink.confirm(f)
				f.checkEvents(d, c.HostOffline, n)
				episode := f.current().Reminder
				report()
				report()
				f.report(d, c.HostOffline)
				f.checkEvents(d, c.HostOffline, n)
				if episode.ID == previous || f.current().Reminder != episode || !f.get(d).Reasons.Offline {
					t.Fatal("expected one distinct reminder per outage")
				}
				previous = episode.ID
				f.recover(d)
				report()
				if f.current().Reminder.ID != "" || f.get(d).Reasons.Offline {
					t.Fatal("replay revived resolved outage")
				}
				f.checkEvents(d, c.HostOffline, n)
				sink.quiet(t)
			}
			if h.sends.Load() != 1 || h.recoveries.Load() != 4 || !f.get(d).Pending {
				t.Fatal("unexpected host work or released dispatch")
			}
		})
	}
}
