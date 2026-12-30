package core_test

import (
	"reflect"
	"testing"

	c "github.com/lvxinrong/squid-relay/internal/contract"
	"github.com/lvxinrong/squid-relay/internal/core"
)

func TestCancelRepliedRound(t *testing.T) {
	for _, when := range []string{"during", "after"} {
		t.Run(when, func(t *testing.T) {
			f := setup(t, nil, nil)
			// A preceding reviewed round must retain its own decision and reply.
			first := f.draft()
			earlier := f.send(first)
			f.accept(earlier)
			f.submit(earlier, c.Replied)
			r := manager[core.Round](f, "round.review", review(f.view(first), c.Clarify))
			history := f.view(first)
			task := c.TaskRef{TaskID: r.TaskID}
			d := f.send(r)
			f.accept(d)
			before := f.view(r)
			if when == "during" {
				intent := manager[core.Task](f, "task.cancel", task)
				if !intent.Cancel || intent.Status != "running" || f.view(r).Round != before.Round || !f.get(d).Pending {
					t.Fatal("cancellation took effect before collection")
				}
			}
			receipt := f.submit(d, c.Replied)
			if when == "after" {
				before = f.view(r)
				if before.Status != "pending_review" || before.ReplyVersion != string(d.DispatchID) || len(manager[core.Overview](f, "workspace.overview", struct{}{}).Reviews) != 1 {
					t.Fatal("expected a reviewable reply before cancellation")
				}
				manager[core.Task](f, "task.cancel", task)
			}
			// During execution no review snapshot was ever published. Even a
			// request with the correct delivery ID and latest version must fail.
			vote := review(before, c.Approve)
			if when == "during" {
				vote.Version = string(d.DispatchID)
				vote.ExpectedStateVersion = f.view(r).StateVersion
			}
			for pass := range 2 {
				if pass == 1 {
					f.shutdown()
					f.open(nil)
				}
				current := manager[core.Task](f, "task.get", task)
				view := f.view(r)
				rounds := manager[struct {
					Items []core.Round `json:"items"`
				}](f, "round.list", task).Items
				overview := manager[core.Overview](f, "workspace.overview", struct{}{})
				if current.Status != "canceled" || view.Status != "canceled" || view.StateVersion != before.StateVersion+1 || len(overview.Reviews) != 0 {
					t.Fatalf("pass %d: task=%s round=%s version=%d->%d reviews=%d", pass, current.Status, view.Status, before.StateVersion, view.StateVersion, len(overview.Reviews))
				}
				if len(rounds) != 2 || rounds[1] != view.Round || rounds[0] != history.Round || !reflect.DeepEqual(f.view(first), history) {
					t.Fatal("round list disagrees with detail or prior round changed")
				}
				delivery := f.get(d)
				if view.Revision != r.Revision || view.ReplyVersion != string(d.DispatchID) || view.Receipt == nil || *view.Receipt != receipt || delivery.Status != string(c.Replied) || delivery.Receipt == nil || *delivery.Receipt != receipt {
					t.Fatal("lost original version, answer or delivery fact")
				}
				f.deny(f.mgr, id(), "round.review", vote, c.Conflict)
			}
		})
	}
}

func TestCancelRollback(t *testing.T) {
	for _, method := range []c.Method{"task.cancel", c.Submit} {
		t.Run(string(method), func(t *testing.T) {
			failure := &failNextCommit{}
			f := setup(t, nil, func(s core.Store) core.Store { failure.Store = s; return failure })
			r := f.draft()
			d := f.send(r)
			f.accept(d)
			task := c.TaskRef{TaskID: r.TaskID}
			p, q := f.mgr, id()
			var payload any = task
			if method == c.Submit {
				manager[core.Task](f, "task.cancel", task)
				p, payload = f.receipt(d, c.Replied)
			} else {
				f.submit(d, c.Replied)
			}
			before := f.view(r)
			beforeTask := manager[core.Task](f, "task.get", task)
			beforeBoard, beforeDispatch := f.current(), f.get(d)
			failure.fail.Store(true)
			f.deny(p, q, method, payload, c.Conflict)
			if !reflect.DeepEqual(f.view(r), before) || manager[core.Task](f, "task.get", task) != beforeTask ||
				f.current() != beforeBoard || !reflect.DeepEqual(f.get(d), beforeDispatch) {
				t.Fatal("partial cancellation after failed commit")
			}
			_, err := f.run(p, q, method, payload)
			check(t, err)
			if f.view(r).Status != "canceled" || manager[core.Task](f, "task.get", task).Status != "canceled" {
				t.Fatal("same-ID retry did not complete cancellation")
			}
		})
	}
}
