package core_test

import (
	"errors"
	"testing"

	c "github.com/lvxinrong/squid-relay/internal/contract"
	"github.com/lvxinrong/squid-relay/internal/core"
)

func TestForceUnregisterConfirmedBinding(t *testing.T) {
	f := setup(t, nil, nil)
	d := f.send(f.draft())
	ws := f.mgr.Workspace
	generation := func() uint64 {
		n, err := f.db.Generation(f.ctx, ws)
		check(t, err)
		return n
	}
	deny := func(q c.RequestID, worker c.WorkerID, binding c.BindingID, code c.Code) {
		t.Helper()
		before := generation()
		err := f.e.ForceUnregister(f.ctx, q, ws, worker, binding, "confirmed")
		var fault *c.Fault
		if !errors.As(err, &fault) || fault.Code != code {
			t.Fatalf("want %s, got %v", code, err)
		}
		if generation() != before {
			t.Fatal("rejection changed durable state")
		}
	}
	worker := f.reg.WorkerID
	binding := f.binding.BindingID
	q := id()
	deny(q, worker, "", c.InvalidRequest)
	deny(q, worker, "  ", c.InvalidRequest)
	deny(q, worker, "different", c.Conflict)
	if f.current().Pending != d.DispatchID || f.get(d).Status != "awaiting_accept" {
		t.Fatal("wrong confirmation revoked a pending dispatch")
	}

	force := func() error { return f.e.ForceUnregister(f.ctx, q, ws, worker, binding, "confirmed") }
	check(t, force())
	removed := manager[core.Worker](f, "worker.get", f.reg.WorkerRef)
	if removed.Status != "unbound" || removed.Reason != "confirmed" || f.get(d).Status != "revoked" {
		t.Fatal("confirmed removal did not revoke the original binding")
	}
	before := generation()
	check(t, force())
	deny(q, worker, "different", c.Conflict)
	if generation() != before {
		t.Fatal("duplicate removal committed twice")
	}

	reg := manager[core.RegistrationResult](f, "worker.register", f.reg.Registration)
	deny(id(), reg.WorkerID, binding, c.Conflict) // pending worker has no binding
	replacement := call[c.Binding](f, f.plugin, id(), c.Bind, c.BindInput{Session: f.plugin.Session, Code: reg.Code})
	deny(id(), reg.WorkerID, binding, c.Conflict)
	f.shutdown()
	f.open(nil)
	before = generation()
	check(t, force())
	deny(q, worker, replacement.BindingID, c.Conflict)
	if generation() != before || f.current().Worker != reg.WorkerID {
		t.Fatal("replay affected the replacement binding")
	}
}
