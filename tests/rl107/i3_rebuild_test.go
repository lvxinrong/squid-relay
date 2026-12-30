//go:build rl107i2 && rl107i3

package rl107_test

import (
	"strings"
	"syscall"
	"testing"

	c "github.com/lvxinrong/squid-relay/internal/contract"
	"github.com/lvxinrong/squid-relay/internal/core"
)

// The host may finish an already accepted turn while communication is down.
// Keep its history inaccessible until the old child can no longer read it.
func TestI3Rebuild(t *testing.T) {
	x := setup3(t)
	p := x.deliver()
	v := x.launch(p, false)
	old := x.current
	x.k.update(func() {
		x.signal(old.child, syscall.SIGKILL)
		x.k.turns[0] = ended(v, "completed")
		x.k.activity = "idle"
	})
	x.replaced(old)
	eventually(t, "autonomous Submit", func() bool { return strings.Contains(read(x.file("commits")), "submit\n") })
	x.s = x.connect(x.account)
	x.received(v, c.Replied)
	x.hook(x.k.target, p.signal, 2, "")
	if x.count("submissions") != 1 {
		t.Fatal("unexpected Submit count")
	}
	x.summary(1, 3, 1, 1, 0, 0)
}
func TestI3Revocation(t *testing.T) {
	for _, winner := range []string{"revoke", "accept"} {
		t.Run(winner, func(t *testing.T) {
			x := setup3(t)
			p := x.deliver()
			if winner == "revoke" {
				call[core.Dispatch](t, x.s, "dispatch.revoke", x.ref)
				x.hook(x.k.target, p.signal, 2, "")
				if d := x.get(); d.Status != "revoked" || d.Pending || d.Receipt != nil {
					t.Fatal("revocation not respected")
				}
				x.summary(1, 2, 0, 0, 0, 0)
			} else {
				v := x.launch(p, false)
				invoke(t.Context(), x.s, prepare(t, "dispatch.revoke", x.ref)).check(t, c.Conflict)
				x.finish(v)
				x.summary(1, 2, 1, 1, 0, 0)
			}
		})
	}
}
