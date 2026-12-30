//go:build rl107i2 && rl107i3

package rl107_test

import (
	"crypto/sha256"
	"testing"

	c "github.com/lvxinrong/squid-relay/internal/contract"
	"github.com/lvxinrong/squid-relay/internal/core"
	"github.com/lvxinrong/squid-relay/internal/mcp"
	sdk "github.com/modelcontextprotocol/go-sdk/mcp"
)

func (x *trial3) boardState() core.Board { return call[core.Board](x.t, x.s, "board.get", x.board) }
func TestI3O04(t *testing.T) {
	x := setup3(t)
	other := x.connect(x.account)
	outsider := x.connect(x.register("outsider"))
	p := x.deliver()
	invoke(t.Context(), outsider, prepare(t, "dispatch.get", x.ref)).check(t, c.Forbidden)
	x.hook(x.k.neighbor, p.signal, 2, "")
	if x.boardState().Current != "" || x.get().Status != "awaiting_accept" {
		t.Fatal("non-target advanced task")
	}
	v := x.launch(p, false)
	x.hook(x.k.target, p.signal, 2, "")
	if x.boardState().Current != x.round.TaskID {
		t.Fatal("Accept did not switch board")
	}
	x.finish(v)
	if runCall[core.Dispatch](t, other, x.request).DispatchID != x.ref.DispatchID {
		t.Fatal("send replay changed ID")
	}
	sessions := []*sdk.ClientSession{x.s, other}
	params := [2]*sdk.CallToolParams{}
	for i, s := range sessions {
		m, err := mcp.ReadRound(t.Context(), s, x.round.RoundID)
		must(t, err)
		if m.Answer != answer3 {
			t.Fatal("review text changed")
		}
		// Both clients intend to approve so the next independent task is legal
		// regardless of which reviewer wins. Each has its own ID and comment.
		params[i], err = m.Review(c.Approve, []string{"A1", "A2"}[i])
		must(t, err)
	}
	view := call[core.RoundView](t, x.s, "round.get", c.RoundRef{RoundID: x.round.RoundID})
	if view.Status != "pending_review" || view.Receipt == nil || view.Material.Body != material3 || view.Receipt.TurnID != v.ID {
		t.Fatal("read advanced round")
	}
	gate := make(chan struct{})
	var responses [2]<-chan reply
	for i, s := range sessions {
		responses[i] = async(func() reply { <-gate; return invoke(t.Context(), s, params[i]) })
	}
	close(gate)
	results := []reply{<-responses[0], <-responses[1]}
	win := 0
	if results[0].out.Error != nil {
		win = 1
	}
	first := results[win].check(t, "")
	results[1-win].check(t, c.Conflict)
	replay := invoke(t.Context(), sessions[1-win], params[win]).check(t, "")
	if first.ID != replay.ID || string(first.Result) != string(replay.Result) {
		t.Fatal("review replay")
	}
	t.Logf("winner request=%s binding=%s dispatch=%s turn=%s material sha256=%x version=%d", first.ID, view.Binding, view.Accepted, v.ID, sha256.Sum256([]byte(view.Material.Body)), view.StateVersion)
	before := x.round
	x.draft()
	p = x.deliver()
	if x.boardState().Current != before.TaskID || before.TaskID == x.round.TaskID {
		t.Fatal("premature board switch")
	}
	v = x.launch(p, false)
	if x.boardState().Current != x.round.TaskID {
		t.Fatal("second task not current")
	}
	x.finish(v)
	x.stop()
	x.start()
	x.s = x.connect(x.account)
	x.received(v, c.Replied)
	old := call[core.RoundView](t, x.s, "round.get", c.RoundRef{RoundID: before.RoundID})
	if old.Review == nil || old.Review.Comment != []string{"A1", "A2"}[win] || old.Receipt == nil || old.Receipt.Answer != answer3 {
		t.Fatal("lost approved task")
	}
	if old.StateVersion != view.StateVersion+1 || x.rows("event") != 0 {
		t.Fatal("unexpected version or incident")
	}
	if x.count("submissions") != 2 {
		t.Fatal("unexpected Submit count")
	}
	x.summary(2, 5, 2, 2, 1, 0)
}
