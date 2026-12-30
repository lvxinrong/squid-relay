package mcp

import (
	"bytes"
	"context"
	"crypto/rand"
	"encoding/json/jsontext"
	"encoding/json/v2"
	"errors"
	"io"
	"sync"
	"testing"

	c "github.com/lvxinrong/squid-relay/internal/contract"
	"github.com/lvxinrong/squid-relay/internal/relaytest"
	sdk "github.com/modelcontextprotocol/go-sdk/mcp"
)

const stateVersion uint64 = 1<<53 + 1 // detect a lossy JSON number conversion

// One in-memory Core double, one previously bound desk. No host, database or
// user session is involved. Only the Manager side crosses actual HTTP.
type desk struct {
	mu            sync.Mutex
	draft         string
	material      c.Revision
	assigned      bool
	dispatched    bool
	accepted      bool
	receipt       c.Receipt
	reads         int
	attempts      []c.Review
	winner        c.RequestID
	winningReview c.Review
	winningResult []byte
}

var draft = c.Revision{TaskID: "T", RoundID: "R", Version: "draft-2"}
var delivery = c.Delivery{BindingID: "B", DispatchID: "D"}

// Project just the fields used by the client. The embedded Revision
// identifies the material even after receipt and review.
type roundView struct {
	c.Revision
	ReplyVersion c.DispatchID `json:"reply_version"`
	StateVersion uint64       `json:"state_version"`
	Status       string       `json:"status"`
	Receipt      c.Receipt    `json:"receipt"`
}

func pending(material c.Revision, receipt c.Receipt, state uint64) roundView {
	return roundView{material, receipt.DispatchID, state, "pending_review", receipt}
}

func (d *desk) exchange(ctx context.Context, ws c.WorkspaceID, raw []byte) ([]byte, error) {
	if ws != "A" {
		return nil, errors.New("unexpected identity")
	}
	return (relaytest.Peer{Caller: c.Manager, Handle: d.handle}).Exchange(ctx, raw)
}

func (d *desk) handle(_ context.Context, r c.Request) ([]byte, error) {
	d.mu.Lock()
	defer d.mu.Unlock()
	switch r.Method {
	case "task.create":
		p, err := c.DecodeObject[c.Draft](r.Payload)
		if err == nil && d.draft == "" {
			d.draft = p.Body
			d.material = c.Revision{TaskID: "T", RoundID: "R", Version: "draft-1"}
			return c.EncodeResult(r.ID, d.material)
		}
	case "task.update":
		p, err := c.DecodeObject[c.UpdateTask](r.Payload)
		if err == nil && p.TaskID == d.material.TaskID && !d.dispatched {
			d.draft = p.Body
			d.material = draft
			return c.EncodeResult(r.ID, d.material)
		}
	case "task.assign":
		p, err := c.DecodeObject[c.Assignment](r.Payload)
		if err == nil && d.draft != "" && p.TaskID == "T" && p.BoardID == "desk" {
			d.assigned = true
			return c.EncodeResult(r.ID, p.TaskRef)
		}
	case "dispatch.send":
		v, err := c.DecodeObject[c.Revision](r.Payload)
		if err == nil && v == d.material && d.assigned && !d.dispatched {
			d.dispatched = true
			return c.EncodeResult(r.ID, c.DispatchRef{DispatchID: delivery.DispatchID})
		}
	case "round.get":
		p, err := c.DecodeObject[c.RoundRef](r.Payload)
		if err == nil && p.RoundID == d.material.RoundID && d.receipt.Answer != "" {
			d.reads++
			view := pending(d.material, d.receipt, stateVersion)
			if d.winner != "" {
				view.Status = "reviewed"
				view.StateVersion++
			}
			return c.EncodeResult(r.ID, view)
		}
	case "round.review":
		p, err := c.DecodeObject[c.Review](r.Payload)
		if err != nil {
			return nil, err
		}
		d.attempts = append(d.attempts, p)
		if r.ID == d.winner && p == d.winningReview {
			return d.winningResult, nil
		}
		if d.winner == "" && d.receipt.Answer != "" && p.TaskID == d.material.TaskID &&
			p.RoundID == d.material.RoundID && p.Version == string(d.receipt.DispatchID) && p.ExpectedStateVersion == stateVersion {
			result := d.material
			if p.Decision != c.Approve {
				result = c.Revision{TaskID: p.TaskID, RoundID: "R2", Version: "draft-3"}
			}
			d.winner, d.winningReview = r.ID, p
			d.winningResult, err = c.EncodeResult(r.ID, result)
			return d.winningResult, err
		}
	}
	return c.EncodeFailure(r.ID, c.Conflict)
}

func (d *desk) accept(session c.SessionID, job c.Delivery) (c.Accepted, error) {
	d.mu.Lock()
	defer d.mu.Unlock()
	if !d.dispatched || session != "target" || job != delivery || d.accepted {
		return c.Accepted{}, c.Failure(c.Forbidden)
	}
	d.accepted = true
	return c.Accepted{Delivery: job, Material: &c.Material{Revision: d.material, Body: d.draft}}, nil
}

func (d *desk) collect(receipt c.Receipt) error {
	d.mu.Lock()
	defer d.mu.Unlock()
	if !d.accepted || receipt.Delivery != delivery || receipt.TurnID != "turn" || receipt.Outcome != c.Replied || d.receipt.Answer != "" {
		return c.Failure(c.Forbidden)
	}
	d.receipt = receipt
	return nil
}

func verifier(token string) Verify {
	return func(_ context.Context, v string) (c.WorkspaceID, error) {
		if v != token {
			return "", c.Failure(c.Forbidden)
		}
		return "A", nil
	}
}

// Keep the integration sample independent of the desk's Go types.
const coreSample = `{"task_id":"T","round_id":"R","version":"V1","reply_version":"D1","state_version":3,"status":"pending_review","receipt":{"binding_id":"B","dispatch_id":"D1","turn_id":"H","outcome":"REPLIED","answer":"  请澄清？\n"}}`

func TestReadRoundCoreView(t *testing.T) {
	token := rand.Text()
	s := connect(t, serve(t, verifier(token), func(_ context.Context, _ c.WorkspaceID, raw []byte) ([]byte, error) {
		r, err := c.DecodeRequest(c.Manager, raw)
		if err != nil {
			return nil, err
		}
		return c.EncodeResult(r.ID, jsontext.Value(coreSample))
	}), token)
	got, err := ReadRound(t.Context(), s, "R")
	if err != nil {
		t.Fatal(err)
	}
	if got.Answer != "  请澄清？\n" {
		t.Fatal("receipt answer changed")
	}
	params, err := got.Review(c.Approve, "")
	if err != nil {
		t.Fatal(err)
	}
	raw, err := json.Marshal(params.Arguments)
	if err != nil {
		t.Fatal(err)
	}
	var review c.Review
	if json.Unmarshal(raw, &review) != nil || review.TaskID != "T" || review.RoundID != "R" ||
		review.Version != "D1" || review.ExpectedStateVersion != 3 {
		t.Fatal("review does not identify the read reply")
	}
}

func TestRejectUnreviewableRound(t *testing.T) {
	for _, tc := range []struct {
		name, field string
		value       any // nil removes the field
	}{
		{"missing task", "task_id", nil},
		{"wrong round", "round_id", "R2"},
		{"missing status", "status", nil},
		{"cancelled", "status", "cancelled"},
		{"reviewed", "status", "reviewed"},
		{"missing state", "state_version", nil},
		{"zero state", "state_version", 0},
		{"missing reply version", "reply_version", nil},
		{"empty reply version", "reply_version", ""},
		{"missing receipt", "receipt", nil},
		{"missing dispatch", "dispatch_id", nil},
		{"wrong dispatch", "dispatch_id", "D2"},
		{"missing outcome", "outcome", nil},
		{"execution error", "outcome", c.ExecutionError},
		{"interrupted", "outcome", c.Interrupted},
		{"missing answer", "answer", nil},
		{"empty answer", "answer", ""},
	} {
		t.Run(tc.name, func(t *testing.T) {
			var view map[string]any
			if err := json.Unmarshal([]byte(coreSample), &view); err != nil {
				t.Fatal(err)
			}
			// Neither this legacy field nor the material version can rescue an invalid view.
			view["answer"] = "旧顶层字段"
			if tc.field == "reply_version" {
				// A coincidentally matching material ID still cannot replace reply_version.
				view["version"] = "D1"
			}
			target := view
			switch tc.field {
			case "dispatch_id", "outcome", "answer":
				target = view["receipt"].(map[string]any)
			}
			if tc.value == nil {
				delete(target, tc.field)
			} else {
				target[tc.field] = tc.value
			}
			raw, err := json.Marshal(view)
			if err != nil {
				t.Fatal(err)
			}
			got, err := decodeManuscript("R", raw)
			var fault *c.Fault
			if !errors.As(err, &fault) || fault.Code != c.InvalidRequest || got != (Manuscript{}) {
				t.Fatal("invalid view produced a reviewable snapshot or wrong error")
			}
		})
	}
}

func TestTwoClientsReview(t *testing.T) {
	token := rand.Text()
	d := new(desk)
	url := serve(t, verifier(token), d.exchange)
	a, b := connect(t, url, token), connect(t, url, token)
	const body = "合成任务"
	const answer = "  合成原答？\n第二行。\n"
	created := call(t, a, prepare(t, "task.create", c.Draft{Body: "初稿"}), "")
	initial, err := c.DecodeObject[c.Revision](created.Result)
	if err != nil || initial.Version == "" || initial.RoundID == "" {
		t.Fatal("missing initial material revision")
	}
	task := c.TaskRef{TaskID: initial.TaskID}
	updated := call(t, a, prepare(t, "task.update", c.UpdateTask{TaskRef: task, Draft: c.Draft{Body: body}}), "")
	rev, err := c.DecodeObject[c.Revision](updated.Result)
	if err != nil || rev.Version == initial.Version || rev.RoundID != initial.RoundID {
		t.Fatal("missing updated material revision")
	}
	assigned := call(t, a, prepare(t, "task.assign", c.Assignment{TaskRef: task, BoardRef: c.BoardRef{BoardID: "desk"}}), "")
	if got, err := c.DecodeObject[c.TaskRef](assigned.Result); err != nil || got != task {
		t.Fatal("wrong assigned task")
	}
	if _, err := d.accept("target", delivery); err == nil {
		t.Fatal("started before send")
	}
	sent := call(t, a, prepare(t, "dispatch.send", rev), "")
	job, err := c.DecodeObject[c.DispatchRef](sent.Result)
	if err != nil || job.DispatchID != delivery.DispatchID {
		t.Fatal("incorrect dispatch")
	}
	if _, err := d.accept("neighbour", delivery); err == nil {
		t.Fatal("wrong session")
	}
	got, err := d.accept("target", delivery)
	if err != nil || c.CheckAcceptance(delivery, false, got) != nil || got.Material.Body != body || got.Material.Revision != rev {
		t.Fatal("wrong material")
	}
	if err := d.collect(c.Receipt{Delivery: delivery, TurnID: "turn", Outcome: c.Replied, Answer: answer}); err != nil {
		t.Fatal(err)
	}
	left, err := ReadRound(t.Context(), a, rev.RoundID)
	if err != nil {
		t.Fatal(err)
	}
	right, err := ReadRound(t.Context(), b, rev.RoundID)
	if err != nil || left.Answer != answer || right.Answer != answer {
		t.Fatal("original answer not returned")
	}
	approve, err := left.Review(c.Approve, "")
	if err != nil {
		t.Fatal(err)
	}
	rework, err := right.Review(c.Rework, "调整")
	if err != nil {
		t.Fatal(err)
	}
	// Both choices already refer to the same read. Control commit order so
	// the losing client must surface a conflict instead of refreshing.
	won := call(t, a, approve, "")
	lost := call(t, b, rework, c.Conflict)
	replay := call(t, b, approve, "")
	if replay.ID != won.ID || !bytes.Equal(replay.Result, won.Result) {
		t.Fatal("winner replay did not return the original result")
	}
	if result, err := c.DecodeObject[c.Revision](won.Result); err != nil || result != rev {
		t.Fatal("approval did not return the original round")
	}
	d.mu.Lock()
	defer d.mu.Unlock()
	if d.reads != 2 || len(d.attempts) != 3 || d.winner != won.ID || won.ID == lost.ID ||
		d.attempts[0].Decision != c.Approve || d.attempts[1].Decision != c.Rework || d.attempts[2] != d.attempts[0] {
		t.Fatal("unexpected retry, overwrite or reread")
	}
	for _, p := range d.attempts {
		if p.TaskID != rev.TaskID || p.RoundID != rev.RoundID || p.Version != string(job.DispatchID) ||
			p.Version == rev.Version || p.ExpectedStateVersion != stateVersion {
			t.Fatal("changed review basis")
		}
	}
}

func TestReworkReplay(t *testing.T) {
	token := rand.Text()
	d := &desk{material: draft, receipt: c.Receipt{Delivery: delivery, TurnID: "turn", Outcome: c.Replied, Answer: "合成原答"}}
	s := connect(t, serve(t, verifier(token), d.exchange), token)
	read, err := ReadRound(t.Context(), s, draft.RoundID)
	if err != nil {
		t.Fatal(err)
	}
	p, err := read.Review(c.Rework, "调整")
	if err != nil {
		t.Fatal(err)
	}
	won := call(t, s, p, "")
	next, err := c.DecodeObject[c.Revision](won.Result)
	if err != nil || next.TaskID != draft.TaskID || next.RoundID == "" || next.RoundID == draft.RoundID || next.Version == "" {
		t.Fatal("missing successor round")
	}
	changed, err := prepareCall(won.ID, "round.review", c.Review{
		Revision: read.revision, ExpectedStateVersion: stateVersion, Decision: c.Approve,
	})
	if err != nil {
		t.Fatal(err)
	}
	call(t, s, changed, c.Conflict)
	if replay := call(t, s, p, ""); replay.ID != won.ID || !bytes.Equal(replay.Result, won.Result) {
		t.Fatal("rework replay changed successor")
	}
	if _, err := ReadRound(t.Context(), s, draft.RoundID); err == nil {
		t.Fatal("already reviewed round is still reviewable")
	}
}

func TestRetryAfterLostReply(t *testing.T) {
	token := rand.Text()
	var mu sync.Mutex
	var original []byte
	var id c.RequestID
	var calls int
	exchange := func(_ context.Context, _ c.WorkspaceID, body []byte) ([]byte, error) {
		mu.Lock()
		defer mu.Unlock()
		calls++
		r, err := c.DecodeRequest(c.Manager, body)
		if err != nil {
			return nil, err
		}
		if calls == 1 {
			original = bytes.Clone(body)
			id = r.ID
			return nil, io.ErrUnexpectedEOF // committed but response lost
		}
		if r.ID != id {
			return nil, errors.New("changed key")
		}
		if !bytes.Equal(original, body) {
			return c.EncodeFailure(id, c.Conflict)
		}
		return c.EncodeResult(id, c.DispatchRef{DispatchID: "D"})
	}
	s := connect(t, serve(t, verifier(token), exchange), token)
	// A generic client may ask for a key before submitting a mutation.
	pre := call(t, s, &sdk.CallToolParams{Name: "dispatch.send", Arguments: draft}, c.InvalidRequest)
	if pre.ID == "" {
		t.Fatal("no key")
	}
	args := map[string]any{"request_id": pre.ID, "task_id": "T", "round_id": "R", "version": draft.Version}
	p := &sdk.CallToolParams{Name: "dispatch.send", Arguments: args}
	call(t, s, p, c.OutcomeUnknown)
	other := connect(t, serve(t, verifier(token), exchange), token)
	replay := call(t, other, p, "")
	if replay.ID != pre.ID {
		t.Fatal("wrong replay")
	}
	args["version"] = "changed"
	call(t, other, p, c.Conflict)
	mu.Lock()
	defer mu.Unlock()
	if calls != 3 {
		t.Fatal("implicit submission or retry")
	}
}

func TestUnrelatedReply(t *testing.T) {
	token := rand.Text()
	s := connect(t, serve(t, verifier(token), func(context.Context, c.WorkspaceID, []byte) ([]byte, error) {
		return c.EncodeResult("other", struct{}{})
	}), token)
	call(t, s, prepare(t, "dispatch.send", draft), c.OutcomeUnknown)
}

func TestConcurrentReview(t *testing.T) {
	token := rand.Text()
	d := &desk{material: draft, receipt: c.Receipt{Delivery: delivery, TurnID: "turn", Outcome: c.Replied, Answer: "合成原答"}}
	url := serve(t, verifier(token), d.exchange)
	var submit []func()
	results := make(chan c.Code, 2)
	for _, decision := range []c.Decision{c.Approve, c.Rework} {
		s := connect(t, url, token)
		read, err := ReadRound(t.Context(), s, "R")
		if err != nil {
			t.Fatal(err)
		}
		p, err := read.Review(decision, "意见")
		if err != nil {
			t.Fatal(err)
		}
		submit = append(submit, func() {
			res, err := s.CallTool(t.Context(), p)
			if err != nil || len(res.Content) != 1 {
				results <- c.Unavailable
				return
			}
			r, err := c.DecodeObject[c.Response]([]byte(res.Content[0].(*sdk.TextContent).Text))
			switch {
			case err != nil:
				results <- c.InvalidRequest
			case r.Error != nil:
				results <- r.Error.Code
			default:
				results <- ""
			}
		})
	}
	for _, send := range submit {
		go send()
	}
	first, second := <-results, <-results
	if first == c.Conflict {
		first, second = second, first
	}
	d.mu.Lock()
	defer d.mu.Unlock()
	if first != "" || second != c.Conflict || d.reads != 2 || len(d.attempts) != 2 || d.winner == "" {
		t.Fatalf("unexpected concurrent results: %q %q", first, second)
	}
}

// Reading a newer snapshot in a sibling window must not rebase the older one.
func TestPerReadVersion(t *testing.T) {
	token := rand.Text()
	var mu sync.Mutex
	reads := 0
	var submitted c.Review
	url := serve(t, verifier(token), func(_ context.Context, _ c.WorkspaceID, raw []byte) ([]byte, error) {
		mu.Lock()
		defer mu.Unlock()
		r, err := c.DecodeRequest(c.Manager, raw)
		if err != nil {
			return nil, err
		}
		if r.Method == "round.get" {
			reads++
			version := "old"
			if reads > 1 {
				version = "new"
			}
			receipt := c.Receipt{Delivery: c.Delivery{BindingID: "B", DispatchID: c.DispatchID(version)}, TurnID: "turn", Outcome: c.Replied, Answer: "合成稿"}
			return c.EncodeResult(r.ID, pending(draft, receipt, uint64(reads)))
		}
		submitted, err = c.DecodeObject[c.Review](r.Payload)
		if err != nil {
			return nil, err
		}
		return c.EncodeFailure(r.ID, c.Conflict)
	})
	a, b := connect(t, url, token), connect(t, url, token)
	old, err := ReadRound(t.Context(), a, "R")
	if err != nil {
		t.Fatal(err)
	}
	if _, err := ReadRound(t.Context(), b, "R"); err != nil {
		t.Fatal(err)
	}
	p, err := old.Review(c.Approve, "")
	if err != nil {
		t.Fatal(err)
	}
	call(t, a, p, c.Conflict)
	mu.Lock()
	defer mu.Unlock()
	if submitted.Version != "old" || submitted.ExpectedStateVersion != 1 || reads != 2 {
		t.Fatal("stale decision rebased")
	}
}
