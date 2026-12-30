package kimi

import (
	"errors"
	"testing"

	c "github.com/lvxinrong/squid-relay/internal/contract"
)

func receiptFixture(t *testing.T, id c.DispatchID) (c.Delivery, Turn) {
	t.Helper()
	d := c.Delivery{BindingID: "B1", DispatchID: id}
	signal, err := SignalFor(d, false)
	if err != nil {
		t.Fatal(err)
	}
	return d, Turn{ID: "turn-1", Kind: "agent", Status: "ended", Outcome: "completed", Items: []TurnItem{
		{Type: "user_message", PromptIDs: []string{string(id)}, Text: signal},
		{Type: "reasoning", Text: "not a deliverable"},
		{Type: "assistant_message", Status: "ended", Text: " original answer \n"},
	}}
}

func TestMatchReceiptUsesOriginalTurnAndFinalAnswer(t *testing.T) {
	d, turn := receiptFixture(t, "D1")
	_, other := receiptFixture(t, "D2")
	other.ID = "turn-2"
	other.Items[2].Text = "wrong turn"
	receipt, matched, err := MatchReceipt(d, nil, []Turn{other, turn})
	if err != nil || !matched || receipt == nil {
		t.Fatalf("receipt=%v matched=%v err=%v", receipt, matched, err)
	}
	if receipt.TurnID != "turn-1" || receipt.Outcome != c.Replied || receipt.Answer != " original answer \n" || receipt.Evidence != "" {
		t.Fatalf("unexpected receipt: %#v", receipt)
	}
}

func TestMatchReceiptWaitsForTerminalTurn(t *testing.T) {
	d, turn := receiptFixture(t, "D1")
	turn.Status = "running"
	receipt, matched, err := MatchReceipt(d, nil, []Turn{turn})
	if err != nil || !matched || receipt != nil {
		t.Fatalf("receipt=%v matched=%v err=%v", receipt, matched, err)
	}
}

func TestMatchReceiptRejectsAmbiguousEvidence(t *testing.T) {
	tests := []struct {
		name   string
		mutate func(*Turn)
		turns  int
	}{
		{name: "duplicate turns", turns: 2},
		{name: "mixed prompt ids", mutate: func(turn *Turn) { turn.Items[0].PromptIDs = append(turn.Items[0].PromptIDs, "D2") }},
		{name: "wrong signal", mutate: func(turn *Turn) { turn.Items[0].Text = "D1" }},
		{name: "two users", mutate: func(turn *Turn) { turn.Items = append(turn.Items, turn.Items[0]) }},
		{name: "two answers", mutate: func(turn *Turn) { turn.Items = append(turn.Items, turn.Items[2]) }},
		{name: "unfinished answer", mutate: func(turn *Turn) { turn.Items[2].Status = "streaming" }},
		{name: "empty answer", mutate: func(turn *Turn) { turn.Items[2].Text = " " }},
		{name: "answer before user", mutate: func(turn *Turn) { turn.Items[0], turn.Items[2] = turn.Items[2], turn.Items[0] }},
		{name: "missing turn id", mutate: func(turn *Turn) { turn.ID = "" }},
	}
	for _, test := range tests {
		t.Run(test.name, func(t *testing.T) {
			d, turn := receiptFixture(t, "D1")
			if test.mutate != nil {
				test.mutate(&turn)
			}
			turns := []Turn{turn}
			if test.turns == 2 {
				turns = append(turns, turn)
			}
			_, _, err := MatchReceipt(d, nil, turns)
			if !errors.Is(err, ErrConflict) {
				t.Fatalf("expected conflict, got %v", err)
			}
		})
	}
}

func TestMatchReceiptMapsHostTerminalFacts(t *testing.T) {
	for _, test := range []struct {
		outcome string
		want    c.Outcome
	}{{"failed", c.ExecutionError}, {"cancelled", c.Interrupted}} {
		d, turn := receiptFixture(t, "D1")
		turn.Outcome = test.outcome
		receipt, matched, err := MatchReceipt(d, nil, []Turn{turn})
		if err != nil || !matched || receipt == nil || receipt.Outcome != test.want || receipt.Evidence == "" || receipt.Answer != "" {
			t.Fatalf("outcome=%s receipt=%#v matched=%v err=%v", test.outcome, receipt, matched, err)
		}
	}
}

func TestResumeSignalMustMatchOriginalDelivery(t *testing.T) {
	d, turn := receiptFixture(t, "D2")
	resumeSignal, err := SignalFor(d, true)
	if err != nil {
		t.Fatal(err)
	}
	turn.Items[0].Text = resumeSignal
	resume := true
	receipt, _, err := MatchReceipt(d, &resume, []Turn{turn})
	if err != nil || receipt == nil {
		t.Fatal(receipt, err)
	}
	normal := false
	if _, _, err := MatchReceipt(d, &normal, []Turn{turn}); !errors.Is(err, ErrConflict) {
		t.Fatalf("expected normal/resume mismatch, got %v", err)
	}
}
