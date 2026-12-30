package kimi

import (
	"fmt"
	"strings"

	c "github.com/lvxinrong/squid-relay/internal/contract"
)

// MatchReceipt preserves the original single-result API. New adapter code uses
// matchTurn so Session, TurnEvidence and Receipt stay independently sourced.
func MatchReceipt(d c.Delivery, resume *bool, turns []Turn) (receipt *c.Receipt, matched bool, err error) {
	receipt, _, matched, err = matchTurn(d, resume, turns)
	return receipt, matched, err
}

func matchTurn(d c.Delivery, resume *bool, turns []Turn) (*c.Receipt, c.TurnEvidence, bool, error) {
	signals, err := signalCandidates(d)
	if err != nil {
		return nil, c.TurnEvidence{}, false, err
	}
	expected := []struct {
		signal string
		mode   string
	}{{signals[0], c.ModeDispatch}, {signals[1], c.ModeResume}}
	if resume != nil {
		expected = expected[:1]
		if *resume {
			expected = []struct {
				signal string
				mode   string
			}{{signals[1], c.ModeResume}}
		}
	}
	var candidates []Turn
	for _, turn := range turns {
		found := false
		for _, item := range turn.Items {
			if item.Type != "user_message" {
				continue
			}
			for _, id := range item.PromptIDs {
				if id == string(d.DispatchID) {
					found = true
					break
				}
			}
			if found {
				break
			}
		}
		if found {
			candidates = append(candidates, turn)
		}
	}
	if len(candidates) == 0 {
		return nil, c.TurnEvidence{}, false, nil
	}
	if len(candidates) != 1 {
		return nil, c.TurnEvidence{}, true, fmt.Errorf("%w: duplicate dispatch turns", ErrConflict)
	}
	turn := candidates[0]
	var users []TurnItem
	for _, item := range turn.Items {
		if item.Type == "user_message" {
			users = append(users, item)
		}
	}
	if len(users) != 1 || len(users[0].PromptIDs) != 1 || users[0].PromptIDs[0] != string(d.DispatchID) {
		return nil, c.TurnEvidence{}, true, fmt.Errorf("%w: mixed prompt input", ErrConflict)
	}
	mode := ""
	for _, candidate := range expected {
		if users[0].Text == candidate.signal {
			mode = candidate.mode
			break
		}
	}
	if mode == "" {
		return nil, c.TurnEvidence{}, true, fmt.Errorf("%w: unexpected dispatch signal", ErrConflict)
	}
	if turn.ID == "" || turn.Kind != "agent" {
		return nil, c.TurnEvidence{}, true, fmt.Errorf("%w: invalid terminal turn", ErrConflict)
	}
	switch turn.Status {
	case "running":
		return nil, c.TurnEvidence{}, true, nil
	case "ended":
	default:
		return nil, c.TurnEvidence{}, true, fmt.Errorf("%w: unsupported turn status", ErrUncertain)
	}

	outcome := c.Replied
	switch turn.Outcome {
	case "failed", "error":
		outcome = c.ExecutionError
	case "cancelled", "interrupted":
		outcome = c.Interrupted
	case "completed":
	default:
		return nil, c.TurnEvidence{}, true, fmt.Errorf("%w: unsupported terminal outcome", ErrUncertain)
	}
	evidence := c.TurnEvidence{
		Delivery: d, ID: turn.ID, Outcome: outcome,
		PromptID: users[0].PromptIDs[0], Mode: mode,
	}
	receipt := &c.Receipt{Delivery: d, TurnID: turn.ID, Outcome: outcome}
	if outcome != c.Replied {
		receipt.Evidence = "Kimi host reported turn outcome " + turn.Outcome
		return receipt, evidence, true, nil
	}

	var answers []TurnItem
	answerIndex := -1
	userIndex := -1
	for i, item := range turn.Items {
		if item.Type == "user_message" {
			userIndex = i
		}
		if item.Type == "assistant_message" {
			answers = append(answers, item)
			answerIndex = i
		}
	}
	if len(answers) != 1 || answerIndex < userIndex || answers[0].Status != "ended" || strings.TrimSpace(answers[0].Text) == "" {
		return nil, c.TurnEvidence{}, true, fmt.Errorf("%w: final answer is not unique", ErrConflict)
	}
	receipt.Answer = answers[0].Text
	return receipt, evidence, true, nil
}
