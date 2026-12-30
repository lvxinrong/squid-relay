package contract

import (
	"encoding/json/v2"
	"testing"
)

func TestVerificationWire(t *testing.T) {
	for _, tc := range []struct {
		offline bool
		wire    string
	}{
		{false, `{}`}, {true, `{"offline":true}`},
	} {
		raw, err := json.Marshal(Verification{Offline: tc.offline})
		if err != nil || string(raw) != tc.wire {
			t.Fatal(string(raw), err)
		}
		v, err := DecodeObject[Verification](raw)
		if err != nil || v.Offline != tc.offline {
			t.Fatal(v, err)
		}
	}
}

func TestIndependentEvidence(t *testing.T) {
	const wire = `{"binding_id":"B1","dispatch_id":"D2","id":"T2","outcome":"INTERRUPTED","prompt_id":"D2","mode":"resume"}`
	turn, err := DecodeObject[TurnEvidence]([]byte(wire))
	if err != nil || turn.Mode != ModeResume || turn.ID != "T2" || turn.PromptID != "D2" || turn.Outcome != Interrupted {
		t.Fatal(turn, err)
	}
	raw, err := json.Marshal(turn)
	if err != nil || string(raw) != wire {
		t.Fatal(string(raw), err)
	}
	for _, outcome := range []Outcome{Replied, ExecutionError, Interrupted} {
		for _, mode := range []string{ModeDispatch, ModeResume} {
			turn.Outcome, turn.Mode = outcome, mode
			if err := CheckTurnEvidence(turn); err != nil {
				t.Fatal(err)
			}
		}
	}
	for _, mutate := range []func(*TurnEvidence){
		func(v *TurnEvidence) { v.ID = "" }, func(v *TurnEvidence) { v.BindingID = "" },
		func(v *TurnEvidence) { v.DispatchID = "" }, func(v *TurnEvidence) { v.Mode = "" },
		func(v *TurnEvidence) { v.Mode = "RESUME" }, func(v *TurnEvidence) { v.Outcome = "completed" },
	} {
		v := turn
		mutate(&v)
		requireFault(t, CheckTurnEvidence(v), InvalidRequest)
	}
	// Neither a Receipt nor a caller-controlled field can stand in for metadata.
	_, err = DecodeObject[TurnEvidence]([]byte(`{"binding_id":"B1","dispatch_id":"D2","turn_id":"T2","outcome":"REPLIED","answer":"ok"}`))
	requireFault(t, err, InvalidRequest)
	for _, extra := range []string{`"turn":` + wire, `"mode":"dispatch"`, `"session":{}`, `"workspace_id":"A"`, `"connection":7`} {
		body := `{"request_id":"Q2","method":"submit","payload":{"binding_id":"B1","dispatch_id":"D2","turn_id":"T2","outcome":"REPLIED","answer":"ok",` + extra + `}}`
		_, err := DecodeRequest(Adapter, []byte(body))
		requireFault(t, err, InvalidRequest)
	}
}

func TestRecoveryEvidence(t *testing.T) {
	for _, state := range []string{"completed", "stopped"} {
		for _, mode := range []string{ModeDispatch, ModeResume} {
			o := Observation{DispatchID: "D1", Observation: state, Mode: mode}
			if err := CheckObservation("D1", mode, o); err != nil {
				t.Fatal(err)
			}
			requireFault(t, CheckObservation("D2", mode, o), Conflict)
			requireFault(t, CheckObservation("D1", "", o), InvalidRequest)
			o.Mode = map[string]string{ModeDispatch: ModeResume, ModeResume: ModeDispatch}[mode]
			requireFault(t, CheckObservation("D1", mode, o), Conflict)
			for _, bad := range []string{"", "other"} {
				o.Mode = bad
				requireFault(t, CheckObservation("D1", mode, o), InvalidRequest)
			}
		}
	}
	for _, state := range []string{"received", "running", "unknown", "not_sent", "offline"} {
		o := Observation{DispatchID: "D1", Observation: state}
		if err := CheckObservation("D1", ModeDispatch, o); err != nil {
			t.Fatal(err)
		}
		o.Mode = ModeResume
		requireFault(t, CheckObservation("D1", ModeDispatch, o), Conflict)
	}
	requireFault(t, CheckObservation("D1", ModeResume, Observation{DispatchID: "D1", Observation: "idle"}), InvalidRequest)
}
