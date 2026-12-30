package contract

// These checks concern message shape. Only Core can prove current ownership,
// revision, idempotency or whether host evidence belongs to the requested turn.
func (s Session) valid() bool {
	return s.SessionID != "" && s.Project != "" && s.Host != "" && s.Terminal != ""
}
func (d Delivery) valid() bool { return d.BindingID != "" && d.DispatchID != "" }
func (v Revision) valid() bool { return v.TaskID != "" && v.RoundID != "" && v.Version != "" }

func (p Target) validTarget() bool {
	return p.Delivery.valid() && p.BindingID == p.Binding.BindingID && p.Binding.Session.valid()
}

// CheckAcceptance matches the response to the original command. A missing
// material must never turn a regular dispatch into an implicit resume.
func CheckAcceptance(d Delivery, resume bool, a Accepted) error {
	if !d.valid() || a.Delivery != d || a.Resume != resume {
		return Failure(Conflict)
	}
	if resume {
		if a.Material != nil {
			return Failure(InvalidRequest)
		}
	} else if a.Material == nil || !a.Material.Revision.valid() || a.Material.Body == "" {
		return Failure(InvalidRequest)
	}
	return nil
}

// checkCommand applies the narrow message checks shared by both endpoints.
// The owner of each operation validates its remaining business parameters.
func checkCommand(caller Caller, r Request) error {
	switch r.Method {
	case Dispatch, Recover:
		p, err := DecodeObject[Target](r.Payload)
		if err != nil || !p.validTarget() {
			return Failure(InvalidRequest)
		}
	case Accept:
		d, err := DecodeObject[Delivery](r.Payload)
		if err != nil || !d.valid() {
			return Failure(InvalidRequest)
		}
	case Resume:
		p, err := DecodeObject[TargetResume](r.Payload)
		if err != nil || !p.validTarget() || p.Previous == "" || p.Previous == p.DispatchID {
			return Failure(InvalidRequest)
		}
	case Read:
		p, err := DecodeObject[ReadInput](r.Payload)
		if err != nil || !p.Delivery.valid() || !p.Revision.valid() {
			return Failure(InvalidRequest)
		}
	case Bind:
		p, err := DecodeObject[BindInput](r.Payload)
		if err != nil || p.Code == "" || !p.Session.valid() {
			return Failure(InvalidRequest)
		}
	case Inspect, Verify:
		p, err := DecodeObject[Binding](r.Payload)
		if err != nil || p.BindingID == "" || !p.Session.valid() {
			return Failure(InvalidRequest)
		}
	case Report:
		p, err := DecodeObject[Event](r.Payload)
		if err != nil || !p.Delivery.valid() || p.Kind == "" {
			return Failure(InvalidRequest)
		}
		switch p.Kind {
		case AcceptBlocked, InjectionBlocked:
			if caller != Plugin {
				return Failure(Forbidden)
			}
		case AwaitingApproval, HostOffline, CollectionBlocked:
			if caller != Adapter {
				return Failure(Forbidden)
			}
		default:
			return Failure(InvalidRequest)
		}
	case Submit:
		p, err := DecodeObject[Receipt](r.Payload)
		if err != nil || !p.Delivery.valid() || p.TurnID == "" {
			return Failure(InvalidRequest)
		}
		switch p.Outcome {
		case Replied:
			if p.Answer == "" {
				return Failure(InvalidRequest)
			}
		case ExecutionError, Interrupted:
			if p.Evidence == "" {
				return Failure(InvalidRequest)
			}
		default:
			return Failure(InvalidRequest)
		}
	default:
		if validate := managerCommands[r.Method]; validate != nil {
			return validate(r.Payload)
		}
		return Failure(Forbidden)
	}
	return nil
}

// CheckTurnEvidence validates metadata shape only. IPC must enforce caller and
// method. Core must independently check the binding, stored prompt, expected
// mode and receipt. Terminals such as Kimi require a nonempty prompt ID.
func CheckTurnEvidence(t TurnEvidence) error {
	if !t.Delivery.valid() || t.ID == "" || !validMode(t.Mode) {
		return Failure(InvalidRequest)
	}
	switch t.Outcome {
	case Replied, ExecutionError, Interrupted:
		return nil
	default:
		return Failure(InvalidRequest)
	}
}

func validMode(mode string) bool { return mode == ModeDispatch || mode == ModeResume }

// CheckObservation compares a recovery reply with the original dispatch.
// expectedMode is determined from durable state, never from the reply.
// On failure keep the delivery unresolved. Success alone does not settle it.
func CheckObservation(id DispatchID, expectedMode string, o Observation) error {
	if id == "" || o.DispatchID == "" || !validMode(expectedMode) {
		return Failure(InvalidRequest)
	}
	if o.DispatchID != id {
		return Failure(Conflict)
	}
	switch o.Observation {
	case "completed", "stopped":
		if o.Mode == "" {
			return Failure(InvalidRequest)
		}
	case "not_sent", "received", "running", "offline", "unknown":
	default:
		return Failure(InvalidRequest)
	}
	if o.Mode != "" {
		if !validMode(o.Mode) {
			return Failure(InvalidRequest)
		}
		if o.Mode != expectedMode {
			return Failure(Conflict)
		}
	}
	return nil
}
