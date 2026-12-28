package contract

// These checks concern message shape. Only Core can prove current ownership,
// revision, idempotency or whether host evidence belongs to the requested turn.
func (s Session) valid() bool {
	return s.SessionID != "" && s.Project != "" && s.Host != "" && s.Terminal != ""
}
func (d Delivery) valid() bool { return d.BindingID != "" && d.DispatchID != "" }
func (v Revision) valid() bool { return v.TaskID != "" && v.RoundID != "" && v.Version != "" }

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
	case Dispatch, Recover, Accept:
		d, err := DecodeObject[Delivery](r.Payload)
		if err != nil || !d.valid() {
			return Failure(InvalidRequest)
		}
	case Resume:
		p, err := DecodeObject[ResumeInput](r.Payload)
		if err != nil || !p.Delivery.valid() || p.Previous == "" || p.Previous == p.DispatchID {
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
