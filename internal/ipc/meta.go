package ipc

import "github.com/lvxinrong/squid-relay/internal/contract"

// RequestMeta is trusted transport evidence resolved by the local ingress
// before a request enters the IPC connection. It is never read from the nested
// contract body. Fields are supplied only for the caller they belong to:
//
//	Manager: Workspace
//	Plugin:  Session
//	Adapter: Session, plus Turn only for Submit
//	Core:    no metadata
//
// The parent assigns the connection generation itself; there is deliberately
// no Connection field for a child or ingress to set.
type RequestMeta struct {
	Workspace contract.WorkspaceID `json:"workspace_id,omitempty"`
	Session   contract.Session     `json:"session,omitzero"`
	Turn      TurnMeta             `json:"turn,omitzero"`
}

// TurnMeta is the frozen public turn evidence shared with Core. IPC still
// validates its shape and ingress boundary; Core independently checks the
// binding, prompt, expected mode and receipt.
type TurnMeta = contract.TurnEvidence

func (m RequestMeta) isZero() bool {
	return m == RequestMeta{}
}

func validSession(session contract.Session) bool {
	return session.Terminal != "" && session.Host != "" && session.Project != "" && session.SessionID != ""
}

// validateMeta enforces the trusted-ingress field boundary only. Workspace
// existence, session ownership, turn matching and idempotency belong to Core.
func validateMeta(caller contract.Caller, method contract.Method, meta RequestMeta) error {
	switch caller {
	case contract.Core:
		if !meta.isZero() {
			return contract.Failure(contract.Forbidden)
		}
	case contract.Manager:
		if meta.Session != (contract.Session{}) || meta.Turn != (TurnMeta{}) {
			return contract.Failure(contract.Forbidden)
		}
		if meta.Workspace == "" {
			return contract.Failure(contract.InvalidRequest)
		}
	case contract.Plugin:
		if meta.Workspace != "" || meta.Turn != (TurnMeta{}) {
			return contract.Failure(contract.Forbidden)
		}
		if !validSession(meta.Session) {
			return contract.Failure(contract.InvalidRequest)
		}
	case contract.Adapter:
		if meta.Workspace != "" {
			return contract.Failure(contract.Forbidden)
		}
		if !validSession(meta.Session) {
			return contract.Failure(contract.InvalidRequest)
		}
		if method == contract.Submit {
			if err := contract.CheckTurnEvidence(meta.Turn); err != nil {
				return contract.Failure(contract.InvalidRequest)
			}
		} else if meta.Turn != (TurnMeta{}) {
			return contract.Failure(contract.Forbidden)
		}
	default:
		return contract.Failure(contract.Forbidden)
	}
	return nil
}
