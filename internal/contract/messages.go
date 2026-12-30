package contract

// IDs are opaque. Preserve the request ID across retries, including reconnects.
type (
	RequestID   string
	WorkspaceID string
	BoardID     string
	WorkerID    string
	BindingID   string
	TaskID      string
	RoundID     string
	DispatchID  string
	SessionID   string
)

// Session identifies the original host and project, not a bearer credential.
type Session struct {
	Terminal  string    `json:"terminal_type"`
	Host      string    `json:"host_id"`
	Project   string    `json:"project"`
	SessionID SessionID `json:"session_id"`
}

type Binding struct {
	BindingID BindingID `json:"binding_id"`
	Session   Session   `json:"session"`
}

type BindInput struct {
	Session Session `json:"session"`
	Code    string  `json:"code"`
}

// Delivery is resolved against the current binding. Only the dispatch ID
// travels in the host signal. Never send material or credentials in it.
type Delivery struct {
	BindingID  BindingID  `json:"binding_id"`
	DispatchID DispatchID `json:"dispatch_id"`
}

// Target is private to Core -> communication. Delivery on worker-facing
// messages stays unchanged. Binding always comes from the original worker.
type Target struct {
	Binding Binding `json:"binding"`
	Delivery
}

type TargetResume struct {
	Target
	Previous DispatchID `json:"previous_dispatch_id"`
}

type ResumeInput struct {
	Delivery
	Previous DispatchID `json:"previous_dispatch_id"`
}

// A revision identifies the immutable snapshot, not a mutable workspace path.
type Revision struct {
	TaskID  TaskID  `json:"task_id"`
	RoundID RoundID `json:"round_id"`
	Version string  `json:"version"`
}

type Material struct {
	Revision
	Body        string   `json:"body"`
	Attachments []string `json:"attachment_refs,omitempty"`
}

type Accepted struct {
	Delivery
	// Nil only for an authorized continuation. No re-injection on resume.
	Material *Material `json:"material,omitempty"`
	Resume   bool      `json:"resume"`
}

type ReadInput struct {
	Delivery
	Revision
}

type SessionState string

const (
	Idle     SessionState = "idle"
	Busy     SessionState = "busy"
	Approval SessionState = "approval"
	Offline  SessionState = "offline"
	Missing  SessionState = "missing"
	Unknown  SessionState = "unknown"
)

// Verification distinguishes explicit host unavailability from an IPC error.
// Successful verification is encoded as {}.
type Verification struct {
	Offline bool `json:"offline,omitzero"`
}

type Inspection struct {
	State SessionState `json:"state"`
}

type Disposition string

const (
	Received  Disposition = "received"
	Rejected  Disposition = "rejected"
	Uncertain Disposition = "unknown"
)

// Offered describes host receipt, not the commit of accept or completion.
type Offered struct {
	DispatchID  DispatchID  `json:"dispatch_id"`
	Disposition Disposition `json:"disposition"`
	PromptID    string      `json:"prompt_id,omitempty"`
}

// Observation never authorizes another execution. A completed host turn
// must still go through submit for the original delivery.
type Observation struct {
	DispatchID  DispatchID `json:"dispatch_id"`
	Observation string     `json:"observation"`
	// Required for completed/stopped, even when Submit was rejected.
	Mode string `json:"mode,omitempty"`
}

type Outcome string

const (
	Replied        Outcome = "REPLIED"
	ExecutionError Outcome = "ERROR"
	Interrupted    Outcome = "INTERRUPTED"
)

const (
	ModeDispatch = "dispatch"
	ModeResume   = "resume"
)

// TurnEvidence belongs only in the adapter's trusted Submit metadata.
// Receipt remains the business payload. A mode comes from the actual signal.
type TurnEvidence struct {
	Delivery
	ID       string  `json:"id"`
	Outcome  Outcome `json:"outcome"`
	PromptID string  `json:"prompt_id,omitempty"`
	Mode     string  `json:"mode"`
}

type Receipt struct {
	Delivery
	TurnID   string  `json:"turn_id"`
	Outcome  Outcome `json:"outcome"`
	Answer   string  `json:"answer,omitempty"`
	Evidence string  `json:"evidence,omitempty"`
}

type EventKind string

const (
	AcceptBlocked     EventKind = "accept_blocked"
	InjectionBlocked  EventKind = "injection_blocked"
	AwaitingApproval  EventKind = "awaiting_approval"
	HostOffline       EventKind = "host_offline"
	CollectionBlocked EventKind = "collection_blocked"
)

type Event struct {
	Delivery
	Kind EventKind `json:"kind"`
}

type Decision string

const (
	Approve Decision = "APPROVE"
	Clarify Decision = "CLARIFY"
	Rework  Decision = "REWORK"
)

// Review must refer to the snapshot actually read by this caller.
type Review struct {
	Revision
	ExpectedStateVersion uint64   `json:"expected_state_version"`
	Decision             Decision `json:"decision"`
	Comment              string   `json:"comment,omitempty"`
}
