package dsh

import (
	"bytes"
	"context"
	"encoding/binary"
	"encoding/json"
	"errors"
	"io"
	"net"
	"path/filepath"
	"time"

	c "github.com/lvxinrong/squid-relay/internal/contract"
)

const defaultMaxFrameBytes = 1 << 20

var errProtocol = errors.New("invalid host protocol frame")

type rpcFault struct {
	Code    string `json:"code"`
	Message string `json:"message"`
}

type rpcResponse struct {
	ID     string          `json:"id"`
	Result json.RawMessage `json:"result"`
	Error  *rpcFault       `json:"error"`
}

type hostResult struct {
	sent  bool
	fault *c.Fault
	err   error
}

type hostClient struct {
	socketPath    string
	maxFrameBytes int
	timeout       time.Duration
}

func knownFaultCode(code string) bool {
	switch c.Code(code) {
	case c.InvalidRequest, c.Forbidden, c.Conflict, c.WorkerBusy,
		c.Unavailable, c.OutcomeUnknown, c.Internal:
		return true
	}
	return false
}

// checkJSONTokens rejects duplicate object keys and trailing data anywhere in
// one JSON value. It walks the token stream before strict struct decoding.
func checkJSONTokens(raw []byte) error {
	dec := json.NewDecoder(bytes.NewReader(raw))
	if err := walkJSONValue(dec); err != nil {
		return err
	}
	if _, err := dec.Token(); err != io.EOF {
		return errProtocol
	}
	return nil
}

func walkJSONValue(dec *json.Decoder) error {
	tok, err := dec.Token()
	if err != nil {
		return errProtocol
	}
	delim, ok := tok.(json.Delim)
	if !ok {
		return nil
	}
	switch delim {
	case '{':
		seen := make(map[string]struct{})
		for dec.More() {
			keyToken, err := dec.Token()
			if err != nil {
				return errProtocol
			}
			key, ok := keyToken.(string)
			if !ok {
				return errProtocol
			}
			if _, dup := seen[key]; dup {
				return errProtocol
			}
			seen[key] = struct{}{}
			if err := walkJSONValue(dec); err != nil {
				return err
			}
		}
		end, err := dec.Token()
		if err != nil || end != json.Delim('}') {
			return errProtocol
		}
	case '[':
		for dec.More() {
			if err := walkJSONValue(dec); err != nil {
				return err
			}
		}
		end, err := dec.Token()
		if err != nil || end != json.Delim(']') {
			return errProtocol
		}
	default:
		return errProtocol
	}
	return nil
}

func decodeStrict(raw []byte, dst any) error {
	trimmed := bytes.TrimSpace(raw)
	if len(trimmed) == 0 || trimmed[0] != '{' {
		return errProtocol
	}
	if err := checkJSONTokens(trimmed); err != nil {
		return err
	}
	dec := json.NewDecoder(bytes.NewReader(trimmed))
	dec.DisallowUnknownFields()
	if err := dec.Decode(dst); err != nil {
		return errProtocol
	}
	if _, err := dec.Token(); err != io.EOF {
		return errProtocol
	}
	return nil
}

func (hc *hostClient) call(ctx context.Context, method string, params any, out any) hostResult {
	paramsRaw, err := json.Marshal(params)
	if err != nil || len(paramsRaw) == 0 || paramsRaw[0] != '{' {
		return hostResult{err: errProtocol}
	}
	id := "adapter-" + method
	requestRaw, err := json.Marshal(struct {
		ID     string          `json:"id"`
		Method string          `json:"method"`
		Params json.RawMessage `json:"params"`
	}{ID: id, Method: method, Params: paramsRaw})
	if err != nil || len(requestRaw) > hc.maxFrameBytes {
		return hostResult{err: errProtocol}
	}
	timeout := hc.timeout
	if timeout <= 0 {
		timeout = 5 * time.Second
	}
	if deadline, ok := ctx.Deadline(); ok {
		if remaining := time.Until(deadline); remaining < timeout {
			timeout = remaining
		}
	}
	if timeout <= 0 {
		return hostResult{err: context.DeadlineExceeded}
	}
	dialer := net.Dialer{Timeout: timeout}
	conn, err := dialer.DialContext(ctx, "unix", hc.socketPath)
	if err != nil {
		return hostResult{sent: false, err: err}
	}
	defer conn.Close()
	_ = conn.SetDeadline(time.Now().Add(timeout))
	stopWatch := make(chan struct{})
	go func() {
		select {
		case <-ctx.Done():
			_ = conn.Close()
		case <-stopWatch:
		}
	}()
	defer close(stopWatch)

	frame := make([]byte, 4+len(requestRaw))
	binary.BigEndian.PutUint32(frame[:4], uint32(len(requestRaw)))
	copy(frame[4:], requestRaw)
	written := 0
	for written < len(frame) {
		n, writeErr := conn.Write(frame[written:])
		written += n
		if writeErr != nil {
			return hostResult{sent: written > 0, err: writeErr}
		}
	}
	var header [4]byte
	if _, err := io.ReadFull(conn, header[:]); err != nil {
		return hostResult{sent: true, err: err}
	}
	length := binary.BigEndian.Uint32(header[:])
	if length == 0 || int(length) > hc.maxFrameBytes {
		return hostResult{sent: true, err: errProtocol}
	}
	body := make([]byte, int(length))
	if _, err := io.ReadFull(conn, body); err != nil {
		return hostResult{sent: true, err: err}
	}
	var response rpcResponse
	if err := decodeStrict(body, &response); err != nil {
		return hostResult{sent: true, err: err}
	}
	if response.ID == "" || response.ID != id {
		return hostResult{sent: true, err: errProtocol}
	}
	hasResult := len(response.Result) > 0
	hasError := response.Error != nil
	if hasResult == hasError {
		return hostResult{sent: true, err: errProtocol}
	}
	if hasError {
		if !knownFaultCode(response.Error.Code) || response.Error.Message == "" {
			return hostResult{sent: true, err: errProtocol}
		}
		return hostResult{sent: true, fault: c.Failure(c.Code(response.Error.Code))}
	}
	if out != nil {
		if err := decodeStrict(response.Result, out); err != nil {
			return hostResult{sent: true, err: err}
		}
	} else {
		var empty struct{}
		if err := decodeStrict(response.Result, &empty); err != nil {
			return hostResult{sent: true, err: err}
		}
	}
	return hostResult{sent: true}
}

func validHostSession(s c.Session) bool {
	return s.Terminal == TerminalType && s.Host != "" && s.Project != "" &&
		s.SessionID != "" && filepath.IsAbs(s.Project)
}

func validateBinding(b c.Binding) error {
	if b.BindingID == "" || b.Session.Terminal == "" || b.Session.Host == "" ||
		b.Session.Project == "" || b.Session.SessionID == "" {
		return c.Failure(c.InvalidRequest)
	}
	if !validHostSession(b.Session) {
		return c.Failure(c.Forbidden)
	}
	return nil
}

func validateDelivery(d c.Delivery) error {
	if d.BindingID == "" || d.DispatchID == "" {
		return c.Failure(c.InvalidRequest)
	}
	return nil
}

func validMode(mode string) bool {
	return mode == c.ModeDispatch || mode == c.ModeResume
}

func validObservation(observation string) bool {
	switch observation {
	case "not_sent", "received", "running", "completed", "stopped", "offline", "unknown":
		return true
	}
	return false
}

func validState(state string) bool {
	switch c.SessionState(state) {
	case c.Idle, c.Busy, c.Approval, c.Offline, c.Missing, c.Unknown:
		return true
	}
	return false
}

type sessionParams struct {
	BindingID string    `json:"binding_id"`
	Session   c.Session `json:"session"`
}

type dispatchParams struct {
	BindingID  string    `json:"binding_id"`
	Session    c.Session `json:"session"`
	DispatchID string    `json:"dispatch_id"`
	Mode       string    `json:"mode"`
}

type resumeParams struct {
	BindingID          string    `json:"binding_id"`
	Session            c.Session `json:"session"`
	DispatchID         string    `json:"dispatch_id"`
	PreviousDispatchID string    `json:"previous_dispatch_id"`
}

type evidenceParams struct {
	BindingID  string    `json:"binding_id"`
	Session    c.Session `json:"session"`
	DispatchID string    `json:"dispatch_id"`
}

type inspectResult struct {
	State string `json:"state"`
}

type offeredResult struct {
	DispatchID  string `json:"dispatch_id"`
	Disposition string `json:"disposition"`
	PromptID    string `json:"prompt_id"`
}

type terminalFacts struct {
	TurnID   string `json:"turn_id"`
	PromptID string `json:"prompt_id"`
	Mode     string `json:"mode"`
	Outcome  string `json:"outcome"`
	Answer   string `json:"answer"`
	Evidence string `json:"evidence"`
}

type evidenceResult struct {
	DispatchID        string         `json:"dispatch_id"`
	Observation       string         `json:"observation"`
	Mode              string         `json:"mode"`
	PromptID          string         `json:"prompt_id"`
	AwaitingApproval  bool           `json:"awaiting_approval"`
	ApprovalEpisode   string         `json:"approval_episode"`
	CollectionBlocked bool           `json:"collection_blocked"`
	Reason            string         `json:"reason"`
	Terminal          *terminalFacts `json:"terminal"`
}

func (e evidenceResult) validate(dispatch c.DispatchID) error {
	if e.DispatchID != string(dispatch) || !validObservation(e.Observation) {
		return c.Failure(c.InvalidRequest)
	}
	if e.Mode != "" && !validMode(e.Mode) {
		return c.Failure(c.InvalidRequest)
	}
	if (e.Observation == "completed" || e.Observation == "stopped") && e.Mode == "" {
		return c.Failure(c.InvalidRequest)
	}
	if e.Terminal != nil {
		if e.Terminal.TurnID == "" || e.Terminal.PromptID == "" || !validMode(e.Terminal.Mode) {
			return c.Failure(c.InvalidRequest)
		}
		if e.Mode != "" && e.Mode != e.Terminal.Mode {
			return c.Failure(c.Conflict)
		}
		if e.PromptID != "" && e.PromptID != e.Terminal.PromptID {
			return c.Failure(c.Conflict)
		}
		outcome := c.Outcome(e.Terminal.Outcome)
		switch outcome {
		case c.Replied:
			if e.Terminal.Answer == "" {
				return c.Failure(c.InvalidRequest)
			}
		case c.ExecutionError, c.Interrupted:
			if e.Terminal.Evidence == "" || e.Terminal.Answer != "" {
				return c.Failure(c.InvalidRequest)
			}
		default:
			return c.Failure(c.InvalidRequest)
		}
	}
	return nil
}

func validateOffered(d c.Delivery, res offeredResult) (c.Offered, error) {
	if res.DispatchID != string(d.DispatchID) {
		return c.Offered{}, c.Failure(c.Conflict)
	}
	switch c.Disposition(res.Disposition) {
	case c.Received:
		if res.PromptID == "" {
			return c.Offered{}, c.Failure(c.InvalidRequest)
		}
	case c.Rejected, c.Uncertain:
		if res.PromptID != "" {
			return c.Offered{}, c.Failure(c.InvalidRequest)
		}
	default:
		return c.Offered{}, c.Failure(c.InvalidRequest)
	}
	return c.Offered{
		DispatchID:  d.DispatchID,
		Disposition: c.Disposition(res.Disposition),
		PromptID:    res.PromptID,
	}, nil
}

func newHostClient(cfg Config) *hostClient {
	return &hostClient{
		socketPath:    cfg.SocketPath,
		maxFrameBytes: cfg.MaxFrameBytes,
		timeout:       cfg.RequestTimeout,
	}
}
