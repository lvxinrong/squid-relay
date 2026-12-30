package ipc

import (
	"context"
	"errors"
	"net"
	"sync"
	"sync/atomic"
	"time"

	"github.com/lvxinrong/squid-relay/internal/contract"
)

// DefaultWriteTimeout bounds one frame write so a stalled peer cannot block
// every writer forever. A partial/timed-out write poisons the stream, so the
// connection is retired rather than reused.
const DefaultWriteTimeout = 5 * time.Second

var (
	// ErrProtocol marks a malformed or out-of-role transport packet. The
	// connection is retired; no business handler runs for the bad frame.
	ErrProtocol = errors.New("ipc: protocol violation")
	// ErrClosed reports a connection retired locally or by its peer.
	ErrClosed = errors.New("ipc: connection closed")
	// ErrInvalidConfig reports missing trusted caller sets, a missing or
	// ambiguous handler, or invalid framing limits.
	ErrInvalidConfig = errors.New("ipc: invalid connection configuration")
)

// Handler processes one request whose caller came from the trusted transport
// envelope. It must return a complete contract response body for req.ID.
// Returning a *contract.Fault sends the matching safe failure. Returning any
// other error sends INTERNAL. The handler runs concurrently with reads and
// with other handlers, so it may block on a Core submission without stopping
// response delivery.
//
// Handler is retained for metadata-free callers (notably Core instructions).
// Use MetaHandler when the trusted ingress supplies RequestMeta evidence.
type Handler func(ctx context.Context, caller contract.Caller, req contract.Request) ([]byte, error)

// MetaHandler is Handler with RequestMeta delivered explicitly from the
// trusted transport packet. The parent uses this form so Manager workspace,
// Plugin/Adapter native session and Adapter Submit turn evidence reach Core
// without being read from the nested contract body.
type MetaHandler func(ctx context.Context, caller contract.Caller, meta RequestMeta, req contract.Request) ([]byte, error)

type Config struct {
	// MaxFrameBytes applies to the complete encoded transport packet. Zero
	// selects DefaultMaxFrameBytes.
	MaxFrameBytes uint32
	// WriteTimeout applies to one frame write. Zero selects
	// DefaultWriteTimeout.
	WriteTimeout time.Duration
	// LocalCallers are the only origins this endpoint may send requests as.
	// They are selected by a trusted local ingress, never by request JSON.
	LocalCallers []contract.Caller
	// RemoteCallers are the only request origins this endpoint accepts.
	// Anything outside this set is a transport protocol violation.
	RemoteCallers []contract.Caller
	// Exactly one of Handler and MetaHandler must be set.
	Handler     Handler
	MetaHandler MetaHandler
}

type pendingCall struct {
	id contract.RequestID
	ch chan callResult
}

type callResult struct {
	body []byte
	err  error
}

// Conn is a full-duplex request/response connection. Reads, writes, request
// correlation and inbound handler execution are independent. A connection
// never resends a request.
type Conn struct {
	nc           net.Conn
	maxFrame     uint32
	writeTimeout time.Duration
	local        map[contract.Caller]struct{}
	remote       map[contract.Caller]struct{}
	handler      Handler
	metaHandler  MetaHandler
	nextSeq      atomic.Uint64

	ctx    context.Context
	cancel context.CancelFunc
	done   chan struct{}

	writeMu sync.Mutex
	mu      sync.Mutex
	pending map[uint64]*pendingCall
	closed  bool
	err     error

	closeOnce sync.Once
	closeErr  error
}

// NewConn validates cfg, starts the read loop and returns immediately. Both
// directions must use matching MaxFrameBytes values. Each outbound request
// receives a new connection-local Seq for transport pairing; the business
// request_id stays unchanged.
func NewConn(nc net.Conn, cfg Config) (*Conn, error) {
	if nc == nil || len(cfg.LocalCallers) == 0 || len(cfg.RemoteCallers) == 0 {
		return nil, ErrInvalidConfig
	}
	if (cfg.Handler == nil) == (cfg.MetaHandler == nil) {
		return nil, ErrInvalidConfig
	}
	if cfg.WriteTimeout < 0 {
		return nil, ErrInvalidConfig
	}
	maxFrame := cfg.MaxFrameBytes
	if maxFrame == 0 {
		maxFrame = DefaultMaxFrameBytes
	}
	writeTimeout := cfg.WriteTimeout
	if writeTimeout == 0 {
		writeTimeout = DefaultWriteTimeout
	}
	local, ok := callerSet(cfg.LocalCallers)
	if !ok {
		return nil, ErrInvalidConfig
	}
	remote, ok := callerSet(cfg.RemoteCallers)
	if !ok {
		return nil, ErrInvalidConfig
	}
	ctx, cancel := context.WithCancel(context.Background())
	c := &Conn{
		nc:           nc,
		maxFrame:     maxFrame,
		writeTimeout: writeTimeout,
		local:        local,
		remote:       remote,
		handler:      cfg.Handler,
		metaHandler:  cfg.MetaHandler,
		ctx:          ctx,
		cancel:       cancel,
		done:         make(chan struct{}),
		pending:      make(map[uint64]*pendingCall),
	}
	go c.readLoop()
	return c, nil
}

func callerSet(callers []contract.Caller) (map[contract.Caller]struct{}, bool) {
	if len(callers) == 0 {
		return nil, false
	}
	set := make(map[contract.Caller]struct{}, len(callers))
	for _, caller := range callers {
		if !validCaller(caller) {
			return nil, false
		}
		if _, exists := set[caller]; exists {
			return nil, false
		}
		set[caller] = struct{}{}
	}
	return set, true
}

// Exchange sends one already-encoded contract request without trusted metadata
// and waits for the response with the same connection sequence and request_id.
// On success it returns the complete contract response body, including a peer
// error response; callers use DecodeResponse or Request to distinguish result
// and error.
//
// Once bytes may have reached the peer, timeout, cancellation, loss of the
// connection or any uncertain write result is reported as OUTCOME_UNKNOWN.
// This method never resends. A connection that is already closed before a
// send reports UNAVAILABLE because nothing was sent.
func (c *Conn) Exchange(ctx context.Context, caller contract.Caller, rawRequest []byte) ([]byte, error) {
	return c.ExchangeWithMeta(ctx, caller, RequestMeta{}, rawRequest)
}

// ExchangeWithMeta is Exchange with trusted ingress metadata. Both sender and
// receiver apply validateMeta; metadata is transported outside the nested
// contract body and cannot be supplied by that body.
func (c *Conn) ExchangeWithMeta(ctx context.Context, caller contract.Caller, meta RequestMeta, rawRequest []byte) ([]byte, error) {
	if ctx == nil {
		ctx = context.Background()
	}
	if err := ctx.Err(); err != nil {
		return nil, err
	}
	if _, ok := c.local[caller]; !ok {
		return nil, contract.Failure(contract.Forbidden)
	}
	req, err := contract.DecodeRequest(caller, rawRequest)
	if err != nil {
		return nil, err
	}
	if err := validateMeta(caller, req.Method, meta); err != nil {
		return nil, err
	}
	seq := c.nextSeq.Add(1)
	frame, err := encodeRequestPacket(caller, seq, meta, rawRequest)
	if err != nil {
		return nil, contract.Failure(contract.InvalidRequest)
	}
	if len(frame) > int(c.maxFrame) {
		return nil, ErrFrameTooLarge
	}

	entry := &pendingCall{id: req.ID, ch: make(chan callResult, 1)}
	c.mu.Lock()
	if c.closed {
		c.mu.Unlock()
		return nil, contract.Failure(contract.Unavailable)
	}
	c.pending[seq] = entry
	c.mu.Unlock()

	if err := c.writeFrame(ctx, frame); err != nil {
		stillPending := c.dropPending(seq, entry)
		if stillPending {
			if errors.Is(err, context.Canceled) || errors.Is(err, context.DeadlineExceeded) {
				return nil, err
			}
			if errors.Is(err, ErrClosed) {
				return nil, contract.Failure(contract.Unavailable)
			}
			return nil, contract.Failure(contract.OutcomeUnknown)
		}
		// Shutdown removed the entry and queued its ambiguous outcome.
		result := <-entry.ch
		return result.body, result.err
	}

	select {
	case result := <-entry.ch:
		return result.body, result.err
	case <-ctx.Done():
		if c.dropPending(seq, entry) {
			return nil, contract.Failure(contract.OutcomeUnknown)
		}
		// The response or shutdown result was already assigned to this call.
		result := <-entry.ch
		return result.body, result.err
	}
}

func (c *Conn) dropPending(seq uint64, entry *pendingCall) bool {
	c.mu.Lock()
	defer c.mu.Unlock()
	current, ok := c.pending[seq]
	if !ok || current != entry {
		return false
	}
	delete(c.pending, seq)
	return true
}

// Request encodes and sends one contract request without metadata, then
// returns either its raw result object or the peer's stable fault.
func (c *Conn) Request(ctx context.Context, caller contract.Caller, id contract.RequestID, method contract.Method, payload any) ([]byte, error) {
	return c.RequestWithMeta(ctx, caller, RequestMeta{}, id, method, payload)
}

// RequestWithMeta encodes a request that carries trusted ingress metadata and
// returns its raw result object or the peer's stable fault. The business
// request_id is never rewritten; each transmission gets its own Seq.
func (c *Conn) RequestWithMeta(ctx context.Context, caller contract.Caller, meta RequestMeta, id contract.RequestID, method contract.Method, payload any) ([]byte, error) {
	raw, err := contract.EncodeRequest(id, method, payload)
	if err != nil {
		return nil, err
	}
	response, err := c.ExchangeWithMeta(ctx, caller, meta, raw)
	if err != nil {
		return nil, err
	}
	decoded, err := contract.DecodeResponse(id, response)
	if err != nil {
		return nil, err
	}
	if decoded.Error != nil {
		return nil, decoded.Error
	}
	return decoded.Result, nil
}

func (c *Conn) writeFrame(ctx context.Context, frame []byte) error {
	if len(frame) == 0 {
		return ErrFrameEmpty
	}
	if len(frame) > int(c.maxFrame) {
		return ErrFrameTooLarge
	}
	c.writeMu.Lock()
	defer c.writeMu.Unlock()

	c.mu.Lock()
	closed := c.closed
	c.mu.Unlock()
	if closed {
		return ErrClosed
	}
	if err := ctx.Err(); err != nil {
		return err
	}
	deadline := time.Now().Add(c.writeTimeout)
	if d, ok := ctx.Deadline(); ok && d.Before(deadline) {
		deadline = d
	}
	if !deadline.After(time.Now()) {
		return context.DeadlineExceeded
	}
	if err := c.nc.SetWriteDeadline(deadline); err != nil {
		c.shutdown(err)
		return err
	}
	err := WriteFrame(c.nc, frame, c.maxFrame)
	_ = c.nc.SetWriteDeadline(time.Time{})
	if err != nil {
		c.shutdown(err)
	}
	return err
}

func (c *Conn) readLoop() {
	for {
		body, err := ReadFrame(c.nc, c.maxFrame)
		if err != nil {
			c.shutdown(err)
			return
		}
		p, err := decodePacket(body)
		if err != nil {
			c.shutdown(ErrProtocol)
			return
		}
		if len(p.Response) > 0 {
			if err := c.receiveResponse(p.Seq, p.Response); err != nil {
				c.shutdown(ErrProtocol)
				return
			}
			continue
		}
		if _, ok := c.remote[p.Origin]; !ok {
			c.shutdown(ErrProtocol)
			return
		}
		go c.handleIncoming(p.Origin, p.Seq, p.metadata, p.Request)
	}
}

func (c *Conn) receiveResponse(seq uint64, raw []byte) error {
	id, err := messageID(raw)
	if err != nil {
		return err
	}
	if _, err := contract.DecodeResponse(id, raw); err != nil {
		return err
	}
	c.mu.Lock()
	entry, pending := c.pending[seq]
	if pending && entry.id != id {
		c.mu.Unlock()
		return ErrProtocol
	}
	if pending {
		delete(c.pending, seq)
	}
	c.mu.Unlock()
	if pending {
		entry.ch <- callResult{body: raw}
	}
	// A valid response for a timed-out or otherwise retired call is discarded.
	return nil
}

func (c *Conn) handleIncoming(caller contract.Caller, seq uint64, meta RequestMeta, raw []byte) {
	req, err := contract.DecodeRequest(caller, raw)
	if err != nil {
		id, idErr := messageID(raw)
		if idErr != nil {
			c.shutdown(ErrProtocol)
			return
		}
		c.sendFailure(seq, id, faultCode(err))
		return
	}
	if err := validateMeta(caller, req.Method, meta); err != nil {
		c.sendFailure(seq, req.ID, faultCode(err))
		return
	}
	var response []byte
	if c.metaHandler != nil {
		response, err = c.invokeMeta(caller, meta, req)
	} else {
		response, err = c.invokeLegacy(caller, req)
	}
	if err != nil {
		response, _ = contract.EncodeFailure(req.ID, faultCode(err))
	} else if _, decodeErr := contract.DecodeResponse(req.ID, response); decodeErr != nil {
		response, _ = contract.EncodeFailure(req.ID, contract.Internal)
	}
	c.sendResponse(seq, req.ID, response)
}

func (c *Conn) invokeLegacy(caller contract.Caller, req contract.Request) (response []byte, err error) {
	defer func() {
		if recover() != nil {
			response = nil
			err = contract.Failure(contract.Internal)
		}
	}()
	return c.handler(c.ctx, caller, req)
}

func (c *Conn) invokeMeta(caller contract.Caller, meta RequestMeta, req contract.Request) (response []byte, err error) {
	defer func() {
		if recover() != nil {
			response = nil
			err = contract.Failure(contract.Internal)
		}
	}()
	return c.metaHandler(c.ctx, caller, meta, req)
}

func (c *Conn) sendFailure(seq uint64, id contract.RequestID, code contract.Code) {
	response, err := contract.EncodeFailure(id, contract.Failure(code).Code)
	if err != nil {
		c.shutdown(ErrProtocol)
		return
	}
	c.sendResponse(seq, id, response)
}

func (c *Conn) sendResponse(seq uint64, id contract.RequestID, response []byte) {
	frame, err := encodeResponsePacket(seq, response)
	if err == nil && len(frame) > int(c.maxFrame) {
		err = ErrFrameTooLarge
	}
	if err != nil {
		fallback, fallbackErr := contract.EncodeFailure(id, contract.Internal)
		if fallbackErr != nil {
			c.shutdown(ErrProtocol)
			return
		}
		frame, err = encodeResponsePacket(seq, fallback)
		if err != nil || len(frame) > int(c.maxFrame) {
			c.shutdown(ErrFrameTooLarge)
			return
		}
	}
	_ = c.writeFrame(c.ctx, frame)
}

// Close retires this endpoint. Any still-pending local request receives
// OUTCOME_UNKNOWN. Close is idempotent.
func (c *Conn) Close() error {
	c.shutdown(ErrClosed)
	return c.closeErr
}

func (c *Conn) shutdown(cause error) {
	c.closeOnce.Do(func() {
		c.mu.Lock()
		c.closed = true
		c.err = cause
		pending := c.pending
		c.pending = make(map[uint64]*pendingCall)
		c.mu.Unlock()

		c.cancel()
		closeErr := c.nc.Close()
		for _, entry := range pending {
			entry.ch <- callResult{err: contract.Failure(contract.OutcomeUnknown)}
		}
		c.closeErr = closeErr
		close(c.done)
	})
}

// Done closes when this connection has been retired locally or by its peer.
func (c *Conn) Done() <-chan struct{} { return c.done }

// Err reports why the connection ended: optionally ErrClosed, ErrProtocol, a
// framing error, or the underlying I/O error.
func (c *Conn) Err() error {
	c.mu.Lock()
	defer c.mu.Unlock()
	return c.err
}

// Context is canceled when the connection ends. Handlers and application
// delivery paths use it to stop work that belongs to this connection.
func (c *Conn) Context() context.Context { return c.ctx }
