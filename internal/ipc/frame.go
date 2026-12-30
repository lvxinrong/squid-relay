// Package ipc implements the framed, bidirectional UDS transport between the
// Core parent and its single communication child.
package ipc

import (
	"encoding/binary"
	"errors"
	"fmt"
	"io"
	"math"
)

// DefaultMaxFrameBytes bounds one encoded frame, including the transport
// envelope. Callers may lower or raise it through Config, but both endpoints
// of a connection must agree.
const DefaultMaxFrameBytes uint32 = 4 << 20

var (
	// ErrFrameTooLarge means the declared or supplied body does not fit the
	// configured limit. A reader returns it after inspecting only the prefix.
	ErrFrameTooLarge = errors.New("ipc: frame exceeds limit")
	// ErrFrameEmpty means a zero-length frame was encountered.
	ErrFrameEmpty = errors.New("ipc: empty frame")
	// ErrFrameTruncated means EOF arrived in the middle of a prefix or body.
	ErrFrameTruncated = errors.New("ipc: truncated frame")
)

// ReadFrame reads one length-prefixed frame. The length is a four-byte
// big-endian unsigned integer counting encoded bytes, not characters.
//
// A zero max selects DefaultMaxFrameBytes. The body is never allocated or
// read when its declared length exceeds max. A clean EOF between frames is
// returned as io.EOF; a partial prefix or body returns ErrFrameTruncated.
func ReadFrame(r io.Reader, max uint32) ([]byte, error) {
	if max == 0 {
		max = DefaultMaxFrameBytes
	}
	var prefix [4]byte
	n, err := io.ReadFull(r, prefix[:])
	if err != nil {
		if n == 0 && errors.Is(err, io.EOF) {
			return nil, io.EOF
		}
		if errors.Is(err, io.EOF) || errors.Is(err, io.ErrUnexpectedEOF) {
			return nil, fmt.Errorf("%w: prefix", ErrFrameTruncated)
		}
		return nil, err
	}
	length := binary.BigEndian.Uint32(prefix[:])
	if length == 0 {
		return nil, ErrFrameEmpty
	}
	if length > max {
		return nil, ErrFrameTooLarge
	}
	body := make([]byte, int(length))
	if _, err := io.ReadFull(r, body); err != nil {
		if errors.Is(err, io.EOF) || errors.Is(err, io.ErrUnexpectedEOF) {
			return nil, fmt.Errorf("%w: body", ErrFrameTruncated)
		}
		return nil, err
	}
	return body, nil
}

// WriteFrame writes one length-prefixed frame. It rejects an empty body and
// any body over max before writing a prefix. A zero max selects
// DefaultMaxFrameBytes.
func WriteFrame(w io.Writer, body []byte, max uint32) error {
	if max == 0 {
		max = DefaultMaxFrameBytes
	}
	if len(body) == 0 {
		return ErrFrameEmpty
	}
	if len(body) > math.MaxUint32 || uint64(len(body)) > uint64(max) {
		return ErrFrameTooLarge
	}
	var prefix [4]byte
	binary.BigEndian.PutUint32(prefix[:], uint32(len(body)))
	if err := writeAll(w, prefix[:]); err != nil {
		return err
	}
	return writeAll(w, body)
}

func writeAll(w io.Writer, p []byte) error {
	for len(p) > 0 {
		n, err := w.Write(p)
		if n > 0 {
			p = p[n:]
		}
		if err != nil {
			return err
		}
		if n == 0 {
			return io.ErrShortWrite
		}
	}
	return nil
}
