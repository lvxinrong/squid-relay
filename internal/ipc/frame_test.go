package ipc

import (
	"bytes"
	"encoding/binary"
	"errors"
	"io"
	"testing"
	"time"
)

func TestFramesCountEncodedBytes(t *testing.T) {
	body := []byte(`{"message":"雨夜"}`)
	if len(body) <= len([]rune(string(body))) {
		t.Fatal("test fixture must contain multi-byte UTF-8")
	}
	var wire bytes.Buffer
	if err := WriteFrame(&wire, body, uint32(len(body))); err != nil {
		t.Fatal(err)
	}
	gotPrefix := binary.BigEndian.Uint32(wire.Bytes()[:4])
	if gotPrefix != uint32(len(body)) {
		t.Fatalf("prefix=%d, want byte length %d", gotPrefix, len(body))
	}
	decoded, err := ReadFrame(&wire, uint32(len(body)))
	if err != nil || !bytes.Equal(decoded, body) {
		t.Fatalf("decoded=%q err=%v", decoded, err)
	}
	if err := WriteFrame(io.Discard, body, uint32(len(body)-1)); !errors.Is(err, ErrFrameTooLarge) {
		t.Fatalf("write over limit: %v", err)
	}
}

func TestFrameReadsHalfFrame(t *testing.T) {
	body := []byte(`{"request_id":"Q-half","method":"recover","payload":{}}`)
	var wire bytes.Buffer
	if err := WriteFrame(&wire, body, DefaultMaxFrameBytes); err != nil {
		t.Fatal(err)
	}
	all := wire.Bytes()
	// Put the four-byte prefix and part of the body into the first chunk.
	split := 4 + len(body)/2
	pr, pw := io.Pipe()
	firstWritten := make(chan struct{})
	releaseRest := make(chan struct{})
	go func() {
		_, _ = pw.Write(all[:split])
		close(firstWritten)
		<-releaseRest
		_, _ = pw.Write(all[split:])
		_ = pw.Close()
	}()

	type readResult struct {
		body []byte
		err  error
	}
	results := make(chan readResult, 1)
	go func() {
		got, err := ReadFrame(pr, DefaultMaxFrameBytes)
		results <- readResult{got, err}
	}()
	<-firstWritten
	select {
	case result := <-results:
		t.Fatalf("half frame was accepted: %q, %v", result.body, result.err)
	case <-time.After(40 * time.Millisecond):
	}
	close(releaseRest)
	select {
	case result := <-results:
		if result.err != nil || !bytes.Equal(result.body, body) {
			t.Fatalf("assembled frame=%q err=%v", result.body, result.err)
		}
	case <-time.After(2 * time.Second):
		t.Fatal("assembled frame did not arrive")
	}
}

func TestFramesCanBeCoalesced(t *testing.T) {
	first := []byte(`{"request_id":"Q1","method":"inspect","payload":{}}`)
	second := []byte(`{"request_id":"Q2","method":"recover","payload":{}}`)
	var wire bytes.Buffer
	if err := WriteFrame(&wire, first, DefaultMaxFrameBytes); err != nil {
		t.Fatal(err)
	}
	if err := WriteFrame(&wire, second, DefaultMaxFrameBytes); err != nil {
		t.Fatal(err)
	}
	got1, err := ReadFrame(&wire, DefaultMaxFrameBytes)
	if err != nil || !bytes.Equal(got1, first) {
		t.Fatalf("first=%q err=%v", got1, err)
	}
	got2, err := ReadFrame(&wire, DefaultMaxFrameBytes)
	if err != nil || !bytes.Equal(got2, second) {
		t.Fatalf("second=%q err=%v", got2, err)
	}
	if _, err := ReadFrame(&wire, DefaultMaxFrameBytes); !errors.Is(err, io.EOF) {
		t.Fatalf("after two frames: %v", err)
	}
}

func TestOversizeFrameRejectedBeforeBodyRead(t *testing.T) {
	const max uint32 = 6
	var prefix [4]byte
	binary.BigEndian.PutUint32(prefix[:], max+1)
	body := bytes.Repeat([]byte("x"), 1024)
	reader := bytes.NewReader(append(prefix[:], body...))
	if _, err := ReadFrame(reader, max); !errors.Is(err, ErrFrameTooLarge) {
		t.Fatalf("read got %v, want ErrFrameTooLarge", err)
	}
	if reader.Len() != len(body) {
		t.Fatalf("body was consumed: remaining=%d want=%d", reader.Len(), len(body))
	}
}

func TestTruncatedAndEmptyFrames(t *testing.T) {
	var wire bytes.Buffer
	if err := WriteFrame(&wire, []byte(`{"x":1}`), DefaultMaxFrameBytes); err != nil {
		t.Fatal(err)
	}
	all := append([]byte(nil), wire.Bytes()...)
	for _, tc := range []struct {
		name string
		wire []byte
	}{
		{"partial prefix", all[:3]},
		{"partial body", all[:len(all)-1]},
	} {
		t.Run(tc.name, func(t *testing.T) {
			_, err := ReadFrame(bytes.NewReader(tc.wire), DefaultMaxFrameBytes)
			if !errors.Is(err, ErrFrameTruncated) {
				t.Fatalf("got %v, want ErrFrameTruncated", err)
			}
		})
	}
	var emptyPrefix [4]byte
	if _, err := ReadFrame(bytes.NewReader(emptyPrefix[:]), DefaultMaxFrameBytes); !errors.Is(err, ErrFrameEmpty) {
		t.Fatalf("empty frame: %v", err)
	}
	if err := WriteFrame(io.Discard, nil, DefaultMaxFrameBytes); !errors.Is(err, ErrFrameEmpty) {
		t.Fatalf("write empty frame: %v", err)
	}
	if _, err := ReadFrame(bytes.NewReader(nil), DefaultMaxFrameBytes); !errors.Is(err, io.EOF) {
		t.Fatalf("clean EOF between frames: %v", err)
	}
}

type zeroWriter struct{}

func (zeroWriter) Write([]byte) (int, error) { return 0, nil }

func TestFrameWriterRejectsNoProgress(t *testing.T) {
	if err := WriteFrame(zeroWriter{}, []byte("{}"), DefaultMaxFrameBytes); !errors.Is(err, io.ErrShortWrite) {
		t.Fatalf("got %v, want io.ErrShortWrite", err)
	}
}
