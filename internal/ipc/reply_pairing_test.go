package ipc

import (
	"context"
	"errors"
	"net"
	"sync/atomic"
	"testing"
	"time"

	"github.com/lvxinrong/squid-relay/internal/contract"
)

func TestLateReplyDoesNotResolveSameIDChangedInput(t *testing.T) {
	for _, tc := range []struct {
		name    string
		timeout time.Duration
	}{
		{name: "cancel"},
		{name: "timeout", timeout: 80 * time.Millisecond},
	} {
		t.Run(tc.name, func(t *testing.T) {
			started := make(chan struct{})
			retry := make(chan struct{})
			ctx := testContext(t)
			handler := func(_ context.Context, _ contract.Caller, req contract.Request) ([]byte, error) {
				delivery, err := contract.DecodeObject[contract.Delivery](req.Payload)
				if err != nil {
					return nil, err
				}
				if delivery.DispatchID == "D1" {
					close(started)
					select {
					case <-retry:
					case <-ctx.Done():
						return nil, ctx.Err()
					}
					return contract.EncodeResult(req.ID, contract.Observation{DispatchID: "D1", Observation: "running"})
				}
				close(retry)
				select {
				case <-time.After(150 * time.Millisecond):
				case <-ctx.Done():
					return nil, ctx.Err()
				}
				return contract.EncodeResult(req.ID, contract.Observation{DispatchID: delivery.DispatchID, Observation: "offline"})
			}
			client, _ := newConnPair(t, testConfig(handler), testConfig(handler))
			call := func(callCtx context.Context, dispatchID contract.DispatchID) ([]byte, error) {
				return client.Request(callCtx, contract.Core, "Q1", contract.Recover, contract.Delivery{BindingID: "B1", DispatchID: dispatchID})
			}

			base := testContext(t)
			var firstCtx context.Context
			var cancel context.CancelFunc
			if tc.timeout > 0 {
				firstCtx, cancel = context.WithTimeout(base, tc.timeout)
			} else {
				firstCtx, cancel = context.WithCancel(base)
			}
			defer cancel()
			done := make(chan error, 1)
			go func() {
				_, err := call(firstCtx, "D1")
				done <- err
			}()
			select {
			case <-started:
			case <-ctx.Done():
				t.Fatal("D1 not received")
			}
			if tc.timeout == 0 {
				cancel()
			}
			requireFaultCode(t, <-done, contract.OutcomeUnknown)

			raw, err := call(ctx, "D2")
			if err != nil {
				t.Fatal(err)
			}
			observation, err := contract.DecodeObject[contract.Observation](raw)
			if err != nil {
				t.Fatal(err)
			}
			if observation.DispatchID != "D2" || observation.Observation != "offline" {
				t.Fatalf("Q1/D1 retired; Q1/D2 got %+v", observation)
			}
		})
	}
}

func TestLateReplyDoesNotResolveSameIDAfterRetry(t *testing.T) {
	for _, tc := range []struct {
		name    string
		timeout time.Duration
	}{
		{name: "cancel"},
		{name: "timeout", timeout: 80 * time.Millisecond},
	} {
		t.Run(tc.name, func(t *testing.T) {
			firstSeen := make(chan struct{})
			secondSeen := make(chan struct{})
			var calls atomic.Int32
			ctx := testContext(t)
			handler := func(_ context.Context, _ contract.Caller, req contract.Request) ([]byte, error) {
				delivery, err := contract.DecodeObject[contract.Delivery](req.Payload)
				if err != nil {
					return nil, err
				}
				switch calls.Add(1) {
				case 1:
					close(firstSeen)
					<-secondSeen
					return contract.EncodeResult(req.ID, contract.Observation{DispatchID: delivery.DispatchID, Observation: "old"})
				case 2:
					close(secondSeen)
					select {
					case <-time.After(150 * time.Millisecond):
					case <-ctx.Done():
						return nil, ctx.Err()
					}
					return contract.EncodeResult(req.ID, contract.Observation{DispatchID: delivery.DispatchID, Observation: "new"})
				default:
					return nil, contract.Failure(contract.Internal)
				}
			}
			client, _ := newConnPair(t, testConfig(handler), testConfig(handler))
			delivery := contract.Delivery{BindingID: "B1", DispatchID: "D1"}
			call := func(callCtx context.Context) ([]byte, error) {
				return client.Request(callCtx, contract.Core, "Q-same", contract.Recover, delivery)
			}

			base := testContext(t)
			var firstCtx context.Context
			var cancel context.CancelFunc
			if tc.timeout > 0 {
				firstCtx, cancel = context.WithTimeout(base, tc.timeout)
			} else {
				firstCtx, cancel = context.WithCancel(base)
			}
			defer cancel()
			done := make(chan error, 1)
			go func() {
				_, err := call(firstCtx)
				done <- err
			}()
			<-firstSeen
			if tc.timeout == 0 {
				cancel()
			}
			requireFaultCode(t, <-done, contract.OutcomeUnknown)

			raw, err := call(ctx)
			if err != nil {
				t.Fatal(err)
			}
			observation, err := contract.DecodeObject[contract.Observation](raw)
			if err != nil {
				t.Fatal(err)
			}
			if observation.Observation != "new" {
				t.Fatalf("retry of Q-same got %+v, want the second reply", observation)
			}
			if got := calls.Load(); got != 2 {
				t.Fatalf("handler calls=%d, want 2", got)
			}
		})
	}
}

func TestResponseWithMismatchedRequestIDRetiresConnection(t *testing.T) {
	clientNet, peerNet := net.Pipe()
	client, err := NewConn(clientNet, testConfig(func(context.Context, contract.Caller, contract.Request) ([]byte, error) {
		return []byte(`{}`), nil
	}))
	if err != nil {
		_ = clientNet.Close()
		_ = peerNet.Close()
		t.Fatal(err)
	}
	t.Cleanup(func() {
		_ = client.Close()
		_ = peerNet.Close()
	})
	ctx := testContext(t)
	result := make(chan error, 1)
	go func() {
		_, err := client.Request(ctx, contract.Core, "Q-good", contract.Recover, contract.Delivery{BindingID: "B1", DispatchID: "D1"})
		result <- err
	}()

	rawRequest, err := ReadFrame(peerNet, DefaultMaxFrameBytes)
	if err != nil {
		t.Fatal(err)
	}
	requestPacket, err := decodePacket(rawRequest)
	if err != nil {
		t.Fatal(err)
	}
	if requestPacket.Seq == 0 || requestPacket.Origin != contract.Core {
		t.Fatalf("unexpected request packet seq=%d origin=%d", requestPacket.Seq, requestPacket.Origin)
	}
	badResponse, err := contract.EncodeResult("Q-other", struct{}{})
	if err != nil {
		t.Fatal(err)
	}
	frame, err := encodeResponsePacket(requestPacket.Seq, badResponse)
	if err != nil {
		t.Fatal(err)
	}
	if err := WriteFrame(peerNet, frame, DefaultMaxFrameBytes); err != nil {
		t.Fatal(err)
	}

	requireFaultCode(t, <-result, contract.OutcomeUnknown)
	if !errors.Is(client.Err(), ErrProtocol) {
		t.Fatalf("connection error=%v, want ErrProtocol for seq/request_id mismatch", client.Err())
	}
}
