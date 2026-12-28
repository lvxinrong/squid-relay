// Package relaytest provides offline, in-memory transport peers for feature
// branches. No sockets, credentials, shared state or model calls are needed.
package relaytest

import (
	"context"

	"github.com/lvxinrong/squid-relay/internal/contract"
)

// Peer handles JSON bodies on behalf of exactly one trusted ingress. A
// handler may return a canned reply or simulate a dropped response.
type Peer struct {
	Caller contract.Caller
	Handle func(context.Context, contract.Request) ([]byte, error)
}

func (p Peer) Exchange(ctx context.Context, body []byte) ([]byte, error) {
	if err := ctx.Err(); err != nil {
		return nil, err
	}
	r, err := contract.DecodeRequest(p.Caller, body)
	if err != nil {
		return nil, err
	}
	if p.Handle == nil {
		return nil, contract.Failure(contract.Unavailable)
	}
	return p.Handle(ctx, r)
}
