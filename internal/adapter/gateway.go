// Package adapter separates the two callers of RelayGateway. The concrete
// endpoint must still check the caller, binding and associated host turn.
package adapter

import (
	"context"

	c "github.com/lvxinrong/squid-relay/internal/contract"
)

// PluginGateway receives the host session separately on every call, including
// Bind. The ingress must not infer the calling session from the request body.
type PluginGateway interface {
	Bind(context.Context, c.RequestID, c.Session, c.BindInput) (c.Binding, error)
	Accept(context.Context, c.RequestID, c.Session, c.Delivery) (c.Accepted, error)
	Read(context.Context, c.RequestID, c.Session, c.ReadInput) (c.Material, error)
	Report(context.Context, c.RequestID, c.Session, c.Event) error
}

// Collector is used only by a terminal adapter. A nil Submit error means the
// receipt is durable, not merely that the event was queued. TurnEvidence must
// come from the matched host turn, independently of the submitted receipt.
type Collector interface {
	Submit(context.Context, c.RequestID, c.Session, c.TurnEvidence, c.Receipt) error
	Report(context.Context, c.RequestID, c.Session, c.Event) error
}
