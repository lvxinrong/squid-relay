// Package adapter separates the two callers of RelayGateway. The concrete
// endpoint must still check the caller, binding and associated host turn.
package adapter

import (
	"context"

	c "github.com/lvxinrong/squid-relay/internal/contract"
)

// PluginGateway is the restricted host plugin ingress.
type PluginGateway interface {
	Bind(context.Context, c.RequestID, c.BindInput) (c.Binding, error)
	Accept(context.Context, c.RequestID, c.Delivery) (c.Accepted, error)
	Read(context.Context, c.RequestID, c.ReadInput) (c.Material, error)
	Report(context.Context, c.RequestID, c.Event) error
}

// Collector is used only by a terminal adapter. A nil Submit error means the
// receipt is durable, not merely that the event was queued.
type Collector interface {
	Submit(context.Context, c.RequestID, c.Receipt) error
	Report(context.Context, c.RequestID, c.Event) error
}
