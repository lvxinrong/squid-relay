package main

import (
	"context"
	"fmt"

	c "github.com/lvxinrong/squid-relay/internal/contract"
)

// Core alone decides when to notify, how to retry and when an incident ends.
type workerNotifier struct {
	show func(context.Context, string, string) error
}

func (n workerNotifier) Notify(ctx context.Context, w c.WorkspaceID, id c.WorkerID) error {
	if w == "" || id == "" {
		return c.Failure(c.InvalidRequest)
	}
	if n.show == nil {
		return c.Failure(c.Unavailable)
	}
	return n.show(ctx, "Squid Relay", fmt.Sprintf("Worker「%s」运行异常，请检查。", id))
}
