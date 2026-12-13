package ctxwait

import (
	"context"
	"time"
)

// WithTimeoutUnbound is [context.WithTimeout] for a call of a client that runs a lone call on its own thread, without
// a deadline in the context: it ends at the timeout, but [context.Context.Deadline] reports none, and what ends it
// is a cancel whose cause ([context.Cause]) is [context.DeadlineExceeded]. Err of the context is [context.Canceled]
// then, so the caller that tells a timeout from a cancel reads the cause.
//
// valkey-go takes a lone command on the connection itself when the context has a deadline (a socket deadline, no
// watch of the context: the command returns at the deadline, not at a cancel), and queues it, watching the context,
// when it has none. A call that must return at the cancel of a shutdown does not give the client a deadline.
func WithTimeoutUnbound(parent context.Context, timeout time.Duration) (context.Context, context.CancelFunc) {
	ctx, cancel := context.WithCancelCause(parent)
	timer := time.AfterFunc(timeout, func() { cancel(context.DeadlineExceeded) })

	return ctx, func() {
		timer.Stop()
		cancel(context.Canceled)
	}
}
