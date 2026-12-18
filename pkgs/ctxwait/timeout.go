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
//
// A deadline of the parent is hidden too (the client would take it for its own and run the call on its own thread): the
// returned context keeps the values of the parent and ends when the parent ends, with the cause of the parent, which
// is [context.DeadlineExceeded] for a deadline. The earliest of the parent's end and the timeout ends the call.
//
// A command that the caller leaves is not torn down with its connection, as a command on the client's own thread is
// at its deadline: it stays queued until the server answers or the client's connection timeout (ConnWriteTimeout,
// with the background ping) closes the connection, about one and a half times that timeout.
func WithTimeoutUnbound(parent context.Context, timeout time.Duration) (context.Context, context.CancelFunc) {
	ctx, cancel := context.WithCancelCause(context.WithoutCancel(parent))

	// a parent that has ended, or a timeout that is over, ends the context before it is returned, with no timer:
	// AfterFunc runs its function on a goroutine of its own, and a call that starts at once must not run against a
	// context that is not ended yet (nor against a cause that a timer and the parent race for)
	switch {
	case parent.Err() != nil:
		cancel(context.Cause(parent))

		return ctx, func() { cancel(context.Canceled) }
	case timeout <= 0:
		cancel(context.DeadlineExceeded)

		return ctx, func() { cancel(context.Canceled) }
	}

	timer := time.AfterFunc(timeout, func() { cancel(context.DeadlineExceeded) })
	stopParent := context.AfterFunc(parent, func() {
		timer.Stop()
		cancel(context.Cause(parent))
	})

	return ctx, func() {
		stopParent()
		timer.Stop()
		cancel(context.Canceled)
	}
}
