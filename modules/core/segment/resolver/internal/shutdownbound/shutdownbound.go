// Package shutdownbound is the bound of the Shutdown of the store behind a resolver: what the first Shutdown call of
// the resolver fixes, whichever caller ends up running the store's Shutdown.
package shutdownbound

import (
	"context"
	"time"
)

// Bound is the instant of the first Shutdown call and its deadline (zero when it had none).
type Bound struct {
	At       time.Time
	Deadline time.Time
}

// Remaining is how long the store has left at now when the first call had no deadline: the grace counted from the
// first call, never negative.
func (b Bound) Remaining(now time.Time, grace time.Duration) time.Duration {
	return max(b.At.Add(grace).Sub(now), 0)
}

// Context is the context of the Shutdown of the store: it does not end when the context of a caller does (another
// caller may wait for the result). It ends grace after the deadline of the first Shutdown call, or grace after that
// call when it had no deadline, so a store that stops only on cancellation does not stay pending for ever.
func (b Bound) Context(ctx context.Context, now time.Time, grace time.Duration) (context.Context, context.CancelFunc) {
	base := context.WithoutCancel(ctx)

	if b.Deadline.IsZero() {
		return context.WithTimeout(base, b.Remaining(now, grace))
	}

	return context.WithDeadline(base, b.Deadline.Add(grace))
}
