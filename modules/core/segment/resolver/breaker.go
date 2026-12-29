package resolver

import (
	"context"
	"sync/atomic"

	"github.com/blackbirdworks/semaphore/modules/core/segment/resolver/internal/breaker"
)

const (
	// BreakerClosed lets every call through.
	BreakerClosed = breaker.Closed
	// BreakerOpen answers Unknown at once, without a call to the store.
	BreakerOpen = breaker.Open
	// BreakerHalfOpen lets one probe call through; its result closes or reopens the breaker.
	BreakerHalfOpen = breaker.HalfOpen
)

// BreakerState is the state of the circuit breaker of a segment.
type BreakerState = breaker.State

type refusalKey struct{}

// BreakerRefusal is why a breaker refused the lookups of a call, for the trace span of the call.
type BreakerRefusal struct {
	// State is open, or half open while the probe is out.
	State BreakerState
	// Failures is the number of consecutive failed calls, failed probes counted.
	Failures int
	// TimedOut is true when the last failed call ran out of time, false when the store answered with an error.
	TimedOut bool
}

// Cause is "timeout" or "store": what the last failed call met.
func (r BreakerRefusal) Cause() string { return causeName(r.TimedOut) }

// RefusalNote takes the first refusal of a breaker of the calls whose context carries it ([WithRefusalNote]).
type RefusalNote struct {
	first atomic.Pointer[BreakerRefusal]
}

// WithRefusalNote returns a context whose calls to a resolver note a refusal of a breaker in note.
func WithRefusalNote(ctx context.Context, note *RefusalNote) context.Context {
	return context.WithValue(ctx, refusalKey{}, note)
}

// Refusal returns the noted refusal, and false when no breaker refused.
func (n *RefusalNote) Refusal() (BreakerRefusal, bool) {
	refusal := n.first.Load()
	if refusal == nil {
		return BreakerRefusal{}, false
	}

	return *refusal, true
}

func noteRefusal(ctx context.Context, brk *breaker.Breaker) {
	note, ok := ctx.Value(refusalKey{}).(*RefusalNote)
	if !ok {
		return
	}

	state, cause := brk.Why()
	note.first.CompareAndSwap(nil, &BreakerRefusal{State: state, Failures: cause.Failures, TimedOut: cause.TimedOut})
}

func causeName(timedOut bool) string {
	if timedOut {
		return "timeout"
	}

	return "store"
}
