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
	// Failures is the number of consecutive failed calls, failed probes counted.
	Failures int
	// State is open, or half open while the probe is out.
	State BreakerState
	// TimedOut is true when the last failed call ran out of time, false when the store answered with an error.
	TimedOut bool
}

// RefusalNote takes the first refusal of a breaker of the calls whose context carries it ([WithRefusalNote]).
type RefusalNote struct {
	first atomic.Pointer[BreakerRefusal]
	// connection is the name of the connection whose cap refused lookups of the calls, nil when none did
	connection atomic.Pointer[string]
	// limit is that cap
	limit atomic.Int64
}

// Limit returns the connection and the cap of the first [Gate] that refused lookups, and false when none did.
func (n *RefusalNote) Limit() (string, int, bool) {
	connection := n.connection.Load()
	if connection == nil {
		return "", 0, false
	}

	return *connection, int(n.limit.Load()), true
}

// Cause is "timeout" or "store": what the last failed call met.
func (r BreakerRefusal) Cause() string { return causeName(r.TimedOut) }

// WithRefusalNote returns a context whose calls to a resolver note a refusal of a breaker in note.
func WithRefusalNote(ctx context.Context, note *RefusalNote) context.Context {
	return context.WithValue(ctx, refusalKey{}, note)
}

func noteCapped(ctx context.Context, gate *Gate) {
	note, ok := ctx.Value(refusalKey{}).(*RefusalNote)
	if !ok {
		return
	}

	// the limit first: a reader that sees the name sees it
	note.limit.CompareAndSwap(0, int64(gate.limit))
	note.connection.CompareAndSwap(nil, &gate.connection)
}

// Refusal returns the noted refusal, and false when no breaker refused.
func (n *RefusalNote) Refusal() (BreakerRefusal, bool) {
	refusal := n.first.Load()
	if refusal == nil {
		return BreakerRefusal{}, false
	}

	return *refusal, true
}

func noteRefusal(ctx context.Context, refused breaker.Refusal) {
	note, ok := ctx.Value(refusalKey{}).(*RefusalNote)
	if !ok {
		return
	}

	note.first.CompareAndSwap(nil, &BreakerRefusal{
		State: refused.State, Failures: refused.Cause.Failures, TimedOut: refused.Cause.TimedOut,
	})
}

func causeName(timedOut bool) string {
	if timedOut {
		return "timeout"
	}

	return "store"
}
