package resolver

import (
	"github.com/blackbirdworks/semaphore/modules/core/segment/resolver/internal/breaker"
)

// BreakerState is the state of the circuit breaker of a segment.
type BreakerState = breaker.State

const (
	// BreakerClosed lets every call through.
	BreakerClosed = breaker.Closed
	// BreakerOpen answers Unknown at once, without a call to the store.
	BreakerOpen = breaker.Open
	// BreakerHalfOpen lets one probe call through; its result closes or reopens the breaker.
	BreakerHalfOpen = breaker.HalfOpen
)
