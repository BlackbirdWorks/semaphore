package storekit

import (
	"fmt"
	"sync"
	"time"

	"github.com/blackbirdworks/semaphore/internal/relay/flagsource/objectstore"
)

// Hold is the wait that a server asked one connection for (Retry-After): until its end the store of the connection
// sends nothing. It is kept as a deadline that each request compares with the clock. The zero value holds nothing; it
// is safe for concurrent use. The times given are elapsed time of the store, the same clock for every call.
type Hold struct {
	until time.Time
	mu    sync.Mutex
}

// Extend keeps the wait asked by an answer that arrived at arrived. A later end extends the hold, an earlier one never
// shortens it, and a wait that is not positive changes nothing. It returns what is left of the hold in force.
func (h *Hold) Extend(arrived time.Time, wait time.Duration) time.Duration {
	h.mu.Lock()
	defer h.mu.Unlock()

	if until := arrived.Add(wait); wait > 0 && until.After(h.until) {
		h.until = until
	}

	return h.left(arrived)
}

// Refuse is the answer of a request that the hold stops at at, nil when nothing is held: a retryable throttling
// [*objectstore.FetchError] with the time that is left and Held set. Its text is cause and the date at which the hold
// ends, counted from the wall date now.
func (h *Hold) Refuse(at, now time.Time, cause error) error {
	h.mu.Lock()
	left := h.left(at)
	h.mu.Unlock()

	if left == 0 {
		return nil
	}

	return &objectstore.FetchError{
		Err:       fmt.Errorf("%w: no request before %s", cause, now.Add(left).UTC().Format(time.RFC3339)),
		Reason:    objectstore.ReasonError,
		Retryable: true, Throttled: true, Held: true,
		RetryAfter: left,
	}
}

// left is what is left of the hold at at; the caller holds the lock.
func (h *Hold) left(at time.Time) time.Duration {
	if h.until.IsZero() {
		return 0
	}

	return max(h.until.Sub(at), 0)
}
