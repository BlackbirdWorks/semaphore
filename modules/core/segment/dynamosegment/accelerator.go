package dynamosegment

import (
	"context"
	"log/slog"
	"sync"
	"time"

	"github.com/blackbirdworks/semaphore/modules/core/clock"
	"github.com/blackbirdworks/semaphore/modules/core/segment"
	"github.com/blackbirdworks/semaphore/pkgs/logctx"
)

// Accelerator keeps what the requests to the DAX client did: how many were sent, how many failed and how, how many
// lookups skipped DAX, and the state with its last failure. One Accelerator belongs to a connection, so its counts
// outlive the providers of the generations that use it (see [Options.AcceleratorStats]). It is safe for concurrent
// use; the zero value is not ready: use [NewAccelerator].
type Accelerator struct {
	failedAt time.Time
	failures map[Class]uint64
	state    string
	requests uint64
	bypassed uint64
	last     Class
	current  Class
	mu       sync.Mutex
	ready    bool
}

// NewAccelerator returns an Accelerator in the idle state.
func NewAccelerator() *Accelerator {
	return &Accelerator{state: segment.AcceleratorIdle, failures: make(map[Class]uint64)}
}

// Status returns a snapshot, for a connection that has a DAX client.
func (a *Accelerator) Status() segment.AcceleratorStatus {
	a.mu.Lock()
	defer a.mu.Unlock()

	out := segment.AcceleratorStatus{
		Configured: true, State: a.state, Requests: a.requests, Bypassed: a.bypassed, FailedAt: a.failedAt,
	}

	if a.last != ClassNone {
		out.LastFailure = a.last.String()
	}

	if len(a.failures) > 0 {
		out.Failures = make(map[string]uint64, len(a.failures))
		for class, n := range a.failures {
			out.Failures[class.String()] = n
		}
	}

	return out
}

// bypass counts lookups that read the table although DAX is configured.
func (a *Accelerator) bypass(lookups int) {
	if lookups <= 0 {
		return
	}

	a.mu.Lock()
	a.bypassed += uint64(lookups)
	a.mu.Unlock()
}

// record counts the requests of one call to DAX and its outcome. A call that the caller left is no outcome of the
// cluster. A change of state (or of the class while failing) writes one line to the logger of ctx, never one per
// lookup.
func (a *Accelerator) record(ctx context.Context, requests int, failure Class) {
	a.mu.Lock()
	a.requests += uint64(max(requests, 0)) // a request that completed counts, whoever left after it

	if failure == ClassCanceled {
		a.mu.Unlock()

		return
	}

	previous, before := a.state, a.last
	failing := previous == segment.AcceleratorFailing

	a.current = failure

	if failure == ClassNone {
		a.state = segment.AcceleratorOK
		a.ready = true
	} else {
		a.state = segment.AcceleratorFailing
		a.last = failure
		a.failedAt = clock.Now().UTC()
		a.failures[failure]++
	}

	a.mu.Unlock()

	switch {
	case failure != ClassNone && (!failing || before != failure):
		logctx.From(ctx).LogAttrs(ctx, slog.LevelWarn, "DAX requests are failing: the lookups sent to DAX are unknown",
			slog.String("class", failure.String()))
	case failure == ClassNone && failing:
		logctx.From(ctx).LogAttrs(ctx, slog.LevelInfo, "DAX requests work again")
	}
}

// outcome is the class of the last request and whether one ever succeeded.
func (a *Accelerator) outcome() (Class, bool) {
	a.mu.Lock()
	defer a.mu.Unlock()

	return a.current, a.ready
}
