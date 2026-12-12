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
	// since is when the client was first found still being built, zero when it is not waiting.
	since    time.Time
	failures map[Class]uint64
	// reported are the failure classes that were written to the log since the last recovery.
	reported map[Class]struct{}
	state    string
	requests uint64
	bypassed uint64
	last     Class
	current  Class
	mu       sync.Mutex
	ready    bool
	// touched is true when a request went through the client since the last check: it keeps the state fresh.
	touched bool
}

// NewAccelerator returns an Accelerator in the idle state.
func NewAccelerator() *Accelerator {
	return &Accelerator{
		state:    segment.AcceleratorIdle,
		failures: make(map[Class]uint64),
		reported: make(map[Class]struct{}),
	}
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
// cluster. A call that ended while the client was still being built is no failure either: the state is "connecting"
// until the first answer, and becomes a failure only after [AcceleratorConnectBound] (class timeout). The log has at
// most one WARN line for each failure class since the last recovery, and one INFO line at the recovery, never one for
// each lookup.
func (a *Accelerator) record(ctx context.Context, now time.Time, requests int, failure Class, cause Cause) {
	a.mu.Lock()

	// a caller that left is no outcome of the cluster, whatever the call was waiting for
	if failure == ClassCanceled {
		if cause != CauseNotReady {
			a.requests += uint64(max(requests, 0)) // a request that completed counts, whoever left after it
		}

		a.mu.Unlock()

		return
	}

	if cause == CauseNotReady && failure != ClassNone {
		requests = 0 // nothing was sent: the client is not built

		if a.stillBuilding(now) {
			a.mu.Unlock()

			return
		}

		failure = ClassTimeout // a client that is not built after the bound: the cluster does not answer in time
	}

	a.requests += uint64(max(requests, 0)) // a request that completed counts, whoever left after it
	a.touched = true

	failing := a.state == segment.AcceleratorFailing
	_, told := a.reported[failure]

	a.current = failure

	if failure == ClassNone {
		a.state = segment.AcceleratorOK
		a.ready = true
		a.since = time.Time{}
		clear(a.reported)
	} else {
		a.state = segment.AcceleratorFailing
		a.last = failure
		a.failedAt = clock.Now().UTC()
		a.failures[failure]++
		a.reported[failure] = struct{}{}
	}

	a.mu.Unlock()

	switch {
	case failure != ClassNone && !told:
		logctx.From(ctx).LogAttrs(ctx, slog.LevelWarn, "DAX requests are failing: the lookups sent to DAX are unknown",
			slog.String("class", failure.String()), slog.String("cause", string(cause)))
	case failure == ClassNone && failing:
		logctx.From(ctx).LogAttrs(ctx, slog.LevelInfo, "DAX requests work again")
	}
}

// stillBuilding tells whether a call that found the client not built is within the bound; the caller holds the lock.
func (a *Accelerator) stillBuilding(now time.Time) bool {
	if a.since.IsZero() {
		a.since = now
	}

	if now.Sub(a.since) >= AcceleratorConnectBound {
		return false
	}

	if a.state == segment.AcceleratorIdle {
		a.state = segment.AcceleratorConnecting
	}

	return true
}

// needsCheck tells whether the relay must send a check: the state is not ok, or it is ok and no request went through
// the client since the last check. A request that did is a fresher check than the relay could send: it is counted as
// seen, and the next call says true again unless another request comes.
func (a *Accelerator) needsCheck() bool {
	a.mu.Lock()
	defer a.mu.Unlock()

	if a.state == segment.AcceleratorOK && a.touched {
		a.touched = false

		return false
	}

	return true
}

// untouch forgets the requests so far: the check that was just sent is no proof that traffic flows.
func (a *Accelerator) untouch() {
	a.mu.Lock()
	a.touched = false
	a.mu.Unlock()
}

// outcome is the class of the last request and whether one ever succeeded.
func (a *Accelerator) outcome() (Class, bool) {
	a.mu.Lock()
	defer a.mu.Unlock()

	return a.current, a.ready
}
