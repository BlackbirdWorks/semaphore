package corehttp

import (
	"net/http"
	"sync/atomic"

	"github.com/blackbirdworks/semaphore/cmd/relayproxy/model"
	"github.com/blackbirdworks/semaphore/cmd/relayproxy/relaycore"
	"github.com/blackbirdworks/semaphore/cmd/relayproxy/segmentstore"
)

// The reasons of a 503 of /readyz and /startupz. The list is closed ([Reasons]).
const (
	// ReasonStarting: the bootstrap snapshot is not applied yet.
	ReasonStarting = "starting"
	// ReasonWaitingForFlagSets: the bootstrap snapshot is applied and the first pass over the flag set files has not
	// ended yet (nor a verified copy in the cache directory).
	ReasonWaitingForFlagSets = "waiting-for-flag-sets"
	// ReasonWaitingForSegmentStores: a generation is applied, and a segment store that it needs has no outcome of its
	// first dial yet (connected or failed). The wait ends at the latest at the dial bound of the connection.
	ReasonWaitingForSegmentStores = "waiting-for-segment-stores"
	// ReasonShuttingDown: the relay stops.
	ReasonShuttingDown = "shutting-down"
)

// The states of the body of a 200 of /readyz. The list is closed ([ReadyStates]).
const (
	// ReadyEmpty: ready with zero flag sets.
	ReadyEmpty = "empty"
	// ReadyServing: every flag set and every object is fine.
	ReadyServing = "serving"
	// ReadyDegraded: a flag set or an object is not fine; the relay still serves.
	ReadyDegraded = "degraded"
)

// Reasons are the closed reasons of a 503.
func Reasons() []string {
	return []string{ReasonStarting, ReasonWaitingForFlagSets, ReasonWaitingForSegmentStores, ReasonShuttingDown}
}

// ReadyStates are the closed states of a 200 of /readyz.
func ReadyStates() []string { return []string{ReadyEmpty, ReadyServing, ReadyDegraded} }

// StatusSource is what the readiness needs of a core: *relaycore.Core implements it.
type StatusSource interface {
	Status() relaycore.Status
	// WorkStats is what the metrics need besides the status. A source that has none embeds [NoWork]: the series are
	// zero.
	WorkStats() relaycore.WorkStats
}

// NoWork is the default of the method WorkStats of [StatusSource]: a source that counts no work embeds it.
type NoWork struct{}

// WorkStats returns zero work.
func (NoWork) WorkStats() relaycore.WorkStats { return relaycore.WorkStats{} }

// Readiness is the readiness state machine of a core. It follows the uptime rules: the relay is not ready until
// the bootstrap snapshot and a first manifest (or the verified copy of the cache directory) are applied and every
// segment store that the served generation needs has had the outcome of its first dial (connected or failed, so a
// store that is down does not keep the relay out of rotation); from then on it stays ready whatever the
// control plane does, until [Readiness.BeginShutdown] or [relaycore.Core.Shutdown].
// Degraded and stale content never makes it unready. It owns no goroutine and reads the status on demand.
type Readiness struct {
	src       StatusSource
	sums      *summaries
	shutting  atomic.Bool
	started   atomic.Bool
	everReady atomic.Bool
	// noStoreWait turns the wait for the segment stores off (segments.waitForStores: false).
	noStoreWait bool
}

// ReadinessOption changes how [NewReadiness] builds the readiness.
type ReadinessOption func(*Readiness)

// WaitForSegmentStores sets whether /readyz waits for the first dial outcome of the segment stores in use (the default
// is true: segments.waitForStores). False makes the relay ready as soon as a generation is applied.
func WaitForSegmentStores(wait bool) ReadinessOption {
	return func(r *Readiness) { r.noStoreWait = !wait }
}

// NewReadiness returns the readiness of a core.
func NewReadiness(src StatusSource, opts ...ReadinessOption) *Readiness {
	r := &Readiness{src: src, sums: &summaries{}}

	for _, opt := range opts {
		opt(r)
	}

	return r
}

// BeginShutdown makes /readyz answer 503 shutting-down. Call it first on SIGTERM, before the listeners close.
func (r *Readiness) BeginShutdown() { r.shutting.Store(true) }

// Ready answers /readyz.
func (r *Readiness) Ready() (int, model.ReadyResponse) {
	status := r.src.Status()
	if r.shutting.Load() || status.ShuttingDown {
		return http.StatusServiceUnavailable, notReady(ReasonShuttingDown)
	}

	current := status.Source.Runtime
	if status.Bootstrapped || current != nil && current.Snapshot > 0 {
		r.started.Store(true)
	}

	if current != nil && current.Generation > 0 && !r.everReady.Load() {
		if !r.noStoreWait && awaitingFirstDial(status.Segments.Stores) {
			return http.StatusServiceUnavailable, notReady(ReasonWaitingForSegmentStores)
		}

		r.everReady.Store(true)
	}

	switch {
	case r.everReady.Load():
		return http.StatusOK, model.ReadyResponse{Ready: true, State: r.state(&status), Reason: "", Waiting: nil}
	case r.started.Load():
		res := notReady(ReasonWaitingForFlagSets)
		res.Waiting = status.FlagSources.Data.Waiting

		return http.StatusServiceUnavailable, res
	}

	return http.StatusServiceUnavailable, notReady(ReasonStarting)
}

// Started answers /startupz: 200 once the bootstrap snapshot is applied, and from then on.
func (r *Readiness) Started() (int, model.ReadyResponse) {
	status := r.src.Status()
	if status.Bootstrapped || status.Source.Runtime != nil && status.Source.Runtime.Snapshot > 0 {
		r.started.Store(true)
	}

	if r.started.Load() {
		return http.StatusOK, model.ReadyResponse{Ready: true, State: "", Reason: "", Waiting: nil}
	}

	return http.StatusServiceUnavailable, notReady(ReasonStarting)
}

func (r *Readiness) state(status *relaycore.Status) string {
	current := status.Source.Runtime
	sum := r.sums.of(current)

	switch {
	case current == nil || len(current.FlagSets) == 0:
		return ReadyEmpty
	case len(sum.badSets) > 0 || len(sum.badObject) > 0:
		return ReadyDegraded
	}

	return ReadyServing
}

// awaitingFirstDial reports whether a store that is needed has no first dial outcome yet.
func awaitingFirstDial(stores []segmentstore.ConnectionState) bool {
	for i := range stores {
		if stores[i].FirstDialPending {
			return true
		}
	}

	return false
}

func notReady(reason string) model.ReadyResponse {
	return model.ReadyResponse{Ready: false, State: "", Reason: reason, Waiting: nil}
}
