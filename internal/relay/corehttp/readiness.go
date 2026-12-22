package corehttp

import (
	"net/http"
	"sync/atomic"

	"github.com/blackbirdworks/semaphore/internal/relay/model"
	"github.com/blackbirdworks/semaphore/internal/relay/relaycore"
	"github.com/blackbirdworks/semaphore/internal/relay/segmentstore"
)

// The reasons of a 503 of /readyz and /startupz. The list is closed ([Reasons]).
const (
	// ReasonStarting: the bootstrap snapshot is not applied yet.
	ReasonStarting = "starting"
	// ReasonWaitingForFlagSets: the bootstrap snapshot is applied and the first pull is not complete: a source has not
	// reported once yet (loaded or failed), and the start bound has not passed (nor is there a verified copy in the
	// cache directory). The flag sets that are loaded are served meanwhile.
	ReasonWaitingForFlagSets = "waiting-for-flag-sets"
	// ReasonFlagSourceUnread: the first pull is not complete and a flag source has failed its first read (access denied,
	// unreachable, no such bucket). The relay is not ready until every source has been read once; the cause is in the log
	// and in /info.
	ReasonFlagSourceUnread = "flag-source-unread"
	// ReasonWaitingForSegmentStores: a generation is applied, and a segment store that it needs has no outcome of its
	// first dial yet (connected or failed). The wait ends at the latest at the dial bound of the connection.
	ReasonWaitingForSegmentStores = "waiting-for-segment-stores"
	// ReasonWaitingForSnapshotSegments: server.inProcessEvaluation is on, and a snapshot segment that a flag of a served
	// flag set needs inlined has not completed its first pull, or the flag sets are not built with its members yet. The
	// wait ends at the latest at the start timeout, and not for a segment whose store failed its first dial.
	ReasonWaitingForSnapshotSegments = "waiting-for-snapshot-segments"
	// ReasonWaitingForConnections: a connection that says startup: wait has not finished its start-up check.
	ReasonWaitingForConnections = "waiting-for-connections"
	// ReasonShuttingDown: the relay stops.
	ReasonShuttingDown = "shutting-down"
)

// The states of the body of a 200 of /readyz. The list is closed ([ReadyStates]).
const (
	// ReadyEmpty: ready with zero flag sets.
	ReadyEmpty = "empty"
	// ReadyServing: every flag set and every object is fine.
	ReadyServing = "serving"
	// ReadyDegraded: a flag set, an object, an invalid flag set file or a source is not fine (a source that failed after
	// it was read once); the relay still serves.
	ReadyDegraded = "degraded"
)

// StatusSource is what the readiness needs of a core: *relaycore.Core implements it.
type StatusSource interface {
	Status() relaycore.Status
	// WorkStats is what the metrics need besides the status. A source that has none embeds [NoWork]: the series are
	// zero.
	WorkStats() relaycore.WorkStats
}

// NoWork is the default of the method WorkStats of [StatusSource]: a source that counts no work embeds it.
type NoWork struct{}

// Readiness is the readiness state machine of a core. It follows the uptime rules: the relay is not ready until
// the bootstrap snapshot is applied, the first pull is complete (every source reported once, loaded or failed, or the
// start bound passed, or the verified copy of the cache directory was restored), the generation of the first pull is
// applied, and every segment store that the served generation needs has had the outcome of its first dial (connected
// or failed, so a store that is down does not keep the relay out of rotation); from then on it stays ready whatever the
// flag sources do, until [Readiness.BeginShutdown] or [relaycore.Core.Shutdown].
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

// Reasons are the closed reasons of a 503.
func Reasons() []string {
	return []string{
		ReasonStarting,
		ReasonWaitingForFlagSets,
		ReasonFlagSourceUnread,
		ReasonWaitingForSegmentStores,
		ReasonWaitingForSnapshotSegments,
		ReasonWaitingForConnections,
		ReasonShuttingDown,
	}
}

// ReadyStates are the closed states of a 200 of /readyz.
func ReadyStates() []string { return []string{ReadyEmpty, ReadyServing, ReadyDegraded} }

// WorkStats returns zero work.
func (NoWork) WorkStats() relaycore.WorkStats { return relaycore.WorkStats{} }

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

	if pulled(&status) && !r.everReady.Load() {
		if reason := r.firstPullWait(&status); reason != "" {
			return http.StatusServiceUnavailable, notReady(reason)
		}

		r.everReady.Store(true)
	}

	switch {
	case r.everReady.Load():
		return http.StatusOK, model.ReadyResponse{Ready: true, State: r.state(&status), Reason: ""}
	case r.started.Load():
		return http.StatusServiceUnavailable, notReady(waitingReason(&status))
	}

	return http.StatusServiceUnavailable, notReady(ReasonStarting)
}

// Live answers /livez: 200 while the process serves, 503 while a connection that says startup: wait has not passed its
// start-up check (the start fails when it does not pass inside startTimeout).
func (r *Readiness) Live() (int, model.LiveResponse) {
	status := r.src.Status()
	if status.StartWaiting {
		return http.StatusServiceUnavailable, model.LiveResponse{Live: false, Reason: ReasonWaitingForConnections}
	}

	return http.StatusOK, model.LiveResponse{Live: true, Reason: ""}
}

// Started answers /startupz: 200 once the bootstrap snapshot is applied, and from then on; 503 waiting-for-connections
// while a connection that says startup: wait has not passed its start-up check (the start is not complete).
func (r *Readiness) Started() (int, model.ReadyResponse) {
	status := r.src.Status()
	if status.StartWaiting {
		return http.StatusServiceUnavailable, notReady(ReasonWaitingForConnections)
	}

	if status.Bootstrapped || status.Source.Runtime != nil && status.Source.Runtime.Snapshot > 0 {
		r.started.Store(true)
	}

	if r.started.Load() {
		return http.StatusOK, model.ReadyResponse{Ready: true, State: "", Reason: ""}
	}

	return http.StatusServiceUnavailable, notReady(ReasonStarting)
}

// firstPullWait is the reason that holds a relay whose first pull is complete out of rotation, empty when none does.
func (r *Readiness) firstPullWait(status *relaycore.Status) string {
	// the start deadline ends the wait for the stores too: a store whose first dial began after it (its generation was
	// built late) goes on dialling in the background under its connect timeout, and its problem is in /info
	if !r.noStoreWait && !status.FlagSources.Data.StartTimedOut && awaitingFirstDial(status.Segments.Stores) {
		return ReasonWaitingForSegmentStores
	}

	if status.Segments.AwaitedSnapshots > 0 {
		return ReasonWaitingForSnapshotSegments
	}

	if status.StartWaiting {
		return ReasonWaitingForConnections
	}

	return ""
}

// waitingReason is the reason of a relay that started and has not finished its first pull: flag-source-unread when at
// least one source failed its first read (whatever the others do), else waiting-for-flag-sets (a source has not
// reported yet).
func waitingReason(status *relaycore.Status) string {
	if len(status.FlagSources.Data.Unread) > 0 {
		return ReasonFlagSourceUnread
	}

	return ReasonWaitingForFlagSets
}

// pulled reports whether the first pull is complete and the engine has decided everything that it produced (applied, or
// rejected: a generation that the engine refuses does not keep the relay out of rotation, the one before it is served).
// Serving is separate: a flag set that is loaded is served before this is true.
func pulled(status *relaycore.Status) bool {
	current, data := status.Source.Runtime, &status.FlagSources.Data
	if !data.Ready || current == nil || current.Generation == 0 {
		return false
	}

	return max(current.Generation, status.Source.Round.Generation) >= data.Generation
}

func (r *Readiness) state(status *relaycore.Status) string {
	current := status.Source.Runtime
	sum := r.sums.of(current)

	switch {
	case len(status.FlagSources.Data.Incomplete) > 0 ||
		status.FlagSources.Data.InvalidCount > 0 ||
		len(status.FlagSources.Data.Invalid) > 0:
		return ReadyDegraded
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
	return model.ReadyResponse{Ready: false, State: "", Reason: reason}
}
