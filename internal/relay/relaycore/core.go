package relaycore

import (
	"context"
	"fmt"
	"log/slog"
	"maps"
	"net"
	"net/http"
	"slices"
	"sync"
	"sync/atomic"
	"time"

	"github.com/prometheus/client_golang/prometheus"

	"github.com/blackbirdworks/semaphore/internal/cachestate"
	"github.com/blackbirdworks/semaphore/internal/connection"
	"github.com/blackbirdworks/semaphore/internal/eventaccel"
	"github.com/blackbirdworks/semaphore/internal/relay/adaptermetric"
	"github.com/blackbirdworks/semaphore/internal/relay/bootstrap"
	"github.com/blackbirdworks/semaphore/internal/relay/events"
	"github.com/blackbirdworks/semaphore/internal/relay/flagdata"
	"github.com/blackbirdworks/semaphore/internal/relay/flagruntime"
	"github.com/blackbirdworks/semaphore/internal/relay/flagsource"
	"github.com/blackbirdworks/semaphore/internal/relay/flagsource/objectstore"
	"github.com/blackbirdworks/semaphore/internal/relay/flagsource/objectstore/configmapstore"
	"github.com/blackbirdworks/semaphore/internal/relay/flagsource/objectstore/mongostore"
	"github.com/blackbirdworks/semaphore/internal/relay/flagsource/objectstore/ratelimit"
	"github.com/blackbirdworks/semaphore/internal/relay/flagsource/polling"
	"github.com/blackbirdworks/semaphore/internal/relay/metric"
	"github.com/blackbirdworks/semaphore/internal/relay/relaycore/internal/reloadstats"
	"github.com/blackbirdworks/semaphore/internal/relay/relaycore/internal/statewriter"
	"github.com/blackbirdworks/semaphore/internal/relay/segmentobs"
	"github.com/blackbirdworks/semaphore/internal/relay/segmentruntime"
	"github.com/blackbirdworks/semaphore/internal/relay/segmentstore"
	"github.com/blackbirdworks/semaphore/internal/relay/service/usage"
	"github.com/blackbirdworks/semaphore/internal/statedir"
	"github.com/blackbirdworks/semaphore/modules/core/flagdef"
	"github.com/blackbirdworks/semaphore/pkgs/connectcheck"
	"github.com/blackbirdworks/semaphore/pkgs/poller"
	"github.com/blackbirdworks/semaphore/pkgs/tracing"
)

// Deps are the injected dependencies of a [Core]. Every field is optional.
type Deps struct {
	Tracing            tracing.Providers
	Hooks              flagruntime.Hooks
	StateFS            statedir.FS
	Registerer         prometheus.Registerer
	Scheduler          polling.Scheduler
	HTTPTransport      http.RoundTripper
	ScheduleWait       poller.Waiter
	Jitter             func() float64
	NewManager         events.NewManagerFunc
	Now                func() time.Time
	Logger             *slog.Logger
	UsageTicks         <-chan time.Time
	Broadcast          func(flagruntime.Change)
	TunePolling        func(*polling.Config)
	MongoDialer        func(ctx context.Context, network, address string) (net.Conn, error)
	TuneAccelerator    func(*eventaccel.Config)
	SegmentWait        segmentruntime.Wait
	Secrets            bootstrap.LoadOptions
	Connection         []connection.Option
	SegmentKinds       []segmentstore.Kind
	NoConnectionChecks bool
}

// Status is the status of a core: the joined status of the change source, the flag data and the engine, the one of the
// exporters and notifiers, and the cache directory. It holds no API key and no secret.
type Status struct {
	// Accelerator is the status of the event accelerator; nil when it is not configured.
	Accelerator *eventaccel.Status `json:"eventAccelerator,omitzero"`
	// CacheDirDisabled is the reason there is no cache directory although one was asked for; empty otherwise.
	CacheDirDisabled string `json:"cacheDirDisabled,omitempty"`
	// KubernetesWatches are the watches of the kubernetesConfigMap connections, in name order.
	KubernetesWatches []KubernetesWatchStatus `json:"kubernetesWatches,omitempty"`
	// MongoDBWatches are the watches of the mongodb connections, in name order.
	MongoDBWatches []MongoDBWatchStatus `json:"mongodbWatches,omitempty"`
	// Incremental are the connections whose store reads only what changed, in name order.
	Incremental []IncrementalStatus `json:"incremental,omitempty"`
	// RequestLimits are the connections that have maxRequestsPerSecond, by name, with the requests each refused.
	RequestLimits []RequestLimitStatus `json:"requestLimits,omitempty"`
	// Reloads counts the rounds of the engine by outcome since the core was built.
	Reloads ReloadStats `json:"reloads"`
	// Source is the status of the engine and the running runtime.
	Source SourceStatus `json:"source"`
	// FlagSources is the status of the change source and of the flag data it feeds.
	FlagSources FlagSourcesStatus `json:"flagSources"`
	// Events is the status of the exporters and notifiers.
	Events events.Status `json:"events"`
	// Segments is the state of the dynamic segments: the stores, the served segments of each flag set, the counters.
	Segments SegmentsStatus `json:"segments"`
	// ShuttingDown is true from the first call of [Core.Shutdown].
	ShuttingDown bool `json:"shuttingDown"`
	// Bootstrapped is true once the first round that carried the bootstrap file ended, whatever its outcome. It is a
	// fact of the engine, not inferred from the snapshot: a file equal to the empty runtime swaps nothing.
	Bootstrapped bool `json:"bootstrapped"`
}

// SourceStatus is the status of the engine and of the runtime that serves now.
type SourceStatus struct {
	// Round is the result of the last round of the engine, applied, ignored or rejected.
	Round flagruntime.RoundResult `json:"round"`
	// Runtime is the status tree of the runtime that serves now.
	Runtime *flagruntime.Status `json:"runtime"`
	// State is the state of the cache directory.
	State cachestate.StateStatus `json:"state"`
	// LastGeneration is the generation of the last content that was handed to the engine.
	LastGeneration uint64 `json:"lastGeneration"`
}

// ReloadStats counts the rounds of the engine (the bootstrap round, every generation and every reload of
// the file) by outcome, and keeps the last ones.
type ReloadStats = reloadstats.Stats

// StateWriterStats is the work of the writer of the cache directory: the snapshots that wait for the engine and the
// objects visited to find the content the runtime holds.
type StateWriterStats = statewriter.Stats

// RoundSummary is one round of the engine, without its free text: the outcome and the stable code, the generation
// the round was about, and when it ended.
type RoundSummary = reloadstats.RoundSummary

// The reasons of semaphore_flag_rejected_total: a flag that failed validation either keeps the definition it had
// (last known good) or, with none to fall back on, is dropped. They are the whole set; the flag set is no label.
const (
	RejectedKept    = reloadstats.RejectedKept
	RejectedDropped = reloadstats.RejectedDropped
)

type phase uint8

const (
	phaseNew phase = iota
	phaseRunning
	phaseClosed
)

// Core is the assembled relay core.
type Core struct {
	tracing          tracing.Providers
	startDeadline    time.Time
	hooks            cachestate.Hooks
	src              flagsource.Source
	registry         prometheus.Registerer
	shutdownErr      error
	collector        prometheus.Collector
	startErr         error
	log              *slog.Logger
	writer           *statewriter.Writer
	engine           *flagruntime.Engine
	eval             *flagruntime.Evaluator
	released         chan struct{}
	poll             *polling.Source
	data             *flagdata.Consumer
	feed             chan flagsource.Event
	factory          *connection.Factory
	finished         chan struct{}
	accel            *eventaccel.Accelerator
	events           *events.Runtime
	usage            *usage.Ledger
	state            *statedir.Store
	watched          map[string]*configmapstore.Store
	configMaps       map[string]*configmapstore.Store
	mongos           map[string]*mongostore.Store
	mongoWatched     map[string]*mongostore.Store
	incremental      map[string]incrementalStore
	limits           map[string]*ratelimit.Store
	segObs           *segmentobs.Observers
	segs             *segmentstore.Connections
	svc              *flagdef.Service
	scheduleWait     poller.Waiter
	now              func() time.Time
	holder           *flagruntime.Holder
	segWait          segmentruntime.Wait
	jitter           func() float64
	segJitter        func(time.Duration) time.Duration
	flagMetrics      *metric.FlagSource
	accelMetrics     *adaptermetric.EventAccelerator
	s3Metrics        *adaptermetric.S3Requests
	runDone          chan struct{}
	cancel           context.CancelFunc
	checkMetric      *adaptermetric.ConnectionChecks
	unusedDAX        unusedTracker
	stateDisabled    string
	unknownFields    unknownTracker
	ready            readyTracker
	unresolved       unresolvedTracker
	connChecks       []connectcheck.Target
	stores           []objectstore.ObjectStore
	reloads          reloadstats.Counter
	refreshing       atomic.Int64
	releaseOnce      sync.Once
	mu               sync.Mutex
	shutdownStarted  atomic.Bool
	noChecks         bool
	phase            phase
	segObsRegistered bool
}

// Holder returns the holder of the current runtime: handlers load the runtime from it for every request.
func (c *Core) Holder() *flagruntime.Holder { return c.holder }

// Evaluator returns the evaluator of the flag sets. The events of the flags that track them reach the exporters.
func (c *Core) Evaluator() *flagruntime.Evaluator { return c.eval }

// Usage returns the ledger of the per-flag usage counters, which the HTTP layer counts the answers on. It counts only
// while an exporter of event type usage is configured.
func (c *Core) Usage() *usage.Ledger { return c.usage }

// UsageReaders gives the readers of the stores that the exporters write usage to, for the usage endpoints of the admin
// API. The readers follow the reloads of the exporters.
func (c *Core) UsageReaders() *events.Runtime { return c.events }

// DrainEvents stops taking events and flushes the exporters, each within its own drain deadline and all within
// ctx; the relay calls it once the servers stopped, so that the events of the last requests are in. The rest of the
// core goes on until [Core.Shutdown]. The notifiers drain in the same window and take no change after it. The report
// says what was cut and what stays unconfirmed.
func (c *Core) DrainEvents(ctx context.Context) (events.ShutdownReport, error) {
	report, err := c.events.DrainEvents(ctx)
	if err != nil {
		return report, fmt.Errorf("core: %w", err)
	}

	return report, nil
}

// DrainWindow is the time [Core.DrainEvents] may take: the longest drain deadline of the exporters, or the drain
// timeout of the notifiers when that is longer.
func (c *Core) DrainWindow() time.Duration { return c.events.DrainWindow() }

// Collect hands an event to the exporters, the way the evaluator does for the events of the flags that track them.
// It reports whether the event was accepted. The event belongs to the exporters from the call: the caller must not
// change it afterwards.
func (c *Core) Collect(event events.Event) bool { return c.events.Collect(event) }

// DropNotPublic counts the events of a caller without a key that were refused: their flag is not a public one.
func (c *Core) DropNotPublic(count int) { c.events.DropNotPublic(count) }

// Status returns a snapshot of the status. It reads atomics and immutable values and never blocks.
func (c *Core) Status() Status {
	source := SourceStatus{
		Runtime: c.holder.Load().Status, Round: c.engine.Result(), LastGeneration: c.data.Status().Generation,
	}
	if c.hooks.StateStatus != nil {
		source.State = c.hooks.StateStatus()
	}

	return Status{
		FlagSources:   FlagSourcesStatus{Source: c.src.Stats(), Data: c.data.Status()},
		RequestLimits: c.requestLimits(), KubernetesWatches: c.kubernetesWatches(),
		MongoDBWatches:   c.mongoDBWatches(),
		Incremental:      c.incrementalStatus(),
		Accelerator:      c.acceleratorStatus(),
		CacheDirDisabled: c.stateDisabled, Events: c.events.Status(), Source: source,
		Reloads: c.reloads.Snapshot(), ShuttingDown: c.shutdownStarted.Load(),
		Bootstrapped: c.engine.Bootstrapped(), Segments: c.segmentsStatus(),
	}
}

// WorkStats reads the work the relay does besides serving, see [WorkStats]. Call it once for a scrape, not for a
// probe.
func (c *Core) WorkStats() WorkStats {
	var written StateWriterStats
	if c.writer != nil {
		written = c.writer.Stats()
	}

	return WorkStats{StateWriter: written, Evaluation: c.svc.Stats(), RefreshWaiting: c.refreshWaiting()}
}

// requestLimits reads the limits of the connections, in name order.
func (c *Core) requestLimits() []RequestLimitStatus {
	out := make([]RequestLimitStatus, 0, len(c.limits))

	for _, name := range slices.Sorted(maps.Keys(c.limits)) {
		limit := c.limits[name]
		out = append(out, RequestLimitStatus{
			Connection: name, MaxPerSecond: limit.PerSecond(), Refused: limit.Refused(),
		})
	}

	return out
}

// KubernetesWatchStatus is the watch of one kubernetesConfigMap connection.
type KubernetesWatchStatus struct {
	// Connection is the name of the connection.
	Connection string `json:"connection"`
	// Watch is the state of its watch; the state is [configmapstore.WatchOff] when the watch is turned off.
	Watch configmapstore.WatchStatus `json:"watch"`
	// InsecureTLS is true when its kubeconfig file turns the verification of the API server certificate off.
	InsecureTLS bool `json:"insecureTls"`
}

// kubernetesWatches reads the ConfigMap connections, in name order: their watch, or "off", and the TLS check.
func (c *Core) kubernetesWatches() []KubernetesWatchStatus {
	out := make([]KubernetesWatchStatus, 0, len(c.configMaps))

	for _, name := range slices.Sorted(maps.Keys(c.configMaps)) {
		// the store counts the reads it refused whether its watch runs or not
		one := KubernetesWatchStatus{
			Connection: name, Watch: c.configMaps[name].WatchStatus(), InsecureTLS: c.configMaps[name].InsecureTLS(),
		}

		if _, watched := c.watched[name]; !watched {
			one.Watch.State, one.Watch.Reason = configmapstore.WatchOff, ""
		}

		out = append(out, one)
	}

	return out
}

// readyTracker holds the flag sets that the log told as ready, and are served still.
type readyTracker struct {
	told map[string]struct{}
	mu   sync.Mutex
}

// unusedTracker holds the names of the connections that a warning was written for.
type unusedTracker struct {
	names map[string]struct{}
	mu    sync.Mutex
}

// unresolvedTracker holds the names that the last complete read told as unresolved.
type unresolvedTracker struct {
	last string
	mu   sync.Mutex
}
