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

// The reasons of semaphore_flag_rejected_total: a flag that failed validation either keeps the definition it had
// (last known good) or, with none to fall back on, is dropped. They are the whole set; the flag set is no label.
const (
	RejectedKept    = reloadstats.RejectedKept
	RejectedDropped = reloadstats.RejectedDropped
)

const (
	phaseNew phase = iota
	phaseRunning
	phaseClosed
)

// Deps are the injected dependencies of a [Core]. Every field is optional.
type Deps struct {
	// Logger receives the logs of every part; nil discards them.
	Logger *slog.Logger
	// Registerer receives the collector of the events; nil registers nothing.
	Registerer prometheus.Registerer
	// Scheduler replaces the timer of the polling loop of the change source (tests drive the passes with it).
	Scheduler polling.Scheduler
	// SegmentWait replaces the timer of the watcher of the version keys of the dynamic segments; nil is a timer.
	SegmentWait segmentruntime.Wait
	// Jitter replaces the random source of the change source: it returns a value in [0, 1). Nil is
	// the random source of pkgs/jitter for the poll of the flag sources.
	Jitter func() float64
	// TunePolling changes the configuration of the change source after it was made from the bootstrap file.
	TunePolling func(*polling.Config)
	// StateFS is the file system of the cache directory; nil is the real one.
	StateFS statedir.FS
	// NewManager builds the exporter managers, see [events.RuntimeConfig.NewManager]; nil takes the default.
	NewManager events.NewManagerFunc
	// Now is the clock of the request limits of the connections, of the wait that an s3 store was asked for and of the
	// schedule ticks; nil is [clock.Mono] for the limits and the waits (elapsed time) and [clock.Now] for the dates.
	Now func() time.Time
	// Hostname is the name of the machine in the messages of the notifiers; empty tells none.
	Hostname string
	// Getenv reads the environment of the process for the OpenTelemetry switches; nil is the variables of the process.
	Getenv func(string) string
	// ScheduleWait is the timer of the loop that announces the scheduled steps that took effect; nil is
	// [poller.Wait]. A test drives the ticks with it.
	ScheduleWait poller.Waiter
	// UsageTicks ends a usage window at each value received instead of at the flush interval of the exporters of usage
	// records, see [events.RuntimeConfig.UsageTicks]; a test drives the windows with it.
	UsageTicks <-chan time.Time
	// Broadcast is called with every change of a flag set, see [events.RuntimeConfig.Broadcast].
	Broadcast func(flagruntime.Change)
	// Hooks are the hooks of the reconcile engine.
	Hooks flagruntime.Hooks
	// Secrets reads the secrets of the file (environment and files).
	Secrets bootstrap.LoadOptions
	// TuneAccelerator changes the configuration of the event accelerator after it was made from the bootstrap file (a
	// test replaces its timer and its jitter source).
	TuneAccelerator func(*eventaccel.Config)
	// Tracing are the OpenTelemetry providers that the clients of the core are built with (the AWS clients, the
	// segment stores, the poll passes and the event accelerator). The zero value is tracing off: nothing is
	// instrumented.
	Tracing tracing.Providers
	// Connection options for the factory (an HTTP client or round tripper, an observer).
	Connection []connection.Option
	// HTTPTransport is the transport under the requests of the http, github, gitlab, bitbucket, googleStorage,
	// azureBlobStorage and kubernetesConfigMap flag sources and of the webhook notifier and exporter. It is for tests
	// (they serve the calls from memory): no setting of the bootstrap file reaches it, and it replaces the transport of
	// each client with its TLS, proxy, dial and pool settings, so the operator settings of those connections do not apply
	// while it is set. The tracing wrapper stays around it. Nil, the production value, is the transport of each client,
	// as it was.
	HTTPTransport http.RoundTripper
	// MongoDialer opens connections for the mongodb flag source. It is for tests (they connect over an in-memory pipe
	// inside a synctest bubble). Nil, the production value, uses the default dialer of the MongoDB driver.
	MongoDialer func(ctx context.Context, network, address string) (net.Conn, error)
	// SegmentKinds are the kinds of store that the dynamic segments can use; nil is redis and valkey. Two kinds of one
	// type fail [New] with [segmentstore.ErrDuplicateKind].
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
	// StartWaiting is true while a connection that says startup: wait has not finished its start-up check.
	StartWaiting bool `json:"startWaiting"`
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

type phase uint8

// Core is the assembled relay core.
type Core struct {
	// roundCtx is the context that the report of a round runs with: the values of the build until Run starts, the
	// values of the context of Run after it, and never a cancellation (a round ends after the context of its build).
	roundCtx atomic.Pointer[context.Context]
	// record is the report of a round, see [Core.recordCurrentRound].
	record  func(*flagruntime.RoundResult)
	tracing tracing.Providers
	// startDeadline is the one deadline of the start, shared by every flag source and segment store: each applies it to
	// its first request, and nothing holds it after the start. Zero is none.
	startDeadline time.Time
	hooks         cachestate.Hooks
	// src is the change source; poll is the same source as the polling implementation, for what only it can do
	// (set its sources on a reload).
	src         flagsource.Source
	registry    prometheus.Registerer
	shutdownErr error
	collector   prometheus.Collector
	// startErr is the cause of a start that failed: a flag source was never read when the start deadline passed. Run
	// returns it. It is guarded by mu.
	startErr error
	log      *slog.Logger
	// writer hands the cache directory what the runtime serves; nil without a cache directory.
	writer *statewriter.Writer
	engine *flagruntime.Engine
	eval   *flagruntime.Evaluator
	// released is closed when the cleanup ran, exactly once, after the loops ended.
	released chan struct{}
	poll     *polling.Source
	// data is the flag data, fed by the events of the source on the channel between them.
	data    *flagdata.Consumer
	feed    chan flagsource.Event
	factory *connection.Factory
	// finished is closed when the first Shutdown did its work, with its error in shutdownErr (written before the
	// close).
	finished chan struct{}
	// accel is the event accelerator of the change source, nil when the file does not ask for it.
	accel  *eventaccel.Accelerator
	events *events.Runtime
	// usage counts the answers that hold each flag; the HTTP layer counts on it, the events runtime exports it.
	usage *usage.Ledger
	state *statedir.Store
	// watched are the ConfigMap stores that [Core.Run] watches, by connection name.
	watched map[string]*configmapstore.Store
	// configMaps are all the ConfigMap stores, by connection name.
	configMaps map[string]*configmapstore.Store
	// mongos are all the MongoDB stores by connection name, mongoWatched the ones whose watch is on.
	mongos       map[string]*mongostore.Store
	mongoWatched map[string]*mongostore.Store
	// incremental are the stores that read only what changed, by connection name.
	incremental map[string]incrementalStore
	// limits are the request limits of the connections that have one, by connection name.
	limits map[string]*ratelimit.Store
	// segObs counts what the resolvers of the dynamic segments do, for each connection.
	segObs *segmentobs.Observers
	// segs owns the stores of the dynamic segments.
	segs *segmentstore.Connections
	svc  *flagdef.Service
	// scheduleWait, now and tracing are the timer, the clock and the providers of the loop of the schedule ticks.
	scheduleWait poller.Waiter
	now          func() time.Time
	holder       *flagruntime.Holder
	// segWait is the timer of the watcher of the version keys.
	segWait segmentruntime.Wait
	// jitter is the serialized source of Deps.Jitter, nil when there is none.
	jitter func() float64
	// segJitter spreads the first poll of each binding of the dynamic segments.
	segJitter func(time.Duration) time.Duration
	// flagMetrics is the collector of the flag sources, registered when there is a registry.
	flagMetrics  *metric.FlagSource
	accelMetrics *adaptermetric.EventAccelerator
	// s3Metrics counts the requests of the S3 clients of the factory, registered when there is a registry.
	s3Metrics *adaptermetric.S3Requests
	// runDone is closed when the loops of Run ended and the cache directory was flushed.
	runDone     chan struct{}
	cancel      context.CancelFunc
	checkMetric *adaptermetric.ConnectionChecks
	// unusedDAX is the connections that the warning of an unused daxEndpoint was written for.
	unusedDAX     unusedTracker
	stateDisabled string
	unknownFields unknownTracker
	ready         readyTracker
	// unresolved is what the log told of the unresolved segment names.
	unresolved unresolvedTracker
	connChecks []connectcheck.Target
	// startGate holds the readiness for the connections that say startup: wait; nil when there is none.
	startGate *connectcheck.Gate
	// stores are the object stores of the connections, in the order of their names: when the core is released their
	// idle connections are closed, then their clients (a store without either does nothing).
	stores  []objectstore.ObjectStore
	reloads reloadstats.Counter
	// refreshing counts the refresh calls that wait.
	refreshing atomic.Int64
	// releaseOnce runs the cleanup once.
	releaseOnce sync.Once
	// mu guards phase and cancel: the one place the lifecycle is decided.
	mu sync.Mutex
	// shutdownStarted lets the first Shutdown do the work.
	shutdownStarted atomic.Bool
	// awaitLogged is true once the start line about the snapshot segments was written.
	awaitLogged atomic.Bool
	noChecks    bool
	// inProcess is server.inProcessEvaluation: the readiness waits for the snapshot segments that inlined flags use.
	inProcess bool
	phase     phase
	// segObsRegistered is true when segObs is registered with the registry.
	segObsRegistered bool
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

// CollectClient hands an event of the data collector to the exporters: every field of it is the client's.
func (c *Core) CollectClient(event events.Event) bool { return c.events.CollectClient(event) }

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
		Bootstrapped: c.engine.Bootstrapped(), StartWaiting: c.startGate.Waiting(), Segments: c.segmentsStatus(),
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
