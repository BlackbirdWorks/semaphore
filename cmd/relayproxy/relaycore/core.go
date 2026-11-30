package relaycore

import (
	"context"
	"io"
	"log/slog"
	"maps"
	"slices"
	"sync"
	"sync/atomic"
	"time"

	"github.com/prometheus/client_golang/prometheus"

	"github.com/blackbirdworks/semaphore/cmd/relayproxy/bootstrap"
	"github.com/blackbirdworks/semaphore/cmd/relayproxy/controlsource"
	"github.com/blackbirdworks/semaphore/cmd/relayproxy/directsource"
	"github.com/blackbirdworks/semaphore/cmd/relayproxy/events"
	"github.com/blackbirdworks/semaphore/cmd/relayproxy/flagruntime"
	"github.com/blackbirdworks/semaphore/cmd/relayproxy/metric"
	"github.com/blackbirdworks/semaphore/cmd/relayproxy/relaycore/internal/reloadstats"
	"github.com/blackbirdworks/semaphore/cmd/relayproxy/relaycore/internal/statewriter"
	"github.com/blackbirdworks/semaphore/cmd/relayproxy/segmentobs"
	"github.com/blackbirdworks/semaphore/cmd/relayproxy/segmentstore"
	"github.com/blackbirdworks/semaphore/internal/connection"
	"github.com/blackbirdworks/semaphore/internal/eventaccel"
	"github.com/blackbirdworks/semaphore/internal/manifestreader"
	"github.com/blackbirdworks/semaphore/internal/manifestreader/statedir"
	"github.com/blackbirdworks/semaphore/internal/ratelimit"
	"github.com/blackbirdworks/semaphore/modules/core/flagdef"
)

// Deps are the injected dependencies of a [Core]. Every field is optional.
type Deps struct {
	// Logger receives the logs of every part; nil discards them.
	Logger *slog.Logger
	// Registerer receives the collector of the events; nil registers nothing.
	Registerer prometheus.Registerer
	// Scheduler replaces the timer of the polling loop of the reader (tests drive the rounds with it).
	Scheduler manifestreader.Scheduler
	// SegmentWait replaces the timer of the watcher of the version keys of the dynamic segments; nil is a timer.
	SegmentWait flagruntime.Wait
	// Jitter replaces the random source of the reader: it returns a value in [0, 1).
	Jitter func() float64
	// TuneReader changes the configuration of the reader after it was made from the bootstrap file.
	TuneReader func(*manifestreader.Config)
	// StateFS is the file system of the cache directory; nil is the real one.
	StateFS statedir.FS
	// NewManager builds the exporter managers, see [events.RuntimeConfig.NewManager]; nil takes the default.
	NewManager events.NewManagerFunc
	// Now is the clock of the request limits of the connections; nil is [clock.Now].
	Now func() time.Time
	// Broadcast is called with every change of a flag set, see [events.RuntimeConfig.Broadcast].
	Broadcast func(flagruntime.Change)
	// Hooks are the hooks of the reconcile engine.
	Hooks flagruntime.Hooks
	// Secrets reads the secrets of the file (environment and files).
	Secrets bootstrap.LoadOptions
	// TuneAccelerator changes the configuration of the event accelerator after it was made from the bootstrap file (a
	// test replaces its timer and its jitter source).
	TuneAccelerator func(*eventaccel.Config)
	// Connection options for the factory (an HTTP client or round tripper, an observer).
	Connection []connection.Option
}

// Status is the status of a core: the joined status of the reader, the source and the engine, the one of the
// exporters and notifiers, and the cache directory. It holds no API key and no secret.
type Status struct {
	// Segments is the state of the dynamic segments: the stores, the served segments of each flag set, the counters.
	Segments SegmentsStatus `json:"segments"`
	// CacheDirDisabled is the reason there is no cache directory although one was asked for; empty otherwise.
	CacheDirDisabled string `json:"cacheDirDisabled,omitempty"`
	// Accelerator is the status of the event accelerator of the manifest reader; nil when it is not configured.
	Accelerator *eventaccel.Status `json:"eventAccelerator,omitempty"`
	// Events is the status of the exporters and notifiers.
	Events events.Status `json:"events"`
	// Reloads counts the rounds of the engine by outcome since the core was built.
	Reloads ReloadStats `json:"reloads"`
	// Direct is the status of the source that computes the manifest; nil in the published way.
	Direct *directsource.Status `json:"direct,omitempty"`
	// RequestLimits are the connections that have maxRequestsPerSecond, by name, with the requests each refused.
	RequestLimits []RequestLimitStatus `json:"requestLimits,omitempty"`
	// Source is the status of the reader, the engine and the running runtime.
	Source controlsource.Status `json:"source"`
	// ShuttingDown is true from the first call of [Core.Shutdown].
	ShuttingDown bool `json:"shuttingDown"`
	// Bootstrapped is true once the first round that carried the bootstrap file ended, whatever its outcome. It is a
	// fact of the engine, not inferred from the snapshot: a file equal to the empty runtime swaps nothing.
	Bootstrapped bool `json:"bootstrapped"`
}

// RequestLimitStatus is the request limit of one connection and what it refused.
type RequestLimitStatus struct {
	// Connection is the name of the connection.
	Connection string `json:"connection"`
	// MaxPerSecond is the limit of maxRequestsPerSecond.
	MaxPerSecond int `json:"maxPerSecond"`
	// Refused counts the requests that were not made because the limit was reached.
	Refused uint64 `json:"refused"`
}

// WorkStats is the work the relay does besides serving, read at scrape time by the metrics and by nothing on the path
// of a probe: it takes locks and walks caches that [Core.Status] does not.
type WorkStats struct {
	// StateWriter is the work of the writer of the cache directory; zero when there is no cache directory.
	StateWriter StateWriterStats `json:"stateWriter"`
	// Evaluation is the view of the caches of the evaluation service that every flag set shares: the queries it
	// compiled and parsed, and what it keeps. Reading it takes no part in an evaluation.
	Evaluation flagdef.Stats `json:"evaluation"`
	// RefreshWaiting is the number of refresh calls that wait for the next round of the manifest reader.
	RefreshWaiting int `json:"refreshWaiting"`
}

// ReloadStats counts the rounds of the engine (the bootstrap round, every manifest generation and every reload of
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
	collector   prometheus.Collector
	registry    prometheus.Registerer
	shutdownErr error
	log         *slog.Logger
	factory     *connection.Factory
	svc         *flagdef.Service
	holder      *flagruntime.Holder
	engine      *flagruntime.Engine
	eval        *flagruntime.Evaluator
	reader      *manifestreader.Reader
	// accel is the event accelerator of the reader, nil when the file does not ask for it.
	accel  *eventaccel.Accelerator
	source *controlsource.Source
	events *events.Runtime
	state  *statedir.Store
	// limits are the request limits of the connections that have one, by connection name.
	limits map[string]*ratelimit.Store
	// writer hands the cache directory what the runtime serves; nil without a cache directory.
	writer *statewriter.Writer
	// segs owns the stores of the dynamic segments.
	segs *segmentstore.Connections
	// segObs counts what the resolvers of the dynamic segments do, for each connection.
	segObs *segmentobs.Observers
	// segWait is the timer of the watcher of the version keys.
	segWait flagruntime.Wait
	// jitter is the serialized source of Deps.Jitter, nil when there is none.
	jitter func() float64
	// segJitter spreads the first poll of each binding of the dynamic segments.
	segJitter func(time.Duration) time.Duration
	// readerMetrics is the collector of the reader of the manifest, registered when there is a registry.
	readerMetrics *metric.ManifestReader
	accelMetrics  *metric.EventAccelerator
	cancel        context.CancelFunc
	// runDone is closed when the loops of Run ended and the cache directory was flushed.
	runDone chan struct{}
	// finished is closed when the first Shutdown did its work, with its error in shutdownErr (written before the
	// close).
	finished chan struct{}
	// released is closed when the cleanup ran, exactly once, after the loops ended.
	released chan struct{}
	// direct is the source that computes the manifest; nil in the published way.
	direct *directsource.Source

	unknownFields unknownTracker

	stateDisabled string
	// idlers are the stores that keep a pool of idle connections, closed when the core is released.
	idlers []interface{ CloseIdleConnections() }
	// closers are the stores that hold a client to release (googleStorage, azureBlobStorage).
	closers []io.Closer
	reloads reloadstats.Counter
	// releaseOnce runs the cleanup once.
	releaseOnce sync.Once

	// mu guards phase and cancel: the one place the lifecycle is decided.
	mu sync.Mutex
	// shutdownStarted lets the first Shutdown do the work.
	shutdownStarted atomic.Bool
	phase           phase
	// segObsRegistered is true when segObs is registered with the registry.
	segObsRegistered bool
}

// Holder returns the holder of the current runtime: handlers load the runtime from it for every request.
func (c *Core) Holder() *flagruntime.Holder { return c.holder }

// Evaluator returns the evaluator of the flag sets. The events of the flags that track them reach the exporters.
func (c *Core) Evaluator() *flagruntime.Evaluator { return c.eval }

// Collect hands an event to the exporters, the way the evaluator does for the events of the flags that track them.
// It reports whether the event was accepted. The event belongs to the exporters from the call: the caller must not
// change it afterwards.
func (c *Core) Collect(event events.Event) bool { return c.events.Collect(event) }

// DropNotPublic counts the events of a caller without a key that were refused: their flag is not a public one.
func (c *Core) DropNotPublic(count int) { c.events.DropNotPublic(count) }

// Status returns a snapshot of the status. It reads atomics and immutable values and never blocks.
func (c *Core) Status() Status {
	source := c.source.Status()
	if c.state != nil {
		// the writes end between the rounds of the reader: the state of the directory is read now
		source.Reader.State = c.state.Hooks().StateStatus()
	}

	var direct *directsource.Status

	if c.direct != nil {
		status := c.direct.Status()
		direct = &status
	}

	return Status{
		Direct:           direct,
		RequestLimits:    c.requestLimits(),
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

	return WorkStats{StateWriter: written, Evaluation: c.svc.Stats(), RefreshWaiting: c.reader.RefreshWaiting()}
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

// readerStatus is the status of the reader with the state of the cache directory as it is now.
func (c *Core) readerStatus() manifestreader.Status {
	status := c.reader.Status()
	if c.state != nil {
		status.State = c.state.Hooks().StateStatus()
	}

	return status
}
