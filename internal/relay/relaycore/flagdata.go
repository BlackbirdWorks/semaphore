package relaycore

import (
	"cmp"
	"context"
	"errors"
	"fmt"
	"log/slog"
	"slices"
	"strings"
	"time"

	"github.com/blackbirdworks/semaphore/flagspec"
	"github.com/blackbirdworks/semaphore/internal/cachestate"
	"github.com/blackbirdworks/semaphore/internal/eventaccel"
	"github.com/blackbirdworks/semaphore/internal/eventaccel/sqsqueue"
	"github.com/blackbirdworks/semaphore/internal/relay/adaptermetric"
	"github.com/blackbirdworks/semaphore/internal/relay/bootstrap"
	"github.com/blackbirdworks/semaphore/internal/relay/configsync"
	"github.com/blackbirdworks/semaphore/internal/relay/flagdata"
	"github.com/blackbirdworks/semaphore/internal/relay/flagsource"
	"github.com/blackbirdworks/semaphore/internal/relay/flagsource/objectstore"
	"github.com/blackbirdworks/semaphore/internal/relay/flagsource/polling"
	"github.com/blackbirdworks/semaphore/internal/relay/metric"
	"github.com/blackbirdworks/semaphore/pkgs/jitter"
)

// generationFactor is how many times the budget of every source the ceiling of a generation is: the objects that a
// source reads, and the flag set documents that the relay builds from its flag set files.
const generationFactor = 2

// eventBuffer is the number of events that wait between the change source and the flag data. The source blocks when it
// is full: it never drops an event.
const eventBuffer = 64

// pathMetrics is the setting that a metric that can not be registered is reported against.
const pathMetrics = "observability.metrics"

// sourcesOf are the places to look of the bootstrap file.
func sourcesOf(cfg *bootstrap.Config) []polling.SourceSpec {
	specs := make([]polling.SourceSpec, 0, len(cfg.FlagSets.Sources))

	for _, src := range cfg.FlagSets.Sources {
		specs = append(specs, polling.SourceSpec{Connection: src.Connection, Prefix: src.Prefix, Key: src.Key})
	}

	return specs
}

// defaultOf is the flag set of the `flags` section of the bootstrap file as a flag set file, nil when there is none.
func defaultOf(cfg *bootstrap.Config) *flagsource.SetFile {
	if cfg.Flags == nil {
		return nil
	}

	entries := func(list []bootstrap.FlagEntry) []flagsource.Entry {
		out := make([]flagsource.Entry, 0, len(list))

		for _, entry := range list {
			out = append(out, flagsource.Entry{Connection: entry.Connection, Key: entry.Key, Prefix: entry.Prefix})
		}

		return out
	}

	return &flagsource.SetFile{
		Name: flagsource.DefaultFlagSetName, APIKeys: slices.Clone(cfg.Flags.APIKeys),
		Flags: entries(cfg.Flags.Sources), Segments: entries(cfg.Flags.Segments),
	}
}

// pollingConfig is the configuration of the change source of the bootstrap file, as the dependencies of the core adjust
// it.
func pollingConfig(cfg *bootstrap.Config, deps *Deps, backends map[string]polling.Backend) *polling.Config {
	sets := cfg.FlagSets

	pcfg := &polling.Config{
		Backends: backends, Sources: sourcesOf(cfg), Default: defaultOf(cfg), Scheduler: deps.Scheduler,
		Tracing: deps.Tracing, RefreshInterval: configsync.MinInterval,
	}

	if cfg.Server.ConfigSync.MinInterval != nil && *cfg.Server.ConfigSync.MinInterval > 0 {
		pcfg.RefreshInterval = time.Duration(*cfg.Server.ConfigSync.MinInterval)
	}

	if sets.PollInterval != nil {
		pcfg.PollInterval = time.Duration(*sets.PollInterval)
	}

	if sets.MaxObjects != nil {
		pcfg.MaxObjects = *sets.MaxObjects
	}

	if sets.Jitter != nil {
		pcfg.JitterFraction = *sets.Jitter
		pcfg.DisableJitter = *sets.Jitter == 0
	}

	return pcfg
}

// assembleFlagData builds the change source and the flag data and the channel between them. The source reads the
// stores of
// the connections; the flag data hands what it computes to the engine.
func (c *Core) assembleFlagData(
	cfg *bootstrap.Config, deps *Deps, stores map[string]objectstore.ObjectStore,
	listers map[string]objectstore.Lister,
) error {
	backends := make(map[string]polling.Backend, len(stores))

	for name, store := range stores {
		backends[name] = polling.Backend{
			Store:     store,
			Lister:    listers[name],
			ReadTwice: cfg.Connections[name].File != nil,
		}
	}

	pcfg := pollingConfig(cfg, deps, backends)
	pcfg.Logger, pcfg.Jitter = c.log, c.jitter

	if pcfg.Jitter == nil {
		// no source was injected: the relays that started together must not read the stores in step
		pcfg.Jitter = jitter.Fraction
	}

	pcfg.StartDeadline = c.startDeadline

	if deps.TunePolling != nil {
		deps.TunePolling(pcfg)
	}

	src, err := polling.New(pcfg)
	if err != nil {
		return &BuildError{Path: "flagSets.sources", Err: err}
	}

	c.src, c.poll = src, src
	c.feed = make(chan flagsource.Event, eventBuffer)

	return nil
}

// assembleData builds the flag data on the engine. It runs after the engine exists.
func (c *Core) assembleData(cfg *bootstrap.Config) {
	sets := cfg.FlagSets

	// the limits of one source are the ones of the change source; the generation holds the objects of every source (and
	// the flag set documents that the relay builds), so its ceiling is the sum, twice
	sources := (len(sets.Sources) + 1) * generationFactor

	dcfg := &flagdata.Config{
		StartDeadline: c.startDeadline,
		Applier:       c.engine,
		Logger:        c.log,
		MaxObjects:    cmp.Or(pollingMaxObjects(sets), flagspec.DefaultMaxObjects) * sources,
		MaxTotalBytes: flagspec.DefaultMaxTotalBytes * int64(sources),
	}

	for _, spec := range sourcesOf(cfg) {
		dcfg.Expected = append(
			dcfg.Expected,
			flagsource.Scope{Connection: spec.Connection, Prefix: slashed(spec.Prefix), Key: spec.Key},
		)
	}

	dcfg.OnReady = c.firstPullComplete
	dcfg.OnStartFailed = c.failStart

	if c.writer != nil {
		dcfg.OnGeneration = c.offerGeneration
	}

	if c.hooks.Retry != nil {
		dcfg.OnRetrySave = c.hooks.Retry
	}

	c.data = flagdata.New(dcfg)
}

// slashed is a source prefix as the change source takes it: a directory ends with a slash, the whole connection is
// empty.
func slashed(prefix string) string {
	if prefix != "" && !strings.HasSuffix(prefix, "/") {
		return prefix + "/"
	}

	return prefix
}

func pollingMaxObjects(sets *bootstrap.FlagSets) int {
	if sets.MaxObjects == nil {
		return 0
	}

	return *sets.MaxObjects
}

// offerGeneration hands a new generation to the writer of the cache directory.
func (c *Core) offerGeneration(gen *flagdata.Generation) {
	objects := make(map[string]cachestate.ObjectState, len(gen.Objects))

	for name, obj := range gen.Objects {
		objects[name] = cachestate.ObjectState{
			Kind: obj.Kind, Format: obj.Format, Checksum: obj.Checksum, State: cachestate.StateOK, Bytes: obj.Bytes,
		}
	}

	c.writer.Offer(cachestate.Persist{
		State: &cachestate.Snapshot{
			Objects: objects, Channel: flagdata.Channel, Generation: gen.Number, Revision: gen.Revision,
		},
		ETag: gen.ETag, Snapshot: gen.Document,
	})
}

// restore reads the cache directory, if there is one, and gives what it holds to the flag data: the last generation
// is served at once, until the first pass says what the sources hold.
func (c *Core) restore(ctx context.Context) {
	if c.hooks.Restore == nil {
		return
	}

	restored, err := c.hooks.Restore(ctx)
	if err != nil {
		if !errors.Is(err, cachestate.ErrNothingRestored) {
			c.log.LogAttrs(ctx, slog.LevelWarn, "the cache directory could not be read", slog.Any("error", err))
		}

		return
	}

	c.data.Seed(&flagdata.Restored{ETag: restored.ETag, Document: restored.Snapshot, Objects: restored.Objects})
}

// reloadSources applies the sources of a reloaded bootstrap file. A file that names a connection the process does not
// have is refused as a whole, and the running sources stay. New places are looked at now; a file that leaves the places
// as they are costs no request.
func (c *Core) reloadSources(cfg *bootstrap.Config) error {
	changed, err := c.poll.SetSources(sourcesOf(cfg))
	if err != nil {
		return &BuildError{Path: "flagSets.sources", Err: err}
	}

	if c.poll.SetDefault(defaultOf(cfg)) {
		changed = true
	}

	if changed {
		c.src.Nudge()
	}

	c.retainFiles(cfg)

	return nil
}

// retainFiles tells each store that reads only what changed which files the bootstrap file now names for its
// connection (the flags section and the direct sources), so that the state of a file that left the file is dropped.
// The stores are built once, so nothing else would drop it. A file that only a flag set file in another store refers to
// is not named here: its state is dropped too and the next read of it is a full read.
func (c *Core) retainFiles(cfg *bootstrap.Config) {
	for name, store := range c.incremental {
		store.Retain(keysOf(cfg, name))
	}
}

// keysOf are the keys the bootstrap file names for the connection.
func keysOf(cfg *bootstrap.Config, connection string) []string {
	var keys []string

	add := func(conn, key string) {
		if conn == connection && key != "" {
			keys = append(keys, key)
		}
	}

	if cfg.FlagSets != nil {
		for _, src := range cfg.FlagSets.Sources {
			add(src.Connection, src.Key)
		}
	}

	if cfg.Flags != nil {
		for _, entry := range slices.Concat(cfg.Flags.Sources, cfg.Flags.Segments) {
			add(entry.Connection, entry.Key)
		}
	}

	return keys
}

// assembleAccelerator builds the event accelerator when the file asks for it: it reads the queue of an sqs connection
// (the connection is built once, by the factory, like every other), and asks the change source to poll when an S3
// notification names an object below a source. Without the setting it builds nothing and no request is ever made. The
// file is validated before: the connections it names exist and have the types it needs.
func (c *Core) assembleAccelerator(ctx context.Context, cfg *bootstrap.Config, deps *Deps) error {
	accel := cfg.FlagSets.EventAccelerator
	if accel == nil {
		return nil
	}

	const path = "flagSets.eventAccelerator"

	queueConn, ok := cfg.Connections[accel.Connection]
	if !ok || queueConn.SQS == nil {
		return &BuildError{Path: path + ".connection", Err: ErrUnknownConnection}
	}

	watches := acceleratorWatches(cfg)

	if len(watches) == 0 {
		return &BuildError{Path: path, Err: ErrAcceleratorNeedsS3}
	}

	queue, err := c.factory.SQS(ctx, accel.Connection)
	if err != nil {
		return &BuildError{Path: path + ".connection", Err: err}
	}

	accelCfg := &eventaccel.Config{
		Queue:  sqsqueue.New(queue, queueConn.SQS.QueueURL),
		Poller: c.src, Logger: c.log, Jitter: c.jitter, Watches: watches, Tracing: deps.Tracing,
	}

	if accel.MinInterval != nil {
		accelCfg.MinInterval = time.Duration(*accel.MinInterval)
	}

	if deps.TuneAccelerator != nil {
		deps.TuneAccelerator(accelCfg)
	}

	c.accel, err = eventaccel.New(accelCfg)
	if err != nil {
		return &BuildError{Path: path, Err: err}
	}

	return nil
}

// registerFlagSourceMetrics registers the series of the flag sources and of the event accelerator.
func (c *Core) registerFlagSourceMetrics() error {
	var err error

	c.flagMetrics, err = metric.NewFlagSource(c.registry, c.flagSourceMetrics)
	if err != nil {
		return &BuildError{Path: pathMetrics, Err: fmt.Errorf("register the flag source metrics: %w", err)}
	}

	if c.accel == nil {
		return nil
	}

	c.accelMetrics, err = adaptermetric.NewEventAccelerator(c.registry, "flagSets", c.accel.Status)
	if err != nil {
		return &BuildError{Path: pathMetrics, Err: fmt.Errorf("register the accelerator metrics: %w", err)}
	}

	return nil
}

// flagSourceMetrics reads the status for the collector.
func (c *Core) flagSourceMetrics() metric.FlagSourceStatus {
	pass, data := c.src.Stats(), c.data.Status()

	status := metric.FlagSourceStatus{
		LastPass: pass.LastPass, Passes: pass.Passes, PassFailures: pass.Failures + data.Failures,
		Rereads: pass.Rereads, RereadsExhausted: pass.RereadsExhausted,
		Generation: data.Generation, Invalid: max(data.InvalidCount, len(data.Invalid)),
		IncompleteSources: len(data.Incomplete), FlagSets: data.FlagSets, Flags: data.Flags,
	}

	if c.hooks.StateStatus != nil {
		status.State = c.hooks.StateStatus()
	}

	return status
}

// acceleratorStatus is the status of the accelerator, nil when there is none.
func (c *Core) acceleratorStatus() *eventaccel.Status {
	if c.accel == nil {
		return nil
	}

	status := c.accel.Status()

	return &status
}

// acceleratorWatches are the places that S3 notifications are of use for: the prefixes of the flag set sources and the
// keys and prefixes of the flag set of the bootstrap file, on S3 connections.
func acceleratorWatches(cfg *bootstrap.Config) []eventaccel.Watch {
	var watches []eventaccel.Watch

	for _, src := range cfg.FlagSets.Sources {
		if conn := cfg.Connections[src.Connection]; conn.S3 != nil {
			watches = append(watches, eventaccel.Watch{Bucket: conn.S3.Bucket, Prefix: src.Prefix})
		}
	}

	if cfg.Flags == nil {
		return watches
	}

	for _, entry := range slices.Concat(cfg.Flags.Sources, cfg.Flags.Segments) {
		if conn := cfg.Connections[entry.Connection]; conn.S3 != nil {
			watches = append(watches, eventaccel.Watch{Bucket: conn.S3.Bucket, Prefix: cmp.Or(entry.Prefix, entry.Key)})
		}
	}

	return watches
}

// failStart stops the run with the cause when the start deadline passes while a flag source was never read: the process
// exits with the error, and the platform restarts it (the probes stay not ready until then).
func (c *Core) failStart(_ context.Context, err error) {
	c.mu.Lock()
	defer c.mu.Unlock()

	if c.startErr != nil {
		return
	}

	c.startErr = fmt.Errorf("%w: %w", ErrStartFailed, err)

	if c.cancel != nil {
		c.cancel()
	}
}

// startFailure is the error of a start that failed, nil when it did not.
func (c *Core) startFailure() error {
	c.mu.Lock()
	defer c.mu.Unlock()

	return c.startErr
}
