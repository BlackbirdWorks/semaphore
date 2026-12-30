package relaycore

import (
	"context"
	"crypto/rand"
	"crypto/sha256"
	"fmt"
	"log/slog"
	"maps"
	"slices"
	"strings"
	"sync"
	"time"

	"github.com/blackbirdworks/semaphore/exporter"
	"github.com/blackbirdworks/semaphore/flagspec"
	"github.com/blackbirdworks/semaphore/internal/connection"
	"github.com/blackbirdworks/semaphore/internal/relay/adaptermetric"
	"github.com/blackbirdworks/semaphore/internal/relay/api/opentelemetry"
	"github.com/blackbirdworks/semaphore/internal/relay/bootstrap"
	"github.com/blackbirdworks/semaphore/internal/relay/events"
	"github.com/blackbirdworks/semaphore/internal/relay/flagruntime"
	"github.com/blackbirdworks/semaphore/internal/relay/flagsource/objectstore"
	"github.com/blackbirdworks/semaphore/internal/relay/relaycore/internal/statewriter"
	"github.com/blackbirdworks/semaphore/internal/relay/segmentobs"
	"github.com/blackbirdworks/semaphore/internal/relay/segmentruntime"
	"github.com/blackbirdworks/semaphore/internal/relay/segmentstore"
	"github.com/blackbirdworks/semaphore/internal/relay/segmentstore/dynamodial"
	"github.com/blackbirdworks/semaphore/internal/relay/segmentstore/mongodial"
	"github.com/blackbirdworks/semaphore/internal/relay/segmentstore/redisdial"
	"github.com/blackbirdworks/semaphore/internal/relay/segmentstore/valkeydial"
	"github.com/blackbirdworks/semaphore/internal/relay/service/usage"
	"github.com/blackbirdworks/semaphore/modules/core/clock"
	"github.com/blackbirdworks/semaphore/modules/core/flagdef"
	"github.com/blackbirdworks/semaphore/modules/core/segment"
	"github.com/blackbirdworks/semaphore/modules/core/segment/resolver"
	"github.com/blackbirdworks/semaphore/pkgs/connectcheck"
	"github.com/blackbirdworks/semaphore/pkgs/ctxwait"
	"github.com/blackbirdworks/semaphore/pkgs/logctx"
	"github.com/blackbirdworks/semaphore/pkgs/nilguard"
	"github.com/blackbirdworks/semaphore/pkgs/slogkit"
)

// maxReadyNamed is the most flag sets that one round tells as ready by name at INFO: more are told as one count.
const maxReadyNamed = 20

// maxLoggedUnresolved bounds the names of the line that reports unresolved segment names.
const maxLoggedUnresolved = 10

// New builds the core of a validated bootstrap file. The context bounds the build (the exporters and notifiers); it
// does not outlive New. It starts no goroutine of the loops (see [Core.Run]), but it
// opens the cache directory and starts the exporters and notifiers, so a core that was built must be stopped with
// [Core.Shutdown]. An error names the setting at fault (see [BuildError]) and never holds a secret. The core
// keeps cfg: the caller must not change it afterwards.
func New(ctx context.Context, cfg *bootstrap.Config, deps *Deps) (*Core, error) {
	if deps == nil {
		deps = &Deps{}
	}

	if cfg == nil {
		return nil, ErrNilConfig
	}

	if !cfg.HasFlagSources() {
		return nil, &BuildError{Path: "flagSets", Err: ErrNoFlagSets}
	}

	// the file asked for these admin keys: the relay never serves with fewer than that
	_, err := flagruntime.ResolveAdminKeys(cfg, deps.Secrets)
	if err != nil {
		return nil, &BuildError{Path: "auth.adminKeys", Err: err}
	}

	logger := deps.Logger
	logger = nilguard.LoggerOrDiscard(logger)

	connOpts := []connection.Option{connection.WithLogger(logger), connection.WithTracing(deps.Tracing)}

	var s3Metrics *adaptermetric.S3Requests

	if deps.Registerer != nil {
		s3Metrics, err = adaptermetric.NewS3Requests(deps.Registerer)
		if err != nil {
			return nil, &BuildError{Path: pathMetrics, Err: fmt.Errorf("register the S3 request metrics: %w", err)}
		}

		connOpts = append(connOpts, connection.WithObserver(s3Metrics))
	}

	var checkMetric *adaptermetric.ConnectionChecks

	if deps.Registerer != nil {
		checkMetric, err = adaptermetric.NewConnectionChecks(deps.Registerer)
		if err != nil {
			deps.Registerer.Unregister(s3Metrics)

			return nil, &BuildError{Path: pathMetrics, Err: fmt.Errorf("register the connection check metric: %w", err)}
		}
	}

	core := &Core{
		checkMetric: checkMetric,
		log:         logger,
		factory:     connection.New(append(connOpts, deps.Connection...)...),
		s3Metrics:   s3Metrics,
		holder:      flagruntime.NewHolder(),
		// the start deadline runs from here, once, for every component that must come up
		//nolint:forbidigo // startDeadline tracks real startup deadline against context timers
		startDeadline: time.Now().Add(startTimeoutOf(cfg)),
		inProcess:     cfg.Server.InProcessEvaluation.Enabled,
		registry:      deps.Registerer,
		runDone:       make(chan struct{}),
		finished:      make(chan struct{}),
		released:      make(chan struct{}),
		// the reader and the poll of the segments draw from one source, from two goroutines: it is serialized once
		jitter: SerializeJitter(deps.Jitter),
	}

	err = core.assemble(ctx, cfg, deps)
	if err != nil {
		core.release(ctx)

		return nil, err
	}

	return core, nil
}

func (c *Core) assemble(ctx context.Context, cfg *bootstrap.Config, deps *Deps) error {
	err := registerConnections(c.factory, cfg, deps.Secrets)
	if err != nil {
		return err
	}

	// nil is the clock of the module: the stores read dates from clock.Now and their waits from clock.Mono; an
	// injected clock is read for both
	built, err := objectStores(logctx.With(ctx, c.log), c.factory, cfg, deps)
	if err != nil {
		return err
	}

	// the core releases the stores of the connections themselves, once; the limit only wraps them
	c.collectStores(built.stores)
	c.connChecks = built.checks
	c.watched, c.configMaps = built.watched, built.configMaps
	c.mongoWatched, c.mongos = built.mongoWatched, built.mongos
	c.incremental = built.incremental
	c.warnInsecure(ctx)

	c.limits = limitRequests(cfg, built.stores, built.listers, elapsedClock(deps))

	err = c.assembleFlagData(cfg, deps, built.stores, built.listers)
	if err != nil {
		return err
	}

	state, hooks, reason := openCacheDir(logctx.With(ctx, c.log), cfg, deps)
	c.state, c.stateDisabled, c.hooks = state, reason, hooks

	err = c.assembleAccelerator(ctx, cfg, deps)
	if err != nil {
		return err
	}

	c.svc = flagdef.NewService(
		flagdef.WithLogger(c.log),
		flagdef.WithSpanRefusals(cfg.Observability.Tracing.SpanAttributes.Refusals()),
	)
	engineHooks := deps.Hooks
	engineHooks.AfterRound = c.afterRound(ctx, engineHooks.AfterRound)

	c.engine, err = c.newEngine(ctx, cfg, deps, engineHooks)
	if err != nil {
		return err
	}

	// the cache directory holds what the engine applied: the flag data offers its generations, the engine decides
	if c.hooks.Save != nil {
		c.writer = statewriter.New(c.hooks.Save, func() uint64 { return c.engine.Taken() })
	}

	c.assembleData(cfg)

	return c.assembleEvents(ctx, cfg, deps)
}

// newEngine builds the engine and the stores of the dynamic segments that it binds its generations to.
func (c *Core) newEngine(
	ctx context.Context, cfg *bootstrap.Config, deps *Deps, hooks flagruntime.Hooks,
) (*flagruntime.Engine, error) {
	c.scheduleWait, c.tracing, c.now = deps.ScheduleWait, deps.Tracing, deps.Now
	if c.now == nil {
		c.now = clock.Now
	}

	c.segWait = deps.SegmentWait

	c.noChecks = deps.NoConnectionChecks
	if c.segWait == nil {
		c.segWait = ctxwait.Sleep
	}

	c.segJitter = segmentruntime.RandomSpread
	if c.jitter != nil {
		c.segJitter = func(limit time.Duration) time.Duration { return time.Duration(c.jitter() * float64(limit)) }
	}

	metrics := cfg.Observability.Metrics
	c.segObs = segmentobs.New(segmentobs.Options{
		PerSegment: metrics.PerSegmentLabels, MaxSegments: int(metrics.MaxSegmentLabels),
	})
	c.registerSegmentSeries(ctx)

	segmentKinds := deps.SegmentKinds
	if segmentKinds == nil {
		segmentKinds = []segmentstore.Kind{
			redisdial.New(), valkeydial.New(), mongodial.New(), dynamodial.New[*connection.DAXClient](c.factory),
		}
	}

	kinds, err := segmentstore.NewKinds(segmentKinds...)
	if err != nil {
		return nil, fmt.Errorf("segment store kinds: %w", err)
	}

	c.segs = segmentstore.NewConnections(
		cfg,
		&segmentstore.Options{
			Logger:        c.log,
			Secrets:       deps.Secrets,
			Tracing:       &deps.Tracing,
			Kinds:         kinds,
			StartDeadline: c.startDeadline,
		},
	)

	// the series of every connection that can serve segments exist from the start, at zero
	for _, store := range c.segs.States() {
		c.segObs.For(store.Name)
	}

	c.segObs.SetAccelerators(c.acceleratorStates)
	c.segObs.SetReconnects(c.reconnectCounts)

	return flagruntime.NewEngine(c.log, c.svc, c.holder,
		flagruntime.WithHooks(hooks),
		flagruntime.WithSegmentStores(c.segs),
		flagruntime.WithSegments(&segmentruntime.Env{
			Binder:      c.segs,
			Logger:      logctx.Component(c.log, "segments"),
			ObserverFor: func(connection string) resolver.Observer { return c.segObs.For(connection) },
			Resolver:    resolverSettings(cfg),
			LRU:         lruSettings(cfg),
			Traced: deps.Tracing.Enabled() || opentelemetry.Enabled(deps.Getenv, &opentelemetry.Settings{
				OTLPEndpoint: cfg.Observability.Tracing.OTLPEndpoint,
			}),
			Tracing: deps.Tracing,
		}),
		flagruntime.WithInlineLimits(inlineLimits(cfg)),
		flagruntime.WithInProcessEvaluation(cfg.Server.InProcessEvaluation.Enabled),
		flagruntime.WithSecretOptions(deps.Secrets),
		flagruntime.WithInitialBootstrap(cfg),
	), nil
}

// assembleEvents builds the exporters and notifiers and the evaluator that feeds them. It is the last step: the
// exporters are running when it succeeds, and nothing after it can fail.
func (c *Core) assembleEvents(ctx context.Context, cfg *bootstrap.Config, deps *Deps) error {
	c.usage = usage.NewLedger(deps.Now)

	var identityKey [sha256.Size]byte

	_, err := rand.Read(identityKey[:])
	if err != nil {
		return fmt.Errorf("generate events identity key: %w", err)
	}

	c.events = events.NewRuntime(&events.RuntimeConfig{
		Logger:     c.log,
		Broadcast:  deps.Broadcast,
		NewManager: deps.NewManager,
		Builder: events.Builder{
			Factory: c.factory,
			Secrets: deps.Secrets,
			Now:     deps.Now,
			Seams:   &events.ClientSeams{RoundTripper: deps.HTTPTransport},
		},
		IdentityKey: &identityKey,
		Usage:       c.usage,
		UsageTicks:  deps.UsageTicks,
		Now:         deps.Now,
		Hostname:    deps.Hostname,
	})

	_, err = c.events.Reload(ctx, events.SpecsFrom(cfg))
	if err != nil {
		return &BuildError{Path: "exporters, notifiers", Err: err}
	}

	c.connChecks = append(c.connChecks, c.events.CheckTargets()...)

	if c.segs != nil {
		c.connChecks = append(c.connChecks, c.segs.CheckTargets()...)
	}

	c.connChecks = oneCheckForEachUse(cfg, c.connChecks)

	if !deps.NoConnectionChecks {
		c.startGate, c.connChecks = connectcheck.NewGate(c.connChecks, startupWaits(cfg), startTimeoutOf(cfg))
	}

	c.eval = flagruntime.NewEvaluator(c.svc, &flagruntime.EvaluatorConfig{
		EvaluationContextEnrichment: cfg.Evaluation.ContextEnrichment,
		Environment:                 cfg.Evaluation.Environment,
		DisableSemaphoreMetadata:    cfg.Evaluation.DisableSemaphoreMetadata,
		TrackEvent:                  func(event *exporter.FeatureEvent) { c.events.Collect(event) },
	})

	// the admin keys of the file reach the first runtime through the first round of the engine
	c.engine.Reload(cfg)

	if c.registry != nil {
		c.collector = events.NewCollector(c.events)

		err = c.registry.Register(c.collector)
		if err != nil {
			c.collector = nil

			return &BuildError{Path: "observability.metrics", Err: fmt.Errorf("register the events collector: %w", err)}
		}

		err = c.registerFlagSourceMetrics()
		if err != nil {
			return err
		}
	}

	return nil
}

// resolverSettings is the resolver section of the file with the defaults applied (the defaults alone when the file has
// no segments section), the same that the segment tool of the CLI reads.
func resolverSettings(cfg *bootstrap.Config) *bootstrap.SegmentResolver {
	settings := cfg.EffectiveResolver()

	return &settings
}

// lruSettings is segments.lru with the defaults applied.
func lruSettings(cfg *bootstrap.Config) *flagspec.LRUSettings {
	settings := cfg.EffectiveLRU()

	return &settings
}

// SerializeJitter makes a source of jitter (a value in [0, 1)) safe to call from several goroutines: the polling flag
// source and the poll of the dynamic segments both draw from [Deps.Jitter]. Nil stays nil.
func SerializeJitter(source func() float64) func() float64 {
	if source == nil {
		return nil
	}

	var mu sync.Mutex

	return func() float64 {
		mu.Lock()
		defer mu.Unlock()

		return source()
	}
}

// registerSegmentSeries registers the series of the resolvers. A failed registration only loses the series: the
// counters still feed /info.
func (c *Core) registerSegmentSeries(ctx context.Context) {
	if c.registry == nil {
		return
	}

	err := c.registry.Register(c.segObs)
	if err != nil {
		c.log.LogAttrs(ctx, slog.LevelWarn, "the segment series are not registered", slogkit.Err(err))

		return
	}

	c.segObsRegistered = true
}

// afterRound is the hook of the engine at the end of a round: it reports the round, then calls the hook of the
// caller. The build ends when New returns, and the hook runs for as long as the core does: it reports with the context
// of Run (see [Core.roundCtx]), the values of the build until Run starts.
func (c *Core) afterRound(build context.Context, next func(flagruntime.RoundResult)) func(flagruntime.RoundResult) {
	started := context.WithoutCancel(build)
	c.roundCtx.Store(&started)
	c.record = c.recordCurrentRound // called through the field: the hook has no context of its own to pass

	return func(res flagruntime.RoundResult) {
		c.record(&res)
		c.reloads.RecordRejected(&res, c.holder.Load().Status.Objects)

		if c.writer != nil {
			c.writer.Decided(&res, c.holder.Load().Status.Objects)
		}

		if next != nil {
			next(res)
		}
	}
}

// recordCurrentRound records a round with the context that [Core.roundCtx] holds: the hook of the engine has none.
func (c *Core) recordCurrentRound(res *flagruntime.RoundResult) {
	c.recordRound(*c.roundCtx.Load(), res)
}

// recordRound counts a round, then follows the live segments of the generation that it applied.
func (c *Core) recordRound(ctx context.Context, res *flagruntime.RoundResult) {
	c.reloads.Record(res)
	c.noteUnknownFields(ctx, res)
	c.noteLiveSegments(ctx, res)
	c.noteReadySets(ctx, res)
	c.noteDefinitionsKnown(c.holder.Load())
}

// noteDefinitionsKnown tells the segment stores, once the runtime holds the whole of what the sources hold, that the
// connections no segment uses by now are unused: their start checks end. A read that holds no flag set says nothing
// about the segments that are used, so the checks go on to their bound then.
func (c *Core) noteDefinitionsKnown(current *flagruntime.Runtime) {
	if c.readComplete(current) && len(current.Status.FlagSets) > 0 {
		c.segs.DefinitionsKnown()
	}
}

// firstPullComplete evaluates, once the first pull is complete, what a round tells only against a complete read: the
// last round may have been applied while the read was open, and the end of the read may bring no round of its own.
// Both reports tell a state once, so a round that follows tells nothing twice.
func (c *Core) firstPullComplete(ctx context.Context) {
	c.noteDefinitionsKnown(c.holder.Load())
	c.warnUnresolved(ctx, c.holder.Load())
	c.warnUnusedAccelerators(ctx, c.holder.Load())
	c.reportUnknownFields(ctx)
}

// noteReadySets tells, once for each flag set that the applied runtime serves, that it is ready: the line follows the
// swap of the runtime, so a request that comes after it finds the flag set. A flag set that goes and comes back is told
// again. More than [maxReadyNamed] flag sets that become ready in one round are told as one record with the count (the
// names are at DEBUG), so a start with many flag sets does not fill the log.
func (c *Core) noteReadySets(ctx context.Context, res *flagruntime.RoundResult) {
	if !res.ContentApplied {
		return
	}

	runtime := c.holder.Load()

	c.ready.mu.Lock()
	defer c.ready.mu.Unlock()

	if c.ready.told == nil {
		c.ready.told = map[string]struct{}{}
	}

	for name := range c.ready.told {
		if _, serving := runtime.FlagSets[name]; !serving {
			delete(c.ready.told, name)
		}
	}

	var fresh []string

	for _, name := range slices.Sorted(maps.Keys(runtime.FlagSets)) {
		if _, told := c.ready.told[name]; told {
			continue
		}

		c.ready.told[name] = struct{}{}

		fresh = append(fresh, name)
	}

	if len(fresh) > maxReadyNamed {
		// a start with many flag sets: one line with the count, the names for whoever asks for DEBUG
		c.log.LogAttrs(ctx, slog.LevelInfo, "flag data: flag sets are ready", slog.Int("flagSets", len(fresh)))
		c.log.LogAttrs(ctx, slog.LevelDebug, "flag data: the flag sets that are ready", slog.Any("names", fresh))

		return
	}

	for _, name := range fresh {
		c.log.LogAttrs(ctx, slog.LevelInfo, "flag data: a flag set is ready", slog.String("flagSet", name))
	}
}

// noteLiveSegments follows the live catalog: the names of the served dynamic segments are the ones that have a series
// by segment name.
func (c *Core) noteLiveSegments(ctx context.Context, res *flagruntime.RoundResult) {
	if !res.ContentApplied {
		return
	}

	runtime := c.holder.Load()
	c.segObs.SetLive(runtime.DynamicSegmentNames())
	c.warnUnresolved(ctx, runtime)
	c.warnUnusedAccelerators(ctx, runtime)
	c.logAwaitedSnapshots(ctx, runtime)
}

// logAwaitedSnapshots writes, once, how many snapshot segments the readiness waits for in the first runtime that has
// some. It never names a segment.
func (c *Core) logAwaitedSnapshots(ctx context.Context, runtime *flagruntime.Runtime) {
	if !c.inProcess || c.awaitLogged.Load() {
		return
	}

	count := len(rawAwaited(runtime))
	if count == 0 || !c.awaitLogged.CompareAndSwap(false, true) {
		return
	}

	c.log.LogAttrs(ctx, slog.LevelInfo,
		"the relay is not ready until the snapshot segments that in-process clients are served are loaded",
		slog.Int("snapshotSegments", count))
}

// acceleratorStates is the state of the DAX client of each connection that has one, by name.
func (c *Core) acceleratorStates() map[string]segment.AcceleratorStatus {
	out := map[string]segment.AcceleratorStatus{}

	for _, store := range c.segs.States() {
		if store.Accelerator != nil && store.Accelerator.Configured {
			out[store.Name] = *store.Accelerator
		}
	}

	return out
}

// reconnectCounts is the count of the background reconnects of each connection that reopens a lost connection, by name.
func (c *Core) reconnectCounts() map[string]segment.Reconnects {
	out := map[string]segment.Reconnects{}

	for _, store := range c.segs.States() {
		if store.Reconnects != nil {
			out[store.Name] = *store.Reconnects
		}
	}

	return out
}

// warnUnusedAccelerators writes one line for each connection that sets daxEndpoint while no dynamic segment of the
// served flag sets uses it. It does not refuse: an operator may add segments later. It speaks only against a complete
// read (see [Core.readComplete]) and once for each connection.
func (c *Core) warnUnusedAccelerators(ctx context.Context, current *flagruntime.Runtime) {
	if !c.readComplete(current) {
		return
	}

	used := current.SegmentConnections()

	for _, store := range c.segs.States() {
		if store.Accelerator == nil || !store.Accelerator.Configured || slices.Contains(used, store.Name) {
			continue
		}

		c.unusedDAX.mu.Lock()
		_, warned := c.unusedDAX.names[store.Name]

		if c.unusedDAX.names == nil {
			c.unusedDAX.names = map[string]struct{}{}
		}

		c.unusedDAX.names[store.Name] = struct{}{}
		c.unusedDAX.mu.Unlock()

		if !warned {
			c.log.LogAttrs(ctx, slog.LevelWarn, "daxEndpoint is set but no dynamic segment uses this connection",
				slog.String("connection", store.Name))
		}
	}
}

// readComplete tells that the runtime was built from the whole of what the sources hold: the first pull is complete,
// and the runtime is the newest generation of the flag data. What is wrong with a runtime of a partial read (a segments
// object that has not arrived yet, a flag file that has not been read yet) is not told: it may be gone next round.
func (c *Core) readComplete(current *flagruntime.Runtime) bool {
	status := c.data.Status()

	return status.Ready && current.Status != nil && current.Status.Generation >= status.Generation
}

// warnUnresolved writes one line when flags use segment names that no segments object of
// their flag set defines: such a name answers "not a member" for ever, which is nearly always a typo. It speaks only
// against a complete read (see [Core.readComplete]), and again only when the names change: a segments object that
// arrives after the flags that name it does not warn. The flag sets and names are bounded; names only.
func (c *Core) warnUnresolved(ctx context.Context, current *flagruntime.Runtime) {
	var total int

	var entries []string

	for _, name := range slices.Sorted(maps.Keys(current.Status.FlagSets)) {
		counts := current.Status.FlagSets[name].Segments
		if counts == nil || counts.Unresolved == 0 {
			continue
		}

		total += counts.Unresolved

		for _, segName := range counts.UnresolvedNames {
			entries = append(entries, name+"/"+segName)
		}
	}

	if !c.readComplete(current) {
		return
	}

	signature := strings.Join(entries, "\x00")

	c.unresolved.mu.Lock()
	same := c.unresolved.last == signature
	c.unresolved.last = signature
	c.unresolved.mu.Unlock()

	if total == 0 || same {
		return
	}

	c.log.LogAttrs(ctx, slog.LevelWarn,
		"flags use segment names that no segments object of their flag set defines: they answer not a member",
		slog.Int("unresolved", total),
		slog.Any("names", entries[:min(len(entries), maxLoggedUnresolved)]))
}

// collectStores remembers the stores in the order of their names, so that releasing the core closes them.
func (c *Core) collectStores(stores map[string]objectstore.ObjectStore) {
	for _, name := range slices.Sorted(maps.Keys(stores)) {
		c.stores = append(c.stores, stores[name])
	}
}

// startTimeoutOf is the start timeout of the file, the default when the file was not through the loader.
func startTimeoutOf(cfg *bootstrap.Config) time.Duration {
	if cfg.StartTimeout == nil {
		return bootstrap.DefaultStartTimeout
	}

	return time.Duration(*cfg.StartTimeout)
}

// warnInsecure says, once at the start, which ConfigMap connections have a kubeconfig file that turns the verification
// of the API server certificate off, and which MongoDB connections have the option that turns the verification of the
// server certificate off.
func (c *Core) warnInsecure(ctx context.Context) {
	for _, name := range slices.Sorted(maps.Keys(c.configMaps)) {
		if c.configMaps[name].InsecureTLS() {
			c.log.LogAttrs(ctx, slog.LevelWarn,
				"the kubeconfig file of the connection skips the verification of the API server certificate",
				slog.String("connection", name))
		}
	}

	for _, name := range slices.Sorted(maps.Keys(c.mongos)) {
		if c.mongos[name].InsecureTLS() {
			c.log.LogAttrs(ctx, slog.LevelWarn,
				"the connection skips the verification of the server certificate (tls.insecureSkipVerify)",
				slog.String("connection", name))
		}
	}
}

// elapsedClock is the clock of the window of a token bucket, which is elapsed time: the monotonic clock, unless a test
// injects one.
func elapsedClock(deps *Deps) func() time.Time {
	if deps.Now != nil {
		return deps.Now
	}

	return clock.Mono
}

// startupWaits are the connections of the file that ask the start to wait for their check (startup: wait).
func startupWaits(cfg *bootstrap.Config) map[string]bool {
	waits := map[string]bool{}

	for name := range cfg.Connections {
		if cfg.Connections[name].Startup() == bootstrap.StartupWait {
			waits[name] = true
		}
	}

	return waits
}

// inlineLimits are the bounds of server.inProcessEvaluation for the segments that are written into the rules of a flag.
func inlineLimits(cfg *bootstrap.Config) flagruntime.InlineLimits {
	var limits flagruntime.InlineLimits

	setting := &cfg.Server.InProcessEvaluation

	if size := setting.MaxInlinedSegmentSize; size != nil {
		if size.IDs != nil {
			limits.IDs = *size.IDs
		}

		if size.Bytes != nil {
			limits.Bytes = int(*size.Bytes)
		}
	}

	if setting.MaxInlinedFlagBytes != nil {
		limits.FlagBytes = int(*setting.MaxInlinedFlagBytes)
	}

	if setting.MaxInlinedFlagSetBytes != nil {
		limits.FlagSetBytes = int(*setting.MaxInlinedFlagSetBytes)
	}

	return limits
}
