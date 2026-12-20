package corehttp_test

import (
	"bytes"
	"cmp"
	"context"
	"fmt"
	"io"
	"log/slog"
	"maps"
	"net/http"
	"net/http/httptest"
	"os"
	"path/filepath"
	"strings"
	"sync"
	"sync/atomic"
	"testing"
	"time"

	"github.com/stretchr/testify/require"
	sdktrace "go.opentelemetry.io/otel/sdk/trace"

	"github.com/blackbirdworks/semaphore/exporter"
	"github.com/blackbirdworks/semaphore/flagspec"
	"github.com/blackbirdworks/semaphore/internal/relay/api"
	"github.com/blackbirdworks/semaphore/internal/relay/api/opentelemetry"
	"github.com/blackbirdworks/semaphore/internal/relay/bootstrap"
	"github.com/blackbirdworks/semaphore/internal/relay/corehttp"
	"github.com/blackbirdworks/semaphore/internal/relay/events"
	"github.com/blackbirdworks/semaphore/internal/relay/flagruntime"
	"github.com/blackbirdworks/semaphore/internal/relay/flagsource/objectstore"
	"github.com/blackbirdworks/semaphore/internal/relay/flagsource/polling"
	"github.com/blackbirdworks/semaphore/internal/relay/handler/ofrep"
	"github.com/blackbirdworks/semaphore/internal/relay/handler/semaphore"
	"github.com/blackbirdworks/semaphore/internal/relay/metric"
	"github.com/blackbirdworks/semaphore/internal/relay/relaycore"
	"github.com/blackbirdworks/semaphore/internal/relay/service/stream"
	"github.com/blackbirdworks/semaphore/modules/core/flagdef"
	"github.com/blackbirdworks/semaphore/modules/core/testhelpers/clocktest"
	"github.com/blackbirdworks/semaphore/pkgs/tracing"
)

const (
	// waitBound bounds the waits that are the budget of a call or a failure bound of a signal; the waits of the helpers
	// for the engine end with the test instead.
	waitBound   = 30 * time.Second
	tenantKey   = "tenant-key"
	adminKey    = "admin-key"
	connName    = "control"
	channelName = "stable"
	flagsObject = "flags-a"
	setsObject  = "sets"
	setName     = "tenant"
)

// flagsYAML is the flags of the equivalence tests: one of each type, a rule, a bucket, a disabled flag, a flag with a
// scheduled rollout that is over and one that is not started (the clock is frozen at 2025-06-15).
const flagsYAML = `
bool-flag:
  variations: {enabled: true, disabled: false}
  targeting:
    - {name: vip, query: 'tier eq "vip"', variation: enabled}
  defaultRule: {name: default, variation: disabled}
  metadata: {team: core, defaultValue: false, description: a boolean}
  trackEvents: true
string-flag:
  variations: {a: alpha, b: beta}
  defaultRule: {name: default, variation: a}
untracked-flag:
  variations: {a: alpha, b: beta}
  defaultRule: {name: default, variation: a}
  trackEvents: false
number-flag:
  variations: {low: 1, high: 42}
  targeting:
    - {name: big, query: 'size gt 10', variation: high}
  defaultRule: {name: default, variation: low}
json-flag:
  variations:
    on: {name: on, items: [1, 2], nested: {deep: true}}
    off: {name: off}
  defaultRule: {name: default, variation: on}
disabled-flag:
  disable: true
  variations: {a: 1, b: 2}
  defaultRule: {name: default, variation: a}
bucket-flag:
  variations: {a: a, b: b}
  defaultRule:
    name: default
    percentage: {a: 50, b: 50}
scheduled-over-flag:
  variations: {old: old, new: new}
  defaultRule: {name: default, variation: old}
  scheduledRollout:
    - date: 2022-01-01T00:00:00Z
      defaultRule: {name: default, variation: new}
scheduled-future-flag:
  variations: {old: old, new: new}
  defaultRule: {name: default, variation: old}
  scheduledRollout:
    - date: 2030-01-01T00:00:00Z
      defaultRule: {name: default, variation: new}
`

// isOpsPath says whether the ops listener serves the path: the admin API, the probes, the health, the info, the
// metrics, the profiler, the API documents and the manifest of the OpenFeature tooling.
func isOpsPath(path string) bool {
	for _, prefix := range []string{
		"/admin/", "/health", "/info", "/metrics", "/livez", "/readyz", "/startupz", "/debug/pprof", "/swagger",
		"/openfeature/",
	} {
		if strings.HasPrefix(path, prefix) {
			return true
		}
	}

	return false
}

// opsPort makes the server build the ops listener; the tests serve its handler themselves, nothing binds this port.
const opsPort = 1

// serve starts a server on the handler of the API server; the listener is open from the start.
func serve(tb testing.TB, srv *api.Server) string {
	tb.Helper()

	ts := httptest.NewServer(srv.Handler())
	tb.Cleanup(ts.Close)

	return ts.URL
}

// serveOps starts a server on the handler of the ops listener of the API server (health, probes, info, admin): the
// settings of the server must have an ops port.
func serveOps(tb testing.TB, srv *api.Server) string {
	tb.Helper()

	require.NotNil(tb, srv.OpsHandler(), "the server has no ops listener")

	ts := httptest.NewServer(srv.OpsHandler())
	tb.Cleanup(ts.Close)

	return ts.URL
}

// tickScheduler is the scheduler of the reader that the test drives: a round per tick, no timer.
type tickScheduler struct {
	entered chan struct{}
	release chan struct{}
}

func (s *tickScheduler) Wait(ctx context.Context, _ time.Duration, wake <-chan struct{}) error {
	s.entered <- struct{}{}

	select {
	case <-ctx.Done():
		return fmt.Errorf("tick scheduler: %w", ctx.Err())
	case <-s.release:
		return nil
	case <-wake:
		return nil
	}
}

// recorder is the exporter manager of the tests: it keeps the events it is given.
type recorder struct {
	exporter.NoDrops

	got chan *exporter.FeatureEvent
}

// QueueEvents adds the events one by one.
func (r *recorder) QueueEvents(batch []events.Event) { exporter.AddEach(r, batch) }

// AddEvent keeps the feature events: the exporters of the tests take no other type.
func (r *recorder) AddEvent(event events.Event) {
	if feature, ok := event.(*exporter.FeatureEvent); ok {
		r.got <- feature
	}
}

func (*recorder) Start()                     {}
func (*recorder) Stop(context.Context) error { return nil }

// v2 is a core on a file store, driven by the test, and the HTTP server on it.
type v2 struct {
	// source is what the HTTP layer reads: the core, or the engine of a raw rig.
	source corehttp.Source
	// handler is the handler of the API server that url serves, for a test that sends requests without a socket.
	handler http.Handler
	streams *corehttp.Streams
	rounds  chan flagruntime.RoundResult
	core    *relaycore.Core
	put     func(key string, data []byte)
	flags   map[string][]byte
	// segments are the segments objects that publish writes, by name.
	segments map[string][]byte
	// flagLines are more entries (YAML flow mappings, one per line) of the flags list of every flag set file that
	// publish writes: flag files that name a connection of their own.
	flagLines []string
	// flagsExt is the extension, and so the format, of the flag files that publish writes.
	flagsExt string
	ready    *corehttp.Readiness
	metrics  *metric.Metrics
	// written is what the last write left in the store, by key.
	written map[string][]byte
	events  *recorder
	// usage keeps the usage records that the exporter of event type usage was given.
	usage *usageRecorder
	sched *tickScheduler
	dir   string
	// client sends the requests of the rig: its own transport, so that a server that closes the idle connections of
	// http.DefaultTransport (httptest.Server.Close does) cannot break a request of a test that runs in parallel.
	client *http.Client
	url    string
	// opsURL is the base URL of the ops listener: health, probes, info and the admin API.
	opsURL string
	// base is the bootstrap file without its admin keys.
	base string
	sets []flagspec.FlagSet
	// awaited is the last generation that a wait saw the engine apply.
	awaited uint64
	gen     uint64
}

// serverFor is the base URL of the listener that serves the path.
func (rig *v2) serverFor(path string) string {
	if isOpsPath(path) {
		return rig.opsURL
	}

	return rig.url
}

// publish writes the flag files and the flag set files: the relay finds them on its next pass.
func (rig *v2) publish(tb testing.TB) {
	tb.Helper()

	if rig.write(tb) {
		rig.gen++
	}
}

// write puts the flag files and the flag set files in the store. It tells whether a file differs from what the last
// write left: a generation moves only with content, so only then does the relay count a new one.
func (rig *v2) write(tb testing.TB) bool {
	tb.Helper()

	changed := false
	kept := map[string]struct{}{}

	put := func(key string, data []byte) {
		kept[key] = struct{}{}

		// a file is written when it differs: the same bytes written again would move the modification time, and with it
		// the date of every flag set that the file belongs to
		if !bytes.Equal(rig.written[key], data) {
			changed = true
			rig.written[key] = data

			rig.put(key, data)
		}
	}

	for name, data := range rig.flags {
		put("flags/"+name+"."+rig.flagsExt, data)
	}

	for name, data := range rig.segments {
		put("segments/"+name+".yaml", data)
	}

	for i := range rig.sets {
		set := &rig.sets[i]

		put("flagsets/"+set.Name+".yaml", []byte(rig.flagSetDoc(set)))
	}

	// a file that the rig no longer has is removed from the store
	for key := range rig.written {
		if _, ok := kept[key]; !ok {
			require.NoError(tb, os.Remove(filepath.Join(rig.dir, key)))
			delete(rig.written, key)

			changed = true
		}
	}

	return changed
}

// flagSetDoc is the flag set file of the set: its flag files, then the entries of flagLines, and its segments files.
func (rig *v2) flagSetDoc(set *flagspec.FlagSet) string {
	var doc strings.Builder

	_, _ = doc.WriteString("name: " + set.Name + "\n")

	if len(set.APIKeys) > 0 {
		_, _ = doc.WriteString("apiKeys: [" + strings.Join(set.APIKeys, ", ") + "]\n")
	}

	_, _ = doc.WriteString("flags:\n")

	for _, source := range set.Sources {
		_, _ = doc.WriteString("  - {key: flags/" + source + "." + rig.flagsExt + "}\n")
	}

	for _, line := range rig.flagLines {
		_, _ = doc.WriteString("  - " + line + "\n")
	}

	if len(set.SegmentSources) > 0 {
		_, _ = doc.WriteString("segments:\n")

		for _, source := range set.SegmentSources {
			_, _ = doc.WriteString("  - {key: segments/" + source + ".yaml}\n")
		}
	}

	return doc.String()
}

// refreshWithoutChange writes the files and asks the relay for a pass, for content that the relay must not take as a
// new generation (a flag file that fails the checks keeps the last good one): the pass and the decision of the engine
// are over when it returns, whatever the content did.
func (rig *v2) refreshWithoutChange(tb testing.TB) {
	tb.Helper()

	rig.write(tb)

	ctx, cancel := context.WithCancel(tb.Context())
	defer cancel()

	res, err := rig.core.Refresh(ctx)
	require.NoError(tb, err, "the pass without a change did not end")
	require.False(tb, res.Poll.Changed, "the pass leaves the generation as it was")
}

// poll ticks the reader once, waits for its round to end and for the engine to apply the generation.
func (rig *v2) poll(tb testing.TB) {
	tb.Helper()

	ctx, cancel := context.WithCancel(tb.Context())
	defer cancel()

	select {
	case rig.sched.release <- struct{}{}:
	case <-ctx.Done():
		require.FailNow(tb, "the reader was not waiting for a tick", "no tick was taken before the test ended")
	}

	rig.settle(tb)

	// a pass that finds no new content makes no generation: there is nothing to wait for
	if rig.gen > rig.awaited {
		rig.awaitGeneration(tb, rig.gen)
	}

	rig.awaitPassesHandled(tb)
}

// settle waits until the reader ended a round and waits for its next tick.
func (rig *v2) settle(tb testing.TB) {
	tb.Helper()

	ctx, cancel := context.WithCancel(tb.Context())
	defer cancel()

	select {
	case <-rig.sched.entered:
	case <-ctx.Done():
		require.FailNow(tb, "the reader did not end its round", "no round ended before the test ended")
	}
}

// awaitRound receives the next round of the engine. The wait has no wall-clock bound (a slow machine is not a failure):
// it ends with the context of the test, and a round that never comes ends the run at the test timeout, with the
// goroutines in the dump. The message says what was awaited.
func (rig *v2) awaitRound(ctx context.Context, tb testing.TB, msg string) flagruntime.RoundResult {
	tb.Helper()

	select {
	case res := <-rig.rounds:
		return res
	case <-ctx.Done():
		require.FailNow(tb, msg, "nothing matched before the test ended")
	}

	return flagruntime.RoundResult{}
}

// awaitGeneration waits for the engine to apply the generation. A round that rejects the generation fails the test at
// once with the reason of the engine. There is no wall-clock bound: the first load of a large file under the race
// detector on a busy runner takes as long as it takes, and a hang ends with the timeout of go test and its goroutine
// dump.
func (rig *v2) awaitGeneration(tb testing.TB, gen uint64) {
	tb.Helper()

	for res := range rig.rounds {
		if res.Generation != gen {
			continue
		}

		switch res.Outcome {
		case flagruntime.OutcomeApplied:
			rig.awaited = max(rig.awaited, gen)
			rig.awaitPassesHandled(tb)

			return
		case flagruntime.OutcomeRejected:
			require.FailNow(tb, "the engine rejected the generation",
				"generation %d: %s: %s", gen, res.Code, res.Detail)
		case flagruntime.OutcomeIgnored:
		}
	}
}

// newV2 serves flagsYAML from a core on a directory, behind the HTTP server of the core.
func newV2(tb testing.TB) *v2 {
	tb.Helper()

	return newV2With(tb, &v2Options{})
}

// v2Options shape a v2 rig: a cache directory, and a cold start (nothing is written, so the first poll finds no
// manifest). dir is the store directory; empty makes a new one.
type v2Options struct {
	tracer     *sdktrace.TracerProvider
	otel       *opentelemetry.OtelService
	logger     *slog.Logger
	listPanics *atomic.Bool
	usage      *usageOptions
	beforeSwap func(*flagruntime.Runtime) error
	secrets    bootstrap.LoadOptions
	// parseSecrets is how the bootstrap file is read (the environment that its fromEnv values come from).
	parseSecrets  bootstrap.LoadOptions
	dir           string
	cacheDir      string
	connections   string
	extra         string
	moreSources   string
	flags         string
	flagsExt      string
	streamOpts    []stream.Option
	trustedCaller bool
	// serverClock leaves the clock of an evaluation to the server: the currentDateTime of a request is removed (the
	// default of the server); otherwise the rig allows it, as the tests of the schedules send it.
	serverClock bool
	cold        bool
	noAdminKeys bool
	noExporters bool
	down        bool
	raw         bool
	bulkNames   bool
}

// usageOptions drive the usage windows of a rig: the clock of the instants (nil is the clock of the package) and the
// ticks that end a window.
type usageOptions struct {
	// now is the clock of the core: the instants of the answers and the end of each window.
	now func() time.Time
	// ticks ends a window at each value sent; nil makes none.
	ticks chan time.Time
	// flushInterval is the flushInterval of the exporter of usage records, empty for the default.
	flushInterval string
	// more is more lines of the exporters block, indented by two spaces.
	more string
}

// newV2With is [newV2] with options.
func newV2With(tb testing.TB, opts *v2Options) *v2 {
	tb.Helper()

	return buildV2(tb, opts, nil)
}

// exportersYAML is the exporters section of the bootstrap: the log exporter and the usage exporters, or nothing.
func (o *v2Options) exportersYAML() string {
	if o.noExporters {
		return ""
	}

	return "exporters:\n  tracked: {kind: log}\n" + o.usage.exporters()
}

// buildV2 is [newV2With] with the manager of the exporters of the core; nil gives the recorder of the rig.
func buildV2(tb testing.TB, opts *v2Options, newManager events.NewManagerFunc) *v2 {
	tb.Helper()

	dir := opts.dir
	if dir == "" {
		dir = filepath.Join(tb.TempDir(), "control")
	}

	require.NoError(tb, os.MkdirAll(dir, 0o750))

	var (
		writes   = map[string]int{}
		writesMu sync.Mutex
	)

	rig := &v2{
		sched:    &tickScheduler{entered: make(chan struct{}, 64), release: make(chan struct{})},
		rounds:   make(chan flagruntime.RoundResult, 256),
		events:   &recorder{got: make(chan *exporter.FeatureEvent, 256)},
		usage:    &usageRecorder{got: make(chan *exporter.UsageEvent, 1<<16)},
		written:  map[string][]byte{},
		streams:  corehttp.NewStreams(context.Background(), opts.streamOpts...),
		dir:      dir,
		flags:    map[string][]byte{flagsObject: []byte(flagsYAML)},
		flagsExt: cmp.Or(opts.flagsExt, "yaml"),
		sets:     []flagspec.FlagSet{{Name: setName, Sources: []string{flagsObject}, APIKeys: []string{tenantKey}}},
		put: func(key string, data []byte) {
			path := filepath.Join(dir, key)
			require.NoError(tb, os.MkdirAll(filepath.Dir(path), 0o750))
			require.NoError(tb, os.WriteFile(path, data, 0o600))

			// a fixed modification time, one second later for each write of a key: the dates that the relay
			// shows come from the store, so they are the same in every run
			writesMu.Lock()
			mtime := clocktest.Instant().Add(time.Duration(writes[key]) * time.Second)
			writes[key]++
			writesMu.Unlock()

			require.NoError(tb, os.Chtimes(path, mtime, mtime))
		},
	}

	tb.Cleanup(func() {
		ctx, cancel := context.WithTimeout(context.Background(), waitBound)
		defer cancel()

		require.NoError(tb, rig.streams.Close(ctx))
	})

	if opts.flags != "" {
		rig.flags[flagsObject] = []byte(opts.flags)
	}

	if opts.down {
		require.NoError(tb, os.Chmod(dir, 0o000))
		tb.Cleanup(func() { _ = os.Chmod(dir, 0o750) })
	}

	if !opts.cold && !opts.raw {
		rig.publish(tb)
	}

	stateLine := ""
	if opts.cacheDir != "" {
		stateLine = "cacheDir: " + opts.cacheDir + "\n"
	}

	exportersLine := opts.exportersYAML()

	rig.base = "version: 2\nconnections:\n  " + connName + ": {type: file, path: " + dir + "}\n" + opts.connections +
		"flagSets:\n  sources:\n    - {connection: " + connName + ", prefix: flagsets/}\n" + opts.moreSources +
		"  jitter: 0\n" + stateLine + exportersLine

	adminLine := "auth:\n  adminKeys: [" + adminKey + "]\n"
	if opts.noAdminKeys {
		adminLine = ""
	}

	doc := "version: 2\nconnections:\n  " + connName + ": {type: file, path: " + dir + "}\n" + opts.connections +
		"flagSets:\n  sources:\n    - {connection: " + connName + ", prefix: flagsets/}\n" + opts.moreSources +
		"  jitter: 0\n" + stateLine + exportersLine +
		adminLine + opts.extra

	cfg, err := bootstrap.Parse([]byte(doc), nil, opts.parseSecrets)
	require.NoError(tb, err)

	if newManager == nil {
		newManager = func(name string, _ exporter.Config, _ *slog.Logger) events.EventManager {
			if name == "usage" {
				return rig.usage
			}

			return rig.events
		}
	}

	metrics, err := metric.NewMetrics(metric.MetricsOpts{EnableBulkMetricFlagNames: opts.bulkNames, Version: ""})
	require.NoError(tb, err)

	rig.metrics = metrics

	// The engine takes the latest content only: a first look that ends while the round of the bootstrap file is still
	// to run would be taken in the same round, and the rounds of the test would be counted one short. The first look
	// waits for that round, so that every round of the rig is one of its own.
	var bootRound sync.Once

	firstLook := make(chan struct{})

	deps := &relaycore.Deps{
		Registerer: metrics.Registry,
		Secrets:    opts.secrets,
		Logger:     opts.logger,
		Scheduler:  rig.sched,
		Broadcast:  rig.streams.Broadcast,
		NewManager: newManager,
		Hooks: flagruntime.Hooks{
			AfterRound: func(res flagruntime.RoundResult) {
				rig.rounds <- res

				// the first round is the one of the bootstrap file: the first look at the store waits for it
				bootRound.Do(func() { close(firstLook) })
			},
			BeforeSwap: opts.beforeSwap,
		},
		TunePolling: func(cfg *polling.Config) {
			cfg.Concurrency = 1

			holdFirstLook(cfg, firstLook)
			panicWhileSet(cfg, opts.listPanics)
		},
	}

	opts.usage.tune(deps)

	var serverOpts []api.Option

	if opts.tracer != nil {
		deps.Tracing = tracing.New(opts.tracer, nil, nil)
		serverOpts = append(serverOpts, api.WithTracing(opts.tracer, deps.Tracing.Propagator))
	}

	if opts.otel != nil {
		deps.Tracing = opts.otel.Providers()
		serverOpts = append(serverOpts, api.WithTracing(opts.otel.TracerProvider(), deps.Tracing.Propagator))
	}

	ctx, cancel := context.WithCancel(tb.Context())

	core, err := relaycore.New(ctx, cfg, deps)
	require.NoError(tb, err)

	rig.core = core
	done := make(chan error, 1)

	go func() { done <- core.Run(ctx) }()

	tb.Cleanup(func() {
		cancel()

		stop, stopCancel := context.WithTimeout(context.Background(), waitBound)
		defer stopCancel()

		require.NoError(tb, core.Shutdown(stop))
	})

	rig.settle(tb)

	rig.source = core

	if opts.raw {
		rig.source = rig.rawSource(ctx, tb, cfg)
	}

	rig.awaitStart(tb, opts)

	rig.ready = corehttp.NewReadiness(core, corehttp.WaitForSegmentStores(cfg.EffectiveWaitForStores()))

	srv, err := corehttp.New(rig.source, &corehttp.Config{
		Settings: &api.Settings{
			InProcessEvaluation: true,
			// the tests of the schedules send the date of the evaluation, the server with the setting off drops it
			AllowContextDateTime:     !opts.serverClock,
			MonitoringPort:           opsPort,
			Telemetry:                opentelemetry.Settings{TrustedCaller: opts.trustedCaller},
			Version:                  "",
			Mode:                     "",
			Host:                     "",
			MonitoringHost:           nil,
			UnixSocketMode:           nil,
			UnixSocketPath:           "",
			WebsocketAllowedOrigins:  nil,
			TLS:                      nil,
			MonitoringTLS:            nil,
			OfrepEventStream:         ofrep.EventStream{},
			ValidateFlags:            semaphore.ValidateFlagsLimits{},
			EvaluationMaxBodyBytes:   0,
			CollectorMaxBodyBytes:    0,
			ConfigSyncMinInterval:    0,
			CollectorMaxEvents:       0,
			DisableSSE:               false,
			DisableWebsocket:         false,
			WebsocketPingInterval:    0,
			Port:                     0,
			EnableH2C:                false,
			Debug:                    false,
			Swagger:                  false,
			Pprof:                    false,
			ExposeLegacyMetrics:      false,
			DisableVersionHeader:     false,
			DisableSemaphoreMetadata: false,
		},
		Streams:        rig.streams,
		Metrics:        metrics,
		Readiness:      rig.ready,
		SpanAttributes: cfg.Observability.Tracing.SpanAttributes.Lists(),
		SpanRefusals:   cfg.Observability.Tracing.SpanAttributes.Refusals(),
		Usage:          core.Usage(),
		UsageStore:     core.UsageReaders(),
	}, serverOpts...)
	require.NoError(tb, err)

	rig.client = testClient(tb)
	rig.url = serve(tb, &srv)
	rig.opsURL = serveOps(tb, &srv)
	rig.handler = srv.Handler()

	return rig
}

// holdFirstLook makes the stores that can list wait for open before their first look.
func holdFirstLook(cfg *polling.Config, open <-chan struct{}) {
	for name, backend := range cfg.Backends {
		if backend.Lister == nil {
			continue // a store that cannot list (DynamoDB) has no first look to hold
		}

		backend.Lister = &heldLister{Lister: backend.Lister, open: open}
		cfg.Backends[name] = backend
	}
}

// panicMarker is the value of the panic of a [panicLister]; no answer of the relay may carry it.
const panicMarker = "marker-of-the-panic-value"

// panicLister is a lister that panics while on is true.
type panicLister struct {
	objectstore.Lister

	on *atomic.Bool
}

// List panics while on is true, else lists.
func (p *panicLister) List(ctx context.Context, req objectstore.ListRequest) (objectstore.ListPage, error) {
	if p.on.Load() {
		panic(panicMarker)
	}

	got, err := p.Lister.List(ctx, req)
	if err != nil {
		return got, fmt.Errorf("list: %w", err)
	}

	return got, nil
}

// panicWhileSet makes the stores that can list panic while active is true; nil changes nothing.
func panicWhileSet(cfg *polling.Config, active *atomic.Bool) {
	if active == nil {
		return
	}

	for name, backend := range cfg.Backends {
		if backend.Lister == nil {
			continue
		}

		backend.Lister = &panicLister{Lister: backend.Lister, on: active}
		cfg.Backends[name] = backend
	}
}

// testClient returns an HTTP client with a transport of its own, closed when the test ends.
func testClient(tb testing.TB) *http.Client {
	tb.Helper()

	transport := &http.Transport{}

	tb.Cleanup(transport.CloseIdleConnections)

	return &http.Client{Transport: transport}
}

// do sends a request with the headers and returns the status, the headers and the body.
func do(tb testing.TB, method, url, body string, headers http.Header) (int, http.Header, []byte) {
	tb.Helper()

	var reader io.Reader = http.NoBody
	if body != "" {
		reader = strings.NewReader(body)
	}

	req, err := http.NewRequestWithContext(tb.Context(), method, url, reader)
	require.NoError(tb, err)

	maps.Copy(req.Header, headers)

	resp, err := testClient(tb).Do(req)
	require.NoError(tb, err)

	defer func() { require.NoError(tb, resp.Body.Close()) }()

	out, err := io.ReadAll(resp.Body)
	require.NoError(tb, err)

	return resp.StatusCode, resp.Header, out
}

// awaitRejected waits for the engine to reject the generation.
func (rig *v2) awaitRejected(tb testing.TB, gen uint64) {
	tb.Helper()

	ctx, cancel := context.WithCancel(tb.Context())
	defer cancel()

	for {
		res := rig.awaitRound(ctx, tb, fmt.Sprintf("no round rejected generation %d", gen))
		if res.Outcome == flagruntime.OutcomeRejected && res.Generation == gen {
			return
		}
	}
}

// setAdmin reloads the bootstrap file with the admin keys and waits for the engine to apply it.
func (rig *v2) setAdmin(tb testing.TB, keys string) {
	tb.Helper()

	cfg, err := bootstrap.Parse([]byte(rig.base+"auth:\n  adminKeys: ["+keys+"]\n"), nil, bootstrap.LoadOptions{
		LookupEnv:          nil,
		ReadFile:           nil,
		AllowInlineSecrets: false,
		SkipRelayChecks:    false,
	})
	require.NoError(tb, err)
	require.NoError(tb, rig.core.Reload(cfg))

	ctx, cancel := context.WithCancel(tb.Context())
	defer cancel()

	for {
		res := rig.awaitRound(ctx, tb, "no round applied the bootstrap file")
		if res.Outcome == flagruntime.OutcomeApplied && !res.ContentApplied {
			return
		}
	}
}

// logBuffer is a log destination that several goroutines write.
type logBuffer struct {
	buf bytes.Buffer
	mu  sync.Mutex
}

func (b *logBuffer) Write(p []byte) (int, error) {
	b.mu.Lock()
	defer b.mu.Unlock()

	got, err := b.buf.Write(p)
	if err != nil {
		return got, fmt.Errorf("write: %w", err)
	}

	return got, nil
}

func (b *logBuffer) String() string {
	b.mu.Lock()
	defer b.mu.Unlock()

	return b.buf.String()
}

// awaitStart waits for what the start of the rig brings: nothing but the bootstrap round of a raw rig, generation 1 of
// the files of a warm start, and for a cold start with no cache directory the first pass of a store without files.
func (rig *v2) awaitStart(tb testing.TB, opts *v2Options) {
	tb.Helper()

	switch {
	case opts.listPanics != nil && opts.listPanics.Load():
		// the first pass panics: there is no generation to wait for
	case opts.raw:
		ctx, cancel := context.WithCancel(tb.Context())
		defer cancel()

		rig.awaitRound(ctx, tb, "the engine did not run the bootstrap round")
	case !opts.cold:
		rig.awaitGeneration(tb, 1)
	case opts.cacheDir == "":
		// a store without files is ready and empty: the first pass makes generation 1 of no flag set
		rig.awaitGeneration(tb, 1)

		rig.gen = 1
	}
}

// rawSource is the core of the rig with the engine of its own: the engine is given the flags as the content of a
// generation, the way the flag data hands it, but without the checks of the flag data.
type rawSource struct {
	*relaycore.Core

	holder *flagruntime.Holder
	eval   *flagruntime.Evaluator
}

func (s rawSource) Holder() *flagruntime.Holder { return s.holder }

func (s rawSource) Evaluator() *flagruntime.Evaluator { return s.eval }

// rawSource starts the engine of a raw rig and submits the flags of the rig to it as generation 1.
func (rig *v2) rawSource(ctx context.Context, tb testing.TB, cfg *bootstrap.Config) rawSource {
	tb.Helper()

	svc := flagdef.NewService()
	tb.Cleanup(svc.Close)

	holder := flagruntime.NewHolder()
	eng := flagruntime.NewEngine(nil, svc, holder, flagruntime.WithInitialBootstrap(cfg))
	eval := flagruntime.NewEvaluator(svc, &flagruntime.EvaluatorConfig{
		TrackEvent:                  func(event *exporter.FeatureEvent) { rig.core.Collect(event) },
		EvaluationContextEnrichment: nil,
		FlagSetEnrichment:           nil,
		Environment:                 "",
		DisableSemaphoreMetadata:    false,
	})

	runCtx, cancel := context.WithCancel(ctx)
	done := make(chan struct{})

	go func() {
		defer close(done)

		eng.Run(runCtx)
	}()

	tb.Cleanup(func() {
		cancel()
		<-done
	})

	eng.Reload(cfg)

	doc, err := flagspec.MarshalFlagSet(&flagspec.FlagSetFile{FlagSets: rig.sets})
	require.NoError(tb, err)

	objects := map[string]flagruntime.Object{
		setsObject: {Kind: flagruntime.KindFlagSets, Format: flagspec.FormatYAML, Bytes: doc},
	}

	for name, data := range rig.flags {
		objects[name] = flagruntime.Object{Kind: flagruntime.KindFlags, Format: rig.flagsExt, Bytes: data}
	}

	eng.Submit(&flagruntime.Content{Objects: objects, Generation: 1, Revision: 1})

	awaitCtx, awaitCancel := context.WithTimeout(ctx, waitBound)
	defer awaitCancel()

	reload, err := eng.Await(awaitCtx, 1)
	require.NoError(tb, err)
	require.Equal(tb, flagruntime.OutcomeApplied, reload.Outcome, "the engine applies the raw generation")

	return rawSource{Core: rig.core, holder: holder, eval: eval}
}

// heldLister is a lister whose listings wait until open is closed (or the request ends).
type heldLister struct {
	objectstore.Lister

	open <-chan struct{}
}

// List waits for the gate, then lists.
func (h *heldLister) List(ctx context.Context, req objectstore.ListRequest) (objectstore.ListPage, error) {
	select {
	case <-h.open:
	case <-ctx.Done():
		return objectstore.ListPage{}, fmt.Errorf("held listing: %w", ctx.Err())
	}

	got, err := h.Lister.List(ctx, req)
	if err != nil {
		return got, fmt.Errorf("list: %w", err)
	}

	return got, nil
}

// awaitPassesHandled waits until the flag data has handled the end of every pass that it applied: the generation is
// applied before the pass is counted as seen (/info shows both, passes and passesSeen), so a test that reads /info
// right after the generation would read one pass behind.
func (rig *v2) awaitPassesHandled(tb testing.TB) {
	tb.Helper()

	require.Eventually(tb, func() bool {
		data := rig.core.Status().FlagSources.Data

		return data.PassesSeen >= data.Passes
	}, waitBound, time.Millisecond, "the flag data did not handle the end of the pass")
}
