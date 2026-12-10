package relaycore_test

import (
	"bytes"
	"context"
	"fmt"
	"log/slog"
	"net/http"
	"net/http/httptest"
	"os"
	"path/filepath"
	"runtime/pprof"
	"strings"
	"sync"
	"testing"
	"time"

	"github.com/prometheus/client_golang/prometheus"
	"github.com/stretchr/testify/assert"
	"github.com/stretchr/testify/require"

	"github.com/blackbirdworks/semaphore/exporter"
	"github.com/blackbirdworks/semaphore/flagspec"
	"github.com/blackbirdworks/semaphore/internal/connection"
	"github.com/blackbirdworks/semaphore/internal/relay/bootstrap"
	"github.com/blackbirdworks/semaphore/internal/relay/events"
	"github.com/blackbirdworks/semaphore/internal/relay/flagruntime"
	"github.com/blackbirdworks/semaphore/internal/relay/flagsource/objectstore"
	"github.com/blackbirdworks/semaphore/internal/relay/relaycore"
	"github.com/blackbirdworks/semaphore/internal/relay/segmentobs"
	"github.com/blackbirdworks/semaphore/internal/relay/segmentstore"
	"github.com/blackbirdworks/semaphore/internal/relay/segmentstore/redisdial"
	"github.com/blackbirdworks/semaphore/internal/relay/service"
	"github.com/blackbirdworks/semaphore/internal/statedir"
	"github.com/blackbirdworks/semaphore/internal/testsecret"
)

const (
	deadURL   = "http://127.0.0.1:1"
	canaryKey = "AKIA-CANARY-ACCESS-KEY"
)

// hookServer is the endpoint of the webhook notifier: every call is signalled on the channel.
func hookServer(t *testing.T) (string, <-chan struct{}) {
	t.Helper()

	calls := make(chan struct{}, 64)
	srv := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, _ *http.Request) {
		calls <- struct{}{}

		w.WriteHeader(http.StatusOK)
	}))
	t.Cleanup(srv.Close)

	return srv.URL, calls
}

func twoSets(t *testing.T, put func(string, []byte)) *publication {
	t.Helper()

	return &publication{
		t: t, put: put,
		flags: map[string][]byte{objA: flagsYAML(1), objB: flagsYAML(2)},
		sets: []flagspec.FlagSet{
			{Name: "one", Sources: []string{objA}, APIKeys: []string{"key-one"}},
			{Name: "two", Sources: []string{objB}, APIKeys: []string{"key-two"}},
		},
	}
}

// The collector of the events is registered once and removed at shutdown.
func TestCollectorLifecycle(t *testing.T) {
	t.Parallel()

	dir := t.TempDir()
	opts := secretOptions(map[string]string{hookEnv: deadURL})
	registry := prometheus.NewRegistry()
	deps := &relaycore.Deps{Secrets: opts, Registerer: registry}

	first, err := relaycore.New(t.Context(), parse(t, fileDoc(dir, ""), opts), deps)
	require.NoError(t, err)

	_, err = relaycore.New(t.Context(), parse(t, fileDoc(dir, ""), opts), deps)

	var built *relaycore.BuildError

	require.ErrorAs(t, err, &built)
	assert.Equal(t, "observability.metrics", built.Path)

	require.NoError(t, first.Shutdown(t.Context()))

	second, err := relaycore.New(t.Context(), parse(t, fileDoc(dir, ""), opts), deps)
	require.NoError(t, err, "the first core unregistered its collector")
	require.NoError(t, second.Shutdown(t.Context()))
}

// The series of the segment resolvers are registered by the core and removed at its shutdown; a registry that already
// holds them is not a failure of the core, which says so in the log.
func TestSegmentSeriesLifecycle(t *testing.T) {
	t.Parallel()

	dir := t.TempDir()
	opts := secretOptions(map[string]string{hookEnv: deadURL})
	registry := prometheus.NewRegistry()

	core, err := relaycore.New(t.Context(), parse(t, fileDoc(dir, ""), opts), &relaycore.Deps{
		Secrets: opts, Registerer: registry,
	})
	require.NoError(t, err)

	require.Error(t, registry.Register(segmentobs.New(segmentobs.Options{})), "the core holds the series")
	require.NoError(t, core.Shutdown(t.Context()))
	require.NoError(t, registry.Register(segmentobs.New(segmentobs.Options{})), "the core removed them")

	var logs bytes.Buffer

	core, err = relaycore.New(t.Context(), parse(t, fileDoc(dir, ""), opts), &relaycore.Deps{
		Secrets: opts, Registerer: registry, Logger: slog.New(slog.NewJSONHandler(&logs, nil)),
	})
	require.NoError(t, err, "series that are already registered do not fail the core")
	require.NoError(t, core.Shutdown(t.Context()))

	assert.Contains(t, logs.String(), "the segment series are not registered")
}

// An applied generation whose flags use a segment name that no segments object defines writes one WARN line with the
// flag set and the name, and nothing else of the flag.
func TestUnresolvedSegmentsAreWarned(t *testing.T) {
	t.Parallel()

	dir := t.TempDir()
	opts := secretOptions(map[string]string{hookEnv: deadURL})
	deps, harness := newDeps(t, opts)

	var logs syncBuffer

	deps.Logger = slog.New(slog.NewJSONHandler(&logs, nil))

	publication := twoSets(t, filePut(t, dir))
	publication.flags[objA] = []byte(`
` + flagName + `:
  variations: {on: true, off: false}
  targeting:
    - {name: m, query: 'targetingKey in segment("ghost")', variation: on}
  defaultRule: {name: default, variation: off}
`)
	publication.publish()

	harness.start(t, parse(t, fileDoc(dir, ""), opts), deps)
	harness.settle(t)
	harness.awaitGeneration(t, 1)

	out := logs.String()

	assert.Contains(t, out, "no segments object of their flag set defines")
	assert.Contains(t, out, `"names":["one/ghost"]`)
	assert.Contains(t, out, `"unresolved":1`)
}

func TestLifecycle(t *testing.T) {
	t.Parallel()

	t.Run("run then shutdown leaves no goroutine", func(t *testing.T) {
		t.Parallel()

		dir, state := t.TempDir(), filepath.Join(t.TempDir(), "state")
		opts := secretOptions(map[string]string{hookEnv: deadURL})
		cfg := parse(t, fileDoc(dir, state), opts)
		twoSets(t, filePut(t, dir)).publish()

		deps, harness := newDeps(t, opts)
		label := t.Name()

		pprof.Do(t.Context(), pprof.Labels("relaycore-test", label), func(ctx context.Context) {
			core, err := relaycore.New(ctx, cfg, deps)
			require.NoError(t, err)

			done := make(chan error, 1)

			go func() { done <- core.Run(ctx) }()

			harness.settle(t)
			assert.NotEmpty(
				t,
				goroutinesLabelled("relaycore-test", label),
				"the label reaches the goroutines of the core",
			)
			require.NoError(t, core.Shutdown(ctx))
			require.NoError(t, awaitResult(t, done))
		})

		assert.Empty(t, settledGoroutines("relaycore-test", label))
	})

	t.Run("shutdown without run", func(t *testing.T) {
		t.Parallel()

		dir := t.TempDir()
		opts := secretOptions(map[string]string{hookEnv: deadURL})
		cfg := parse(t, fileDoc(dir, ""), opts)
		label := t.Name()

		pprof.Do(t.Context(), pprof.Labels("relaycore-test", label), func(ctx context.Context) {
			core, err := relaycore.New(ctx, cfg, &relaycore.Deps{Secrets: opts})
			require.NoError(t, err)

			require.NoError(t, core.Shutdown(ctx))
			require.ErrorIs(t, core.Run(ctx), relaycore.ErrClosed)
			require.ErrorIs(t, core.Reload(cfg), relaycore.ErrClosed)
		})

		assert.Empty(t, settledGoroutines("relaycore-test", label))
	})

	t.Run("double shutdown and double run", func(t *testing.T) {
		t.Parallel()

		dir := t.TempDir()
		opts := secretOptions(map[string]string{hookEnv: deadURL})
		deps, harness := newDeps(t, opts)
		twoSets(t, filePut(t, dir)).publish()

		harness.start(t, parse(t, fileDoc(dir, ""), opts), deps)
		harness.settle(t)

		require.ErrorIs(t, harness.core.Run(t.Context()), relaycore.ErrAlreadyRunning)
		require.NoError(t, harness.core.Shutdown(t.Context()))
		require.NoError(t, harness.core.Shutdown(t.Context()))
		harness.awaitRun(t)
	})

	t.Run("run ends with its context and shutdown still drains", func(t *testing.T) {
		t.Parallel()

		dir := t.TempDir()
		opts := secretOptions(map[string]string{hookEnv: deadURL})
		deps, harness := newDeps(t, opts)
		twoSets(t, filePut(t, dir)).publish()

		harness.start(t, parse(t, fileDoc(dir, ""), opts), deps)
		harness.settle(t)
		harness.cancel()

		harness.awaitRun(t)
		require.NoError(t, harness.core.Shutdown(t.Context()))
	})

	t.Run("shutdown is bounded by its context and cleans up after the loops", func(t *testing.T) {
		t.Parallel()

		dir, state := t.TempDir(), filepath.Join(t.TempDir(), "state")
		opts := secretOptions(map[string]string{hookEnv: deadURL})
		deps, harness := newDeps(t, opts)
		registry := prometheus.NewRegistry()
		deps.Registerer = registry

		twoSets(t, filePut(t, dir)).publish()

		// the engine is held in its first round, so the loops cannot end
		entered, release := make(chan struct{}, 1), make(chan struct{})

		var open sync.Once

		deps.Hooks.AfterRound = func(flagruntime.RoundResult) {
			select {
			case entered <- struct{}{}:
			default:
			}

			<-release
		}

		harness.wantShutdownErr = relaycore.ErrNotDrained
		harness.start(t, parse(t, fileDoc(dir, state), opts), deps)
		// registered after the start, so it runs before the shutdown of the cleanup: the gate opens first
		t.Cleanup(func() { open.Do(func() { close(release) }) })

		select {
		case <-entered:
		case <-time.After(waitBound):
			require.FailNow(t, "the engine did not reach its first round")
		}

		expired, cancel := context.WithCancel(t.Context())
		cancel()

		label := t.Name()

		var err error

		pprof.Do(t.Context(), pprof.Labels("relaycore-test", label), func(context.Context) {
			err = harness.core.Shutdown(expired)
		})

		require.ErrorIs(t, err, relaycore.ErrNotDrained)
		require.ErrorIs(t, err, context.Canceled)

		// the loops are held: the cache directory is still locked and the collector registered
		_, err = relaycore.New(t.Context(), parse(t, fileDoc(dir, state), opts), deps)

		var built *relaycore.BuildError

		require.ErrorAs(t, err, &built)
		assert.Equal(t, "observability.metrics", built.Path)

		open.Do(func() { close(release) })
		harness.awaitRun(t)

		// the first result stands for every later call, which waits for the cleanup within its own context
		require.ErrorIs(t, harness.core.Shutdown(t.Context()), relaycore.ErrNotDrained)
		assert.Empty(t, settledGoroutines("relaycore-test", label), "the cleanup goroutine ended")

		// the cleanup ran: the registry takes a new collector, and the cache directory opens again
		again, err := relaycore.New(t.Context(), parse(t, fileDoc(dir, state), opts), deps)
		require.NoError(t, err)

		assert.Empty(t, again.Status().CacheDirDisabled)
		require.NoError(t, again.Shutdown(t.Context()))
	})
}

func TestReload(t *testing.T) {
	t.Parallel()

	dir := t.TempDir()
	opts := secretOptions(map[string]string{hookEnv: deadURL})
	deps, harness := newDeps(t, opts)
	twoSets(t, filePut(t, dir)).publish()

	cfg := parse(t, fileDoc(dir, ""), opts)
	harness.start(t, cfg, deps)
	harness.settle(t)
	harness.awaitGeneration(t, 1)

	require.ErrorIs(t, harness.core.Reload(nil), relaycore.ErrNilConfig)
	require.ErrorIs(t, harness.core.Reload(parse(t, "version: 2\n", opts)), relaycore.ErrNoFlagSets)

	// an admin key applies live; a change of the exporters waits for a restart and is named in the status
	next := parse(t, fileDoc(dir, "")+"auth:\n  adminKeys: [admin-key-1]\n", secretOptionsInline(opts))
	next.Exporters = nil
	require.NoError(t, harness.core.Reload(next))

	require.Eventually(t, func() bool {
		_, route := harness.core.Holder().Load().Route("admin-key-1")

		return route == flagruntime.RouteAdmin
	}, waitBound, time.Millisecond)

	assert.Equal(t, []string{flagruntime.SettingExporters}, harness.core.Holder().Load().Status.PendingRestart)
	assert.Equal(t, []string{flagruntime.SettingExporters}, harness.core.Status().Source.Runtime.PendingRestart)
}

func secretOptionsInline(opts bootstrap.LoadOptions) bootstrap.LoadOptions {
	opts.AllowInlineSecrets = true

	return opts
}

// Evaluating a flag that tracks its events reaches the exporter, a change of the document reaches the notifier,
// and a cache directory that cannot be used does not stop the relay.
func TestWiring(t *testing.T) {
	t.Parallel()

	dir := t.TempDir()
	hookURL, hooks := hookServer(t)
	opts := secretOptions(map[string]string{hookEnv: hookURL})
	deps, harness := newDeps(t, opts)
	pub := twoSets(t, filePut(t, dir))
	pub.publish()

	// the cache directory is a file: it is refused
	notDir := filepath.Join(t.TempDir(), "state-file")
	require.NoError(t, os.WriteFile(notDir, []byte("x"), 0o600))

	harness.start(t, parse(t, fileDoc(dir, notDir), opts), deps)
	harness.settle(t)
	harness.awaitGeneration(t, 1)

	assert.Equal(
		t,
		statedir.DisabledUnsafe,
		harness.core.Status().CacheDirDisabled,
		"the status says why there is no cache directory",
	)

	got, route := harness.value("key-one")
	assert.Equal(t, flagruntime.RouteFlagSet, route)
	assert.EqualValues(t, 1, got, "the relay serves without a cache directory")

	select {
	case event := <-harness.exports.got:
		assert.Equal(t, flagName, event.Key)
	case <-time.After(waitBound):
		require.FailNow(t, "the evaluation of a tracked flag did not reach the exporter")
	}

	pub.flags[objA] = flagsYAML(10)
	pub.publish()
	harness.poll(t)
	harness.awaitGeneration(t, 2)

	select {
	case <-hooks:
	case <-time.After(waitBound):
		require.FailNow(t, "the change of the manifest did not reach the notifier")
	}

	status := harness.core.Status()
	assert.Equal(t, []string{"hook"}, notifierNames(&status.Events))
	assert.Equal(t, []string{"tracked"}, exporterNames(&status.Events))
	assert.Equal(t, uint64(2), status.Source.LastGeneration)
}

func notifierNames(status *events.Status) []string {
	names := make([]string, 0, len(status.Notifiers))
	for i := range status.Notifiers {
		names = append(names, status.Notifiers[i].Name)
	}

	return names
}

func exporterNames(status *events.Status) []string {
	names := make([]string, 0, len(status.Exporters))
	for i := range status.Exporters {
		names = append(names, status.Exporters[i].Name)
	}

	return names
}

// The evaluation settings of the file reach the evaluator: the enrichment of every flag set.
func TestEvaluationSettingsReachTheEvaluator(t *testing.T) {
	t.Parallel()

	dir := t.TempDir()
	opts := secretOptions(map[string]string{hookEnv: "http://127.0.0.1:1"})
	deps, harness := newDeps(t, opts)
	pub := twoSets(t, filePut(t, dir))
	pub.publish()

	doc := fileDoc(dir, "") + "evaluation:\n  environment: staging\n  contextEnrichment: {region: eu}\n"
	harness.start(t, parse(t, doc, opts), deps)
	harness.settle(t)
	harness.awaitGeneration(t, 1)

	set, _ := harness.core.Holder().Load().Route("key-one")
	require.NotNil(t, set)

	assert.Equal(t, map[string]any{"region": "eu"},
		harness.core.Evaluator().EvaluationContextEnrichment(set))
}

// The segments section builds a core that opens nothing until a segment needs a store: the connection is idle, and
// the core stops cleanly.
func TestSegmentsSectionIsServedLazily(t *testing.T) {
	t.Parallel()

	opts := secretOptions(map[string]string{hookEnv: deadURL})
	doc := "version: 2\nconnections:\n  " + connName + ": {type: file, path: " + t.TempDir() + "}\n" +
		"  segstore: {type: valkey, addresses: [\"127.0.0.1:1\"]}\n" + controlDoc(connName, "") +
		"segments: {resolver: {callTimeout: 2s}}\n"

	core, err := relaycore.New(t.Context(), parse(t, doc, opts),
		&relaycore.Deps{Secrets: opts, Jitter: func() float64 { return 0 }})
	require.NoError(t, err)

	assert.Equal(t, []segmentstore.ConnectionState{{Name: "segstore", Kind: "valkey", State: "idle"}},
		core.Status().Segments.Stores)
	require.NoError(t, core.Shutdown(t.Context()))
}

// A source of jitter is drawn from by the reader and by the poll of the segments, from two goroutines: the serialized
// source lets a plain counter count every draw.
func TestSerializeJitter(t *testing.T) {
	t.Parallel()

	const (
		workers = 8
		draws   = 200
	)

	tests := []struct {
		source    func() float64
		name      string
		wantDraws int
		wantNil   bool
	}{
		{name: "no source", wantNil: true},
		{name: "a plain counter", wantDraws: workers * draws},
	}

	for _, tt := range tests {
		t.Run(tt.name, func(t *testing.T) {
			t.Parallel()

			count := 0 // not atomic: only the serialization keeps it from racing

			source := tt.source
			if !tt.wantNil {
				source = func() float64 {
					count++

					return 0.5
				}
			}

			serial := relaycore.SerializeJitter(source)
			if tt.wantNil {
				assert.Nil(t, serial)

				return
			}

			var wg sync.WaitGroup

			for range workers {
				wg.Go(func() {
					for range draws {
						assert.InDelta(t, 0.5, serial(), 0)
					}
				})
			}

			wg.Wait()

			assert.Equal(t, tt.wantDraws, count)
		})
	}
}

// Collect hands an event to the exporters and says whether it was accepted; DropNotPublic counts the events that a
// caller without a key sent for a flag that is not public.
func TestCore_Collect(t *testing.T) {
	t.Parallel()

	dir := t.TempDir()
	hookURL, _ := hookServer(t)
	opts := secretOptions(map[string]string{hookEnv: hookURL})
	deps, harness := newDeps(t, opts)
	pub := twoSets(t, filePut(t, dir))
	pub.publish()

	harness.start(t, parse(t, fileDoc(dir, ""), opts), deps)
	harness.settle(t)
	harness.awaitGeneration(t, 1)

	event := &exporter.FeatureEvent{
		Kind:         "feature",
		Key:          flagName,
		ContextKind:  "",
		UserKey:      "",
		CreationDate: 0,
		Variation:    "",
		Value:        nil,
		Default:      false,
		Version:      "",
		Source:       "",
		Metadata:     nil,
	}

	assert.True(t, harness.core.Collect(event), "the event is accepted")

	select {
	case got := <-harness.exports.got:
		assert.Same(t, event, got)
	case <-time.After(waitBound):
		require.FailNow(t, "the event did not reach the exporter")
	}

	harness.core.DropNotPublic(3)
	harness.core.DropNotPublic(0)

	status := harness.core.Status()
	assert.Equal(t, uint64(3), status.Events.Queue.Dropped.NotPublic)
	assert.Equal(t, uint64(1), status.Events.Queue.Accepted)
}

// The series of the polling flag source are read from the status of the reader at every scrape, with the state of the
// cache
// directory as it is then: with a cache directory the series of its state are there, without one they are not.
func TestCore_ReaderSeries(t *testing.T) {
	t.Parallel()

	tests := []struct {
		name      string
		withState bool
		wantState bool
	}{
		{name: "with a cache directory", withState: true, wantState: true},
		{name: "without a cache directory"},
	}
	for _, tt := range tests {
		t.Run(tt.name, func(t *testing.T) {
			t.Parallel()

			dir := t.TempDir()
			opts := secretOptions(map[string]string{hookEnv: deadURL})
			registry := prometheus.NewRegistry()
			deps, harness := newDeps(t, opts)
			deps.Registerer = registry

			twoSets(t, filePut(t, dir)).publish()

			state := ""
			if tt.withState {
				state = filepath.Join(t.TempDir(), "state")
			}

			harness.start(t, parse(t, fileDoc(dir, state), opts), deps)
			harness.settle(t)
			harness.awaitGeneration(t, 1)

			families, err := registry.Gather()
			require.NoError(t, err)

			var stateSeries []string

			for _, family := range families {
				if strings.HasPrefix(family.GetName(), "semaphore_flagsource_state_") {
					stateSeries = append(stateSeries, family.GetName())
				}
			}

			assert.Equal(t, tt.wantState, len(stateSeries) > 0, "series of the state: %v", stateSeries)
		})
	}
}

// Refresh polls the flag sources now and tells what the engine decided of the generation the poll left: the relay
// serves it when the call returns.
func TestCore_Refresh(t *testing.T) {
	t.Parallel()

	dir := t.TempDir()
	opts := secretOptions(map[string]string{hookEnv: deadURL})
	deps, harness := newDeps(t, opts)
	pub := twoSets(t, filePut(t, dir))
	pub.publish()

	harness.start(t, parse(t, fileDoc(dir, ""), opts), deps)
	harness.settle(t)
	harness.awaitGeneration(t, 1)

	res, err := harness.core.Refresh(t.Context())
	require.NoError(t, err)

	assert.Equal(t, uint64(1), res.Running, "the generation served after the refresh")

	harness.settle(t) // the refresh is a round of the reader: it ends by waiting for its next tick

	pub.flags[objA] = flagsYAML(5)
	pub.publish()

	res, err = harness.core.Refresh(t.Context())
	require.NoError(t, err)

	assert.Equal(t, uint64(2), res.Running, "a refresh serves the generation that it found")
	assert.Equal(t, flagruntime.OutcomeApplied, res.Engine.Outcome)
	assert.Equal(t, uint64(2), res.Engine.Generation)
}

// A connection with maxRequestsPerSecond is behind one limit, and the status shows it with the requests it refused.
func TestCore_RequestLimitsOfTheConnections(t *testing.T) {
	t.Parallel()

	tests := []struct {
		name       string
		connection string
		want       []relaycore.RequestLimitStatus
	}{
		{
			name:       "no limit, no limiter",
			connection: "{type: file, path: \"%s\"}",
			want:       []relaycore.RequestLimitStatus{},
		},
		{
			name: "a limit", connection: "{type: file, path: \"%s\", maxRequestsPerSecond: 4}",
			want: []relaycore.RequestLimitStatus{{Connection: connName, MaxPerSecond: 4}},
		},
	}

	for _, tt := range tests {
		t.Run(tt.name, func(t *testing.T) {
			t.Parallel()

			dir := t.TempDir()
			opts := secretOptions(map[string]string{hookEnv: deadURL})
			doc := "version: 2\nconnections:\n  " + connName + ": " + fmt.Sprintf(tt.connection, dir) + "\n" +
				controlDoc(connName, "")

			core, err := relaycore.New(t.Context(), parse(t, doc, opts), &relaycore.Deps{Secrets: opts})
			require.NoError(t, err)

			t.Cleanup(func() { require.NoError(t, core.Shutdown(t.Context())) })

			assert.Equal(t, tt.want, core.Status().RequestLimits)
		})
	}
}

// A core that does not run looks at nothing: a refresh says so, and shutting it down twice gives the same answer.
func TestCore_RefreshBeforeRunAndShutdownTwice(t *testing.T) {
	t.Parallel()

	opts := secretOptions(map[string]string{hookEnv: deadURL})

	core, err := relaycore.New(t.Context(), parse(t, fileDoc(t.TempDir(), ""), opts), &relaycore.Deps{Secrets: opts})
	require.NoError(t, err)

	_, err = core.Refresh(t.Context())
	require.ErrorIs(t, err, service.ErrNotPolling)

	require.NoError(t, core.Shutdown(t.Context()))
	require.NoError(t, core.Shutdown(t.Context()), "a later call waits for the first and gives its result")
}

// The settings of the flag sets that the file leaves out take the defaults of the flag data.
func TestNewWithFlagSetsSettingsLeftOut(t *testing.T) {
	t.Parallel()

	opts := secretOptions(map[string]string{hookEnv: deadURL})
	cfg := parse(t, fileDoc(t.TempDir(), ""), opts)
	cfg.FlagSets.MaxObjects = nil
	cfg.FlagSets.PollInterval, cfg.FlagSets.Jitter = nil, nil

	core, err := relaycore.New(t.Context(), cfg, &relaycore.Deps{Secrets: opts})
	require.NoError(t, err)
	require.NoError(t, core.Shutdown(t.Context()))
}

// An event accelerator on an s3 source builds a core: the accelerator is part of its status. No request is made
// before the core runs.
func TestNewWithAnEventAccelerator(t *testing.T) {
	t.Parallel()

	env := map[string]string{"AK": canaryKey, "SK": canarySecret(), hookEnv: deadURL}
	opts := secretOptions(env)
	doc := "version: 2\nconnections:\n  s3c:\n    type: s3\n    region: us-east-1\n    bucket: b\n" +
		"    credentials:\n      type: static\n      accessKeyId: {fromEnv: AK}\n      secretAccessKey: {fromEnv: SK}\n" +
		"  queue: {type: sqs, region: us-east-1, queueUrl: \"http://127.0.0.1:1/1/q\"}\n" +
		"flagSets:\n  sources: [{connection: s3c, prefix: sets/}]\n  jitter: 0\n  eventAccelerator: {connection: queue}\n" +
		"flags:\n  apiKeys: [open-key]\n  sources: [{connection: s3c, prefix: flags/}]\n"

	core, err := relaycore.New(t.Context(), parse(t, doc, opts), &relaycore.Deps{Secrets: opts})
	require.NoError(t, err)

	t.Cleanup(func() { require.NoError(t, core.Shutdown(t.Context())) })

	status := core.Status()
	require.NotNil(t, status.Accelerator)
}

// TestCore_Status: a flag file with an invalid flag is refused as a whole, so no flag is rejected in the engine: the
// counters of rejected flags stay at zero, and the status of the flag data counts the flag set file that cannot be
// served as it is.
func TestCore_Status(t *testing.T) {
	t.Parallel()

	const (
		goodAndBad = "good:\n  variations: {a: 1}\n  defaultRule: {variation: a}\nbad:\n  defaultRule: {variation: a}\n"
		bothBad    = "good:\n  defaultRule: {variation: a}\nbad:\n  defaultRule: {variation: a}\n"
	)

	tests := []struct {
		name        string
		versions    []string
		wantInvalid int
	}{
		{name: "valid", versions: []string{string(flagsYAML(1))}},
		{name: "invalid from the start", versions: []string{goodAndBad}, wantInvalid: 1},
		{name: "same content again", versions: []string{goodAndBad, goodAndBad, goodAndBad}, wantInvalid: 1},
		{name: "every flag invalid", versions: []string{goodAndBad, bothBad}, wantInvalid: 1},
		{name: "fixed", versions: []string{goodAndBad, string(flagsYAML(1))}},
		{name: "fixed then broken", versions: []string{goodAndBad, string(flagsYAML(1)), goodAndBad}, wantInvalid: 1},
	}

	for _, tt := range tests {
		t.Run(tt.name, func(t *testing.T) {
			t.Parallel()

			dir := t.TempDir()
			put := filePut(t, dir)
			opts := secretOptions(map[string]string{hookEnv: deadURL})
			deps, harness := newDeps(t, opts)

			put("flagsets/one.yaml", []byte(setFileOne))
			put("flags/a.yaml", []byte(tt.versions[0]))
			harness.start(t, parse(t, fileDoc(dir, ""), opts), deps)
			harness.settle(t)

			for _, version := range tt.versions[1:] {
				put("flags/a.yaml", []byte(version))

				_, err := harness.core.Refresh(t.Context())
				require.NoError(t, err)
				harness.settle(t)
			}

			// a pass that the flag data has handled
			_, err := harness.core.Refresh(t.Context())
			require.NoError(t, err)
			harness.settle(t)

			status := harness.core.Status()
			assert.Len(t, status.FlagSources.Data.Invalid, tt.wantInvalid)
			assert.Zero(t, status.Reloads.FlagsRejected[relaycore.RejectedKept])
			assert.Zero(t, status.Reloads.FlagsRejected[relaycore.RejectedDropped])
		})
	}
}

// The unknown fields of the flag files are logged again when the paths change while their count stays, and not when
// the same paths come again.
func TestCore_UnknownFieldsLogsWhenPathChangesWithSameCount(t *testing.T) {
	t.Parallel()

	dir := t.TempDir()
	put := filePut(t, dir)

	logs := &syncBuffer{}
	opts := secretOptions(map[string]string{hookEnv: deadURL})
	deps, harness := newDeps(t, opts)
	deps.Logger = slog.New(slog.NewTextHandler(logs, nil))

	flagWith := func(extraKey string) []byte {
		return []byte(
			flagName + ":\n  " + extraKey + ": secret\n  variations:\n    v: 1\n  defaultRule:\n    variation: v\n",
		)
	}

	const line = `msg="unknown fields in flag files and segments files"`

	put("flagsets/one.yaml", []byte(setFileOne))
	put("flags/a.yaml", flagWith("extraOne"))

	harness.start(t, parse(t, fileDoc(dir, ""), opts), deps)
	harness.settle(t)
	harness.awaitGeneration(t, 1)

	assert.Equal(t, 1, strings.Count(logs.String(), line))
	assert.Contains(t, logs.String(), "f.extraOne")

	// extraOne becomes extraTwo: the count stays 1, so the change of the path logs a new line
	put("flags/a.yaml", flagWith("extraTwo"))
	harness.poll(t)
	harness.awaitGeneration(t, 2)

	assert.Equal(t, 2, strings.Count(logs.String(), line))
	assert.Contains(t, logs.String(), "f.extraTwo")

	// the same count and path again logs nothing, and no value is ever logged
	put("flags/b.yaml", []byte("# a file the flag set does not name\n"))
	harness.poll(t)

	assert.Equal(t, 2, strings.Count(logs.String(), line))
	assert.NotContains(t, logs.String(), "secret")
}

// The unknown fields of the flag files are logged once for a kind when the count or the paths change, the paths are
// capped, no value is ever logged, and a kind that has none again logs that it is cleared.
func TestCore_UnknownFieldsLoggedOnChange(t *testing.T) {
	t.Parallel()

	dir := t.TempDir()
	put := filePut(t, dir)

	logs := &syncBuffer{}
	hookURL, _ := hookServer(t)
	opts := secretOptions(map[string]string{hookEnv: hookURL})
	deps, harness := newDeps(t, opts)
	deps.Logger = slog.New(slog.NewTextHandler(logs, nil))

	secretValue := testsecret.Decode("bmV2ZXItbG9nLXRoaXMtc2VjcmV0")

	var extraA, extraB strings.Builder

	for i := range 6 {
		fmt.Fprintf(&extraA, "  extraFlagA%02d: %s\n", i, secretValue)
		fmt.Fprintf(&extraB, "  extraFlagB%02d: %s\n", i, secretValue)
	}

	flagFile := func(name, extra string, value int) []byte {
		return []byte(
			name + ":\n" + extra + fmt.Sprintf("  variations:\n    v: %d\n  defaultRule:\n    variation: v\n", value),
		)
	}

	put("flags/a.yaml", flagFile(flagName, extraA.String(), 1))
	put("flags/b.yaml", flagFile("g", extraB.String(), 1))
	put(
		"flagsets/one.yaml",
		[]byte("name: one\napiKeys: [key-one]\nflags:\n  - {key: flags/a.yaml}\n  - {key: flags/b.yaml}\n"),
	)

	conns := "version: 2\nconnections:\n  src: {type: file, path: " + dir + "}\n"

	harness.start(t, parse(t, conns+flagTail("    - {connection: src, prefix: flagsets/}\n", ""), opts), deps)
	harness.settle(t)
	harness.awaitGeneration(t, 1)

	// twelve fields in two flag files: one line for the kind, the paths capped at ten
	text := logs.String()
	assert.NotContains(t, text, secretValue)
	assert.Equal(t, 1, strings.Count(text, `msg="unknown fields in flag files and segments files"`))
	assert.Contains(t, text, `kind=flags count=12`)

	assert.Equal(t, 10, strings.Count(text, ".extraFlag"), "ten of the twelve paths are logged")

	// a pass that finds the same files logs nothing more
	harness.poll(t)
	assert.Equal(t, 1, strings.Count(logs.String(), `msg="unknown fields in flag files and segments files"`))

	// a file that changes is another object (its name holds its checksum), so its paths are new: the line comes again
	put("flags/a.yaml", flagFile(flagName, extraA.String(), 2))
	harness.poll(t)
	harness.awaitGeneration(t, 2)

	assert.Equal(t, 2, strings.Count(logs.String(), `msg="unknown fields in flag files and segments files"`))

	// files without unknown fields: cleared, once
	put("flags/a.yaml", flagFile(flagName, "", 3))
	put("flags/b.yaml", flagFile("g", "", 3))
	harness.poll(t)
	harness.awaitGeneration(t, 3)

	assert.Equal(t, 1, strings.Count(logs.String(), `msg="unknown fields cleared in flag files and segments files"`))
}

func TestNewErrors(t *testing.T) {
	t.Parallel()

	const awsDoc = "version: 2\nconnections:\n  s3c:\n    type: s3\n    region: us-east-1\n    bucket: b\n" +
		"    credentials:\n" +
		"      type: static\n      accessKeyId: {fromEnv: AK}\n      secretAccessKey: {fromEnv: SK}\n"

	env := map[string]string{"AK": canaryKey, "SK": canarySecret()}
	hook := map[string]string{hookEnv: deadURL}
	dir := t.TempDir()

	tests := []struct {
		build    func(t *testing.T) *bootstrap.Config
		wantErr  error
		env      map[string]string
		name     string
		wantPath string
	}{
		{
			name:    "no configuration",
			build:   func(*testing.T) *bootstrap.Config { return nil },
			wantErr: relaycore.ErrNilConfig,
		},
		{
			name: "no flag sets",
			build: func(t *testing.T) *bootstrap.Config {
				t.Helper()

				return parse(t, "version: 2\n", bootstrap.LoadOptions{SkipRelayChecks: true})
			},
			wantErr:  relaycore.ErrNoFlagSets,
			wantPath: "flagSets",
		},
		{
			name: "file connection whose directory is missing",
			build: func(t *testing.T) *bootstrap.Config {
				t.Helper()

				return parse(t, fileDoc(filepath.Join(dir, "missing"), ""), secretOptions(nil))
			},
			env:      hook,
			wantErr:  objectstore.ErrInvalidConfig,
			wantPath: "connections." + connName + ".path",
		},
		{
			name: "event accelerator that names a connection that is not there",
			build: func(t *testing.T) *bootstrap.Config {
				t.Helper()

				cfg := parse(t, awsDoc+controlDoc("s3c", ""), secretOptions(env))
				cfg.FlagSets.EventAccelerator = &bootstrap.EventAccelerator{Connection: "elsewhere"}

				return cfg
			},
			env:      env,
			wantErr:  relaycore.ErrUnknownConnection,
			wantPath: "flagSets.eventAccelerator.connection",
		},
		{
			name: "event accelerator on sources that are not an s3 bucket",
			build: func(t *testing.T) *bootstrap.Config {
				t.Helper()

				cfg := parse(t, awsDoc+"  queue: {type: sqs, region: us-east-1, queueUrl: \"http://q.example/1/q\"}\n"+
					"  files: {type: file, path: "+dir+"}\n"+
					"flagSets:\n  sources: [{connection: files}]\n  jitter: 0\n", secretOptions(env))
				cfg.FlagSets.EventAccelerator = &bootstrap.EventAccelerator{Connection: "queue"}

				return cfg
			},
			env:      env,
			wantErr:  relaycore.ErrAcceleratorNeedsS3,
			wantPath: "flagSets.eventAccelerator",
		},
		{
			name: "connection whose spec is invalid carries no credential",
			build: func(t *testing.T) *bootstrap.Config {
				t.Helper()

				cfg := parse(t, awsDoc+controlDoc("s3c", ""), secretOptions(env))
				cfg.Connections["s3c"].S3.Region = ""

				return cfg
			},
			env:      env,
			wantErr:  connection.ErrInvalidSpec,
			wantPath: "connections.s3c",
		},
		{
			name: "secret that does not resolve",
			build: func(t *testing.T) *bootstrap.Config {
				t.Helper()

				return parse(t, awsDoc+controlDoc("s3c", ""), secretOptions(env))
			},
			env:      nil,
			wantErr:  bootstrap.ErrSecretUnresolved,
			wantPath: "connections.s3c",
		},
		{
			name: "an admin key reference that does not resolve",
			build: func(t *testing.T) *bootstrap.Config {
				t.Helper()

				return parse(t, fileDoc(dir, "")+"auth:\n  adminKeys: ["+canaryKey+", {fromEnv: ADMIN_MISSING}]\n",
					secretOptions(hook))
			},
			env:      hook,
			wantErr:  flagruntime.ErrInvalidBootstrap,
			wantPath: "auth.adminKeys",
		},
		{
			name: "exporters that do not build",
			build: func(t *testing.T) *bootstrap.Config {
				t.Helper()

				return parse(t, fileDoc(dir, ""), secretOptions(nil))
			},
			env:      nil,
			wantErr:  bootstrap.ErrSecretUnresolved,
			wantPath: "exporters, notifiers",
		},
	}

	for _, tcase := range tests {
		t.Run(tcase.name, func(t *testing.T) {
			t.Parallel()

			core, err := relaycore.New(t.Context(), tcase.build(t), &relaycore.Deps{Secrets: secretOptions(tcase.env)})
			require.Error(t, err)
			assert.Nil(t, core)

			if tcase.wantErr != nil {
				require.ErrorIs(t, err, tcase.wantErr)
			}

			if tcase.wantPath != "" {
				var built *relaycore.BuildError

				require.ErrorAs(t, err, &built)
				assert.Equal(t, tcase.wantPath, built.Path)
			}

			assert.NotContains(t, err.Error(), canaryKey)
			assert.NotContains(t, err.Error(), canarySecret())
		})
	}
}

// A build that fails after the cache directory was opened releases it: the same directory opens again.
func TestFailedBuildReleasesTheCacheDirectory(t *testing.T) {
	t.Parallel()

	dir, state := t.TempDir(), filepath.Join(t.TempDir(), "state")

	// the exporters need a variable that the first build does not have: it fails after the cache directory is open
	_, err := relaycore.New(
		t.Context(),
		parse(t, fileDoc(dir, state), secretOptions(map[string]string{hookEnv: deadURL})),
		&relaycore.Deps{Secrets: secretOptions(nil)},
	)
	require.ErrorIs(t, err, bootstrap.ErrSecretUnresolved)

	opts := secretOptions(map[string]string{hookEnv: deadURL})

	core, err := relaycore.New(t.Context(), parse(t, fileDoc(dir, state), opts), &relaycore.Deps{Secrets: opts})
	require.NoError(t, err)

	assert.Empty(t, core.Status().CacheDirDisabled, "the failed build did not keep the lock")
	require.NoError(t, core.Shutdown(t.Context()))
}

// Every setting of the flag sets that the bootstrap file accepts builds a core: the boundaries of the interval and of
// the jitter, and the shapes of the sources.
func TestNewBuildsEveryAcceptedFlagSetsSetting(t *testing.T) {
	t.Parallel()

	tests := []struct {
		name     string
		settings string
	}{
		{name: "interval of one second", settings: "  pollInterval: 1s\n"},
		{name: "jitter zero", settings: "  jitter: 0\n"},
		{name: "jitter just below one", settings: "  jitter: 0.99\n"},
		{name: "a limit of objects", settings: "  maxObjects: 50\n"},
		{name: "a start timeout", settings: "startTimeout: 1s\n"},
		{name: "defaults", settings: ""},
	}

	for _, tcase := range tests {
		t.Run(tcase.name, func(t *testing.T) {
			t.Parallel()

			dir := t.TempDir()
			doc := "version: 2\nconnections:\n  " + connName + ": {type: file, path: " + dir + "}\n" +
				"flagSets:\n  sources: [{connection: " + connName + ", prefix: sets/prod/}]\n" +
				strings.TrimSuffix(tcase.settings, "")

			core, err := relaycore.New(t.Context(), parse(t, doc, secretOptions(nil)), &relaycore.Deps{})
			require.NoError(t, err)
			require.NoError(t, core.Shutdown(t.Context()))
		})
	}
}

// Two kinds of segment store of one type fail the core, with the type in the error; the default kinds do not.
func TestNew_SegmentKinds(t *testing.T) {
	t.Parallel()

	opts := secretOptions(map[string]string{hookEnv: deadURL})

	tests := []struct {
		wantErr error
		name    string
		kinds   []segmentstore.Kind
	}{
		{name: "the default kinds", kinds: nil},
		{
			name:    "a type twice",
			kinds:   []segmentstore.Kind{redisdial.New(), redisdial.New()},
			wantErr: segmentstore.ErrDuplicateKind,
		},
	}

	for _, tt := range tests {
		t.Run(tt.name, func(t *testing.T) {
			t.Parallel()

			core, err := relaycore.New(t.Context(), parse(t, fileDoc(t.TempDir(), ""), opts), &relaycore.Deps{
				Secrets: opts, SegmentKinds: tt.kinds,
			})
			if tt.wantErr != nil {
				require.ErrorIs(t, err, tt.wantErr)
				assert.Contains(t, err.Error(), `"redis"`)

				return
			}

			require.NoError(t, err)
			require.NoError(t, core.Shutdown(t.Context()))
		})
	}
}

// The core has the ledger of the usage counters; it counts only while an exporter takes usage records, and the file of
// the test has none.
func TestCore_Usage(t *testing.T) {
	t.Parallel()

	dir := t.TempDir()
	hookURL, _ := hookServer(t)
	opts := secretOptions(map[string]string{hookEnv: hookURL})
	deps, harness := newDeps(t, opts)
	pub := twoSets(t, filePut(t, dir))
	pub.publish()

	harness.start(t, parse(t, fileDoc(dir, ""), opts), deps)
	harness.settle(t)
	harness.awaitGeneration(t, 1)

	require.NotNil(t, harness.core.Usage())
	assert.False(t, harness.core.Usage().Enabled())
	assert.Zero(t, harness.core.Status().Events.Usage)
}

func canarySecret() string {
	return testsecret.Decode("Q0FOQVJZLVNFQ1JFVC1WQUxVRQ==")
}
