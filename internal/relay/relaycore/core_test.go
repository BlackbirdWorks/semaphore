package relaycore_test

import (
	"bytes"
	"context"
	"fmt"
	"log/slog"
	"net/http"
	"os"
	"path/filepath"
	"regexp"
	"runtime/pprof"
	"slices"
	"strings"
	"sync"
	"testing"
	"testing/synctest"

	"github.com/blackbirdworks/semaphore/modules/core/segment"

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
	"github.com/blackbirdworks/semaphore/testhelpers/memhttp"
)

const (
	deadURL   = "http://127.0.0.1:1"
	hookURL   = "https://hook.test/"
	canaryKey = "AKIA-CANARY-ACCESS-KEY"
)

func twoSets(t *testing.T, put func(string, []byte)) *publication {
	t.Helper()

	return &publication{
		t: t, put: put,
		flags: map[string][]byte{objA: flagsYAML(1), objB: flagsYAML(2)},
		sets: []flagspec.FlagSet{
			{Name: flagSetOne, Sources: []string{objA}, APIKeys: []string{"key-one"}},
			{Name: flagSetTwo, Sources: []string{objB}, APIKeys: []string{"key-two"}},
		},
	}
}

// fixture is a relay in a bubble on a directory of two published flag sets, with its webhook in memory.
type fixture struct {
	*rig

	deps *relaycore.Deps
	pub  *publication
	hook *memhttp.Net
	opts bootstrap.LoadOptions
	dir  string
}

func newFixture(t *testing.T) *fixture {
	t.Helper()

	hook := hookNetwork()

	opts := secretOptions(map[string]string{hookEnv: hookURL})
	deps, harness := newBubbleDeps(t, opts)
	deps.HTTPTransport = hook
	dir := t.TempDir()
	pub := twoSets(t, filePut(t, dir))
	pub.publish()

	return &fixture{rig: harness, deps: deps, pub: pub, hook: hook, opts: opts, dir: dir}
}

// run starts the core on the directory and waits for the first generation.
func (f *fixture) run(t *testing.T, cacheDir string) {
	t.Helper()

	f.start(t, parse(t, fileDoc(f.dir, cacheDir), f.opts), f.deps)
	f.settle(t)
	f.awaitGeneration(t, 1)
}

// flagFile is a flag file with one flag whose unknown fields are the names.
func flagFile(name string, value int, unknown ...string) []byte {
	var doc strings.Builder

	_, _ = doc.WriteString(name + ":\n")
	for _, field := range unknown {
		_, _ = doc.WriteString("  " + field + ": " + testsecret.Decode("bmV2ZXItbG9nLXRoaXMtc2VjcmV0") + "\n")
	}

	return fmt.Appendf([]byte(doc.String()), "  variations:\n    v: %d\n  defaultRule:\n    variation: v\n", value)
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

// quietLogs is a logger that writes the records without their time and level to the buffer.
func quietLogs(buf *syncBuffer) *slog.Logger {
	return slog.New(slog.NewTextHandler(buf, &slog.HandlerOptions{ReplaceAttr: func(_ []string, a slog.Attr) slog.Attr {
		if a.Key == slog.TimeKey || a.Key == slog.LevelKey {
			return slog.Attr{}
		}

		return a
	}}))
}

// linesOf are the lines of the log that hold the text.
func linesOf(logs *syncBuffer, text string) string {
	var out []string

	// the name of a flag file object holds the checksums of its content
	objectSuffix := regexp.MustCompile(`f-[0-9a-f]+-[0-9a-f]+/`)

	for line := range strings.Lines(logs.String()) {
		if strings.Contains(line, text) {
			out = append(out, objectSuffix.ReplaceAllString(strings.TrimSpace(line), "obj/"))
		}
	}

	return strings.Join(out, "\n")
}

// An applied generation whose flags use a segment name that no segments object defines writes one WARN line with the
// flag set and the name, and nothing else of the flag.
func TestUnresolvedSegmentsAreWarned(t *testing.T) {
	t.Parallel()
	synctest.Test(t, func(t *testing.T) {
		fix := newFixture(t)
		logs := &syncBuffer{}
		fix.deps.Logger = quietLogs(logs)
		fix.pub.flags[objA] = ghostFlag(1, "ghost")
		fix.pub.publish()
		fix.run(t, "")

		assert.Equal(
			t,
			`msg="flags use segment names that no segments object of their flag set defines: they answer not a `+
				`member" unresolved=1 names=[one/ghost]`,
			linesOf(logs, "no segments object"),
		)
	})
}

// The life of a core: what is running when it ends and what each call says.
func TestLifecycle(t *testing.T) {
	t.Parallel()

	rows(t, map[string]func(*testing.T){
		"run then shutdown leaves no goroutine": func(t *testing.T) {
			t.Helper()

			fix := newFixture(t)
			cfg := parse(t, fileDoc(fix.dir, filepath.Join(t.TempDir(), "state")), fix.opts)
			label := t.Name()

			pprof.Do(t.Context(), pprof.Labels("relaycore-test", label), func(ctx context.Context) {
				core, err := relaycore.New(ctx, cfg, fix.deps)
				require.NoError(t, err)

				done := make(chan error, 1)

				go func() { done <- core.Run(ctx) }()

				fix.settle(t)
				assert.NotEmpty(
					t,
					goroutinesLabelled("relaycore-test", label),
					"the label reaches the goroutines of the core",
				)
				require.NoError(t, core.Shutdown(ctx))
				require.NoError(t, <-done)
			})

			assert.Empty(t, settledGoroutines(label))
		},
		"shutdown without run": func(t *testing.T) {
			t.Helper()

			fix := newFixture(t)
			cfg := parse(t, fileDoc(fix.dir, ""), fix.opts)
			label := t.Name()

			pprof.Do(t.Context(), pprof.Labels("relaycore-test", label), func(ctx context.Context) {
				core, err := relaycore.New(ctx, cfg, fix.deps)
				require.NoError(t, err)

				require.NoError(t, core.Shutdown(ctx))
				require.ErrorIs(t, core.Run(ctx), relaycore.ErrClosed)
				require.ErrorIs(t, core.Reload(cfg), relaycore.ErrClosed)
			})

			assert.Empty(t, settledGoroutines(label))
		},
		"double shutdown and double run": func(t *testing.T) {
			t.Helper()

			fix := newFixture(t)
			fix.run(t, "")

			require.ErrorIs(t, fix.core.Run(t.Context()), relaycore.ErrAlreadyRunning)
			require.NoError(t, fix.core.Shutdown(t.Context()))
			require.NoError(t, fix.core.Shutdown(t.Context()))
			fix.awaitRun(t)
		},
		"run ends with its context and shutdown still drains": func(t *testing.T) {
			t.Helper()

			fix := newFixture(t)
			fix.run(t, "")
			fix.cancel()

			fix.awaitRun(t)
			require.NoError(t, fix.core.Shutdown(t.Context()))
		},
		"shutdown is bounded by its context and cleans up after the loops": func(t *testing.T) {
			t.Helper()

			fix := newFixture(t)
			state := filepath.Join(t.TempDir(), "state")
			registry := prometheus.NewRegistry()
			fix.deps.Registerer = registry

			// the engine is held in its first round, so the loops cannot end
			entered, release := make(chan struct{}, 1), make(chan struct{})

			var open sync.Once

			fix.deps.Hooks.AfterRound = func(flagruntime.RoundResult) {
				select {
				case entered <- struct{}{}:
				default:
				}

				<-release
			}

			fix.wantShutdownErr = relaycore.ErrNotDrained
			fix.start(t, parse(t, fileDoc(fix.dir, state), fix.opts), fix.deps)
			// registered after the start, so it runs before the shutdown of the cleanup: the gate opens first
			t.Cleanup(func() { open.Do(func() { close(release) }) })
			<-entered

			expired, cancel := context.WithCancel(t.Context())
			cancel()

			label := t.Name()

			var err error

			pprof.Do(t.Context(), pprof.Labels("relaycore-test", label), func(context.Context) {
				err = fix.core.Shutdown(expired)
			})

			require.ErrorIs(t, err, relaycore.ErrNotDrained)
			require.ErrorIs(t, err, context.Canceled)

			// the loops are held: the cache directory is still locked and the collector registered
			_, err = relaycore.New(t.Context(), parse(t, fileDoc(fix.dir, state), fix.opts), fix.deps)

			var built *relaycore.BuildError

			require.ErrorAs(t, err, &built)
			assert.Equal(t, "observability.metrics", built.Path)

			open.Do(func() { close(release) })
			fix.awaitRun(t)

			// the first result stands for every later call, which waits for the cleanup within its own context
			require.ErrorIs(t, fix.core.Shutdown(t.Context()), relaycore.ErrNotDrained)
			assert.Empty(t, settledGoroutines(label), "the cleanup goroutine ended")

			// the cleanup ran: the registry takes a new collector, and the cache directory opens again
			again, err := relaycore.New(t.Context(), parse(t, fileDoc(fix.dir, state), fix.opts), fix.deps)
			require.NoError(t, err)

			assert.Empty(t, again.Status().CacheDirDisabled)
			require.NoError(t, again.Shutdown(t.Context()))
		},
	}, func(t *testing.T, test func(*testing.T)) {
		t.Helper()

		test(t)
	})
}

// A reload applies an admin key live; a change of the exporters waits for a restart and is named in the status.
func TestReload(t *testing.T) {
	t.Parallel()
	synctest.Test(t, func(t *testing.T) {
		fix := newFixture(t)
		fix.run(t, "")

		require.ErrorIs(t, fix.core.Reload(nil), relaycore.ErrNilConfig)
		require.ErrorIs(t, fix.core.Reload(parse(t, "version: 2\n", fix.opts)), relaycore.ErrNoFlagSets)

		inline := fix.opts
		inline.AllowInlineSecrets = true
		next := parse(t, fileDoc(fix.dir, "")+"auth:\n  adminKeys: [admin-key-1]\n", inline)
		next.Exporters = nil
		require.NoError(t, fix.core.Reload(next))
		fix.settle(t)

		_, route := fix.core.Holder().Load().Route("admin-key-1")
		assert.Equal(t, flagruntime.RouteAdmin, route)
		assert.Equal(t, []string{flagruntime.SettingExporters}, fix.core.Holder().Load().Status.PendingRestart)
		assert.Equal(t, []string{flagruntime.SettingExporters}, fix.core.Status().Source.Runtime.PendingRestart)
	})
}

// Evaluating a flag that tracks its events reaches the exporter, a change of the document reaches the notifier, a
// cache directory that cannot be used does not stop the relay, and the evaluation settings of the file reach the
// evaluator.
func TestWiring(t *testing.T) {
	t.Parallel()
	synctest.Test(t, func(t *testing.T) {
		fix := newFixture(t)

		// the cache directory is a file: it is refused
		notDir := filepath.Join(t.TempDir(), "state-file")
		require.NoError(t, os.WriteFile(notDir, []byte("x"), 0o600))

		doc := fileDoc(fix.dir, notDir) + "evaluation:\n  environment: staging\n  contextEnrichment: {region: eu}\n"
		fix.start(t, parse(t, doc, fix.opts), fix.deps)
		fix.settle(t)
		fix.awaitGeneration(t, 1)

		fix.wantServes(t, "key-one", flagruntime.RouteFlagSet, 1)

		set, _ := fix.core.Holder().Load().Route("key-one")
		require.NotNil(t, set)

		assert.Equal(t, map[string]any{"region": "eu"}, fix.core.Evaluator().EvaluationContextEnrichment(set))
		assert.Equal(t, flagName, (<-fix.exports.got).Key, "the evaluation of a tracked flag reaches the exporter")

		fix.pub.flags[objA] = flagsYAML(10)
		fix.pub.publish()
		fix.poll(t)
		fix.awaitGeneration(t, 2)

		assert.Equal(t, []memhttp.Request{
			hookCall(hookAdded(1)), hookCall(hookAdded(2)), hookCall(hookUpdated(1, 10)),
		}, hookCalls(fix.hook))

		status := fix.core.Status()
		assert.Equal(t, statedir.DisabledUnsafe, status.CacheDirDisabled)
		assert.Equal(t, []string{"hook"}, notifierNames(&status.Events))
		assert.Equal(t, []string{"tracked"}, exporterNames(&status.Events))
		assert.Equal(t, uint64(2), status.Source.LastGeneration)
	})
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

// Collect hands an event to the exporters and says whether it was accepted; DropNotPublic counts the events that a
// caller without a key sent for a flag that is not public. The ledger of the usage counters counts only while an
// exporter takes usage records, and the file of the test has none.
func TestCore_Collect(t *testing.T) {
	t.Parallel()
	synctest.Test(t, func(t *testing.T) {
		fix := newFixture(t)
		fix.run(t, "")

		event := &exporter.FeatureEvent{
			Kind: "feature", ContextKind: "", Key: flagName, UserKey: "", CreationDate: 0, Variation: "", Value: nil,
			Default: false, Version: "", Source: "", Metadata: nil,
		}

		assert.True(t, fix.core.Collect(event), "the event is accepted")
		fix.settle(t)
		assert.Same(t, event, <-fix.exports.got)

		fix.core.DropNotPublic(3)
		fix.core.DropNotPublic(0)

		status := fix.core.Status()
		assert.Equal(t, uint64(3), status.Events.Queue.Dropped.NotPublic)
		assert.Equal(t, uint64(1), status.Events.Queue.Accepted)
		require.NotNil(t, fix.core.Usage())
		assert.False(t, fix.core.Usage().Enabled())
		assert.Zero(t, status.Events.Usage)
	})
}

// The series of the polling flag source are read from the status of the reader at every scrape, with the state of the
// cache directory as it is then: with a cache directory the series of its state are there, without one they are not.
func TestCore_ReaderSeries(t *testing.T) {
	t.Parallel()

	type row struct{ withState, wantState bool }

	rows(t, map[string]row{
		"with a cache directory":    {withState: true, wantState: true},
		"without a cache directory": {},
	}, func(t *testing.T, tt row) {
		t.Helper()

		fix := newFixture(t)
		registry := prometheus.NewRegistry()
		fix.deps.Registerer = registry

		state := ""
		if tt.withState {
			state = filepath.Join(t.TempDir(), "state")
		}

		fix.run(t, state)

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

// Refresh polls the flag sources now and tells what the engine decided of the generation the poll left: the relay
// serves it when the call returns.
func TestCore_Refresh(t *testing.T) {
	t.Parallel()
	synctest.Test(t, func(t *testing.T) {
		fix := newFixture(t)
		fix.run(t, "")

		res, err := fix.core.Refresh(t.Context())
		require.NoError(t, err)

		assert.Equal(t, uint64(1), res.Running, "the generation served after the refresh")

		fix.settle(t) // the refresh is a round of the reader: it ends by waiting for its next tick

		fix.pub.flags[objA] = flagsYAML(5)
		fix.pub.publish()

		res, err = fix.core.Refresh(t.Context())
		require.NoError(t, err)

		assert.Equal(t, uint64(2), res.Running, "a refresh serves the generation that it found")
		assert.Equal(t, flagruntime.OutcomeApplied, res.Engine.Outcome)
		assert.Equal(t, uint64(2), res.Engine.Generation)
	})
}

// A flag file with an invalid flag is refused as a whole, so no flag is rejected in the engine: the counters of
// rejected flags stay at zero, and the status of the flag data counts the flag set file that cannot be served as it
// is.
func TestCore_Status(t *testing.T) {
	t.Parallel()

	const (
		goodAndBad = "good:\n  variations: {a: 1}\n  defaultRule: {variation: a}\nbad:\n  defaultRule: {variation: a}\n"
		bothBad    = "good:\n  defaultRule: {variation: a}\nbad:\n  defaultRule: {variation: a}\n"
	)

	type row struct {
		versions    []string
		wantInvalid int
	}

	rows(t, map[string]row{
		"valid":                  {versions: []string{string(flagsYAML(1))}},
		"invalid from the start": {versions: []string{goodAndBad}, wantInvalid: 1},
		"same content again":     {versions: []string{goodAndBad, goodAndBad, goodAndBad}, wantInvalid: 1},
		"every flag invalid":     {versions: []string{goodAndBad, bothBad}, wantInvalid: 1},
		"fixed":                  {versions: []string{goodAndBad, string(flagsYAML(1))}},
		"fixed then broken":      {versions: []string{goodAndBad, string(flagsYAML(1)), goodAndBad}, wantInvalid: 1},
	}, func(t *testing.T, tt row) {
		t.Helper()

		fix := newFixture(t)
		fix.pub.flags = map[string][]byte{objA: []byte(tt.versions[0])}
		fix.pub.sets = fix.pub.sets[:1]
		fix.pub.publish()
		fix.start(t, parse(t, fileDoc(fix.dir, ""), fix.opts), fix.deps)
		fix.settle(t)

		for _, version := range tt.versions[1:] {
			fix.pub.flags[objA] = []byte(version)
			fix.pub.publish()

			_, err := fix.core.Refresh(t.Context())
			require.NoError(t, err)
			fix.settle(t)
		}

		// a pass that the flag data has handled
		_, err := fix.core.Refresh(t.Context())
		require.NoError(t, err)
		fix.settle(t)

		status := fix.core.Status()
		assert.Len(t, status.FlagSources.Data.Invalid, tt.wantInvalid)
		assert.Zero(t, status.Reloads.FlagsRejected[relaycore.RejectedKept])
		assert.Zero(t, status.Reloads.FlagsRejected[relaycore.RejectedDropped])
	})
}

// The unknown fields of the flag files are logged once for a kind when the count or the paths change (also when the
// count stays and a path changes), the paths are capped at ten, no value is ever logged, and a kind that has none
// again logs that it is cleared.
func TestCore_UnknownFields(t *testing.T) {
	t.Parallel()

	type step struct {
		want  string
		a, b  []string
		value int
	}

	six := func(prefix string) []string {
		names := make([]string, 0, 6)
		for i := range 6 {
			names = append(names, fmt.Sprintf("%s%02d", prefix, i))
		}

		return names
	}

	const (
		changed = `msg="unknown fields in flag files and segments files" kind=flags `
		cleared = `msg="unknown fields cleared in flag files and segments files" kind=flags`
		one     = changed + "count=1 fields=[obj/f.extraOne]"
		two     = changed + "count=1 fields=[obj/f.extraTwo]"
		capped  = changed + `count=12 fields="[obj/g.extraFlagB00 obj/g.extraFlagB01 obj/g.extraFlagB02 obj/g.extraFlagB03 ` +
			`obj/g.extraFlagB04 obj/g.extraFlagB05 obj/f.extraFlagA00 obj/f.extraFlagA01 obj/f.extraFlagA02 obj/f.extraFlagA03]"`
	)

	type row struct{ steps []step }

	rows(t, map[string]row{
		"the path changes while the count stays": {steps: []step{
			{a: []string{"extraOne"}, value: 1, want: one},
			{a: []string{"extraTwo"}, value: 2, want: one + "\n" + two},
			{a: []string{"extraTwo"}, value: 2, want: one + "\n" + two},
		}},
		"twelve fields capped then cleared": {steps: []step{
			{a: six("extraFlagA"), b: six("extraFlagB"), value: 1, want: capped},
			{a: six("extraFlagA"), b: six("extraFlagB"), value: 1, want: capped},
			{value: 3, want: capped + "\n" + cleared},
		}},
	}, func(t *testing.T, tt row) {
		t.Helper()

		fix := newFixture(t)
		logs := &syncBuffer{}
		fix.deps.Logger = quietLogs(logs)

		fix.pub.sets = []flagspec.FlagSet{
			{Name: flagSetOne, Sources: []string{objA, objB}, APIKeys: []string{"key-one"}},
		}

		for i, step := range tt.steps {
			fix.pub.flags[objA], fix.pub.flags[objB] = flagFile(
				flagName,
				step.value,
				step.a...), flagFile(
				"g",
				step.value,
				step.b...)
			fix.pub.publish()

			if i == 0 {
				fix.run(t, "")
			} else {
				fix.poll(t)
			}

			text := linesOf(logs, "unknown fields")
			assert.Equal(t, step.want, text, "step %d", i)
			assert.NotContains(t, logs.String(), testsecret.Decode("bmV2ZXItbG9nLXRoaXMtc2VjcmV0"))
		}
	})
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

	assert.Equal(t, []segmentstore.ConnectionState{{
		Name: "segstore", Kind: "valkey", State: "idle", Reconnects: &segment.Reconnects{},
	}}, core.Status().Segments.Stores)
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
			require.ErrorIs(t, err, tcase.wantErr)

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
// the jitter, the shapes of the sources, and the settings that the file leaves out (they take the defaults).
func TestNewBuildsEveryAcceptedFlagSetsSetting(t *testing.T) {
	t.Parallel()

	tests := []struct {
		mutate   func(*bootstrap.Config)
		name     string
		settings string
	}{
		{name: "interval of one second", settings: "  pollInterval: 1s\n"},
		{name: "jitter zero", settings: "  jitter: 0\n"},
		{name: "jitter just below one", settings: "  jitter: 0.99\n"},
		{name: "a limit of objects", settings: "  maxObjects: 50\n"},
		{name: "a start timeout", settings: "startTimeout: 1s\n"},
		{name: "defaults", settings: ""},
		{name: "settings left out", mutate: func(cfg *bootstrap.Config) {
			cfg.FlagSets.MaxObjects, cfg.FlagSets.PollInterval, cfg.FlagSets.Jitter = nil, nil, nil
		}},
	}

	for _, tcase := range tests {
		t.Run(tcase.name, func(t *testing.T) {
			t.Parallel()

			dir := t.TempDir()
			doc := "version: 2\nconnections:\n  " + connName + ": {type: file, path: " + dir + "}\n" +
				"flagSets:\n  sources: [{connection: " + connName + ", prefix: sets/prod/}]\n" +
				strings.TrimSuffix(tcase.settings, "")

			cfg := parse(t, doc, secretOptions(nil))
			if tcase.mutate != nil {
				tcase.mutate(cfg)
			}

			core, err := relaycore.New(t.Context(), cfg, &relaycore.Deps{})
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
				require.EqualError(
					t,
					err,
					`segment store kinds: two kinds of segment store have the same type: "redis"`,
				)

				return
			}

			require.NoError(t, err)
			require.NoError(t, core.Shutdown(t.Context()))
		})
	}
}

func canarySecret() string {
	return testsecret.Decode("Q0FOQVJZLVNFQ1JFVC1WQUxVRQ==")
}

// hookCall is the call of the webhook notifier that tells the flags of the body.
func hookCall(flags string) memhttp.Request {
	return memhttp.Request{
		Header: http.Header{"Content-Type": {"application/json"}},
		Method: http.MethodPost,
		URL:    hookURL,
		Body:   `{"meta":{"hostname":"host"},"flags":` + flags + `}`,
	}
}

// hookAdded is the flags of a call that adds the flag f with the value.
func hookAdded(value int) string {
	return fmt.Sprintf(`{"deleted":{},"added":{"f":{"variations":{"v":%d},"defaultRule":{"variation":"v"},`+
		`"trackEvents":true}},"updated":{}}`, value)
}

// hookUpdated is the flags of a call that changes the flag f from one value to another.
func hookUpdated(from, to int) string {
	flag := `{"variations":{"v":%d},"defaultRule":{"variation":"v"},"trackEvents":true}`

	return `{"deleted":{},"added":{},"updated":{"f":{"old_value":` + fmt.Sprintf(flag, from) +
		`,"new_value":` + fmt.Sprintf(flag, to) + `}}}`
}

// hookCalls are the calls that the network received, by body, with the host name of the machine replaced.
func hookCalls(network *memhttp.Net) []memhttp.Request {
	host, err := os.Hostname()
	if err != nil {
		host = "unknown"
	}

	calls := network.Requests()
	for i := range calls {
		calls[i].Body = strings.Replace(calls[i].Body, `"hostname":"`+host+`"`, `"hostname":"host"`, 1)
	}

	slices.SortFunc(calls, func(a, b memhttp.Request) int { return strings.Compare(a.Body, b.Body) })

	return calls
}
