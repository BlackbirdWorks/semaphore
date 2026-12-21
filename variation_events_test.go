package semaphore_test

import (
	"context"
	"errors"
	"fmt"
	"log/slog"
	"maps"
	"os"
	"path/filepath"
	"runtime"
	"sync"
	"sync/atomic"
	"testing"
	"time"

	"github.com/stretchr/testify/assert"
	"github.com/stretchr/testify/require"

	"github.com/blackbirdworks/semaphore"
	"github.com/blackbirdworks/semaphore/exporter"
	"github.com/blackbirdworks/semaphore/modules/core/ffcontext"
	"github.com/blackbirdworks/semaphore/retriever/fileretriever"
	"github.com/blackbirdworks/semaphore/testhelpers/fixtures"
	"github.com/blackbirdworks/semaphore/testhelpers/slogutil"
)

const (
	team = "team"
)

const (
	regionName = "region"
)

const ownedValueFlags = `
object-flag:
  variations:
    Default:
      theme: light
      limits:
        max: 3
      tags:
        - a
  defaultRule:
    variation: Default
  metadata:
    owner: team-b
array-flag:
  variations:
    Default:
      - a
      - nested:
          k: v
  defaultRule:
    variation: Default
disabled-flag:
  variations:
    Default:
      theme: light
  defaultRule:
    variation: Default
  disable: true
  metadata:
    owner: team-a
`

var (
	errFailing = errors.New("failing")
)

// gatedContext blocks the blockAt-th call of ExtractProtectedFields (0: never) until gate is
// closed. The last call of an evaluation is the one that builds its event, right before the event
// is handed to the exporters, which lets a test hold an evaluation at that point.
type gatedContext struct {
	ffcontext.Context

	calls   *atomic.Int64
	reached chan struct{}
	gate    chan struct{}
	blockAt int64
}

// finalFlushHookExporter runs onFinalFlush the first time it is called: it is the first exporter of
// the client and it only exports when the client is closed, after the event workers have exited.
type finalFlushHookExporter struct {
	onFinalFlush func()
	once         sync.Once
}

type collectingExporter struct {
	events []*exporter.FeatureEvent
	mu     sync.Mutex
}

type queueTestExporter struct {
	block  chan struct{} // when not nil, Export blocks until it is closed
	events atomic.Int64
	bulk   bool
	fail   bool
}

// captureExporter keeps the events it exports.
type captureExporter struct {
	events []exporter.ExportableEvent
	mu     sync.Mutex
}

func (c gatedContext) ExtractProtectedFields() ffcontext.ContextSpecifics {
	if n := c.calls.Add(1); c.blockAt > 0 && n == c.blockAt {
		close(c.reached)
		<-c.gate
	}

	return c.Context.ExtractProtectedFields()
}

func (*finalFlushHookExporter) IsBulk() bool { return true }

func (e *finalFlushHookExporter) Export(ctx context.Context, _ []exporter.ExportableEvent) error {
	e.once.Do(e.onFinalFlush)

	err := ctx.Err()
	if err != nil {
		return fmt.Errorf("context: %w", err)
	}

	return nil
}

// An evaluation that is still running when the client is closed (a request that obtained a flag
// set that is removed) must not lose its event because the workers are gone: the event is handed to
// the exporters directly and exported by their final flush.
func Test_EvaluationFinishingWhileTheClientCloses(t *testing.T) {
	t.Parallel()

	tests := []struct {
		name string
		// bulk is the type of the exporter that flushes after the hook of the first one.
		bulk         bool
		wantExported int64
		wantDropped  int64
	}{
		{name: "bulk exporter", bulk: true, wantExported: 2, wantDropped: 0},
		{name: "live exporter", bulk: false, wantExported: 2, wantDropped: 0},
	}
	for _, tt := range tests {
		t.Run(tt.name, func(t *testing.T) {
			t.Parallel()

			calls := &atomic.Int64{}
			newCtx := func(blockAt int64, reached, gate chan struct{}) ffcontext.Context {
				return gatedContext{
					Context: ffcontext.NewEvaluationContext(fixtures.ContextKindUser),
					calls:   calls, blockAt: blockAt, reached: reached, gate: gate,
				}
			}
			reached, gate := make(chan struct{}), make(chan struct{})
			lateDone := make(chan struct{})
			hook := &finalFlushHookExporter{}
			hook.onFinalFlush = func() {
				// the workers are gone: let the late evaluation finish and wait for it.
				close(gate)

				select {
				case <-lateDone:
				case <-time.After(time.Minute):
				}
			}
			second := &queueTestExporter{bulk: tt.bulk}
			client, err := semaphore.New(&semaphore.Config{
				PollingInterval: time.Hour,
				Retriever:       &fileretriever.Retriever{Path: fixtures.FlagConfigYAMLPath},
				DataExporters: []semaphore.DataExporter{
					{Exporter: hook, FlushInterval: time.Hour},
					{Exporter: second, FlushInterval: time.Hour},
				},
				LeveledLogger:                   nil,
				Name:                            nil,
				EvaluationContextEnrichment:     nil,
				Segments:                        nil,
				SegmentProvider:                 nil,
				PersistentFlagConfigurationFile: "",
				FileFormat:                      "",
				Environment:                     "",
				Notifiers:                       nil,
				Retrievers:                      nil,
				DataExporter: semaphore.DataExporter{
					Exporter:          nil,
					ExporterEventType: "",
					FlushInterval:     0,
					MaxEventInMemory:  0,
					MaxQueuedEvents:   0,
				},
				EventQueueSize:             0,
				ExporterCleanQueueInterval: 0,
				StartWithRetrieverError:    false,
				Offline:                    false,
				DisableNotifierOnInit:      false,
				EnablePollingJitter:        false,
			})
			require.NoError(t, err)

			// 1. a first evaluation, to learn how many calls build an event, and to have something to flush.
			calls.Store(0)

			_, err = client.BoolVariation(fixtures.FlagKeyTest, newCtx(0, nil, nil), false)
			require.NoError(t, err)

			perEvaluation := calls.Load()
			require.Positive(t, perEvaluation)

			// 2. an evaluation held right before its event is handed to the exporters.
			calls.Store(0)

			go func() {
				defer close(lateDone)

				_, err2 := client.BoolVariation(fixtures.FlagKeyTest, newCtx(perEvaluation, reached, gate), false)
				assert.NoError(t, err2)
			}()

			select {
			case <-reached:
			case <-time.After(time.Minute):
				require.Fail(t, "the evaluation did not reach the event")
			}

			// 3. the client closes; its final flush releases the evaluation.
			client.Close()
			assert.Equal(
				t,
				tt.wantExported,
				second.events.Load(),
				"the event of the evaluation that was running is exported",
			)
			assert.Equal(t, tt.wantDropped, client.DroppedEvents())
		})
	}
}

// An evaluation never waits for the log sink, even the one that finds the evaluation queue full:
// the warning about the dropped events is written by a goroutine of the client.
func Test_EvaluationNeverWaitsForTheLogSinkWhenEventsAreDropped(t *testing.T) {
	t.Parallel()

	tests := []struct {
		name       string
		queueSize  int
		evaluators int
		// wantProgress is whether every evaluator keeps evaluating while the log sink is blocked
		wantProgress bool
	}{
		{name: "queue of one event", queueSize: 1, evaluators: 4, wantProgress: true},
		{name: "queue of two events", queueSize: 2, evaluators: 8, wantProgress: true},
	}
	for _, tt := range tests {
		t.Run(tt.name, func(t *testing.T) {
			t.Parallel()

			sink := slogutil.NewGatedHandler(slog.DiscardHandler, "dropped")
			defer sink.Release()

			client, err := semaphore.New(&semaphore.Config{
				PollingInterval: time.Hour,
				Retriever:       &fileretriever.Retriever{Path: fixtures.FlagConfigYAMLPath},
				LeveledLogger:   slog.New(sink),
				EventQueueSize:  tt.queueSize,
				DataExporter: semaphore.DataExporter{
					Exporter: &queueTestExporter{bulk: true}, FlushInterval: time.Hour, MaxEventInMemory: 50,
				},
				Name:                            nil,
				EvaluationContextEnrichment:     nil,
				Segments:                        nil,
				SegmentProvider:                 nil,
				PersistentFlagConfigurationFile: "",
				FileFormat:                      "",
				Environment:                     "",
				Notifiers:                       nil,
				DataExporters:                   nil,
				Retrievers:                      nil,
				ExporterCleanQueueInterval:      0,
				StartWithRetrieverError:         false,
				Offline:                         false,
				DisableNotifierOnInit:           false,
				EnablePollingJitter:             false,
			})
			require.NoError(t, err)

			evaluated := make(chan int, 256)
			stop := make(chan struct{})

			var counting atomic.Bool

			wg := startEvaluators(client, tt.evaluators, &counting, evaluated, stop)

			defer func() {
				close(stop)
				sink.Release()
				wg.Wait()
				client.Close()
			}()

			// the warning about the dropped events is written at the first drop, and it blocks in the sink: no wait
			// for the queue to overflow, and no evaluation after this point is held by a sink that was not blocked
			select {
			case <-sink.Entered():
			case <-time.After(time.Minute):
				require.Fail(t, "the drop warning was not written")
			}

			// start reporting only after the drop warning blocks in the sink so evaluators never fill the channel first
			counting.Store(true)

			// every evaluator keeps evaluating while the sink is blocked.
			progressed := awaitEach(evaluated, tt.evaluators, 1000, time.After(time.Minute))
			assert.Equal(t, tt.wantProgress, progressed, "an evaluation is blocked by the log sink")
		})
	}
}

// startEvaluators runs the given number of evaluating goroutines until stop is closed; once counting is true, each
// evaluation started and completed afterwards is reported on evaluated with the number of its goroutine.
func startEvaluators(
	client *semaphore.Client, count int, counting *atomic.Bool, evaluated chan<- int, stop <-chan struct{},
) *sync.WaitGroup {
	var wg sync.WaitGroup

	for i := range count {
		wg.Go(func() {
			for {
				select {
				case <-stop:
					return
				default:
				}

				report := counting.Load()

				_, _ = client.BoolVariation(
					fixtures.FlagKeyTest,
					ffcontext.NewEvaluationContext(fixtures.ContextKindUser),
					false,
				)

				if !report {
					continue
				}

				select {
				case evaluated <- i:
				case <-stop:
					return
				}
			}
		})
	}

	return &wg
}

// awaitEach reports whether every one of count goroutines reported each evaluations before the bound fires.
func awaitEach(evaluated <-chan int, count, each int, bound <-chan time.Time) bool {
	seen := make([]int, count)

	for reached := 0; reached < count; {
		select {
		case i := <-evaluated:
			seen[i]++

			if seen[i] == each {
				reached++
			}
		case <-bound:
			return false
		}
	}

	return true
}

// the evaluation context enrichment (and the environment) is shared by all the evaluations:
// evaluating concurrently must not write it, nor modify the evaluation context of the callers.
func Test_EvaluationContextEnrichment_ConcurrentEvaluations(t *testing.T) {
	t.Parallel()

	tests := []struct {
		enrichment map[string]any
		// wantCustom is the custom attributes of the evaluation context of the callers afterwards and
		// wantEnrichment the configured enrichment afterwards: neither is modified
		wantCustom     map[string]any
		wantEnrichment map[string]any
		name           string
		environment    string
	}{
		{
			name: "enrichment and environment", environment: fixtures.EnvProd, enrichment: map[string]any{team: "a"},
			wantCustom: map[string]any{fixtures.AttrPlan: fixtures.PlanFree}, wantEnrichment: map[string]any{team: "a"},
		},
		{
			name:        "environment only",
			environment: fixtures.EnvProd,
			wantCustom:  map[string]any{fixtures.AttrPlan: fixtures.PlanFree},
		},
		{
			name: "enrichment only", enrichment: map[string]any{team: "a"},
			wantCustom: map[string]any{fixtures.AttrPlan: fixtures.PlanFree}, wantEnrichment: map[string]any{team: "a"},
		},
		{name: "nothing", wantCustom: map[string]any{fixtures.AttrPlan: fixtures.PlanFree}},
	}
	for _, tt := range tests {
		t.Run(tt.name, func(t *testing.T) {
			t.Parallel()

			client, err := semaphore.New(&semaphore.Config{
				PollingInterval:                 time.Hour,
				Retriever:                       &fileretriever.Retriever{Path: fixtures.FlagConfigYAMLPath},
				Environment:                     tt.environment,
				EvaluationContextEnrichment:     tt.enrichment,
				LeveledLogger:                   nil,
				Name:                            nil,
				Segments:                        nil,
				SegmentProvider:                 nil,
				PersistentFlagConfigurationFile: "",
				FileFormat:                      "",
				Notifiers:                       nil,
				DataExporters:                   nil,
				Retrievers:                      nil,
				DataExporter: semaphore.DataExporter{
					Exporter:          nil,
					ExporterEventType: "",
					FlushInterval:     0,
					MaxEventInMemory:  0,
					MaxQueuedEvents:   0,
				},
				EventQueueSize:             0,
				ExporterCleanQueueInterval: 0,
				StartWithRetrieverError:    false,
				Offline:                    false,
				DisableNotifierOnInit:      false,
				EnablePollingJitter:        false,
			})
			require.NoError(t, err)

			defer client.Close()

			shared := ffcontext.NewEvaluationContextBuilder(fixtures.ContextKindUser).
				AddCustom(fixtures.AttrPlan, fixtures.PlanFree).
				Build()

			var wg sync.WaitGroup
			for range 8 {
				wg.Go(func() {
					for range 100 {
						_, err2 := client.BoolVariation(fixtures.FlagKeyTest, shared, false)
						_ = client.AllFlagsState(shared)

						assert.NoError(t, err2)
					}
				})
			}

			wg.Wait()
			assert.Equal(t, tt.wantCustom, shared.GetCustom(),
				"the evaluation context of the caller must not be modified")
			assert.Len(t, client.EvaluationContextEnrichment(), len(tt.wantEnrichment),
				"the configured enrichment must not be modified")
		})
	}
}

func (*collectingExporter) IsBulk() bool { return true }

func (c *collectingExporter) Export(_ context.Context, ev []exporter.ExportableEvent) error {
	c.mu.Lock()
	defer c.mu.Unlock()

	for _, e := range ev {
		if fe, ok := e.(*exporter.FeatureEvent); ok {
			c.events = append(c.events, fe)
		}
	}

	return nil
}

// The evaluation context enrichment applies to the evaluation events too: the configured exporter
// metadata and anonymous status win over the ones of the caller, which is never modified.
func Test_EvaluationEvents_UseTheEnrichedContext(t *testing.T) {
	t.Parallel()

	meta := func(region string) map[string]any {
		return map[string]any{
			fixtures.GoFeatureFlagOrg: map[string]any{"exporterMetadata": map[string]any{regionName: region}},
		}
	}

	tests := []struct {
		name         string
		enrichment   map[string]any
		callerCustom map[string]any
		wantMetadata map[string]any
		wantKind     string
	}{
		{
			name:         "no enrichment",
			callerCustom: meta("us"),
			wantMetadata: map[string]any{regionName: "us"},
			wantKind:     fixtures.ContextKindUser,
		},
		{
			name:         "enriched metadata, caller has none",
			enrichment:   meta("eu"),
			wantMetadata: map[string]any{regionName: "eu"},
			wantKind:     fixtures.ContextKindUser,
		},
		{name: "enriched metadata wins over the caller's", enrichment: meta("eu"), callerCustom: meta("us"),
			wantMetadata: map[string]any{regionName: "eu"}, wantKind: fixtures.ContextKindUser},
		{name: "enriched anonymous", enrichment: map[string]any{fixtures.Anonymous: true}, wantKind: "anonymousUser"},
		{
			name:       "unrelated enrichment changes nothing",
			enrichment: map[string]any{"env": fixtures.EnvProd},
			callerCustom: meta(
				"us",
			),
			wantMetadata: map[string]any{regionName: "us"},
			wantKind:     fixtures.ContextKindUser,
		},
	}
	for _, tt := range tests {
		t.Run(tt.name, func(t *testing.T) {
			t.Parallel()

			exp := &collectingExporter{}
			client, err := semaphore.New(&semaphore.Config{
				PollingInterval:                 time.Hour,
				Retriever:                       &fileretriever.Retriever{Path: fixtures.FlagConfigYAMLPath},
				EvaluationContextEnrichment:     tt.enrichment,
				DataExporter:                    semaphore.DataExporter{Exporter: exp, FlushInterval: time.Hour},
				LeveledLogger:                   nil,
				Name:                            nil,
				Segments:                        nil,
				SegmentProvider:                 nil,
				PersistentFlagConfigurationFile: "",
				FileFormat:                      "",
				Environment:                     "",
				Notifiers:                       nil,
				DataExporters:                   nil,
				Retrievers:                      nil,
				EventQueueSize:                  0,
				ExporterCleanQueueInterval:      0,
				StartWithRetrieverError:         false,
				Offline:                         false,
				DisableNotifierOnInit:           false,
				EnablePollingJitter:             false,
			})
			require.NoError(t, err)

			ctx := ffcontext.NewEvaluationContext(fixtures.ContextKindUser)
			for k, v := range tt.callerCustom {
				ctx.AddCustomAttribute(k, v)
			}

			_, err = client.BoolVariation(fixtures.FlagKeyTest, ctx, false)
			require.NoError(t, err)
			client.Close()

			exp.mu.Lock()
			defer exp.mu.Unlock()

			require.Len(t, exp.events, 1)
			assert.Equal(t, tt.wantKind, exp.events[0].ContextKind)

			if tt.wantMetadata == nil {
				assert.Empty(t, exp.events[0].Metadata)
			} else {
				assert.Equal(t, tt.wantMetadata, exp.events[0].Metadata)
			}

			wantCustom := map[string]any{}
			maps.Copy(wantCustom, tt.callerCustom)
			assert.Equal(t, wantCustom, ctx.GetCustom(), "the caller's context is not modified")
		})
	}
}

func (e *queueTestExporter) IsBulk() bool { return e.bulk }

func (e *queueTestExporter) Export(_ context.Context, events []exporter.ExportableEvent) error {
	if e.block != nil {
		<-e.block
	}

	if e.fail {
		return errFailing
	}

	e.events.Add(int64(len(events)))

	return nil
}

// Test_EvaluationEventsAreQueuedNotSpawned checks that tracked evaluations are handed to a bounded
// queue drained by a small worker pool, instead of one goroutine per evaluation.
//
// [runtime.NumGoroutine] is process-wide and the other parallel tests of the package start clients,
// pollers and exporters, so it can only be used with a margin that dwarfs that noise (tens of
// goroutines). The exporter of the blocked cases never returns until the test releases it, so
// a goroutine-per-evaluation design would leave one parked goroutine per evaluation (thousands),
// while the queue design stays at the size of the worker pool whatever the number of evaluations.
// The growth must therefore stay below evals/goroutineRatio.
func Test_EvaluationEventsAreQueuedNotSpawned(t *testing.T) {
	t.Parallel()

	const flagFile = fixtures.FlagConfigYAMLPath
	// goroutineRatio: the growth must be under 1/10 of the evaluations (>= 500 for 5000 evaluations),
	// far above the noise of the parallel tests and far below a goroutine per evaluation.
	const goroutineRatio = 10

	tests := []struct {
		exp         func() *queueTestExporter
		name        string
		queueSize   int
		evals       int
		maxQueued   int64
		wantAll     bool // every event must reach the exporter on Close
		wantDropped bool
	}{
		{
			name: "healthy exporter: nothing is lost, even when closing right away",
			exp:  func() *queueTestExporter { return &queueTestExporter{bulk: true} }, queueSize: 100000,
			evals: 5000, wantAll: true,
		},
		{
			name: "non bulk exporter: nothing is lost",
			exp:  func() *queueTestExporter { return &queueTestExporter{bulk: false} }, queueSize: 100000,
			evals: 500, wantAll: true,
		},
		{
			name: "blocked bulk exporter: events wait in the queue, no goroutine per evaluation",
			exp: func() *queueTestExporter {
				return &queueTestExporter{bulk: true, block: make(chan struct{})}
			}, queueSize: 100000,
			evals: 5000, wantAll: true,
		},
		{
			name: "blocked non bulk exporter: events wait in the queue, no goroutine per evaluation",
			exp: func() *queueTestExporter {
				return &queueTestExporter{bulk: false, block: make(chan struct{})}
			}, queueSize: 100000,
			evals: 5000, wantAll: true,
		},
		{
			name: "blocked failing exporter: no goroutine per evaluation, events are dropped and counted",
			exp: func() *queueTestExporter {
				return &queueTestExporter{bulk: true, fail: true, block: make(chan struct{})}
			}, queueSize: 100,
			evals: 20000, maxQueued: 200, wantDropped: true,
		},
	}
	for _, tt := range tests {
		t.Run(tt.name, func(t *testing.T) {
			t.Parallel()

			exp := tt.exp()
			release := func() {
				if exp.block != nil {
					close(exp.block)
				}
			}
			before := runtime.NumGoroutine()
			client, err := semaphore.New(&semaphore.Config{
				PollingInterval: time.Hour,
				Retriever:       &fileretriever.Retriever{Path: flagFile},
				EventQueueSize:  tt.queueSize,
				DataExporter: semaphore.DataExporter{
					Exporter: exp, FlushInterval: time.Hour, MaxEventInMemory: 50, MaxQueuedEvents: tt.maxQueued,
				},
				LeveledLogger:                   nil,
				Name:                            nil,
				EvaluationContextEnrichment:     nil,
				Segments:                        nil,
				SegmentProvider:                 nil,
				PersistentFlagConfigurationFile: "",
				FileFormat:                      "",
				Environment:                     "",
				Notifiers:                       nil,
				DataExporters:                   nil,
				Retrievers:                      nil,
				ExporterCleanQueueInterval:      0,
				StartWithRetrieverError:         false,
				Offline:                         false,
				DisableNotifierOnInit:           false,
				EnablePollingJitter:             false,
			})
			require.NoError(t, err)

			var maxG atomic.Int64

			wg := evaluateConcurrently(client, tt.evals, &maxG)
			// the evaluations must never wait for a blocked exporter.
			done := make(chan struct{})

			go func() { wg.Wait(); close(done) }()

			select {
			case <-done:
			case <-time.After(time.Minute):
				release()
				require.Fail(t, "evaluations are blocked by the exporter")
			}

			if exp.block != nil {
				// the exporter is still blocked: parked goroutines are still alive.
				maxG.Store(max(maxG.Load(), int64(runtime.NumGoroutine())))
				assert.Less(t, int(maxG.Load())-before, tt.evals/goroutineRatio,
					"goroutines must not grow with the evaluations")
			}

			release()
			client.Close()

			if tt.wantAll {
				assert.Equal(t, int64(tt.evals), exp.events.Load())
				assert.Zero(t, client.DroppedEvents())
			}

			if tt.wantDropped {
				assert.Positive(t, client.DroppedEvents())
			}
		})
	}
}

// evaluateConcurrently evaluates evals times from four goroutines and records the largest goroutine count seen.
func evaluateConcurrently(client *semaphore.Client, evals int, maxG *atomic.Int64) *sync.WaitGroup {
	var wg sync.WaitGroup

	for range 4 {
		wg.Go(func() {
			for range evals / 4 {
				_, _ = client.BoolVariation(
					fixtures.FlagKeyTest,
					ffcontext.NewEvaluationContext(fixtures.ContextKindUser),
					false,
				)

				if g := int64(runtime.NumGoroutine()); g > maxG.Load() {
					maxG.Store(g)
				}
			}
		})
	}

	return &wg
}

// asMap and asSlice read a fixture container without failing the goroutine of the caller.
func asMap(t *testing.T, v any) map[string]any {
	t.Helper()

	got, ok := v.(map[string]any)
	assert.True(t, ok)

	return got
}

func asSlice(t *testing.T, v any) []any {
	t.Helper()

	got, ok := v.([]any)
	assert.True(t, ok)

	return got
}

func newOwnedValueClient(t *testing.T) *semaphore.Client {
	t.Helper()

	path := filepath.Join(t.TempDir(), "flags.yaml")
	require.NoError(t, os.WriteFile(path, []byte(ownedValueFlags), 0o600))

	client, err := semaphore.New(&semaphore.Config{
		PollingInterval:                 time.Hour,
		Retriever:                       &fileretriever.Retriever{Path: path},
		LeveledLogger:                   nil,
		Name:                            nil,
		EvaluationContextEnrichment:     nil,
		Segments:                        nil,
		SegmentProvider:                 nil,
		PersistentFlagConfigurationFile: "",
		FileFormat:                      "",
		Environment:                     "",
		Notifiers:                       nil,
		DataExporters:                   nil,
		Retrievers:                      nil,
		DataExporter: semaphore.DataExporter{
			Exporter:          nil,
			ExporterEventType: "",
			FlushInterval:     0,
			MaxEventInMemory:  0,
			MaxQueuedEvents:   0,
		},
		EventQueueSize:             0,
		ExporterCleanQueueInterval: 0,
		StartWithRetrieverError:    false,
		Offline:                    false,
		DisableNotifierOnInit:      false,
		EnablePollingJitter:        false,
	})
	require.NoError(t, err)

	t.Cleanup(client.Close)

	return client
}

// the object or array a caller receives belongs to it: changing it changes neither the next evaluation nor the
// flag, and the evaluations of a flag that overlap with those changes do not race.
func TestJSONVariation_ReturnedValueBelongsToTheCaller(t *testing.T) {
	t.Parallel()

	user := ffcontext.NewEvaluationContext("user")

	tests := []struct {
		want     any
		evaluate func(client *semaphore.Client) any
		mutate   func(t *testing.T, value any)
		name     string
	}{
		{
			name: "object",
			evaluate: func(client *semaphore.Client) any {
				v, err := client.JSONVariation("object-flag", user, nil)
				assert.NoError(t, err)

				return v
			},
			mutate: func(t *testing.T, value any) {
				t.Helper()

				obj := asMap(t, value)

				obj["theme"] = "dark"
				asMap(t, obj["limits"])["max"] = 99
				asSlice(t, obj["tags"])[0] = "z"
				obj["added"] = true
			},
			want: map[string]any{
				"theme":  "light",
				"limits": map[string]any{"max": 3},
				"tags":   []any{"a"},
			},
		},
		{
			name: "array",
			evaluate: func(client *semaphore.Client) any {
				v, err := client.JSONArrayVariation("array-flag", user, nil)
				assert.NoError(t, err)

				return v
			},
			mutate: func(t *testing.T, value any) {
				t.Helper()

				arr := asSlice(t, value)

				arr[0] = "z"
				asMap(t, asMap(t, arr[1])["nested"])["k"] = "changed"
			},
			want: []any{"a", map[string]any{"nested": map[string]any{"k": "v"}}},
		},
	}

	for _, tt := range tests {
		t.Run(tt.name, func(t *testing.T) {
			t.Parallel()

			client := newOwnedValueClient(t)

			first := tt.evaluate(client)
			assert.Equal(t, tt.want, first)

			tt.mutate(t, first)

			assert.Equal(t, tt.want, tt.evaluate(client), "the next evaluation returns the value that was changed")

			start := make(chan struct{})

			var wg sync.WaitGroup

			for range 8 {
				wg.Go(func() {
					<-start

					for range 100 {
						tt.mutate(t, tt.evaluate(client))
					}
				})
			}

			close(start)
			wg.Wait()

			assert.Equal(t, tt.want, tt.evaluate(client))
		})
	}
}

// the metadata of an evaluation belongs to the caller too, on the disabled path and on the type mismatch path:
// changing what the caller received leaves the flag and the next evaluations as they were.
func TestVariation_ReturnedMetadataBelongsToTheCaller(t *testing.T) {
	t.Parallel()

	user := ffcontext.NewEvaluationContext("user")

	tests := []struct {
		evaluate     func(client *semaphore.Client) (map[string]any, error)
		wantMetadata map[string]any
		name         string
		flagKey      string
		wantErr      bool
	}{
		{
			name:    "disabled flag",
			flagKey: "disabled-flag",
			evaluate: func(client *semaphore.Client) (map[string]any, error) {
				res, err := client.RawVariation("disabled-flag", user, nil)
				if err != nil {
					return res.Metadata, fmt.Errorf("raw variation: %w", err)
				}

				return res.Metadata, nil
			},
			wantMetadata: map[string]any{"owner": "team-a"},
		},
		{
			name:    "type mismatch",
			flagKey: "object-flag",
			evaluate: func(client *semaphore.Client) (map[string]any, error) {
				res, err := client.BoolVariationDetails("object-flag", user, false)
				if err != nil {
					return res.Metadata, fmt.Errorf("bool variation details: %w", err)
				}

				return res.Metadata, nil
			},
			wantMetadata: map[string]any{"owner": "team-b"},
			wantErr:      true,
		},
	}

	for _, tt := range tests {
		t.Run(tt.name, func(t *testing.T) {
			t.Parallel()

			client := newOwnedValueClient(t)

			for range 3 {
				metadata, err := tt.evaluate(client)
				require.Equal(t, tt.wantErr, err != nil)
				require.Equal(t, tt.wantMetadata, metadata)

				metadata["semaphore_cacheable"] = true
				delete(metadata, "owner")
			}

			flags, err := client.FlagsFromCache()
			require.NoError(t, err)
			assert.Equal(t, tt.wantMetadata, flags[tt.flagKey].GetMetadata())
		})
	}
}

// a flag that is not there answers the default value of the caller: nil stays nil.
func TestJSONVariation_MissingFlagReturnsTheDefault(t *testing.T) {
	t.Parallel()

	user := ffcontext.NewEvaluationContext("user")

	tests := []struct {
		evaluate func(client *semaphore.Client) (any, error)
		want     any
		name     string
	}{
		{
			name: "object, nil default",
			evaluate: func(client *semaphore.Client) (any, error) {
				value, err := client.JSONVariation("missing", user, nil)
				if err != nil {
					return value, fmt.Errorf("jsonvariation: %w", err)
				}

				return value, nil
			},
			want: map[string]any(nil),
		},
		{
			name: "object, default",
			evaluate: func(client *semaphore.Client) (any, error) {
				value, err := client.JSONVariation("missing", user, map[string]any{"a": 1})
				if err != nil {
					return value, fmt.Errorf("jsonvariation: %w", err)
				}

				return value, nil
			},
			want: map[string]any{"a": 1},
		},
		{
			name: "array, nil default",
			evaluate: func(client *semaphore.Client) (any, error) {
				value, err := client.JSONArrayVariation("missing", user, nil)
				if err != nil {
					return value, fmt.Errorf("jsonarray variation: %w", err)
				}

				return value, nil
			},
			want: []any(nil),
		},
		{
			name: "array, default",
			evaluate: func(client *semaphore.Client) (any, error) {
				value, err := client.JSONArrayVariation("missing", user, []any{"a"})
				if err != nil {
					return value, fmt.Errorf("jsonarray variation: %w", err)
				}

				return value, nil
			},
			want: []any{"a"},
		},
	}

	for _, tt := range tests {
		t.Run(tt.name, func(t *testing.T) {
			t.Parallel()

			got, err := tt.evaluate(newOwnedValueClient(t))
			require.Error(t, err)
			assert.Equal(t, tt.want, got)
		})
	}
}

func (*captureExporter) IsBulk() bool { return true }

func (e *captureExporter) Export(_ context.Context, events []exporter.ExportableEvent) error {
	e.mu.Lock()
	defer e.mu.Unlock()

	e.events = append(e.events, events...)

	return nil
}

// the event the exporter keeps and the value the caller received are two copies: changing the result after the
// evaluation changes neither the cache nor the event that is queued or exported.
func TestJSONVariation_EventValueIsNotTheValueOfTheCaller(t *testing.T) {
	t.Parallel()

	user := ffcontext.NewEvaluationContext("user")

	tests := []struct {
		evaluate  func(client *semaphore.Client) any
		mutate    func(t *testing.T, value any)
		wantEvent any
		name      string
	}{
		{
			name: "object",
			evaluate: func(client *semaphore.Client) any {
				v, err := client.JSONVariation("object-flag", user, nil)
				assert.NoError(t, err)

				return v
			},
			mutate: func(t *testing.T, value any) {
				t.Helper()

				asMap(t, value)["theme"] = "dark"
			},
			wantEvent: map[string]any{
				"theme":  "light",
				"limits": map[string]any{"max": 3},
				"tags":   []any{"a"},
			},
		},
		{
			name: "array",
			evaluate: func(client *semaphore.Client) any {
				v, err := client.JSONArrayVariation("array-flag", user, nil)
				assert.NoError(t, err)

				return v
			},
			mutate: func(t *testing.T, value any) {
				t.Helper()

				asSlice(t, value)[0] = "z"
			},
			wantEvent: []any{"a", map[string]any{"nested": map[string]any{"k": "v"}}},
		},
	}

	for _, tt := range tests {
		t.Run(tt.name, func(t *testing.T) {
			t.Parallel()

			path := filepath.Join(t.TempDir(), "flags.yaml")
			require.NoError(t, os.WriteFile(path, []byte(ownedValueFlags), 0o600))

			exp := &captureExporter{}
			client, err := semaphore.New(&semaphore.Config{
				PollingInterval: time.Hour,
				Retriever:       &fileretriever.Retriever{Path: path},
				DataExporter: semaphore.DataExporter{
					Exporter:         exp,
					FlushInterval:    time.Hour,
					MaxEventInMemory: 50,
				},
				LeveledLogger:                   nil,
				Name:                            nil,
				EvaluationContextEnrichment:     nil,
				Segments:                        nil,
				SegmentProvider:                 nil,
				PersistentFlagConfigurationFile: "",
				FileFormat:                      "",
				Environment:                     "",
				Notifiers:                       nil,
				DataExporters:                   nil,
				Retrievers:                      nil,
				EventQueueSize:                  0,
				ExporterCleanQueueInterval:      0,
				StartWithRetrieverError:         false,
				Offline:                         false,
				DisableNotifierOnInit:           false,
				EnablePollingJitter:             false,
			})
			require.NoError(t, err)

			tt.mutate(t, tt.evaluate(client))

			// closing the client flushes the events.
			client.Close()

			exp.mu.Lock()
			defer exp.mu.Unlock()

			require.Len(t, exp.events, 1)

			event, ok := exp.events[0].(*exporter.FeatureEvent)
			require.True(t, ok)
			assert.Equal(t, tt.wantEvent, event.Value)
		})
	}
}
