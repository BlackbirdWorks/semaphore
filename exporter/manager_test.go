package exporter_test

import (
	"bytes"
	"context"
	"errors"
	"fmt"
	"log/slog"
	"math"
	"os"
	"runtime/pprof"
	"slices"
	"strconv"
	"strings"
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
	"github.com/blackbirdworks/semaphore/testhelpers"
	"github.com/blackbirdworks/semaphore/testhelpers/fixtures"
	"github.com/blackbirdworks/semaphore/testhelpers/mock"
	"github.com/blackbirdworks/semaphore/testhelpers/slogutil"
)

const (
	defaultVarKey = "defaultVar"
	leakcheck     = "leakcheck"
)

var errRandom = errors.New("random err")

// batchRecorder is a bulk exporter that records the size of every batch it receives.
type batchRecorder struct {
	batches []int
	mu      sync.Mutex
}

type batchAdder interface {
	AddAll([]testhelpers.ExportableMockEvent)
}

type countingExporter struct {
	events atomic.Int64
	calls  atomic.Int64
	bulk   bool
	fail   bool
}

// firstFailsExporter blocks its first Export until release is closed, then fails it; the following
// calls succeed. It records, on the clock of the test, when each call starts and when the first one ended.
type firstFailsExporter struct {
	clock    *stepClock
	firstEnd time.Time
	release  chan struct{}
	started  chan struct{}
	starts   []time.Time
	mu       sync.Mutex
}

type addRecorder struct {
	exporter.NoDrops

	got []*exporter.FeatureEvent
}

// stepClock is a clock that the test moves.
type stepClock struct {
	at time.Time
	mu sync.Mutex
}

// downThenUp fails until recovered is set; it counts its calls.
type downThenUp struct {
	recovered atomic.Bool
	calls     atomic.Int64
}

func TestDataExporterManager_flushWithTime(t *testing.T) {
	t.Parallel()

	tests := []struct {
		mockExporter mock.ExporterMock
		name         string
		wantExported int
	}{
		{
			name:         "flushTime: classic exporter",
			mockExporter: &mock.Exporter{Bulk: true},
			wantExported: 1,
		},
	}
	for _, tt := range tests {
		t.Run(tt.name, func(t *testing.T) {
			t.Parallel()

			dataExporterMock := []exporter.Config{
				{
					FlushInterval:    10 * time.Millisecond,
					MaxEventInMemory: 1000,
					Exporter:         tt.mockExporter,
					Now:              nil,
					MaxQueuedEvents:  0,
					MaxBytes:         0,
					MaxFlushBackoff:  0,
					RetryMaxElapsed:  0,
				},
			}

			mgr := exporter.NewManager[*exporter.FeatureEvent](
				dataExporterMock,
				exporter.DefaultExporterCleanQueueInterval,
				nil,
			)

			go mgr.Start()
			defer func() { require.NoError(t, mgr.Stop(context.Background())) }()

			// Initialize inputEvents slice
			inputEvents := []*exporter.FeatureEvent{
				exporter.NewFeatureEvent(&exporter.FeatureEventParams{
					Context: ffcontext.NewEvaluationContextBuilder(fixtures.UserKeyABCD).
						AddCustom(fixtures.Anonymous, true).
						Build(),
					FlagKey:   fixtures.UserKeyRandom,
					Value:     "YO",
					Variation: defaultVarKey,
					Failed:    false,
					Version:   "",
					Source:    fixtures.SourceServer,
					Metadata:  nil,
				}),
			}

			want := make([]exporter.ExportableEvent, len(inputEvents))
			for i, event := range inputEvents {
				mgr.AddEvent(event)
				want[i] = event
			}

			// the flush by time exports everything: wait for it (the timeout only bounds a failure)
			require.Eventually(t, func() bool {
				return len(tt.mockExporter.GetExportedEvents()) >= len(want)
			}, 30*time.Second, 5*time.Millisecond, "the events were never exported")
			assert.Len(t, tt.mockExporter.GetExportedEvents(), tt.wantExported)
			assert.Equal(t, want, tt.mockExporter.GetExportedEvents())
		})
	}
}

func TestDataExporterManager_flushWithNumberOfEvents(t *testing.T) {
	t.Parallel()

	tests := []struct {
		mockExporter mock.ExporterMock
		name         string
		wantExported int
	}{
		{
			name:         "flushWithNumberOfEvents: classic exporter",
			mockExporter: &mock.Exporter{Bulk: true},
			wantExported: 100,
		},
	}
	for _, tt := range tests {
		t.Run(tt.name, func(t *testing.T) {
			t.Parallel()

			dataExporterMock := []exporter.Config{
				{
					FlushInterval:    time.Hour, // only the number of events triggers the flush, never the ticker
					MaxEventInMemory: 100,
					Exporter:         tt.mockExporter,
					Now:              nil,
					MaxQueuedEvents:  0,
					MaxBytes:         0,
					MaxFlushBackoff:  0,
					RetryMaxElapsed:  0,
				},
			}

			mgr := exporter.NewManager[*exporter.FeatureEvent](
				dataExporterMock,
				exporter.DefaultExporterCleanQueueInterval,
				nil,
			)

			go mgr.Start()
			defer func() { require.NoError(t, mgr.Stop(context.Background())) }()

			// Initialize inputEvents slice
			inputEvents := make([]*exporter.FeatureEvent, 0, 101)
			for range 101 {
				inputEvents = append(inputEvents, exporter.NewFeatureEvent(&exporter.FeatureEventParams{
					Context: ffcontext.NewEvaluationContextBuilder(fixtures.UserKeyABCD).
						AddCustom(fixtures.Anonymous, true).
						Build(),
					FlagKey:   fixtures.UserKeyRandom,
					Value:     "YO",
					Variation: defaultVarKey,
					Failed:    false,
					Version:   "",
					Source:    fixtures.SourceServer,
					Metadata:  nil,
				}))
			}

			want := make([]exporter.ExportableEvent, len(inputEvents))
			for i, event := range inputEvents {
				mgr.AddEvent(event)
				want[i] = event
			}

			assert.Len(t, tt.mockExporter.GetExportedEvents(), tt.wantExported)
			assert.Equal(t, want[:tt.wantExported], tt.mockExporter.GetExportedEvents())
		})
	}
}

func TestDataExporterManager_defaultFlush(t *testing.T) {
	t.Parallel()

	tests := []struct {
		mockExporter mock.ExporterMock
		name         string
		wantExported int
	}{
		{
			name:         "classic exporter",
			mockExporter: &mock.Exporter{Bulk: true},
			wantExported: 100000,
		},
	}

	for _, tt := range tests {
		t.Run(tt.name, func(t *testing.T) {
			t.Parallel()

			dataExporterMock := []exporter.Config{
				{
					FlushInterval:    0,
					MaxEventInMemory: 0,
					Exporter:         tt.mockExporter,
					Now:              nil,
					MaxQueuedEvents:  0,
					MaxBytes:         -1, // off: the test is about the count trigger
					MaxFlushBackoff:  0,
					RetryMaxElapsed:  0,
				},
			}

			mgr := exporter.NewManager[*exporter.FeatureEvent](
				dataExporterMock, exporter.DefaultExporterCleanQueueInterval, nil)

			go mgr.Start()
			defer func() { require.NoError(t, mgr.Stop(context.Background())) }()

			// Initialize inputEvents slice
			inputEvents := make([]*exporter.FeatureEvent, 0, 100001)
			for range 100001 {
				inputEvents = append(inputEvents, exporter.NewFeatureEvent(&exporter.FeatureEventParams{
					Context: ffcontext.NewEvaluationContextBuilder(fixtures.UserKeyABCD).
						AddCustom(fixtures.Anonymous, true).
						Build(),
					FlagKey:   fixtures.UserKeyRandom,
					Value:     "YO",
					Variation: defaultVarKey,
					Failed:    false,
					Version:   "",
					Source:    fixtures.SourceServer,
					Metadata:  nil,
				}))
			}

			want := make([]exporter.ExportableEvent, len(inputEvents))
			for i, event := range inputEvents {
				mgr.AddEvent(event)
				want[i] = event
			}

			assert.Len(t, tt.mockExporter.GetExportedEvents(), tt.wantExported)
			assert.Equal(t, want[:tt.wantExported], tt.mockExporter.GetExportedEvents())
		})
	}
}

func TestDataExporterManager_exporterReturnError(t *testing.T) {
	t.Parallel()

	mockExporter := mock.Exporter{Err: errRandom, ExpectedNumberErr: 1, Bulk: true}
	dataExporterMock := []exporter.Config{
		{
			FlushInterval:    10 * time.Minute,
			MaxEventInMemory: 100,
			Exporter:         &mockExporter,
			Now:              nil,
			MaxQueuedEvents:  0,
			MaxBytes:         0,
			MaxFlushBackoff:  0,
			RetryMaxElapsed:  0,
		},
	}

	file, err := os.CreateTemp(t.TempDir(), "log")
	require.NoError(t, err)

	defer func() { require.NoError(t, file.Close()) }()
	defer func() { require.NoError(t, os.Remove(file.Name())) }()

	logger, logs := slogutil.NewObserver(slog.LevelInfo)

	mgr := exporter.NewManager[*exporter.FeatureEvent](dataExporterMock,
		exporter.DefaultExporterCleanQueueInterval, logger)

	go mgr.Start()
	defer func() { require.NoError(t, mgr.Stop(context.Background())) }()

	// Initialize inputEvents slice
	inputEvents := make([]*exporter.FeatureEvent, 0, 201)
	for range 201 {
		inputEvents = append(inputEvents, exporter.NewFeatureEvent(&exporter.FeatureEventParams{
			Context: ffcontext.NewEvaluationContextBuilder(fixtures.UserKeyABCD).
				AddCustom(fixtures.Anonymous, true).
				Build(),
			FlagKey:   fixtures.UserKeyRandom,
			Value:     "YO",
			Variation: defaultVarKey,
			Failed:    false,
			Version:   "",
			Source:    fixtures.SourceServer,
			Metadata:  nil,
		}))
	}

	want := make([]exporter.ExportableEvent, len(inputEvents))
	for i, event := range inputEvents {
		mgr.AddEvent(event)
		want[i] = event
	}
	// check that the first 100 events are exported
	assert.Equal(t, want[:100], mockExporter.GetExportedEvents()[:100])

	entries := logs.All()
	require.Len(t, entries, 1, logs.Dump())
	assert.Equal(t, "error while exporting the pending events", entries[0].Message)
	assert.Equal(t, slog.LevelError, entries[0].Level)
	require.Len(t, entries[0].Attrs, 2, logs.Dump())

	for _, attr := range entries[0].Attrs {
		switch attr.Key {
		case "component":
			assert.Equal(t, "exporter", attr.Value.Resolve().Any())
		case "error":
			err2, ok := attr.Value.Resolve().Any().(error)
			assert.True(t, ok && errors.Is(err2, errRandom), "the error attribute wraps errRandom: %v", attr.Value)
		default:
			assert.Failf(t, "unexpected attribute", "%s", attr.Key)
		}
	}
}

func TestDataExporterManager_nonBulkExporter(t *testing.T) {
	t.Parallel()

	mockExporter := mock.Exporter{Bulk: false}
	dataExporterMock := []exporter.Config{
		{
			FlushInterval:    0,
			MaxEventInMemory: 0,
			Exporter:         &mockExporter,
			Now:              nil,
			MaxQueuedEvents:  0,
			MaxBytes:         0,
			MaxFlushBackoff:  0,
			RetryMaxElapsed:  0,
		},
	}

	mgr := exporter.NewManager[*exporter.FeatureEvent](
		dataExporterMock, exporter.DefaultExporterCleanQueueInterval, nil)
	defer func() { require.NoError(t, mgr.Stop(context.Background())) }()

	// Initialize inputEvents slice
	inputEvents := make([]*exporter.FeatureEvent, 0, 100)
	for range 100 {
		inputEvents = append(inputEvents, exporter.NewFeatureEvent(&exporter.FeatureEventParams{
			Context: ffcontext.NewEvaluationContextBuilder(fixtures.UserKeyABCD).
				AddCustom(fixtures.Anonymous, true).
				Build(),
			FlagKey:   fixtures.UserKeyRandom,
			Value:     "YO",
			Variation: defaultVarKey,
			Failed:    false,
			Version:   "",
			Source:    fixtures.SourceServer,
			Metadata:  nil,
		}))
	}

	want := make([]exporter.ExportableEvent, len(inputEvents))
	for i, event := range inputEvents {
		mgr.AddEvent(event)
		want[i] = event
	}

	// A live exporter receives the events from a goroutine of its own: wait for them, the timeout only bounds a failure.
	require.Eventually(t, func() bool { return len(mockExporter.GetExportedEvents()) == len(want) },
		10*time.Second, 5*time.Millisecond, "the live exporter did not receive the events")
	assert.Equal(t, want, mockExporter.GetExportedEvents())
}

func TestAddExporterMetadataFromContextToExporter(t *testing.T) {
	t.Parallel()

	tests := []struct {
		ctx  ffcontext.EvaluationContext
		want map[string]any
		name string
	}{
		{
			name: "extract exporter metadata from context",
			ctx: ffcontext.NewEvaluationContextBuilder("targeting-key").
				AddCustom("gofeatureflag", map[string]any{
					"exporterMetadata": map[string]any{
						"key1": "value1",
						"key2": 123,
						"key3": true,
						"key4": 123.45,
					},
				}).
				Build(),
			want: map[string]any{
				"key1": "value1",
				"key2": 123,
				"key3": true,
				"key4": 123.45,
			},
		},
		{
			name: "no exporter metadata in the context",
			ctx:  ffcontext.NewEvaluationContextBuilder("targeting-key").Build(),
			want: nil,
		},
	}

	for _, tt := range tests {
		t.Run(tt.name, func(t *testing.T) {
			t.Parallel()

			mockExporter := &mock.Exporter{}
			config := semaphore.Config{
				Retriever: &fileretriever.Retriever{Path: "../testdata/flag-config.yaml"},
				DataExporter: semaphore.DataExporter{
					Exporter:      mockExporter,
					FlushInterval: 100 * time.Millisecond,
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
				PollingInterval:                 0,
				EventQueueSize:                  0,
				ExporterCleanQueueInterval:      0,
				StartWithRetrieverError:         false,
				Offline:                         false,
				DisableNotifierOnInit:           false,
				EnablePollingJitter:             false,
			}
			goff, err := semaphore.New(&config)
			require.NoError(t, err)

			defer goff.Close()

			_, err = goff.BoolVariation(fixtures.FlagKeyTest, tt.ctx, false)
			require.NoError(t, err)

			// The event is collected in a goroutine and exported by the flush ticker, so we
			// can't rely on a fixed sleep: a loaded CI runner can stall past the tick.
			require.Eventually(t, func() bool {
				return len(mockExporter.GetExportedEvents()) == 1
			}, 10*time.Second, 10*time.Millisecond,
				"the flush ticker never exported the evaluation event")

			switch val := mockExporter.GetExportedEvents()[0].(type) {
			case *exporter.FeatureEvent:
				assert.Equal(t, tt.want, val.Metadata)
			default:
				assert.Fail(t, "The exported event is not a FeatureEvent")
			}
		})
	}
}

// TestDataExporterManager_multipleExporters runs a live exporter and a bulk exporter side by side. The bulk
// exporter flushes on its size only: its interval is an hour, so no ticker can fire during the test and the
// assertions do not depend on timing.
func TestDataExporterManager_multipleExporters(t *testing.T) {
	t.Parallel()

	const bulkSize = 100

	mockExporter1 := mock.Exporter{Bulk: false}
	mockExporter2 := mock.Exporter{Bulk: true}
	dataExporterMock := []exporter.Config{
		{
			FlushInterval:    0,
			MaxEventInMemory: 0,
			Exporter:         &mockExporter1,
			Now:              nil,
			MaxQueuedEvents:  0,
			MaxBytes:         0,
			MaxFlushBackoff:  0,
			RetryMaxElapsed:  0,
		},
		{
			FlushInterval:    time.Hour, // only the number of events triggers the flush, never the ticker
			MaxEventInMemory: bulkSize,
			Exporter:         &mockExporter2,
			Now:              nil,
			MaxQueuedEvents:  0,
			MaxBytes:         0,
			MaxFlushBackoff:  0,
			RetryMaxElapsed:  0,
		},
	}

	mgr := exporter.NewManager[*exporter.FeatureEvent](
		dataExporterMock, exporter.DefaultExporterCleanQueueInterval, nil)

	go mgr.Start()
	defer func() { require.NoError(t, mgr.Stop(context.Background())) }()

	events := make([]*exporter.FeatureEvent, bulkSize)
	for i := range events {
		events[i] = exporter.NewFeatureEvent(&exporter.FeatureEventParams{
			Context: ffcontext.NewEvaluationContextBuilder(fixtures.UserKeyABCD).
				AddCustom(fixtures.Anonymous, true).
				Build(),
			FlagKey:   fixtures.UserKeyRandom,
			Value:     "YO",
			Variation: defaultVarKey,
			Failed:    false,
			Version:   "",
			Source:    fixtures.SourceServer,
			Metadata:  nil,
		})
	}

	// One event short of the size: the live exporter has everything, the bulk exporter nothing (and nothing can
	// flush it: the size is not reached and the ticker is an hour away).
	for _, event := range events[:bulkSize-1] {
		mgr.AddEvent(event)
	}

	require.Eventually(t, func() bool { return len(mockExporter1.GetExportedEvents()) == bulkSize-1 },
		10*time.Second, 5*time.Millisecond, "the live exporter did not receive the events")
	assert.Empty(t, mockExporter2.GetExportedEvents(), "the bulk exporter waits for its size")

	// The event that reaches the size flushes the bulk exporter, in order.
	mgr.AddEvent(events[bulkSize-1])

	require.Eventually(t, func() bool { return len(mockExporter2.GetExportedEvents()) == bulkSize },
		10*time.Second, 5*time.Millisecond, "the bulk exporter did not flush at its size")
	require.Eventually(t, func() bool { return len(mockExporter1.GetExportedEvents()) == bulkSize },
		10*time.Second, 5*time.Millisecond, "the live exporter did not receive the last event")

	want := make([]exporter.ExportableEvent, len(events))
	for i, event := range events {
		want[i] = event
	}

	assert.Equal(t, want, mockExporter2.GetExportedEvents())
	assert.Equal(t, want, mockExporter1.GetExportedEvents())
}

func (r *batchRecorder) Export(_ context.Context, events []exporter.ExportableEvent) error {
	r.mu.Lock()
	defer r.mu.Unlock()

	r.batches = append(r.batches, len(events))

	return nil
}

func (*batchRecorder) IsBulk() bool { return true }

func (r *batchRecorder) sizes() []int {
	r.mu.Lock()
	defer r.mu.Unlock()

	return slices.Clone(r.batches)
}

func (r *batchRecorder) total() int {
	return sum(r.sizes())
}

func sum(values []int) int {
	total := 0
	for _, v := range values {
		total += v
	}

	return total
}

// TestDataExporterManagerMultipleExportersWithDifferentFlushInterval checks the two flush triggers on their
// own, without sleeps: the exporter with an interval flushes without reaching a count, and the exporter with
// a threshold flushes exactly once, with all of its 100 events, when the 100th arrives (a threshold of 50
// would give two batches of 50, a threshold above 100 would never flush).
func TestDataExporterManagerMultipleExportersWithDifferentFlushInterval(t *testing.T) {
	t.Parallel()

	timed := &batchRecorder{}
	counted := &batchRecorder{}
	mgr := exporter.NewManager[*exporter.FeatureEvent](
		[]exporter.Config{
			{
				FlushInterval:    50 * time.Millisecond,
				MaxEventInMemory: 0,
				Exporter:         timed,
				Now:              nil,
				MaxQueuedEvents:  0,
				MaxBytes:         0,
				MaxFlushBackoff:  0,
				RetryMaxElapsed:  0,
			},
			{
				FlushInterval:    0,
				MaxEventInMemory: 100,
				Exporter:         counted,
				Now:              nil,
				MaxQueuedEvents:  0,
				MaxBytes:         0,
				MaxFlushBackoff:  0,
				RetryMaxElapsed:  0,
			},
		}, exporter.DefaultExporterCleanQueueInterval, nil)

	go mgr.Start()
	defer func() { require.NoError(t, mgr.Stop(context.Background())) }()

	assert.Empty(t, timed.sizes())
	assert.Empty(t, counted.sizes())

	for range 100 {
		mgr.AddEvent(exporter.NewFeatureEvent(&exporter.FeatureEventParams{
			Context: ffcontext.NewEvaluationContextBuilder(fixtures.UserKeyABCD).
				AddCustom(fixtures.Anonymous, true).
				Build(),
			FlagKey:   fixtures.UserKeyRandom,
			Value:     "YO",
			Variation: defaultVarKey,
			Failed:    false,
			Version:   "",
			Source:    fixtures.SourceServer,
			Metadata:  nil,
		}))
	}

	require.Eventually(t, func() bool { return timed.total() == 100 },
		10*time.Second, 5*time.Millisecond, "the interval exporter did not flush all its events")
	require.Eventually(t, func() bool { return counted.total() == 100 },
		10*time.Second, 5*time.Millisecond, "the threshold exporter did not flush all its events")

	assert.Equal(t, []int{100}, counted.sizes(), "the threshold exporter must flush once, at 100 events")
	assert.NotContains(t, timed.sizes(), 0)
}

func TestDataExporterManager_ValidateNumberOfEvents(t *testing.T) {
	t.Parallel()

	// We are running the same test multiple times to have more chance to have a race condition.
	for i := 1; i < 20; i++ {
		t.Run(fmt.Sprintf("ValidateNumberOfEvents #%d", i), func(t *testing.T) {
			t.Parallel()

			mockExporter := mock.Exporter{Bulk: true}
			// Init the client with a file retriever.
			client, err := semaphore.New(&semaphore.Config{
				PollingInterval: 10 * time.Second,
				LeveledLogger:   slog.Default(),
				Retriever: &fileretriever.Retriever{
					Path: "../testdata/flag-config.yaml",
				},
				DataExporter: semaphore.DataExporter{
					FlushInterval:    150 * time.Millisecond,
					MaxEventInMemory: 100,
					Exporter:         &mockExporter,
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
				EventQueueSize:                  0,
				ExporterCleanQueueInterval:      0,
				StartWithRetrieverError:         false,
				Offline:                         false,
				DisableNotifierOnInit:           false,
				EnablePollingJitter:             false,
			})
			require.NoError(t, err)

			// create users
			user1 := ffcontext.
				NewEvaluationContextBuilder("aea2fdc1-b9a0-417a-b707-0c9083de68e3").
				AddCustom(fixtures.Anonymous, true).
				Build()
			user2 := ffcontext.NewEvaluationContext("332460b9-a8aa-4f7a-bc5d-9cc33632df9a")

			_, err = client.BoolVariation(fixtures.FlagKeyTest, user1, false)
			require.NoError(t, err)

			_, err = client.BoolVariation(fixtures.FlagKeyTest, user2, false)
			require.NoError(t, err)

			_, err = client.StringVariation("test-flag2", user1, "defaultValue")
			testhelpers.LogError(t, err)

			_, err = client.JSONVariation(
				"test-flag2",
				user1,
				map[string]any{"test": fixtures.PlaceholderToto},
			)
			testhelpers.LogError(t, err)
			// Events are collected in a goroutine (see notifyVariation) and exported by the
			// flush ticker. A fixed sleep only gives us one or two ticks of margin, so a CI
			// stall (very common on the Windows runner) makes every tick fire before the
			// events reach the event store, and we export nothing.
			require.Eventually(t, func() bool {
				return len(mockExporter.GetExportedEvents()) == 4
			}, 10*time.Second, 10*time.Millisecond,
				"the flush ticker never exported the 4 evaluation events")

			// Close() waits for the in-flight collect goroutines and then flushes, so the last
			// 2 events are exported synchronously and this assertion needs no waiting.
			_, err = client.BoolVariation(fixtures.FlagKeyTest, user1, false)
			require.NoError(t, err)

			_, err = client.BoolVariation(fixtures.FlagKeyTest, user2, false)
			require.NoError(t, err)
			client.Close() // a flush is triggered here
			assert.Len(t, mockExporter.GetExportedEvents(), 6)
		})
	}
}

// goroutinesLabeled counts the goroutines that carry the pprof label key=value. The goroutines started by
// code that runs under [pprof.Do] inherit its labels, so the count is scoped to what one test started
// and does not depend on the other tests running in parallel.
func goroutinesLabeled(key, value string) int {
	var buf bytes.Buffer

	err := pprof.Lookup("goroutine").WriteTo(&buf, 1)
	if err != nil {
		return -1
	}

	want := fmt.Sprintf("%q:%q", key, value)
	total, current := 0, 0

	for line := range strings.SplitSeq(buf.String(), "\n") {
		if n, _, ok := strings.Cut(line, " @ "); ok {
			v, parseErr := strconv.Atoi(n)
			if parseErr == nil {
				current = v
			}

			continue
		}

		if strings.HasPrefix(line, "# labels:") && strings.Contains(line, want) {
			total += current
		}
	}

	return total
}

// TestDataExporterManager_StopReleasesEverything checks the two things Stop() has to guarantee:
// it is safe to call several times, since callers are free to Close() a client twice, and it
// releases every goroutine it started, including the event store cleaner. Forgetting the store
// leaks one goroutine and the events it retains per client, which is unbounded for the relay
// proxy since it builds a client per flagset on every hot reload. The goroutines are counted by
// pprof label, so only the ones of the managers of the test are looked at.
func TestDataExporterManager_StopReleasesEverything(t *testing.T) {
	t.Parallel()

	tests := []struct {
		name          string
		nbManagers    int
		wantRunning   int
		wantStopTwice bool
	}{
		{name: "one manager", nbManagers: 1, wantRunning: 0, wantStopTwice: true},
		{name: "one manager stopped once", nbManagers: 1, wantRunning: 0, wantStopTwice: false},
		{name: "many managers", nbManagers: 50, wantRunning: 0, wantStopTwice: true},
	}
	for _, tt := range tests {
		t.Run(tt.name, func(t *testing.T) {
			t.Parallel()

			label := t.Name()
			started := 0

			pprof.Do(t.Context(), pprof.Labels(leakcheck, label), func(ctx context.Context) {
				for range tt.nbManagers {
					mgr := exporter.NewManager[*exporter.FeatureEvent](
						[]exporter.Config{
							{
								FlushInterval:    10 * time.Millisecond,
								MaxEventInMemory: 100,
								Exporter:         &mock.Exporter{Bulk: true},
								Now:              nil,
								MaxQueuedEvents:  0,
								MaxBytes:         0,
								MaxFlushBackoff:  0,
								RetryMaxElapsed:  0,
							},
						},
						10*time.Millisecond,
						nil,
					)
					mgr.Start()
					mgr.AddEvent(exporter.NewFeatureEvent(&exporter.FeatureEventParams{
						Context:   ffcontext.NewEvaluationContextBuilder(fixtures.UserKeyABCD).Build(),
						FlagKey:   fixtures.UserKeyRandom,
						Value:     "YO",
						Variation: defaultVarKey,
						Failed:    false,
						Version:   "",
						Source:    fixtures.SourceServer,
						Metadata:  nil,
					}))

					started = max(started, goroutinesLabeled(leakcheck, label))

					require.NoError(t, mgr.Stop(ctx))
					// Close() can legitimately be called twice, and Stop() used to panic with
					// "close of closed channel" on the second call.
					if tt.wantStopTwice {
						assert.NotPanics(t, func() { assert.NoError(t, mgr.Stop(ctx)) })
					}
				}
			})

			assert.Positive(t, started, "the managers must have started goroutines, or the check proves nothing")
			require.Eventually(t, func() bool {
				return goroutinesLabeled(leakcheck, label) == tt.wantRunning
			}, 10*time.Second, 20*time.Millisecond,
				"Stop() leaked goroutines of the %d managers of the test", tt.nbManagers)
		})
	}
}

func Test_EventStore_AddAll(t *testing.T) {
	t.Parallel()

	tests := []struct {
		name        string
		batches     []int
		limit       int64
		wantStored  int64
		wantDropped int64
	}{
		{name: "unlimited", limit: 0, batches: []int{3, 4}, wantStored: 7},
		{
			name:        "batch crossing the limit keeps the first events",
			limit:       5,
			batches:     []int{3, 4},
			wantStored:  5,
			wantDropped: 2,
		},
		{name: "empty batch", limit: 5, batches: []int{0}, wantStored: 0},
	}
	for _, tt := range tests {
		t.Run(tt.name, func(t *testing.T) {
			t.Parallel()

			store := exporter.NewEventStoreWithLimit[testhelpers.ExportableMockEvent](time.Hour, tt.limit, nil)
			defer store.Stop()

			store.AddConsumer("c")

			for _, n := range tt.batches {
				batch := make([]testhelpers.ExportableMockEvent, n)
				for i := range batch {
					batch[i] = testhelpers.NewExportableMockEvent("e")
				}

				ba, ok := store.(batchAdder)
				require.True(t, ok)
				ba.AddAll(batch)
			}

			assert.Equal(t, tt.wantStored, store.GetTotalEventCount())
			dc, ok := store.(droppedCounter)
			require.True(t, ok)
			assert.Equal(t, tt.wantDropped, dc.DroppedEvents())

			pending, err := store.GetPendingEventCount("c")
			require.NoError(t, err)
			assert.Equal(t, tt.wantStored, pending, "offsets are contiguous: dropped events use none")
		})
	}
}

func (c *countingExporter) IsBulk() bool { return c.bulk }

func (c *countingExporter) Export(_ context.Context, evts []exporter.ExportableEvent) error {
	c.calls.Add(1)

	if c.fail {
		return assert.AnError
	}

	c.events.Add(int64(len(evts)))

	return nil
}

// QueueEvents never flushes in the caller, flushes in the background when a threshold is
// reached, and Stop waits for the background flushes.
func Test_Manager_QueueEvents(t *testing.T) {
	t.Parallel()

	tests := []struct {
		exp        *countingExporter
		name       string
		maxMem     int64
		maxQueued  int64
		batches    int
		batchSize  int
		maxCalls   int64
		wantAll    bool
		wantDroped bool
	}{
		{
			name:      "bulk exporter, threshold reached",
			exp:       &countingExporter{bulk: true},
			maxMem:    50,
			batches:   20,
			batchSize: 25,
			wantAll:   true,
		},
		{
			name:      "non bulk exporter",
			exp:       &countingExporter{bulk: false},
			maxMem:    50,
			batches:   20,
			batchSize: 3,
			wantAll:   true,
		},
		{
			name:       "failing exporter is retried with a backoff and bounded",
			exp:        &countingExporter{bulk: true, fail: true},
			maxMem:     10,
			maxQueued:  100,
			batches:    200,
			batchSize:  5,
			maxCalls:   5,
			wantDroped: true,
		},
	}
	for _, tt := range tests {
		t.Run(tt.name, func(t *testing.T) {
			t.Parallel()

			// the clock does not move: a failed flush pauses the next one for a second of this clock, so the number of
			// attempts does not depend on the speed of the runner
			clk := &stepClock{at: time.Date(2026, 1, 1, 0, 0, 0, 0, time.UTC)}
			mgr := exporter.NewManager[*exporter.FeatureEvent]([]exporter.Config{{
				Exporter: tt.exp, FlushInterval: time.Hour, MaxEventInMemory: tt.maxMem, MaxQueuedEvents: tt.maxQueued,
				Now:             clk.now,
				MaxBytes:        0,
				MaxFlushBackoff: 0,
				RetryMaxElapsed: 0,
			}}, time.Hour, nil)
			asyncMgr := mgr

			total := 0

			for range tt.batches {
				batch := make([]*exporter.FeatureEvent, tt.batchSize)
				asyncMgr.QueueEvents(batch)

				total += tt.batchSize
			}

			testhelpers.LogError(t, mgr.Stop(context.Background()))

			if tt.wantAll {
				assert.Equal(t, int64(total), tt.exp.events.Load())
			}

			if tt.maxCalls > 0 {
				assert.LessOrEqual(t, tt.exp.calls.Load(), tt.maxCalls)
			}

			if tt.wantDroped {
				dc := mgr
				assert.Positive(t, dc.DroppedEvents())
			}
			// events queued after Stop are only stored: no goroutine is started
			asyncMgr.QueueEvents(make([]*exporter.FeatureEvent, 3))
		})
	}
}

func (*firstFailsExporter) IsBulk() bool { return true }

func (e *firstFailsExporter) Export(_ context.Context, _ []exporter.ExportableEvent) error {
	e.mu.Lock()
	e.starts = append(e.starts, e.clock.now())
	n := len(e.starts)
	e.mu.Unlock()

	if n == 1 {
		close(e.started)
		<-e.release
		e.mu.Lock()
		e.firstEnd = e.clock.now()
		e.mu.Unlock()

		return assert.AnError
	}

	return nil
}

// A batch that arrives while an export is running must not make the worker retry a failed export
// right away: the retry of the event-count trigger waits for flushRetryBackoff (1s). The clock is the one of the
// test, which moves it a step at each poll, so the wait is measured without any real delay.
func Test_Manager_QueuedFlushRespectsBackoff(t *testing.T) {
	t.Parallel()

	tests := []struct {
		name       string
		firstBatch int
		queued     int
		wantMinGap time.Duration
	}{
		{
			name:       "a second batch arrives during the failing export",
			firstBatch: 10,
			queued:     20,
			wantMinGap: time.Second,
		},
		{
			name:       "a small second batch arrives during the failing export",
			firstBatch: 10,
			queued:     1,
			wantMinGap: time.Second,
		},
	}
	for _, tt := range tests {
		t.Run(tt.name, func(t *testing.T) {
			t.Parallel()

			clk := &stepClock{at: time.Date(2026, 1, 1, 0, 0, 0, 0, time.UTC)}
			exp := &firstFailsExporter{clock: clk, release: make(chan struct{}), started: make(chan struct{})}
			mgr := exporter.NewManager[*exporter.FeatureEvent]([]exporter.Config{{
				Exporter: exp, FlushInterval: time.Hour, MaxEventInMemory: 10, MaxQueuedEvents: 1000, Now: clk.now,
				MaxBytes:        0,
				MaxFlushBackoff: 0,
				RetryMaxElapsed: 0,
			}}, time.Hour, nil)
			asyncMgr := mgr

			asyncMgr.QueueEvents(make([]*exporter.FeatureEvent, tt.firstBatch))

			<-exp.started
			// the export is blocked: the next batch asks for another flush
			asyncMgr.QueueEvents(make([]*exporter.FeatureEvent, tt.queued))
			close(exp.release)

			// keep feeding events until the exporter is called a second time.
			var second time.Time

			require.Eventually(t, func() bool {
				asyncMgr.QueueEvents(make([]*exporter.FeatureEvent, 10))
				clk.advance(100 * time.Millisecond)
				exp.mu.Lock()
				defer exp.mu.Unlock()

				if len(exp.starts) >= 2 {
					second = exp.starts[1]

					return true
				}

				return false
			}, time.Minute, time.Millisecond)

			exp.mu.Lock()
			gap := second.Sub(exp.firstEnd)
			exp.mu.Unlock()
			assert.GreaterOrEqual(t, gap, tt.wantMinGap,
				"the retry of a failed export must wait for the backoff")

			require.NoError(t, mgr.Stop(context.Background()))
		})
	}
}

func (r *addRecorder) AddEvent(event *exporter.FeatureEvent) { r.got = append(r.got, event) }

func TestAddEach(t *testing.T) {
	t.Parallel()

	tests := []struct {
		name   string
		events []*exporter.FeatureEvent
	}{
		{name: "none"},
		{name: "in order", events: []*exporter.FeatureEvent{keyedEvent("a"), keyedEvent("b"), keyedEvent("c")}},
	}

	for _, tt := range tests {
		t.Run(tt.name, func(t *testing.T) {
			t.Parallel()

			rec := &addRecorder{}
			exporter.AddEach(rec, tt.events)

			assert.Equal(t, tt.events, rec.got)
			assert.Zero(t, rec.DroppedEvents())
		})
	}
}

// Adding events must never wait for the log sink: the warning about the dropped events is written
// by a goroutine of the manager.
func Test_Manager_DropWarningDoesNotBlockAddEvent(t *testing.T) {
	t.Parallel()

	tests := []struct {
		name         string
		async        bool
		wantDropping bool
	}{
		{name: "AddEvent", wantDropping: true},
		{name: "QueueEvents", async: true, wantDropping: true},
	}
	for _, tt := range tests {
		t.Run(tt.name, func(t *testing.T) {
			t.Parallel()

			sink := slogutil.NewGatedHandler(slog.DiscardHandler, "dropped")
			defer sink.Release()

			logger := slog.New(sink)
			// the exporter is down: the store fills up and the events are dropped.
			mgr := exporter.NewManager[*exporter.FeatureEvent]([]exporter.Config{{
				Exporter: &outageExporter{}, FlushInterval: time.Hour, MaxEventInMemory: 5, MaxQueuedEvents: 5,
				Now:             nil,
				MaxBytes:        0,
				MaxFlushBackoff: 0,
				RetryMaxElapsed: 0,
			}}, time.Hour, logger)

			done := make(chan struct{})
			go func() {
				defer close(done)

				for range 100 {
					if tt.async {
						mgr.QueueEvents(make([]*exporter.FeatureEvent, 2))
					} else {
						mgr.AddEvent(&exporter.FeatureEvent{
							Kind:         "",
							ContextKind:  "",
							UserKey:      "",
							CreationDate: 0,
							Key:          "",
							Variation:    "",
							Value:        nil,
							Default:      false,
							Version:      "",
							Source:       "",
							Metadata:     nil,
						})
					}
				}
			}()

			select {
			case <-done:
			case <-time.After(time.Minute):
				require.Fail(t, "adding events is blocked by the log sink")
			}

			assert.Equal(t, tt.wantDropping, mgr.DroppedEvents() > 0)
			// the warning is still written, by another goroutine
			select {
			case <-sink.Entered():
			case <-time.After(time.Minute):
				require.Fail(t, "the drop warning was not written")
			}

			sink.Release()

			testhelpers.LogError(t, mgr.Stop(context.Background()))
		})
	}
}

func (c *stepClock) now() time.Time {
	c.mu.Lock()
	defer c.mu.Unlock()

	return c.at
}

func (c *stepClock) advance(d time.Duration) {
	c.mu.Lock()
	defer c.mu.Unlock()

	c.at = c.at.Add(d)
}

func (*downThenUp) IsBulk() bool { return true }

func (e *downThenUp) Export(_ context.Context, _ []exporter.ExportableEvent) error {
	e.calls.Add(1)

	if !e.recovered.Load() {
		return assert.AnError
	}

	return nil
}

// TestManager_FlushPauseGrowsWhileFailing: an event every second for 60 simulated seconds against a dead exporter. The
// pause between the flushes the event count triggers is one second without MaxFlushBackoff (the default), and grows
// by doubling up to MaxFlushBackoff with it; the first success resets it.
func TestManager_FlushPauseGrowsWhileFailing(t *testing.T) {
	t.Parallel()

	tests := []struct {
		name              string
		maxBackoff        time.Duration
		wantAttempts      int64
		wantAfterRecovery int64
	}{
		{name: "default: fixed pause of one second", maxBackoff: 0, wantAttempts: 60, wantAfterRecovery: 61},
		{
			name: "a huge cap does not overflow", maxBackoff: math.MaxInt64, wantAttempts: 6, wantAfterRecovery: 7,
		},
		{name: "growing up to 30 seconds", maxBackoff: 30 * time.Second, wantAttempts: 6, wantAfterRecovery: 7},
	}

	for _, tt := range tests {
		t.Run(tt.name, func(t *testing.T) {
			t.Parallel()

			clk := &stepClock{at: time.Date(2026, 1, 1, 0, 0, 0, 0, time.UTC)}
			sink := &downThenUp{}
			mgr := exporter.NewManager[*exporter.FeatureEvent]([]exporter.Config{{
				Exporter: sink, FlushInterval: time.Hour, MaxEventInMemory: 1,
				MaxFlushBackoff: tt.maxBackoff, Now: clk.now,
				MaxQueuedEvents: 0,
				MaxBytes:        0,
				RetryMaxElapsed: 0,
			}}, time.Hour, nil)

			t.Cleanup(func() { require.NoError(t, mgr.Stop(context.Background())) })

			for range 60 {
				mgr.AddEvent(&exporter.FeatureEvent{
					Kind:         "",
					ContextKind:  "",
					UserKey:      "",
					CreationDate: 0,
					Key:          "",
					Variation:    "",
					Value:        nil,
					Default:      false,
					Version:      "",
					Source:       "",
					Metadata:     nil,
				})
				clk.advance(time.Second)
			}

			assert.Equal(t, tt.wantAttempts, sink.calls.Load())

			// the exporter recovers: the next flush that is due succeeds and the pause is back to one second
			sink.recovered.Store(true)
			clk.advance(time.Minute)
			mgr.AddEvent(&exporter.FeatureEvent{
				Kind:         "",
				ContextKind:  "",
				UserKey:      "",
				CreationDate: 0,
				Key:          "",
				Variation:    "",
				Value:        nil,
				Default:      false,
				Version:      "",
				Source:       "",
				Metadata:     nil,
			})
			assert.Equal(t, tt.wantAfterRecovery, sink.calls.Load())
		})
	}
}

// A handoff larger than what the store can hold must not lose events when an idle exporter can
// take them: reaching the flush threshold in the middle of the handoff lets the exporter make room.
func Test_Manager_QueueEventsLargerThanTheQueueLimit(t *testing.T) {
	t.Parallel()

	tests := []struct {
		name      string
		handoffs  []int
		limit     int64
		threshold int64
		exporters int
	}{
		{name: "handoff twice the limit", limit: 10, threshold: 10, handoffs: []int{20}, exporters: 1},
		{name: "handoff not a multiple of the limit", limit: 10, threshold: 10, handoffs: []int{25, 3}, exporters: 1},
		{name: "threshold under the limit", limit: 20, threshold: 5, handoffs: []int{100}, exporters: 1},
		{name: "two idle exporters", limit: 10, threshold: 10, handoffs: []int{35}, exporters: 2},
	}
	for _, tt := range tests {
		t.Run(tt.name, func(t *testing.T) {
			t.Parallel()

			exps := make([]*countingExporter, tt.exporters)
			cfgs := make([]exporter.Config, tt.exporters)

			for i := range exps {
				exps[i] = &countingExporter{bulk: true}
				cfgs[i] = exporter.Config{
					Exporter: exps[i], FlushInterval: time.Hour,
					MaxEventInMemory: tt.threshold, MaxQueuedEvents: tt.limit,
					Now:             nil,
					MaxBytes:        0,
					MaxFlushBackoff: 0,
					RetryMaxElapsed: 0,
				}
			}

			mgr := exporter.NewManager[*exporter.FeatureEvent](
				cfgs, time.Hour, nil,
				// the wait for room ends with the flush: a long budget keeps the test independent of the machine load
				exporter.WithFlushWaitBudget(time.Hour),
			)

			asyncMgr := mgr

			total := 0

			for _, n := range tt.handoffs {
				asyncMgr.QueueEvents(make([]*exporter.FeatureEvent, n))
				total += n
			}

			require.NoError(t, mgr.Stop(context.Background()))
			dc := mgr
			assert.Zero(t, dc.DroppedEvents())

			for _, e := range exps {
				assert.Equal(t, int64(total), e.events.Load())
			}
		})
	}
}

// keyedEvent is a feature event that carries only a key: every other field is its zero value.
func keyedEvent(key string) *exporter.FeatureEvent {
	return &exporter.FeatureEvent{
		Kind:         "",
		ContextKind:  "",
		UserKey:      "",
		CreationDate: 0,
		Key:          key,
		Variation:    "",
		Value:        nil,
		Default:      false,
		Version:      "",
		Source:       "",
		Metadata:     nil,
	}
}
