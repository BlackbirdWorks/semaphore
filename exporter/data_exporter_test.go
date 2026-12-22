package exporter_test

import (
	"context"
	"errors"
	"fmt"
	"log/slog"
	"os"
	"strings"
	"sync"
	"sync/atomic"
	"testing"
	"testing/synctest"
	"time"

	"github.com/stretchr/testify/assert"
	"github.com/stretchr/testify/require"

	"github.com/blackbirdworks/semaphore/exporter"
	"github.com/blackbirdworks/semaphore/pkgs/panicguard"
	"github.com/blackbirdworks/semaphore/testhelpers/fixtures"
	"github.com/blackbirdworks/semaphore/testhelpers/mock"
	"github.com/blackbirdworks/semaphore/testhelpers/slogutil"
)

const (
	slowConsumer = "slow-consumer"
)

var errError = errors.New("error")

type slowExporter struct {
	started    chan struct{}
	release    chan struct{}
	startOnce  sync.Once
	exportCall atomic.Int32
}

// stopStore is an event store that records its calls in order and holds the first CleanQueue until a gate opens:
// a periodic flush that is in flight while Stop is called.
type stopStore struct {
	gate    chan struct{}
	entered chan struct{}
	calls   []string
	mu      sync.Mutex
	once    sync.Once
}

// bulkExporter is an exporter that sends in bulk.
type bulkExporter struct{}

// signalHandler closes a channel when a record contains a text.
type signalHandler struct {
	signal chan struct{}
	once   *sync.Once
	text   string
}

// panicOnceExporter panics on its first Export and keeps what later calls deliver.
type panicOnceExporter struct {
	mu        sync.Mutex
	exported  int
	panicking bool
}

type ctxKey struct{}

// valueExporter records the value that the context of the flush carries when the exporter is called.
type valueExporter struct {
	got atomic.Pointer[string]
}

func (s *slowExporter) Export(ctx context.Context, _ []exporter.ExportableEvent) error {
	s.exportCall.Add(1)

	if s.started != nil {
		s.startOnce.Do(func() { close(s.started) })
	}

	if s.release != nil {
		select {
		case <-s.release:
		case <-ctx.Done():
			return fmt.Errorf("context: %w", ctx.Err())
		}
	}

	err := ctx.Err()
	if err != nil {
		return fmt.Errorf("context: %w", err)
	}

	return nil
}

func (*slowExporter) IsBulk() bool {
	return true
}

func TestDataExporterFlush_TriggerError(t *testing.T) {
	t.Parallel()

	evStore := mock.NewEventStore[*exporter.FeatureEvent]()
	for range 100 {
		evStore.Add(&exporter.FeatureEvent{
			Kind:         fixtures.KindFeature,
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

	logFile, err := os.CreateTemp(t.TempDir(), "")
	require.NoError(t, err)

	textHandler := slogutil.PlainHandler{Writer: logFile}
	logger := slog.New(&textHandler)

	//nolint:errcheck // best-effort cleanup in defer
	defer func() { _ = os.Remove(logFile.Name()) }()

	exporterMock := mock.Exporter{}
	exp := exporter.NewDataExporter[*exporter.FeatureEvent](exporter.Config{
		Exporter:         &exporterMock,
		FlushInterval:    0,
		MaxEventInMemory: 0,
		Now:              nil,
		MaxQueuedEvents:  0,
		MaxBytes:         0,
		MaxFlushBackoff:  0,
		RetryMaxElapsed:  0,
	}, "error", evStore, logger)

	exp.Flush(context.Background())
	// flush should error and not return any event
	assert.Empty(t, exporterMock.GetExportedEvents())

	logContent, err := os.ReadFile(logFile.Name())
	require.NoError(t, err)
	assert.Equal(t, "error while exporting the pending events error=error\n", string(logContent))
}

func TestDataExporterFlush_TriggerErrorIfExporterFail(t *testing.T) {
	t.Parallel()

	tests := []struct {
		name        string
		exporter    mock.ExporterMock
		expectedLog string
	}{
		{
			name:        "classic exporter",
			exporter:    &mock.Exporter{Err: errError, ExpectedNumberErr: 1},
			expectedLog: "error while exporting the pending events error=error while exporting data: error\n",
		},
	}

	for _, tt := range tests {
		t.Run(tt.name, func(t *testing.T) {
			t.Parallel()

			evStore := mock.NewEventStore[*exporter.FeatureEvent]()
			for range 100 {
				evStore.Add(&exporter.FeatureEvent{
					Kind:         fixtures.KindFeature,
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

			logFile, err := os.CreateTemp(t.TempDir(), "")
			require.NoError(t, err)

			textHandler := slogutil.PlainHandler{Writer: logFile}
			logger := slog.New(&textHandler)

			//nolint:errcheck // best-effort cleanup in defer
			defer func() { _ = os.Remove(logFile.Name()) }()

			exporterMock := tt.exporter
			exp := exporter.NewDataExporter[*exporter.FeatureEvent](
				exporter.Config{
					Exporter:         exporterMock,
					FlushInterval:    0,
					MaxEventInMemory: 0,
					Now:              nil,
					MaxQueuedEvents:  0,
					MaxBytes:         0,
					MaxFlushBackoff:  0,
					RetryMaxElapsed:  0,
				}, "id-consumer", evStore, logger)

			exp.Flush(context.Background())
			// flush should error and not return any event
			assert.Len(t, exporterMock.GetExportedEvents(), 100)

			logContent, err := os.ReadFile(logFile.Name())
			require.NoError(t, err)
			assert.Equal(t, tt.expectedLog, string(logContent))
		})
	}
}

func TestDataExporterFlush_ConcurrentFlushNoDuplicate(t *testing.T) {
	t.Parallel()

	evStore := exporter.NewEventStore[*exporter.FeatureEvent](defaultTestCleanQueueDuration)

	evStore.AddConsumer(slowConsumer)
	defer evStore.Stop()

	for range 100 {
		evStore.Add(&exporter.FeatureEvent{
			Kind:         fixtures.KindFeature,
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

	slow := &slowExporter{started: make(chan struct{}), release: make(chan struct{})}
	exp := exporter.NewDataExporter[*exporter.FeatureEvent](exporter.Config{
		Exporter:         slow,
		FlushInterval:    10 * time.Second,
		MaxEventInMemory: 100000,
		Now:              nil,
		MaxQueuedEvents:  0,
		MaxBytes:         0,
		MaxFlushBackoff:  0,
		RetryMaxElapsed:  0,
	}, slowConsumer, evStore, nil)

	var wg sync.WaitGroup

	wg.Go(func() {
		exp.Flush(context.Background())
	})

	<-slow.started

	secondDone := make(chan struct{})

	wg.Go(func() {
		exp.Flush(context.Background())
		close(secondDone)
	})

	close(slow.release)
	<-secondDone
	wg.Wait()

	assert.Equal(t, int32(1), slow.exportCall.Load())

	count, err := evStore.GetPendingEventCount(slowConsumer)
	require.NoError(t, err)
	assert.Equal(t, int64(0), count)
}

func (*stopStore) AddConsumer(string) {}

func (*stopStore) Add(*exporter.FeatureEvent) {}

func (*stopStore) GetPendingEventCount(string) (int64, error) { return 0, nil }

func (*stopStore) GetTotalEventCount() int64 { return 0 }

func (*stopStore) Stop() {}

func (*stopStore) SetConsumerLimit(string, int64) {}

func (*stopStore) SetSizer(func(*exporter.FeatureEvent) int) {}

func (*stopStore) PendingBytes(string) int64 { return 0 }

func (*stopStore) AddAll([]*exporter.FeatureEvent) {}

func (*stopStore) AddWhileRoom(data []*exporter.FeatureEvent) int { return len(data) }

func (*stopStore) DroppedEvents() int64 { return 0 }

func (s *stopStore) ProcessPendingBatches(
	ctx context.Context, consumerID string, _ int64, process func(context.Context, []*exporter.FeatureEvent) error,
) error {
	return s.ProcessPendingEvents(ctx, consumerID, process)
}

func (s *stopStore) ProcessPendingEvents(
	context.Context,
	string,
	func(context.Context, []*exporter.FeatureEvent) error,
) error {
	s.record("process")

	return nil
}

func (*stopStore) HeldBytes() int64 { return 0 }

func (s *stopStore) CleanQueue() {
	s.record("clean-start")

	s.once.Do(func() {
		s.entered <- struct{}{}

		<-s.gate
	})

	s.record("clean-end")
}

func (s *stopStore) record(call string) {
	s.mu.Lock()
	defer s.mu.Unlock()

	s.calls = append(s.calls, call)
}

func (s *stopStore) log() []string {
	s.mu.Lock()
	defer s.mu.Unlock()

	return append([]string(nil), s.calls...)
}

func (bulkExporter) IsBulk() bool { return true }

func (bulkExporter) Export(context.Context, []exporter.ExportableEvent) error {
	return nil
}

func (signalHandler) Enabled(context.Context, slog.Level) bool { return true }

func (h signalHandler) Handle(_ context.Context, record slog.Record) error { //nolint:gocritic // slog.Handler signature
	if strings.Contains(record.Message, h.text) {
		h.once.Do(func() { close(h.signal) })
	}

	return nil
}

func (h signalHandler) WithAttrs([]slog.Attr) slog.Handler { return h }

func (h signalHandler) WithGroup(string) slog.Handler { return h }

// TestDataExporter_StopJoinsThePeriodicWorker holds the periodic worker in a flush, calls Stop, and checks that
// Stop waits for the worker: it does not return before the worker ended, the final flush starts after the worker
// ended, and nothing is called after Stop returned. An exporter that holds resources can be closed after Stop.
func TestDataExporter_StopJoinsThePeriodicWorker(t *testing.T) {
	t.Parallel()

	// a bubble: its timers run in fake time, the 20 second bounds below fire only when every goroutine is blocked, and
	// synctest.Wait gives the one-shot check of Stop a stable state to observe
	synctest.Test(t, func(t *testing.T) {
		t.Helper()

		stopJoinsThePeriodicWorker(t)
	})
}

func stopJoinsThePeriodicWorker(t *testing.T) {
	t.Helper()

	store := &stopStore{gate: make(chan struct{}), entered: make(chan struct{}, 1)}

	// the gate opens when the test ends, whatever its outcome, so that a failure cannot leave the worker held
	var openOnce sync.Once

	openGate := func() { openOnce.Do(func() { close(store.gate) }) }

	waiting := make(chan struct{})
	logger := slog.New(signalHandler{signal: waiting, once: &sync.Once{}, text: "waiting for the periodic flush"})

	consumer := exporter.NewDataExporter[*exporter.FeatureEvent](
		exporter.Config{
			Exporter:         bulkExporter{},
			FlushInterval:    time.Millisecond,
			Now:              nil,
			MaxEventInMemory: 0,
			MaxQueuedEvents:  0,
			MaxBytes:         0,
			MaxFlushBackoff:  0,
			RetryMaxElapsed:  0,
		}, "consumer", store, logger,
	)

	// the gate opens first so that a held flush ends, then the worker stops, whatever the outcome of the test: a
	// failed wait cannot leave the ticker and the worker running; Stop is safe to call again
	t.Cleanup(func() {
		openGate()

		//nolint:errcheck // best-effort cleanup in test teardown
		_ = consumer.Stop(context.Background())
	})

	workerDone := make(chan struct{})

	go func() {
		defer close(workerDone)

		consumer.Start()
	}()

	// the first tick: the worker is in its flush, held in CleanQueue
	select {
	case <-store.entered:
	case <-time.After(20 * time.Second):
		require.FailNow(t, "timed out waiting for the periodic flush")
	}

	stopped := make(chan struct{})

	go func() {
		defer close(stopped)

		//nolint:errcheck // best-effort cleanup in test teardown
		_ = consumer.Stop(context.Background())
	}()

	// Stop says it waits for the worker, and it has not returned: the worker is still held
	select {
	case <-waiting:
	case <-time.After(20 * time.Second):
		require.FailNow(t, "timed out waiting for Stop to wait for the periodic worker")
	}

	// every goroutine of the bubble is blocked: Stop waits for the worker, which waits for the gate
	synctest.Wait()

	select {
	case <-stopped:
		require.FailNow(t, "Stop returned while the periodic flush was in flight")
	default:
	}

	openGate()

	select {
	case <-stopped:
	case <-time.After(20 * time.Second):
		require.FailNow(t, "timed out waiting for Stop to return")
	}

	// the worker signals its exit after it released Stop, so the signal is waited for, with a bound
	select {
	case <-workerDone:
	case <-time.After(20 * time.Second):
		require.FailNow(t, "timed out waiting for the periodic worker to exit")
	}

	assert.Equal(t,
		[]string{"process", "clean-start", "clean-end", "process", "clean-start", "clean-end"},
		store.log(), "the flush in flight ends first, then the final flush of Stop, and nothing after it")
}

func (*panicOnceExporter) IsBulk() bool { return true }

func (p *panicOnceExporter) Export(_ context.Context, events []exporter.ExportableEvent) error {
	p.mu.Lock()
	defer p.mu.Unlock()

	if p.panicking {
		p.panicking = false

		panic("the exporter panics on this batch")
	}

	p.exported += len(events)

	return nil
}

func (p *panicOnceExporter) count() int {
	p.mu.Lock()
	defer p.mu.Unlock()

	return p.exported
}

// A panic of the exporter is a failed flush like an error of it: the events stay, and the next flush delivers them.
func TestDataExporter_FlushAfterExporterPanicDelivers(t *testing.T) {
	t.Parallel()

	const wantEvents = 3

	exp := &panicOnceExporter{panicking: true}
	store := exporter.NewEventStore[*exporter.FeatureEvent](time.Hour)
	consumer := exporter.NewDataExporter[*exporter.FeatureEvent](
		exporter.Config{
			Exporter: exp, Now: nil, FlushInterval: 0, MaxEventInMemory: 0, MaxQueuedEvents: 0, MaxBytes: 0,
			MaxFlushBackoff: 0,
			RetryMaxElapsed: 0,
		}, "consumer", store, slog.New(slog.DiscardHandler),
	)

	store.AddConsumer("consumer")

	for range wantEvents {
		store.Add(featureEvent())
	}

	ctx, cancel := context.WithTimeout(t.Context(), 20*time.Second)
	defer cancel()

	require.ErrorIs(t, consumer.FlushQueue(ctx), panicguard.ErrPanic)
	assert.Zero(t, exp.count())

	require.NoError(t, consumer.FlushQueue(ctx))
	assert.Equal(t, wantEvents, exp.count())
}

func featureEvent() *exporter.FeatureEvent {
	return &exporter.FeatureEvent{
		Kind: fixtures.KindFeature, ContextKind: "", UserKey: "", CreationDate: 0, Key: "", Variation: "", Value: nil,
		Default: false, Version: "", Source: "", Metadata: nil,
	}
}

func (v *valueExporter) Export(ctx context.Context, _ []exporter.ExportableEvent) error {
	got := fmt.Sprint(ctx.Value(ctxKey{}))
	v.got.Store(&got)

	return nil
}

func (*valueExporter) IsBulk() bool { return true }

func TestDataExporter_FlushKeepsTheValuesOfItsContext(t *testing.T) {
	t.Parallel()

	for name, maxBytes := range map[string]int64{"events": 0, "batches": 1 << 20} {
		t.Run(name, func(t *testing.T) {
			t.Parallel()

			exp := &valueExporter{}
			store := exporter.NewEventStore[*exporter.FeatureEvent](time.Hour)
			consumer := exporter.NewDataExporter[*exporter.FeatureEvent](
				exporter.Config{
					Exporter: exp, Now: nil, FlushInterval: 0, MaxEventInMemory: 0, MaxQueuedEvents: 0,
					MaxBytes: maxBytes, MaxFlushBackoff: 0, RetryMaxElapsed: 0,
				}, "consumer", store, slog.New(slog.DiscardHandler),
			)

			store.AddConsumer("consumer")
			store.Add(featureEvent())

			ctx := context.WithValue(t.Context(), ctxKey{}, "request-scoped")
			require.NoError(t, consumer.FlushQueue(ctx))
			require.NotNil(t, exp.got.Load())
			assert.Equal(t, "request-scoped", *exp.got.Load())
		})
	}
}

// A consumer that is never started (or that is not bulk, and never has a loop) owns no ticker: Stop returns at once
// and nothing it created is left running.
func TestDataExporter_StopWithoutStart(t *testing.T) {
	t.Parallel()

	tests := []struct {
		exp  exporter.Exporter
		name string
	}{
		{name: "a bulk consumer that was never started", exp: bulkExporter{}},
		{name: "a consumer that is not bulk", exp: &mock.Exporter{}},
	}
	for _, tt := range tests {
		t.Run(tt.name, func(t *testing.T) {
			t.Parallel()

			synctest.Test(t, func(t *testing.T) {
				t.Helper()

				consumer := exporter.NewDataExporter[*exporter.FeatureEvent](
					exporter.Config{
						Exporter:         tt.exp,
						FlushInterval:    time.Millisecond,
						Now:              nil,
						MaxEventInMemory: 0,
						MaxQueuedEvents:  0,
						MaxBytes:         0,
						MaxFlushBackoff:  0,
						RetryMaxElapsed:  0,
					}, "consumer", mock.NewEventStore[*exporter.FeatureEvent](), nil,
				)

				if !consumer.IsBulk() {
					consumer.Start() // returns at once: there is no loop
				}

				require.NoError(t, consumer.Stop(t.Context()))
				require.NoError(t, consumer.Stop(t.Context()))
			})
		})
	}
}
