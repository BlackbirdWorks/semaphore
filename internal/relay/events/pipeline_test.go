package events_test

import (
	"context"
	"fmt"
	"log/slog"
	"math"
	"slices"
	"sync"
	"sync/atomic"
	"testing"
	"time"

	"github.com/stretchr/testify/assert"
	"github.com/stretchr/testify/require"

	"github.com/blackbirdworks/semaphore/exporter"
	"github.com/blackbirdworks/semaphore/internal/relay/bootstrap"
	"github.com/blackbirdworks/semaphore/internal/relay/events"
)

// What a row of the block tests does after the store filled: the names of the rows of the retry test too.
const (
	actRelease  = "release"
	actExpire   = "expire"
	actShutdown = "shutdown"
	actCancel   = "cancel"
	actReload   = "reload"
)

// timers is the injected timer of a dispatcher: it records the waits it was asked for and answers with a channel
// that the test controls (fire), and it tells when a wait started (armed).
type timers struct {
	fire  chan time.Time
	armed chan struct{}
	// clock is the injected clock of the retry budget: a wait moves it forward by its length.
	clock time.Time
	waits []time.Duration
	mu    sync.Mutex
}

// storeManager is an engine manager that keeps what it is given and exports it when it stops, through the event store
// of the engine like the real manager does: the batches the byte limit cuts, and the offset that moves after each
// one that succeeds, are the engine's. It makes the cut of the batches independent of the timing of the flushes.
type storeManager struct {
	exporter.NoDrops

	events []exporter.ExportableEvent
	cfg    exporter.Config
	mu     sync.Mutex
}

type sizeSetter interface {
	SetSizer(sizer func(exporter.ExportableEvent) int)
}

type batchStore interface {
	ProcessPendingBatches(
		ctx context.Context, consumerID string, maxBytes int64,
		process func(context.Context, []exporter.ExportableEvent) error,
	) error
}

// flaky is an engine exporter that fails its first failFirst calls (all of them when failFirst is negative).
type flaky struct {
	batches   [][]string
	failFirst int
	calls     atomic.Int64
	mu        sync.Mutex
}

// dueTimers is an injected clock and timer: a wait fires when the test moves the clock to its due time.
type dueTimers struct {
	at      time.Time
	armed   chan struct{}
	pending []*dueTimer
	mu      sync.Mutex
}

type dueTimer struct {
	due time.Time
	ch  chan time.Time
}

// gated is an engine exporter whose first call waits for the gate; it counts its calls.
type gated struct {
	gate    chan struct{}
	entered chan struct{}
	calls   atomic.Int64
}

// statusFunc is a status reader of a fixed status.
type statusFunc func() events.Status

// scripted is an engine exporter that fails the calls whose number is in failOn, and records the keys it exported.
type scripted struct {
	keys   []string
	failOn []int
	calls  int
	mu     sync.Mutex
}

func newTimers(fired bool) *timers {
	tim := &timers{fire: make(chan time.Time), armed: make(chan struct{}, 1<<10)}
	if fired {
		close(tim.fire)
	}

	return tim
}

func (t *timers) after(wait time.Duration) (<-chan time.Time, func()) {
	t.mu.Lock()
	t.waits = append(t.waits, wait)
	t.clock = t.clock.Add(wait)
	t.mu.Unlock()

	select {
	case t.armed <- struct{}{}:
	default:
	}

	return t.fire, func() {}
}

// afterChan is after without the stop function.
func (t *timers) afterChan(wait time.Duration) <-chan time.Time {
	fired, _ := t.after(wait)

	return fired
}

// wait is the injected pause between the retries: it records the wait like after does, then blocks until the test
// fires the timers, the drain deadline wakes it, or the context ends.
func (t *timers) wait(ctx context.Context, wait time.Duration, wake <-chan struct{}) error {
	select {
	case <-t.afterChan(wait):
		return nil
	case <-wake:
		return nil
	case <-ctx.Done():
		return fmt.Errorf("wait: %w", context.Cause(ctx))
	}
}

// advance moves the clock on.
func (t *timers) advance(by time.Duration) {
	t.mu.Lock()
	t.clock = t.clock.Add(by)
	t.mu.Unlock()
}

func (t *timers) now() time.Time {
	t.mu.Lock()
	defer t.mu.Unlock()

	return t.clock
}

func (t *timers) recorded() []time.Duration {
	t.mu.Lock()
	defer t.mu.Unlock()

	return append([]time.Duration(nil), t.waits...)
}

func (m *storeManager) AddEvent(event exporter.ExportableEvent) {
	m.QueueEvents([]exporter.ExportableEvent{event})
}

func (m *storeManager) QueueEvents(batch []exporter.ExportableEvent) {
	m.mu.Lock()
	m.events = append(m.events, batch...)
	m.mu.Unlock()
}

func (*storeManager) Start() {}

func (m *storeManager) Stop(ctx context.Context) error {
	store := exporter.NewEventStoreWithLimit[exporter.ExportableEvent](time.Hour, 0, nil)
	defer store.Stop()

	sized, ok := store.(sizeSetter)
	if ok {
		sized.SetSizer(exporter.EventSize)
	}

	store.AddConsumer("c")

	m.mu.Lock()
	for _, event := range m.events {
		store.Add(event)
	}
	m.mu.Unlock()

	export := func(ctx context.Context, batch []exporter.ExportableEvent) error {
		return m.cfg.Exporter.Export(ctx, batch)
	}

	batches, ok := store.(batchStore)
	if ok && m.cfg.MaxBytes > 0 {
		//nolint:errcheck // error ignored; test checks state, report, or logs
		_ = batches.ProcessPendingBatches(ctx, "c", m.cfg.MaxBytes, export)

		return nil
	}

	//nolint:errcheck // error ignored; test checks state, report, or logs
	_ = store.ProcessPendingEvents(ctx, "c", export)

	return nil
}

// storeManagers builds the managers of the exporters of a test that cuts the batches with the event store.
func storeManagers() events.NewManagerFunc {
	return func(_ string, cfg exporter.Config, _ *slog.Logger) events.EventManager {
		return &storeManager{cfg: cfg}
	}
}

// halfRand is the source of jitter of the tests: the wait is three quarters of the backoff.
func halfRand() float64 { return 0.5 }

func (*flaky) IsBulk() bool { return true }

func (f *flaky) Export(_ context.Context, batch []exporter.ExportableEvent) error {
	call := int(f.calls.Add(1))

	// failFirst: the number of calls that fail, -1 for all of them, -2 for all but the first
	if f.failFirst == -1 || f.failFirst == -2 && call > 1 || call <= f.failFirst {
		return assert.AnError
	}

	keys := make([]string, 0, len(batch))
	for _, event := range batch {
		keys = append(keys, event.GetKey())
	}

	f.mu.Lock()
	f.batches = append(f.batches, keys)
	f.mu.Unlock()

	return nil
}

func (f *flaky) sizes() []int {
	f.mu.Lock()
	defer f.mu.Unlock()

	if len(f.batches) == 0 {
		return nil
	}

	out := make([]int, 0, len(f.batches))

	for _, batch := range f.batches {
		out = append(out, len(batch))
	}

	return out
}

// TestDispatcher_OverflowPolicy: a full queue of an exporter does what its policy says. The manager is held by a
// gate, so the queue (two events) fills: one event is in the manager, two in the queue, three more arrive.
func TestDispatcher_OverflowPolicy(t *testing.T) {
	t.Parallel()

	tests := []struct {
		name         string
		policy       string
		wantKeys     []string
		wantOverflow uint64
		wantBlocked  uint64
		// wantHanded is what the worker has offered: it never waits, a blocked exporter parks its events.
		wantHanded uint64
		fired      bool
	}{
		{
			name: "dropNewest", policy: bootstrap.OverflowDropNewest,
			wantKeys: []string{keyFlag0, eventOneKey, eventTwoKey}, wantOverflow: 3, wantHanded: 6,
		},
		{
			name:         "default",
			policy:       "",
			wantKeys:     []string{keyFlag0, eventOneKey, eventTwoKey},
			wantOverflow: 3,
			wantHanded:   6,
		},
		{
			name: "dropOldest", policy: bootstrap.OverflowDropOldest,
			wantKeys: []string{keyFlag0, keyFlag4, keyFlag5}, wantOverflow: 3, wantHanded: 6,
		},
		{
			name: "block deadline", policy: bootstrap.OverflowBlock, fired: true,
			wantKeys: []string{keyFlag0, eventOneKey, eventTwoKey}, wantBlocked: 3, wantHanded: 6,
		},
		{
			name: "block with room", policy: bootstrap.OverflowBlock,
			wantKeys: []string{keyFlag0, eventOneKey, eventTwoKey, "flag-3", keyFlag4, keyFlag5}, wantHanded: 6,
		},
	}

	for _, tt := range tests {
		t.Run(tt.name, func(t *testing.T) {
			t.Parallel()

			fac := newFactory()
			fac.gate = make(chan struct{})
			fac.entered = make(chan struct{}, 1)
			tim := newTimers(tt.fired)

			disp := startDispatcher(t, fac, &events.DispatcherConfig{
				BatchSize: 1, HandoffSize: 2, After: tim.after, Wait: tim.wait,
			})

			expDef := def("a", "v1")
			expDef.Pipeline = events.Pipeline{Overflow: tt.policy, BlockTimeout: time.Hour}

			_, err := disp.Apply(context.Background(), []events.ExporterDef{expDef})
			require.NoError(t, err)

			// the manager holds the first event; the next ones find the queue of the exporter
			require.True(t, disp.Collect(ev(0)))
			await(t, fac.entered, "the manager to hold the first event")

			for i := 1; i < 6; i++ {
				require.True(t, disp.Collect(ev(i)))
			}

			if tt.policy == bootstrap.OverflowBlock && !tt.fired {
				await(t, tim.armed, "a sender to wait for room")
			}

			require.Eventually(t, func() bool {
				got := statusOf(t, new(disp.Status()), "a")

				return got.Handed == tt.wantHanded &&
					got.Dropped.Overflow+got.Dropped.BlockTimeout == tt.wantOverflow+tt.wantBlocked
			}, wait, time.Millisecond, "the drops of the policy were counted")

			close(fac.gate)
			fac.of("a", 0).waitFor(t, len(tt.wantKeys))

			_, err = disp.Shutdown(bounded(t))
			require.NoError(t, err)

			got := statusOf(t, new(disp.Status()), "a")
			assert.Zero(t, got.Dropped.Drain, "every drop has its own reason")
			assert.Equal(t, uint64(len(tt.wantKeys)), got.Exported)
			assert.ElementsMatch(t, tt.wantKeys, keys(fac.of("a", 0).got()))
			assert.Equal(t, tt.wantOverflow, got.Dropped.Overflow)
			assert.Equal(t, tt.wantBlocked, got.Dropped.BlockTimeout)

			wantPolicy := tt.policy
			if wantPolicy == "" {
				wantPolicy = bootstrap.OverflowDropNewest
			}

			assert.Equal(t, wantPolicy, got.OverflowPolicy)
		})
	}
}

// TestDispatcher_Batches: with the engine manager, the exporter gets batches of at most maxBytes (an event larger
// than that goes alone), and a failed export is retried with exponential backoff and jitter until the attempts or
// the time of the flush are spent. A batch that is spent is kept for the next flush (default) or dropped and
// counted (drop): in both cases every event is exported or counted with one reason.
func TestDispatcher_Batches(t *testing.T) {
	t.Parallel()

	size := int64(exporter.EventSize(ev(0)))
	retry := events.RetryPolicy{
		MaxAttempts: 4, InitialBackoff: 100 * time.Millisecond, MaxBackoff: 150 * time.Millisecond,
	}
	drop := retry
	drop.Drop = true

	tests := []struct {
		name          string
		wantSizes     []int
		wantWaits     []time.Duration
		pipe          events.Pipeline
		failFirst     int
		events        int
		wantCalls     int64
		wantExported  uint64
		wantExhausted uint64
		wantDrain     uint64
	}{
		{name: "no limit", pipe: events.Pipeline{}, wantSizes: []int{5}, wantCalls: 1, wantExported: 5},
		{
			name: "two events", pipe: events.Pipeline{MaxBytes: 2 * size}, wantSizes: []int{2, 2, 1}, wantCalls: 3,
			wantExported: 5,
		},
		{
			name: "event larger than the limit", pipe: events.Pipeline{MaxBytes: size - 1},
			wantSizes: []int{1, 1, 1, 1, 1}, wantCalls: 5, wantExported: 5,
		},
		{
			name: "one retry", pipe: events.Pipeline{Retry: retry}, failFirst: 1, wantSizes: []int{5}, wantCalls: 2,
			wantWaits: []time.Duration{75 * time.Millisecond}, wantExported: 5,
		},
		{
			name: "backoff doubles and is capped", pipe: events.Pipeline{Retry: retry}, failFirst: 3,
			wantSizes: []int{5}, wantCalls: 4,
			wantWaits:    []time.Duration{75 * time.Millisecond, 112500 * time.Microsecond, 112500 * time.Microsecond},
			wantExported: 5,
		},
		{
			name: "attempts spent and kept", pipe: events.Pipeline{Retry: retry}, failFirst: -1, wantCalls: 4,
			wantWaits: []time.Duration{75 * time.Millisecond, 112500 * time.Microsecond, 112500 * time.Microsecond},
			wantDrain: 5,
		},
		{
			name: "attempts spent and dropped", pipe: events.Pipeline{Retry: drop}, failFirst: -1, wantCalls: 4,
			wantWaits:     []time.Duration{75 * time.Millisecond, 112500 * time.Microsecond, 112500 * time.Microsecond},
			wantExhausted: 5,
		},
		{
			name: "time spent", wantCalls: 2, failFirst: -1, wantWaits: []time.Duration{75 * time.Millisecond},
			pipe: events.Pipeline{Retry: events.RetryPolicy{
				Drop: true, MaxAttempts: 10, InitialBackoff: 100 * time.Millisecond, MaxBackoff: time.Second,
				MaxElapsed: 200 * time.Millisecond,
			}},
			wantExhausted: 5,
		},
		{
			name: "one attempt dropped", pipe: events.Pipeline{Retry: events.RetryPolicy{Drop: true, MaxAttempts: 1}},
			failFirst: -1, wantCalls: 1, wantExhausted: 5,
		},
		{
			name: "one attempt kept", pipe: events.Pipeline{Retry: events.RetryPolicy{MaxAttempts: 1}},
			failFirst: -1, wantCalls: 1, wantDrain: 5,
		},
		{name: "retry off", pipe: events.Pipeline{}, failFirst: -1, wantCalls: 1, wantDrain: 5},
		{
			name:         "the first batch is exported once, the next is kept",
			failFirst:    -2,
			wantCalls:    2,
			wantSizes:    []int{2},
			wantExported: 2,
			wantDrain:    3,
			pipe:         events.Pipeline{MaxBytes: 2 * size, Retry: events.RetryPolicy{MaxAttempts: 1}},
		},
		{
			name: "the time of a flush is shared by its batches", failFirst: -1, events: 4, wantCalls: 4,
			wantWaits: []time.Duration{75 * time.Millisecond, 75 * time.Millisecond}, wantExhausted: 4,
			pipe: events.Pipeline{MaxBytes: 2 * size, Retry: events.RetryPolicy{
				Drop: true, MaxAttempts: 10, InitialBackoff: 100 * time.Millisecond, MaxBackoff: 100 * time.Millisecond,
				MaxElapsed: 200 * time.Millisecond,
			}},
		},
	}

	for _, tt := range tests {
		t.Run(tt.name, func(t *testing.T) {
			t.Parallel()

			count := tt.events
			if count == 0 {
				count = 5
			}

			tim := newTimers(true)
			sink := &flaky{failFirst: tt.failFirst}
			disp := newDispatcher(t, &events.DispatcherConfig{
				After: tim.after, Wait: tim.wait, Now: tim.now, Rand: halfRand, NewManager: storeManagers(),
			})
			require.NoError(t, disp.Start(context.Background()))

			// the event store of the engine cuts the batches, at the shutdown
			expDef := events.NewExporterDef(&events.ExporterDefParams{
				Name:     "a",
				Kind:     kindFile,
				Identity: "v1",
				Exporter: sink,
				Closer:   nil,
				Config: exporter.Config{
					MaxBytes: tt.pipe.MaxBytes, FlushInterval: time.Hour, MaxEventInMemory: 1000,
					Exporter:        nil,
					Now:             nil,
					MaxQueuedEvents: 0,
					MaxFlushBackoff: 0,
					RetryMaxElapsed: 0,
				},
			})
			expDef.Pipeline = tt.pipe

			_, err := disp.Apply(context.Background(), []events.ExporterDef{expDef})
			require.NoError(t, err)

			for i := range count {
				require.True(t, disp.Collect(ev(i)))
			}

			_, err = disp.Shutdown(bounded(t))
			require.NoError(t, err)

			got := statusOf(t, new(disp.Status()), "a")
			assert.Equal(t, tt.wantCalls, sink.calls.Load())
			assert.Equal(t, tt.wantWaits, tim.recorded())
			assert.Equal(t, tt.wantSizes, sink.sizes())
			assert.Equal(t, tt.wantExported, got.Exported)
			assert.Equal(t, tt.wantExhausted, got.Dropped.RetryExhausted)
			assert.Equal(t, tt.wantDrain, got.Dropped.Drain)
			assert.Equal(t, uint64(count), got.Handed)
			assert.Equal(t, got.Handed, got.Exported+got.Dropped.Total(), "every event is exported or counted once")
		})
	}
}

// TestDispatcher_Drain: the drain of an exporter ends at its own deadline, whichever of a reload and a shutdown
// closes it. An exporter that is cut keeps closing and delivers what it holds when it can.
func TestDispatcher_Drain(t *testing.T) {
	t.Parallel()

	tests := []struct {
		name  string
		drain time.Duration
		// dispatchDrain is the drain timeout of the dispatcher: the one of the exporter wins, longer or shorter.
		dispatchDrain time.Duration
		wantDrained   uint64
		wantExported  uint64
		shutdown      bool
		held          bool
		wantCut       bool
	}{
		{name: "reload deadline passed", held: true, drain: time.Nanosecond, dispatchDrain: time.Hour, wantCut: true,
			wantDrained: 3},
		{name: "reload within the deadline", drain: time.Hour, dispatchDrain: time.Nanosecond, wantExported: 3},
		{
			name: "shutdown deadline passed", shutdown: true, held: true, drain: time.Nanosecond,
			dispatchDrain: time.Hour, wantCut: true, wantDrained: 3,
		},
		{
			name: "shutdown within the deadline", shutdown: true, drain: time.Hour, dispatchDrain: time.Nanosecond,
			wantExported: 3,
		},
	}

	for _, tt := range tests {
		t.Run(tt.name, func(t *testing.T) {
			t.Parallel()

			gate := make(chan struct{})

			entered := make(chan struct{})

			exp := &gatedExporter{gate: gate, entered: entered}

			fac := newFactory()
			if tt.held {
				// the last flush starts after the deadline passed: no attempt is made
				fac.stopGate = newGate(t)
			}

			disp := startDispatcher(t, fac, &events.DispatcherConfig{
				After: newTimers(
					false,
				).after,
				Wait:         newTimers(false).wait,
				Rand:         halfRand,
				DrainTimeout: tt.dispatchDrain,
			})

			expDef := events.NewExporterDef(&events.ExporterDefParams{
				Name:     "a",
				Kind:     kindFile,
				Identity: "v1",
				Exporter: exp,
				Closer:   nil,
				Config: exporter.Config{
					Exporter:         nil,
					Now:              nil,
					FlushInterval:    0,
					MaxEventInMemory: 0,
					MaxQueuedEvents:  0,
					MaxBytes:         0,
					MaxFlushBackoff:  0,
					RetryMaxElapsed:  0,
				},
			})
			expDef.Pipeline = events.Pipeline{
				DrainTimeout: tt.drain,
				Retry:        events.RetryPolicy{MaxAttempts: 5, InitialBackoff: time.Second, MaxBackoff: time.Second},
			}

			_, err := disp.Apply(context.Background(), []events.ExporterDef{expDef})
			require.NoError(t, err)

			for i := range 3 {
				require.True(t, disp.Collect(ev(i)))
			}

			fac.of("a", 0).waitFor(t, 3)

			closed := make(chan bool, 1)

			go func() {
				if tt.shutdown {
					report, shutdownErr := disp.Shutdown(context.Background())
					assert.NoError(t, shutdownErr)

					closed <- report.Drained[0].Cut

					return
				}

				set, applyErr := disp.Apply(context.Background(), nil)
				assert.NoError(t, applyErr)

				closed <- len(set.Cut) == 1
			}()

			// an exporter that is not held is released while its drain runs, which a shorter deadline would cut
			if !tt.held {
				await(t, entered, "the exporter to start its last flush")
				safeClose(gate)
			}

			cut := await(t, closed, "the drain to end")

			assert.Equal(t, tt.wantCut, cut)

			if tt.held {
				safeClose(fac.stopGate)
			}

			safeClose(gate)
			waitDrains(t, disp)

			got := statusOf(t, new(disp.Status()), "a")
			assert.Equal(t, tt.wantDrained, got.Dropped.Drain)
			assert.Equal(t, tt.wantExported, got.Exported)
		})
	}
}

// TestDispatcher_RetryEndsAtTheDrainDeadline: a retry that the drain deadline ends gives its events up as drained
// instead of waiting for the next attempt.
func TestDispatcher_RetryEndsAtTheDrainDeadline(t *testing.T) {
	t.Parallel()

	tests := []struct {
		name        string
		shutdown    bool
		wantDrained uint64
	}{
		{name: actShutdown, shutdown: true, wantDrained: 3},
		{name: actReload, wantDrained: 3},
	}

	for _, tt := range tests {
		t.Run(tt.name, func(t *testing.T) {
			t.Parallel()

			fac := newFactory()
			disp := startDispatcher(
				t,
				fac,
				&events.DispatcherConfig{After: newTimers(false).after, Wait: newTimers(false).wait, Rand: halfRand},
			)

			expDef := events.NewExporterDef(&events.ExporterDefParams{
				Name:     "a",
				Kind:     kindFile,
				Identity: "v1",
				Exporter: &flaky{failFirst: -1},
				Closer:   nil,
				Config: exporter.Config{
					Exporter:         nil,
					Now:              nil,
					FlushInterval:    0,
					MaxEventInMemory: 0,
					MaxQueuedEvents:  0,
					MaxBytes:         0,
					MaxFlushBackoff:  0,
					RetryMaxElapsed:  0,
				},
			})
			expDef.Pipeline = events.Pipeline{
				DrainTimeout: time.Nanosecond,
				Retry:        events.RetryPolicy{MaxAttempts: 5, InitialBackoff: time.Second, MaxBackoff: time.Second},
			}

			_, err := disp.Apply(context.Background(), []events.ExporterDef{expDef})
			require.NoError(t, err)

			for i := range 3 {
				require.True(t, disp.Collect(ev(i)))
			}

			fac.of("a", 0).waitFor(t, 3)

			if tt.shutdown {
				_, err = disp.Shutdown(context.Background())
			} else {
				_, err = disp.Apply(context.Background(), nil)
			}

			require.NoError(t, err)
			waitDrains(t, disp)

			got := statusOf(t, new(disp.Status()), "a")
			assert.Equal(t, tt.wantDrained, got.Dropped.Drain)
			assert.Zero(t, got.Exported)
			assert.Zero(t, got.Dropped.RetryExhausted)
		})
	}
}

// TestDispatcher_RetryWhileRunning: a batch that fails while the exporter runs is retried by the pipeline, and the
// events arrive once the export succeeds; no drop is counted.
func TestDispatcher_RetryWhileRunning(t *testing.T) {
	t.Parallel()

	tests := []struct {
		name      string
		failFirst int
		wantCalls int64
		wantWaits int
	}{
		{name: "first attempt", failFirst: 0, wantCalls: 1, wantWaits: 0},
		{name: "second attempt", failFirst: 1, wantCalls: 2, wantWaits: 1},
		{name: "third attempt", failFirst: 2, wantCalls: 3, wantWaits: 2},
	}

	for _, tt := range tests {
		t.Run(tt.name, func(t *testing.T) {
			t.Parallel()

			tim := newTimers(true)
			sink := &flaky{failFirst: tt.failFirst}
			disp := newDispatcher(t, &events.DispatcherConfig{After: tim.after, Wait: tim.wait, Rand: halfRand})
			require.NoError(t, disp.Start(context.Background()))

			// one event reaches the threshold of the manager: it flushes while the exporter runs
			expDef := events.NewExporterDef(&events.ExporterDefParams{
				Name:     "a",
				Kind:     kindFile,
				Identity: "v1",
				Exporter: sink,
				Closer:   nil,
				Config: exporter.Config{
					MaxEventInMemory: 1,
					Exporter:         nil,
					Now:              nil,
					FlushInterval:    0,
					MaxQueuedEvents:  0,
					MaxBytes:         0,
					MaxFlushBackoff:  0,
					RetryMaxElapsed:  0,
				},
			})
			expDef.Pipeline = events.Pipeline{
				Retry: events.RetryPolicy{
					MaxAttempts:    5,
					InitialBackoff: time.Millisecond,
					MaxBackoff:     time.Millisecond,
				},
			}

			_, err := disp.Apply(context.Background(), []events.ExporterDef{expDef})
			require.NoError(t, err)
			require.True(t, disp.Collect(ev(0)))

			require.Eventually(t, func() bool { return len(sink.sizes()) == 1 }, wait, time.Millisecond)

			assert.Equal(t, tt.wantCalls, sink.calls.Load())
			assert.Len(t, tim.recorded(), tt.wantWaits)
			got := statusOf(t, new(disp.Status()), "a")
			assert.Zero(t, got.Dropped.Total())
		})
	}
}

func newDueTimers() *dueTimers {
	return &dueTimers{at: time.Date(2026, 1, 1, 0, 0, 0, 0, time.UTC), armed: make(chan struct{}, 1<<10)}
}

func (d *dueTimers) now() time.Time {
	d.mu.Lock()
	defer d.mu.Unlock()

	return d.at
}

func (d *dueTimers) after(wait time.Duration) (<-chan time.Time, func()) {
	d.mu.Lock()
	timer := &dueTimer{due: d.at.Add(wait), ch: make(chan time.Time, 1)}
	d.pending = append(d.pending, timer)
	d.mu.Unlock()

	d.armed <- struct{}{}

	stop := func() {
		d.mu.Lock()
		defer d.mu.Unlock()

		d.pending = slices.DeleteFunc(d.pending, func(other *dueTimer) bool { return other == timer })
	}

	return timer.ch, stop
}

func (d *dueTimers) advance(by time.Duration) {
	d.mu.Lock()
	defer d.mu.Unlock()

	d.at = d.at.Add(by)

	left := d.pending[:0]

	for _, timer := range d.pending {
		if timer.due.After(d.at) {
			left = append(left, timer)

			continue
		}

		timer.ch <- d.at
	}

	d.pending = left
}

// TestDispatcher_BlockTimeoutRunsFromThePark: the block timeout of a batch runs from the moment it is parked, not
// from the moment it reaches the head of the waiting room: batches parked behind a blocked head are dropped (and
// counted as block_timeout) at their own deadline, and the batches that find room before it keep their order.
func TestDispatcher_BlockTimeoutRunsFromThePark(t *testing.T) {
	t.Parallel()

	const timeout = 10 * time.Second

	tests := []struct {
		name string
		// gaps are the moves of the clock after each parked batch (the first is the head)
		gaps        []time.Duration
		wantKeys    []string
		wantBlocked uint64
		release     bool
	}{
		{
			name: "dropped at their own deadline", gaps: []time.Duration{3 * time.Second, 3 * time.Second},
			wantKeys: []string{keyFlag0, eventOneKey, eventTwoKey}, wantBlocked: 3,
		},
		{
			name: "room before the deadline", gaps: []time.Duration{3 * time.Second, 3 * time.Second}, release: true,
			wantKeys: []string{keyFlag0, eventOneKey, eventTwoKey, "flag-3", keyFlag4, keyFlag5},
		},
	}

	for _, tt := range tests {
		t.Run(tt.name, func(t *testing.T) {
			t.Parallel()

			fac := newFactory()
			fac.gate = make(chan struct{})
			fac.entered = make(chan struct{}, 1)
			tim := newDueTimers()

			t.Cleanup(func() { safeClose(fac.gate) })

			disp := startDispatcher(t, fac, &events.DispatcherConfig{
				BatchSize: 1, HandoffSize: 2, After: tim.after, Now: tim.now,
			})

			expDef := def("a", "v1")
			expDef.Pipeline = events.Pipeline{Overflow: bootstrap.OverflowBlock, BlockTimeout: timeout}

			_, err := disp.Apply(context.Background(), []events.ExporterDef{expDef})
			require.NoError(t, err)

			require.True(t, disp.Collect(ev(0)))
			await(t, fac.entered, "the manager to hold the first event")

			for i := 1; i < 3; i++ {
				require.True(t, disp.Collect(ev(i)))
			}

			handed := func(want uint64) {
				require.Eventually(t, func() bool {
					return statusOf(t, new(disp.Status()), "a").Handed == want
				}, wait, time.Millisecond, "the event to be handed")
			}

			// the three batches are parked 0, 3 and 6 seconds into the test; the first is at the head
			handed(3)
			require.True(t, disp.Collect(ev(3)))
			handed(4)
			await(t, tim.armed, "the head to wait for room")

			parkedAt := 3

			for _, gap := range tt.gaps {
				tim.advance(gap)
				require.True(t, disp.Collect(ev(parkedAt+1)))
				parkedAt++
				handed(uint64(parkedAt + 1))
			}

			if tt.release {
				close(fac.gate)
				fac.of("a", 0).waitFor(t, len(tt.wantKeys))
			} else {
				// 10 s after the first park: only the first batch is due (the others were parked later)
				tim.advance(timeout - 6*time.Second)

				wantAfter := []uint64{1, 2, 3}

				for step, want := range wantAfter {
					require.Eventually(t, func() bool {
						return statusOf(t, new(disp.Status()), "a").Dropped.BlockTimeout == want
					}, wait, time.Millisecond, "batch %d to be dropped at its own deadline", step+1)

					if want < 3 {
						await(t, tim.armed, "the next batch to wait for its own deadline")
						tim.advance(3 * time.Second)
					}
				}

				close(fac.gate)
				fac.of("a", 0).waitFor(t, len(tt.wantKeys))
			}

			_, err = disp.Shutdown(bounded(t))
			require.NoError(t, err)

			got := statusOf(t, new(disp.Status()), "a")
			assert.Equal(t, tt.wantBlocked, got.Dropped.BlockTimeout)
			assert.Zero(t, got.Dropped.Drain)
			assert.Equal(t, tt.wantKeys, keys(fac.of("a", 0).got()), "the events that were delivered keep their order")
		})
	}
}

func (*gated) IsBulk() bool { return true }

func (g *gated) Export(_ context.Context, _ []exporter.ExportableEvent) error {
	if g.calls.Add(1) == 1 {
		g.entered <- struct{}{}

		<-g.gate
	}

	return nil
}

// TestDispatcher_NoAttemptAfterTheDrainDeadline: once the drain deadline of an exporter passed, no new attempt starts
// (the one in flight may finish): the batches that were not sent are counted as drain drops.
func TestDispatcher_NoAttemptAfterTheDrainDeadline(t *testing.T) {
	t.Parallel()

	size := int64(exporter.EventSize(ev(0)))

	tests := []struct {
		name          string
		retry         events.RetryPolicy
		wantExported  uint64
		wantDrain     uint64
		wantCalls     int64
		wantDropTotal uint64
	}{
		{name: "retry off", wantCalls: 1, wantExported: 2, wantDrain: 4, wantDropTotal: 4},
		{
			name: "retry on", retry: events.RetryPolicy{MaxAttempts: 3, InitialBackoff: time.Millisecond},
			wantCalls: 1, wantExported: 2, wantDrain: 4, wantDropTotal: 4,
		},
	}

	for _, tt := range tests {
		t.Run(tt.name, func(t *testing.T) {
			t.Parallel()

			const count = 6

			sink := &gated{gate: make(chan struct{}), entered: make(chan struct{}, 1)}

			t.Cleanup(func() { safeClose(sink.gate) })

			disp := newDispatcher(
				t,
				&events.DispatcherConfig{After: newTimers(true).after, Wait: newTimers(true).wait, Rand: halfRand},
			)
			require.NoError(t, disp.Start(context.Background()))

			expDef := events.NewExporterDef(&events.ExporterDefParams{
				Name:     "a",
				Kind:     kindFile,
				Identity: "v1",
				Exporter: sink,
				Closer:   nil,
				Config: exporter.Config{
					MaxBytes: 2 * size, FlushInterval: time.Hour, MaxEventInMemory: count,
					Exporter:        nil,
					Now:             nil,
					MaxQueuedEvents: 0,
					MaxFlushBackoff: 0,
					RetryMaxElapsed: 0,
				},
			})
			expDef.Pipeline = events.Pipeline{MaxBytes: 2 * size, DrainTimeout: time.Nanosecond, Retry: tt.retry}

			_, err := disp.Apply(context.Background(), []events.ExporterDef{expDef})
			require.NoError(t, err)

			// The first two events reach the byte trigger and leave as the batch in flight. The other four are
			// collected only once that batch has left the queue: collected earlier they could meet the hard byte
			// cap of the queue (twice MaxBytes) while the first two are still held, and two of them would be
			// counted as overflow, not as drain drops.
			const firstBatch = 2

			for i := range firstBatch {
				require.True(t, disp.Collect(ev(i)))
			}

			await(t, sink.entered, "the first batch to be in flight")

			for i := firstBatch; i < count; i++ {
				require.True(t, disp.Collect(ev(i)))
			}

			report, err := disp.Shutdown(bounded(t))
			require.NoError(t, err)
			require.True(t, report.Drained[0].Cut, "the drain deadline passed")

			close(sink.gate)
			waitDrains(t, disp)

			got := statusOf(t, new(disp.Status()), "a")
			assert.Equal(t, tt.wantCalls, sink.calls.Load(), "no attempt started after the deadline")
			assert.Equal(t, tt.wantExported, got.Exported)
			assert.Equal(t, tt.wantDrain, got.Dropped.Drain)
			assert.Equal(t, tt.wantDropTotal, got.Dropped.Total())
			assert.Equal(t, uint64(count), got.Handed)
		})
	}
}

// TestDispatcher_NoRetryFollowsOnExhausted: with MaxAttempts 0 a batch gets one attempt and then the onExhausted
// rule: drop counts it as retry_exhausted, keep leaves it to the engine manager (it is exported by its final flush).
func TestDispatcher_NoRetryFollowsOnExhausted(t *testing.T) {
	t.Parallel()

	tests := []struct {
		name          string
		retry         events.RetryPolicy
		wantExhausted uint64
		wantExported  uint64
		wantDrain     uint64
	}{
		{name: "drop", retry: events.RetryPolicy{Drop: true}, wantExhausted: 1, wantExported: 0},
		{name: "keep", retry: events.RetryPolicy{}, wantExhausted: 0, wantExported: 0, wantDrain: 1},
	}

	for _, tt := range tests {
		t.Run(tt.name, func(t *testing.T) {
			t.Parallel()

			sink := &flaky{failFirst: -1}
			disp := newDispatcher(
				t,
				&events.DispatcherConfig{After: newTimers(true).after, Wait: newTimers(true).wait, Rand: halfRand},
			)
			require.NoError(t, disp.Start(context.Background()))

			expDef := events.NewExporterDef(&events.ExporterDefParams{
				Name:     "a",
				Kind:     kindFile,
				Identity: "v1",
				Exporter: sink,
				Closer:   nil,
				Config: exporter.Config{
					MaxEventInMemory: 1,
					Exporter:         nil,
					Now:              nil,
					FlushInterval:    0,
					MaxQueuedEvents:  0,
					MaxBytes:         0,
					MaxFlushBackoff:  0,
					RetryMaxElapsed:  0,
				},
			})
			expDef.Pipeline = events.Pipeline{Retry: tt.retry}

			_, err := disp.Apply(context.Background(), []events.ExporterDef{expDef})
			require.NoError(t, err)
			require.True(t, disp.Collect(ev(0)))

			_, err = disp.Shutdown(bounded(t))
			require.NoError(t, err)

			got := statusOf(t, new(disp.Status()), "a")
			assert.Equal(t, tt.wantExhausted, got.Dropped.RetryExhausted)
			assert.Equal(t, tt.wantExported, got.Exported)
			assert.Equal(t, tt.wantDrain, got.Dropped.Drain)
			assert.Equal(t, got.Handed, got.Exported+got.Dropped.Total(), "every event is counted")
		})
	}
}

func (f statusFunc) Status() events.Status { return f() }

// TestNewCollector_PipelineReasons: the drops of the pipeline have their own reason on the metric of the drops of an
// exporter, with the labels of the other reasons and none per flag set.
func TestNewCollector_PipelineReasons(t *testing.T) {
	t.Parallel()

	tests := []struct {
		name      string
		reason    string
		drops     events.Drops
		wantValue int
	}{
		{name: "block timeout", drops: events.Drops{BlockTimeout: 7}, reason: events.ReasonBlockTimeout, wantValue: 7},
		{
			name: "retry exhausted", drops: events.Drops{RetryExhausted: 9}, reason: events.ReasonRetryExhausted,
			wantValue: 9,
		},
		{name: "overflow", drops: events.Drops{Overflow: 3}, reason: events.ReasonOverflow, wantValue: 3},
		{name: "skipped", drops: events.Drops{Skipped: 4}, reason: events.ReasonSkipped, wantValue: 4},
	}

	for _, tt := range tests {
		t.Run(tt.name, func(t *testing.T) {
			t.Parallel()

			source := statusFunc(func() events.Status {
				return events.Status{Exporters: []events.ExporterStatus{{Name: "a", Kind: kindFile, Dropped: tt.drops}}}
			})

			got := gather(t, source)["semaphore_exporter_dropped_events_total"]
			want := map[string]string{labelExporter: "a", labelKind: kindFile, "reason": tt.reason}

			assert.Equal(t, tt.wantValue, find(t, got, want).value)

			for _, sample := range got {
				assert.Len(t, sample.labels, 3, "exporter, kind and reason only")
			}
		})
	}
}

// TestDrops_Total: the new reasons count in the total of the drops.
func TestDrops_Total(t *testing.T) {
	t.Parallel()

	tests := []struct {
		name  string
		drops events.Drops
		want  uint64
	}{
		{name: "none", want: 0},
		{name: "every reason", drops: events.Drops{
			QueueFull: 1, Shutdown: 2, NoExporter: 3, Overflow: 4, Drain: 5, NotPublic: 6, BlockTimeout: 7,
			RetryExhausted: 8, Skipped: 9,
		}, want: 45},
	}

	for _, tt := range tests {
		t.Run(tt.name, func(t *testing.T) {
			t.Parallel()

			assert.Equal(t, tt.want, tt.drops.Total())
		})
	}
}

// TestPipelineOf: the pipeline of an exporter is read from its entry of the bootstrap file, with the defaults the
// loader applies, and a built exporter carries it with its byte limit.
func TestPipelineOf(t *testing.T) {
	t.Parallel()

	tests := []struct {
		name     string
		settings string
		want     events.Pipeline
		// bare reads an entry the loader has not completed.
		bare bool
	}{
		{
			name: "defaults", settings: "",
			want: events.Pipeline{
				Overflow: bootstrap.OverflowDropNewest, BlockTimeout: bootstrap.DefaultBlockTimeout,
				DrainTimeout: bootstrap.DefaultExporterDrainTimeout,
				Retry: events.RetryPolicy{
					MaxAttempts: bootstrap.DefaultRetryAttempts, InitialBackoff: bootstrap.DefaultRetryInitialBackoff,
					MaxBackoff: bootstrap.DefaultRetryMaxBackoff, MaxElapsed: bootstrap.DefaultRetryMaxElapsed,
				},
			},
		},
		{
			name: "every setting",
			settings: ", overflowPolicy: dropOldest, blockTimeout: 2s, drainTimeout: 3s, maxBytes: 1KiB, retry: " +
				"{maxAttempts: 2, initialBackoff: 5ms, maxBackoff: 6ms, maxElapsed: 7ms, onExhausted: drop}",
			want: events.Pipeline{
				Overflow: bootstrap.OverflowDropOldest, BlockTimeout: 2 * time.Second, DrainTimeout: 3 * time.Second,
				MaxBytes: 1024,
				Retry: events.RetryPolicy{
					MaxAttempts: 2, InitialBackoff: 5 * time.Millisecond, MaxBackoff: 6 * time.Millisecond,
					MaxElapsed: 7 * time.Millisecond, Drop: true,
				},
			},
		},
		{name: "no defaults", bare: true, want: events.Pipeline{}},
	}

	for _, tt := range tests {
		t.Run(tt.name, func(t *testing.T) {
			t.Parallel()

			if tt.bare {
				assert.Equal(t, events.Pipeline{}, events.PipelineOf(&bootstrap.Exporter{}))

				return
			}

			cfg, opts := parseDoc(t, "version: 2\nexporters:\n  e: {kind: log"+tt.settings+"}\n", nil)
			exp := cfg.Exporters["e"]

			assert.Equal(t, tt.want, events.PipelineOf(&exp))

			defs, err := events.Builder{Secrets: opts}.Exporters(context.Background(), events.SpecsFrom(cfg))
			require.NoError(t, err)
			assert.Equal(t, tt.want, defs[0].Pipeline)
			assert.Equal(t, tt.want.MaxBytes, defs[0].Config.MaxBytes)
		})
	}
}

// TestDispatcher_BlockedSenderLeaves: an exporter that is closed while its events wait for room in its queue wakes
// the wait at once; the events it held are counted by the drain, and no worker waited for them.
func TestDispatcher_BlockedSenderLeaves(t *testing.T) {
	t.Parallel()

	fac := newFactory()
	fac.gate = make(chan struct{})
	fac.entered = make(chan struct{}, 1)
	tim := newTimers(false)

	disp := startDispatcher(t, fac, &events.DispatcherConfig{
		BatchSize: 1, HandoffSize: 2, After: tim.after, Wait: tim.wait,
	})

	expDef := def("a", "v1")
	expDef.Pipeline = events.Pipeline{
		Overflow: bootstrap.OverflowBlock, BlockTimeout: time.Hour, DrainTimeout: time.Nanosecond,
	}

	_, err := disp.Apply(context.Background(), []events.ExporterDef{expDef})
	require.NoError(t, err)

	require.True(t, disp.Collect(ev(0)))
	await(t, fac.entered, "the manager to hold the first event")

	for i := 1; i < 6; i++ {
		require.True(t, disp.Collect(ev(i)))
	}

	await(t, tim.armed, "the events to wait for room")
	require.Eventually(t, func() bool {
		return statusOf(t, new(disp.Status()), "a").Handed == 6
	}, wait, time.Millisecond, "the worker handed every event over without waiting")

	set, err := disp.Apply(context.Background(), nil)
	require.NoError(t, err)
	assert.Equal(t, []string{"a"}, set.Removed)

	close(fac.gate)
	waitDrains(t, disp)

	got := statusOf(t, new(disp.Status()), "a")
	// the batch being placed when the exporter closed may still find room as the gate opens: it is exported or drained
	assert.Equal(t, got.Handed, got.Exported+got.Dropped.Drain, "every event is exported or drained")
	assert.GreaterOrEqual(t, got.Dropped.Drain, uint64(2), "the batches that waited behind it are drained")
	assert.Zero(t, got.Dropped.BlockTimeout)
	assert.Zero(t, disp.Status().Queue.Dropped.NoExporter)
}

func (*scripted) IsBulk() bool { return true }

func (s *scripted) Export(_ context.Context, batch []exporter.ExportableEvent) error {
	s.mu.Lock()
	defer s.mu.Unlock()

	s.calls++

	if slices.Contains(s.failOn, s.calls) {
		return assert.AnError
	}

	for _, event := range batch {
		s.keys = append(s.keys, event.GetKey())
	}

	return nil
}

func (s *scripted) exported() []string {
	s.mu.Lock()
	defer s.mu.Unlock()

	return slices.Clone(s.keys)
}

// TestDispatcher_NoDuplicateWithTheEngineManager: with the engine manager and a byte limit, a batch that fails does
// not make the batches before it, which succeeded, go out again: every event is exported once or counted once.
func TestDispatcher_NoDuplicateWithTheEngineManager(t *testing.T) {
	t.Parallel()

	size := int64(exporter.EventSize(ev(0)))

	tests := []struct {
		name   string
		failOn []int
		retry  events.RetryPolicy
	}{
		{name: "no failure", retry: events.RetryPolicy{MaxAttempts: 1}},
		{name: "second call fails, kept", failOn: []int{2}, retry: events.RetryPolicy{MaxAttempts: 1}},
		{name: "calls fail, kept", failOn: []int{2, 4, 5}, retry: events.RetryPolicy{MaxAttempts: 1}},
		{
			name: "second call fails, retried", failOn: []int{2},
			retry: events.RetryPolicy{MaxAttempts: 3, InitialBackoff: time.Millisecond, MaxBackoff: time.Millisecond},
		},
		{
			name: "calls fail, dropped", failOn: []int{2, 4}, retry: events.RetryPolicy{Drop: true, MaxAttempts: 1},
		},
	}

	for _, tt := range tests {
		t.Run(tt.name, func(t *testing.T) {
			t.Parallel()

			const count = 12

			sink := &scripted{failOn: tt.failOn}
			disp := newDispatcher(
				t,
				&events.DispatcherConfig{After: newTimers(true).after, Wait: newTimers(true).wait, Rand: halfRand},
			)
			require.NoError(t, disp.Start(context.Background()))

			expDef := events.NewExporterDef(&events.ExporterDefParams{
				Name:     "a",
				Kind:     kindFile,
				Identity: "v1",
				Exporter: sink,
				Closer:   nil,
				Config: exporter.Config{
					MaxBytes: 2 * size, FlushInterval: time.Hour, MaxEventInMemory: 1000,
					Exporter:        nil,
					Now:             nil,
					MaxQueuedEvents: 0,
					MaxFlushBackoff: 0,
					RetryMaxElapsed: 0,
				},
			})
			expDef.Pipeline = events.Pipeline{MaxBytes: 2 * size, Retry: tt.retry}

			_, err := disp.Apply(context.Background(), []events.ExporterDef{expDef})
			require.NoError(t, err)

			for i := range count {
				require.True(t, disp.Collect(ev(i)))
			}

			_, err = disp.Shutdown(bounded(t))
			require.NoError(t, err)

			got := statusOf(t, new(disp.Status()), "a")
			keys := sink.exported()
			unique := slices.Clone(keys)
			slices.Sort(unique)

			assert.Equal(t, slices.Compact(unique), unique, "no event is exported twice")
			assert.Equal(t, uint64(len(keys)), got.Exported)
			assert.Equal(t, uint64(count), got.Handed)
			assert.Equal(t, got.Handed, got.Exported+got.Dropped.Total(), "exported + dropped by reason = handed")
		})
	}
}

// TestDispatcher_RetryWaitEndsAtTheDrainDeadline: an exporter that is closed while a retry waits (the wait began
// before the close) does not wait the whole backoff, and does not try again after its drain deadline.
func TestDispatcher_RetryWaitEndsAtTheDrainDeadline(t *testing.T) {
	t.Parallel()

	tests := []struct {
		name     string
		shutdown bool
	}{
		{name: "reload", shutdown: false},
		{name: "shutdown", shutdown: true},
	}

	for _, tt := range tests {
		t.Run(tt.name, func(t *testing.T) {
			t.Parallel()

			tim := newTimers(false)
			disp := newDispatcher(
				t,
				&events.DispatcherConfig{After: tim.after, Wait: tim.wait, Now: tim.now, Rand: halfRand},
			)
			require.NoError(t, disp.Start(context.Background()))

			// one event reaches the threshold of the engine manager: it flushes, fails, and waits to retry
			sink := &flaky{failFirst: -1}
			expDef := events.NewExporterDef(&events.ExporterDefParams{
				Name:     "a",
				Kind:     kindFile,
				Identity: "v1",
				Exporter: sink,
				Closer:   nil,
				Config: exporter.Config{
					MaxEventInMemory: 1,
					Exporter:         nil,
					Now:              nil,
					FlushInterval:    0,
					MaxQueuedEvents:  0,
					MaxBytes:         0,
					MaxFlushBackoff:  0,
					RetryMaxElapsed:  0,
				},
			})
			expDef.Pipeline = events.Pipeline{
				DrainTimeout: time.Nanosecond,
				Retry: events.RetryPolicy{
					MaxAttempts:    5,
					InitialBackoff: 5 * time.Second,
					MaxBackoff:     5 * time.Second,
				},
			}

			_, err := disp.Apply(context.Background(), []events.ExporterDef{expDef})
			require.NoError(t, err)
			require.True(t, disp.Collect(ev(0)))
			await(t, tim.armed, "the retry to wait")

			if tt.shutdown {
				_, err = disp.Shutdown(context.Background())
			} else {
				_, err = disp.Apply(context.Background(), nil)
			}

			require.NoError(t, err)
			waitDrains(t, disp)

			got := statusOf(t, new(disp.Status()), "a")
			assert.Equal(t, uint64(1), got.Dropped.Drain)
			assert.Zero(t, got.Exported)
		})
	}
}

// TestDispatcher_RetryWaitEnds: a retry wait that ends because the context ended, or because the timer and the drain
// deadline came together, ends the retries with the failure of the last attempt: no second attempt starts.
func TestDispatcher_RetryWaitEnds(t *testing.T) {
	t.Parallel()

	tests := []struct {
		// wait builds the injected pause; it signals entered when the retry waits
		wait         func(entered chan<- struct{}) func(context.Context, time.Duration, <-chan struct{}) error
		name         string
		wantDropped  uint64
		wantAttempts int64
		failFirst    int
		closeAtWait  bool
	}{
		{
			name: "the context ends the wait",
			wait: func(entered chan<- struct{}) func(context.Context, time.Duration, <-chan struct{}) error {
				return func(context.Context, time.Duration, <-chan struct{}) error {
					entered <- struct{}{}

					return fmt.Errorf("wait: %w", context.Canceled)
				}
			},
			closeAtWait: false,
			// only the first attempt fails: the failed batch goes back to the manager, which flushes it again
			failFirst:    1,
			wantDropped:  0,
			wantAttempts: 2,
		},
		{
			name: "the timer and the drain deadline together",
			wait: func(entered chan<- struct{}) func(context.Context, time.Duration, <-chan struct{}) error {
				return func(_ context.Context, _ time.Duration, wake <-chan struct{}) error {
					entered <- struct{}{}

					<-wake

					// the timer fired as well: the wait reports a normal end
					return nil
				}
			},
			closeAtWait:  true,
			failFirst:    -1,
			wantDropped:  1,
			wantAttempts: 1,
		},
	}

	for _, tt := range tests {
		t.Run(tt.name, func(t *testing.T) {
			t.Parallel()

			tim := newTimers(false)
			entered := make(chan struct{}, 1)
			disp := newDispatcher(
				t,
				&events.DispatcherConfig{After: tim.after, Wait: tt.wait(entered), Now: tim.now, Rand: halfRand},
			)
			require.NoError(t, disp.Start(context.Background()))

			sink := &flaky{failFirst: tt.failFirst}
			expDef := events.NewExporterDef(&events.ExporterDefParams{
				Name:     "a",
				Kind:     kindFile,
				Identity: "v1",
				Exporter: sink,
				Closer:   nil,
				Config: exporter.Config{
					MaxEventInMemory: 1,
					Exporter:         nil,
					Now:              nil,
					FlushInterval:    0,
					MaxQueuedEvents:  0,
					MaxBytes:         0,
					MaxFlushBackoff:  0,
					RetryMaxElapsed:  0,
				},
			})
			expDef.Pipeline = events.Pipeline{
				DrainTimeout: time.Nanosecond,
				Retry: events.RetryPolicy{
					MaxAttempts:    5,
					InitialBackoff: 5 * time.Second,
					MaxBackoff:     5 * time.Second,
				},
			}

			_, err := disp.Apply(context.Background(), []events.ExporterDef{expDef})
			require.NoError(t, err)
			require.True(t, disp.Collect(ev(0)))
			await(t, entered, "the retry to wait")

			if tt.closeAtWait {
				_, err = disp.Apply(context.Background(), nil)
				require.NoError(t, err)
				waitDrains(t, disp)

				got := statusOf(t, new(disp.Status()), "a")
				assert.Equal(t, tt.wantDropped, got.Dropped.Drain)
				assert.Equal(t, tt.wantAttempts, sink.calls.Load())
			} else {
				// The failed flush returned its error, so the manager kept the batch: once the pause after a failed
				// flush is over, an event flushes it with the batch. A flush that returned nil would have consumed
				// it: the exporter would never have exported what it was handed. The clock moves on with each try
				// because the pause starts when the flush ends, which nothing else shows.
				next := 1

				require.Eventually(t, func() bool {
					tim.advance(time.Minute)

					if !disp.Collect(ev(next)) {
						return false
					}

					next++

					got := statusOf(t, new(disp.Status()), "a")

					return got.Exported > 0 && got.Exported == got.Handed
				}, 10*time.Second, time.Millisecond, "the kept batch to be exported with the next events")

				assert.Equal(t, tt.wantDropped, statusOf(t, new(disp.Status()), "a").Dropped.Drain)
				assert.GreaterOrEqual(t, sink.calls.Load(), tt.wantAttempts)
			}
		})
	}
}

// TestDispatcher_BlockedExporterDoesNotDelayOthers: an exporter with the block policy whose queue is full costs only
// its own events: the other exporter keeps receiving, and the shared channel drops nothing.
func TestDispatcher_BlockedExporterDoesNotDelayOthers(t *testing.T) {
	t.Parallel()

	const count = 150

	gate := make(chan struct{})
	managers := map[string]*fakeManager{}

	var mu sync.Mutex

	newManager := func(name string, _ exporter.Config, _ *slog.Logger) events.EventManager {
		mgr := &fakeManager{name: name, signal: make(chan struct{}, 1<<10), entered: make(chan struct{}, 1)}
		if name == "x" {
			mgr.gate = gate
		}

		mu.Lock()
		managers[name] = mgr
		mu.Unlock()

		return mgr
	}

	tim := newTimers(false)
	disp := newDispatcher(t, &events.DispatcherConfig{
		BatchSize: 1, HandoffSize: 64, After: tim.after, Wait: tim.wait, NewManager: newManager,
	})
	require.NoError(t, disp.Start(context.Background()))

	blocked := def("x", "v1")
	blocked.Pipeline = events.Pipeline{Overflow: bootstrap.OverflowBlock, BlockTimeout: time.Hour}

	healthy := def("y", "v1")

	_, err := disp.Apply(context.Background(), []events.ExporterDef{blocked, healthy})
	require.NoError(t, err)

	t.Cleanup(func() { safeClose(gate) })

	for i := range count {
		require.True(t, disp.Collect(ev(i)))
	}

	require.Eventually(t, func() bool {
		return statusOf(t, new(disp.Status()), "y").Handed == count
	}, wait, time.Millisecond, "the worker handed every event to the exporter that is not blocked")

	status := disp.Status()
	assert.Zero(t, status.Queue.Dropped.QueueFull, "the shared channel dropped nothing")
	assert.Equal(t, uint64(count), statusOf(t, &status, "x").Handed, "the blocked exporter has its events too")
}

// TestDispatcher_ShutdownWithAnExporterThatWaits: a shutdown whose deadline has passed returns although an exporter
// with the block policy has events waiting for room; they are counted as drained once it finishes.
func TestDispatcher_ShutdownWithAnExporterThatWaits(t *testing.T) {
	t.Parallel()

	fac := newFactory()
	fac.gate = make(chan struct{})
	fac.entered = make(chan struct{}, 1)
	tim := newTimers(false)

	disp := startDispatcher(t, fac, &events.DispatcherConfig{
		BatchSize: 1, HandoffSize: 2, After: tim.after, Wait: tim.wait,
	})

	expDef := def("a", "v1")
	expDef.Pipeline = events.Pipeline{Overflow: bootstrap.OverflowBlock, BlockTimeout: time.Hour}

	_, err := disp.Apply(context.Background(), []events.ExporterDef{expDef})
	require.NoError(t, err)

	require.True(t, disp.Collect(ev(0)))
	await(t, fac.entered, "the manager to hold the first event")

	for i := 1; i < 6; i++ {
		require.True(t, disp.Collect(ev(i)))
	}

	await(t, tim.armed, "the events to wait for room")

	report, err := disp.Shutdown(canceled())
	require.NoError(t, err)
	assert.True(t, report.Drained[0].Cut, "the exporter is held by its manager: the drain is cut")

	close(fac.gate)
	waitDrains(t, disp)

	got := statusOf(t, new(disp.Status()), "a")
	assert.Equal(t, got.Handed, got.Exported+got.Dropped.Total(), "exported + dropped by reason = handed")
}

// TestDispatcher_BackoffDoesNotOverflow: a backoff near the limit of the duration is capped before it is doubled.
func TestDispatcher_BackoffDoesNotOverflow(t *testing.T) {
	t.Parallel()

	huge := time.Duration(math.MaxInt64/2 + 1)
	want := time.Duration(0.75 * float64(huge))

	tests := []struct {
		name      string
		wantWaits []time.Duration
		retry     events.RetryPolicy
	}{
		{
			name:      "doubled past the cap",
			retry:     events.RetryPolicy{Drop: true, MaxAttempts: 3, InitialBackoff: huge, MaxBackoff: math.MaxInt64},
			wantWaits: []time.Duration{want, time.Duration(0.75 * float64(math.MaxInt64))},
		},
		{
			name:      "no cap given",
			retry:     events.RetryPolicy{Drop: true, MaxAttempts: 3, InitialBackoff: time.Hour},
			wantWaits: []time.Duration{45 * time.Minute, 45 * time.Minute},
		},
		{
			// bootstrap refuses this config; a direct use of the package gets the cap on the first wait already
			name: "an initial backoff above the cap is capped on the first wait",
			retry: events.RetryPolicy{
				Drop:           true,
				MaxAttempts:    3,
				InitialBackoff: 2 * time.Second,
				MaxBackoff:     time.Second,
			},
			wantWaits: []time.Duration{750 * time.Millisecond, 750 * time.Millisecond},
		},
		{
			name: "a negative initial backoff is no wait",
			retry: events.RetryPolicy{
				Drop:           true,
				MaxAttempts:    3,
				InitialBackoff: -time.Second,
				MaxBackoff:     time.Second,
			},
			wantWaits: []time.Duration{0, 0},
		},
	}

	for _, tt := range tests {
		t.Run(tt.name, func(t *testing.T) {
			t.Parallel()

			tim := newTimers(true)
			sink := &flaky{failFirst: -1}
			disp := newDispatcher(
				t,
				&events.DispatcherConfig{After: tim.after, Wait: tim.wait, Now: tim.now, Rand: halfRand},
			)
			require.NoError(t, disp.Start(context.Background()))

			expDef := events.NewExporterDef(&events.ExporterDefParams{
				Name:     "a",
				Kind:     kindFile,
				Identity: "v1",
				Exporter: sink,
				Closer:   nil,
				Config: exporter.Config{
					MaxEventInMemory: 1,
					Exporter:         nil,
					Now:              nil,
					FlushInterval:    0,
					MaxQueuedEvents:  0,
					MaxBytes:         0,
					MaxFlushBackoff:  0,
					RetryMaxElapsed:  0,
				},
			})
			expDef.Pipeline = events.Pipeline{Retry: tt.retry}

			_, err := disp.Apply(context.Background(), []events.ExporterDef{expDef})
			require.NoError(t, err)
			require.True(t, disp.Collect(ev(0)))

			_, err = disp.Shutdown(bounded(t))
			require.NoError(t, err)

			assert.Equal(t, tt.wantWaits, tim.recorded()[:2])
		})
	}
}
