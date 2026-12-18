package exporter_test

import (
	"context"
	"fmt"
	"strings"
	"sync"
	"sync/atomic"
	"testing"
	"testing/synctest"
	"time"

	"github.com/stretchr/testify/assert"
	"github.com/stretchr/testify/require"

	"github.com/blackbirdworks/semaphore/exporter"
)

// outageExporter fails until recovered is set, then counts what it receives. It keeps the size of the largest batch it
// was handed, failed or not: a batch is the backlog of the exporter at the moment it was read.
type outageExporter struct {
	recovered atomic.Bool
	events    atomic.Int64
	maxBatch  atomic.Int64
}

func (*outageExporter) IsBulk() bool { return true }
func (e *outageExporter) Export(_ context.Context, batch []exporter.ExportableEvent) error {
	size := int64(len(batch))
	for current := e.maxBatch.Load(); size > current && !e.maxBatch.CompareAndSwap(current, size); {
		current = e.maxBatch.Load()
	}

	if !e.recovered.Load() {
		return assert.AnError
	}

	e.events.Add(size)

	return nil
}

// The MaxQueuedEvents of an exporter is the backlog it can have: an exporter with a small limit
// that cannot flush must not keep more events than its limit because another exporter, healthy,
// has a larger one.
func Test_Manager_QueueLimitIsPerExporter(t *testing.T) {
	t.Parallel()

	tests := []struct {
		name         string
		smallLimit   int64
		largeLimit   int64
		events       int
		async        bool
		wantSmallMax int64
		wantLarge    int64
		wantDropped  int64
	}{
		{
			name: "AddEvent", smallLimit: 20, largeLimit: 1000, events: 200,
			wantSmallMax: 20, wantLarge: 200, wantDropped: 180,
		},
		{
			name: "QueueEvents", async: true, smallLimit: 20, largeLimit: 1000, events: 200,
			wantSmallMax: 20, wantLarge: 200, wantDropped: 180,
		},
		{
			name: "same limits", smallLimit: 100, largeLimit: 100, events: 100,
			wantSmallMax: 100, wantLarge: 100, wantDropped: 0,
		},
	}
	for _, tt := range tests {
		t.Run(tt.name, func(t *testing.T) {
			t.Parallel()
			// the small exporter is down: its events wait for it to recover (final flush).
			small, large := &outageExporter{}, &countingExporter{bulk: true}
			mgr := exporter.NewManager[*exporter.FeatureEvent]([]exporter.Config{
				{
					Exporter:         small,
					FlushInterval:    time.Hour,
					MaxEventInMemory: 10,
					MaxQueuedEvents:  tt.smallLimit,
					Now:              nil,
					MaxBytes:         0,
					MaxFlushBackoff:  0,
					RetryMaxElapsed:  0,
				},
				{
					Exporter:         large,
					FlushInterval:    time.Hour,
					MaxEventInMemory: 100000,
					MaxQueuedEvents:  tt.largeLimit,
					Now:              nil,
					MaxBytes:         0,
					MaxFlushBackoff:  0,
					RetryMaxElapsed:  0,
				},
			}, time.Hour, nil)
			am := mgr

			for range tt.events {
				if tt.async {
					am.QueueEvents(make([]*exporter.FeatureEvent, 1))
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

			dc := mgr

			dropped := dc.DroppedEvents()

			small.recovered.Store(true)

			_ = mgr.Stop(context.Background())
			// The limit is on the backlog, not on the total delivered: a flush that was running when the exporter
			// recovered delivers the backlog it had read, and the final flush the events that came after it.
			// Every batch is the backlog at the moment it was read, so none may be above the limit.
			assert.LessOrEqual(t, small.maxBatch.Load(), tt.wantSmallMax, "the small exporter keeps at most its limit")
			assert.Equal(t, tt.wantLarge, large.events.Load(), "the other exporter loses nothing")
			assert.Equal(t, tt.wantDropped, dropped, "every event given up is counted")
		})
	}
}

// signalExporter tells on a channel each time it exports, and keeps what it exported.
type signalExporter struct {
	exported chan int
	// err is what Export returns.
	err   error
	mu    sync.Mutex
	total int
}

func (*signalExporter) IsBulk() bool { return true }

func (s *signalExporter) Export(_ context.Context, batch []exporter.ExportableEvent) error {
	s.mu.Lock()
	s.total += len(batch)
	s.mu.Unlock()

	s.exported <- len(batch)

	return s.err
}

const nameNoLimit = "no limit"

// firstFlagKey is the key of the oldest event of the tests of the batches.
const firstFlagKey = "flag-0"

// kindFeature is the kind of a feature event.
const kindFeature = "feature"

func bytesEvent(key string) *exporter.FeatureEvent {
	return &exporter.FeatureEvent{
		Kind:         kindFeature,
		Key:          key,
		UserKey:      "u",
		ContextKind:  "",
		CreationDate: 0,
		Variation:    "",
		Value:        nil,
		Default:      false,
		Version:      "",
		Source:       "",
		Metadata:     nil,
	}
}

// TestEventSize: the size of an event is the length of its JSON form with its line break.
func TestEventSize(t *testing.T) {
	t.Parallel()

	tests := []struct {
		name string
		key  string
	}{
		{name: "short key", key: "a"},
		{name: "long key", key: strings.Repeat("k", 100)},
	}

	for _, tt := range tests {
		t.Run(tt.name, func(t *testing.T) {
			t.Parallel()

			event := bytesEvent(tt.key)
			raw, err := event.FormatInJSON()
			require.NoError(t, err)

			assert.Equal(t, len(raw), exporter.EventSize(event))
		})
	}
}

// TestNewManager_MaxBytes: a manager flushes an exporter as soon as the events it holds for it reach MaxBytes,
// whatever their count and the flush interval; without the limit, nothing is exported until the manager stops.
func TestNewManager_MaxBytes(t *testing.T) {
	t.Parallel()

	one := int64(exporter.EventSize(bytesEvent(firstFlagKey)))

	tests := []struct {
		name      string
		maxBytes  int64
		events    int
		wantFlush int
	}{
		{name: "limit reached", maxBytes: 3 * one, events: 3, wantFlush: 3},
		{name: "limit not reached", maxBytes: 4 * one, events: 3, wantFlush: 0},
		{name: nameNoLimit, maxBytes: 0, events: 3, wantFlush: 0},
	}

	for _, tt := range tests {
		t.Run(tt.name, func(t *testing.T) {
			t.Parallel()

			sink := &signalExporter{exported: make(chan int, 16)}
			mgr := exporter.NewManager[*exporter.FeatureEvent]([]exporter.Config{{
				Exporter: sink, FlushInterval: time.Hour, MaxEventInMemory: 1000, MaxBytes: tt.maxBytes,
				Now:             nil,
				MaxQueuedEvents: 0,
				MaxFlushBackoff: 0,
				RetryMaxElapsed: 0,
			}}, 0, nil)
			mgr.Start()

			for i := range tt.events {
				mgr.AddEvent(bytesEvent("flag-" + string(rune('0'+i))))
			}

			// AddEvent flushes in the caller: what the limit triggers is exported when it returns
			flushed := 0

			select {
			case flushed = <-sink.exported:
			default:
			}

			assert.Equal(t, tt.wantFlush, flushed)

			_ = mgr.Stop(context.Background())

			sink.mu.Lock()
			defer sink.mu.Unlock()

			assert.Equal(t, tt.events, sink.total, "every event is exported by the end")
		})
	}
}

// sizedStore is the event store with the sizer of the manager set.
func sizedStore(tb testing.TB, limit int64) exporter.EventStore[*exporter.FeatureEvent] {
	tb.Helper()

	store := exporter.NewEventStoreWithLimit[*exporter.FeatureEvent](time.Hour, limit, nil)
	tb.Cleanup(store.Stop)

	sized, ok := store.(interface {
		SetSizer(func(*exporter.FeatureEvent) int)
	})
	require.True(tb, ok)
	sized.SetSizer(func(event *exporter.FeatureEvent) int { return exporter.EventSize(event) })

	store.AddConsumer("c")

	return store
}

type batchProcessor interface {
	ProcessPendingBatches(
		ctx context.Context, consumerID string, maxBytes int64, process func(context.Context, []*exporter.FeatureEvent) error,
	) error
	PendingBytes(consumerID string) int64
}

// runBatches processes the pending events of the consumer "c" in batches of at most maxBytes. The call number
// failOn fails (0: none). It returns the size of each batch that succeeded and the keys that went out.
func runBatches(batches batchProcessor, maxBytes int64, failOn int) ([]int, []string, error) {
	got := []int{}
	keys := []string{}
	call := 0

	err := batches.ProcessPendingBatches(
		context.Background(), "c",
		maxBytes,
		func(_ context.Context, batch []*exporter.FeatureEvent) error {
			call++
			if call == failOn {
				return assert.AnError
			}

			got = append(got, len(batch))

			for _, event := range batch {
				keys = append(keys, event.Key)
			}

			return nil
		},
	)
	if err != nil {
		return got, keys, fmt.Errorf("process pending batches: %w", err)
	}

	return got, keys, nil
}

// TestEventStore_ProcessPendingBatches: the pending events go out in batches of at most the limit (an event larger
// than it alone), the offset moves after each batch that succeeds, and a batch that fails leaves itself and the
// ones after it pending: what went out is not sent again.
func TestEventStore_ProcessPendingBatches(t *testing.T) {
	t.Parallel()

	one := int64(exporter.EventSize(bytesEvent(firstFlagKey)))

	tests := []struct {
		name        string
		wantBatches []int
		wantAgain   []int
		maxBytes    int64
		failOn      int
		wantErr     bool
	}{
		{name: "one batch", maxBytes: 10 * one, wantBatches: []int{5}},
		{name: "cut by size", maxBytes: 2 * one, wantBatches: []int{2, 2, 1}},
		{name: "event larger than the limit", maxBytes: one - 1, wantBatches: []int{1, 1, 1, 1, 1}},
		{
			name: "second batch fails", maxBytes: 2 * one, failOn: 2, wantErr: true, wantBatches: []int{2},
			wantAgain: []int{2, 1},
		},
		{
			name: "first batch fails", maxBytes: 2 * one, failOn: 1, wantErr: true, wantBatches: []int{},
			wantAgain: []int{2, 2, 1},
		},
	}

	for _, tt := range tests {
		t.Run(tt.name, func(t *testing.T) {
			t.Parallel()

			allKeys := []string{firstFlagKey, "flag-1", "flag-2", "flag-3", "flag-4"}
			store := sizedStore(t, 0)

			for _, key := range allKeys {
				store.Add(bytesEvent(key))
			}

			batches, ok := store.(batchProcessor)
			require.True(t, ok)
			assert.Equal(t, 5*one, batches.PendingBytes("c"))

			run := func(failOn int) ([]int, []string, error) {
				return runBatches(batches, tt.maxBytes, failOn)
			}

			sent := 0
			for _, size := range tt.wantBatches {
				sent += size
			}

			got, gotKeys, err := run(tt.failOn)
			assert.Equal(t, tt.wantBatches, got)
			assert.Equal(t, allKeys[:sent], gotKeys, "the oldest events go out first, in order")
			assert.Equal(t, tt.wantErr, err != nil)

			if tt.wantErr {
				again, againKeys, againErr := run(0)
				require.NoError(t, againErr)
				assert.Equal(t, allKeys[sent:], againKeys, "the retry sends the events that did not go out, in order")
				assert.Equal(
					t,
					tt.wantAgain,
					again,
					"the batch that failed and the ones after it go out, the others do not",
				)
			}

			assert.Zero(t, batches.PendingBytes("c"))
		})
	}
}

// TestEventStore_PendingBytes: the events a full store dropped do not count in the pending size.
func TestEventStore_PendingBytes(t *testing.T) {
	t.Parallel()

	one := int64(exporter.EventSize(bytesEvent(firstFlagKey)))

	tests := []struct {
		name      string
		limit     int64
		wantBytes int64
	}{
		{name: nameNoLimit, limit: 0, wantBytes: 4 * one},
		{name: "full store", limit: 2, wantBytes: 2 * one},
	}

	for _, tt := range tests {
		t.Run(tt.name, func(t *testing.T) {
			t.Parallel()

			store := sizedStore(t, tt.limit)
			for _, key := range []string{firstFlagKey, "flag-1", "flag-2", "flag-3"} {
				store.Add(bytesEvent(key))
			}

			batches, ok := store.(batchProcessor)
			require.True(t, ok)
			assert.Equal(t, tt.wantBytes, batches.PendingBytes("c"))
		})
	}
}

// formatCounter is an event that counts how many times it is formatted.
type formatCounter struct {
	exporter.FeatureEvent

	formats *atomic.Int64
}

func (f *formatCounter) FormatInJSON() ([]byte, error) {
	f.formats.Add(1)

	got, err := f.FeatureEvent.FormatInJSON()
	if err != nil {
		return got, fmt.Errorf("format in json: %w", err)
	}

	return got, nil
}

// TestNewManager_SizesAnEventOnce: with a byte limit an event is formatted once for its size, when the store takes
// it, and the size goes with it to the batches.
func TestNewManager_SizesAnEventOnce(t *testing.T) {
	t.Parallel()

	tests := []struct {
		name        string
		maxBytes    int64
		wantFormats int64
	}{
		{name: "limit", maxBytes: 100, wantFormats: 6},
		{name: nameNoLimit, maxBytes: 0, wantFormats: 0},
	}

	for _, tt := range tests {
		t.Run(tt.name, func(t *testing.T) {
			t.Parallel()

			var formats atomic.Int64

			sink := &signalExporter{exported: make(chan int, 64)}
			mgr := exporter.NewManager[*formatCounter]([]exporter.Config{{
				Exporter: sink, FlushInterval: time.Hour, MaxEventInMemory: 1000, MaxBytes: tt.maxBytes,
				Now:             nil,
				MaxQueuedEvents: 0,
				MaxFlushBackoff: 0,
				RetryMaxElapsed: 0,
			}}, 0, nil)
			mgr.Start()

			for i := range 6 {
				event := &formatCounter{formats: &formats}
				event.Kind, event.Key = kindFeature, "flag-"+string(rune('0'+i))
				mgr.AddEvent(event)
			}

			_ = mgr.Stop(context.Background())

			sink.mu.Lock()
			defer sink.mu.Unlock()

			assert.Equal(t, 6, sink.total)
			assert.Equal(t, tt.wantFormats, formats.Load())
		})
	}
}

// gatedExporter counts what it exports; while gate is not nil its Export waits for it to be
// closed (started is closed when the first Export begins), and it fails when fail is set.
type gatedExporter struct {
	gate    chan struct{}
	started chan struct{}
	events  atomic.Int64
	once    sync.Once
	fail    bool
}

func (*gatedExporter) IsBulk() bool { return true }
func (g *gatedExporter) Export(_ context.Context, events []exporter.ExportableEvent) error {
	if g.started != nil {
		g.once.Do(func() { close(g.started) })
	}

	if g.gate != nil {
		<-g.gate
	}

	if g.fail {
		return assert.AnError
	}

	g.events.Add(int64(len(events)))

	return nil
}

// a failing or blocked exporter must not make the healthy ones lose events, and the memory stays
// bounded (the events the broken exporter can not take are the ones dropped).
func Test_Manager_BrokenExporterDoesNotStarveHealthyOne(t *testing.T) {
	t.Parallel()

	tests := []struct {
		broken func() *gatedExporter
		name   string
		// wantHealthy is the number of events the healthy exporter receives, wantDropping tells that the broken
		// one loses events once its backlog is full
		wantHealthy  int64
		async        bool
		wantDropping bool
	}{
		{
			name:        "failing exporter, AddEvent",
			broken:      func() *gatedExporter { return &gatedExporter{fail: true} },
			wantHealthy: 500, wantDropping: true,
		},
		{
			name:        "failing exporter, QueueEvents",
			async:       true,
			broken:      func() *gatedExporter { return &gatedExporter{fail: true} },
			wantHealthy: 500, wantDropping: true,
		},
		{
			name: "blocked exporter, QueueEvents", async: true,
			broken: func() *gatedExporter {
				return &gatedExporter{gate: make(chan struct{}), started: make(chan struct{})}
			},
			wantHealthy: 500, wantDropping: true,
		},
	}
	for _, tt := range tests {
		t.Run(tt.name, func(t *testing.T) {
			t.Parallel()

			const (
				queueLimit = 50
				perBatch   = 5
				batches    = 100
			)

			broken, healthy := tt.broken(), &gatedExporter{}
			mgr := exporter.NewManager[*exporter.FeatureEvent]([]exporter.Config{
				{
					Exporter:         broken,
					FlushInterval:    time.Hour,
					MaxEventInMemory: perBatch,
					MaxQueuedEvents:  queueLimit,
					Now:              nil,
					MaxBytes:         0,
					MaxFlushBackoff:  0,
					RetryMaxElapsed:  0,
				},
				{
					Exporter:         healthy,
					FlushInterval:    time.Hour,
					MaxEventInMemory: perBatch,
					MaxQueuedEvents:  queueLimit,
					Now:              nil,
					MaxBytes:         0,
					MaxFlushBackoff:  0,
					RetryMaxElapsed:  0,
				},
			}, time.Hour, nil)
			asyncMgr := mgr

			released := false

			release := func() {
				if broken.gate != nil && !released {
					released = true

					close(broken.gate)
				}
			}
			defer release()

			for b := 1; b <= batches; b++ {
				if tt.async {
					asyncMgr.QueueEvents(make([]*exporter.FeatureEvent, perBatch))
					// the healthy exporter keeps up: wait for it so that the test does not
					// depend on the speed of the background flushes.
					require.Eventually(t, func() bool { return healthy.events.Load() == int64(b*perBatch) },
						10*time.Second, time.Millisecond, "batch %d", b)
				} else {
					for range perBatch {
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
			}

			release()

			_ = mgr.Stop(context.Background())

			assert.Equal(t, tt.wantHealthy, healthy.events.Load(), "the healthy exporter receives everything")

			dc := mgr
			assert.Equal(t, tt.wantDropping, dc.DroppedEvents() > 0,
				"the broken exporter loses events once its backlog is full, and they are counted")
		})
	}
}

// the flush threshold must be reachable: MaxQueuedEvents below MaxEventInMemory must not turn a
// healthy exporter into one that only exports on the timer.
func Test_Manager_QueueLimitBelowFlushThreshold(t *testing.T) {
	t.Parallel()

	tests := []struct {
		name         string
		maxMem, maxQ int64
		events       int
		wantExported int64
	}{
		{name: "limit far below the threshold", maxMem: 1000, maxQ: 10, events: 100, wantExported: 100},
		{name: "limit one below the threshold", maxMem: 10, maxQ: 9, events: 100, wantExported: 99},
		{name: "limit above the threshold", maxMem: 10, maxQ: 100, events: 100, wantExported: 100},
	}
	for _, tt := range tests {
		t.Run(tt.name, func(t *testing.T) {
			t.Parallel()

			exp := &gatedExporter{}

			mgr := exporter.NewManager[*exporter.FeatureEvent]([]exporter.Config{{
				Exporter: exp, FlushInterval: time.Hour, MaxEventInMemory: tt.maxMem, MaxQueuedEvents: tt.maxQ,
				Now:             nil,
				MaxBytes:        0,
				MaxFlushBackoff: 0,
				RetryMaxElapsed: 0,
			}}, time.Hour, nil)
			for range tt.events {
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
			// no Stop yet: nothing but the event count can have triggered the flushes.
			assert.Equal(t, tt.wantExported, exp.events.Load())

			dc := mgr
			assert.Zero(t, dc.DroppedEvents())

			_ = mgr.Stop(context.Background())
		})
	}
}

// a successful flush (held open while other events arrive) must not be taken for a failure. The test runs on the
// fake time of a synctest bubble: once the workers are idle, no time has passed, so a backoff scheduled by the
// successful flush (one second) would still be running and the third batch would not have been exported.
func Test_Manager_SuccessfulFlushDoesNotBackOff(t *testing.T) {
	t.Parallel()

	const threshold = 10

	synctest.Test(t, func(t *testing.T) {
		exp := &gatedExporter{gate: make(chan struct{}), started: make(chan struct{})}

		asyncMgr := exporter.NewManager[*exporter.FeatureEvent]([]exporter.Config{{
			Exporter: exp, FlushInterval: time.Hour, MaxEventInMemory: threshold,
			Now:             nil,
			MaxQueuedEvents: 0,
			MaxBytes:        0,
			MaxFlushBackoff: 0,
			RetryMaxElapsed: 0,
		}}, time.Hour, nil)
		// also when an assertion fails: the bubble waits for the workers
		defer func() { _ = asyncMgr.Stop(context.Background()) }()

		asyncMgr.QueueEvents(make([]*exporter.FeatureEvent, threshold))
		<-exp.started
		asyncMgr.QueueEvents(make([]*exporter.FeatureEvent, threshold)) // arrives while the first flush runs
		close(exp.gate)
		synctest.Wait()
		require.Equal(t, int64(2*threshold), exp.events.Load())
		// a third batch must be flushed by the event count, not wait for the timer (1h) or a backoff.
		asyncMgr.QueueEvents(make([]*exporter.FeatureEvent, threshold))
		synctest.Wait()
		assert.Equal(t, int64(3*threshold), exp.events.Load())
	})
}

// A handoff of one event waits for the running flush to make room, like a handoff of several events does: with the
// queue full because a flush is in flight (its events leave the queue when it ends), the event is not given up while
// the exporter is healthy. The last event of a burst is often alone in its handoff, so a limit close to the flush
// threshold lost it under a slow flush.
func Test_Manager_QueueEvents_OneEventWaitsForRoom(t *testing.T) {
	t.Parallel()

	const threshold, limit = 64, 100

	synctest.Test(t, func(t *testing.T) {
		exp := &gatedExporter{gate: make(chan struct{}), started: make(chan struct{})}

		mgr := exporter.NewManager[*exporter.FeatureEvent]([]exporter.Config{{
			Exporter: exp, FlushInterval: time.Hour, MaxEventInMemory: threshold, MaxQueuedEvents: limit,
			Now:             nil,
			MaxBytes:        0,
			MaxFlushBackoff: 0,
			RetryMaxElapsed: 0,
		}}, time.Hour, nil, exporter.WithFlushWaitBudget(time.Hour))
		defer func() { _ = mgr.Stop(context.Background()) }()

		mgr.QueueEvents(make([]*exporter.FeatureEvent, threshold))
		<-exp.started
		// the queue holds the limit: the batch in flight and the events that came after it
		mgr.QueueEvents(make([]*exporter.FeatureEvent, limit-threshold))

		var handed sync.WaitGroup

		handed.Go(func() { mgr.QueueEvents(make([]*exporter.FeatureEvent, 1)) })
		synctest.Wait()

		close(exp.gate)
		handed.Wait()

		_ = mgr.Stop(context.Background())

		assert.Zero(t, mgr.DroppedEvents(), "the event waited for the flush instead of being dropped")
		assert.EqualValues(t, limit+1, exp.events.Load(), "every event is delivered")
	})
}

// TestEventSize_OfAUsageRecord: a usage record has the size of its JSON form, like any other event.
func TestEventSize_OfAUsageRecord(t *testing.T) {
	t.Parallel()

	event := exporter.NewUsageEvent(&exporter.UsageEventParams{
		FlagSet:     usageTenant,
		Key:         "flag-a",
		Count:       5,
		LastUsed:    usageWindow(),
		WindowStart: usageWindow(),
		WindowEnd:   usageWindow().Add(time.Minute),
	})

	raw, err := event.FormatInJSON()
	require.NoError(t, err)

	assert.Equal(t, len(raw), exporter.EventSize(event))
}

// TestEventSize_OfAnEventThatCannotBeFormatted: it counts as one byte.
func TestEventSize_OfAnEventThatCannotBeFormatted(t *testing.T) {
	t.Parallel()

	event := bytesEvent("a")
	event.Value = func() {}

	_, err := event.FormatInJSON()
	require.Error(t, err)

	assert.Equal(t, 1, exporter.EventSize(event))
}
