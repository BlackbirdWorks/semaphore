package events_test

import (
	"context"
	"fmt"
	"log/slog"
	"sync"
	"sync/atomic"
	"testing"
	"time"

	"github.com/stretchr/testify/assert"
	"github.com/stretchr/testify/require"

	"github.com/blackbirdworks/semaphore/exporter"
	"github.com/blackbirdworks/semaphore/internal/relay/events"
)

// limitedManager is a manager whose queue holds limit events and nothing leaves it: what does not fit is dropped and
// counted, like the store of the engine manager does. A gate, when set, holds QueueEvents until it is closed.
type limitedManager struct {
	gate    chan struct{}
	limit   int
	mu      sync.Mutex
	held    int
	dropped atomic.Int64
}

// snapshotReader reads the status without pause until stop is closed and keeps the first broken invariant.
type snapshotReader struct {
	first     chan string
	done      chan struct{}
	snapshots atomic.Uint64
}

func (l *limitedManager) AddEvent(event events.Event) { l.QueueEvents([]events.Event{event}) }

func (l *limitedManager) QueueEvents(batch []events.Event) {
	if l.gate != nil {
		<-l.gate
	}

	l.mu.Lock()
	defer l.mu.Unlock()

	for range batch {
		if l.held < l.limit {
			l.held++

			continue
		}

		l.dropped.Add(1)
	}
}

func (*limitedManager) Start() {}

func (*limitedManager) Stop(context.Context) error { return nil }

func (l *limitedManager) DroppedEvents() int64 { return l.dropped.Load() }

func (*limitedManager) QueuedBytes() int64 { return 0 }

// newLimitedDispatcher returns a started dispatcher whose only exporter, "a", has a limitedManager.
func newLimitedDispatcher(tb testing.TB, mgr *limitedManager, cfg *events.DispatcherConfig) *events.Dispatcher {
	tb.Helper()

	cfg.NewManager = func(string, exporter.Config, *slog.Logger) events.EventManager { return mgr }

	disp := newDispatcher(tb, cfg)
	require.NoError(tb, disp.Start(context.Background()))

	_, err := disp.Apply(context.Background(), []events.ExporterDef{def("a", "v1")})
	require.NoError(tb, err)

	return disp
}

// snapshotViolation says which invariant of an exporter status does not hold, or "" when they all do.
func snapshotViolation(status *events.ExporterStatus, limit int) string {
	gone := status.Exported + status.Dropped.Overflow + status.Dropped.Drain + status.Dropped.BlockTimeout +
		status.Dropped.RetryExhausted

	switch {
	case status.Handed != gone+status.Queued:
		return fmt.Sprintf("handed != exported + dropped + queued: %+v", *status)
	case status.Waiting > status.Queued:
		return fmt.Sprintf("waiting is above queued: %+v", *status)
	case status.Queued-status.Waiting > uint64(max(limit, 0)):
		return fmt.Sprintf("the queue reads above its limit %d: %+v", limit, *status)
	}

	return ""
}

// TestDispatcher_StatusWaitingExplainsQueuedAboveTheLimit offers one event more than the limit of the queue to a
// manager that is held: all of them wait. Once it runs, the queue holds its limit, the event over it is dropped and
// nothing waits.
func TestDispatcher_StatusWaitingExplainsQueuedAboveTheLimit(t *testing.T) {
	t.Parallel()

	tests := []struct {
		name  string
		limit int
	}{
		{name: "limit 1", limit: 1},
		{name: "limit 100", limit: 100},
	}

	for _, tt := range tests {
		t.Run(tt.name, func(t *testing.T) {
			t.Parallel()

			offered := tt.limit + 1
			mgr := &limitedManager{gate: newGate(t), limit: tt.limit}
			disp := newLimitedDispatcher(t, mgr, &events.DispatcherConfig{HandoffSize: 2 * offered})

			for i := range offered {
				require.True(t, disp.Collect(ev(i)))
			}

			require.Eventually(t, func() bool {
				return disp.Status().Exporters[0].Handed == uint64(max(offered, 0))
			}, wait, time.Millisecond, "the events to be handed")

			status := disp.Status()
			held := statusOf(t, &status, "a")

			assert.EqualValues(t, offered, held.Queued)
			assert.EqualValues(t, offered, held.Waiting, "the manager took nothing: all of it is on its way")
			assert.Empty(t, snapshotViolation(&held, tt.limit+1), "the queue holds nothing yet")

			close(mgr.gate)

			require.Eventually(t, func() bool {
				return disp.Status().Exporters[0].Waiting == 0
			}, wait, time.Millisecond, "the manager to take everything")

			status = disp.Status()
			settled := statusOf(t, &status, "a")

			assert.EqualValues(t, offered, settled.Handed)
			assert.EqualValues(t, tt.limit, settled.Queued, "the queue holds its limit")
			assert.Zero(t, settled.Waiting)
			assert.EqualValues(t, 1, settled.Dropped.Overflow, "the event over the limit was dropped")
			assert.Empty(t, snapshotViolation(&settled, tt.limit))
		})
	}
}

// TestDispatcher_StatusIsConsistentInEverySnapshot reads the status of an exporter without pause while producers
// hand it events, and checks that every snapshot keeps the invariants: handed = exported + dropped + queued, waiting
// no more than queued, and the queue (queued minus waiting) never above its limit.
func TestDispatcher_StatusIsConsistentInEverySnapshot(t *testing.T) {
	t.Parallel()

	tests := []struct {
		name      string
		limit     int
		producers int
		perProd   int
	}{
		{name: "limit 100, 8 producers", limit: 100, producers: 8, perProd: 10_000},
		{name: "limit 1, 4 producers", limit: 1, producers: 4, perProd: 10_000},
	}

	for _, tt := range tests {
		t.Run(tt.name, func(t *testing.T) {
			t.Parallel()

			mgr := &limitedManager{limit: tt.limit}
			disp := newLimitedDispatcher(t, mgr, &events.DispatcherConfig{
				QueueSize: tt.producers * tt.perProd})

			var (
				producers sync.WaitGroup
				stop      = make(chan struct{})
			)

			reader := startSnapshotReader(disp, tt.limit, stop)

			for p := range tt.producers {
				producers.Go(func() {
					for i := range tt.perProd {
						disp.Collect(ev(p*tt.perProd + i))
					}
				})
			}

			producers.Wait()
			close(stop)
			<-reader.done

			assert.Positive(t, reader.snapshots.Load())

			select {
			case msg := <-reader.first:
				assert.Fail(t, "an inconsistent snapshot", msg)
			default:
			}
		})
	}
}

// startSnapshotReader starts the reader goroutine; done is closed when it returned.
func startSnapshotReader(disp *events.Dispatcher, limit int, stop <-chan struct{}) *snapshotReader {
	reader := &snapshotReader{first: make(chan string, 1), done: make(chan struct{})}

	go func() {
		defer close(reader.done)

		for {
			status := disp.Status()

			reader.snapshots.Add(1)

			if msg := snapshotViolation(&status.Exporters[0], limit); msg != "" {
				select {
				case reader.first <- msg:
				default:
				}
			}

			select {
			case <-stop:
				return
			default:
			}
		}
	}()

	return reader
}

// FlushSoon does nothing: the manager flushes nothing on request.
func (*limitedManager) FlushSoon() {}
