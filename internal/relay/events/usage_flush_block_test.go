package events_test

import (
	"context"
	"log/slog"
	"strconv"
	"sync/atomic"
	"testing"
	"time"

	"github.com/stretchr/testify/assert"
	"github.com/stretchr/testify/require"

	"github.com/blackbirdworks/semaphore/exporter"
	"github.com/blackbirdworks/semaphore/internal/relay/events"
)

// flushCounter is a manager that is held until its gate opens, and records how many events it had when it was last
// asked to flush.
type flushCounter struct {
	exporter.NoDrops

	gate    chan struct{}
	queued  atomic.Int64
	flushed atomic.Int64
}

func (*flushCounter) AddEvent(events.Event) {}

func (m *flushCounter) QueueEvents(batch []events.Event) {
	<-m.gate
	m.queued.Add(int64(len(batch)))
}

func (m *flushCounter) FlushSoon() { m.flushed.Store(m.queued.Load()) }

func (*flushCounter) Start() {}

func (*flushCounter) Stop(context.Context) error { return nil }

// With the block policy the records that found no room wait in the waiting room of the exporter: the flush of the end
// of the window covers them too.
func TestDispatcher_FlushUsage(t *testing.T) {
	t.Parallel()

	tests := []struct {
		name        string
		policy      string
		records     int
		wantFlushed int64
	}{
		{name: "records that fit in the hand-off", policy: "dropNewest", records: 1, wantFlushed: 1},
		{name: "records that wait for room", policy: "block, blockTimeout: 10s", records: 40, wantFlushed: 40},
	}

	for _, tt := range tests {
		t.Run(tt.name, func(t *testing.T) {
			t.Parallel()

			cfg, opts := parseDoc(t, usageDoc+"  counts: {kind: file, outputDir: "+t.TempDir()+
				", eventType: usage, flushInterval: 1h, overflowPolicy: "+tt.policy+"}\n", nil)
			mgr := &flushCounter{gate: make(chan struct{})}

			disp := events.NewDispatcher(&events.DispatcherConfig{
				Builder: events.Builder{Secrets: opts}, HandoffSize: 2, BatchSize: 4,
				NewManager: func(string, exporter.Config, *slog.Logger) events.EventManager { return mgr },
			})

			_, err := disp.Reload(context.Background(), events.SpecsFrom(cfg))
			require.NoError(t, err)
			require.NoError(t, disp.Start(context.Background()))

			t.Cleanup(func() {
				_, shutErr := disp.Shutdown(context.Background())
				assert.NoError(t, shutErr)
			})

			for i := range tt.records {
				record := new(exporter.UsageEvent)
				record.Kind, record.Key = events.EventTypeUsage, strconv.Itoa(i)
				require.True(t, disp.Collect(record))
			}

			disp.FlushUsage(time.Hour)

			// the request is served once the queue is empty: the manager is held until then
			require.Eventually(t, func() bool { return disp.Status().Queue.Length == 0 }, wait, time.Millisecond)
			close(mgr.gate)

			assert.EventuallyWithT(t, func(collect *assert.CollectT) {
				assert.Equal(collect, tt.wantFlushed, mgr.flushed.Load(), "flushes of the exporter")
			}, wait, time.Millisecond)
		})
	}
}
