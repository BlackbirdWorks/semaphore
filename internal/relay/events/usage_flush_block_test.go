package events_test

import (
	"context"
	"log/slog"
	"strconv"
	"sync/atomic"
	"testing"
	"testing/synctest"
	"time"

	"github.com/stretchr/testify/assert"
	"github.com/stretchr/testify/require"

	"github.com/blackbirdworks/semaphore/exporter"
	"github.com/blackbirdworks/semaphore/internal/relay/events"
)

// flushCounter is a manager that is held while its gate is closed, and records how often it was asked to flush and how
// many events it had the last time.
type flushCounter struct {
	exporter.NoDrops

	gate    atomic.Pointer[chan struct{}]
	queued  atomic.Int64
	flushed atomic.Int64
	asked   atomic.Int64
}

func (*flushCounter) AddEvent(events.Event) {}

func (m *flushCounter) QueueEvents(batch []events.Event) {
	<-*m.gate.Load()
	m.queued.Add(int64(len(batch)))
}

func (m *flushCounter) FlushSoon() {
	m.flushed.Store(m.queued.Load())
	m.asked.Add(1)
}

func (*flushCounter) Start() {}

func (*flushCounter) Stop(context.Context) error { return nil }

// hold closes the gate and returns the function that opens it.
func (m *flushCounter) hold() func() {
	gate := make(chan struct{})
	m.gate.Store(&gate)

	return func() { close(gate) }
}

// With the block policy the records that found no room wait in the waiting room of the exporter: the flush of the end
// of the window covers them too, and records that wait for room later, with no end of a window, ask for no flush.
func TestDispatcher_FlushUsage(t *testing.T) {
	t.Parallel()

	const block = "block, blockTimeout: 10s"

	tests := []struct {
		name   string
		policy string
		// records are collected before the end of the window, later after it.
		records int
		later   int
	}{
		{name: "records that fit in the hand-off", policy: "dropNewest", records: 1},
		{name: "records that wait for room", policy: block, records: 40},
		{name: "records that wait later after a window that waited", policy: block, records: 40, later: 40},
		{name: "records that wait later after a window that did not", policy: block, records: 1, later: 40},
	}

	for _, tt := range tests {
		t.Run(tt.name, func(t *testing.T) {
			t.Parallel()

			synctest.Test(t, func(t *testing.T) {
				cfg, opts := parseDoc(t, usageDoc+"  counts: {kind: file, outputDir: "+t.TempDir()+
					", eventType: usage, flushInterval: 1h, overflowPolicy: "+tt.policy+"}\n", nil)
				mgr := &flushCounter{}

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

				collect := func(count int) {
					for i := range count {
						record := new(exporter.UsageEvent)
						record.Kind, record.Key = events.EventTypeUsage, strconv.Itoa(i)
						require.True(t, disp.Collect(record))
					}

					// what does not fit waits now: the manager is held
					synctest.Wait()
				}

				open := mgr.hold()

				collect(tt.records)
				disp.FlushUsage(time.Hour)
				synctest.Wait()
				open()
				synctest.Wait()

				assert.EqualValues(t, tt.records, mgr.flushed.Load(), "records at the last flush of the window")

				asked := mgr.asked.Load()
				open = mgr.hold()

				collect(tt.later)
				open()
				synctest.Wait()

				assert.EqualValues(t, tt.records+tt.later, mgr.queued.Load(), "records that reached the exporter")
				assert.Equal(t, asked, mgr.asked.Load(), "flushes asked for with no end of a window")
			})
		})
	}
}
