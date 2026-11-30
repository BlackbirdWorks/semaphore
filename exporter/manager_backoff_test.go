package exporter_test

import (
	"context"
	"log/slog"
	"sync"
	"testing"
	"time"

	"github.com/stretchr/testify/assert"
	"github.com/stretchr/testify/require"

	"github.com/blackbirdworks/semaphore/exporter"
)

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

func (*firstFailsExporter) IsBulk() bool { return true }
func (e *firstFailsExporter) Export(_ context.Context, _ *slog.Logger, _ []exporter.ExportableEvent) error {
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
			}}, time.Hour, nil)
			asyncMgr, ok := mgr.(exporter.AsyncManager[*exporter.FeatureEvent])
			require.True(t, ok)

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
			mgr.Stop()
		})
	}
}
