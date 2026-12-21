package exporter_test

import (
	"context"
	"errors"
	"fmt"
	"sync/atomic"
	"testing"
	"testing/synctest"
	"time"

	"github.com/stretchr/testify/assert"
	"github.com/stretchr/testify/require"

	"github.com/blackbirdworks/semaphore/exporter"
	"github.com/blackbirdworks/semaphore/pkgs/logctx"
	"github.com/blackbirdworks/semaphore/testhelpers/slogutil"
)

// hangLimit is how long a hung exporter of these tests waits at most (in the time of the test): a flush that nothing
// ends fails by its assertion on the time, not by a timeout of the package.
const hangLimit = 10 * time.Minute

const (
	lateFails int64 = iota
	lateSucceedsLate
	lateSucceeds
)

// errNeverEnded is the failure of a hung exporter that its context never ended.
var errNeverEnded = errors.New("the context of the call never ended")

// blockingExporter blocks in Export until its context ends while hang is set, and counts the events it was handed
// otherwise. A send takes the time in sendTime.
type blockingExporter struct {
	hang      atomic.Bool
	delivered atomic.Int64
	calls     atomic.Int64
	sendTime  time.Duration
}

// ignoringExporter is an exporter that ends the first call only when its context ends and then reports success (a
// retry policy that drops a batch it could not send), and counts its calls.
type ignoringExporter struct{ calls atomic.Int64 }

// lateExporter answers each call by its mode: it fails when its context ends, it reports success when its context ends
// (a retry policy that drops a batch it could not send), or it succeeds at once. After its context ended it needs
// cleanup time more before it returns.
type lateExporter struct {
	mode    atomic.Int64
	cleanup time.Duration
}

func (*blockingExporter) IsBulk() bool { return true }

func (b *blockingExporter) Export(ctx context.Context, events []exporter.ExportableEvent) error {
	b.calls.Add(1)

	if b.hang.Load() {
		select {
		case <-ctx.Done():
			return fmt.Errorf("blocked until the context ended: %w", ctx.Err())
		case <-time.After(hangLimit):
			return errNeverEnded
		}
	}

	select {
	case <-ctx.Done():
		return fmt.Errorf("the send was cut: %w", ctx.Err())
	case <-time.After(b.sendTime):
	}

	b.delivered.Add(int64(len(events)))

	return nil
}

// TestDataExporter_FlushQueue_Deadline: a flush whose exporter hangs ends when the flush interval has passed, in
// the time of the clock of the test; the events stay queued, the next flush delivers them once, and the log follows
// the state: one WARN when flushes start to time out, one INFO when one ends clean.
func TestDataExporter_FlushQueue_Deadline(t *testing.T) {
	t.Parallel()

	const interval = 90 * time.Second

	synctest.Test(t, func(t *testing.T) {
		exp := &blockingExporter{}
		store := exporter.NewEventStore[*exporter.FeatureEvent](time.Hour)
		store.AddConsumer("c")

		defer store.Stop()

		logger, logs := slogutil.NewObserver(-8)
		consumer := exporter.NewDataExporter[*exporter.FeatureEvent](
			exporter.Config{
				Exporter: exp, FlushInterval: interval, Now: nil, MaxEventInMemory: 0, MaxQueuedEvents: 0, MaxBytes: 0,
				MaxFlushBackoff: 0,
				RetryMaxElapsed: 0,
			}, "c", store, logger)

		for range 5 {
			store.Add(probeEvent())
		}

		exp.hang.Store(true)

		for round := range 2 {
			began := time.Now()
			err := consumer.FlushQueue(t.Context())

			require.ErrorIs(t, err, context.DeadlineExceeded, "flush %d", round)
			assert.Equal(t, interval, time.Since(began), "the flush ends at its deadline, not before and not after")

			pending, countErr := store.GetPendingEventCount("c")
			require.NoError(t, countErr)
			assert.EqualValues(t, 5, pending, "the events stay queued")
		}

		assert.Equal(t, 1, logs.FilterMessageSnippet("flush attempts of the exporter time out").Len(),
			"one WARN for the run of timeouts")

		exp.hang.Store(false)

		require.NoError(t, consumer.FlushQueue(t.Context()))
		assert.EqualValues(t, 5, exp.delivered.Load(), "delivered once")

		pending, err := store.GetPendingEventCount("c")
		require.NoError(t, err)
		assert.Zero(t, pending)

		assert.Equal(t, 1, logs.FilterMessageSnippet("within their deadline again").Len(), "one INFO on recovery")
		assert.Equal(t, 1, logs.FilterMessageSnippet("flush attempts of the exporter time out").Len())
	})
}

// TestDataExporter_FlushQueue_CallerContext: a flush that the caller's context ends is no timeout: nothing is logged
// about deadlines.
func TestDataExporter_FlushQueue_CallerContext(t *testing.T) {
	t.Parallel()

	synctest.Test(t, func(t *testing.T) {
		exp := &blockingExporter{}
		store := exporter.NewEventStore[*exporter.FeatureEvent](time.Hour)
		store.AddConsumer("c")

		defer store.Stop()

		logger, logs := slogutil.NewObserver(-8)
		consumer := exporter.NewDataExporter[*exporter.FeatureEvent](
			exporter.Config{
				Exporter: exp, FlushInterval: time.Hour, Now: nil, MaxEventInMemory: 0, MaxQueuedEvents: 0, MaxBytes: 0,
				MaxFlushBackoff: 0,
				RetryMaxElapsed: 0,
			}, "c", store, logger)

		store.Add(probeEvent())
		exp.hang.Store(true)

		ctx, cancel := context.WithTimeout(logctx.With(t.Context(), logger), time.Second)
		defer cancel()

		err := consumer.FlushQueue(ctx)
		require.Error(t, err)

		assert.Zero(t, logs.FilterMessageSnippet("time out").Len())
	})
}

// TestDataExporter_FlushQueue_SlowSend: a send that needs longer than a short flush interval is not cut: the deadline
// of a flush is never shorter than 30 seconds, so a healthy slow endpoint delivers.
func TestDataExporter_FlushQueue_SlowSend(t *testing.T) {
	t.Parallel()

	synctest.Test(t, func(t *testing.T) {
		exp := &blockingExporter{sendTime: 5 * time.Second}
		store := exporter.NewEventStore[*exporter.FeatureEvent](time.Hour)
		store.AddConsumer("c")

		defer store.Stop()

		logger, logs := slogutil.NewObserver(-8)
		consumer := exporter.NewDataExporter[*exporter.FeatureEvent](
			exporter.Config{
				Exporter: exp, FlushInterval: time.Second, Now: nil, MaxEventInMemory: 0, MaxQueuedEvents: 0,
				MaxBytes: 0, MaxFlushBackoff: 0, RetryMaxElapsed: 0,
			}, "c", store, logger)

		for range 5 {
			store.Add(probeEvent())
		}

		began := time.Now()

		require.NoError(t, consumer.FlushQueue(t.Context()))
		assert.Equal(t, 5*time.Second, time.Since(began), "the send took its time")
		assert.EqualValues(t, 5, exp.delivered.Load(), "delivered by the first flush")
		assert.Zero(t, logs.FilterMessageSnippet("time out").Len())
	})
}

// TestDataExporter_FlushQueue_DeadlineRule: a flush that hangs ends at the largest of the flush interval, 30 seconds
// and the retry budget, in the time of the test, and the events stay queued.
func TestDataExporter_FlushQueue_DeadlineRule(t *testing.T) {
	t.Parallel()

	require.Equal(t, 30*time.Second, exporter.MinFlushDeadline)

	tests := []struct {
		name       string
		interval   time.Duration
		maxElapsed time.Duration
		want       time.Duration
	}{
		{
			name:       "the interval is the largest",
			interval:   90 * time.Second,
			maxElapsed: 45 * time.Second,
			want:       90 * time.Second,
		},
		{
			name:       "the floor is the largest",
			interval:   10 * time.Second,
			maxElapsed: 20 * time.Second,
			want:       30 * time.Second,
		},
		{
			name:       "the retry budget is the largest",
			interval:   10 * time.Second,
			maxElapsed: 45 * time.Second,
			want:       45 * time.Second,
		},
		{name: "no retry budget", interval: time.Second, maxElapsed: 0, want: 30 * time.Second},
	}

	for _, tt := range tests {
		t.Run(tt.name, func(t *testing.T) {
			t.Parallel()

			synctest.Test(t, func(t *testing.T) {
				exp := &blockingExporter{}
				store := exporter.NewEventStore[*exporter.FeatureEvent](time.Hour)
				store.AddConsumer("c")

				defer store.Stop()

				cfg := exporter.Config{
					Exporter: exp, FlushInterval: tt.interval, Now: nil, MaxEventInMemory: 0, MaxQueuedEvents: 0,
					MaxBytes: 0, MaxFlushBackoff: 0, RetryMaxElapsed: tt.maxElapsed,
				}
				assert.Equal(t, tt.want, cfg.FlushDeadline())

				logger, _ := slogutil.NewObserver(-8)
				consumer := exporter.NewDataExporter[*exporter.FeatureEvent](cfg, "c", store, logger)

				store.Add(probeEvent())
				exp.hang.Store(true)

				began := time.Now()
				err := consumer.FlushQueue(t.Context())

				require.ErrorIs(t, err, context.DeadlineExceeded)
				assert.Equal(t, tt.want, time.Since(began), "the flush ends at its deadline")

				pending, countErr := store.GetPendingEventCount("c")
				require.NoError(t, countErr)
				assert.EqualValues(t, 1, pending, "the event stays queued")
			})
		})
	}
}

func (*ignoringExporter) IsBulk() bool { return true }

func (g *ignoringExporter) Export(ctx context.Context, _ []exporter.ExportableEvent) error {
	if g.calls.Add(1) == 1 {
		<-ctx.Done()
	}

	return nil
}

// TestDataExporter_FlushQueue_NoDispatchAfterDeadline: once the deadline of a flush has passed, no further batch of
// that flush is handed to the exporter, even when the exporter answers success for the one that timed out; the batches
// not yet sent stay queued.
func TestDataExporter_FlushQueue_NoDispatchAfterDeadline(t *testing.T) {
	t.Parallel()

	synctest.Test(t, func(t *testing.T) {
		exp := &ignoringExporter{}
		store := exporter.NewEventStore[*exporter.FeatureEvent](time.Hour)
		store.AddConsumer("c")

		defer store.Stop()

		logger, _ := slogutil.NewObserver(-8)
		sized, ok := store.(interface {
			SetSizer(func(*exporter.FeatureEvent) int)
		})
		require.True(t, ok)
		sized.SetSizer(func(*exporter.FeatureEvent) int { return 1 })

		consumer := exporter.NewDataExporter[*exporter.FeatureEvent](
			exporter.Config{
				Exporter: exp, FlushInterval: time.Minute, Now: nil, MaxEventInMemory: 0, MaxQueuedEvents: 0,
				MaxBytes: 1, MaxFlushBackoff: 0, RetryMaxElapsed: 0,
			}, "c", store, logger)

		for range 3 {
			store.Add(bytesEvent(firstFlagKey))
		}

		require.Error(t, consumer.FlushQueue(t.Context()))
		assert.EqualValues(t, 1, exp.calls.Load(), "nothing is sent after the deadline")

		pending, err := store.GetPendingEventCount("c")
		require.NoError(t, err)
		assert.EqualValues(t, 2, pending, "the batches after the one that timed out stay queued")
	})
}

func (*lateExporter) IsBulk() bool { return true }

func (l *lateExporter) Export(ctx context.Context, _ []exporter.ExportableEvent) error {
	mode := l.mode.Load()
	if mode == lateSucceeds {
		return nil
	}

	<-ctx.Done()
	//idioms:allow nosleep: fake exporter cleanup delay runs inside synctest bubbles
	time.Sleep(l.cleanup)

	if mode == lateSucceedsLate {
		return nil
	}

	return fmt.Errorf("cut: %w", ctx.Err())
}

func newLateConsumer(t *testing.T, exp *lateExporter) (
	*exporter.DataExporter[*exporter.FeatureEvent], exporter.EventStore[*exporter.FeatureEvent], *slogutil.ObservedLogs,
) {
	t.Helper()

	store := exporter.NewEventStore[*exporter.FeatureEvent](time.Hour)
	store.AddConsumer("c")

	logger, logs := slogutil.NewObserver(-8)
	consumer := exporter.NewDataExporter[*exporter.FeatureEvent](
		exporter.Config{
			Exporter: exp, FlushInterval: time.Second, Now: nil, MaxEventInMemory: 0, MaxQueuedEvents: 0, MaxBytes: 0,
			MaxFlushBackoff: 0, RetryMaxElapsed: 0,
		}, "c", store, logger)

	return consumer, store, logs
}

// TestDataExporter_FlushQueue_DeadlineBeforeCallerDeadline: the flush deadline passes first and the exporter needs
// time to clean up, so the context of the caller ends before the call returns. The flush still timed out: the error
// says so and the WARN is logged; a caller deadline alone is no timeout.
func TestDataExporter_FlushQueue_DeadlineBeforeCallerDeadline(t *testing.T) {
	t.Parallel()

	tests := []struct {
		wantErr  error
		name     string
		caller   time.Duration
		wantWarn int
	}{
		{
			name: "the flush deadline is first", caller: exporter.MinFlushDeadline + time.Second, wantWarn: 1,
			wantErr: context.DeadlineExceeded,
		},
		{
			name: "the caller deadline is first", caller: exporter.MinFlushDeadline - time.Second, wantWarn: 0,
			wantErr: context.DeadlineExceeded,
		},
	}

	for _, tt := range tests {
		t.Run(tt.name, func(t *testing.T) {
			t.Parallel()

			synctest.Test(t, func(t *testing.T) {
				consumer, store, logs := newLateConsumer(t, &lateExporter{cleanup: 2 * time.Second})
				defer store.Stop()

				store.Add(probeEvent())

				ctx, cancel := context.WithTimeout(t.Context(), tt.caller)
				defer cancel()

				err := consumer.FlushQueue(ctx)

				require.ErrorIs(t, err, tt.wantErr)
				assert.Equal(t, tt.wantWarn, logs.FilterMessageSnippet("flush attempts of the exporter time out").Len())
			})
		})
	}
}

// TestDataExporter_FlushQueue_NoRecoveryAfterDeadline: a flush that reached its deadline is no recovery, also when the
// exporter reports success for the batch that was cut; the next flush within its deadline is.
func TestDataExporter_FlushQueue_NoRecoveryAfterDeadline(t *testing.T) {
	t.Parallel()

	synctest.Test(t, func(t *testing.T) {
		exp := &lateExporter{cleanup: 0}
		consumer, store, logs := newLateConsumer(t, exp)

		defer store.Stop()

		store.Add(probeEvent())
		require.ErrorIs(t, consumer.FlushQueue(t.Context()), context.DeadlineExceeded)
		assert.Equal(t, 1, logs.FilterMessageSnippet("flush attempts of the exporter time out").Len())

		exp.mode.Store(lateSucceedsLate)
		require.NoError(t, consumer.FlushQueue(t.Context()), "the batch was consumed")
		assert.Zero(t, logs.FilterMessageSnippet("within their deadline again").Len(), "too slow: no recovery")

		exp.mode.Store(lateSucceeds)
		store.Add(probeEvent())
		require.NoError(t, consumer.FlushQueue(t.Context()))
		assert.Equal(t, 1, logs.FilterMessageSnippet("within their deadline again").Len(), "one INFO on recovery")
	})
}
