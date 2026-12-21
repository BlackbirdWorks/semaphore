package exporter_test

import (
	"context"
	"fmt"
	"sync"
	"sync/atomic"
	"testing"
	"testing/synctest"
	"time"

	"github.com/stretchr/testify/assert"
	"github.com/stretchr/testify/require"

	"github.com/blackbirdworks/semaphore/exporter"
	"github.com/blackbirdworks/semaphore/testhelpers"
)

const stopDeadline = 3 * time.Second

// hungExporter is an exporter whose Export does not return until the context ends (honour) or the test releases it
// (the exporter ignores its context, like a client without a deadline).
type hungExporter struct {
	started   chan struct{}
	release   chan struct{}
	exported  atomic.Int64
	cancelled atomic.Bool
	calls     atomic.Int64
	honour    bool
	hang      bool
	once      sync.Once
}

// stopCase is one row of TestManager_Stop.
type stopCase struct {
	name string
	// events is the number of events queued; the threshold of the exporter is 5, so 10 start a background flush
	// and 4 wait for the periodic one
	events       int
	wantPending  int64
	wantExported int64
	wantTook     time.Duration
	// honour and hang describe the exporter, built inside the bubble: its channels belong to it
	honour bool
	hang   bool
	// start starts the manager; periodic makes its ticker fire every second
	start        bool
	periodic     bool
	endedContext bool
	wantCancel   bool
	wantErr      bool
}

func newHungExporter(honour, hang bool) *hungExporter {
	return &hungExporter{started: make(chan struct{}), release: make(chan struct{}), honour: honour, hang: hang}
}

func (*hungExporter) IsBulk() bool { return true }

func (h *hungExporter) Export(ctx context.Context, events []exporter.ExportableEvent) error {
	h.calls.Add(1)
	h.once.Do(func() { close(h.started) })

	if h.hang {
		if h.honour {
			select {
			case <-ctx.Done():
				h.cancelled.Store(true)

				return fmt.Errorf("context: %w", context.Cause(ctx))
			case <-h.release:
			}
		} else {
			<-h.release
		}
	}

	h.exported.Add(int64(len(events)))

	return nil
}

func TestManager_Stop(t *testing.T) {
	t.Parallel()

	for _, tt := range stopCases() {
		t.Run(tt.name, func(t *testing.T) {
			t.Parallel()

			synctest.Test(t, func(t *testing.T) { runStopCase(t, &tt) })
		})
	}
}

func stopCases() []stopCase {
	return []stopCase{
		{
			name:   "a hung exporter that honours its context is cancelled at the deadline",
			honour: true, hang: true, events: 10, start: true,
			wantErr: true, wantPending: 10, wantCancel: true, wantTook: stopDeadline,
		},
		{
			name:   "a hung exporter that ignores its context is abandoned at the deadline",
			honour: false, hang: true, events: 10, start: true,
			wantErr: true, wantPending: 10, wantTook: stopDeadline, wantExported: 10,
		},
		{
			name:   "a periodic flush that hangs ends at the deadline",
			honour: true, hang: true, events: 4, start: true, periodic: true,
			wantErr: true, wantPending: 4, wantCancel: true, wantTook: stopDeadline,
		},
		{
			name:   "a healthy exporter has flushed what was queued, with no Start",
			honour: true, hang: false, events: 10, wantExported: 10,
		},
		{
			name:   "a context that ended sends nothing",
			honour: true, hang: false, events: 4, endedContext: true,
			wantErr: true, wantPending: 4,
		},
	}
}

// runStopCase builds the manager of the row inside the bubble, stops it and checks the outcome.
func runStopCase(t *testing.T, tt *stopCase) {
	t.Helper()

	exp := newHungExporter(tt.honour, tt.hang)

	cfg := exporter.Config{
		Exporter:         exp,
		MaxEventInMemory: 5,
		FlushInterval:    time.Hour,
		Now:              nil,
		MaxQueuedEvents:  0,
		MaxBytes:         0,
		MaxFlushBackoff:  0,
		RetryMaxElapsed:  0,
	}
	if tt.periodic {
		cfg.FlushInterval = time.Second
	}

	mgr := exporter.NewManager[*exporter.FeatureEvent]([]exporter.Config{cfg}, time.Hour, nil)

	if tt.start {
		mgr.Start()
	}

	events := make([]*exporter.FeatureEvent, tt.events)
	for i := range events {
		events[i] = &exporter.FeatureEvent{
			Key:          "k",
			Kind:         "",
			ContextKind:  "",
			UserKey:      "",
			CreationDate: 0,
			Variation:    "",
			Value:        nil,
			Default:      false,
			Version:      "",
			Source:       "",
			Metadata:     nil,
		}
	}

	mgr.QueueEvents(events)

	if tt.start {
		// the first Export is running (hung): on the fake clock the ticker has fired
		<-exp.started
	}

	stopCtx, cancel := context.WithTimeout(t.Context(), stopDeadline)
	defer cancel()

	if tt.endedContext {
		cancel()
	}

	began := time.Now()
	err := mgr.Stop(stopCtx)
	took := time.Since(began)

	assertStopError(t, tt, err, stopCtx.Err())
	assert.Equal(t, tt.wantTook, took, "Stop returns at the deadline, not before and not after")

	// an exporter that ignores its context ends when the test lets it (its late call still succeeds):
	// nothing is left behind
	if !tt.honour {
		close(exp.release)
	}

	synctest.Wait()

	assert.Equal(t, tt.wantCancel, exp.cancelled.Load(), "the Export call was cancelled")
	assert.Equal(t, tt.wantExported, exp.exported.Load(), "events exported")
	assert.Zero(t, mgr.DroppedEvents(), "the events that Stop abandoned are not drops")

	// a second Stop, with room, finds nothing running; after an abort it sends nothing more
	calls := exp.calls.Load()

	second, endSecond := context.WithTimeout(t.Context(), stopDeadline)
	defer endSecond()

	testhelpers.LogError(t, mgr.Stop(second))

	if tt.wantErr {
		assert.Equal(t, calls, exp.calls.Load(), "an abandoned manager calls no exporter again")
	}
}

// assertStopError checks the error of the first Stop against the row; ctxErr is the error of its context.
func assertStopError(t *testing.T, tt *stopCase, err, ctxErr error) {
	t.Helper()

	if !tt.wantErr {
		require.NoError(t, err)

		return
	}

	var stopErr *exporter.StopError

	require.ErrorAs(t, err, &stopErr)
	assert.Equal(t, tt.wantPending, stopErr.Pending, "the error counts what was not sent")
	require.ErrorIs(t, err, ctxErr)
}

// A double Stop and a Stop before Start return nil and call the exporter once.
func TestManager_StopTwice(t *testing.T) {
	t.Parallel()

	synctest.Test(t, func(t *testing.T) {
		exp := newHungExporter(true, false)
		mgr := exporter.NewManager[*exporter.FeatureEvent](
			[]exporter.Config{{
				Exporter:         exp,
				FlushInterval:    time.Hour,
				Now:              nil,
				MaxEventInMemory: 0,
				MaxQueuedEvents:  0,
				MaxBytes:         0,
				MaxFlushBackoff:  0,
				RetryMaxElapsed:  0,
			}}, time.Hour, nil)

		mgr.AddEvent(&exporter.FeatureEvent{
			Key:          "k",
			Kind:         "",
			ContextKind:  "",
			UserKey:      "",
			CreationDate: 0,
			Variation:    "",
			Value:        nil,
			Default:      false,
			Version:      "",
			Source:       "",
			Metadata:     nil,
		})

		require.NoError(t, mgr.Stop(t.Context()))
		require.NoError(t, mgr.Stop(t.Context()))

		// Start after Stop starts nothing that outlives the bubble
		mgr.Start()

		require.NoError(t, mgr.Stop(t.Context()))
		assert.Equal(t, int64(1), exp.calls.Load(), "the exporter was called once")
		assert.Equal(t, int64(1), exp.exported.Load())
	})
}

// The error of a stop that did not finish says how many events were left, never which.
func TestStopError(t *testing.T) {
	t.Parallel()

	err := &exporter.StopError{Pending: 7, Err: assert.AnError}

	require.EqualError(t, err, "exporter stop abandoned 7 pending event(s): "+assert.AnError.Error())
	require.ErrorIs(t, err, assert.AnError)
}

// A flush that an evaluation started itself (AddEvent) and that hangs in the exporter does not hold Stop past its
// deadline, whether the exporter honours its context or not: Stop gives up waiting for the consumer, aborts the
// flush, and a later Stop with room joins what the first left once the exporter lets go. The wait for the consumer is
// a mutex, which a synctest bubble does not count as idle, so the deadline here is a real one; nothing asserts how
// long it took.
func TestManager_Stop_WithAHungSynchronousFlush(t *testing.T) {
	t.Parallel()

	const deadline = 50 * time.Millisecond

	tests := []struct {
		name   string
		honour bool
	}{
		{name: "an exporter that honours its context", honour: true},
		{name: "an exporter that ignores its context"},
	}

	for _, tt := range tests {
		t.Run(tt.name, func(t *testing.T) {
			t.Parallel()

			exp := newHungExporter(tt.honour, true)
			mgr := exporter.NewManager[*exporter.FeatureEvent](
				[]exporter.Config{{
					Exporter:         exp,
					MaxEventInMemory: 5,
					FlushInterval:    time.Hour,
					Now:              nil,
					MaxQueuedEvents:  0,
					MaxBytes:         0,
					MaxFlushBackoff:  0,
					RetryMaxElapsed:  0,
				}}, time.Hour, nil)

			var evaluations sync.WaitGroup

			// the fifth event reaches the threshold: the evaluation flushes by itself, and hangs
			evaluations.Go(func() {
				for range 5 {
					mgr.AddEvent(&exporter.FeatureEvent{
						Key:          "k",
						Kind:         "",
						ContextKind:  "",
						UserKey:      "",
						CreationDate: 0,
						Variation:    "",
						Value:        nil,
						Default:      false,
						Version:      "",
						Source:       "",
						Metadata:     nil,
					})
				}
			})

			<-exp.started

			ctx, cancel := context.WithTimeout(t.Context(), deadline)
			defer cancel()

			err := mgr.Stop(ctx)

			var stopErr *exporter.StopError

			require.ErrorAs(t, err, &stopErr)
			require.ErrorIs(t, err, context.DeadlineExceeded)

			if !tt.honour {
				close(exp.release)
			}

			evaluations.Wait()

			assert.Equal(t, tt.honour, exp.cancelled.Load(), "the hung call was cancelled when the exporter honours it")

			// everything the first Stop left has ended: a Stop with room returns (it flushes nothing, the flushes were
			// aborted for good, so it says so) instead of waiting for a goroutine that is still running
			require.Error(t, mgr.Stop(t.Context()))
		})
	}
}
