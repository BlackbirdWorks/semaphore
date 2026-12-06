package mongoexporter_test

import (
	"context"
	"sync/atomic"
	"testing"
	"time"

	"github.com/stretchr/testify/assert"
	"github.com/stretchr/testify/require"

	"github.com/blackbirdworks/semaphore/exporter"
	"github.com/blackbirdworks/semaphore/exporter/mongoexporter"
	"github.com/blackbirdworks/semaphore/sdk/v1/usage/store"
)

const setupWait = 30 * time.Second

// panicValue must never reach an error.
const panicValue = "secret-uri-in-a-panic"

// closing is a [mongoexporter.Database] that counts its closes and can hold the first one until released.
type closing struct {
	*stub

	release chan struct{}
	closed  chan struct{}
	closes  atomic.Int32
}

func newClosing() *closing {
	return &closing{stub: &stub{}, release: make(chan struct{}), closed: make(chan struct{}, 8)}
}

func (c *closing) Close() {
	c.closes.Add(1)

	c.closed <- struct{}{}

	<-c.release
}

func oneEvent() []exporter.ExportableEvent {
	return []exporter.ExportableEvent{usageEvent("a", "f", 1, now().Add(-time.Second))}
}

func waitFor(t *testing.T, signal <-chan struct{}, what string) {
	t.Helper()

	ctx, cancel := context.WithTimeout(t.Context(), setupWait)
	defer cancel()

	select {
	case <-signal:
	case <-ctx.Done():
		require.NoError(t, ctx.Err(), what)
	}
}

// The client is made in a goroutine: a setup that blocks fails the flush at its bound with the error of the context,
// the client that arrives late is closed exactly once and not stored, and the next flush makes its own.
func TestExporter_Export_SetupBlocks(t *testing.T) {
	t.Parallel()

	entered := make(chan struct{}, 4)
	unblock := make(chan struct{})
	late := newClosing()
	live := &stub{}

	var dials atomic.Int32

	exp := &mongoexporter.Exporter{
		Dial: func() (mongoexporter.Database, error) {
			if dials.Add(1) == 1 {
				entered <- struct{}{}

				<-unblock

				return late, nil
			}

			return live, nil
		},
		Now: newClock(now()).Now, KeyPrefix: "p", Timeout: 50 * time.Millisecond,
		HourlyRetention: time.Hour, DailyRetention: 2 * time.Hour, LastUsedRetention: 3 * time.Hour,
	}

	err := exp.Export(t.Context(), oneEvent())
	require.ErrorIs(t, err, context.DeadlineExceeded, "the flush ends at its bound, before the setup does")
	waitFor(t, entered, "the setup did not start")

	// Close does not wait for the setup that is in flight
	require.NoError(t, exp.Close())

	close(unblock)
	close(late.release)
	waitFor(t, late.closed, "the late client was not closed")

	assert.Empty(t, late.seen(kindBulk), "the late client is never used")

	// a new exporter state: the next flush after the bound makes its own client
	exp2 := &mongoexporter.Exporter{
		Dial: func() (mongoexporter.Database, error) { return live, nil },
		Now:  newClock(now()).Now, KeyPrefix: "p", HourlyRetention: time.Hour, DailyRetention: 2 * time.Hour,
		LastUsedRetention: 3 * time.Hour,
	}
	require.NoError(t, exp2.Export(t.Context(), oneEvent()))
	assert.NotEmpty(t, live.seen(kindBulk))
	assert.EqualValues(t, 1, late.closes.Load(), "the late client is closed exactly once")
}

// After a flush that gave up on its setup, the next flush of the same exporter retries the setup.
func TestExporter_Export_SetupRetriesAfterBound(t *testing.T) {
	t.Parallel()

	entered := make(chan struct{}, 4)
	unblock := make(chan struct{})
	late := newClosing()
	live := &stub{}

	var dials atomic.Int32

	exp := &mongoexporter.Exporter{
		Dial: func() (mongoexporter.Database, error) {
			if dials.Add(1) == 1 {
				entered <- struct{}{}

				<-unblock

				return late, nil
			}

			return live, nil
		},
		Now: newClock(now()).Now, KeyPrefix: "p", Timeout: 50 * time.Millisecond,
		HourlyRetention: time.Hour, DailyRetention: 2 * time.Hour, LastUsedRetention: 3 * time.Hour,
	}

	require.ErrorIs(t, exp.Export(t.Context(), oneEvent()), context.DeadlineExceeded)
	waitFor(t, entered, "the setup did not start")

	exp.Timeout = setupWait
	require.NoError(t, exp.Export(t.Context(), oneEvent()), "the next flush made a client of its own")
	assert.EqualValues(t, 2, dials.Load())
	assert.NotEmpty(t, live.seen(kindBulk))

	close(unblock)
	close(late.release)
	waitFor(t, late.closed, "the late client was not closed")
	require.NoError(t, exp.Close())
	assert.EqualValues(t, 1, late.closes.Load())
}

// A panic of the setup is the error of that flush, with no value in it, and the next flush retries.
func TestExporter_Export_SetupPanics(t *testing.T) {
	t.Parallel()

	live := &stub{}

	var dials atomic.Int32

	exp := &mongoexporter.Exporter{
		Dial: func() (mongoexporter.Database, error) {
			if dials.Add(1) == 1 {
				panic(panicValue)
			}

			return live, nil
		},
		Now: newClock(now()).Now, KeyPrefix: "p", HourlyRetention: time.Hour, DailyRetention: 2 * time.Hour,
		LastUsedRetention: 3 * time.Hour,
	}

	err := exp.Export(t.Context(), oneEvent())
	require.ErrorIs(t, err, store.ErrUnavailable)
	assert.NotContains(t, err.Error(), panicValue)

	require.NoError(t, exp.Export(t.Context(), oneEvent()))
}

// Close waits for the disconnect of the client at most its bound: a disconnect that does not return does not hold it.
func TestExporter_Close_Bounded(t *testing.T) {
	t.Parallel()

	held := newClosing()

	t.Cleanup(func() { close(held.release) })

	exp := &mongoexporter.Exporter{
		Dial: func() (mongoexporter.Database, error) { return held, nil },
		Now:  newClock(now()).Now, KeyPrefix: "p", CloseTimeout: 20 * time.Millisecond,
		HourlyRetention: time.Hour, DailyRetention: 2 * time.Hour, LastUsedRetention: 3 * time.Hour,
	}
	require.NoError(t, exp.Export(t.Context(), oneEvent()))

	done := make(chan error, 1)

	go func() { done <- exp.Close() }()

	ctx, cancel := context.WithTimeout(t.Context(), setupWait)
	defer cancel()

	select {
	case err := <-done:
		require.ErrorIs(t, err, mongoexporter.ErrCloseTimeout)
	case <-ctx.Done():
		require.NoError(t, ctx.Err(), "Close did not return")
	}

	assert.EqualValues(t, 1, held.closes.Load())
	require.ErrorIs(t, exp.Export(t.Context(), oneEvent()), mongoexporter.ErrClosed)
}

// A bulk that the database reports as unacknowledged fails the flush.
func TestExporter_Export_Unacknowledged(t *testing.T) {
	t.Parallel()

	s := &stub{bulkErrs: []error{mongoexporter.ErrUnacknowledged}}
	exp := newExporter(s, new(atomic.Int32), newClock(now()))

	err := exp.Export(t.Context(), oneEvent())
	require.ErrorIs(t, err, mongoexporter.ErrUnacknowledged)
	require.ErrorIs(t, err, mongoexporter.ErrWrite)
	assert.NotErrorIs(t, err, store.ErrUnavailable)
}
