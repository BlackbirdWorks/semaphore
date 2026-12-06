package mongoexporter_test

import (
	"context"
	"errors"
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
// errSetupHost quotes a host, as a driver error can.
var errSetupHost = errors.New("host db.secret.example refused")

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

// blockingExporter is an exporter whose first Dial signals entered, waits for unblock and returns first; the later
// dials return second. dials counts the calls.
func blockingExporter(
	first, second mongoexporter.Database, unblock <-chan struct{},
) (*mongoexporter.Exporter, chan struct{}, *atomic.Int32) {
	entered := make(chan struct{}, 8)
	dials := new(atomic.Int32)

	return &mongoexporter.Exporter{
		Dial: func() (mongoexporter.Database, error) {
			if dials.Add(1) == 1 {
				entered <- struct{}{}

				<-unblock

				return first, nil
			}

			return second, nil
		},
		Now: newClock(now()).Now, KeyPrefix: "p", Timeout: 20 * time.Millisecond,
		HourlyRetention: time.Hour, DailyRetention: 2 * time.Hour, LastUsedRetention: 3 * time.Hour,
	}, entered, dials
}

// The client is made in a goroutine, at most one at a time: many flushes that give up on a setup that blocks start no
// other, and the client that arrives after all of them is kept: the next flush uses it without a new dial.
func TestExporter_Export_SetupBlocks(t *testing.T) {
	t.Parallel()

	unblock := make(chan struct{})
	late := newClosing()

	close(late.release)

	exp, entered, dials := blockingExporter(late, &stub{}, unblock)

	for range 20 {
		require.ErrorIs(t, exp.Export(t.Context(), oneEvent()), context.DeadlineExceeded,
			"the flush ends at its bound, before the setup does")
	}

	waitFor(t, entered, "the setup did not start")
	assert.EqualValues(t, 1, dials.Load(), "one setup in flight for all the flushes that gave up")

	close(unblock)

	exp.Timeout = setupWait
	require.NoError(t, exp.Export(t.Context(), oneEvent()))
	assert.EqualValues(t, 1, dials.Load(), "the late client is kept, no new dial")
	assert.NotEmpty(t, late.seen(kindBulk))
	assert.Zero(t, late.closes.Load(), "the client is not closed while the exporter is open")

	require.NoError(t, exp.Close())
	assert.EqualValues(t, 1, late.closes.Load())
}

// A flush that waits on a setup that another flush started and gave up gets the client that arrives in time for it.
func TestExporter_Export_SetupWaiterGetsClient(t *testing.T) {
	t.Parallel()

	unblock := make(chan struct{})
	late := newClosing()

	close(late.release)

	exp, entered, dials := blockingExporter(late, &stub{}, unblock)
	exp.Timeout = setupWait

	short, cancel := context.WithTimeout(t.Context(), 20*time.Millisecond)
	defer cancel()

	errs := make(chan error, 1)

	go func() { errs <- exp.Export(short, oneEvent()) }()

	waitFor(t, entered, "the setup did not start")

	// the second flush has a longer bound and joins the setup of the first
	long := make(chan error, 1)

	go func() { long <- exp.Export(t.Context(), oneEvent()) }()

	ctx, stop := context.WithTimeout(t.Context(), setupWait)
	defer stop()

	select {
	case err := <-errs:
		require.ErrorIs(t, err, context.DeadlineExceeded)
	case <-ctx.Done():
		require.NoError(t, ctx.Err(), "the short flush did not end")
	}

	close(unblock)

	select {
	case err := <-long:
		require.NoError(t, err, "the waiter got the client that arrived in time")
	case <-ctx.Done():
		require.NoError(t, ctx.Err(), "the long flush did not end")
	}

	assert.EqualValues(t, 1, dials.Load())
	assert.Zero(t, late.closes.Load(), "the client that arrived in time is not closed")
	assert.NotEmpty(t, late.seen(kindBulk))
	require.NoError(t, exp.Close())
}

// A client that arrives after Close is closed exactly once and never used; the flush that raced Close gets
// [mongoexporter.ErrClosed].
func TestExporter_Export_SetupCloseDuringSetup(t *testing.T) {
	t.Parallel()

	unblock := make(chan struct{})
	late := newClosing()

	exp, entered, dials := blockingExporter(late, &stub{}, unblock)
	exp.Timeout = setupWait

	errs := make(chan error, 1)

	go func() { errs <- exp.Export(t.Context(), oneEvent()) }()

	waitFor(t, entered, "the setup did not start")

	// Close does not wait for the setup that is in flight
	require.NoError(t, exp.Close())
	require.NoError(t, exp.Close())

	close(unblock)

	ctx, stop := context.WithTimeout(t.Context(), setupWait)
	defer stop()

	select {
	case err := <-errs:
		require.ErrorIs(t, err, mongoexporter.ErrClosed)
		require.NotErrorIs(t, err, store.ErrUnavailable)
	case <-ctx.Done():
		require.NoError(t, ctx.Err(), "the flush did not end")
	}

	waitFor(t, late.closed, "the late client was not closed")
	close(late.release)

	require.ErrorIs(t, exp.Export(t.Context(), oneEvent()), mongoexporter.ErrClosed)
	assert.EqualValues(t, 1, dials.Load(), "no new dial after Close")
	assert.Empty(t, late.seen(kindBulk), "the late client is never used")
	assert.EqualValues(t, 1, late.closes.Load(), "the late client is closed exactly once")
}

// A setup that returns an error is forgotten: the next flush dials again.
func TestExporter_Export_SetupErrorRetries(t *testing.T) {
	t.Parallel()

	live := &stub{}

	var dials atomic.Int32

	exp := &mongoexporter.Exporter{
		Dial: func() (mongoexporter.Database, error) {
			if dials.Add(1) == 1 {
				return nil, errSetupHost
			}

			return live, nil
		},
		Now: newClock(now()).Now, KeyPrefix: "p", HourlyRetention: time.Hour, DailyRetention: 2 * time.Hour,
		LastUsedRetention: 3 * time.Hour,
	}

	err := exp.Export(t.Context(), oneEvent())
	require.ErrorIs(t, err, store.ErrUnavailable)
	assert.NotContains(t, err.Error(), "secret")

	require.NoError(t, exp.Export(t.Context(), oneEvent()))
	assert.EqualValues(t, 2, dials.Load())
	assert.NotEmpty(t, live.seen(kindBulk))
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
