package kvusage_test

import (
	"context"
	"errors"
	"sync/atomic"
	"testing"
	"testing/synctest"
	"time"

	"github.com/stretchr/testify/assert"
	"github.com/stretchr/testify/require"

	"github.com/blackbirdworks/semaphore/exporter/kvusage"
)

var errDialPanic = errors.New("the dial panicked")

// gatedDial gives a Dial whose first call tells it is running and blocks until release is closed; the calls after the
// first answer at once with second.
func gatedDial(first, second kvusage.Client) (func() (kvusage.Client, error), chan struct{}, chan struct{}) {
	dialing, release := make(chan struct{}), make(chan struct{})

	var calls atomic.Int32

	dial := func() (kvusage.Client, error) {
		if calls.Add(1) == 1 {
			close(dialing)
			<-release

			return first, nil
		}

		return second, nil
	}

	return dial, dialing, release
}

func TestEngine_CloseDoesNotWaitForTheDial(t *testing.T) {
	t.Parallel()

	now := time.Date(2099, 6, 15, 12, 0, 0, 0, time.UTC)
	first := newFakeClient()
	cfg := testConfig(first, now)
	dial, dialing, release := gatedDial(first, newFakeClient())
	cfg.Dial = dial

	eng := kvusage.New()
	flushed := make(chan error, 1)

	go func() { flushed <- eng.Export(t.Context(), cfg, asEvents(usageAt(now, "s", "a", 1))) }()

	<-dialing

	ctx, cancel := context.WithTimeout(t.Context(), 10*time.Second)
	defer cancel()

	closed := make(chan error, 1)

	go func() { closed <- eng.Close() }()

	select {
	case err := <-closed:
		require.NoError(t, err)
	case <-ctx.Done():
		close(release)
		require.FailNow(t, "Close waited for the dial")
	}

	close(release)

	require.ErrorIs(t, <-flushed, errFakeClosed)
	assert.Equal(t, 1, first.closes, "the client the dial made after Close is closed, once")
}

// One dial is in flight at a time: a flush that comes meanwhile waits for it and uses its client, so no second
// connection is opened; a flush whose context ends meanwhile leaves.
func TestEngine_SecondFlushWaitsForTheDialInFlight(t *testing.T) {
	t.Parallel()

	now := time.Date(2099, 6, 15, 12, 0, 0, 0, time.UTC)
	first, second := newFakeClient(), newFakeClient()
	cfg := testConfig(first, now)
	dial, dialing, release := gatedDial(first, second)
	cfg.Dial = dial

	eng := kvusage.New()
	flushed := make(chan error, 2)

	go func() { flushed <- eng.Export(t.Context(), cfg, asEvents(usageAt(now, "s", "a", 1))) }()

	<-dialing

	// a flush with a context that ended leaves at once, with the dial still in flight
	ended, cancel := context.WithCancel(t.Context())
	cancel()

	require.ErrorIs(t, eng.Export(ended, cfg, asEvents(usageAt(now, "s", "a", 1))), context.Canceled)

	go func() { flushed <- eng.Export(t.Context(), cfg, asEvents(usageAt(now, "s", "a", 1))) }()

	close(release)
	require.NoError(t, <-flushed)
	require.NoError(t, <-flushed)

	assert.Zero(t, first.closes, "the one client stays open")
	assert.Zero(t, second.closes)
}

// A dial that panics settles its reservation, and the panic goes on to its caller: the flush that waited for the dial
// gets an error at once (not when its own context ends), and the next flush dials again.
func TestEngine_PanickingDialSettlesTheReservation(t *testing.T) {
	t.Parallel()

	synctest.Test(t, func(t *testing.T) {
		now := time.Date(2099, 6, 15, 12, 0, 0, 0, time.UTC)
		second := newFakeClient()
		cfg := testConfig(second, now)
		dialing, release := make(chan struct{}), make(chan struct{})

		var calls atomic.Int32

		cfg.Dial = func() (kvusage.Client, error) {
			if calls.Add(1) == 1 {
				close(dialing)
				<-release

				panic(errDialPanic)
			}

			return second, nil
		}

		eng := kvusage.New()
		events := asEvents(usageAt(now, "s", "a", 1))
		panicked := make(chan any, 1)

		go func() {
			defer func() { panicked <- recover() }()

			//nolint:errcheck // error ignored; test checks state or metrics
			_ = eng.Export(t.Context(), cfg, events)
		}()

		<-dialing

		waited := make(chan error, 1)

		go func() { waited <- eng.Export(t.Context(), cfg, events) }()

		// the waiter is parked behind the dial before the dial panics
		synctest.Wait()
		close(release)

		assert.Equal(t, errDialPanic, <-panicked, "the panic reaches the caller of the dial")
		require.Error(t, <-waited)

		require.NoError(t, eng.Export(t.Context(), cfg, events), "the next flush dials again")
		assert.EqualValues(t, 2, calls.Load())
		require.NoError(t, eng.Close())
	})
}
