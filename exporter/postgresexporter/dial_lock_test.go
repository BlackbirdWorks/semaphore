package postgresexporter_test

import (
	"context"
	"errors"
	"slices"
	"strings"
	"sync"
	"sync/atomic"
	"testing"
	"testing/synctest"
	"time"

	"github.com/stretchr/testify/assert"
	"github.com/stretchr/testify/require"

	"github.com/blackbirdworks/semaphore/exporter"
	"github.com/blackbirdworks/semaphore/exporter/postgresexporter"
)

var errDialPanic = errors.New("the dial panicked")

// gatedDial returns a Dial whose first call tells it is running and blocks until release is closed. The calls after
// the first answer at once with a second stub.
func gatedDial(first, second *stub) (func() (postgresexporter.Querier, error), chan struct{}, chan struct{}) {
	dialing, release := make(chan struct{}), make(chan struct{})

	var calls atomic.Int32

	dial := func() (postgresexporter.Querier, error) {
		if calls.Add(1) == 1 {
			close(dialing)
			<-release

			return first, nil
		}

		return second, nil
	}

	return dial, dialing, release
}

func TestExporter_CloseDoesNotWaitForTheDial(t *testing.T) {
	t.Parallel()

	first := &stub{}
	dial, dialing, release := gatedDial(first, &stub{})
	exp := &postgresexporter.Exporter{Dial: dial, Now: now, TablePrefix: "p", HourlyRetention: time.Hour}
	flushed := make(chan error, 1)

	go func() {
		flushed <- exp.Export(t.Context(), []exporter.ExportableEvent{usageEvent("a", "f", 1, now().Add(-time.Second))})
	}()

	<-dialing

	ctx, cancel := context.WithTimeout(t.Context(), 10*time.Second)
	defer cancel()

	closed := make(chan struct{})

	//nolint:errcheck // best-effort cleanup in test teardown
	go func() { _ = exp.Close(); close(closed) }()

	select {
	case <-closed:
	case <-ctx.Done():
		close(release)
		require.FailNow(t, "Close waited for the dial")
	}

	close(release)

	require.ErrorIs(t, <-flushed, postgresexporter.ErrClosed)
	// the client the dial made after Close is not kept: it is closed
	assert.Equal(t, []string{kindClose}, first.kinds())
}

// One dial is in flight at a time: a flush that comes meanwhile waits for it and uses its client, so no second
// connection is opened; a flush whose context ends meanwhile leaves.
func TestExporter_SecondFlushWaitsForTheDialInFlight(t *testing.T) {
	t.Parallel()

	first, second := &stub{}, &stub{}
	dial, dialing, release := gatedDial(first, second)
	exp := &postgresexporter.Exporter{Dial: dial, Now: now, TablePrefix: "p", HourlyRetention: time.Hour}
	events := []exporter.ExportableEvent{usageEvent("a", "f", 1, now().Add(-time.Second))}
	flushed := make(chan error, 2)

	go func() { flushed <- exp.Export(t.Context(), events) }()

	<-dialing

	// a flush with a context that ended leaves at once, with the dial still in flight
	ended, cancel := context.WithCancel(t.Context())
	cancel()

	require.ErrorIs(t, exp.Export(ended, events), context.Canceled)

	go func() { flushed <- exp.Export(t.Context(), events) }()

	close(release)
	require.NoError(t, <-flushed)
	require.NoError(t, <-flushed)

	commits := slices.DeleteFunc(first.kinds(), func(kind string) bool { return kind != kindCommit })
	// each flush commits its rows, and the delete of expired rows runs once
	assert.Len(t, commits, 3, "both flushes use the one client")
	assert.NotContains(t, first.kinds(), kindClose)
	assert.Empty(t, second.kinds(), "no second connection is opened")
}

// Of the flushes that find the delete of expired rows due at the same time, one runs it: the check and the claim
// are one step. The flush that holds the claim stays in its delete until the others have finished, so every other
// flush is past its check while the delete is still running.
func TestExporter_ConcurrentFlushesRunOneDelete(t *testing.T) {
	t.Parallel()

	tests := []struct {
		name    string
		flushes int
		want    int
	}{
		{name: "two flushes", flushes: 2, want: 1},
		{name: "eight flushes", flushes: 8, want: 1},
	}

	for _, tt := range tests {
		t.Run(tt.name, func(t *testing.T) {
			t.Parallel()

			release := make(chan struct{})

			var unblock sync.Once

			defer unblock.Do(func() { close(release) })

			conn := &stub{onPrune: func() { <-release }}
			exp := &postgresexporter.Exporter{
				Dial: func() (postgresexporter.Querier, error) { return conn, nil }, Now: now, TablePrefix: "p",
				HourlyRetention: time.Hour,
			}
			events := []exporter.ExportableEvent{usageEvent("a", "f", 1, now().Add(-time.Second))}
			errs := make(chan error, tt.flushes)

			for range tt.flushes {
				go func() { errs <- exp.Export(t.Context(), events) }()
			}

			ctx, cancel := context.WithTimeout(t.Context(), 30*time.Second)
			defer cancel()

			// the flushes that did not claim the delete finish while the claimant is still in it
			for range tt.flushes - 1 {
				select {
				case err := <-errs:
					require.NoError(t, err)
				case <-ctx.Done():
					require.FailNow(t, "a flush that did not run the delete waited for the one that did")
				}
			}

			unblock.Do(func() { close(release) })
			require.NoError(t, <-errs)

			deletes := 0

			for _, c := range conn.statements() {
				if strings.Contains(c.sql, "set_config('statement_timeout'") {
					deletes++
				}
			}

			assert.Equal(t, tt.want, deletes, "deletes of expired rows")
		})
	}
}

// A dial that panics settles its reservation, and the panic goes on to its caller: the flush that waited for the dial
// gets an error at once (not when its own context ends), and the next flush dials again.
func TestExporter_PanickingDialSettlesTheReservation(t *testing.T) {
	t.Parallel()

	synctest.Test(t, func(t *testing.T) {
		second := &stub{}
		dialing, release := make(chan struct{}), make(chan struct{})

		var calls atomic.Int32

		dial := func() (postgresexporter.Querier, error) {
			if calls.Add(1) == 1 {
				close(dialing)
				<-release

				panic(errDialPanic)
			}

			return second, nil
		}

		exp := &postgresexporter.Exporter{Dial: dial, Now: now, TablePrefix: "p", HourlyRetention: time.Hour}
		events := []exporter.ExportableEvent{usageEvent("a", "f", 1, now().Add(-time.Second))}
		panicked := make(chan any, 1)

		go func() {
			defer func() { panicked <- recover() }()

			//nolint:errcheck // error ignored; test checks state or metrics
			_ = exp.Export(t.Context(), events)
		}()

		<-dialing

		waited := make(chan error, 1)

		go func() { waited <- exp.Export(t.Context(), events) }()

		// the waiter is parked behind the dial before the dial panics
		synctest.Wait()
		close(release)

		assert.Equal(t, errDialPanic, <-panicked, "the panic reaches the caller of the dial")
		require.Error(t, <-waited)

		require.NoError(t, exp.Export(t.Context(), events), "the next flush dials again")
		assert.EqualValues(t, 2, calls.Load())
		require.NoError(t, exp.Close())
	})
}
