package valkeyexporter_test

import (
	"sync/atomic"
	"testing"
	"time"

	"github.com/stretchr/testify/assert"
	"github.com/stretchr/testify/require"
	"github.com/valkey-io/valkey-go"

	"github.com/blackbirdworks/semaphore/exporter"
	"github.com/blackbirdworks/semaphore/exporter/valkeyexporter"
	"github.com/blackbirdworks/semaphore/pkgs/logctx"
	"github.com/blackbirdworks/semaphore/testhelpers/slogutil"
)

// stepClock is the clock of an exporter that a test moves: the frozen clock of the package plus what was advanced.
type stepClock struct{ moved atomic.Int64 }

func (c *stepClock) now() time.Time { return now().Add(time.Duration(c.moved.Load())) }

func (c *stepClock) advance(by time.Duration) { c.moved.Add(int64(by)) }

// minute is the age a failing set needs before the cap may drop it (see [valkeyexporter]: one minute).
const minute = time.Minute

// capEnv is an exporter with the cap of the test, a clock that the test moves and a switch that takes the flag set c
// down.
func capEnv(t *testing.T, limit int) (*valkeyexporter.Exporter, *atomic.Bool, func(set string) int64, *stepClock) {
	t.Helper()

	store, fake := fakeEnv(t)

	var down atomic.Bool

	exp := hourOnly(env{dial: func() (valkey.Client, error) {
		client, err := store.dial()
		if err != nil {
			return nil, err
		}

		return failingSet{Client: client, set: "c", down: &down}, nil
	}})
	exp.MaxRemembered = limit

	clk := &stepClock{}
	exp.Now = clk.now

	t.Cleanup(func() { _ = exp.Close() })

	used := now().Add(-1)
	read := func(set string) int64 {
		hash, _ := fake.Hash(hourKey("p", set, hourOf(used)))

		return total(hash)
	}

	return exp, &down, read, clk
}

func tenOf(sets ...string) []exporter.ExportableEvent {
	used := now().Add(-1)
	out := make([]exporter.ExportableEvent, 0, 10*len(sets))

	for _, set := range sets {
		for range 10 {
			out = append(out, usage(set, "f", 1, used))
		}
	}

	return out
}

// TestExporter_Export_CapNeedsThreeFailures: sets a and b pass with more records than the cap while c fails. A blip
// (c fails once) is retried and arrives, and so do three failures within a minute (the retry of the manager calls
// Export for each attempt); a set that fails three flushes in a row over at least a minute is dropped, counted, logged
// once; the INFO comes when the batch ends clean.
func TestExporter_Export_CapNeedsThreeFailures(t *testing.T) {
	t.Parallel()

	tests := []struct {
		name        string
		failures    int
		step        time.Duration
		wantDropped int64
		wantC       int64
	}{
		{name: "a blip is resent and arrives", failures: 1, step: minute, wantC: 10},
		{name: "two failures are resent and arrive", failures: 2, step: minute, wantC: 10},
		{name: "three failures in a minute are resent and arrive", failures: 3, step: time.Second, wantC: 10},
		{name: "three failures over a minute drop the set", failures: 3, step: minute, wantDropped: 10},
	}

	for _, tt := range tests {
		t.Run(tt.name, func(t *testing.T) {
			t.Parallel()

			exp, down, read, clk := capEnv(t, 3)
			logger, logs := slogutil.NewObserver(-8)
			ctx := logctx.With(t.Context(), logger)
			batch := tenOf("a", "b", "c")

			down.Store(true)

			for i := range tt.failures {
				if i > 0 {
					clk.advance(tt.step)
				}

				err := exp.Export(ctx, batch)

				if tt.wantDropped == 0 || i < 2 {
					require.ErrorIs(t, err, valkeyexporter.ErrBatch, "flush %d", i)
					assert.Equal(t, 20, exp.Remembered(), "the written sets are remembered, over the cap of 3")

					continue
				}

				require.NoError(t, err, "the third failure of a minute ends the batch")
			}

			down.Store(false)

			if tt.wantDropped == 0 {
				require.NoError(t, exp.Export(ctx, batch), "the set is back: the resend delivers it")
			}

			assert.Equal(t, tt.wantDropped, exp.Dropped())
			assert.Equal(t, tt.wantC, read("c"))
			assert.EqualValues(t, 10, read("a"), "a was delivered once")
			assert.EqualValues(t, 10, read("b"), "b was delivered once")
			assert.Zero(t, exp.Remembered())

			require.NoError(t, exp.Export(ctx, tenOf("a")), "a clean flush ends the cap state")

			wantWarn := 0
			if tt.wantDropped > 0 {
				wantWarn = 1
			}

			assert.Equal(t, wantWarn, logs.FilterMessageSnippet("drops the counts of flag sets").Len())
			assert.Equal(t, wantWarn, logs.FilterMessageSnippet("under its memory cap again").Len(),
				"the INFO comes once, when the batch ends, not on every flush")
		})
	}
}

// TestExporter_Export_MemoryBound: the memory after a failed flush is at most the cap plus the records of two flushes
// (the flushes that may stay over the cap before a set that stays down is dropped), and at most the cap otherwise.
func TestExporter_Export_MemoryBound(t *testing.T) {
	t.Parallel()

	const (
		limit   = 25
		perSet  = 10
		flushes = 40
	)

	exp, down, read, clk := capEnv(t, limit)

	down.Store(true)

	queue := make([]exporter.ExportableEvent, 0, perSet*2*flushes)
	over := 0

	for range flushes {
		clk.advance(30 * time.Second)

		queue = append(queue, tenOf("a", "c")...)

		err := exp.Export(t.Context(), queue)
		if err == nil {
			queue = queue[:0]
		}

		if exp.Remembered() > limit {
			over++
		}

		assert.LessOrEqual(t, exp.Remembered(), limit+2*perSet, "cap plus the passed records of two flushes")
	}

	assert.LessOrEqual(t, over, 2*(flushes/3), "never more than two flushes in a row over the cap")
	assert.Zero(t, read("c"))
	assert.EqualValues(t, perSet*flushes, read("a"), "a was delivered once, in every flush")
}

// TestExporter_Export_MultiRefusedIsBounded: a server that refuses MULTI after the probe runs the commands without a
// transaction, so every flush fails but applies its records. The memory is released after the third flush in a row
// over the cap, never counting a record twice, and stays under the cap plus the records of two flushes.
func TestExporter_Export_MultiRefusedIsBounded(t *testing.T) {
	t.Parallel()

	const (
		limit   = 5
		perFlow = 4
		flushes = 30
	)

	store, fake := fakeEnv(t)
	exp := hourOnly(store)
	exp.MaxRemembered = limit
	logger, logs := slogutil.NewObserver(-8)
	ctx := logctx.With(t.Context(), logger)

	t.Cleanup(func() { _ = exp.Close() })

	used := now().Add(-1)

	queue := make([]exporter.ExportableEvent, 0, perFlow*flushes)

	for flush := range flushes {
		for range perFlow {
			queue = append(queue, usage("s", "f", 1, used))
		}

		fake.InjectMultiReply("NOPERM this user has no permissions to run the 'multi' command", 1)

		err := exp.Export(ctx, queue)
		if err == nil {
			queue = queue[:0]
		}

		assert.LessOrEqual(t, exp.Remembered(), limit+2*perFlow, "flush %d", flush)
	}

	hash, _ := fake.Hash(hourKey("p", "s", hourOf(used)))
	assert.EqualValues(t, perFlow*flushes, total(hash), "every record was applied once")
	assert.Zero(t, exp.Dropped(), "nothing was lost")
	assert.Equal(t, 1, logs.FilterMessageSnippet("ends a batch that a server without MULTI keeps failing").Len())
}
