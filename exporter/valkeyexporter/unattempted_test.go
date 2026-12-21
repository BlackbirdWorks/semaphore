package valkeyexporter_test

import (
	"context"
	"slices"
	"strings"
	"sync/atomic"
	"testing"
	"time"

	"github.com/stretchr/testify/assert"
	"github.com/stretchr/testify/require"
	"github.com/valkey-io/valkey-go"
)

// aborting is a client that ends the flush when the transaction of one of the flag sets in sets is sent: it cancels the
// context of the flush first, so that this set and every set after it in the flush is never sent to the server.
type aborting struct {
	valkey.Client

	sets   map[string]*atomic.Bool
	cancel *atomic.Pointer[context.CancelFunc]
}

func (c aborting) DoMulti(ctx context.Context, multi ...valkey.Completed) []valkey.ValkeyResult {
	for _, cmd := range multi {
		for _, arg := range cmd.Commands() {
			for name, on := range c.sets {
				if on.Load() && strings.Contains(arg, "{"+name+"}") {
					if stop := c.cancel.Load(); stop != nil {
						(*stop)()
					}
				}
			}
		}
	}

	return c.Client.DoMulti(ctx, multi...)
}

// TestExporter_Export_UnattemptedSetsCountForNothing: a flush that ends (the context is cancelled) before it reaches a
// flag set is no failure of that set. Three flushes over a minute each reach one more set than the one before, so
// every set was really sent once; none is dropped, and all arrive when the flushes run to the end.
func TestExporter_Export_UnattemptedSetsCountForNothing(t *testing.T) {
	t.Parallel()

	store, fake := fakeEnv(t)
	clk := &stepClock{}
	cancel := &atomic.Pointer[context.CancelFunc]{}
	sets := map[string]*atomic.Bool{"b": {}, "c": {}, "d": {}}

	exp := hourOnly(env{dial: func() (valkey.Client, error) {
		client, err := store.dial()
		if err != nil {
			return nil, err
		}

		return aborting{Client: client, sets: sets, cancel: cancel}, nil
	}})
	exp.MaxRemembered = 3
	exp.Now = clk.now

	//nolint:errcheck // best-effort cleanup in test teardown
	t.Cleanup(func() { _ = exp.Close() })

	for _, on := range sets {
		on.Store(true)
	}

	batch := tenOf("a", "b", "c", "d")

	for flush := range 3 {
		if flush > 0 {
			clk.advance(time.Minute)
		}

		ctx, stop := context.WithCancel(t.Context())
		cancel.Store(&stop)

		require.Error(t, exp.Export(ctx, batch), "flush %d", flush)
		stop()
	}

	assert.Zero(t, exp.Dropped(), "each set was sent once, not three times")

	for _, on := range sets {
		on.Store(false)
	}

	require.NoError(t, exp.Export(t.Context(), batch))

	used := now().Add(-1)

	for _, name := range []string{"a", "b", "c", "d"} {
		hash, _ := fake.Hash(hourKey("p", name, hourOf(used)))
		assert.EqualValues(t, 10, total(hash), "set %s", name)
	}
}

// TestExporter_Export_EvictedRecordsAreForgotten: the queue of the manager can drop its oldest records while the batch
// is open (the overflow policy dropOldest). The exporter keeps its memory to the records that the resend still holds:
// the records that left the queue are no longer remembered, however long the outage lasts.
func TestExporter_Export_EvictedRecordsAreForgotten(t *testing.T) {
	t.Parallel()

	out := newOutageEnv(t, 1000, "c")
	out.sets["c"].Store(true)

	queue := tenOf("a", "c")
	kept := queue[10:]

	require.Error(t, out.exp.Export(t.Context(), queue))
	assert.Equal(t, 10, out.exp.Remembered(), "the records of a, written by the failed flush")

	for range 5 {
		// the ten oldest records (a) are evicted and ten new ones of a are queued
		queue = append(slices.Clone(kept), tenOf("a")...)

		require.Error(t, out.exp.Export(t.Context(), queue))
		assert.Equal(t, 10, out.exp.Remembered(), "only the records that are still in the queue")
	}

	out.sets["c"].Store(false)
	require.NoError(t, out.exp.Export(t.Context(), queue))
	assert.Zero(t, out.exp.Remembered())
}

// TestExporter_Export_EvictedSetStartsFreshRun: c fails two flushes, then all of its records are evicted while the
// batch stays open (a, e). When c returns with new records in the same batch, its failure run starts again: one
// failure, not the third of a run that began three minutes ago, so it is not dropped. e, which really failed three
// flushes over two minutes, is the only set the cap drops.
func TestExporter_Export_EvictedSetStartsFreshRun(t *testing.T) {
	t.Parallel()

	out := newOutageEnv(t, 3, "c", "e")
	out.sets["c"].Store(true)
	out.sets["e"].Store(true)

	passing := tenOf("a")
	c := tenOf("c")

	require.Error(t, out.exp.Export(t.Context(), slices.Concat(passing, c)))
	out.clk.advance(time.Minute)
	require.Error(t, out.exp.Export(t.Context(), slices.Concat(passing, c)))

	// c is evicted; e is new and keeps the batch open
	failing := tenOf("e")

	out.clk.advance(time.Minute)
	require.Error(t, out.exp.Export(t.Context(), slices.Concat(passing, failing)))

	// c returns with new records
	back := tenOf("c")

	out.clk.advance(time.Minute)
	require.Error(t, out.exp.Export(t.Context(), slices.Concat(passing, failing, back)))
	assert.Zero(t, out.exp.Dropped(), "the new run of c has one failure, e has two")

	out.clk.advance(time.Minute)
	require.Error(t, out.exp.Export(t.Context(), slices.Concat(passing, failing, back)))
	assert.EqualValues(t, 10, out.exp.Dropped(), "only e failed three flushes in a row")
}
