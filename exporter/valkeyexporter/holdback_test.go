package valkeyexporter_test

import (
	"context"
	"errors"
	"strings"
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

// failingSet is a client whose transactions of one flag set never reach the server: the call ends with a failure that
// a repeat may cure, as if the node of that set were down. Calls of other sets and the probe pass.
type failingSet struct {
	valkey.Client

	down *atomic.Bool
	set  string
}

func (c failingSet) DoMulti(ctx context.Context, multi ...valkey.Completed) []valkey.ValkeyResult {
	if c.down.Load() {
		for _, cmd := range multi {
			for _, arg := range cmd.Commands() {
				if strings.Contains(arg, "{"+c.set+"}") {
					dead, cancel := context.WithCancel(ctx)
					cancel()

					return c.Client.DoMulti(dead, multi...)
				}
			}
		}
	}

	return c.Client.DoMulti(ctx, multi...)
}

func total(counts map[string]int64) int64 {
	var sum int64

	for _, n := range counts {
		sum += n
	}

	return sum
}

// TestExporter_Export_MemoryCapNeverHoldsAHealthySet: one flag set fails for ever while three healthy sets (one before
// it and one after it in name order, and one with a name between) bring new records at each of 50 flushes, far past the
// cap. The manager keeps the batch of a failed flush and ends the batch of a clean one, as here. Every healthy record
// is in the store after the flush that carries it, once; the memory never passes the cap; the records of the failing
// set that the cap ended are counted in Dropped.
func TestExporter_Export_MemoryCapNeverHoldsAHealthySet(t *testing.T) {
	t.Parallel()

	const (
		limit   = 1000
		goodPer = 100
		badPer  = 10
		flushes = 50
	)

	store, fake := fakeEnv(t)
	logger, logs := slogutil.NewObserver(-8)
	ctx := logctx.With(t.Context(), logger)

	var down atomic.Bool

	down.Store(true)

	exp := hourOnly(env{dial: func() (valkey.Client, error) {
		client, err := store.dial()
		if err != nil {
			return nil, err
		}

		return failingSet{Client: client, set: "bad", down: &down}, nil
	}})
	exp.MaxRemembered = limit

	clk := &stepClock{}
	exp.Now = clk.now

	//nolint:errcheck // best-effort cleanup in test teardown
	t.Cleanup(func() { _ = exp.Close() })

	used := now().Add(-time.Minute)
	healthy := []string{"a-good", "bbb-good", "z-good"}

	queue := make([]exporter.ExportableEvent, 0, (goodPer*len(healthy)+badPer)*flushes)

	badRecords, pendingBad, dropFlushes := 0, 0, 0

	for flush := range flushes {
		clk.advance(30 * time.Second)

		for _, name := range healthy {
			for range goodPer {
				queue = append(queue, usage(name, "f", 1, used))
			}
		}

		for range badPer {
			queue = append(queue, usage("bad", "f", 1, used))
			badRecords++
			pendingBad++
		}

		err := exp.Export(ctx, queue)
		if err == nil {
			queue, pendingBad = nil, 0
			dropFlushes++
		}

		assert.LessOrEqual(t, exp.Remembered(), limit, "flush %d: the memory stays under its cap", flush)

		for _, name := range healthy {
			written, _ := fake.Hash(hourKey("p", name, hourOf(used)))
			assert.EqualValues(t, goodPer*(flush+1), total(written), "flush %d: %s arrived at once, once", flush, name)
		}

		none, _ := fake.Hash(hourKey("p", "bad", hourOf(used)))
		assert.Empty(t, none)
	}

	assert.Positive(t, dropFlushes, "the cap ended the batch")
	assert.Equal(t, int64(badRecords-pendingBad), exp.Dropped(),
		"the dropped counts are the records of the failing set that the cap ended")
	assert.Equal(t, 1, logs.FilterMessageSnippet("drops the counts of flag sets that cannot be written").Len(),
		"one warning when the cap is first reached")
}

// TestExporter_Export_Remembered: the memory of written records is observable: it fills with the records of a failed
// flush, ends the batch (dropping the failing set) when it would pass the cap, and clears after a clean flush or an
// empty one.
func TestExporter_Export_Remembered(t *testing.T) {
	t.Parallel()

	tests := []struct {
		name         string
		limit        int
		wantRemember int
		wantDropped  int64
		wantBatchErr bool
	}{
		{name: "everything fits", limit: 10, wantRemember: 4, wantBatchErr: true},
		{name: "a set that failed once is kept at the cap", limit: 3, wantRemember: 4, wantBatchErr: true},
	}

	for _, tt := range tests {
		t.Run(tt.name, func(t *testing.T) {
			t.Parallel()

			store, _ := fakeEnv(t)

			var down atomic.Bool

			down.Store(true)

			exp := hourOnly(env{dial: func() (valkey.Client, error) {
				client, err := store.dial()
				if err != nil {
					return nil, err
				}

				return failingSet{Client: client, set: "c", down: &down}, nil
			}})
			exp.MaxRemembered = tt.limit

			//nolint:errcheck // best-effort cleanup in test teardown
			t.Cleanup(func() { _ = exp.Close() })

			used := now().Add(-time.Minute)
			events := []exporter.ExportableEvent{
				usage("a", "f", 1, used), usage("a", "f", 1, used), usage("b", "f", 1, used),
				usage("b", "f", 1, used), usage("c", "f", 1, used),
			}

			err := exp.Export(t.Context(), events)
			assert.Equal(t, tt.wantBatchErr, errors.Is(err, valkeyexporter.ErrBatch))
			assert.Equal(t, tt.wantRemember, exp.Remembered())
			assert.Equal(t, tt.wantDropped, exp.Dropped())

			down.Store(false)

			for range 4 {
				if exp.Export(t.Context(), events) == nil {
					break
				}
			}

			assert.Zero(t, exp.Remembered(), "a clean flush clears the memory")
		})
	}
}

// TestExporter_Export_EmptyBatchClearsMemory: an export of nothing is consumed by the manager, so nothing is pending.
func TestExporter_Export_EmptyBatchClearsMemory(t *testing.T) {
	t.Parallel()

	store, _ := fakeEnv(t)

	var down atomic.Bool

	down.Store(true)

	exp := hourOnly(env{dial: func() (valkey.Client, error) {
		client, err := store.dial()
		if err != nil {
			return nil, err
		}

		return failingSet{Client: client, set: "c", down: &down}, nil
	}})

	//nolint:errcheck // best-effort cleanup in test teardown
	t.Cleanup(func() { _ = exp.Close() })

	used := now().Add(-time.Minute)

	require.Error(
		t,
		exp.Export(t.Context(), []exporter.ExportableEvent{usage("a", "f", 1, used), usage("c", "f", 1, used)}),
	)
	require.Equal(t, 1, exp.Remembered())

	require.NoError(t, exp.Export(t.Context(), nil))
	assert.Zero(t, exp.Remembered())
}

// TestExporter_Export_TransactionsRefused: an ACL that refuses MULTI stops the flush before any count is sent. Across
// several flushes with new records the store stays empty; once the ACL is right the next flush delivers all once.
func TestExporter_Export_TransactionsRefused(t *testing.T) {
	t.Parallel()

	store, fake := fakeEnv(t)
	logger, logs := slogutil.NewObserver(-8)
	ctx := logctx.With(t.Context(), logger)
	exp := hourOnly(store)

	//nolint:errcheck // best-effort cleanup in test teardown
	t.Cleanup(func() { _ = exp.Close() })

	used := now().Add(-time.Minute)

	all := make([]exporter.ExportableEvent, 0, 3)

	for i := range 3 {
		fake.InjectMultiReply("NOPERM this user has no permissions to run the 'multi' command", 0)

		all = append(all, usage("s", "a", int64(i+1), used))

		err := exp.Export(ctx, all)
		require.ErrorIs(t, err, valkeyexporter.ErrTransactionsRefused)
		require.ErrorIs(t, err, valkeyexporter.ErrBatch)
		assert.Contains(t, err.Error(), "store replied NOPERM")
		assert.Zero(t, fake.Keys(), "flush %d: nothing was sent", i)
		assert.Zero(t, exp.Remembered())
		assert.Zero(t, exp.Dropped())
	}

	assert.Equal(t, 1, logs.FilterMessageSnippet("cannot start a transaction").Len(), "one warning on the change")

	require.NoError(t, exp.Export(ctx, all), "the ACL is right: everything is delivered")

	hash, _ := fake.Hash(hourKey("p", "s", hourOf(used)))
	assert.Equal(t, int64(6), hash["a"], "1 + 2 + 3, once")
	assert.Equal(t, 1, logs.FilterMessageSnippet("can start a transaction again").Len())
}
