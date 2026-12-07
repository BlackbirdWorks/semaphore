package valkeyexporter_test

import (
	"context"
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

// TestExporter_Export_MemoryCapFailsClosed: one flag set fails for ever while another is healthy and brings new
// records at each flush, far past the cap. The store holds exactly the records that were written once: the exporter
// holds sets back instead of writing what it could not remember. When the failing set recovers, all arrives once.
func TestExporter_Export_MemoryCapFailsClosed(t *testing.T) {
	t.Parallel()

	const (
		limit   = 1000
		goodPer = 100
		badPer  = 10
		flushes = 30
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

	t.Cleanup(func() { _ = exp.Close() })

	used := now().Add(-time.Minute)
	good, bad := hourKey("p", "good", hourOf(used)), hourKey("p", "bad", hourOf(used))

	queue := make([]exporter.ExportableEvent, 0, (goodPer+badPer)*flushes)

	var goodRecords, badRecords int

	for flush := range flushes {
		for range goodPer {
			queue = append(queue, usage("good", "f", 1, used))
			goodRecords++
		}

		for range badPer {
			queue = append(queue, usage("bad", "f", 1, used))
			badRecords++
		}

		require.Error(t, exp.Export(ctx, queue), "flush %d: the failing set never passes", flush)

		written, _ := fake.Hash(good)
		assert.Equal(t, int64(exp.Remembered()), total(written), "flush %d: every written record is remembered", flush)
		assert.LessOrEqual(t, exp.Remembered(), limit, "flush %d: the memory stays under its cap", flush)

		none, _ := fake.Hash(bad)
		assert.Empty(t, none)
	}

	// sets are held back whole: the last 100 healthy records did not fit under the cap of 1,000 with the backlog
	assert.Equal(t, limit-goodPer, exp.Remembered())
	assert.Positive(t, exp.Held())
	assert.Equal(t, 1, logs.FilterMessageSnippet("holds flag sets back:").Len(), "one warning when the cap is reached")

	down.Store(false)

	for range 4 {
		if exp.Export(ctx, queue) == nil {
			break
		}
	}

	delivered, _ := fake.Hash(good)
	late, _ := fake.Hash(bad)

	assert.Equal(t, int64(goodRecords), total(delivered), "every healthy record arrived once")
	assert.Equal(t, int64(badRecords), total(late), "every record of the recovered set arrived once")
	assert.Zero(t, exp.Remembered(), "the memory clears after a clean flush")
	assert.Equal(t, 1, logs.FilterMessageSnippet("holds no flag sets back again").Len(), "one note when it clears")
	assert.Zero(t, exp.Dropped())
}

// TestExporter_Export_Remembered: the memory of written records is observable: it fills with the records of a failed
// flush, holds back what does not fit, and clears after a clean flush or an empty one.
func TestExporter_Export_Remembered(t *testing.T) {
	t.Parallel()

	tests := []struct {
		name         string
		limit        int
		wantRemember int
		wantHeld     int64
	}{
		{name: "everything fits", limit: 10, wantRemember: 4},
		{name: "a set does not fit", limit: 3, wantRemember: 2, wantHeld: 1},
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

			t.Cleanup(func() { _ = exp.Close() })

			used := now().Add(-time.Minute)
			events := []exporter.ExportableEvent{
				usage("a", "f", 1, used), usage("a", "f", 1, used), usage("b", "f", 1, used),
				usage("b", "f", 1, used), usage("c", "f", 1, used),
			}

			err := exp.Export(t.Context(), events)
			require.ErrorIs(t, err, valkeyexporter.ErrBatch)
			assert.Equal(t, tt.wantRemember, exp.Remembered())
			assert.Equal(t, tt.wantHeld, exp.Held())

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
