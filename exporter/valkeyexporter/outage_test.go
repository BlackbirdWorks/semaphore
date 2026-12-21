package valkeyexporter_test

import (
	"context"
	"math/rand/v2"
	"slices"
	"strconv"
	"strings"
	"sync/atomic"
	"testing"
	"time"

	"github.com/stretchr/testify/assert"
	"github.com/stretchr/testify/require"
	"github.com/valkey-io/valkey-go"

	"github.com/blackbirdworks/semaphore/exporter"
	"github.com/blackbirdworks/semaphore/exporter/valkeyexporter"
)

// outage is a client whose calls fail like a node that is down: the transactions of the flag sets in sets never reach
// the server, and while probe is set the check of MULTI does not either.
type outage struct {
	valkey.Client

	sets  map[string]*atomic.Bool
	probe *atomic.Bool
}

// outageEnv is an exporter over a fake server whose sets (and probe) the test can take down, a clock the test moves,
// and a reader of what a set holds on the server.
type outageEnv struct {
	exp   *valkeyexporter.Exporter
	sets  map[string]*atomic.Bool
	probe *atomic.Bool
	clk   *stepClock
	read  func(set string) int64
}

func (c outage) DoMulti(ctx context.Context, multi ...valkey.Completed) []valkey.ValkeyResult {
	if c.fails(multi) {
		dead, cancel := context.WithCancel(ctx)
		cancel()

		return c.Client.DoMulti(dead, multi...)
	}

	return c.Client.DoMulti(ctx, multi...)
}

func (c outage) fails(multi []valkey.Completed) bool {
	const probeLen = 2 // MULTI and DISCARD

	if len(multi) == probeLen && c.probe != nil && c.probe.Load() {
		return true
	}

	for _, cmd := range multi {
		for _, arg := range cmd.Commands() {
			for name, down := range c.sets {
				if down.Load() && strings.Contains(arg, "{"+name+"}") {
					return true
				}
			}
		}
	}

	return false
}

func newOutageEnv(t *testing.T, limit int, names ...string) outageEnv {
	t.Helper()

	store, fake := fakeEnv(t)
	out := outageEnv{sets: map[string]*atomic.Bool{}, probe: &atomic.Bool{}, clk: &stepClock{}}

	for _, name := range names {
		out.sets[name] = &atomic.Bool{}
	}

	out.exp = hourOnly(env{dial: func() (valkey.Client, error) {
		client, err := store.dial()
		if err != nil {
			return nil, err
		}

		return outage{Client: client, sets: out.sets, probe: out.probe}, nil
	}})
	out.exp.MaxRemembered = limit
	out.exp.Now = out.clk.now

	//nolint:errcheck // best-effort cleanup in test teardown
	t.Cleanup(func() { _ = out.exp.Close() })

	used := now().Add(-1)
	out.read = func(set string) int64 {
		hash, _ := fake.Hash(hourKey("p", set, hourOf(used)))

		return total(hash)
	}

	return out
}

// TestExporter_Export_CapCountResetsWhenSetPasses: c fails two flushes, then passes while e keeps the batch open. One
// minute later c brings new records and fails once: its run began again at the pass, so it is not dropped.
func TestExporter_Export_CapCountResetsWhenSetPasses(t *testing.T) {
	t.Parallel()

	out := newOutageEnv(t, 3, "c", "e")
	batch := tenOf("a", "c", "e")

	out.sets["c"].Store(true)
	out.sets["e"].Store(true)

	require.Error(t, out.exp.Export(t.Context(), batch))
	require.Error(t, out.exp.Export(t.Context(), batch))

	out.sets["c"].Store(false)
	require.Error(t, out.exp.Export(t.Context(), batch), "e still fails; c passes")
	assert.Zero(t, out.exp.Dropped())

	out.clk.advance(2 * minute)
	out.sets["c"].Store(true)
	out.sets["e"].Store(false)

	next := slices.Concat(batch, tenOf("c"))

	require.Error(t, out.exp.Export(t.Context(), next), "c fails once")
	assert.Zero(t, out.exp.Dropped(), "the failure of c is its first of a new run: nothing is dropped")

	out.sets["c"].Store(false)
	require.NoError(t, out.exp.Export(t.Context(), next))
	assert.EqualValues(t, 20, out.read("c"))
	assert.EqualValues(t, 10, out.read("e"))
}

// TestExporter_Export_FailedFlushWithoutSetsCountsForNone: a flush that never reached the sets (the check of MULTI
// fails) is no failure of any set, however long it lasts.
func TestExporter_Export_FailedFlushWithoutSetsCountsForNone(t *testing.T) {
	t.Parallel()

	out := newOutageEnv(t, 3, "c")
	batch := tenOf("a", "c")

	out.sets["c"].Store(true)
	require.Error(t, out.exp.Export(t.Context(), batch))
	require.Error(t, out.exp.Export(t.Context(), batch))

	out.probe.Store(true)

	for range 5 {
		out.clk.advance(minute)
		require.Error(t, out.exp.Export(t.Context(), batch))
	}

	assert.Zero(t, out.exp.Dropped(), "five flushes that reached no set drop nothing")
	assert.Equal(t, 10, out.exp.Remembered())

	out.probe.Store(false)
	out.sets["c"].Store(false)
	require.NoError(t, out.exp.Export(t.Context(), batch))
	assert.EqualValues(t, 10, out.read("c"))
	assert.EqualValues(t, 10, out.read("a"))
}

// TestExporter_Export_MultiRefusedReleasesAtTheThirdFlush: the records of a server that refuses MULTI after the check
// are applied, and only the third flush in a row over the cap ends the batch.
func TestExporter_Export_MultiRefusedReleasesAtTheThirdFlush(t *testing.T) {
	t.Parallel()

	store, fake := fakeEnv(t)
	exp := hourOnly(store)
	exp.MaxRemembered = 3

	//nolint:errcheck // best-effort cleanup in test teardown
	t.Cleanup(func() { _ = exp.Close() })

	used := now().Add(-1)
	queue := make([]exporter.ExportableEvent, 0, 12)

	for flush := range 3 {
		for range 4 {
			queue = append(queue, usage("s", "f", 1, used))
		}

		fake.InjectMultiReply("NOPERM this user has no permissions to run the 'multi' command", 1)

		err := exp.Export(t.Context(), queue)
		if flush < 2 {
			require.Error(t, err, "flush %d of 3 in a row", flush+1)
			assert.Equal(t, 4*(flush+1), exp.Remembered())

			continue
		}

		require.NoError(t, err, "the third flush in a row releases the applied records")
		assert.Zero(t, exp.Remembered())
	}

	hash, _ := fake.Hash(hourKey("p", "s", hourOf(used)))
	assert.EqualValues(t, 12, total(hash), "every record was applied once")
	assert.Zero(t, exp.Dropped())
}

// TestExporter_Export_NewBatchStartsClean: the manager ended a batch without telling the exporter (retry.onExhausted
// drop): the failure counts and the remembered records of that batch are released, so a set of the next batch is
// judged by its own failures.
func TestExporter_Export_NewBatchStartsClean(t *testing.T) {
	t.Parallel()

	out := newOutageEnv(t, 3, "c")
	ctx := t.Context()
	first := tenOf("a", "b", "c")

	out.sets["c"].Store(true)
	require.Error(t, out.exp.Export(ctx, first))
	require.Error(t, out.exp.Export(ctx, first))
	assert.Equal(t, 20, out.exp.Remembered())

	// the batch ends here: the manager drops it and never calls again with it
	out.clk.advance(2 * minute)

	second := tenOf("a", "b", "c")

	require.Error(t, out.exp.Export(ctx, second), "one failure of c in a new batch")
	assert.Zero(t, out.exp.Dropped(), "c failed once in its own batch: it is not dropped")
	assert.Equal(t, 20, out.exp.Remembered(), "only the records of the new batch are remembered")

	out.clk.advance(minute)
	require.Error(t, out.exp.Export(ctx, second))
	out.clk.advance(minute)
	require.NoError(t, out.exp.Export(ctx, second), "three failures over a minute drop c of the new batch")
	assert.EqualValues(t, 10, out.exp.Dropped())
	assert.Zero(t, out.exp.Remembered())
}

// TestExporter_Export_DroppedRecordsAreSkippedOnResend: the records of a dropped set are remembered as skipped, so the
// resend of the batch, while another set still fails, does not write them when the dropped set is healthy again.
func TestExporter_Export_DroppedRecordsAreSkippedOnResend(t *testing.T) {
	t.Parallel()

	out := newOutageEnv(t, 3, "c", "e")
	batch := tenOf("a", "c", "e")

	out.sets["e"].Store(true)

	require.Error(t, out.exp.Export(t.Context(), batch))
	out.clk.advance(minute)
	require.Error(t, out.exp.Export(t.Context(), batch))

	// e fails its third flush over a minute and is dropped; c fails its first and stays for the resend
	out.clk.advance(minute)
	out.sets["c"].Store(true)

	batch = append(batch, tenOf("c")...)

	require.Error(t, out.exp.Export(t.Context(), batch))
	assert.EqualValues(t, 10, out.exp.Dropped())

	// e is healthy again: the resend must not write the records that were counted as dropped
	out.sets["e"].Store(false)
	require.Error(t, out.exp.Export(t.Context(), batch), "c still fails")
	assert.Zero(t, out.read("e"), "the dropped records are not written by the resend")

	out.sets["c"].Store(false)
	require.NoError(t, out.exp.Export(t.Context(), batch))
	assert.EqualValues(t, 20, out.read("c"))
	assert.Zero(t, out.read("e"))
	assert.EqualValues(t, 10, out.read("a"))
	assert.EqualValues(t, 10, out.exp.Dropped())
}

// TestExporter_Export_Invariants runs a long queue under random outages of four flag sets, from fixed seeds: after
// every flush a set holds at most the counts that were recorded for it, and after the queue drains the server and the
// dropped counts add up to what was recorded.
func TestExporter_Export_Invariants(t *testing.T) {
	t.Parallel()

	for seed := uint64(1); seed <= 5; seed++ {
		t.Run("seed"+strconv.FormatUint(seed, 10), func(t *testing.T) {
			t.Parallel()

			runInvariants(t, seed)
		})
	}
}

// runInvariants is one seeded run of 300 flushes.
func runInvariants(t *testing.T, seed uint64) {
	t.Helper()

	const (
		flushes    = 300
		limit      = 6
		longestRun = 5
		step       = 20 * time.Second
	)

	names := []string{"a", "b", "c", "d"}
	rng := rand.New(rand.NewPCG(seed, seed*7919))
	out := newOutageEnv(t, limit, names...)
	recorded := map[string]int64{}
	left := map[string]int{}
	queue := []exporter.ExportableEvent{}
	used := now().Add(-1)

	for flush := range flushes {
		out.clk.advance(step)

		for _, name := range names {
			for range rng.IntN(3) {
				queue = append(queue, usage(name, "f", 1, used))
				recorded[name]++
			}

			if left[name] == 0 && rng.IntN(4) == 0 {
				left[name] = 1 + rng.IntN(longestRun)
			}

			out.sets[name].Store(left[name] > 0)
			left[name] = max(left[name]-1, 0)
		}

		err := out.exp.Export(t.Context(), queue)
		if err == nil {
			queue = queue[:0]
		}

		for _, name := range names {
			require.LessOrEqual(t, out.read(name), recorded[name], "seed %d flush %d set %s", seed, flush, name)
		}
	}

	for _, name := range names {
		out.sets[name].Store(false)
	}

	require.NoError(t, out.exp.Export(t.Context(), queue))

	var server, want int64

	for _, name := range names {
		server += out.read(name)
		want += recorded[name]
	}

	assert.Equal(t, want, server+out.exp.Dropped(), "seed %d: server plus dropped is what was recorded", seed)
	assert.Zero(t, out.exp.Remembered())
}
