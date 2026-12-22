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
	"github.com/blackbirdworks/semaphore/testhelpers/valkeyfake"
)

// markerTTL is the lifetime of an idempotency marker, written out here: two hours.
const markerTTL = 2 * time.Hour

// blindReads is a client whose reads (the one command it sends with Do) fail like a connection that broke, while blind
// is set; the transactions (DoMulti) go through.
type blindReads struct {
	valkey.Client

	blind *atomic.Bool
}

// lostRig is an exporter over the fake with reads that a test can turn blind, and the clock of the exporter.
type lostRig struct {
	exp   *valkeyexporter.Exporter
	fake  *valkeyfake.Store
	blind *atomic.Bool
	clk   *stepClock
}

func (c blindReads) Do(ctx context.Context, cmd valkey.Completed) valkey.ValkeyResult {
	if c.blind.Load() {
		dead, cancel := context.WithCancel(ctx)
		cancel()

		return c.Client.Do(dead, cmd)
	}

	return c.Client.Do(ctx, cmd)
}

func lostEnv(t *testing.T) lostRig {
	t.Helper()

	store, fake := fakeEnv(t)
	blind := &atomic.Bool{}
	clk := &stepClock{}

	exp := hourOnly(env{dial: func() (valkey.Client, error) {
		client, err := store.dial()
		if err != nil {
			return nil, err
		}

		return blindReads{Client: client, blind: blind}, nil
	}})
	exp.Now = clk.now

	//nolint:errcheck // best-effort cleanup in test teardown
	t.Cleanup(func() { _ = exp.Close() })

	return lostRig{exp: exp, fake: fake, blind: blind, clk: clk}
}

func held(fake *valkeyfake.Store, set string) int64 {
	hash, _ := fake.Hash(hourKey("p", set, hourOf(now().Add(-time.Minute))))

	return total(hash)
}

func markers(fake *valkeyfake.Store) map[string]valkeyfake.Entry {
	out := map[string]valkeyfake.Entry{}

	for key, entry := range fake.Snapshot() {
		if strings.Contains(key, "}:m:") {
			out[key] = entry
		}
	}

	return out
}

func reads(fake *valkeyfake.Store) int {
	count := 0

	for _, cmd := range fake.Commands() {
		if strings.HasPrefix(cmd, "GET ") {
			count++
		}
	}

	return count
}

// TestExporter_Export_LostAnswer: the answer of EXEC is lost. The repeat asks for the marker the transaction wrote:
// present means the server applied the set (it is not sent again, not dropped), absent means it did not (it is sent
// once). A refusal of the server is no lost answer and costs no read.
func TestExporter_Export_LostAnswer(t *testing.T) {
	t.Parallel()

	tests := []struct {
		inject      func(fake *valkeyfake.Store)
		name        string
		wantReads   int
		wantMarkers int
	}{
		{
			name:        "lost after the server applied it",
			inject:      func(fake *valkeyfake.Store) { fake.InjectLostExec(true, 0) },
			wantReads:   1,
			wantMarkers: 1,
		},
		{
			name:        "lost before the server ran it",
			inject:      func(fake *valkeyfake.Store) { fake.InjectLostExec(false, 0) },
			wantReads:   1,
			wantMarkers: 1,
		},
		{
			name:        "a refusal of the server is repeated without a read",
			inject:      func(fake *valkeyfake.Store) { fake.InjectQueueReply("LOADING x", 0) },
			wantReads:   0,
			wantMarkers: 1,
		},
	}

	for _, tt := range tests {
		t.Run(tt.name, func(t *testing.T) {
			t.Parallel()

			rig := lostEnv(t)
			exp, fake := rig.exp, rig.fake
			used := now().Add(-time.Minute)

			tt.inject(fake)

			require.NoError(t, exp.Export(t.Context(), []exporter.ExportableEvent{usage("s", "a", 5, used)}))

			assert.EqualValues(t, 5, held(fake, "s"), "the set is on the server once")
			assert.Zero(t, exp.Dropped())
			assert.Equal(t, tt.wantReads, reads(fake), "reads of the marker")

			found := markers(fake)
			require.Len(t, found, tt.wantMarkers)

			for key, entry := range found {
				assert.Contains(t, key, "{s}", "the marker is in the slot of its flag set")
				assert.Equal(t, now().Add(markerTTL).Unix(), entry.ExpireAt, "the marker expires")
				assert.NotEmpty(t, entry.Text, "the marker holds the id of the transaction")
			}
		})
	}
}

// TestExporter_Export_MarkerReadFails: the answer is lost after the server applied the set and the read of the marker
// fails too. The set is kept for the next flush, not sent again blindly; the next flush finds the marker and delivers
// nothing more.
func TestExporter_Export_MarkerReadFails(t *testing.T) {
	t.Parallel()

	rig := lostEnv(t)
	exp, fake, blind, clk := rig.exp, rig.fake, rig.blind, rig.clk
	events := []exporter.ExportableEvent{usage("s", "a", 5, now().Add(-time.Minute))}

	fake.InjectLostExec(true, 0)
	blind.Store(true)

	require.ErrorIs(t, exp.Export(t.Context(), events), valkeyexporter.ErrBatch)
	assert.EqualValues(t, 5, held(fake, "s"), "applied once, and not repeated while the outcome is unknown")

	blind.Store(false)
	clk.advance(time.Second)

	require.NoError(t, exp.Export(t.Context(), events), "the marker is there: delivered")
	assert.EqualValues(t, 5, held(fake, "s"))
	assert.Zero(t, exp.Dropped())
	assert.Zero(t, exp.Remembered(), "the batch ended")
}

// TestExporter_Export_MarkerAbsentAfterReadFailure: the answer is lost before the server ran the set and the first read
// fails; the next flush finds no marker and sends the set once.
func TestExporter_Export_MarkerAbsentAfterReadFailure(t *testing.T) {
	t.Parallel()

	rig := lostEnv(t)
	exp, fake, blind, clk := rig.exp, rig.fake, rig.blind, rig.clk
	events := []exporter.ExportableEvent{usage("s", "a", 5, now().Add(-time.Minute))}

	fake.InjectLostExec(false, 0)
	blind.Store(true)

	require.ErrorIs(t, exp.Export(t.Context(), events), valkeyexporter.ErrBatch)
	assert.Zero(t, held(fake, "s"))

	blind.Store(false)
	clk.advance(time.Second)

	require.NoError(t, exp.Export(t.Context(), events))
	assert.EqualValues(t, 5, held(fake, "s"), "sent once")
	assert.Zero(t, exp.Dropped())
}

// TestExporter_Export_CapWithUnconfirmedSet: a set whose answer was lost and whose marker cannot be read fails three
// flushes over a minute and is dropped at the cap. Dropped says so, the warning names how many dropped sets were
// unconfirmed, and the server holds the set (it was applied).
func TestExporter_Export_CapWithUnconfirmedSet(t *testing.T) {
	t.Parallel()

	rig := lostEnv(t)
	exp, fake, blind, clk := rig.exp, rig.fake, rig.blind, rig.clk
	exp.MaxRemembered = 3
	logger, logs := slogutil.NewObserver(-8)
	ctx := logctx.With(t.Context(), logger)
	batch := tenOf("a", "b", "c")

	// the transactions run in the order a, b, c
	fake.InjectLostExec(true, 2)
	blind.Store(true)

	for flush := range 3 {
		if flush > 0 {
			clk.advance(time.Minute)
		}

		err := exp.Export(ctx, batch)
		if flush < 2 {
			require.ErrorIs(t, err, valkeyexporter.ErrBatch, "flush %d", flush)
		} else {
			require.NoError(t, err, "the set is dropped and the batch ends")
		}
	}

	assert.EqualValues(t, 10, exp.Dropped())
	assert.EqualValues(t, 10, held(fake, "c"), "the dropped set was applied: Dropped is not a promise of absence")

	warned := logs.FilterMessageSnippet("drops the counts of flag sets")
	require.Equal(t, 1, warned.Len())
	assert.EqualValues(t, 1, warned.All()[0].ContextMap()["unconfirmed_sets"])
}

// TestExporter_Export_NewBatchAfterDelivery: after a set was delivered by its marker, a new batch of the same set is
// sent with a marker of its own and counted.
func TestExporter_Export_NewBatchAfterDelivery(t *testing.T) {
	t.Parallel()

	rig := lostEnv(t)
	exp, fake := rig.exp, rig.fake
	used := now().Add(-time.Minute)

	fake.InjectLostExec(true, 0)

	require.NoError(t, exp.Export(t.Context(), []exporter.ExportableEvent{usage("s", "a", 5, used)}))
	require.NoError(t, exp.Export(t.Context(), []exporter.ExportableEvent{usage("s", "a", 5, used)}))

	assert.EqualValues(t, 10, held(fake, "s"), "two batches, each once")
	assert.Len(t, markers(fake), 1, "one marker for the flag set, whatever the number of batches")
	assert.Equal(t, 1, reads(fake), "the second batch needed no read")
}

// TestExporter_Export_EvictedSetForgetsItsMarker: a set whose records left the queue is not asked about.
func TestExporter_Export_EvictedSetForgetsItsMarker(t *testing.T) {
	t.Parallel()

	rig := lostEnv(t)
	exp, fake, blind := rig.exp, rig.fake, rig.blind
	used := now().Add(-time.Minute)

	fake.InjectLostExec(true, 0)
	blind.Store(true)

	require.Error(
		t,
		exp.Export(t.Context(), []exporter.ExportableEvent{usage("s", "a", 5, used), usage("t", "a", 1, used)}),
	)
	blind.Store(false)

	// s left the queue: only t is sent now
	require.NoError(t, exp.Export(t.Context(), []exporter.ExportableEvent{usage("t", "a", 1, used)}))
	assert.Zero(t, reads(fake), "no read for a set that is gone")
}

// TestExporter_Export_StaleMarkerNotReadForANewBatch: the manager ends a batch whose marker was never read (the retry
// dropped it, an empty export follows). The next batch of the same set brings new records: it is sent as it is, and no
// read of the old marker is made.
func TestExporter_Export_StaleMarkerNotReadForANewBatch(t *testing.T) {
	t.Parallel()

	rig := lostEnv(t)
	exp, fake, blind := rig.exp, rig.fake, rig.blind
	used := now().Add(-time.Minute)

	fake.InjectLostExec(true, 0)
	blind.Store(true)

	require.Error(t, exp.Export(t.Context(), []exporter.ExportableEvent{usage("s", "a", 5, used)}))
	blind.Store(false)

	// the manager ended that batch without a call
	require.NoError(t, exp.Export(t.Context(), nil))
	require.NoError(t, exp.Export(t.Context(), []exporter.ExportableEvent{usage("s", "a", 3, used)}))

	assert.EqualValues(t, 8, held(fake, "s"), "the new batch counted once")
	assert.Zero(t, reads(fake), "the marker of the ended batch was forgotten, not read")
	assert.Zero(t, exp.Dropped())
}
