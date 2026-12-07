package valkeyexporter_test

import (
	"testing"
	"time"

	"github.com/stretchr/testify/assert"
	"github.com/stretchr/testify/require"

	"github.com/blackbirdworks/semaphore/exporter"
	"github.com/blackbirdworks/semaphore/exporter/valkeyexporter"
	"github.com/blackbirdworks/semaphore/pkgs/logctx"
	"github.com/blackbirdworks/semaphore/testhelpers/slogutil"
)

// TestExporter_Export_AppendedRecordsAfterLostAnswer: a transaction is lost and the read of its marker fails. Before the
// next flush the event store holds more records of the same flag set, and hands back all of them. The marker proves the
// records of the transaction that wrote it and no others: the server ends with every count once, nothing is dropped.
func TestExporter_Export_AppendedRecordsAfterLostAnswer(t *testing.T) {
	t.Parallel()

	tests := []struct {
		name string
		// applied is whether the server ran the lost transaction.
		applied bool
		// blindFlushes is the number of flushes after the first that still cannot read the marker.
		blindFlushes int
		want         int64
	}{
		{name: "the marker is present: the appended record is sent once", applied: true, want: 8},
		{name: "the marker is absent: everything is sent once", applied: false, want: 8},
		{name: "the read keeps failing, then the marker is present", applied: true, blindFlushes: 2, want: 10},
		{name: "the read keeps failing, then the marker is absent", applied: false, blindFlushes: 2, want: 10},
	}

	for _, tt := range tests {
		t.Run(tt.name, func(t *testing.T) {
			t.Parallel()

			rig := lostEnv(t)
			exp, fake, blind, clk := rig.exp, rig.fake, rig.blind, rig.clk
			used := now().Add(-time.Minute)
			events := []exporter.ExportableEvent{usage("s", "a", 5, used)}

			fake.InjectLostExec(tt.applied, 0)
			blind.Store(true)

			require.ErrorIs(t, exp.Export(t.Context(), events), valkeyexporter.ErrBatch)

			for _, count := range []int64{3, 2}[:tt.blindFlushes] {
				events = append(events, usage("s", "a", count, used))

				clk.advance(time.Second)

				require.ErrorIs(t, exp.Export(t.Context(), events), valkeyexporter.ErrBatch)
			}

			if tt.blindFlushes == 0 {
				events = append(events, usage("s", "a", 3, used))
			}

			blind.Store(false)
			clk.advance(time.Second)

			require.NoError(t, exp.Export(t.Context(), events))

			assert.Equal(t, tt.want, held(fake, "s"), "every count is on the server once")
			assert.Zero(t, exp.Dropped())
			assert.Zero(t, exp.Remembered(), "the batch ended")
		})
	}
}

// TestExporter_Export_AppendedRecordsAtTheCap: a set with a frozen attempt whose marker cannot be read gets more records,
// and the cap ends it. Every record ends in one place: the counts of the set are in Dropped (the frozen part was applied
// and the warning says the outcome was never read), the other sets are on the server once.
func TestExporter_Export_AppendedRecordsAtTheCap(t *testing.T) {
	t.Parallel()

	rig := lostEnv(t)
	exp, fake, blind, clk := rig.exp, rig.fake, rig.blind, rig.clk
	exp.MaxRemembered = 3
	logger, logs := slogutil.NewObserver(-8)
	ctx := logctx.With(t.Context(), logger)
	used := now().Add(-time.Minute)
	batch := append(tenOf("a", "b"), usage("c", "f", 5, used))

	// the transactions run in the order a, b, c
	fake.InjectLostExec(true, 2)
	blind.Store(true)

	for flush := range 3 {
		if flush == 1 {
			batch = append(batch, usage("c", "f", 3, used))
		}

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

	assert.EqualValues(t, 8, exp.Dropped(), "the frozen part and the appended record")
	assert.EqualValues(t, 5, held(fake, "c"), "only the frozen part was ever sent")
	assert.EqualValues(t, 10, held(fake, "a"))
	assert.EqualValues(t, 10, held(fake, "b"))
	assert.Zero(t, exp.Remembered())

	warned := logs.FilterMessageSnippet("drops the counts of flag sets")
	require.Equal(t, 1, warned.Len())
	assert.EqualValues(t, 1, warned.All()[0].ContextMap()["unconfirmed_sets"])
}
