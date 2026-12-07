package valkeyexporter_test

import (
	"testing"
	"time"

	"github.com/stretchr/testify/assert"
	"github.com/stretchr/testify/require"

	"github.com/blackbirdworks/semaphore/exporter"
	"github.com/blackbirdworks/semaphore/exporter/valkeyexporter"
	"github.com/blackbirdworks/semaphore/testhelpers/valkeyfake"
)

// TestExporter_Export_RestOfAFrozenSetFails: a lost answer that the server applied, a marker that cannot be read, then
// a flush with one more record. The marker proves the frozen records delivered, so only the new record goes out; when
// that transaction fails, the second round of the same flush owes the new record and never the frozen ones.
func TestExporter_Export_RestOfAFrozenSetFails(t *testing.T) {
	t.Parallel()

	tests := []struct {
		inject func(fake *valkeyfake.Store)
		name   string
	}{
		{
			name:   "the rest is refused cleanly",
			inject: func(fake *valkeyfake.Store) { fake.InjectQueueReply("LOADING the dataset is loading", 0) },
		},
		{
			name:   "the rest is lost and the server applied it",
			inject: func(fake *valkeyfake.Store) { fake.InjectLostExec(true, 0) },
		},
		{
			name:   "the rest is lost and the server did not apply it",
			inject: func(fake *valkeyfake.Store) { fake.InjectLostExec(false, 0) },
		},
	}

	for _, tt := range tests {
		t.Run(tt.name, func(t *testing.T) {
			t.Parallel()

			rig := lostEnv(t)
			exp, fake, blind, clk := rig.exp, rig.fake, rig.blind, rig.clk
			used := now().Add(-time.Minute)
			first := usage("s", "a", 5, used)

			fake.InjectLostExec(true, 0)
			blind.Store(true)

			require.ErrorIs(t, exp.Export(t.Context(), []exporter.ExportableEvent{first}), valkeyexporter.ErrBatch)

			events := []exporter.ExportableEvent{first, usage("s", "a", 3, used)}

			blind.Store(false)
			tt.inject(fake)
			clk.advance(time.Second)

			require.NoError(t, exp.Export(t.Context(), events))

			assert.EqualValues(t, 8, held(fake, "s"), "every count is on the server once")
			assert.Zero(t, exp.Dropped())
			assert.Zero(t, exp.Remembered(), "the batch ended")
		})
	}
}
