package valkeyexporter_test

import (
	"testing"
	"time"

	"github.com/stretchr/testify/assert"
	"github.com/stretchr/testify/require"

	"github.com/blackbirdworks/semaphore/exporter"
	"github.com/blackbirdworks/semaphore/exporter/valkeyexporter"
)

// TestExporter_Export_OldFrozenAttempt: a lost answer whose marker cannot be read, then the marker read works again
// after some time. An absent marker settles "not delivered" only while the marker could still be alive: for an older
// attempt the marker may have expired after the server applied it, so the counts are not sent again and are reported
// in Dropped, and a marker that is present proves delivery at any age.
func TestExporter_Export_OldFrozenAttempt(t *testing.T) {
	t.Parallel()

	tests := []struct {
		name        string
		wait        time.Duration
		applied     bool
		wantHeld    int64
		wantDropped int64
	}{
		{name: "young and absent: sent again", wait: 10 * time.Minute, applied: false, wantHeld: 5},
		{name: "old and absent: not sent again", wait: 90 * time.Minute, applied: false, wantHeld: 0, wantDropped: 5},
		{name: "old and present: delivered, not dropped", wait: 90 * time.Minute, applied: true, wantHeld: 5},
	}

	for _, tt := range tests {
		t.Run(tt.name, func(t *testing.T) {
			t.Parallel()

			rig := lostEnv(t)
			exp, fake, blind, clk := rig.exp, rig.fake, rig.blind, rig.clk
			events := []exporter.ExportableEvent{usage("s", "a", 5, now().Add(-time.Minute))}

			fake.InjectLostExec(tt.applied, 0)
			blind.Store(true)

			require.ErrorIs(t, exp.Export(t.Context(), events), valkeyexporter.ErrBatch)

			blind.Store(false)
			clk.advance(tt.wait)

			require.NoError(t, exp.Export(t.Context(), events))

			assert.Equal(t, tt.wantHeld, held(fake, "s"))
			assert.Equal(t, tt.wantDropped, exp.Dropped())
			assert.Zero(t, exp.Remembered(), "the batch ended")
		})
	}
}
