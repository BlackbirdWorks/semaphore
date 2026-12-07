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
		during      time.Duration
		applied     bool
		wantHeld    int64
		wantDropped int64
	}{
		{name: "young and absent: sent again", wait: 10 * time.Minute, applied: false, wantHeld: 5},
		// the bound is the TTL of the marker (2 h) less ten minutes of slack
		{name: "just under the bound and absent: sent again", wait: 110*time.Minute - time.Second, wantHeld: 5},
		{name: "just over the bound and absent: not sent again", wait: 110*time.Minute + time.Second, wantDropped: 5},
		{name: "old and absent: not sent again", wait: 3 * time.Hour, wantDropped: 5},
		{name: "old and present: delivered, not dropped", wait: 3 * time.Hour, applied: true, wantHeld: 5},
		{
			// the age is read after the GET: a read that returns past the bound is old, whatever the flush started at
			name: "young at the start, old after the read", wait: 100 * time.Minute, during: 20 * time.Minute,
			wantDropped: 5,
		},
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

			if tt.during > 0 {
				fake.Before("GET", func() { clk.advance(tt.during) })
			}

			require.NoError(t, exp.Export(t.Context(), events))

			assert.Equal(t, tt.wantHeld, held(fake, "s"))
			assert.Equal(t, tt.wantDropped, exp.Dropped())
			assert.Zero(t, exp.Remembered(), "the batch ended")
		})
	}
}

// TestExporter_Export_EvictedRecordsLeaveAnAttempt: the queue of the manager evicts a record of a frozen attempt. The
// manager counts that record itself, so the attempt must forget it: it is not sent again and not added to Dropped.
func TestExporter_Export_EvictedRecordsLeaveAnAttempt(t *testing.T) {
	t.Parallel()

	tests := []struct {
		name        string
		wait        time.Duration
		wantHeld    int64
		wantDropped int64
	}{
		{name: "young and absent: only the held record is sent", wait: 10 * time.Minute, wantHeld: 3},
		{name: "old and absent: only the held record is reported", wait: 3 * time.Hour, wantDropped: 3},
	}

	for _, tt := range tests {
		t.Run(tt.name, func(t *testing.T) {
			t.Parallel()

			rig := lostEnv(t)
			exp, fake, blind, clk := rig.exp, rig.fake, rig.blind, rig.clk
			first := usage("s", "a", 5, now().Add(-time.Minute))
			second := usage("s", "b", 3, now().Add(-time.Minute))

			fake.InjectLostExec(false, 0)
			blind.Store(true)

			both := []exporter.ExportableEvent{first, second}
			require.ErrorIs(t, exp.Export(t.Context(), both), valkeyexporter.ErrBatch)

			blind.Store(false)
			clk.advance(tt.wait)

			// the queue evicted the first record
			require.NoError(t, exp.Export(t.Context(), []exporter.ExportableEvent{second}))

			assert.Equal(t, tt.wantHeld, held(fake, "s"))
			assert.Equal(t, tt.wantDropped, exp.Dropped())
		})
	}
}
