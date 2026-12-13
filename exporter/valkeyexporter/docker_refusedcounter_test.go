//go:build docker

package valkeyexporter_test

import (
	"testing"
	"time"

	"github.com/stretchr/testify/assert"
	"github.com/stretchr/testify/require"

	"github.com/blackbirdworks/semaphore/exporter"
)

// A use is counted in an hourly and in a daily counter. On a real server a counter that holds a string refuses its
// HINCRBY (WRONGTYPE) inside EXEC, and the use is lost once whichever counter, or both, refused it.
func TestExporter_Export_RealServerRefusedCounterLosesTheUseOnce(t *testing.T) {
	t.Parallel()

	tests := []struct {
		name        string
		hourly      bool
		daily       bool
		wantDropped int64
	}{
		{name: "no counter refuses"},
		{name: "the hourly counter only", hourly: true, wantDropped: 4},
		{name: "the daily counter only", daily: true, wantDropped: 4},
		{name: "both counters", hourly: true, daily: true, wantDropped: 4},
	}

	for name, image := range servers() {
		for _, tt := range tests {
			t.Run(name+"/"+tt.name, func(t *testing.T) {
				t.Parallel()

				rig := newFaultRig(t, image)
				used := now().Add(-time.Minute)

				if tt.hourly {
					key := hourKey("p", "s", hourOf(used))
					require.NoError(
						t,
						rig.admin.Do(t.Context(), rig.admin.B().Set().Key(key).Value("x").Build()).Error(),
					)
				}

				if tt.daily {
					key := dayKey("p", "s", used.Truncate(24*time.Hour).Format("2006-01-02"))
					require.NoError(
						t,
						rig.admin.Do(t.Context(), rig.admin.B().Set().Key(key).Value("x").Build()).Error(),
					)
				}

				exp := rig.exporter("", "")
				exp.DailyRetention = 48 * time.Hour

				t.Cleanup(func() { assert.NoError(t, exp.Close()) })

				require.NoError(t, exp.Export(t.Context(), []exporter.ExportableEvent{usage("s", "f", 4, used)}))
				assert.Equal(t, tt.wantDropped, exp.Dropped())
			})
		}
	}
}
