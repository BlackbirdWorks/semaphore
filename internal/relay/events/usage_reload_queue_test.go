package events_test

import (
	"context"
	"path/filepath"
	"testing"
	"time"

	"github.com/stretchr/testify/assert"
	"github.com/stretchr/testify/require"

	"github.com/blackbirdworks/semaphore/exporter"
	"github.com/blackbirdworks/semaphore/internal/relay/events"
)

// A usage record that waits in the queue of the dispatcher when a reload replaces the set of exporters is handed to the
// set that is there when a worker takes it: an exporter of usage records of the new set gets it, and when the new set
// has none the record is counted as dropped (no_exporter) and not lost without a trace.
func TestRuntime_UsageRecordQueuedBeforeAReload(t *testing.T) {
	t.Parallel()

	usageExporter := func(dir string) string {
		return "  usage: {kind: file, outputDir: " + dir + ", format: json, flushInterval: 1h, eventType: usage}\n"
	}
	featureExporter := func(dir string) string {
		return "  features: {kind: file, outputDir: " + dir + ", format: json, flushInterval: 1h}\n"
	}

	tests := []struct {
		next        func(dir string) string
		name        string
		wantDropped uint64
		wantRecords int
	}{
		{name: "the new set has an exporter of usage records", next: usageExporter, wantRecords: 1},
		{name: "the new set has only an exporter of feature events", next: featureExporter, wantDropped: 1},
	}

	for _, tt := range tests {
		t.Run(tt.name, func(t *testing.T) {
			t.Parallel()

			root := t.TempDir()
			first, second := filepath.Join(root, "first"), filepath.Join(root, "second")
			rig := newUsageRuntime(t, usageExporter(first), 0)

			// the workers do not run yet: the record the tick queued waits until the set was replaced
			require.True(t, rig.runtime.Collect(exporter.NewUsageEvent(&exporter.UsageEventParams{
				FlagSet:     usageTenant,
				Key:         "a",
				Count:       3,
				LastUsed:    usageEpoch(),
				WindowStart: usageEpoch(),
				WindowEnd:   usageEpoch().Add(time.Second),
			})))

			cfg, _ := parseDoc(t, usageDoc+tt.next(second), nil)
			_, err := rig.runtime.Reload(context.Background(), events.SpecsFrom(cfg))
			require.NoError(t, err)

			require.NoError(t, rig.runtime.Start(context.Background(), nil))

			report, err := rig.runtime.Shutdown(bounded(t))
			require.NoError(t, err)

			assert.Empty(t, usageLines(t, first), "the exporter that left gets nothing late")
			assert.Len(t, usageLines(t, second), tt.wantRecords)
			assert.Equal(t, tt.wantDropped, report.Dropped.NoExporter, "a record no exporter takes is counted")
		})
	}
}
