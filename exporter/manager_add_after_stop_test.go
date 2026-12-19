package exporter_test

import (
	"testing"
	"time"

	"github.com/stretchr/testify/assert"
	"github.com/stretchr/testify/require"

	"github.com/blackbirdworks/semaphore/exporter"
)

// After Stop no exporter is called, whichever way the events come in: AddEvent (the flush runs in the caller) and
// QueueEvents (the flush runs in the background) agree.
func TestManager_NoExportAfterStop(t *testing.T) {
	t.Parallel()

	tests := []struct {
		add  func(mgr exporter.Manager[*exporter.FeatureEvent], events []*exporter.FeatureEvent)
		name string
	}{
		{
			name: "AddEvent",
			add: func(mgr exporter.Manager[*exporter.FeatureEvent], events []*exporter.FeatureEvent) {
				for _, event := range events {
					mgr.AddEvent(event)
				}
			},
		},
		{
			name: "QueueEvents",
			add: func(mgr exporter.Manager[*exporter.FeatureEvent], events []*exporter.FeatureEvent) {
				mgr.QueueEvents(events)
			},
		},
	}

	for _, tt := range tests {
		t.Run(tt.name, func(t *testing.T) {
			t.Parallel()

			exp := newHungExporter(true, false)
			mgr := exporter.NewManager[*exporter.FeatureEvent](
				[]exporter.Config{{Exporter: exp, MaxEventInMemory: 2, FlushInterval: time.Hour}}, time.Hour, nil,
			)

			require.NoError(t, mgr.Stop(t.Context()))

			// more events than the flush threshold: before the fix the threshold ran an export in the caller
			tt.add(mgr, []*exporter.FeatureEvent{{Key: "a"}, {Key: "b"}, {Key: "c"}, {Key: "d"}})

			assert.Zero(t, exp.calls.Load(), "a stopped manager calls no exporter")
		})
	}
}
