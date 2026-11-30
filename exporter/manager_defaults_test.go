package exporter_test

import (
	"testing"

	"github.com/stretchr/testify/assert"

	"github.com/blackbirdworks/semaphore/exporter"
)

type addRecorder struct {
	exporter.NoDrops

	got []*exporter.FeatureEvent
}

func (r *addRecorder) AddEvent(event *exporter.FeatureEvent) { r.got = append(r.got, event) }

func TestAddEach(t *testing.T) {
	t.Parallel()

	tests := []struct {
		name   string
		events []*exporter.FeatureEvent
	}{
		{name: "none"},
		{name: "in order", events: []*exporter.FeatureEvent{{Key: "a"}, {Key: "b"}, {Key: "c"}}},
	}

	for _, tt := range tests {
		t.Run(tt.name, func(t *testing.T) {
			t.Parallel()

			rec := &addRecorder{}
			exporter.AddEach(rec, tt.events)

			assert.Equal(t, tt.events, rec.got)
			assert.Zero(t, rec.DroppedEvents())
		})
	}
}
