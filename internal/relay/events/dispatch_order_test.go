package events_test

import (
	"context"
	"sync"
	"testing"
	"time"

	"github.com/stretchr/testify/assert"
	"github.com/stretchr/testify/require"

	"github.com/blackbirdworks/semaphore/exporter"
	"github.com/blackbirdworks/semaphore/internal/relay/events"
)

// orderRecorder is an engine exporter that keeps the keys of the events in the order it is given them.
type orderRecorder struct {
	keys []string
	mu   sync.Mutex
}

func (*orderRecorder) IsBulk() bool { return true }

func (o *orderRecorder) Export(_ context.Context, batch []exporter.ExportableEvent) error {
	o.mu.Lock()
	defer o.mu.Unlock()

	for _, event := range batch {
		if feature, ok := event.(*exporter.FeatureEvent); ok {
			o.keys = append(o.keys, feature.Key)
		}
	}

	return nil
}

func (o *orderRecorder) got() []string {
	o.mu.Lock()
	defer o.mu.Unlock()

	return append([]string(nil), o.keys...)
}

// hourlyConfig is the config of an engine exporter that flushes only when its queue holds max events or at the end.
func hourlyConfig(maxInMemory int) exporter.Config {
	return exporter.Config{
		Exporter:         nil,
		Now:              nil,
		FlushInterval:    time.Hour,
		MaxEventInMemory: int64(maxInMemory),
		MaxQueuedEvents:  0,
		MaxBytes:         0,
		MaxFlushBackoff:  0,
		RetryMaxElapsed:  0,
	}
}

// The Kafka exporter page says "the key is the user key of the event, so the events of one user keep their order in
// one partition". That only holds when the exporter is given the events of one user in the order they were collected:
// one request goroutine collects the events of one user one after the other, and the exporter must see them in that
// order.
func TestDispatcher_EventsOfOneUserKeepTheirOrder(t *testing.T) {
	t.Parallel()

	tests := []struct {
		name   string
		events int
	}{
		{name: "a few events", events: 50},
		{name: "many events", events: 5000},
	}

	for _, tt := range tests {
		t.Run(tt.name, func(t *testing.T) {
			t.Parallel()

			sink := &orderRecorder{}
			disp := newDispatcher(t, &events.DispatcherConfig{})
			require.NoError(t, disp.Start(context.Background()))

			expDef := events.NewExporterDef(&events.ExporterDefParams{
				Name: "a", Kind: kindFile, Identity: "v1", Exporter: sink,
				Config: hourlyConfig(100000),
			})

			_, err := disp.Apply(context.Background(), []events.ExporterDef{expDef})
			require.NoError(t, err)

			want := make([]string, 0, tt.events)

			for i := range tt.events {
				event := ev(i)
				event.UserKey = "u1"
				want = append(want, event.Key)

				require.True(t, disp.Collect(event))
			}

			_, err = disp.Shutdown(bounded(t))
			require.NoError(t, err)

			got := sink.got()
			require.Len(t, got, tt.events, "every event is exported")

			swapped := 0

			for i := range got {
				if got[i] != want[i] {
					swapped++
				}
			}

			assert.Zero(t, swapped, "events of one user that the exporter got out of the order they were collected in")
		})
	}
}
