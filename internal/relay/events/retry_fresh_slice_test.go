package events_test

import (
	"context"
	"errors"
	"sync"
	"testing"
	"time"

	"github.com/stretchr/testify/assert"
	"github.com/stretchr/testify/require"

	"github.com/blackbirdworks/semaphore/exporter"
	"github.com/blackbirdworks/semaphore/internal/relay/events"
)

var errOwnerFirstAttempt = errors.New("the first attempt fails")

// owningExporter uses the slice of a call as its own, which the port allows ("the slice belongs to the exporter after
// the call"): it keeps the keys it was given, then empties the slice. It fails the first call.
type owningExporter struct {
	first []exporter.ExportableEvent
	calls [][]string
	mu    sync.Mutex
}

func (*owningExporter) IsBulk() bool { return true }

func (o *owningExporter) Export(_ context.Context, batch []exporter.ExportableEvent) error {
	o.mu.Lock()
	defer o.mu.Unlock()

	seen := make([]string, 0, len(batch))

	for _, event := range batch {
		if feature, ok := event.(*exporter.FeatureEvent); ok {
			seen = append(seen, feature.Key)
		} else {
			seen = append(seen, "<gone>")
		}
	}

	o.calls = append(o.calls, seen)

	if len(o.calls) == 1 {
		o.first = batch
		// the slice is the exporter's: it empties it
		clear(batch)

		return errOwnerFirstAttempt
	}

	return nil
}

func (o *owningExporter) seen() [][]string {
	o.mu.Lock()
	defer o.mu.Unlock()

	return o.calls
}

// The port of the exporter says that the slice of a call belongs to the exporter and that "the caller builds a fresh
// slice for every call and for every retry". The retry of the pipeline must hand the events again in a slice of its
// own: an exporter that used the first slice as its own must still get every event on the retry.
func TestDispatcher_RetryHandsAFreshSlice(t *testing.T) {
	t.Parallel()

	tests := []struct {
		name     string
		events   int
		wantKeys []string
	}{
		{name: "one event", events: 1, wantKeys: []string{ev(0).Key}},
		{name: "three events", events: 3, wantKeys: []string{ev(0).Key, ev(1).Key, ev(2).Key}},
	}

	for _, tt := range tests {
		t.Run(tt.name, func(t *testing.T) {
			t.Parallel()

			tim := newTimers(true)
			sink := &owningExporter{}
			disp := newDispatcher(t, &events.DispatcherConfig{
				After: tim.after, Now: tim.now, Rand: halfRand, NewManager: storeManagers(),
			})
			require.NoError(t, disp.Start(context.Background()))

			expDef := events.NewExporterDef(&events.ExporterDefParams{
				Name: "a", Kind: kindFile, Identity: "v1", Exporter: sink,
				Config: exporter.Config{FlushInterval: time.Hour, MaxEventInMemory: 1000},
			})
			expDef.Pipeline = events.Pipeline{Retry: events.RetryPolicy{
				MaxAttempts: 3, InitialBackoff: time.Millisecond, MaxBackoff: 10 * time.Millisecond,
			}}

			_, err := disp.Apply(context.Background(), []events.ExporterDef{expDef})
			require.NoError(t, err)

			for i := range tt.events {
				require.True(t, disp.Collect(ev(i)))
			}

			_, err = disp.Shutdown(bounded(t))
			require.NoError(t, err)

			calls := sink.seen()
			require.Len(t, calls, 2, "one failed attempt, one retry")
			assert.ElementsMatch(t, tt.wantKeys, calls[0])
			assert.ElementsMatch(t, tt.wantKeys, calls[1], "the retry carries every event, in a slice of its own")
		})
	}
}
