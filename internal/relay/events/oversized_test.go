package events_test

import (
	"context"
	"strconv"
	"strings"
	"testing"

	"github.com/stretchr/testify/assert"
	"github.com/stretchr/testify/require"

	"github.com/blackbirdworks/semaphore/exporter"
	"github.com/blackbirdworks/semaphore/internal/relay/events"
)

// TestDispatcher_Collect_Oversized: an event with a field over its bound is dropped whole and counted under its own
// reason (never cut: a cut user key would attribute the usage to another user), and the events within the bounds
// still reach the exporters. The count is what /info and the metric show.
func TestDispatcher_Collect_Oversized(t *testing.T) {
	t.Parallel()

	feature := func(mutate func(*exporter.FeatureEvent)) exporter.ExportableEvent {
		event := ev(1)
		mutate(event)

		return event
	}

	manyKeys := func(count int) map[string]any {
		out := make(map[string]any, count)
		for i := range count {
			out["k"+strconv.Itoa(i)] = "v"
		}

		return out
	}

	tests := []struct {
		event         exporter.ExportableEvent
		name          string
		wantAccepted  bool
		wantOversized uint64
	}{
		{
			name:         "user key at the limit",
			wantAccepted: true,
			event: feature(
				func(e *exporter.FeatureEvent) { e.UserKey = strings.Repeat("u", exporter.MaxUserKeyBytes) },
			),
		},
		{
			name:          "user key one byte over",
			wantOversized: 1,
			event: feature(
				func(e *exporter.FeatureEvent) { e.UserKey = strings.Repeat("u", exporter.MaxUserKeyBytes+1) },
			),
		},
		{name: "user key of 1 MiB", wantOversized: 1,
			event: feature(func(e *exporter.FeatureEvent) { e.UserKey = strings.Repeat("u", 1<<20) })},
		{name: "metadata at the key limit", wantAccepted: true,
			event: feature(func(e *exporter.FeatureEvent) { e.Metadata = manyKeys(exporter.MaxEventMapKeys) })},
		{name: "metadata one key over", wantOversized: 1,
			event: feature(func(e *exporter.FeatureEvent) { e.Metadata = manyKeys(exporter.MaxEventMapKeys + 1) })},
		{name: "metadata string at the limit", wantAccepted: true,
			event: feature(func(e *exporter.FeatureEvent) {
				e.Metadata = map[string]any{"a": strings.Repeat("v", exporter.MaxEventStringBytes)}
			})},
		{name: "metadata string one byte over", wantOversized: 1,
			event: feature(func(e *exporter.FeatureEvent) {
				e.Metadata = map[string]any{"a": strings.Repeat("v", exporter.MaxEventStringBytes+1)}
			})},
		{name: "metadata nested string over", wantOversized: 1,
			event: feature(func(e *exporter.FeatureEvent) {
				e.Metadata = map[string]any{
					"a": map[string]any{"b": strings.Repeat("v", exporter.MaxEventStringBytes+1)},
				}
			})},
		{name: "metadata nested two levels", wantAccepted: true,
			event: feature(func(e *exporter.FeatureEvent) {
				e.Metadata = map[string]any{"a": map[string]any{"b": map[string]any{"c": "v"}}}
			})},
		{name: "metadata nested too deep", wantOversized: 1,
			event: feature(func(e *exporter.FeatureEvent) {
				e.Metadata = map[string]any{"a": map[string]any{"b": map[string]any{"c": map[string]any{"d": "v"}}}}
			})},
	}

	for _, tt := range tests {
		t.Run(tt.name, func(t *testing.T) {
			t.Parallel()

			fac := newFactory()
			disp := startDispatcher(t, fac, &events.DispatcherConfig{})

			_, err := disp.Apply(context.Background(), defs("a"))
			require.NoError(t, err)

			assert.Equal(t, tt.wantAccepted, disp.Collect(tt.event))

			status := disp.Status()
			assert.Equal(t, tt.wantOversized, status.Queue.Dropped.Oversized)
			assert.Equal(t, tt.wantOversized, status.Queue.Dropped.Total())

			_, err = disp.Shutdown(bounded(t))
			require.NoError(t, err)

			wantReceived := 0
			if tt.wantAccepted {
				wantReceived = 1
			}

			assert.Len(t, fac.of("a", 0).got(), wantReceived)
		})
	}
}
