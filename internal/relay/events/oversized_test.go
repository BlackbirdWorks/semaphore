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

	collect := (*events.Dispatcher).Collect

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
		// operator data (the flag file, not the client): never oversized, however large
		{name: "flag value string of 2,000", wantAccepted: true,
			event: feature(func(e *exporter.FeatureEvent) { e.Value = strings.Repeat("v", 2000) })},
		{name: "flag value string of 100,000", wantAccepted: true,
			event: feature(func(e *exporter.FeatureEvent) { e.Value = strings.Repeat("v", 100000) })},
		{name: "flag value nested five levels with 200 keys", wantAccepted: true,
			event: feature(func(e *exporter.FeatureEvent) {
				e.Value = map[string]any{
					"a": map[string]any{"b": map[string]any{"c": map[string]any{"d": manyKeys(200)}}},
				}
			})},
		// a failed evaluation carries the default value of the request: client data
		{name: "client default value of 100 KiB", wantOversized: 1,
			event: feature(func(e *exporter.FeatureEvent) { e.Default, e.Value = true, strings.Repeat("v", 100<<10) })},
		{name: "client default value small", wantAccepted: true,
			event: feature(func(e *exporter.FeatureEvent) { e.Default, e.Value = true, "fallback" })},
		{name: "kind of 4,096 bytes", wantOversized: 1,
			event: feature(func(e *exporter.FeatureEvent) { e.Kind = strings.Repeat("k", 4096) })},
		{name: "variation name of 2,000", wantAccepted: true,
			event: feature(func(e *exporter.FeatureEvent) { e.Variation = strings.Repeat("v", 2000) })},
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

			assert.Equal(t, tt.wantAccepted, collect(disp, tt.event))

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

// TestDispatcher_Status_QueuedBytes: the bytes the queue of an exporter holds are in the status and in the metric next
// to the queued events, so an operator sees how near the byte budget is.
func TestDispatcher_Status_QueuedBytes(t *testing.T) {
	t.Parallel()

	fac := newFactory()
	disp := startDispatcher(t, fac, &events.DispatcherConfig{})

	_, err := disp.Apply(context.Background(), defs("a"))
	require.NoError(t, err)

	fac.of("a", 0).queuedBytes.Store(12345)

	status := disp.Status()
	require.Len(t, status.Exporters, 1)
	assert.Equal(t, uint64(12345), status.Exporters[0].QueuedBytes)

	metrics := gather(t, disp)
	assert.Equal(
		t,
		12345,
		find(t, metrics["semaphore_exporter_queued_bytes"], map[string]string{labelExporter: "a"}).value,
	)

	fac.of("a", 0).queuedBytes.Store(0)
	assert.Zero(t, disp.Status().Exporters[0].QueuedBytes)

	_, err = disp.Shutdown(bounded(t))
	require.NoError(t, err)
}

// TestDispatcher_CollectClient_Oversized: the events of the data collector have every field chosen by the client, so
// the variation, the version, the source and the value are bounded as well (the flag file of the operator is not their
// source), and the drop is counted as oversized.
func TestDispatcher_CollectClient_Oversized(t *testing.T) {
	t.Parallel()

	tests := []struct {
		mutate        func(*exporter.FeatureEvent)
		name          string
		wantAccepted  bool
		wantOversized uint64
	}{
		{name: "small value", wantAccepted: true, mutate: func(e *exporter.FeatureEvent) { e.Value = "v" }},
		{name: "variation of 2,000", wantOversized: 1,
			mutate: func(e *exporter.FeatureEvent) { e.Variation = strings.Repeat("v", 2000) }},
		{name: "version of 2,000", wantOversized: 1,
			mutate: func(e *exporter.FeatureEvent) { e.Version = strings.Repeat("v", 2000) }},
		{name: "source of 2,000", wantOversized: 1,
			mutate: func(e *exporter.FeatureEvent) { e.Source = strings.Repeat("v", 2000) }},
		{name: "value string of 100,000", wantOversized: 1,
			mutate: func(e *exporter.FeatureEvent) { e.Value = strings.Repeat("v", 100000) }},
		{name: "kind of 4,096", wantOversized: 1,
			mutate: func(e *exporter.FeatureEvent) { e.Kind = strings.Repeat("k", 4096) }},
	}

	for _, tt := range tests {
		t.Run(tt.name, func(t *testing.T) {
			t.Parallel()

			fac := newFactory()
			disp := startDispatcher(t, fac, &events.DispatcherConfig{})

			_, err := disp.Apply(context.Background(), defs("a"))
			require.NoError(t, err)

			event := ev(1)
			tt.mutate(event)

			assert.Equal(t, tt.wantAccepted, disp.CollectClient(event))
			assert.Equal(t, tt.wantOversized, disp.Status().Queue.Dropped.Oversized)

			_, err = disp.Shutdown(bounded(t))
			require.NoError(t, err)
		})
	}
}
