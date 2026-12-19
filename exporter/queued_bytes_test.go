package exporter_test

import (
	"context"
	"strconv"
	"strings"
	"testing"
	"time"

	"github.com/stretchr/testify/assert"
	"github.com/stretchr/testify/require"

	"github.com/blackbirdworks/semaphore/exporter"
)

// nested builds a value nested five levels with 200 keys at the deepest level.
func nested() map[string]any {
	leaf := make(map[string]any, 200)
	for i := range 200 {
		leaf["k"+strconv.Itoa(1000+i)] = "vvvv"
	}

	return map[string]any{"a": map[string]any{"b": map[string]any{"c": map[string]any{"d": leaf}}}}
}

// TestManager_QueuedBytes: the value of a flag comes from the flag file of the operator, so an event is never dropped
// for it, but the byte budget counts it: the bytes held grow by at least the size of the value, and they are back to
// zero once the events were flushed.
func TestManager_QueuedBytes(t *testing.T) {
	t.Parallel()

	tests := []struct {
		value    any
		name     string
		wantMore int64
	}{
		{name: "string of 2,000 characters", value: strings.Repeat("v", 2000), wantMore: 2000},
		{name: "string of 100,000 characters", value: strings.Repeat("v", 100000), wantMore: 100000},
		{name: "five levels with 200 keys", value: nested(), wantMore: 200 * (4 + 4)},
	}

	for _, tt := range tests {
		t.Run(tt.name, func(t *testing.T) {
			t.Parallel()

			held := &heldExporter{release: make(chan struct{})}
			mgr := exporter.NewManager[exporter.ExportableEvent]([]exporter.Config{{
				Exporter: held, FlushInterval: time.Hour, MaxEventInMemory: 100000, MaxBytes: 0,
				Now:             nil,
				MaxQueuedEvents: 0,
				MaxFlushBackoff: 0,
				RetryMaxElapsed: 0,
			}}, 0, nil, exporter.WithFlushWaitBudget(time.Millisecond))
			mgr.Start()

			event := bytesEvent(firstFlagKey)
			require.True(t, exporter.WithinBounds(event))

			mgr.QueueEvents([]exporter.ExportableEvent{event})

			base := mgr.QueuedBytes()

			event = bytesEvent(firstFlagKey)
			event.Value = tt.value

			require.True(t, exporter.WithinBounds(event), "operator data never makes an event oversized")
			mgr.QueueEvents([]exporter.ExportableEvent{event})

			assert.GreaterOrEqual(t, mgr.QueuedBytes()-base, tt.wantMore, "the budget counts the value")

			close(held.release)
			require.NoError(t, mgr.Stop(context.Background()))

			assert.Zero(t, mgr.QueuedBytes(), "nothing is held after the flush")
		})
	}
}
