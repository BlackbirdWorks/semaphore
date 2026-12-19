package exporter_test

import (
	"bytes"
	"context"
	"fmt"
	"log/slog"
	"strings"
	"sync"
	"testing"
	"time"

	"github.com/stretchr/testify/assert"
	"github.com/stretchr/testify/require"

	"github.com/blackbirdworks/semaphore/exporter"
)

// heldExporter holds every Export call until release is closed, like a slow or failing destination, and keeps what it
// was given.
type heldExporter struct {
	release chan struct{}
	mu      sync.Mutex
	got     int
}

func (*heldExporter) IsBulk() bool { return true }

func (h *heldExporter) Export(ctx context.Context, batch []exporter.ExportableEvent) error {
	select {
	case <-h.release:
	case <-ctx.Done():
		return fmt.Errorf("held export: %w", ctx.Err())
	}

	h.mu.Lock()
	h.got += len(batch)
	h.mu.Unlock()

	return nil
}

// TestNewManager_ByteBudget: an exporter that does not keep up never makes the manager hold more bytes than its
// budget, whatever the size of the events: the events past it are dropped and counted, and the ones that fit are
// still exported once the exporter recovers. It runs with no MaxBytes in the configuration: the budget is on by
// default.
func TestNewManager_ByteBudget(t *testing.T) {
	t.Parallel()

	const mib = 1 << 20

	tests := []struct {
		name          string
		maxBytes      int64
		events        int
		eventBytes    int
		wantMaxHeld   int64
		wantMinDroped int64
	}{
		{name: "default budget, 1 MiB keys", maxBytes: 0, events: 60, eventBytes: mib,
			wantMaxHeld: 2 * exporter.DefaultMaxBytes / mib, wantMinDroped: 60 - 2*exporter.DefaultMaxBytes/mib},
		{name: "own budget, 1 MiB keys", maxBytes: 4 * mib, events: 60, eventBytes: mib,
			wantMaxHeld: 8, wantMinDroped: 60 - 8},
		{name: "small events all fit", maxBytes: 0, events: 60, eventBytes: 10, wantMaxHeld: 60, wantMinDroped: 0},
	}

	for _, tt := range tests {
		t.Run(tt.name, func(t *testing.T) {
			t.Parallel()

			held := &heldExporter{release: make(chan struct{})}
			mgr := exporter.NewManager[exporter.ExportableEvent]([]exporter.Config{{
				Exporter: held, FlushInterval: time.Hour, MaxEventInMemory: 100000, MaxBytes: tt.maxBytes,
				Now:             nil,
				MaxQueuedEvents: 0,
				MaxFlushBackoff: 0,
				RetryMaxElapsed: 0,
			}}, 0, nil, exporter.WithFlushWaitBudget(time.Millisecond))
			mgr.Start()

			key := strings.Repeat("k", tt.eventBytes)
			for range tt.events {
				event := bytesEvent(firstFlagKey)
				event.UserKey = key

				mgr.QueueEvents([]exporter.ExportableEvent{event})
			}

			dropped := mgr.DroppedEvents()

			close(held.release)
			require.NoError(t, mgr.Stop(context.Background()))

			held.mu.Lock()
			defer held.mu.Unlock()

			assert.LessOrEqual(t, int64(held.got), tt.wantMaxHeld, "the exporter was handed no more than the budget")
			assert.GreaterOrEqual(t, dropped, tt.wantMinDroped, "what did not fit is counted as dropped")
			assert.Equal(t, int64(tt.events), int64(held.got)+dropped, "every event is exported or counted")
		})
	}
}

// TestNewManager_ByteLimitOfOneExporterOff: an exporter that turned its byte limit off (a negative MaxBytes) is not
// held to the budget of a sibling that has one: the shared queue has no byte cap then, and no event is dropped for
// bytes.
func TestNewManager_ByteLimitOfOneExporterOff(t *testing.T) {
	t.Parallel()

	held := &heldExporter{release: make(chan struct{})}
	sibling := &heldExporter{release: make(chan struct{})}
	mgr := exporter.NewManager[exporter.ExportableEvent]([]exporter.Config{
		{Exporter: held, FlushInterval: time.Hour, MaxEventInMemory: 100000, MaxBytes: -1,
			Now: nil, MaxQueuedEvents: 0, MaxFlushBackoff: 0, RetryMaxElapsed: 0},
		{Exporter: sibling, FlushInterval: time.Hour, MaxEventInMemory: 100000, MaxBytes: 1024,
			Now: nil, MaxQueuedEvents: 0, MaxFlushBackoff: 0, RetryMaxElapsed: 0},
	}, 0, nil, exporter.WithFlushWaitBudget(time.Millisecond))
	mgr.Start()

	for range 20 {
		event := bytesEvent(firstFlagKey)
		event.UserKey = strings.Repeat("k", 600)

		mgr.QueueEvents([]exporter.ExportableEvent{event})
	}

	dropped := mgr.DroppedEvents()
	queued := mgr.QueuedBytes()

	close(held.release)
	close(sibling.release)
	require.NoError(t, mgr.Stop(context.Background()))

	assert.Zero(t, dropped, "nothing is dropped for bytes while an exporter has no byte limit")

	one := bytesEvent(firstFlagKey)
	one.UserKey = strings.Repeat("k", 600)

	assert.LessOrEqual(t, queued, int64(20*exporter.EventSize(one)), "an event held for two exporters is counted once")
}

// TestNewManager_NegativeMaxBytesLogged: a negative MaxBytes lifts the shared byte cap, and the manager says so once at
// start, naming the exporter.
func TestNewManager_NegativeMaxBytesLogged(t *testing.T) {
	t.Parallel()

	tests := []struct {
		name     string
		maxBytes int64
		want     bool
	}{
		{name: "negative", maxBytes: -1, want: true},
		{name: "default", maxBytes: 0, want: false},
		{name: "positive", maxBytes: 1024, want: false},
	}

	for _, tt := range tests {
		t.Run(tt.name, func(t *testing.T) {
			t.Parallel()

			var out bytes.Buffer

			logger := slog.New(slog.NewTextHandler(&out, &slog.HandlerOptions{Level: slog.LevelDebug}))
			held := &heldExporter{release: make(chan struct{})}
			mgr := exporter.NewManager[exporter.ExportableEvent]([]exporter.Config{
				{Exporter: held, FlushInterval: time.Hour, MaxEventInMemory: 100000, MaxBytes: tt.maxBytes,
					Now: nil, MaxQueuedEvents: 0, MaxFlushBackoff: 0, RetryMaxElapsed: 0},
			}, 0, logger)
			mgr.Start()

			close(held.release)
			require.NoError(t, mgr.Stop(context.Background()))

			if !tt.want {
				assert.NotContains(t, out.String(), "byte cap is off")

				return
			}

			assert.Contains(t, out.String(), "level=WARN")
			assert.Contains(t, out.String(), "the queue byte cap is off")
			assert.Contains(t, out.String(), "exporter=0")
			assert.Contains(t, out.String(), "heldExporter")
		})
	}
}
