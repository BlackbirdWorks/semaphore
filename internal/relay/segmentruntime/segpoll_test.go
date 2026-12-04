package segmentruntime_test

import (
	"bytes"
	"context"
	"log/slog"
	"testing"
	"time"

	"github.com/stretchr/testify/assert"
	"github.com/stretchr/testify/require"

	"github.com/blackbirdworks/semaphore/internal/relay/flagruntime"
	"github.com/blackbirdworks/semaphore/internal/relay/segmentruntime"
)

// TestRunSegmentVersions_tick: a tick that cannot run ends the loop at once with one error line, and never waits; a
// valid one ends with the wait.
func TestRunSegmentVersions_tick(t *testing.T) {
	t.Parallel()

	tests := []struct {
		name      string
		tick      time.Duration
		wantError bool
		noLogger  bool
	}{
		{name: "a negative tick without a logger is still a loop that did not run", tick: -time.Second, noLogger: true},
		{name: "a negative tick", tick: -time.Second, wantError: true},
		{name: "a valid tick ends with its wait", tick: time.Second},
	}

	for _, tt := range tests {
		t.Run(tt.name, func(t *testing.T) {
			t.Parallel()

			var (
				logs  bytes.Buffer
				waits int
			)

			wait := func(context.Context, time.Duration) error {
				waits++

				return context.Canceled
			}

			log := slog.New(slog.NewTextHandler(&logs, nil))
			holder := &flagruntime.Holder{}

			if tt.noLogger {
				log = nil
			}

			segmentruntime.RunVersions(t.Context(), viewsOf(holder),
				&segmentruntime.Poll{Wait: wait, Tick: tt.tick, Logger: log})

			if tt.noLogger {
				assert.Zero(t, waits, "the loop did not start, and nothing panicked on the missing logger")
				assert.Empty(t, logs.String())

				return
			}

			if tt.wantError {
				assert.Zero(t, waits)
				assert.Equal(t, 1, bytes.Count(logs.Bytes(), []byte("level=ERROR")))
				assert.Contains(t, logs.String(), "the segment poll did not start")

				return
			}

			require.Equal(t, 1, waits)
			assert.Empty(t, logs.String())
		})
	}
}
