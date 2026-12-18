package dynamodbexporter_test

import (
	"sync/atomic"
	"testing"
	"time"

	"github.com/stretchr/testify/assert"
	"github.com/stretchr/testify/require"

	"github.com/blackbirdworks/semaphore/exporter"
)

// A record that comes after the last use was written, and that is older than it, changes nothing: the time never
// moves backwards, and no write that the condition of the table would refuse is sent.
func TestExporter_Export_LateLastUseMovesNothing(t *testing.T) {
	t.Parallel()

	const lastKey = "u1#last#a | f"

	tests := []struct {
		name          string
		noExpiry      bool
		second        time.Duration
		wantLastTries int
	}{
		{name: "an older use after the write", second: -50 * time.Second, wantLastTries: 1},
		{name: "the same use again with the same expiry", noExpiry: true, second: 0, wantLastTries: 1},
		{name: "the same use again with a later expiry", second: 0, wantLastTries: 2},
		{name: "a newer use", second: 50 * time.Second, wantLastTries: 2},
	}
	for _, tt := range tests {
		t.Run(tt.name, func(t *testing.T) {
			t.Parallel()

			client := &fake{}
			exp := newExporter(t, client)

			var offset atomic.Int64

			exp.Now = func() time.Time { return now().Add(time.Duration(offset.Load())) }

			if tt.noExpiry {
				exp.LastUsedRetention = 0
			}

			used := now().Add(-30 * time.Second)

			require.NoError(t, exp.Export(t.Context(), []exporter.ExportableEvent{usageEvent("a", "f", 1, used)}))
			require.Equal(t, 1, client.tried(lastKey))

			// the interval of a repeated write of a last use has passed
			offset.Store(int64(11 * time.Minute))

			require.NoError(t, exp.Export(t.Context(), []exporter.ExportableEvent{
				usageEvent("a", "f", 1, used.Add(tt.second)),
			}))
			assert.Equal(t, tt.wantLastTries, client.tried(lastKey))
		})
	}
}
