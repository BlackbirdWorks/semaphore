package valkeyexporter_test

import (
	"testing"
	"time"

	"github.com/stretchr/testify/assert"
	"github.com/stretchr/testify/require"

	"github.com/blackbirdworks/semaphore/exporter"
	"github.com/blackbirdworks/semaphore/exporter/valkeyexporter"
	"github.com/blackbirdworks/semaphore/internal/usagekit/layout"
	"github.com/blackbirdworks/semaphore/pkgs/logctx"
	"github.com/blackbirdworks/semaphore/testhelpers/slogutil"
)

// TestExporter_Export_RetentionNote: the exporter writes its retentions to one key when it connects; a refused write
// is one warning and the flush still delivers.
func TestExporter_Export_RetentionNote(t *testing.T) {
	t.Parallel()

	tests := []struct {
		name         string
		prefix       string
		wantKey      string
		wantNote     layout.Retentions
		hourly       time.Duration
		daily        time.Duration
		lastUsed     time.Duration
		wantWarnings int
		denySet      bool
	}{
		{
			name:     "configured values",
			prefix:   "p",
			hourly:   2 * time.Hour,
			daily:    48 * time.Hour,
			lastUsed: 72 * time.Hour,
			wantKey:  "p:v1:retention",
			wantNote: layout.Retentions{
				Version: layout.RetentionVersion, HourlySeconds: 7200, DailySeconds: 172800, LastUsedSeconds: 259200,
				UpdatedAt: now(),
			},
		},
		{
			name: "kinds that are off", prefix: "acme", hourly: time.Hour, wantKey: "acme:v1:retention",
			wantNote: layout.Retentions{Version: layout.RetentionVersion, HourlySeconds: 3600, UpdatedAt: now()},
		},
		{name: "a refused write", prefix: "p", hourly: time.Hour, denySet: true, wantWarnings: 1},
	}

	for _, tt := range tests {
		t.Run(tt.name, func(t *testing.T) {
			t.Parallel()

			store, fake := fakeEnv(t)
			if tt.denySet {
				fake.Deny("NOPERM this user has no permissions to run the 'set' command", "SET")
			}

			logger, logs := slogutil.NewObserver(-8)
			ctx := logctx.With(t.Context(), logger)
			exp := &valkeyexporter.Exporter{
				Dial: store.dial, KeyPrefix: tt.prefix, HourlyRetention: tt.hourly, DailyRetention: tt.daily,
				LastUsedRetention: tt.lastUsed, Now: now,
			}

			//nolint:errcheck // best-effort cleanup in test teardown
			t.Cleanup(func() { _ = exp.Close() })

			used := now().Add(-time.Minute)

			require.NoError(t, exp.Export(ctx, []exporter.ExportableEvent{usage("s", "a", 5, used)}))
			require.NoError(t, exp.Export(ctx, []exporter.ExportableEvent{usage("s", "a", 1, used)}))

			hash, _ := fake.Hash(hourKey(tt.prefix, "s", hourOf(used)))
			assert.EqualValues(t, 6, hash["a"], "the flushes are delivered")
			assert.Equal(t, tt.wantWarnings, logs.FilterMessageSnippet("retentions note").Len())

			if tt.denySet {
				return
			}

			held, ok := fake.Snapshot()[tt.wantKey]
			require.True(t, ok, "the note is at the key")

			got, err := layout.DecodeRetentions(held.Text)
			require.NoError(t, err)
			assert.Equal(t, tt.wantNote, got)
		})
	}
}

// TestExporter_Export_RetentionNoteCostsNoTripPerFlush: the note is written when the connection is made, so a later
// flush costs the same round trips whether or not it is the first after the note.
func TestExporter_Export_RetentionNoteCostsNoTripPerFlush(t *testing.T) {
	t.Parallel()

	store, fake := fakeEnv(t)
	exp := hourOnly(store)

	//nolint:errcheck // best-effort cleanup in test teardown
	t.Cleanup(func() { _ = exp.Close() })

	used := now().Add(-time.Minute)
	trips := make([]int64, 0, 3)

	for range 3 {
		require.NoError(t, exp.Export(t.Context(), []exporter.ExportableEvent{usage("s", "a", 1, used)}))

		trips = append(trips, exp.RoundTrips())
	}

	assert.Equal(t, 1, fake.RetentionNoteWrites(), "the note is written once for three flushes on one connection")
	assert.Equal(t, trips[2]-trips[1], trips[1]-trips[0], "the second and the third flush cost the same")
	assert.Equal(
		t,
		int64(3),
		trips[0],
		"the first flush costs the role, the probe and the transaction: the note adds none",
	)
}
