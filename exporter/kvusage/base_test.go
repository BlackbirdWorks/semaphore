package kvusage_test

import (
	"context"
	"testing"
	"time"

	"github.com/stretchr/testify/assert"
	"github.com/stretchr/testify/require"

	"github.com/blackbirdworks/semaphore/exporter"
	"github.com/blackbirdworks/semaphore/exporter/kvusage"
)

func TestBase(t *testing.T) {
	t.Parallel()

	tests := []struct {
		wantErr        error
		name           string
		wantDropped    int64
		wantRemembered int
		wantTripsMin   int64
		closeFirst     bool
		wantBulk       bool
		wantMarkerRef  bool
		wantReadOnly   bool
	}{
		{
			name:     "exports through lazily initialized engine",
			wantBulk: true,
			// Role check, transaction probe, and one transaction trip.
			wantTripsMin: 1,
		},
		{
			name:       "export after close returns closed error",
			closeFirst: true,
			wantBulk:   true,
			wantErr:    errFakeClosed,
		},
	}

	for _, tt := range tests {
		t.Run(tt.name, func(t *testing.T) {
			t.Parallel()

			var base kvusage.Base

			assert.Equal(t, tt.wantBulk, base.IsBulk())
			assert.Equal(t, tt.wantDropped, base.Dropped())
			assert.Equal(t, tt.wantMarkerRef, base.MarkerRefused())
			assert.Equal(t, tt.wantReadOnly, base.ReadOnly())
			assert.Equal(t, tt.wantRemembered, base.Remembered())

			if tt.closeFirst {
				require.NoError(t, base.Close())
			}

			now := time.Date(2026, 12, 22, 12, 0, 0, 0, time.UTC)
			client := newFakeClient()
			cfg := testConfig(client, now)
			events := []exporter.ExportableEvent{
				&exporter.UsageEvent{
					Kind:         "usage",
					FlagSet:      "default",
					Key:          "flag-a",
					Count:        1,
					LastUsed:     now.Format(time.RFC3339),
					WindowStart:  now.Truncate(time.Minute).Format(time.RFC3339),
					WindowEnd:    now.Truncate(time.Minute).Add(time.Minute).Format(time.RFC3339),
					CreationDate: now.Unix(),
				},
			}

			err := base.ExportWith(context.Background(), cfg, events)
			if tt.wantErr != nil {
				require.ErrorIs(t, err, tt.wantErr)

				return
			}

			require.NoError(t, err)
			assert.GreaterOrEqual(t, base.RoundTrips(), tt.wantTripsMin)
			require.NoError(t, base.Close())
		})
	}
}
