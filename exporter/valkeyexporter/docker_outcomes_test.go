//go:build docker

package valkeyexporter_test

import (
	"context"
	"testing"
	"time"

	"github.com/stretchr/testify/assert"
	"github.com/stretchr/testify/require"

	"github.com/blackbirdworks/semaphore/exporter"
	"github.com/blackbirdworks/semaphore/exporter/valkeyexporter"
)

// TestExporter_Export_RealServerFlushOutcomes: the four ways a flush can end, on a real server behind a proxy. After
// the next flush the totals of the store are the true counts: never doubled, never short, and an outcome that is
// not known leaves no loss behind (Dropped stays 0, since the marker settles it).
func TestExporter_Export_RealServerFlushOutcomes(t *testing.T) {
	t.Parallel()

	tests := []struct {
		// disturb runs the first flush of the batch under the fault and returns once it ended.
		disturb func(t *testing.T, rig *faultRig, send func(ctx context.Context) error)
		name    string
		// wantAfterFirst is the count that the server holds after the first flush ended.
		wantAfterFirst int64
		wantFirstErr   bool
	}{
		{
			name: "applied and confirmed",
			disturb: func(t *testing.T, _ *faultRig, send func(ctx context.Context) error) {
				t.Helper()
				require.NoError(t, send(t.Context()))
			},
			wantAfterFirst: 7,
		},
		{
			name: "cut before EXEC reached the server",
			disturb: func(t *testing.T, rig *faultRig, send func(ctx context.Context) error) {
				t.Helper()
				rig.proxy.SetRefuse(true)
				require.Error(t, send(t.Context()))
				rig.proxy.SetRefuse(false)
			},
			wantFirstErr: true,
		},
		{
			name: "cut after EXEC applied, the reply lost",
			disturb: func(t *testing.T, rig *faultRig, send func(ctx context.Context) error) {
				t.Helper()

				release := rig.proxy.HoldReplies("EXEC")
				defer release()

				require.Error(t, send(t.Context()))
				require.Eventually(t, rig.appliedBy(t, "o", "g", 7), faultBound, faultTick)
				rig.proxy.Cut()
			},
			wantAfterFirst: 7,
			wantFirstErr:   true,
		},
		{
			name: "cancelled at shutdown in the middle of the flush",
			disturb: func(t *testing.T, rig *faultRig, send func(ctx context.Context) error) {
				t.Helper()

				release := rig.proxy.HoldReplies("EXEC")
				defer release()

				ctx, cancel := context.WithCancel(t.Context())
				done := make(chan error, 1)

				go func() { done <- send(ctx) }()

				require.Eventually(t, rig.appliedBy(t, "o", "g", 7), faultBound, faultTick)
				cancel()
				require.Error(t, <-done)
			},
			wantAfterFirst: 7,
			wantFirstErr:   true,
		},
	}

	for name, image := range servers() {
		for _, tt := range tests {
			t.Run(name+"/"+tt.name, func(t *testing.T) {
				t.Parallel()

				rig := newFaultRig(t, image)
				exp := rig.exporter("", "")

				t.Cleanup(func() { assert.NoError(t, exp.Close()) })

				used := now().Add(-time.Minute)
				require.NoError(t, exp.Export(t.Context(), []exporter.ExportableEvent{usage("warm", "w", 1, used)}))

				batch := []exporter.ExportableEvent{usage("o", "g", 7, used)}

				tt.disturb(t, rig, func(ctx context.Context) error { return exp.Export(ctx, batch) })

				assert.Equal(t, tt.wantAfterFirst, rig.hash(t, "o")["g"])

				// the pipeline sends the batch again after a failure; after it the store holds the true count, once
				if tt.wantFirstErr {
					// the client may learn only now that the connection was cut: that flush can fail as an unknown outcome
					// (the batch stays owed), and the one after it settles it. The counts below are exact either way.
					err := exp.Export(t.Context(), batch)
					if err != nil {
						require.ErrorIs(t, err, valkeyexporter.ErrBatch, "an outcome that is not known stays owed")
						require.NoError(t, exp.Export(t.Context(), batch), "the flush after it settles it")
					}
				}

				assert.Equal(t, map[string]int64{"g": 7}, rig.hash(t, "o"),
					"the true count: never doubled, never short")
				assert.Zero(t, exp.Dropped(), "an outcome that was not known is settled, not lost")
				assert.Zero(t, exp.Remembered())
			})
		}
	}
}
