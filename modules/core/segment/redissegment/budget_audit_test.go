package redissegment_test

import (
	"context"
	"testing"
	"time"

	"github.com/stretchr/testify/assert"
	"github.com/stretchr/testify/require"

	"github.com/blackbirdworks/semaphore/modules/core/segment"
	"github.com/blackbirdworks/semaphore/modules/core/segment/redissegment"
)

func TestProvider_Contains_ExpiredBudgetClassifiedAsTimeout(t *testing.T) {
	t.Parallel()

	tests := []struct {
		wantErr      error
		setupCtx     func(t *testing.T) (context.Context, context.CancelFunc)
		name         string
		wantDeadline bool
	}{
		{
			name: "expired relay budget classifies as timeout",
			setupCtx: func(t *testing.T) (context.Context, context.CancelFunc) {
				t.Helper()

				ctx, cancel := segment.WithBudget(t.Context(), 0)
				<-ctx.Done()

				return ctx, cancel
			},
			wantErr:      redissegment.ErrTimeout,
			wantDeadline: false,
		},
		{
			name: "cancelled caller classifies as canceled",
			setupCtx: func(t *testing.T) (context.Context, context.CancelFunc) {
				t.Helper()

				ctx, cancel := context.WithCancel(t.Context())
				cancel()

				return ctx, cancel
			},
			wantErr:      redissegment.ErrCanceled,
			wantDeadline: false,
		},
		{
			name: "expired caller deadline sets CallerDeadline",
			setupCtx: func(t *testing.T) (context.Context, context.CancelFunc) {
				t.Helper()

				ctx, cancel := context.WithDeadline(t.Context(), time.Now().Add(-time.Second))
				<-ctx.Done()

				return ctx, cancel
			},
			wantErr:      redissegment.ErrCallerDeadline,
			wantDeadline: true,
		},
	}

	for _, tt := range tests {
		t.Run(tt.name, func(t *testing.T) {
			t.Parallel()

			prov := newProvider(t, &fakeStore{}, &redissegment.Options{
				Deployment: redissegment.DeploymentStandalone,
				Segments:   map[string]redissegment.SegmentOptions{segBeta: {}},
			})

			ctx, cancel := tt.setupCtx(t)
			defer cancel()

			lookups := []segment.Lookup{{Segment: segBeta, ID: idAlice}}
			err := prov.Contains(ctx, lookups)
			require.ErrorIs(t, err, tt.wantErr)

			var lookupErr *redissegment.LookupError
			require.ErrorAs(t, err, &lookupErr)
			assert.Equal(t, tt.wantDeadline, lookupErr.CallerDeadline)
		})
	}
}
