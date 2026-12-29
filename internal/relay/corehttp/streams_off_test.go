package corehttp_test

import (
	"context"
	"testing"
	"time"

	"github.com/stretchr/testify/assert"
	"github.com/stretchr/testify/require"

	"github.com/blackbirdworks/semaphore/internal/relay/corehttp"
)

// With both change streams off no stream limiter is built; a transport that is on brings one. The drain waits for
// its window either way: the relay keeps serving for the drain delay also when it has no stream to close.
func TestNewStreamsFor_Limiter(t *testing.T) {
	t.Parallel()

	tests := []struct {
		name        string
		enabled     corehttp.Transports
		wantLimiter bool
		wantWaited  time.Duration
	}{
		{name: "both off", wantWaited: time.Minute},
		{
			name: "sse on", enabled: corehttp.Transports{SSE: true, Websocket: false},
			wantLimiter: true, wantWaited: time.Minute,
		},
		{
			name: "websocket on", enabled: corehttp.Transports{SSE: false, Websocket: true},
			wantLimiter: true, wantWaited: time.Minute,
		},
	}
	for _, tt := range tests {
		t.Run(tt.name, func(t *testing.T) {
			t.Parallel()

			streams := corehttp.NewStreamsFor(t.Context(), tt.enabled)

			assert.Equal(t, tt.wantLimiter, streams.Limiter() != nil)
			assert.Zero(t, streams.Stats().Refused)
			require.NoError(t, streams.Drain(context.Background(), 0, nil))

			var waited time.Duration

			require.NoError(t, streams.Drain(t.Context(), time.Minute, func(_ context.Context, d time.Duration) error {
				waited += d

				return nil
			}))
			assert.Equal(t, tt.wantWaited, waited)
			require.ErrorIs(t, streams.Drain(t.Context(), time.Minute, func(context.Context, time.Duration) error {
				return context.Canceled
			}), context.Canceled)
			require.NoError(t, streams.Close(context.Background()))
		})
	}
}
