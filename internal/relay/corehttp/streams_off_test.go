package corehttp_test

import (
	"context"
	"testing"

	"github.com/stretchr/testify/assert"
	"github.com/stretchr/testify/require"

	"github.com/blackbirdworks/semaphore/internal/relay/corehttp"
)

// With both change streams off no stream limiter is built; a transport that is on brings one.
func TestNewStreamsFor_Limiter(t *testing.T) {
	t.Parallel()

	tests := []struct {
		name        string
		enabled     corehttp.Transports
		wantLimiter bool
	}{
		{name: "both off"},
		{name: "sse on", enabled: corehttp.Transports{SSE: true, Websocket: false}, wantLimiter: true},
		{name: "websocket on", enabled: corehttp.Transports{SSE: false, Websocket: true}, wantLimiter: true},
	}
	for _, tt := range tests {
		t.Run(tt.name, func(t *testing.T) {
			t.Parallel()

			streams := corehttp.NewStreamsFor(t.Context(), tt.enabled)

			assert.Equal(t, tt.wantLimiter, streams.Limiter() != nil)
			assert.Zero(t, streams.Stats().Refused)
			require.NoError(t, streams.Drain(context.Background(), 0, nil))
			require.NoError(t, streams.Close(context.Background()))
		})
	}
}
