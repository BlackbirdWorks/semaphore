package stream_test

import (
	"context"
	"testing"

	"github.com/stretchr/testify/assert"

	"github.com/blackbirdworks/semaphore/internal/relay/service/stream"
)

// The close of the service waits for a connection that is read for the close of its client, and no longer than its
// context allows.
func TestWebsocketBroker_Linger(t *testing.T) {
	t.Parallel()

	tests := []struct {
		wantErr error
		name    string
		leave   bool
	}{
		{name: "a connection that is done does not hold the close", leave: true},
		{name: "the end of the context cuts the wait", wantErr: context.Canceled},
	}

	for _, tt := range tests {
		t.Run(tt.name, func(t *testing.T) {
			t.Parallel()

			broker := stream.NewWebsocketBroker()
			done := broker.Linger()
			t.Cleanup(done)

			ctx, cancel := context.WithCancel(t.Context())
			defer cancel()

			if tt.leave {
				done()
			} else {
				cancel()
			}

			assert.ErrorIs(t, broker.Close(ctx), tt.wantErr)
		})
	}
}
