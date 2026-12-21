package stream_test

import (
	"context"
	"testing"
	"testing/synctest"

	"github.com/stretchr/testify/assert"
	"github.com/stretchr/testify/require"

	"github.com/blackbirdworks/semaphore/internal/relay/service/stream"
)

// A flag set named like the anonymous stream of another one is a flag set of its own: its name is never read as the
// marker of the stream of the clients without a key.
const prefixedSet = "anonymous:" + resumeStream

func TestSSEService_FlagSetNamedLikeAnAnonymousStream(t *testing.T) {
	t.Parallel()

	type reach struct {
		keyed  []string
		public []string
	}

	tests := []struct {
		name string
		// run acts on the service once the clients of the flag set "tenant" (public) and of the flag set
		// "anonymous:tenant" (keyed) are connected and told of their state
		run func(t *testing.T, svc *stream.SSEBroker)
		// want are the events that each client reads after the action, and whether the keyed client is still connected
		want          reach
		wantConnected int
	}{
		{
			name: "a change of the flag set does not reach the keyed clients of the prefixed name",
			run: func(t *testing.T, svc *stream.SSEBroker) {
				t.Helper()
				require.NoError(t, svc.BroadcastConfigChange(resumeStream, change(etagB, 2)))
			},
			want:          reach{keyed: []string{}, public: []string{etagB}},
			wantConnected: 2,
		},
		{
			name: "a change of the prefixed name does not reach the public clients of the flag set",
			run: func(t *testing.T, svc *stream.SSEBroker) {
				t.Helper()
				require.NoError(t, svc.BroadcastConfigChange(prefixedSet, change(etagB, 2)))
			},
			want:          reach{keyed: []string{etagB}, public: []string{}},
			wantConnected: 2,
		},
		{
			name: "the end of the public access leaves the keyed clients of the prefixed name",
			run: func(_ *testing.T, svc *stream.SSEBroker) {
				svc.DisconnectAnonymous("")
			},
			want:          reach{keyed: []string{}, public: []string{}},
			wantConnected: 1,
		},
		{
			name: "a disconnect of the flag set leaves the clients of the prefixed name",
			run: func(_ *testing.T, svc *stream.SSEBroker) {
				svc.DisconnectFlagSet(resumeStream)
			},
			want:          reach{keyed: []string{}, public: []string{}},
			wantConnected: 1,
		},
	}

	for _, tt := range tests {
		t.Run(tt.name, func(t *testing.T) {
			t.Parallel()

			synctest.Test(t, func(t *testing.T) {
				svc := stream.NewSSEBroker()

				//nolint:errcheck // best-effort cleanup in test teardown
				t.Cleanup(func() { _ = svc.Close(context.Background()) })

				public := bubblePublicClient(t, svc, resumeStream, atSnapshot(etagA, 1), etagA)
				keyed := bubbleClient(t, svc, prefixedSet, atSnapshot(etagA, 1), etagA)

				tt.run(t, svc)
				synctest.Wait()

				assert.Equal(t, tt.want.public, public.ids(), "the public client of the flag set")
				assert.Equal(t, tt.want.keyed, keyed.ids(), "the keyed client of the prefixed name")
				assert.Equal(t, tt.wantConnected, svc.Connections())
			})
		})
	}
}
