package stream_test

import (
	"context"
	"testing"

	"github.com/stretchr/testify/assert"

	"github.com/blackbirdworks/semaphore/internal/relay/service/stream"
)

// A client is held from its registration until it is given its baseline, and the stats say so: a client that must get
// a change waits for no held client before it publishes. A held client misses a change only if a NEWER swap is
// installed before Baseline reads the snapshot: a change OLDER THAN THE BASELINE is dropped by design, the baseline
// swap's own difference is delivered, so a real client never loses the newest state.
func TestWebsocketStatsCountHeldClients(t *testing.T) {
	t.Parallel()

	tests := []struct {
		// end is what happens to the client after the registration
		end  func(svc *stream.WebsocketBroker, conn *mockConn)
		name string
		held int64
	}{
		{name: "registered", end: func(*stream.WebsocketBroker, *mockConn) {}, held: 1},
		{name: "given its baseline", end: func(svc *stream.WebsocketBroker, conn *mockConn) { svc.Baseline(conn, 1) }},
		{
			name: "registered twice, then given its baseline",
			end: func(svc *stream.WebsocketBroker, conn *mockConn) {
				svc.RegisterKeyed(conn, "set", "key")
				svc.Baseline(conn, 1)
			},
		},
		{
			name: "left before its baseline",
			end:  func(svc *stream.WebsocketBroker, conn *mockConn) { svc.Deregister(conn) },
		},
	}

	for _, tt := range tests {
		t.Run(tt.name, func(t *testing.T) {
			t.Parallel()

			svc := stream.NewWebsocketBroker(stream.WithFlagDetails(true))

			//nolint:errcheck // best-effort cleanup in test teardown
			t.Cleanup(func() { _ = svc.Close(context.Background()) })

			conn := newMockConn()
			svc.RegisterKeyed(conn, "set", "key")
			assert.Equal(t, int64(1), svc.Stats().Held, "the client is held at its registration")

			tt.end(svc, conn)
			assert.Equal(t, tt.held, svc.Stats().Held)
		})
	}
}
