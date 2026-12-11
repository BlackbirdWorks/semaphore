package stream_test

import (
	"context"
	"runtime"
	"testing"
	"weak"

	"github.com/stretchr/testify/assert"

	"github.com/blackbirdworks/semaphore/internal/relay/service/stream"
)

// A client that left is not kept alive by the broker: the place that the removal frees at the end of the slice of its
// flag set (the slice keeps its backing array) holds no client, so the connection of a client that left is released
// once the caller lets go of it, whatever place the client had and however many others moved before it.
func TestWebsocketRemovedClientsAreReleased(t *testing.T) {
	t.Parallel()

	tests := []struct {
		name    string
		leaving []int
		clients int
	}{
		{name: "the last of three", clients: 3, leaving: []int{2}},
		{name: "the first of three", clients: 3, leaving: []int{0}},
		{name: "the first, then the one that took its place", clients: 3, leaving: []int{0, 2}},
		{name: "the last two of four", clients: 4, leaving: []int{3, 2}},
		{name: "a middle one, then the last", clients: 5, leaving: []int{2, 4}},
	}

	for _, tt := range tests {
		t.Run(tt.name, func(t *testing.T) {
			t.Parallel()

			svc := stream.NewWebsocketBroker()

			t.Cleanup(func() { _ = svc.Close(context.Background()) })

			// the connections live only inside the helper and the broker: the test holds weak pointers
			left, stayed := registerAndRemove(svc, tt.clients, tt.leaving)

			waitIdle(t, svc)
			runtime.GC()

			for i, pointer := range left {
				assert.Nil(t, pointer.Value(), "the connection of the client that left (%d) is released", i)
			}

			for i, pointer := range stayed {
				assert.NotNil(t, pointer.Value(), "the connection of the client that stayed (%d) is kept", i)
			}

			assert.Equal(t, tt.clients-len(tt.leaving), svc.Connections())
		})
	}
}

// registerAndRemove registers the clients of one flag set, removes the ones named and hands back weak pointers to the
// connections: of those that left and of those that stayed (by their number). The connections of the clients that
// stayed are kept in the broker only.
func registerAndRemove(
	svc *stream.WebsocketBroker, clients int, leaving []int,
) (map[int]weak.Pointer[mockConn], map[int]weak.Pointer[mockConn]) {
	conns := make([]*mockConn, clients)
	left := map[int]weak.Pointer[mockConn]{}
	stayed := map[int]weak.Pointer[mockConn]{}

	for i := range conns {
		conns[i] = newMockConn()
		svc.Register(conns[i], "a")
		stayed[i] = weak.Make(conns[i])
	}

	for _, i := range leaving {
		svc.Deregister(conns[i])

		left[i] = stayed[i]
		delete(stayed, i)
		conns[i] = nil
	}

	return left, stayed
}
