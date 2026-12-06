package stream_test

import (
	"context"
	"testing"

	"github.com/stretchr/testify/assert"
	"github.com/stretchr/testify/require"

	"github.com/blackbirdworks/semaphore/internal/relay/service/stream"
)

// A client leaves the slice of its flag set from the first, a middle, the last place or as the only client: the others
// keep their places (each one is still found, and removed in its turn) and hear the next change once, the one that left
// hears nothing, and a broadcast visits the clients that are left.
func TestWebsocketRemovalFromAnyPlace(t *testing.T) {
	t.Parallel()

	tests := []struct {
		name    string
		leaving []int
		clients int
	}{
		{name: "the only client", clients: 1, leaving: []int{0}},
		{name: "the first", clients: 5, leaving: []int{0}},
		{name: "a middle one", clients: 5, leaving: []int{2}},
		{name: "the last", clients: 5, leaving: []int{4}},
		{name: "the first then the last", clients: 5, leaving: []int{0, 4}},
		{name: "the last then the first", clients: 5, leaving: []int{4, 0}},
		{name: "all in order", clients: 6, leaving: []int{0, 1, 2, 3, 4, 5}},
		{name: "all in reverse", clients: 6, leaving: []int{5, 4, 3, 2, 1, 0}},
		{name: "every other one", clients: 7, leaving: []int{1, 3, 5}},
		{name: "the middle ones again", clients: 8, leaving: []int{3, 4, 2, 5}},
	}

	for _, tt := range tests {
		t.Run(tt.name, func(t *testing.T) {
			t.Parallel()

			svc := stream.NewWebsocketBroker()

			t.Cleanup(func() { _ = svc.Close(context.Background()) })

			conns := make([]*mockConn, tt.clients)

			for i := range conns {
				conns[i] = newMockConn()
				svc.Register(conns[i], "a")
			}

			left := map[int]bool{}

			for _, i := range tt.leaving {
				svc.Deregister(conns[i])
				// a second removal of the same connection changes nothing
				svc.Deregister(conns[i])

				left[i] = true
			}

			want := tt.clients - len(left)

			assert.Equal(t, want, svc.Connections())

			svc.BroadcastChange("a", 1, genDiff(1))
			waitIdle(t, svc)

			for i, conn := range conns {
				if left[i] {
					assert.Zero(t, conn.writes.Load(), "client %d left", i)

					continue
				}

				assert.Equal(t, int64(1), conn.writes.Load(), "client %d stayed", i)
			}

			assert.Equal(t, uint64(want), svc.Stats().Visited)

			if want == 0 {
				assert.Zero(t, svc.Stats().FlagSets, "the last client takes its flag set with it")

				return
			}

			assert.Equal(t, 1, svc.Stats().FlagSets)
		})
	}
}

// Clients that were moved by a removal are removed in their turn: after every removal the clients that are left hear a
// change, and the set ends empty.
func TestWebsocketMovedClientsAreRemovedByTheirOwnPlace(t *testing.T) {
	t.Parallel()

	const clients = 50

	svc := stream.NewWebsocketBroker()

	t.Cleanup(func() { _ = svc.Close(context.Background()) })

	conns := make([]*mockConn, clients)

	for i := range conns {
		conns[i] = newMockConn()
		svc.Register(conns[i], "a")
	}

	// the first client leaves each time: the last one takes its place, over and over
	for i := range clients {
		svc.Deregister(conns[i])
		svc.BroadcastChange("a", uint64(i+1), genDiff(uint64(i+1)))
		waitIdle(t, svc)

		for j := i + 1; j < clients; j++ {
			require.Equal(t, int64(i+1), conns[j].writes.Load(), "client %d after the removal of client %d", j, i)
		}
	}

	assert.Zero(t, svc.Connections())
	assert.Zero(t, svc.Stats().FlagSets)
}

// A connection that registers again keeps one place: in the same flag set it replaces its old client (which sits
// anywhere in the slice) and the others keep theirs; in another flag set it leaves the first and joins the second.
// Every flag set hears a change once per connection that it holds.
func TestWebsocketReRegistrationKeepsOnePlace(t *testing.T) {
	t.Parallel()

	tests := []struct {
		name     string
		newSet   string
		again    int
		wantA    uint64
		wantB    uint64
		wantSets int
	}{
		{name: "the first, same set", again: 0, newSet: "a", wantA: 4, wantSets: 1},
		{name: "a middle one, same set", again: 2, newSet: "a", wantA: 4, wantSets: 1},
		{name: "the last, same set", again: 3, newSet: "a", wantA: 4, wantSets: 1},
		{name: "the first, another set", again: 0, newSet: "b", wantA: 3, wantB: 1, wantSets: 2},
		{name: "a middle one, another set", again: 2, newSet: "b", wantA: 3, wantB: 1, wantSets: 2},
		{name: "the last, another set", again: 3, newSet: "b", wantA: 3, wantB: 1, wantSets: 2},
	}

	for _, tt := range tests {
		t.Run(tt.name, func(t *testing.T) {
			t.Parallel()

			svc := stream.NewWebsocketBroker()

			t.Cleanup(func() { _ = svc.Close(context.Background()) })

			conns := make([]*mockConn, 4)

			for i := range conns {
				conns[i] = newMockConn()
				svc.Register(conns[i], "a")
			}

			svc.Register(conns[tt.again], tt.newSet)

			assert.Equal(t, 4, svc.Connections())
			assert.Equal(t, tt.wantSets, svc.Stats().FlagSets)

			svc.BroadcastChange("a", 1, genDiff(1))
			svc.BroadcastChange("b", 1, genDiff(1))
			waitIdle(t, svc)

			for i, conn := range conns {
				assert.Equal(t, int64(1), conn.writes.Load(), "connection %d heard one change", i)
			}

			assert.Equal(t, tt.wantA+tt.wantB, svc.Stats().Visited)

			// every connection can still leave, from the place that it holds now
			for _, conn := range conns {
				svc.Deregister(conn)
			}

			assert.Zero(t, svc.Stats().FlagSets)
			assert.Zero(t, svc.Connections())
		})
	}
}

// A client that is removed while a broadcast walks its flag set is either visited before the removal or not at all: the
// broadcast walks under the read lock and a removal waits for the write lock, so the slice never changes under it.
func TestWebsocketRemovalDuringBroadcasts(t *testing.T) {
	t.Parallel()

	const (
		clients = 60
		swaps   = 30
		set     = "a-0"
	)

	svc := stream.NewWebsocketBroker()

	t.Cleanup(func() { _ = svc.Close(context.Background()) })

	conns := make([]*mockConn, clients)

	for i := range conns {
		conns[i] = newMockConn()
		svc.Register(conns[i], set)
	}

	done := make(chan struct{})

	go func() {
		defer close(done)

		for i := 0; i < clients; i += 2 {
			svc.Deregister(conns[i])
		}
	}()

	for swap := range uint64(swaps) {
		svc.BroadcastChange(set, swap+1, genDiff(swap+1))
	}

	<-done
	waitIdle(t, svc)

	for i := 1; i < clients; i += 2 {
		assert.Equal(t, int64(swaps), conns[i].writes.Load(), "client %d stayed for every swap", i)
	}

	for i := 0; i < clients; i += 2 {
		assert.LessOrEqual(t, conns[i].writes.Load(), int64(swaps), "client %d heard no swap twice", i)
	}

	assert.Equal(t, clients/2, svc.Connections())

	// a visit queues the message: a client that was written to was visited, and a client that was removed after its
	// visit may not have been written to yet, so the writes are at most the visits
	var heard int64

	for _, conn := range conns {
		heard += conn.writes.Load()
	}

	visits := svc.Stats().Visited

	assert.LessOrEqual(t, uint64(heard), visits, "no client was written to without a visit")
	assert.LessOrEqual(t, visits, uint64(clients*swaps), "no client was visited twice for one change")
	assert.GreaterOrEqual(t, visits, uint64(clients/2*swaps), "the clients that stayed were visited for every change")

	// a removed client is not visited after its removal: one more broadcast visits the clients that stayed only
	svc.BroadcastChange(set, swaps+1, genDiff(swaps+1))
	waitIdle(t, svc)

	assert.Equal(t, visits+clients/2, svc.Stats().Visited, "the removed clients are not visited again")

	for i := 1; i < clients; i += 2 {
		assert.Equal(
			t,
			int64(swaps+1),
			conns[i].writes.Load(),
			"client %d stayed for the broadcast after the removals",
			i,
		)
	}
}
