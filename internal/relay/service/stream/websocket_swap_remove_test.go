package stream_test

import (
	"context"
	"slices"
	"sync"
	"testing"
	"time"

	"github.com/gorilla/websocket"
	"github.com/stretchr/testify/assert"
	"github.com/stretchr/testify/require"

	"github.com/blackbirdworks/semaphore/internal/relay/service/stream"
)

// broadcasts is the number of changes that are sent while the clients leave.
const broadcasts = 25

// recordingConn is a websocket client that keeps what it is sent, in order: one prepared message is encoded once for
// all the clients of a broadcast, so the pointer names the broadcast.
type recordingConn struct {
	*mockConn

	sent []*websocket.PreparedMessage
	mu   sync.Mutex
}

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

			svc := stream.NewWebsocketBroker(stream.WithFlagDetails(true))

			//nolint:errcheck // best-effort cleanup in test teardown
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

	svc := stream.NewWebsocketBroker(stream.WithFlagDetails(true))

	//nolint:errcheck // best-effort cleanup in test teardown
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

			svc := stream.NewWebsocketBroker(stream.WithFlagDetails(true))

			//nolint:errcheck // best-effort cleanup in test teardown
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

	svc := stream.NewWebsocketBroker(stream.WithFlagDetails(true))

	//nolint:errcheck // best-effort cleanup in test teardown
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

func newRecordingConn() *recordingConn {
	return &recordingConn{mockConn: newMockConn()}
}

func (r *recordingConn) WritePrepared(msg *websocket.PreparedMessage, bound time.Duration) error {
	r.mu.Lock()
	r.sent = append(r.sent, msg)
	r.mu.Unlock()

	return r.mockConn.WritePrepared(msg, bound)
}

func (r *recordingConn) received() []*websocket.PreparedMessage {
	r.mu.Lock()
	defer r.mu.Unlock()

	// never nil, so that a client that heard nothing equals the empty prefix of what the others heard
	return append([]*websocket.PreparedMessage{}, r.sent...)
}

// A removal that happens while broadcasts go on never makes a broadcast skip a client or visit one twice: every client
// that is not removed hears every broadcast exactly once, in the order of the broadcasts (so all of them hear the same
// sequence), and a removed client hears a prefix of that sequence and nothing after its removal. A removal swaps the
// last client into the freed place, so a broadcast that walked the slice while it moved would skip the moved client
// or visit it twice.
func TestWebsocketRemovalDuringBroadcastsKeepsEachClientsOrder(t *testing.T) {
	t.Parallel()

	const clients = 1000

	tests := []struct {
		name    string
		leaving []int
	}{
		{name: "from the front", leaving: seq(0, clients, 2)},
		{name: "from the back", leaving: seq(clients-1, -1, -2)},
		{name: "every second, back to front", leaving: seq(clients-2, -1, -2)},
	}

	for _, tt := range tests {
		t.Run(tt.name, func(t *testing.T) {
			t.Parallel()

			svc := stream.NewWebsocketBroker(stream.WithFlagDetails(true))

			//nolint:errcheck // best-effort cleanup in test teardown
			t.Cleanup(func() { _ = svc.Close(context.Background()) })

			conns := make([]*recordingConn, clients)

			for i := range conns {
				conns[i] = newRecordingConn()
				svc.Register(conns[i], "a")
			}

			broadcastWhileRemoving(svc, conns, tt.leaving)
			waitIdle(t, svc)

			stays := map[int]bool{}

			for i := range conns {
				stays[i] = !slices.Contains(tt.leaving, i)
			}

			assertOrders(t, conns, stays)
			assert.Equal(t, clients-len(tt.leaving), svc.Connections())
		})
	}
}

// broadcastWhileRemoving sends the broadcasts one after the other while a second goroutine takes the clients out, one
// after the other, as fast as it can: a removal and the walk of a broadcast overlap whenever the scheduler lets them.
// What each client heard does not depend on how they overlapped, which is what the caller checks.
func broadcastWhileRemoving(svc *stream.WebsocketBroker, conns []*recordingConn, leaving []int) {
	start := make(chan struct{})
	done := make(chan struct{})

	go func() {
		defer close(done)

		<-start

		for _, i := range leaving {
			svc.Deregister(conns[i])
		}
	}()

	close(start)

	for swap := range uint64(broadcasts) {
		svc.BroadcastChange("a", swap+1, genDiff(swap+1))
	}

	<-done
}

// assertOrders checks what each client heard: the clients that stayed heard the same broadcasts, all of them, once,
// and the clients that left heard a prefix of that.
func assertOrders(t *testing.T, conns []*recordingConn, stays map[int]bool) {
	t.Helper()

	var order []*websocket.PreparedMessage

	for i, conn := range conns {
		if stays[i] {
			order = conn.received()

			break
		}
	}

	require.Len(t, order, broadcasts, "a client that stayed heard every broadcast once")

	distinct := map[*websocket.PreparedMessage]bool{}
	for _, msg := range order {
		distinct[msg] = true
	}

	assert.Len(t, distinct, broadcasts, "every broadcast is a message of its own")

	for i, conn := range conns {
		got := conn.received()

		if stays[i] {
			assert.Equal(t, order, got, "client %d stayed: every broadcast once, in order", i)

			continue
		}

		require.LessOrEqual(t, len(got), broadcasts, "client %d heard no broadcast twice", i)
		assert.Equal(t, order[:len(got)], got, "client %d left: what it heard is a prefix", i)
	}
}

// seq lists from, from+step, ... up to but not including to (step may be negative).
func seq(from, to, step int) []int {
	out := make([]int, 0, max(0, (to-from)/step+1))

	for i := from; (step > 0 && i < to) || (step < 0 && i > to); i += step {
		out = append(out, i)
	}

	return out
}
