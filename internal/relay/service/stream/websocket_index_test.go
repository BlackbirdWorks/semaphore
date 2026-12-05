package stream_test

import (
	"context"
	"strconv"
	"sync"
	"testing"

	"github.com/stretchr/testify/assert"
	"github.com/stretchr/testify/require"

	"github.com/blackbirdworks/semaphore/internal/relay/service/stream"
)

// A swap of one flag set writes to the clients of that flag set only, whatever the other flag sets hold, and a flag set
// whose last client left receives nothing and costs nothing.
func TestWebsocketBroadcastReachesOnlyItsFlagSet(t *testing.T) {
	t.Parallel()

	tests := []struct {
		name          string
		inA           int
		inB           int
		leaveB        bool
		wantA         int64
		wantB         int64
		wantWritesAll uint64
	}{
		{name: "both sets have clients", inA: 3, inB: 5, wantA: 1, wantB: 0, wantWritesAll: 3},
		{name: "the other set has none", inA: 2, inB: 0, wantA: 1, wantB: 0, wantWritesAll: 2},
		{name: "the other set was emptied", inA: 2, inB: 4, leaveB: true, wantA: 1, wantB: 0, wantWritesAll: 2},
		{name: "many other sets", inA: 1, inB: 50, wantA: 1, wantB: 0, wantWritesAll: 1},
	}

	for _, tt := range tests {
		t.Run(tt.name, func(t *testing.T) {
			t.Parallel()

			svc := stream.NewWebsocketBroker()

			t.Cleanup(func() { _ = svc.Close(context.Background()) })

			inA := make([]*mockConn, tt.inA)
			inB := make([]*mockConn, tt.inB)

			for i := range inA {
				inA[i] = newMockConn()
				registerActive(t, svc, inA[i], "a", "key-a-"+strconv.Itoa(i))
			}

			for i := range inB {
				inB[i] = newMockConn()
				svc.Register(inB[i], "b-"+strconv.Itoa(i%10))
			}

			if tt.leaveB {
				for _, conn := range inB {
					svc.Deregister(conn)
				}
			}

			svc.BroadcastChange("a", 1, genDiff(1))
			waitIdle(t, svc)

			for i, conn := range inA {
				assert.Equal(t, tt.wantA, conn.writes.Load(), "client %d of the broadcast set", i)
			}

			for i, conn := range inB {
				assert.Equal(t, tt.wantB, conn.writes.Load(), "client %d of another set", i)
			}

			assert.Equal(t, tt.wantWritesAll, svc.Stats().Writes)
		})
	}
}

// Clients of both flag sets register, take their baseline, leave, are revoked and are closed while both flag sets swap
// over and over. The clients that stay connected get every swap of their own flag set once and no swap of the other,
// and the service ends with the clients that stayed. A client that registered gets the swap that is broadcast after its
// registration returned.
func TestWebsocketBroadcastWhileClientsMove(t *testing.T) {
	t.Parallel()

	const (
		swaps   = 40
		movers  = 4
		rounds  = 25
		stayers = 3
	)

	svc := stream.NewWebsocketBroker()

	t.Cleanup(func() { _ = svc.Close(context.Background()) })

	stayA := make([]*mockConn, stayers)
	stayB := make([]*mockConn, stayers)

	for i := range stayers {
		stayA[i], stayB[i] = newMockConn(), newMockConn()
		svc.Register(stayA[i], "a")
		svc.Register(stayB[i], "b")
	}

	var wg sync.WaitGroup

	for mover := range movers {
		set := "a"
		if mover%2 == 1 {
			set = "b"
		}

		wg.Go(func() {
			for round := range rounds {
				conn := newMockConn()
				key := "mover-" + strconv.Itoa(mover) + "-" + strconv.Itoa(round)

				switch round % 3 {
				case 0:
					svc.RegisterAnonymous(conn, set)
					svc.Baseline(conn, 0)
					svc.Deregister(conn)
				case 1:
					svc.RegisterKeyed(conn, set, key)
					// another mover may revoke every key between the two calls, which is a valid outcome: the result is
					// not asserted, and the revocation below ends the connection either way
					_ = svc.Activate(conn)

					// the key routes nowhere: the connection is revoked
					for _, closeConn := range svc.DisconnectRevoked(routesOf(map[string]string{})) {
						closeConn()
					}
				default:
					svc.Register(conn, set)
					svc.DisconnectAnonymous("")
					svc.Deregister(conn)
				}
			}
		})
	}

	for generation := uint64(1); generation <= swaps; generation++ {
		svc.BroadcastChange("a", generation, genDiff(generation))
		svc.BroadcastChange("b", generation, genDiff(generation))
	}

	wg.Wait()
	waitIdle(t, svc)

	for i := range stayers {
		assert.Equal(t, int64(swaps), stayA[i].writes.Load(), "stayer %d of a", i)
		assert.Equal(t, int64(swaps), stayB[i].writes.Load(), "stayer %d of b", i)
	}

	assert.Equal(t, 2*stayers, svc.Connections(), "only the clients that stayed are left")
	assert.Equal(t, 2, svc.Stats().FlagSets, "only the flag sets of the clients that stayed are indexed")
}

// A client that registered gets the swap that is broadcast after its registration returned, whatever the other clients
// of the flag set do at the same time.
func TestWebsocketRegisteredClientNeverMissesALaterBroadcast(t *testing.T) {
	t.Parallel()

	const (
		workers = 4
		rounds  = 30
	)

	svc := stream.NewWebsocketBroker()

	t.Cleanup(func() { _ = svc.Close(context.Background()) })

	var wg sync.WaitGroup

	for worker := range workers {
		wg.Go(func() {
			for round := range rounds {
				conn := newMockConn()
				set := "set-" + strconv.Itoa((worker+round)%3)

				svc.Register(conn, set)
				svc.BroadcastFlagChanges(set, genDiff(uint64(round)))

				select {
				case <-conn.received:
				case <-budget(t).Done():
					assert.Fail(t, "a client missed a change that was broadcast after its registration")
				}

				svc.Deregister(conn)
			}
		})
	}

	wg.Wait()
	assert.Zero(t, svc.Connections())
	assert.Zero(t, svc.Stats().FlagSets)
}

// A connection that registers again with another flag set lands in the bucket of that flag set, and the bucket it left
// is gone.
func TestWebsocketReconnectMovesToTheRightFlagSet(t *testing.T) {
	t.Parallel()

	svc := stream.NewWebsocketBroker()

	t.Cleanup(func() { _ = svc.Close(context.Background()) })

	moved := newMockConn()
	other := newMockConn()

	svc.Register(moved, "a")
	svc.Register(other, "a")
	svc.RegisterKeyed(moved, "b", "key-b")
	require.True(t, svc.Activate(moved))
	svc.Baseline(moved, 0)

	assert.Equal(t, 2, svc.Connections())
	assert.Equal(t, 2, svc.Stats().FlagSets)

	svc.BroadcastChange("a", 1, genDiff(1))
	svc.BroadcastChange("b", 1, genDiff(1))
	waitIdle(t, svc)

	assert.Equal(t, int64(1), moved.writes.Load(), "the connection hears flag set b only")
	assert.Equal(t, int64(1), other.writes.Load(), "the other connection hears flag set a only")

	svc.Deregister(other)
	assert.Equal(t, 1, svc.Stats().FlagSets, "the flag set a has no client left")
}

// The index forgets a flag set with its last client, however the client leaves: 10,000 flag sets that live for one
// client each leave nothing behind.
func TestWebsocketIndexReturnsToEmpty(t *testing.T) {
	t.Parallel()

	const sets = 10000

	tests := []struct {
		leave func(svc *stream.WebsocketBroker, conns []*mockConn)
		name  string
	}{
		{name: "deregister", leave: func(svc *stream.WebsocketBroker, conns []*mockConn) {
			for _, conn := range conns {
				svc.Deregister(conn)
			}
		}},
		{name: "anonymous clients disconnected", leave: func(svc *stream.WebsocketBroker, _ []*mockConn) {
			svc.DisconnectAnonymous("")
		}},
		{name: "keys revoked", leave: func(svc *stream.WebsocketBroker, _ []*mockConn) {
			for _, closeConn := range svc.DisconnectRevoked(routesOf(map[string]string{})) {
				closeConn()
			}
		}},
	}

	for _, tt := range tests {
		t.Run(tt.name, func(t *testing.T) {
			t.Parallel()

			svc := stream.NewWebsocketBroker()

			t.Cleanup(func() { _ = svc.Close(context.Background()) })

			conns := make([]*mockConn, sets)

			for i := range conns {
				conns[i] = newMockConn()
				name := "set-" + strconv.Itoa(i)

				switch tt.name {
				case "anonymous clients disconnected":
					svc.RegisterAnonymous(conns[i], name)
				case "keys revoked":
					svc.RegisterKeyed(conns[i], name, "key-"+strconv.Itoa(i))
				default:
					svc.Register(conns[i], name)
				}
			}

			require.Equal(t, sets, svc.Stats().FlagSets)

			tt.leave(svc, conns)

			assert.Zero(t, svc.Connections())
			assert.Zero(t, svc.Stats().FlagSets, "the index is empty again")
		})
	}
}

// The shutdown removes every client of every flag set: no flag set stays indexed and no writer stays alive, and a
// registration after it is refused.
func TestWebsocketCloseEmptiesEveryFlagSet(t *testing.T) {
	t.Parallel()

	svc := stream.NewWebsocketBroker()
	conns := make([]*mockConn, 6)

	for i := range conns {
		conns[i] = newMockConn()
		svc.Register(conns[i], "set-"+strconv.Itoa(i%3))
	}

	svc.BroadcastChange("set-0", 1, genDiff(1))
	require.NoError(t, svc.Close(t.Context()))

	for i, conn := range conns {
		awaitSignal(t, conn.closedSignal, "client "+strconv.Itoa(i)+" was not closed")
	}

	late := newMockConn()
	svc.Register(late, "set-0")
	awaitSignal(t, late.closedSignal, "a client that registers after the shutdown was not closed")

	svc.BroadcastChange("set-0", 2, genDiff(2))

	stats := svc.Stats()

	assert.Zero(t, svc.Connections())
	assert.Zero(t, stats.FlagSets)
	assert.Zero(t, stats.Writers)
	assert.Zero(t, stats.Pending)
}
