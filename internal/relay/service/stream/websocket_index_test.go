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
		{name: "many clients in other sets", inA: 2, inB: 2000, wantA: 1, wantB: 0, wantWritesAll: 2},
	}

	for _, tt := range tests {
		t.Run(tt.name, func(t *testing.T) {
			t.Parallel()

			svc := stream.NewWebsocketBroker(stream.WithFlagDetails(true))

			//nolint:errcheck // best-effort cleanup in test teardown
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

			stats := svc.Stats()

			assert.Equal(t, tt.wantWritesAll, stats.Writes)
			assert.Equal(t, uint64(tt.inA), stats.Visited, "the broadcast looked at the clients of its flag set only")
		})
	}
}

// A broadcast to a flag set without clients looks at no client and writes nothing, whatever the other flag sets hold.
func TestWebsocketBroadcastToAnEmptyFlagSetVisitsNobody(t *testing.T) {
	t.Parallel()

	svc := stream.NewWebsocketBroker(stream.WithFlagDetails(true))

	//nolint:errcheck // best-effort cleanup in test teardown
	t.Cleanup(func() { _ = svc.Close(context.Background()) })

	for i := range 100 {
		svc.Register(newMockConn(), "other-"+strconv.Itoa(i%10))
	}

	svc.BroadcastChange("nobody", 1, genDiff(1))

	stats := svc.Stats()

	assert.Zero(t, stats.Visited)
	assert.Zero(t, stats.Writes)
	assert.Zero(t, stats.Pending)
	assert.Equal(t, 10, stats.FlagSets)
}

// Clients of both flag sets register, take their baseline, leave, are revoked and are closed while both flag sets swap
// over and over. The clients that stay connected get every swap of their own flag set once and no swap of the other,
// and the service ends with the clients that stayed.
func closeAll(closers []func()) {
	for _, closeConn := range closers {
		closeConn()
	}
}

func TestWebsocketBroadcastWhileClientsMove(t *testing.T) {
	t.Parallel()

	const (
		swaps   = 40
		movers  = 4
		rounds  = 25
		stayers = 3
	)

	svc := stream.NewWebsocketBroker(stream.WithFlagDetails(true))

	//nolint:errcheck // best-effort cleanup in test teardown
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
					closeAll(svc.DisconnectAnonymous(""))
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

// A client that registered gets the swap that is broadcast after its registration returned, whatever the clients of
// other flag sets do at the same time: every goroutine registers, broadcasts to its own flag set at once and must
// receive it. A registration whose index entry came after its return would miss it.
func TestWebsocketRegisteredClientNeverMissesALaterBroadcast(t *testing.T) {
	t.Parallel()

	const (
		workers = 16
		rounds  = 30
	)

	svc := stream.NewWebsocketBroker(stream.WithFlagDetails(true))

	//nolint:errcheck // best-effort cleanup in test teardown
	t.Cleanup(func() { _ = svc.Close(context.Background()) })

	done := budget(t).Done()

	var wg sync.WaitGroup

	for worker := range workers {
		wg.Go(func() {
			set := "set-" + strconv.Itoa(worker)

			for round := range rounds {
				conn := newMockConn()

				svc.Register(conn, set)
				svc.BroadcastFlagChanges(set, genDiff(uint64(round)))

				select {
				case <-conn.received:
				case <-done:
					assert.Fail(t, "a client missed a change that was broadcast after its registration")
				}

				svc.Deregister(conn)
			}
		})
	}

	wg.Wait()
	assert.Zero(t, svc.Connections())
	assert.Zero(t, svc.Stats().FlagSets)
	assert.Equal(t, uint64(workers*rounds), svc.Stats().Visited, "each broadcast looked at its own client only")
}

// A connection that registers again in the same flag set stays registered the whole time: a broadcast that runs while
// it is replaced still finds it, even when it is the only client of the flag set. Every change that was published after
// its first registration reaches it once.
func TestWebsocketReRegistrationNeverHidesTheConnection(t *testing.T) {
	t.Parallel()

	const changes = 1000

	svc := stream.NewWebsocketBroker(stream.WithFlagDetails(true))

	//nolint:errcheck // best-effort cleanup in test teardown
	t.Cleanup(func() { _ = svc.Close(context.Background()) })

	conn := newMockConn()

	svc.Register(conn, "a")

	stop := make(chan struct{})

	var wg sync.WaitGroup

	wg.Go(func() {
		for {
			select {
			case <-stop:
				return
			default:
				svc.Register(conn, "a")
			}
		}
	})

	// each change is written before the next is published, so the queue of the connection never fills (a client that
	// does not keep up is closed, which is not what this test is about)
	for generation := range uint64(changes) {
		svc.BroadcastFlagChanges("a", genDiff(generation))
		waitIdle(t, svc)

		if !assert.Equal(t, int64(generation)+1, conn.writes.Load(), "change %d reached the connection", generation) {
			break
		}
	}

	close(stop)
	wg.Wait()

	assert.Equal(t, 1, svc.Connections())
	assert.Equal(t, 1, svc.Stats().FlagSets)
}

// A connection that registers again with another flag set lands in the bucket of that flag set, and the bucket it left
// is gone.
func TestWebsocketReconnectMovesToTheRightFlagSet(t *testing.T) {
	t.Parallel()

	svc := stream.NewWebsocketBroker(stream.WithFlagDetails(true))

	//nolint:errcheck // best-effort cleanup in test teardown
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

	type (
		joinFunc  func(svc *stream.WebsocketBroker, conn *mockConn, set string, i int)
		leaveFunc func(svc *stream.WebsocketBroker, conns []*mockConn)
	)

	plain := joinFunc(func(svc *stream.WebsocketBroker, conn *mockConn, set string, _ int) {
		svc.Register(conn, set)
	})
	anonymous := joinFunc(func(svc *stream.WebsocketBroker, conn *mockConn, set string, _ int) {
		svc.RegisterAnonymous(conn, set)
	})
	keyed := joinFunc(func(svc *stream.WebsocketBroker, conn *mockConn, set string, i int) {
		svc.RegisterKeyed(conn, set, "key-"+strconv.Itoa(i))
	})

	deregister := leaveFunc(func(svc *stream.WebsocketBroker, conns []*mockConn) {
		for _, conn := range conns {
			svc.Deregister(conn)
		}
	})
	disconnect := leaveFunc(func(svc *stream.WebsocketBroker, _ []*mockConn) {
		closeAll(svc.DisconnectAnonymous(""))
	})
	revoke := leaveFunc(func(svc *stream.WebsocketBroker, _ []*mockConn) {
		closeAll(svc.DisconnectRevoked(routesOf(map[string]string{})))
	})

	tests := []struct {
		register joinFunc
		leave    leaveFunc
		name     string
	}{
		{name: "deregister", register: plain, leave: deregister},
		{name: "anonymous clients disconnected", register: anonymous, leave: disconnect},
		{name: "keys revoked", register: keyed, leave: revoke},
	}

	for _, tt := range tests {
		t.Run(tt.name, func(t *testing.T) {
			t.Parallel()

			svc := stream.NewWebsocketBroker(stream.WithFlagDetails(true))

			//nolint:errcheck // best-effort cleanup in test teardown
			t.Cleanup(func() { _ = svc.Close(context.Background()) })

			conns := make([]*mockConn, sets)

			for i := range conns {
				conns[i] = newMockConn()

				tt.register(svc, conns[i], "set-"+strconv.Itoa(i), i)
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

	svc := stream.NewWebsocketBroker(stream.WithFlagDetails(true))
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

// A flag set that lost most of its clients keeps serving the rest and takes new ones: the index is rebuilt in a
// smaller slice, and a client that leaves afterwards still finds its place in it.
func TestWebsocketFlagSetShrinks(t *testing.T) {
	t.Parallel()

	tests := []struct {
		name      string
		peak      int
		keepEvery int
		newcomers int
		leaving   int
		wantAlive int
	}{
		{name: "most clients leave", peak: 400, keepEvery: 40, newcomers: 0, leaving: 0, wantAlive: 10},
		{name: "new clients join after the shrink", peak: 400, keepEvery: 40, newcomers: 5, leaving: 0, wantAlive: 15},
		{name: "clients leave after the shrink", peak: 400, keepEvery: 40, newcomers: 5, leaving: 7, wantAlive: 8},
		{name: "a small flag set", peak: 20, keepEvery: 5, newcomers: 1, leaving: 1, wantAlive: 4},
	}

	for _, tt := range tests {
		t.Run(tt.name, func(t *testing.T) {
			t.Parallel()

			svc := stream.NewWebsocketBroker(stream.WithFlagDetails(true))

			//nolint:errcheck // best-effort cleanup in test teardown
			t.Cleanup(func() { _ = svc.Close(context.Background()) })

			alive := registerPeak(t, svc, tt.peak, tt.keepEvery)

			for i := range tt.newcomers {
				conn := newMockConn()
				registerActive(t, svc, conn, "a", "key-new-"+strconv.Itoa(i))

				alive = append(alive, conn)
			}

			for _, conn := range alive[:tt.leaving] {
				svc.Deregister(conn)
			}

			alive = alive[tt.leaving:]

			svc.BroadcastChange("a", 1, genDiff(1))
			waitIdle(t, svc)

			assert.Len(t, alive, tt.wantAlive)

			for i, conn := range alive {
				assert.Equal(t, int64(1), conn.writes.Load(), "client %d", i)
			}

			stats := svc.Stats()

			assert.Equal(t, uint64(tt.wantAlive), stats.Visited)
			assert.GreaterOrEqual(t, stats.IndexSlots, tt.wantAlive)
			assert.LessOrEqual(t, stats.IndexSlots, 4*max(tt.wantAlive, 16))
		})
	}
}

// registerPeak registers peak clients of the flag set "a" at once, then lets all leave but every keepEvery-th: the
// ones that stay.
func registerPeak(t *testing.T, svc *stream.WebsocketBroker, peak, keepEvery int) []*mockConn {
	t.Helper()

	var alive, gone []*mockConn

	for i := range peak {
		conn := newMockConn()
		registerActive(t, svc, conn, "a", "key-a-"+strconv.Itoa(i))

		if i%keepEvery == 0 {
			alive = append(alive, conn)
		} else {
			gone = append(gone, conn)
		}
	}

	for _, conn := range gone {
		svc.Deregister(conn)
	}

	return alive
}
