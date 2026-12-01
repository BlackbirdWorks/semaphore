package stream_test

import (
	"fmt"
	"runtime"
	"runtime/debug"
	"sync"
	"sync/atomic"
	"testing"
	"time"

	"github.com/gorilla/websocket"
	"github.com/stretchr/testify/assert"

	"github.com/blackbirdworks/semaphore/cmd/relayproxy/service/stream"
	"github.com/blackbirdworks/semaphore/notifier"
	"github.com/blackbirdworks/semaphore/testhelpers/allocguard"
)

// allocSamples is how many single runs steadyAllocs measures.
const allocSamples = 100

// steadyAllocs is the allocations that one run of work makes by itself: the least of [allocSamples] runs, each
// measured alone with [testing.AllocsPerRun], which counts the mallocs of the whole process. Other work of the process
// (a goroutine, or the runtime, which refreshes its type-assertion caches at random and allocates when it does) adds to
// a sample but never takes from it, and a [sync.Pool] that lost an item (it always can, under the
// race detector, which drops one put in four at random) makes a sample allocate more, so the least sample is the cost
// of a run that finds what it needs in the pools: the same figure in every process, with and without -race. The
// garbage collector is off while the samples run, and it runs once before them: a collection empties the pools too.
//
// The minimum is a best case. It hides an allocation that a run makes only in some runs, however often (even in half of
// them): one clean sample is enough to report the figure without it. Only an allocation made in every run is counted.
func steadyAllocs(work func()) float64 {
	previous := debug.SetGCPercent(-1)
	defer debug.SetGCPercent(previous)

	runtime.GC()

	least := testing.AllocsPerRun(1, work)

	for range allocSamples - 1 {
		least = min(least, testing.AllocsPerRun(1, work))
	}

	return least
}

// TestWebsocketService_BroadcastFlagChanges_AllocationsBudget is the allocation guard of the change stream fan-out: the
// allocations of one broadcast to 1, 100 and 1,000 connected clients of a flag set, counted until every client took
// the message. The message is encoded and framed once and every client is handed the same one, so the figure is a
// constant that does not grow with the clients: the writers are a fixed pool and the queue of a client is a ring that
// exists from the registration. (Before the pool, the figure was 11, 903 and 9,003: about 9 allocations per client,
// two goroutines, a channel and a timer, and the message was encoded again for each client.) The figure is exact, with
// and without -race.
//
// A row fails only when its figure is more than 10% above the budget (one more for a budget under 10). The budget
// is the figure that was measured, and the rest is headroom.
//   - The figure rose: the broadcast allocates more for each client. Remove the allocation. If it is needed, say why in
//     the pull request, and set the new figure here.
//   - The figure fell by more than 10%: the test logs a hint, it does not fail. Lower the budget so that the gain is
//     kept.
//
// The test is not parallel on purpose: AllocsPerRun counts the allocations of the parallel tests too.
//
//nolint:paralleltest // AllocsPerRun counts allocations from concurrent tests across the process
func TestWebsocketService_BroadcastFlagChanges_AllocationsBudget(t *testing.T) {
	tests := []struct {
		name           string
		clients        int
		wantAllocs     float64
		wantRaceAllocs float64
	}{
		{name: "one client", clients: 1, wantAllocs: 13, wantRaceAllocs: 13},
		{name: "100 clients", clients: 100, wantAllocs: 13, wantRaceAllocs: 13},
		{name: "1000 clients", clients: 1000, wantAllocs: 13, wantRaceAllocs: 13},
	}

	for _, tt := range tests {
		svc := stream.NewWebsocketService()

		// every client counts the messages it is sent, and tells the broadcast that waits for them
		var (
			taken     sync.WaitGroup
			delivered = make([]atomic.Int64, tt.clients)
		)

		for i := range tt.clients {
			conn := &countingConn{taken: &taken, count: &delivered[i]}
			registerActive(t, svc, conn, "set", fmt.Sprintf("key-%d", i))
		}

		diff := notifier.DiffCache{}
		allocs := steadyAllocs(func() {
			taken.Add(tt.clients)
			svc.BroadcastFlagChanges("set", diff)
			taken.Wait()
		})

		for i := range delivered {
			assert.Equal(
				t,
				delivered[0].Load(),
				delivered[i].Load(),
				"%s: client %d got as many messages as the first",
				tt.name,
				i,
			)
		}

		assert.Positive(t, delivered[0].Load(), "%s: the broadcast reaches the clients", tt.name)

		want := tt.wantAllocs
		if raceBuild {
			want = tt.wantRaceAllocs
		}

		t.Logf("%-12s %v allocations per broadcast", tt.name, allocs)
		allocguard.Assert(t, fmt.Sprintf("%s (race build: %t)", tt.name, raceBuild), want, allocs)

		svc.Close()
	}
}

// countingConn is a client that takes every message at once and counts it.
type countingConn struct {
	taken *sync.WaitGroup
	count *atomic.Int64
}

func (c *countingConn) WritePrepared(*websocket.PreparedMessage, time.Duration) error {
	c.count.Add(1)
	c.taken.Done()

	return nil
}

func (*countingConn) Close() error { return nil }
