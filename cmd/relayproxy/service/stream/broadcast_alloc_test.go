package stream_test

import (
	"fmt"
	"runtime"
	"runtime/debug"
	"sync/atomic"
	"testing"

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
// allocations of one broadcast to 1 and to 100 connected clients of a flag set. The figure of a row is exact, with and
// without -race, and it grows with the clients: the cost of a client is the difference of the two rows.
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
		{name: "one client", clients: 1, wantAllocs: 11, wantRaceAllocs: 11},
		{name: "100 clients", clients: 100, wantAllocs: 903, wantRaceAllocs: 903},
	}

	for _, tt := range tests {
		svc := stream.NewWebsocketService()

		// every client counts the messages it is sent: the measure is of a broadcast that reaches them all
		delivered := make([]atomic.Int64, tt.clients)

		for i := range tt.clients {
			conn := &mockConn{writeJSONFunc: func(any) error {
				delivered[i].Add(1)

				return nil
			}}
			registerActive(t, svc, conn, "set", fmt.Sprintf("key-%d", i))
		}

		diff := notifier.DiffCache{}
		allocs := steadyAllocs(func() { svc.BroadcastFlagChanges("set", diff) })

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
	}
}
