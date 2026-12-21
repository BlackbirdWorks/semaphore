//go:build bench

package semaphore_test

import (
	"runtime"
	"testing"
	"time"

	"github.com/stretchr/testify/require"

	"github.com/blackbirdworks/semaphore/notifier"
	"github.com/blackbirdworks/semaphore/testhelpers/fixtures"
)

// BenchmarkWSBroadcast is one broadcast of a flag set to 50 real websocket clients through the handler: the write of
// the prepared message to each connection. It reports; there is no assertion on the numbers.
func BenchmarkWSBroadcast(b *testing.B) {
	const clients = 50

	service, received := wsFleet(b, clients)
	diff := notifier.DiffCache{}

	b.ReportAllocs()

	for b.Loop() {
		target := received.Load() + clients

		service.BroadcastFlagChanges(fixtures.FlagsetDefault, diff)

		//idioms:allow wallclock: measures real wall-clock elapsed duration
		start := time.Now()
		for received.Load() < target {
			// a plain comparison: an assertion call allocates on every spin and the spins would be counted as the
			// allocations of the broadcast, so the assertion is made only when the wait is over
			if time.Since(start) >= 30*time.Second {
				require.Fail(b, "a broadcast did not reach every client")
			}

			runtime.Gosched()
		}
	}
}
