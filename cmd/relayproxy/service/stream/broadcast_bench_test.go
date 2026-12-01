//go:build bench

package stream_test

import (
	"fmt"
	"strconv"
	"sync/atomic"
	"testing"

	"github.com/stretchr/testify/require"

	"github.com/blackbirdworks/semaphore/cmd/relayproxy/service/stream"
	"github.com/blackbirdworks/semaphore/notifier"
)

// BenchmarkWebsocketBroadcast is the cost of one broadcast to 1, 100 and 10,000 connected clients of a flag set. A
// client that connected with a key is registered like the others: revoking keys adds nothing to the path of a message.
func BenchmarkWebsocketBroadcast(b *testing.B) {
	for _, clients := range []int{1, 100, 10000} {
		b.Run("clients="+strconv.Itoa(clients), func(b *testing.B) {
			svc := stream.NewWebsocketService()

			b.Cleanup(svc.Close)

			var total, count atomic.Int64

			for i := range clients {
				registerActive(b, svc, &countingConn{total: &total, count: &count}, "set", fmt.Sprintf("key-%d", i))
			}

			diff := notifier.DiffCache{}

			b.ReportAllocs()

			for b.Loop() {
				target := total.Load() + int64(clients)

				svc.BroadcastFlagChanges("set", diff)

				require.True(b, spinUntil(&total, target), "a broadcast did not reach all %d clients in time", clients)
			}
		})
	}
}
