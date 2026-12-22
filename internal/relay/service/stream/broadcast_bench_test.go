//go:build bench

package stream_test

import (
	"context"
	"fmt"
	"runtime"
	"strconv"
	"sync/atomic"
	"testing"
	"time"

	"github.com/gorilla/websocket"
	"github.com/stretchr/testify/require"

	"github.com/blackbirdworks/semaphore/internal/relay/service/stream"
	"github.com/blackbirdworks/semaphore/notifier"
)

// countingConn is a client that takes every message at once and counts it.
type countingConn struct {
	total *atomic.Int64
	count *atomic.Int64
}

// BenchmarkWebsocketBroadcast is the cost of one broadcast to 1, 100 and 10,000 connected clients of a flag set. A
// client that connected with a key is registered like the others: revoking keys adds nothing to the path of a message.
func BenchmarkWebsocketBroadcast(b *testing.B) {
	for _, clients := range []int{1, 100, 1000, 10000} {
		b.Run("clients="+strconv.Itoa(clients), func(b *testing.B) {
			svc := stream.NewWebsocketBroker(stream.WithFlagDetails(true))

			//nolint:errcheck // benchmark measures steady-state call
			b.Cleanup(func() { _ = svc.Close(context.Background()) })

			var total, count atomic.Int64

			for i := range clients {
				registerActive(b, svc, &countingConn{total: &total, count: &count}, "set", fmt.Sprintf("key-%d", i))
			}

			diff := notifier.DiffCache{}

			b.ReportAllocs()

			for b.Loop() {
				target := total.Load() + int64(clients)

				svc.BroadcastFlagChanges("set", diff)

				require.True(b, spinUntil(&total, target), "a broadcast reached %d of %d deliveries in time",
					total.Load()-(target-int64(clients)), clients)
			}
		})
	}
}

// registerOthers connects clients spread over 100 flag sets other than "set".
func registerOthers(b *testing.B, svc *stream.WebsocketBroker, others int) {
	b.Helper()

	var total, count atomic.Int64

	for i := range others {
		conn := &countingConn{total: &total, count: &count}

		registerActive(b, svc, conn, "other-"+strconv.Itoa(i%100), fmt.Sprintf("other-key-%d", i))
	}
}

// BenchmarkWebsocketSwapOtherSets is the swap of a flag set with 10 clients while 0, 10,000 and 100,000 clients of
// other flag sets are connected: the cost follows the clients of the flag set that swaps.
func BenchmarkWebsocketSwapOtherSets(b *testing.B) {
	const own = 10

	for _, others := range []int{0, 10000, 100000} {
		b.Run("others="+strconv.Itoa(others), func(b *testing.B) {
			svc := stream.NewWebsocketBroker(stream.WithFlagDetails(true))

			//nolint:errcheck // benchmark measures steady-state call
			b.Cleanup(func() { _ = svc.Close(context.Background()) })

			var total, count atomic.Int64

			for i := range own {
				registerActive(b, svc, &countingConn{total: &total, count: &count}, "set", fmt.Sprintf("key-%d", i))
			}

			registerOthers(b, svc, others)

			diff := notifier.DiffCache{}

			b.ReportAllocs()

			for b.Loop() {
				target := total.Load() + own

				svc.BroadcastFlagChanges("set", diff)

				require.True(b, spinUntil(&total, target), "a swap reached %d of %d clients in time",
					total.Load()-(target-own), own)
			}
		})
	}
}

// BenchmarkWebsocketRegisterDeregister is the cost of one client joining and leaving a flag set while 0 and 10,000
// clients of other flag sets are connected.
func BenchmarkWebsocketRegisterDeregister(b *testing.B) {
	for _, others := range []int{0, 10000} {
		b.Run("others="+strconv.Itoa(others), func(b *testing.B) {
			svc := stream.NewWebsocketBroker(stream.WithFlagDetails(true))

			//nolint:errcheck // benchmark measures steady-state call
			b.Cleanup(func() { _ = svc.Close(context.Background()) })

			registerOthers(b, svc, others)

			var total, count atomic.Int64

			conn := &countingConn{total: &total, count: &count}

			b.ReportAllocs()

			for b.Loop() {
				svc.RegisterAnonymous(conn, "set")
				svc.Baseline(conn, 0)
				svc.Deregister(conn)
			}
		})
	}
}

// spinUntil waits, without allocating, until the counter reaches target; it reports false after anonBound.
func spinUntil(counter *atomic.Int64, target int64) bool {
	//idioms:allow wallclock: measures real wall-clock elapsed duration
	start := time.Now()

	for counter.Load() < target {
		if time.Since(start) > anonBound {
			return false
		}

		runtime.Gosched()
	}

	return true
}

func (c *countingConn) WritePrepared(*websocket.PreparedMessage, time.Duration) error {
	c.count.Add(1)
	c.total.Add(1)

	return nil
}

func (*countingConn) Close() error { return nil }
