//go:build bench

package stream_test

import (
	"bytes"
	"net"
	"net/http"
	"net/http/httptest"
	"strconv"
	"sync/atomic"
	"testing"

	"github.com/stretchr/testify/require"

	"github.com/blackbirdworks/semaphore/internal/relay/service/stream"
)

// BenchmarkSSEBroadcastTCP is the cost of one broadcast of a flag set to 100 stream clients on real connections (the
// loopback), each read by a goroutine of the benchmark: the write deadlines, the writes and the flushes go to sockets.
// The row ends when every client has read the event. It reports; there is no assertion on the numbers.
func BenchmarkSSEBroadcastTCP(b *testing.B) {
	const clients = 100

	svc := stream.NewSSEBroker()

	var subscribed, frames atomic.Int64

	svc.SetOnSubscribe(func(string) { subscribed.Add(1) })

	srv := httptest.NewServer(http.HandlerFunc(svc.ServeHTTP))

	b.Cleanup(func() {
		srv.CloseClientConnections()
		srv.Close()

		_ = svc.Close(b.Context())
	})

	for range clients {
		conn, err := (&net.Dialer{}).DialContext(b.Context(), "tcp", srv.Listener.Addr().String())
		require.NoError(b, err)

		b.Cleanup(func() { _ = conn.Close() })

		_, err = conn.Write([]byte("GET /?stream=set HTTP/1.1\r\nHost: bench\r\n\r\n"))
		require.NoError(b, err)

		go func() {
			buf := make([]byte, 4096)
			marker := []byte("data:")
			pending := []byte{}

			for {
				n, readErr := conn.Read(buf)
				if n > 0 {
					pending = append(pending, buf[:n]...)
					frames.Add(int64(bytes.Count(pending, marker)))

					// a marker cut by the end of a read is counted with the next read: only its start is kept
					keep := min(len(pending), len(marker)-1)
					tail := bytes.Clone(pending[len(pending)-keep:])
					pending = append(pending[:0], tail...)
				}

				if readErr != nil {
					return
				}
			}
		}()
	}

	require.True(b, spinUntil(&subscribed, clients), "the clients connected")

	b.ReportAllocs()

	var snapshot uint64

	for b.Loop() {
		snapshot++
		target := frames.Load() + clients

		require.NoError(b, svc.BroadcastConfigChange("set", stream.ConfigIdentity{
			ETag: strconv.FormatUint(snapshot, 16), Snapshot: snapshot,
		}))
		require.True(b, spinUntil(&frames, target), "a broadcast reached every client")
	}
}
