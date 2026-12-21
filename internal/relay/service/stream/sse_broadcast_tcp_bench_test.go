//go:build bench

package stream_test

import (
	"bufio"
	"net"
	"net/http"
	"net/http/httptest"
	"strconv"
	"strings"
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

	var subscribed, ready, frames atomic.Int64

	svc.SetOnSubscribe(func(string) { subscribed.Add(1) })

	srv := httptest.NewServer(http.HandlerFunc(svc.ServeHTTP))

	b.Cleanup(func() {
		srv.CloseClientConnections()
		srv.Close()

		//nolint:errcheck // benchmark measures steady-state call
		_ = svc.Close(b.Context())
	})

	for range clients {
		conn, err := (&net.Dialer{}).DialContext(b.Context(), "tcp", srv.Listener.Addr().String())
		require.NoError(b, err)

		//nolint:errcheck // benchmark measures steady-state call
		b.Cleanup(func() { _ = conn.Close() })

		_, err = conn.Write([]byte("GET /?stream=set HTTP/1.1\r\nHost: bench\r\n\r\n"))
		require.NoError(b, err)

		go func() {
			// an event counts when its blank line ("\n" alone) has arrived and it had a data field; the chunk framing of
			// the response ("\r\n" lines), the heartbeats and the preamble (comments) never count
			reader := bufio.NewReader(conn)
			hasData, preambleSeen := false, false

			for {
				line, readErr := reader.ReadString('\n')

				switch {
				case !preambleSeen && line == ": connected\n":
					// the handler wrote its response and preamble in one flushed frame: this client is initialised
					preambleSeen = true

					ready.Add(1)
				case line == "\n":
					if hasData {
						frames.Add(1)
					}

					hasData = false
				case strings.HasPrefix(line, "data:"):
					hasData = true
				}

				if readErr != nil {
					return
				}
			}
		}()
	}

	require.True(b, spinUntil(&subscribed, clients), "the clients connected")
	// registration alone can precede the handler's first write: the timer starts only once every client has read the
	// response headers and the preamble
	require.True(b, spinUntil(&ready, clients), "every client read the response headers and the preamble")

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
