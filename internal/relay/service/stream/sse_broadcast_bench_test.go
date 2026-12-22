//go:build bench

package stream_test

import (
	"context"
	"net/http"
	"net/http/httptest"
	"strconv"
	"sync"
	"sync/atomic"
	"testing"
	"time"

	"github.com/stretchr/testify/require"

	"github.com/blackbirdworks/semaphore/internal/relay/service/stream"
)

// countingWriter is the response of a stream client that reads nothing: it counts the writes and the bytes.
type countingWriter struct {
	header http.Header
	writes *atomic.Int64
	bytes  *atomic.Int64
	// fail is what a write returns: nil for a client that takes everything.
	fail error
}

func (w *countingWriter) Header() http.Header { return w.header }
func (*countingWriter) WriteHeader(int)       {}
func (*countingWriter) Flush()                {}

// SetWriteDeadline is what the connection of the server has: without it each deadline of the broker would be answered
// with a new error, and the benchmark would measure those errors, not the broker.
func (*countingWriter) SetWriteDeadline(time.Time) error { return nil }

func (w *countingWriter) Write(data []byte) (int, error) {
	w.writes.Add(1)
	w.bytes.Add(int64(len(data)))

	return len(data), w.fail
}

// WriteString is what the response of the server has: a string is written with no copy to bytes.
func (w *countingWriter) WriteString(data string) (int, error) {
	w.writes.Add(1)
	w.bytes.Add(int64(len(data)))

	return len(data), w.fail
}

// BenchmarkSSEBroadcast is the cost of one broadcast of a flag set to 100 connected stream clients. It reports; there
// is no assertion on the numbers.
func BenchmarkSSEBroadcast(b *testing.B) {
	const clients = 100

	svc := stream.NewSSEBroker()

	var (
		writes, written atomic.Int64
		wg              sync.WaitGroup
	)

	ctx, cancel := context.WithCancel(b.Context())

	for range clients {
		req := httptest.NewRequestWithContext(ctx, http.MethodGet, "/?stream=set", http.NoBody)
		writer := &countingWriter{header: http.Header{}, writes: &writes, bytes: &written}

		wg.Go(func() { svc.ServeHTTP(writer, req) })
	}

	b.Cleanup(func() {
		cancel()
		wg.Wait()

		//nolint:errcheck // benchmark measures steady-state call
		_ = svc.Close(context.Background())
	})

	require.True(b, spinUntil(&writes, clients), "the clients connected")

	b.ReportAllocs()

	var snapshot uint64

	for b.Loop() {
		snapshot++
		target := writes.Load() + clients

		require.NoError(b, svc.BroadcastConfigChange("set", stream.ConfigIdentity{
			ETag: strconv.FormatUint(snapshot, 16), Snapshot: snapshot,
		}))
		require.True(b, spinUntil(&writes, target), "a broadcast reached every client")
	}

	require.Positive(b, written.Load())
}

// BenchmarkSSEBroadcastNoClients is the cost of one broadcast of a flag set that no stream client is connected to. It
// reports; there is no assertion on the numbers.
func BenchmarkSSEBroadcastNoClients(b *testing.B) {
	svc := stream.NewSSEBroker()

	//nolint:errcheck // benchmark measures steady-state call
	b.Cleanup(func() { _ = svc.Close(context.Background()) })

	b.ReportAllocs()

	var snapshot uint64

	for b.Loop() {
		snapshot++

		require.NoError(b, svc.BroadcastConfigChange("set", stream.ConfigIdentity{
			ETag: strconv.FormatUint(snapshot, 16), Snapshot: snapshot,
		}))
	}
}
