package stream_test

import (
	"context"
	"fmt"
	"net/http"
	"net/http/httptest"
	"runtime"
	"strings"
	"sync"
	"testing"
	"time"

	"github.com/stretchr/testify/assert"
	"github.com/stretchr/testify/require"

	"github.com/blackbirdworks/semaphore/internal/relay/service/stream"
)

// frameWriter is the response of a client that records what is written to it, and signals when the frame of the last
// event has arrived. It has a WriteString as the response of the server has.
type frameWriter struct {
	header http.Header
	last   string
	done   chan struct{}
	buf    strings.Builder
	mu     sync.Mutex
	closed bool
}

func (w *frameWriter) Header() http.Header { return w.header }
func (*frameWriter) WriteHeader(int)       {}
func (*frameWriter) Flush()                {}

func (w *frameWriter) Write(data []byte) (int, error) { return w.WriteString(string(data)) }

func (w *frameWriter) WriteString(data string) (int, error) {
	w.mu.Lock()
	defer w.mu.Unlock()

	_, _ = w.buf.WriteString(data)

	if !w.closed && strings.Contains(data, "id: "+w.last+"\n") {
		w.closed = true

		close(w.done)
	}

	return len(data), nil
}

func (w *frameWriter) text() string {
	w.mu.Lock()
	defer w.mu.Unlock()

	return w.buf.String()
}

// Every client reads whole frames, in order, whatever the heartbeats that are written between the events: a heartbeat
// never lands inside an event, and the newest state is the last one.
func TestSSEBroker_FramesStayWholeWithHeartbeats(t *testing.T) {
	t.Parallel()

	const (
		clients    = 64
		broadcasts = 5000
	)

	svc := stream.NewSSEBroker(stream.WithSSEHeartbeatInterval(time.Millisecond))
	ctx, cancel := context.WithCancel(t.Context())

	last := fmt.Sprintf("%06d", broadcasts)
	writers := make([]*frameWriter, clients)

	var wg sync.WaitGroup

	for i := range clients {
		writers[i] = &frameWriter{header: http.Header{}, last: last, done: make(chan struct{})}
		req := httptest.NewRequestWithContext(ctx, http.MethodGet, "/?stream=set", http.NoBody)

		wg.Go(func() { svc.ServeHTTP(writers[i], req) })
	}

	t.Cleanup(func() {
		cancel()
		wg.Wait()

		//nolint:errcheck // best-effort cleanup in test teardown
		_ = svc.Close(context.Background())
	})

	for svc.Connections() < clients {
		runtime.Gosched()
	}

	for i := 1; i <= broadcasts; i++ {
		require.NoError(t, svc.BroadcastConfigChange("set", stream.ConfigIdentity{
			ETag: fmt.Sprintf("%06d", i), Snapshot: uint64(i),
		}))
	}

	for _, writer := range writers {
		<-writer.done

		assertWholeFrames(t, writer.text(), last)
	}
}

func assertWholeFrames(t *testing.T, text, last string) {
	t.Helper()

	frames := strings.Split(text, "\n\n")
	require.Empty(t, frames[len(frames)-1], "the stream ends on a whole frame")

	previous, lastSeen := "", ""

	for _, frame := range frames[:len(frames)-1] {
		switch {
		case frame == ": heartbeat" || frame == ": connected" || strings.HasPrefix(frame, "retry: "):
		case strings.HasPrefix(frame, "id: "):
			lines := strings.Split(frame, "\n")
			require.Len(t, lines, 3, frame)
			assert.True(t, strings.HasPrefix(lines[1], "data: {"), frame)
			assert.True(t, strings.HasPrefix(lines[2], "event: "), frame)

			id := strings.TrimPrefix(lines[0], "id: ")
			assert.Greater(t, id, previous, "events arrive in order")

			previous, lastSeen = id, id
		default:
			require.Fail(t, "a frame that is neither an event nor a comment", frame)
		}
	}

	assert.Equal(t, last, lastSeen, "the newest state is the last one")
}
