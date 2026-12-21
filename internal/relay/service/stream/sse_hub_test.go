package stream_test

import (
	"context"
	"errors"
	"net/http"
	"net/http/httptest"
	"sync/atomic"
	"testing"
	"testing/synctest"
	"time"

	"github.com/stretchr/testify/assert"
	"github.com/stretchr/testify/require"

	"github.com/blackbirdworks/semaphore/internal/relay/service/stream"
)

var errBroken = errors.New("the client went away")

// brokenWriter is a response whose writes fail once the opening of the stream was taken.
type brokenWriter struct {
	*bubbleWriter

	writes atomic.Int32
}

// deadlineHook is a response that revokes the key of its stream while the service sets its Nth write deadline: the
// moment a revocation can come between the check of the writer and the write.
type deadlineHook struct {
	*bubbleWriter

	revoke func()
	calls  atomic.Int32
	at     int32
}

func (w *brokenWriter) Write(data []byte) (int, error) {
	if w.writes.Add(1) > 1 {
		return 0, errBroken
	}

	return w.bubbleWriter.Write(data)
}

// A client that does not take a write is not served any more: the stream ends, and the client is gone.
func TestSSEServiceEndsTheStreamOfAClientThatDoesNotTakeAWrite(t *testing.T) {
	t.Parallel()

	synctest.Test(t, func(t *testing.T) {
		svc := stream.NewSSEBroker()

		//nolint:errcheck // best-effort cleanup in test teardown
		t.Cleanup(func() { _ = svc.Close(context.Background()) })

		writer := &brokenWriter{bubbleWriter: newBubbleWriter()}
		req := httptest.NewRequestWithContext(t.Context(), http.MethodGet, "/?stream="+resumeStream, http.NoBody)
		done := make(chan struct{})

		go func() {
			defer close(done)

			svc.ServeHTTP(writer, req)
		}()

		synctest.Wait()
		assert.Equal(t, 1, svc.Connections())

		require.NoError(t, svc.BroadcastConfigChange(resumeStream, change(etagA, 1)))
		<-done

		assert.Zero(t, svc.Connections())
	})
}

// A service that is closed takes no new client: the request ends at once and nothing is written.
func TestSSEServiceTakesNoClientOnceClosed(t *testing.T) {
	t.Parallel()

	synctest.Test(t, func(t *testing.T) {
		svc := stream.NewSSEBroker()
		//nolint:errcheck // best-effort cleanup in test teardown
		_ = svc.Close(context.Background())

		client := bubbleClient(t, svc, resumeStream, atSnapshot(etagA, 1), "")

		assert.Empty(t, client.ids())
		assert.Zero(t, client.status)
		assert.Zero(t, svc.Connections())
	})
}

func (w *deadlineHook) SetWriteDeadline(time.Time) error {
	if w.calls.Add(1) == w.at {
		w.revoke()
	}

	// a plain response sets no deadline; the service ignores the answer
	return http.ErrNotSupported
}

// A key that is revoked while the service sets the deadline of a write ends the stream: the write is refused (arm) or
// the deadline of the revocation is the last one set (disarm).
func TestSSEServiceRevocationDuringTheDeadlineOfAWrite(t *testing.T) {
	t.Parallel()

	tests := []struct {
		name string
		// at is the number of the deadline call that triggers the revocation
		at int32
	}{
		{name: "while the deadline of the opening is set", at: 1},
		{name: "while the deadline of the opening is cleared", at: 2},
	}
	for _, tt := range tests {
		t.Run(tt.name, func(t *testing.T) {
			t.Parallel()

			synctest.Test(t, func(t *testing.T) {
				svc := stream.NewSSEBroker()

				//nolint:errcheck // best-effort cleanup in test teardown
				t.Cleanup(func() { _ = svc.Close(context.Background()) })

				writer := &deadlineHook{
					bubbleWriter: newBubbleWriter(), at: tt.at,
					revoke: func() { svc.DisconnectRevoked(routesOf(nil)) },
				}
				req := httptest.NewRequestWithContext(
					t.Context(), http.MethodGet, "/?stream="+setOne, http.NoBody,
				)
				done := make(chan struct{})

				go func() {
					defer close(done)

					svc.ServeKeyed(writer, req, keyOne, func() bool { return true })
				}()

				synctest.Wait()

				select {
				case <-done:
				default:
					require.FailNow(t, "the revoked stream is still served")
				}

				assert.Zero(t, svc.Connections())
				assert.GreaterOrEqual(t, writer.calls.Load(), tt.at)
			})
		})
	}
}

// A service that is closed while a client is in a write that does not return does not wait for it, and the stream ends
// when the write does: nothing stays behind.
func TestSSEServiceCloseDuringAHeldWriteDoesNotWait(t *testing.T) {
	t.Parallel()

	synctest.Test(t, func(t *testing.T) {
		svc := stream.NewSSEBroker()

		//nolint:errcheck // best-effort cleanup in test teardown
		t.Cleanup(func() { _ = svc.Close(context.Background()) })

		held := bubbleClient(t, svc, resumeStream, atSnapshot(etagA, 1), "")
		idle := bubbleClient(t, svc, resumeStream, atSnapshot(etagA, 1), "")
		release := held.holdWrites()

		require.NoError(t, svc.BroadcastConfigChange(resumeStream, change(etagB, 2)))
		<-held.entered

		// the idle client is told of the event before the service closes
		synctest.Wait()

		//nolint:errcheck // best-effort cleanup in test teardown
		_ = svc.Close(context.Background())

		synctest.Wait()

		// the idle client left at once, the held one is still in its write
		assert.Equal(t, 1, svc.Connections())
		assert.Equal(t, []string{etagB}, idle.ids())

		release()
		synctest.Wait()

		assert.Zero(t, svc.Connections())
		assert.Equal(t, []string{etagB}, held.ids())
	})
}

// A service that is closed ends the streams of all its clients, whatever the number, without waiting for one that is in
// a write that does not return, and a broadcast after the close returns at once.
func TestSSEServiceCloseEndsEveryStream(t *testing.T) {
	t.Parallel()

	synctest.Test(t, func(t *testing.T) {
		svc := stream.NewSSEBroker()

		//nolint:errcheck // best-effort cleanup in test teardown
		t.Cleanup(func() { _ = svc.Close(context.Background()) })

		const clients = 50

		for i := range clients {
			if i%2 == 1 {
				bubblePublicClient(t, svc, resumeStream, atSnapshot(etagA, 1), "")

				continue
			}

			bubbleClient(t, svc, resumeStream, atSnapshot(etagA, 1), "")
		}

		held := bubbleClient(t, svc, resumeStream, atSnapshot(etagA, 1), "")
		release := held.holdWrites()

		require.NoError(t, svc.BroadcastConfigChange(resumeStream, change(etagB, 2)))
		<-held.entered
		assert.Equal(t, clients+1, svc.Connections())

		//nolint:errcheck // best-effort cleanup in test teardown
		_ = svc.Close(context.Background())

		synctest.Wait()

		// every stream but the one in the write is over, and a broadcast after the close returns
		assert.Equal(t, 1, svc.Connections())
		require.NoError(t, svc.BroadcastConfigChange(resumeStream, change("ccc3", 3)))

		release()
		synctest.Wait()

		assert.Zero(t, svc.Connections())
	})
}

// A client that leaves while events are published is gone from the service, the publications return, and the clients
// that stay are told of the newest one.
func TestSSEServiceAClientLeavingDuringPublicationsDoesNotBlockThem(t *testing.T) {
	t.Parallel()

	synctest.Test(t, func(t *testing.T) {
		svc := stream.NewSSEBroker()

		//nolint:errcheck // best-effort cleanup in test teardown
		t.Cleanup(func() { _ = svc.Close(context.Background()) })

		ctx, leave := context.WithCancel(t.Context())
		req := httptest.NewRequestWithContext(ctx, http.MethodGet, "/?stream="+resumeStream, http.NoBody)
		leaver := newBubbleWriter()
		done := make(chan struct{})

		go func() {
			defer close(done)

			svc.ServeHTTP(leaver, req)
		}()

		stayer := bubbleClient(t, svc, resumeStream, atSnapshot(etagA, 1), "")
		release := leaver.holdWrites()

		require.NoError(t, svc.BroadcastConfigChange(resumeStream, change(etagB, 2)))
		<-leaver.entered
		synctest.Wait()

		// the leaver is gone while it is in a write and a newer event is published
		leave()
		require.NoError(t, svc.BroadcastConfigChange(resumeStream, change("ccc3", 3)))
		release()
		<-done
		synctest.Wait()

		assert.Equal(t, 1, svc.Connections())
		assert.Equal(t, []string{etagB, "ccc3"}, stayer.ids())
	})
}
