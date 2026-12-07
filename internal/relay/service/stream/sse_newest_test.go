package stream_test

import (
	"bufio"
	"bytes"
	"context"
	"errors"
	"fmt"
	"net/http"
	"net/http/httptest"
	"sync"
	"testing"
	"testing/synctest"

	sseclient "github.com/r3labs/sse/v2"
	"github.com/stretchr/testify/assert"
	"github.com/stretchr/testify/require"

	"github.com/blackbirdworks/semaphore/internal/relay/service/stream"
)

// bubbleWriter is the response of a client that lives in a synctest bubble: it records what is written, and it can hold
// the writes (a client that does not read) until the test lets them go.
type bubbleWriter struct {
	header http.Header
	// hold, when not nil, is read before every write after the preamble: the write waits for a value or the close.
	hold    chan struct{}
	entered chan struct{}
	buf     bytes.Buffer
	mu      sync.Mutex
	status  int
}

func newBubbleWriter() *bubbleWriter {
	return &bubbleWriter{header: http.Header{}, entered: make(chan struct{}, 64)}
}

func (w *bubbleWriter) Header() http.Header { return w.header }

func (w *bubbleWriter) WriteHeader(status int) {
	w.mu.Lock()
	w.status = status
	w.mu.Unlock()
}
func (*bubbleWriter) Flush() {}

func (w *bubbleWriter) Write(data []byte) (int, error) {
	w.mu.Lock()
	hold := w.hold
	w.mu.Unlock()

	if hold != nil {
		w.entered <- struct{}{}

		<-hold
	}

	w.mu.Lock()
	defer w.mu.Unlock()

	got, err := w.buf.Write(data)
	if err != nil {
		return got, fmt.Errorf("write: %w", err)
	}

	return got, nil
}

// holdWrites makes the next writes wait; the returned function lets them go.
func (w *bubbleWriter) holdWrites() func() {
	hold := make(chan struct{})

	w.mu.Lock()
	w.hold = hold
	w.mu.Unlock()

	return func() {
		w.mu.Lock()
		w.hold = nil
		w.mu.Unlock()

		close(hold)
	}
}

// wire returns what the client has read so far, as an EventSource reports it, and forgets it.
func (w *bubbleWriter) wire() []wireEvent {
	w.mu.Lock()
	data := bytes.Clone(w.buf.Bytes())
	w.buf.Reset()
	w.mu.Unlock()

	out := make(chan wireEvent, 256)

	readWire(bufio.NewScanner(bytes.NewReader(data)), out)

	var events []wireEvent

	for event := range out {
		if event.comment == "" {
			events = append(events, event)
		}
	}

	return events
}

// ids are the ids of the events the client has read since the last call.
func (w *bubbleWriter) ids() []string {
	events := w.wire()
	ids := make([]string, 0, len(events))

	for _, event := range events {
		ids = append(ids, event.id)
	}

	return ids
}

// bubbleClient connects a client to a stream of the service and waits until it is subscribed and told of the state.
func bubbleClient(
	t *testing.T, svc *stream.SSEBroker, streamID string, state stream.State, lastID string,
) *bubbleWriter {
	t.Helper()

	ctx, cancel := context.WithCancel(t.Context())
	req := httptest.NewRequestWithContext(ctx, http.MethodGet, "/?stream="+streamID, http.NoBody)

	if lastID != "" {
		req.Header.Set("Last-Event-ID", lastID)
	}

	if state != nil {
		req = req.WithContext(stream.ContextWithState(req.Context(), state))
	}

	writer := newBubbleWriter()
	done := make(chan struct{})

	go func() {
		defer close(done)

		svc.ServeHTTP(writer, req)
	}()

	t.Cleanup(func() {
		cancel()
		<-done
	})

	synctest.Wait()

	return writer
}

func atSnapshot(etag string, snapshot uint64) stream.State {
	return func() (stream.ConfigIdentity, error) {
		return stream.ConfigIdentity{ETag: etag, Snapshot: snapshot}, nil
	}
}

func change(etag string, snapshot uint64) stream.ConfigIdentity {
	return stream.ConfigIdentity{ETag: etag, Snapshot: snapshot}
}

func staleSSE(limiter *stream.Limiter) uint64 { return limiter.Stats().Stale[stream.TransportSSE] }

// A client that connects after a newer state is served never gets the event of an older one, whatever it sent as its
// Last-Event-ID: the CI failure of a stream whose queued delivery of the previous generation reached an observer that
// had just connected.
func TestSSEServiceNeverAnnouncesAStateOlderThanTheOneTheClientConnectedAt(t *testing.T) {
	t.Parallel()

	tests := []struct {
		name   string
		lastID string
		// catchUp is what the client is told at once
		catchUp []string
		// wantQueued is what it is told of the queued events 5 and 6: the event of 6 is the state it connected at, which
		// a client that holds its id (or was told it by the catch-up) is not told again and a client without an id is
		wantQueued []string
	}{
		{name: "no Last-Event-ID", wantQueued: []string{etagB}},
		{name: "the id of the state served", lastID: etagB},
		{name: "an older id", lastID: etagA, catchUp: []string{etagB}},
		{name: "an unknown id", lastID: unknownID, catchUp: []string{etagB}},
	}
	for _, tt := range tests {
		t.Run(tt.name, func(t *testing.T) {
			t.Parallel()

			synctest.Test(t, func(t *testing.T) {
				limiter := stream.NewLimiter()
				svc := stream.NewSSEBroker(stream.WithLimiter(limiter))

				t.Cleanup(func() { _ = svc.Close(context.Background()) })

				// the relay serves the state of snapshot 6; the deliveries of 5 and 6 are still queued
				client := bubbleClient(t, svc, resumeStream, atSnapshot(etagB, 6), tt.lastID)
				assert.ElementsMatch(t, tt.catchUp, client.ids())

				require.NoError(t, svc.BroadcastConfigChange(resumeStream, change(etagA, 5)))
				require.NoError(t, svc.BroadcastConfigChange(resumeStream, change(etagB, 6)))
				synctest.Wait()
				assert.Equal(t, tt.wantQueued, nilIfEmpty(client.ids()))
				assert.EqualValues(t, 1, staleSSE(limiter))

				// the next change is the first the client hears of
				require.NoError(t, svc.BroadcastConfigChange(resumeStream, change("ccc3", 7)))
				synctest.Wait()
				assert.Equal(t, []string{"ccc3"}, client.ids())
				assert.EqualValues(t, 1, staleSSE(limiter))
			})
		})
	}
}

// The clients of the stream of a key and of the public stream of a flag set each have their own state: both streams
// get the broadcast, and each drops what its client has.
func TestSSEServiceKeyedAndPublicStreamsKeepTheirOwnFloor(t *testing.T) {
	t.Parallel()

	synctest.Test(t, func(t *testing.T) {
		limiter := stream.NewLimiter()
		svc := stream.NewSSEBroker(stream.WithLimiter(limiter))

		t.Cleanup(func() { _ = svc.Close(context.Background()) })

		keyed := bubbleClient(t, svc, resumeStream, atSnapshot(etagB, 6), "")
		public := bubbleClient(t, svc, stream.AnonymousStreamPrefix+resumeStream, atSnapshot(etagA, 5), "")

		// the public client is in the write of the event of its own state when the next one comes: it gets both, in order
		release := public.holdWrites()

		require.NoError(t, svc.BroadcastConfigChange(resumeStream, change(etagA, 5)))
		<-public.entered
		require.NoError(t, svc.BroadcastConfigChange(resumeStream, change(etagB, 6)))

		release()
		synctest.Wait()

		// the keyed client drops the older event and is told of the one of its state
		assert.Equal(t, []string{etagB}, keyed.ids())
		assert.Equal(t, []string{etagA, etagB}, public.ids())
		assert.EqualValues(t, 1, staleSSE(limiter))
	})
}

// A client that does not read gets the newest event when it reads again, and the ones in between are counted: it is
// never handed an older event after a newer one, whatever the order the publications arrive in.
func TestSSEServiceALateClientEndsOnTheNewestState(t *testing.T) {
	t.Parallel()

	tests := []struct {
		name string
		// published are the snapshots in the order the broadcasts are made, after the first one that the client reads
		published []uint64
		// want are the snapshots the client reads after the first one
		want  []string
		stale uint64
	}{
		{name: "nothing newer", published: nil, want: []string{}, stale: 0},
		{name: "five newer ones", published: []uint64{3, 4, 5, 6, 7}, want: []string{"s7"}, stale: 4},
		{name: "arriving in the wrong order", published: []uint64{5, 4, 3}, want: []string{"s5"}, stale: 2},
		{name: "newer, then older, then newest", published: []uint64{4, 3, 6}, want: []string{"s6"}, stale: 2},
		{name: "one newer one", published: []uint64{3}, want: []string{"s3"}, stale: 0},
	}
	for _, tt := range tests {
		t.Run(tt.name, func(t *testing.T) {
			t.Parallel()

			synctest.Test(t, func(t *testing.T) {
				limiter := stream.NewLimiter()
				svc := stream.NewSSEBroker(stream.WithLimiter(limiter))

				t.Cleanup(func() { _ = svc.Close(context.Background()) })

				client := bubbleClient(t, svc, resumeStream, atSnapshot("s0", 0), "")
				release := client.holdWrites()

				// the first event is in the write that does not return
				require.NoError(t, svc.BroadcastConfigChange(resumeStream, change("s2", 2)))
				<-client.entered

				for _, snapshot := range tt.published {
					require.NoError(
						t,
						svc.BroadcastConfigChange(
							resumeStream,
							change("s"+digit(snapshot), snapshot),
						),
					)
				}

				// the publisher did not wait for the client: the broadcasts returned
				release()
				synctest.Wait()

				ids := client.ids()
				require.NotEmpty(t, ids)
				assert.Equal(t, "s2", ids[0])
				assert.Equal(t, tt.want, ids[1:])
				assert.Equal(t, tt.stale, staleSSE(limiter))
			})
		})
	}
}

// A stalled client of one flag set delays no other flag set: the publisher never waits for it.
func TestSSEServiceAStalledClientDelaysNoOtherFlagSet(t *testing.T) {
	t.Parallel()

	synctest.Test(t, func(t *testing.T) {
		svc := stream.NewSSEBroker()

		t.Cleanup(func() { _ = svc.Close(context.Background()) })

		stalled := bubbleClient(t, svc, "one", atSnapshot("s0", 0), "")
		other := bubbleClient(t, svc, "two", atSnapshot("s0", 0), "")
		release := stalled.holdWrites()

		for snapshot := uint64(1); snapshot <= 100; snapshot++ {
			id := "s" + string(rune('0'+snapshot%10))
			require.NoError(t, svc.BroadcastConfigChange("one", change(id, snapshot)))
		}

		require.NoError(t, svc.BroadcastConfigChange("two", change("t1", 1)))
		synctest.Wait()

		assert.Equal(t, []string{"t1"}, other.ids())

		release()
		synctest.Wait()
		assert.NotEmpty(t, stalled.ids())
	})
}

// A client library that is not ours reads the stream: the frames are the ones an EventSource reads, with the id of the
// configuration and the message event.
func TestSSEServiceIsReadableByAThirdPartyClient(t *testing.T) {
	t.Parallel()

	svc := stream.NewSSEBroker()

	t.Cleanup(func() { _ = svc.Close(context.Background()) })

	srv := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		svc.ServeHTTP(w, r)
	}))
	t.Cleanup(srv.Close)

	subscribed := make(chan struct{})

	svc.SetOnSubscribe(func(string) { close(subscribed) })

	client := sseclient.NewClient(srv.URL + "?stream=" + resumeStream)
	events := make(chan *sseclient.Event, 1)

	ctx, cancel := context.WithCancel(t.Context())
	done := make(chan error, 1)

	go func() {
		done <- client.SubscribeWithContext(ctx, "", func(event *sseclient.Event) {
			// the library calls this on the goroutine that reads the response: it never waits for the test once the
			// test is over
			select {
			case events <- event:
			case <-ctx.Done():
			}
		})
	}()

	t.Cleanup(func() {
		cancel()

		err := <-done
		assert.True(t, err == nil || errors.Is(err, context.Canceled))
	})

	<-subscribed

	// the client is subscribed once the callback ran: the one event waits in its place until the response is read
	require.NoError(t, svc.BroadcastConfigChange(resumeStream, stream.ConfigIdentity{ETag: "feed1"}))

	waitCtx, stop := context.WithTimeout(t.Context(), resumeWait)
	defer stop()

	select {
	case event := <-events:
		assert.Equal(t, "feed1", string(event.ID))
		assert.Equal(t, "message", string(event.Event))
		assert.JSONEq(t, `{"type":"refetchEvaluation","etag":"feed1"}`, string(event.Data))
	case <-waitCtx.Done():
		require.FailNow(t, "the event was not delivered")
	}
}

// An event with no order known (snapshot zero) is the oldest of all: it never reaches a client that has the state or an
// event of any swap, and it never overwrites a newer event that waits for the client.
func TestSSEServiceAnEventWithNoOrderIsTheOldest(t *testing.T) {
	t.Parallel()

	tests := []struct {
		name      string
		events    []stream.ConfigIdentity
		wantIDs   []string
		connected uint64
		wantStale uint64
	}{
		{
			name: "after a newer event", connected: 0,
			events:  []stream.ConfigIdentity{change("fff6", 6), change("ggg7", 0)},
			wantIDs: []string{"fff6"}, wantStale: 1,
		},
		{
			name: "after the state the client connected at", connected: 6,
			events:  []stream.ConfigIdentity{change("ggg7", 0)},
			wantIDs: nil, wantStale: 1,
		},
		{
			name: "to a client that has nothing", connected: 0,
			events:  []stream.ConfigIdentity{change("ggg7", 0)},
			wantIDs: []string{"ggg7"},
		},
	}
	for _, tt := range tests {
		t.Run(tt.name, func(t *testing.T) {
			t.Parallel()

			synctest.Test(t, func(t *testing.T) {
				limiter := stream.NewLimiter()
				svc := stream.NewSSEBroker(stream.WithLimiter(limiter))

				t.Cleanup(func() { _ = svc.Close(context.Background()) })

				client := bubbleClient(t, svc, resumeStream, atSnapshot(etagB, tt.connected), etagB)
				assert.Empty(t, client.ids())

				for _, event := range tt.events {
					require.NoError(t, svc.BroadcastConfigChange(resumeStream, event))
				}

				synctest.Wait()
				assert.Equal(t, tt.wantIDs, nilIfEmpty(client.ids()))
				assert.Equal(t, tt.wantStale, staleSSE(limiter))
			})
		})
	}
}

// An event with no order known that is queued first, while the client reads the state it connects at, is dropped when
// that state is newer: the floor rose after the event was offered.
func TestSSEServiceAnEventWithNoOrderQueuedBeforeTheStateIsDropped(t *testing.T) {
	t.Parallel()

	synctest.Test(t, func(t *testing.T) {
		limiter := stream.NewLimiter()
		svc := stream.NewSSEBroker(stream.WithLimiter(limiter))

		t.Cleanup(func() { _ = svc.Close(context.Background()) })

		// the client is subscribed when it reads its state: the event comes in between
		state := func() (stream.ConfigIdentity, error) {
			err := svc.BroadcastConfigChange(resumeStream, change("ggg7", 0))

			return change(etagB, 6), err
		}

		client := bubbleClient(t, svc, resumeStream, state, etagB)

		synctest.Wait()

		assert.Empty(t, client.ids())
		assert.Equal(t, uint64(1), staleSSE(limiter))
	})
}
