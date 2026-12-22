package semaphore_test

import (
	"context"
	"net/http"
	"net/http/httptest"
	"strings"
	"sync"
	"sync/atomic"
	"testing"
	"time"

	"github.com/gorilla/websocket"
	"github.com/stretchr/testify/require"

	"github.com/blackbirdworks/semaphore/internal/relay/handler/semaphore"
	"github.com/blackbirdworks/semaphore/internal/relay/helper"
	"github.com/blackbirdworks/semaphore/internal/relay/service"
	"github.com/blackbirdworks/semaphore/internal/relay/service/stream"
	"github.com/blackbirdworks/semaphore/notifier"
	"github.com/blackbirdworks/semaphore/testhelpers/fixtures"
)

// heldFlagsetMgr holds the handler in its read of the baseline: FlagSet blocks until release is closed.
type heldFlagsetMgr struct {
	*mockFlagsetManagerSSE

	entered chan struct{}
	release chan struct{}
	once    sync.Once
}

// wsFleet connects clients websocket clients that read and count every message to a relay handler.
func wsFleet(tb testing.TB, clients int, opts ...semaphore.WSOption) (*stream.WebsocketBroker, *atomic.Int64) {
	tb.Helper()

	broker := stream.NewWebsocketBroker(stream.WithFlagDetails(true))
	ctrl := semaphore.NewWsFlagChange(broker, newDefaultFlagsetMgr(), opts...)
	mux := http.NewServeMux()
	mux.Handle(getWsV1Route, helper.Handle(ctrl.Handler, false))

	server := httptest.NewServer(mux)
	url := "ws" + strings.TrimPrefix(server.URL, fixtures.KindHTTP) + fixtures.WebsocketFlagChangePath

	received := &atomic.Int64{}

	var readers sync.WaitGroup

	conns := make([]*websocket.Conn, 0, clients)

	for range clients {
		conn, resp, err := (&websocket.Dialer{HandshakeTimeout: 10 * time.Second}).DialContext(tb.Context(), url, nil)
		require.NoError(tb, err)
		require.NoError(tb, resp.Body.Close())

		conns = append(conns, conn)

		readers.Go(func() {
			for {
				_, _, readErr := conn.ReadMessage()
				if readErr != nil {
					return
				}

				received.Add(1)
			}
		})
	}

	tb.Cleanup(func() {
		for _, conn := range conns {
			//nolint:errcheck // best-effort cleanup in test teardown
			_ = conn.Close()
		}

		readers.Wait()
		server.Close()
		//nolint:errcheck // best-effort cleanup in test teardown
		_ = broker.Close(context.Background())
		//nolint:errcheck // error ignored; test checks side effects or faults
		_ = broker.WaitForCleanup(cleanupContext(tb))
	})

	require.Eventually(tb, func() bool { return broker.Connections() == clients }, 30*time.Second, time.Millisecond)

	return broker, received
}

// Many broadcasters write to many connections while the ping loops write too: no connection is written by two writers
// at once (the websocket library panics when it is), and every client is reached.
func TestWSFlagChange_BroadcastersShareConnections(t *testing.T) {
	t.Parallel()

	const (
		clients        = 64
		broadcasters   = 32
		broadcastsEach = 20
	)

	broker, received := wsFleet(t, clients, semaphore.WithPingInterval(time.Millisecond))
	diff := notifier.DiffCache{}

	// a registered client is held until its handler took the baseline, and a client with a full queue is closed (a
	// diff cannot be skipped): one broadcast fills no queue, and the writers are idle when every client took it
	broker.BroadcastFlagChanges(fixtures.FlagsetDefault, diff)
	require.NoError(t, broker.WaitIdle(t.Context()))
	require.Eventually(t, func() bool { return received.Load() == clients }, 30*time.Second, time.Millisecond,
		"every client receives a message")

	var wg sync.WaitGroup

	for range broadcasters {
		wg.Go(func() {
			for range broadcastsEach {
				broker.BroadcastFlagChanges(fixtures.FlagsetDefault, diff)
			}
		})
	}

	wg.Wait()

	require.Positive(t, received.Load(), "the clients read messages")
}

//nolint:ireturn // implements service.FlagSetResolver
func (m *heldFlagsetMgr) FlagSet(key string) (service.FlagSet, error) {
	m.once.Do(func() { close(m.entered) })
	<-m.release

	return m.mockFlagsetManagerSSE.FlagSet(key)
}

// A client is registered before its handler took the baseline, and the service holds what is broadcast to it until
// then. A diff cannot be skipped, so a client that has WebsocketQueueDepth messages waiting is closed: a burst of
// broadcasts in that window closes a healthy client, as a slow one. A test that must reach every client broadcasts
// once, not in a loop.
func TestWSFlagChange_HeldClientOverflowIsClosed(t *testing.T) {
	t.Parallel()

	mgr := &heldFlagsetMgr{
		mockFlagsetManagerSSE: newDefaultFlagsetMgr(),
		entered:               make(chan struct{}),
		release:               make(chan struct{}),
	}

	broker := stream.NewWebsocketBroker(stream.WithFlagDetails(true))
	ctrl := semaphore.NewWsFlagChange(broker, mgr)
	mux := http.NewServeMux()
	mux.Handle(getWsV1Route, helper.Handle(ctrl.Handler, false))

	server := httptest.NewServer(mux)
	t.Cleanup(server.Close)
	//nolint:errcheck // best-effort cleanup in test teardown
	t.Cleanup(func() { _ = broker.Close(context.Background()) })

	url := "ws" + strings.TrimPrefix(server.URL, fixtures.KindHTTP) + fixtures.WebsocketFlagChangePath

	conn, resp, err := websocket.DefaultDialer.DialContext(t.Context(), url, nil)
	require.NoError(t, err)
	require.NoError(t, resp.Body.Close())

	//nolint:errcheck // best-effort cleanup in test teardown
	t.Cleanup(func() { _ = conn.Close() })

	<-mgr.entered
	require.Equal(t, 1, broker.Connections())

	for range stream.WebsocketQueueDepth + 1 {
		broker.BroadcastFlagChanges(fixtures.FlagsetDefault, notifier.DiffCache{})
	}

	require.Equal(t, uint64(1), broker.Stats().QueueFull)

	close(mgr.release)

	_, _, err = conn.ReadMessage()
	require.Error(t, err)
}
