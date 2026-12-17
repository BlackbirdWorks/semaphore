package semaphore_test

import (
	"context"
	"net/http"
	"net/http/httptest"
	"runtime"
	"strings"
	"sync"
	"sync/atomic"
	"testing"
	"time"

	"github.com/gorilla/websocket"
	"github.com/stretchr/testify/require"

	"github.com/blackbirdworks/semaphore/internal/relay/handler/semaphore"
	"github.com/blackbirdworks/semaphore/internal/relay/helper"
	"github.com/blackbirdworks/semaphore/internal/relay/service/stream"
	"github.com/blackbirdworks/semaphore/notifier"
	"github.com/blackbirdworks/semaphore/testhelpers/fixtures"
)

// wsFleet connects clients websocket clients that read and count every message to a relay handler.
func wsFleet(tb testing.TB, clients int, opts ...semaphore.WSOption) (*stream.WebsocketBroker, *atomic.Int64, string) {
	tb.Helper()

	service := stream.NewWebsocketBroker()
	ctrl := semaphore.NewWsFlagChange(service, newDefaultFlagsetMgr(), opts...)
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
			_ = conn.Close()
		}

		readers.Wait()
		server.Close()
		_ = service.Close(context.Background())
		_ = service.WaitForCleanup(cleanupContext(tb))
	})

	require.Eventually(tb, func() bool { return service.Connections() == clients }, 30*time.Second, time.Millisecond)

	return service, received, url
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

	service, received, _ := wsFleet(t, clients, semaphore.WithPingInterval(time.Millisecond))
	diff := notifier.DiffCache{}

	// a client is registered before it takes a broadcast: broadcast until every client has read one
	bound := time.Now().Add(30 * time.Second)
	for received.Load() < clients {
		require.True(t, time.Now().Before(bound), "every client receives a message")
		service.BroadcastFlagChanges(fixtures.FlagsetDefault, diff)
		runtime.Gosched()
	}

	before := received.Load()

	var wg sync.WaitGroup

	for range broadcasters {
		wg.Go(func() {
			for range broadcastsEach {
				service.BroadcastFlagChanges(fixtures.FlagsetDefault, diff)
			}
		})
	}

	wg.Wait()

	// the connections are still written to after the flood: no turn was left taken
	bound = time.Now().Add(30 * time.Second)
	for received.Load() < before+clients {
		require.True(t, time.Now().Before(bound), "every client is reached after the flood")
		service.BroadcastFlagChanges(fixtures.FlagsetDefault, diff)
		runtime.Gosched()
	}
}
