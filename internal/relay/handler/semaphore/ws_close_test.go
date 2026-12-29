package semaphore_test

import (
	"context"
	"fmt"
	"net/http/httptest"
	"strings"
	"sync/atomic"
	"testing"
	"time"

	"github.com/gorilla/websocket"
	"github.com/stretchr/testify/assert"
	"github.com/stretchr/testify/require"

	"github.com/blackbirdworks/semaphore/internal/relay/api/middleware"
	"github.com/blackbirdworks/semaphore/internal/relay/handler/semaphore"
	"github.com/blackbirdworks/semaphore/internal/relay/helper"
	"github.com/blackbirdworks/semaphore/internal/relay/service"
	"github.com/blackbirdworks/semaphore/internal/relay/service/stream"
	"github.com/blackbirdworks/semaphore/testhelpers/fixtures"
)

// overLong is a message far over what a client may send.
const overLong = 8 << 10

// withdrawnFlagSets serves the flag set of a request once, then no more: the access of the client ended while its
// connection was set up.
type withdrawnFlagSets struct {
	service.FlagSetResolver

	asked atomic.Bool
}

func (w *withdrawnFlagSets) FlagSetName(apiKey string) (string, error) {
	if w.asked.Swap(true) {
		return "withdrawn", nil
	}

	name, err := w.FlagSetResolver.FlagSetName(apiKey)
	if err != nil {
		return "", fmt.Errorf("resolve: %w", err)
	}

	return name, nil
}

// A client that has not read for a while when the relay ends its connection still reads the close frame: the socket is
// not closed under what the client sends next. The stream slot and the connection are given up before that.
func TestWSFlagChange_Handler_close(t *testing.T) {
	t.Parallel()

	drain := func(t *testing.T, limiter *stream.Limiter, _ *websocket.Conn) {
		t.Helper()
		require.NoError(t, limiter.Drain(t.Context(), time.Nanosecond,
			func(context.Context, time.Duration) error { return nil }))
	}
	tooLong := func(t *testing.T, _ *stream.Limiter, conn *websocket.Conn) {
		t.Helper()
		require.NoError(t, conn.WriteMessage(websocket.TextMessage, make([]byte, overLong)))
	}

	// the relay ends the connection itself, while it is set up
	none := func(*testing.T, *stream.Limiter, *websocket.Conn) {}

	tests := []struct {
		end       func(t *testing.T, limiter *stream.Limiter, conn *websocket.Conn)
		name      string
		wantCode  int
		withdrawn bool
	}{
		{name: "the drain of the shutdown", end: drain, wantCode: websocket.CloseGoingAway},
		{name: "a message over the limit", end: tooLong, wantCode: websocket.CloseMessageTooBig},
		{
			name: "the access ended while the connection was set up", withdrawn: true, end: none,
			wantCode: websocket.CloseGoingAway,
		},
	}

	for _, tt := range tests {
		t.Run(tt.name, func(t *testing.T) {
			t.Parallel()

			broker := stream.NewWebsocketBroker()
			limiter := stream.NewLimiter()

			var sets service.FlagSetResolver = newDefaultFlagsetMgr()
			if tt.withdrawn {
				sets = &withdrawnFlagSets{FlagSetResolver: sets}
			}

			ctrl := semaphore.NewWsFlagChange(broker, sets, semaphore.WithPingInterval(5*time.Millisecond))
			srv := httptest.NewServer(middleware.StreamLimiter(limiter, stream.TransportWebsocket, service.APIKeys{})(
				helper.Handle(ctrl.Handler, false)))
			t.Cleanup(srv.Close)

			url := "ws" + strings.TrimPrefix(srv.URL, fixtures.KindHTTP) + fixtures.WebsocketFlagChangePath
			conn, resp, err := websocket.DefaultDialer.DialContext(t.Context(), url, nil)
			require.NoError(t, err)
			require.NoError(t, resp.Body.Close())

			//nolint:errcheck // best-effort cleanup in test teardown
			t.Cleanup(func() { _ = conn.Close() })

			if !tt.withdrawn {
				require.Eventually(t, func() bool { return broker.Connections() == 1 }, 5*time.Second, time.Millisecond)
			}

			// the client does not read from here: pings queue up ahead of the close frame
			tt.end(t, limiter, conn)

			require.Eventually(t, func() bool { return limiter.Open() == 0 && broker.Connections() == 0 },
				5*time.Second, time.Millisecond)

			// what the client sends now is taken: a closed socket would answer with a reset
			require.NoError(t, conn.WriteMessage(websocket.TextMessage, []byte("first")))
			require.NoError(t, conn.WriteMessage(websocket.TextMessage, []byte("second")))

			var pongErrs []error

			conn.SetPingHandler(func(data string) error {
				pongErrs = append(pongErrs,
					conn.WriteControl(websocket.PongMessage, []byte(data), time.Time{}))

				return nil
			})

			var readErr error
			for readErr == nil {
				_, _, readErr = conn.ReadMessage()
			}

			var closed *websocket.CloseError

			require.ErrorAs(t, readErr, &closed)
			assert.Equal(t, tt.wantCode, closed.Code)

			for _, pongErr := range pongErrs {
				require.NoError(t, pongErr)
			}

			require.NoError(t, broker.Close(t.Context()))
		})
	}
}

// The close of the service waits for a connection that is read for the close of its client, and no longer than its
// context allows.
func TestWebsocketBroker_Linger(t *testing.T) {
	t.Parallel()

	tests := []struct {
		wantErr error
		name    string
		leave   bool
	}{
		{name: "a connection that is done does not hold the close", leave: true},
		{name: "the end of the context cuts the wait", wantErr: context.Canceled},
	}

	for _, tt := range tests {
		t.Run(tt.name, func(t *testing.T) {
			t.Parallel()

			broker := stream.NewWebsocketBroker()
			done := broker.Linger()
			t.Cleanup(done)

			ctx, cancel := context.WithCancel(t.Context())
			defer cancel()

			if tt.leave {
				done()
			} else {
				cancel()
			}

			assert.ErrorIs(t, broker.Close(ctx), tt.wantErr)
		})
	}
}
