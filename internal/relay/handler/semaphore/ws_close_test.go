package semaphore_test

import (
	"context"
	"errors"
	"fmt"
	"io"
	"log/slog"
	"net/http"
	"net/http/httptest"
	"slices"
	"strings"
	"sync"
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
	"github.com/blackbirdworks/semaphore/pkgs/logctx"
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

// orderedBroker records the order in which the handler makes the close of the service wait for a connection and
// takes the connection out of the service.
type orderedBroker struct {
	stream.WebsocketService

	calls []string
	mu    sync.Mutex
}

// onClosing runs a function once, inside the log call of the handler for the end of a read.
type onClosing struct {
	slog.Handler

	run func()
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

func (o *orderedBroker) Linger() func() {
	o.record("linger")

	return o.WebsocketService.Linger()
}

func (o *orderedBroker) Deregister(c stream.WebsocketConnector) {
	o.record("deregister")
	o.WebsocketService.Deregister(c)
}

func (o *orderedBroker) record(call string) {
	o.mu.Lock()
	defer o.mu.Unlock()

	o.calls = append(o.calls, call)
}

func (o *orderedBroker) first() string {
	o.mu.Lock()
	defer o.mu.Unlock()

	return slices.Concat(o.calls, []string{""})[0]
}

func (onClosing) Enabled(context.Context, slog.Level) bool { return true }

func (o onClosing) Handle(_ context.Context, record slog.Record) error { //nolint:gocritic // slog.Handler signature
	if record.Message == "closing websocket connection" {
		o.run()
	}

	return nil
}

// newWsFlagChange is [semaphore.NewWsFlagChange] for options that are valid.
func newWsFlagChange(
	tb testing.TB, broker stream.WebsocketService, sets service.FlagSetResolver, opts ...semaphore.WSOption,
) *semaphore.WSFlagChange {
	tb.Helper()

	ctrl, err := semaphore.NewWsFlagChange(broker, sets, opts...)
	require.NoError(tb, err)

	return ctrl
}

// closeServer serves the WebSocket stream behind the stream limiter and returns a client of it.
func closeServer(
	t *testing.T, limiter *stream.Limiter, ctrl *semaphore.WSFlagChange, logger *slog.Logger,
) *websocket.Conn {
	t.Helper()

	handler := middleware.StreamLimiter(limiter, stream.TransportWebsocket, service.APIKeys{})(
		helper.Handle(ctrl.Handler, false))
	srv := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		handler.ServeHTTP(w, r.WithContext(logctx.With(r.Context(), logger)))
	}))
	t.Cleanup(srv.Close)

	url := "ws" + strings.TrimPrefix(srv.URL, fixtures.KindHTTP) + fixtures.WebsocketFlagChangePath
	conn, resp, err := websocket.DefaultDialer.DialContext(t.Context(), url, nil)
	require.NoError(t, err)
	require.NoError(t, resp.Body.Close())

	//nolint:errcheck // best-effort cleanup in test teardown
	t.Cleanup(func() { _ = conn.Close() })

	return conn
}

func drainStreams(t *testing.T, limiter *stream.Limiter, _ *websocket.Conn) {
	t.Helper()
	require.NoError(t, limiter.Drain(t.Context(), time.Nanosecond,
		func(context.Context, time.Duration) error { return nil }))
}

// writeMore sends after the relay ended the stream: the writes are taken, a closed socket would answer with a reset.
// Many writes, so that a reset of an earlier one fails a later one.
func writeMore(t *testing.T, conn *websocket.Conn) {
	t.Helper()

	for range 500 {
		require.NoError(t, conn.WriteMessage(websocket.TextMessage, []byte("more")))
	}
}

// readToClose reads conn until the close frame of the relay, answering the pings that wait ahead of it. It returns the
// code of the frame and the errors of the pongs.
func readToClose(t *testing.T, conn *websocket.Conn) (int, error) {
	t.Helper()

	var pongErrs []error

	conn.SetPingHandler(func(data string) error {
		pongErrs = append(pongErrs, conn.WriteControl(websocket.PongMessage, []byte(data), time.Time{}))

		return nil
	})

	var readErr error
	for readErr == nil {
		_, _, readErr = conn.ReadMessage()
	}

	var closed *websocket.CloseError

	require.ErrorAs(t, readErr, &closed)

	return closed.Code, errors.Join(pongErrs...)
}

// A client that has not read for a while when the relay ends its connection still reads the close frame: the socket is
// not closed under what the client sends next. The stream slot and the connection are given up before that. The bounds
// of the close are so long that time decides nothing: each row ends on what the client does.
func TestWSFlagChange_Handler_close(t *testing.T) {
	t.Parallel()

	tooLong := func(t *testing.T, _ *stream.Limiter, conn *websocket.Conn) {
		t.Helper()
		require.NoError(t, conn.WriteMessage(websocket.TextMessage, make([]byte, overLong)))
	}

	// the relay ends the connection itself, while it is set up
	none := func(*testing.T, *stream.Limiter, *websocket.Conn) {}

	tests := []struct {
		end       func(t *testing.T, limiter *stream.Limiter, conn *websocket.Conn)
		name      string
		wantFirst string
		wantCode  int
		withdrawn bool
		// discards: the relay drops what the client sends unread, so it ends when the client closes its socket
		discards bool
		// revoked: the access of the client ends between the close frame of the library and the wait for the client
		revoked bool
	}{
		{name: "the drain of the shutdown", end: drainStreams, wantCode: websocket.CloseGoingAway},
		{name: "a message over the limit", end: tooLong, discards: true, wantCode: websocket.CloseMessageTooBig},
		{
			name: "a message over the limit, then the access ends", end: tooLong, discards: true, revoked: true,
			wantCode: websocket.CloseMessageTooBig,
		},
		{
			name: "the access ended while the connection was set up", withdrawn: true, end: none,
			wantCode: websocket.CloseGoingAway,
		},
		{
			name: "a message over the limit after the access ended", withdrawn: true, end: tooLong, discards: true,
			wantCode: websocket.CloseGoingAway,
		},
	}

	for _, tt := range tests {
		t.Run(tt.name, func(t *testing.T) {
			t.Parallel()

			broker := stream.NewWebsocketBroker()
			ordered := &orderedBroker{WebsocketService: broker}
			limiter := stream.NewLimiter()

			var sets service.FlagSetResolver = newDefaultFlagsetMgr()
			if tt.withdrawn {
				sets = &withdrawnFlagSets{FlagSetResolver: sets}
			}

			revoke := sync.OnceFunc(func() {
				if !tt.revoked {
					return
				}

				for _, closer := range broker.DisconnectFlagSet(fixtures.FlagsetDefault) {
					closer()
				}
			})

			ctrl := newWsFlagChange(t, ordered, sets, semaphore.WithPingInterval(5*time.Millisecond),
				semaphore.WithCloseBounds(time.Hour, time.Hour))
			conn := closeServer(t, limiter, ctrl, slog.New(onClosing{run: revoke}))

			if !tt.withdrawn {
				require.Eventually(t, func() bool { return broker.Connections() == 1 }, 5*time.Second, time.Millisecond)
			}

			// the client does not read from here: pings queue up ahead of the close frame
			tt.end(t, limiter, conn)

			require.Eventually(t, func() bool { return limiter.Open() == 0 && broker.Connections() == 0 },
				5*time.Second, time.Millisecond)

			writeMore(t, conn)

			code, pongErr := readToClose(t, conn)

			assert.Equal(t, tt.wantCode, code)
			assert.Equal(t, "linger", ordered.first())
			require.NoError(t, pongErr)

			if tt.discards {
				require.NoError(t, conn.Close())
			}

			require.NoError(t, broker.Close(t.Context()))
		})
	}
}

// The wait for the close of the client ends at its bound, whatever the client does.
func TestWSFlagChange_Handler_closeHold(t *testing.T) {
	t.Parallel()

	// guard is far over every bound of a row: it ends a row whose relay does not close the socket
	const guard = 30 * time.Second

	// silent reads the close frame, answers nothing and then sees the relay close the socket
	silent := func(t *testing.T, conn *websocket.Conn) {
		t.Helper()

		conn.SetPingHandler(func(string) error { return nil })
		conn.SetCloseHandler(func(int, string) error { return nil })

		var readErr error
		for readErr == nil {
			_, _, readErr = conn.ReadMessage()
		}

		var closed *websocket.CloseError

		require.ErrorAs(t, readErr, &closed)
		assert.Equal(t, websocket.CloseGoingAway, closed.Code)

		ctx, cancel := context.WithTimeout(t.Context(), guard)
		defer cancel()

		//nolint:errcheck // the guard: it ends the read below, which then fails
		stop := context.AfterFunc(ctx, func() { _ = conn.NetConn().Close() })
		defer stop()

		_, err := io.Copy(io.Discard, conn.NetConn())
		assert.NoError(t, err, "the relay did not close the socket")
	}
	// talking sends pongs, which move the read deadline of a connection that is not in its wait, until a write fails
	talking := func(t *testing.T, conn *websocket.Conn) {
		t.Helper()

		ctx, cancel := context.WithTimeout(t.Context(), guard)
		defer cancel()

		var err error
		for err == nil && ctx.Err() == nil {
			err = conn.WriteControl(websocket.PongMessage, nil, time.Time{})
		}

		assert.Error(t, err, "the relay did not close the socket")
	}

	tests := []struct {
		client    func(t *testing.T, conn *websocket.Conn)
		name      string
		wantConns int
	}{
		{name: "a client that never answers", client: silent},
		{name: "a client that keeps sending", client: talking},
	}

	for _, tt := range tests {
		t.Run(tt.name, func(t *testing.T) {
			t.Parallel()

			broker := stream.NewWebsocketBroker()
			limiter := stream.NewLimiter()
			ctrl := newWsFlagChange(t, broker, newDefaultFlagsetMgr(),
				semaphore.WithCloseBounds(time.Hour, 100*time.Millisecond))
			conn := closeServer(t, limiter, ctrl, slog.New(slog.DiscardHandler))

			require.Eventually(t, func() bool { return broker.Connections() == 1 }, 5*time.Second, time.Millisecond)

			drainStreams(t, limiter, conn)
			tt.client(t, conn)

			assert.Equal(t, tt.wantConns, broker.Connections())
			require.NoError(t, broker.Close(t.Context()))
		})
	}
}

func TestNewWsFlagChange(t *testing.T) {
	t.Parallel()

	tests := []struct {
		wantErr  error
		name     string
		wantText string
		opts     []semaphore.WSOption
	}{
		{name: "the default bounds"},
		{name: "bounds that are set", opts: []semaphore.WSOption{semaphore.WithCloseBounds(1, 1)}},
		{
			name: "no turn wait", opts: []semaphore.WSOption{semaphore.WithCloseBounds(0, time.Second)},
			wantErr:  &semaphore.CloseBoundsError{Hold: time.Second},
			wantText: "websocket close bounds must be positive: turn wait 0s, hold 1s",
		},
		{
			name: "a negative hold", opts: []semaphore.WSOption{semaphore.WithCloseBounds(time.Second, -1)},
			wantErr:  &semaphore.CloseBoundsError{TurnWait: time.Second, Hold: -1},
			wantText: "websocket close bounds must be positive: turn wait 1s, hold -1ns",
		},
	}

	for _, tt := range tests {
		t.Run(tt.name, func(t *testing.T) {
			t.Parallel()

			ctrl, err := semaphore.NewWsFlagChange(stream.NewWebsocketBroker(), newDefaultFlagsetMgr(), tt.opts...)

			assert.Equal(t, tt.wantErr, err)
			assert.Equal(t, tt.wantErr == nil, ctrl != nil)

			if tt.wantText != "" {
				assert.EqualError(t, err, tt.wantText)
			}
		})
	}
}
