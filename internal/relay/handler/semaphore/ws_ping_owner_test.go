package semaphore_test

import (
	"context"
	"fmt"
	"net"
	"net/http"
	"net/http/httptest"
	"runtime"
	"runtime/pprof"
	"strings"
	"sync"
	"testing"
	"time"

	"github.com/gorilla/websocket"
	"github.com/stretchr/testify/require"

	"github.com/blackbirdworks/semaphore/internal/relay/handler/semaphore"
	"github.com/blackbirdworks/semaphore/internal/relay/helper"
	"github.com/blackbirdworks/semaphore/internal/relay/service/stream"
	"github.com/blackbirdworks/semaphore/testhelpers/fixtures"
)

// labelKey is the profiler label that tells the goroutines of one row of the test from the ones of another.
const labelKey = "wsrow"

// pingHold holds the first ping of the connections of a server inside its write, until the test lets it go, and says
// when the connection was closed by the end of the request.
type pingHold struct {
	entered   chan struct{}
	release   chan struct{}
	closed    chan struct{}
	enterOnce sync.Once
	closeOnce sync.Once
}

type holdConn struct {
	net.Conn

	hold *pingHold
}

type holdListener struct {
	net.Listener

	hold *pingHold
}

func newPingHold() *pingHold {
	return &pingHold{entered: make(chan struct{}), release: make(chan struct{}), closed: make(chan struct{})}
}

// SetWriteDeadline is called right before each write of the connection: the first one is held.
func (c holdConn) SetWriteDeadline(deadline time.Time) error {
	if !deadline.IsZero() {
		c.hold.enterOnce.Do(func() {
			close(c.hold.entered)
			<-c.hold.release
		})
	}

	err := c.Conn.SetWriteDeadline(deadline)
	if err != nil {
		return fmt.Errorf("set write deadline: %w", err)
	}

	return nil
}

func (c holdConn) Close() error {
	c.hold.closeOnce.Do(func() { close(c.hold.closed) })

	err := c.Conn.Close()
	if err != nil {
		return fmt.Errorf("close: %w", err)
	}

	return nil
}

func (l holdListener) Accept() (net.Conn, error) {
	conn, err := l.Listener.Accept()
	if err != nil {
		return nil, fmt.Errorf("accept: %w", err)
	}

	return holdConn{Conn: conn, hold: l.hold}, nil
}

// handlerWaits tells whether the handler of the row (its goroutines carry the label of the row) is waiting for a group
// of goroutines. The dump of the goroutines lists the labels, so one row never sees the handler of another.
func handlerWaits(row string) bool {
	var dump strings.Builder

	//nolint:errcheck // in-memory buffer write never fails
	_ = pprof.Lookup("goroutine").WriteTo(&dump, 1)

	for stack := range strings.SplitSeq(dump.String(), "\n\n") {
		if strings.Contains(stack, `"`+labelKey+`":"`+row+`"`) &&
			strings.Contains(stack, "(*WSFlagChange).Handler") && strings.Contains(stack, "(*WaitGroup).Wait") {
			return true
		}
	}

	return false
}

// The ping loop belongs to its connection: the handler does not return, and does not release the connection, before
// the loop returned, when the client goes away and when the server ends the request (the shutdown). A ping that is
// stuck in its write holds the handler; when it is let go the loop ends and then the handler does.
func TestWSFlagChange_Handler_WaitsForThePingLoop(t *testing.T) {
	t.Parallel()

	tests := []struct {
		end  func(client *websocket.Conn, endRequest context.CancelFunc)
		name string
	}{
		{
			name: "the client disconnects",
			//nolint:errcheck // best-effort cleanup in test teardown
			end: func(client *websocket.Conn, _ context.CancelFunc) { _ = client.Close() },
		},
		{
			name: "the server ends the request",
			end:  func(_ *websocket.Conn, endRequest context.CancelFunc) { endRequest() },
		},
	}

	for _, tt := range tests {
		t.Run(tt.name, func(t *testing.T) {
			t.Parallel()

			svc := stream.NewWebsocketBroker(stream.WithFlagDetails(true))

			//nolint:errcheck // best-effort cleanup in test teardown
			t.Cleanup(func() { _ = svc.Close(context.Background()) })

			ctrl := semaphore.NewWsFlagChange(svc, newDefaultFlagsetMgr(), semaphore.WithPingInterval(1))
			handle := helper.Handle(ctrl.Handler, false)
			requestCtx, endRequest := context.WithCancel(t.Context())
			finished := make(chan struct{})
			hold := newPingHold()
			mux := http.NewServeMux()

			mux.HandleFunc(getWsV1Route, func(w http.ResponseWriter, r *http.Request) {
				defer close(finished)

				pprof.Do(requestCtx, pprof.Labels(labelKey, tt.name), func(ctx context.Context) {
					handle.ServeHTTP(w, r.WithContext(ctx))
				})
			})

			srv := httptest.NewUnstartedServer(mux)
			srv.Listener = holdListener{Listener: srv.Listener, hold: hold}
			srv.Start()

			t.Cleanup(srv.Close)

			letGo := sync.OnceFunc(func() { close(hold.release) })

			t.Cleanup(letGo)

			url := "ws" + strings.TrimPrefix(srv.URL, fixtures.KindHTTP) + fixtures.WebsocketFlagChangePath

			client, resp, err := websocket.DefaultDialer.DialContext(t.Context(), url, nil)
			require.NoError(t, err)
			require.NoError(t, resp.Body.Close())

			// the first ping is stuck in its write
			<-hold.entered

			tt.end(client, endRequest)

			// the request ended: the connection was closed. From there the handler waits for the loop, and does not
			// return.
			<-hold.closed

			for !handlerWaits(tt.name) {
				select {
				case <-finished:
					require.FailNow(t, "the handler returned while the ping loop was still running")
				default:
					runtime.Gosched()
				}
			}

			// the loop is held in its write, so the handler is held with it
			select {
			case <-finished:
				require.FailNow(t, "the handler returned while the ping loop was still running")
			default:
			}

			// the ping is let go: its write fails (the connection is closed), the loop returns, and then the handler
			letGo()

			<-finished
		})
	}
}
