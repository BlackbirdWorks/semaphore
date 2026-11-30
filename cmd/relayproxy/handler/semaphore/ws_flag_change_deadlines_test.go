package semaphore_test

import (
	"net"
	"net/http"
	"net/http/httptest"
	"strings"
	"sync"
	"sync/atomic"
	"testing"
	"time"

	"github.com/gorilla/websocket"
	"github.com/stretchr/testify/assert"
	"github.com/stretchr/testify/require"

	controller "github.com/blackbirdworks/semaphore/cmd/relayproxy/handler/semaphore"
	"github.com/blackbirdworks/semaphore/cmd/relayproxy/helper"
	"github.com/blackbirdworks/semaphore/cmd/relayproxy/service/stream"
	"github.com/blackbirdworks/semaphore/notifier"
	"github.com/blackbirdworks/semaphore/testhelpers/fixtures"
)

// deadlineRecorder keeps the write deadlines that were set on the connections of a server.
type deadlineRecorder struct {
	reached   chan struct{}
	deadlines []time.Time
	want      int
	mu        sync.Mutex
}

// set records a deadline; a deadline that is not zero is a deadline of a write, and the recorder tells when it has
// seen the wanted number of them.
func (r *deadlineRecorder) set(deadline time.Time) {
	r.mu.Lock()
	defer r.mu.Unlock()

	if deadline.IsZero() {
		return
	}

	r.deadlines = append(r.deadlines, deadline)

	if len(r.deadlines) == r.want {
		close(r.reached)
	}
}

func (r *deadlineRecorder) seen() []time.Time {
	r.mu.Lock()
	defer r.mu.Unlock()

	return append([]time.Time(nil), r.deadlines...)
}

type recordingConn struct {
	net.Conn

	recorder *deadlineRecorder
}

func (c recordingConn) SetWriteDeadline(deadline time.Time) error {
	c.recorder.set(deadline)

	return c.Conn.SetWriteDeadline(deadline)
}

type recordingListener struct {
	net.Listener

	recorder *deadlineRecorder
}

func (l recordingListener) Accept() (net.Conn, error) {
	conn, err := l.Listener.Accept()
	if err != nil {
		return nil, err
	}

	return recordingConn{Conn: conn, recorder: l.recorder}, nil
}

// steppingClock returns a clock whose reading is an hour later at each call.
func steppingClock(start time.Time) func() time.Time {
	var calls atomic.Int64

	return func() time.Time {
		return start.Add(time.Duration(calls.Add(1)-1) * time.Hour)
	}
}

// wsServer serves the handler on a listener that records the write deadlines, and returns a client connected to it
// and a channel that is closed when the handler returned.
func wsServer(
	t *testing.T, svc stream.WebsocketService, recorder *deadlineRecorder, opts ...controller.WSOption,
) (*websocket.Conn, <-chan struct{}) {
	t.Helper()

	ctrl := controller.NewWsFlagChange(svc, newDefaultFlagsetMgr(), opts...)
	finished := make(chan struct{})
	mux := http.NewServeMux()

	handle := helper.Handle(ctrl.Handler, false)

	mux.HandleFunc(getWsV1Route, func(w http.ResponseWriter, r *http.Request) {
		defer close(finished)

		handle.ServeHTTP(w, r)
	})

	srv := httptest.NewUnstartedServer(mux)
	srv.Listener = recordingListener{Listener: srv.Listener, recorder: recorder}
	srv.Start()
	t.Cleanup(srv.Close)

	url := "ws" + strings.TrimPrefix(srv.URL, fixtures.KindHTTP) + fixtures.WebsocketFlagChangePath

	conn, resp, err := websocket.DefaultDialer.DialContext(t.Context(), url, nil)
	require.NoError(t, err)
	t.Cleanup(func() { require.NoError(t, resp.Body.Close()) })
	t.Cleanup(func() { _ = conn.Close() })

	return conn, finished
}

// Every write of a connection, a ping or a message, runs on a deadline that was set right before it, on the clock
// of the handler: the deadline of an earlier write is never the one of a later write, however long the connection
// was quiet.
func TestWSFlagChange_Handler_deadlines(t *testing.T) {
	t.Parallel()

	const deadline = 10 * time.Second

	// far in the future: a deadline that is in the past would fail the write
	start := time.Date(2100, time.November, 27, 12, 0, 0, 0, time.UTC)

	tests := []struct {
		name     string
		interval time.Duration
		// messages makes the test broadcast flag changes until the first one arrives
		messages  bool
		wantCount int
	}{
		{name: "pings", interval: 5 * time.Millisecond, wantCount: 3},
		{name: "messages", interval: time.Hour, messages: true, wantCount: 1},
	}
	for _, tt := range tests {
		t.Run(tt.name, func(t *testing.T) {
			t.Parallel()

			svc := stream.NewWebsocketService()
			t.Cleanup(svc.Close)

			recorder := &deadlineRecorder{reached: make(chan struct{}), want: tt.wantCount}
			conn, _ := wsServer(t, svc, recorder,
				controller.WithPingInterval(tt.interval), controller.WithWriteClock(steppingClock(start)))

			received, firstMsg := readFirstMessage(conn)

			if tt.messages {
				broadcastUntilRegistered(t, svc, notifier.DiffCache{}, firstMsg)
				<-received
			}

			<-recorder.reached

			got := recorder.seen()
			for i, seen := range got {
				assert.Equal(t, start.Add(time.Duration(i)*time.Hour).Add(deadline), seen, "write %d", i)
			}
		})
	}
}

// The handler ends when its client goes away, with the interval of the pings it was given, or the default one when
// that is zero.
func TestWSFlagChange_Handler_ends(t *testing.T) {
	t.Parallel()

	tests := []struct {
		clock    func() time.Time
		name     string
		interval time.Duration
	}{
		{name: "a short interval", interval: time.Millisecond},
		{
			// the deadline of every write is in the past: the first ping fails and the ping loop ends
			name: "a ping that cannot be written", interval: time.Millisecond,
			clock: func() time.Time { return time.Date(2000, time.January, 1, 0, 0, 0, 0, time.UTC) },
		},
		{name: "a zero interval uses the default", interval: 0},
	}
	for _, tt := range tests {
		t.Run(tt.name, func(t *testing.T) {
			t.Parallel()

			svc := stream.NewWebsocketService()
			t.Cleanup(svc.Close)

			opts := []controller.WSOption{controller.WithPingInterval(tt.interval)}
			if tt.clock != nil {
				opts = append(opts, controller.WithWriteClock(tt.clock))
			}

			conn, finished := wsServer(t, svc, &deadlineRecorder{reached: make(chan struct{}), want: -1}, opts...)

			require.NoError(t, conn.Close())
			<-finished
		})
	}
}
