package stream_test

import (
	"bytes"
	"context"
	"encoding/json"
	"errors"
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

	"github.com/blackbirdworks/semaphore/cmd/relayproxy/service/stream"
	"github.com/blackbirdworks/semaphore/modules/core/flagdef"
	"github.com/blackbirdworks/semaphore/notifier"
	"github.com/blackbirdworks/semaphore/testhelpers/fixtures"
)

var errErrorWebsocketConnection = errors.New("error websocket connection")

// mockConn is a websocket client that counts what it is sent. A write waits for its gate when there is one.
type mockConn struct {
	failWith error
	gate     chan struct{}
	received chan struct{}
	// closedSignal is closed with the first Close.
	closedSignal chan struct{}
	writes       atomic.Int64
	closes       atomic.Int64
	closeOnce    sync.Once
}

func newMockConn() *mockConn {
	return &mockConn{received: make(chan struct{}, 64), closedSignal: make(chan struct{})}
}

func (m *mockConn) WritePrepared(*websocket.PreparedMessage, time.Duration) error {
	if m.gate != nil {
		<-m.gate
	}

	if m.failWith != nil {
		return m.failWith
	}

	m.writes.Add(1)

	select {
	case m.received <- struct{}{}:
	default:
	}

	return nil
}

func (m *mockConn) Close() error {
	m.closes.Add(1)
	m.closeOnce.Do(func() { close(m.closedSignal) })

	return nil
}

// waitIdle waits until the service has nothing queued or being written.
func waitIdle(tb testing.TB, svc *stream.WebsocketServiceImpl) {
	tb.Helper()

	ctx, cancel := context.WithTimeout(tb.Context(), anonBound)
	defer cancel()

	require.NoError(tb, svc.WaitIdle(ctx))
}

// awaitSignal waits for the signal; the guard ends the wait only when the test has failed.
func awaitSignal[T any](tb testing.TB, signal <-chan T, failure string) {
	tb.Helper()

	guard := time.NewTimer(anonBound)
	defer guard.Stop()

	select {
	case <-signal:
	case <-guard.C:
		require.FailNow(tb, failure)
	}
}

// closeBounded closes the service and fails the test, after releasing what the writers may be stuck on, when the close
// does not return within the bound.
func closeBounded(tb testing.TB, svc *stream.WebsocketServiceImpl, release func()) {
	tb.Helper()

	done := make(chan struct{})

	go func() {
		svc.Close()
		close(done)
	}()

	select {
	case <-done:
	case <-time.After(anonBound):
		release()
		require.FailNow(tb, "the service did not close within the bound")
	}
}

// liveConn is a websocket connection of a real upgrade: the service writes to the server side, the test reads the
// client side.
type liveConn struct {
	server *websocket.Conn
	client *websocket.Conn
	mu     sync.Mutex
}

func (c *liveConn) WritePrepared(msg *websocket.PreparedMessage, timeout time.Duration) error {
	c.mu.Lock()
	defer c.mu.Unlock()

	// real time on purpose: a network deadline is enforced by the runtime, not by a clock of the program
	_ = c.server.SetWriteDeadline(time.Now().Add(timeout))

	return c.server.WritePreparedMessage(msg)
}

func (c *liveConn) Close() error { return c.server.Close() }

// dial opens real websocket connections to a test server and returns the pair of one.
func dial(tb testing.TB) *liveConn {
	tb.Helper()

	upgrader := websocket.Upgrader{}
	accepted := make(chan *websocket.Conn, 1)
	done := make(chan struct{})

	srv := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		conn, err := upgrader.Upgrade(w, r, nil)
		if err != nil {
			return
		}

		accepted <- conn

		<-done
	}))

	tb.Cleanup(func() {
		close(done)
		srv.Close()
	})

	client, resp, err := websocket.DefaultDialer.DialContext(
		tb.Context(),
		"ws"+strings.TrimPrefix(srv.URL, "http"),
		nil,
	)
	require.NoError(tb, err)

	_ = resp.Body.Close()

	tb.Cleanup(func() { _ = client.Close() })

	var server *websocket.Conn

	select {
	case server = <-accepted:
	case <-time.After(anonBound):
		require.FailNow(tb, "the server did not accept the connection")
	}

	tb.Cleanup(func() { _ = server.Close() })

	return &liveConn{server: server, client: client}
}

// encoded is what the relay sent for a diff before the writers existed: [websocket.Conn.WriteJSON] of the diff, which
// is the encoder of the standard library with its newline.
func encoded(tb testing.TB, payload any) []byte {
	tb.Helper()

	var buf bytes.Buffer

	require.NoError(tb, json.NewEncoder(&buf).Encode(payload))

	return buf.Bytes()
}

// next reads the next message of the client side.
func (c *liveConn) next(tb testing.TB) []byte {
	tb.Helper()

	_ = c.client.SetReadDeadline(time.Now().Add(anonBound))

	kind, data, err := c.client.ReadMessage()
	require.NoError(tb, err)
	require.Equal(tb, websocket.TextMessage, kind)

	return data
}

func sensitiveDiffCache() notifier.DiffCache {
	beforeQuery := `user.email eq "before@example.com"`
	afterQuery := `user.email eq "after@example.com"`
	enabled := fixtures.VariationEnabled

	return notifier.DiffCache{
		Deleted: map[string]flagdef.Flag{
			"deleted-flag": &flagdef.InternalFlag{
				Variations: &map[string]*any{fixtures.VariationEnabled: new(any(true))},
				Rules: &[]flagdef.Rule{
					{Query: &beforeQuery, VariationResult: &enabled},
				},
			},
		},
		Added: map[string]flagdef.Flag{
			"added-flag": &flagdef.InternalFlag{
				Variations: &map[string]*any{fixtures.VariationEnabled: new(any(true))},
				Rules: &[]flagdef.Rule{
					{Query: &afterQuery, VariationResult: &enabled},
				},
			},
		},
		Updated: map[string]notifier.DiffUpdated{
			"updated-flag": {
				Before: &flagdef.InternalFlag{Rules: &[]flagdef.Rule{{Query: &beforeQuery}}},
				After:  &flagdef.InternalFlag{Rules: &[]flagdef.Rule{{Query: &afterQuery}}},
			},
		},
	}
}

func TestBroadcastFlagChangesPayload(t *testing.T) {
	t.Parallel()

	diff := sensitiveDiffCache()
	tests := []struct {
		expected any
		name     string
		wantWire string
		options  []stream.Option
	}{
		{
			name:     "includes flag details by default",
			expected: diff,
		},
		{
			name:    "omits flag details when disabled",
			options: []stream.Option{stream.WithFlagDetails(false)},
			// the bytes of the same message on main, where every client's WriteJSON made them
			wantWire: `{"deleted":{"deleted-flag":{}},"added":{"added-flag":{}},"updated":{"updated-flag":{}}}` + "\n",
			// the field order of the wire format: deleted, added, updated
			expected: struct {
				Deleted map[string]struct{} `json:"deleted"`
				Added   map[string]struct{} `json:"added"`
				Updated map[string]struct{} `json:"updated"`
			}{
				Deleted: map[string]struct{}{"deleted-flag": {}},
				Added:   map[string]struct{}{"added-flag": {}},
				Updated: map[string]struct{}{"updated-flag": {}},
			},
		},
	}

	for _, tt := range tests {
		t.Run(tt.name, func(t *testing.T) {
			t.Parallel()

			svc := stream.NewWebsocketService(tt.options...)
			t.Cleanup(svc.Close)

			conn := dial(t)
			svc.Register(conn, fixtures.FlagsetDefault)

			svc.BroadcastFlagChanges(fixtures.FlagsetDefault, diff)

			got := conn.next(t)

			// the wire format is the one of the per-client WriteJSON: same bytes, newline included
			assert.Equal(t, string(encoded(t, tt.expected)), string(got))
			assert.JSONEq(t, string(encoded(t, tt.expected)), string(got))

			if tt.wantWire != "" {
				assert.Equal(t, tt.wantWire, string(got))
			}
		})
	}
}

// Every client of the flag set gets every broadcast, in the order of the broadcasts, with the bytes that a WriteJSON
// of the diff made; a client of another flag set gets nothing.
func TestBroadcastFlagChangesOrderAndIsolation(t *testing.T) {
	t.Parallel()

	const (
		clients    = 5
		broadcasts = 8
	)

	svc := stream.NewWebsocketService()
	t.Cleanup(svc.Close)

	mine := make([]*liveConn, clients)
	for i := range mine {
		mine[i] = dial(t)
		svc.Register(mine[i], fixtures.FlagsetDefault)
	}

	other := newMockConn()
	svc.Register(other, "flagset-b")

	want := make([][]byte, broadcasts)

	for i := range broadcasts {
		diff := notifier.DiffCache{Added: map[string]flagdef.Flag{
			"flag-" + strings.Repeat("x", i): &flagdef.InternalFlag{},
		}}
		want[i] = encoded(t, diff)

		svc.BroadcastFlagChanges(fixtures.FlagsetDefault, diff)
	}

	for n, client := range mine {
		for i := range broadcasts {
			assert.Equal(t, string(want[i]), string(client.next(t)), "client %d, message %d", n, i)
		}
	}

	waitIdle(t, svc)
	assert.Zero(t, other.writes.Load(), "a client of another flag set gets nothing")
	assert.Equal(t, uint64(clients*broadcasts), svc.Stats().Writes)
}

func TestBroadcastFlagChangesPerFlagset(t *testing.T) {
	t.Parallel()

	tests := []struct {
		want             map[string]int64
		name             string
		broadcastFlagset string
	}{
		{
			name:             "broadcast on flagset-a only reaches flagset-a clients",
			broadcastFlagset: fixtures.FlagsetLower,
			want:             map[string]int64{"a1": 1, "a2": 1, "b1": 0},
		},
		{
			name:             "broadcast on flagset-b only reaches flagset-b clients",
			broadcastFlagset: "flagset-b",
			want:             map[string]int64{"a1": 0, "a2": 0, "b1": 1},
		},
		{
			name:             "broadcast on a flagset without client reaches nobody",
			broadcastFlagset: "flagset-c",
			want:             map[string]int64{"a1": 0, "a2": 0, "b1": 0},
		},
	}

	for _, tt := range tests {
		t.Run(tt.name, func(t *testing.T) {
			t.Parallel()

			svc := stream.NewWebsocketService()
			t.Cleanup(svc.Close)

			conns := map[string]*mockConn{"a1": newMockConn(), "a2": newMockConn(), "b1": newMockConn()}
			svc.Register(conns["a1"], fixtures.FlagsetLower)
			svc.Register(conns["a2"], fixtures.FlagsetLower)
			svc.Register(conns["b1"], "flagset-b")

			svc.BroadcastFlagChanges(tt.broadcastFlagset, notifier.DiffCache{})
			waitIdle(t, svc)

			got := map[string]int64{}
			for name, conn := range conns {
				got[name] = conn.writes.Load()
			}

			assert.Equal(t, tt.want, got)
		})
	}
}

func TestDeregister(t *testing.T) {
	t.Parallel()

	svc := stream.NewWebsocketService()
	t.Cleanup(svc.Close)

	conn := newMockConn()
	svc.Register(conn, fixtures.FlagsetDefault)
	svc.Deregister(conn)

	svc.BroadcastFlagChanges(fixtures.FlagsetDefault, notifier.DiffCache{})
	waitIdle(t, svc)

	assert.Zero(t, conn.writes.Load(), "nothing is written after the deregistration")
	assert.Zero(t, svc.Connections())
}

// Close ends the writers and closes every connection once; a broadcast after it reaches nobody.
func TestClose(t *testing.T) {
	t.Parallel()

	svc := stream.NewWebsocketService()
	conn1, conn2 := newMockConn(), newMockConn()
	svc.Register(conn1, fixtures.FlagsetDefault)
	svc.Register(conn2, fixtures.FlagsetDefault)

	// a writer is started and idle when the service closes
	svc.BroadcastFlagChanges(fixtures.FlagsetDefault, notifier.DiffCache{})
	waitIdle(t, svc)
	require.Equal(t, int64(1), conn1.writes.Load())

	closeBounded(t, svc, func() {})
	closeBounded(t, svc, func() {})

	svc.BroadcastFlagChanges(fixtures.FlagsetDefault, notifier.DiffCache{})

	assert.Equal(t, int64(1), conn1.writes.Load(), "nothing is written after the close")
	assert.Equal(t, int64(1), conn2.writes.Load(), "nothing is written after the close")
	assert.Equal(t, int64(1), conn1.closes.Load(), "the connection is closed once")
	assert.Equal(t, int64(1), conn2.closes.Load(), "the connection is closed once")
	assert.Zero(t, svc.Connections())
	assert.Zero(t, svc.Stats().Writers, "the writers ended")
	require.NoError(t, svc.WaitForCleanup(anonBound))
}

// A client whose write fails is closed and removed; the others still get the change and nothing deadlocks (see
// https://github.com/thomaspoignant/go-feature-flag/issues/3144).
func TestBroadcastFlagChangesDeadLock(t *testing.T) {
	t.Parallel()

	svc := stream.NewWebsocketService()
	t.Cleanup(svc.Close)

	good, bad := newMockConn(), newMockConn()
	bad.failWith = errErrorWebsocketConnection

	svc.Register(good, fixtures.FlagsetDefault)
	svc.Register(bad, fixtures.FlagsetDefault)

	svc.BroadcastFlagChanges(fixtures.FlagsetDefault, notifier.DiffCache{})
	waitIdle(t, svc)

	assert.Equal(t, int64(1), good.writes.Load())
	assert.Equal(t, int64(1), bad.closes.Load(), "a client whose write failed is closed")
	assert.Equal(t, 1, svc.Connections(), "and removed")
	assert.Equal(t, uint64(1), svc.Stats().WriteErrors)
}
