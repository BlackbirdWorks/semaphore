package stream_test

import (
	"bytes"
	"context"
	"encoding/json/jsontext"
	"encoding/json/v2"
	"errors"
	"fmt"
	"net/http"
	"net/http/httptest"
	"os"
	"runtime"
	"strings"
	"sync"
	"sync/atomic"
	"testing"
	"time"

	"github.com/gorilla/websocket"
	"github.com/stretchr/testify/assert"
	"github.com/stretchr/testify/require"

	"github.com/blackbirdworks/semaphore/internal/relay/service/stream"
	"github.com/blackbirdworks/semaphore/modules/core/flagdef"
	"github.com/blackbirdworks/semaphore/notifier"
	"github.com/blackbirdworks/semaphore/pkgs/jsonkit"
	"github.com/blackbirdworks/semaphore/testhelpers/fixtures"
	"github.com/blackbirdworks/semaphore/testhelpers/testclient"
)

const (
	anonBound = 5 * time.Second
	setA      = "a"
	setB      = "b"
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

// liveConn is a websocket connection of a real upgrade: the service writes to the server side, the test reads the
// client side.
type liveConn struct {
	server *websocket.Conn
	client *websocket.Conn
	mu     sync.Mutex
}

// blockedCloseConn is a client whose transport blocks: its write waits for writeGate and its Close for closeGate.
type blockedCloseConn struct {
	// entered tells the test that a write began.
	entered      chan<- struct{}
	writeGate    <-chan struct{}
	closeGate    <-chan struct{}
	closeEntered chan<- struct{}
	closes       atomic.Int64
	// started is set when a write began.
	started atomic.Bool
}

// budgetConn is a client of a group that shares a budget of stalls: a write that takes a unit of the budget does not
// read until the test ends the deadline (expire), then fails with a timeout; the others take their messages at once.
type budgetConn struct {
	budget *atomic.Int64
	expire <-chan struct{}
	// stalled is told when a write starts to stall.
	stalled chan<- struct{}
	writes  atomic.Int64
	closed  atomic.Int64
}

// flagsetServerConn is the relay side of a real websocket connection.
type flagsetServerConn struct{ conn *websocket.Conn }

// closableConn counts what a websocket connection is told and whether it is closed.
type closableConn struct {
	mu     sync.Mutex
	writes int
	closed int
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
func waitIdle(tb testing.TB, svc *stream.WebsocketBroker) {
	tb.Helper()

	ctx, cancel := context.WithTimeout(tb.Context(), anonBound)
	defer cancel()

	require.NoError(tb, svc.WaitIdle(ctx))
}

// awaitSignal waits for the signal; the guard ends the wait only when the test has failed.
func awaitSignal[T any](tb testing.TB, signal <-chan T, failure string) {
	tb.Helper()

	select {
	case <-signal:
	case <-budget(tb).Done():
		require.FailNow(tb, failure)
	}
}

// closeBounded closes the service and fails the test, after releasing what the writers may be stuck on, when the close
// does not return within the bound.
func closeBounded(tb testing.TB, svc *stream.WebsocketBroker, release func()) {
	tb.Helper()

	done := make(chan struct{})

	go func() {
		//nolint:errcheck // best-effort cleanup in test teardown
		_ = svc.Close(context.Background())

		close(done)
	}()

	select {
	case <-done:
	case <-budget(tb).Done():
		release()
		require.FailNow(tb, "the service did not close within the bound")
	}
}

func (c *liveConn) WritePrepared(msg *websocket.PreparedMessage, timeout time.Duration) error {
	c.mu.Lock()
	defer c.mu.Unlock()

	// real time on purpose: a network deadline is enforced by the runtime, not by a clock of the program
	//idioms:allow wallclock: socket deadline uses Go runtime poller clock
	//nolint:errcheck // best-effort socket deadline update
	_ = c.server.SetWriteDeadline(time.Now().Add(timeout))

	err := c.server.WritePreparedMessage(msg)
	if err != nil {
		return fmt.Errorf("write prepared message: %w", err)
	}

	return nil
}

func (c *liveConn) Close() error {
	err := c.server.Close()
	if err != nil {
		return fmt.Errorf("close: %w", err)
	}

	return nil
}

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

	//nolint:errcheck // best-effort cleanup in test teardown
	_ = resp.Body.Close()

	//nolint:errcheck // best-effort cleanup in test teardown
	tb.Cleanup(func() { _ = client.Close() })

	var server *websocket.Conn

	select {
	case server = <-accepted:
	case <-budget(tb).Done():
		require.FailNow(tb, "the server did not accept the connection")
	}

	//nolint:errcheck // best-effort cleanup in test teardown
	tb.Cleanup(func() { _ = server.Close() })

	return &liveConn{server: server, client: client}
}

// encoded is what the relay sent for a diff before the writers existed: [websocket.Conn.WriteJSON] of the diff, which
// is the encoder of the standard library with its newline.
func encoded(tb testing.TB, payload any) []byte {
	tb.Helper()

	var buf bytes.Buffer

	require.NoError(tb, json.MarshalWrite(&buf, payload, jsonkit.Wire()))
	_ = buf.WriteByte('\n')

	return buf.Bytes()
}

// next reads the next message of the client side.
func (c *liveConn) next(tb testing.TB) []byte {
	tb.Helper()

	//idioms:allow wallclock: socket deadline uses Go runtime poller clock
	//nolint:errcheck // best-effort socket deadline update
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
			name:     "includes flag details when enabled",
			options:  []stream.Option{stream.WithFlagDetails(true)},
			expected: diff,
		},
		{
			// the default: a relay without server.inProcessEvaluation must not tell its clients the targeting rules
			name: "omits flag details by default",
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

			svc := stream.NewWebsocketBroker(tt.options...)

			//nolint:errcheck // best-effort cleanup in test teardown
			t.Cleanup(func() { _ = svc.Close(context.Background()) })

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

	svc := stream.NewWebsocketBroker(stream.WithFlagDetails(true))

	//nolint:errcheck // best-effort cleanup in test teardown
	t.Cleanup(func() { _ = svc.Close(context.Background()) })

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

			svc := stream.NewWebsocketBroker(stream.WithFlagDetails(true))

			//nolint:errcheck // best-effort cleanup in test teardown
			t.Cleanup(func() { _ = svc.Close(context.Background()) })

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

	svc := stream.NewWebsocketBroker(stream.WithFlagDetails(true))

	//nolint:errcheck // best-effort cleanup in test teardown
	t.Cleanup(func() { _ = svc.Close(context.Background()) })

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

	svc := stream.NewWebsocketBroker(stream.WithFlagDetails(true))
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
	require.NoError(t, svc.WaitForCleanup(boundedContext(t, anonBound)))
}

// A client whose write fails is closed and removed; the others still get the change and nothing deadlocks (see
// https://github.com/thomaspoignant/go-feature-flag/issues/3144).
func TestBroadcastFlagChangesDeadLock(t *testing.T) {
	t.Parallel()

	svc := stream.NewWebsocketBroker(stream.WithFlagDetails(true))

	//nolint:errcheck // best-effort cleanup in test teardown
	t.Cleanup(func() { _ = svc.Close(context.Background()) })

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

func (c *blockedCloseConn) WritePrepared(*websocket.PreparedMessage, time.Duration) error {
	c.started.Store(true)

	// the test counts the first writes only; the later ones must not wait for it
	select {
	case c.entered <- struct{}{}:
	default:
	}

	<-c.writeGate

	return nil
}

func (c *blockedCloseConn) Close() error {
	c.closes.Add(1)

	select {
	case c.closeEntered <- struct{}{}:
	default:
	}

	<-c.closeGate

	return nil
}

// broadcastsReturn runs the broadcasts on their own goroutine and fails the test when they do not return: a broadcast
// that waits for a client never ends here, because the transport is blocked.
func broadcastsReturn(tb testing.TB, svc *stream.WebsocketBroker, flagset string, count int) {
	tb.Helper()

	done := make(chan struct{})

	go func() {
		defer close(done)

		for range count {
			svc.BroadcastFlagChanges(flagset, notifier.DiffCache{})
		}
	}()

	awaitSignal(tb, done, "the broadcast waited for a client")
}

// Retiring a client for a full queue does no network I/O on the goroutine of the broadcast, whether the client is
// inside a write or waits for a writer: its close runs apart from the broadcast (a write is running) or on a writer of
// the pool (the client waits), and the broadcast goes on to other flag sets while that close is blocked.
func TestWebsocketQueueFullCloseNeverBlocksTheBroadcast(t *testing.T) {
	t.Parallel()

	tests := []struct {
		name string
		// clients of the flag set: with a pool of 8 the flag set holds 2 writers, so with 3 clients one waits.
		clients int
		// broadcasts fill the queue of the retired client: one message of a client that waits is queued already, the
		// message of a client inside a write is not.
		broadcasts int
		// wantCloseWaits is set when the retired client waits for a writer of its flag set.
		wantCloseWaits bool
	}{
		{name: "the client is inside a write", clients: 1, broadcasts: stream.WebsocketQueueDepth + 1},
		{
			name: "the client waits for a writer", clients: 3, broadcasts: stream.WebsocketQueueDepth,
			wantCloseWaits: true,
		},
	}

	for _, tt := range tests {
		t.Run(tt.name, func(t *testing.T) {
			t.Parallel()

			svc := stream.NewWebsocketBroker(stream.WithWebsocketWriters(8))

			//nolint:errcheck // best-effort cleanup in test teardown
			t.Cleanup(func() { _ = svc.Close(context.Background()) })

			writeGate, closeGate := make(chan struct{}), make(chan struct{})

			var openWrites, openCloses sync.Once

			// the gates open before the service closes, whatever the outcome
			t.Cleanup(func() {
				openWrites.Do(func() { close(writeGate) })
				openCloses.Do(func() { close(closeGate) })
			})

			entered, closeEntered := make(chan struct{}, 8), make(chan struct{}, 8)
			conns := make([]*blockedCloseConn, tt.clients)

			for i := range conns {
				conns[i] = &blockedCloseConn{
					entered: entered, writeGate: writeGate, closeGate: closeGate, closeEntered: closeEntered,
				}
				svc.Register(conns[i], setA)
			}

			other := newMockConn()
			svc.Register(other, setB)

			svc.BroadcastFlagChanges(setA, notifier.DiffCache{})

			// the writers that the flag set may hold are inside their write
			for range min(tt.clients, 2) {
				awaitSignal(t, entered, "a write did not start")
			}

			retired := conns[0]

			for _, conn := range conns {
				if conn.started.Load() != tt.wantCloseWaits {
					retired = conn
				}
			}

			// the queue holds its depth; the next broadcast finds it full
			broadcastsReturn(t, svc, setA, tt.broadcasts)

			assert.Equal(t, uint64(1), svc.Stats().QueueFull, "the client that does not keep up is counted once")

			// another flag set gets its message while the close is blocked or waits
			svc.BroadcastFlagChanges(setB, notifier.DiffCache{})
			awaitSignal(t, other.received, "the other flag set did not get its message")

			if tt.wantCloseWaits {
				assert.Zero(t, retired.closes.Load(), "the close waits for a writer of its flag set")

				openWrites.Do(func() { close(writeGate) })
			}

			awaitSignal(t, closeEntered, "the retired client was not closed")

			// its close is blocked now, and the next message of the other flag set still arrives
			svc.BroadcastFlagChanges(setB, notifier.DiffCache{})
			awaitSignal(t, other.received, "the other flag set did not get the next message")

			assert.Equal(t, int64(1), retired.closes.Load(), "the connection is closed once")
			// the clients of the flag set, less the retired one, and the one of the other flag set
			assert.Equal(t, tt.clients, svc.Connections(), "the retired client left")
		})
	}
}

func (c *budgetConn) WritePrepared(*websocket.PreparedMessage, time.Duration) error {
	for {
		left := c.budget.Load()
		if left == 0 {
			c.writes.Add(1)

			return nil
		}

		if c.budget.CompareAndSwap(left, left-1) {
			break
		}
	}

	c.stalled <- struct{}{}

	<-c.expire

	return fmt.Errorf("write: %w", os.ErrDeadlineExceeded)
}

func (c *budgetConn) Close() error {
	c.closed.Add(1)

	return nil
}

// One flag set cannot hold more than its share of the writers: with a pool of 16 it holds 4, however many of its
// clients do not read. A healthy client of another flag set gets its message meanwhile, and when the stalled writes
// time out and their clients are closed, the other clients of the flag set take their messages, each in order.
func TestWebsocketFlagsetCapKeepsFlagsetsApart(t *testing.T) {
	t.Parallel()

	const (
		writers = 16
		// capped is the share of one flag set: a quarter of the pool.
		capped  = writers / 4
		waiting = 3
	)

	svc := stream.NewWebsocketBroker(stream.WithWebsocketWriters(writers))

	//nolint:errcheck // best-effort cleanup in test teardown
	t.Cleanup(func() { _ = svc.Close(context.Background()) })

	expire := make(chan struct{})

	var expired sync.Once

	t.Cleanup(func() { expired.Do(func() { close(expire) }) })

	var budget atomic.Int64

	budget.Store(capped)

	stalled := make(chan struct{}, capped+waiting)
	clients := make([]*budgetConn, capped+waiting)

	for i := range clients {
		clients[i] = &budgetConn{budget: &budget, expire: expire, stalled: stalled}
		svc.Register(clients[i], setA)
	}

	healthy := newMockConn()
	svc.Register(healthy, setB)

	// two broadcasts: the second one waits behind the first for every client
	svc.BroadcastFlagChanges(setA, notifier.DiffCache{})
	svc.BroadcastFlagChanges(setA, notifier.DiffCache{})

	for range capped {
		awaitSignal(t, stalled, "a write did not stall")
	}

	// all the writers that the flag set may hold are blocked, and the others wait for them: they are counted
	assert.Equal(t, uint64(waiting), svc.Stats().CapDeferred, "the clients that wait for the cap")

	svc.BroadcastFlagChanges(setB, notifier.DiffCache{})
	awaitSignal(t, healthy.received, "the other flag set waited for the stalled clients")

	// a fifth writer would have taken a message of a waiting client: none did, and none stalled beyond the budget
	assert.Empty(t, stalled, "no more than the cap of writers is blocked")

	for _, client := range clients {
		assert.Zero(t, client.writes.Load(), "nobody took a message while the writers are blocked")
	}

	// the deadline ends: the blocked clients are closed, the others take both messages
	expired.Do(func() { close(expire) })

	waitIdle(t, svc)

	stats := svc.Stats()
	assert.Equal(t, uint64(capped), stats.WriteTimeouts)
	assert.Equal(t, uint64(2*waiting+1), stats.Writes, "two messages for each waiting client, one for flag set b")
	assert.Zero(t, stats.Pending)
	assert.Equal(t, waiting+1, svc.Connections())

	var took, closed int64

	for _, client := range clients {
		took += client.writes.Load()
		closed += client.closed.Load()

		if client.closed.Load() == 0 {
			assert.Equal(t, int64(2), client.writes.Load(), "a client that did not stall took both messages")
		}
	}

	assert.Equal(t, int64(2*waiting), took)
	assert.Equal(t, int64(capped), closed)
}

func (c flagsetServerConn) WritePrepared(msg *websocket.PreparedMessage, _ time.Duration) error {
	err := c.conn.WritePreparedMessage(msg)
	if err != nil {
		return fmt.Errorf("write prepared message: %w", err)
	}

	return nil
}

func (c flagsetServerConn) Close() error {
	err := c.conn.Close()
	if err != nil {
		return fmt.Errorf("close: %w", err)
	}

	return nil
}

// hammerDiff is the n-th change of a flag set: it names a flag after both, so a client can tell what it received.
func hammerDiff(flagset string, n int) notifier.DiffCache {
	return notifier.DiffCache{Added: map[string]flagdef.Flag{fmt.Sprintf("%s-%d", flagset, n): &flagdef.InternalFlag{}}}
}

// readHammerChanges reads the changes of the flag set from the connection, in order, and counts them.
func readHammerChanges(t *testing.T, conn *websocket.Conn, flagset string, changes int, received *atomic.Int64) {
	t.Helper()

	for want := range changes {
		_, data, readErr := conn.ReadMessage()
		if !assert.NoError(t, readErr, "client of %s, message %d", flagset, want) {
			return
		}

		var payload struct {
			Added map[string]jsontext.Value `json:"added"`
		}

		if !assert.NoError(t, json.Unmarshal(data, &payload, jsonkit.Lenient())) {
			return
		}

		_, ok := payload.Added[fmt.Sprintf("%s-%d", flagset, want)]
		if !assert.True(t, ok, "client of %s, message %d came as %s", flagset, want, data) {
			return
		}

		received.Add(1)
	}
}

// 1,000 real websocket clients over 5 flag sets, 20 changes of each: every client gets every change of its flag set,
// once and in order, none of another flag set, whatever the share of the pool that one flag set holds; the service
// ends with no writer.
func TestWebsocketFlagsetsHammer(t *testing.T) {
	t.Parallel()

	const (
		clients  = 1000
		flagsets = 5
		changes  = 20
	)

	svc := stream.NewWebsocketBroker(stream.WithFlagDetails(true))

	//nolint:errcheck // best-effort cleanup in test teardown
	t.Cleanup(func() { _ = svc.Close(context.Background()) })

	registered := make(chan struct{}, clients)
	upgrader := websocket.Upgrader{}

	srv := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		conn, err := upgrader.Upgrade(w, r, nil)
		if !assert.NoError(t, err) {
			return
		}

		svc.Register(flagsetServerConn{conn: conn}, r.URL.Query().Get("set"))

		registered <- struct{}{}
	}))
	t.Cleanup(srv.Close)

	var (
		readers  sync.WaitGroup
		received atomic.Int64
	)

	conns := make([]*websocket.Conn, clients)
	flagsetNames := make([]string, flagsets)

	for i := range flagsetNames {
		flagsetNames[i] = fmt.Sprintf("set-%d", i)
	}

	for i := range conns {
		flagset := flagsetNames[i%flagsets]

		conn, resp, err := websocket.DefaultDialer.DialContext(
			t.Context(), "ws"+strings.TrimPrefix(srv.URL, "http")+"?set="+flagset, nil)
		require.NoError(t, err)
		require.NoError(t, resp.Body.Close())

		conns[i] = conn

		readers.Go(func() { readHammerChanges(t, conn, flagset, changes, &received) })
	}

	t.Cleanup(func() {
		for _, conn := range conns {
			//nolint:errcheck // best-effort cleanup in test teardown
			_ = conn.Close()
		}
	})

	for range clients {
		awaitSignal(t, registered, "a client was not registered")
	}

	require.Equal(t, clients, svc.Connections())

	for n := range changes {
		for _, flagset := range flagsetNames {
			svc.BroadcastFlagChanges(flagset, hammerDiff(flagset, n))
		}
	}

	done := make(chan struct{})

	go func() {
		readers.Wait()
		close(done)
	}()

	awaitSignal(t, done, "the clients did not get every change")

	waitIdle(t, svc)

	stats := svc.Stats()

	assert.Equal(t, int64(clients*changes), received.Load())
	assert.Equal(t, uint64(clients*changes), stats.Writes)
	assert.Zero(t, stats.Pending)
	assert.Zero(t, stats.QueueFull+stats.WriteErrors+stats.WriteTimeouts, "no client was closed")

	closeBounded(t, svc, func() {})

	assert.Zero(t, svc.Stats().Writers, "no writer goroutine is left")
	assert.Zero(t, svc.Connections())
}

// budget is the time one wait of a test may take: a context of the test that ends after anonBound. Each wait makes its
// own budget, so that no wait takes the time another one left; the wait itself ends on its signal.
func budget(tb testing.TB) context.Context {
	tb.Helper()

	ctx, cancel := context.WithTimeout(tb.Context(), anonBound)
	tb.Cleanup(cancel)

	return ctx
}

func (c *closableConn) WritePrepared(*websocket.PreparedMessage, time.Duration) error {
	c.mu.Lock()
	defer c.mu.Unlock()

	c.writes++

	return nil
}

func (c *closableConn) Close() error {
	c.mu.Lock()
	defer c.mu.Unlock()

	c.closed++

	return nil
}

func (c *closableConn) counts() (int, int) {
	c.mu.Lock()
	defer c.mu.Unlock()

	return c.writes, c.closed
}

// DisconnectAnonymous closes the connections without a key whose flag set is not the kept one, and only them: no
// message reaches a closed connection, and the connections with a key are never touched.
func TestWebsocketDisconnectAnonymous(t *testing.T) {
	t.Parallel()

	tests := []struct {
		name            string
		keep            string
		wantAnonAClosed int
		wantAnonBClosed int
		wantAnonAWrites int
		wantAnonBWrites int
		wantConnections int
	}{
		{name: "the access is cleared", keep: "", wantAnonAClosed: 1, wantAnonBClosed: 1, wantConnections: 1},
		{
			name: "the access moves to flag set a", keep: setA, wantAnonBClosed: 1, wantAnonAWrites: 1,
			wantConnections: 2,
		},
		{
			name: "the access moves to flag set b", keep: setB, wantAnonAClosed: 1, wantAnonBWrites: 1,
			wantConnections: 2,
		},
	}

	for _, tt := range tests {
		t.Run(tt.name, func(t *testing.T) {
			t.Parallel()

			svc := stream.NewWebsocketBroker(stream.WithFlagDetails(true))
			anonA, anonB, keyedA := &closableConn{}, &closableConn{}, &closableConn{}

			svc.RegisterAnonymous(anonA, setA)
			svc.RegisterAnonymous(anonB, setB)
			svc.Baseline(anonA, 0)
			svc.Baseline(anonB, 0)
			svc.Register(keyedA, setA)

			for _, closeConn := range svc.DisconnectAnonymous(tt.keep) {
				closeConn()
			}

			svc.BroadcastFlagChanges(setA, sensitiveDiffCache())
			svc.BroadcastFlagChanges(setB, sensitiveDiffCache())
			waitIdle(t, svc)

			writes, closed := anonA.counts()
			assert.Equal(t, tt.wantAnonAClosed, closed, "closes of the anonymous connection of a")
			assert.Equal(t, tt.wantAnonAWrites, writes, "messages to the anonymous connection of a")

			writes, closed = anonB.counts()
			assert.Equal(t, tt.wantAnonBClosed, closed, "closes of the anonymous connection of b")
			assert.Equal(t, tt.wantAnonBWrites, writes, "messages to the anonymous connection of b")

			writes, closed = keyedA.counts()
			assert.Equal(t, 0, closed, "a connection with a key is never closed")
			assert.Equal(t, 1, writes, "a connection with a key gets its change")
			assert.Equal(t, tt.wantConnections, svc.Connections())
		})
	}
}

// DisconnectAnonymous ends the streams of the clients without a key whose flag set is not the kept one; the stream of
// a client with a key goes on.
func TestSSEDisconnectAnonymous(t *testing.T) {
	t.Parallel()

	tests := []struct {
		name            string
		keep            string
		wantConnections int
	}{
		{name: "the access is cleared", keep: "", wantConnections: 1},
		{name: "the access moves to flag set a", keep: setA, wantConnections: 2},
		{name: "the access moves to flag set b", keep: setB, wantConnections: 2},
	}

	for _, tt := range tests {
		t.Run(tt.name, func(t *testing.T) {
			t.Parallel()

			svc := stream.NewSSEBroker()

			//nolint:errcheck // best-effort cleanup in test teardown
			t.Cleanup(func() { _ = svc.Close(context.Background()) })

			subscribed := make(chan string, 3)

			svc.SetOnSubscribe(func(id string) { subscribed <- id })

			srv := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
				if k := r.URL.Query().Get("key"); k != "" {
					svc.ServeKeyed(w, r, k, func() bool { return true })

					return
				}

				svc.ServeHTTP(w, r)
			}))
			t.Cleanup(srv.Close)

			connectSSE(t, srv.URL, "", setA)
			connectSSE(t, srv.URL, "", setB)
			keyed := connectSSE(t, srv.URL, keyOne, setA)

			for range 3 {
				select {
				case <-subscribed:
				case <-budget(t).Done():
					require.FailNow(t, "a client did not subscribe")
				}
			}

			require.Equal(t, 3, svc.Connections())

			svc.DisconnectAnonymous(tt.keep)

			require.Eventually(t, func() bool { return svc.Connections() == tt.wantConnections }, anonBound,
				5*time.Millisecond, "the closed streams are released")

			require.NoError(t, svc.BroadcastFlagChanges(setA, notifier.DiffCache{}))

			select {
			case got := <-keyed.lines:
				assert.Contains(t, got, "refetchEvaluation", "the client with a key gets its change")
			case <-budget(t).Done():
				require.FailNow(t, "the client with a key did not get its change")
			}
		})
	}
}

// libraryGoroutines is the number of goroutines of the process that serve a stream of the SSE broker.
func libraryGoroutines() int {
	buf := make([]byte, 1<<20)
	buf = buf[:runtime.Stack(buf, true)]

	count := 0

	for goroutine := range strings.SplitSeq(string(buf), "\n\n") {
		if strings.Contains(goroutine, "(*SSEBroker).ServeHTTP") {
			count++
		}
	}

	return count
}

// Revoking the anonymous access of N connected clients leaves no goroutine of the SSE broker behind: the broker
// would keep one blocked per client if the stream were removed under them.
//
//nolint:paralleltest // it counts the goroutines of the process: it runs while the parallel tests are not started
func TestSSEDisconnectAnonymousLeavesNoGoroutine(t *testing.T) {
	const clients = 5

	baseline := libraryGoroutines()

	svc := stream.NewSSEBroker(stream.WithSSEHeartbeatInterval(0))
	subscribed := make(chan string, clients)

	svc.SetOnSubscribe(func(id string) { subscribed <- id })

	srv := httptest.NewServer(http.HandlerFunc(svc.ServeHTTP))

	for range clients {
		req, err := http.NewRequestWithContext(t.Context(), http.MethodGet,
			srv.URL+"?stream="+setA, http.NoBody)
		require.NoError(t, err)

		resp, err := testclient.New(t).Do(req)
		require.NoError(t, err)
		//nolint:errcheck // best-effort cleanup in test teardown
		t.Cleanup(func() { _ = resp.Body.Close() })
	}

	for range clients {
		select {
		case <-subscribed:
		case <-budget(t).Done():
			require.FailNow(t, "a client did not subscribe")
		}
	}

	svc.DisconnectAnonymous("")

	require.Eventually(t, func() bool { return svc.Connections() == 0 }, anonBound, 5*time.Millisecond,
		"the revoked streams are released")

	srv.CloseClientConnections()
	srv.Close()
	//nolint:errcheck // best-effort cleanup in test teardown
	_ = svc.Close(context.Background())

	assert.Eventually(t, func() bool { return libraryGoroutines() <= baseline }, anonBound, 10*time.Millisecond,
		"goroutines of the SSE broker are left after the revocation")
}
