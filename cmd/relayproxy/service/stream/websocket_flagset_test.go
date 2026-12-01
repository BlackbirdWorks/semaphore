package stream_test

import (
	"encoding/json"
	"fmt"
	"net/http"
	"net/http/httptest"
	"os"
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
)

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
func broadcastsReturn(tb testing.TB, svc *stream.WebsocketServiceImpl, flagset string, count int) {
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

			svc := stream.NewWebsocketService(stream.WithWebsocketWriters(8))
			t.Cleanup(svc.Close)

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

	svc := stream.NewWebsocketService(stream.WithWebsocketWriters(writers))
	t.Cleanup(svc.Close)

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

// flagsetServerConn is the relay side of a real websocket connection.
type flagsetServerConn struct{ conn *websocket.Conn }

func (c flagsetServerConn) WritePrepared(msg *websocket.PreparedMessage, _ time.Duration) error {
	return c.conn.WritePreparedMessage(msg)
}

func (c flagsetServerConn) Close() error { return c.conn.Close() }

// hammerDiff is the n-th change of a flag set: it names a flag after both, so a client can tell what it received.
func hammerDiff(flagset string, n int) notifier.DiffCache {
	return notifier.DiffCache{Added: map[string]flagdef.Flag{fmt.Sprintf("%s-%d", flagset, n): &flagdef.InternalFlag{}}}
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

	svc := stream.NewWebsocketService()
	t.Cleanup(svc.Close)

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

		readers.Go(func() {
			for want := range changes {
				_, data, readErr := conn.ReadMessage()
				if !assert.NoError(t, readErr, "client of %s, message %d", flagset, want) {
					return
				}

				var payload struct {
					Added map[string]json.RawMessage `json:"added"`
				}

				if !assert.NoError(t, json.Unmarshal(data, &payload)) {
					return
				}

				_, ok := payload.Added[fmt.Sprintf("%s-%d", flagset, want)]
				if !assert.True(t, ok, "client of %s, message %d came as %s", flagset, want, data) {
					return
				}

				received.Add(1)
			}
		})
	}

	t.Cleanup(func() {
		for _, conn := range conns {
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
