package stream_test

import (
	"context"
	"fmt"
	"os"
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
)

// stalledConn is a client that does not read: its write waits until the test ends the deadline (expire) or the
// connection is closed.
type stalledConn struct {
	entered chan struct{}
	expire  chan struct{}
	closed  chan struct{}
	// pass ends the stall: the writes succeed
	pass   chan struct{}
	once   sync.Once
	writes atomic.Int64
}

// gatedConn is a client that holds every write until the test releases them, and counts the writes in flight, in
// the whole test: the transport that the pool is measured through.
type gatedConn struct {
	gate     chan struct{}
	inFlight *atomic.Int64
	peak     *atomic.Int64
	entered  chan struct{}
	writes   atomic.Int64
}

// countedFlag counts how often the flag is encoded: one encode per broadcast, whatever the number of clients.
type countedFlag struct {
	*flagdef.InternalFlag

	encodes *atomic.Int64
	err     error
}

func newStalledConn() *stalledConn {
	return &stalledConn{
		entered: make(chan struct{}, 256), expire: make(chan struct{}), closed: make(chan struct{}),
		pass: make(chan struct{}),
	}
}

func (c *stalledConn) WritePrepared(*websocket.PreparedMessage, time.Duration) error {
	c.writes.Add(1)

	c.entered <- struct{}{}

	select {
	case <-c.expire:
		return fmt.Errorf("write: %w", os.ErrDeadlineExceeded)
	case <-c.pass:
		return nil
	case <-c.closed:
		return errErrorWebsocketConnection
	}
}

func (c *stalledConn) Close() error {
	c.once.Do(func() { close(c.closed) })

	return nil
}

// A client that does not read holds nothing of the others: they get the broadcast while its write is still pending, and
// when its write times out it is closed, removed and counted.
func TestWebsocketSlowClientDoesNotDelayTheOthers(t *testing.T) {
	t.Parallel()

	const fast = 20

	svc := stream.NewWebsocketBroker(stream.WithWebsocketWriters(8))

	//nolint:errcheck // best-effort cleanup in test teardown
	t.Cleanup(func() { _ = svc.Close(context.Background()) })

	stalled := newStalledConn()
	svc.Register(stalled, setA)

	fastConns := make([]*mockConn, fast)
	for i := range fastConns {
		fastConns[i] = newMockConn()
		svc.Register(fastConns[i], setA)
	}

	svc.BroadcastFlagChanges(setA, sensitiveDiffCache())

	// the slow client is blocked inside its write, and the others got the message anyway
	awaitSignal(t, stalled.entered, "the broadcast did not reach the stalled client")

	for i, conn := range fastConns {
		awaitSignal(
			t,
			conn.received,
			fmt.Sprintf("client %d did not get the broadcast while the slow one was stuck", i),
		)
	}

	assert.Equal(t, fast+1, svc.Connections(), "the stalled client is still registered while its write is pending")
	assert.Zero(t, svc.Stats().WriteTimeouts)

	// the deadline ends
	close(stalled.expire)

	waitIdle(t, svc)

	stats := svc.Stats()
	assert.Equal(t, uint64(1), stats.WriteTimeouts, "the late write is counted")
	assert.Equal(t, uint64(fast), stats.Writes)
	assert.Equal(t, fast, svc.Connections(), "the slow client is removed")

	select {
	case <-stalled.closed:
	default:
		assert.Fail(t, "the slow client is closed")
	}
}

// A client that has the maximum of messages waiting is closed at the next broadcast: a message is a diff, so none is
// skipped or merged; the client fetches the state again when it reconnects.
func TestWebsocketQueueFullClosesTheClient(t *testing.T) {
	t.Parallel()

	tests := []struct {
		name          string
		broadcasts    int
		wantClosed    bool
		wantQueueFull uint64
	}{
		// one message is in the write, the queue holds WebsocketQueueDepth more
		{name: "the queue holds its depth", broadcasts: 1 + stream.WebsocketQueueDepth},
		{
			name: "one more than the queue holds", broadcasts: 2 + stream.WebsocketQueueDepth, wantClosed: true,
			wantQueueFull: 1,
		},
		{
			name: "many more are still counted once", broadcasts: 3*stream.WebsocketQueueDepth + 5, wantClosed: true,
			wantQueueFull: 1,
		},
	}

	for _, tt := range tests {
		t.Run(tt.name, func(t *testing.T) {
			t.Parallel()

			svc := stream.NewWebsocketBroker(stream.WithFlagDetails(true))

			//nolint:errcheck // best-effort cleanup in test teardown
			t.Cleanup(func() { _ = svc.Close(context.Background()) })

			stalled, other := newStalledConn(), newMockConn()
			svc.Register(stalled, setA)
			svc.Register(other, setA)

			// the first message is in the write of the stalled client, so the others queue behind it
			svc.BroadcastFlagChanges(setA, notifier.DiffCache{})
			awaitSignal(t, stalled.entered, "the broadcast did not reach the stalled client")

			awaitSignal(t, other.received, "the other client did not get the first broadcast")

			for range tt.broadcasts - 1 {
				svc.BroadcastFlagChanges(setA, notifier.DiffCache{})
				// the other client keeps up: a burst does not close a client that reads
				awaitSignal(t, other.received, "the other client did not get a broadcast")
			}

			stats := svc.Stats()
			assert.Equal(t, tt.wantQueueFull, stats.QueueFull)

			if tt.wantClosed {
				// a writer closes the connection, the broadcast does not
				awaitSignal(t, stalled.closed, "the client that does not keep up was not closed")
			} else {
				select {
				case <-stalled.closed:
					assert.Fail(t, "the client must not have been closed")
				default:
				}
			}

			wantConnections := 2
			if tt.wantClosed {
				wantConnections = 1
			}

			assert.Equal(t, wantConnections, svc.Connections())

			// a client that was not closed is released: it takes what waits for it
			close(stalled.pass)
			waitIdle(t, svc)

			assert.Equal(t, int64(tt.broadcasts), other.writes.Load(), "the other client got every broadcast")
			assert.Zero(t, svc.Stats().Pending)

			// the write that was running ends with the close: it is not a second slow client
			assert.Equal(t, tt.wantQueueFull, svc.Stats().QueueFull)
			assert.Zero(t, svc.Stats().WriteErrors)
			assert.Zero(t, svc.Stats().WriteTimeouts)
		})
	}
}

func (c *gatedConn) WritePrepared(*websocket.PreparedMessage, time.Duration) error {
	now := c.inFlight.Add(1)

	for {
		old := c.peak.Load()
		if now <= old || c.peak.CompareAndSwap(old, now) {
			break
		}
	}

	c.entered <- struct{}{}

	<-c.gate

	c.inFlight.Add(-1)
	c.writes.Add(1)

	return nil
}

func (*gatedConn) Close() error { return nil }

// A broadcast to many clients never has more writes in flight than the pool has writers, never has more writer
// goroutines than that, and leaves none behind when the service closes.
func TestWebsocketPoolBoundsTheWrites(t *testing.T) {
	t.Parallel()

	tests := []struct {
		name    string
		clients int
		writers int
	}{
		{name: "1,000 clients, 4 writers", clients: 1000, writers: 4},
		{name: "1,000 clients, 1 writer", clients: 1000, writers: 1},
		{name: "fewer clients than writers", clients: 3, writers: 8},
	}

	for _, tt := range tests {
		t.Run(tt.name, func(t *testing.T) {
			t.Parallel()

			svc := stream.NewWebsocketBroker(stream.WithWebsocketWriters(tt.writers))

			var inFlight, peak atomic.Int64

			gate := make(chan struct{})

			var open sync.Once

			release := func() { open.Do(func() { close(gate) }) }

			// on a failure the writers are released before the service closes
			t.Cleanup(func() {
				release()

				//nolint:errcheck // best-effort cleanup in test teardown
				_ = svc.Close(context.Background())
			})

			// one flag set for each writer: the pool is the limit, not the share of a flag set
			sets := make([]string, min(tt.writers, tt.clients))
			for i := range sets {
				sets[i] = fmt.Sprintf("set-%d", i)
			}

			entered := make(chan struct{}, tt.clients)
			conns := make([]*gatedConn, tt.clients)

			for i := range conns {
				conns[i] = &gatedConn{gate: gate, inFlight: &inFlight, peak: &peak, entered: entered}
				svc.Register(conns[i], sets[i%len(sets)])
			}

			require.Zero(t, svc.Stats().Writers, "no writer runs before there is work")

			for _, set := range sets {
				svc.BroadcastFlagChanges(set, notifier.DiffCache{})
			}

			// as many writes as writers are in flight, and no more
			held := min(tt.writers, tt.clients)
			for range held {
				awaitSignal(t, entered, "the pool did not reach its size")
			}

			assert.Equal(t, int64(held), inFlight.Load())
			assert.Equal(t, held, svc.Stats().Writers)
			assert.Equal(t, int64(tt.clients), svc.Stats().Pending, "the rest waits")

			release()
			waitIdle(t, svc)

			assert.LessOrEqual(t, peak.Load(), int64(tt.writers), "writes in flight at once")
			assert.LessOrEqual(t, svc.Stats().Writers, tt.writers)

			for i, conn := range conns {
				assert.Equal(t, int64(1), conn.writes.Load(), "client %d got the message once", i)
			}

			closeBounded(t, svc, release)

			assert.Zero(t, svc.Stats().Writers, "no writer goroutine is left")
		})
	}
}

// A client that leaves while messages wait for it loses them, and nothing stays pending.
func TestWebsocketClientLeavesMidBroadcast(t *testing.T) {
	t.Parallel()

	svc := stream.NewWebsocketBroker(stream.WithWebsocketWriters(1))

	//nolint:errcheck // best-effort cleanup in test teardown
	t.Cleanup(func() { _ = svc.Close(context.Background()) })

	stalled, leaving, staying := newStalledConn(), newMockConn(), newMockConn()
	svc.Register(stalled, setA)

	// the single writer is held by the stalled client
	svc.BroadcastFlagChanges(setA, notifier.DiffCache{})
	awaitSignal(t, stalled.entered, "the broadcast did not reach the stalled client")

	// the next broadcast waits for the others behind it, and one of them leaves before it is written
	svc.Register(leaving, setA)
	svc.Register(staying, setA)
	svc.BroadcastFlagChanges(setA, notifier.DiffCache{})
	svc.Deregister(leaving)
	close(stalled.pass)

	waitIdle(t, svc)

	assert.Zero(t, leaving.writes.Load(), "a client that left gets nothing")
	assert.Equal(t, int64(1), staying.writes.Load())
	assert.Zero(t, svc.Stats().Pending)
}

// The close of the service in the middle of a broadcast ends the write that is stuck, closes every client, drops what
// waits, and leaves no writer.
func TestWebsocketCloseMidBroadcast(t *testing.T) {
	t.Parallel()

	svc := stream.NewWebsocketBroker(stream.WithWebsocketWriters(1))

	stalled := newStalledConn()
	others := []*mockConn{newMockConn(), newMockConn(), newMockConn()}

	svc.Register(stalled, setA)

	for _, conn := range others {
		svc.Register(conn, setA)
	}

	svc.BroadcastFlagChanges(setA, notifier.DiffCache{})
	awaitSignal(t, stalled.entered, "the broadcast did not reach the stalled client")

	//nolint:errcheck // best-effort cleanup in test teardown
	closeBounded(t, svc, func() { _ = stalled.Close() })

	require.NoError(t, svc.WaitForCleanup(boundedContext(t, anonBound)))

	select {
	case <-stalled.closed:
	default:
		assert.Fail(t, "the stuck client is closed")
	}

	for i, conn := range others {
		assert.Equal(t, int64(1), conn.closes.Load(), "client %d is closed", i)
	}

	assert.Zero(t, svc.Stats().Writers)
	assert.Zero(t, svc.Stats().Pending, "what waited is dropped")
	assert.Zero(t, svc.Stats().WriteErrors, "the writes that the close ended are not slow clients")
	assert.Zero(t, svc.Connections())
}

// A connection that registers after the service closed, and one that waits for its activation when it closes, are
// closed: nobody would write to them or close them later.
func TestWebsocketCloseTakesLateAndWaitingConnections(t *testing.T) {
	t.Parallel()

	svc := stream.NewWebsocketBroker(stream.WithFlagDetails(true))
	waiting := newMockConn()
	svc.RegisterKeyed(waiting, setA, keyOne)

	closeBounded(t, svc, func() {})

	assert.Equal(t, int64(1), waiting.closes.Load(), "the connection that waited for its activation is closed")
	assert.False(t, svc.Activate(waiting), "and it can not be activated")

	late := []*mockConn{newMockConn(), newMockConn(), newMockConn()}
	svc.Register(late[0], setA)
	svc.RegisterAnonymous(late[1], setA)
	svc.RegisterKeyed(late[2], setA, keyTwo)

	for i, conn := range late {
		awaitSignal(t, conn.closedSignal, fmt.Sprintf("late connection %d was not closed", i))
	}

	assert.Zero(t, svc.Connections())
}

// WaitIdle ends with the context when a write is stuck, and with nothing when the service is idle.
func TestWebsocketWaitIdle(t *testing.T) {
	t.Parallel()

	svc := stream.NewWebsocketBroker(stream.WithFlagDetails(true))

	//nolint:errcheck // best-effort cleanup in test teardown
	t.Cleanup(func() { _ = svc.Close(context.Background()) })

	require.NoError(t, svc.WaitIdle(t.Context()), "an idle service returns at once")

	stalled := newStalledConn()
	svc.Register(stalled, setA)
	svc.BroadcastFlagChanges(setA, notifier.DiffCache{})
	awaitSignal(t, stalled.entered, "the broadcast did not reach the stalled client")

	ctx, cancel := context.WithCancel(t.Context())
	cancel()

	require.ErrorIs(t, svc.WaitIdle(ctx), context.Canceled, "a busy service waits for the context")

	close(stalled.pass)
	waitIdle(t, svc)
}

func (f countedFlag) MarshalJSON() ([]byte, error) {
	f.encodes.Add(1)

	return []byte("{}"), f.err
}

// The payload is encoded once per broadcast, not once per client.
func TestWebsocketEncodesOncePerBroadcast(t *testing.T) {
	t.Parallel()

	const (
		clients    = 50
		broadcasts = 3
	)

	svc := stream.NewWebsocketBroker(stream.WithFlagDetails(true))

	//nolint:errcheck // best-effort cleanup in test teardown
	t.Cleanup(func() { _ = svc.Close(context.Background()) })

	for range clients {
		svc.Register(newMockConn(), setA)
	}

	var encodes atomic.Int64

	diff := notifier.DiffCache{
		Added: map[string]flagdef.Flag{"f": countedFlag{InternalFlag: &flagdef.InternalFlag{}, encodes: &encodes}},
	}

	for range broadcasts {
		svc.BroadcastFlagChanges(setA, diff)
	}

	waitIdle(t, svc)

	assert.Equal(t, int64(broadcasts), encodes.Load(), "one encode per broadcast")
	assert.Equal(t, uint64(clients*broadcasts), svc.Stats().Writes)
}
