package testproxy_test

import (
	"bufio"
	"context"
	"fmt"
	"net"
	"sync"
	"sync/atomic"
	"testing"
	"time"

	"github.com/stretchr/testify/assert"
	"github.com/stretchr/testify/require"

	"github.com/blackbirdworks/semaphore/internal/testproxy"
)

const ioBound = 5 * time.Second

// manualClock is a clock that only moves when the test advances it. It reports every read of the time and every wait
// that was asked for, so a test waits for what the proxy did instead of for the wall clock.
type manualClock struct {
	reads   chan struct{}
	asked   chan time.Duration
	now     time.Time
	waiters []*manualWait
	mu      sync.Mutex
}

type manualWait struct {
	fire chan time.Time
	due  time.Time
}

// echoServer answers every line with the same line.
func echoServer(t *testing.T) string {
	t.Helper()

	listener, err := (&net.ListenConfig{}).Listen(t.Context(), "tcp", "127.0.0.1:0")
	require.NoError(t, err)

	//nolint:errcheck // best-effort cleanup in test teardown
	t.Cleanup(func() { _ = listener.Close() })

	go func() {
		for {
			conn, acceptErr := listener.Accept()
			if acceptErr != nil {
				return
			}

			go func() {
				defer func() { assert.NoError(t, conn.Close()) }()

				reader := bufio.NewReader(conn)

				for {
					line, readErr := reader.ReadString('\n')
					if readErr != nil {
						return
					}

					//nolint:errcheck // best-effort write in test handler or fake
					_, _ = conn.Write([]byte(line))
				}
			}()
		}
	}()

	return listener.Addr().String()
}

func startProxy(t *testing.T) *testproxy.Proxy {
	t.Helper()

	proxy, err := testproxy.Start(echoServer(t))
	require.NoError(t, err)
	t.Cleanup(proxy.Close)

	return proxy
}

func dial(t *testing.T, proxy *testproxy.Proxy) net.Conn {
	t.Helper()

	conn, err := (&net.Dialer{Timeout: ioBound}).DialContext(t.Context(), "tcp", proxy.Addr())
	require.NoError(t, err)
	//nolint:errcheck // best-effort cleanup in test teardown
	t.Cleanup(func() { _ = conn.Close() })
	//idioms:allow wallclock: socket deadline uses Go runtime poller clock
	require.NoError(t, conn.SetDeadline(time.Now().Add(ioBound)))

	return conn
}

func roundTrip(conn net.Conn, line string) (string, error) {
	_, err := conn.Write([]byte(line + "\n"))
	if err != nil {
		return "", fmt.Errorf("write: %w", err)
	}

	got, err := bufio.NewReader(conn).ReadString('\n')
	if err != nil {
		return got, fmt.Errorf("read string: %w", err)
	}

	return got, nil
}

func TestProxy_ForwardsBothWays(t *testing.T) {
	t.Parallel()

	got, err := roundTrip(dial(t, startProxy(t)), "ping")
	require.NoError(t, err)
	assert.Equal(t, "ping\n", got)
}

func newManualClock() *manualClock {
	return &manualClock{
		now:   time.Date(2026, 1, 1, 0, 0, 0, 0, time.UTC),
		reads: make(chan struct{}, 100),
		asked: make(chan time.Duration, 100),
	}
}

func (c *manualClock) clock() testproxy.Clock {
	return testproxy.Clock{
		Now: func() time.Time {
			c.mu.Lock()
			now := c.now
			c.mu.Unlock()

			c.reads <- struct{}{}

			return now
		},
		After: func(length time.Duration) (<-chan time.Time, func() bool) {
			c.mu.Lock()
			wait := &manualWait{fire: make(chan time.Time, 1), due: c.now.Add(length)}
			c.waiters = append(c.waiters, wait)
			c.mu.Unlock()

			c.asked <- length

			return wait.fire, func() bool { return true }
		},
	}
}

// advance moves the clock and fires the waits that are due.
func (c *manualClock) advance(d time.Duration) {
	c.mu.Lock()
	defer c.mu.Unlock()

	c.now = c.now.Add(d)

	for _, wait := range c.waiters {
		if !wait.due.After(c.now) {
			select {
			case wait.fire <- c.now:
			default:
			}
		}
	}
}

// The bound of a wait only ends a hang: it is never what a passing run waits for.
func awaitBound(t *testing.T) <-chan time.Time {
	t.Helper()

	return time.After(ioBound * 4)
}

func (c *manualClock) awaitRead(t *testing.T) {
	t.Helper()

	select {
	case <-c.reads:
	case <-awaitBound(t):
		require.FailNow(t, "the proxy never read the clock")
	}
}

func (c *manualClock) awaitWait(t *testing.T, what string) time.Duration {
	t.Helper()

	select {
	case d := <-c.asked:
		return d
	case <-awaitBound(t):
		require.FailNow(t, "the proxy never did: "+what)
	}

	return 0
}

func awaitLine(t *testing.T, lines <-chan string, what string) string {
	t.Helper()

	select {
	case line := <-lines:
		return line
	case <-awaitBound(t):
		require.FailNow(t, "the proxy never did: "+what)
	}

	return ""
}

// A delay is latency, not a rate: a chunk is due its delay after it was READ, also when another chunk is held at that
// moment. The test moves the clock by hand: chunk a is read at T and chunk b at T+50ms, with a delay of 100ms. They are
// released in order, a at T+100ms and b at T+150ms (a wait of 50ms after a; a forwarder that sleeps inline would have
// read b only at T+100ms and held it until T+200ms). No wall clock is involved.
func TestProxy_DelayIsLatencyNotARate(t *testing.T) {
	t.Parallel()

	const delay = 100 * time.Millisecond

	sink, err := (&net.ListenConfig{}).Listen(t.Context(), "tcp", "127.0.0.1:0")
	require.NoError(t, err)
	//nolint:errcheck // best-effort cleanup in test teardown
	t.Cleanup(func() { _ = sink.Close() })

	lines := make(chan string, 4)

	go func() {
		conn, acceptErr := sink.Accept()
		if acceptErr != nil {
			return
		}

		defer func() { assert.NoError(t, conn.Close()) }()

		reader := bufio.NewReader(conn)

		for {
			line, readErr := reader.ReadString('\n')
			if readErr != nil {
				return
			}

			lines <- line
		}
	}()

	clock := newManualClock()

	proxy, err := testproxy.Start(sink.Addr().String(), testproxy.WithClock(clock.clock()))
	require.NoError(t, err)
	t.Cleanup(proxy.Close)

	proxy.SetDelay(delay)

	conn := dial(t, proxy)

	_, err = conn.Write([]byte("a\n"))
	require.NoError(t, err)
	assert.Equal(t, delay, clock.awaitWait(t, "hold chunk a"), "a is due its whole delay after it was read")

	clock.advance(delay / 2)

	_, err = conn.Write([]byte("b\n"))
	require.NoError(t, err)

	// reads of the clock: a stamped and checked by the forwarder (2), then b stamped on its arrival (the third)
	for range 3 {
		clock.awaitRead(t)
	}

	clock.advance(delay / 2)
	assert.Equal(t, "a\n", awaitLine(t, lines, "deliver a at T+delay"))

	assert.Equal(t, delay/2, clock.awaitWait(t, "hold chunk b"), "b is due T+50ms+delay: 50ms after a, not a delay")

	clock.advance(delay / 2)
	assert.Equal(t, "b\n", awaitLine(t, lines, "deliver b at T+150ms"))
}

// Close does not wait for the chunks that are held: they are dropped, and the client sees the connection end.
func TestProxy_CloseDropsHeldChunks(t *testing.T) {
	t.Parallel()

	proxy, err := testproxy.Start(echoServer(t))
	require.NoError(t, err)

	proxy.SetDelay(time.Hour)

	conn := dial(t, proxy)

	_, err = conn.Write([]byte("held\n"))
	require.NoError(t, err)

	proxy.Close()

	got, err := bufio.NewReader(conn).ReadString('\n')
	require.Error(t, err, "the connection ended")
	assert.Empty(t, got, "nothing that was held is delivered")
}

func TestProxy_DelayHoldsEveryDirection(t *testing.T) {
	t.Parallel()

	const delay = 100 * time.Millisecond

	tests := []struct {
		name     string
		delay    time.Duration
		wantSlow bool
	}{
		{name: "no delay", delay: 0, wantSlow: false},
		{name: "a delay", delay: delay, wantSlow: true},
	}

	for _, tt := range tests {
		t.Run(tt.name, func(t *testing.T) {
			t.Parallel()

			proxy := startProxy(t)
			proxy.SetDelay(tt.delay)

			//idioms:allow wallclock: measures real wall-clock elapsed duration
			start := time.Now()
			got, err := roundTrip(dial(t, proxy), "ping")
			elapsed := time.Since(start)

			require.NoError(t, err)
			assert.Equal(t, "ping\n", got)
			// the request and the answer are each held once
			assert.Equal(t, tt.wantSlow, elapsed >= 2*delay, "elapsed %s", elapsed)
		})
	}
}

func TestProxy_CutClosesOpenConnectionsAndKeepsAccepting(t *testing.T) {
	t.Parallel()

	proxy := startProxy(t)
	conn := dial(t, proxy)

	_, err := roundTrip(conn, "one")
	require.NoError(t, err)

	proxy.Cut()

	require.EventuallyWithT(t, func(collect *assert.CollectT) {
		_, cutErr := roundTrip(conn, "two")
		assert.Error(collect, cutErr, "the cut connection is closed")
	}, ioBound, 10*time.Millisecond, "the open connection was not closed by Cut")

	got, err := roundTrip(dial(t, proxy), "three")
	require.NoError(t, err)
	assert.Equal(t, "three\n", got, "a new connection works after a cut")
}

func TestProxy_RefuseClosesNewConnectionsUntilLifted(t *testing.T) {
	t.Parallel()

	proxy := startProxy(t)
	proxy.SetRefuse(true)

	_, err := roundTrip(dial(t, proxy), "refused")
	require.Error(t, err, "a refused connection is closed at once")

	proxy.SetRefuse(false)

	got, err := roundTrip(dial(t, proxy), "back")
	require.NoError(t, err)
	assert.Equal(t, "back\n", got)
}

func TestProxy_CloseIsIdempotentAndStopsTheListener(t *testing.T) {
	t.Parallel()

	proxy, err := testproxy.Start(echoServer(t))
	require.NoError(t, err)

	addr := proxy.Addr()

	proxy.Close()
	proxy.Close()

	_, err = (&net.Dialer{Timeout: time.Second}).DialContext(context.Background(), "tcp", addr)
	assert.Error(t, err, "nothing listens after Close")
}

func TestStart_FailsWhenTheTargetIsDown(t *testing.T) {
	t.Parallel()

	proxy, err := testproxy.Start("127.0.0.1:1")
	require.NoError(t, err, "the target is dialled per connection, not at the start")
	t.Cleanup(proxy.Close)

	_, err = roundTrip(dial(t, proxy), "x")
	assert.Error(t, err, "a connection to a dead target is closed")
}

func TestProxy_SetTargetRedirectsNewConnections(t *testing.T) {
	t.Parallel()

	proxy, err := testproxy.Start("127.0.0.1:1")
	require.NoError(t, err)
	t.Cleanup(proxy.Close)

	proxy.SetTarget(echoServer(t))

	got, err := roundTrip(dial(t, proxy), "moved")
	require.NoError(t, err)
	assert.Equal(t, "moved\n", got)
}

// A refused connection never reaches the target: the proxy checks before it dials.
func TestProxy_RefuseDoesNotDialTheTarget(t *testing.T) {
	t.Parallel()

	target, err := (&net.ListenConfig{}).Listen(t.Context(), "tcp", "127.0.0.1:0")
	require.NoError(t, err)
	//nolint:errcheck // best-effort cleanup in test teardown
	t.Cleanup(func() { _ = target.Close() })

	var dialled atomic.Int64

	go func() {
		for {
			conn, acceptErr := target.Accept()
			if acceptErr != nil {
				return
			}

			dialled.Add(1)

			//nolint:errcheck // best-effort cleanup in test teardown
			_ = conn.Close()
		}
	}()

	proxy, err := testproxy.Start(target.Addr().String())
	require.NoError(t, err)
	t.Cleanup(proxy.Close)

	proxy.SetRefuse(true)

	_, err = roundTrip(dial(t, proxy), "refused")
	require.Error(t, err, "the proxy closed the connection")
	assert.Zero(t, dialled.Load(), "the target saw no connection")
}

// A held reply does not reach the client while the hold lasts, although the target got the request and answered it; it
// arrives when the hold is released, and a second release is harmless.
func TestProxy_HoldRepliesKeepsTheAnswerBack(t *testing.T) {
	t.Parallel()

	listener, err := (&net.ListenConfig{}).Listen(t.Context(), "tcp", "127.0.0.1:0")
	require.NoError(t, err)
	//nolint:errcheck // best-effort cleanup in test teardown
	t.Cleanup(func() { _ = listener.Close() })

	received := make(chan string, 1)

	go func() {
		conn, acceptErr := listener.Accept()
		if acceptErr != nil {
			return
		}

		defer func() { assert.NoError(t, conn.Close()) }()

		line, readErr := bufio.NewReader(conn).ReadString('\n')
		if readErr != nil {
			return
		}

		received <- line

		//nolint:errcheck // best-effort write in test handler or fake
		_, _ = conn.Write([]byte(line))
	}()

	proxy, err := testproxy.Start(listener.Addr().String())
	require.NoError(t, err)
	t.Cleanup(proxy.Close)

	release := proxy.HoldReplies("")
	conn := dial(t, proxy)

	_, err = conn.Write([]byte("ping\n"))
	require.NoError(t, err)

	assert.Equal(t, "ping\n", <-received, "the target got the request while its answer is held")

	answer := make(chan string, 1)

	go func() {
		got, readErr := bufio.NewReader(conn).ReadString('\n')
		if readErr != nil {
			got = readErr.Error()
		}

		answer <- got
	}()

	select {
	case got := <-answer:
		assert.Failf(t, "answer before the release", "%q", got)
	default:
	}

	release()
	release()

	assert.Equal(t, "ping\n", <-answer)
}

// With a request text, the hold starts at that request and covers its connection only: the answers before it came, and
// another connection is answered at once; the held answer comes when the hold is released.
func TestProxy_HoldRepliesAfterARequest(t *testing.T) {
	t.Parallel()

	proxy := startProxy(t)
	release := proxy.HoldReplies("EXEC")

	first := dial(t, proxy)
	reader := bufio.NewReader(first)

	_, err := first.Write([]byte("one\n"))
	require.NoError(t, err)

	line, err := reader.ReadString('\n')
	require.NoError(t, err)
	assert.Equal(t, "one\n", line, "the answer before the request is not held")

	_, err = first.Write([]byte("EXEC\n"))
	require.NoError(t, err)

	other, err := roundTrip(dial(t, proxy), "two")
	require.NoError(t, err)
	assert.Equal(t, "two\n", other, "another connection is not held")

	held := make(chan string, 1)

	go func() {
		got, readErr := reader.ReadString('\n')
		if readErr != nil {
			got = readErr.Error()
		}

		held <- got
	}()

	release()

	assert.Equal(t, "EXEC\n", <-held)
}
