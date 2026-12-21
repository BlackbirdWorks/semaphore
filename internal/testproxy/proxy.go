// Package testproxy is a small TCP forwarder for tests: it sits between a client and a server and can add a delay to
// every chunk, cut the open connections and refuse new ones. Its listener is open from the start.
package testproxy

import (
	"bytes"
	"context"
	"fmt"
	"net"
	"slices"
	"sync"
	"sync/atomic"
	"time"
)

const (
	dialTimeout = 2 * time.Second
	chunkSize   = 32 * 1024
	// queueDepth is how many chunks wait for their time in one direction before the reader waits too.
	queueDepth = 1024
)

// Clock is the time source of the delay: a test drives it by hand to pin when a chunk is released.
type Clock struct {
	// Now is the time at which a chunk is read and the one it is compared with.
	Now func() time.Time
	// After returns a channel that receives after d, and the function that stops the wait.
	After func(d time.Duration) (<-chan time.Time, func() bool)
}

// Option changes how [Start] builds the proxy.
type Option func(*Proxy)

// Proxy forwards the connections that reach Addr to the target.
type Proxy struct {
	listener net.Listener
	clock    Clock
	conns    map[net.Conn]struct{}
	done     chan struct{}
	hold     chan struct{}
	armGate  chan struct{}
	target   string
	armOn    []byte
	wg       sync.WaitGroup
	mu       sync.Mutex
	delay    atomic.Int64
	refuse   bool
	closed   bool
}

// link is the state that the two directions of one proxied connection share.
type link struct {
	gate atomic.Pointer[chan struct{}]
}

// held is a chunk that waits for its time: due is zero when no delay was set when it was read.
type held struct {
	due  time.Time
	data []byte
}

// WithClock replaces the real clock that holds the delayed chunks.
func WithClock(clock Clock) Option {
	return func(p *Proxy) { p.clock = clock }
}

func realClock() Clock {
	return Clock{
		//nolint:forbidigo // testproxy default real clock; tests inject WithClock
		Now: time.Now,
		After: func(d time.Duration) (<-chan time.Time, func() bool) {
			timer := time.NewTimer(d)

			return timer.C, timer.Stop
		},
	}
}

// Start listens on a free loopback port and forwards to target.
func Start(target string, opts ...Option) (*Proxy, error) {
	listener, err := (&net.ListenConfig{}).Listen(context.Background(), "tcp", "127.0.0.1:0")
	if err != nil {
		return nil, fmt.Errorf("listen: %w", err)
	}

	proxy := &Proxy{listener: listener, conns: map[net.Conn]struct{}{}, done: make(chan struct{}), clock: realClock()}

	for _, opt := range opts {
		opt(proxy)
	}

	proxy.target = target
	proxy.wg.Go(proxy.accept)

	return proxy, nil
}

// SetTarget changes the address that new connections are forwarded to (a server that came back on another port).
func (p *Proxy) SetTarget(target string) {
	p.mu.Lock()
	defer p.mu.Unlock()

	p.target = target
}

// Addr is the address clients dial.
func (p *Proxy) Addr() string { return p.listener.Addr().String() }

// SetDelay adds d to every chunk that is forwarded, in both directions (zero: no delay). It applies to the open
// connections too, from the next chunk.
func (p *Proxy) SetDelay(d time.Duration) { p.delay.Store(int64(d)) }

// HoldReplies keeps back the chunks that the target sends to a client until the returned function is called (it may be
// called more than once). The requests still reach the target at once, so the target does its work and the client does
// not hear of it: the shape of a lost answer. With an empty after, every connection is held, the open ones and the new
// ones. With a non-empty after, the hold starts when a chunk of a request that holds that text passes, and only for the
// connection of that request: the answers to the requests before it go through, and so does a connection that the
// client opens afterwards (a client that gives up and sends the request again on a new connection gets its answer). The
// target has the request before any answer can be held.
func (p *Proxy) HoldReplies(after string) func() {
	gate := make(chan struct{})

	p.mu.Lock()
	if after == "" {
		p.hold = gate
	} else {
		p.armOn, p.armGate = []byte(after), gate
	}
	p.mu.Unlock()

	var once sync.Once

	return func() {
		once.Do(func() {
			p.mu.Lock()
			if p.hold == gate {
				p.hold = nil
			}

			if p.armGate == gate {
				p.armOn, p.armGate = nil, nil
			}
			p.mu.Unlock()

			close(gate)
		})
	}
}

// Cut closes every open connection. New connections are still accepted.
func (p *Proxy) Cut() {
	p.mu.Lock()
	defer p.mu.Unlock()

	for conn := range p.conns {
		//nolint:errcheck // best-effort close during teardown or error rollback
		_ = conn.Close()
	}

	clear(p.conns)
}

// SetRefuse makes the proxy close every new connection at once while refuse is true, and cuts the open ones: the
// target went away and comes back with SetRefuse(false).
func (p *Proxy) SetRefuse(refuse bool) {
	p.mu.Lock()
	p.refuse = refuse
	p.mu.Unlock()

	if refuse {
		p.Cut()
	}
}

// Close stops the listener, closes every connection and waits for the goroutines.
func (p *Proxy) Close() {
	p.mu.Lock()
	if p.closed {
		p.mu.Unlock()

		return
	}

	p.closed = true
	close(p.done)
	p.mu.Unlock()

	//nolint:errcheck // best-effort close during teardown or error rollback
	_ = p.listener.Close()

	p.Cut()
	p.wg.Wait()
}

// arm starts the hold that waits for a request, when the chunk is that request.
func (p *Proxy) arm(chunk []byte, conn *link) {
	p.mu.Lock()
	defer p.mu.Unlock()

	if p.armGate != nil && bytes.Contains(chunk, p.armOn) {
		gate := p.armGate

		conn.gate.Store(&gate)

		p.armOn, p.armGate = nil, nil
	}
}

// gate is the channel that a held reply of the connection waits for, or nil when no reply is held.
func (p *Proxy) gate(conn *link) <-chan struct{} {
	own := conn.gate.Load()
	if own != nil {
		return *own
	}

	p.mu.Lock()
	defer p.mu.Unlock()

	return p.hold
}

func (p *Proxy) currentTarget() string {
	p.mu.Lock()
	defer p.mu.Unlock()

	return p.target
}

func (p *Proxy) refusing() bool {
	p.mu.Lock()
	defer p.mu.Unlock()

	return p.refuse || p.closed
}

// untrack forgets the connections that a pump closed.
func (p *Proxy) untrack(conns ...net.Conn) {
	p.mu.Lock()
	defer p.mu.Unlock()

	for _, conn := range conns {
		delete(p.conns, conn)
	}
}

// track registers a connection, and reports false when the proxy refuses or is closed.
func (p *Proxy) track(conns ...net.Conn) bool {
	p.mu.Lock()
	defer p.mu.Unlock()

	if p.refuse || p.closed {
		return false
	}

	for _, conn := range conns {
		p.conns[conn] = struct{}{}
	}

	return true
}

func (p *Proxy) accept() {
	for {
		client, err := p.listener.Accept()
		if err != nil {
			return
		}

		if p.refusing() {
			//nolint:errcheck // best-effort close during teardown or error rollback
			_ = client.Close()

			continue
		}

		upstream, err := (&net.Dialer{Timeout: dialTimeout}).DialContext(context.Background(), "tcp", p.currentTarget())
		if err != nil || !p.track(client, upstream) {
			//nolint:errcheck // best-effort close during teardown or error rollback
			_ = client.Close()

			if upstream != nil {
				//nolint:errcheck // best-effort close during teardown or error rollback
				_ = upstream.Close()
			}

			continue
		}

		conn := &link{}

		p.wg.Go(func() { p.pump(upstream, client, conn, false) })
		p.wg.Go(func() { p.pump(client, upstream, conn, true) })
	}
}

// pump copies src to dst chunk by chunk, and closes both ends at the end; replies is true when dst is a client. Each
// chunk is held for the delay that was set when it was read, counted from the moment it was read: a chunk that arrives
// while another one waits is not queued behind that wait, as it would not be on a real network, where a delay is
// latency and not a rate.
func (p *Proxy) pump(dst, src net.Conn, conn *link, replies bool) {
	queue := make(chan held, queueDepth)
	stopped := make(chan struct{})

	p.wg.Go(func() {
		defer func() {
			close(stopped)

			//nolint:errcheck // best-effort close during teardown or error rollback
			_ = dst.Close()
			//nolint:errcheck // best-effort close during teardown or error rollback
			_ = src.Close()

			p.untrack(dst, src)
		}()

		p.forward(dst, queue, conn, replies)
	})

	defer close(queue)

	buf := make([]byte, chunkSize)

	for {
		read, err := src.Read(buf)
		if read > 0 {
			chunk := held{data: slices.Clone(buf[:read])}
			if !replies {
				p.arm(chunk.data, conn)
			}

			if wait := time.Duration(p.delay.Load()); wait > 0 {
				chunk.due = p.clock.Now().Add(wait)
			}

			select {
			case queue <- chunk:
			case <-stopped:
				return
			case <-p.done:
				return
			}
		}

		if err != nil {
			return
		}
	}
}

// forward writes the chunks of the queue to dst, each one when it is due, until the queue is closed and empty.
func (p *Proxy) forward(dst net.Conn, queue <-chan held, conn *link, replies bool) {
	for chunk := range queue {
		if replies {
			gate := p.gate(conn)
			if gate != nil {
				select {
				case <-gate:
				case <-p.done:
					return
				}
			}
		}

		if wait := chunk.due.Sub(p.clock.Now()); !chunk.due.IsZero() && wait > 0 {
			fired, stop := p.clock.After(wait)

			select {
			case <-fired:
			case <-p.done:
				stop()

				return
			}
		}

		_, err := dst.Write(chunk.data)
		if err != nil {
			return
		}
	}
}
