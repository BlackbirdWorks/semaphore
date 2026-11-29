package redissegment_test

import (
	"bufio"
	"context"
	"io"
	"net"
	"os"
	"strconv"
	"strings"
	"sync"
	"sync/atomic"
	"testing"
	"time"

	"github.com/redis/go-redis/v9"
	"github.com/stretchr/testify/assert"
	"github.com/stretchr/testify/require"

	"github.com/blackbirdworks/semaphore/modules/core/segment/redissegment"
)

// ordinaryLatency is the time that each step of the link of the test takes (the dial, each reply, each write): a TLS
// link to another region, or a loaded host. It is a tenth of MinSocketTimeout, so a runner that pauses for most of a
// second between go-redis reading its clock and the budget being measured still passes the rows that must connect.
const (
	respOK      = "+OK\r\n"
	kindNode    = "node"
	kindCluster = "cluster"
)

const ordinaryLatency = 100 * time.Millisecond

// slowLink is a connection to a healthy store on a link with a fixed latency. It never sleeps: a read or write under
// a deadline whose budget is shorter than the latency fails as a timeout, one under a longer budget (or none) goes
// through at once. The budget is the time that go-redis leaves between its own reading of the clock and the deadline
// it sets, measured as the deadline is set (the next statement of the same goroutine): it does not move with the
// scheduling of the test.
type slowLink struct {
	net.Conn

	readBudget, writeBudget atomic.Int64 // nanoseconds, zero when there is no deadline
}

func budgetOf(deadline time.Time) int64 {
	if deadline.IsZero() {
		return 0
	}

	return int64(time.Until(deadline))
}

func (c *slowLink) SetReadDeadline(deadline time.Time) error {
	c.readBudget.Store(budgetOf(deadline))

	return c.Conn.SetReadDeadline(deadline)
}

func (c *slowLink) SetWriteDeadline(deadline time.Time) error {
	c.writeBudget.Store(budgetOf(deadline))

	return c.Conn.SetWriteDeadline(deadline)
}

func (c *slowLink) SetDeadline(deadline time.Time) error {
	c.readBudget.Store(budgetOf(deadline))
	c.writeBudget.Store(budgetOf(deadline))

	return c.Conn.SetDeadline(deadline)
}

func (c *slowLink) Read(buf []byte) (int, error) {
	if budget := c.readBudget.Load(); budget != 0 && time.Duration(budget) < ordinaryLatency {
		return 0, os.ErrDeadlineExceeded
	}

	return c.Conn.Read(buf)
}

func (c *slowLink) Write(buf []byte) (int, error) {
	if budget := c.writeBudget.Load(); budget != 0 && time.Duration(budget) < ordinaryLatency {
		return 0, os.ErrDeadlineExceeded
	}

	return c.Conn.Write(buf)
}

// serveRESP answers the commands of a connection like a store that does not know HELLO (so go-redis falls back to
// RESP2): PING with PONG, everything else with OK. It returns when the connection ends.
func serveRESP(conn net.Conn) {
	defer func() { _ = conn.Close() }()

	reader := bufio.NewReader(conn)

	for {
		head, err := reader.ReadString('\n')
		if err != nil {
			return
		}

		count, err := strconv.Atoi(strings.TrimSpace(strings.TrimPrefix(head, "*")))
		if err != nil {
			return
		}

		args := make([]string, 0, count)

		for range count {
			size, readErr := reader.ReadString('\n')
			if readErr != nil {
				return
			}

			length, convErr := strconv.Atoi(strings.TrimSpace(strings.TrimPrefix(size, "$")))
			if convErr != nil {
				return
			}

			data := make([]byte, length+2)

			_, readErr = io.ReadFull(reader, data)
			if readErr != nil {
				return
			}

			args = append(args, string(data[:length]))
		}

		reply := respOK

		switch strings.ToUpper(args[0]) {
		case "HELLO":
			reply = "-ERR unknown command 'HELLO'\r\n"
		case "PING":
			reply = "+PONG\r\n"
		}

		_, err = conn.Write([]byte(reply))
		if err != nil {
			return
		}
	}
}

// startStore starts a store on a loopback port and returns its address.
func startStore(t *testing.T) string {
	t.Helper()

	lis, err := (&net.ListenConfig{}).Listen(t.Context(), "tcp", "127.0.0.1:0")
	require.NoError(t, err)

	var (
		wg    sync.WaitGroup
		mu    sync.Mutex
		conns []net.Conn
	)

	wg.Go(func() {
		for {
			conn, acceptErr := lis.Accept()
			if acceptErr != nil {
				return
			}

			mu.Lock()

			conns = append(conns, conn)
			mu.Unlock()

			wg.Go(func() { serveRESP(conn) })
		}
	})

	t.Cleanup(func() {
		_ = lis.Close()

		mu.Lock()
		for _, conn := range conns {
			_ = conn.Close()
		}
		mu.Unlock()

		wg.Wait()
	})

	return lis.Addr().String()
}

// go-redis runs the handshake that opens a connection (HELLO, then the init pipeline) under ReadTimeout and
// WriteTimeout, and the dial under DialTimeout (initConn in redis.go, dialConn in internal/pool/pool.go): a value
// below the time that a step of the link takes fails the first command against a healthy store. The rows at
// MinSocketTimeout must connect; the others are the control, they show that the link does delay the steps past the
// deadlines that go-redis sets, which is what MinSocketTimeout keeps out of reach of a configuration.
func TestClientHandshakeUnderSocketTimeouts(t *testing.T) {
	t.Parallel()

	tests := []struct {
		wantErr error
		name    string
		options redis.Options
	}{
		{
			name: "all three at the lower bound",
			options: redis.Options{
				DialTimeout: redissegment.MinSocketTimeout, ReadTimeout: redissegment.MinSocketTimeout,
				WriteTimeout: redissegment.MinSocketTimeout,
			},
		},
		{
			name: "control: a read timeout below the bound",
			options: redis.Options{
				DialTimeout: redissegment.MinSocketTimeout, ReadTimeout: 10 * time.Millisecond,
				WriteTimeout: redissegment.MinSocketTimeout,
			},
			wantErr: os.ErrDeadlineExceeded,
		},
		{
			name: "control: a write timeout below the bound",
			options: redis.Options{
				DialTimeout: redissegment.MinSocketTimeout, ReadTimeout: redissegment.MinSocketTimeout,
				WriteTimeout: 10 * time.Millisecond,
			},
			wantErr: os.ErrDeadlineExceeded,
		},
		{
			name: "control: a dial timeout below the bound",
			options: redis.Options{
				DialTimeout: 10 * time.Millisecond, ReadTimeout: redissegment.MinSocketTimeout,
				WriteTimeout: redissegment.MinSocketTimeout,
			},
			wantErr: context.DeadlineExceeded,
		},
	}

	for _, tt := range tests {
		t.Run(tt.name, func(t *testing.T) {
			t.Parallel()

			addr := startStore(t)

			opts := tt.options
			opts.Addr = addr
			opts.MaxRetries = -1
			opts.ContextTimeoutEnabled = true
			opts.Dialer = func(ctx context.Context, network, address string) (net.Conn, error) {
				// the dial takes ordinaryLatency: a context whose deadline is nearer ends it
				if deadline, ok := ctx.Deadline(); ok && time.Until(deadline) < ordinaryLatency {
					return nil, context.DeadlineExceeded
				}

				conn, err := (&net.Dialer{}).DialContext(ctx, network, address)
				if err != nil {
					return nil, err
				}

				return &slowLink{Conn: conn}, nil
			}

			client := redis.NewClient(&opts)

			t.Cleanup(func() { assert.NoError(t, client.Close()) })

			err := client.Ping(t.Context()).Err()

			if tt.wantErr != nil {
				require.ErrorIs(t, err, tt.wantErr)

				return
			}

			require.NoError(t, err)
		})
	}
}

// New and Dial refuse a read, write or dial timeout that is positive and below MinSocketTimeout, for a node and for a
// cluster client, and name the setting. Unset (zero), -1 (the default) and the bound itself are accepted.
func TestNewSocketTimeoutBounds(t *testing.T) {
	t.Parallel()

	const addr = "127.0.0.1:1" // never dialed

	tests := []struct {
		name        string
		wantName    string
		read, write time.Duration
		dial        time.Duration
	}{
		{name: "all unset"},
		{name: "all at the lower bound", read: redissegment.MinSocketTimeout, write: redissegment.MinSocketTimeout,
			dial: redissegment.MinSocketTimeout},
		{name: "read -1 is the default", read: -1},
		{name: "read just below", read: redissegment.MinSocketTimeout - 1, wantName: "ReadTimeout"},
		{name: "read far below", read: time.Millisecond, wantName: "ReadTimeout"},
		{name: "write just below", write: redissegment.MinSocketTimeout - 1, wantName: "WriteTimeout"},
		{name: "dial just below", dial: redissegment.MinSocketTimeout - 1, wantName: "DialTimeout"},
	}

	for _, tt := range tests {
		for _, kind := range []string{kindNode, kindCluster, "dial"} {
			t.Run(tt.name+" "+kind, func(t *testing.T) {
				t.Parallel()

				var err error

				switch kind {
				case kindNode:
					client := redis.NewClient(&redis.Options{
						Addr: addr, ContextTimeoutEnabled: true, ReadTimeout: tt.read, WriteTimeout: tt.write,
						DialTimeout: tt.dial,
					})

					t.Cleanup(func() { _ = client.Close() })

					_, err = redissegment.New(client, &redissegment.Options{MissingKey: redissegment.MissingUnknown})
				case kindCluster:
					client := redis.NewClusterClient(&redis.ClusterOptions{
						Addrs: []string{addr}, ContextTimeoutEnabled: true, ReadTimeout: tt.read,
						WriteTimeout: tt.write, DialTimeout: tt.dial,
					})

					t.Cleanup(func() { _ = client.Close() })

					_, err = redissegment.New(client, &redissegment.Options{MissingKey: redissegment.MissingUnknown})
				default:
					var prov *redissegment.Provider

					prov, err = redissegment.Dial(&redis.UniversalOptions{
						Addrs: []string{addr}, ReadTimeout: tt.read, WriteTimeout: tt.write, DialTimeout: tt.dial,
					}, &redissegment.Options{MissingKey: redissegment.MissingUnknown})
					if prov != nil {
						t.Cleanup(func() { assert.NoError(t, prov.Close()) })
					}
				}

				if tt.wantName == "" {
					require.NoError(t, err)

					return
				}

				require.ErrorIs(t, err, redissegment.ErrSocketTimeoutTooShort)
				require.ErrorIs(t, err, redissegment.ErrInvalidOptions)
				assert.Contains(t, err.Error(), tt.wantName)
			})
		}
	}
}
