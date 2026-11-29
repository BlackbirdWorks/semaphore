package valkeysegment_test

import (
	"context"
	"crypto/tls"
	"errors"
	"net"
	"os"
	"sync"
	"sync/atomic"
	"testing"
	"time"

	"github.com/stretchr/testify/assert"
	"github.com/stretchr/testify/require"
	"github.com/valkey-io/valkey-go"

	"github.com/blackbirdworks/semaphore/modules/core/segment"
	"github.com/blackbirdworks/semaphore/modules/core/segment/valkeysegment"
)

const closeBound = 10 * time.Second

// closeClient is a client whose Close ends when the test releases it. It never serves a command.
type closeClient struct {
	valkey.Client

	hold    chan struct{} // Close waits for it to be closed, when it is not nil
	started chan struct{}
	done    chan struct{}
	closes  atomic.Int32
	once    sync.Once
}

func newCloseClient(hang bool) *closeClient {
	c := &closeClient{started: make(chan struct{}), done: make(chan struct{})}
	if hang {
		c.hold = make(chan struct{})
	}

	return c
}

func (*closeClient) Mode() valkey.ClientMode { return valkey.ClientModeStandalone }

func (c *closeClient) Close() {
	if c.closes.Add(1) == 1 {
		close(c.started)
	}

	if c.hold != nil {
		<-c.hold
	}

	if c.closes.Load() == 1 {
		close(c.done)
	}
}

// release lets a held Close end. It is safe to call more than once.
func (c *closeClient) release() {
	if c.hold != nil {
		c.once.Do(func() { close(c.hold) })
	}
}

func (*closeClient) wait(tb testing.TB, ch <-chan struct{}, what string) {
	tb.Helper()

	select {
	case <-ch:
	case <-time.After(closeBound):
		require.Fail(tb, "timed out waiting for "+what)
	}
}

func TestNewOwning(t *testing.T) {
	t.Parallel()

	tests := []struct {
		wantErr    error
		name       string
		hang       bool
		endedCtx   bool
		wantCloses int32
	}{
		{name: "a prompt close ends Shutdown without an error", wantCloses: 1},
		{
			name: "a hung close does not hold Shutdown past its deadline", hang: true, endedCtx: true,
			wantErr: context.Canceled, wantCloses: 1,
		},
	}

	for _, tt := range tests {
		t.Run(tt.name, func(t *testing.T) {
			t.Parallel()

			client := newCloseClient(tt.hang)
			t.Cleanup(client.release) // a failed case never leaves the close held

			prov, err := valkeysegment.NewOwning(client, &valkeysegment.Options{})
			require.NoError(t, err)

			ctx, cancel := context.WithCancel(context.Background())
			defer cancel()

			if tt.endedCtx {
				cancel()
			}

			err = prov.Shutdown(ctx)
			if tt.wantErr == nil {
				require.NoError(t, err)
			} else {
				require.ErrorIs(t, err, tt.wantErr)
			}

			client.wait(t, client.started, "the close to start")

			if tt.hang {
				select {
				case <-client.done:
					require.Fail(t, "the close ended before it was released")
				default:
				}

				client.release() // the late close ends in the background
			}

			client.wait(t, client.done, "the close to end")
			assert.Equal(t, tt.wantCloses, client.closes.Load())

			// a second Shutdown and a Close close nothing again
			require.NoError(t, prov.Shutdown(context.Background()))
			prov.Close()
			assert.Equal(t, tt.wantCloses, client.closes.Load())
		})
	}
}

func TestNewOwningRejects(t *testing.T) {
	t.Parallel()

	tests := []struct {
		client  valkeysegment.OwnedClient
		wantErr error
		opts    *valkeysegment.Options
		name    string
	}{
		{name: "a nil client", opts: &valkeysegment.Options{}, wantErr: valkeysegment.ErrNilClient},
		{
			name: "invalid options", client: newCloseClient(false),
			opts: &valkeysegment.Options{Timeout: -1}, wantErr: valkeysegment.ErrInvalidOptions,
		},
	}

	for _, tt := range tests {
		t.Run(tt.name, func(t *testing.T) {
			t.Parallel()

			prov, err := valkeysegment.NewOwning(tt.client, tt.opts)

			require.ErrorIs(t, err, tt.wantErr)
			assert.Nil(t, prov)
		})
	}
}

func TestDefaultConnWriteTimeout(t *testing.T) {
	t.Parallel()

	tests := []struct {
		name string
		call time.Duration
		want time.Duration
	}{
		{name: "zero is the default call timeout, at the floor", call: 0, want: time.Second},
		{name: "a short call timeout is at the floor", call: 50 * time.Millisecond, want: time.Second},
		{name: "ten call timeouts", call: 500 * time.Millisecond, want: 5 * time.Second},
		{name: "capped", call: time.Hour, want: valkeysegment.MaxConnWriteTimeout},
	}

	for _, tt := range tests {
		t.Run(tt.name, func(t *testing.T) {
			t.Parallel()

			assert.Equal(t, tt.want, valkeysegment.DefaultConnWriteTimeout(tt.call))
		})
	}
}

func TestOptionsConnWriteTimeout(t *testing.T) {
	t.Parallel()

	tests := []struct {
		wantErr error
		name    string
		timeout time.Duration
	}{
		{name: "unset", timeout: 0},
		{name: "a comfortable value", timeout: 2 * time.Second},
		{name: "the upper bound", timeout: valkeysegment.MaxConnWriteTimeout},
		{name: "the lower bound", timeout: valkeysegment.MinConnWriteTimeout},
		{
			name: "just below the lower bound", timeout: valkeysegment.MinConnWriteTimeout - 1,
			wantErr: valkeysegment.ErrInvalidOptions,
		},
		{name: "far below the lower bound", timeout: time.Millisecond, wantErr: valkeysegment.ErrInvalidOptions},
		{name: "negative", timeout: -time.Second, wantErr: valkeysegment.ErrInvalidOptions},
		{name: "above the upper bound", timeout: 2 * time.Minute, wantErr: valkeysegment.ErrInvalidOptions},
	}

	for _, tt := range tests {
		t.Run(tt.name, func(t *testing.T) {
			t.Parallel()

			srv := loaded(t)
			opts := atomicOptions(nil)
			opts.ConnWriteTimeout = tt.timeout

			prov, err := valkeysegment.Dial(srv.clientOption(), opts)
			if tt.wantErr != nil {
				require.ErrorIs(t, err, tt.wantErr)
				assert.Nil(t, prov)

				return
			}

			require.NoError(t, err)
			require.NoError(t, prov.Shutdown(context.Background()))
		})
	}
}

var errRefusedDial = errors.New("the test dialer refuses every connection")

// The bounds are checked by the options, before any connection: the dialer of the rows refuses every connection, so
// an accepted value ends in ErrUnavailable (the store cannot be reached) and a rejected one in ErrInvalidOptions.
// A connection that is made with a 10 ms timeout can fail to open on a loaded machine, and that says nothing about
// whether the value is accepted.
func TestDialConnWriteTimeoutBounds(t *testing.T) {
	t.Parallel()

	tests := []struct {
		wantErr error
		name    string
		timeout time.Duration
	}{
		{name: "the lower bound", timeout: valkeysegment.MinConnWriteTimeout, wantErr: valkeysegment.ErrUnavailable},
		{name: "the upper bound", timeout: valkeysegment.MaxConnWriteTimeout, wantErr: valkeysegment.ErrUnavailable},
		{
			name: "just below the lower bound", timeout: valkeysegment.MinConnWriteTimeout - 1,
			wantErr: valkeysegment.ErrInvalidOptions,
		},
		{
			name: "just above the upper bound", timeout: valkeysegment.MaxConnWriteTimeout + 1,
			wantErr: valkeysegment.ErrInvalidOptions,
		},
	}

	for _, tt := range tests {
		t.Run(tt.name, func(t *testing.T) {
			t.Parallel()

			prov, err := valkeysegment.Dial(&valkey.ClientOption{
				InitAddress: []string{"127.0.0.1:1"},
				DialCtxFn: func(context.Context, string, *net.Dialer, *tls.Config) (net.Conn, error) {
					return nil, errRefusedDial
				},
			}, &valkeysegment.Options{ConnWriteTimeout: tt.timeout})

			require.ErrorIs(t, err, tt.wantErr)
			assert.Nil(t, prov)
		})
	}
}

// slowLink is a connection to a healthy store on a link with a fixed latency. It never sleeps: a read under a
// deadline whose budget is shorter than the latency fails as a timeout, a read under a longer budget (or none) is
// served at once. The budget is the time that valkey-go leaves between its own reading of the clock and the deadline
// it sets, measured as SetDeadline is entered (the next statement of the same goroutine): it does not move with the
// scheduling of the test, and it stays in the time domain of the deadline, which valkey-go sets from the real clock.
type slowLink struct {
	net.Conn

	budget  atomic.Int64 // nanoseconds, zero when there is no deadline
	latency time.Duration
}

func (c *slowLink) SetDeadline(deadline time.Time) error {
	if deadline.IsZero() {
		c.budget.Store(0)
	} else {
		c.budget.Store(int64(time.Until(deadline)))
	}

	return c.Conn.SetDeadline(deadline)
}

func (c *slowLink) Read(buf []byte) (int, error) {
	if budget := c.budget.Load(); budget != 0 && time.Duration(budget) < c.latency {
		return 0, os.ErrDeadlineExceeded
	}

	return c.Conn.Read(buf)
}

// ordinaryLatency is the time that each reply of the handshake takes on the link of the test: a TLS link to another
// region, or a loaded host. It is a tenth of the lowest ConnWriteTimeout, so a runner that pauses for most of a
// second between valkey-go reading its clock and the budget being measured still passes the rows that must connect.
const ordinaryLatency = 100 * time.Millisecond

// ConnWriteTimeout bounds each command of the handshake too (valkey-go has no separate handshake timeout), so the
// lowest value that the options accept must carry a handshake whose replies take ordinaryLatency. The last row is the
// control: a client option below the bound (it is not checked) fails that same handshake, so the link does delay
// the replies past the deadline that valkey-go sets.
func TestDialHandshakeUnderConnWriteTimeout(t *testing.T) {
	t.Parallel()

	tests := []struct {
		wantErr       error
		name          string
		optionTimeout time.Duration // ClientOption.ConnWriteTimeout, not validated
		timeout       time.Duration // Options.ConnWriteTimeout, validated
		latency       time.Duration
	}{
		{
			name: "the lower bound on an ordinary link", timeout: valkeysegment.MinConnWriteTimeout,
			latency: ordinaryLatency,
		},
		{
			name: "the default on an ordinary link", latency: ordinaryLatency,
		},
		{
			name: "control: a client option under the bound on that link", optionTimeout: 10 * time.Millisecond,
			latency: ordinaryLatency, wantErr: valkeysegment.ErrUnavailable,
		},
	}

	for _, tt := range tests {
		t.Run(tt.name, func(t *testing.T) {
			t.Parallel()

			srv := loaded(t)
			clientOpt := srv.clientOption()
			clientOpt.ConnWriteTimeout = tt.optionTimeout
			dial := clientOpt.DialCtxFn
			clientOpt.DialCtxFn = func(ctx context.Context, addr string, d *net.Dialer, cfg *tls.Config) (net.Conn, error) {
				conn, err := dial(ctx, addr, d, cfg)
				if err != nil {
					return nil, err
				}

				return &slowLink{Conn: conn, latency: tt.latency}, nil
			}

			opts := atomicOptions(nil)
			opts.ConnWriteTimeout = tt.timeout

			prov, err := valkeysegment.Dial(clientOpt, opts)
			if tt.wantErr != nil {
				require.ErrorIs(t, err, tt.wantErr)
				assert.Nil(t, prov)

				return
			}

			require.NoError(t, err)
			require.NoError(t, prov.Shutdown(context.Background()))
		})
	}
}

func TestNew(t *testing.T) {
	t.Parallel()

	tests := []struct {
		name       string
		wantCloses int32
	}{
		{name: "the caller owns the client: Shutdown and Close do not close it", wantCloses: 0},
	}

	for _, tt := range tests {
		t.Run(tt.name, func(t *testing.T) {
			t.Parallel()

			client := newCloseClient(false)
			prov, err := valkeysegment.New(client, &valkeysegment.Options{})
			require.NoError(t, err)

			require.NoError(t, prov.Shutdown(context.Background()))
			prov.Close()
			assert.Equal(t, tt.wantCloses, client.closes.Load())
		})
	}
}

// gatedDeadline passes no deadline to the connection until armed is set.
type gatedDeadline struct {
	net.Conn

	armed *atomic.Bool
}

func (c *gatedDeadline) SetDeadline(deadline time.Time) error {
	if !c.armed.Load() {
		deadline = time.Time{}
	}

	return c.Conn.SetDeadline(deadline)
}

func TestClientOptionConnWriteTimeoutEndsASilentPeer(t *testing.T) {
	t.Parallel()

	tests := []struct {
		name      string
		timeout   time.Duration
		wantClass valkeysegment.Class
	}{
		{name: "the client option ends the call long before the call timeout", timeout: 50 * time.Millisecond,
			wantClass: valkeysegment.ClassTimeout},
	}

	for _, tt := range tests {
		t.Run(tt.name, func(t *testing.T) {
			t.Parallel()

			srv := loaded(t)
			entered := srv.Hang() // the server answers the handshake and then says nothing

			opts := atomicOptions(nil)
			opts.Timeout = time.Minute // the default of the option is tied to it: a minute, never 50ms
			// the options refuse a value under the handshake bound, a client option is not checked
			clientOpt := srv.clientOption()
			clientOpt.ConnWriteTimeout = tt.timeout

			// the deadline of the client option is held back until Dial has returned: the handshake of a loaded runner
			// can take longer than it, and this test is about the call that comes after
			var armed atomic.Bool

			dial := clientOpt.DialCtxFn
			clientOpt.DialCtxFn = func(ctx context.Context, addr string, d *net.Dialer, cfg *tls.Config) (net.Conn, error) {
				conn, err := dial(ctx, addr, d, cfg)
				if err != nil {
					return nil, err
				}

				return &gatedDeadline{Conn: conn, armed: &armed}, nil
			}

			prov, dialErr := valkeysegment.Dial(clientOpt, opts)
			require.NoError(t, dialErr)
			armed.Store(true)
			t.Cleanup(func() {
				srv.Release()

				ctx, cancel := context.WithTimeout(context.Background(), closeBound)
				defer cancel()

				assert.NoError(t, prov.Shutdown(ctx))
			})

			errs := make(chan error, 1)

			go func() {
				errs <- prov.Contains(context.Background(), []segment.Lookup{lk(segBeta, idAlice)})
			}()

			select {
			case <-entered:
			case <-time.After(closeBound):
				require.Fail(t, "the server did not get the command")
			}

			select {
			case err := <-errs:
				var lookupErr *valkeysegment.LookupError

				require.ErrorAs(t, err, &lookupErr)
				assert.Equal(t, tt.wantClass, lookupErr.Class)
			case <-time.After(closeBound):
				require.Fail(t, "the connection deadline did not end the call: ConnWriteTimeout was ignored")
			}
		})
	}
}
