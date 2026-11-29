package valkeysegment_test

import (
	"context"
	"crypto/tls"
	"errors"
	"net"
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
		{name: "below the lower bound", timeout: time.Millisecond, wantErr: valkeysegment.ErrInvalidOptions},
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

// The write timeout is applied: a peer that never answers ends the start of the provider after the configured
// ConnWriteTimeout (valkey-go applies it to every command of the connection, the handshake included). The failure is
// not before the timeout, and the bound above it only stops a hang.
func TestDialAppliesConnWriteTimeout(t *testing.T) {
	t.Parallel()

	const failureBound = 30 * time.Second

	tests := []struct {
		name    string
		timeout time.Duration
	}{
		{name: "a short timeout", timeout: 200 * time.Millisecond},
		{name: "a longer timeout", timeout: 600 * time.Millisecond},
	}

	for _, tt := range tests {
		t.Run(tt.name, func(t *testing.T) {
			t.Parallel()

			started := time.Now()

			prov, err := valkeysegment.Dial(&valkey.ClientOption{
				InitAddress: []string{"127.0.0.1:1"},
				DialCtxFn: func(context.Context, string, *net.Dialer, *tls.Config) (net.Conn, error) {
					// the other end of the pipe is never read: a write blocks until its deadline
					conn, peer := net.Pipe()

					t.Cleanup(func() { _ = peer.Close() })

					return conn, nil
				},
			}, &valkeysegment.Options{ConnWriteTimeout: tt.timeout})

			elapsed := time.Since(started)

			require.ErrorIs(t, err, valkeysegment.ErrUnavailable)
			assert.Nil(t, prov)
			assert.GreaterOrEqual(t, elapsed, tt.timeout, "the start failed before the write timeout")
			assert.Less(t, elapsed, failureBound, "the start did not end")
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

func TestOptionsConnWriteTimeoutEndsASilentPeer(t *testing.T) {
	t.Parallel()

	tests := []struct {
		name      string
		timeout   time.Duration
		wantClass valkeysegment.Class
	}{
		{name: "the option ends the call long before the call timeout", timeout: 50 * time.Millisecond,
			wantClass: valkeysegment.ClassTimeout},
	}

	for _, tt := range tests {
		t.Run(tt.name, func(t *testing.T) {
			t.Parallel()

			srv := loaded(t)
			entered := srv.Hang() // the server answers the handshake and then says nothing

			opts := atomicOptions(nil)
			opts.Timeout = time.Minute // the default of the option is tied to it: a minute, never 50ms
			opts.ConnWriteTimeout = tt.timeout
			prov := newProvider(t, srv, opts)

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
