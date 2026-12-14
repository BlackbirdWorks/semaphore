package valkeysegment_test

import (
	"context"
	"crypto/tls"
	"fmt"
	"net"
	"testing"
	"time"

	"github.com/stretchr/testify/assert"
	"github.com/stretchr/testify/require"

	"github.com/blackbirdworks/semaphore/modules/core/segment"
	"github.com/blackbirdworks/semaphore/modules/core/segment/valkeysegment"
)

// A lost connection is opened again whatever the call timeout: valkey-go opens it in the first call that needs it and
// runs the handshake under the context of that call, so with a call timeout shorter than the handshake every call
// would cancel the dial and the store would stay down. The provider redials under the connect timeout, and the lookups
// answer again.
func TestProvider_Contains_AConnectionLostIsOpenedAgainWhateverTheCallTimeout(t *testing.T) {
	t.Parallel()

	const (
		callBound = 10 * time.Millisecond
		attempts  = 5000
	)

	tests := []struct {
		name      string
		handshake time.Duration
		connect   time.Duration
	}{
		{name: "no handshake time"},
		{name: "a connect timeout set", connect: time.Second, handshake: 3 * callBound},
		{name: "a handshake under the call timeout", handshake: callBound / 2},
		{name: "a handshake over the call timeout", handshake: 3 * callBound},
	}

	for _, tt := range tests {
		t.Run(tt.name, func(t *testing.T) {
			t.Parallel()

			srv := loaded(t)
			clientOpt := srv.clientOption()
			clientOpt.Dialer.Timeout = tt.connect
			dial := clientOpt.DialCtxFn
			lost := make(chan struct{})

			clientOpt.DialCtxFn = func(ctx context.Context, addr string, dialer *net.Dialer, cfg *tls.Config) (net.Conn, error) {
				select {
				case <-lost: // the connection was cut: the handshake takes its time, as the context lets it
					select {
					case <-time.After(tt.handshake):
					case <-ctx.Done():
						return nil, fmt.Errorf("dial: %w", ctx.Err())
					}
				default:
				}

				return dial(ctx, addr, dialer, cfg)
			}

			opts := baseOptions(nil)
			opts.Timeout = callBound

			prov, err := valkeysegment.Dial(clientOpt, opts)
			require.NoError(t, err)
			t.Cleanup(func() { assert.NoError(t, prov.Shutdown(context.Background())) })

			ask := func() segment.State {
				lookups := []segment.Lookup{lk(segBeta, idAlice)}
				_ = prov.Contains(context.Background(), lookups)

				return lookups[0].State
			}

			require.Equal(t, segment.Member, ask())

			srv.Fail()
			ask() // the store drops the connection at this command
			srv.Heal()
			close(lost)

			got := segment.Unknown

			for range attempts {
				if got = ask(); got == segment.Member {
					break
				}
			}

			assert.Equal(t, segment.Member, got, "the lookups answer again once the store accepts a connection")
		})
	}
}
