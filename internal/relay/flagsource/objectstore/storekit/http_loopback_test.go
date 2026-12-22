package storekit_test

import (
	"context"
	"net"
	"testing"
	"time"

	"github.com/stretchr/testify/assert"
	"github.com/stretchr/testify/require"

	"github.com/blackbirdworks/semaphore/internal/relay/flagsource/objectstore/storekit"
)

func TestLoopbackOnly(t *testing.T) {
	t.Parallel()

	tests := []struct {
		name    string
		address string
		wantErr bool
	}{
		{name: "ipv4 loopback", address: "127.0.0.1:80"},
		{name: "ipv4 loopback block", address: "127.8.9.10:8080"},
		{name: "ipv6 loopback", address: "[::1]:80"},
		{name: "ipv4 loopback as ipv6", address: "[::ffff:127.0.0.1]:80"},
		{name: "private ipv4", address: "10.0.0.1:80", wantErr: true},
		{name: "private ipv4 192.168", address: "192.168.1.1:80", wantErr: true},
		{name: "link local ipv4", address: "169.254.169.254:80", wantErr: true},
		{name: "public ipv4", address: "203.0.113.9:80", wantErr: true},
		{name: "unique local ipv6", address: "[fd00::1]:80", wantErr: true},
		{name: "unspecified ipv4", address: "0.0.0.0:80", wantErr: true},
		{name: "a name is not an address", address: "localhost:80", wantErr: true},
		{name: "no port", address: "127.0.0.1", wantErr: true},
		{name: "no address at all", address: "", wantErr: true},
	}

	for _, tt := range tests {
		t.Run(tt.name, func(t *testing.T) {
			t.Parallel()

			err := storekit.LoopbackOnly("tcp", tt.address, nil)

			if tt.wantErr {
				require.ErrorIs(t, err, storekit.ErrHTTPCleartextRefused)

				return
			}

			require.NoError(t, err)
		})
	}
}

// TestLoopbackOnly_dialer runs the rule as the store does, as the Control of a dialer: the refusal comes before any
// connection is made, so no packet leaves the machine for the refused address.
func TestLoopbackOnly_dialer(t *testing.T) {
	t.Parallel()

	listener, err := (&net.ListenConfig{}).Listen(t.Context(), "tcp", "127.0.0.1:0")
	require.NoError(t, err)
	//nolint:errcheck // best-effort cleanup in test teardown
	t.Cleanup(func() { _ = listener.Close() })

	dialer := &net.Dialer{Control: storekit.LoopbackOnly}

	conn, err := dialer.DialContext(t.Context(), "tcp", listener.Addr().String())
	require.NoError(t, err)
	assert.NoError(t, conn.Close())

	for _, refused := range []string{"203.0.113.9:80", "10.1.2.3:80"} {
		// A short deadline: a wrongly allowed dial fails here in a second, not at the package timeout.
		dialCtx, cancel := context.WithTimeout(t.Context(), time.Second)
		conn, err = dialer.DialContext(dialCtx, "tcp", refused)

		cancel()

		if conn != nil {
			//nolint:errcheck // best-effort cleanup in test teardown
			_ = conn.Close()
		}

		require.ErrorIs(t, err, storekit.ErrHTTPCleartextRefused, "dial of %s must be refused by the rule", refused)
		assert.Nil(t, conn, refused)
	}
}
