package testhelpers_test

import (
	"net"
	"syscall"
	"testing"

	"github.com/stretchr/testify/assert"

	"github.com/blackbirdworks/semaphore/testhelpers"
)

// Every dial to the address gets ECONNREFUSED, also while other tests bind and dial in parallel.
func TestRefusedAddrRefuses(t *testing.T) {
	t.Parallel()

	for i := range 20 {
		t.Run("dialer", func(t *testing.T) {
			t.Parallel()

			addr := testhelpers.RefusedAddr(t)

			for range 200 {
				conn, err := (&net.Dialer{}).DialContext(t.Context(), "tcp", addr)
				if conn != nil {
					//nolint:errcheck // best-effort cleanup in test teardown
					_ = conn.Close()
				}

				assert.ErrorIs(t, err, syscall.ECONNREFUSED, "dial %d", i)
			}
		})
	}
}

// Two addresses of one process differ: the port stays bound, so it is never handed out twice.
func TestRefusedAddrIsUnique(t *testing.T) {
	t.Parallel()

	first, second := testhelpers.RefusedAddr(t), testhelpers.RefusedAddr(t)

	assert.NotEqual(t, first, second)
}
