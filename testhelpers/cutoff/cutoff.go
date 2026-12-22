// Package cutoff gives the tests an address that nobody serves, for the whole life of the test. A test that wants "the
// server is not there" must not close a server and dial its port: a parallel test can be given the same port as soon as
// it is free, and then the dial succeeds. Here the port stays bound, and every connection to it is closed at once, so
// the client sees a server that is gone (a connection that ends before any answer) and no other test can get the port.
package cutoff

import (
	"net"
	"sync"
	"testing"

	"github.com/stretchr/testify/require"
)

// Address returns a loopback host:port whose listener closes every connection at once. It is released with the test.
func Address(t *testing.T) string {
	t.Helper()

	lis, err := (&net.ListenConfig{}).Listen(t.Context(), "tcp", "127.0.0.1:0")
	require.NoError(t, err)

	var wg sync.WaitGroup

	wg.Go(func() {
		for {
			conn, acceptErr := lis.Accept()
			if acceptErr != nil {
				return
			}

			//nolint:errcheck // best-effort close in test fake/helper
			_ = conn.Close()
		}
	})

	t.Cleanup(func() {
		//nolint:errcheck // best-effort close in test fake/helper
		_ = lis.Close()

		wg.Wait()
	})

	return lis.Addr().String()
}
