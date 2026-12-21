package api_test

import (
	"bufio"
	"context"
	"fmt"
	"io"
	"net"
	"net/http"
	"net/http/httptrace"
	"net/url"
	"testing"
	"time"

	"github.com/stretchr/testify/assert"
	"github.com/stretchr/testify/require"

	"github.com/blackbirdworks/semaphore/internal/relay/api"
)

// pause waits for d on a timer: the timeouts under test run on the real clock of the network.
func pause(ctx context.Context, d time.Duration) {
	timer := time.NewTimer(d)
	defer timer.Stop()

	select {
	case <-timer.C:
	case <-ctx.Done():
	}
}

// A client that polls slower than ReadTimeout keeps its connection: with only ReadTimeout set, net/http would use it
// as the idle timeout and close the connection of a poller that waits longer between two requests.
func TestServer_IdleTimeout(t *testing.T) {
	t.Parallel()

	const readTimeout = 200 * time.Millisecond

	tests := []struct {
		name       string
		opts       []api.Option
		wantReused bool
	}{
		{name: "the default keeps the connection longer than ReadTimeout", wantReused: true},
		{
			name:       "a negative idle timeout keeps the default instead of switching it off",
			opts:       []api.Option{api.WithIdleTimeout(-time.Second)},
			wantReused: true,
		},
		{
			name:       "an idle timeout that is short closes it",
			opts:       []api.Option{api.WithIdleTimeout(50 * time.Millisecond)},
			wantReused: false,
		},
	}

	for _, tt := range tests {
		t.Run(tt.name, func(t *testing.T) {
			t.Parallel()

			base := startWrappedServer(t, testConfig(t), func(ln net.Listener) net.Listener { return ln },
				append([]api.Option{api.WithReadTimeout(readTimeout)}, tt.opts...)...)

			transport := &http.Transport{}
			t.Cleanup(transport.CloseIdleConnections)

			client := &http.Client{Transport: transport}

			var reused []bool

			get := func() {
				trace := &httptrace.ClientTrace{
					GotConn: func(info httptrace.GotConnInfo) { reused = append(reused, info.Reused) },
				}
				req, err := http.NewRequestWithContext(httptrace.WithClientTrace(t.Context(), trace),
					http.MethodGet, base+healthPath, http.NoBody)
				require.NoError(t, err)

				resp, err := client.Do(req)
				require.NoError(t, err)

				//nolint:errcheck // drains response body for connection reuse in test
				_, _ = io.Copy(io.Discard, resp.Body)
				require.NoError(t, resp.Body.Close())
			}

			get()
			pause(t.Context(), 3*readTimeout)
			get()

			assert.Equal(t, []bool{false, tt.wantReused}, reused)
		})
	}
}

// A client that sends the request line and then trickles the headers is cut off after ReadHeaderTimeout. Zero leaves it
// to ReadTimeout; a negative value keeps the default of 10 seconds, it does not switch the bound off.
func TestServer_ReadHeaderTimeout(t *testing.T) {
	t.Parallel()

	tests := []struct {
		name        string
		opts        []api.Option
		wantAtLeast time.Duration
	}{
		{name: "positive", opts: []api.Option{api.WithReadHeaderTimeout(150 * time.Millisecond)}},
		{
			name: "zero leaves it to ReadTimeout",
			opts: []api.Option{api.WithReadTimeout(150 * time.Millisecond), api.WithReadHeaderTimeout(0)},
		},
		{
			name:        "negative keeps the default",
			opts:        []api.Option{api.WithReadTimeout(-1), api.WithReadHeaderTimeout(-time.Second)},
			wantAtLeast: 5 * time.Second,
		},
	}

	for _, tt := range tests {
		t.Run(tt.name, func(t *testing.T) {
			t.Parallel()

			base := startWrappedServer(t, testConfig(t), func(ln net.Listener) net.Listener { return ln }, tt.opts...)

			parsed, err := url.Parse(base)
			require.NoError(t, err)

			var dialer net.Dialer

			conn, err := dialer.DialContext(t.Context(), "tcp", parsed.Host)
			require.NoError(t, err)
			//nolint:errcheck // best-effort cleanup in test teardown
			t.Cleanup(func() { _ = conn.Close() })

			// the headers are never finished: the server answers 408 and closes, or just closes
			_, err = fmt.Fprintf(conn, "GET %s HTTP/1.1\r\nHost: %s\r\nX-Slow: ", healthPath, parsed.Host)
			require.NoError(t, err)
			//idioms:allow wallclock: socket deadline uses Go runtime poller clock
			require.NoError(t, conn.SetReadDeadline(time.Now().Add(25*time.Second)))

			//idioms:allow wallclock: measures real wall-clock elapsed duration
			start := time.Now()
			_, readErr := io.Copy(io.Discard, bufio.NewReader(conn))
			elapsed := time.Since(start)

			require.NoError(
				t,
				readErr,
				"the server closes the connection (EOF), the 25 s read deadline of the test did not fire",
			)
			assert.GreaterOrEqual(t, elapsed, tt.wantAtLeast)
		})
	}
}
