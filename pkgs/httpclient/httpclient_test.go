package httpclient_test

import (
	"io"
	"net/http"
	"strings"
	"testing"
	"time"

	"github.com/stretchr/testify/assert"
	"github.com/stretchr/testify/require"

	"github.com/blackbirdworks/semaphore/pkgs/ctxwait"
	"github.com/blackbirdworks/semaphore/pkgs/httpclient"
	"github.com/blackbirdworks/semaphore/testhelpers/httpsink"
)

type countingTransport struct{ closed *int }

type plainTransport struct{}

// stuckBody is a body whose read blocks until it is closed. ended is closed when the read has returned.
type stuckBody struct {
	closed chan struct{}
	ended  chan struct{}
}

func TestNewHTTPClient(t *testing.T) {
	t.Parallel()

	// The test clones the stock transport to pass a transport it can compare with the one NewHTTPClient returns.
	defaultTransport, ok := http.DefaultTransport.(*http.Transport) //nolint:forbidigo // reason in the comment above
	require.True(t, ok)

	transport := defaultTransport.Clone()

	tests := []struct {
		transport     http.RoundTripper
		wantTransport http.RoundTripper
		name          string
		timeout       time.Duration
		wantTimeout   time.Duration
	}{
		{
			name: "its own timeout and transport", timeout: 2 * time.Second, transport: transport,
			wantTimeout: 2 * time.Second, wantTransport: transport,
		},
		{name: "the default timeout and no transport", wantTimeout: 10 * time.Second},
	}

	for _, tt := range tests {
		t.Run(tt.name, func(t *testing.T) {
			t.Parallel()

			client := httpclient.NewHTTPClient(tt.timeout, tt.transport)

			assert.Equal(t, tt.wantTimeout, client.Timeout)
			assert.Equal(t, tt.wantTransport, client.Transport)
		})
	}
}

func TestHelperConstructors(t *testing.T) {
	t.Parallel()

	tests := []struct {
		build       func() *http.Client
		name        string
		wantTimeout time.Duration
	}{
		{name: "the default client", build: httpclient.DefaultHTTPClient, wantTimeout: 10 * time.Second},
		{
			name:        "a client with a timeout",
			build:       func() *http.Client { return httpclient.WithTimeout(3 * time.Second) },
			wantTimeout: 3 * time.Second,
		},
		{
			name:        "a client with a timeout that is not positive gets the default",
			build:       func() *http.Client { return httpclient.WithTimeout(-time.Second) },
			wantTimeout: 10 * time.Second,
		},
	}

	for _, tt := range tests {
		t.Run(tt.name, func(t *testing.T) {
			t.Parallel()

			client := tt.build()

			assert.Equal(t, tt.wantTimeout, client.Timeout)
			assert.Nil(t, client.Transport)
		})
	}
}

func (countingTransport) RoundTrip(*http.Request) (*http.Response, error) {
	return nil, http.ErrNotSupported
}

func (c countingTransport) CloseIdleConnections() { *c.closed++ }

func (plainTransport) RoundTrip(*http.Request) (*http.Response, error) {
	return nil, http.ErrNotSupported
}

func TestIdleCloserOf(t *testing.T) {
	t.Parallel()

	tests := []struct {
		build      func(closed *int) http.RoundTripper
		name       string
		wantClosed int
	}{
		{
			name:       "a base with the method gets the call",
			build:      func(closed *int) http.RoundTripper { return countingTransport{closed: closed} },
			wantClosed: 1,
		},
		{
			name:       "a base without the method has nothing to close",
			build:      func(*int) http.RoundTripper { return plainTransport{} },
			wantClosed: 0,
		},
		{
			name:       "no base has nothing to close",
			build:      func(*int) http.RoundTripper { return nil },
			wantClosed: 0,
		},
	}

	for _, tt := range tests {
		t.Run(tt.name, func(t *testing.T) {
			t.Parallel()

			closed := 0

			httpclient.IdleCloserOf(tt.build(&closed))()

			assert.Equal(t, tt.wantClosed, closed)
		})
	}
}

func TestDrain(t *testing.T) {
	t.Parallel()

	tests := []struct {
		name     string
		size     int
		wantRead int
	}{
		{name: "an empty body"},
		{name: "a small body", size: 100, wantRead: 100},
		{name: "a body at the bound", size: httpclient.MaxDrain, wantRead: httpclient.MaxDrain},
		{name: "a body over the bound", size: httpclient.MaxDrain * 4, wantRead: httpclient.MaxDrain},
	}

	for _, tcase := range tests {
		t.Run(tcase.name, func(t *testing.T) {
			t.Parallel()

			body := strings.NewReader(strings.Repeat("x", tcase.size))

			httpclient.Drain(body)

			assert.Equal(t, tcase.wantRead, tcase.size-body.Len())
		})
	}
}

func (b *stuckBody) Read([]byte) (int, error) {
	defer close(b.ended)

	<-b.closed

	return 0, io.ErrClosedPipe
}

func (b *stuckBody) close() { close(b.closed) }

// A body that does not answer holds Drain for the time bound only, and the read it leaves behind ends with the close.
func TestDrain_StuckBodyIsLeft(t *testing.T) {
	t.Parallel()

	body := &stuckBody{closed: make(chan struct{}), ended: make(chan struct{})}

	//idioms:allow wallclock: measures real wall-clock elapsed duration
	start := time.Now()

	httpclient.Drain(body)

	assert.Less(t, time.Since(start), 2*time.Second)

	body.close()
	<-body.ended // the read that Drain left behind ends with the close: no goroutine stays
}

// A body that drips one byte at a time returns within about the time bound where the answer of the server would not
// end for much longer.
func TestDrain_SlowDripServer(t *testing.T) {
	t.Parallel()

	srvURL := httpsink.Serve(t, http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		w.WriteHeader(http.StatusInternalServerError)

		for r.Context().Err() == nil {
			_, err := w.Write([]byte("x"))
			if err != nil {
				return
			}

			if http.NewResponseController(w).Flush() != nil {
				return
			}

			if ctxwait.Sleep(r.Context(), 200*time.Millisecond) != nil {
				return
			}
		}
	}))

	transport := httpclient.NewTransport()
	t.Cleanup(transport.CloseIdleConnections)

	req, err := http.NewRequestWithContext(t.Context(), http.MethodGet, srvURL, http.NoBody)
	require.NoError(t, err)

	resp, err := (&http.Client{Transport: transport}).Do(req)
	require.NoError(t, err)

	//idioms:allow wallclock: measures real wall-clock elapsed duration
	start := time.Now()

	httpclient.Drain(resp.Body)

	assert.Less(t, time.Since(start), 2*time.Second)
	require.NoError(t, resp.Body.Close())
}

func TestNewHTTPClient_WithoutTimeout(t *testing.T) {
	t.Parallel()

	client := httpclient.NewHTTPClient(0, nil, httpclient.WithoutTimeout())

	assert.Zero(t, client.Timeout)
	require.NotNil(t, client.CheckRedirect)

	first, err := http.NewRequestWithContext(t.Context(), http.MethodGet, "https://a.example/x", http.NoBody)
	require.NoError(t, err)

	other, err := http.NewRequestWithContext(t.Context(), http.MethodGet, "https://b.example/x", http.NoBody)
	require.NoError(t, err)

	require.ErrorIs(t, client.CheckRedirect(other, []*http.Request{first}), httpclient.ErrRedirectRefused)
}

func TestNewTransport(t *testing.T) {
	t.Parallel()

	first, second := httpclient.NewTransport(), httpclient.NewTransport()

	assert.NotSame(t, first, second, "every call has its own transport and pool")

	tests := []struct {
		got  *http.Transport
		name string
	}{
		{name: "first", got: first},
		{name: "second", got: second},
	}

	for _, tt := range tests {
		t.Run(tt.name, func(t *testing.T) {
			t.Parallel()

			assert.NotNil(t, tt.got.Proxy, "the proxy comes from the environment")
			assert.NotNil(t, tt.got.DialContext, "the dial is bound")
			assert.True(t, tt.got.ForceAttemptHTTP2)
			assert.Equal(t, 100, tt.got.MaxIdleConns)
			assert.Equal(t, 90*time.Second, tt.got.IdleConnTimeout)
			assert.Equal(t, 10*time.Second, tt.got.TLSHandshakeTimeout)
			assert.Equal(t, time.Second, tt.got.ExpectContinueTimeout)
		})
	}
}
