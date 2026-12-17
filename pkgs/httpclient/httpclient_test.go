package httpclient_test

import (
	"net/http"
	"strings"
	"testing"
	"time"

	"github.com/stretchr/testify/assert"
	"github.com/stretchr/testify/require"

	"github.com/blackbirdworks/semaphore/pkgs/httpclient"
)

func TestNewHTTPClient(t *testing.T) {
	t.Parallel()

	defaultTransport, ok := http.DefaultTransport.(*http.Transport)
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

type countingTransport struct{ closed *int }

func (countingTransport) RoundTrip(*http.Request) (*http.Response, error) {
	return nil, http.ErrNotSupported
}
func (c countingTransport) CloseIdleConnections() { *c.closed++ }

type plainTransport struct{}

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

// closeCounter counts the closes of a body.
type closeCounter struct {
	*strings.Reader

	closed int
}

func (b *closeCounter) Close() error {
	b.closed++

	return nil
}

func TestDrainAndClose(t *testing.T) {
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

			body := &closeCounter{Reader: strings.NewReader(strings.Repeat("x", tcase.size))}

			httpclient.DrainAndClose(body)

			assert.Equal(t, tcase.wantRead, tcase.size-body.Len())
			assert.Equal(t, 1, body.closed)
		})
	}

	assert.NotPanics(t, func() { httpclient.DrainAndClose(nil) })
}
