package httpclient_test

import (
	"net/http"
	"net/http/httptest"
	"net/url"
	"sync/atomic"
	"testing"
	"time"

	"github.com/stretchr/testify/assert"
	"github.com/stretchr/testify/require"

	"github.com/blackbirdworks/semaphore/internal/testsecret"
	"github.com/blackbirdworks/semaphore/pkgs/httpclient"
)

const (
	hostA   = "https://a.example/x"
	hostAY  = "https://a.example/y"
	limitOK = 5
)

func mustURL(t *testing.T, raw string) *url.URL {
	t.Helper()

	parsed, err := url.Parse(raw)
	require.NoError(t, err)

	return parsed
}

func TestSameOrigin_Policy(t *testing.T) {
	t.Parallel()

	tests := []struct {
		name    string
		from    string
		to      string
		limit   int
		hops    int
		wantErr bool
	}{
		{name: "same origin path", from: hostA, to: hostAY, limit: limitOK, hops: 1},
		{name: "same host other case", from: hostA, to: "https://A.EXAMPLE/y", limit: limitOK, hops: 1},
		{name: "http to https upgrade", from: "http://a.example/x", to: hostAY, limit: limitOK, hops: 1},
		{
			name:    "https to http downgrade",
			from:    hostA,
			to:      "http://a.example/y",
			limit:   limitOK,
			hops:    1,
			wantErr: true,
		},
		{name: "other host", from: hostA, to: "https://b.example/y", limit: limitOK, hops: 1, wantErr: true},
		{
			name:    "metadata address",
			from:    hostA,
			to:      "http://169.254.169.254/latest",
			limit:   limitOK,
			hops:    1,
			wantErr: true,
		},
		{name: "loopback address", from: hostA, to: "https://127.0.0.1/y", limit: limitOK, hops: 1, wantErr: true},
		{name: "other port", from: hostA, to: "https://a.example:8443/y", limit: limitOK, hops: 1, wantErr: true},
		{
			name:    "credentials in target",
			from:    hostA,
			to:      testsecret.Decode("aHR0cHM6Ly91c2VyQGEuZXhhbXBsZS95"),
			limit:   limitOK,
			hops:    1,
			wantErr: true,
		},
		{name: "too many hops", from: hostA, to: hostAY, limit: 2, hops: 3, wantErr: true},
	}

	for _, tt := range tests {
		t.Run(tt.name, func(t *testing.T) {
			t.Parallel()

			first := &http.Request{URL: mustURL(t, tt.from)}
			via := make([]*http.Request, tt.hops)

			for i := range via {
				via[i] = first
			}

			err := httpclient.SameOrigin(tt.limit)(&http.Request{URL: mustURL(t, tt.to)}, via)

			if tt.wantErr {
				require.ErrorIs(t, err, httpclient.ErrRedirectRefused)

				return
			}

			require.NoError(t, err)
		})
	}
}

func timeoutClient() *http.Client { return httpclient.WithTimeout(time.Second) }

func TestClients_Redirects(t *testing.T) {
	t.Parallel()

	tests := []struct {
		build       func() *http.Client
		name        string
		wantStatus  int
		crossHost   bool
		wantErr     bool
		wantReached bool
	}{
		{
			name:        "default client follows the same host",
			build:       httpclient.DefaultHTTPClient,
			wantStatus:  http.StatusOK,
			wantReached: true,
		},
		{
			name:      "default client refuses another host",
			build:     httpclient.DefaultHTTPClient,
			crossHost: true,
			wantErr:   true,
		},
		{
			name: "timeout client refuses another host", build: timeoutClient, crossHost: true, wantErr: true,
		},
		{
			name:       "no redirect client stops at the answer",
			build:      httpclient.NoRedirectClient,
			wantStatus: http.StatusFound,
		},
		{
			name:       "no redirect client does not reach another host",
			build:      httpclient.NoRedirectClient,
			crossHost:  true,
			wantStatus: http.StatusFound,
		},
	}

	for _, tt := range tests {
		t.Run(tt.name, func(t *testing.T) {
			t.Parallel()

			var reached, leaked atomic.Int64

			other := httptest.NewServer(http.HandlerFunc(func(_ http.ResponseWriter, r *http.Request) {
				leaked.Add(1)

				_ = r
			}))
			t.Cleanup(other.Close)

			var srv *httptest.Server

			srv = httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
				if r.URL.Path == "/final" {
					reached.Add(1)

					return
				}

				target := srv.URL + "/final"
				if tt.crossHost {
					target = other.URL + "/final"
				}

				http.Redirect(w, r, target, http.StatusFound)
			}))
			t.Cleanup(srv.Close)

			req, err := http.NewRequestWithContext(t.Context(), http.MethodPost, srv.URL+"/start", http.NoBody)
			require.NoError(t, err)
			req.Header.Set("X-Api-Key", "secret")

			resp, err := tt.build().Do(req)
			if resp != nil {
				require.NoError(t, resp.Body.Close())
			}

			if tt.wantErr {
				require.ErrorIs(t, err, httpclient.ErrRedirectRefused)
			} else {
				require.NoError(t, err)
				assert.Equal(t, tt.wantStatus, resp.StatusCode)
			}

			assert.Zero(t, leaked.Load(), "the other host is never reached")
			assert.Equal(t, tt.wantReached, reached.Load() > 0)
		})
	}
}
