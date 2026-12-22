package httpclient_test

import (
	"net"
	"net/http"
	"net/url"
	"sync"
	"sync/atomic"
	"testing"
	"time"

	"github.com/stretchr/testify/assert"
	"github.com/stretchr/testify/require"

	"github.com/blackbirdworks/semaphore/internal/testsecret"
	"github.com/blackbirdworks/semaphore/pkgs/httpclient"
	"github.com/blackbirdworks/semaphore/testhelpers/httpsink"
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

			// httpsink.Serve, not httptest.NewServer: the Close of that one drops the idle connections of the
			// default transport, which the clients of the other parallel rows use too.
			otherURL := httpsink.Serve(t, http.HandlerFunc(func(http.ResponseWriter, *http.Request) {
				leaked.Add(1)
			}))

			var srvURL string

			srvURL = httpsink.Serve(t, http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
				if r.URL.Path == "/final" {
					reached.Add(1)

					return
				}

				target := srvURL + "/final"
				if tt.crossHost {
					target = otherURL + "/final"
				}

				http.Redirect(w, r, target, http.StatusFound)
			}))

			req, err := http.NewRequestWithContext(t.Context(), http.MethodPost, srvURL+"/start", http.NoBody)
			require.NoError(t, err)
			req.Header.Set("X-Api-Key", "secret")

			resp, err := tt.build().Do(req)
			if resp != nil {
				//nolint:errcheck // best-effort cleanup in test teardown
				_ = resp.Body.Close()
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

// A client over the default transport is not broken by the servers of other tests that start and stop: the endpoint
// of httpsink.Serve does not close the idle connections of the transport that the clients share. A POST is not
// retried by net/http, so a close that lands while the request is written is an error of the call.
func TestClients_SharedTransportSurvivesServerChurn(t *testing.T) {
	t.Parallel()

	const posts = 150

	stop := make(chan struct{})
	churned := make(chan struct{})

	go func() {
		defer close(churned)

		for {
			select {
			case <-stop:
				return
			default:
				startAndStop(t)
			}
		}
	}()

	sinkURL := httpsink.Serve(t, http.HandlerFunc(func(http.ResponseWriter, *http.Request) {}))
	client := httpclient.NoRedirectClient()

	var (
		failed  atomic.Int64
		posters sync.WaitGroup
	)

	for range 8 {
		posters.Go(func() {
			for range posts {
				req, err := http.NewRequestWithContext(t.Context(), http.MethodPost, sinkURL, http.NoBody)
				if err != nil {
					failed.Add(1)

					return
				}

				resp, err := client.Do(req)
				if err != nil {
					failed.Add(1)

					continue
				}

				httpclient.Drain(resp.Body)
				//nolint:errcheck // best-effort cleanup in test teardown
				_ = resp.Body.Close()
			}
		})
	}

	posters.Wait()
	close(stop)
	<-churned

	assert.Zero(t, failed.Load(), "a POST failed while other servers stopped")
}

// startAndStop starts an endpoint and stops it at once, the way a test does at its end. It stops it with the Shutdown
// of its own server, which leaves the idle connections of the default transport alone; the Close of an httptest server
// drops them, and a POST of another test that runs at that moment fails with "CloseIdleConnections called".
func startAndStop(t *testing.T) {
	t.Helper()

	var lc net.ListenConfig

	listener, err := lc.Listen(t.Context(), "tcp", "127.0.0.1:0")
	if err != nil {
		return
	}

	server := &http.Server{
		ReadHeaderTimeout: time.Minute,
		Handler:           http.HandlerFunc(func(http.ResponseWriter, *http.Request) {}),
	}

	//nolint:errcheck // listener close stops Serve during teardown
	go func() { _ = server.Serve(listener) }()

	//nolint:errcheck // best-effort cleanup in test teardown
	_ = server.Shutdown(t.Context())
}
