package httpstore_test

import (
	"net/http"
	"testing"
	"time"

	"github.com/stretchr/testify/assert"
	"github.com/stretchr/testify/require"

	"github.com/blackbirdworks/semaphore/internal/relay/flagsource/objectstore"
	"github.com/blackbirdworks/semaphore/internal/relay/flagsource/objectstore/httpstore"
)

const (
	headerRemaining  = "X-Ratelimit-Remaining"
	headerReset      = "X-Ratelimit-Reset"
	headerRetryAfter = "Retry-After"
	valueSoon        = "soon"
	mimeJSON         = "application/json"
)

// Accept and Query are sent with every request, and the key stays below the base path.
func TestHTTPStore_Get_AcceptAndQuery(t *testing.T) {
	t.Parallel()

	tests := []struct {
		name       string
		accept     string
		query      string
		wantAccept string
		wantURI    string
	}{
		{name: "the defaults", wantAccept: "*/*", wantURI: "/base/a%20b.yaml"},
		{
			name: "both set", accept: "application/vnd.test.raw", query: "ref=main&x=1",
			wantAccept: "application/vnd.test.raw", wantURI: "/base/a%20b.yaml?ref=main&x=1",
		},
	}

	for _, tt := range tests {
		t.Run(tt.name, func(t *testing.T) {
			t.Parallel()

			srv, log := startHTTP(t, serveBody(helloBody))
			store := storeOn(t, srv.URL+"/base", func(cfg *httpstore.Config) {
				cfg.Accept, cfg.Query = tt.accept, tt.query
			})

			_, err := getHTTP(t.Context(), store, "a b.yaml", "")
			require.NoError(t, err)

			seen := log.all()
			require.Len(t, seen, 1)
			assert.Equal(t, tt.wantAccept, seen[0].header.Get("Accept"))
			assert.Equal(t, tt.wantURI, seen[0].uri)
		})
	}
}

// With RateLimitHeaders a 403 or 429 that says the limit is used up is a throttling answer that names the reset time;
// without it, or for a 403 that says nothing of a limit, nothing changes.
func TestHTTPStore_Get_RateLimitHeaders(t *testing.T) {
	t.Parallel()

	tests := []struct {
		headers    map[string]string
		name       string
		wantText   string
		status     int
		wantRetry  time.Duration
		flag       bool
		wantDenied bool
	}{
		{
			name: "no request left", status: http.StatusForbidden, flag: true,
			headers:  map[string]string{headerRemaining: "0", headerReset: "1900000000"},
			wantText: "403, resets at 2030-03-17T17:46:40Z",
		},
		{
			name: "a wait is asked", status: http.StatusForbidden, flag: true,
			headers: map[string]string{headerRetryAfter: "9"}, wantText: "403", wantRetry: 9 * time.Second,
		},
		{
			name: "a 429 with a reset that is no time", status: http.StatusTooManyRequests, flag: true,
			headers: map[string]string{headerReset: valueSoon}, wantText: "429",
		},
		{
			name: "a refusal that says nothing of a limit", status: http.StatusForbidden, flag: true,
			headers: map[string]string{headerRemaining: "4999"}, wantDenied: true,
		},
		{
			name: "the headers are not read without the setting", status: http.StatusForbidden,
			headers: map[string]string{headerRemaining: "0"}, wantDenied: true,
		},
	}

	for _, tt := range tests {
		t.Run(tt.name, func(t *testing.T) {
			t.Parallel()

			srv, _ := startHTTP(t, http.HandlerFunc(func(w http.ResponseWriter, _ *http.Request) {
				for name, value := range tt.headers {
					w.Header().Set(name, value)
				}

				http.Error(w, "limit", tt.status)
			}))
			store := storeOn(t, srv.URL, func(cfg *httpstore.Config) { cfg.RateLimitHeaders = tt.flag })

			_, err := getHTTP(t.Context(), store, "a.yaml", "")

			var fetch *objectstore.FetchError

			require.ErrorAs(t, err, &fetch)

			if tt.wantDenied {
				require.ErrorIs(t, err, httpstore.ErrHTTPAuth)
				assert.Equal(t, objectstore.ReasonDenied, fetch.Reason)
				assert.False(t, fetch.Throttled)

				return
			}

			require.ErrorIs(t, err, httpstore.ErrHTTPRateLimited)
			assert.True(t, fetch.Throttled)
			assert.True(t, fetch.Retryable)
			assert.Equal(t, tt.wantRetry, fetch.RetryAfter)
			assert.Contains(t, err.Error(), tt.wantText)
		})
	}
}
