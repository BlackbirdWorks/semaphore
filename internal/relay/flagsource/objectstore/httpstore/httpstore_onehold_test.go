package httpstore_test

import (
	"fmt"
	"net/http"
	"net/http/httptest"
	"strconv"
	"strings"
	"sync/atomic"
	"testing"
	"time"

	"github.com/stretchr/testify/assert"
	"github.com/stretchr/testify/require"

	"github.com/blackbirdworks/semaphore/internal/relay/flagsource/objectstore"
	"github.com/blackbirdworks/semaphore/internal/relay/flagsource/objectstore/httpstore"
)

// One answer makes one hold: on a clock that advances with every read, the first error and every held one keep the
// cause and the date of that hold.
func TestHTTPStore_Get_OneAnswerOneHold(t *testing.T) {
	t.Parallel()

	const (
		step      = time.Second
		extraLeft = "X-Ratelimit-Nearlimit"
	)

	base := time.Date(2030, time.January, 2, 3, 0, 0, 0, time.UTC)
	reset := strconv.FormatInt(base.Add(time.Hour).Unix(), 10)

	tests := []struct {
		headers   map[string]string
		wantCause error
		name      string
		extra     []string
		status    int
		limits    bool
		wantFirst bool // the first answer is a rate limit one, and names the hold
	}{
		{
			name:   "rate limit 429 with a wait",
			limits: true,
			status: http.StatusTooManyRequests,
			headers: map[string]string{
				headerRetryAfter: "1200",
			},
			wantCause: httpstore.ErrHTTPRateLimited,
			wantFirst: true,
		},
		{
			name:   "rate limit 403 with a wait",
			limits: true,
			status: http.StatusForbidden,
			headers: map[string]string{
				headerRetryAfter: "1200",
			},
			wantCause: httpstore.ErrHTTPRateLimited,
			wantFirst: true,
		},
		{
			name: "429 with a reset time and extra headers", limits: true, extra: []string{extraLeft},
			status:    http.StatusTooManyRequests,
			headers:   map[string]string{headerReset: reset},
			wantCause: httpstore.ErrHTTPRateLimited, wantFirst: true,
		},
		{
			name: "503 with a wait and none left by an extra header", limits: true, extra: []string{extraLeft},
			status:    http.StatusServiceUnavailable,
			headers:   map[string]string{extraLeft: "0", headerReset: reset, headerRetryAfter: "7200"},
			wantCause: httpstore.ErrHTTPRateLimited,
		},
		{
			name: "503 with a wait", limits: true, status: http.StatusServiceUnavailable,
			headers: map[string]string{headerRetryAfter: "1200"}, wantCause: httpstore.ErrHTTPThrottled,
		},
	}
	for _, tt := range tests {
		t.Run(tt.name, func(t *testing.T) {
			t.Parallel()

			srv := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, _ *http.Request) {
				for name, value := range tt.headers {
					w.Header().Set(name, value)
				}

				w.WriteHeader(tt.status)
			}))
			t.Cleanup(srv.Close)

			var reads atomic.Int64

			cfg := &httpstore.Config{
				BaseURL: srv.URL,
				Now:     func() time.Time { return base.Add(time.Duration(reads.Add(1)) * step) },
			}
			if tt.limits {
				cfg.RateLimitHeaders, cfg.RateLimitPrefix, cfg.RemainingHeaders = true, "X-Ratelimit-", tt.extra
			}

			store, err := httpstore.New(cfg)
			require.NoError(t, err)
			t.Cleanup(store.CloseIdleConnections)

			read := func() (*objectstore.FetchError, error) {
				_, getErr := store.Get(t.Context(), objectstore.GetRequest{Key: "a", Limit: 1})

				var fetch *objectstore.FetchError

				require.ErrorAs(t, getErr, &fetch)

				return fetch, fmt.Errorf("read: %w", getErr)
			}

			sent, first := read()
			require.False(t, sent.Held)

			held, second := read()
			again, third := read()

			require.True(t, held.Held)
			require.True(t, again.Held)
			require.ErrorIs(t, second, tt.wantCause)
			require.ErrorIs(t, third, tt.wantCause)
			assert.Equal(t, second.Error(), third.Error())

			// the date of the hold, which the first error of a rate limit answer names too
			_, date, found := strings.Cut(second.Error(), "no request before ")
			require.True(t, found, second.Error())

			if tt.wantFirst {
				require.ErrorIs(t, first, httpstore.ErrHTTPRateLimited)
				assert.ErrorContains(t, first, "no request before "+date)
			}
		})
	}
}
