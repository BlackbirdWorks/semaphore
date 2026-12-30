package httpstore_test

import (
	"fmt"
	"net/http"
	"net/http/httptest"
	"sync/atomic"
	"testing"
	"time"

	"github.com/stretchr/testify/assert"
	"github.com/stretchr/testify/require"

	"github.com/blackbirdworks/semaphore/internal/relay/flagsource/objectstore"
	"github.com/blackbirdworks/semaphore/internal/relay/flagsource/objectstore/httpstore"
	"github.com/blackbirdworks/semaphore/modules/core/clock"
)

// heldStoreAt is a store of the server whose clock is now.
func heldStoreAt(t *testing.T, url string, now func() time.Time) *httpstore.Store {
	t.Helper()

	store, err := httpstore.New(&httpstore.Config{BaseURL: url, Now: now})
	require.NoError(t, err)
	t.Cleanup(store.CloseIdleConnections)

	return store
}

// An answer that asks for a wait holds every key of its store, and no other store of the same host.
func TestHTTPStore_Get_AskedWait(t *testing.T) {
	t.Parallel()

	const (
		asked  = 20 * time.Minute
		passed = 5 * time.Minute
	)

	tests := []struct {
		name       string
		retryAfter string
		wantSent   []int64
		status     int
		wantLeft   time.Duration
		wantHeld   bool
	}{
		{
			name: "429", status: http.StatusTooManyRequests, retryAfter: "1200",
			wantHeld: true, wantLeft: asked - passed, wantSent: []int64{1, 1, 2, 3},
		},
		{
			name: "503", status: http.StatusServiceUnavailable, retryAfter: "1200",
			wantHeld: true, wantLeft: asked - passed, wantSent: []int64{1, 1, 2, 3},
		},
		{
			name: "408 asks no hold", status: http.StatusRequestTimeout, retryAfter: "1200",
			wantSent: []int64{1, 2, 3, 4},
		},
		{
			name: "500 asks no hold", status: http.StatusInternalServerError, retryAfter: "1200",
			wantSent: []int64{1, 2, 3, 4},
		},
		{
			name: "502 asks no hold", status: http.StatusBadGateway, retryAfter: "1200",
			wantSent: []int64{1, 2, 3, 4},
		},
		{
			name: "504 asks no hold", status: http.StatusGatewayTimeout, retryAfter: "1200",
			wantSent: []int64{1, 2, 3, 4},
		},
		{name: "429 that asks no wait", status: http.StatusTooManyRequests, wantSent: []int64{1, 2, 3, 4}},
		{
			name: "403 with a wait is a refusal", status: http.StatusForbidden, retryAfter: "1200",
			wantSent: []int64{1, 2, 3, 4},
		},
	}
	for _, tt := range tests {
		t.Run(tt.name, func(t *testing.T) {
			t.Parallel()

			var sent, elapsed atomic.Int64

			srv := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, _ *http.Request) {
				sent.Add(1)

				if tt.retryAfter != "" {
					w.Header().Set("Retry-After", tt.retryAfter)
				}

				w.WriteHeader(tt.status)
			}))
			t.Cleanup(srv.Close)

			start := clock.Now()
			now := func() time.Time { return start.Add(time.Duration(elapsed.Load())) }
			store, other := heldStoreAt(t, srv.URL, now), heldStoreAt(t, srv.URL, now)
			counts := make([]int64, 0, len(tt.wantSent))
			read := func(s *httpstore.Store, key string) error {
				_, err := s.Get(t.Context(), objectstore.GetRequest{Key: key, Limit: 1})

				counts = append(counts, sent.Load())

				if err != nil {
					return fmt.Errorf("read: %w", err)
				}

				return nil
			}

			require.Error(t, read(store, "a"))
			elapsed.Store(int64(passed))

			err := read(store, "b")

			var fetch *objectstore.FetchError

			require.ErrorAs(t, err, &fetch)
			assert.Equal(t, tt.wantHeld, fetch.Held)

			if tt.wantHeld {
				require.ErrorIs(t, err, httpstore.ErrHTTPThrottled)
				require.NotErrorIs(t, err, httpstore.ErrHTTPRateLimited)
				assert.Equal(t, &objectstore.FetchError{
					Err: fetch.Err, Reason: objectstore.ReasonError,
					Retryable: true, Throttled: true, Held: true, RetryAfter: tt.wantLeft,
				}, fetch)
				require.ErrorContains(t, err, start.Add(asked).UTC().Format(time.RFC3339))
			}

			require.Error(t, read(other, "a"))
			elapsed.Store(int64(asked))
			require.Error(t, read(store, "b"))
			assert.Equal(t, tt.wantSent, counts)
		})
	}
}

// Of two answers that cross, the later end holds, whichever arrives last.
func TestHTTPStore_Get_AskedWaitsThatCross(t *testing.T) {
	t.Parallel()

	const longest = 20 * time.Minute

	tests := []struct {
		name          string
		first, second string
		wantLeft      time.Duration
		wantSent      int64
	}{
		{name: "a later end extends", first: "60", second: "1200", wantLeft: longest, wantSent: 2},
		{name: "an earlier end does not shorten", first: "1200", second: "60", wantLeft: longest, wantSent: 2},
	}
	for _, tt := range tests {
		t.Run(tt.name, func(t *testing.T) {
			t.Parallel()

			var sent atomic.Int64

			arrived := make(chan struct{}, 2)
			gates := map[string]chan string{"/a": make(chan string), "/b": make(chan string)}
			srv := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
				sent.Add(1)

				arrived <- struct{}{}

				select {
				case wait := <-gates[r.URL.Path]:
					w.Header().Set("Retry-After", wait)
				case <-r.Context().Done():
				}

				w.WriteHeader(http.StatusTooManyRequests)
			}))
			t.Cleanup(srv.Close)

			store := heldStoreAt(t, srv.URL, clock.Now)
			done := map[string]chan error{"/a": make(chan error, 1), "/b": make(chan error, 1)}

			for _, key := range []string{"a", "b"} {
				go func() {
					_, err := store.Get(t.Context(), objectstore.GetRequest{Key: key, Limit: 1})
					done["/"+key] <- err
				}()
			}

			<-arrived
			<-arrived

			gates["/a"] <- tt.first

			require.Error(t, <-done["/a"])

			gates["/b"] <- tt.second

			require.Error(t, <-done["/b"])

			_, err := store.Get(t.Context(), objectstore.GetRequest{Key: "c", Limit: 1})

			var fetch *objectstore.FetchError

			require.ErrorAs(t, err, &fetch)
			assert.Equal(t, tt.wantLeft, fetch.RetryAfter)
			assert.Equal(t, tt.wantSent, sent.Load())
		})
	}
}
