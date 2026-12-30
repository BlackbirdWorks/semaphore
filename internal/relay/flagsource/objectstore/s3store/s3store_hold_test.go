package s3store_test

import (
	"context"
	"errors"
	"fmt"
	"net/http"
	"net/http/httptest"
	"sync/atomic"
	"testing"
	"time"

	"github.com/stretchr/testify/assert"
	"github.com/stretchr/testify/require"

	"github.com/blackbirdworks/semaphore/internal/connection"
	"github.com/blackbirdworks/semaphore/internal/relay/flagsource/objectstore"
	"github.com/blackbirdworks/semaphore/internal/relay/flagsource/objectstore/s3store"
	"github.com/blackbirdworks/semaphore/modules/core/clock"
)

const (
	opGet   = "get"
	opCheck = "check"
)

// wrapped is the error of an operation of the store, nil when it has none.
func wrapped(err error) error {
	if err == nil {
		return nil
	}

	return fmt.Errorf("operation: %w", err)
}

// Every request of a store is held, on the clock of the option, for the wait that any of its requests was asked for;
// another connection to the same host is not.
func TestWithClock(t *testing.T) {
	t.Parallel()

	const (
		asked  = 20 * time.Minute
		passed = 5 * time.Minute
	)

	operations := map[string]func(context.Context, *s3store.Store) error{
		opGet: func(ctx context.Context, s *s3store.Store) error {
			_, err := s.Get(ctx, objectstore.GetRequest{Key: "k", Limit: 1})

			return wrapped(err)
		},
		opList: func(ctx context.Context, s *s3store.Store) error {
			_, err := s.List(ctx, objectstore.ListRequest{Limit: 1})

			return wrapped(err)
		},
		opHead: func(ctx context.Context, s *s3store.Store) error {
			_, err := s.Head(ctx, "k")

			return wrapped(err)
		},
		opCheck: func(ctx context.Context, s *s3store.Store) error { return wrapped(s.Check(ctx)) },
	}

	tests := []struct {
		name       string
		asking     string
		retryAfter string
		wantSent   []int64
		status     int
		wantHeld   bool
	}{
		{
			name: "asked of a get", asking: opGet, status: http.StatusTooManyRequests, retryAfter: "1200",
			wantHeld: true, wantSent: []int64{1, 1, 1, 1, 1, 2, 3},
		},
		{
			name: "asked of a list", asking: opList, status: http.StatusServiceUnavailable, retryAfter: "1200",
			wantHeld: true, wantSent: []int64{1, 1, 1, 1, 1, 2, 3},
		},
		{
			name: "asked of a head", asking: opHead, status: http.StatusTooManyRequests, retryAfter: "1200",
			wantHeld: true, wantSent: []int64{1, 1, 1, 1, 1, 2, 3},
		},
		{
			name: "asked of a check", asking: opCheck, status: http.StatusTooManyRequests, retryAfter: "1200",
			wantHeld: true, wantSent: []int64{1, 1, 1, 1, 1, 2, 3},
		},
		{
			name: "no wait asked", asking: opGet, status: http.StatusTooManyRequests,
			wantSent: []int64{1, 2, 3, 4, 5, 6, 7},
		},
	}
	for _, tt := range tests {
		t.Run(tt.name, func(t *testing.T) {
			t.Parallel()

			var sent, elapsed atomic.Int64

			srv := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, _ *http.Request) {
				sent.Add(1)

				if tt.retryAfter != "" {
					w.Header().Set(headerRetryAfter, tt.retryAfter)
				}

				w.WriteHeader(tt.status)
			}))
			t.Cleanup(srv.Close)

			spec := s3Spec()
			spec.Endpoint, spec.PathStyle = srv.URL, true
			spec.Retry = connection.Retry{MaxAttempts: 1, MaxBackoff: time.Millisecond}
			conns := connection.New()
			require.NoError(t, conns.Set("one", spec))
			require.NoError(t, conns.Set("two", spec))

			start := clock.Now()
			now := func() time.Time { return start.Add(time.Duration(elapsed.Load())) }
			store := s3store.New(conns, "one", s3Bucket, s3store.WithClock(now))
			other := s3store.New(conns, "two", s3Bucket, s3store.WithClock(now))
			counts := make([]int64, 0, len(tt.wantSent))
			run := func(s *s3store.Store, operation string) error {
				err := operations[operation](t.Context(), s)

				counts = append(counts, sent.Load())

				return err
			}

			require.Error(t, run(store, tt.asking))
			elapsed.Store(int64(passed))

			for _, operation := range []string{opGet, opList, opHead, opCheck} {
				err := run(store, operation)

				// the error of a check keeps no cause (see connectcheck): for it the request count is the proof
				wantHeld := tt.wantHeld && operation != opCheck
				assert.Equal(t, wantHeld, errors.Is(err, s3store.ErrS3Held), "%s: %v", operation, err)

				fetch, ok := errors.AsType[*objectstore.FetchError](err)
				if wantHeld {
					require.True(t, ok, "%s: %v", operation, err)
					assert.Equal(t, &objectstore.FetchError{
						Err: fetch.Err, Reason: objectstore.ReasonError,
						Retryable: true, Throttled: true, Held: true, RetryAfter: asked - passed,
					}, fetch, operation)
					require.ErrorContains(t, err, start.Add(asked).UTC().Format(time.RFC3339), operation)
				}
			}

			require.Error(t, run(other, opGet))
			elapsed.Store(int64(asked))
			require.Error(t, run(store, opGet))
			assert.Equal(t, tt.wantSent, counts)
		})
	}
}
