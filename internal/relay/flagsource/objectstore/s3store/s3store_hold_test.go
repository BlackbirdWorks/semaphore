package s3store_test

import (
	"context"
	"errors"
	"fmt"
	"io"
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
	"github.com/blackbirdworks/semaphore/pkgs/connectcheck"
)

const (
	opGet   = "get"
	opCheck = "check"
	// dated stands for a Retry-After given as the HTTP date at which the wait ends.
	dated = "date"
)

// wrapped is the error of an operation of the store, nil when it has none.
func wrapped(err error) error {
	if err == nil {
		return nil
	}

	return fmt.Errorf("operation: %w", err)
}

// assertOperation checks what an operation of the store answered during a hold that ends at end, left of it.
func assertOperation(
	t *testing.T, operation string, err error, held bool, end time.Time, left time.Duration,
) {
	t.Helper()

	until := end.UTC().Format(time.RFC3339)

	// a held check says that it waits, and until when; its error keeps no cause (see connectcheck)
	if held && operation == opCheck {
		require.Error(t, err, "a held check must not pass")
		assert.Equal(t, connectcheck.ClassWaiting, connectcheck.ClassOf(err))
		assert.Contains(t, connectcheck.Detail(err), "waiting: no request before "+until)
	}

	wantHeld := held && operation != opCheck
	assert.Equal(t, wantHeld, errors.Is(err, s3store.ErrS3Held), "%s: %v", operation, err)

	if !wantHeld {
		return
	}

	fetch, ok := errors.AsType[*objectstore.FetchError](err)
	require.True(t, ok, "%s: %v", operation, err)
	assert.Equal(t, &objectstore.FetchError{
		Err: fetch.Err, Reason: objectstore.ReasonError,
		Retryable: true, Throttled: true, Held: true, RetryAfter: left,
	}, fetch, operation)
	require.ErrorContains(t, err, until, operation)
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
		code       string // the error code of the answer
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
			name: "a throttle code of a 400", asking: opGet, status: http.StatusBadRequest,
			code:       "RequestLimitExceeded",
			retryAfter: "1200", wantHeld: true, wantSent: []int64{1, 1, 1, 1, 1, 2, 3},
		},
		{
			name: "an HTTP date", asking: opGet, status: http.StatusServiceUnavailable, retryAfter: dated,
			wantHeld: true, wantSent: []int64{1, 1, 1, 1, 1, 2, 3},
		},
		{
			name: "408 asks no hold", asking: opGet, status: http.StatusRequestTimeout, retryAfter: "1200",
			wantSent: []int64{1, 2, 3, 4, 5, 6, 7},
		},
		{
			name: "500 asks no hold", asking: opGet, status: http.StatusInternalServerError, retryAfter: "1200",
			wantSent: []int64{1, 2, 3, 4, 5, 6, 7},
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

			start := clock.Now().Add(24 * time.Hour) // far from the clock of the module
			retryAfter := tt.retryAfter

			if retryAfter == dated {
				retryAfter = start.Add(asked).UTC().Format(http.TimeFormat)
			}

			srv := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, _ *http.Request) {
				sent.Add(1)

				if retryAfter != "" {
					w.Header().Set(headerRetryAfter, retryAfter)
				}

				w.WriteHeader(tt.status)

				if tt.code != "" {
					_, err := io.WriteString(w, "<Error><Code>"+tt.code+"</Code></Error>")
					assert.NoError(t, err)
				}
			}))
			t.Cleanup(srv.Close)

			spec := s3Spec()
			spec.Endpoint, spec.PathStyle = srv.URL, true
			spec.Retry = connection.Retry{MaxAttempts: 1, MaxBackoff: time.Millisecond}
			conns := connection.New()
			require.NoError(t, conns.Set("one", spec))
			require.NoError(t, conns.Set("two", spec))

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

				assertOperation(t, operation, err, tt.wantHeld, start.Add(asked), asked-passed)
			}

			require.Error(t, run(other, opGet))
			elapsed.Store(int64(asked))
			require.Error(t, run(store, opGet))
			assert.Equal(t, tt.wantSent, counts)
		})
	}
}

// A call whose context ended gets that, not the hold.
func TestStore_Get_HeldWithAnEndedContext(t *testing.T) {
	t.Parallel()

	tests := []struct {
		wantError error
		name      string
		ended     bool
	}{
		{name: "ended", ended: true, wantError: context.Canceled},
		{name: "live", wantError: s3store.ErrS3Held},
	}
	for _, tt := range tests {
		t.Run(tt.name, func(t *testing.T) {
			t.Parallel()

			srv := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, _ *http.Request) {
				w.Header().Set(headerRetryAfter, "1200")
				w.WriteHeader(http.StatusTooManyRequests)
			}))
			t.Cleanup(srv.Close)

			spec := s3Spec()
			spec.Endpoint, spec.PathStyle = srv.URL, true
			spec.Retry = connection.Retry{MaxAttempts: 1, MaxBackoff: time.Millisecond}
			conns := connection.New()
			require.NoError(t, conns.Set("one", spec))

			store := s3store.New(conns, "one", s3Bucket, s3store.WithClock(clock.Now))
			_, err := store.Get(t.Context(), objectstore.GetRequest{Key: "k", Limit: 1})
			require.Error(t, err)

			ctx, cancel := context.WithCancel(t.Context())
			defer cancel()

			if tt.ended {
				cancel()
			}

			_, err = store.Get(ctx, objectstore.GetRequest{Key: "k", Limit: 1})
			require.ErrorIs(t, err, tt.wantError)
		})
	}
}
