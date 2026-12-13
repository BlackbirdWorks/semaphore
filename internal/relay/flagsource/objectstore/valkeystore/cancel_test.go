package valkeystore_test

import (
	"context"
	"errors"
	"testing"
	"time"

	"github.com/stretchr/testify/assert"
	"github.com/stretchr/testify/require"
	"github.com/valkey-io/valkey-go"

	"github.com/blackbirdworks/semaphore/internal/relay/flagsource/objectstore"
	"github.com/blackbirdworks/semaphore/internal/relay/flagsource/objectstore/valkeystore"
	"github.com/blackbirdworks/semaphore/internal/relay/segmentstore/dialtest"
)

// A read that the caller cancels returns at the cancel, not at the request timeout or the timeout of the connection:
// the server never answers, both timeouts are far away, and the read still ends at once. A read that nobody cancels
// ends at the request timeout, as a timeout.
func TestStore_Get_ReturnsAtTheCancel(t *testing.T) {
	t.Parallel()

	const (
		key    = "flags.yaml"
		bound  = 5 * time.Second // far below both timeouts, far above the time a return at the cancel takes
		remote = 30 * time.Second
	)

	tests := []struct {
		want    error
		name    string
		timeout time.Duration
		cancel  bool
		// withDeadline gives the context of the caller a deadline far behind the request timeout (a pass deadline).
		withDeadline bool
		// callerBound gives the context of the caller a deadline far before the request timeout.
		callerBound time.Duration
	}{
		{name: "cancelled", timeout: remote, cancel: true, want: context.Canceled},
		{
			name: "deadline of the caller before the request timeout", timeout: remote,
			callerBound: 50 * time.Millisecond, want: context.DeadlineExceeded,
		},
		{name: "request timeout", timeout: 50 * time.Millisecond, want: context.DeadlineExceeded},
		{
			name: "request timeout before the deadline of the caller", timeout: 50 * time.Millisecond,
			withDeadline: true, want: context.DeadlineExceeded,
		},
		{
			name: "cancelled with a deadline of the caller", timeout: remote, cancel: true,
			withDeadline: true, want: context.Canceled,
		},
	}

	for _, tt := range tests {
		t.Run(tt.name, func(t *testing.T) {
			t.Parallel()

			stub := dialtest.StartStub(t, nil, map[string]string{key: "x"})
			held := make(chan struct{}, 1)

			stub.HoldKey(key, func(ctx context.Context) {
				held <- struct{}{}

				<-ctx.Done()
			})

			store := storeOn(t, stub.Address(),
				func(o *valkey.ClientOption) { o.ConnWriteTimeout = remote },
				func(c *valkeystore.Config) { c.RequestTimeout = tt.timeout },
			)

			ctx, cancel := context.WithCancel(t.Context())
			defer cancel()

			if tt.withDeadline {
				var stop context.CancelFunc

				ctx, stop = context.WithTimeout(ctx, remote)
				defer stop()
			}

			if tt.callerBound > 0 {
				var stop context.CancelFunc

				ctx, stop = context.WithTimeout(ctx, tt.callerBound)
				defer stop()
			}

			done := make(chan error, 1)

			go func() {
				_, err := store.Get(ctx, objectstore.GetRequest{Key: key, Limit: 1 << 10})
				done <- err
			}()

			if tt.cancel {
				select {
				case <-held:
					cancel()
				case err := <-done:
					require.Fail(t, "the read ended before the server held it", "%v", err)
				case <-time.After(bound):
					require.Fail(t, "the server never held the read", "within %s", bound)
				}
			}

			select {
			case err := <-done:
				require.ErrorIs(t, err, tt.want)
				assertTimeoutReason(t, err, tt.want)
			case <-time.After(bound):
				assert.Fail(t, "the read did not return", "within %s", bound)
			}
		})
	}
}

// assertTimeoutReason checks that a deadline is a timeout, whichever of the socket and the context ended first.
func assertTimeoutReason(t *testing.T, err, want error) {
	t.Helper()

	if !errors.Is(want, context.DeadlineExceeded) {
		return
	}

	fetch, isFetch := errors.AsType[*objectstore.FetchError](err)
	require.True(t, isFetch)
	assert.Equal(t, objectstore.ReasonTimeout, fetch.Reason)
}
