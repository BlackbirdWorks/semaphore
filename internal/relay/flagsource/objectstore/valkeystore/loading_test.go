package valkeystore_test

import (
	"context"
	"strings"
	"sync/atomic"
	"testing"
	"time"

	"github.com/stretchr/testify/assert"
	"github.com/stretchr/testify/require"
	"github.com/valkey-io/valkey-go"

	"github.com/blackbirdworks/semaphore/internal/relay/flagsource/objectstore"
	"github.com/blackbirdworks/semaphore/internal/relay/flagsource/objectstore/valkeystore"
	"github.com/blackbirdworks/semaphore/internal/relay/segmentstore/dialtest"
)

// retryUpTo is a client that retries a command (so a LOADING reply too) the given number of times, as the connection
// of the relay does within its bound (valkeydial.ClientOption; its own tests cover the bound), then returns the reply.
func retryUpTo(retries int, onRetry func()) func(*valkey.ClientOption) {
	return func(opt *valkey.ClientOption) {
		opt.DisableRetry = false
		opt.RetryDelay = func(attempts int, _ valkey.Completed, _ error) time.Duration {
			if onRetry != nil {
				onRetry()
			}

			if attempts > retries {
				return -1
			}

			return 0
		}
	}
}

func strlens(stub *dialtest.Stub) int {
	var count int

	for _, args := range stub.Commands() {
		if strings.EqualFold(args[0], cmdStrlen) {
			count++
		}
	}

	return count
}

// A server that is still loading is told apart from a slow one: the read is retried within the bound of the client
// and ends as the server's own answer (the reason "loading", never "timeout"), and a cancelled read stops at once.
func TestValkeyStore_Get_ServerStillLoading(t *testing.T) {
	t.Parallel()

	tests := []struct {
		name        string
		loadingFor  int
		retries     int
		cancelAfter int
		wantLoading bool
		wantEnded   bool
		wantReads   int
		// maxReads bounds the reads of a row that ends by a cancel. The store reads under a context derived with
		// ctxwait.WithTimeoutUnbound, which ends a moment AFTER the cancel of its parent returns (an AfterFunc runs on
		// its own goroutine), so a loaded machine lets the client send a few reads more before it sees the end. The
		// bound tells a cancel that is honoured from one that is ignored (all the retries are read), not an exact count.
		maxReads int
	}{
		{name: "loading, then the value after a retry", loadingFor: 1, retries: 3, wantReads: 2},
		{name: "loading for ever: the answer of the server within the bound", loadingFor: -1, retries: 3,
			wantLoading: true, wantReads: 4},
		{name: "cancelled while retrying: stops at once", loadingFor: -1, retries: 1000, cancelAfter: 2,
			wantEnded: true, maxReads: 100},
	}

	for _, tt := range tests {
		t.Run(tt.name, func(t *testing.T) {
			t.Parallel()

			stub := dialtest.StartStub(t, nil, nil)
			stub.Put(keyFlagsA, "a: 1\n")

			if tt.loadingFor < 0 {
				stub.FailCommand(cmdStrlen, replyLoading)
			} else {
				stub.FailCommandTimes(cmdStrlen, replyLoading, tt.loadingFor)
			}

			ctx, cancel := context.WithCancel(t.Context())
			defer cancel()

			var retries atomic.Int32

			mod := retryUpTo(tt.retries, func() {
				if tt.cancelAfter > 0 && int(retries.Add(1)) >= tt.cancelAfter {
					cancel()
				}
			})

			store := storeOn(t, stub.Address(), mod, nil)

			got, err := read(ctx, store, keyFlagsA, "")

			switch {
			case tt.wantLoading:
				fetch, ok := errorAs(err)
				require.True(t, ok)
				require.ErrorIs(t, fetch, valkeystore.ErrLoading)
				assert.Equal(t, objectstore.ReasonLoading, fetch.Reason, "never a timeout")
				assert.True(t, fetch.Retryable)
				assert.NotContains(t, err.Error(), stub.Address())
			case tt.wantEnded:
				require.ErrorIs(t, err, context.Canceled)
			default:
				require.NoError(t, err)
				assert.Equal(t, "a: 1\n", string(got.Bytes))
			}

			if tt.maxReads > 0 {
				assert.Positive(t, strlens(stub), "a read was sent")
				assert.LessOrEqual(t, strlens(stub), tt.maxReads, "far fewer reads than the retries allowed")

				return
			}

			assert.Equal(t, tt.wantReads, strlens(stub), "reads sent")
		})
	}
}
