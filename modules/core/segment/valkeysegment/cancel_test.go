package valkeysegment_test

import (
	"context"
	"fmt"
	"sync"
	"testing"
	"time"

	"github.com/stretchr/testify/assert"
	"github.com/stretchr/testify/require"

	"github.com/blackbirdworks/semaphore/modules/core/segment"
	"github.com/blackbirdworks/semaphore/modules/core/segment/valkeysegment"
)

const (
	cancelBound         = time.Second
	cancelRemote        = 30 * time.Second
	abandonedCloseTimer = time.Second
	abandonedCloseBound = 10 * time.Second
)

type cancelRow struct {
	wantErr error
	name    string
	timeout time.Duration
	// callerBound gives the context of the caller a deadline of its own, far before the call timeout.
	callerBound time.Duration
	wantClass   valkeysegment.Class
	cancel      bool
	// withDeadline gives the context of the caller a deadline far behind the call timeout.
	withDeadline bool
}

// runCancelRow runs one lookup against a server that holds every command and reports how it ended.
func runCancelRow(t *testing.T, mode valkeysegment.Pipelining, transaction bool, tt *cancelRow) {
	t.Helper()

	srv := loaded(t)
	opts := atomicOptions(&valkeysegment.Counters{})
	opts.Atomic = &transaction
	opts.Pipelining = mode
	opts.Timeout = tt.timeout
	prov := newProvider(t, srv, opts)

	require.NoError(t, prov.Init(context.Background()))

	ctx, cancel := context.WithCancel(t.Context())
	defer cancel()

	if tt.callerBound > 0 {
		var stop context.CancelFunc

		ctx, stop = context.WithTimeout(ctx, tt.callerBound)
		defer stop()
	}

	if tt.withDeadline {
		var stop context.CancelFunc

		ctx, stop = context.WithTimeout(ctx, cancelRemote)
		defer stop()
	}

	entered := srv.Hang()
	errs := make(chan error, 1)

	go func() { errs <- prov.Contains(ctx, []segment.Lookup{lk(segBeta, idAlice)}) }()

	if tt.cancel {
		select {
		case <-entered:
			cancel()
		case err := <-errs:
			require.Fail(t, "the call ended before the server held it", "%v", err)
		case <-time.After(cancelBound):
			require.Fail(t, "the server never held the call")
		}
	}

	select {
	case err := <-errs:
		var lookupErr *valkeysegment.LookupError

		require.ErrorAs(t, err, &lookupErr)
		assert.Equal(t, tt.wantClass, lookupErr.Class)
		require.ErrorIs(t, err, tt.wantErr)
	case <-time.After(cancelBound):
		assert.Fail(t, "the lookup did not return", "within %s", cancelBound)
	}
}

// A lookup that the caller cancels returns at the cancel, with every pipelining mode, in a transaction and without:
// the server never answers and the call timeout is far away. A lookup that nobody cancels ends at the call timeout, as
// a timeout.
func TestProvider_Lookup_ReturnsAtTheCancel(t *testing.T) {
	t.Parallel()

	tests := []cancelRow{
		{
			name: "cancelled", timeout: cancelRemote, cancel: true,
			wantClass: valkeysegment.ClassCanceled, wantErr: context.Canceled,
		},
		{
			name: "cancelled with a deadline of the caller", timeout: cancelRemote, cancel: true, withDeadline: true,
			wantClass: valkeysegment.ClassCanceled, wantErr: context.Canceled,
		},
		{
			name: "timeout, no cancel", timeout: 50 * time.Millisecond,
			wantClass: valkeysegment.ClassTimeout, wantErr: context.DeadlineExceeded,
		},
		{
			name: "deadline of the caller before the timeout", timeout: cancelRemote,
			callerBound: 50 * time.Millisecond,
			wantClass:   valkeysegment.ClassCanceled, wantErr: context.DeadlineExceeded,
		},
		{
			name: "timeout before the deadline of the caller", timeout: 50 * time.Millisecond, withDeadline: true,
			wantClass: valkeysegment.ClassTimeout, wantErr: context.DeadlineExceeded,
		},
	}

	for _, mode := range []valkeysegment.Pipelining{valkeysegment.PipeliningAuto, valkeysegment.PipeliningAlways} {
		for _, transaction := range []bool{true, false} {
			for i := range tests {
				tt := &tests[i]

				t.Run(fmt.Sprintf("%s/%s/transaction=%v", mode, tt.name, transaction), func(t *testing.T) {
					t.Parallel()

					runCancelRow(t, mode, transaction, tt)
				})
			}
		}
	}
}

// Lookups that the callers abandon while the server holds their commands do not keep the provider from closing: the
// close ends by the timer of the client, not by the abandoned commands.
func TestProvider_Shutdown_AfterAbandonedLookups(t *testing.T) {
	t.Parallel()

	const abandoned = 20

	for _, mode := range []valkeysegment.Pipelining{valkeysegment.PipeliningAuto, valkeysegment.PipeliningAlways} {
		t.Run(string(mode), func(t *testing.T) {
			t.Parallel()

			srv := loaded(t)
			opts := baseOptions(nil)
			opts.Pipelining = mode
			opts.Timeout = cancelRemote
			opts.ConnWriteTimeout = abandonedCloseTimer
			prov := newProvider(t, srv, opts)

			require.NoError(t, prov.Init(context.Background()))

			entered := srv.Hang()
			ctx, cancel := context.WithCancel(t.Context())

			var wg sync.WaitGroup

			for range abandoned {
				wg.Go(func() { _ = prov.Contains(ctx, []segment.Lookup{lk(segBeta, idAlice)}) })
			}

			select {
			case <-entered:
			case <-time.After(cancelBound):
				require.Fail(t, "the server never held a call")
			}

			cancel()
			wg.Wait() // every call returned at the cancel

			shutdown, stop := context.WithTimeout(context.Background(), abandonedCloseBound)
			defer stop()

			// the client closes a connection of a silent peer when its own timer ends, about 1.5 times ConnWriteTimeout
			require.NoError(t, prov.Shutdown(shutdown), "Close does not wait for the abandoned commands")
		})
	}
}
