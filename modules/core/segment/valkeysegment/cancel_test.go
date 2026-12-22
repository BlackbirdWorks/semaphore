package valkeysegment_test

import (
	"context"
	"errors"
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
	cancelBound  = time.Second
	cancelRemote = 30 * time.Second
	// shortCallTimeout is the call timeout of the rows that measure it.
	shortCallTimeout = 50 * time.Millisecond
	// initFloor is the least call timeout under which a row initialises the provider: Init runs under the call timeout
	// of the provider (the options have no separate set-up bound), so a row that measures a shorter one would measure
	// the speed of its runner (init failed: timeout, seen with the 300 ms of autoCancelTimeout on a starved runner).
	// The connection is open from Dial, and a provider needs no Init to serve a call.
	initFloor = time.Second
	// autoCancelTimeout is the call timeout of the rows where a cancel waits for it (pipelining auto).
	autoCancelTimeout = 300 * time.Millisecond
	// returnBound is the upper bound for a lookup to return: far below cancelRemote and far above every timer here.
	returnBound         = 10 * time.Second
	abandonedCloseTimer = time.Second
	abandonedCloseBound = 10 * time.Second
)

type cancelRow struct {
	wantErr error
	name    string
	timeout time.Duration
	// callerBound gives the context of the caller a deadline of its own, far before the call timeout.
	callerBound time.Duration
	// connWrite is the timeout of the connection (zero: the default); it ends a call on its own, before both deadlines
	connWrite time.Duration
	wantClass valkeysegment.Class
	cancel    bool
	// withDeadline gives the context of the caller a deadline far behind the call timeout.
	withDeadline bool
	// autoOnly runs the row with pipelining auto only
	autoOnly bool
}

// runCancelRow runs one lookup against a server that holds every command and reports how it ended.
func runCancelRow(t *testing.T, mode valkeysegment.Pipelining, transaction bool, tt *cancelRow) {
	t.Helper()

	srv := loaded(t)
	opts := atomicOptions(&valkeysegment.Counters{})
	opts.Atomic = &transaction
	opts.Pipelining = mode
	opts.Timeout = tt.timeout
	opts.ConnWriteTimeout = tt.connWrite

	if mode == valkeysegment.PipeliningAuto && tt.cancel {
		opts.Timeout = autoCancelTimeout
	}

	prov := newProvider(t, srv, opts)

	if opts.Timeout >= initFloor {
		require.NoError(t, prov.Init(context.Background()))
	}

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
	case <-time.After(returnBound):
		assert.Fail(t, "the lookup did not return", "within %s", returnBound)
	}
}

// What a cancel does depends on the pipelining mode. always: the lookup returns at the cancel (the call timeout is far
// away). auto: valkey-go runs a call that has a deadline on its own thread and does not watch the context, so the
// lookup returns at its call timeout at the latest (autoCancelTimeout here), still as a cancel; that is what keeps a
// silent store from queueing calls (see TestProvider_Lookups_FailAtTheTimeoutWhenTheServerIsSilent). A lookup that
// nobody cancels ends at the call timeout, as a timeout. The rows assert the typed result and an upper bound only.
func TestProvider_Lookup_CancelPerPipeliningMode(t *testing.T) {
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
			name: "timeout, no cancel", timeout: shortCallTimeout,
			wantClass: valkeysegment.ClassTimeout, wantErr: context.DeadlineExceeded,
		},
		{
			name: "deadline of the caller before the timeout", timeout: cancelRemote,
			callerBound: 50 * time.Millisecond,
			wantClass:   valkeysegment.ClassCanceled, wantErr: context.DeadlineExceeded,
		},
		{
			// the connection timeout (1 s) ends the call while the deadline of the caller and the call timeout are both
			// far away: the store did not answer, and the caller did not leave
			name: "connection timeout before both deadlines", timeout: cancelRemote, withDeadline: true,
			connWrite: time.Second, autoOnly: true,
			wantClass: valkeysegment.ClassTimeout, wantErr: context.DeadlineExceeded,
		},
		{
			name: "timeout before the deadline of the caller", timeout: shortCallTimeout, withDeadline: true,
			wantClass: valkeysegment.ClassTimeout, wantErr: context.DeadlineExceeded,
		},
	}

	for _, mode := range []valkeysegment.Pipelining{valkeysegment.PipeliningAuto, valkeysegment.PipeliningAlways} {
		for _, transaction := range []bool{true, false} {
			for i := range tests {
				tt := &tests[i]
				if tt.autoOnly && mode != valkeysegment.PipeliningAuto {
					continue
				}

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
				//nolint:errcheck // test checks state or concurrency; return error not under test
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

// A store that stops answering must not make calls queue: with pipelining auto (the relay default) every lookup ends at
// its call timeout, even when more calls wait than the ring of the client holds (1024 commands). A call that has a
// deadline runs on the thread of the client, and its timeout closes the connection, so nothing piles up behind a silent
// store. Without the deadline the commands of timed out calls stay in the ring until the connection closes, and the
// calls beyond the 1024th wait seconds (measured: 6 s slowest, 476 of 1500 over 1 s, against 0.1 s here).
func TestProvider_Lookups_FailAtTheTimeoutWhenTheServerIsSilent(t *testing.T) {
	t.Parallel()

	const (
		callers = 1500 // more than the 1024 slots of the ring of a connection
		timeout = 100 * time.Millisecond
		// slowBound is generous on a loaded machine: a healthy run ends near the timeout, a queued call ends after
		// seconds (the connection closes about 1.5 times ConnWriteTimeout after the commands were written).
		slowBound = 2 * time.Second
	)

	srv := loaded(t)
	opts := baseOptions(nil)
	opts.Pipelining = valkeysegment.PipeliningAuto
	opts.Timeout = timeout
	opts.ConnWriteTimeout = 4 * time.Second
	prov := newProvider(t, srv, opts)

	require.NoError(t, prov.Init(context.Background()))

	srv.Hang()
	t.Cleanup(srv.Release)

	type outcome struct {
		err     error
		elapsed time.Duration
	}

	outcomes := make(chan outcome, callers)

	var wg sync.WaitGroup

	for range callers {
		wg.Go(func() {
			//idioms:allow wallclock: measures real wall-clock elapsed duration
			begun := time.Now()

			err := prov.Contains(t.Context(), []segment.Lookup{lk(segBeta, idAlice)})
			outcomes <- outcome{err: err, elapsed: time.Since(begun)}
		})
	}

	wg.Wait()
	close(outcomes)

	var slowest time.Duration

	wrong := 0

	for res := range outcomes {
		slowest = max(slowest, res.elapsed)

		var lookupErr *valkeysegment.LookupError
		if !errors.As(res.err, &lookupErr) || lookupErr.Class != valkeysegment.ClassTimeout {
			wrong++
		}
	}

	assert.Zero(t, wrong, "calls that did not end as a timeout")
	assert.Less(t, slowest, slowBound, "the slowest call, with a call timeout of %s", timeout)
	t.Logf("slowest call %s of %d, call timeout %s", slowest, callers, timeout)
}
