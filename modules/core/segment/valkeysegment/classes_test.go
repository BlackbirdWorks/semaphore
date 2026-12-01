package valkeysegment_test

import (
	"context"
	"errors"
	"testing"
	"time"

	"github.com/stretchr/testify/assert"
	"github.com/stretchr/testify/require"

	"github.com/blackbirdworks/semaphore/modules/core/segment"
	"github.com/blackbirdworks/semaphore/modules/core/segment/valkeysegment"
)

// healthTimeout is what the health and the failure counters name a timeout.
const healthTimeout = "timeout"

// expiring is a context whose deadline passes when the test says so: the parent deadline of a call, without a clock.
type expiring struct {
	done chan struct{}
}

func newExpiring() (*expiring, func()) {
	ctx := &expiring{done: make(chan struct{})}

	return ctx, func() { close(ctx.done) }
}

func (e *expiring) Done() <-chan struct{} { return e.done }

func (*expiring) Deadline() (time.Time, bool) { return time.Time{}, false }

func (*expiring) Value(any) any { return nil }

func (e *expiring) Err() error {
	select {
	case <-e.done:
		return context.DeadlineExceeded
	default:
		return nil
	}
}

// inflight runs a call, waits until the server holds its command, runs after, and returns the error of the call.
func inflight(ctx context.Context, t *testing.T, prov *valkeysegment.Provider, srv *stubServer, after func()) error {
	t.Helper()

	entered := srv.Hang()
	errs := make(chan error, 1)

	go func() { errs <- prov.Contains(ctx, []segment.Lookup{lk(segBeta, idAlice)}) }()

	select {
	case <-entered:
	case err := <-errs:
		require.Fail(t, "the call ended before the server got the command", "%v", err)
	case <-time.After(callTimeout):
		require.Fail(t, "the server did not get the command")
	}

	after()

	return <-errs
}

// What each way a call can end reports, the same table as in redissegment: a deadline that passed is a timeout (the
// store was too slow, a failure of the store); a call that its caller left (cancelled, or the provider was shut down)
// is a cancel, which is neither a timeout nor a failure of the store.
func TestCallEndings(t *testing.T) {
	t.Parallel()

	tests := []struct {
		call         func(t *testing.T, prov *valkeysegment.Provider, srv *stubServer) error
		name         string
		wantHealth   string
		timeout      time.Duration
		wantClass    valkeysegment.Class
		wantTimeouts uint64
		wantCanceled uint64
	}{
		{
			name: "the deadline of the call passed", timeout: time.Nanosecond,
			call: func(t *testing.T, prov *valkeysegment.Provider, srv *stubServer) error {
				t.Helper()

				srv.Hang()

				return prov.Contains(context.Background(), []segment.Lookup{lk(segBeta, idAlice)})
			},
			wantClass: valkeysegment.ClassTimeout, wantHealth: healthTimeout, wantTimeouts: 1,
		},
		{
			name: "the caller cancelled before the call", timeout: time.Hour,
			call: func(t *testing.T, prov *valkeysegment.Provider, _ *stubServer) error {
				t.Helper()

				ctx, cancel := context.WithCancel(context.Background())
				cancel()

				return prov.Contains(ctx, []segment.Lookup{lk(segBeta, idAlice)})
			},
			wantClass: valkeysegment.ClassCanceled, wantCanceled: 1,
		},
		{
			name: "the deadline of the caller had passed before the call", timeout: time.Hour,
			call: func(t *testing.T, prov *valkeysegment.Provider, _ *stubServer) error {
				t.Helper()

				ctx, expire := newExpiring()
				expire()

				return prov.Contains(ctx, []segment.Lookup{lk(segBeta, idAlice)})
			},
			wantClass: valkeysegment.ClassTimeout, wantTimeouts: 1, // nothing was sent: the health says nothing
		},
		{
			name: "the caller cancelled during the call", timeout: time.Hour,
			call: func(t *testing.T, prov *valkeysegment.Provider, srv *stubServer) error {
				t.Helper()

				ctx, cancel := context.WithCancel(context.Background())

				return inflight(ctx, t, prov, srv, cancel)
			},
			wantClass: valkeysegment.ClassCanceled, wantCanceled: 1,
		},
		{
			name: "the deadline of the caller passed during the call", timeout: time.Hour,
			call: func(t *testing.T, prov *valkeysegment.Provider, srv *stubServer) error {
				t.Helper()

				ctx, expire := newExpiring()

				return inflight(ctx, t, prov, srv, expire)
			},
			wantClass: valkeysegment.ClassTimeout, wantHealth: healthTimeout, wantTimeouts: 1,
		},
		{
			name: "the provider was shut down during the call", timeout: time.Hour,
			call: func(t *testing.T, prov *valkeysegment.Provider, srv *stubServer) error {
				t.Helper()

				return inflight(context.Background(), t, prov, srv, func() {
					expired, cancel := context.WithCancel(context.Background())
					cancel()

					require.ErrorIs(t, prov.Shutdown(expired), context.Canceled)
				})
			},
			wantClass: valkeysegment.ClassCanceled, wantCanceled: 1,
		},
	}

	for _, tt := range tests {
		t.Run(tt.name, func(t *testing.T) {
			t.Parallel()

			counters := &valkeysegment.Counters{}
			srv := loaded(t)
			opts := baseOptions(counters)
			opts.Pipelining = valkeysegment.PipeliningAlways
			opts.Timeout = tt.timeout
			prov := newProvider(t, srv, opts)

			err := tt.call(t, prov, srv)

			var lookupErr *valkeysegment.LookupError

			require.ErrorAs(t, err, &lookupErr)
			assert.Equal(t, tt.wantClass, lookupErr.Class)
			assert.Equal(t, tt.wantClass == valkeysegment.ClassCanceled, errors.Is(err, context.Canceled),
				"errors.Is context.Canceled")
			assert.Equal(t, tt.wantClass == valkeysegment.ClassTimeout, errors.Is(err, context.DeadlineExceeded),
				"errors.Is context.DeadlineExceeded")
			assert.Equal(t, tt.wantHealth, prov.Health().Failure)

			stats := counters.Snapshot()

			assert.Equal(t, tt.wantTimeouts, stats.Failures[healthTimeout])
			assert.Equal(t, tt.wantCanceled, stats.Canceled)
			assert.Len(t, stats.Failures, int(tt.wantTimeouts), "no other class moved")
		})
	}
}

// A call that the caller left changes nothing in the health of the provider: after a success it stays ready and
// healthy, after a failure of the store that failure stays what the health reports.
func TestACancelledCallLeavesTheHealth(t *testing.T) {
	t.Parallel()

	tests := []struct {
		name       string
		wantHealth string
		failFirst  bool
		wantReady  bool
	}{
		{name: "after a success", wantReady: true},
		{name: "after a failure of the store", failFirst: true, wantHealth: "unavailable"},
	}

	for _, tt := range tests {
		t.Run(tt.name, func(t *testing.T) {
			t.Parallel()

			srv := loaded(t)
			prov := newProvider(t, srv, baseOptions(nil))

			if tt.failFirst {
				srv.Fail()
			}

			_ = prov.Contains(context.Background(), []segment.Lookup{lk(segBeta, idAlice)})

			ctx, cancel := context.WithCancel(context.Background())
			cancel()

			lookups := []segment.Lookup{lk(segBeta, idAlice)}
			require.ErrorIs(t, prov.Contains(ctx, lookups), context.Canceled)
			assert.Equal(
				t,
				[]segment.State{segment.Unknown},
				states(lookups),
				"no answer is made up for a lookup that was not asked",
			)
			assert.Equal(t, segment.Health{Ready: tt.wantReady, Failure: tt.wantHealth}, prov.Health())
		})
	}
}
