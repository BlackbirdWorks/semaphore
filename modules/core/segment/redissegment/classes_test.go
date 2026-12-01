package redissegment_test

import (
	"context"
	"errors"
	"testing"
	"time"

	"github.com/stretchr/testify/assert"
	"github.com/stretchr/testify/require"

	"github.com/blackbirdworks/semaphore/modules/core/segment"
	"github.com/blackbirdworks/semaphore/modules/core/segment/redissegment"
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

// inflight runs a call, waits until the store holds it, runs after, and returns the error of the call.
func inflight(ctx context.Context, t *testing.T, prov *redissegment.Provider, hold *gate, after func()) error {
	t.Helper()

	errs := make(chan error, 1)

	go func() { errs <- prov.Contains(ctx, []segment.Lookup{lk(segBeta, idAlice)}) }()

	hold.waitEntered(t)
	after()

	return <-errs
}

// What each way a call can end reports, the same table as in valkeysegment: a deadline that passed is a timeout (the
// store was too slow, a failure of the store); a call that its caller left (cancelled, or the provider was shut down)
// is a cancel, which is neither a timeout nor a failure of the store.
func TestCallEndings(t *testing.T) {
	t.Parallel()

	tests := []struct {
		call         func(t *testing.T, prov *redissegment.Provider, hold *gate) error
		name         string
		wantHealth   string
		timeout      time.Duration
		wantClass    redissegment.Class
		wantTimeouts uint64
		wantCanceled uint64
	}{
		{
			name: "the deadline of the call passed", timeout: time.Nanosecond,
			call: func(t *testing.T, prov *redissegment.Provider, _ *gate) error {
				t.Helper()

				return prov.Contains(context.Background(), []segment.Lookup{lk(segBeta, idAlice)})
			},
			wantClass: redissegment.ClassTimeout, wantHealth: healthTimeout, wantTimeouts: 1,
		},
		{
			name: "the caller cancelled before the call", timeout: time.Hour,
			call: func(t *testing.T, prov *redissegment.Provider, _ *gate) error {
				t.Helper()

				ctx, cancel := context.WithCancel(context.Background())
				cancel()

				return prov.Contains(ctx, []segment.Lookup{lk(segBeta, idAlice)})
			},
			wantClass: redissegment.ClassCanceled, wantCanceled: 1,
		},
		{
			name: "the deadline of the caller had passed before the call", timeout: time.Hour,
			call: func(t *testing.T, prov *redissegment.Provider, _ *gate) error {
				t.Helper()

				ctx, expire := newExpiring()
				expire()

				return prov.Contains(ctx, []segment.Lookup{lk(segBeta, idAlice)})
			},
			wantClass: redissegment.ClassTimeout, wantTimeouts: 1, // nothing was sent: the health says nothing
		},
		{
			name: "the caller cancelled during the call", timeout: time.Hour,
			call: func(t *testing.T, prov *redissegment.Provider, hold *gate) error {
				t.Helper()

				ctx, cancel := context.WithCancel(context.Background())

				return inflight(ctx, t, prov, hold, cancel)
			},
			wantClass: redissegment.ClassCanceled, wantCanceled: 1,
		},
		{
			name: "the deadline of the caller passed during the call", timeout: time.Hour,
			call: func(t *testing.T, prov *redissegment.Provider, hold *gate) error {
				t.Helper()

				ctx, expire := newExpiring()

				return inflight(ctx, t, prov, hold, expire)
			},
			wantClass: redissegment.ClassTimeout, wantHealth: healthTimeout, wantTimeouts: 1,
		},
		{
			name: "the provider was shut down during the call", timeout: time.Hour,
			call: func(t *testing.T, prov *redissegment.Provider, hold *gate) error {
				t.Helper()

				return inflight(context.Background(), t, prov, hold, func() {
					expired, cancel := context.WithCancel(context.Background())
					cancel()

					require.ErrorIs(t, prov.Shutdown(expired), context.Canceled)
				})
			},
			wantClass: redissegment.ClassCanceled, wantCanceled: 1,
		},
	}

	for _, tt := range tests {
		t.Run(tt.name, func(t *testing.T) {
			t.Parallel()

			hold := newGate(t)
			counters := &redissegment.Counters{}
			store := &fakeStore{sets: map[string]map[string]bool{keyBeta: {idAlice: true}}, exec: hold.holdCtx}
			prov := newProvider(t, store, &redissegment.Options{
				MissingKey: redissegment.MissingUnknown,
				Segments:   twoSegments(),
				Observer:   counters,
				Timeout:    tt.timeout,
			})

			err := tt.call(t, prov, hold)

			var lookupErr *redissegment.LookupError

			require.ErrorAs(t, err, &lookupErr)
			assert.Equal(t, tt.wantClass, lookupErr.Class)
			assert.Equal(t, tt.wantClass == redissegment.ClassCanceled, errors.Is(err, context.Canceled),
				"errors.Is context.Canceled")
			assert.Equal(t, tt.wantClass == redissegment.ClassTimeout, errors.Is(err, context.DeadlineExceeded),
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
// healthy, after a timeout the timeout stays what the health reports.
func TestACancelledCallLeavesTheHealth(t *testing.T) {
	t.Parallel()

	tests := []struct {
		name       string
		beforeErr  error
		wantHealth string
		wantReady  bool
	}{
		{name: "after a success", wantReady: true},
		{name: "after a timeout", beforeErr: context.DeadlineExceeded, wantHealth: healthTimeout},
	}

	for _, tt := range tests {
		t.Run(tt.name, func(t *testing.T) {
			t.Parallel()

			store := &fakeStore{sets: map[string]map[string]bool{keyBeta: {idAlice: true}}}
			if tt.beforeErr != nil {
				store.exec = func(context.Context) error { return tt.beforeErr }
			}

			prov := newProvider(t, store, &redissegment.Options{
				MissingKey: redissegment.MissingUnknown, Segments: twoSegments(),
			})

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
