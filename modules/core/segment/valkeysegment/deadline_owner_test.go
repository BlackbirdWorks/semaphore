package valkeysegment_test

import (
	"context"
	"fmt"
	"testing"
	"time"

	"github.com/stretchr/testify/assert"
	"github.com/stretchr/testify/require"

	"github.com/blackbirdworks/semaphore/modules/core/segment"
	"github.com/blackbirdworks/semaphore/modules/core/segment/resolver"
	"github.com/blackbirdworks/semaphore/modules/core/segment/valkeysegment"
)

const ownerBound = 100 * time.Millisecond

// observed hands each observation of the provider to the test.
type observed chan valkeysegment.Observation

// tripped hands each change of a breaker to the test.
type tripped chan resolver.BreakerEvent

func (o observed) Observe(obs valkeysegment.Observation) { o <- obs }

func (tripped) ObserveCall(resolver.CallObservation) {}

func (tripped) ObserveSegment(resolver.SegmentObservation) {}

func (b tripped) ObserveBreaker(ev resolver.BreakerEvent) { b <- ev }

func (tripped) ObserveStoreFailure() {}

// The deadline of a lookup through the resolver belongs to the relay, whichever of the timeouts is the shorter: a store
// that does not answer within it is a timeout of the store (class, status, breaker), also when the timeout of the
// provider is longer than the call timeout of the resolver. Only the client that gives up is Canceled.
func TestResolver_SlowStore_IsATimeoutWhicheverTimerFires(t *testing.T) {
	t.Parallel()

	tests := []struct {
		name         string
		provider     time.Duration
		call         time.Duration
		wantProvider valkeysegment.Class
	}{
		{name: "provider timeout below the call timeout (the default shape)", provider: ownerBound, call: cancelRemote},
		{name: "equal", provider: ownerBound, call: ownerBound},
		{name: "provider timeout above the call timeout", provider: cancelRemote, call: ownerBound},
	}

	for _, mode := range []valkeysegment.Pipelining{valkeysegment.PipeliningAuto, valkeysegment.PipeliningAlways} {
		for _, transaction := range []bool{true, false} {
			for i := range tests {
				tt := &tests[i]

				t.Run(string(mode)+"/"+tt.name+"/transaction="+boolText(transaction), func(t *testing.T) {
					t.Parallel()

					srv := loaded(t)
					seen := make(observed, 8)
					opts := atomicOptions(nil)
					opts.Observer = seen
					opts.Atomic = &transaction
					opts.Pipelining = mode
					opts.Timeout = tt.provider

					prov := newProvider(t, srv, opts)
					require.NoError(t, prov.Init(context.Background()))

					breaker := make(tripped, 8)
					res, err := resolver.New(prov, &resolver.Options{
						CallTimeout: tt.call, Observer: breaker,
						Segments: map[string]resolver.SegmentOptions{segBeta: {BreakerFailures: 1}},
					})
					require.NoError(t, err)

					//nolint:errcheck // best-effort cleanup in test teardown
					t.Cleanup(func() { _ = res.Shutdown(context.Background()) })

					srv.Hang()

					lookups := []segment.Lookup{lk(segBeta, idAlice)}
					callErr := res.Contains(context.Background(), lookups)

					require.Error(t, callErr)
					assert.Equal(t, segment.Unknown, lookups[0].State)

					select {
					case obs := <-seen:
						assert.Equal(t, valkeysegment.ClassTimeout, obs.Failure, "the provider counts a store timeout")
					case <-time.After(returnBound):
						require.Fail(t, "the provider never reported the call")
					}

					assert.Equal(t, valkeysegment.ClassTimeout, prov.Status().LastFailure)

					select {
					case ev := <-breaker:
						assert.Equal(t, resolver.BreakerOpen, ev.To, "a slow store trips the breaker")
					case <-time.After(returnBound):
						assert.Fail(t, "the breaker never opened")
					}
				})
			}
		}
	}
}

func boolText(v bool) string {
	if v {
		return "true"
	}

	return "false"
}

// One rule decides the class and the error of a call that a deadline ended, at every entry point: a deadline of the
// caller is ErrCallerDeadline (ClassCanceled), also when the relay's budget below it is longer; the budget of the relay
// is a timeout of the store.
func TestEntryPoints_DeadlineOwner(t *testing.T) {
	t.Parallel()

	const callerBound = 150 * time.Millisecond

	type entry func(ctx context.Context, prov *valkeysegment.Provider) error

	entries := []struct {
		call entry
		name string
	}{
		{name: "init", call: func(ctx context.Context, prov *valkeysegment.Provider) error { return prov.Init(ctx) }},
		{name: "contains", call: func(ctx context.Context, prov *valkeysegment.Provider) error {
			return prov.Contains(ctx, []segment.Lookup{lk(segBeta, idAlice)})
		}},
		{name: "exists", call: func(ctx context.Context, prov *valkeysegment.Provider) error {
			_, err := prov.Exists(ctx, []string{segBeta})
			if err != nil {
				return fmt.Errorf("exists: %w", err)
			}

			return nil
		}},
	}

	owners := []struct {
		wantCause   error
		wrap        func(context.Context) (context.Context, context.CancelFunc)
		name        string
		wantFailure valkeysegment.Class // the health of the provider: an affair of the caller leaves it as it was
	}{
		{
			name:        "deadline of the caller",
			wantFailure: valkeysegment.ClassNone,
			wantCause:   valkeysegment.ErrCallerDeadline,
			wrap: func(ctx context.Context) (context.Context, context.CancelFunc) {
				return context.WithTimeout(ctx, callerBound)
			},
		},
		{
			name: "deadline of the caller below a longer budget", wantFailure: valkeysegment.ClassNone,
			wantCause: valkeysegment.ErrCallerDeadline,
			wrap: func(ctx context.Context) (context.Context, context.CancelFunc) {
				caller, stop := context.WithTimeout(ctx, callerBound)
				budget, cancel := segment.WithBudget(caller, cancelRemote)

				return budget, func() { cancel(); stop() }
			},
		},
		{
			name: "budget of the relay", wantFailure: valkeysegment.ClassTimeout, wantCause: nil,
			wrap: func(ctx context.Context) (context.Context, context.CancelFunc) {
				return segment.WithBudget(ctx, callerBound)
			},
		},
	}

	for _, mode := range []valkeysegment.Pipelining{valkeysegment.PipeliningAuto, valkeysegment.PipeliningAlways} {
		for _, entry := range entries {
			for _, owner := range owners {
				t.Run(string(mode)+"/"+entry.name+"/"+owner.name, func(t *testing.T) {
					t.Parallel()

					srv := loaded(t)
					opts := atomicOptions(nil)
					opts.Pipelining = mode
					opts.Timeout = cancelRemote

					prov := newProvider(t, srv, opts)

					if entry.name != "init" {
						require.NoError(t, prov.Init(context.Background()))
					}

					srv.Hang()

					ctx, stop := owner.wrap(context.Background())
					defer stop()

					err := entry.call(ctx, prov)

					require.Error(t, err)

					if owner.wantCause != nil {
						require.ErrorIs(t, err, owner.wantCause)
						require.NotErrorIs(t, err, valkeysegment.ErrCanceled)
					} else {
						require.NotErrorIs(t, err, valkeysegment.ErrCallerDeadline)
					}

					assert.Equal(t, owner.wantFailure, prov.Status().LastFailure)
				})
			}
		}
	}
}
