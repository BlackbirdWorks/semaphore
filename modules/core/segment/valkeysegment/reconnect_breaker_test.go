package valkeysegment_test

import (
	"context"
	"errors"
	"testing"
	"testing/synctest"
	"time"

	"github.com/stretchr/testify/assert"
	"github.com/stretchr/testify/require"
	"github.com/valkey-io/valkey-go"

	"github.com/blackbirdworks/semaphore/modules/core/segment"
	"github.com/blackbirdworks/semaphore/modules/core/segment/resolver"
	"github.com/blackbirdworks/semaphore/modules/core/segment/valkeysegment"
)

// An open circuit breaker learns that the store answers again from the reconnect of the provider, not from its own
// cool-down: the reconnect succeeded on a real answer of the store, so the next lookup is the probe. A store that is
// down opens no connection, so for it the breaker is what it was.
func TestResolver_Contains_AReconnectLetsTheOpenBreakerProbeAtOnce(t *testing.T) {
	t.Parallel()

	const (
		lookupBound = 10 * time.Millisecond
		handshake   = 30 * lookupBound // longer than the five failed lookups that open the breaker
		every       = 2 * time.Millisecond
		window      = 30 * time.Second
	)

	type want struct {
		// answeredWithin is the end of the time to the first member answer; zero means that it never comes in the window.
		answeredWithin time.Duration
		reconnected    bool
		// probedEarly is true when the breaker went half-open before its cool-down of resolver.DefaultBreakerCooldown.
		probedEarly bool
	}

	tests := []struct {
		name string
		// refuse is the number of dials after the cut that the store refuses at once: more than the window can use
		// is a store that is down.
		refuse int64
		want   want
	}{
		{
			name: "the store accepts a connection again",
			want: want{answeredWithin: resolver.DefaultBreakerCooldown / 4, reconnected: true, probedEarly: true},
		},
		{name: "the store is down", refuse: 1 << 30, want: want{}},
	}

	for _, tt := range tests {
		t.Run(tt.name, func(t *testing.T) {
			t.Parallel()
			synctest.Test(t, func(t *testing.T) {
				rig := newReconnectRig(t, handshake)
				opts := baseOptions(nil)
				opts.Timeout = lookupBound

				prov, err := valkeysegment.Dial(rig.clientOpt, opts)
				require.NoError(t, err)

				counters := &resolver.Counters{}
				res, err := resolver.New(prov, &resolver.Options{
					Observer: counters,
					Default:  resolver.SegmentOptions{NoCache: true},
				})
				require.NoError(t, err)

				ask := func() segment.State { return askOnce(res) }

				require.Equal(t, segment.Member, ask(), "the connection is warm")

				rig.srv.Fail()
				ask() // the store drops the connection at this command
				rig.srv.Heal()
				rig.slow.Store(true)
				rig.refuse.Store(tt.refuse)

				answered, halfOpenAt := askUntilAnswered(res, counters, window, every)

				got := want{
					reconnected: prov.Reconnects().Succeeded > 0,
					probedEarly: halfOpenAt > 0 && halfOpenAt < resolver.DefaultBreakerCooldown,
				}
				if answered > 0 && answered <= tt.want.answeredWithin {
					got.answeredWithin = tt.want.answeredWithin
				}

				assert.Equal(t, tt.want, got)

				if tt.want.answeredWithin == 0 {
					assert.Positive(
						t,
						counters.Snapshot().ShortCircuited,
						"the open breaker kept the lookups from the store",
					)
				}

				require.NoError(t, res.Shutdown(context.Background()))
			})
		})
	}
}

// Two providers on one client (a set segment and a keys segment of the same connection) both recover after a cut,
// and the connection is opened a few times, not once for each provider and lookup: the reconnects of the providers
// are counted together when they share the stats, as the relay does for a connection.
func TestProvider_Contains_ProvidersOnOneClientRecoverTogetherAfterACut(t *testing.T) {
	t.Parallel()
	synctest.Test(t, func(t *testing.T) {
		const (
			lookupBound = 10 * time.Millisecond
			handshake   = 3 * lookupBound
			every       = 2 * time.Millisecond
		)

		rig := newReconnectRig(t, handshake)
		stats := &valkeysegment.ReconnectStats{}

		client, err := valkey.NewClient(valkeysegment.ClientOption(rig.clientOpt, baseOptions(nil)))
		require.NoError(t, err)

		defer client.Close()

		provs := make([]*valkeysegment.Provider, 0, 2)
		lookups := [][]segment.Lookup{{lk(segBeta, idAlice)}, {lk(segFlags, idAlice)}}

		for range lookups {
			opts := baseOptions(nil)
			opts.Timeout = lookupBound
			opts.Reconnects = stats

			prov, newErr := valkeysegment.New(client, opts)
			require.NoError(t, newErr)

			provs = append(provs, prov)
		}

		for i, prov := range provs {
			require.NoError(t, prov.Contains(t.Context(), lookups[i]), "the connection is warm")
		}

		rig.srv.Fail()

		for i, prov := range provs {
			//nolint:errcheck // test checks state or concurrency; return error not under test
			_ = prov.Contains(t.Context(), lookups[i]) // the store drops the connection at this command
		}

		rig.srv.Heal()
		rig.slow.Store(true)
		before := rig.dials.Load()

		answered := make([]bool, len(provs))

		for begun := time.Now(); time.Since(begun) < 2*time.Second; time.Sleep(every) {
			for i, prov := range provs {
				//nolint:errcheck // test checks state or concurrency; return error not under test
				_ = prov.Contains(t.Context(), lookups[i])
				answered[i] = answered[i] || lookups[i][0].State == segment.Member
			}
		}

		const maxDials = 8

		assert.Equal(t, []bool{true, true}, answered, "both providers answer again")
		assert.LessOrEqual(t, rig.dials.Load()-before, int64(maxDials), "the dials are few")
		assert.LessOrEqual(t, stats.Snapshot().Started, uint64(len(provs)), "at most one reconnect for each provider")
		assert.Positive(t, stats.Snapshot().Succeeded)

		for _, prov := range provs {
			require.NoError(t, prov.Shutdown(context.Background()))
		}
	})
}

// askOnce looks alice up in the set segment through the resolver.
func askOnce(res *resolver.Resolver) segment.State {
	lookups := []segment.Lookup{lk(segBeta, idAlice)}
	//nolint:errcheck // test checks state or concurrency; return error not under test
	_ = res.Contains(context.Background(), lookups)

	return lookups[0].State
}

// askUntilAnswered asks every `every` until the first member answer or the end of the window, and returns the time of
// that answer and the time at which the breaker went half-open (zero for none).
func askUntilAnswered(
	res *resolver.Resolver, counters *resolver.Counters, window, every time.Duration,
) (time.Duration, time.Duration) {
	var answered, halfOpenAt time.Duration

	begun := time.Now()

	for time.Since(begun) < window && answered == 0 {
		if askOnce(res) == segment.Member {
			answered = time.Since(begun)
		}

		if halfOpenAt == 0 && counters.Snapshot().BreakerHalfOpened > 0 {
			halfOpenAt = time.Since(begun)
		}

		time.Sleep(every)
	}

	return answered, halfOpenAt
}

// A lookup that arrives while a reconnect runs waits only when it needs the store: a call with no store operation (a
// segment that is not defined) is answered at once as before, and a call whose budget of the relay ends during the
// wait is a timeout, not a caller that left.
func TestProvider_Contains_AWaitForTheReconnectIsForCallsThatNeedTheStore(t *testing.T) {
	t.Parallel()

	const lookupBound = 10 * time.Millisecond

	type want struct {
		err      error
		states   []segment.State
		class    valkeysegment.Class
		answered bool
	}

	tests := []struct {
		name    string
		lookups []segment.Lookup
		want    want
		budget  time.Duration
	}{
		{
			name:    "no store operation",
			lookups: []segment.Lookup{lk(segNope, idAlice)},
			want:    want{states: []segment.State{segment.Unknown}, answered: true},
		},
		{
			name:    "the budget of the relay ends in the wait",
			lookups: []segment.Lookup{lk(segBeta, idAlice)},
			budget:  lookupBound / 2,
			want: want{
				states: []segment.State{segment.Unknown}, class: valkeysegment.ClassTimeout, answered: true,
			},
		},
	}

	for _, tt := range tests {
		t.Run(tt.name, func(t *testing.T) {
			t.Parallel()
			synctest.Test(t, func(t *testing.T) {
				rig := newReconnectRig(t, time.Hour)
				opts := baseOptions(nil)
				opts.Timeout = lookupBound

				prov, err := valkeysegment.Dial(rig.clientOpt, opts)
				require.NoError(t, err)

				warm := []segment.Lookup{lk(segBeta, idAlice)}
				require.NoError(t, prov.Contains(t.Context(), warm))

				rig.srv.Fail()

				//nolint:errcheck // test checks state or concurrency; return error not under test
				_ = prov.Contains(t.Context(), warm)

				rig.srv.Heal()
				rig.slow.Store(true)

				//nolint:errcheck // test checks state or concurrency; return error not under test
				_ = prov.Contains(t.Context(), warm)
				//nolint:errcheck // test checks state or concurrency; return error not under test
				_ = prov.Contains(t.Context(), warm) // the second failure in a row starts the reconnect

				ctx := t.Context()

				if tt.budget > 0 {
					var cancel context.CancelFunc

					ctx, cancel = segment.WithBudget(ctx, tt.budget)
					defer cancel()
				}

				callErr := prov.Contains(ctx, tt.lookups)

				got := want{states: states(tt.lookups), answered: true}

				lookupErr, isLookupErr := errors.AsType[*valkeysegment.LookupError](callErr)
				if isLookupErr {
					got.class = lookupErr.Class
				} else {
					got.err = callErr
				}

				assert.Equal(t, tt.want, got)

				require.NoError(t, prov.Shutdown(context.Background()))
			})
		})
	}
}
