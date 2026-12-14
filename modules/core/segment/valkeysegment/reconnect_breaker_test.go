package valkeysegment_test

import (
	"context"
	"testing"
	"testing/synctest"
	"time"

	"github.com/stretchr/testify/assert"
	"github.com/stretchr/testify/require"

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

				ask := func() segment.State {
					lookups := []segment.Lookup{lk(segBeta, idAlice)}
					_ = res.Contains(context.Background(), lookups)

					return lookups[0].State
				}

				require.Equal(t, segment.Member, ask(), "the connection is warm")

				rig.srv.Fail()
				ask() // the store drops the connection at this command
				rig.srv.Heal()
				rig.slow.Store(true)
				rig.refuse.Store(tt.refuse)

				var (
					answered    time.Duration
					halfOpenAt  time.Duration
					reconnected uint64
				)

				begun := time.Now()

				for time.Since(begun) < window && answered == 0 {
					if ask() == segment.Member {
						answered = time.Since(begun)
					}

					if halfOpenAt == 0 && counters.Snapshot().BreakerHalfOpened > 0 {
						halfOpenAt = time.Since(begun)
					}

					time.Sleep(every)
				}

				reconnected = prov.Reconnects().Succeeded

				got := want{
					reconnected: reconnected > 0,
					probedEarly: halfOpenAt > 0 && halfOpenAt < resolver.DefaultBreakerCooldown,
				}
				if answered > 0 && answered <= tt.want.answeredWithin {
					got.answeredWithin = tt.want.answeredWithin
				}

				assert.Equal(t, tt.want, got)

				if tt.want.answeredWithin == 0 {
					assert.Positive(t, counters.Snapshot().ShortCircuited, "the open breaker kept the lookups from the store")
				}

				require.NoError(t, res.Shutdown(context.Background()))
			})
		})
	}
}
