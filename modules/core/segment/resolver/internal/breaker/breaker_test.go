package breaker_test

import (
	"strconv"
	"testing"
	"time"

	"github.com/stretchr/testify/assert"

	"github.com/blackbirdworks/semaphore/modules/core/segment/resolver/internal/breaker"
)

const (
	threshold = 2
	cooldown  = 10 * time.Second
)

// step is one call to the breaker. An allow asks for a call at the instant `at` after base. A record reports a result
// with the generation of the latest allow, or with the generation of the first allow when stale is true (a call that
// started before the breaker changed state).
type step struct {
	at             time.Duration
	wantFails      int
	wantTransition breaker.Transition
	result         breaker.Outcome
	wantState      breaker.State
	record         bool
	stale          bool
	wantAllowed    bool
}

// base is a fixed instant of the tests: the breaker only compares the instants it is given.
func base() time.Time { return time.Date(2030, 1, 1, 0, 0, 0, 0, time.UTC) }

func allowed(at time.Duration, state breaker.State, fails int) step {
	return step{at: at, wantAllowed: true, wantState: state, wantFails: fails}
}

func refused(at time.Duration, state breaker.State) step {
	return step{at: at, wantState: state, wantFails: threshold}
}

func probeAt(at time.Duration, fails int) step {
	return step{
		at: at, wantAllowed: true, wantState: breaker.HalfOpen, wantFails: fails,
		wantTransition: breaker.Transition{From: breaker.Open, To: breaker.HalfOpen, Changed: true},
	}
}

func recorded(at time.Duration, res breaker.Outcome, state breaker.State, fails int) step {
	return step{record: true, at: at, result: res, wantState: state, wantFails: fails}
}

func changed(next step, from, into breaker.State) step {
	next.wantTransition = breaker.Transition{From: from, To: into, Changed: true}

	// a change carries what the breaker knew when it made it; the breakers of these tests opened at the instant base
	switch {
	case from == breaker.Closed && into == breaker.Open:
		next.wantTransition.Cause = breaker.Cause{Failures: next.wantFails, TimedOut: next.result == breaker.TimedOut}
	case into == breaker.Closed:
		next.wantTransition.OpenFor = next.at
	}

	return next
}

func stale(s step) step {
	s.stale = true

	return s
}

func TestBreaker(t *testing.T) {
	t.Parallel()

	// the first failure of a closed breaker
	first := []step{
		allowed(0, breaker.Closed, 0),
		recorded(0, breaker.Failure, breaker.Closed, 1),
	}
	// the second failure opens it at the instant base
	opens := []step{
		allowed(0, breaker.Closed, 1),
		changed(recorded(0, breaker.Failure, breaker.Open, 2), breaker.Closed, breaker.Open),
	}
	// the probe, after the cool-down
	probe := probeAt(cooldown, 2)

	join := func(parts ...[]step) []step {
		var all []step

		for _, part := range parts {
			all = append(all, part...)
		}

		return all
	}

	tests := []struct {
		name  string
		steps []step
	}{
		{
			name: "closed counts consecutive failures and opens at the threshold",
			steps: join(first, []step{
				allowed(1, breaker.Closed, 1),
				recorded(1, breaker.Success, breaker.Closed, 0),
			}, first, opens),
		},
		{
			name: "a neutral result neither counts nor resets",
			steps: join(first, []step{
				allowed(0, breaker.Closed, 1),
				recorded(0, breaker.Neutral, breaker.Closed, 1),
			}, opens),
		},
		{
			name: "open refuses until the cool-down, then lets exactly one probe through",
			steps: join(first, opens, []step{
				refused(5*time.Second, breaker.Open),
				refused(cooldown-1, breaker.Open),
				probe,
				refused(cooldown, breaker.HalfOpen),
			}),
		},
		{
			name: "a successful probe closes the breaker and resets the count",
			steps: join(first, opens, []step{
				probe,
				changed(
					recorded(11*time.Second, breaker.Success, breaker.Closed, 0),
					breaker.HalfOpen, breaker.Closed,
				),
				allowed(11*time.Second, breaker.Closed, 0),
			}),
		},
		{
			name: "a failed probe reopens the breaker for a whole cool-down",
			steps: join(first, opens, []step{
				probe,
				changed(
					recorded(12*time.Second, breaker.Failure, breaker.Open, 2),
					breaker.HalfOpen, breaker.Open,
				),
				refused(21*time.Second, breaker.Open),
				probeAt(22*time.Second, 2),
			}),
		},
		{
			name: "a probe that learns nothing lets the next call probe again",
			steps: join(first, opens, []step{
				probe,
				recorded(11*time.Second, breaker.Neutral, breaker.HalfOpen, 2),
				allowed(11*time.Second, breaker.HalfOpen, 2),
			}),
		},
		{
			name: "a result of an older generation is not the result of the probe",
			steps: join(first, opens, []step{
				probe,
				stale(recorded(11*time.Second, breaker.Success, breaker.HalfOpen, 2)),
				stale(recorded(11*time.Second, breaker.Failure, breaker.HalfOpen, 2)),
				refused(11*time.Second, breaker.HalfOpen),
			}),
		},
		{
			name: "a result that arrives while the breaker is open changes nothing",
			steps: join(first, opens, []step{
				stale(recorded(1, breaker.Success, breaker.Open, 2)),
				stale(recorded(1, breaker.Failure, breaker.Open, 2)),
			}),
		},
	}

	for _, tt := range tests {
		t.Run(tt.name, func(t *testing.T) {
			t.Parallel()

			brk := breaker.New(threshold, cooldown)

			var gens []uint64

			for i, stp := range tt.steps {
				label := "step " + strconv.Itoa(i)
				now := base().Add(stp.at)

				var (
					trans breaker.Transition
					ok    bool
				)

				if stp.record {
					gen := gens[len(gens)-1]
					if stp.stale {
						gen = gens[0]
					}

					trans = brk.Record(gen, stp.result, now)
					ok = stp.wantAllowed
				} else {
					var gen uint64

					ok, gen, trans = brk.Allow(now, nil)
					gens = append(gens, gen)
				}

				state, fails := brk.Snapshot()

				assert.Equal(t, stp.wantAllowed, ok, label)
				assert.Equal(t, stp.wantTransition, trans, label)
				assert.Equal(t, stp.wantState, state, label)
				assert.Equal(t, stp.wantFails, fails, label)
			}
		})
	}
}

func TestState_String(t *testing.T) {
	t.Parallel()

	tests := []struct {
		name  string
		want  string
		state breaker.State
	}{
		{name: "closed", state: breaker.Closed, want: "closed"},
		{name: "open", state: breaker.Open, want: "open"},
		{name: "half-open", state: breaker.HalfOpen, want: "half-open"},
		{name: "invalid", state: breaker.State(9), want: "invalid"},
	}

	for _, tt := range tests {
		t.Run(tt.name, func(t *testing.T) {
			t.Parallel()

			assert.Equal(t, tt.want, tt.state.String())
		})
	}
}

// Revive lets an open breaker probe before its cool-down, once; it does nothing for a breaker that is not open, and a
// failed probe opens the breaker for a whole cool-down again.
func TestBreaker_Revive(t *testing.T) {
	t.Parallel()

	type want struct {
		allowedOpen   bool
		allowedClosed bool
		probeState    breaker.State
		againAllowed  bool
	}

	tests := []struct {
		name    string
		revive  bool
		probeOK bool
		want    want
	}{
		{name: "not revived", want: want{probeState: breaker.Open}},
		{name: "revived, the probe fails", revive: true, want: want{allowedOpen: true, probeState: breaker.Open}},
		{
			name: "revived, the probe succeeds", revive: true, probeOK: true,
			want: want{allowedOpen: true, allowedClosed: true, probeState: breaker.Closed, againAllowed: true},
		},
	}

	for _, tt := range tests {
		t.Run(tt.name, func(t *testing.T) {
			t.Parallel()

			brk := breaker.New(threshold, cooldown)

			var gen uint64

			for range threshold {
				_, gen, _ = brk.Allow(base(), nil)
				brk.Record(gen, breaker.Failure, base())
			}

			if tt.revive {
				brk.Revive()
			}

			var got want

			got.allowedOpen, gen, _ = brk.Allow(base().Add(time.Second), nil)

			if got.allowedOpen {
				outcome := breaker.Failure
				if tt.probeOK {
					outcome = breaker.Success
				}

				brk.Record(gen, outcome, base().Add(time.Second))
			}

			got.probeState, _ = brk.Snapshot()
			got.allowedClosed = got.probeState == breaker.Closed
			got.againAllowed, _, _ = brk.Allow(base().Add(2*time.Second), nil)

			assert.Equal(t, tt.want, got)
		})
	}

	t.Run("a closed breaker is unchanged", func(t *testing.T) {
		t.Parallel()

		brk := breaker.New(threshold, cooldown)
		brk.Revive()

		state, _ := brk.Snapshot()
		assert.Equal(t, breaker.Closed, state)
	})
}
