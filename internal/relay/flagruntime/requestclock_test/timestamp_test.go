package requestclock_test

import (
	"strconv"
	"testing"

	"github.com/stretchr/testify/assert"
	"github.com/stretchr/testify/require"

	"github.com/blackbirdworks/semaphore/internal/flagstate"
	"github.com/blackbirdworks/semaphore/internal/relay/flagruntime"
	"github.com/blackbirdworks/semaphore/modules/core/clock"
	"github.com/blackbirdworks/semaphore/modules/core/ffcontext"
	"github.com/blackbirdworks/semaphore/modules/core/flagdef"
	"github.com/blackbirdworks/semaphore/flagspec"
)

const (
	flagCount = 12
	// scheduledKey is a flag that reads the clock for its own evaluation date: the stamp of the answer must not move
	// with it.
	scheduledKey = "scheduled"
)

type collector struct {
	states map[string]flagstate.FlagState
}

func (*collector) Expect(int) {}

func (c *collector) Visit(key string, state *flagstate.FlagState) {
	if c.states == nil {
		c.states = map[string]flagstate.FlagState{}
	}

	c.states[key] = *state
}

func flagSet() *flagruntime.FlagSet {
	flags := make(map[string]*flagdef.InternalFlag, flagCount+1)

	for i := range flagCount {
		flags["flag-"+strconv.Itoa(i)] = &flagdef.InternalFlag{
			Variations:  &map[string]*any{"A": new(any("a")), "B": new(any("b"))},
			DefaultRule: &flagdef.Rule{VariationResult: new("A")},
		}
	}

	flags[scheduledKey] = &flagdef.InternalFlag{
		Variations:  &map[string]*any{"A": new(any("a")), "B": new(any("b"))},
		DefaultRule: &flagdef.Rule{VariationResult: new("A")},
		Scheduled: &[]flagdef.ScheduledStep{{
			Date:        flagspec.UTCPtr(clock.Now().AddDate(10, 0, 0)),
			DefaultRule: &flagdef.Rule{VariationResult: new("B")},
		}},
	}

	return &flagruntime.FlagSet{Name: "a", Flags: flags}
}

// values are the states of an answer as values.
func values(states map[string]*flagstate.FlagState) map[string]flagstate.FlagState {
	out := make(map[string]flagstate.FlagState, len(states))
	for key, state := range states {
		out[key] = *state
	}

	return out
}

func stamps(states map[string]flagstate.FlagState) map[int64]int {
	seen := map[int64]int{}
	for _, state := range states {
		seen[state.Timestamp]++
	}

	return seen
}

// One answer carries one timestamp: the clock is read once for the request, not once for each flag. The clock of the
// package moves one second at every read, so a read per flag would show up as that many different timestamps.
func TestEvaluator_OneTimestampPerAnswer(t *testing.T) {
	t.Parallel()

	set := flagSet()
	eval := flagruntime.NewEvaluator(flagdef.NewService(), nil)
	evalCtx := ffcontext.NewEvaluationContext("user-1")

	tests := []struct {
		states func() map[string]flagstate.FlagState
		name   string
		want   int
	}{
		{
			name: "every flag, as a table",
			want: flagCount + 1,
			states: func() map[string]flagstate.FlagState {
				all := eval.GetFlagStates(t.Context(), set, evalCtx, nil)

				return values(all.GetFlags())
			},
		},
		{
			name: "named flags, as a table",
			want: 3,
			states: func() map[string]flagstate.FlagState {
				all := eval.GetFlagStates(t.Context(), set, evalCtx, []string{"flag-1", "flag-5", scheduledKey})

				return values(all.GetFlags())
			},
		},
		{
			name: "every flag, visited",
			want: flagCount + 1,
			states: func() map[string]flagstate.FlagState {
				var got collector

				eval.EachFlagState(t.Context(), set, evalCtx, nil, &got)

				return got.states
			},
		},
	}

	for _, tt := range tests {
		t.Run(tt.name, func(t *testing.T) {
			t.Parallel()

			states := tt.states()
			require.Len(t, states, tt.want)
			assert.Len(t, stamps(states), 1, "one timestamp for the whole answer: %v", stamps(states))
		})
	}
}

// The control of the test above: the clock of this package does advance between two reads, so equal timestamps in an
// answer come from the one read and not from a clock that stands still.
func TestClockAdvancesBetweenRequests(t *testing.T) {
	t.Parallel()

	first, second := clock.Now(), clock.Now()

	assert.NotEqual(t, first.Unix(), second.Unix())
}
