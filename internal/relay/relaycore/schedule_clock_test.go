package relaycore_test

import (
	"context"
	"testing"
	"testing/synctest"
	"time"

	"github.com/stretchr/testify/assert"
	"github.com/stretchr/testify/require"

	"github.com/blackbirdworks/semaphore/modules/core/ffcontext"
	"github.com/blackbirdworks/semaphore/modules/core/testhelpers/clocktest"
)

// A scheduled step, end to end through the relay with the clock of the test: what a client evaluates follows the
// date, and the streams hear of a step once, from the first tick after its date. A step that lies before the start of
// the relay is served at once and is no news; a step in the first second after the start, a step between two ticks and
// two steps in one tick each give one change of the flag set, with the flags that moved.
func TestCore_ScheduledStepsEndToEnd(t *testing.T) {
	t.Parallel()

	clocktest.Isolated(t, func(t *testing.T, control *clocktest.Control) {
		t.Helper()

		synctest.Test(t, func(t *testing.T) {
			fix := newFixture(t)
			run := fix.schedule(t, scheduleFlags, nil)

			// the clock starts at the instant of the test; no tick has run yet
			assert.Equal(t, []changed{
				{Set: flagSetOne, Added: []string{flagBetween, flagFirst, "past", flagTwoA, flagTwoB}},
				{Set: flagSetTwo, Added: []string{flagName}},
			}, drain(run.changes), "the flag sets of the first generation")

			value := func(key string) any {
				set, _ := fix.core.Holder().Load().Route("key-one")
				require.NotNil(t, set)

				res, err := fix.core.Evaluator().
					RawVariation(context.Background(), set, key, ffcontext.NewEvaluationContext("user"), nil)
				require.NoError(t, err)

				return res.Value
			}

			// a step before the start is served already
			assert.EqualValues(t, 2, value("past"))
			assert.EqualValues(t, 1, value(flagFirst))

			first := map[string]any{flagFirst: 2, flagBetween: 1, flagTwoA: 1, flagTwoB: 1}
			between := map[string]any{flagFirst: 2, flagBetween: 2, flagTwoA: 1, flagTwoB: 1}
			both := map[string]any{flagFirst: 2, flagBetween: 2, flagTwoA: 2, flagTwoB: 2}

			for _, one := range []struct {
				wantValues  map[string]any
				name        string
				wantChanged []changed
				advance     time.Duration
			}{
				{
					name: "the first second", advance: 2 * time.Second, wantValues: first,
					wantChanged: []changed{{Set: flagSetOne, Updated: []string{flagFirst}}},
				},
				{name: "a tick before the step between two ticks", advance: 7 * time.Second, wantValues: first},
				{
					name: "between two ticks", advance: 2 * time.Second, wantValues: between,
					wantChanged: []changed{{Set: flagSetOne, Updated: []string{flagBetween}}},
				},
				{
					name: "two steps in one tick", advance: 11 * time.Second, wantValues: both,
					wantChanged: []changed{{Set: flagSetOne, Updated: []string{flagTwoA, flagTwoB}}},
				},
				{name: "nothing is due", advance: time.Hour, wantValues: both},
			} {
				control.StepWall(one.advance)
				run.tick(time.Time{})

				assert.Equal(t, one.wantChanged, drain(run.changes), one.name)

				for key, want := range one.wantValues {
					assert.EqualValues(t, want, value(key), "%s: %s", one.name, key)
				}
			}
		})
	})
}
