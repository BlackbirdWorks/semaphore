package relaycore_test

import (
	"context"
	"testing"
	"time"

	"github.com/stretchr/testify/assert"
	"github.com/stretchr/testify/require"

	"github.com/blackbirdworks/semaphore/internal/relay/flagruntime"
	"github.com/blackbirdworks/semaphore/modules/core/ffcontext"
	"github.com/blackbirdworks/semaphore/modules/core/testhelpers/clocktest"
	"github.com/blackbirdworks/semaphore/pkgs/poller"
)

const (
	flagFirst   = "first"
	flagBetween = "between"
	flagTwoA    = "twoa"
	flagTwoB    = "twob"
)

// the flags of one flag set, all valued v until their step: past has its step before the relay starts, first one in
// the first second, between one between two ticks, twoa and twob two in the same tick. The clock starts at
// 2025-06-15T12:00:00Z.
const scheduleFlags = `
past:
  variations: {v: 1, w: 2}
  defaultRule: {variation: v}
  scheduledRollout:
    - date: 2025-06-15T11:00:00Z
      defaultRule: {variation: w}
first:
  variations: {v: 1, w: 2}
  defaultRule: {variation: v}
  scheduledRollout:
    - date: 2025-06-15T12:00:01Z
      defaultRule: {variation: w}
between:
  variations: {v: 1, w: 2}
  defaultRule: {variation: v}
  scheduledRollout:
    - date: 2025-06-15T12:00:10Z
      defaultRule: {variation: w}
twoa:
  variations: {v: 1, w: 2}
  defaultRule: {variation: v}
  scheduledRollout:
    - date: 2025-06-15T12:00:20Z
      defaultRule: {variation: w}
twob:
  variations: {v: 1, w: 2}
  defaultRule: {variation: v}
  scheduledRollout:
    - date: 2025-06-15T12:00:21Z
      defaultRule: {variation: w}
`

// A scheduled step, end to end through the relay with the clock of the test: what a client evaluates follows the
// date, and the streams hear of a step once, from the first tick after its date. A step that lies before the start of
// the relay is served at once and is no news; a step in the first second after the start, a step between two ticks and
// two steps in one tick each give one change of the flag set, with the flags that moved.
func TestCore_ScheduledStepsEndToEnd(t *testing.T) {
	t.Parallel()

	clocktest.Isolated(t, func(t *testing.T, control *clocktest.Control) {
		t.Helper()

		dir := t.TempDir()
		opts := secretOptions(map[string]string{hookEnv: deadURL})
		deps, harness := newDeps(t, opts)

		changes := make(chan flagruntime.Change, 16)
		waiting := make(chan struct{})
		ticks := make(chan struct{})

		deps.Broadcast = func(change flagruntime.Change) { changes <- change }
		deps.ScheduleWait = newScheduleWait(waiting, ticks)

		publication := twoSets(t, filePut(t, dir))
		publication.flags[objA] = []byte(scheduleFlags)
		publication.publish()

		harness.start(t, parse(t, fileDoc(dir, ""), opts), deps)
		harness.settle(t)
		harness.awaitGeneration(t, 1)

		// the two flag sets of the first generation
		for range 2 {
			select {
			case change := <-changes:
				assert.NotEmpty(t, change.Diff.Added)
			case <-time.After(waitBound):
				require.FailNow(t, "the change of the first generation did not arrive")
			}
		}

		value := func(key string) any {
			set, _ := harness.core.Holder().Load().Route("key-one")
			require.NotNil(t, set)

			res, err := harness.core.Evaluator().
				RawVariation(context.Background(), set, key, ffcontext.NewEvaluationContext("user"), nil)
			require.NoError(t, err)

			return res.Value
		}

		// tick moves the clock while the loop is waiting, releases one tick and waits until it parks again
		tick := func(after time.Duration) {
			control.StepWall(after)
			sendScheduleSignal(t, ticks, "the schedule loop was not waiting for a tick")
			awaitScheduleSignal(t, waiting, "the schedule tick did not finish")
		}

		// wait until the immediate start tick finished recording the initial clock before stepping time
		awaitScheduleSignal(t, waiting, "the schedule loop did not record its start time")

		// no tick was signalled yet: a step before the start is served already, and it is no change
		assert.Empty(t, changes)
		assert.EqualValues(t, 2, value("past"))
		assert.EqualValues(t, 1, value(flagFirst))

		tests := []struct {
			wantValues  map[string]any
			name        string
			wantUpdated []string
			advance     time.Duration
		}{
			{
				name: "the first second", advance: 2 * time.Second, wantUpdated: []string{flagFirst},
				wantValues: map[string]any{flagFirst: 2, flagBetween: 1, flagTwoA: 1, flagTwoB: 1},
			},
			{
				name: "a tick before the step between two ticks", advance: 7 * time.Second,
				wantValues: map[string]any{flagFirst: 2, flagBetween: 1, flagTwoA: 1, flagTwoB: 1},
			},
			{
				name: "between two ticks", advance: 2 * time.Second, wantUpdated: []string{flagBetween},
				wantValues: map[string]any{flagFirst: 2, flagBetween: 2, flagTwoA: 1, flagTwoB: 1},
			},
			{
				name: "two steps in one tick", advance: 11 * time.Second, wantUpdated: []string{flagTwoA, flagTwoB},
				wantValues: map[string]any{flagFirst: 2, flagBetween: 2, flagTwoA: 2, flagTwoB: 2},
			},
			{
				name: "nothing is due", advance: time.Hour,
				wantValues: map[string]any{flagFirst: 2, flagBetween: 2, flagTwoA: 2, flagTwoB: 2},
			},
		}

		for _, tt := range tests {
			tick(tt.advance)

			for key, want := range tt.wantValues {
				assert.EqualValues(t, want, value(key), "%s: %s", tt.name, key)
			}

			if tt.wantUpdated == nil {
				assert.Empty(t, changes, tt.name)

				continue
			}

			select {
			case change := <-changes:
				assert.Equal(t, "one", change.FlagSet, tt.name)
				assert.ElementsMatch(t, tt.wantUpdated, sortedNames(change.Diff.Updated), tt.name)
				assert.Empty(t, change.Diff.Added, tt.name)
				assert.Empty(t, change.Diff.Deleted, tt.name)
			case <-time.After(waitBound):
				require.FailNow(t, "the step was not broadcast", tt.name)
			}

			assert.Empty(t, changes, "one change for %s", tt.name)
		}
	})
}

func newScheduleWait(waiting chan<- struct{}, ticks <-chan struct{}) poller.Waiter {
	return func(ctx context.Context, _ time.Duration, _ <-chan struct{}) error {
		select {
		case waiting <- struct{}{}:
		case <-ctx.Done():
			return ctx.Err()
		}

		select {
		case <-ticks:
			return nil
		case <-ctx.Done():
			return ctx.Err()
		}
	}
}

func awaitScheduleSignal(tb testing.TB, ch <-chan struct{}, msg string) {
	tb.Helper()

	select {
	case <-ch:
	case <-time.After(waitBound):
		require.FailNow(tb, msg)
	}
}

func sendScheduleSignal(tb testing.TB, ch chan<- struct{}, msg string) {
	tb.Helper()

	select {
	case ch <- struct{}{}:
	case <-time.After(waitBound):
		require.FailNow(tb, msg)
	}
}
