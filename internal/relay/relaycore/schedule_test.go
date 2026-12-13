package relaycore_test

import (
	"context"
	"maps"
	"slices"
	"strings"
	"sync/atomic"
	"testing"
	"testing/synctest"
	"time"

	"github.com/stretchr/testify/assert"
	"github.com/stretchr/testify/require"
	"go.opentelemetry.io/otel/attribute"
	sdktrace "go.opentelemetry.io/otel/sdk/trace"
	"go.opentelemetry.io/otel/trace"

	"github.com/blackbirdworks/semaphore/internal/relay/flagruntime"
	"github.com/blackbirdworks/semaphore/pkgs/tracing"
)

const scheduledFlag = flagName + `:
  variations: {v: 1, w: 2}
  defaultRule: {variation: v}
  scheduledRollout:
    - date: 2030-01-01T12:00:00Z
      defaultRule: {variation: w}
`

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

// changed is a change of a flag set that the relay broadcast, with the names of the flags that moved.
type changed struct {
	Set                     string
	Added, Updated, Deleted []string
}

// drain takes the changes that were broadcast so far, by flag set.
func drain(changes <-chan flagruntime.Change) []changed {
	var got []changed

	for {
		select {
		case change := <-changes:
			got = append(got, changed{
				Set:     change.FlagSet,
				Added:   slices.Sorted(maps.Keys(change.Diff.Added)),
				Updated: slices.Sorted(maps.Keys(change.Diff.Updated)),
				Deleted: slices.Sorted(maps.Keys(change.Diff.Deleted)),
			})
		default:
			slices.SortFunc(got, func(a, b changed) int { return strings.Compare(a.Set, b.Set) })

			return got
		}
	}
}

// step is a tick of the schedule loop at a time, with the changes that it broadcasts and the values that follow.
type step struct {
	at          time.Time
	wantValues  map[string]any
	wantChanged []changed
}

// scheduleRun drives the schedule loop of a core: each wait of the loop takes the next time from the test.
type scheduleRun struct {
	changes chan flagruntime.Change
	times   chan time.Time
}

// schedule starts the fixture with the flags in its first flag set and a schedule loop that the test paces. The clock
// of the relay is the time of the last tick when start is given, else the clock of the test process.
func (f *fixture) schedule(t *testing.T, flags string, start *time.Time) *scheduleRun {
	t.Helper()

	run := &scheduleRun{changes: make(chan flagruntime.Change, 16), times: make(chan time.Time)}

	var clockNow atomic.Pointer[time.Time]

	f.deps.Broadcast = func(change flagruntime.Change) { run.changes <- change }

	if start != nil {
		clockNow.Store(start)

		f.deps.Now = func() time.Time { return *clockNow.Load() }
	}

	f.deps.ScheduleWait = func(ctx context.Context, _ time.Duration, _ <-chan struct{}) error {
		select {
		case next := <-run.times:
			clockNow.Store(&next)

			return nil
		case <-ctx.Done():
			return ctx.Err()
		}
	}

	f.pub.flags[objA] = []byte(flags)
	f.pub.publish()
	f.run(t, "")

	return run
}

// tick gives the loop the time and waits until its tick ended: the next wait of the loop takes the same time again.
func (r *scheduleRun) tick(at time.Time) {
	r.times <- at

	r.times <- at

	synctest.Wait()
}

// The loop of the schedule ticks hands the time of the relay clock to the engine: a step that takes effect between two
// ticks reaches the change hook (the streams and the notifiers) as one change of its flag set, with no change of the
// content behind it; a tick with no step due gives none, and a step is announced once, from the first tick after its
// date (also when the date lies in the first second after the start). A step that lies before the start of the relay is
// served at once and is no news. What a client evaluates follows the date, and a step that takes effect gives one root
// span of its own: named "<component> <operation>" with the component once, a trace of its own, and the attributes that
// tell background work from a request.
func TestCore_ScheduledSteps(t *testing.T) {
	t.Parallel()

	hourAt := func(hour int) time.Time { return time.Date(2030, time.January, 1, hour, 0, 0, 0, time.UTC) }
	both := func(set ...string) []changed {
		return []changed{{Set: "one", Added: set}, {Set: "two", Added: []string{flagName}}}
	}

	type row struct {
		start        time.Time
		flags        string
		wantFirst    []changed
		steps        []step
		wantSpanSets int64
	}

	rows(t, map[string]row{
		"a step between two ticks": {
			flags: scheduledFlag, start: hourAt(11), wantFirst: both(flagName),
			steps: []step{
				{at: hourAt(11)},
				{at: hourAt(12), wantChanged: []changed{{Set: "one", Updated: []string{flagName}}}},
				{at: hourAt(13)},
			},
		},
		"a step in the first second after the start": {
			flags: scheduledFlag, start: time.Date(2030, time.January, 1, 11, 59, 59, int(500*time.Millisecond), time.UTC),
			wantFirst: both(flagName),
			steps: []step{{
				at:          time.Date(2030, time.January, 1, 12, 0, 0, int(500*time.Millisecond), time.UTC),
				wantChanged: []changed{{Set: "one", Updated: []string{flagName}}},
			}},
		},
		"the step gives one root span": {
			flags: scheduledFlag, start: hourAt(11), wantFirst: both(flagName), wantSpanSets: 1,
			steps: []step{{at: hourAt(12), wantChanged: []changed{{Set: "one", Updated: []string{flagName}}}}},
		},
	}, func(t *testing.T, tt row) {
		t.Helper()

		fx := newFixture(t)
		sink := newSpanSink(t)
		sink.tune(fx.deps)

		run := fx.schedule(t, tt.flags, &tt.start)
		assert.Equal(t, tt.wantFirst, drain(run.changes), "the flag sets of the first generation")

		for _, one := range tt.steps {
			run.tick(one.at)
			assert.Equal(t, one.wantChanged, drain(run.changes), one.at.String())
		}

		if tt.wantSpanSets == 0 {
			return
		}

		var ended []sdktrace.ReadOnlySpan

		for _, span := range sink.Ended() {
			if span.InstrumentationScope().Name == tracing.ScopeName && span.Name() == "schedule tick" {
				ended = append(ended, span)
			}
		}

		require.Len(t, ended, 1)
		assert.False(t, ended[0].Parent().IsValid(), "a root span")
		assert.Equal(t, trace.SpanKindInternal, ended[0].SpanKind())
		assert.Contains(t, ended[0].Attributes(), attribute.String("semaphore.work", "background"))
		assert.Contains(t, ended[0].Attributes(), attribute.String("semaphore.component", "schedule"))
		assert.Contains(t, ended[0].Attributes(), attribute.Int64("semaphore.schedule.flagsets", tt.wantSpanSets))
	})
}
