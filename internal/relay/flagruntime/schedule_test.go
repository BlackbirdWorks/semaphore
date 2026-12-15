package flagruntime_test

import (
	"fmt"
	"math"
	"strconv"
	"strings"
	"sync/atomic"
	"testing"
	"time"

	"github.com/stretchr/testify/assert"
	"github.com/stretchr/testify/require"

	"github.com/blackbirdworks/semaphore/internal/relay/flagruntime"
)

// scheduleFlags has a flag that a step changes at 12:00, a flag whose step sets what it already is, and a flag with an
// experimentation window from 11:00 to 13:00.
const scheduleFlags = `
s:
  variations: {a: 1, b: 2}
  defaultRule: {variation: a}
  scheduledRollout:
    - date: 2030-01-01T12:00:00Z
      defaultRule: {variation: b}
n:
  variations: {a: 1, b: 2}
  defaultRule: {variation: a}
  scheduledRollout:
    - date: 2030-01-01T12:00:00Z
      defaultRule: {variation: a}
e:
  variations: {a: 1, b: 2}
  defaultRule: {variation: a}
  experimentation:
    start: 2030-01-01T11:00:00Z
    end: 2030-01-01T13:00:00Z
p:
  variations: {a: 1, b: 2}
  defaultRule: {variation: a}
`

// extraFlag is a flag that the swap of the test adds.
const extraFlag = "extra:\n  variations: {a: 1}\n  defaultRule: {variation: a}\n"

func at(hour, minute int) time.Time {
	return time.Date(2030, time.January, 1, hour, minute, 0, 0, time.UTC)
}

// A step that takes effect, or an experimentation window that opens or closes, between two ticks is one change of the
// flag set, in the shape of the change of a swap; a tick with nothing effective, a step that sets what the flag
// already is, and a flag with no date give none.
func TestEngine_ScheduleTick(t *testing.T) {
	t.Parallel()

	r := newRig(t, flagruntime.Hooks{})
	r.start()

	r.feed(content(1, objs{
		"f":      obj(flagruntime.KindFlags, []byte(scheduleFlags)),
		setsName: setsObj(t, fset("a", src("f"), keyA)),
	}))
	require.Equal(t, "a", r.nextChange().FlagSet)

	nano := time.Nanosecond

	steps := []struct {
		name        string
		now         time.Time
		wantUpdated []string
		wantSets    int
	}{
		{name: "the first tick only records its time", now: at(10, 0)},
		{name: "one nanosecond before the start of the window", now: at(11, 0).Add(-nano)},
		{name: "exactly at the start: the window is open", now: at(11, 0), wantSets: 1, wantUpdated: []string{"e"}},
		{name: "nothing is due between the ticks", now: at(11, 45)},
		{name: "the step takes effect", now: at(12, 0), wantSets: 1, wantUpdated: []string{"s"}},
		{name: "a tick that moves back does nothing", now: at(11, 0)},
		{name: "the clock forward again: the step is not news again", now: at(12, 30)},
		{name: "exactly at the end: the flag is still served", now: at(13, 0)},
		{
			name: "one nanosecond after the end: closed", now: at(13, 0).Add(nano), wantSets: 1,
			wantUpdated: []string{"e"},
		},
		{name: "the same instant again", now: at(13, 0).Add(nano)},
		{name: "later, nothing is due", now: at(14, 0)},
	}

	for _, step := range steps {
		assert.Equal(t, step.wantSets, r.eng.ScheduleTick(step.now), step.name)

		if step.wantSets == 0 {
			assert.Empty(t, r.eng.Changes(), step.name)

			continue
		}

		change := r.nextChange()
		assert.Equal(t, "a", change.FlagSet, step.name)
		assert.Equal(t, step.wantUpdated, sortedKeys(change.Diff.Updated), step.name)
		assert.Empty(t, change.Diff.Added, step.name)
		assert.Empty(t, change.Diff.Deleted, step.name)
		assert.Equal(t, uint64(1), change.Snapshot, step.name)
		assert.NotEmpty(t, change.Config.ETag, step.name)
	}
}

// A first tick that lands after already-elapsed dates records its time and queues nothing, even if preceded by a zero
// instant; only steps crossed after that first tick are reported.
func TestEngine_ScheduleTick_FirstTick(t *testing.T) {
	t.Parallel()

	type tickOutcome struct {
		updated []string
		sets    int
	}

	type tickStep struct {
		now  time.Time
		want tickOutcome
	}

	nano := time.Nanosecond

	tests := []struct {
		name  string
		steps []tickStep
	}{
		{
			name: "first tick after elapsed dates",
			steps: []tickStep{
				{now: at(12, 30), want: tickOutcome{sets: 0, updated: nil}},
				{now: at(13, 0).Add(nano), want: tickOutcome{sets: 1, updated: []string{"e"}}},
			},
		},
		{
			name: "zero tick does not arm the window",
			steps: []tickStep{
				{now: time.Time{}, want: tickOutcome{sets: 0, updated: nil}},
				{now: at(12, 30), want: tickOutcome{sets: 0, updated: nil}},
				{now: at(13, 0).Add(nano), want: tickOutcome{sets: 1, updated: []string{"e"}}},
			},
		},
	}

	for _, tt := range tests {
		t.Run(tt.name, func(t *testing.T) {
			t.Parallel()

			r := newRig(t, flagruntime.Hooks{})
			r.start()

			r.feed(content(1, objs{
				"f":      obj(flagruntime.KindFlags, []byte(scheduleFlags)),
				setsName: setsObj(t, fset("a", src("f"), keyA)),
			}))
			require.Equal(t, "a", r.nextChange().FlagSet)

			for i, stp := range tt.steps {
				sets := r.eng.ScheduleTick(stp.now)

				var updated []string
				if sets > 0 {
					updated = sortedKeys(r.nextChange().Diff.Updated)
				}

				assert.Equal(t, stp.want, tickOutcome{sets: sets, updated: updated}, "step %d", i)
				assert.Empty(t, r.eng.Changes(), "step %d", i)
			}
		})
	}
}

// A tick that finds a step while a swap is on its way is not lost: the change is computed again on the flag set of the
// swap for the same window, and merged with the change of the swap, so that one change names the flag whose step fell
// in the window although its definition did not change.
func TestEngine_ScheduleTick_SwapInTheWindow(t *testing.T) {
	t.Parallel()

	var (
		armed  atomic.Bool
		holder atomic.Pointer[rig]
	)

	r := newRig(t, flagruntime.Hooks{BeforeSwap: func(*flagruntime.Runtime) error {
		// the tick finds the step on the flag set that the swap replaces
		if armed.CompareAndSwap(true, false) {
			holder.Load().eng.ScheduleTick(at(12, 30))
		}

		return nil
	}})
	holder.Store(r)
	r.start()

	objects := objs{
		"f":      obj(flagruntime.KindFlags, []byte(scheduleFlags)),
		setsName: setsObj(t, fset("a", src("f"), keyA)),
	}

	r.feed(content(1, objects))
	require.Equal(t, "a", r.nextChange().FlagSet)
	require.Zero(t, r.eng.ScheduleTick(at(11, 59)))

	armed.Store(true)
	r.feed(content(2, objects.with(objs{
		"f": obj(flagruntime.KindFlags, []byte(scheduleFlags+extraFlag)),
	})))

	change := r.nextChange()
	assert.Equal(t, "a", change.FlagSet)
	assert.Equal(t, []string{"extra"}, sortedKeys(change.Diff.Added), "the swap")
	assert.Equal(t, []string{"s"}, sortedKeys(change.Diff.Updated), "the step of the window, unchanged definition")
	assert.Empty(t, r.eng.Changes(), "one change, not two")
}

// A swap that changes the definition of a flag and a step of the same flag in the same window are one change: its
// Before is what was served before the window (the old definition), and its config carries the later of the stamps of
// the swap and of the tick.
func TestEngine_ScheduleTick_SwapAndStepInTheSameWindow(t *testing.T) {
	t.Parallel()

	// the step of 2600 has a stamp that is no count of 64-bit nanoseconds: it must still be the newer of the two
	tests := []struct {
		before time.Time
		tickAt time.Time
		name   string
		date   string
	}{
		{name: "a date in range", date: at(12, 0).Format(time.RFC3339), before: at(11, 59), tickAt: at(12, 30)},
		{
			name: "a date after the range of 64-bit nanoseconds", date: "2600-01-01T12:00:00Z",
			before: time.Date(2600, time.January, 1, 11, 59, 0, 0, time.UTC),
			tickAt: time.Date(2600, time.January, 1, 12, 30, 0, 0, time.UTC),
		},
	}

	for _, tt := range tests {
		t.Run(tt.name, func(t *testing.T) {
			t.Parallel()

			oldFlags := fmt.Sprintf(`
s:
  variations: {a: 1, b: 2, c: 3}
  defaultRule: {variation: a}
  scheduledRollout:
    - date: %s
      defaultRule: {variation: b}
`, tt.date)
			newFlags := fmt.Sprintf(`
s:
  variations: {a: 1, b: 2, c: 3}
  defaultRule: {variation: c}
  scheduledRollout:
    - date: %s
      defaultRule: {variation: b}
`, tt.date)

			var (
				armed  atomic.Bool
				holder atomic.Pointer[rig]
			)

			r := newRig(t, flagruntime.Hooks{BeforeSwap: func(*flagruntime.Runtime) error {
				if armed.CompareAndSwap(true, false) {
					holder.Load().eng.ScheduleTick(tt.tickAt)
				}

				return nil
			}})
			holder.Store(r)
			r.start()

			r.feed(content(1, objs{
				"f":      obj(flagruntime.KindFlags, []byte(oldFlags)),
				setsName: setsObj(t, fset("a", src("f"), keyA)),
			}))
			require.Equal(t, "a", r.nextChange().FlagSet)
			require.Zero(t, r.eng.ScheduleTick(tt.before))

			armed.Store(true)
			r.feed(content(2, objs{
				"f":      obj(flagruntime.KindFlags, []byte(newFlags)),
				setsName: setsObj(t, fset("a", src("f"), keyA)),
			}))

			change := r.nextChange()
			require.Equal(t, []string{"s"}, sortedKeys(change.Diff.Updated))
			assert.Empty(t, r.eng.Changes(), "one change, not two")

			update := change.Diff.Updated["s"]
			before := *update.Before.Internal().DefaultRule.VariationResult
			assert.Equal(t, "a", before, "what was served before the window")
			assert.NotNil(t, update.After.Internal(), "the flag after the window")

			set, ok := r.holder.Load().FlagSetByName("a")
			require.True(t, ok)
			require.NotNil(t, change.Config)
			assert.NotEmpty(t, change.Config.Stamp)
			assert.Equal(t, set.Stamp(tt.tickAt), change.Config.Stamp, "the stamp of the latest date")
		})
	}
}

// Two ticks that find a step each while a swap is on its way are composed: the change keeps the stamp of the later
// tick, for dates in the range of 64-bit nanoseconds and for dates outside it (the text of those is not a count).
func TestEngine_ScheduleTick_TwoTicksKeepTheLaterStamp(t *testing.T) {
	t.Parallel()

	tests := []struct {
		name string
		year int
	}{
		{name: "dates in range", year: 2030},
		{name: "dates after the range of 64-bit nanoseconds", year: 2600},
	}

	for _, tt := range tests {
		t.Run(tt.name, func(t *testing.T) {
			t.Parallel()

			day := func(d, hour, minute int) time.Time {
				return time.Date(tt.year, time.January, d, hour, minute, 0, 0, time.UTC)
			}

			flags := fmt.Sprintf(`
s:
  variations: {a: 1, b: 2, c: 3}
  defaultRule: {variation: a}
  scheduledRollout:
    - date: %s
      defaultRule: {variation: b}
    - date: %s
      defaultRule: {variation: c}
`, day(1, 12, 0).Format(time.RFC3339), day(2, 12, 0).Format(time.RFC3339))

			var (
				armed  atomic.Bool
				holder atomic.Pointer[rig]
			)

			r := newRig(t, flagruntime.Hooks{BeforeSwap: func(*flagruntime.Runtime) error {
				if armed.CompareAndSwap(true, false) {
					holder.Load().eng.ScheduleTick(day(1, 12, 30))
					holder.Load().eng.ScheduleTick(day(2, 12, 30))
				}

				return nil
			}})
			holder.Store(r)
			r.start()

			objects := objs{
				"f":      obj(flagruntime.KindFlags, []byte(flags)),
				setsName: setsObj(t, fset("a", src("f"), keyA)),
			}

			r.feed(content(1, objects))
			require.Equal(t, "a", r.nextChange().FlagSet)
			require.Zero(t, r.eng.ScheduleTick(day(1, 11, 0)))

			armed.Store(true)
			r.feed(content(2, objects.with(objs{"f": obj(flagruntime.KindFlags, []byte(flags+extraFlag))})))

			change := r.nextChange()
			assert.Empty(t, r.eng.Changes(), "one change, not several")

			set, ok := r.holder.Load().FlagSetByName("a")
			require.True(t, ok)
			require.NotNil(t, change.Config)
			assert.Equal(t, set.Stamp(day(2, 12, 30)), change.Config.Stamp, "the stamp of the later tick")
			assert.NotEqual(t, set.Stamp(day(1, 12, 30)), change.Config.Stamp)
		})
	}
}

// The stamp of a flag set names the dates that have passed: empty before the first, another text after each, and the
// same for every flag set with the same dates.
func TestFlagSet_Stamp(t *testing.T) {
	t.Parallel()

	r := newRig(t, flagruntime.Hooks{})
	r.start()
	r.feed(content(1, objs{
		"f":      obj(flagruntime.KindFlags, []byte(scheduleFlags)),
		setsName: setsObj(t, fset("a", src("f"), keyA)),
	}))
	r.nextChange()

	set, ok := r.holder.Load().FlagSetByName("a")
	require.True(t, ok)

	tests := []struct {
		now  time.Time
		name string
	}{
		{name: "before every date", now: at(10, 0)},
		{name: "at the start of the window", now: at(11, 0)},
		{name: "between", now: at(11, 30)},
		{name: "at the step", now: at(12, 0)},
		{name: "after the end", now: at(14, 0)},
	}

	seen := map[string]string{}

	for _, tt := range tests {
		stamp := set.Stamp(tt.now)
		assert.Equal(t, stamp, set.Stamp(tt.now), tt.name)

		seen[tt.name] = stamp
	}

	assert.Empty(t, seen["before every date"])
	assert.NotEmpty(t, seen["at the start of the window"])
	assert.Equal(t, seen["at the start of the window"], seen["between"], "no date passed in between")
	assert.NotEqual(t, seen["between"], seen["at the step"])
	assert.NotEqual(t, seen["at the step"], seen["after the end"])
}

// BenchmarkEngine_ScheduleTick reports the cost of a tick with nothing due, for flag sets with many scheduled flags:
// it does not depend on their number.
func BenchmarkEngine_ScheduleTick(b *testing.B) {
	for _, flags := range []int{10_000, 100_000} {
		b.Run(strconv.Itoa(flags), func(b *testing.B) {
			var body strings.Builder

			for i := range flags {
				fmt.Fprintf(&body, "f%d:\n  variations: {a: 1, b: 2}\n  defaultRule: {variation: a}\n"+
					"  scheduledRollout:\n    - date: 2040-01-01T12:00:00Z\n      defaultRule: {variation: b}\n", i)
			}

			r := newRig(b, flagruntime.Hooks{})
			r.start()
			r.feed(content(1, objs{
				"f":      obj(flagruntime.KindFlags, []byte(body.String())),
				setsName: setsObj(b, fset("a", src("f"), keyA)),
			}))
			r.nextChange()

			now := at(10, 0)
			r.eng.ScheduleTick(now)

			b.ResetTimer()

			for range b.N {
				now = now.Add(time.Second)
				r.eng.ScheduleTick(now)
			}
		})
	}
}

// The stamp is a function of the content of the flag set and of the time alone: a date that passed before the flag set
// was built, before a restart or before a swap back to earlier content is in it as well as one that passed while it was
// served, and every engine gives the same text for the same content at the same time.
func TestFlagSet_Stamp_IsAFunctionOfContentAndClock(t *testing.T) {
	t.Parallel()

	const (
		twoSteps = `
f:
  variations: {a: 1, b: 2, c: 3}
  defaultRule: {variation: a}
  scheduledRollout:
    - date: 2030-01-01T12:00:00Z
      defaultRule: {variation: b}
    - date: 2030-01-01T14:00:00Z
      defaultRule: {variation: c}
`
		noDates = "g:\n  variations: {a: 1}\n  defaultRule: {variation: a}\n"
	)

	stampOf := func(t *testing.T, r *rig, now time.Time) string {
		t.Helper()

		set, ok := r.holder.Load().FlagSetByName("a")
		require.True(t, ok)

		return set.Stamp(now)
	}

	feed := func(r *rig, gen uint64, body string) {
		r.feed(content(gen, objs{
			"f":      obj(flagruntime.KindFlags, []byte(body)),
			setsName: setsObj(t, fset("a", src("f"), keyA)),
		}))
		r.nextChange()
	}

	tests := []struct {
		// want is the date of the latest boundary that is not after now, zero for none
		want time.Time
		now  time.Time
		name string
		body string
	}{
		{name: "no date has passed", now: at(11, 0), body: twoSteps},
		{name: "one step has passed", now: at(13, 0), body: twoSteps, want: at(12, 0)},
		{name: "two steps passed while a client was away: the latest", now: at(15, 0), body: twoSteps, want: at(14, 0)},
		{name: "a boundary exactly at now has passed", now: at(12, 0), body: twoSteps, want: at(12, 0)},
		{name: "a boundary one nanosecond ahead has not", now: at(12, 0).Add(-time.Nanosecond), body: twoSteps},
		{name: "a flag set with no date", now: at(15, 0), body: noDates},
	}

	for _, tt := range tests {
		t.Run(tt.name, func(t *testing.T) {
			t.Parallel()

			want := ""
			if !tt.want.IsZero() {
				want = strconv.FormatInt(tt.want.UnixNano(), 36)
			}

			// two engines built at different times, and one that is swapped to the content and back: the same text
			rigs := make([]*rig, 3)
			for i := range rigs {
				rigs[i] = newRig(t, flagruntime.Hooks{})
				rigs[i].start()
			}

			first, second, swapped := rigs[0], rigs[1], rigs[2]

			feed(first, 1, tt.body)
			feed(second, 1, tt.body)
			feed(swapped, 1, "other:\n  variations: {a: 1}\n  defaultRule: {variation: a}\n")
			feed(swapped, 2, tt.body)

			assert.Equal(t, want, stampOf(t, first, tt.now))
			assert.Equal(t, want, stampOf(t, second, tt.now), "an engine built later")
			assert.Equal(t, want, stampOf(t, swapped, tt.now), "a swap to the content after its dates passed")
		})
	}
}

// TestFlagSet_Stamp_extremeDates: dates that do not fit the nanoseconds of a 64-bit count name their step by their
// own text: two dates that are 2^64 nanoseconds apart (a wrapped count is the same for both) give two texts.
func TestFlagSet_Stamp_extremeDates(t *testing.T) {
	t.Parallel()

	first := time.Date(1, time.January, 1, 0, 0, 0, 0, time.UTC)
	second := first.Add(math.MaxInt64).Add(math.MaxInt64).Add(2) // 2^64 nanoseconds later
	files := fmt.Sprintf(`
f:
  variations: {a: 1, b: 2, c: 3}
  defaultRule: {variation: a}
  scheduledRollout:
    - date: %s
      defaultRule: {variation: b}
    - date: %s
      defaultRule: {variation: c}
`, first.Format(time.RFC3339Nano), second.Format(time.RFC3339Nano))

	r := newRig(t, flagruntime.Hooks{})
	r.start()
	r.feed(content(1, objs{
		"f":      obj(flagruntime.KindFlags, []byte(files)),
		setsName: setsObj(t, fset("a", src("f"), keyA)),
	}))
	r.nextChange()

	set, ok := r.holder.Load().FlagSetByName("a")
	require.True(t, ok)

	stamps := []string{
		set.Stamp(first.Add(-time.Second)), set.Stamp(first), set.Stamp(second.Add(time.Nanosecond)),
	}

	assert.Empty(t, stamps[0])
	assert.NotEmpty(t, stamps[1])
	assert.NotEqual(t, stamps[1], stamps[2], "two dates of one wrapped count are two steps")
	assert.True(t, strings.HasPrefix(stamps[1], "~"))
}
