package usage_test

import (
	"slices"
	"strconv"
	"sync"
	"sync/atomic"
	"testing"
	"time"

	"github.com/stretchr/testify/assert"
	"github.com/stretchr/testify/require"

	"github.com/blackbirdworks/semaphore/internal/relay/service/usage"
	"github.com/blackbirdworks/semaphore/modules/core/clock"
	"github.com/blackbirdworks/semaphore/modules/core/testhelpers/clocktest"
)

// usageLayout is the documented layout of the instants of a usage record: RFC 3339 in UTC, to the millisecond.
const usageLayout = "2006-01-02T15:04:05.000Z07:00"

// The keys of the counts of the flags a, b and c of the flag set s.
const (
	keyA = "s/a"
	keyB = "s/b"
	keyC = "s/c"
)

// stepClock is a clock the test sets: nothing reads the wall clock.
type stepClock struct{ ns atomic.Int64 }

func TestMain(m *testing.M) {
	clocktest.Freeze()
	m.Run()
}

func (c *stepClock) Now() time.Time { return time.Unix(0, c.ns.Load()).UTC() }

func (c *stepClock) Set(at time.Time) { c.ns.Store(at.UnixNano()) }

func (c *stepClock) Advance(d time.Duration) { c.ns.Add(int64(d)) }

// epoch is the start of the first window of the tests: the static instant of the package.
func epoch() time.Time { return clocktest.Instant() }

// stamp is the text of an instant of a usage record.
func stamp(at time.Time) string { return at.UTC().Format(usageLayout) }

func newLedger(tb testing.TB) (*usage.Ledger, *stepClock) {
	tb.Helper()

	clk := &stepClock{}
	clk.Set(epoch())

	ledger := usage.NewLedger(clk.Now)
	ledger.SetEnabled(true)

	return ledger, clk
}

func counts(recs []usage.Record) map[string]int64 {
	out := make(map[string]int64, len(recs))
	for _, rec := range recs {
		name := rec.FlagSet + "/" + rec.Key
		if _, again := out[name]; again {
			panic("a drain returned two records for " + name)
		}

		out[name] = rec.Count
	}

	return out
}

func names(keys ...string) []string { return keys }

func TestSet_CountList(t *testing.T) {
	t.Parallel()

	held := names("a", "b", "c")

	many := make([]string, 0, 200)
	for i := range 100 {
		many = append(many, "k"+string(rune('A'+i%26))+string(rune('a'+i/26)))
	}

	tests := []struct {
		want  map[string]int64
		name  string
		held  []string
		asked []string
	}{
		{name: "named flags count once", held: held, asked: names("a", "b"), want: map[string]int64{keyA: 1, keyB: 1}},
		{
			name: "a name given twice counts once", held: held, asked: names("a", "a", "b", "a"),
			want: map[string]int64{keyA: 1, keyB: 1},
		},
		{name: "unknown names are not usage", held: held, asked: names("nope", "a"), want: map[string]int64{keyA: 1}},
		{name: "only unknown names", held: held, asked: names("nope"), want: map[string]int64{}},
		{
			name:  "an empty list is every flag",
			held:  held,
			asked: nil,
			want:  map[string]int64{keyA: 1, keyB: 1, keyC: 1},
		},
		{
			name:  "a long list with repeats",
			held:  append(slices.Clone(many), "x"),
			asked: slices.Concat(many, many, names("x")),
			want: func() map[string]int64 {
				out := map[string]int64{"s/x": 1}
				for _, key := range many {
					out["s/"+key] = 1
				}

				return out
			}(),
		},
	}

	for _, tt := range tests {
		t.Run(tt.name, func(t *testing.T) {
			t.Parallel()

			ledger, _ := newLedger(t)
			set := ledger.Retain("s", len(tt.held), slices.Values(tt.held))

			set.CountList(tt.asked)

			assert.Equal(t, tt.want, counts(ledger.Drain(epoch().Add(time.Minute))))
		})
	}
}

func TestSet_Count(t *testing.T) {
	t.Parallel()

	ledger, clk := newLedger(t)
	set := ledger.Retain("s", 2, slices.Values(names("a", "b")))

	clk.Set(epoch().Add(5 * time.Second))
	set.Count("a")
	set.Count("nope") // a missing flag is not usage: the records below hold no row for it

	clk.Set(epoch().Add(9 * time.Second))
	set.Count("a")

	recs := ledger.Drain(epoch().Add(time.Minute))
	require.Len(t, recs, 1)
	assert.Equal(t, usage.Record{
		FlagSet: "s", Key: "a", Count: 2, Last: epoch().Add(9 * time.Second), Start: epoch(),
		End: epoch().Add(time.Minute),
	}, recs[0])

	assert.Empty(t, ledger.Drain(epoch().Add(2*time.Minute)), "a flag not used in the window has no record")
}

// drainWhileCounting drains until done is closed and once more after it. It returns the answers the records counted and
// the records whose last use is older than the newest answer they count, for a clock that gave the window its first
// instant and then one instant to each answer, ticks being the last one given.
func drainWhileCounting(ledger *usage.Ledger, ticks *atomic.Int64, done <-chan struct{}) (int64, []usage.Record) {
	var (
		counted int64
		early   []usage.Record
	)

	for running := true; running; {
		select {
		case <-done:
			running = false
		default:
		}

		for _, rec := range ledger.Drain(epoch().Add(time.Duration(ticks.Load()))) {
			counted += rec.Count

			newest := epoch().Add(time.Duration(counted + 1))
			if rec.Last.Before(newest) && rec.Last.Before(rec.End) {
				early = append(early, rec)
			}
		}
	}

	return counted, early
}

// A drain that runs while answers are counted reports a last use that is not older than the newest answer it counted.
// The clock gives each answer its own instant and one goroutine counts, so the instant of the newest answer of a record
// follows from the counts of the records up to it.
func TestLedger_DrainReportsTheTimeOfTheAnswersItCounts(t *testing.T) {
	t.Parallel()

	const answers = 100_000

	tests := []struct {
		count func(set *usage.Set)
		name  string
	}{
		{name: "one flag", count: func(set *usage.Set) { set.Count("a") }},
		{name: "a list of flags", count: func(set *usage.Set) { set.CountList(names("a")) }},
	}

	for _, tt := range tests {
		t.Run(tt.name, func(t *testing.T) {
			t.Parallel()

			var ticks atomic.Int64

			ledger := usage.NewLedger(func() time.Time { return epoch().Add(time.Duration(ticks.Add(1))) })
			ledger.SetEnabled(true) // the first instant of the clock starts the window

			set := ledger.Retain("s", 1, slices.Values(names("a")))
			done := make(chan struct{})

			go func() {
				defer close(done)

				for range answers {
					tt.count(set)
				}
			}()

			counted, early := drainWhileCounting(ledger, &ticks, done)

			assert.Equal(t, int64(answers), counted)
			assert.Empty(t, early, "records with a last use older than an answer they count")
		})
	}
}

func TestSet_CountAll(t *testing.T) {
	t.Parallel()

	ledger, clk := newLedger(t)
	set := ledger.Retain("s", 3, slices.Values(names("a", "b", "c")))

	clk.Set(epoch().Add(time.Second))
	set.CountAll()
	clk.Set(epoch().Add(2 * time.Second))
	set.CountAll()
	set.Count("b")

	recs := ledger.Drain(epoch().Add(time.Minute))
	assert.Equal(t, map[string]int64{keyA: 2, keyB: 3, keyC: 2}, counts(recs))

	for _, rec := range recs {
		assert.Equal(t, epoch().Add(2*time.Second), rec.Last, rec.Key)
	}
}

func TestLedger_Disabled(t *testing.T) {
	t.Parallel()

	ledger := usage.NewLedger(nil)
	set := ledger.Retain("s", 1, slices.Values(names("a")))

	set.Count("a")
	set.CountList(names("a"))
	set.CountAll()

	assert.Empty(t, ledger.Drain(epoch()), "nothing is counted while no exporter takes the records")
	assert.Zero(t, ledger.Stats().Pending)
	assert.False(t, ledger.Enabled())
}

func TestLedger_NilCountsNothing(t *testing.T) {
	t.Parallel()

	var (
		ledger *usage.Ledger
		set    *usage.Set
	)

	ledger.SetEnabled(true)
	assert.Nil(t, ledger.Retain("s", 1, slices.Values(names("a"))))
	set.Count("a")
	assert.False(t, set.Holds("a"))
	assert.Zero(t, set.Len())

	set.CountList(names("a"))
	set.CountAll()
	set.Release()
	ledger.Defer(&usage.Record{})
	ledger.Ended(1)

	assert.Nil(t, ledger.Drain(epoch()))
	assert.Equal(t, usage.Stats{}, ledger.Stats())
	assert.False(t, ledger.Enabled())
}

func TestLedger_ReloadKeepsCountsOfRemovedFlags(t *testing.T) {
	t.Parallel()

	ledger, clk := newLedger(t)
	oldSet := ledger.Retain("s", 2, slices.Values(names("keep", "gone")))

	clk.Set(epoch().Add(time.Second))
	oldSet.CountList(names("keep", "gone"))

	// the generation is replaced: the new one holds one flag of the old one and a new flag
	newSet := ledger.Retain("s", 2, slices.Values(names("keep", "fresh")))

	oldSet.Release()

	clk.Set(epoch().Add(2 * time.Second))
	newSet.CountList(names("keep", "fresh", "gone"))

	assert.Equal(
		t,
		map[string]int64{"s/keep": 2, "s/gone": 1, "s/fresh": 1},
		counts(ledger.Drain(epoch().Add(time.Minute))),
	)

	// a removed flag has its record once, then it leaves the ledger
	assert.Equal(t, 3, ledger.Stats().Flags)
	assert.Empty(t, ledger.Drain(epoch().Add(2*time.Minute)))
	assert.Empty(t, ledger.Drain(epoch().Add(3*time.Minute)))
	assert.Equal(t, 2, ledger.Stats().Flags, "the flags of the live generation stay")
}

func TestLedger_ReleasedSetFoldsWholeAnswers(t *testing.T) {
	t.Parallel()

	ledger, _ := newLedger(t)
	oldSet := ledger.Retain("s", 2, slices.Values(names("a", "b")))

	oldSet.CountAll()
	oldSet.Release()
	oldSet.CountAll() // a request that began before the swap answers after it

	assert.Equal(t, map[string]int64{keyA: 2, keyB: 2}, counts(ledger.Drain(epoch().Add(time.Minute))))

	// a late answer after the last fold goes to the flags at once
	oldSet.CountAll()
	assert.Equal(t, map[string]int64{keyA: 1, keyB: 1}, counts(ledger.Drain(epoch().Add(2*time.Minute))))
}

func TestLedger_ReleaseWhileDisabledForgetsTheFlags(t *testing.T) {
	t.Parallel()

	ledger := usage.NewLedger(nil)
	set := ledger.Retain("s", 2, slices.Values(names("a", "b")))

	assert.Equal(t, 2, ledger.Stats().Flags)
	set.Release()
	set.Release()
	assert.Zero(t, ledger.Stats().Flags, "nothing is counted: nothing waits")
}

func TestLedger_DeferCarriesTheCountAndTheWindow(t *testing.T) {
	t.Parallel()

	ledger, clk := newLedger(t)
	set := ledger.Retain("s", 1, slices.Values(names("a")))

	clk.Set(epoch().Add(10 * time.Second))
	set.CountList(names("a"))
	set.CountList(names("a"))

	first := ledger.Drain(epoch().Add(time.Minute))
	require.Len(t, first, 1)

	// the exporters refuse the record: its count comes back
	ledger.Defer(&first[0])
	ledger.Ended(0)

	clk.Set(epoch().Add(70 * time.Second))
	set.CountList(names("a"))

	second := ledger.Drain(epoch().Add(2 * time.Minute))
	require.Len(t, second, 1)
	assert.Equal(t, int64(3), second[0].Count)
	assert.Equal(t, epoch().Add(70*time.Second), second[0].Last)
	assert.Equal(t, epoch(), second[0].Start, "the window of the carried count starts where its first window did")

	assert.Equal(t, usage.Stats{Flags: 1, Drains: 1, Deferred: 1, Enabled: true}, ledger.Stats())

	ledger.Ended(1)
	assert.Equal(t, int64(1), ledger.Stats().Queued)
}

func TestLedger_DeferOfAFlagThatLeft(t *testing.T) {
	t.Parallel()

	ledger, _ := newLedger(t)
	ledger.Defer(&usage.Record{FlagSet: "s", Key: "gone", Count: 4, Last: epoch(), Start: epoch()})

	assert.Equal(t, map[string]int64{"s/gone": 4}, counts(ledger.Drain(epoch().Add(time.Minute))))
	assert.Empty(t, ledger.Drain(epoch().Add(2*time.Minute)))
	assert.Empty(t, ledger.Drain(epoch().Add(3*time.Minute)))
	assert.Zero(t, ledger.Stats().Flags)
}

func TestLedger_StatsPending(t *testing.T) {
	t.Parallel()

	ledger, _ := newLedger(t)
	set := ledger.Retain("s", 3, slices.Values(names("a", "b", "c")))

	assert.Equal(t, usage.Stats{Flags: 3, Enabled: true}, ledger.Stats())

	set.Count("a")
	assert.Equal(t, 1, ledger.Stats().Pending)

	set.CountAll()
	assert.Equal(t, 3, ledger.Stats().Pending)

	ledger.Drain(epoch().Add(time.Minute))
	assert.Zero(t, ledger.Stats().Pending)
}

func TestLedger_TwoFlagSetsAreIndependent(t *testing.T) {
	t.Parallel()

	ledger, _ := newLedger(t)
	left := ledger.Retain("left", 1, slices.Values(names("a")))
	right := ledger.Retain("right", 1, slices.Values(names("a")))

	left.CountAll()
	left.CountAll()
	right.Count("a")

	recs := ledger.Drain(epoch().Add(time.Minute))
	assert.Equal(t, map[string]int64{"left/a": 2, "right/a": 1}, counts(recs))
	assert.Equal(t, "left", recs[0].FlagSet, "sorted by flag set")
}

func TestRecord_Event(t *testing.T) {
	t.Parallel()

	zone := time.FixedZone("far", 5*3600+1800)
	rec := usage.Record{
		FlagSet: "s", Key: "a", Count: 7, Last: epoch().Add(42 * time.Second).In(zone), Start: epoch().In(zone),
		End: epoch().Add(time.Minute).In(zone),
	}

	event := rec.Event()

	assert.Equal(t, "usage", event.Kind)
	assert.Equal(t, "s", event.FlagSet)
	assert.Equal(t, "a", event.Key)
	assert.Equal(t, int64(7), event.Count)
	assert.Equal(t, stamp(epoch().Add(42*time.Second)), event.LastUsed, "UTC whatever the zone of the clock")
	assert.Equal(t, stamp(epoch()), event.WindowStart)
	assert.Equal(t, stamp(epoch().Add(time.Minute)), event.WindowEnd)
	assert.Equal(t, epoch().Add(time.Minute).Unix(), event.CreationDate)
}

// serveAnswer counts the answer of the kind that the i-th request of a worker makes: every flag, two flags, or one.
func serveAnswer(set *usage.Set, keys []string, kind, i int) {
	switch kind {
	case 0:
		set.CountAll()
	case 1:
		set.CountList(keys[:2])
	default:
		set.Count(keys[i%len(keys)])
	}
}

// wantAnswer adds what serveAnswer must have counted to the totals.
func wantAnswer(want map[string]int64, keys []string, kind, i int) {
	switch kind {
	case 0:
		for _, key := range keys {
			want[key]++
		}
	case 1:
		want[keys[0]]++
		want[keys[1]]++
	default:
		want[keys[i%len(keys)]]++
	}
}

// Many requests count while windows end: the counts of all the windows add up to the number of answers, whatever the
// moment of the swaps (race detector on).
func TestLedger_ConcurrentCountsAndDrains(t *testing.T) {
	t.Parallel()

	const (
		workers   = 8
		perWorker = 4000
		flags     = 5
		kinds     = 3
	)

	keys := make([]string, flags)
	for i := range keys {
		keys[i] = "f" + strconv.Itoa(i)
	}

	ledger, clk := newLedger(t)
	set := ledger.Retain("s", flags, slices.Values(keys))

	var (
		total   = map[string]int64{}
		totalMu sync.Mutex
		serving sync.WaitGroup
		drains  sync.WaitGroup
		done    = make(chan struct{})
	)

	collect := func(recs []usage.Record) {
		totalMu.Lock()
		defer totalMu.Unlock()

		for _, rec := range recs {
			total[rec.Key] += rec.Count
		}
	}

	drains.Go(func() {
		for {
			select {
			case <-done:
				return
			default:
				clk.Advance(time.Second)
				collect(ledger.Drain(clk.Now()))
			}
		}
	})

	for worker := range workers {
		serving.Go(func() {
			for i := range perWorker {
				serveAnswer(set, keys, (worker+i)%kinds, i)
			}
		})
	}

	serving.Wait()
	close(done)
	drains.Wait()

	// the reload while answers are in flight: release the set, then end the windows
	set.Release()
	collect(ledger.Drain(clk.Now()))
	collect(ledger.Drain(clk.Now()))

	want := map[string]int64{}

	for worker := range workers {
		for i := range perWorker {
			wantAnswer(want, keys, (worker+i)%kinds, i)
		}
	}

	assert.Equal(t, want, total, "no answer is lost and none is counted twice across the swaps of the windows")
}

// The length of a window is elapsed time and its dates are stamps: when the system clock is set back an hour while a
// minute passes, the window still ends a minute after it started, and the last use is inside it.
func TestLedger_Drain_SteppedSystemClock(t *testing.T) {
	t.Parallel()

	clocktest.Isolated(t, func(t *testing.T, control *clocktest.Control) {
		t.Helper()

		ledger := usage.NewLedger(nil)
		ledger.SetEnabled(true)

		set := ledger.Retain("s", 1, slices.Values(names("a")))
		start := clock.Now()

		control.StepWall(-time.Hour)
		control.StepElapsed(time.Minute)
		set.Count("a")

		recs := ledger.Drain(clock.Now())
		require.Len(t, recs, 1)

		assert.Equal(t, start, recs[0].Start)
		assert.Equal(t, start.Add(time.Minute), recs[0].End, "windowEnd = windowStart + elapsed")
		assert.False(t, recs[0].Last.Before(recs[0].Start), "last use held inside the window")
		assert.False(t, recs[0].Last.After(recs[0].End))
	})
}

// A request that began before a flag was removed, and counts after the flag came back with a slot of its own, adds to
// the live slot: the count is not lost, and neither is a second late count.
func TestSet_Count_LateCountOfAPrunedSlot(t *testing.T) {
	t.Parallel()

	ledger, clk := newLedger(t)

	old := ledger.Retain("s", 1, slices.Values(names("x")))
	old.Release()

	// two windows pass with no count: the slot of the removed flag is pruned
	ledger.Drain(clk.Now())
	ledger.Drain(clk.Now())
	assert.Zero(t, ledger.Stats().Flags)

	back := ledger.Retain("s", 1, slices.Values(names("x")))
	require.True(t, back.Holds("x"))
	require.Equal(t, 1, back.Len())

	clk.Advance(time.Second)
	old.Count("x") // a request that still holds the old generation
	old.Count("x")
	back.Count("x")

	recs := ledger.Drain(clk.Now())
	assert.Equal(t, map[string]int64{"s/x": 3}, counts(recs))
	require.Len(t, recs, 1)
	assert.Equal(t, clk.Now(), recs[0].Last)
}

// The last use never goes back: an answer that was stamped earlier and finished later does not replace a later stamp.
func TestSet_Count_KeepsTheLatestUse(t *testing.T) {
	t.Parallel()

	ledger, clk := newLedger(t)
	set := ledger.Retain("s", 1, slices.Values(names("a")))

	clk.Advance(20 * time.Second)
	set.Count("a")
	clk.Advance(-10 * time.Second)
	set.Count("a")
	set.CountAll()

	clk.Advance(time.Minute)

	recs := ledger.Drain(clk.Now())
	require.Len(t, recs, 1)
	assert.Equal(t, int64(3), recs[0].Count)
	assert.Equal(t, epoch().Add(20*time.Second), recs[0].Last)
}

// Counts made before the counting was turned off wait for the next drain, in the window they were made in: turning
// it on again does not start a new window for them.
func TestLedger_TurnedOffAndOn(t *testing.T) {
	t.Parallel()

	tests := []struct {
		wantStart time.Time
		name      string
		wantCount int64
		countFlag bool
	}{
		{name: "a count is pending", countFlag: true, wantStart: epoch(), wantCount: 1},
		{name: "nothing is pending", wantStart: epoch().Add(10*time.Second + time.Hour + time.Minute)},
	}

	for _, tt := range tests {
		t.Run(tt.name, func(t *testing.T) {
			t.Parallel()

			ledger, clk := newLedger(t)
			set := ledger.Retain("s", 1, slices.Values(names("a")))

			clk.Advance(10 * time.Second)

			if tt.countFlag {
				set.Count("a")
			}

			ledger.SetEnabled(false)
			assert.False(t, ledger.Enabled())

			clk.Advance(time.Hour)
			ledger.SetEnabled(true)
			clk.Advance(time.Minute)

			recs := ledger.Drain(clk.Now())
			if tt.wantCount == 0 {
				assert.Empty(t, recs)

				// the window of the next drain starts where this one ended
				set.Count("a")
				clk.Advance(time.Second)

				next := ledger.Drain(clk.Now())
				require.Len(t, next, 1)
				assert.Equal(t, tt.wantStart, next[0].Start)

				return
			}

			require.Len(t, recs, 1)
			assert.Equal(t, tt.wantCount, recs[0].Count)
			assert.Equal(t, tt.wantStart, recs[0].Start)
			assert.Equal(t, epoch().Add(10*time.Second), recs[0].Last, "the last use is the one of the answer")
		})
	}
}

// A set released while the counting is off still hands the answers it counted as a whole to the next drain.
func TestSet_Release_WhileTurnedOffKeepsTheWholeSetCount(t *testing.T) {
	t.Parallel()

	ledger, clk := newLedger(t)
	set := ledger.Retain("s", 2, slices.Values(names("a", "b")))

	set.CountAll()
	ledger.SetEnabled(false)
	set.Release()
	ledger.SetEnabled(true)

	clk.Advance(time.Minute)
	assert.Equal(t, map[string]int64{keyA: 1, keyB: 1}, counts(ledger.Drain(clk.Now())))
}

// A request that passed the enabled check and adds after the counting was turned off and the set released finds its
// slot marked and puts it back: its count is not lost.
func TestSet_Count_InFlightWhileTurnedOffAndReleased(t *testing.T) {
	t.Parallel()

	ledger, clk := newLedger(t)
	set := ledger.Retain("s", 1, slices.Values(names("a")))

	ledger.SetEnabled(false)
	set.Release()
	assert.Zero(t, ledger.Stats().Flags, "an empty slot of a released set goes")

	ledger.SetEnabled(true)
	// the same set counts again (the request that began before the release)
	set.Count("a")

	clk.Advance(time.Minute)
	assert.Equal(t, map[string]int64{keyA: 1}, counts(ledger.Drain(clk.Now())))
}

// BenchmarkLedger_Retain is the cost of one view build for a flag set of 1000 flags that an earlier generation holds
// (the flags keep their slots): with counting off, and on. It reports only.
func BenchmarkLedger_Retain(b *testing.B) {
	const (
		flags      = 1000
		drainEvery = 64
	)

	keys := make([]string, flags)
	for i := range keys {
		keys[i] = "flag-" + strconv.Itoa(i)
	}

	for _, enabled := range []bool{false, true} {
		b.Run("enabled="+strconv.FormatBool(enabled), func(b *testing.B) {
			ledger := usage.NewLedger(clock.Now)
			ledger.SetEnabled(enabled)

			earlier := ledger.Retain("tenant", flags, slices.Values(keys))
			defer earlier.Release()

			b.ReportAllocs()

			// counting on keeps each released generation until a drain: the drain runs outside the timed region, every
			// drainEvery builds, so that the memory does not grow with the number of iterations
			builds := 0

			for b.Loop() {
				ledger.Retain("tenant", flags, slices.Values(keys)).Release()

				builds++
				if enabled && builds%drainEvery == 0 {
					b.StopTimer()
					ledger.Drain(clock.Now())
					b.StartTimer()
				}
			}
		})
	}
}
