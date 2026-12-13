package deltaset_test

import (
	"testing"
	"time"

	"github.com/stretchr/testify/assert"
	"github.com/stretchr/testify/require"

	"github.com/blackbirdworks/semaphore/internal/relay/flagsource/objectstore/storekit/deltaset"
)

func TestSet_Plan(t *testing.T) {
	t.Parallel()

	tests := []struct {
		prepare    func(set *deltaset.Set, clk *elapsed)
		name       string
		mode       deltaset.Mode
		wantReason deltaset.Reason
		wantSince  int64
	}{
		{name: "first pass", mode: deltaset.CountMode, wantReason: deltaset.ReasonFirst},
		{
			name: "delta reaches back by the overlap from the mark", mode: deltaset.CountMode,
			prepare:   func(set *deltaset.Set, _ *elapsed) { set.Full(counted(1, item("a", 10*minute, 0, "{}"))) },
			wantSince: 8 * minute,
		},
		{
			name: "since never below zero", mode: deltaset.CountMode,
			prepare: func(set *deltaset.Set, _ *elapsed) { set.Full(counted(1, item("a", minute, 0, "{}"))) },
		},
		{
			name: "backstop", mode: deltaset.CountMode, wantReason: deltaset.ReasonBackstop,
			prepare: func(set *deltaset.Set, clk *elapsed) {
				set.Full(counted(1, item("a", minute, 0, "{}")))
				clk.advance(deltaset.DefaultBackstopEvery)
			},
		},
		{
			name: "elapsed source going back is due", mode: deltaset.CountMode, wantReason: deltaset.ReasonBackstop,
			prepare: func(set *deltaset.Set, clk *elapsed) {
				clk.advance(time.Hour)
				set.Plan()
				set.Full(counted(1, item("a", minute, 0, "{}")))
				clk.advance(-time.Minute)
			},
		},
		{
			name: "count mode has no reconcile", mode: deltaset.CountMode,
			prepare: func(set *deltaset.Set, clk *elapsed) {
				set.Full(counted(1, item("a", minute, 0, "{}")))
				clk.advance(deltaset.DefaultReconcileEvery)
			},
		},
		{
			name: "tombstone mode reconcile", mode: deltaset.TombstoneMode, wantReason: deltaset.ReasonReconcile,
			prepare: func(set *deltaset.Set, clk *elapsed) {
				set.Full(read(item("a", minute, 0, "{}")))
				clk.advance(deltaset.DefaultReconcileEvery)
			},
		},
		{
			name: "mismatch forces a full read", mode: deltaset.CountMode, wantReason: deltaset.ReasonMismatch,
			prepare: func(set *deltaset.Set, _ *elapsed) {
				set.Full(counted(1, item("a", minute, 0, "{}")))
				set.Delta(counted(5))
			},
		},
		{
			name: "an item without update time makes every pass full", mode: deltaset.TombstoneMode,
			wantReason: deltaset.ReasonNoUpdateTime,
			prepare: func(set *deltaset.Set, _ *elapsed) {
				set.Full(read(item("a", 0, 0, "{}")))
			},
		},
		{
			name: "a negative update time counts as none", mode: deltaset.TombstoneMode,
			wantReason: deltaset.ReasonNoUpdateTime,
			prepare: func(set *deltaset.Set, _ *elapsed) {
				set.Full(read(item("a", -5, 0, "{}")))
			},
		},
		{
			name: "a tombstone without update time is not an item without one", mode: deltaset.TombstoneMode,
			prepare: func(set *deltaset.Set, _ *elapsed) {
				set.Full(read(item("a", minute, 0, "{}"), tomb("b", 0)))
			},
		},
		{
			name: "a full read never completed is planned again", mode: deltaset.CountMode,
			wantReason: deltaset.ReasonBackstop,
			prepare: func(set *deltaset.Set, clk *elapsed) {
				set.Full(counted(1, item("a", minute, 0, "{}")))
				clk.advance(deltaset.DefaultBackstopEvery)
				assert.True(t, set.Plan().Full)
				clk.advance(time.Minute)
			},
		},
	}

	for _, tt := range tests {
		t.Run(tt.name, func(t *testing.T) {
			t.Parallel()

			set, clk := newSet(t, tt.mode)
			if tt.prepare != nil {
				tt.prepare(set, clk)
			}

			plan := set.Plan()
			assert.Equal(t, tt.wantReason, plan.Reason)
			assert.Equal(t, tt.wantReason != deltaset.ReasonNone, plan.Full)
			assert.Equal(t, tt.wantSince, plan.Since)
		})
	}
}

func TestSet_Plan_FullTimerStartsWhenPlanned(t *testing.T) {
	t.Parallel()

	set, clk := newSet(t, deltaset.CountMode)
	set.Full(counted(0))
	clk.advance(deltaset.DefaultBackstopEvery)
	require.True(t, set.Plan().Full)

	// the read takes a minute, then commits: the next full is due an interval after the PLAN
	clk.advance(time.Minute)
	set.Full(counted(0))
	assert.Equal(t, deltaset.DefaultBackstopEvery, set.Stats().LastFullElapsed)
	assert.Equal(t, deltaset.ReasonBackstop, set.Stats().LastFullReason)

	clk.advance(deltaset.DefaultBackstopEvery - time.Minute)
	assert.True(t, set.Plan().Full)
}

func TestReason_String(t *testing.T) {
	t.Parallel()

	for r, want := range map[deltaset.Reason]string{
		deltaset.ReasonNone: "none", deltaset.ReasonFirst: "first", deltaset.ReasonMismatch: "mismatch",
		deltaset.ReasonNoUpdateTime: "noUpdateTime", deltaset.ReasonBackstop: "backstop",
		deltaset.ReasonReconcile: "reconcile", deltaset.ReasonNoCount: "noCount", deltaset.Reason(99): "invalid",
		deltaset.ReasonDeltaUnavailable: "deltaUnavailable",
	} {
		assert.Equal(t, want, r.String())
	}
}

func TestSet_Full(t *testing.T) {
	t.Parallel()

	tests := []struct {
		wantDefs    map[string]string
		name        string
		first       []deltaset.Item
		then        []deltaset.Item
		second      []deltaset.Item
		mode        deltaset.Mode
		wantMark    int64
		wantTombs   int
		wantChanged bool
		// settle repeats the second read after the stale grace: a read older than the held state is the state of the
		// store only then (see TestSet_Full_Lagging for what it is before)
		settle bool
	}{
		{
			name: "replaces the held set by the read", mode: deltaset.CountMode,
			first:       []deltaset.Item{item("a", 100, 0, "a1"), item("b", 100, 0, "b1")},
			second:      []deltaset.Item{item("a", 100, 0, "a1"), item("c", 200, 0, "c1")},
			wantDefs:    map[string]string{"a": "a1", "c": "c1"},
			wantChanged: true, wantMark: 200,
		},
		{
			name: "an identical read changes nothing", mode: deltaset.CountMode,
			first:    []deltaset.Item{item("a", 100, 0, "a1")},
			second:   []deltaset.Item{item("a", 100, 0, "a1")},
			wantDefs: map[string]string{"a": "a1"}, wantMark: 100,
		},
		{
			name: "a re-created item under a held tombstone is served", mode: deltaset.TombstoneMode,
			first:    []deltaset.Item{item("a", 100, 0, "a1")},
			then:     []deltaset.Item{tomb("a", 500)},
			second:   []deltaset.Item{item("a", 450, 0, "a2")},
			wantDefs: map[string]string{"a": "a2"}, wantChanged: true, wantMark: 450,
			settle: true,
		},
		{
			name: "a re-created item without update time is served", mode: deltaset.TombstoneMode,
			first:    []deltaset.Item{item("a", 100, 0, "a1")},
			then:     []deltaset.Item{tomb("a", 500)},
			second:   []deltaset.Item{item("a", 0, 0, "a2")},
			wantDefs: map[string]string{"a": "a2"}, wantChanged: true,
		},
		{
			name: "content restored from a backup is served", mode: deltaset.CountMode,
			first:    []deltaset.Item{item("a", 900, 0, newDef)},
			second:   []deltaset.Item{item("a", 100, 0, "old")},
			wantDefs: map[string]string{"a": "old"}, wantChanged: true, wantMark: 100,
			settle: true,
		},
		{
			name: "the mark is recomputed, not a maximum", mode: deltaset.CountMode,
			first:    []deltaset.Item{item("a", 900, 0, "x"), item("b", 100, 0, "y")},
			second:   []deltaset.Item{item("b", 100, 0, "y")},
			wantDefs: map[string]string{"b": "y"}, wantChanged: true, wantMark: 100,
			settle: true,
		},
		{
			name: "held tombstones are dropped unless the read returns them", mode: deltaset.TombstoneMode,
			first:  []deltaset.Item{item("a", 100, 0, "a1"), item("b", 100, 0, "b1")},
			then:   []deltaset.Item{tomb("a", 200), tomb("b", 200)},
			second: []deltaset.Item{tomb("b", 200)}, wantDefs: map[string]string{}, wantMark: 200, wantTombs: 1,
		},
		{
			name: "an item without update time is served", mode: deltaset.TombstoneMode,
			second:   []deltaset.Item{item("a", 0, 0, "a1")},
			wantDefs: map[string]string{"a": "a1"}, wantChanged: true,
		},
	}

	for _, tt := range tests {
		t.Run(tt.name, func(t *testing.T) {
			t.Parallel()

			set, clk := newSet(t, tt.mode)
			set.Full(read(tt.first...))

			if tt.then != nil {
				require.Equal(t, deltaset.Committed, set.Delta(read(tt.then...)).Outcome)
			}

			res := set.Full(read(tt.second...))

			if tt.settle {
				clk.advance(deltaset.DefaultStaleGrace)

				res = set.Full(read(tt.second...))
			}

			assert.Equal(t, deltaset.Committed, res.Outcome)
			assert.Equal(t, tt.wantChanged, res.Changed)
			assert.Equal(t, tt.wantDefs, defs(set))
			assert.Equal(t, tt.wantMark, set.Stats().HighWater)
			assert.Equal(t, tt.wantTombs, set.Stats().HeldTombstones)
		})
	}
}

func TestSet_Delta_ApplyRule(t *testing.T) {
	t.Parallel()

	tests := []struct {
		wantDefs    map[string]string
		name        string
		held        deltaset.Item
		change      deltaset.Item
		wantChanged bool
	}{
		{name: "greater update time", held: item("a", 100, 0, "old"), change: item("a", 200, 0, newDef),
			wantDefs: map[string]string{"a": newDef}, wantChanged: true},
		{name: "older is refused", held: item("a", 200, 0, newDef), change: item("a", 100, 0, "old"),
			wantDefs: map[string]string{"a": newDef}},
		{name: "greater revision", held: item("a", 100, 1, "old"), change: item("a", 100, 2, newDef),
			wantDefs: map[string]string{"a": newDef}, wantChanged: true},
		{name: "lower revision is refused", held: item("a", 100, 2, newDef), change: item("a", 100, 1, "old"),
			wantDefs: map[string]string{"a": newDef}},
		{name: "identical is no change", held: item("a", 100, 1, "same"), change: item("a", 100, 1, "same"),
			wantDefs: map[string]string{"a": "same"}},
		{name: "equal version, other bytes replaces", held: item("a", 100, 0, "one"), change: item("a", 100, 0, "two"),
			wantDefs: map[string]string{"a": "two"}, wantChanged: true},
		{name: "a tombstone wins a tie", held: item("a", 100, 0, "one"), change: tomb("a", 100),
			wantDefs: map[string]string{}, wantChanged: true},
		{name: "a live item loses a tie to a held tombstone", held: tomb("a", 100), change: item("a", 100, 0, "one"),
			wantDefs: map[string]string{}},
		{name: "an older tombstone is refused", held: item("a", 200, 0, "one"), change: tomb("a", 100),
			wantDefs: map[string]string{"a": "one"}},
		// a writer whose clock is behind that of the deleter re-creates the item below the tombstone: the delta refuses
		// it and a full read serves it (the limit in the package doc, and what the wild writers of the model hit)
		{name: "a live item below a held tombstone is refused until a full read", held: tomb("a", 200),
			change: item("a", 150, 0, "recreated"), wantDefs: map[string]string{}},
		{name: "a newer item replaces a tombstone", held: tomb("a", 100), change: item("a", 200, 0, "two"),
			wantDefs: map[string]string{"a": "two"}, wantChanged: true},
	}

	for _, tt := range tests {
		for _, mode := range []deltaset.Mode{deltaset.CountMode, deltaset.TombstoneMode} {
			t.Run(tt.name+"/"+mode.String(), func(t *testing.T) {
				t.Parallel()

				set, _ := newSet(t, mode)
				set.Full(counted(len(defsOf(tt.held)), tt.held))

				res := set.Delta(counted(len(tt.wantDefs), tt.change))
				require.Equal(t, deltaset.Committed, res.Outcome)
				assert.Equal(t, tt.wantChanged, res.Changed)
				assert.Equal(t, tt.wantDefs, defs(set))
			})
		}
	}
}

func defsOf(items ...deltaset.Item) []deltaset.Item {
	var out []deltaset.Item

	for _, it := range items {
		if !it.Deleted {
			out = append(out, it)
		}
	}

	return out
}

func TestSet_Delta_BeforeFull(t *testing.T) {
	t.Parallel()

	set, _ := newSet(t, deltaset.CountMode)
	assert.Equal(t, deltaset.NeedFull, set.Delta(counted(1, item("a", 1, 0, "x"))).Outcome)
	assert.Equal(t, deltaset.ReasonFirst, set.Plan().Reason, "the first pass is still the first")
}

func TestSet_Delta_Empty(t *testing.T) {
	t.Parallel()

	set, _ := newSet(t, deltaset.CountMode)
	set.Full(counted(1, item("a", minute, 0, "x")))

	res := set.Delta(counted(1))
	assert.Equal(t, deltaset.Committed, res.Outcome)
	assert.False(t, res.Changed)
	assert.Equal(t, 1, set.Stats().DeltaPasses)
	assert.Equal(t, map[string]string{"a": "x"}, defs(set))
}

func TestSet_Live_Copies(t *testing.T) {
	t.Parallel()

	in := item("a", minute, 0, `{"v":1}`)
	set, _ := newSet(t, deltaset.CountMode)
	set.Full(counted(1, in))

	in.Definition[2] = 'X'
	first := set.Live()
	assert.JSONEq(t, `{"v":1}`, string(first[0].Definition), "the input is copied on the way in")

	first[0].Definition[2] = 'Y'
	assert.JSONEq(t, `{"v":1}`, string(set.Live()[0].Definition), "the output is copied on the way out")
}

func TestSet_Modified(t *testing.T) {
	t.Parallel()

	set, clk := newSet(t, deltaset.CountMode)
	assert.True(t, set.Modified().IsZero())

	set.Full(counted(1, item("a", 5*minute, 0, "x")))
	assert.Equal(t, time.UnixMilli(5*minute).UTC(), set.Modified())

	set.Full(counted(1, item("a", minute, 0, "x")))
	assert.Equal(t, time.UnixMilli(5*minute).UTC(), set.Modified(), "never goes back")
	assert.Equal(t, 5*minute, set.Stats().HighWater, "a read older than the held state keeps the mark")

	clk.advance(deltaset.DefaultStaleGrace)
	set.Full(counted(1, item("a", minute, 0, "x")))
	assert.Equal(t, minute, set.Stats().HighWater, "the state of the store once the grace passed")

	capped := deltaset.Read{Items: []deltaset.Item{item("a", 900*minute, 0, "y")}, Count: 1, HasCount: true,
		StoreNow: 6 * minute, HasStoreNow: true}
	set.Delta(capped)
	assert.Equal(t, time.UnixMilli(5*minute).UTC(), set.Modified(), "never past the store time plus the overlap")
}

func TestSet_Transitions(t *testing.T) {
	t.Parallel()

	set, _ := newSet(t, deltaset.CountMode)

	res := set.Full(counted(2, item("a", minute, 0, "x")))
	assert.True(t, res.Transitions.EnteredUnreconciled)
	assert.Equal(t, 1, set.Stats().CountOffset)

	res = set.Full(counted(1, item("a", minute, 0, "x")))
	assert.True(t, res.Transitions.LeftUnreconciled)
	assert.False(t, set.Stats().Unreconciled)

	res = set.Full(counted(1, item("a", 0, 0, "x")))
	assert.True(t, res.Transitions.WithoutUpdateAppeared)
	assert.Equal(t, 1, set.Stats().ItemsWithoutUpdate)

	res = set.Full(counted(1, item("a", 0, 0, "x")))
	assert.False(t, res.Transitions.WithoutUpdateAppeared, "a state, not a count per read")
	assert.Equal(t, 1, set.Stats().ItemsWithoutUpdate)

	res = set.Full(counted(1, item("a", minute, 0, "x")))
	assert.True(t, res.Transitions.WithoutUpdateCleared)

	res = set.Delta(deltaset.Read{Items: []deltaset.Item{item("a", 900*minute, 0, "x")}, Count: 1, HasCount: true,
		StoreNow: minute, HasStoreNow: true})
	assert.True(t, res.Transitions.FutureAppeared)
	assert.Equal(t, 1, res.FutureItems)
	assert.True(t, set.Stats().FutureSeen)

	res = set.Delta(counted(1))
	assert.True(t, res.Transitions.FutureCleared)
	assert.Equal(t, 1, set.Stats().FutureItems)
}
