package segmentruntime_test

import (
	"context"
	"strconv"
	"sync/atomic"
	"testing"
	"time"

	"github.com/stretchr/testify/assert"
	"github.com/stretchr/testify/require"

	"github.com/blackbirdworks/semaphore/flagspec"
	"github.com/blackbirdworks/semaphore/internal/relay/segmentruntime"
	"github.com/blackbirdworks/semaphore/modules/core/segment"
	"github.com/blackbirdworks/semaphore/modules/core/segment/segmenttest"
)

const (
	segLRUA  = "lru-a"
	segLRUB  = "lru-b"
	lruSmall = "{maxEntries: 1, shards: 1}"
)

// lruDoc is two lookup segments of one connection (so of one resolver) with the given lru lines.
func lruDoc(lruA, lruB string) string {
	def := func(name, lru string) string {
		out := "  - name: " + name + "\n    connection: audiences\n    mode: lookup\n"
		if lru != "" {
			out += "    lru: " + lru + "\n"
		}

		return out
	}

	return segHeader + def(segLRUA, lruA) + def(segLRUB, lruB)
}

// askBoth looks the id up in both segments with one call of the view and returns what the store was asked.
func askBoth(t *testing.T, view *segmentruntime.View, source *segmenttest.MemorySource, id string) int {
	t.Helper()

	before := source.Calls(segmenttest.OpContains)
	lookups := []segment.Lookup{{Segment: segLRUA, ID: id}, {Segment: segLRUB, ID: id}}

	require.NoError(t, view.Contains(t.Context(), lookups))
	assert.Equal(t, segment.Member, lookups[0].State)
	assert.Equal(t, segment.Member, lookups[1].State)

	return source.Calls(segmenttest.OpContains) - before
}

// askOne looks alice up in one segment and returns how many calls the store got.
func askOne(t *testing.T, view *segmentruntime.View, source *segmenttest.MemorySource, name string) int {
	t.Helper()

	before := source.Calls(segmenttest.OpContains)
	lookups := []segment.Lookup{{Segment: name, ID: memberAlice}}

	require.NoError(t, view.Contains(t.Context(), lookups))
	assert.Equal(t, segment.Member, lookups[0].State)

	return source.Calls(segmenttest.OpContains) - before
}

func lruSource() *segmenttest.MemorySource {
	return segmenttest.NewMemorySource(map[string][]string{
		segLRUA: {memberAlice, memberBob}, segLRUB: {memberAlice, memberBob},
	})
}

const lruDisabled = "{enabled: false}"

// Each key of the cache of a lookup segment is the key of its lru, then of segments.lru, then the built-in default; the
// cache of a segment with `enabled: false` is never used.
func TestEnv_LRUPerSegment(t *testing.T) {
	t.Parallel()

	one := 1

	tests := []struct {
		top       *flagspec.LRUSettings
		name      string
		lruA      string
		lruB      string
		wantCallA int // store calls of the second look-up of an id in the first segment
		wantCallB int
	}{
		{name: "both cached by default"},
		{name: "one segment disabled, the other cached", lruA: lruDisabled, wantCallA: 1},
		{name: "both disabled", lruA: lruDisabled, lruB: lruDisabled, wantCallA: 1, wantCallB: 1},
		{name: "enabled is the default", lruA: "{enabled: true}", lruB: "{}"},
		{
			name: "top level settings, a segment disabled", top: &flagspec.LRUSettings{MaxEntries: &one},
			lruB: lruDisabled, wantCallB: 1,
		},
		{name: "disabled wins over the other keys", lruA: "{enabled: false, ttl: 1m}", wantCallA: 1},
	}

	for _, tt := range tests {
		t.Run(tt.name, func(t *testing.T) {
			t.Parallel()

			source := lruSource()
			builder := viewBuilderWith(t, &segmentruntime.Env{Binder: &memBinder{source: source}, LRU: tt.top})
			view := buildAndCommit(t, builder, viewContent(t, lruDoc(tt.lruA, tt.lruB))).
				Runtime.FlagSets["a"].Segments.View
			require.NotNil(t, view)

			assert.Equal(t, 1, askOne(t, view, source, segLRUA))
			assert.Equal(t, 1, askOne(t, view, source, segLRUB))
			assert.Equal(t, tt.wantCallA, askOne(t, view, source, segLRUA))
			assert.Equal(t, tt.wantCallB, askOne(t, view, source, segLRUB))
		})
	}
}

// What a segment runs with, read from its status: every key of the cache, key by key, with the precedence segment, then
// segments.lru, then the built-in default.
func TestEnv_LRUSettingsPerKey(t *testing.T) {
	t.Parallel()

	two, thousand := 2, 1000

	type settings struct {
		ttl, negative time.Duration
		entries       int
		shards        int
		off           bool
	}

	defaults := settings{ttl: 30 * time.Second, negative: 5 * time.Second, entries: 10000, shards: 16}

	tests := []struct {
		top  *flagspec.LRUSettings
		name string
		lru  string
		want settings
	}{
		{name: "the built-in defaults", want: defaults},
		{
			name: "segments.lru gives every key",
			top: &flagspec.LRUSettings{
				TTL: new(
					flagspec.Duration(1 * time.Minute),
				),
				NegativeTTL: new(flagspec.Duration(2 * time.Second)),
				MaxEntries:  &thousand,
				Shards:      &two,
			},
			want: settings{ttl: time.Minute, negative: 2 * time.Second, entries: 1000, shards: 2},
		},
		{
			name: "the segment overrides the negative ttl alone", lru: "{negativeTtl: 9s}",
			want: settings{ttl: defaults.ttl, negative: 9 * time.Second, entries: 10000, shards: 16},
		},
		{
			name: "the segment overrides the shards alone", lru: "{shards: 4}",
			want: settings{ttl: defaults.ttl, negative: defaults.negative, entries: 10000, shards: 4},
		},
		{
			name: "more shards than entries have no effect", lru: "{maxEntries: 3, shards: 100}",
			want: settings{ttl: defaults.ttl, negative: defaults.negative, entries: 3, shards: 3},
		},
		{
			name: "a segment key beats segments.lru, the other keys come from it",
			lru:  "{ttl: 7m}",
			top: &flagspec.LRUSettings{
				TTL:         new(flagspec.Duration(1 * time.Minute)),
				NegativeTTL: new(flagspec.Duration(2 * time.Second)),
				MaxEntries:  &thousand,
			},
			want: settings{ttl: 7 * time.Minute, negative: 2 * time.Second, entries: 1000, shards: 16},
		},
		{name: "disabled", lru: lruDisabled, want: settings{
			ttl: defaults.ttl, negative: defaults.negative, entries: 10000, shards: 16, off: true,
		}},
	}

	for _, tt := range tests {
		t.Run(tt.name, func(t *testing.T) {
			t.Parallel()

			source := lruSource()
			builder := viewBuilderWith(t, &segmentruntime.Env{Binder: &memBinder{source: source}, LRU: tt.top})
			view := buildAndCommit(t, builder, viewContent(t, lruDoc(tt.lru, ""))).
				Runtime.FlagSets["a"].Segments.View

			got := view.LookupStatus()[segLRUA]
			assert.Equal(t, tt.want.ttl, got.TTL)
			assert.Equal(t, tt.want.negative, got.NegativeTTL)
			assert.Equal(t, tt.want.entries, got.MaxEntries)
			assert.Equal(t, tt.want.shards, got.Shards)
			assert.Equal(t, tt.want.off, got.CacheOff)
		})
	}
}

// The size of the cache is exact: a cache of one entry forgets the first id when the second comes.
func TestEnv_LRUMaxEntries(t *testing.T) {
	t.Parallel()

	tests := []struct {
		name      string
		lruA      string
		lruB      string
		wantAgain int // store calls of the look-up of the first id after a second id
	}{
		{name: "an entry of its own", lruA: lruSmall, lruB: lruSmall, wantAgain: 1},
		{name: "one segment small, one large", lruA: lruSmall, wantAgain: 1},
		{name: "default size", wantAgain: 0},
	}

	for _, tt := range tests {
		t.Run(tt.name, func(t *testing.T) {
			t.Parallel()

			source := lruSource()
			builder := viewBuilderWith(t, &segmentruntime.Env{Binder: &memBinder{source: source}})
			view := buildAndCommit(t, builder, viewContent(t, lruDoc(tt.lruA, tt.lruB))).
				Runtime.FlagSets["a"].Segments.View

			askBoth(t, view, source, memberAlice)
			askBoth(t, view, source, memberBob)
			assert.Equal(t, tt.wantAgain, askBoth(t, view, source, memberAlice))
		})
	}
}

// A reload that changes the lru of one segment rebuilds the cache of that segment alone: the other keeps its entries.
func TestEnv_LRUReloadRebuildsOneSegment(t *testing.T) {
	t.Parallel()

	tests := []struct {
		name      string
		next      string
		wantCallA int // store calls of the look-up of the warm id in the first segment after the reload
		wantCallB int
	}{
		{name: "nothing changed", next: lruDoc("{ttl: 1m}", "{ttl: 1m}")},
		{name: "the first segment's ttl changed", next: lruDoc("{ttl: 2m}", "{ttl: 1m}"), wantCallA: 1},
		{
			name: "the second segment's size changed",
			next: lruDoc("{ttl: 1m}", "{ttl: 1m, maxEntries: 5}"), wantCallB: 1,
		},
		{name: "the first segment disabled", next: lruDoc(lruDisabled, "{ttl: 1m}"), wantCallA: 1},
		{name: "the first segment's lru left out", next: lruDoc("", "{ttl: 1m}"), wantCallA: 1},
	}

	for _, tt := range tests {
		t.Run(tt.name, func(t *testing.T) {
			t.Parallel()

			source := lruSource()
			builder := viewBuilderWith(t, &segmentruntime.Env{Binder: &memBinder{source: source}})

			first := buildAndCommit(t, builder, viewContent(t, lruDoc("{ttl: 1m}", "{ttl: 1m}")))
			askOne(t, first.Runtime.FlagSets["a"].Segments.View, source, segLRUA)
			askOne(t, first.Runtime.FlagSets["a"].Segments.View, source, segLRUB)

			next := buildAndCommit(t, builder, revisionContent(t, 2, tt.next))
			view := next.Runtime.FlagSets["a"].Segments.View

			assert.Equal(t, tt.wantCallA, askOne(t, view, source, segLRUA))
			assert.Equal(t, tt.wantCallB, askOne(t, view, source, segLRUB))
		})
	}
}

// failsAfter is a context whose Err reports an error from the n-th call: a build that stops at a later step.
type failsAfter struct {
	calls atomic.Int64
	limit int64
}

func (*failsAfter) Deadline() (time.Time, bool) { return time.Time{}, false }

func (*failsAfter) Done() <-chan struct{} { return nil }

func (*failsAfter) Value(any) any { return nil }

func (c *failsAfter) Err() error {
	if c.calls.Add(1) > c.limit {
		return context.Canceled
	}

	return nil
}

// A generation that is built and not committed (or whose build stops at the first steps, where the context is looked
// at; later failures are in TestLifetime_ACandidateThatStopsAfterThePrepareChangesNothing and ..._AVetoedSwapChangesNothing)
// changes nothing of the running one:
// the settings and the entries of the cache of a segment stay as they were, and the other segment keeps its entries.
// Once the generation is committed the settings of the segment that changed are the new ones, and its cache is empty.
func TestEnv_LRUCandidateChangesNothingUntilCommitted(t *testing.T) {
	t.Parallel()

	for limit := range 12 {
		t.Run(strconv.Itoa(limit), func(t *testing.T) {
			t.Parallel()

			source := lruSource()
			builder := viewBuilderWith(t, &segmentruntime.Env{Binder: &memBinder{source: source}})

			first := buildAndCommit(t, builder, viewContent(t, lruDoc("{ttl: 1m}", "{ttl: 1m}")))
			view := first.Runtime.FlagSets["a"].Segments.View

			askOne(t, view, source, segLRUA)
			askOne(t, view, source, segLRUB)

			before := view.LookupStatus()
			require.Equal(t, time.Minute, before[segLRUA].TTL)
			require.Equal(t, 1, before[segLRUA].Entries)

			// the candidate gives the first segment another ttl: it keeps the resolver of the running generation
			ctx := &failsAfter{limit: int64(limit)}
			candidate, err := builder.Build(ctx, revisionContent(t, 2, lruDoc("{ttl: 2m}", "{ttl: 1m}")))

			assert.Equal(t, before, view.LookupStatus(), "the running generation is untouched (build error: %v)", err)
			assert.Equal(t, 0, askOne(t, view, source, segLRUA), "the entry of the first segment is still cached")

			if err != nil {
				return
			}

			builder.Commit(candidate)

			next := candidate.Runtime.FlagSets["a"].Segments.View.LookupStatus()
			assert.Equal(t, 2*time.Minute, next[segLRUA].TTL)
			assert.Zero(t, next[segLRUA].Entries, "the changed segment starts with an empty cache")
			assert.Equal(t, 1, next[segLRUB].Entries, "the other segment keeps its entries")
		})
	}
}

// A segment without a cache has no entries that a version could invalidate: its version key is not read.
func TestEnv_LRUDisabledDoesNotReadTheVersion(t *testing.T) {
	t.Parallel()

	tests := []struct {
		name         string
		lru          string
		wantVersions int
	}{
		{name: "a cached segment reads its version", lru: "{}", wantVersions: 1},
		{name: "a segment without a cache does not", lru: lruDisabled},
	}

	for _, tt := range tests {
		t.Run(tt.name, func(t *testing.T) {
			t.Parallel()

			source := lruSource()
			doc := segHeader + "  - name: " + segLRUA + "\n    connection: audiences\n    mode: lookup\n" +
				"    lru: " + tt.lru + "\n    version: {key: " + segLRUA + "-version}\n"
			view := buildAndCommit(t, viewBuilderWith(t, &segmentruntime.Env{Binder: &memBinder{source: source}}),
				viewContent(t, doc)).Runtime.FlagSets["a"].Segments.View

			require.NoError(t, view.RefreshVersions(t.Context(), time.Unix(1_000, 0)))
			assert.Equal(t, tt.wantVersions, source.Calls(segmenttest.OpVersion))
		})
	}
}

// A segment that changes mode between generations starts with what its new mode is: a lookup segment that comes back
// has a new, empty cache of the settings it has now.
func TestEnv_LRUModeChange(t *testing.T) {
	t.Parallel()

	source := lruSource()
	builder := viewBuilderWith(t, &segmentruntime.Env{Binder: &memBinder{source: source}})

	lookup := segHeader + "  - name: " + segLRUA + "\n    connection: audiences\n    mode: lookup\n    lru: {ttl: 1m}\n"
	snapshot := segHeader + "  - name: " + segLRUA + "\n    connection: audiences\n    mode: snapshot\n"

	first := buildAndCommit(t, builder, viewContent(t, lookup)).Runtime.FlagSets["a"].Segments.View
	assert.Equal(t, 1, askOne(t, first, source, segLRUA))
	assert.Equal(t, 0, askOne(t, first, source, segLRUA), "cached")

	second := buildAndCommit(t, builder, revisionContent(t, 2, snapshot)).Runtime.FlagSets["a"].Segments.View
	assert.NotContains(t, second.LookupStatus(), segLRUA, "a snapshot segment has no cache")

	third := buildAndCommit(t, builder, revisionContent(t, 3, lookup)).Runtime.FlagSets["a"].Segments.View
	assert.Equal(t, time.Minute, third.LookupStatus()[segLRUA].TTL)
	assert.Zero(t, third.LookupStatus()[segLRUA].Entries, "a new cache")
	assert.Equal(t, 1, askOne(t, third, source, segLRUA))
}
