package segmentruntime_test

import (
	"testing"

	"github.com/stretchr/testify/assert"
	"github.com/stretchr/testify/require"

	"github.com/blackbirdworks/semaphore/internal/relay/bootstrap"
	"github.com/blackbirdworks/semaphore/internal/relay/segmentruntime"
	"github.com/blackbirdworks/semaphore/modules/core/segment"
	"github.com/blackbirdworks/semaphore/modules/core/segment/segmenttest"
)

const (
	segLRUA = "lru-a"
	segLRUB = "lru-b"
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

// askOne looks the id up in one segment and returns how many calls the store got.
func askOne(t *testing.T, view *segmentruntime.View, source *segmenttest.MemorySource, name, id string) int {
	t.Helper()

	before := source.Calls(segmenttest.OpContains)
	lookups := []segment.Lookup{{Segment: name, ID: id}}

	require.NoError(t, view.Contains(t.Context(), lookups))
	assert.Equal(t, segment.Member, lookups[0].State)

	return source.Calls(segmenttest.OpContains) - before
}

func lruSource() *segmenttest.MemorySource {
	return segmenttest.NewMemorySource(map[string][]string{
		segLRUA: {memberAlice, memberBob}, segLRUB: {memberAlice, memberBob},
	})
}

// The cache of a lookup segment is its lru, then segments.lru, then the default; a mapping of the definition turns the
// cache on under segments.lru off; off turns it off for that segment alone.
func TestEnv_LRUPerSegment(t *testing.T) {
	t.Parallel()

	one := 1

	tests := []struct {
		top       *bootstrap.SegmentsLRU
		name      string
		lruA      string
		lruB      string
		wantCallA int // store calls of the second look-up of an id in the first segment
		wantCallB int
	}{
		{name: "both cached by default"},
		{name: "one segment off, the other cached", lruA: "off", wantCallA: 1},
		{name: "both off", lruA: "off", lruB: "false", wantCallA: 1, wantCallB: 1},
		{name: "on is the top level", lruA: "on", lruB: "true"},
		{name: "top level off", top: &bootstrap.SegmentsLRU{Off: true}, wantCallA: 1, wantCallB: 1},
		{
			name: "top level off, a mapping turns the cache on for that segment alone",
			top:  &bootstrap.SegmentsLRU{Off: true}, lruB: "{ttl: 1m}", wantCallA: 1,
		},
		{
			name: "top level off, on does not turn it on", top: &bootstrap.SegmentsLRU{Off: true},
			lruA: "on", lruB: "on", wantCallA: 1, wantCallB: 1,
		},
		{
			name: "top level settings, a segment off", top: &bootstrap.SegmentsLRU{MaxEntries: &one},
			lruB: "off", wantCallB: 1,
		},
	}

	for _, tt := range tests {
		t.Run(tt.name, func(t *testing.T) {
			t.Parallel()

			source := lruSource()
			builder := viewBuilderWith(t, &segmentruntime.Env{Binder: &memBinder{source: source}, LRU: tt.top})
			view := buildAndCommit(t, builder, viewContent(t, lruDoc(tt.lruA, tt.lruB))).
				Runtime.FlagSets["a"].Segments.View
			require.NotNil(t, view)

			assert.Equal(t, 1, askOne(t, view, source, segLRUA, memberAlice))
			assert.Equal(t, 1, askOne(t, view, source, segLRUB, memberAlice))
			assert.Equal(t, tt.wantCallA, askOne(t, view, source, segLRUA, memberAlice))
			assert.Equal(t, tt.wantCallB, askOne(t, view, source, segLRUB, memberAlice))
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
		{name: "an entry of its own", lruA: "{maxEntries: 1, shards: 1}", lruB: "{maxEntries: 1, shards: 1}", wantAgain: 1},
		{name: "one segment small, one large", lruA: "{maxEntries: 1, shards: 1}", wantAgain: 1},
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
		{name: "the second segment's size changed", next: lruDoc("{ttl: 1m}", "{ttl: 1m, maxEntries: 5}"), wantCallB: 1},
		{name: "the first segment turned off", next: lruDoc("off", "{ttl: 1m}"), wantCallA: 1},
		{name: "the first segment's lru left out", next: lruDoc("", "{ttl: 1m}"), wantCallA: 1},
	}

	for _, tt := range tests {
		t.Run(tt.name, func(t *testing.T) {
			t.Parallel()

			source := lruSource()
			builder := viewBuilderWith(t, &segmentruntime.Env{Binder: &memBinder{source: source}})

			first := buildAndCommit(t, builder, viewContent(t, lruDoc("{ttl: 1m}", "{ttl: 1m}")))
			askOne(t, first.Runtime.FlagSets["a"].Segments.View, source, segLRUA, memberAlice)
			askOne(t, first.Runtime.FlagSets["a"].Segments.View, source, segLRUB, memberAlice)

			next := buildAndCommit(t, builder, revisionContent(t, 2, tt.next))
			view := next.Runtime.FlagSets["a"].Segments.View

			assert.Equal(t, tt.wantCallA, askOne(t, view, source, segLRUA, memberAlice))
			assert.Equal(t, tt.wantCallB, askOne(t, view, source, segLRUB, memberAlice))
		})
	}
}
