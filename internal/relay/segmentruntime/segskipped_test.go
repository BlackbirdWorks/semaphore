package segmentruntime_test

import (
	"slices"
	"sync"
	"testing"
	"time"

	"github.com/stretchr/testify/assert"
	"github.com/stretchr/testify/require"

	"github.com/blackbirdworks/semaphore/flagspec"
	"github.com/blackbirdworks/semaphore/internal/relay/flagruntime"
	"github.com/blackbirdworks/semaphore/internal/relay/segmentruntime"
	"github.com/blackbirdworks/semaphore/modules/core/segment/segmenttest"
)

const (
	gammaName    = "gamma"
	segThird     = "third"
	staticOther  = segHeader + "  - name: other\n    members: [zed]\n"
	staticTaker  = segHeader + "  - name: audience\n    members: [zed]\n"
	snapshotPair = segHeader + "  - name: audience\n    connection: audiences\n" +
		"  - name: gamma\n    connection: audiences\n"
	staticPair = segHeader + "  - name: audience\n    members: [zed]\n" +
		"  - name: gamma\n    connection: audiences\n"
	lookupPair = segHeader + "  - name: audience\n    connection: audiences\n    mode: lookup\n" +
		"    version: {key: v}\n  - name: gamma\n    connection: audiences\n"
	unservedPair = segHeader + "  - name: audience\n    connection: nowhere\n" +
		"  - name: gamma\n    connection: audiences\n"
)

// namesBinder records the names of the definitions that it is told of since the last take.
type namesBinder struct {
	*memBinder

	names []string
	lock  sync.Mutex
}

// skippedRound is one generation: the first file, the second file, whether flag set b (which lists the second file
// alone) and flag set c (which lists both) are there beside flag set a (which lists both), whether the entry of a is
// invalid, so that it keeps the catalog it has, the third file and flag set d (which lists it before the second file)
// when there is one, and what the stores see of it.
type skippedRound struct {
	first, second string
	third         string
	wantBound     []string
	alsoB, alsoC  bool
	invalidA      bool

	wantVersions, wantPulls      int
	wantLoaded, wantMembers      int
	wantRejections, wantDegraded int
}

func (b *namesBinder) Bind(
	connection string, defs []segmentruntime.BoundDefinition,
) (*segmentruntime.Binding, error) {
	b.lock.Lock()

	for i := range defs {
		b.names = append(b.names, defs[i].Name)
	}

	b.lock.Unlock()

	return b.memBinder.Bind(connection, defs)
}

func (b *namesBinder) take() []string {
	b.lock.Lock()
	defer b.lock.Unlock()

	out := slices.Sorted(slices.Values(b.names))
	b.names = nil

	return out
}

// skippedContent is the content of a round.
func skippedContent(tb testing.TB, gen uint64, round *skippedRound) *flagruntime.Content {
	tb.Helper()

	sets := []flagspec.FlagSet{{
		Name: "a", Sources: src("f1"), SegmentSources: src(segObject, segTwo), APIKeys: []string{keyA},
	}}
	if round.invalidA {
		sets[0].Sources = nil // no flag source: the entry is invalid, the segment sources stay
	}

	if round.alsoC {
		other := sets[0]
		other.Name, other.Sources, other.APIKeys = "c", src("f1"), []string{"key-c"}
		sets = append(sets, other)
	}

	if round.alsoB {
		sets = append(sets, flagspec.FlagSet{
			Name: "b", Sources: src("f1"), SegmentSources: src(segTwo), APIKeys: []string{keyB},
		})
	}

	all := objs{
		"f1":      obj(flagruntime.KindFlags, []byte(viewFlagsYAML)),
		segObject: segObj(round.first),
		segTwo:    segObj(round.second),
	}

	if round.third != "" {
		all[segThird] = segObj(round.third)
		sets = append(sets, flagspec.FlagSet{
			Name: "d", Sources: src("f1"), SegmentSources: src(segThird, segTwo), APIKeys: []string{"key-d"},
		})
	}

	all[setsName] = setsObj(tb, sets...)

	return content(gen, all)
}

// heldSets is the number of loaded snapshot sets and of their members.
func heldSets(runtime *flagruntime.Runtime) (int, int) {
	loaded, members := 0, 0
	for _, conn := range runtime.SegmentBindings().Connections {
		loaded, members = loaded+conn.Loaded, members+conn.Members
	}

	return loaded, members
}

// notServing is the number of flag sets that are not serving.
func notServing(runtime *flagruntime.Runtime) int {
	count := 0

	for _, status := range runtime.Status.FlagSets {
		if status.State != flagruntime.StateServing {
			count++
		}
	}

	return count
}

// A definition that no flag set keeps is not loaded: no store is told of it or asked about it, its members are not
// held and /info does not count it. A definition that one flag set skips and another keeps is loaded once.
func TestBuilder_Build_SkippedDefinitionIsNotLoaded(t *testing.T) {
	t.Parallel()

	tests := []struct {
		name   string
		rounds []skippedRound
	}{
		{
			name: "a skipped snapshot definition",
			rounds: []skippedRound{{
				first: staticTaker, second: snapshotPair,
				wantBound: []string{gammaName}, wantVersions: 1, wantPulls: 1, wantLoaded: 1, wantMembers: 1,
			}},
		},
		{
			name: "a skipped lookup definition",
			rounds: []skippedRound{{
				first: staticTaker, second: lookupPair,
				wantBound: []string{gammaName}, wantVersions: 1, wantPulls: 1, wantLoaded: 1, wantMembers: 1,
			}},
		},
		{
			name: "a skipped definition that no connection serves is not reported as rejected",
			rounds: []skippedRound{{
				first: staticTaker, second: unservedPair,
				wantBound: []string{gammaName}, wantVersions: 1, wantPulls: 1, wantLoaded: 1, wantMembers: 1,
			}},
		},
		{
			name: "kept by another flag set",
			rounds: []skippedRound{{
				first: staticTaker, second: snapshotPair, alsoB: true,
				wantBound: []string{audienceSegmentName, gammaName}, wantVersions: 2, wantPulls: 2,
				wantLoaded: 2, wantMembers: 4,
			}},
		},
		{
			name: "skipped, then kept, then skipped as the first file changes",
			rounds: []skippedRound{
				{
					first: staticTaker, second: snapshotPair,
					wantBound: []string{gammaName}, wantVersions: 1, wantPulls: 1, wantLoaded: 1, wantMembers: 1,
				},
				{
					first: staticOther, second: snapshotPair,
					wantBound: []string{audienceSegmentName, gammaName}, wantVersions: 2, wantPulls: 1,
					wantLoaded: 2, wantMembers: 4,
				},
				{
					first: staticTaker, second: snapshotPair,
					wantBound: []string{gammaName}, wantVersions: 1, wantLoaded: 1, wantMembers: 1,
				},
			},
		},
		{
			name: "the flag set that kept it goes away and comes back",
			rounds: []skippedRound{
				{
					first: staticTaker, second: snapshotPair, alsoB: true,
					wantBound: []string{audienceSegmentName, gammaName}, wantVersions: 2, wantPulls: 2,
					wantLoaded: 2, wantMembers: 4,
				},
				{
					first: staticTaker, second: snapshotPair,
					wantBound: []string{gammaName}, wantVersions: 1, wantLoaded: 1, wantMembers: 1,
				},
				{
					first: staticTaker, second: snapshotPair, alsoB: true,
					wantBound: []string{audienceSegmentName, gammaName}, wantVersions: 2, wantPulls: 1,
					wantLoaded: 2, wantMembers: 4,
				},
			},
		},
		{
			name: "a frozen flag set that holds a static definition does not load a later dynamic one",
			rounds: []skippedRound{
				{
					first: staticOther, second: staticPair, alsoC: true,
					wantBound: []string{gammaName}, wantVersions: 1, wantPulls: 1, wantLoaded: 1, wantMembers: 1,
				},
				{
					first: staticOther, second: staticPair, alsoC: true, invalidA: true,
					wantVersions: 1, wantLoaded: 1, wantMembers: 1, wantDegraded: 1,
				},
				{
					first: staticTaker, second: snapshotPair, alsoC: true, invalidA: true,
					// the frozen catalog of a keeps the binding of the content it was built from: gamma is polled by both
					// bindings, and the one set that they hold is counted once
					wantBound: []string{gammaName}, wantVersions: 2, wantLoaded: 1, wantMembers: 1, wantDegraded: 1,
				},
			},
		},
		{
			name: "a frozen flag set does not load a name that it holds from another file",
			rounds: []skippedRound{
				{
					first: staticTaker, second: snapshotPair, third: staticTaker,
					wantBound: []string{gammaName}, wantVersions: 1, wantPulls: 1, wantLoaded: 1, wantMembers: 1,
				},
				{
					first: staticTaker, second: snapshotPair, third: staticTaker, invalidA: true,
					wantVersions: 1, wantLoaded: 1, wantMembers: 1, wantDegraded: 1,
				},
				{
					first: staticOther, second: snapshotPair, third: staticTaker, invalidA: true,
					wantVersions: 1, wantLoaded: 1, wantMembers: 1, wantDegraded: 1,
				},
			},
		},
	}

	for _, tt := range tests {
		t.Run(tt.name, func(t *testing.T) {
			t.Parallel()

			source := segmenttest.NewMemorySource(map[string][]string{
				audienceSegmentName: {memberAlice, memberBob, "carol"}, gammaName: {memberBob},
			})
			binder := &namesBinder{memBinder: &memBinder{source: source}}
			builder := viewBuilder(t, binder)
			now := time.Unix(1_000, 0)
			versions, pulls := 0, 0

			for gen, round := range tt.rounds {
				built := buildAndCommit(t, builder, skippedContent(t, uint64(gen)+1, &round))

				now = now.Add(time.Hour)

				for _, view := range built.Runtime.SegmentViews() {
					require.NoError(t, view.RefreshVersions(t.Context(), now))
				}

				loaded, members := heldSets(built.Runtime)
				degraded := notServing(built.Runtime)

				assert.Equal(t, round.wantBound, binder.take(), "round %d: the store is told of", gen)
				assert.Equal(t, round.wantVersions, source.Calls(segmenttest.OpVersion)-versions, "round %d", gen)
				assert.Equal(t, round.wantPulls, source.Calls(segmenttest.OpMembers)-pulls, "round %d", gen)
				assert.Equal(t, round.wantLoaded, loaded, "round %d: loaded sets", gen)
				assert.Equal(t, round.wantMembers, members, "round %d: held members", gen)
				assert.Len(t, built.SegmentRejections, round.wantRejections, "round %d", gen)
				assert.Equal(t, round.wantDegraded, degraded, "round %d", gen)

				versions, pulls = source.Calls(segmenttest.OpVersion), source.Calls(segmenttest.OpMembers)
			}
		})
	}
}
