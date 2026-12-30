package segmentruntime_test

import (
	"context"
	"fmt"
	"testing"
	"time"

	"github.com/stretchr/testify/assert"
	"github.com/stretchr/testify/require"

	"github.com/blackbirdworks/semaphore/flagspec"
	"github.com/blackbirdworks/semaphore/internal/relay/flagruntime"
	"github.com/blackbirdworks/semaphore/internal/relay/segmentruntime"
	"github.com/blackbirdworks/semaphore/modules/core/segment"
	"github.com/blackbirdworks/semaphore/modules/core/segment/segmenttest"
)

const (
	keyB    = "key-b"
	vipName = "vip"
)

// keyedBinder is a store that looks a segment up under the key that its binding was told of, the name for a segment
// that it was not told of.
type keyedBinder struct{ source *segmenttest.MemorySource }

type keyedProvider struct {
	source *segmenttest.MemorySource
	keys   map[string]string
}

// downBinder is a store whose lookups fail and whose sets load.
type downBinder struct{ source *segmenttest.MemorySource }

type downProvider struct{}

func (b keyedBinder) Bind(_ string, defs []segmentruntime.BoundDefinition) (*segmentruntime.Binding, error) {
	keys := map[string]string{}

	for i := range defs {
		if defs[i].Key != "" {
			keys[defs[i].Name] = defs[i].Key
		}
	}

	return &segmentruntime.Binding{Provider: keyedProvider{source: b.source, keys: keys}}, nil
}

func (keyedProvider) Capabilities() segment.Capabilities { return segment.Capabilities{} }

func (p keyedProvider) Contains(ctx context.Context, lookups []segment.Lookup) error {
	for i := range lookups {
		one := []segment.Lookup{lookups[i]}
		if key, ok := p.keys[one[0].Segment]; ok {
			one[0].Segment = key
		}

		err := p.source.Contains(ctx, one)
		if err != nil {
			return fmt.Errorf("look up %q: %w", one[0].Segment, err)
		}

		lookups[i].State = one[0].State
	}

	return nil
}

// A frozen flag set keeps its lookup definition, with its store settings, when an earlier file starts to define the
// name.
func TestBuilder_Build_FrozenSetKeepsLookupSettings(t *testing.T) {
	t.Parallel()

	const keyed = segHeader + "  - name: audience\n    connection: audiences\n    mode: lookup\n    key: custom\n" +
		"  - name: gamma\n    connection: audiences\n    mode: lookup\n"

	const (
		audience = "  - name: audience\n    connection: audiences\n    mode: lookup\n    key: "
		gamma    = "  - name: gamma\n    connection: audiences\n    mode: lookup\n"
		rekeyed  = segHeader + audience + "else\n" + gamma
		removed  = segHeader + gamma
		retuned  = segHeader + audience + "custom\n" + gamma + "    key: other\n"
	)

	tests := []struct {
		name      string
		first     string   // the first file in the last rounds
		second    []string // the second file in each of the last rounds, empty when it is gone
		wantState segment.State
		wantOther segment.State // of the flag set that follows the files, zero when it is not asked
	}{
		{
			name: "the key of the definition changes", first: staticOther, second: []string{rekeyed},
			wantState: segment.Member, wantOther: segment.NotMember,
		},
		{
			name: "the key changes after a change of another definition", first: staticOther,
			second: []string{retuned, rekeyed}, wantState: segment.Member, wantOther: segment.NotMember,
		},
		{
			name: "the definition is removed from its file", first: staticOther, second: []string{removed},
			wantState: segment.Member,
		},
		{name: "the first file is unchanged", first: staticOther, second: []string{keyed}, wantState: segment.Member},
		{
			name: "the first file starts to define the name", first: staticTaker, second: []string{keyed},
			wantState: segment.Member,
		},
		{name: "the second file is gone", first: staticTaker, second: []string{""}, wantState: segment.Member},
		{
			name: "the second file is gone and comes back broken", first: staticTaker,
			second: []string{"", "not a segments file"}, wantState: segment.Member,
		},
	}

	for _, tt := range tests {
		t.Run(tt.name, func(t *testing.T) {
			t.Parallel()

			source := segmenttest.NewMemorySource(map[string][]string{
				"custom": {memberAlice, memberBob}, "else": {},
			})
			builder := viewBuilder(t, keyedBinder{source: source})
			valid := flagspec.FlagSet{
				Name: "a", Sources: src("f1"), SegmentSources: src(segObject, segTwo), APIKeys: []string{keyA},
			}
			// no flag source: the entry is invalid, the segment sources stay
			invalid := flagspec.FlagSet{Name: "a", SegmentSources: src(segObject, segTwo), APIKeys: []string{keyA}}
			// a second flag set that stays valid and follows the files
			other := valid
			other.Name, other.APIKeys = "c", []string{keyB}
			round := func(gen uint64, first, second string, set flagspec.FlagSet) *flagruntime.Built {
				all := objs{
					"f1":      obj(flagruntime.KindFlags, []byte(viewFlagsYAML)),
					segObject: segObj(first), setsName: setsObj(t, set, other),
				}
				if second != "" {
					all[segTwo] = segObj(second)
				}

				return buildAndCommit(t, builder, content(gen, all))
			}
			askSet := func(built *flagruntime.Built, set, id string) segment.State {
				lookups := []segment.Lookup{{Segment: audienceSegmentName, ID: id}}
				require.NoError(t, built.Runtime.FlagSets[set].Segments.View.Contains(t.Context(), lookups))

				return lookups[0].State
			}
			ask := func(built *flagruntime.Built, id string) segment.State { return askSet(built, "a", id) }

			require.Equal(t, segment.Member, ask(round(1, staticOther, keyed, valid), memberAlice))
			last := round(2, staticOther, keyed, invalid)

			for idx, second := range tt.second {
				last = round(uint64(idx)+3, tt.first, second, invalid)
			}

			require.Equal(t, flagruntime.StateDegraded, last.Runtime.FlagSets["a"].State)
			assert.Equal(t, tt.wantState, ask(last, memberBob))

			if tt.wantOther != segment.Unknown {
				assert.Equal(t, tt.wantOther, askSet(last, "c", memberBob), "the valid flag set follows the file")
			}
		})
	}
}

func (b downBinder) Bind(string, []segmentruntime.BoundDefinition) (*segmentruntime.Binding, error) {
	return &segmentruntime.Binding{Provider: downProvider{}, Source: b.source}, nil
}

func (downProvider) Capabilities() segment.Capabilities { return segment.Capabilities{} }

func (downProvider) Contains(context.Context, []segment.Lookup) error { return errStoreDown }

// A flag set that keeps its flags and one that follows the file each hold a binding after the file changed: what they
// share is counted once, and what differs is two.
func TestRuntime_SegmentBindings_FrozenBesideValid(t *testing.T) {
	t.Parallel()

	const (
		snap   = "  - name: audience\n    connection: audiences\n    key: "
		lookup = "  - name: vip\n    connection: audiences\n    mode: lookup\n"
		other  = "  - name: beta\n    connection: audiences\n    mode: lookup\n"
		before = segHeader + snap + "custom\n" + lookup
	)

	tests := []struct {
		name         string
		after        string
		reloads      []string // later files, while the first flag set stays frozen
		wantLookups  []string // the lookup segments of /info, one for each definition in force
		wantLoaded   int
		wantMembers  int
		wantBreakers int
	}{
		{
			name: "the file is unchanged: the set and the resolver are shared", after: before,
			wantLoaded: 1, wantMembers: 2, wantBreakers: 1, wantLookups: []string{vipName},
		},
		{
			name: "a lookup definition is added: the set is shared and there are two resolvers", after: before + other,
			wantLoaded: 1, wantMembers: 2, wantBreakers: 2,
			wantLookups: []string{"beta", vipName},
		},
		{
			name:  "the key of a lookup changes: there are two resolvers",
			after: before + "    key: else\n", wantLoaded: 1, wantMembers: 2, wantBreakers: 2,
			wantLookups: []string{vipName, vipName},
		},
		{
			name: "the file changes several times: no resolver piles up", after: before + other,
			reloads: []string{
				before + "    key: one\n", before + "    key: two\n", before + other, before + "    key: three\n",
			},
			wantLoaded: 1, wantMembers: 2, wantBreakers: 2,
			wantLookups: []string{vipName, vipName},
		},
		{
			name: "the key of the snapshot changes: two sets are held", after: segHeader + snap + "else\n" + lookup,
			wantLoaded: 2, wantMembers: 4, wantBreakers: 1, wantLookups: []string{vipName},
		},
	}

	for _, tt := range tests {
		t.Run(tt.name, func(t *testing.T) {
			t.Parallel()

			source := segmenttest.NewMemorySource(map[string][]string{audienceSegmentName: {memberAlice, memberBob}})
			builder := viewBuilder(t, downBinder{source: source})
			valid := flagspec.FlagSet{
				Name: "a", Sources: src("f1"), SegmentSources: src(segObject), APIKeys: []string{keyA},
			}
			invalid := flagspec.FlagSet{Name: "a", SegmentSources: src(segObject), APIKeys: []string{keyA}}
			other := valid
			other.Name, other.APIKeys = "c", []string{keyB}
			round := func(gen uint64, file string, set flagspec.FlagSet) *flagruntime.Built {
				built := buildAndCommit(t, builder, content(gen, objs{
					"f1": obj(flagruntime.KindFlags, []byte(viewFlagsYAML)), segObject: segObj(file),
					setsName: setsObj(t, set, other),
				}))

				for _, name := range []string{"a", "c"} {
					view := built.Runtime.FlagSets[name].Segments.View
					require.NoError(t, view.RefreshVersions(t.Context(), time.Unix(int64(gen)*60, 0)))

					for range 10 {
						// the store is down on purpose: the failures open the breaker
						lookups := []segment.Lookup{{Segment: vipName, ID: memberAlice}}
						assert.Error(t, view.Contains(t.Context(), lookups))
					}
				}

				return built
			}

			round(1, before, valid)

			last := round(2, tt.after, invalid)
			for idx, file := range tt.reloads {
				last = round(uint64(idx)+3, file, invalid)
			}

			status := last.Runtime.SegmentBindings()

			require.Len(t, status.Connections, 1)
			assert.Equal(t, tt.wantLoaded, status.Connections[0].Loaded)
			assert.Equal(t, tt.wantMembers, status.Connections[0].Members)
			require.Len(t, status.Breakers, 1)
			assert.Equal(t, tt.wantBreakers, status.Breakers[0].Open)

			listed := make([]string, 0, len(status.Lookups))
			for _, lookup := range status.Lookups {
				listed = append(listed, lookup.Name)
			}

			assert.Equal(t, tt.wantLookups, listed)
		})
	}
}
