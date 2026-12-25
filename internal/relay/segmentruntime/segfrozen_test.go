package segmentruntime_test

import (
	"context"
	"fmt"
	"testing"

	"github.com/stretchr/testify/assert"
	"github.com/stretchr/testify/require"

	"github.com/blackbirdworks/semaphore/flagspec"
	"github.com/blackbirdworks/semaphore/internal/relay/flagruntime"
	"github.com/blackbirdworks/semaphore/internal/relay/segmentruntime"
	"github.com/blackbirdworks/semaphore/modules/core/segment"
	"github.com/blackbirdworks/semaphore/modules/core/segment/segmenttest"
)

// keyedBinder is a store that looks a segment up under the key that its binding was told of, the name for a segment
// that it was not told of.
type keyedBinder struct{ source *segmenttest.MemorySource }

type keyedProvider struct {
	source *segmenttest.MemorySource
	keys   map[string]string
}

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

	tests := []struct {
		name      string
		first     string   // the first file in the last rounds
		second    []string // the second file in each of the last rounds, empty when it is gone
		wantState segment.State
	}{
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

			source := segmenttest.NewMemorySource(map[string][]string{"custom": {memberAlice, memberBob}})
			builder := viewBuilder(t, keyedBinder{source: source})
			valid := flagspec.FlagSet{
				Name: "a", Sources: src("f1"), SegmentSources: src(segObject, segTwo), APIKeys: []string{keyA},
			}
			// no flag source: the entry is invalid, the segment sources stay
			invalid := flagspec.FlagSet{Name: "a", SegmentSources: src(segObject, segTwo), APIKeys: []string{keyA}}
			// a second flag set that stays valid and follows the files
			other := valid
			other.Name, other.APIKeys = "c", []string{"key-b"}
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
			ask := func(built *flagruntime.Built, id string) segment.State {
				lookups := []segment.Lookup{{Segment: audienceSegmentName, ID: id}}
				require.NoError(t, built.Runtime.FlagSets["a"].Segments.View.Contains(t.Context(), lookups))

				return lookups[0].State
			}

			require.Equal(t, segment.Member, ask(round(1, staticOther, keyed, valid), memberAlice))
			last := round(2, staticOther, keyed, invalid)

			for idx, second := range tt.second {
				last = round(uint64(idx)+3, tt.first, second, invalid)
			}

			require.Equal(t, flagruntime.StateDegraded, last.Runtime.FlagSets["a"].State)
			assert.Equal(t, tt.wantState, ask(last, memberBob))
		})
	}
}
