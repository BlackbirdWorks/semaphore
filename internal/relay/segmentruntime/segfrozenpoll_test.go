package segmentruntime_test

import (
	"context"
	"fmt"
	"iter"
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

// heldBinder is a store that can hold sets and that knows only the names that its binding was told of, each under its
// key.
type heldBinder struct{ source *segmenttest.MemorySource }

type heldStore struct {
	source *segmenttest.MemorySource
	keys   map[string]string
}

func (b heldBinder) Bind(_ string, defs []segmentruntime.BoundDefinition) (*segmentruntime.Binding, error) {
	store := heldStore{source: b.source, keys: map[string]string{}}

	for i := range defs {
		store.keys[defs[i].Name] = defs[i].Name
		if defs[i].Key != "" {
			store.keys[defs[i].Name] = defs[i].Key
		}
	}

	return &segmentruntime.Binding{Provider: store, Source: store, Sizer: store}, nil
}

func (heldStore) Capabilities() segment.Capabilities { return segment.Capabilities{} }

func (s heldStore) Contains(ctx context.Context, lookups []segment.Lookup) error {
	for i := range lookups {
		key, err := s.keyOf(lookups[i].Segment)
		if err != nil {
			return err
		}

		one := []segment.Lookup{lookups[i]}
		one[0].Segment = key

		err = s.source.Contains(ctx, one)
		if err != nil {
			return fmt.Errorf("look up %q: %w", key, err)
		}

		lookups[i].State = one[0].State
	}

	return nil
}

func (s heldStore) Size(ctx context.Context, name string) (int, error) {
	key, err := s.keyOf(name)
	if err != nil {
		return 0, err
	}

	size, err := s.source.Size(ctx, key)
	if err != nil {
		return 0, fmt.Errorf("size of %q: %w", key, err)
	}

	return size, nil
}

func (s heldStore) Version(ctx context.Context, name string) (string, error) {
	key, err := s.keyOf(name)
	if err != nil {
		return "", err
	}

	token, err := s.source.Version(ctx, key)
	if err != nil {
		return "", fmt.Errorf("version of %q: %w", key, err)
	}

	return token, nil
}

func (s heldStore) Members(ctx context.Context, name string) iter.Seq2[string, error] {
	key, err := s.keyOf(name)
	if err != nil {
		return func(yield func(string, error) bool) { yield("", err) }
	}

	return s.source.Members(ctx, key)
}

func (s heldStore) keyOf(name string) (string, error) {
	key, ok := s.keys[name]
	if !ok {
		return "", fmt.Errorf("%q is not configured: %w", name, errStoreDown)
	}

	return key, nil
}

// The poll of the binding that a frozen flag set keeps reads its sets with its own definitions: nothing of it reaches
// the flag set that follows the file.
func TestBuilder_Build_FrozenBindingDoesNotServeValidSet(t *testing.T) {
	t.Parallel()

	const (
		static  = segHeader + "  - name: gamma\n    members: [zed]\n"
		lookups = segHeader + "  - name: audience\n    connection: audiences\n    mode: lookup\n" +
			"  - name: gamma\n    connection: audiences\n    mode: lookup\n    key: "
		delta = "  - name: delta\n    connection: audiences\n    mode: lookup\n"
	)

	tests := []struct {
		want  map[string]segment.State
		name  string
		after string // the second file once the first flag set is frozen
		ask   string // the segment that the valid flag set is asked about
	}{
		{
			name:  "the key of a definition that the frozen set skips changes",
			after: lookups + "k2\n", ask: gammaName,
			want: map[string]segment.State{memberAlice: segment.NotMember, memberBob: segment.Member},
		},
		{
			name:  "a definition is added after the freeze",
			after: lookups + "k1\n" + delta, ask: "delta",
			want: map[string]segment.State{memberAlice: segment.NotMember, memberBob: segment.Member},
		},
	}

	for _, tt := range tests {
		t.Run(tt.name, func(t *testing.T) {
			t.Parallel()

			source := segmenttest.NewMemorySource(map[string][]string{
				audienceSegmentName: {memberAlice}, "k1": {memberAlice}, "k2": {memberBob}, "delta": {memberBob},
			})
			builder := viewBuilder(t, heldBinder{source: source})
			valid := flagspec.FlagSet{
				Name: "a", Sources: src("f1"), SegmentSources: src(segObject, segTwo), APIKeys: []string{keyA},
			}
			invalid := flagspec.FlagSet{Name: "a", SegmentSources: src(segObject, segTwo), APIKeys: []string{keyA}}
			other := valid
			other.Name, other.APIKeys, other.SegmentSources = "c", []string{keyB}, src(segTwo)
			round := func(gen uint64, second string, set flagspec.FlagSet) *flagruntime.Built {
				return buildAndCommit(t, builder, content(gen, objs{
					"f1": obj(flagruntime.KindFlags, []byte(viewFlagsYAML)), segObject: segObj(static),
					segTwo: segObj(second), setsName: setsObj(t, set, other),
				}))
			}
			// both flag sets use the file before the freeze, as evaluations do
			use := func(built *flagruntime.Built, set, name string) {
				require.NoError(t, built.Runtime.FlagSets[set].Segments.View.Contains(t.Context(),
					[]segment.Lookup{{Segment: name, ID: "nobody"}}))
			}

			first := round(1, lookups+"k1\n", valid)
			use(first, "a", audienceSegmentName)
			use(first, "c", gammaName)

			last := round(2, tt.after, invalid)
			valid2 := last.Runtime.FlagSets["c"].Segments.View
			use(last, "c", audienceSegmentName) // the valid flag set binds the new file

			frozen := last.Runtime.FlagSets["a"].Segments.View
			require.NoError(t, frozen.RefreshVersions(t.Context(), time.Unix(60, 0)))

			for id, want := range tt.want {
				lookup := []segment.Lookup{{Segment: tt.ask, ID: id}}
				require.NoError(t, valid2.Contains(t.Context(), lookup))
				assert.Equal(t, want, lookup[0].State, id)
			}
		})
	}
}
