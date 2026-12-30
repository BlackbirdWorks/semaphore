package segmentruntime_test

import (
	"context"
	"sync/atomic"
	"testing"
	"time"

	"github.com/stretchr/testify/assert"
	"github.com/stretchr/testify/require"

	"github.com/blackbirdworks/semaphore/flagspec"
	"github.com/blackbirdworks/semaphore/internal/relay/flagruntime"
	"github.com/blackbirdworks/semaphore/internal/relay/segmentruntime"
	"github.com/blackbirdworks/semaphore/modules/core/segment"
)

// formatBinder is a store whose providers each keep the metadata format that their own last read of it found, and
// answer no lookup while it is one that is not supported, as the Valkey provider does.
type formatBinder struct{ unsupported *atomic.Bool }

type formatProvider struct {
	store *atomic.Bool
	seen  atomic.Bool
}

func (b formatBinder) Bind(string, []segmentruntime.BoundDefinition) (*segmentruntime.Binding, error) {
	provider := &formatProvider{store: b.unsupported}

	return &segmentruntime.Binding{Provider: provider, Meta: provider}, nil
}

func (*formatProvider) Capabilities() segment.Capabilities { return segment.Capabilities{} }

func (p *formatProvider) Contains(_ context.Context, lookups []segment.Lookup) error {
	for i := range lookups {
		if !p.seen.Load() {
			lookups[i].State = segment.Member
		}
	}

	return nil
}

func (p *formatProvider) RefreshMeta(context.Context) error {
	p.seen.Store(p.store.Load())

	return nil
}

func (p *formatProvider) MetaOf(string) (segment.SDKMeta, bool) {
	return segment.SDKMeta{FormatUnsupported: p.seen.Load()}, true
}

// A flag set that keeps its flags asks a provider that its own binding polls, whatever the other flag sets of the file
// bind after it: a metadata format that is supported again is seen.
func TestBuilder_Build_FrozenSetProviderStaysPolled(t *testing.T) {
	t.Parallel()

	const (
		lookup = segHeader + "  - name: audience\n    connection: audiences\n    mode: lookup\n"
		static = "  - name: other\n    members: [zed]\n"
		added  = "  - name: beta\n    connection: audiences\n    mode: lookup\n"
	)

	tests := []struct {
		name  string
		later []string // the files after the first flag set froze, the format unsupported during the first
		want  segment.State
	}{
		{name: "the lookups stay the same", later: []string{lookup + static}, want: segment.Member},
		{
			name:  "the resolvers split after a change that kept the lookups",
			later: []string{lookup + static, lookup + added}, want: segment.Member,
		},
		{name: "the resolvers split at the freeze", later: []string{lookup + added}, want: segment.Member},
	}

	for _, tt := range tests {
		t.Run(tt.name, func(t *testing.T) {
			t.Parallel()

			unsupported := &atomic.Bool{}
			builder := viewBuilder(t, formatBinder{unsupported: unsupported})
			valid := flagspec.FlagSet{
				Name: "a", Sources: src("f1"), SegmentSources: src(segObject), APIKeys: []string{keyA},
			}
			invalid := flagspec.FlagSet{Name: "a", SegmentSources: src(segObject), APIKeys: []string{keyA}}
			other := valid
			other.Name, other.APIKeys = "c", []string{keyB}
			now := time.Unix(0, 0)

			var last *flagruntime.Built

			ask := func() segment.State {
				lookups := []segment.Lookup{{Segment: audienceSegmentName, ID: memberAlice}}
				require.NoError(t, last.Runtime.FlagSets["a"].Segments.View.Contains(t.Context(), lookups))

				return lookups[0].State
			}
			poll := func() {
				now = now.Add(time.Minute)

				for _, name := range []string{"a", "c"} {
					require.NoError(t, last.Runtime.FlagSets[name].Segments.View.RefreshVersions(t.Context(), now))
				}
			}
			round := func(gen uint64, file string, set flagspec.FlagSet) {
				last = buildAndCommit(t, builder, content(gen, objs{
					"f1": obj(flagruntime.KindFlags, []byte(viewFlagsYAML)), segObject: segObj(file),
					setsName: setsObj(t, set, other),
				}))

				for _, name := range []string{"a", "c"} {
					require.NoError(t, last.Runtime.FlagSets[name].Segments.View.Contains(t.Context(),
						[]segment.Lookup{{Segment: audienceSegmentName, ID: memberBob}}))
				}

				poll()
			}

			round(1, lookup, valid)

			for idx, file := range tt.later {
				unsupported.Store(idx == 0)
				round(uint64(idx)+2, file, invalid)

				if idx == 0 {
					require.Equal(t, segment.Unknown, ask())
				}
			}

			unsupported.Store(false)
			poll()

			assert.Equal(t, tt.want, ask())
		})
	}
}
