package segmentruntime_test

import (
	"testing"
	"time"

	"github.com/stretchr/testify/assert"
	"github.com/stretchr/testify/require"

	"github.com/blackbirdworks/semaphore/internal/relay/segmentruntime"
	"github.com/blackbirdworks/semaphore/modules/core/segment"
	"github.com/blackbirdworks/semaphore/modules/core/segment/segmenttest"
)

type lookupLayoutBinder struct {
	source *segmenttest.MemorySource
	layout segment.Layout
}

func (b *lookupLayoutBinder) Bind(string, []segmentruntime.BoundDefinition) (*segmentruntime.Binding, error) {
	return &segmentruntime.Binding{
		Provider:     b.source,
		Source:       b.source,
		Sizer:        b.source,
		LookupLayout: b.layout,
	}, nil
}

func TestView_HoldRespectsBindingLookupLayout(t *testing.T) {
	t.Parallel()

	tests := []struct {
		name      string
		extra     string
		layout    segment.Layout
		wantSizes int
		wantHeld  bool
	}{
		{name: "keys default layout skips hold", layout: segment.LayoutKeys, wantSizes: 0, wantHeld: false},
		{name: "set default layout enables hold", layout: segment.LayoutSet, wantSizes: 1, wantHeld: true},
		{
			name:      "explicit set layout overrides keys default",
			extra:     "    layout: set\n",
			layout:    segment.LayoutKeys,
			wantSizes: 1,
			wantHeld:  true,
		},
	}

	for _, tt := range tests {
		t.Run(tt.name, func(t *testing.T) {
			t.Parallel()

			source := holdSource()
			builder := viewBuilderWith(t, lifeEnv(&lookupLayoutBinder{source: source, layout: tt.layout}))
			view := buildAndCommit(t, builder, viewContent(t, holdDoc(tt.extra))).Runtime.FlagSets["a"].Segments.View
			require.NotNil(t, view)

			require.NoError(t, view.RefreshVersions(t.Context(), time.Unix(1_000, 0)))
			assert.Equal(t, tt.wantSizes, source.Calls(segmenttest.OpSize))
			assert.Equal(t, tt.wantHeld, view.LookupStatus()[segLRUA].Held)
		})
	}
}
